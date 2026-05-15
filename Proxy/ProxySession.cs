using System.Buffers;
using System.IO.Pipelines;
using System.Net.Sockets;
using System.Threading.Channels;
using PgProxyNet.Cache;
using PgProxyNet.Protocol;
using PgProxyNet.Sql;
using Microsoft.Extensions.Logging;

namespace PgProxyNet.Proxy;

/// <summary>
/// Handles a single client↔upstream PostgreSQL session.
///
/// Performance design:
///  • Backend→client: pure raw byte relay — no inspection, no copies beyond the socket buffer.
///  • Client→backend: bytes forwarded to upstream immediately via Pipelines.
///    SQL strings extracted from the wire are enqueued into a bounded Channel and processed
///    by a dedicated background consumer — the hot relay loop is never stalled by parsing.
/// </summary>
public sealed class ProxySession
{
    private readonly TcpClient _client;
    private readonly TcpClient _upstream;
    private readonly ISqlAnalyzer _sqlAnalyzer;
    private readonly RedisCacheWriter _cacheWriter;
    private readonly ILogger<ProxySession> _logger;

    private const int RelayBufferSize = 64 * 1024;

    // Bounded channel: if the consumer falls behind, Drop oldest rather than blocking the relay.
    private static readonly BoundedChannelOptions ChannelOpts = new(capacity: 512)
    {
        FullMode = BoundedChannelFullMode.DropOldest,
        SingleReader = true,
        SingleWriter = true,
    };

    public ProxySession(
        TcpClient client,
        TcpClient upstream,
        ISqlAnalyzer sqlAnalyzer,
        RedisCacheWriter cacheWriter,
        ILogger<ProxySession> logger)
    {
        _client = client;
        _upstream = upstream;
        _sqlAnalyzer = sqlAnalyzer;
        _cacheWriter = cacheWriter;
        _logger = logger;
    }

    public async Task RunAsync(CancellationToken ct)
    {
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);

        var clientStream = _client.GetStream();
        var upstreamStream = _upstream.GetStream();

        // Channel carries SQL strings from the relay loop to the cache consumer.
        var sqlChannel = Channel.CreateBounded<string>(ChannelOpts);

        var clientToUpstream = RelayClientToUpstreamAsync(clientStream, upstreamStream, sqlChannel.Writer, cts.Token);
        var upstreamToClient = RelayRawAsync(upstreamStream, clientStream, cts.Token);
        var cacheConsumer = CacheConsumerAsync(sqlChannel.Reader, cts.Token);

        try
        {
            await Task.WhenAny(clientToUpstream, upstreamToClient).ConfigureAwait(false);
            await cts.CancelAsync().ConfigureAwait(false);
            await Task.WhenAll(clientToUpstream, upstreamToClient, cacheConsumer).ConfigureAwait(false);
        }
        catch (OperationCanceledException) { }
        catch (Exception ex) when (IsConnectionReset(ex))
        {
            _logger.LogDebug("Connection reset: {Msg}", ex.Message);
        }
        finally
        {
            _client.Close();
            _upstream.Close();
        }
    }

    // ─── Client → Upstream ───────────────────────────────────────────────────

    private async Task RelayClientToUpstreamAsync(
        NetworkStream clientStream,
        NetworkStream upstreamStream,
        ChannelWriter<string> sqlWriter,
        CancellationToken ct)
    {
        var pipe = new Pipe(new PipeOptions(minimumSegmentSize: RelayBufferSize));

        var fill = FillPipeFromStreamAsync(clientStream, pipe.Writer, ct);
        var drain = DrainPipeToStreamAsync(pipe.Reader, upstreamStream, sqlWriter, ct);

        await Task.WhenAll(fill, drain).ConfigureAwait(false);
        sqlWriter.TryComplete();
    }

    private static async Task FillPipeFromStreamAsync(
        NetworkStream source,
        PipeWriter writer,
        CancellationToken ct)
    {
        while (true)
        {
            var memory = writer.GetMemory(RelayBufferSize);
            int read = await source.ReadAsync(memory, ct).ConfigureAwait(false);
            if (read == 0) break;

            writer.Advance(read);
            var flush = await writer.FlushAsync(ct).ConfigureAwait(false);
            if (flush.IsCompleted) break;
        }
        await writer.CompleteAsync().ConfigureAwait(false);
    }

    private async Task DrainPipeToStreamAsync(
        PipeReader reader,
        NetworkStream dest,
        ChannelWriter<string> sqlWriter,
        CancellationToken ct)
    {
        while (true)
        {
            var result = await reader.ReadAsync(ct).ConfigureAwait(false);
            var buffer = result.Buffer;

            if (!buffer.IsEmpty)
            {
                // Extract SQL strings from the wire protocol — this is just byte scanning,
                // no parsing. Then forward bytes immediately, enqueue SQL strings for
                // async processing. Neither operation blocks on each other.
                var sqlStatements = PgMessageReader.ExtractSqlStatements(buffer);

                // Forward bytes first — upstream gets the data with zero added latency.
                foreach (var segment in buffer)
                    await dest.WriteAsync(segment, ct).ConfigureAwait(false);
                await dest.FlushAsync(ct).ConfigureAwait(false);

                // Enqueue SQL for background parsing — non-blocking (DropOldest if full).
                foreach (var sql in sqlStatements)
                    sqlWriter.TryWrite(sql);
            }

            reader.AdvanceTo(buffer.End);
            if (result.IsCompleted) break;
        }
        await reader.CompleteAsync().ConfigureAwait(false);
    }

    // ─── Cache consumer (runs on its own task, never touches the relay path) ─

    private async Task CacheConsumerAsync(ChannelReader<string> sqlReader, CancellationToken ct)
    {
        await foreach (var sql in sqlReader.ReadAllAsync(ct).ConfigureAwait(false))
        {
            try
            {
                var ops = _sqlAnalyzer.ExtractWriteOperations(sql);
                foreach (var op in ops)
                    _cacheWriter.ScheduleWrite(op);
            }
            catch (Exception ex)
            {
                _logger.LogDebug(ex, "SQL cache analysis error (non-fatal)");
            }
        }
    }

    // ─── Backend → Client (pure relay) ───────────────────────────────────────

    private static async Task RelayRawAsync(
        NetworkStream source,
        NetworkStream dest,
        CancellationToken ct)
    {
        byte[] buffer = ArrayPool<byte>.Shared.Rent(RelayBufferSize);
        try
        {
            int read;
            while ((read = await source.ReadAsync(buffer, ct).ConfigureAwait(false)) > 0)
            {
                await dest.WriteAsync(buffer.AsMemory(0, read), ct).ConfigureAwait(false);
                await dest.FlushAsync(ct).ConfigureAwait(false);
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    // ─── Helpers ─────────────────────────────────────────────────────────────

    private static bool IsConnectionReset(Exception ex)
        => ex is IOException or SocketException
        || (ex is AggregateException agg && agg.InnerExceptions.All(IsConnectionReset));
}
