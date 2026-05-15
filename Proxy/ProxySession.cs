using System.Buffers;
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
///  • Both directions use a single direct read→write loop per direction (no Pipe overhead).
///  • No FlushAsync calls — TCP sockets flush immediately on WriteAsync; NetworkStream.FlushAsync
///    is a no-op that only pays async state-machine cost.
///  • SQL strings extracted from the wire are enqueued into a bounded Channel and processed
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

    // Bounded channel: DropOldest keeps the relay loop non-blocking if the consumer lags.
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

    // ─── Client → Upstream (inspect + relay) ─────────────────────────────────

    private async Task RelayClientToUpstreamAsync(
        NetworkStream source,
        NetworkStream dest,
        ChannelWriter<string> sqlWriter,
        CancellationToken ct)
    {
        byte[] buf = ArrayPool<byte>.Shared.Rent(RelayBufferSize);
        try
        {
            int read;
            while ((read = await source.ReadAsync(buf, ct).ConfigureAwait(false)) > 0)
            {
                // Extract SQL strings from the raw bytes (cheap byte scan, no parsing).
                // Must happen before WriteAsync so the span is still valid.
                var sqlStatements = PgMessageReader.ExtractSqlStatements(buf, read);

                // Forward bytes to upstream immediately — no intermediate copy, no Flush needed.
                await dest.WriteAsync(buf.AsMemory(0, read), ct).ConfigureAwait(false);

                // Enqueue SQL strings for background cache processing (non-blocking).
                if (sqlStatements is not null)
                    foreach (var sql in sqlStatements)
                        sqlWriter.TryWrite(sql);
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buf);
            sqlWriter.TryComplete();
        }
    }

    // ─── Backend → Client (pure relay) ───────────────────────────────────────

    private static async Task RelayRawAsync(
        NetworkStream source,
        NetworkStream dest,
        CancellationToken ct)
    {
        byte[] buf = ArrayPool<byte>.Shared.Rent(RelayBufferSize);
        try
        {
            int read;
            while ((read = await source.ReadAsync(buf, ct).ConfigureAwait(false)) > 0)
                await dest.WriteAsync(buf.AsMemory(0, read), ct).ConfigureAwait(false);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buf);
        }
    }

    // ─── Cache consumer ───────────────────────────────────────────────────────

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

    // ─── Helpers ─────────────────────────────────────────────────────────────

    private static bool IsConnectionReset(Exception ex)
        => ex is IOException or SocketException
        || (ex is AggregateException agg && agg.InnerExceptions.All(IsConnectionReset));
}
