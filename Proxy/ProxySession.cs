using System.Buffers;
using System.IO.Pipelines;
using System.Net.Sockets;
using PgProxyNet.Cache;
using PgProxyNet.Protocol;
using PgProxyNet.Sql;
using Microsoft.Extensions.Logging;

namespace PgProxyNet.Proxy;

/// <summary>
/// Handles a single client↔upstream PostgreSQL session.
/// 
/// Design goals:
///  • Zero-copy path for backend→client traffic (pure pipe relay, no inspection needed).
///  • Client→backend traffic is inspected on-the-fly using System.IO.Pipelines; the raw
///    bytes are forwarded immediately — the SQL extraction runs concurrently in a
///    fire-and-forget fashion so the proxy pipeline is never stalled.
/// </summary>
public sealed class ProxySession
{
    private readonly TcpClient _client;
    private readonly TcpClient _upstream;
    private readonly ISqlAnalyzer _sqlAnalyzer;
    private readonly RedisCacheWriter _cacheWriter;
    private readonly ILogger<ProxySession> _logger;

    // Shared 64 KB buffer pool for the raw relay path
    private const int RelayBufferSize = 64 * 1024;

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

    /// <summary>Runs the full duplex proxy until either side disconnects.</summary>
    public async Task RunAsync(CancellationToken ct)
    {
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);

        var clientStream = _client.GetStream();
        var upstreamStream = _upstream.GetStream();

        // Client → Upstream: inspect + relay via Pipe
        var clientToUpstream = RelayClientToUpstreamAsync(clientStream, upstreamStream, cts.Token);

        // Upstream → Client: pure byte relay, no inspection needed
        var upstreamToClient = RelayRawAsync(upstreamStream, clientStream, cts.Token);

        try
        {
            // When either direction ends, cancel the other
            await Task.WhenAny(clientToUpstream, upstreamToClient).ConfigureAwait(false);
            await cts.CancelAsync().ConfigureAwait(false);
            await Task.WhenAll(clientToUpstream, upstreamToClient).ConfigureAwait(false);
        }
        catch (OperationCanceledException) { /* expected on graceful teardown */ }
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

    // ─── Client → Upstream with SQL inspection ───────────────────────────────

    private async Task RelayClientToUpstreamAsync(
        NetworkStream clientStream,
        NetworkStream upstreamStream,
        CancellationToken ct)
    {
        // Use a Pipe as a zero-copy staging area so we can inspect bytes
        // while simultaneously forwarding them.
        var pipe = new Pipe(new PipeOptions(minimumSegmentSize: RelayBufferSize));

        var fill = FillPipeFromStreamAsync(clientStream, pipe.Writer, ct);
        var drain = DrainPipeToStreamAsync(pipe.Reader, upstreamStream, ct);

        await Task.WhenAll(fill, drain).ConfigureAwait(false);
    }

    /// <summary>Reads bytes from the stream and writes into the pipe writer.</summary>
    private static async Task FillPipeFromStreamAsync(
        NetworkStream source,
        PipeWriter writer,
        CancellationToken ct)
    {
        while (true)
        {
            var memory = writer.GetMemory(RelayBufferSize);
            int read = await source.ReadAsync(memory, ct).ConfigureAwait(false);
            if (read == 0) break; // EOF

            writer.Advance(read);
            var flush = await writer.FlushAsync(ct).ConfigureAwait(false);
            if (flush.IsCompleted) break;
        }
        await writer.CompleteAsync().ConfigureAwait(false);
    }

    /// <summary>
    /// Reads from the pipe reader, inspects for SQL, and writes to the upstream stream.
    /// </summary>
    private async Task DrainPipeToStreamAsync(
        PipeReader reader,
        NetworkStream dest,
        CancellationToken ct)
    {
        while (true)
        {
            var result = await reader.ReadAsync(ct).ConfigureAwait(false);
            var buffer = result.Buffer;

            if (!buffer.IsEmpty)
            {
                // SQL inspection is cheap — fire-and-forget, never blocks the pipe
                InspectAndCache(buffer);

                // Forward the raw bytes to upstream immediately
                foreach (var segment in buffer)
                    await dest.WriteAsync(segment, ct).ConfigureAwait(false);

                // Flush only once per read batch
                await dest.FlushAsync(ct).ConfigureAwait(false);
            }

            reader.AdvanceTo(buffer.End);

            if (result.IsCompleted) break;
        }
        await reader.CompleteAsync().ConfigureAwait(false);
    }

    /// <summary>Inspects a buffer for INSERT/UPDATE SQL and schedules cache writes.</summary>
    private void InspectAndCache(ReadOnlySequence<byte> buffer)
    {
        try
        {
            foreach (var sql in PgMessageReader.ExtractSqlStatements(buffer))
            {
                var ops = _sqlAnalyzer.ExtractWriteOperations(sql);
                foreach (var op in ops)
                    _cacheWriter.ScheduleWrite(op);
            }
        }
        catch (Exception ex)
        {
            // Inspection must never crash the proxy pipeline
            _logger.LogDebug(ex, "SQL inspection error (non-fatal)");
        }
    }

    // ─── Pure byte relay (backend → client) ─────────────────────────────────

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
