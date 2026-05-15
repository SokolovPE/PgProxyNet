using System.Net;
using System.Net.Sockets;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using PgProxyNet.Cache;
using PgProxyNet.Config;
using PgProxyNet.Sql;

namespace PgProxyNet.Proxy;

/// <summary>
/// Background service that listens for incoming PostgreSQL client connections
/// and spawns a <see cref="ProxySession"/> per connection.
/// </summary>
public sealed class ProxyServer : BackgroundService
{
    private readonly ProxyOptions _options;
    private readonly ISqlAnalyzer _sqlAnalyzer;
    private readonly RedisCacheWriter _cacheWriter;
    private readonly ILogger<ProxyServer> _logger;
    private readonly ILogger<ProxySession> _sessionLogger;

    public ProxyServer(
        IOptions<ProxyOptions> options,
        ISqlAnalyzer sqlAnalyzer,
        RedisCacheWriter cacheWriter,
        ILogger<ProxyServer> logger,
        ILogger<ProxySession> sessionLogger)
    {
        _options = options.Value;
        _sqlAnalyzer = sqlAnalyzer;
        _cacheWriter = cacheWriter;
        _logger = logger;
        _sessionLogger = sessionLogger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var listener = new TcpListener(IPAddress.Any, _options.ListenPort);
        listener.Server.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.ReuseAddress, true);
        listener.Start();

        _logger.LogInformation(
            "PgProxy listening on port {Port} → upstream {Host}:{UpPort}",
            _options.ListenPort, _options.UpstreamHost, _options.UpstreamPort);

        await using var _reg = stoppingToken.Register(() => listener.Stop());

        while (!stoppingToken.IsCancellationRequested)
        {
            TcpClient client;
            try
            {
                client = await listener.AcceptTcpClientAsync(stoppingToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) { break; }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error accepting client connection");
                continue;
            }

            // Each session runs independently — fire and forget
            _ = HandleClientAsync(client, stoppingToken);
        }

        _logger.LogInformation("PgProxy stopped.");
    }

    private async Task HandleClientAsync(TcpClient client, CancellationToken ct)
    {
        var remoteEndPoint = client.Client.RemoteEndPoint;
        _logger.LogDebug("Client connected: {EndPoint}", remoteEndPoint);

        TcpClient? upstream = null;
        try
        {
            upstream = new TcpClient();
            upstream.Client.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.KeepAlive, true);
            upstream.NoDelay = true;
            client.NoDelay = true;

            await upstream.ConnectAsync(_options.UpstreamHost, _options.UpstreamPort, ct)
                .ConfigureAwait(false);

            var session = new ProxySession(client, upstream, _sqlAnalyzer, _cacheWriter, _sessionLogger);
            await session.RunAsync(ct).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Session error for client {EndPoint}", remoteEndPoint);
            client.Close();
            upstream?.Close();
        }
        finally
        {
            _logger.LogDebug("Client disconnected: {EndPoint}", remoteEndPoint);
        }
    }
}
