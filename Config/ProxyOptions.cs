namespace PgProxyNet.Config;

/// <summary>
/// Root configuration for the proxy.
/// </summary>
public class ProxyOptions
{
    public const string Section = "Proxy";

    /// <summary>TCP port the proxy listens on (default: 5433).</summary>
    public int ListenPort { get; set; } = 5433;

    /// <summary>Upstream PostgreSQL host.</summary>
    public string UpstreamHost { get; set; } = "localhost";

    /// <summary>Upstream PostgreSQL port.</summary>
    public int UpstreamPort { get; set; } = 5432;
}
