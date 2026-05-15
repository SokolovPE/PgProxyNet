using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using PgProxyNet.Cache;
using PgProxyNet.Config;
using PgProxyNet.Proxy;
using PgProxyNet.Sql;
using StackExchange.Redis;

var host = Host.CreateDefaultBuilder(args)
    .ConfigureAppConfiguration((ctx, cfg) =>
    {
        cfg.AddJsonFile("appsettings.json", optional: false, reloadOnChange: false);
        cfg.AddEnvironmentVariables("PGPROXY_");
        cfg.AddCommandLine(args);
    })
    .ConfigureServices((ctx, services) =>
    {
        var cfg = ctx.Configuration;

        // ── Configuration ────────────────────────────────────────────────────
        services.Configure<ProxyOptions>(cfg.GetSection(ProxyOptions.Section));
        services.Configure<RedisOptions>(cfg.GetSection(RedisOptions.Section));

        // ── Redis ─────────────────────────────────────────────────────────────
        services.AddSingleton<IConnectionMultiplexer>(sp =>
        {
            var redisConnStr = cfg.GetSection(RedisOptions.Section)["ConnectionString"]
                ?? "localhost:6379";
            return ConnectionMultiplexer.Connect(redisConnStr);
        });

        services.AddSingleton<RedisCacheWriter>();

        // ── SQL analysis ─────────────────────────────────────────────────────
        // ISqlAnalyzer is registered as the Postgres implementation.
        // When MSSQL support is added, swap this binding or use a factory.
        services.AddSingleton<ISqlAnalyzer, PostgresSqlAnalyzer>();

        // ── Proxy server ──────────────────────────────────────────────────────
        services.AddHostedService<ProxyServer>();
    })
    .Build();

await host.RunAsync();
