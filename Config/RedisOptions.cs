namespace PgProxyNet.Config;

/// <summary>
/// Redis connection and caching configuration.
/// </summary>
public class RedisOptions
{
    public const string Section = "Redis";

    /// <summary>Redis connection string (StackExchange.Redis format).</summary>
    public string ConnectionString { get; set; } = "localhost:6379";

    /// <summary>
    /// Per-table caching rules. Key = table name (lower-case).
    /// </summary>
    public Dictionary<string, TableCacheRule> Tables { get; set; } = new(StringComparer.OrdinalIgnoreCase);
}

/// <summary>
/// Defines how a specific table's rows are cached in Redis.
/// </summary>
public class TableCacheRule
{
    /// <summary>
    /// Redis key template. Use <c>{column_name}</c> placeholders that will be
    /// substituted with the actual column values from the INSERT/UPDATE.
    /// Example: <c>"users:{id}"</c>
    /// </summary>
    public string KeyTemplate { get; set; } = string.Empty;

    /// <summary>
    /// Optional TTL in seconds. 0 means no expiry.
    /// </summary>
    public int TtlSeconds { get; set; } = 0;
}
