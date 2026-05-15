using PgProxyNet.Config;
using PgProxyNet.Sql;
using StackExchange.Redis;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using System.Text.RegularExpressions;

namespace PgProxyNet.Cache;

/// <summary>
/// Writes SQL write operations to Redis based on configured table rules.
/// Fire-and-forget — never blocks the proxy pipeline.
/// </summary>
public sealed class RedisCacheWriter
{
    private readonly IDatabase _db;
    private readonly RedisOptions _options;
    private readonly ILogger<RedisCacheWriter> _logger;

    // Matches {column_name} placeholders in key templates
    private static readonly Regex PlaceholderRegex =
        new(@"\{(\w+)\}", RegexOptions.Compiled | RegexOptions.CultureInvariant);

    public RedisCacheWriter(
        IConnectionMultiplexer redis,
        IOptions<RedisOptions> options,
        ILogger<RedisCacheWriter> logger)
    {
        _db = redis.GetDatabase();
        _options = options.Value;
        _logger = logger;
    }

    /// <summary>
    /// Schedules a fire-and-forget cache write. Never throws into the caller.
    /// </summary>
    public void ScheduleWrite(SqlWriteOperation operation)
    {
        if (!_options.Tables.TryGetValue(operation.TableName, out var rule))
            return; // Table not configured for caching

        // Run asynchronously; do not await so the proxy path is not blocked
        _ = WriteAsync(operation, rule);
    }

    private async Task WriteAsync(SqlWriteOperation operation, TableCacheRule rule)
    {
        try
        {
            var key = BuildKey(rule.KeyTemplate, operation.ColumnValues);
            if (key is null)
            {
                _logger.LogWarning(
                    "Could not build Redis key for table '{Table}' — missing column values for template '{Tmpl}'",
                    operation.TableName, rule.KeyTemplate);
                return;
            }

            // Store all column values as a Redis hash
            var entries = operation.ColumnValues
                .Select(kv => new HashEntry(kv.Key, kv.Value ?? "(null)"))
                .ToArray();

            var expiry = rule.TtlSeconds > 0
                ? TimeSpan.FromSeconds(rule.TtlSeconds)
                : (TimeSpan?)null;

            await _db.HashSetAsync(key, entries).ConfigureAwait(false);

            if (expiry.HasValue)
                await _db.KeyExpireAsync(key, expiry.Value).ConfigureAwait(false);

            _logger.LogDebug("Cached row for table '{Table}' → key '{Key}'", operation.TableName, key);
        }
        catch (Exception ex)
        {
            // Cache failures must never affect proxy operation
            _logger.LogError(ex, "Redis write failed for table '{Table}'", operation.TableName);
        }
    }

    /// <summary>
    /// Substitutes <c>{column}</c> placeholders in the template with actual values.
    /// Returns <c>null</c> if any placeholder could not be resolved.
    /// </summary>
    private static string? BuildKey(string template, IReadOnlyDictionary<string, string?> values)
    {
        bool missing = false;
        var key = PlaceholderRegex.Replace(template, match =>
        {
            var col = match.Groups[1].Value;
            if (values.TryGetValue(col, out var val) && val is not null)
                return val;
            missing = true;
            return string.Empty;
        });

        return missing ? null : key;
    }
}
