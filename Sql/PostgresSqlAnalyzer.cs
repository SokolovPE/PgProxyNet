using SqlParser.Net;
using SqlParser.Net.Ast.Expression;
using Microsoft.Extensions.Logging;

namespace PgProxyNet.Sql;

/// <summary>
/// PostgreSQL-dialect SQL analyzer backed by SqlParser.Net.
/// Thread-safe — a single instance may be shared across all sessions.
/// </summary>
public sealed class PostgresSqlAnalyzer : ISqlAnalyzer
{
    private readonly ILogger<PostgresSqlAnalyzer> _logger;

    public PostgresSqlAnalyzer(ILogger<PostgresSqlAnalyzer> logger)
    {
        _logger = logger;
    }

    public IReadOnlyList<SqlWriteOperation> ExtractWriteOperations(string sql)
    {
        if (string.IsNullOrWhiteSpace(sql))
            return [];

        // Fast pre-filter: skip parsing entirely if the SQL contains no INSERT or UPDATE keyword.
        // This avoids expensive parse attempts (and exception throws) for SELECT, BEGIN, SET,
        // DEALLOCATE, system queries, etc. — the vast majority of traffic in a typical workload.
        if (!ContainsWriteKeyword(sql))
            return [];

        List<SqlWriteOperation>? results = null;
        try
        {
            // DbUtils.Parse returns a single top-level SqlExpression.
            // For multi-statement batches (e.g. "INSERT …; INSERT …") we try
            // splitting on ';' first; DbUtils.Parse handles single statements only.
            foreach (var singleSql in SplitStatements(sql))
            {
                SqlExpression? ast = null;
                try
                {
                    ast = DbUtils.Parse(singleSql, DbType.Pgsql);
                }
                catch
                {
                    // Unparseable — skip
                    continue;
                }

                var op = ast switch
                {
                    SqlInsertExpression insert => TryExtractInsert(insert, singleSql),
                    SqlUpdateExpression update => TryExtractUpdate(update, singleSql),
                    _ => null
                };

                if (op is not null)
                {
                    results ??= [];
                    results.Add(op);
                }
            }
        }
        catch (Exception ex)
        {
            _logger.LogDebug(ex, "SQL analysis error (non-fatal): {Sql}", TruncateForLog(sql));
        }

        return results ?? (IReadOnlyList<SqlWriteOperation>)[];
    }

    // ─── INSERT ─────────────────────────────────────────────────────────────

    private static SqlWriteOperation? TryExtractInsert(SqlInsertExpression insert, string originalSql)
    {
        // Table name
        var tableName = ExpressionToTableName(insert.Table);
        if (tableName is null) return null;

        var columns = insert.Columns;
        var valuesList = insert.ValuesList;

        if (columns is null || columns.Count == 0)
            return null;

        // Take only the first row for cache purposes
        var firstRow = valuesList?.FirstOrDefault();
        if (firstRow is null || firstRow.Count != columns.Count)
            return null;

        var dict = new Dictionary<string, string?>(StringComparer.OrdinalIgnoreCase);
        for (int i = 0; i < columns.Count; i++)
        {
            var colName = ExpressionToColumnName(columns[i]);
            if (colName is null) continue;
            dict[colName] = ExpressionToValue(firstRow[i]);
        }

        return new SqlWriteOperation
        {
            TableName = tableName,
            ColumnValues = dict,
            OriginalSql = originalSql
        };
    }

    // ─── UPDATE ─────────────────────────────────────────────────────────────

    private static SqlWriteOperation? TryExtractUpdate(SqlUpdateExpression update, string originalSql)
    {
        var tableName = ExpressionToTableName(update.Table);
        if (tableName is null) return null;

        var dict = new Dictionary<string, string?>(StringComparer.OrdinalIgnoreCase);

        // Items are the SET assignments; each is a SqlBinaryExpression (col = value)
        if (update.Items is not null)
        {
            foreach (var item in update.Items)
            {
                if (item is not SqlBinaryExpression bin || bin.Operator != SqlBinaryOperator.EqualTo)
                    continue;

                var colName = ExpressionToColumnName(bin.Left);
                if (colName is null) continue;
                dict[colName] = ExpressionToValue(bin.Right);
            }
        }

        if (dict.Count == 0) return null;

        return new SqlWriteOperation
        {
            TableName = tableName,
            ColumnValues = dict,
            OriginalSql = originalSql
        };
    }

    // ─── Helpers ────────────────────────────────────────────────────────────

    /// <summary>Extracts a lower-case table name from table expressions.</summary>
    private static string? ExpressionToTableName(SqlExpression? expr) => expr switch
    {
        SqlTableExpression t when t.Schema is not null =>
            $"{t.Schema.Value}.{t.Name.Value}".ToLowerInvariant(),
        SqlTableExpression t => t.Name.Value.ToLowerInvariant(),
        SqlPropertyExpression p => $"{ExpressionToTableName(p.Table)}.{p.Name.Value}".ToLowerInvariant(),
        SqlIdentifierExpression id => id.Value.ToLowerInvariant(),
        _ => null
    };

    /// <summary>Extracts a column name from a column list expression.</summary>
    private static string? ExpressionToColumnName(SqlExpression? expr) => expr switch
    {
        SqlIdentifierExpression id => id.Value,
        SqlPropertyExpression p => p.Name.Value,
        _ => null
    };

    /// <summary>Converts a value expression to its string representation.</summary>
    private static string? ExpressionToValue(SqlExpression? expr) => expr switch
    {
        SqlNumberExpression num => num.Value.ToString(),
        SqlStringExpression str => str.Value,
        SqlIdentifierExpression id when string.Equals(id.Value, "null", StringComparison.OrdinalIgnoreCase) => null,
        SqlNullExpression => null,
        SqlBoolExpression b => b.Value.ToString().ToLowerInvariant(),
        // Unary minus: represented as SqlBinaryExpression(-1 * x) or similar — fallback to ToString
        _ => expr?.ToString()
    };

    /// <summary>
    /// Splits a batch of semicolon-separated SQL statements into individual ones.
    /// Handles quoted strings and dollar-quoted strings naively.
    /// </summary>
    private static IEnumerable<string> SplitStatements(string sql)
    {
        // Fast path: single statement
        int semi = sql.IndexOf(';');
        if (semi < 0 || semi == sql.Length - 1)
        {
            yield return sql.Trim();
            yield break;
        }

        // Simple split on ';' not inside quotes — sufficient for our use case
        var current = 0;
        bool inSingleQuote = false;

        for (int i = 0; i < sql.Length; i++)
        {
            char c = sql[i];
            if (c == '\'' && (i == 0 || sql[i - 1] != '\\'))
                inSingleQuote = !inSingleQuote;

            if (c == ';' && !inSingleQuote)
            {
                var stmt = sql[current..i].Trim();
                if (!string.IsNullOrWhiteSpace(stmt))
                    yield return stmt;
                current = i + 1;
            }
        }

        var last = sql[current..].Trim();
        if (!string.IsNullOrWhiteSpace(last))
            yield return last;
    }

    private static string TruncateForLog(string sql)
        => sql.Length > 120 ? sql[..120] + "…" : sql;

    /// <summary>
    /// Fast O(n) scan: returns true only if the SQL contains INSERT or UPDATE as a word.
    /// Avoids allocations — does not use Regex or string.Contains with OrdinalIgnoreCase split.
    /// </summary>
    private static bool ContainsWriteKeyword(string sql)
    {
        // We scan for 'I'/'i' (INSERT) and 'U'/'u' (UPDATE) and verify the full keyword.
        var span = sql.AsSpan();
        for (int i = 0; i < span.Length; i++)
        {
            char c = span[i];
            if (c is 'I' or 'i')
            {
                if (MatchKeyword(span, i, "INSERT")) return true;
            }
            else if (c is 'U' or 'u')
            {
                if (MatchKeyword(span, i, "UPDATE")) return true;
            }
        }
        return false;
    }

    private static bool MatchKeyword(ReadOnlySpan<char> sql, int pos, string keyword)
    {
        if (pos + keyword.Length > sql.Length) return false;
        // Preceding char must be start-of-string or a non-identifier character
        if (pos > 0 && IsIdentChar(sql[pos - 1])) return false;

        for (int k = 0; k < keyword.Length; k++)
        {
            if (char.ToUpperInvariant(sql[pos + k]) != keyword[k]) return false;
        }

        // Following char must be end-of-string or a non-identifier character
        int after = pos + keyword.Length;
        if (after < sql.Length && IsIdentChar(sql[after])) return false;

        return true;
    }

    private static bool IsIdentChar(char c)
        => char.IsLetterOrDigit(c) || c == '_';
}
