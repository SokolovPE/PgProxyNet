namespace PgProxyNet.Sql;

/// <summary>
/// Represents a single write operation parsed from SQL that may need to be cached.
/// </summary>
public sealed class SqlWriteOperation
{
    /// <summary>The table being written to (lower-case, schema-qualified if present).</summary>
    public required string TableName { get; init; }

    /// <summary>Column→value pairs extracted from the statement.</summary>
    public required IReadOnlyDictionary<string, string?> ColumnValues { get; init; }

    /// <summary>The original SQL text (for logging/debugging).</summary>
    public required string OriginalSql { get; init; }
}
