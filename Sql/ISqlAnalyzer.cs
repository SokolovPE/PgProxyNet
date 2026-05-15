namespace PgProxyNet.Sql;

/// <summary>
/// Abstraction over SQL parsers so different DB dialects can plug in.
/// </summary>
public interface ISqlAnalyzer
{
    /// <summary>
    /// Tries to extract write operations (INSERT / UPDATE) from a SQL statement.
    /// Returns an empty list for SELECT, DDL, or unparseable SQL.
    /// </summary>
    IReadOnlyList<SqlWriteOperation> ExtractWriteOperations(string sql);
}
