using System.Buffers;
using System.Text;

namespace PgProxyNet.Protocol;

/// <summary>
/// Scans a raw PostgreSQL frontend wire-protocol buffer for Query ('Q') and Parse ('P')
/// messages and extracts the SQL strings inside them.
///
/// Works directly on <see cref="Span{T}"/> — zero heap allocations except for the
/// returned SQL strings themselves (and only when a write keyword is present).
/// </summary>
public static class PgMessageReader
{
    // SIMD-accelerated search for any byte that could begin INSERT or UPDATE.
    // SearchValues is allocated once and reused; IndexOfAny(SearchValues) uses AVX2/SSE on x64.
    private static readonly SearchValues<byte> WriteKeywordBytes =
        SearchValues.Create([(byte)'I', (byte)'i', (byte)'U', (byte)'u']);

    /// <summary>
    /// Scans <paramref name="buf"/>[0..<paramref name="length"/>] for Q/P messages and
    /// returns any SQL strings that contain a write keyword, or <c>null</c> if none found.
    /// Returning null avoids allocating a <see cref="List{T}"/> on the (common) empty path.
    /// </summary>
    public static List<string>? ExtractSqlStatements(byte[] buf, int length)
    {
        var span = buf.AsSpan(0, length);

        // Buffer-level pre-check: if there is no 'I', 'i', 'U', or 'u' byte anywhere in
        // the buffer there can be no INSERT/UPDATE — skip all message parsing entirely.
        // IndexOfAny(SearchValues) uses SIMD on x64 and is extremely fast.
        if (span.IndexOfAny(WriteKeywordBytes) < 0)
            return null;

        List<string>? results = null;
        int pos = 0;

        while (pos + 5 <= length) // 1 type byte + 4 length bytes minimum
        {
            byte msgType = span[pos];

            if (!IsKnownFrontendMessage(msgType))
                break; // startup / SSL negotiation — stop scanning

            // Big-endian length field (includes itself, excludes type byte)
            int msgLen = (span[pos + 1] << 24) | (span[pos + 2] << 16) |
                         (span[pos + 3] << 8)  |  span[pos + 4];
            int bodyLen = msgLen - 4;

            if (bodyLen < 0 || pos + 5 + bodyLen > length)
                break; // incomplete message

            if (msgType is (byte)'Q' or (byte)'P')
            {
                var body = span.Slice(pos + 5, bodyLen);

                // For Parse ('P'): skip the statement name (first \0-terminated string)
                // body layout: [name\0][sql\0][int16 nparams][param OIDs…]
                var sqlSpan = msgType == (byte)'P' ? SkipFirstCString(body) : body;

                if (!sqlSpan.IsEmpty)
                {
                    // Find the null terminator of the SQL string
                    int nullIdx = sqlSpan.IndexOf((byte)0);
                    var sqlBytes = nullIdx >= 0 ? sqlSpan[..nullIdx] : sqlSpan;

                    if (!sqlBytes.IsEmpty &&
                        sqlBytes.IndexOfAny(WriteKeywordBytes) >= 0)
                    {
                        // Only allocate the string if the write-keyword bytes are present
                        results ??= new List<string>(2);
                        results.Add(Encoding.UTF8.GetString(sqlBytes));
                    }
                }
            }

            pos += 1 + 4 + bodyLen; // type + length field + body
        }

        return results;
    }

    /// <summary>
    /// Returns the slice of <paramref name="body"/> after the first null-terminated string.
    /// </summary>
    private static ReadOnlySpan<byte> SkipFirstCString(ReadOnlySpan<byte> body)
    {
        int nullIdx = body.IndexOf((byte)0);
        if (nullIdx < 0 || nullIdx + 1 >= body.Length)
            return ReadOnlySpan<byte>.Empty;
        return body[(nullIdx + 1)..];
    }

    private static bool IsKnownFrontendMessage(byte b) => b is
        (byte)'Q' or (byte)'P' or (byte)'B' or (byte)'E' or
        (byte)'D' or (byte)'S' or (byte)'C' or (byte)'H' or
        (byte)'X' or (byte)'p' or (byte)'d' or (byte)'c' or (byte)'f';
}
