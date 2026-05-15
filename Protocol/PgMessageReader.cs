using System.Buffers;
using System.Buffers.Binary;
using System.Text;

namespace PgProxyNet.Protocol;

/// <summary>
/// Reads PostgreSQL frontend wire-protocol messages from a buffer.
/// Stateless — each call processes whatever is available in the buffer.
/// </summary>
public static class PgMessageReader
{
    // The startup message has no leading byte-type prefix; all subsequent messages do.
    // We detect SQL only in Query ('Q') and Parse ('P') messages.

    /// <summary>
    /// Scans <paramref name="buffer"/> for complete frontend messages, extracts any
    /// SQL strings found in Query and Parse messages, and returns them.
    /// The buffer is NOT consumed — the caller is responsible for forwarding/flushing.
    /// </summary>
    public static List<string> ExtractSqlStatements(ReadOnlySequence<byte> buffer)
    {
        var results = new List<string>();
        var reader = new SequenceReader<byte>(buffer);

        while (reader.Remaining >= 5) // 1 type + 4 length
        {
            // Peek at message type
            if (!reader.TryPeek(out byte msgTypeByte))
                break;

            // Startup/SSL messages are large and lack a type byte — stop if unknown type
            if (!IsKnownFrontendMessage(msgTypeByte))
                break;

            // Read type byte
            reader.Advance(1);

            // Read 4-byte big-endian length (includes itself but NOT the type byte)
            if (reader.Remaining < 4)
            {
                reader.Rewind(1);
                break;
            }

            // Read length (4 bytes) without stackalloc in iterator
            if (!reader.TryRead(out byte b0) ||
                !reader.TryRead(out byte b1) ||
                !reader.TryRead(out byte b2) ||
                !reader.TryRead(out byte b3))
            {
                reader.Rewind(1);
                break;
            }

            int msgLen = (b0 << 24) | (b1 << 16) | (b2 << 8) | b3;
            int bodyLen = msgLen - 4; // length field includes itself

            if (bodyLen < 0 || reader.Remaining < bodyLen)
            {
                // Incomplete message — stop
                break;
            }

            var msgType = (PgFrontendMessageType)msgTypeByte;

            if (msgType is PgFrontendMessageType.Query or PgFrontendMessageType.Parse)
            {
                var bodySlice = buffer.Slice(reader.Position, bodyLen);

                string? sql;
                if (msgType == PgFrontendMessageType.Query)
                {
                    // Query body: [sql\0]
                    sql = ExtractNullTerminatedString(bodySlice);
                }
                else
                {
                    // Parse body: [statement-name\0][sql\0][int16 param-count][param OIDs...]
                    // Skip the statement name (first null-terminated string), then read SQL.
                    sql = ExtractSecondNullTerminatedString(bodySlice);
                }

                if (!string.IsNullOrWhiteSpace(sql))
                    results.Add(sql);
            }

            reader.Advance(bodyLen);
        }

        return results;
    }

    private static string? ExtractNullTerminatedString(ReadOnlySequence<byte> slice)
    {
        // Find the null terminator
        var nullPos = slice.PositionOf((byte)0);
        if (nullPos == null)
            return null;

        var strSlice = slice.Slice(0, nullPos.Value);
        if (strSlice.Length == 0)
            return null;

        if (strSlice.IsSingleSegment)
            return Encoding.UTF8.GetString(strSlice.FirstSpan);

        // Multi-segment path (rare)
        byte[] rented = ArrayPool<byte>.Shared.Rent((int)strSlice.Length);
        try
        {
            strSlice.CopyTo(rented);
            return Encoding.UTF8.GetString(rented, 0, (int)strSlice.Length);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rented);
        }
    }

    /// <summary>
    /// Skips the first null-terminated string in <paramref name="slice"/> and returns the second one.
    /// Used for Parse messages whose body is: [name\0][sql\0][params…]
    /// </summary>
    private static string? ExtractSecondNullTerminatedString(ReadOnlySequence<byte> slice)
    {
        // Find end of the first string (statement name, usually empty → just \0)
        var firstNull = slice.PositionOf((byte)0);
        if (firstNull == null)
            return null;

        // Advance past the null terminator of the name
        var afterName = slice.GetPosition(1, firstNull.Value);
        if (slice.End.Equals(afterName))
            return null;

        var remainder = slice.Slice(afterName);
        return ExtractNullTerminatedString(remainder);
    }

    private static bool IsKnownFrontendMessage(byte b) => b is
        (byte)'Q' or (byte)'P' or (byte)'B' or (byte)'E' or
        (byte)'D' or (byte)'S' or (byte)'C' or (byte)'H' or
        (byte)'X' or (byte)'p' or (byte)'d' or (byte)'c' or (byte)'f';
}
