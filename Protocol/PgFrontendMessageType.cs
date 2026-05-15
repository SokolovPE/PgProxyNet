namespace PgProxyNet.Protocol;

/// <summary>
/// PostgreSQL frontend (client→server) message types.
/// https://www.postgresql.org/docs/current/protocol-message-formats.html
/// </summary>
public enum PgFrontendMessageType : byte
{
    /// <summary>Simple Query — contains a SQL string.</summary>
    Query = (byte)'Q',

    /// <summary>Extended query — Parse (named statement preparation).</summary>
    Parse = (byte)'P',

    /// <summary>Extended query — Bind parameters to a portal.</summary>
    Bind = (byte)'B',

    /// <summary>Extended query — Execute a portal.</summary>
    Execute = (byte)'E',

    /// <summary>Describe a statement or portal.</summary>
    Describe = (byte)'D',

    /// <summary>Sync — end of extended query sequence.</summary>
    Sync = (byte)'S',

    /// <summary>Close a statement or portal.</summary>
    Close = (byte)'C',

    /// <summary>Flush output buffer.</summary>
    Flush = (byte)'H',

    /// <summary>Terminate the session.</summary>
    Terminate = (byte)'X',

    /// <summary>Password / SASL response.</summary>
    PasswordMessage = (byte)'p',

    /// <summary>Copy data from client.</summary>
    CopyData = (byte)'d',

    /// <summary>Copy-done signal.</summary>
    CopyDone = (byte)'c',

    /// <summary>Copy-fail signal.</summary>
    CopyFail = (byte)'f',
}
