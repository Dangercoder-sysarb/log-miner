using System.Data.Common;
using System.Globalization;
using System.Text.RegularExpressions;
using Npgsql;

namespace LogMiner.Postgres;

/// <summary>
/// Where the Postgres sink writes and how. The service reads it from LogMiner:Sink:Postgres (appsettings.json, or the environment variables
/// LogMiner__Sink__Postgres__*): one whole <c>ConnectionString</c>, or its parts (<c>Host</c>, <c>Port</c>, <c>Database</c>, <c>User</c>,
/// <c>Password</c>, <c>SslMode</c>, ...), never both, as LogMiner:Sql. Empty values count as not set: a template with empty secrets changes nothing.
/// </summary>
public sealed partial class PostgresSinkOptions
{
    /// <summary>Prefix of the environment variables (and the configuration section's path, with ':' for '__').</summary>
    public const string EnvironmentPrefix = "LogMiner__Sink__Postgres__";

    /// <summary>The Npgsql connection string the sink uses (built from the parts, or as it was given, with an application name, the pool's size and
    /// the defaults that keep a call from hanging or reading a standby, unless it says otherwise).</summary>
    public required string ConnectionString { get; init; }
    /// <summary>The miner the schema belongs to (its <c>LogMiner:ServerName</c>, unless set): receipts go by the name of a stream, which two miners
    /// may both have, so one schema holds the streams of one miner. Recorded in the destination's row when it is made; a schema of another is refused.</summary>
    public required string Owner { get; init; }
    /// <summary>The schema of the tables (lower case letters, digits and '_', as Postgres folds names that are not quoted).</summary>
    public string Schema { get; init; } = "logminer";
    /// <summary>Create the schema and the tables when they are missing. What exists is never changed.</summary>
    public bool ManageSchema { get; init; } = true;
    /// <summary>The largest payload the sink takes; larger events come with their largest values marked as unavailable.</summary>
    public long MaxPayloadBytes { get; init; } = 64L * 1024 * 1024;
    /// <summary>Accept a Postgres that acknowledges commits it may lose in a crash (synchronous_commit or fsync off).</summary>
    public bool AllowUndurableCommits { get; init; }
    /// <summary>Transactions at a time (each on its own pooled connection); further calls wait in turn.</summary>
    public int MaxConnections { get; init; } = 16;

    private const string P = EnvironmentPrefix;

    /// <summary>What the parts set themselves, so <c>Options</c> must not.</summary>
    private static readonly string[] Parts = ["Host", "Port", "Database", "User", "Password", "SslMode", "RootCertificate", "ClientCertificate", "ClientKey", "ConnectTimeoutSeconds", "Options"];

    [GeneratedRegex("^[a-z_][a-z0-9_]{0,62}$", RegexOptions.CultureInvariant)]
    private static partial Regex SchemaName();

    /// <summary>
    /// Reads and checks the settings by name ("Host", "Schema", ...). Throws an <see cref="ArgumentException"/> that names the environment variable
    /// when something is wrong, never with a secret; a file is checked to be there, so a missing Secret shows at start, not at the first connection.
    /// <paramref name="owner"/> is the miner's name when the settings name no <c>Owner</c> (the service's <c>LogMiner:ServerName</c>).
    /// </summary>
    public static PostgresSinkOptions Read(Func<string, string?> setting, string? owner = null)
    {
        ArgumentNullException.ThrowIfNull(setting);
        string? Get(string key) => setting(key) is { } v && !string.IsNullOrWhiteSpace(v) ? v : null;
        string? Text(string key) => Get(key)?.Trim();
        string? File(string key)
        {
            if (Text(key) is not { } path) return null;
            return System.IO.File.Exists(path) ? path : throw new ArgumentException($"{P}{key}: the file {path} is not there (is the Secret mounted?)");
        }
        int? Number(string key, int min, int max)
        {
            if (Text(key) is not { } v) return null;
            return int.TryParse(v, NumberStyles.Integer, CultureInfo.InvariantCulture, out var n) && n >= min && n <= max ? n
                : throw new ArgumentException($"{P}{key}: '{v}' is not a whole number from {min} to {max}");
        }
        bool? Flag(string key) => Text(key) is not { } v ? null : bool.TryParse(v, out var b) ? b : throw new ArgumentException($"{P}{key}: '{v}' is neither true nor false");

        var defaults = new PostgresSinkOptions { ConnectionString = "", Owner = "" };
        var schema = Text("Schema") ?? defaults.Schema;
        if (!SchemaName().IsMatch(schema))
            throw new ArgumentException($"{P}Schema: '{schema}' is not a plain lower-case name (letters a-z, digits and '_', at most 63, not beginning with a digit)");
        var maxPayload = defaults.MaxPayloadBytes;
        if (Text("MaxPayloadBytes") is { } m && !(long.TryParse(m, NumberStyles.Integer, CultureInfo.InvariantCulture, out maxPayload) && maxPayload >= 1024 && maxPayload <= MaxPayloadLimit))
            throw new ArgumentException($"{P}MaxPayloadBytes: '{m}' is not a number of bytes from 1024 to {MaxPayloadLimit} (256 MiB)");
        var maxConnections = Number("MaxConnections", 1, 1000) ?? defaults.MaxConnections;

        NpgsqlConnectionStringBuilder b;
        string given; // the keywords the connection string (or Options) sets itself: the defaults below leave them as they are
        string what;
        var parts = Parts.Where(k => Get(k) is not null).ToList();
        if (Get("ConnectionString") is { } whole)
        {
            if (parts.Count > 0)
                throw new ArgumentException($"{P}ConnectionString and {string.Join(", ", parts.Select(k => P + k))} are both set: use the one or the other");
            try { b = new NpgsqlConnectionStringBuilder(whole); }
            // its message would name what it took for a keyword, which may be a piece of a password that holds a ';'
            catch (Exception ex) when (ex is ArgumentException or FormatException or InvalidOperationException or KeyNotFoundException)
            {
                throw new ArgumentException($"{P}ConnectionString is not a valid Npgsql connection string (Keyword=value pairs separated by ';'; a value with ';', '=' or quotes in it is quoted)");
            }
            if (string.IsNullOrWhiteSpace(b.Host)) throw new ArgumentException($"{P}ConnectionString names no Host");
            (given, what) = (whole, $"{P}ConnectionString");
            // as the parts: encrypted, and the server's certificate checked, unless it says otherwise
            if (!Says(given, "sslmode")) b.SslMode = SslMode.VerifyFull;
        }
        else
        {
            if (parts.Count == 0)
                throw new ArgumentException($"no Postgres is configured: set {P}Host (with {P}Database, {P}User and {P}Password), or {P}ConnectionString");
            if (Text("Host") is not { } host) throw new ArgumentException($"{P}Host is not set, but {string.Join(", ", parts.Select(k => P + k))} is");
            if (Get("Password") is not null && Text("User") is null) throw new ArgumentException($"{P}Password is set without {P}User");
            try { b = new NpgsqlConnectionStringBuilder(Get("Options") ?? ""); }
            // Options holds no secret (they have settings of their own): its message helps
            catch (Exception ex) when (ex is ArgumentException or FormatException or InvalidOperationException or KeyNotFoundException)
            {
                throw new ArgumentException($"{P}Options is not a valid Npgsql connection string: {ex.Message}", ex);
            }
            (given, what) = (Get("Options") ?? "", $"{P}Options");
            var fresh = new NpgsqlConnectionStringBuilder();
            var owned = new (bool Set, string Keyword, string Setting)[]
            {
                (b.Host is not null, "Host", "Host"), (b.Port != fresh.Port, "Port", "Port"), (b.Database is not null, "Database", "Database"),
                (b.Username is not null, "Username", "User"), (b.Password is not null, "Password", "Password"), (b.SslMode != fresh.SslMode, "SSL Mode", "SslMode"),
                (b.RootCertificate is not null, "Root Certificate", "RootCertificate"), (b.SslCertificate is not null, "SSL Certificate", "ClientCertificate"),
                (b.SslKey is not null, "SSL Key", "ClientKey"), (b.Timeout != fresh.Timeout, "Timeout", "ConnectTimeoutSeconds"),
            };
            if (owned.FirstOrDefault(o => o.Set) is { Set: true } own)
                throw new ArgumentException($"{P}Options must not set '{own.Keyword}': use {P}{own.Setting}");
            b.Host = host;
            b.Port = Number("Port", 1, 65535) ?? 5432;
            if (Text("Database") is { } database) b.Database = database;
            if (Text("User") is { } user) b.Username = user;
            if (Get("Password") is { } password) b.Password = password;
            if (Text("SslMode") is { } mode)
            {
                b.SslMode = Enum.TryParse<SslMode>(mode, ignoreCase: true, out var parsed) && Enum.IsDefined(parsed) && !int.TryParse(mode, out _)
                    ? parsed : throw new ArgumentException($"{P}SslMode: '{mode}' is not one of {string.Join(", ", Enum.GetNames<SslMode>())}");
            }
            else b.SslMode = SslMode.VerifyFull; // as LogMiner:Sql: encrypted, and the server's certificate checked, unless set otherwise
            if (File("RootCertificate") is { } ca) b.RootCertificate = ca;
            if (File("ClientCertificate") is { } cert) b.SslCertificate = cert;
            if (File("ClientKey") is { } key) b.SslKey = key;
            if (b.SslMode == SslMode.Disable && (b.RootCertificate ?? b.SslCertificate) is not null)
                throw new ArgumentException($"{P}SslMode is Disable, but a certificate is set");
            b.Timeout = Number("ConnectTimeoutSeconds", 1, 1024) ?? 15;
        }
        // every statement but COMMIT is bounded by the command timeout (COMMIT is never cancelled: PostgresSink.CommitAsync): without one, a call on a
        // connection that went silent, and the audit, would wait for ever
        if (b.CommandTimeout == 0)
            throw new ArgumentException($"{what} sets Command Timeout=0 (no limit): a call or the audit on a connection that went silent would never end; give it a number of seconds (Npgsql's default: 30)");
        // with several hosts, the primary: the audit and the verification must not read a standby that lags (and writes fail on one). With one host
        // Npgsql takes no Target Session Attributes; the sink's start writes, which a standby refuses.
        if (!Says(given, "targetsessionattributes") && b.Host!.Contains(',', StringComparison.Ordinal)) b.TargetSessionAttributes = "read-write";
        // COMMIT waits without a timeout: a network that went away without a word is noticed by TCP (after 30 s of silence, probes 10 s apart, as
        // many as the system sends: 9 on Linux, 10 on Windows)
        if (!Says(given, "tcpkeepalive") && !Says(given, "tcpkeepalivetime") && !Says(given, "tcpkeepaliveinterval"))
            (b.TcpKeepAlive, b.TcpKeepAliveTime, b.TcpKeepAliveInterval) = (true, 30, 10);
        var miner = Text("Owner") ?? (string.IsNullOrWhiteSpace(owner) ? null : owner.Trim())
            ?? throw new ArgumentException($"the miner the schema belongs to is not known: set LogMiner__ServerName (the miner's name), or {P}Owner");
        if (string.IsNullOrEmpty(b.ApplicationName)) b.ApplicationName = "logminer";
        // one connection per transaction at a time, and calls wait in the sink, never for the pool; two more for the audit and the start
        b.MaxPoolSize = maxConnections + 2;
        if (b.MinPoolSize > b.MaxPoolSize) b.MinPoolSize = b.MaxPoolSize;
        return new PostgresSinkOptions
        {
            ConnectionString = b.ConnectionString,
            Owner = miner,
            Schema = schema,
            ManageSchema = Flag("ManageSchema") ?? defaults.ManageSchema,
            MaxPayloadBytes = maxPayload,
            AllowUndurableCommits = Flag("AllowUndurableCommits") ?? defaults.AllowUndurableCommits,
            MaxConnections = maxConnections,
        };
    }

    /// <summary>A bytea holds up to 1 GB and a call's payloads travel in parameters of at most <see cref="PostgresSink.ChunkBytes"/>: far below both.</summary>
    public const long MaxPayloadLimit = 256L * 1024 * 1024;

    /// <summary>Does the connection string name the keyword (in any of its spellings: "SSL Mode", "SslMode", "sslmode")? Npgsql's builder cannot tell a
    /// value given from its default; the plain builder keeps the keywords as given.</summary>
    private static bool Says(string connectionString, string keyword) =>
        new DbConnectionStringBuilder { ConnectionString = connectionString }.Keys.Cast<string>()
            .Any(k => string.Equals(k.Replace(" ", "", StringComparison.Ordinal), keyword, StringComparison.OrdinalIgnoreCase));

    /// <summary>For the log: where, as whom, how it is encrypted and the schema, without the password.</summary>
    public string Describe()
    {
        var b = new NpgsqlConnectionStringBuilder(ConnectionString);
        var who = string.IsNullOrEmpty(b.Username) ? "as the process's user" : $"as user '{b.Username}'";
        var tls = b.SslMode switch
        {
            SslMode.Disable => "NOT encrypted",
            SslMode.Allow or SslMode.Prefer => $"SslMode {b.SslMode}: encrypted only if the server offers it, server certificate NOT checked",
            SslMode.Require => "encrypted, server certificate NOT checked",
            SslMode.VerifyCA => "encrypted, server certificate checked (not its name)",
            _ => "encrypted, server certificate and name checked",
        };
        if (!string.IsNullOrEmpty(b.RootCertificate)) tls += $", CA {b.RootCertificate}";
        if (!string.IsNullOrEmpty(b.SslCertificate)) tls += $", client certificate {b.SslCertificate}";
        var database = string.IsNullOrEmpty(b.Database) ? "(the user's database)" : b.Database;
        return $"{b.Host}:{b.Port.ToString(CultureInfo.InvariantCulture)}/{database} {who}, {tls}; schema {Schema} of {Owner}{(ManageSchema ? "" : " (not managed)")}{(AllowUndurableCommits ? "; commits that are not durable are accepted" : "")}";
    }
}
