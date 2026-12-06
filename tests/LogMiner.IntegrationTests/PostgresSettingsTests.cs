using LogMiner.Hosting;
using LogMiner.Postgres;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Xunit;

namespace LogMiner.IntegrationTests;

/// <summary>How the Postgres sink is configured (a container: LogMiner__Sink__Postgres__* environment variables). No server is needed.</summary>
public sealed class PostgresSettingsTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("lm-pgcfg-").FullName;

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch (IOException) { }
    }

    /// <summary>The settings read as the provider reads them, with a miner's name ("it") unless they set Owner.</summary>
    private static PostgresSinkOptions Read(params (string Key, string Value)[] settings) =>
        PostgresSinkOptions.Read(k => settings.Where(s => s.Key == k).Select(s => s.Value).FirstOrDefault() ?? (k == "Owner" ? "it" : null));

    /// <summary>The provider as the service makes it (registered by its type: the service's configuration comes in through DI).</summary>
    private static ISinkProvider Provider(IConfiguration config) =>
        new ServiceCollection().AddSingleton(config).AddSingleton<ISinkProvider, PostgresSinkProvider>().BuildServiceProvider().GetRequiredService<ISinkProvider>();

    private static string Problem(params (string Key, string Value)[] settings) => Assert.Throws<ArgumentException>(() => Read(settings)).Message;

    private string Pem(string name)
    {
        var path = Path.Combine(_dir, name);
        File.WriteAllText(path, "-----BEGIN CERTIFICATE-----\n-----END CERTIFICATE-----\n");
        return path;
    }

    [Fact]
    public void Parts_make_an_encrypted_checked_connection()
    {
        var o = Read(("Host", "pg01.example.internal"), ("Port", "6432"), ("Database", "cdc"), ("User", "logminer"), ("Password", "p;w'=\"x"));
        var b = new NpgsqlConnectionStringBuilder(o.ConnectionString);
        Assert.Equal(("pg01.example.internal", 6432, "cdc", "logminer", "p;w'=\"x"), (b.Host, b.Port, b.Database, b.Username, b.Password));
        Assert.Equal(SslMode.VerifyFull, b.SslMode);
        Assert.Equal(("logminer", 18, 15), (b.ApplicationName, b.MaxPoolSize, b.Timeout)); // 16 transactions at a time, and the audit's
        Assert.Equal(("logminer", true, 64L * 1024 * 1024, false, 16), (o.Schema, o.ManageSchema, o.MaxPayloadBytes, o.AllowUndurableCommits, o.MaxConnections));
    }

    [Fact]
    public void A_connection_string_is_taken_as_it_is()
    {
        var o = Read(("ConnectionString", "Host=a,b;Username=u;Password=pw;Database=d;Application Name=mine;Keepalive=30;SSL Mode=Prefer"), ("Host", " "), ("MaxConnections", "4"), ("Schema", "cdc_1"));
        var b = new NpgsqlConnectionStringBuilder(o.ConnectionString);
        Assert.Equal(("a,b", "mine", 30, 6, SslMode.Prefer), (b.Host, b.ApplicationName, b.KeepAlive, b.MaxPoolSize, b.SslMode));
        Assert.Equal("cdc_1", o.Schema);
    }

    /// <summary>A whole connection string that does not say how to encrypt gets what the parts get: encrypted, the certificate and its name checked
    /// (Npgsql's own default, Prefer, checks no certificate and falls back to no encryption).</summary>
    [Fact]
    public void A_connection_string_without_SslMode_is_encrypted_and_checked()
    {
        SslMode Mode(string cs) => new NpgsqlConnectionStringBuilder(Read(("ConnectionString", cs)).ConnectionString).SslMode;
        Assert.Equal(SslMode.VerifyFull, Mode("Host=h;Username=u;Password=p"));
        Assert.Equal(SslMode.Prefer, Mode("Host=h;Username=u;Password=p;SSL Mode=Prefer"));
        Assert.Equal(SslMode.Disable, Mode("Host=h;sslmode=disable"));
        Assert.Equal(SslMode.Require, Mode("Host=h;SslMode=Require"));
        Assert.Contains("certificate and name checked", Read(("ConnectionString", "Host=h")).Describe(), StringComparison.Ordinal);
    }

    /// <summary>With several hosts the sink connects to the primary, unless it says otherwise: the audit and the verification must not read a standby
    /// that lags (it would take the lag for a destination that went back).</summary>
    [Fact]
    public async Task Several_hosts_mean_the_primary()
    {
        string? Target(params (string Key, string Value)[] settings) => new NpgsqlConnectionStringBuilder(Read(settings).ConnectionString).TargetSessionAttributes;
        Assert.Equal("read-write", Target(("ConnectionString", "Host=pg1,pg2;Username=u")));
        Assert.Equal("read-write", Target(("Host", "pg1,pg2")));
        Assert.Equal("primary", Target(("ConnectionString", "Host=pg1,pg2;Target Session Attributes=primary")));
        Assert.Equal("prefer-standby", Target(("Host", "pg1,pg2"), ("Options", "Target Session Attributes=prefer-standby")));
        Assert.Null(Target(("Host", "pg1"))); // Npgsql takes none with one host (and a standby refuses the start's write)
        await using (new PostgresSink(Read(("ConnectionString", "Host=pg1;Username=u")))) { } // and the data source is made without complaint
        await using (new PostgresSink(Read(("Host", "pg1,pg2")))) { }
    }

    /// <summary>Every statement but COMMIT is bounded by the command timeout: 0 (no limit) would let a call on a connection that went silent, or the audit,
    /// wait for ever. COMMIT waits without one; a network that went away is noticed by TCP keepalive, on unless it is set.</summary>
    [Fact]
    public void No_limit_on_a_statement_is_refused_and_TCP_keepalive_is_on()
    {
        Assert.Contains("Command Timeout=0", Problem(("ConnectionString", "Host=h;Command Timeout=0")), StringComparison.Ordinal);
        Assert.Contains("LogMiner__Sink__Postgres__Options sets Command Timeout=0", Problem(("Host", "h"), ("Options", "CommandTimeout=0")), StringComparison.Ordinal);
        Assert.Equal(60, new NpgsqlConnectionStringBuilder(Read(("ConnectionString", "Host=h;Command Timeout=60")).ConnectionString).CommandTimeout);
        var b = new NpgsqlConnectionStringBuilder(Read(("Host", "h")).ConnectionString);
        Assert.Equal((true, 30, 10, 30), (b.TcpKeepAlive, b.TcpKeepAliveTime, b.TcpKeepAliveInterval, b.CommandTimeout));
        b = new NpgsqlConnectionStringBuilder(Read(("ConnectionString", "Host=h;Tcp Keepalive=false")).ConnectionString);
        Assert.Equal((false, 0), (b.TcpKeepAlive, b.TcpKeepAliveTime));
        b = new NpgsqlConnectionStringBuilder(Read(("Host", "h"), ("Options", "Tcp Keepalive Time=5;Tcp Keepalive Interval=1")).ConnectionString);
        Assert.Equal((5, 1), (b.TcpKeepAliveTime, b.TcpKeepAliveInterval));
    }

    /// <summary>The schema belongs to the miner the service names (LogMiner:ServerName), unless Owner says otherwise; the log line says whose it is.</summary>
    [Fact]
    public void The_schema_belongs_to_the_miner_the_service_names()
    {
        IConfiguration Config(params (string Key, string Value)[] settings) =>
            new ConfigurationBuilder().AddInMemoryCollection(settings.Select(s => new KeyValuePair<string, string?>(s.Key, s.Value))).Build();
        var section = "LogMiner:Sink:Postgres";
        var named = Config(("LogMiner:ServerName", "sql-a"), ("LogMiner:Sink:Postgres:Host", "h"));
        Assert.EndsWith("schema logminer of sql-a", Provider(named).Describe(named.GetSection(section)), StringComparison.Ordinal);
        var owner = Config(("LogMiner:ServerName", "sql-a"), ("LogMiner:Sink:Postgres:Host", "h"), ("LogMiner:Sink:Postgres:Owner", "cdc-a"));
        Assert.EndsWith("schema logminer of cdc-a", Provider(owner).Describe(owner.GetSection(section)), StringComparison.Ordinal);
        var nameless = Config(("LogMiner:Sink:Postgres:Host", "h"));
        if (OperatingSystem.IsWindows()) // as the SQL Server source: the machine's name when none is set
            Assert.EndsWith($"schema logminer of {Environment.MachineName}", Provider(nameless).Describe(nameless.GetSection(section)), StringComparison.Ordinal);
        else Assert.Contains("LogMiner__ServerName", Provider(nameless).Problem(nameless.GetSection(section)), StringComparison.Ordinal);
        Assert.Contains("LogMiner__Sink__Postgres__Owner", Assert.Throws<ArgumentException>(() => PostgresSinkOptions.Read(k => k == "Host" ? "h" : null)).Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Options_keep_other_keywords_and_refuse_the_parts_own()
    {
        var b = new NpgsqlConnectionStringBuilder(Read(("Host", "h"), ("Options", "Keepalive=30;Target Session Attributes=primary")).ConnectionString);
        Assert.Equal((30, "primary"), (b.KeepAlive, b.TargetSessionAttributes));
        Assert.Contains("must not set 'Password'", Problem(("Host", "h"), ("Options", "Password=x")), StringComparison.Ordinal);
        Assert.Contains("LogMiner__Sink__Postgres__SslMode", Problem(("Host", "h"), ("Options", "sslmode=disable")), StringComparison.Ordinal);
        Assert.Contains("LogMiner__Sink__Postgres__Port", Problem(("Host", "h"), ("Options", "Port=1")), StringComparison.Ordinal);
    }

    [Fact]
    public void Wrong_settings_name_the_variable()
    {
        Assert.Contains("are both set", Problem(("ConnectionString", "Host=h"), ("Host", "h"), ("Password", "x")), StringComparison.Ordinal);
        Assert.Contains("no Postgres is configured", Problem(), StringComparison.Ordinal);
        Assert.Contains("LogMiner__Sink__Postgres__Host is not set", Problem(("User", "u")), StringComparison.Ordinal);
        Assert.Contains("Password is set without", Problem(("Host", "h"), ("Password", "x")), StringComparison.Ordinal);
        Assert.Contains("names no Host", Problem(("ConnectionString", "Username=u")), StringComparison.Ordinal);
        Assert.Contains("LogMiner__Sink__Postgres__Port", Problem(("Host", "h"), ("Port", "70000")), StringComparison.Ordinal);
        Assert.Contains("SslMode", Problem(("Host", "h"), ("SslMode", "Sometimes")), StringComparison.Ordinal);
        Assert.Contains("SslMode", Problem(("Host", "h"), ("SslMode", "1")), StringComparison.Ordinal);
        Assert.Equal(SslMode.VerifyCA, new NpgsqlConnectionStringBuilder(Read(("Host", "h"), ("SslMode", "verifyca")).ConnectionString).SslMode);
        foreach (var schema in new[] { "Bad-Name", "1abc", "Upper", new string('a', 64), "a b" })
            Assert.Contains("LogMiner__Sink__Postgres__Schema", Problem(("Host", "h"), ("Schema", schema)), StringComparison.Ordinal);
        foreach (var bytes in new[] { "10", "1073741824", "x" })
            Assert.Contains("MaxPayloadBytes", Problem(("Host", "h"), ("MaxPayloadBytes", bytes)), StringComparison.Ordinal);
        Assert.Equal(1048576, Read(("Host", "h"), ("MaxPayloadBytes", "1048576")).MaxPayloadBytes);
        foreach (var n in new[] { "0", "1001", "x" })
            Assert.Contains("MaxConnections", Problem(("Host", "h"), ("MaxConnections", n)), StringComparison.Ordinal);
        Assert.Contains("ManageSchema", Problem(("Host", "h"), ("ManageSchema", "yes")), StringComparison.Ordinal);
        Assert.Contains("AllowUndurableCommits", Problem(("Host", "h"), ("AllowUndurableCommits", "1")), StringComparison.Ordinal);
        Assert.Contains("is not there (is the Secret mounted?)", Problem(("Host", "h"), ("RootCertificate", Path.Combine(_dir, "missing.pem"))), StringComparison.Ordinal);
        Assert.Contains("SslMode is Disable", Problem(("Host", "h"), ("SslMode", "Disable"), ("RootCertificate", Pem("ca.pem"))), StringComparison.Ordinal);
    }

    /// <summary>The log line and the problems never hold a secret, not even a piece of a password that a ';' cut into a keyword.</summary>
    [Fact]
    public void Nothing_said_holds_a_secret()
    {
        var parts = Read(("Host", "h"), ("User", "u"), ("Password", "Pa55-word-PARTS"), ("SslMode", "Require"));
        Assert.DoesNotContain("Pa55", parts.Describe(), StringComparison.Ordinal);
        Assert.Contains("as user 'u'", parts.Describe(), StringComparison.Ordinal);
        Assert.Contains("server certificate NOT checked", parts.Describe(), StringComparison.Ordinal);
        var whole = Read(("ConnectionString", "Host=h;Username=u;Password=Pa55-word-WHOLE;SSL Mode=Disable"));
        Assert.DoesNotContain("Pa55", whole.Describe(), StringComparison.Ordinal);
        Assert.Contains("NOT encrypted", whole.Describe(), StringComparison.Ordinal);
        foreach (var bad in new[] { "Host=h;Password=Pa55;word=SECRET", "Host=h;Password='Pa55word" })
        {
            var problem = Problem(("ConnectionString", bad));
            Assert.DoesNotContain("Pa55", problem, StringComparison.Ordinal);
            Assert.DoesNotContain("word", problem.Replace("keyword", "", StringComparison.Ordinal).Replace("Keyword", "", StringComparison.Ordinal), StringComparison.Ordinal);
        }
    }

    /// <summary>As the service sees it: the section LogMiner:Sink:Postgres, checked without touching the destination.</summary>
    [Fact]
    public void The_provider_checks_the_section_without_connecting()
    {
        var config = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["LogMiner:ServerName"] = "sql-a",
            ["LogMiner:Sink:Postgres:Host"] = "127.0.0.1", ["LogMiner:Sink:Postgres:Port"] = "1", ["LogMiner:Sink:Postgres:User"] = "u", ["LogMiner:Sink:Postgres:Password"] = "Pa55",
            ["LogMiner:Sink:Postgres:SslMode"] = "Disable", ["LogMiner:Sink:Bad:Port"] = "x",
        }).Build();
        var provider = Provider(config);
        Assert.Equal("postgres", provider.Type);
        Assert.Null(provider.Problem(config.GetSection("LogMiner:Sink:Postgres"))); // nothing listens on port 1: it is not asked
        Assert.Equal("127.0.0.1:1/(the user's database) as user 'u', NOT encrypted; schema logminer of sql-a", provider.Describe(config.GetSection("LogMiner:Sink:Postgres")));
        Assert.Contains("no Postgres is configured", provider.Problem(config.GetSection("LogMiner:Sink:Missing")), StringComparison.Ordinal);
    }
}
