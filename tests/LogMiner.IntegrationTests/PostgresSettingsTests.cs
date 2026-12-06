using LogMiner.Postgres;
using Microsoft.Extensions.Configuration;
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

    private static PostgresSinkOptions Read(params (string Key, string Value)[] settings) =>
        PostgresSinkOptions.Read(k => settings.Where(s => s.Key == k).Select(s => s.Value).FirstOrDefault());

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
        var o = Read(("ConnectionString", "Host=a,b;Username=u;Password=pw;Database=d;Application Name=mine;Keepalive=30"), ("Host", " "), ("MaxConnections", "4"), ("Schema", "cdc_1"));
        var b = new NpgsqlConnectionStringBuilder(o.ConnectionString);
        Assert.Equal(("a,b", "mine", 30, 6, SslMode.Prefer), (b.Host, b.ApplicationName, b.KeepAlive, b.MaxPoolSize, b.SslMode));
        Assert.Equal("cdc_1", o.Schema);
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
            ["LogMiner:Sink:Postgres:Host"] = "127.0.0.1", ["LogMiner:Sink:Postgres:Port"] = "1", ["LogMiner:Sink:Postgres:User"] = "u", ["LogMiner:Sink:Postgres:Password"] = "Pa55",
            ["LogMiner:Sink:Postgres:SslMode"] = "Disable", ["LogMiner:Sink:Bad:Port"] = "x",
        }).Build();
        var provider = new PostgresSinkProvider();
        Assert.Equal("postgres", provider.Type);
        Assert.Null(provider.Problem(config.GetSection("LogMiner:Sink:Postgres"))); // nothing listens on port 1: it is not asked
        Assert.Equal("127.0.0.1:1/(the user's database) as user 'u', NOT encrypted; schema logminer", provider.Describe(config.GetSection("LogMiner:Sink:Postgres")));
        Assert.Contains("no Postgres is configured", provider.Problem(config.GetSection("LogMiner:Sink:Missing")), StringComparison.Ordinal);
    }
}
