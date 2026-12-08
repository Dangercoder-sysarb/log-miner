using System.Diagnostics;
using System.Globalization;
using System.Text;
using System.Text.Json;
using Hegel;
using Hegel.Xunit;
using Xunit;

namespace LogMiner.Verify.Tests;

/// <summary>Tests that measure the heap (GC.GetTotalMemory), apart from every other test: what another test allocates meanwhile would count.</summary>
[CollectionDefinition(Name, DisableParallelization = true)]
public sealed class MeasuresTheHeap
{
    public const string Name = "measures the heap";
}

[Collection(MeasuresTheHeap.Name)]
public class VerifierMemoryTests
{
    /// <summary>
    /// A table after its first load (its state complete), every row moved to the next key in one transaction (UPDATE t SET id = id + 1 on a heap: each
    /// row arrives on the key of the next, which leaves after it). A key a row left was remembered as spent until the transaction ended, also in a
    /// complete state, where that changes nothing (every key without a row is empty there, and nothing unseen is supposed): 71 bytes per row moved (a
    /// review, 68 MB for a million). Now not in a complete state. Numbers go to perf-shift.txt beside the tests.
    /// </summary>
    [Fact]
    public void Rows_moved_in_one_transaction_hold_nothing_per_row_in_a_complete_state()
    {
        const int Rows = 200_000;
        static string Source(string rest) => $"\"source\":{{\"server\":\"srv\",\"db\":\"db\",\"incarnation\":\"i1\",\"schema\":\"dbo\",\"table\":\"h\",\"lsn\":\"0000002A:00000001:0001\"{rest}}}";
        static string Row(int id) => $"{{\"id\":{id},\"v\":0}}";
        var load = new List<byte[]> { Encoding.UTF8.GetBytes($"{{\"op\":\"l\",\"key\":null,\"before\":null,\"after\":null,\"load\":{{\"id\":\"L1\",\"phase\":\"begin\"}},{Source(",\"snapshot\":\"L1\"")}}}") };
        for (var i = 1; i <= Rows; i++) load.Add(Encoding.UTF8.GetBytes($"{{\"op\":\"r\",\"key\":{{\"id\":{i}}},\"before\":null,\"after\":{Row(i)},{Source(",\"snapshot\":\"L1\"")}}}"));
        load.Add(Encoding.UTF8.GetBytes($"{{\"op\":\"l\",\"key\":null,\"before\":null,\"after\":null,\"load\":{{\"id\":\"L1\",\"phase\":\"end\",\"rows\":{Rows}}},{Source(",\"snapshot\":\"L1\"")}}}"));
        var shift = new List<byte[]>();
        for (var i = 1; i <= Rows; i++)
            shift.Add(Encoding.UTF8.GetBytes($"{{\"op\":\"u\",\"key\":{{\"id\":{i + 1}}},\"before\":{Row(i)},\"after\":{Row(i + 1)},{Source($",\"commit_lsn\":\"0000002A:00000010:0001\",\"seq\":{i - 1}")}}}"));
        var next = Encoding.UTF8.GetBytes($"{{\"op\":\"c\",\"key\":{{\"id\":0}},\"before\":null,\"after\":{Row(0)},{Source(",\"commit_lsn\":\"0000002A:00000011:0001\",\"seq\":0")}}}");
        var v = new StreamVerifier();
        foreach (var m in load) v.Add("cdc.srv.db.dbo.h", m);
        var before = GC.GetTotalMemory(forceFullCollection: true);
        foreach (var m in shift) v.Add("cdc.srv.db.dbo.h", m);
        var during = GC.GetTotalMemory(forceFullCollection: true) - before; // the transaction is not over: no message of another has come
        v.Add("cdc.srv.db.dbo.h", next);
        var after = GC.GetTotalMemory(forceFullCollection: true) - before;
        var report = v.Report();
        GC.KeepAlive(v);
        GC.KeepAlive(shift);
        var line = string.Create(CultureInfo.InvariantCulture, $"{Rows} rows moved in one transaction of a complete state: {during / (double)Rows:F1} bytes per row held until it ended, {after / (double)Rows:F1} after");
        File.WriteAllText(Path.Combine(AppContext.BaseDirectory, "perf-shift.txt"), line);
        Assert.True((report.Differences, report.Tables.Single().RowsInState) == (0L, Rows + 1L), report.ToText());
        Assert.True(during < 32L * Rows, line); // 77 bytes a row before; what other tests allocate meanwhile is not on the heap here (they run apart)
    }

}
