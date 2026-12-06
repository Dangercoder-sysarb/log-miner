using System.Diagnostics.Metrics;
using System.Globalization;
using System.Text;

namespace LogMiner.Service;

/// <summary>
/// Collects the instruments of one <see cref="Meter"/> through a <see cref="MeterListener"/> of its own and writes them as Prometheus text (format 0.0.4):
/// the observable ones are read when asked, the histograms are added up as they are recorded. Instruments of other meters, also of other meters with the
/// same name (another host in the same process), are not looked at.
/// </summary>
internal sealed class PrometheusText : IDisposable
{
    private readonly Meter _meter;
    private readonly MeterListener _listener = new();
    private readonly Lock _gate = new();
    private readonly Dictionary<Instrument, List<(double Value, KeyValuePair<string, object?>[] Tags)>> _observed = [];
    private readonly System.Collections.Concurrent.ConcurrentDictionary<Instrument, Buckets> _histograms = new();
    private int _collectingThread;

    public PrometheusText(Meter meter)
    {
        _meter = meter;
        _listener.InstrumentPublished = (instrument, listener) =>
        {
            if (ReferenceEquals(instrument.Meter, _meter)) listener.EnableMeasurementEvents(instrument);
        };
        _listener.SetMeasurementEventCallback<double>((i, v, tags, _) => Measured(i, v, tags));
        _listener.SetMeasurementEventCallback<long>((i, v, tags, _) => Measured(i, v, tags));
        _listener.SetMeasurementEventCallback<int>((i, v, tags, _) => Measured(i, v, tags));
        _listener.Start();
    }

    /// <summary>What the observable instruments say now (the order of their measurements kept), and the histograms so far. One collection at a time.</summary>
    public Collection Collect()
    {
        lock (_gate)
        {
            _observed.Clear();
            _collectingThread = Environment.CurrentManagedThreadId;
            try { _listener.RecordObservableInstruments(); }
            finally { _collectingThread = 0; }
            return new Collection(_observed.ToDictionary(o => o.Key, o => o.Value.ToArray()), _histograms.ToDictionary(h => h.Key, h => h.Value.Read()));
        }
    }

    private void Measured(Instrument instrument, double value, ReadOnlySpan<KeyValuePair<string, object?>> tags)
    {
        if (instrument is Histogram<double> histogram)
        {
            _histograms.GetOrAdd(instrument, _ => new Buckets(histogram.Advice?.HistogramBucketBoundaries ?? [])).Record(value);
            return;
        }
        // observable instruments speak only while they are collected, on the thread that collects (which holds the gate)
        if (_collectingThread != Environment.CurrentManagedThreadId) return;
        if (!_observed.TryGetValue(instrument, out var list)) _observed[instrument] = list = [];
        list.Add((value, tags.ToArray()));
    }

    public void Dispose() => _listener.Dispose();

    /// <summary>The measurements of a collection, by instrument.</summary>
    public sealed record Collection(IReadOnlyDictionary<Instrument, (double Value, KeyValuePair<string, object?>[] Tags)[]> Observed,
                                    IReadOnlyDictionary<Instrument, HistogramState> Histograms);

    /// <summary>A histogram as Prometheus has it: counts at or below each bound (the last is +Inf), their sum, their count.</summary>
    public sealed record HistogramState(IReadOnlyList<double> Bounds, IReadOnlyList<long> Cumulative, double Sum, long Count);

    private sealed class Buckets(IReadOnlyList<double> bounds)
    {
        private readonly double[] _bounds = [.. bounds];
        private readonly long[] _counts = new long[bounds.Count + 1];
        private readonly Lock _lock = new();
        private double _sum;

        public void Record(double value)
        {
            var i = 0;
            while (i < _bounds.Length && value > _bounds[i]) i++;
            lock (_lock)
            {
                _counts[i]++;
                _sum += value;
            }
        }

        public HistogramState Read()
        {
            lock (_lock)
            {
                var cumulative = new long[_counts.Length];
                long running = 0;
                for (var i = 0; i < _counts.Length; i++) cumulative[i] = running += _counts[i];
                return new HistogramState(_bounds, cumulative, _sum, running);
            }
        }
    }

    /// <summary>Writes one metric: its help and type, then a line per measurement. Nothing when it has none.</summary>
    public static void Write(StringBuilder text, Instrument instrument, IReadOnlyList<(double Value, KeyValuePair<string, object?>[] Tags)> measurements)
    {
        if (measurements.Count == 0) return;
        var type = instrument.GetType().GetGenericTypeDefinition() is var t && (t == typeof(ObservableCounter<>) || t == typeof(Counter<>)) ? "counter" : "gauge";
        Header(text, instrument, type);
        foreach (var (value, tags) in measurements)
        {
            text.Append(instrument.Name);
            Labels(text, tags, null);
            text.Append(' ').Append(Number(value)).Append('\n');
        }
    }

    /// <summary>Writes a histogram's buckets, sum and count.</summary>
    public static void Write(StringBuilder text, Instrument instrument, HistogramState h)
    {
        Header(text, instrument, "histogram");
        for (var i = 0; i < h.Cumulative.Count; i++)
        {
            text.Append(instrument.Name).Append("_bucket");
            Labels(text, [], i < h.Bounds.Count ? Number(h.Bounds[i]) : "+Inf");
            text.Append(' ').Append(h.Cumulative[i].ToString(CultureInfo.InvariantCulture)).Append('\n');
        }
        text.Append(instrument.Name).Append("_sum ").Append(Number(h.Sum)).Append('\n');
        text.Append(instrument.Name).Append("_count ").Append(h.Count.ToString(CultureInfo.InvariantCulture)).Append('\n');
    }

    private static void Header(StringBuilder text, Instrument instrument, string type)
    {
        text.Append("# HELP ").Append(instrument.Name).Append(' ').Append(Escape(instrument.Description ?? "", help: true)).Append('\n');
        text.Append("# TYPE ").Append(instrument.Name).Append(' ').Append(type).Append('\n');
    }

    private static void Labels(StringBuilder text, KeyValuePair<string, object?>[] tags, string? le)
    {
        if (tags.Length == 0 && le is null) return;
        text.Append('{');
        var first = true;
        foreach (var (key, value) in tags)
        {
            if (!first) text.Append(',');
            text.Append(key).Append("=\"").Append(Escape(Convert.ToString(value, CultureInfo.InvariantCulture) ?? "", help: false)).Append('"');
            first = false;
        }
        if (le is not null) text.Append(first ? "" : ",").Append("le=\"").Append(le).Append('"');
        text.Append('}');
    }

    /// <summary>As the service has always written numbers: the shortest text of the double, invariant.</summary>
    private static string Number(double value) => value.ToString(CultureInfo.InvariantCulture);

    /// <summary>The text format's escapes: a backslash and a line break in help texts, and also a double quote in label values.</summary>
    private static string Escape(string s, bool help)
    {
        if (s.AsSpan().IndexOfAny('\\', '\n', '"') < 0) return s;
        var b = new StringBuilder(s.Length + 8);
        foreach (var c in s)
            b.Append(c switch { '\\' => "\\\\", '\n' => "\\n", '"' when !help => "\\\"", _ => c.ToString() });
        return b.ToString();
    }
}
