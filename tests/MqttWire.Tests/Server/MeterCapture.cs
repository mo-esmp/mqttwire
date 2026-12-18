using System.Diagnostics.Metrics;

namespace MqttWire.Tests.Server;

/// <summary>
/// A started listener for the instruments of the meters one factory made, which keeps what they measure: what
/// <c>Add</c> and <c>Record</c> give, pushed from any thread, and what the observable instruments give when
/// <see cref="Collect"/> asks them. The meters of another factory, such as another server's, are not listened to.
/// Instruments of <see cref="int"/>, <see cref="long"/> and <see cref="double"/> are captured; one of another type
/// is listened to but nothing it measures is kept.
/// </summary>
internal sealed class MeterCapture : IDisposable
{
    /// <summary>
    /// Guards <see cref="_pushed"/> and <see cref="_collected"/>.
    /// </summary>
    private readonly Lock _gate = new();

    /// <summary>
    /// Makes one <see cref="Collect"/> at a time.
    /// </summary>
    private readonly Lock _collectGate = new();

    /// <summary>
    /// What <c>Add</c> and <c>Record</c> gave, oldest first.
    /// </summary>
    private readonly List<Measured> _pushed = [];

    /// <summary>
    /// What the collection in progress, or the last one, gave.
    /// </summary>
    private readonly List<Measured> _collected = [];

    /// <summary>
    /// The listener, started.
    /// </summary>
    private readonly MeterListener _listener;

    /// <summary>
    /// Starts listening to the instruments, those published already and those published later, whose meter has
    /// <paramref name="scope"/> as its <see cref="Meter.Scope"/>.
    /// </summary>
    /// <param name="scope">
    /// The factory whose meters are listened to.
    /// </param>
    public MeterCapture(IMeterFactory scope)
    {
        ArgumentNullException.ThrowIfNull(scope);
        _listener = new MeterListener
        {
            InstrumentPublished = (instrument, listener) =>
            {
                if (ReferenceEquals(instrument.Meter.Scope, scope))
                {
                    listener.EnableMeasurementEvents(instrument);
                }
            },
        };
        _listener.SetMeasurementEventCallback<int>((instrument, value, tags, _) => Keep(instrument, value, tags));
        _listener.SetMeasurementEventCallback<long>((instrument, value, tags, _) => Keep(instrument, value, tags));
        _listener.SetMeasurementEventCallback<double>((instrument, value, tags, _) => Keep(instrument, value, tags));
        _listener.Start();
    }

    /// <summary>
    /// Gets or sets what is called first in every callback of the listener, with the instrument that measured, or
    /// <see langword="null"/> for nothing. A test uses it to block or throw where the server records. The callbacks
    /// run on any thread, so it is read and written with <see cref="Volatile"/>: a callback that begins after the set
    /// sees the new value.
    /// </summary>
    public Action<Instrument>? Measuring
    {
        get => Volatile.Read(ref field);
        set => Volatile.Write(ref field, value);
    }

    /// <summary>
    /// Lists what <c>Add</c> and <c>Record</c> gave so far.
    /// </summary>
    /// <returns>
    /// The measurements, oldest first; a copy.
    /// </returns>
    public List<Measured> Pushed()
    {
        lock (_gate)
        {
            return [.. _pushed];
        }
    }

    /// <summary>
    /// Asks every observable instrument listened to for its values, once, on this thread.
    /// </summary>
    /// <returns>
    /// What this one collection gave, in the order the instruments gave it; a copy.
    /// </returns>
    public List<Measured> Collect()
    {
        lock (_collectGate)
        {
            lock (_gate)
            {
                _collected.Clear();
            }

            _listener.RecordObservableInstruments();
            lock (_gate)
            {
                return [.. _collected];
            }
        }
    }

    /// <summary>
    /// Stops listening.
    /// </summary>
    public void Dispose() => _listener.Dispose();

    /// <summary>
    /// Keeps a measurement: with the collected ones when its instrument is observable, with the pushed ones
    /// otherwise.
    /// </summary>
    /// <param name="instrument">
    /// The instrument that measured.
    /// </param>
    /// <param name="value">
    /// The value.
    /// </param>
    /// <param name="tags">
    /// The tags, copied.
    /// </param>
    private void Keep(Instrument instrument, double value, ReadOnlySpan<KeyValuePair<string, object?>> tags)
    {
        Measuring?.Invoke(instrument);
        Dictionary<string, object?> copied = new(tags.Length, StringComparer.Ordinal);
        foreach (KeyValuePair<string, object?> tag in tags)
        {
            copied[tag.Key] = tag.Value;
        }

        Measured measured = new(instrument.Name, value, copied);
        lock (_gate)
        {
            (instrument.IsObservable ? _collected : _pushed).Add(measured);
        }
    }
}

/// <summary>
/// One measurement a <see cref="MeterCapture"/> kept. Its equality is the record's: <see cref="Tags"/> is compared by
/// reference, so two measurements with the same tags in two dictionaries are not equal; a test compares the
/// instrument, the value and the tags field by field instead.
/// </summary>
/// <param name="Instrument">
/// The name of the instrument.
/// </param>
/// <param name="Value">
/// The value, as a <see cref="double"/> whatever the instrument's type.
/// </param>
/// <param name="Tags">
/// The tags, by name; empty for none.
/// </param>
internal readonly record struct Measured(string Instrument, double Value, IReadOnlyDictionary<string, object?> Tags);
