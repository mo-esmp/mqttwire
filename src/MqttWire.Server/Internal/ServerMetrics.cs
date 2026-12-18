using System.Diagnostics.Metrics;
using System.Reflection;

namespace MqttWire.Server.Internal;

/// <summary>
/// The server's meter and its instruments (the design of metrics, 5.1 and 5.2). The meter comes from the host's
/// factory, which disposes it with the container; nothing here disposes it, and nothing static holds it or its
/// instruments. The callbacks of the observable instruments read numbers the registry, the cells and the sweep keep,
/// and take no lock. The ends and the refusals are recorded by the connection that decided them
/// (<see cref="MqttWireConnection"/>), outside its locks.
/// </summary>
internal sealed class ServerMetrics
{
    /// <summary>
    /// The name of the meter, after the package; a host adds the meter by it.
    /// </summary>
    public const string MeterName = "MqttWire.Server";

    /// <summary>
    /// The version of the package: the assembly's informational version without the build metadata after its
    /// <c>+</c>; read once.
    /// </summary>
    private static readonly string? s_version = ReadVersion();

    /// <summary>
    /// The advice of the buckets of the duration, in seconds (5.4), which a host can override; one array for the
    /// process, never changed.
    /// </summary>
    private static readonly InstrumentAdvice<double> s_durationAdvice = new()
    {
        HistogramBucketBoundaries = [0.1, 1, 10, 30, 60, 300, 1800, 3600, 21600, 43200, 86400],
    };

    /// <summary>
    /// The tags of a measurement of what was received, made once for the process and never changed.
    /// </summary>
    private static readonly KeyValuePair<string, object?>[] s_receiveTags =
        [new(MetricTags.DirectionKey, MetricTags.Receive)];

    /// <summary>
    /// The tags of a measurement of what was sent, made once for the process and never changed.
    /// </summary>
    private static readonly KeyValuePair<string, object?>[] s_transmitTags =
        [new(MetricTags.DirectionKey, MetricTags.Transmit)];

    /// <summary>
    /// One value for each admitted connection, when its end is decided: how long it lasted.
    /// </summary>
    private readonly Histogram<double> _duration;

    /// <summary>
    /// One for each connection the server ended before its admission, but for a client that went.
    /// </summary>
    private readonly Counter<long> _refusals;

    /// <summary>
    /// The PUBLISH packets received and sent, which a collection reads from <see cref="_traffic"/>.
    /// </summary>
    private readonly ObservableCounter<long> _messages;

    /// <summary>
    /// The bytes of MQTT received and sent, which a collection reads from <see cref="_traffic"/>.
    /// </summary>
    private readonly ObservableCounter<long> _bytes;

    /// <summary>
    /// The counts of the messages and the bytes, one cell for each processor (the design of metrics, 7.2); added to
    /// only while somebody listens to the instrument of the count.
    /// </summary>
    private readonly TrafficCells _traffic = TrafficCells.Create();

    /// <summary>
    /// The messages that wait in the outgoing queues, which a collection reads from <see cref="_queuedMessages"/>.
    /// </summary>
    private readonly ObservableUpDownCounter<long> _queueLength;

    /// <summary>
    /// The bytes that wait in the outgoing queues, which a collection reads from <see cref="_queuedBytes"/>.
    /// </summary>
    private readonly ObservableUpDownCounter<long> _queueSize;

    /// <summary>
    /// Guards the changes of <see cref="_queuesSweep"/>, <see cref="_queuesStopped"/>, <see cref="_queuedMessages"/>
    /// and <see cref="_queuedBytes"/> (the design of metrics, 6.4 and 7.3). Only <see cref="PublishQueues"/>,
    /// <see cref="ForgetQueues"/> and <see cref="StopQueues"/> take it, for a few writes; no callback takes it.
    /// </summary>
    private readonly Lock _queuesGate = new();

    /// <summary>
    /// The number of the last sweep begun (<see cref="BeginSweep"/>); 0 before the first. Changed only with
    /// <see cref="Interlocked"/>.
    /// </summary>
    private long _sweeps;

    /// <summary>
    /// The number of the sweep that changed the queues' numbers last, by publishing or forgetting; 0 before the first.
    /// Guarded by <see cref="_queuesGate"/>.
    /// </summary>
    private long _queuesSweep;

    /// <summary>
    /// Whether the server has stopped (<see cref="StopQueues"/>), after which the queues' numbers stay 0. Guarded by
    /// <see cref="_queuesGate"/>.
    /// </summary>
    private bool _queuesStopped;

    /// <summary>
    /// The messages that waited when the sweep reported last measured, or -1 for nothing measured. Written under
    /// <see cref="_queuesGate"/> and read without it, with <see cref="Volatile"/>.
    /// </summary>
    private long _queuedMessages = -1;

    /// <summary>
    /// The bytes that waited when the sweep reported last measured, or -1 for nothing measured. Written under
    /// <see cref="_queuesGate"/> and read without it, with <see cref="Volatile"/>.
    /// </summary>
    private long _queuedBytes = -1;

    /// <summary>
    /// Creates the meter through the host's factory, and its instruments.
    /// </summary>
    /// <param name="factory">
    /// The host's meter factory, which owns and disposes the meter.
    /// </param>
    /// <param name="registry">
    /// The server's connections, whose numbers the observable instruments report.
    /// </param>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="factory"/> or <paramref name="registry"/> is <see langword="null"/>.
    /// </exception>
    /// <exception cref="Exception">
    /// A listener threw when an instrument was published; the exception is let out, so the host does not start.
    /// </exception>
    public ServerMetrics(IMeterFactory factory, ConnectionRegistry registry)
    {
        ArgumentNullException.ThrowIfNull(factory);
        ArgumentNullException.ThrowIfNull(registry);
        Meter = factory.Create(new MeterOptions(MeterName) { Version = s_version });
        Meter.CreateObservableUpDownCounter<int>(
            "mqttwire.server.connection.active",
            () => registry.OpenNow,
            "{connection}",
            "Connections that are admitted and have not ended");
        Meter.CreateObservableUpDownCounter<int>(
            "mqttwire.server.session.away",
            () => registry.AwayNow,
            "{session}",
            "Sessions kept for a client that is away");
        _duration = Meter.CreateHistogram<double>(
            "mqttwire.server.connection.duration",
            "s",
            "How long each admitted connection lasted, recorded when its end is decided",
            tags: null,
            s_durationAdvice);
        _refusals = Meter.CreateCounter<long>(
            "mqttwire.server.connection.refusals",
            "{connection}",
            "Connections the server ended before they were admitted");
        _messages = Meter.CreateObservableCounter<long>(
            "mqttwire.server.messages",
            ObserveMessages,
            "{message}",
            "PUBLISH packets received and sent");
        _bytes = Meter.CreateObservableCounter<long>(
            "mqttwire.server.network.io",
            ObserveBytes,
            "By",
            "Bytes of MQTT packets received and sent");
        _queueLength = Meter.CreateObservableUpDownCounter<long>(
            "mqttwire.server.queue.length",
            ObserveQueueLength,
            "{message}",
            "Messages waiting to be written, all connections together");
        _queueSize = Meter.CreateObservableUpDownCounter<long>(
            "mqttwire.server.queue.size",
            ObserveQueueSize,
            "By",
            "Bytes waiting to be written, all connections together");
    }

    /// <summary>
    /// Gets the meter, which the host's factory made and disposes.
    /// </summary>
    public Meter Meter { get; }

    /// <summary>
    /// Gets a value indicating whether somebody listens to either instrument of the queues now, so that the sweep
    /// should sum what waits. The sweep asks once for each run.
    /// </summary>
    public bool MeasuresQueues => _queueLength.Enabled || _queueSize.Enabled;

    /// <summary>
    /// Records the end of an admitted connection: one value of <c>mqttwire.server.connection.duration</c>, in seconds,
    /// with the reason the host is told (<see cref="MqttWireConnection.TryNarrow"/>) as its one tag. Without a listener
    /// it does nothing; with one it allocates nothing.
    /// </summary>
    /// <param name="cause">
    /// Why the connection ended.
    /// </param>
    /// <param name="lasted">
    /// How long it lasted (<see cref="MqttWireConnection.ConnectedFor"/>).
    /// </param>
    /// <exception cref="Exception">
    /// A listener threw; it is let out, and the value may have reached the listeners before it, not those after.
    /// </exception>
    public void RecordEnd(CloseCause cause, TimeSpan lasted)
    {
        _ = MqttWireConnection.TryNarrow(cause, out MqttCloseReason reason);
        _duration.Record(lasted.TotalSeconds,
            new KeyValuePair<string, object?>(MetricTags.CloseReasonKey, MetricTags.GetCloseReason(reason)));
    }

    /// <summary>
    /// Counts a connection the server ended before its admission: one in <c>mqttwire.server.connection.refusals</c>,
    /// with who refused, and with the reason code when it is <c>0x80</c> or above; below that the tag is left out.
    /// The caller does not count a client that went. Without a listener it does nothing; with one it allocates
    /// nothing.
    /// </summary>
    /// <param name="cause">
    /// Why the connection ended.
    /// </param>
    /// <param name="code">
    /// The code the CONNACK carried, or would have carried.
    /// </param>
    /// <exception cref="Exception">
    /// A listener threw; it is let out, and the count may have reached the listeners before it, not those after.
    /// </exception>
    public void RecordRefusal(CloseCause cause, MqttReasonCode code)
    {
        KeyValuePair<string, object?> refusal = new(MetricTags.RefusalReasonKey, MetricTags.GetRefusalReason(cause));
        if (MetricTags.GetReasonCode(code) is not { } name)
        {
            _refusals.Add(1, refusal);
            return;
        }

        _refusals.Add(1, refusal, new KeyValuePair<string, object?>(MetricTags.ReasonCodeKey, name));
    }

    /// <summary>
    /// Counts a PUBLISH received, decoded or skipped for its size, in <c>mqttwire.server.messages</c>. Without a
    /// listener of that instrument it does nothing; with one it allocates nothing, takes no lock and runs no
    /// listener's code.
    /// </summary>
    public void CountReceivedMessage()
    {
        if (_messages.Enabled)
        {
            _traffic.Add(TrafficKind.ReceivedMessages, 1);
        }
    }

    /// <summary>
    /// Counts the bytes one read of the link returned, in <c>mqttwire.server.network.io</c>. Without a listener of
    /// that instrument it does nothing; with one it allocates nothing, takes no lock and runs no listener's code.
    /// </summary>
    /// <param name="count">
    /// The number of bytes read; above 0.
    /// </param>
    public void CountReceivedBytes(int count)
    {
        if (_bytes.Enabled)
        {
            _traffic.Add(TrafficKind.ReceivedBytes, count);
        }
    }

    /// <summary>
    /// Counts a PUBLISH handed to the link, once however many pieces it is written in, in
    /// <c>mqttwire.server.messages</c>. Without a listener of that instrument it does nothing; with one it allocates
    /// nothing, takes no lock and runs no listener's code, so it may be called under the lock of a connection.
    /// </summary>
    public void CountSentMessage()
    {
        if (_messages.Enabled)
        {
            _traffic.Add(TrafficKind.SentMessages, 1);
        }
    }

    /// <summary>
    /// Counts the bytes of one piece handed to the link, in <c>mqttwire.server.network.io</c>, whether its write then
    /// succeeds or not. Without a listener of that instrument it does nothing; with one it allocates nothing, takes no
    /// lock and runs no listener's code.
    /// </summary>
    /// <param name="count">
    /// The length of the piece.
    /// </param>
    public void CountSentBytes(int count)
    {
        if (_bytes.Enabled)
        {
            _traffic.Add(TrafficKind.SentBytes, count);
        }
    }

    /// <summary>
    /// Numbers a sweep, at its start: what tells which of two sweeps that overlap began later, where the clock may
    /// stand still between the two. It takes no lock and allocates nothing.
    /// </summary>
    /// <returns>
    /// 1 for the first call, and one more for each later one, whatever the thread.
    /// </returns>
    public long BeginSweep() => Interlocked.Increment(ref _sweeps);

    /// <summary>
    /// Reports what a sweep found waiting in the outgoing queues of the Active connections. It changes nothing when a
    /// sweep that began later has published or forgotten already, or when the server has stopped
    /// (<see cref="StopQueues"/>); so what is reported is the newest sweep that has finished. It takes a small lock of
    /// its own, which no callback takes, and allocates nothing.
    /// </summary>
    /// <param name="sweep">
    /// The number <see cref="BeginSweep"/> gave the sweep.
    /// </param>
    /// <param name="messages">
    /// The messages that wait, all connections together; 0 or more.
    /// </param>
    /// <param name="bytes">
    /// The bytes that wait, all connections together; 0 or more.
    /// </param>
    public void PublishQueues(long sweep, long messages, long bytes)
    {
        lock (_queuesGate)
        {
            if (_queuesStopped || sweep <= _queuesSweep)
            {
                return;
            }

            _queuesSweep = sweep;
            Volatile.Write(ref _queuedMessages, messages);
            Volatile.Write(ref _queuedBytes, bytes);
        }
    }

    /// <summary>
    /// Reports that a sweep found nobody listening to the queues: the last sums are thrown away, and the instruments
    /// report nothing until a sweep has measured again. It changes nothing when a sweep that began later has
    /// published or forgotten already, or when the server has stopped (<see cref="StopQueues"/>). It takes the small
    /// lock of <see cref="PublishQueues"/> and allocates nothing.
    /// </summary>
    /// <param name="sweep">
    /// The number <see cref="BeginSweep"/> gave the sweep.
    /// </param>
    public void ForgetQueues(long sweep)
    {
        lock (_queuesGate)
        {
            if (_queuesStopped || sweep <= _queuesSweep)
            {
                return;
            }

            _queuesSweep = sweep;
            Volatile.Write(ref _queuedMessages, -1);
            Volatile.Write(ref _queuedBytes, -1);
        }
    }

    /// <summary>
    /// Reports that the server has stopped: the instruments of the queues report 0 and 0 from now on, whatever a sweep
    /// that is still running publishes or forgets afterwards. Calling it again changes nothing.
    /// </summary>
    public void StopQueues()
    {
        lock (_queuesGate)
        {
            _queuesStopped = true;
            Volatile.Write(ref _queuedMessages, 0);
            Volatile.Write(ref _queuedBytes, 0);
        }
    }

    /// <summary>
    /// Gives the value of <c>mqttwire.server.queue.length</c> to a collection: the messages the newest finished sweep
    /// found waiting, without a tag. It takes no lock; it allocates the one measurement, once for each collection.
    /// </summary>
    /// <returns>
    /// The one measurement, or none while nothing is measured (a sweep found no listener, or none has run yet).
    /// </returns>
    private Measurement<long>[] ObserveQueueLength() => Observe(Volatile.Read(ref _queuedMessages));

    /// <summary>
    /// Gives the value of <c>mqttwire.server.queue.size</c> to a collection: the bytes the newest finished sweep found
    /// waiting, without a tag. It takes no lock; it allocates the one measurement, once for each collection.
    /// </summary>
    /// <returns>
    /// The one measurement, or none while nothing is measured (a sweep found no listener, or none has run yet).
    /// </returns>
    private Measurement<long>[] ObserveQueueSize() => Observe(Volatile.Read(ref _queuedBytes));

    /// <summary>
    /// Gives the values of <c>mqttwire.server.messages</c> to a collection: the sums of the cells, received and sent,
    /// each with its prebuilt tags. It takes no lock; it allocates one array of the two measurements and the copies of
    /// their tags, once for each collection, whatever the number of connections.
    /// </summary>
    /// <returns>
    /// The two measurements.
    /// </returns>
    private Measurement<long>[] ObserveMessages() =>
    [
        new(_traffic.Sum(TrafficKind.ReceivedMessages), s_receiveTags),
        new(_traffic.Sum(TrafficKind.SentMessages), s_transmitTags),
    ];

    /// <summary>
    /// Gives the values of <c>mqttwire.server.network.io</c> to a collection: the sums of the cells, received and
    /// sent, each with its prebuilt tags. It takes no lock; it allocates one array of the two measurements and the
    /// copies of their tags, once for each collection, whatever the number of connections.
    /// </summary>
    /// <returns>
    /// The two measurements.
    /// </returns>
    private Measurement<long>[] ObserveBytes() =>
    [
        new(_traffic.Sum(TrafficKind.ReceivedBytes), s_receiveTags),
        new(_traffic.Sum(TrafficKind.SentBytes), s_transmitTags),
    ];

    /// <summary>
    /// Makes the measurements of one number of the queues.
    /// </summary>
    /// <param name="value">
    /// The number read, or -1 for nothing measured.
    /// </param>
    /// <returns>
    /// One measurement of <paramref name="value"/> without a tag, or an empty array (not allocated) for -1.
    /// </returns>
    private static Measurement<long>[] Observe(long value) => value < 0 ? [] : [new(value)];

    /// <summary>
    /// Reads the version of the package from the assembly.
    /// </summary>
    /// <returns>
    /// The informational version up to its <c>+</c>, or <see langword="null"/> when the assembly has none.
    /// </returns>
    private static string? ReadVersion()
    {
        string? version = typeof(ServerMetrics).Assembly
            .GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion;
        if (version is null)
        {
            return null;
        }

        int plus = version.IndexOf('+', StringComparison.Ordinal);
        return plus < 0 ? version : version[..plus];
    }
}
