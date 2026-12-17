using System.Diagnostics.Metrics;
using System.Reflection;

namespace MqttWire.Server.Internal;

/// <summary>
/// The server's meter and its instruments (the design of metrics, 5.1 and 5.2). The meter comes from the host's
/// factory, which disposes it with the container; nothing here disposes it, and nothing static holds it or its
/// instruments. The callbacks of the observable instruments read numbers the registry keeps and take no lock. The ends
/// and the refusals are recorded by the connection that decided them (<see cref="MqttWireConnection"/>), outside its
/// locks.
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
    /// One value for each admitted connection, when its end is decided: how long it lasted.
    /// </summary>
    private readonly Histogram<double> _duration;

    /// <summary>
    /// One for each connection the server ended before its admission, but for a client that went.
    /// </summary>
    private readonly Counter<long> _refusals;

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
    }

    /// <summary>
    /// Gets the meter, which the host's factory made and disposes.
    /// </summary>
    public Meter Meter { get; }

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
