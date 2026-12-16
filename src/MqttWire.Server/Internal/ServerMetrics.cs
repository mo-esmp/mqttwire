using System.Diagnostics.Metrics;
using System.Reflection;

namespace MqttWire.Server.Internal;

/// <summary>
/// The server's meter and its instruments (the design of metrics, 5.1 and 5.2). The meter comes from the host's
/// factory, which disposes it with the container; nothing here disposes it, and nothing static holds it or its
/// instruments. The callbacks of the observable instruments read numbers the registry keeps and take no lock.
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
    }

    /// <summary>
    /// Gets the meter, which the host's factory made and disposes.
    /// </summary>
    public Meter Meter { get; }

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
