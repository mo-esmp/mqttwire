using System.Diagnostics.Metrics;

namespace MqttWire.Tests.Server;

/// <summary>
/// A meter factory for the tests that does what .NET's own does where the tests look: it gives each meter itself as
/// its <see cref="Meter.Scope"/>, gives one meter for a name however often it is asked, and disposes its meters when
/// it is disposed.
/// </summary>
internal sealed class TestMeterFactory : IMeterFactory
{
    /// <summary>
    /// Guards <see cref="_meters"/>.
    /// </summary>
    private readonly Lock _gate = new();

    /// <summary>
    /// The meters created so far, by name.
    /// </summary>
    private readonly Dictionary<string, Meter> _meters = new(StringComparer.Ordinal);

    /// <summary>
    /// Gives the meter of a name, created on the first call with this factory as its scope.
    /// </summary>
    /// <param name="options">
    /// The options of the meter; its <see cref="MeterOptions.Scope"/> is set to this factory.
    /// </param>
    /// <returns>
    /// The meter; the same one for every call with the same name, whatever the other options say.
    /// </returns>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="options"/> is <see langword="null"/>.
    /// </exception>
    public Meter Create(MeterOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        lock (_gate)
        {
            if (_meters.TryGetValue(options.Name, out Meter? meter))
            {
                return meter;
            }

            options.Scope = this;
            meter = new Meter(options);
            _meters.Add(options.Name, meter);
            return meter;
        }
    }

    /// <summary>
    /// Disposes every meter created, which ends their instruments; a meter asked for later is a new one.
    /// </summary>
    public void Dispose()
    {
        lock (_gate)
        {
            foreach (Meter meter in _meters.Values)
            {
                meter.Dispose();
            }

            _meters.Clear();
        }
    }
}
