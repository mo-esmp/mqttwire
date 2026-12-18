using BenchmarkDotNet.Attributes;
using MqttWire.Server.Internal;

namespace MqttWire.Microbench;

/// <summary>
/// Measures what the sweep does for the queue instruments outside the time it records in
/// <c>MqttWireServer.LastSweepTicks</c> (the design of metrics, 6.4): it numbers itself before it reads the clock, and
/// publishes its sums, or forgets them when nobody listens, after it has read the clock again. The idle benchmark's
/// sweep figures (the report, section 7) time only what lies between the two readings, so this is the rest of what
/// a sweep with metrics adds: once a sweep, whatever the number of connections. Each operation is one sweep's: a new
/// number, so that its publication is never refused as older, and the publication, or the forgetting without a
/// listener, as the sweep chooses them. Nothing else runs the sweep meanwhile: the server's clock stands still. The
/// class is not sealed because BenchmarkDotNet generates a class that derives from it.
/// </summary>
[MemoryDiagnoser]
public class SweepPublicationBenchmarks
{
    // Set in [GlobalSetup], before any benchmark runs, so it is never read as null.
    private ServerConnections _server = null!;

    // Set in [GlobalSetup], before any benchmark runs, so it is never read as null.
    private ServerMetrics _metrics = null!;

    /// <summary>
    /// Gets or sets a value indicating whether a listener enables every instrument of the server's meter: with one the
    /// sweep publishes its sums, without one it forgets them.
    /// </summary>
    [Params(false, true)]
    public bool Listener { get; set; }

    /// <summary>
    /// Starts the server, with or without the listener, and checks that the queue instruments are enabled exactly when
    /// somebody listens, as the sweep asks.
    /// </summary>
    /// <exception cref="InvalidOperationException">
    /// The server has no metrics, or its queue instruments are enabled other than as <see cref="Listener"/> says.
    /// </exception>
    [GlobalSetup]
    public void Setup()
    {
        _server = new ServerConnections(configure: null, Listener);
        _metrics = _server.Server.Metrics
            ?? throw new InvalidOperationException("The server was created without a meter factory.");
        if (_metrics.MeasuresQueues != Listener)
        {
            throw new InvalidOperationException(
                $"The queue instruments are {(_metrics.MeasuresQueues ? "enabled" : "not enabled")} with Listener {Listener}.");
        }
    }

    /// <summary>
    /// Closes the server.
    /// </summary>
    [GlobalCleanup]
    public void Cleanup() => _server.Close();

    /// <summary>
    /// One sweep's work outside its timed part: <c>BeginSweep</c>, then <c>PublishQueues</c> with a listener or
    /// <c>ForgetQueues</c> without one.
    /// </summary>
    [Benchmark]
    public void BeginAndPublish()
    {
        long sweep = _metrics.BeginSweep();
        if (Listener)
        {
            _metrics.PublishQueues(sweep, messages: 1, bytes: 100);
        }
        else
        {
            _metrics.ForgetQueues(sweep);
        }
    }
}
