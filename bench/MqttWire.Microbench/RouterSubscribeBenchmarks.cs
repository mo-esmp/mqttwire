using BenchmarkDotNet.Attributes;
using MqttWire.Server;

namespace MqttWire.Microbench;

/// <summary>
/// Measures what a subscribe costs an <see cref="MqttTopicRouter"/> that keeps no retained message: one that
/// replaces a subscription that is there, and one that adds a subscription and takes it away again. It uses only the
/// members the router had before retained messages, so that the same file measures the router as it was and as it
/// is. The class is not sealed because BenchmarkDotNet generates a class that derives from it.
/// </summary>
[MemoryDiagnoser]
public class RouterSubscribeBenchmarks
{
    /// <summary>
    /// The topic every connection subscribes to.
    /// </summary>
    private const string Topic = "groups/benchmark";

    /// <summary>
    /// The router.
    /// </summary>
    private readonly MqttTopicRouter _router = new();

    // Set in [GlobalSetup], before any benchmark runs, so it is never read as null.
    private ServerConnections _server = null!;

    // Set in [GlobalSetup]: the connection that stays subscribed and subscribes again.
    private MqttWireConnection _staying = null!;

    // Set in [GlobalSetup]: the connection that subscribes and unsubscribes.
    private MqttWireConnection _coming = null!;

    /// <summary>
    /// Starts the server and subscribes two connections that stay, so that the topic keeps its route while the third
    /// comes and goes.
    /// </summary>
    [GlobalSetup]
    public void Setup()
    {
        _server = new ServerConnections();
        _staying = _server.Connect("staying");
        _coming = _server.Connect("coming");
        if (!_router.Subscribe(_server.Connect("other"), Topic, MqttQoS.AtMostOnce)
            || !_router.Subscribe(_staying, Topic, MqttQoS.AtMostOnce)
            || !Subscribe_Again()
            || !SubscribeAndUnsubscribe())
        {
            throw new InvalidOperationException("The router did not take a subscription.");
        }
    }

    /// <summary>
    /// Ends the connections.
    /// </summary>
    [GlobalCleanup]
    public void Cleanup() => _server.Close();

    /// <summary>
    /// A connection that is subscribed subscribes again: its options are replaced in place.
    /// </summary>
    /// <returns>
    /// Whether the connection is subscribed, so the call is not optimized away.
    /// </returns>
    [Benchmark]
    public bool Subscribe_Again() => _router.Subscribe(_staying, Topic, MqttQoS.AtMostOnce);

    /// <summary>
    /// A connection subscribes to a topic others are subscribed to, and unsubscribes again.
    /// </summary>
    /// <returns>
    /// Whether both took effect.
    /// </returns>
    [Benchmark]
    public bool SubscribeAndUnsubscribe() =>
        _router.Subscribe(_coming, Topic, MqttQoS.AtMostOnce) && _router.Unsubscribe(_coming, Topic);
}
