using BenchmarkDotNet.Attributes;
using MqttWire.Server;

namespace MqttWire.Microbench;

/// <summary>
/// Measures a subscribe to a topic that has a retained message: one that is sent it, as a subscription that is there
/// and as a new one, and one that asks for none. <see cref="RouterSubscribeBenchmarks"/> has the same subscribes for
/// a router that keeps no retained message. The class is not sealed because BenchmarkDotNet generates a class that
/// derives from it.
/// </summary>
[MemoryDiagnoser]
public class RetainedSubscribeBenchmarks
{
    /// <summary>
    /// The topic every connection subscribes to.
    /// </summary>
    private const string Topic = "groups/benchmark";

    /// <summary>
    /// A subscription that is sent the retained message at every subscribe.
    /// </summary>
    private static readonly MqttSubscribeOptions s_send = new(MqttQoS.AtMostOnce);

    /// <summary>
    /// A subscription that asks for no retained message.
    /// </summary>
    private static readonly MqttSubscribeOptions s_doNotSend =
        new(MqttQoS.AtMostOnce, retainHandling: MqttRetainHandling.DoNotSend);

    /// <summary>
    /// The router, which keeps a retained message of 64 bytes for the topic.
    /// </summary>
    private readonly MqttTopicRouter _router = new();

    // Set in [GlobalSetup], before any benchmark runs, so it is never read as null.
    private ServerConnections _server = null!;

    // Set in [GlobalSetup]: the connection that stays subscribed and subscribes again.
    private MqttWireConnection _staying = null!;

    // Set in [GlobalSetup]: the connection that subscribes and unsubscribes.
    private MqttWireConnection _coming = null!;

    /// <summary>
    /// Starts the server, stores the retained message and subscribes two connections that stay.
    /// </summary>
    [GlobalSetup]
    public void Setup()
    {
        _server = new ServerConnections();
        _staying = _server.Connect("staying");
        _coming = _server.Connect("coming");
        if (_router.Retain(MqttTopic.Create(Topic), new byte[64], MqttQoS.AtMostOnce) != MqttRetainResult.Stored
            || !_router.Subscribe(_server.Connect("other"), Topic, s_doNotSend)
            || !_router.Subscribe(_staying, Topic, s_doNotSend)
            || !Subscribe_Again_SendsTheRetainedMessage()
            || !Subscribe_Again_DoNotSend()
            || !SubscribeAndUnsubscribe_SendsTheRetainedMessage())
        {
            throw new InvalidOperationException("The router did not take a subscription or the message.");
        }
    }

    /// <summary>
    /// Ends the connections.
    /// </summary>
    [GlobalCleanup]
    public void Cleanup() => _server.Close();

    /// <summary>
    /// A connection that is subscribed subscribes again and is sent the retained message again.
    /// </summary>
    /// <returns>
    /// Whether the connection is subscribed, so the call is not optimized away.
    /// </returns>
    [Benchmark]
    public bool Subscribe_Again_SendsTheRetainedMessage() => _router.Subscribe(_staying, Topic, s_send);

    /// <summary>
    /// A connection that is subscribed subscribes again and asks for no retained message.
    /// </summary>
    /// <returns>
    /// Whether the connection is subscribed.
    /// </returns>
    [Benchmark]
    public bool Subscribe_Again_DoNotSend() => _router.Subscribe(_staying, Topic, s_doNotSend);

    /// <summary>
    /// A connection subscribes, is sent the retained message before its subscription is made, and unsubscribes.
    /// </summary>
    /// <returns>
    /// Whether both took effect.
    /// </returns>
    [Benchmark]
    public bool SubscribeAndUnsubscribe_SendsTheRetainedMessage() =>
        _router.Subscribe(_coming, Topic, s_send) && _router.Unsubscribe(_coming, Topic);
}
