using BenchmarkDotNet.Attributes;
using MqttWire.Codec;
using MqttWire.Server;

namespace MqttWire.Microbench;

/// <summary>
/// Measures a retained publish that changes its topic's message and is sent on to the topic's subscribers, in the
/// two ways a host can do it: storing it and sending the publish on, which copies the payload twice, once for the
/// store and once for the subscribers; and storing it and sending the stored copy on, which copies it once. The
/// difference is what it would save to let the router share the copy by itself (the retained messages' design,
/// "One copy or two"). With the properties of a request, it measures the first way for a message that changes and
/// for one that repeats what is kept, which costs a comparison in place of the copies. The class is not sealed
/// because BenchmarkDotNet generates a class that derives from it.
/// </summary>
[MemoryDiagnoser]
public class RetainedPublishBenchmarks
{
    /// <summary>
    /// The topic every connection subscribes to.
    /// </summary>
    private const string Topic = "state/benchmark";

    /// <summary>
    /// The topic as the bytes of the packet.
    /// </summary>
    private static readonly byte[] s_topic = "state/benchmark"u8.ToArray();

    /// <summary>
    /// The router whose publishes copy the payload twice.
    /// </summary>
    private readonly MqttTopicRouter _twoCopies = new();

    /// <summary>
    /// The router whose publishes copy the payload once.
    /// </summary>
    private readonly MqttTopicRouter _oneCopy = new();

    /// <summary>
    /// The router whose publishes carry properties.
    /// </summary>
    private readonly MqttTopicRouter _withProperties = new();

    /// <summary>
    /// The properties of every publish with properties, as the codec read them: those of
    /// <see cref="BenchPackets.Properties"/>, with no Message Expiry Interval, since a message with a lifetime never
    /// repeats what is kept.
    /// </summary>
    private byte[] _properties = [];

    // Set in [GlobalSetup], before any benchmark runs, so it is never read as null.
    private ServerConnections _server = null!;

    // Set in [GlobalSetup]: the publishing connection, which is not subscribed.
    private MqttWireConnection _publisher = null!;

    // Set in [GlobalSetup]: the two payloads that take turns, so that every publish changes the message.
    private byte[] _first = null!;

    // Set in [GlobalSetup]: see _first.
    private byte[] _second = null!;

    /// <summary>
    /// Which of the two payloads the next publish carries.
    /// </summary>
    private bool _turn;

    /// <summary>
    /// Gets or sets the number of subscribers of the topic.
    /// </summary>
    [Params(1, 10)]
    public int Subscribers { get; set; }

    /// <summary>
    /// Gets or sets the length of the payload: a small state, and one of 4 KiB.
    /// </summary>
    [Params(16, 4096)]
    public int PayloadBytes { get; set; }

    /// <summary>
    /// Starts the server, subscribes the connections in both routers and checks that each way reaches them all.
    /// </summary>
    [GlobalSetup]
    public void Setup()
    {
        _properties = BenchPackets.EncodeProperties();
        _server = new ServerConnections();
        _publisher = _server.Connect("publisher");
        _first = new byte[PayloadBytes];
        _second = new byte[PayloadBytes];
        Array.Fill(_second, (byte)1);
        MqttSubscribeOptions quiet = new(MqttQoS.AtMostOnce, retainHandling: MqttRetainHandling.DoNotSend);
        for (int i = 0; i < Subscribers; i++)
        {
            MqttWireConnection connection = _server.Connect($"c{i}");
            if (!_twoCopies.Subscribe(connection, Topic, quiet) || !_oneCopy.Subscribe(connection, Topic, quiet)
                || !_withProperties.Subscribe(connection, Topic, quiet))
            {
                throw new InvalidOperationException("The router did not take the subscription.");
            }
        }

        // A way that did not reach every subscriber would pass for a fast one.
        if (RetainThenPublish_TwoCopies() != Subscribers || RetainThenPublishTheStoredCopy_OneCopy() != Subscribers
            || RetainThenPublishWithProperties_Changes() != Subscribers
            || RetainThenPublishWithProperties_Repeats() != Subscribers)
        {
            throw new InvalidOperationException("A retained publish did not reach every subscriber.");
        }
    }

    /// <summary>
    /// Ends the connections.
    /// </summary>
    [GlobalCleanup]
    public void Cleanup() => _server.Close();

    /// <summary>
    /// What the design's example does: the message is stored, then the publish is sent on. The payload is copied for
    /// the store and again for the subscribers.
    /// </summary>
    /// <returns>
    /// The number of connections that took the message.
    /// </returns>
    [Benchmark(Baseline = true)]
    public int RetainThenPublish_TwoCopies()
    {
        MqttPublish publish = Next();
        _twoCopies.Retain(publish);
        return _twoCopies.PublishFrom(_publisher, publish);
    }

    /// <summary>
    /// The message is stored, and the copy the store made is what the subscribers are sent.
    /// </summary>
    /// <returns>
    /// The number of connections that took the message.
    /// </returns>
    [Benchmark]
    public int RetainThenPublishTheStoredCopy_OneCopy()
    {
        MqttPublish publish = Next();
        _oneCopy.Retain(publish, out MqttRetainedMessage stored);
        return _oneCopy.Publish(stored.Topic, stored.Payload, publish.QoS);
    }

    /// <summary>
    /// As <see cref="RetainThenPublish_TwoCopies"/>, with the properties of a request: the store copies them with the
    /// payload, and the subscribers are sent a second copy that they share.
    /// </summary>
    /// <returns>
    /// The number of connections that took the message.
    /// </returns>
    [Benchmark]
    public int RetainThenPublishWithProperties_Changes()
    {
        _turn = !_turn;
        MqttPublish publish = new(s_topic, _turn ? _second : _first, MqttQoS.AtMostOnce, retain: true,
            PropertyBlock.FromValidated(_properties));
        _withProperties.Retain(publish);
        return _withProperties.PublishFrom(_publisher, publish);
    }

    /// <summary>
    /// The same message with the properties of a request, published again and again, as a device sends a state that
    /// has not changed: the store compares the payload and the properties with what it keeps and copies nothing, and
    /// the publish is sent on.
    /// </summary>
    /// <returns>
    /// The number of connections that took the message.
    /// </returns>
    [Benchmark]
    public int RetainThenPublishWithProperties_Repeats()
    {
        MqttPublish publish = new(s_topic, _first, MqttQoS.AtMostOnce, retain: true,
            PropertyBlock.FromValidated(_properties));
        _withProperties.Retain(publish);
        return _withProperties.PublishFrom(_publisher, publish);
    }

    /// <summary>
    /// Makes the next retained publish, whose payload is the other one of the two.
    /// </summary>
    /// <returns>
    /// The message, a view of the benchmark's own arrays.
    /// </returns>
    private MqttPublish Next()
    {
        _turn = !_turn;
        return new MqttPublish(s_topic, _turn ? _second : _first, MqttQoS.AtMostOnce, retain: true);
    }
}
