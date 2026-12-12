using System.Buffers;
using BenchmarkDotNet.Attributes;
using MqttWire.Codec;

namespace MqttWire.Microbench;

/// <summary>
/// Measures the client's hot paths over a <see cref="LoopbackLink"/>: publishing at QoS 0, publishing at QoS 1 and
/// awaiting the PUBACK, and receiving a PUBLISH at QoS 0 and at QoS 1 (with the PUBACK the client writes). The
/// client is connected in <see cref="SetupAsync"/>, so only the publish or the receive is timed. The receives and
/// the QoS 0 publish run synchronously on the benchmark's thread; awaiting a PUBACK includes the asynchronous
/// continuation of the request's completion, which runs on the thread pool. The Allocated column is reported for
/// information; that the hot paths allocate nothing when they complete synchronously is asserted by the test
/// project, not here; <see cref="WebSocketClientBenchmarks"/> measures a read loop that waits. The class is not
/// sealed because BenchmarkDotNet generates a class that derives from it.
/// </summary>
[MemoryDiagnoser]
public class ClientBenchmarks
{
    /// <summary>
    /// The topic of every publish.
    /// </summary>
    private const string Topic = "bench/topic";

    /// <summary>
    /// A PUBLISH at QoS 0 to "a/b" with the payload "hi", as the server plays it back.
    /// </summary>
    private static readonly byte[] s_publishQoS0 = [0x30, 0x08, 0x00, 0x03, 0x61, 0x2F, 0x62, 0x00, 0x68, 0x69];

    /// <summary>
    /// A PUBLISH at QoS 1 to "a/b" with the payload "hi" and packet identifier 1, as the server plays it back.
    /// </summary>
    private static readonly byte[] s_publishQoS1 = [0x32, 0x0A, 0x00, 0x03, 0x61, 0x2F, 0x62, 0x00, 0x01, 0x00, 0x68, 0x69];

    /// <summary>
    /// The largest Correlation Data, 65,535 bytes, of <see cref="PublishQoS0WithLargestCorrelationData"/>.
    /// </summary>
    private static readonly byte[] s_largestCorrelationData = new byte[65_535];

    /// <summary>
    /// A QoS 0 PUBLISH to "a/b" with payload "hi" and two Subscription Identifiers, 7 and 16,384, as a server sends
    /// one message that matched two subscriptions: <c>0B 07</c> and <c>0B 80 80 01</c>.
    /// </summary>
    private static readonly byte[] s_publishQoS0WithSubscriptionIdentifiers =
        [0x30, 0x0E, 0x00, 0x03, 0x61, 0x2F, 0x62, 0x06, 0x0B, 0x07, 0x0B, 0x80, 0x80, 0x01, 0x68, 0x69];

    /// <summary>
    /// The payload of every publish, 64 bytes.
    /// </summary>
    private readonly byte[] _payload = new byte[64];

    /// <summary>
    /// A PUBLISH at QoS 0 to "a/b" with the payload "hi", a Message Expiry Interval and the properties of a request,
    /// <see cref="BenchPackets.Properties"/>, as the server plays it back; built in setup.
    /// </summary>
    private byte[] _publishQoS0WithProperties = [];

    /// <summary>
    /// The server end of the client's link.
    /// </summary>
    // Set in [GlobalSetup], before any benchmark runs, so it is never read as null.
    private LoopbackLink _link = null!;

    /// <summary>
    /// The connected client.
    /// </summary>
    // Set in [GlobalSetup], before any benchmark runs, so it is never read as null.
    private MqttWireClient _client = null!;

    /// <summary>
    /// The number of messages the client handed to its handler; read so the handler does real work.
    /// </summary>
    private int _messages;

    /// <summary>
    /// The lengths of the properties <see cref="ReadProperties"/> read, added up so the reading does real work.
    /// </summary>
    private int _propertyBytes;

    /// <summary>
    /// The sum of the Subscription Identifiers the handler of <see cref="ReceiveQoS0WithSubscriptionIdentifiers"/>
    /// has read.
    /// </summary>
    private long _identifierSum;

    /// <summary>
    /// Connects a client over a new loopback link, with the longest keep-alive, so that no PINGREQ runs during
    /// the measurement.
    /// </summary>
    /// <returns>
    /// A task that completes when the client is connected.
    /// </returns>
    /// <exception cref="InvalidOperationException">
    /// The loopback server did not accept the connection.
    /// </exception>
    [GlobalSetup]
    public Task SetupAsync() => ConnectAsync((in _) => _messages++);

    /// <summary>
    /// Builds the PUBLISH with properties and connects a client whose handler reads every property, as
    /// <see cref="SetupAsync"/> does; only <see cref="ReceiveQoS0WithProperties"/> runs on it, so the other
    /// benchmarks keep the handler they had.
    /// </summary>
    /// <returns>
    /// A task that completes when the client is connected.
    /// </returns>
    /// <exception cref="InvalidOperationException">
    /// The loopback server did not accept the connection.
    /// </exception>
    [GlobalSetup(Target = nameof(ReceiveQoS0WithProperties))]
    public Task SetupWithPropertiesAsync()
    {
        byte[] properties = BenchPackets.EncodeProperties();
        PublishFields fields = new()
        {
            Topic = "a/b"u8,
            QoS = MqttQoS.AtMostOnce,
            MessageExpiryInterval = 3600,
            Properties = properties,
        };
        _publishQoS0WithProperties = new byte[PublishCodec.GetSize(fields, 2)];
        PublishCodec.Write(_publishQoS0WithProperties, fields, "hi"u8);
        return ConnectAsync(ReadProperties);
    }

    /// <summary>
    /// Connects a client whose handler reads the Subscription Identifiers of each message, for
    /// <see cref="ReceiveQoS0WithSubscriptionIdentifiers"/>.
    /// </summary>
    /// <returns>
    /// A task that completes when the client is connected.
    /// </returns>
    [GlobalSetup(Target = nameof(ReceiveQoS0WithSubscriptionIdentifiers))]
    public Task SetupWithSubscriptionIdentifiersAsync() => ConnectAsync(ReadSubscriptionIdentifiers);

    /// <summary>
    /// Disposes the client, which closes the link.
    /// </summary>
    /// <returns>
    /// A task that completes when the client is disposed.
    /// </returns>
    [GlobalCleanup]
    public async Task CleanupAsync() => await _client.DisposeAsync().ConfigureAwait(false);

    /// <summary>
    /// Publishes 64 bytes at QoS 0 with a lifetime of an hour and the properties of a request,
    /// <see cref="BenchPackets.Properties"/>: as <see cref="PublishQoS0"/>, and the properties are measured, checked
    /// and encoded into the packet.
    /// </summary>
    /// <returns>
    /// The outcome, already completed.
    /// </returns>
    [Benchmark]
    public ValueTask<MqttRequestResult> PublishQoS0WithProperties() =>
        _client.PublishAsync(Topic, _payload, MqttQoS.AtMostOnce, TimeSpan.FromHours(1), BenchPackets.Properties);

    /// <summary>
    /// Publishes 64 bytes at QoS 0 with the largest Correlation Data, 65,535 bytes: the properties are measured and
    /// encoded into the packet, whose buffer is rented from the pool, and the packet written.
    /// </summary>
    /// <returns>
    /// The outcome, already completed.
    /// </returns>
    [Benchmark]
    public ValueTask<MqttRequestResult> PublishQoS0WithLargestCorrelationData() =>
        _client.PublishAsync(Topic, _payload, MqttQoS.AtMostOnce, null,
            new MqttPublishProperties { CorrelationData = s_largestCorrelationData });

    /// <summary>
    /// Publishes 64 bytes at QoS 0: the topic is checked and encoded, the packet encoded into a pooled buffer and
    /// written, and the buffer returned.
    /// </summary>
    /// <returns>
    /// The outcome, already completed.
    /// </returns>
    [Benchmark]
    public ValueTask<MqttRequestResult> PublishQoS0() => _client.PublishAsync(Topic, _payload, MqttQoS.AtMostOnce);

    /// <summary>
    /// Publishes 64 bytes at QoS 1 and waits for the PUBACK, which the loopback server hands to the read loop from
    /// the thread pool: the identifier is taken and freed, the read loop runs on a pool thread, and the request's
    /// completion continues on the thread pool.
    /// </summary>
    /// <returns>
    /// The outcome, completed by the PUBACK.
    /// </returns>
    [Benchmark]
    public ValueTask<MqttRequestResult> PublishQoS1AwaitAck() => _client.PublishAsync(Topic, _payload, MqttQoS.AtLeastOnce);

    /// <summary>
    /// Receives a QoS 0 PUBLISH: the read loop reads it into a pooled buffer, decodes it and hands it to the
    /// handler.
    /// </summary>
    /// <returns>
    /// The number of messages handled so far.
    /// </returns>
    [Benchmark]
    public int ReceiveQoS0()
    {
        _link.Deliver(s_publishQoS0);
        return _messages;
    }

    /// <summary>
    /// Receives a QoS 1 PUBLISH: as <see cref="ReceiveQoS0"/>, and the read loop then writes its PUBACK.
    /// </summary>
    /// <returns>
    /// The number of messages handled so far.
    /// </returns>
    [Benchmark]
    public int ReceiveQoS1()
    {
        _link.Deliver(s_publishQoS1);
        return _messages;
    }

    /// <summary>
    /// Receives a QoS 0 PUBLISH with a Message Expiry Interval and the properties of a request: as
    /// <see cref="ReceiveQoS0"/>, and the codec validates the properties and the handler reads every one of them.
    /// </summary>
    /// <returns>
    /// The lengths of the properties read so far.
    /// </returns>
    [Benchmark]
    public int ReceiveQoS0WithProperties()
    {
        _link.Deliver(_publishQoS0WithProperties);
        return _propertyBytes;
    }

    /// <summary>
    /// Receives a QoS 0 PUBLISH with two Subscription Identifiers: as <see cref="ReceiveQoS0"/>, and the codec
    /// validates the two properties and the handler reads both identifiers.
    /// </summary>
    /// <returns>
    /// The sum of the identifiers read so far.
    /// </returns>
    [Benchmark]
    public long ReceiveQoS0WithSubscriptionIdentifiers()
    {
        _link.Deliver(s_publishQoS0WithSubscriptionIdentifiers);
        return _identifierSum;
    }

    /// <summary>
    /// Connects a client over a new loopback link, with the longest keep-alive, so that no PINGREQ runs during
    /// the measurement.
    /// </summary>
    /// <param name="handler">
    /// The client's message handler.
    /// </param>
    /// <returns>
    /// A task that completes when the client is connected.
    /// </returns>
    /// <exception cref="InvalidOperationException">
    /// The loopback server did not accept the connection.
    /// </exception>
    private async Task ConnectAsync(MqttMessageHandler handler)
    {
        _link = new LoopbackLink();
        MqttWireClientOptions options = new()
        {
            Uri = new Uri("ws://loopback/mqtt"),
            ClientId = "bench",
            KeepAlive = TimeSpan.FromSeconds(ushort.MaxValue),
        };
        _client = new MqttWireClient(options, handler, null, _link, TimeProvider.System, ArrayPool<byte>.Shared);
        MqttConnectAck ack = await _client.ConnectAsync().ConfigureAwait(false);
        if (!ack.IsConnected)
        {
            throw new InvalidOperationException($"The loopback server refused the connection: {ack.Failure}.");
        }
    }

    /// <summary>
    /// The handler of <see cref="ReceiveQoS0WithSubscriptionIdentifiers"/>: reads every Subscription Identifier of
    /// the message, as a handler that dispatches by them does.
    /// </summary>
    /// <param name="message">
    /// The message received.
    /// </param>
    private void ReadSubscriptionIdentifiers(in MqttPublish message)
    {
        foreach (uint identifier in message.SubscriptionIdentifiers)
        {
            _identifierSum += identifier;
        }
    }

    /// <summary>
    /// The handler of <see cref="ReceiveQoS0WithProperties"/>: reads every property of the message, as a handler
    /// that answers a request does.
    /// </summary>
    /// <param name="message">
    /// The message received.
    /// </param>
    private void ReadProperties(in MqttPublish message)
    {
        int total = (int)message.PayloadFormat + message.ContentType.Length + message.ResponseTopic.Length
            + message.CorrelationData.Length + (message.MessageExpiryInterval.HasValue ? 1 : 0);
        foreach (MqttUtf8UserProperty property in message.UserProperties)
        {
            total += property.Name.Length + property.Value.Length;
        }

        _propertyBytes += total;
    }
}
