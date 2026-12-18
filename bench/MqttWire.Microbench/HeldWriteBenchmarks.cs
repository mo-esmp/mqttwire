using BenchmarkDotNet.Attributes;
using MqttWire.Server;

namespace MqttWire.Microbench;

/// <summary>
/// Measures the server's send path behind a held write, where the messages a host sends wait in the slots of the
/// connection's queue. Each invocation holds the next write, as a network slow to take it would, and sends a batch:
/// the first message is written and its write held, and the others wait. It then releases the write, and the server
/// writes what waited, encoding each message then. A waiting slot grew from 32 bytes to 40 to hold the properties
/// (the publish properties' design, 7.1), which this measures before and after, at two sizes of batch. In a batch of
/// <see cref="Pooled"/>, the waiting messages fit the 64 slots of a queue the server's pool keeps, so the queue is
/// reused. In a batch of <see cref="Burst"/>, they grow the queue to 128 slots, which the pool does not keep, so
/// every invocation pays for the queue's storage. The connection's clock never moves, so no message expires while it
/// waits. The class is not sealed because BenchmarkDotNet generates a class that derives from it.
/// </summary>
[MemoryDiagnoser]
public class HeldWriteBenchmarks
{
    /// <summary>
    /// The messages of a batch whose waiting ones (all but the first) fit a queue the pool keeps.
    /// </summary>
    private const int Pooled = 64;

    /// <summary>
    /// The messages of a batch that outgrows a queue the pool keeps: well within the 1,000 a connection may hold
    /// by default.
    /// </summary>
    private const int Burst = 100;

    /// <summary>
    /// The payload of every message, 64 bytes.
    /// </summary>
    private readonly byte[] _payload = new byte[64];

    /// <summary>
    /// The lifetime of the messages that have one: an hour.
    /// </summary>
    private readonly TimeSpan? _lifetime = TimeSpan.FromHours(1);

    // Set in [GlobalSetup], before any benchmark runs, so it is never read as null.
    private ServerConnections _server = null!;

    // Set in [GlobalSetup], before any benchmark runs, so it is never read as null.
    private MqttWireConnection _connection = null!;

    // Set in [GlobalSetup], before any benchmark runs, so it is never read as null.
    private ServerConnections.DiscardingLink _link = null!;

    /// <summary>
    /// The topic of every message, encoded once, as a host does.
    /// </summary>
    private MqttTopic _topic;

    /// <summary>
    /// The properties of the messages that have them: those of <see cref="BenchPackets.Properties"/>, made once and
    /// shared, as a host does.
    /// </summary>
    private MqttMessageProperties _properties;

    /// <summary>
    /// Gets or sets a value indicating whether a listener enables every instrument of the server's meter (the design
    /// of metrics, 9.2); without one the server has its meter and nobody listens.
    /// </summary>
    [Params(false, true)]
    public bool Listener { get; set; }

    /// <summary>
    /// Starts the server, with or without the listener, connects the client and checks that every message of a batch is written.
    /// </summary>
    /// <exception cref="InvalidOperationException">
    /// A message was not taken, or not written once the held write was released.
    /// </exception>
    [GlobalSetup]
    public void Setup()
    {
        _topic = MqttTopic.Create("devices/benchmark/state");
        _properties = MqttMessageProperties.Create(BenchPackets.Properties);
        _server = new ServerConnections(configure: null, Listener);
        _connection = _server.Connect("held", out _link);

        // A batch that was not written would pass for a fast one.
        Check(SendPlain, Pooled);
        Check(SendWithLifetime, Pooled);
        Check(SendWithProperties, Pooled);
        Check(SendWithIdentifier, Pooled);
        Check(SendWithIdentifier, Burst);
        Check(SendPlain, Burst);
        Check(SendWithLifetime, Burst);
        Check(SendWithProperties, Burst);
    }

    /// <summary>
    /// Ends the connection.
    /// </summary>
    [GlobalCleanup]
    public void Cleanup() => _server.Close();

    /// <summary>
    /// Sends a batch that fits a pooled queue, with no lifetime and no property.
    /// </summary>
    /// <returns>
    /// The number of messages taken.
    /// </returns>
    [Benchmark(Baseline = true, OperationsPerInvoke = Pooled)]
    public int Pooled_TrySend() => SendPlain(Pooled);

    /// <summary>
    /// Sends a batch that fits a pooled queue, with a lifetime: each is written with the Message Expiry Interval
    /// left.
    /// </summary>
    /// <returns>
    /// The number of messages taken.
    /// </returns>
    [Benchmark(OperationsPerInvoke = Pooled)]
    public int Pooled_TrySend_WithLifetime() => SendWithLifetime(Pooled);

    /// <summary>
    /// Sends a batch that fits a pooled queue, with a lifetime and the properties of a request: they are counted when
    /// each message is taken and copied into its packet when it is written.
    /// </summary>
    /// <returns>
    /// The number of messages taken.
    /// </returns>
    [Benchmark(OperationsPerInvoke = Pooled)]
    public int Pooled_TrySend_WithProperties() => SendWithProperties(Pooled);

    /// <summary>
    /// Sends a batch that fits a pooled queue, with a Subscription Identifier and nothing else: it is kept in the
    /// word of each waiting message that holds its QoS, counted when the message is taken and written when it goes
    /// out.
    /// </summary>
    /// <returns>
    /// The number of messages taken.
    /// </returns>
    [Benchmark(OperationsPerInvoke = Pooled)]
    public int Pooled_TrySend_WithIdentifier() => SendWithIdentifier(Pooled);

    /// <summary>
    /// Sends a batch that outgrows a pooled queue, with a Subscription Identifier and nothing else.
    /// </summary>
    /// <returns>
    /// The number of messages taken.
    /// </returns>
    [Benchmark(OperationsPerInvoke = Burst)]
    public int Burst_TrySend_WithIdentifier() => SendWithIdentifier(Burst);

    /// <summary>
    /// Sends a batch that outgrows a pooled queue, with no lifetime and no property.
    /// </summary>
    /// <returns>
    /// The number of messages taken.
    /// </returns>
    [Benchmark(OperationsPerInvoke = Burst)]
    public int Burst_TrySend() => SendPlain(Burst);

    /// <summary>
    /// Sends a batch that outgrows a pooled queue, with a lifetime.
    /// </summary>
    /// <returns>
    /// The number of messages taken.
    /// </returns>
    [Benchmark(OperationsPerInvoke = Burst)]
    public int Burst_TrySend_WithLifetime() => SendWithLifetime(Burst);

    /// <summary>
    /// Sends a batch that outgrows a pooled queue, with a lifetime and the properties of a request.
    /// </summary>
    /// <returns>
    /// The number of messages taken.
    /// </returns>
    [Benchmark(OperationsPerInvoke = Burst)]
    public int Burst_TrySend_WithProperties() => SendWithProperties(Burst);

    /// <summary>
    /// Sends messages with no lifetime and no property behind a held write, then releases it.
    /// </summary>
    /// <param name="count">
    /// The number of messages.
    /// </param>
    /// <returns>
    /// The number of messages taken.
    /// </returns>
    private int SendPlain(int count)
    {
        _link.HoldNextWrite();
        int taken = 0;
        for (int i = 0; i < count; i++)
        {
            taken += _connection.TrySend(_topic, _payload, MqttQoS.AtMostOnce) == MqttSendResult.Taken ? 1 : 0;
        }

        _link.Release();
        return taken;
    }

    /// <summary>
    /// Sends messages with a lifetime behind a held write, then releases it.
    /// </summary>
    /// <param name="count">
    /// The number of messages.
    /// </param>
    /// <returns>
    /// The number of messages taken.
    /// </returns>
    private int SendWithLifetime(int count)
    {
        _link.HoldNextWrite();
        int taken = 0;
        for (int i = 0; i < count; i++)
        {
            taken += _connection.TrySend(_topic, _payload, MqttQoS.AtMostOnce, retain: false, _lifetime)
                == MqttSendResult.Taken ? 1 : 0;
        }

        _link.Release();
        return taken;
    }

    /// <summary>
    /// Sends messages with a lifetime and properties behind a held write, then releases it.
    /// </summary>
    /// <param name="count">
    /// The number of messages.
    /// </param>
    /// <returns>
    /// The number of messages taken.
    /// </returns>
    private int SendWithProperties(int count)
    {
        _link.HoldNextWrite();
        int taken = 0;
        for (int i = 0; i < count; i++)
        {
            taken += _connection.TrySend(_topic, _payload, MqttQoS.AtMostOnce, retain: false, _lifetime, _properties)
                == MqttSendResult.Taken ? 1 : 0;
        }

        _link.Release();
        return taken;
    }

    /// <summary>
    /// Sends messages with a Subscription Identifier of three bytes behind a held write, then releases it.
    /// </summary>
    /// <param name="count">
    /// The number of messages.
    /// </param>
    /// <returns>
    /// The number of messages taken.
    /// </returns>
    private int SendWithIdentifier(int count)
    {
        _link.HoldNextWrite();
        int taken = 0;
        for (int i = 0; i < count; i++)
        {
            taken += _connection.TrySend(_topic, _payload, MqttQoS.AtMostOnce, retain: false, expiresIn: null,
                properties: default, subscriptionIdentifier: 16_384) == MqttSendResult.Taken ? 1 : 0;
        }

        _link.Release();
        return taken;
    }

    /// <summary>
    /// Sends one batch and checks that every message was taken and written.
    /// </summary>
    /// <param name="send">
    /// What sends the batch.
    /// </param>
    /// <param name="count">
    /// The number of messages.
    /// </param>
    /// <exception cref="InvalidOperationException">
    /// A message was not taken, or not written once the held write was released.
    /// </exception>
    private void Check(Func<int, int> send, int count)
    {
        // The smallest such PUBLISH: fixed header 2, topic 2 + 23, properties length 1, payload 64.
        const long smallest = 2 + 2 + 23 + 1 + 64;
        long before = _link.BytesWritten;
        int taken = send(count);
        long written = _link.BytesWritten - before;
        if (taken != count || written < count * smallest)
        {
            throw new InvalidOperationException($"Of {count} messages, {taken} were taken and {written} bytes written.");
        }
    }
}
