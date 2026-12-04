using System.Buffers;
using System.Buffers.Binary;
using BenchmarkDotNet.Attributes;

namespace MqttWire.Microbench;

/// <summary>
/// Measures a QoS 1 publish whose acknowledgement the caller does not read, with its PUBACK, over a
/// <see cref="LoopbackLink"/>: <see cref="MqttWireClient.PublishAsync(string, ReadOnlyMemory{byte}, MqttQoS)"/> with its task dropped, which leaves the
/// request's completion to the garbage collector, against <see cref="MqttWireClient.TryPublish(string, ReadOnlySpan{byte}, MqttQoS, out MqttRequestStatus)"/>, which keeps none
/// (issue #53). The link leaves the publishes unacknowledged, and each benchmark plays the PUBACK back itself, so
/// the whole exchange runs on the benchmark's thread and has ended when the method returns, with one publish in
/// flight at a time. Both benchmarks are checked the same way, at the link: the PUBACK carries the identifier of
/// the PUBLISH the link received, and an invocation whose publish did not reach the link throws, so a publish that
/// the client refused cannot pass for a measurement. Neither reads the outcome the client reports: the baseline
/// drops its task without asking for its status, as the caller it stands for does. The class is not sealed because
/// BenchmarkDotNet generates a class that derives from it.
/// </summary>
[MemoryDiagnoser]
public class UnreadPublishBenchmarks
{
    /// <summary>
    /// The topic of every publish.
    /// </summary>
    private const string Topic = "bench/topic";

    /// <summary>
    /// The payload of every publish, 64 bytes.
    /// </summary>
    private readonly byte[] _payload = new byte[64];

    /// <summary>
    /// The PUBACK played back after each publish; its packet identifier is overwritten each time.
    /// </summary>
    private readonly byte[] _pubAck = [0x40, 0x02, 0x00, 0x00];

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
    /// Connects a client over a new loopback link that leaves the publishes unacknowledged, with the longest
    /// keep-alive, so that no PINGREQ runs during the measurement.
    /// </summary>
    /// <returns>
    /// A task that completes when the client is connected.
    /// </returns>
    /// <exception cref="InvalidOperationException">
    /// The loopback server did not accept the connection.
    /// </exception>
    [GlobalSetup]
    public async Task SetupAsync()
    {
        _link = new LoopbackLink { LeavesPublishesUnacknowledged = true };
        MqttWireClientOptions options = new()
        {
            Uri = new Uri("ws://loopback/mqtt"),
            ClientId = "bench",
            KeepAlive = TimeSpan.FromSeconds(ushort.MaxValue),
        };
        _client = new MqttWireClient(options, null, null, _link, TimeProvider.System, ArrayPool<byte>.Shared);
        MqttConnectAck ack = await _client.ConnectAsync().ConfigureAwait(false);
        if (!ack.IsConnected)
        {
            throw new InvalidOperationException($"The loopback server refused the connection: {ack.Failure}.");
        }
    }

    /// <summary>
    /// Checks that every PUBACK ended its exchange, then disposes the client, which closes the link. That each
    /// publish was written is checked in every invocation (<see cref="Acknowledge"/>).
    /// </summary>
    /// <returns>
    /// A task that completes when the client is disposed.
    /// </returns>
    /// <exception cref="InvalidOperationException">
    /// The connection ended during the run, or a publish is still in flight, so the numbers are not those of a
    /// publish and its acknowledgement.
    /// </exception>
    [GlobalCleanup]
    public async Task CleanupAsync()
    {
        bool measuredWholeExchanges = _client.IsConnected && _client.RequestsInFlight == 0;
        await _client.DisposeAsync().ConfigureAwait(false);
        if (!measuredWholeExchanges)
        {
            throw new InvalidOperationException("The run did not end connected with nothing in flight.");
        }
    }

    /// <summary>
    /// Publishes 64 bytes at QoS 1 with <see cref="MqttWireClient.PublishAsync(string, ReadOnlyMemory{byte}, MqttQoS)"/> and drops the task without
    /// touching it, then handles the PUBACK: the completion the publish took is completed and never read, so it
    /// does not go back to its pool.
    /// </summary>
    /// <returns>
    /// The packet identifier of the PUBLISH the link received and acknowledged.
    /// </returns>
    /// <exception cref="InvalidOperationException">
    /// The publish did not reach the link.
    /// </exception>
    [Benchmark(Baseline = true)]
    public ushort PublishAsyncResultNotRead()
    {
        _ = _client.PublishAsync(Topic, _payload, MqttQoS.AtLeastOnce);
        return Acknowledge();
    }

    /// <summary>
    /// Publishes 64 bytes at QoS 1 with <see cref="MqttWireClient.TryPublish(string, ReadOnlySpan{byte}, MqttQoS, out MqttRequestStatus)"/>, then handles the PUBACK: the record
    /// holds no completion, and the PUBACK only frees it.
    /// </summary>
    /// <returns>
    /// The packet identifier of the PUBLISH the link received and acknowledged.
    /// </returns>
    /// <exception cref="InvalidOperationException">
    /// The publish did not reach the link.
    /// </exception>
    [Benchmark]
    public ushort TryPublish()
    {
        _client.TryPublish(Topic, _payload, MqttQoS.AtLeastOnce, out _);
        return Acknowledge();
    }

    /// <summary>
    /// Publishes as <see cref="TryPublish"/> does, with a lifetime of an hour and the properties of a request,
    /// <see cref="BenchPackets.Properties"/>, which are measured, checked, encoded and copied into the packet.
    /// </summary>
    /// <returns>
    /// The packet identifier of the PUBLISH the link received and acknowledged.
    /// </returns>
    /// <exception cref="InvalidOperationException">
    /// The publish did not reach the link.
    /// </exception>
    [Benchmark]
    public ushort TryPublishWithProperties()
    {
        _client.TryPublish(Topic, _payload, MqttQoS.AtLeastOnce, TimeSpan.FromHours(1), BenchPackets.Properties, out _);
        return Acknowledge();
    }

    /// <summary>
    /// Plays back the PUBACK for the PUBLISH the link has just received; the read loop handles it before this
    /// returns.
    /// </summary>
    /// <returns>
    /// The packet identifier acknowledged, the one the PUBLISH carried.
    /// </returns>
    /// <exception cref="InvalidOperationException">
    /// The link received no PUBLISH since the last acknowledgement: the publish just made was refused or not written.
    /// </exception>
    private ushort Acknowledge()
    {
        ushort identifier = _link.TakeUnacknowledgedIdentifier();
        BinaryPrimitives.WriteUInt16BigEndian(_pubAck.AsSpan(2), identifier);
        _link.Deliver(_pubAck);
        return identifier;
    }
}
