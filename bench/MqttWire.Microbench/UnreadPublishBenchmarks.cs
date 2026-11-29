using System.Buffers;
using System.Buffers.Binary;
using BenchmarkDotNet.Attributes;

namespace MqttWire.Microbench;

/// <summary>
/// Measures a QoS 1 publish whose acknowledgement the caller does not read, with its PUBACK, over a
/// <see cref="LoopbackLink"/>: <see cref="MqttWireClient.PublishAsync"/> with its task dropped, which leaves the
/// request's completion to the garbage collector, against <see cref="MqttWireClient.TryPublish"/>, which keeps none
/// (issue #53). The link leaves the publishes unacknowledged, and each benchmark plays the PUBACK back itself, so
/// the whole exchange runs on the benchmark's thread and has ended when the method returns: one publish is in
/// flight at a time, and the packet identifiers are given in order. The class is not sealed because BenchmarkDotNet
/// generates a class that derives from it.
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
    /// The packet identifier the client gave last; 0 before the first publish.
    /// </summary>
    private ushort _lastIdentifier;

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
    /// Checks that the run measured whole exchanges, then disposes the client, which closes the link.
    /// </summary>
    /// <returns>
    /// A task that completes when the client is disposed.
    /// </returns>
    /// <exception cref="InvalidOperationException">
    /// The connection ended during the run, or a publish is still in flight: a PUBACK did not match its publish, so
    /// the numbers are not those of a publish and its acknowledgement.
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
    /// Publishes 64 bytes at QoS 1 with <see cref="MqttWireClient.PublishAsync"/> and drops the task, then handles
    /// the PUBACK: the completion the publish took is completed and never read, so it does not go back to its pool.
    /// </summary>
    /// <returns>
    /// <see langword="true"/> when the publish was in flight before its PUBACK.
    /// </returns>
    [Benchmark(Baseline = true)]
    public bool PublishAsyncResultNotRead()
    {
        ValueTask<MqttRequestResult> unread = _client.PublishAsync(Topic, _payload, MqttQoS.AtLeastOnce);
        bool inFlight = !unread.IsCompleted;
        Acknowledge();
        return inFlight;
    }

    /// <summary>
    /// Publishes 64 bytes at QoS 1 with <see cref="MqttWireClient.TryPublish"/>, then handles the PUBACK: the record
    /// holds no completion, and the PUBACK only frees it.
    /// </summary>
    /// <returns>
    /// <see langword="true"/> when the publish was taken.
    /// </returns>
    [Benchmark]
    public bool TryPublish()
    {
        bool taken = _client.TryPublish(Topic, _payload, MqttQoS.AtLeastOnce, out _);
        Acknowledge();
        return taken;
    }

    /// <summary>
    /// Plays back the PUBACK for the publish just made; the read loop handles it before this returns.
    /// </summary>
    private void Acknowledge()
    {
        // The client gives the next identifier after the last, and wraps from 65,535 to 1 (design 6.9).
        _lastIdentifier = _lastIdentifier == ushort.MaxValue ? (ushort)1 : (ushort)(_lastIdentifier + 1);
        BinaryPrimitives.WriteUInt16BigEndian(_pubAck.AsSpan(2), _lastIdentifier);
        _link.Deliver(_pubAck);
    }
}
