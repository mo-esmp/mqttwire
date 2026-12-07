using BenchmarkDotNet.Attributes;
using MqttWire.Server;

namespace MqttWire.Microbench;

/// <summary>
/// Measures the relief of <see cref="MqttWireServerOptions.MaxTotalOutgoingBytes"/> under overload (the design of the
/// limits across connections, 5.3): many connections, each with a write held and one small message waiting behind it,
/// fill the server's total to its limit of 64 KiB between them, and one message of 32 KiB to a connection whose write
/// is also held has to evict half of them, largest first, to fit. Each invocation is that one message, on connections
/// made afresh before it, since the evictions cannot be undone. The class is not sealed because BenchmarkDotNet
/// generates a class that derives from it.
/// </summary>
[MemoryDiagnoser]
[InvocationCount(1)]
public class TotalLimitOverloadBenchmarks
{
    /// <summary>
    /// The server's limit for one connection and for all together: 64 KiB, the least the options allow.
    /// </summary>
    private const int Limit = 65_536;

    /// <summary>
    /// The topic and payload of the message that asks for room: half the limit, so half the queues have to go.
    /// </summary>
    private const int AskedFor = Limit / 2;

    /// <summary>
    /// The topic of every message, one byte long, so that a message counts its payload and one byte more.
    /// </summary>
    private MqttTopic _topic;

    /// <summary>
    /// The payload of each small message, sized so that the queues fill the limit exactly; set in [GlobalSetup].
    /// </summary>
    private byte[] _small = null!;

    /// <summary>
    /// The payload of the message that asks for room; set in [GlobalSetup].
    /// </summary>
    private byte[] _large = null!;

    /// <summary>
    /// The server and its connections of the coming invocation; set in [IterationSetup], before each.
    /// </summary>
    private ServerConnections _server = null!;

    /// <summary>
    /// The links of the coming invocation's connections, every one with a write held; set in [IterationSetup].
    /// </summary>
    private ServerConnections.DiscardingLink[] _links = null!;

    /// <summary>
    /// The connection the large message is sent to; set in [IterationSetup].
    /// </summary>
    private MqttWireConnection _sender = null!;

    /// <summary>
    /// Gets or sets how many connections have a message waiting, and so how many small queues fill the limit; half of
    /// them are evicted.
    /// </summary>
    [Params(1_024, 4_096)]
    public int Queues { get; set; }

    /// <summary>
    /// Makes the payloads and the topic, and checks that the large message is taken once the room is made, since one
    /// that was not would pass for a fast one.
    /// </summary>
    /// <exception cref="InvalidOperationException">
    /// A message was not taken.
    /// </exception>
    [GlobalSetup]
    public void Setup()
    {
        _topic = MqttTopic.Create("t");
        _small = new byte[(Limit / Queues) - 1];
        _large = new byte[AskedFor - 1];
        Fill();
        Check(TrySend_EvictsHalfTheQueues());
        Drain();
    }

    /// <summary>
    /// Starts a server with the limit and connects <see cref="Queues"/> connections and the sender, each with a write
    /// held, and a small message waiting on each but the sender, so that the server's total is at its limit.
    /// </summary>
    /// <exception cref="InvalidOperationException">
    /// A message was not taken, or the total is not at its limit.
    /// </exception>
    [IterationSetup]
    public void Fill()
    {
        _server = new ServerConnections(static options =>
        {
            options.MaxOutgoingBytes = Limit;
            options.MaxTotalOutgoingBytes = Limit;
        });
        _links = new ServerConnections.DiscardingLink[Queues + 1];
        for (int i = 0; i < Queues; i++)
        {
            MqttWireConnection connection = _server.Connect($"q{i}", out _links[i]);
            Plug(connection, _links[i]);
            Check(connection.TrySend(_topic, _small, MqttQoS.AtMostOnce));
        }

        _sender = _server.Connect("sender", out _links[Queues]);
        Plug(_sender, _links[Queues]);
    }

    /// <summary>
    /// Sends the message that has to make room: it evicts half the connections, then waits behind the sender's write.
    /// </summary>
    /// <returns>
    /// What <c>TrySend</c> answered: <see cref="MqttSendResult.Taken"/>.
    /// </returns>
    [Benchmark]
    public MqttSendResult TrySend_EvictsHalfTheQueues() => _sender.TrySend(_topic, _large, MqttQoS.AtMostOnce);

    /// <summary>
    /// Releases every held write, so that the evicted connections end and the others write out what waits, and ends
    /// every connection.
    /// </summary>
    [IterationCleanup]
    public void Drain()
    {
        foreach (ServerConnections.DiscardingLink link in _links)
        {
            link.Release();
        }

        _server.Close();
    }

    /// <summary>
    /// Holds the connection's next write and sends it an empty message, which becomes that write: what is sent to it
    /// next waits.
    /// </summary>
    /// <param name="connection">
    /// The connection.
    /// </param>
    /// <param name="link">
    /// Its link.
    /// </param>
    /// <exception cref="InvalidOperationException">
    /// The message was not taken.
    /// </exception>
    private void Plug(MqttWireConnection connection, ServerConnections.DiscardingLink link)
    {
        link.HoldNextWrite();
        Check(connection.TrySend(_topic, ReadOnlyMemory<byte>.Empty, MqttQoS.AtMostOnce));
    }

    /// <summary>
    /// Throws unless a message was taken.
    /// </summary>
    /// <param name="result">
    /// What <c>TrySend</c> answered.
    /// </param>
    /// <exception cref="InvalidOperationException">
    /// It was not taken.
    /// </exception>
    private static void Check(MqttSendResult result)
    {
        if (result != MqttSendResult.Taken)
        {
            throw new InvalidOperationException($"A message was not taken: {result}.");
        }
    }
}
