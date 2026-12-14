using BenchmarkDotNet.Attributes;
using MqttWire.Server;

namespace MqttWire.Microbench;

/// <summary>
/// Measures the relief of <see cref="MqttWireServerOptions.MaxTotalOutgoingBytes"/> under overload (the design of the
/// limits across connections, 5.3): many connections, each with a write held and one small message waiting behind it,
/// fill the server's total to its limit of 64 KiB between them, and one message of 32 KiB to a connection whose write
/// is also held has to evict half of them, largest first, to fit. In the second shape the small queues fill half the
/// limit and one more connection the other half, so that evicting that one, the largest, is enough: the usual
/// overload, one reader that has fallen far behind. In the third the queues fill the limit as in the first and the
/// message is one byte more than one of them holds, so that two of the many have to go: the relief that needs its
/// array of unfinished evictions for one entry while its walk finds thousands of candidates. Each invocation is that
/// one message, on connections made afresh before it, since the evictions cannot be undone. The class is not sealed
/// because BenchmarkDotNet generates a class that derives from it.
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
    /// The payload of each small message of the second shape, sized so that the queues fill half the limit; set in
    /// [GlobalSetup].
    /// </summary>
    private byte[] _smaller = null!;

    /// <summary>
    /// The payload of the message that asks for room, and of the one large queue of the second shape; set in
    /// [GlobalSetup].
    /// </summary>
    private byte[] _large = null!;

    /// <summary>
    /// The payload of the message of the third shape, which counts one byte more than one small queue holds; set in
    /// [GlobalSetup].
    /// </summary>
    private byte[] _twoQueues = null!;

    /// <summary>
    /// The server and its connections of the coming invocation; set in [IterationSetup], before each.
    /// </summary>
    private ServerConnections _server = null!;

    /// <summary>
    /// The links of the coming invocation's connections, every one with a write held; the last entry is unused in
    /// the first shape. Set in [IterationSetup].
    /// </summary>
    private ServerConnections.DiscardingLink?[] _links = null!;

    /// <summary>
    /// The connection the large message is sent to; set in [IterationSetup].
    /// </summary>
    private MqttWireConnection _sender = null!;

    /// <summary>
    /// Gets or sets how many connections have a message waiting, and so how many small queues fill the limit; half of
    /// them are evicted in the first shape, two in the third.
    /// </summary>
    [Params(1_024, 4_096)]
    public int Queues { get; set; }

    /// <summary>
    /// Makes the payloads and the topic, and checks that each shape's message is taken once the room is made, since
    /// one that was not would pass for a fast one.
    /// </summary>
    /// <exception cref="InvalidOperationException">
    /// A message was not taken.
    /// </exception>
    [GlobalSetup]
    public void Setup()
    {
        _topic = MqttTopic.Create("t");
        _small = new byte[(Limit / Queues) - 1];
        _smaller = new byte[(Limit / 2 / Queues) - 1];
        _large = new byte[AskedFor - 1];
        _twoQueues = new byte[Limit / Queues];
        Fill();
        Check(TrySend_EvictsHalfTheQueues());
        Drain();
        Fill();
        Check(TrySend_EvictsTwoOfTheQueues());
        Drain();
        FillWithOneLargeQueue();
        Check(TrySend_EvictsTheOneLargeQueue());
        Drain();
    }

    /// <summary>
    /// Starts a server with the limit and connects <see cref="Queues"/> connections and the sender, each with a write
    /// held, and a small message waiting on each but the sender, so that the server's total is at its limit.
    /// </summary>
    /// <exception cref="InvalidOperationException">
    /// A message was not taken, or the total is not at its limit.
    /// </exception>
    [IterationSetup(Target = nameof(TrySend_EvictsHalfTheQueues) + "," + nameof(TrySend_EvictsTwoOfTheQueues))]
    public void Fill() => Fill(_small, withOneLargeQueue: false);

    /// <summary>
    /// Starts a server with the limit and connects <see cref="Queues"/> connections, one more and the sender, each
    /// with a write held: a small message waits on each of the first, half the limit between them, and one of half
    /// the limit on the one more, so that the server's total is at its limit and one connection holds half of it.
    /// </summary>
    /// <exception cref="InvalidOperationException">
    /// A message was not taken.
    /// </exception>
    [IterationSetup(Target = nameof(TrySend_EvictsTheOneLargeQueue))]
    public void FillWithOneLargeQueue() => Fill(_smaller, withOneLargeQueue: true);

    /// <summary>
    /// Sends the message that has to make room: it evicts half the connections, then waits behind the sender's write.
    /// </summary>
    /// <returns>
    /// What <c>TrySend</c> answered: <see cref="MqttSendResult.Taken"/>.
    /// </returns>
    [Benchmark]
    public MqttSendResult TrySend_EvictsHalfTheQueues() => _sender.TrySend(_topic, _large, MqttQoS.AtMostOnce);

    /// <summary>
    /// Sends the message that needs the room of two of the many queues: it evicts two connections, then waits behind
    /// the sender's write.
    /// </summary>
    /// <returns>
    /// What <c>TrySend</c> answered: <see cref="MqttSendResult.Taken"/>.
    /// </returns>
    [Benchmark]
    public MqttSendResult TrySend_EvictsTwoOfTheQueues() => _sender.TrySend(_topic, _twoQueues, MqttQoS.AtMostOnce);

    /// <summary>
    /// Sends the message that has to make room where one connection holds half the total: it evicts that one, then
    /// waits behind the sender's write.
    /// </summary>
    /// <returns>
    /// What <c>TrySend</c> answered: <see cref="MqttSendResult.Taken"/>.
    /// </returns>
    [Benchmark]
    public MqttSendResult TrySend_EvictsTheOneLargeQueue() => _sender.TrySend(_topic, _large, MqttQoS.AtMostOnce);

    /// <summary>
    /// Releases every held write, so that the evicted connections end and the others write out what waits, and ends
    /// every connection.
    /// </summary>
    [IterationCleanup]
    public void Drain()
    {
        foreach (ServerConnections.DiscardingLink? link in _links)
        {
            link?.Release();
        }

        _server.Close();
    }

    /// <summary>
    /// Starts the server and fills its total to the limit for either shape.
    /// </summary>
    /// <param name="small">
    /// The payload of the message that waits on each of the <see cref="Queues"/> connections.
    /// </param>
    /// <param name="withOneLargeQueue">
    /// Whether one more connection has a message of half the limit waiting.
    /// </param>
    /// <exception cref="InvalidOperationException">
    /// A message was not taken.
    /// </exception>
    private void Fill(byte[] small, bool withOneLargeQueue)
    {
        _server = new ServerConnections(static options =>
        {
            options.MaxOutgoingBytes = Limit;
            options.MaxTotalOutgoingBytes = Limit;
        });
        _links = new ServerConnections.DiscardingLink?[Queues + 2];
        for (int i = 0; i < Queues; i++)
        {
            Check(Connect($"q{i}", i).TrySend(_topic, small, MqttQoS.AtMostOnce));
        }

        _sender = Connect("sender", Queues);
        if (withOneLargeQueue)
        {
            Check(Connect("large", Queues + 1).TrySend(_topic, _large, MqttQoS.AtMostOnce));
        }
    }

    /// <summary>
    /// Connects a client and holds its first write with an empty message, so that what is sent to it next waits.
    /// </summary>
    /// <param name="clientId">
    /// The client id.
    /// </param>
    /// <param name="index">
    /// Where its link goes in <see cref="_links"/>.
    /// </param>
    /// <returns>
    /// The connection, its write held.
    /// </returns>
    /// <exception cref="InvalidOperationException">
    /// The connection was not admitted, or the message was not taken.
    /// </exception>
    private MqttWireConnection Connect(string clientId, int index)
    {
        MqttWireConnection connection = _server.Connect(clientId, out ServerConnections.DiscardingLink link);
        _links[index] = link;
        Plug(connection, link);
        return connection;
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
