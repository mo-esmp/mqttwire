using BenchmarkDotNet.Attributes;
using MqttWire.Server;

namespace MqttWire.Microbench;

/// <summary>
/// Measures what <see cref="MqttWireServerOptions.MaxTotalOutgoingBytes"/> costs a host that broadcasts from several
/// threads to clients of which a part has fallen behind (issue #72): the shape between
/// <see cref="TotalLimitBenchmarks.ContendedFanOut_TrySend"/>, where every client keeps up and the server's total is
/// never touched, and <see cref="TotalLimitBenchmarks.ContendedHeld_TrySend"/>, where every message waits and the
/// threads do nothing else. Four threads publish through one <see cref="MqttTopicRouter"/>, as a host does from
/// <see cref="IMqttWireHandler.OnPublish"/>: each publish is looked up in the router, its payload copied once, and
/// sent to 64 subscribers. <see cref="Behind"/> of every 64 have a write held, so that what they are sent waits and
/// is counted in the server's total; the others are written at once and never counted. When a thread has published
/// its messages it releases the held writes, which writes out what waited. In one shape each thread has a topic and
/// subscribers of its own, so that the threads share nothing but the router's table and the server's total; in the
/// other all four publish to one topic, and share its subscribers' locks as well. The limit, when set, is 1 GiB and
/// never reached. The class is not sealed because BenchmarkDotNet generates a class that derives from it.
/// </summary>
/// <remarks>
/// An invocation is <see cref="Rounds"/> rounds of that, not one. One round is about a tenth of a millisecond for
/// each thread, which is what the thread pool takes to wake the threads: an invocation of one round measured the
/// pool as much as the server, and differed from one process to the next by more than the limit costs (the report
/// of issue #72, section 3).
/// </remarks>
[MemoryDiagnoser]
public class TotalLimitBroadcastBenchmarks
{
    /// <summary>
    /// The threads that publish at once.
    /// </summary>
    private const int Workers = 4;

    /// <summary>
    /// The subscribers of each topic.
    /// </summary>
    private const int Subscribers = 64;

    /// <summary>
    /// The messages each thread publishes in one round: with four threads on one topic, fewer wait for one
    /// subscriber than the queue the server's pool keeps holds.
    /// </summary>
    private const int Publishes = 32;

    /// <summary>
    /// The rounds of one invocation: in each, writes are held, every thread publishes its messages, and the held
    /// writes are released.
    /// </summary>
    private const int Rounds = 8;

    /// <summary>
    /// How the threads are run: no more and no fewer than <see cref="Workers"/> at once.
    /// </summary>
    private static readonly ParallelOptions s_parallel = new() { MaxDegreeOfParallelism = Workers };

    /// <summary>
    /// The payload of every message, 64 bytes.
    /// </summary>
    private readonly byte[] _payload = new byte[64];

    /// <summary>
    /// Each thread's topic, as the bytes of the packet.
    /// </summary>
    private readonly byte[][] _topics = new byte[Workers][];

    /// <summary>
    /// The links of each thread's subscribers, in the order they subscribed.
    /// </summary>
    private readonly ServerConnections.DiscardingLink[][] _links = new ServerConnections.DiscardingLink[Workers][];

    /// <summary>
    /// The links of the subscribers of the one topic all the threads publish to.
    /// </summary>
    private readonly ServerConnections.DiscardingLink[] _sharedLinks = new ServerConnections.DiscardingLink[Subscribers];

    /// <summary>
    /// The topic all the threads publish to in the second shape, as the bytes of the packet.
    /// </summary>
    private readonly byte[] _sharedTopic = "broadcast/all"u8.ToArray();

    /// <summary>
    /// The router, as a host holds one.
    /// </summary>
    private readonly MqttTopicRouter _router = new();

    /// <summary>
    /// The deliveries taken in the invocation that runs, added by each thread when it has published.
    /// </summary>
    private int _taken;

    /// <summary>
    /// The server and its connections; set in [GlobalSetup], before any benchmark runs, so it is never read as null.
    /// </summary>
    private ServerConnections _server = null!;

    /// <summary>
    /// What one thread does with its own topic, made once so that no invocation allocates it; set in [GlobalSetup].
    /// </summary>
    private Action<int> _publishOwn = null!;

    /// <summary>
    /// What one thread publishes to the one topic; set in [GlobalSetup].
    /// </summary>
    private Action<int> _publishShared = null!;

    /// <summary>
    /// What one thread releases of the one topic's held writes; set in [GlobalSetup].
    /// </summary>
    private Action<int> _releaseShared = null!;

    /// <summary>
    /// Gets or sets a value indicating whether the server has <see cref="MqttWireServerOptions.MaxTotalOutgoingBytes"/>
    /// set, to 1 GiB.
    /// </summary>
    [Params(false, true)]
    public bool TotalLimit { get; set; }

    /// <summary>
    /// Gets or sets how many of each topic's 64 subscribers have fallen behind: one in sixteen, one in four, or all.
    /// </summary>
    [Params(4, 16, 64)]
    public int Behind { get; set; }

    /// <summary>
    /// Starts the server, with or without the limit, subscribes the connections, and checks that every delivery of
    /// each benchmark is taken, since one that was not would pass for a fast one.
    /// </summary>
    /// <exception cref="InvalidOperationException">
    /// The router did not take a subscription, or a delivery was not taken.
    /// </exception>
    [GlobalSetup]
    public void Setup()
    {
        _server = new ServerConnections(TotalLimit ? static options => options.MaxTotalOutgoingBytes = 1L << 30 : null);
        bool subscribed = true;
        for (int worker = 0; worker < Workers; worker++)
        {
            string topic = $"broadcast/worker{worker}";
            _topics[worker] = System.Text.Encoding.UTF8.GetBytes(topic);
            _links[worker] = new ServerConnections.DiscardingLink[Subscribers];
            for (int i = 0; i < Subscribers; i++)
            {
                MqttWireConnection connection = _server.Connect($"w{worker}-{i}", out _links[worker][i]);
                subscribed &= _router.Subscribe(connection, topic, MqttQoS.AtMostOnce);
            }
        }

        for (int i = 0; i < Subscribers; i++)
        {
            MqttWireConnection connection = _server.Connect($"all-{i}", out _sharedLinks[i]);
            subscribed &= _router.Subscribe(connection, "broadcast/all", MqttQoS.AtMostOnce);
        }

        if (!subscribed)
        {
            throw new InvalidOperationException("The router did not take a subscription.");
        }

        _publishOwn = PublishOwn;
        _publishShared = PublishShared;
        _releaseShared = ReleaseShared;
        Check(OwnTopics_Publish());
        Check(OneTopic_Publish());
    }

    /// <summary>
    /// Ends every connection.
    /// </summary>
    [GlobalCleanup]
    public void Cleanup() => _server.Close();

    /// <summary>
    /// Four threads at once, each publishing to a topic of its own with 64 subscribers of its own, of which the
    /// first <see cref="Behind"/> have a write held until the thread has published, round after round. Reported for
    /// each delivery.
    /// </summary>
    /// <returns>
    /// The number of deliveries taken.
    /// </returns>
    [Benchmark(Baseline = true, OperationsPerInvoke = Workers * Rounds * Publishes * Subscribers)]
    public int OwnTopics_Publish()
    {
        _taken = 0;
        Parallel.For(0, Workers, s_parallel, _publishOwn);
        return _taken;
    }

    /// <summary>
    /// Four threads at once, all publishing to one topic with 64 subscribers, of which the first <see cref="Behind"/>
    /// have a write held until every thread has published; the four then release a quarter of the held writes each,
    /// round after round. Reported for each delivery.
    /// </summary>
    /// <returns>
    /// The number of deliveries taken.
    /// </returns>
    [Benchmark(OperationsPerInvoke = Workers * Rounds * Publishes * Subscribers)]
    public int OneTopic_Publish()
    {
        _taken = 0;
        for (int round = 0; round < Rounds; round++)
        {
            for (int i = 0; i < Behind; i++)
            {
                _sharedLinks[i].HoldNextWrite();
            }

            Parallel.For(0, Workers, s_parallel, _publishShared);
            Parallel.For(0, Workers, s_parallel, _releaseShared);
        }

        return _taken;
    }

    /// <summary>
    /// One thread's part of <see cref="OwnTopics_Publish"/>: in each round it holds the writes of its subscribers
    /// that have fallen behind, publishes its messages, and releases those writes, which writes out what waited on
    /// this thread.
    /// </summary>
    /// <param name="worker">
    /// The thread's number, from 0.
    /// </param>
    private void PublishOwn(int worker)
    {
        ServerConnections.DiscardingLink[] links = _links[worker];
        int taken = 0;
        for (int round = 0; round < Rounds; round++)
        {
            for (int i = 0; i < Behind; i++)
            {
                links[i].HoldNextWrite();
            }

            for (int i = 0; i < Publishes; i++)
            {
                taken += _router.Publish(new MqttPublish(_topics[worker], _payload, MqttQoS.AtMostOnce, retain: false));
            }

            for (int i = 0; i < Behind; i++)
            {
                links[i].Release();
            }
        }

        Interlocked.Add(ref _taken, taken);
    }

    /// <summary>
    /// One thread's publishes of one round of <see cref="OneTopic_Publish"/>.
    /// </summary>
    /// <param name="worker">
    /// The thread's number; not used, since every thread publishes to the one topic.
    /// </param>
    private void PublishShared(int worker)
    {
        int taken = 0;
        for (int i = 0; i < Publishes; i++)
        {
            taken += _router.Publish(new MqttPublish(_sharedTopic, _payload, MqttQoS.AtMostOnce, retain: false));
        }

        Interlocked.Add(ref _taken, taken);
    }

    /// <summary>
    /// One thread's releases of one round of <see cref="OneTopic_Publish"/>: every fourth held write, from its own
    /// number on, each of which writes out on this thread what waited behind it.
    /// </summary>
    /// <param name="worker">
    /// The thread's number, from 0.
    /// </param>
    private void ReleaseShared(int worker)
    {
        for (int i = worker; i < Behind; i += Workers)
        {
            _sharedLinks[i].Release();
        }
    }

    /// <summary>
    /// Throws unless every delivery of a benchmark was taken.
    /// </summary>
    /// <param name="taken">
    /// The deliveries taken.
    /// </param>
    /// <exception cref="InvalidOperationException">
    /// Fewer were taken.
    /// </exception>
    private static void Check(int taken)
    {
        const int Expected = Workers * Rounds * Publishes * Subscribers;
        if (taken != Expected)
        {
            throw new InvalidOperationException($"{taken} of {Expected} deliveries were taken.");
        }
    }
}
