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
/// other all four publish to one topic, and share its subscribers' locks as well. The one topic is measured twice:
/// in rounds that leave 127 messages waiting for each subscriber that is behind, more than a queue of the server's
/// pool holds, so that every round pays for queues that grow and are dropped (<see cref="OneTopic_Publish"/>); and
/// in rounds of half as many, where 63 wait and the queues come from the pool and go back to it
/// (<see cref="OneTopic_PublishPooled"/>). The limit, when set, is 1 GiB and never reached. The class is not sealed
/// because BenchmarkDotNet generates a class that derives from it.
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
    /// The messages each thread publishes in one round. The shared topic has 127 waiting per held subscriber,
    /// so its queue grows past the pool's limit. The pooled case splits that round in two.
    /// </summary>
    private const int Publishes = 32;

    /// <summary>
    /// The messages each worker sends before a pooled drain. One of the 64 writes is held and 63 wait.
    /// </summary>
    private const int PooledPublishes = Publishes / 2;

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
    /// Subscribers whose concurrent publishes can hand the send path to a thread pool worker.
    /// </summary>
    private readonly MqttWireConnection[] _sharedConnections = new MqttWireConnection[Subscribers];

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
    /// The shorter batch for the shared topic, bound once in setup.
    /// </summary>
    private Action<int> _publishPooled = null!;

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
            _sharedConnections[i] = connection;
            subscribed &= _router.Subscribe(connection, "broadcast/all", MqttQoS.AtMostOnce);
        }

        if (!subscribed)
        {
            throw new InvalidOperationException("The router did not take a subscription.");
        }

        _publishOwn = PublishOwn;
        _publishShared = _ => PublishShared(Publishes);
        _publishPooled = _ => PublishShared(PooledPublishes);
        _releaseShared = ReleaseShared;
        Check(OwnTopics_Publish());
        Check(OneTopic_Publish());
        Check(OneTopic_PublishPooled());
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
    public int OneTopic_Publish() => RunShared(_publishShared, Rounds);

    /// <summary>
    /// Publishes the same number of deliveries on one topic with 63 waiting for each held subscriber, so the
    /// queue fits the pool when the writes drain. Each half round includes its own publish and release loops.
    /// </summary>
    /// <returns>
    /// The number of deliveries taken.
    /// </returns>
    [Benchmark(OperationsPerInvoke = Workers * Rounds * Publishes * Subscribers)]
    public int OneTopic_PublishPooled() => RunShared(_publishPooled, Rounds * 2);

    /// <summary>
    /// Holds writes until all workers have published a batch, then drains them before the next round.
    /// </summary>
    /// <param name="publish">
    /// The batch each worker publishes.
    /// </param>
    /// <param name="rounds">
    /// How many batches each worker publishes.
    /// </param>
    /// <returns>
    /// The number of deliveries taken across all workers.
    /// </returns>
    private int RunShared(Action<int> publish, int rounds)
    {
        _taken = 0;
        for (int round = 0; round < rounds; round++)
        {
            for (int i = 0; i < Behind; i++)
            {
                _sharedLinks[i].HoldNextWrite();
            }

            Parallel.For(0, Workers, s_parallel, publish);
            Parallel.For(0, Workers, s_parallel, _releaseShared);

            // Concurrent publishers can queue behind a fast write too. After the inline write limit its
            // continuation runs on another thread. Never carry that work into the next round.
            for (int i = Behind; i < Subscribers; i++)
            {
                if (_sharedConnections[i].GetCounts().IsWriting)
                {
                    WaitForDrain(_sharedConnections[i]);
                }
            }
        }

        Check(_taken);
        return _taken;
    }

    /// <summary>
    /// Waits for a handover on a subscriber whose link takes every write immediately.
    /// </summary>
    /// <param name="connection">
    /// The subscriber with a write still in progress.
    /// </param>
    /// <exception cref="TimeoutException">
    /// The worker failed to drain its queue.
    /// </exception>
    private static void WaitForDrain(MqttWireConnection connection)
    {
        long start = Environment.TickCount64;
        SpinWait wait = default;
        while (connection.GetCounts().IsWriting)
        {
            if (Environment.TickCount64 - start >= 30_000)
            {
                throw new TimeoutException("The shared subscriber's writes did not drain.");
            }

            wait.SpinOnce(sleep1Threshold: -1);
        }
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
    /// <param name="messages">
    /// How many messages this worker sends before the held writes are released.
    /// </param>
    private void PublishShared(int messages)
    {
        int taken = 0;
        for (int i = 0; i < messages; i++)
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
