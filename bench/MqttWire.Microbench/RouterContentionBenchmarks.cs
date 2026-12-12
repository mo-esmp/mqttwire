using BenchmarkDotNet.Attributes;
using MqttWire.Server;

namespace MqttWire.Microbench;

/// <summary>
/// Measures what publishers on several threads cost each other: each of <see cref="Workers"/> threads publishes to a
/// topic of its own with one subscriber of its own, so nothing is shared but the table. The tables written by hand
/// take one lock for every publish; <see cref="MqttTopicRouter"/> takes none. Two more cases share a route: all the
/// threads publish to one topic with one subscriber, and to one topic whose group of shared subscribers has a member
/// for each thread, whose cursor every publish reads and writes with no lock. The class is not sealed because
/// BenchmarkDotNet generates a class that derives from it.
/// </summary>
[MemoryDiagnoser]
public class RouterContentionBenchmarks
{
    /// <summary>
    /// The number of threads that publish at once.
    /// </summary>
    private const int Workers = 4;

    /// <summary>
    /// The number of messages each of them publishes in one invocation: enough for the cost of starting the threads
    /// to be small beside them.
    /// </summary>
    private const int PublishesPerWorker = 2_000;

    /// <summary>
    /// How the threads are run: no more and no fewer than <see cref="Workers"/> at once.
    /// </summary>
    private static readonly ParallelOptions s_parallel = new() { MaxDegreeOfParallelism = Workers };

    /// <summary>
    /// The payload of every message.
    /// </summary>
    private readonly byte[] _payload = new byte[64];

    /// <summary>
    /// Each worker's topic, as the bytes of the packet.
    /// </summary>
    private readonly byte[][] _topics = new byte[Workers][];

    /// <summary>
    /// The test host's table as it was before the router.
    /// </summary>
    private readonly RouterBenchmarks.LockedTable _locked = new();

    /// <summary>
    /// The sample's table as it was before the router.
    /// </summary>
    private readonly RouterBenchmarks.SnapshotTable _snapshots = new();

    /// <summary>
    /// The router.
    /// </summary>
    private readonly MqttTopicRouter _router = new();

    /// <summary>
    /// The router of the shared route cases, with shared subscriptions on, round-robin.
    /// </summary>
    private readonly MqttTopicRouter _sharedRouter = new(new MqttTopicRouterOptions { SharedSubscriptions = true });

    // Set in [GlobalSetup], before any benchmark runs, so it is never read as null.
    private ServerConnections _server = null!;

    // Set in [GlobalSetup]: the work of one thread on each table, made once so that no invocation allocates them.
    private Action<int> _publishLocked = null!;

    // Set in [GlobalSetup]: see _publishLocked.
    private Action<int> _publishSnapshots = null!;

    // Set in [GlobalSetup]: see _publishLocked.
    private Action<int> _publishRouter = null!;

    // Set in [GlobalSetup]: see _publishLocked.
    private Action<int> _publishOneTopic = null!;

    // Set in [GlobalSetup]: see _publishLocked.
    private Action<int> _publishOneGroup = null!;

    /// <summary>
    /// Starts the server and gives each worker a topic with one subscriber, in the three tables; and, in the router
    /// of the shared route cases, one subscriber to <c>groups/one</c> and a member for each worker in the group of
    /// <c>groups/shared</c>.
    /// </summary>
    [GlobalSetup]
    public void Setup()
    {
        _server = new ServerConnections();
        for (int i = 0; i < Workers; i++)
        {
            string topic = $"groups/worker{i}";
            _topics[i] = System.Text.Encoding.UTF8.GetBytes(topic);
            MqttWireConnection connection = _server.Connect($"c{i}");
            _locked.Subscribe(topic, connection, MqttQoS.AtMostOnce);
            _snapshots.Join(topic, connection, MqttQoS.AtMostOnce);
            if (!_router.Subscribe(connection, topic, MqttQoS.AtMostOnce))
            {
                throw new InvalidOperationException("The router did not take the subscription.");
            }

            // A table that did not reach the subscriber would pass for a fast one.
            if (_locked.Publish(new MqttPublish(_topics[i], _payload, MqttQoS.AtMostOnce, retain: false)) != 1
                || _snapshots.Publish(new MqttPublish(_topics[i], _payload, MqttQoS.AtMostOnce, retain: false)) != 1
                || _router.Publish(new MqttPublish(_topics[i], _payload, MqttQoS.AtMostOnce, retain: false)) != 1)
            {
                throw new InvalidOperationException("A table did not send the message to its subscriber.");
            }
        }

        SetupSharedRoutes();
        _publishLocked = worker =>
        {
            for (int i = 0; i < PublishesPerWorker; i++)
            {
                _locked.Publish(new MqttPublish(_topics[worker], _payload, MqttQoS.AtMostOnce, retain: false));
            }
        };
        _publishSnapshots = worker =>
        {
            for (int i = 0; i < PublishesPerWorker; i++)
            {
                _snapshots.Publish(new MqttPublish(_topics[worker], _payload, MqttQoS.AtMostOnce, retain: false));
            }
        };
        _publishRouter = worker =>
        {
            for (int i = 0; i < PublishesPerWorker; i++)
            {
                _router.Publish(new MqttPublish(_topics[worker], _payload, MqttQoS.AtMostOnce, retain: false));
            }
        };
        _publishOneTopic = _ =>
        {
            for (int i = 0; i < PublishesPerWorker; i++)
            {
                _sharedRouter.Publish(new MqttPublish("groups/one"u8, _payload, MqttQoS.AtMostOnce, retain: false));
            }
        };
        _publishOneGroup = _ =>
        {
            for (int i = 0; i < PublishesPerWorker; i++)
            {
                _sharedRouter.Publish(new MqttPublish("groups/shared"u8, _payload, MqttQoS.AtMostOnce, retain: false));
            }
        };
    }

    /// <summary>
    /// Subscribes the connections of the shared route cases: one to <c>groups/one</c>, and one member for each worker
    /// to the group of <c>groups/shared</c>.
    /// </summary>
    /// <exception cref="InvalidOperationException">
    /// The router did not take a subscription, or a publish did not reach its recipient.
    /// </exception>
    private void SetupSharedRoutes()
    {
        bool subscribed = _sharedRouter.Subscribe(_server.Connect("one"), "groups/one", MqttQoS.AtMostOnce);
        for (int i = 0; i < Workers; i++)
        {
            subscribed &= _sharedRouter.Subscribe(_server.Connect($"member{i}"), "$share/g/groups/shared",
                MqttQoS.AtMostOnce);
        }

        if (!subscribed
            || _sharedRouter.Publish(new MqttPublish("groups/one"u8, _payload, MqttQoS.AtMostOnce, retain: false)) != 1
            || _sharedRouter.Publish(new MqttPublish("groups/shared"u8, _payload, MqttQoS.AtMostOnce, retain: false)) != 1)
        {
            throw new InvalidOperationException("The shared routes did not reach their recipients.");
        }
    }

    /// <summary>
    /// Ends the connections.
    /// </summary>
    [GlobalCleanup]
    public void Cleanup() => _server.Close();

    /// <summary>
    /// Four threads publish through the test host's former table, each taking its lock for every message.
    /// </summary>
    [Benchmark(Baseline = true, OperationsPerInvoke = Workers * PublishesPerWorker)]
    public void LockedTable_FourPublishers() => Parallel.For(0, Workers, s_parallel, _publishLocked);

    /// <summary>
    /// Four threads publish through the sample's former table, each taking its lock for every message.
    /// </summary>
    [Benchmark(OperationsPerInvoke = Workers * PublishesPerWorker)]
    public void SnapshotTable_FourPublishers() => Parallel.For(0, Workers, s_parallel, _publishSnapshots);

    /// <summary>
    /// Four threads publish through the router, which takes no lock.
    /// </summary>
    [Benchmark(OperationsPerInvoke = Workers * PublishesPerWorker)]
    public void Router_FourPublishers() => Parallel.For(0, Workers, s_parallel, _publishRouter);

    /// <summary>
    /// Four threads publish through the router to one topic with one subscriber, whose route they share.
    /// </summary>
    [Benchmark(OperationsPerInvoke = Workers * PublishesPerWorker)]
    public void Router_FourPublishersToOneTopic() => Parallel.For(0, Workers, s_parallel, _publishOneTopic);

    /// <summary>
    /// Four threads publish through the router to one topic with a group of four members, whose cursor they share.
    /// </summary>
    [Benchmark(OperationsPerInvoke = Workers * PublishesPerWorker)]
    public void Router_FourPublishersToOneGroup() => Parallel.For(0, Workers, s_parallel, _publishOneGroup);
}
