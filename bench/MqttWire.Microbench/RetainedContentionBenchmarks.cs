using BenchmarkDotNet.Attributes;
using MqttWire.Server;

namespace MqttWire.Microbench;

/// <summary>
/// Measures what retained publishes on several threads cost each other: <see cref="Workers"/> threads change a
/// retained message at once, each on a topic of its own and all on one topic, which takes the store's lock for every
/// message; and they repeat the message that is kept, which takes none. The class is not sealed because
/// BenchmarkDotNet generates a class that derives from it.
/// </summary>
[MemoryDiagnoser]
public class RetainedContentionBenchmarks
{
    /// <summary>
    /// The number of threads that retain at once.
    /// </summary>
    private const int Workers = 4;

    /// <summary>
    /// The number of messages each of them retains in one invocation: enough for the cost of starting the threads
    /// to be small beside them.
    /// </summary>
    private const int RetainsPerWorker = 2_000;

    /// <summary>
    /// How the threads are run: no more and no fewer than <see cref="Workers"/> at once.
    /// </summary>
    private static readonly ParallelOptions s_parallel = new() { MaxDegreeOfParallelism = Workers };

    /// <summary>
    /// The two payloads of 64 bytes that take turns, so that a publish changes the message.
    /// </summary>
    private readonly byte[][] _payloads = [new byte[64], [.. Enumerable.Repeat((byte)1, 64)]];

    /// <summary>
    /// Each worker's topic, as the bytes of the packet.
    /// </summary>
    private readonly byte[][] _topics = new byte[Workers][];

    /// <summary>
    /// The router.
    /// </summary>
    private readonly MqttTopicRouter _router = new();

    // Set in [GlobalSetup]: the work of one thread, made once so that no invocation allocates it.
    private Action<int> _changeOwnTopic = null!;

    // Set in [GlobalSetup]: see _changeOwnTopic.
    private Action<int> _changeOneTopic = null!;

    // Set in [GlobalSetup]: see _changeOwnTopic.
    private Action<int> _repeatOneTopic = null!;

    /// <summary>
    /// Stores a first message for every topic and makes the work of the threads.
    /// </summary>
    [GlobalSetup]
    public void Setup()
    {
        for (int i = 0; i < Workers; i++)
        {
            _topics[i] = System.Text.Encoding.UTF8.GetBytes($"state/worker{i}");
            if (_router.Retain(new MqttPublish(_topics[i], _payloads[0], MqttQoS.AtMostOnce, retain: true))
                != MqttRetainResult.Stored)
            {
                throw new InvalidOperationException("The router did not keep the message.");
            }
        }

        // A topic of its own for the publishes that repeat, so that the others do not change what it repeats.
        byte[] steady = "state/steady"u8.ToArray();
        _router.Retain(new MqttPublish(steady, _payloads[0], MqttQoS.AtMostOnce, retain: true));
        _changeOwnTopic = worker =>
        {
            for (int i = 0; i < RetainsPerWorker; i++)
            {
                _router.Retain(new MqttPublish(_topics[worker], _payloads[i & 1], MqttQoS.AtMostOnce, retain: true));
            }
        };
        _changeOneTopic = _ =>
        {
            for (int i = 0; i < RetainsPerWorker; i++)
            {
                _router.Retain(new MqttPublish(_topics[0], _payloads[i & 1], MqttQoS.AtMostOnce, retain: true));
            }
        };
        _repeatOneTopic = _ =>
        {
            for (int i = 0; i < RetainsPerWorker; i++)
            {
                _router.Retain(new MqttPublish(steady, _payloads[0], MqttQoS.AtMostOnce, retain: true));
            }
        };
    }

    /// <summary>
    /// Four threads change the retained message of a topic of their own: they share the store's lock and nothing
    /// else.
    /// </summary>
    [Benchmark(Baseline = true, OperationsPerInvoke = Workers * RetainsPerWorker)]
    public void Retain_Changed_FourThreadsFourTopics() => Parallel.For(0, Workers, s_parallel, _changeOwnTopic);

    /// <summary>
    /// Four threads change the retained message of one topic. A thread that finds the message another thread has
    /// just stored takes the path of a message that repeats.
    /// </summary>
    [Benchmark(OperationsPerInvoke = Workers * RetainsPerWorker)]
    public void Retain_Changed_FourThreadsOneTopic() => Parallel.For(0, Workers, s_parallel, _changeOneTopic);

    /// <summary>
    /// Four threads repeat the retained message of one topic, which takes no lock.
    /// </summary>
    [Benchmark(OperationsPerInvoke = Workers * RetainsPerWorker)]
    public void Retain_Unchanged_FourThreadsOneTopic() => Parallel.For(0, Workers, s_parallel, _repeatOneTopic);
}
