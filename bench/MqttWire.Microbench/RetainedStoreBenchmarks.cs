using BenchmarkDotNet.Attributes;
using MqttWire.Server;

namespace MqttWire.Microbench;

/// <summary>
/// Measures what a store for the retained messages costs <see cref="MqttTopicRouter.Retain(in MqttPublish)"/>: a
/// publish that changes the message, one that repeats it, and four threads that change a topic each, with and
/// without a store. The store completes every save at once, so that the rows with it measure the router's own part:
/// the mark, the start of the writer and the writer's work beside the retains. Before the store existed both rows
/// measured the router as it was, which is the "before" of the store's report. The class is not sealed because
/// BenchmarkDotNet generates a class that derives from it.
/// </summary>
[MemoryDiagnoser]
public class RetainedStoreBenchmarks
{
    /// <summary>
    /// The number of threads that retain at once.
    /// </summary>
    private const int Workers = 4;

    /// <summary>
    /// The number of messages each of them retains in one invocation.
    /// </summary>
    private const int RetainsPerWorker = 2_000;

    /// <summary>
    /// How the threads are run: no more and no fewer than <see cref="Workers"/> at once.
    /// </summary>
    private static readonly ParallelOptions s_parallel = new() { MaxDegreeOfParallelism = Workers };

    /// <summary>
    /// The topic of the one-thread benchmarks, as the bytes of the packet.
    /// </summary>
    private static readonly byte[] s_topic = "state/benchmark"u8.ToArray();

    /// <summary>
    /// The two payloads of 64 bytes that take turns, so that a publish changes the message.
    /// </summary>
    private readonly byte[][] _payloads = [new byte[64], [.. Enumerable.Repeat((byte)1, 64)]];

    /// <summary>
    /// Each worker's topic, as the bytes of the packet.
    /// </summary>
    private readonly byte[][] _topics = new byte[Workers][];

    // Set in [GlobalSetup]: the router, with a store or without one as WithStore says.
    private MqttTopicRouter _router = null!;

    // Set in [GlobalSetup]: the work of one thread, made once so that no invocation allocates it.
    private Action<int> _changeOwnTopic = null!;

    /// <summary>
    /// Which of the two payloads the next changing publish carries.
    /// </summary>
    private bool _turn;

    /// <summary>
    /// Gets or sets a value indicating whether the router has a store for its retained messages.
    /// </summary>
    [Params(false, true)]
    public bool WithStore { get; set; }

    /// <summary>
    /// Makes the router, with a store that completes at once when <see cref="WithStore"/> says so and loads it, stores
    /// a first message for every topic and makes the work of the threads.
    /// </summary>
    /// <returns>
    /// A task that completes when the router is ready.
    /// </returns>
    /// <exception cref="InvalidOperationException">
    /// A retain did not do what its benchmark measures.
    /// </exception>
    [GlobalSetup]
    public async Task SetupAsync()
    {
        _router = new MqttTopicRouter(new MqttTopicRouterOptions
        {
            RetainedMessageStore = WithStore ? new InstantStore() : null,
        });
        if (WithStore)
        {
            await _router.LoadRetainedAsync().ConfigureAwait(false);
        }

        for (int i = 0; i < Workers; i++)
        {
            _topics[i] = System.Text.Encoding.UTF8.GetBytes($"state/worker{i}");
            if (_router.Retain(new MqttPublish(_topics[i], _payloads[0], MqttQoS.AtMostOnce, retain: true))
                != MqttRetainResult.Stored)
            {
                throw new InvalidOperationException("The router did not keep the message.");
            }
        }

        if (_router.Retain(new MqttPublish(s_topic, _payloads[0], MqttQoS.AtMostOnce, retain: true))
                != MqttRetainResult.Stored
            || Retain_Unchanged() != MqttRetainResult.Unchanged
            || Retain_Changed() != MqttRetainResult.Stored)
        {
            throw new InvalidOperationException("A retained publish did not do what its benchmark measures.");
        }

        _changeOwnTopic = worker =>
        {
            for (int i = 0; i < RetainsPerWorker; i++)
            {
                _router.Retain(new MqttPublish(_topics[worker], _payloads[i & 1], MqttQoS.AtMostOnce, retain: true));
            }
        };
    }

    /// <summary>
    /// A retained publish that changes the message: the copy of the payload, the message's object, the lock and,
    /// with a store, the mark and the start of the writer.
    /// </summary>
    /// <returns>
    /// The result, so the call is not optimized away.
    /// </returns>
    [Benchmark]
    public MqttRetainResult Retain_Changed()
    {
        _turn = !_turn;
        return _router.Retain(new MqttPublish(s_topic, _payloads[_turn ? 1 : 0], MqttQoS.AtMostOnce, retain: true));
    }

    /// <summary>
    /// A retained publish that repeats the message that is kept, which takes no lock with a store or without.
    /// </summary>
    /// <returns>
    /// The result.
    /// </returns>
    [Benchmark]
    public MqttRetainResult Retain_Unchanged() =>
        _router.Retain(new MqttPublish(s_topic, _payloads[_turn ? 1 : 0], MqttQoS.AtMostOnce, retain: true));

    /// <summary>
    /// Four threads change the retained message of a topic of their own: they share the lock, and with a store the
    /// table of unsaved topics and the start of the writer.
    /// </summary>
    [Benchmark(OperationsPerInvoke = Workers * RetainsPerWorker)]
    public void ContendedRetain_OwnTopics() => Parallel.For(0, Workers, s_parallel, _changeOwnTopic);

    /// <summary>
    /// A store that holds nothing and completes every save at once.
    /// </summary>
    private sealed class InstantStore : IMqttRetainedMessageStore
    {
        /// <summary>
        /// Gives no record.
        /// </summary>
        /// <param name="cancellationToken">
        /// Not looked at.
        /// </param>
        /// <returns>
        /// An empty sequence.
        /// </returns>
        public IAsyncEnumerable<MqttRetainedRecord> LoadAsync(CancellationToken cancellationToken) =>
            AsyncEnumerable.Empty<MqttRetainedRecord>();

        /// <summary>
        /// Saves nothing, at once.
        /// </summary>
        /// <param name="changes">
        /// The changes, not kept.
        /// </param>
        /// <param name="cancellationToken">
        /// Not looked at.
        /// </param>
        /// <returns>
        /// A completed task.
        /// </returns>
        public Task SaveAsync(IReadOnlyList<MqttRetainedChange> changes, CancellationToken cancellationToken) =>
            Task.CompletedTask;
    }
}
