using BenchmarkDotNet.Attributes;
using MqttWire.Server;

namespace MqttWire.Microbench;

/// <summary>
/// Measures <see cref="MqttTopicRouter.LoadRetainedAsync"/> of 10,000 records of 64 bytes from a store that holds
/// them in memory and gives them without a pause: what the router spends to check, copy and index them. Each
/// invocation loads a new router, since a router loads once. The class is not sealed because BenchmarkDotNet
/// generates a class that derives from it.
/// </summary>
[MemoryDiagnoser]
public class RetainedLoadBenchmarks
{
    /// <summary>
    /// The number of records loaded.
    /// </summary>
    private const int Records = 10_000;

    /// <summary>
    /// The bytes of each record's payload.
    /// </summary>
    private const int PayloadBytes = 64;

    // Set in [GlobalSetup]: the store the routers load from.
    private ArrayStore _store = null!;

    /// <summary>
    /// Makes the records, each on a topic of its own.
    /// </summary>
    [GlobalSetup]
    public void Setup()
    {
        MqttRetainedRecord[] records = new MqttRetainedRecord[Records];
        for (int i = 0; i < Records; i++)
        {
            byte[] payload = new byte[PayloadBytes];
            payload[0] = (byte)(1 + (i % 255));
            records[i] = new MqttRetainedRecord(MqttTopic.Create($"state/d{i:D6}"), payload, MqttQoS.AtMostOnce);
        }

        _store = new ArrayStore(records);
    }

    /// <summary>
    /// Loads the 10,000 records into a new router.
    /// </summary>
    /// <returns>
    /// The number of messages kept.
    /// </returns>
    /// <exception cref="InvalidOperationException">
    /// The router did not keep every record.
    /// </exception>
    [Benchmark]
    public async Task<int> Load_TenThousandRecords()
    {
        MqttTopicRouter router = new(new MqttTopicRouterOptions { RetainedMessageStore = _store });
        int kept = await router.LoadRetainedAsync().ConfigureAwait(false);
        return kept == Records ? kept : throw new InvalidOperationException("The router did not keep every record.");
    }

    /// <summary>
    /// A store that gives the records of an array and saves nothing.
    /// </summary>
    /// <param name="records">
    /// The records.
    /// </param>
    private sealed class ArrayStore(MqttRetainedRecord[] records) : IMqttRetainedMessageStore
    {
        /// <summary>
        /// Gives the records.
        /// </summary>
        /// <param name="cancellationToken">
        /// Not looked at.
        /// </param>
        /// <returns>
        /// The records, one after the other.
        /// </returns>
        public IAsyncEnumerable<MqttRetainedRecord> LoadAsync(CancellationToken cancellationToken) =>
            records.ToAsyncEnumerable();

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
