using Microsoft.Extensions.Time.Testing;
using MqttWire.Server;

namespace MqttWire.Tests.Server;

/// <summary>
/// Tests of what a load allocates for a record it does not keep (the design of the store, 5.5): it checks a record by
/// its lengths before it copies anything of it. They measure every thread's allocations, so they run in the
/// collection of <see cref="ServerAllocationTests"/>, which runs alone.
/// </summary>
[Collection(nameof(ServerAllocationTests))]
public sealed class RetainedStoreLoadAllocationTests
{
    /// <summary>
    /// The length of the large payload: 8 MiB.
    /// </summary>
    private const int LargePayload = 8 * 1024 * 1024;

    /// <summary>
    /// The most a load of the large record may allocate: 1 MiB, far less than its payload.
    /// </summary>
    private const long MostAllocated = 1024 * 1024;

    /// <summary>
    /// The moment the clock of the tests starts at.
    /// </summary>
    private static readonly DateTimeOffset s_start = new(2026, 12, 21, 10, 0, 0, TimeSpan.Zero);

    /// <summary>
    /// Proves that a record past the bytes a load may read fails it before its payload is copied, and that a second
    /// load of a small store then succeeds.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task LoadRetainedAsync_RecordPastTheBytes_FailsBeforeItCopiesThePayload()
    {
        // Arrange
        RecordingStore store = new()
        {
            LoadOverride = [new MqttRetainedRecord(MqttTopic.Create("large"), new byte[LargePayload], MqttQoS.AtMostOnce)],
        };
        MqttTopicRouter router = Router(store);
        await WarmUpAsync();
        long before = GC.GetTotalAllocatedBytes(precise: true);

        // Act
        Exception? exception = await Record.ExceptionAsync(() => router.LoadRetainedAsync());
        long allocated = GC.GetTotalAllocatedBytes(precise: true) - before;
        store.LoadOverride = [new MqttRetainedRecord(MqttTopic.Create("small"), new byte[] { 1 }, MqttQoS.AtMostOnce)];
        int kept = await router.LoadRetainedAsync().Within("the second load");

        // Assert
        exception.ShouldBeOfType<InvalidOperationException>();
        allocated.ShouldBeLessThan(MostAllocated);
        kept.ShouldBe(1);
    }

    /// <summary>
    /// Proves that an expired record with a large payload costs a load its topic, not its payload: the load
    /// succeeds and keeps nothing of it.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task LoadRetainedAsync_ExpiredRecordWithALargePayload_DoesNotCopyIt()
    {
        // Arrange
        RecordingStore store = new()
        {
            LoadOverride =
            [
                new MqttRetainedRecord(MqttTopic.Create("large"), new byte[LargePayload], MqttQoS.AtMostOnce,
                    s_start.AddSeconds(-1)),
            ],
        };
        MqttTopicRouter router = Router(store);
        using IDisposable hold = store.Hold();
        await WarmUpAsync();
        long before = GC.GetTotalAllocatedBytes(precise: true);

        // Act
        int kept = await router.LoadRetainedAsync().Within("the load");
        long allocated = GC.GetTotalAllocatedBytes(precise: true) - before;

        // Assert
        kept.ShouldBe(0);
        allocated.ShouldBeLessThan(MostAllocated);
    }

    /// <summary>
    /// Makes a router over a store, with a limit of 1,024 bytes.
    /// </summary>
    /// <param name="store">
    /// The store.
    /// </param>
    /// <returns>
    /// The router.
    /// </returns>
    private static MqttTopicRouter Router(RecordingStore store)
    {
        MqttTopicRouter router = new(new MqttTopicRouterOptions
        {
            MaxRetainedBytes = 1024,
            RetainedMessageStore = store,
        }, new FakeTimeProvider(s_start));
        store.Router = router;
        return router;
    }

    /// <summary>
    /// Runs a load once on another router, so that what is compiled and made once is not counted.
    /// </summary>
    /// <returns>
    /// A task that completes when the load has run.
    /// </returns>
    private static async Task WarmUpAsync()
    {
        RecordingStore store = new()
        {
            LoadOverride = [new MqttRetainedRecord(MqttTopic.Create("warm"), new byte[] { 1 }, MqttQoS.AtMostOnce)],
        };
        await Router(store).LoadRetainedAsync().Within("the warm-up load");
    }
}
