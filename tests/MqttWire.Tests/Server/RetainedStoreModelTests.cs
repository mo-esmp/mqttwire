using Microsoft.Extensions.Time.Testing;
using MqttWire.Server;
using MqttWire.Server.Internal;

namespace MqttWire.Tests.Server;

/// <summary>
/// Tests of the retained message store against a model (the design of the store, section 8): random steps of
/// retains, replacements, clears, lifetimes and time, with saves that fail, apply a part or are refused whole, and
/// holds; after a stop that returns 0 the store holds what the memory holds, and a router that loads it sends what
/// the first would.
/// </summary>
public sealed class RetainedStoreModelTests
{
    /// <summary>
    /// The topics the steps use.
    /// </summary>
    private const int Topics = 40;

    /// <summary>
    /// The steps of each seed.
    /// </summary>
    private const int Steps = 2_000;

    /// <summary>
    /// The moment the clock of the tests starts at.
    /// </summary>
    private static readonly DateTimeOffset s_start = new(2026, 12, 21, 10, 0, 0, TimeSpan.Zero);

    /// <summary>
    /// The seeds, 1 to 20.
    /// </summary>
    public static TheoryData<int> Seeds => [.. Enumerable.Range(1, 20)];

    /// <summary>
    /// Proves that after random steps with failures, batches applied in part and batches refused whole, a stop that
    /// returns 0 leaves the store holding what the memory holds, compared at one moment of the clock; that a router
    /// that loads the store sends a subscriber of each topic what the first sends; and that after its own stop the
    /// store holds no expired record.
    /// </summary>
    /// <param name="seed">
    /// The seed of the steps; it fixes the steps, not what the writer does between them, so nothing is asserted on
    /// the way.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [MemberData(nameof(Seeds))]
    public async Task RandomSteps_WithFailuresPartBatchesAndRefusals_AfterAStopThatReturnsZeroTheStoreEqualsTheMemory(
        int seed)
    {
        // Arrange
        FakeTimeProvider clock = new(s_start);
        RecordingStore store = new() { KeepHistory = false };
        MqttTopicRouter router = await store.LoadedRouterAsync(clock,
            new MqttTopicRouterOptions { MaxRetainedMessages = Topics });
        MqttTopic[] topics = new MqttTopic[Topics];
        for (int i = 0; i < Topics; i++)
        {
            topics[i] = MqttTopic.Create($"m/{i}");
        }

        // Act
        IDisposable? hold = RunSteps(router, store, clock, topics, new Random(seed));
        hold?.Dispose();
        store.FailNext(0);
        store.ApplyThenFail(-1);
        store.Atomic = false;
        store.RefuseNone();
        await clock.AdvanceAsync(store, 60);
        using CancellationTokenSource limit = new(BoundedWaits.Limit);
        int left = await router.StopRetainedAsync(limit.Token).Within("the stop");

        // Assert
        left.ShouldBe(0, $"seed {seed}");
        ShouldHoldTheMemory(store, router, clock, seed);
        await ShouldLoadAndSendTheSameAsync(store, router, clock, topics, seed);
    }

    /// <summary>
    /// Runs the seed's steps from one thread.
    /// </summary>
    /// <param name="router">
    /// The router.
    /// </param>
    /// <param name="store">
    /// The store.
    /// </param>
    /// <param name="clock">
    /// The router's clock.
    /// </param>
    /// <param name="topics">
    /// The topics.
    /// </param>
    /// <param name="random">
    /// The seed's generator.
    /// </param>
    /// <returns>
    /// The hold of the saves that is still set at the end, or <see langword="null"/>.
    /// </returns>
    private static IDisposable? RunSteps(MqttTopicRouter router, RecordingStore store, FakeTimeProvider clock,
        MqttTopic[] topics, Random random)
    {
        IDisposable? hold = null;
        for (int step = 0; step < Steps; step++)
        {
            MqttTopic topic = topics[random.Next(Topics)];
            int kind = random.Next(100);
            if (kind < 35)
            {
                MqttMessageProperties properties = random.Next(4) == 0
                    ? MqttMessageProperties.Create(new MqttPublishProperties { ContentType = $"c{random.Next(9)}" })
                    : default;
                router.Retain(topic, [(byte)random.Next(1, 256)], (MqttQoS)random.Next(3), null, properties);
            }
            else if (kind < 50)
            {
                router.Retain(topic, [], MqttQoS.AtMostOnce);
            }
            else if (kind < 62)
            {
                router.Retain(topic, [(byte)random.Next(1, 256)], (MqttQoS)random.Next(3),
                    TimeSpan.FromSeconds(random.Next(1, 20)));
            }
            else if (kind < 80)
            {
                clock.Advance(TimeSpan.FromMilliseconds(random.Next(1, 5_000)));
            }
            else if (kind < 85)
            {
                store.FailNext(1);
            }
            else if (kind < 89)
            {
                store.ApplyThenFail(random.Next(4));
            }
            else if (kind < 93)
            {
                store.Atomic = true;
                store.Refuse($"m/{random.Next(Topics)}");
            }
            else if (kind < 96)
            {
                store.Atomic = false;
                store.RefuseNone();
            }
            else if (hold is null)
            {
                hold = store.Hold();
            }
            else
            {
                hold.Dispose();
                hold = null;
            }
        }

        return hold;
    }

    /// <summary>
    /// Asserts that the store holds what the memory holds, topic by topic: payload, QoS, the properties' bytes, and
    /// the end of the lifetime against the clock's now and what is left of it.
    /// </summary>
    /// <param name="store">
    /// The store.
    /// </param>
    /// <param name="router">
    /// The router, stopped.
    /// </param>
    /// <param name="clock">
    /// The router's clock, which stands still.
    /// </param>
    /// <param name="seed">
    /// The seed, for the messages.
    /// </param>
    private static void ShouldHoldTheMemory(RecordingStore store, MqttTopicRouter router, FakeTimeProvider clock,
        int seed)
    {
        Dictionary<string, MqttRetainedRecord> records = store.Records;
        RetainedMessage[] messages = router.SnapshotRetained();
        records.Count.ShouldBe(messages.Length, $"seed {seed}");
        foreach (RetainedMessage message in messages)
        {
            string key = Convert.ToHexString(message.Topic.Utf8);
            records.TryGetValue(key, out MqttRetainedRecord record).ShouldBeTrue($"seed {seed}, topic {key}");
            record.Payload.ToArray().ShouldBe(message.Payload, $"seed {seed}, topic {key}");
            record.QoS.ShouldBe(message.QoS, $"seed {seed}, topic {key}");
            record.Properties.Encoded.ToArray().ShouldBe(message.Properties.Encoded.ToArray(),
                $"seed {seed}, topic {key}");
            DateTimeOffset? expiresAt = message.ExpiresAt == RetainedMessage.Never
                ? null
                : clock.GetUtcNow() + clock.GetElapsedTime(clock.GetTimestamp(), message.ExpiresAt);
            record.ExpiresAt.ShouldBe(expiresAt, $"seed {seed}, topic {key}");
        }
    }

    /// <summary>
    /// Asserts that a second router that loads the store sends a subscriber of each topic what the first sends, and
    /// that after its own stop the store holds no expired record.
    /// </summary>
    /// <param name="store">
    /// The store.
    /// </param>
    /// <param name="first">
    /// The first router, stopped.
    /// </param>
    /// <param name="clock">
    /// The clock of both routers.
    /// </param>
    /// <param name="topics">
    /// The topics.
    /// </param>
    /// <param name="seed">
    /// The seed, for the messages.
    /// </param>
    /// <returns>
    /// A task that completes when the second router has stopped.
    /// </returns>
    private static async Task ShouldLoadAndSendTheSameAsync(RecordingStore store, MqttTopicRouter first,
        FakeTimeProvider clock, MqttTopic[] topics, int seed)
    {
        MqttTopicRouter second = await store.LoadedRouterAsync(clock,
            new MqttTopicRouterOptions { MaxRetainedMessages = Topics });
        ServerHarness harness = ServerHarness.Create();
        TestConnection firstLink = harness.Connect("first");
        TestConnection secondLink = harness.Connect("second");
        foreach (MqttTopic topic in topics)
        {
            string filter = System.Text.Encoding.UTF8.GetString(topic.Utf8);
            first.Subscribe(firstLink.Connection.ShouldNotBeNull(), filter, new MqttSubscribeOptions(MqttQoS.AtMostOnce));
            second.Subscribe(secondLink.Connection.ShouldNotBeNull(), filter,
                new MqttSubscribeOptions(MqttQoS.AtMostOnce));
            secondLink.TakeWritten().ShouldBe(firstLink.TakeWritten(), $"seed {seed}, topic {filter}");
        }

        using CancellationTokenSource limit = new(BoundedWaits.Limit);
        (await second.StopRetainedAsync(limit.Token).Within("the second router's stop")).ShouldBe(0, $"seed {seed}");
        DateTimeOffset now = clock.GetUtcNow();
        store.Records.Values.ShouldAllBe(record => record.ExpiresAt == null || record.ExpiresAt > now,
            $"seed {seed}");
    }
}
