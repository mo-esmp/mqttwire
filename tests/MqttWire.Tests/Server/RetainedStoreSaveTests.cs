using Microsoft.Extensions.Time.Testing;
using MqttWire.Server;
using MqttWire.Server.Internal;

namespace MqttWire.Tests.Server;

/// <summary>
/// Tests of what reaches the store of a router's retained messages (the design of the store, 5.3 and section 8):
/// every change reaches it as its topic's last state, whatever the order of rounds, holds and failures, and a second
/// router that loads it holds what the first did.
/// </summary>
public sealed class RetainedStoreSaveTests
{
    /// <summary>
    /// The moment the clock of the tests starts at.
    /// </summary>
    private static readonly DateTimeOffset s_start = new(2026, 12, 21, 10, 0, 0, TimeSpan.Zero);

    /// <summary>
    /// The clock of the router.
    /// </summary>
    private readonly FakeTimeProvider _clock = new(s_start);

    /// <summary>
    /// The store.
    /// </summary>
    private readonly RecordingStore _store = new();

    /// <summary>
    /// The four ways a retained message changes, for
    /// <see cref="Retain_StoredReplacedClearedOrExpired_ReachesTheStoreAsItsLastState"/>.
    /// </summary>
    public static TheoryData<string> Changes => ["stored", "replaced", "cleared", "expired"];

    /// <summary>
    /// Proves that a message retained, replaced, cleared or expired reaches the store as its last state, and that a
    /// second router that loads the store holds the same messages: payload, QoS, properties and what is left of the
    /// lifetime.
    /// </summary>
    /// <param name="change">
    /// The change.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [MemberData(nameof(Changes))]
    public async Task Retain_StoredReplacedClearedOrExpired_ReachesTheStoreAsItsLastState(string change)
    {
        // Arrange
        MqttTopicRouter router = await _store.LoadedRouterAsync(_clock,
            new MqttTopicRouterOptions { MaxRetainedMessages = 2 });
        MqttMessageProperties properties = MqttMessageProperties.Create(new MqttPublishProperties
        {
            ContentType = "text",
        });
        router.Retain(MqttTopic.Create("a"), [1], MqttQoS.AtLeastOnce, TimeSpan.FromSeconds(60), properties);
        router.Set("b", 7);
        await _store.WhenIdleAsync("the first save");

        // Act
        if (change == "replaced")
        {
            router.Retain(MqttTopic.Create("a"), [2], MqttQoS.ExactlyOnce, TimeSpan.FromSeconds(90));
        }
        else if (change == "cleared")
        {
            router.Clear("a");
        }
        else if (change == "expired")
        {
            await _clock.AdvanceAsync(_store, 61);
            router.Set("c", 3).ShouldBe(MqttRetainResult.Stored);
        }

        await _store.WhenIdleAsync("the change's save");

        // Assert
        router.UnsavedRetainedChanges.ShouldBe(0);
        byte? expected = change switch
        {
            "stored" => 1,
            "replaced" => 2,
            _ => null,
        };
        _store.PayloadOf("a").ShouldBe(expected);
        await ShouldLoadTheSameAsync(router);
    }

    /// <summary>
    /// Proves that two threads that retain on one topic at the same moment leave the store with the message the
    /// memory holds, 200 times over.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Retain_TwoThreadsOnOneTopic_TheStoreEndsWithWhatTheMemoryHolds()
    {
        // Arrange
        MqttTopicRouter router = await _store.LoadedRouterAsync(_clock);

        for (int round = 0; round < 200; round++)
        {
            // Act
            int ready = 0;
            int delay = round % 50;
            Thread first = new(() => Gate.Run(ref ready, 2, delay, () => router.Set("t", 1)));
            Thread second = new(() => Gate.Run(ref ready, 2, 50 - delay, () => router.Set("t", 2)));
            first.Start();
            second.Start();
            first.JoinWithin("the first thread");
            second.JoinWithin("the second thread");
            await _store.WhenIdleAsync("the saves of the round");

            // Assert
            _store.PayloadOf("t").ShouldBe(router.SnapshotRetained().ShouldHaveSingleItem().Payload[0]);
            router.UnsavedRetainedChanges.ShouldBe(0);
        }
    }

    /// <summary>
    /// Proves that a topic changed many times while its save is held is written once more, with its last message.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Retain_TopicChangedManyTimesDuringAHeldSave_IsWrittenOnceMoreWithTheLast()
    {
        // Arrange
        MqttTopicRouter router = await _store.LoadedRouterAsync(_clock);
        IDisposable hold = _store.Hold();
        router.Set("a", 1);
        await _store.SaveStarted(1).Within("the first save");

        // Act
        for (byte payload = 2; payload <= 50; payload++)
        {
            router.Set("a", payload);
        }

        hold.Dispose();
        await _store.WhenIdleAsync("the saves");

        // Assert
        _store.SaveCalls.ShouldBe(2);
        _store.PayloadOf("a").ShouldBe((byte)50);
    }

    /// <summary>
    /// Proves that a message cleared before any round had it never reaches the store.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Retain_ClearedBeforeAnyRound_NeverReachesTheStore()
    {
        // Arrange: another topic's save is held, so no round can take A before it is cleared.
        MqttTopicRouter router = await _store.LoadedRouterAsync(_clock);
        IDisposable hold = _store.Hold();
        router.Set("b", 1);
        await _store.SaveStarted(1).Within("the save of B");

        // Act
        router.Set("a", 1);
        router.Clear("a");
        hold.Dispose();
        await _store.WhenIdleAsync("the saves");

        // Assert
        _store.Batches.SelectMany(static batch => batch).ShouldNotContain(static change => change.StartsWith('a'));
        _store.PayloadOf("b").ShouldBe((byte)1);
        router.UnsavedRetainedChanges.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a batch the store applied in part leaves no record behind: the store takes A, A is cleared while
    /// the call runs, and B fails; after the recovery the store holds no A, and B at its last message.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Retain_BatchAppliedInPart_TheClearedTopicIsRemovedAfterTheRecovery()
    {
        // Arrange: X's save is held while A and B wait, so that they are one round.
        MqttTopicRouter router = await _store.LoadedRouterAsync(_clock);
        IDisposable first = _store.Hold();
        router.Set("x", 9);
        await _store.SaveStarted(1).Within("the save of X");
        router.Set("a", 1);
        router.Set("b", 1);
        IDisposable second = _store.Hold();
        first.Dispose();
        await _store.SaveStarted(2).Within("the save of A and B");

        // Act
        _store.ApplyThenFail(1);
        router.Clear("a");
        second.Dispose();
        await _store.WhenIdleAsync("the failed save");
        _store.PayloadOf("a").ShouldBe((byte)1);
        router.Set("b", 2);
        await _clock.AdvanceAsync(_store, 1);

        // Assert
        _store.PayloadOf("a").ShouldBeNull();
        _store.PayloadOf("b").ShouldBe((byte)2);
        router.UnsavedRetainedChanges.ShouldBe(0);
        await ShouldLoadTheSameAsync(router);
    }

    /// <summary>
    /// Proves that a message that was loaded, and one that was saved long ago, are removed from the store when a
    /// client clears them.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Retain_ClearOfALoadedAndOfALongSavedMessage_RemovesItFromTheStore()
    {
        // Arrange
        _store.Put(new MqttRetainedRecord(MqttTopic.Create("loaded"), new byte[] { 1 }, MqttQoS.AtMostOnce));
        MqttTopicRouter router = await _store.LoadedRouterAsync(_clock);
        router.Set("saved", 1);
        await _clock.AdvanceAsync(_store, 3_600);

        // Act
        router.Clear("loaded");
        router.Clear("saved");
        await _store.WhenIdleAsync("the removals");

        // Assert
        _store.Records.ShouldBeEmpty();
        router.UnsavedRetainedChanges.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a topic retained again while its removal runs ends in the store with the message.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Retain_AgainWhileItsRemovalRuns_TheStoreEndsWithTheMessage()
    {
        // Arrange
        MqttTopicRouter router = await _store.LoadedRouterAsync(_clock);
        router.Set("a", 1);
        await _store.WhenIdleAsync("the save");
        IDisposable hold = _store.Hold();
        router.Clear("a");
        await _store.SaveStarted(2).Within("the removal");

        // Act
        router.Set("a", 2);
        hold.Dispose();
        await _store.WhenIdleAsync("the saves");

        // Assert
        _store.PayloadOf("a").ShouldBe((byte)2);
        router.UnsavedRetainedChanges.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a message that expires during an outage is written as a removal when an earlier version of it
    /// was saved, and is not written at all when none was.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Retain_ExpiresDuringAnOutage_IsRemovedWhenAnEarlierOneWasSavedAndNotWrittenWhenNoneWas()
    {
        // Arrange: the outage starts with a round of two that fails, so the rounds wait a second from then on.
        MqttTopicRouter router = await _store.LoadedRouterAsync(_clock);
        router.Set("saved", 1);
        await _store.WhenIdleAsync("the first save");
        IDisposable hold = _store.Hold();
        router.Set("x", 1);
        await _store.SaveStarted(2).Within("the save of X");
        router.Set("y", 1);
        router.Set("z", 1);
        _store.FailNext(2);
        hold.Dispose();
        await _store.WhenIdleAsync("the failed saves");

        // Act: both expire before the round's retry.
        router.Set("saved", 2, TimeSpan.FromMilliseconds(500));
        router.Set("fresh", 1, TimeSpan.FromMilliseconds(500));
        await _clock.AdvanceAsync(_store, 3);

        // Assert
        _store.Batches.SelectMany(static batch => batch).ShouldNotContain(static change => change.StartsWith("fresh",
            StringComparison.Ordinal));
        _store.PayloadOf("saved").ShouldBeNull();
        _store.PayloadOf("z").ShouldBe((byte)1);
        router.UnsavedRetainedChanges.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a message that expires while nobody asks for it stays in the store, and that a router that loads
    /// the store drops it and removes it.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Retain_ExpiresIdle_StaysInTheStoreUntilALoadDropsIt()
    {
        // Arrange
        MqttTopicRouter router = await _store.LoadedRouterAsync(_clock);
        router.Set("a", 1, TimeSpan.FromSeconds(5));
        await _clock.AdvanceAsync(_store, 10);
        _store.PayloadOf("a").ShouldBe((byte)1);

        // Act
        MqttTopicRouter second = await _store.LoadedRouterAsync(_clock);
        await _store.WhenIdleAsync("the second router's removal");

        // Assert
        second.RetainedCount.ShouldBe(0);
        _store.Records.ShouldBeEmpty();
        second.UnsavedRetainedChanges.ShouldBe(0);
    }

    /// <summary>
    /// Proves that two topics that differ only in case are two records.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Retain_TwoTopicsThatDifferInCase_AreTwoRecords()
    {
        // Arrange
        MqttTopicRouter router = await _store.LoadedRouterAsync(_clock);

        // Act
        router.Set("a", 1);
        router.Set("A", 2);
        await _store.WhenIdleAsync("the saves");

        // Assert
        _store.PayloadOf("a").ShouldBe((byte)1);
        _store.PayloadOf("A").ShouldBe((byte)2);
    }

    /// <summary>
    /// Asserts that a second router that loads the store holds what the first holds: the same topics, each with its
    /// payload, QoS, properties and what is left of its lifetime.
    /// </summary>
    /// <param name="first">
    /// The router whose memory the store is to hold.
    /// </param>
    /// <returns>
    /// A task that completes when the second router has loaded.
    /// </returns>
    private async Task ShouldLoadTheSameAsync(MqttTopicRouter first)
    {
        RetainedMessage[] expected = first.SnapshotRetained();
        MqttTopicRouter second = new(new MqttTopicRouterOptions
        {
            MaxRetainedMessages = 1_000,
            RetainedMessageStore = _store,
        }, _clock);
        await second.LoadRetainedAsync().Within("the second load");
        RetainedMessage[] loaded = second.SnapshotRetained();
        loaded.Length.ShouldBe(expected.Length);
        foreach (RetainedMessage message in expected)
        {
            RetainedMessage other = Array.Find(loaded, candidate => candidate.Topic.Utf8.SequenceEqual(message.Topic.Utf8))
                .ShouldNotBeNull();
            other.Payload.ShouldBe(message.Payload);
            other.QoS.ShouldBe(message.QoS);
            other.Properties.Encoded.ToArray().ShouldBe(message.Properties.Encoded.ToArray());
            TimeSpan? left = message.ExpiresAt == RetainedMessage.Never
                ? null
                : _clock.GetElapsedTime(_clock.GetTimestamp(), message.ExpiresAt);
            other.Lifetime.ShouldBe(left);
        }
    }
}
