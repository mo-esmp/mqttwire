using System.Runtime.CompilerServices;
using Microsoft.Extensions.Time.Testing;
using MqttWire.Server;
using MqttWire.Server.Internal;

namespace MqttWire.Tests.Server;

/// <summary>
/// Tests of the writer of a router's retained messages (the design of the store, 5.3 and 5.4): its retries and their
/// waits, the order of its rounds, the topics it holds back, the bound on what waits, and the threads and locks it
/// calls the store on.
/// </summary>
public sealed class RetainedStoreWriterTests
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
    /// Proves that a round that fails is tried again after 1, 2 and 4 seconds, and that after a success the next
    /// failure is tried again after 1 second.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task SaveAsync_Fails_IsTriedAgainAfter1And2And4SecondsAndAfterASuccessAfter1()
    {
        // Arrange: two expired records, so that the load leaves one round of two removals.
        _store.Put(new MqttRetainedRecord(MqttTopic.Create("a"), new byte[] { 1 }, MqttQoS.AtMostOnce, s_start));
        _store.Put(new MqttRetainedRecord(MqttTopic.Create("b"), new byte[] { 1 }, MqttQoS.AtMostOnce, s_start));
        _store.FailCall(1);
        _store.FailCall(2);
        _store.FailCall(3);
        MqttTopicRouter router = await _store.LoadedRouterAsync(_clock);

        // Act
        await _clock.AdvanceAsync(_store, 10);
        IDisposable hold = _store.Hold();
        router.Set("e", 1);
        await _store.SaveStarted(5).Within("the save of E");
        router.Set("c", 1);
        router.Set("d", 1);
        _store.FailCall(6);
        hold.Dispose();
        await _clock.AdvanceAsync(_store, 5);

        // Assert
        List<double> seconds = _store.SaveTimes.ConvertAll(static time => (time - s_start).TotalSeconds);
        seconds.ShouldBe([0, 1, 3, 7, 10, 10, 11]);
        _store.Records.Count.ShouldBe(3);
        router.UnsavedRetainedChanges.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a store that throws before it returns its task, or returns <see langword="null"/>, has failed
    /// its save, which is tried again.
    /// </summary>
    /// <param name="returnsNull">
    /// Whether the store returns <see langword="null"/> instead of throwing.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SaveAsync_ThrowsBeforeItReturnsOrReturnsNull_IsAFailedSave(bool returnsNull)
    {
        // Arrange
        MqttTopicRouter router = await _store.LoadedRouterAsync(_clock);
        if (returnsNull)
        {
            _store.ReturnNullNext(1);
        }
        else
        {
            _store.ThrowBeforeReturnNext(1);
        }

        // Act
        router.Set("a", 1);
        await _store.WhenIdleAsync("the failed save");
        int unsaved = router.UnsavedRetainedChanges;
        await _clock.AdvanceAsync(_store, 1);

        // Assert
        unsaved.ShouldBe(1);
        _store.SaveCalls.ShouldBe(2);
        _store.PayloadOf("a").ShouldBe((byte)1);
        router.UnsavedRetainedChanges.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a round whose 256 topics all change while it is held does not keep a topic that waited from the
    /// next round.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task SaveAsync_RoundWhoseTopicsAllChange_DoesNotKeepAWaitingTopicFromTheNextRound()
    {
        // Arrange: X's save is held while 256 topics wait, so that they are the next round.
        MqttTopicRouter router = await _store.LoadedRouterAsync(_clock,
            new MqttTopicRouterOptions { MaxRetainedMessages = 1_000 });
        IDisposable first = _store.Hold();
        router.Set("x", 1);
        await _store.SaveStarted(1).Within("the save of X");
        SetMany(router, "t", 256, 1);
        IDisposable second = _store.Hold();
        first.Dispose();
        await _store.SaveStarted(2).Within("the round of 256");
        router.Set("last", 1);

        // Act
        SetMany(router, "t", 256, 2);
        IDisposable third = _store.Hold();
        second.Dispose();
        await _store.SaveStarted(3).Within("the next round");

        // Assert
        _store.Batches.Count.ShouldBe(2);
        third.Dispose();
        await _store.WhenIdleAsync("the saves");
        _store.Batches[2].ShouldContain("last=1");
        router.UnsavedRetainedChanges.ShouldBe(0);
    }

    /// <summary>
    /// Proves that 256 topics that a client sets and clears during every round do not keep a message that waits from
    /// the store.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task SaveAsync_256TopicsSetAndClearedDuringEveryRound_DoNotKeepAWaitingMessageFromTheStore()
    {
        // Arrange: 256 topics saved, then cleared while X's save is held, so that their removals are one round, and
        // M waits behind them: no message is written while 256 removals wait.
        MqttTopicRouter router = await _store.LoadedRouterAsync(_clock,
            new MqttTopicRouterOptions { MaxRetainedMessages = 1_000 });
        SetMany(router, "s", 256, 1);
        await _store.WhenIdleAsync("the first saves");
        int calls = _store.SaveCalls;
        IDisposable first = _store.Hold();
        router.Set("x", 1);
        await _store.SaveStarted(calls + 1).Within("the save of X");
        ClearMany(router, "s", 256);
        router.Set("m", 1);
        IDisposable second = _store.Hold();
        first.Dispose();
        await _store.SaveStarted(calls + 2).Within("the round of the removals");

        // Act: during the round of the removals and the round after it, the topics are set and cleared again.
        SetMany(router, "s", 256, 2);
        ClearMany(router, "s", 256);
        IDisposable third = _store.Hold();
        second.Dispose();
        await _store.SaveStarted(calls + 3).Within("the round after it");
        SetMany(router, "s", 256, 3);
        ClearMany(router, "s", 256);
        third.Dispose();
        await _store.WhenIdleAsync("the saves");

        // Assert
        List<string[]> batches = _store.Batches;
        batches[calls + 1].Length.ShouldBe(256);
        batches[calls + 2].ShouldBe(["m=1"]);
        _store.SaveCalls.ShouldBe(calls + 3);
        _store.PayloadOf("m").ShouldBe((byte)1);
        _store.Records.Count.ShouldBe(2);
        router.UnsavedRetainedChanges.ShouldBe(0);
    }

    /// <summary>
    /// Proves that an atomic store that refuses B saves A, which was in B's rounds, and A's removal afterwards; that
    /// B stays unsaved; that B is then tried alone after 1, 2 and 4 seconds; and that a stop whose token is canceled
    /// returns 1.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task SaveAsync_AtomicStoreThatRefusesB_SavesAAndItsRemovalAndHoldsBBack()
    {
        // Arrange: X's save is held while A and B wait, so that they are one round.
        _store.Atomic = true;
        _store.Refuse("b");
        MqttTopicRouter router = await _store.LoadedRouterAsync(_clock);
        IDisposable hold = _store.Hold();
        router.Set("x", 1);
        await _store.SaveStarted(1).Within("the save of X");
        router.Set("a", 1);
        router.Set("b", 1);
        hold.Dispose();

        // Act
        await _clock.AdvanceAsync(_store, 300);
        byte? saved = _store.PayloadOf("a");
        router.Clear("a");
        await _store.WhenIdleAsync("the removal of A");

        // Assert
        saved.ShouldBe((byte)1);
        _store.PayloadOf("a").ShouldBeNull();
        _store.PayloadOf("b").ShouldBeNull();
        router.UnsavedRetainedChanges.ShouldBe(1);
        List<string[]> batches = _store.Batches;
        List<DateTimeOffset> times = _store.SaveTimes;
        int heldBack = batches.FindIndex(static batch => batch is ["b=1"]);
        heldBack.ShouldBeGreaterThan(0);
        List<double> waits = [];
        for (int i = heldBack + 1; i < batches.Count && waits.Count < 3; i++)
        {
            if (batches[i] is ["b=1"])
            {
                waits.Add((times[i] - times[heldBack]).TotalSeconds);
            }
        }

        waits.ShouldBe([1, 3, 7]);
        (await router.StopRetainedAsync(new CancellationToken(canceled: true)).Within("the stop")).ShouldBe(1);
    }

    /// <summary>
    /// Proves that a removal the store refuses does not keep a message from it: the message is saved at once.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task SaveAsync_RemovalTheStoreRefuses_DoesNotKeepMessagesFromIt()
    {
        // Arrange
        _store.Put(new MqttRetainedRecord(MqttTopic.Create("r"), new byte[] { 1 }, MqttQoS.AtMostOnce));
        _store.Atomic = true;
        _store.Refuse("r");
        MqttTopicRouter router = await _store.LoadedRouterAsync(_clock);
        router.Clear("r");
        await _store.WhenIdleAsync("the refused removal");

        // Act
        router.Set("m", 1);
        await _store.WhenIdleAsync("the save of M");

        // Assert
        _store.PayloadOf("m").ShouldBe((byte)1);
        _store.PayloadOf("r").ShouldBe((byte)1);
        router.UnsavedRetainedChanges.ShouldBe(1);
    }

    /// <summary>
    /// Proves that with every call failing, at most two calls are made in 30 seconds once the waits have grown: one
    /// round, and one try of a topic held back.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task SaveAsync_EveryCallFails_MakesAtMostTwoCallsIn30SecondsOnceTheWaitsHaveGrown()
    {
        // Arrange
        _store.FailNext(int.MaxValue);
        MqttTopicRouter router = await _store.LoadedRouterAsync(_clock);
        SetMany(router, "t", 10, 1);
        await _clock.AdvanceAsync(_store, 600);

        // Act
        int before = _store.SaveCalls;
        await _clock.AdvanceAsync(_store, 30);

        // Assert
        (_store.SaveCalls - before).ShouldBeInRange(1, 2);
        router.UnsavedRetainedChanges.ShouldBe(10);
    }

    /// <summary>
    /// Proves that the bound of an outage holds while new topics keep coming, one at a time: once every topic is held
    /// back, a new one that fails alone does not make the next new one's round due at once, so 60 seconds see at
    /// most four calls.
    /// </summary>
    /// <param name="firstTopicAlone">
    /// Whether the first round has the first topic alone. The writer runs on the thread pool, so it may start before
    /// the second topic is set, and the calls then come at other seconds than after a round of several.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SaveAsync_EveryCallFailsAndANewTopicComesEverySecond_MakesAtMostTwoCallsIn30Seconds(
        bool firstTopicAlone)
    {
        // Arrange: the waits have grown and the ten topics are held back.
        _store.FailNext(int.MaxValue);
        MqttTopicRouter router = await _store.LoadedRouterAsync(_clock);
        if (firstTopicAlone)
        {
            router.Set("t000", 1);
            await _store.WhenIdleAsync("the round of the first topic");
        }

        SetMany(router, "t", 10, 1);
        await _clock.AdvanceAsync(_store, 600);
        int before = _store.SaveCalls;
        DateTimeOffset end = _clock.GetUtcNow().AddSeconds(60);

        // Act
        for (int second = 0; second < 60; second++)
        {
            router.Set($"n{second}", 1);
            await _clock.AdvanceAsync(_store, 1);
        }

        // Assert: a call at the very end belongs to the next 60 seconds.
        _store.SaveTimes.Skip(before).Count(time => time < end).ShouldBeLessThanOrEqualTo(4);
        router.UnsavedRetainedChanges.ShouldBe(70);
    }

    /// <summary>
    /// Proves that 256 topics that failed twice are saved in four rounds of 64 when the store is back, and that
    /// topics that change afterwards are in a round of 256 again.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task SaveAsync_StoreBackAfter256TopicsFailedTwice_SavesThemInFourRoundsOf64()
    {
        // Arrange: 256 expired records, whose removals are one round; it fails, and so do the two of 128 after it.
        for (int i = 0; i < 256; i++)
        {
            _store.Put(new MqttRetainedRecord(MqttTopic.Create($"t{i:D3}"), new byte[] { 1 }, MqttQoS.AtMostOnce,
                s_start));
        }

        _store.FailNext(3);
        MqttTopicRouter router = await _store.LoadedRouterAsync(_clock,
            new MqttTopicRouterOptions { MaxRetainedMessages = 1_000 });

        // Act
        await _clock.AdvanceAsync(_store, 10);
        IDisposable hold = _store.Hold();
        router.Set("z", 1);
        await _store.SaveStarted(8).Within("the save of Z");
        SetMany(router, "t", 300, 2);
        hold.Dispose();
        await _store.WhenIdleAsync("the saves");

        // Assert
        _store.Batches.ConvertAll(static batch => batch.Length).ShouldBe([256, 128, 128, 64, 64, 64, 64, 1, 256, 44]);
        _store.SaveCalls.ShouldBe(10);
        router.UnsavedRetainedChanges.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a new topic is saved at once while only a topic held back waits: it does not wait for that
    /// topic's try. The clock is not moved.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task SaveAsync_NewTopicWhileOnlyAHeldBackTopicWaits_IsSavedAtOnce()
    {
        // Arrange
        _store.Atomic = true;
        _store.Refuse("b");
        MqttTopicRouter router = await _store.LoadedRouterAsync(_clock);
        router.Set("b", 1);
        await _store.WhenIdleAsync("the refused save");

        // Act
        router.Set("c", 1);
        await _store.WhenIdleAsync("the save of C");

        // Assert
        _store.PayloadOf("c").ShouldBe((byte)1);
        _store.SaveCalls.ShouldBe(2);
    }

    /// <summary>
    /// Proves that 512 messages that expire unsaved, and one after them that does not, cause no empty call and no
    /// second call at once, that the last message is saved, and that the expired payloads are let go.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task SaveAsync_512MessagesThatExpireUnsavedThenOne_MakesNoEmptyCallAndSavesTheLast()
    {
        // Arrange
        MqttTopicRouter router = await _store.LoadedRouterAsync(_clock,
            new MqttTopicRouterOptions { MaxRetainedMessages = 1_000 });
        IDisposable hold = _store.Hold();
        router.Set("x", 1);
        await _store.SaveStarted(1).Within("the save of X");
        for (int i = 0; i < 512; i++)
        {
            router.Set($"e{i:D3}", 1, TimeSpan.FromSeconds(1));
        }

        router.Set("last", 1);
        WeakReference<byte[]> payload = PayloadOf(router, "e000");

        // Act
        _clock.Advance(TimeSpan.FromSeconds(2));
        hold.Dispose();
        await _store.WhenIdleAsync("the saves");

        // Assert
        _store.Violations.ShouldBeEmpty();
        _store.SaveCalls.ShouldBe(2);
        _store.Batches[1].ShouldBe(["last=1"]);
        router.RetainedCount.ShouldBe(2);
        router.UnsavedRetainedChanges.ShouldBe(0);
        (await payload.IsCollectedWithinLimit()).ShouldBeTrue();
    }

    /// <summary>
    /// Proves that a retain that took an expired message out and was then answered <see cref="MqttRetainResult.Full"/>
    /// starts the writer: the removal reaches the store with no other call of the router.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Retain_FullAfterItTookAnExpiredMessageOut_StartsTheWriter()
    {
        // Arrange
        MqttTopicRouter router = await _store.LoadedRouterAsync(_clock,
            new MqttTopicRouterOptions { MaxRetainedBytes = 10 });
        router.Set("a", 1, TimeSpan.FromSeconds(5));
        await _clock.AdvanceAsync(_store, 10);
        _store.PayloadOf("a").ShouldBe((byte)1);

        // Act
        MqttRetainResult result = router.Retain(MqttTopic.Create("b"), new byte[20], MqttQoS.AtMostOnce);
        await _store.WhenIdleAsync("the removal");

        // Assert
        result.ShouldBe(MqttRetainResult.Full);
        _store.PayloadOf("a").ShouldBeNull();
        router.UnsavedRetainedChanges.ShouldBe(0);
    }

    /// <summary>
    /// Proves that two threads that retain new topics into a store with room for one, after an expired message
    /// that the first of them takes out, leave nothing unsaved, whichever of them is answered
    /// <see cref="MqttRetainResult.Full"/> and at which look: every call that marked a topic started the writer.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Retain_FullAtTheLastLookAfterAnotherThreadTookTheRoom_StartsTheWriterToo()
    {
        for (int round = 0; round < 100; round++)
        {
            // Arrange
            RecordingStore store = new();
            MqttTopicRouter router = await store.LoadedRouterAsync(_clock,
                new MqttTopicRouterOptions { MaxRetainedMessages = 2 });
            router.Set("expiring", 1, TimeSpan.FromSeconds(1));
            router.Set("kept", 1);
            await store.WhenIdleAsync("the first saves");
            _clock.Advance(TimeSpan.FromSeconds(2));

            // Act
            int ready = 0;
            int delay = round % 50;
            Thread first = new(() => Gate.Run(ref ready, 2, delay, () => router.Set("p", 1)));
            Thread second = new(() => Gate.Run(ref ready, 2, 50 - delay, () => router.Set("q", 1)));
            first.Start();
            second.Start();
            first.JoinWithin("the first thread");
            second.JoinWithin("the second thread");
            await store.WhenIdleAsync("the saves of the round");

            // Assert
            router.UnsavedRetainedChanges.ShouldBe(0);
            store.Records.Count.ShouldBe(2);
            store.PayloadOf("expiring").ShouldBeNull();
        }
    }

    /// <summary>
    /// Proves the bound: with the store down, clients that retain and clear ever new topics leave at most 2N + 512
    /// topics unsaved, and once the store is back it never holds more than N + 255 records.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task SaveAsync_StoreDownWhileTopicsComeAndGo_StaysWithinTheBound()
    {
        // Arrange
        const int Most = 8;
        MqttTopicRouter router = await _store.LoadedRouterAsync(_clock,
            new MqttTopicRouterOptions { MaxRetainedMessages = Most });
        _store.FailNext(int.MaxValue);
        int peak = 0;

        // Act
        for (int i = 0; i < 5_000; i++)
        {
            if (i >= Most)
            {
                router.Clear($"t{i - Most}");
            }

            router.Set($"t{i}", 1).ShouldBe(MqttRetainResult.Stored);

            peak = Math.Max(peak, router.UnsavedRetainedChanges);
            if (i % 100 == 99)
            {
                await _clock.AdvanceAsync(_store, 1);
            }
        }

        _store.FailNext(0);
        for (int step = 0; step < 5_000 && router.UnsavedRetainedChanges != 0; step++)
        {
            await _clock.AdvanceAsync(_store, 1);
        }

        // Assert
        peak.ShouldBeLessThanOrEqualTo((2 * Most) + 512);
        router.UnsavedRetainedChanges.ShouldBe(0);
        _store.PeakRecords.ShouldBeLessThanOrEqualTo(Most + 255);
        _store.Records.Count.ShouldBe(router.RetainedCount);
        router.RetainedCount.ShouldBe(Most);
    }

    /// <summary>
    /// Proves that no call of the store is made under the router's lock, on the thread that retains, or while
    /// another runs.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task SaveAsync_AnyRun_IsNeverUnderTheLockOnTheCallersThreadOrTwiceAtOnce()
    {
        // Arrange
        MqttTopicRouter router = await _store.LoadedRouterAsync(_clock,
            new MqttTopicRouterOptions { MaxRetainedMessages = 1_000 });
        _store.OnTokenCanceled = static () => { };

        // Act
        RetainFromOneThread(router, _store);
        await _store.WhenIdleAsync("the saves");

        // Assert
        _store.SaveCalls.ShouldBeGreaterThan(0);
        _store.Violations.ShouldBeEmpty();
        router.UnsavedRetainedChanges.ShouldBe(0);
    }

    /// <summary>
    /// Proves that <see cref="MqttTopicRouter.UnsavedRetainedChanges"/> counts a topic in a held save once, also when
    /// it changed again.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task UnsavedRetainedChanges_TopicInAHeldSave_IsCountedOnceAlsoWhenItChangedAgain()
    {
        // Arrange
        MqttTopicRouter router = await _store.LoadedRouterAsync(_clock);
        IDisposable hold = _store.Hold();
        router.Set("a", 1);
        await _store.SaveStarted(1).Within("the save");

        // Act
        int inTheSave = router.UnsavedRetainedChanges;
        router.Set("a", 2);
        int changedAgain = router.UnsavedRetainedChanges;
        hold.Dispose();
        await _store.WhenIdleAsync("the saves");

        // Assert
        inTheSave.ShouldBe(1);
        changedAgain.ShouldBe(1);
        router.UnsavedRetainedChanges.ShouldBe(0);
    }

    /// <summary>
    /// Retains a message on each of a number of topics.
    /// </summary>
    /// <param name="router">
    /// The router.
    /// </param>
    /// <param name="prefix">
    /// The start of each topic, before its number of three digits.
    /// </param>
    /// <param name="count">
    /// The number of topics.
    /// </param>
    /// <param name="payload">
    /// The byte each is retained with.
    /// </param>
    private static void SetMany(MqttTopicRouter router, string prefix, int count, byte payload)
    {
        for (int i = 0; i < count; i++)
        {
            router.Set($"{prefix}{i:D3}", payload);
        }
    }

    /// <summary>
    /// Clears the message of each of a number of topics.
    /// </summary>
    /// <param name="router">
    /// The router.
    /// </param>
    /// <param name="prefix">
    /// The start of each topic, before its number of three digits.
    /// </param>
    /// <param name="count">
    /// The number of topics.
    /// </param>
    private static void ClearMany(MqttTopicRouter router, string prefix, int count)
    {
        for (int i = 0; i < count; i++)
        {
            router.Clear($"{prefix}{i:D3}");
        }
    }

    /// <summary>
    /// Takes a weak reference to the payload the router keeps for a topic, in a method of its own, so that no strong
    /// reference to it stays on the caller's stack.
    /// </summary>
    /// <param name="router">
    /// The router.
    /// </param>
    /// <param name="topic">
    /// The topic.
    /// </param>
    /// <returns>
    /// The weak reference.
    /// </returns>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference<byte[]> PayloadOf(MqttTopicRouter router, string topic) =>
        new(Array.Find(router.SnapshotRetained(),
            message => message.Topic.Utf8.SequenceEqual(System.Text.Encoding.UTF8.GetBytes(topic)))!.Payload);

    /// <summary>
    /// Retains, replaces and clears 1,000 topics from the calling thread, which the store notes as the one it must
    /// never be called on; the clock is not moved, so no timer runs the writer on this thread either.
    /// </summary>
    /// <param name="router">
    /// The router.
    /// </param>
    /// <param name="store">
    /// The store.
    /// </param>
    private static void RetainFromOneThread(MqttTopicRouter router, RecordingStore store)
    {
        store.RetainingThread = Environment.CurrentManagedThreadId;
        for (int i = 0; i < 1_000; i++)
        {
            string topic = $"t{i % 300:D3}";
            if (i % 7 == 6)
            {
                router.Clear(topic);
            }
            else
            {
                router.Set(topic, (byte)(1 + (i % 200)));
            }
        }
    }
}
