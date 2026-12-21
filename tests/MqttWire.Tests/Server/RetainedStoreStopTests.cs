using Microsoft.Extensions.Time.Testing;
using MqttWire.Server;

namespace MqttWire.Tests.Server;

/// <summary>
/// Tests of the stop of a router's retained message store (the design of the store, 5.2): what it saves, when it
/// ends, what its token does, what the store's callbacks may do, and that the store is never called after it.
/// </summary>
public sealed class RetainedStoreStopTests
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
    /// What a store's callback does with the token of a save, for
    /// <see cref="StopRetainedAsync_StoreCallbackThrowsOrCallsTheRouter_DoesNotThrowAndRunsItUnderNoLock"/>.
    /// </summary>
    public static TheoryData<string> Callbacks => ["throws", "reads", "retains"];

    /// <summary>
    /// Proves that a stop when everything was saved returns 0, and that the store then holds what the memory does.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task StopRetainedAsync_EverythingSaved_ReturnsZeroAndTheStoreEqualsTheMemory()
    {
        // Arrange
        MqttTopicRouter router = await _store.LoadedRouterAsync(_clock);
        router.Set("a", 1);
        router.Set("b", 2);
        router.Clear("a");

        // Act
        int left = await router.StopRetainedAsync().Within("the stop");

        // Assert
        left.ShouldBe(0);
        _store.PayloadOf("a").ShouldBeNull();
        _store.PayloadOf("b").ShouldBe((byte)2);
        _store.Records.Count.ShouldBe(router.RetainedCount);
    }

    /// <summary>
    /// Proves that a stop makes a retry that waits at once, that of a round and that of a topic held back alike;
    /// the clock is not moved.
    /// </summary>
    /// <param name="heldBack">
    /// Whether the retry that waits is the try of a topic held back, rather than a round's.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task StopRetainedAsync_DuringARetrysWait_SavesAtOnce(bool heldBack)
    {
        // Arrange
        MqttTopicRouter router = await _store.LoadedRouterAsync(_clock);
        if (heldBack)
        {
            _store.FailNext(1);
            router.Set("a", 1);
        }
        else
        {
            await FailARoundOfTwoAsync(router, failures: 1);
        }

        await _store.WhenIdleAsync("the failed save");
        router.UnsavedRetainedChanges.ShouldBeGreaterThan(0);

        // Act
        int left = await router.StopRetainedAsync().Within("the stop");

        // Assert
        left.ShouldBe(0);
        router.UnsavedRetainedChanges.ShouldBe(0);
        _store.PayloadOf("a").ShouldBe((byte)1);
    }

    /// <summary>
    /// Proves that a stop tries every topic held back at once, once, not only the first: behind a topic the store
    /// refuses for good, whose tries have come to wait 30 seconds, a topic the store takes is saved without the
    /// clock moving, and the stop returns the refused one when its token is canceled.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task StopRetainedAsync_TwoTopicsHeldBack_TriesEachAtOnce()
    {
        // Arrange: P is refused for good and its tries wait 30 s; Q failed once alone and is held back behind it.
        _store.Atomic = true;
        _store.Refuse("p");
        MqttTopicRouter router = await _store.LoadedRouterAsync(_clock);
        router.Set("p", 1);
        await _clock.AdvanceAsync(_store, 120);
        _store.FailNext(1);
        router.Set("q", 2);
        await _store.WhenIdleAsync("the failed save of Q");
        int calls = _store.SaveCalls;
        using CancellationTokenSource cancel = new();

        // Act
        Task<int> stop = router.StopRetainedAsync(cancel.Token);
        await _store.SaveStarted(calls + 2).Within("the stop's try of Q");
        await _store.WhenIdleAsync("the stop's tries");
        byte? q = _store.PayloadOf("q");
        bool completedBefore = stop.IsCompleted;
        await cancel.CancelAsync();
        int left = await stop.Within("the stop");

        // Assert
        q.ShouldBe((byte)2);
        completedBefore.ShouldBeFalse();
        left.ShouldBe(1);
        _store.PayloadOf("p").ShouldBeNull();
    }

    /// <summary>
    /// Proves that a try already running when the stop begins does not use up the try the stop owes a topic held
    /// back that waits: P's try, held while the stop begins, fails, and Q is still tried at once and saved, the clock
    /// not moving.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task StopRetainedAsync_TryRunsWhenItBegins_StillTriesTheTopicThatWaitsAtOnce()
    {
        // Arrange: P is refused for good and its tries wait 30 s; Q failed once alone and is held back behind it.
        _store.Atomic = true;
        _store.Refuse("p");
        MqttTopicRouter router = await _store.LoadedRouterAsync(_clock);
        router.Set("p", 1);
        await _clock.AdvanceAsync(_store, 120);
        _store.FailNext(1);
        router.Set("q", 2);
        await _store.WhenIdleAsync("the failed save of Q");
        int calls = _store.SaveCalls;

        // P's next try begins and is held. The fake clock runs the writer on this thread up to the held save.
        IDisposable hold = _store.Hold();
        for (int second = 0; second < 30 && _store.SaveCalls == calls; second++)
        {
            _clock.Advance(TimeSpan.FromSeconds(1));
        }

        await _store.SaveStarted(calls + 1).Within("P's try");
        using CancellationTokenSource cancel = new();

        // Act
        Task<int> stop = router.StopRetainedAsync(cancel.Token);
        hold.Dispose();
        await _store.WhenIdleAsync("the stop's tries");
        byte? q = _store.PayloadOf("q");
        await cancel.CancelAsync();
        int left = await stop.Within("the stop");

        // Assert
        _store.Batches[calls].ShouldBe(["p=1"]);
        q.ShouldBe((byte)2);
        left.ShouldBe(1);
    }

    /// <summary>
    /// Proves that a round already running when the stop begins does not use up the stop's one retry of the rounds
    /// at once: the round, made after a wait of 16 seconds and held while the stop begins, fails, and the next is
    /// made at once and saves both topics, the clock not moving.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task StopRetainedAsync_RoundRunsWhenItBeginsAndFails_StillRetriesTheRoundsAtOnce()
    {
        // Arrange: the round of A and B fails six times, 1, 2, 4, 8 and 16 seconds apart.
        MqttTopicRouter router = await _store.LoadedRouterAsync(_clock);
        await FailARoundOfTwoAsync(router, failures: 6);
        await _clock.AdvanceAsync(_store, 15);
        int calls = _store.SaveCalls;

        // The sixth round begins after its wait of 16 seconds and is held.
        IDisposable hold = _store.Hold();
        for (int second = 0; second < 16 && _store.SaveCalls == calls; second++)
        {
            _clock.Advance(TimeSpan.FromSeconds(1));
        }

        await _store.SaveStarted(calls + 1).Within("the round after 16 seconds");
        using CancellationTokenSource cancel = new();

        // Act
        Task<int> stop = router.StopRetainedAsync(cancel.Token);
        hold.Dispose();
        await _store.WhenIdleAsync("the stop's retry");
        bool completed = stop.IsCompleted;
        await cancel.CancelAsync();
        int left = await stop.Within("the stop");

        // Assert
        calls.ShouldBe(6);
        completed.ShouldBeTrue();
        left.ShouldBe(0);
        _store.PayloadOf("a").ShouldBe((byte)1);
        _store.PayloadOf("b").ShouldBe((byte)1);
    }

    /// <summary>
    /// Proves that a message held back while 256 removals are outstanding is tried as soon as they are saved, not
    /// after its wait: P's tries had come to wait 30 seconds, the store has recovered, and the stop saves the
    /// removals and P without the clock moving.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task StopRetainedAsync_MessageHeldBackBehind256Removals_IsSavedOnceTheyAre()
    {
        // Arrange: 256 records loaded; P refused until its tries wait 30 s; then the store takes everything.
        for (int i = 0; i < 256; i++)
        {
            _store.Put(new MqttRetainedRecord(MqttTopic.Create($"r{i}"), new byte[] { 1 }, MqttQoS.AtMostOnce, null,
                default));
        }

        _store.Atomic = true;
        _store.Refuse("p");
        MqttTopicRouter router = await _store.LoadedRouterAsync(_clock);
        router.Set("p", 1);
        await _clock.AdvanceAsync(_store, 120);
        _store.RefuseNone();
        int calls = _store.SaveCalls;

        // X's save is held while the 256 records are cleared, so that all of them are outstanding at the stop.
        IDisposable hold = _store.Hold();
        router.Set("x", 1);
        await _store.SaveStarted(calls + 1).Within("the save of X");
        for (int i = 0; i < 256; i++)
        {
            router.Clear($"r{i}");
        }

        using CancellationTokenSource cancel = new();

        // Act
        Task<int> stop = router.StopRetainedAsync(cancel.Token);
        hold.Dispose();
        await _store.WhenIdleAsync("the stop's saves");
        bool completed = stop.IsCompleted;
        await cancel.CancelAsync();
        int left = await stop.Within("the stop");

        // Assert
        completed.ShouldBeTrue();
        left.ShouldBe(0);
        _store.PayloadOf("p").ShouldBe((byte)1);
        _store.Records.Count.ShouldBe(2);
    }

    /// <summary>
    /// Proves that the stop's one retry at once is followed, should it fail, by the waits as before: no other call
    /// until the clock has moved on by the wait.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task StopRetainedAsync_FailsAgainAfterItsOneRetry_WaitsAsBefore()
    {
        // Arrange: X's round succeeds; the round of A and B after it fails, and so does the stop's retry.
        MqttTopicRouter router = await _store.LoadedRouterAsync(_clock);
        await FailARoundOfTwoAsync(router, failures: 2);
        await _store.WhenIdleAsync("the failed save");
        int calls = _store.SaveCalls;

        // Act
        Task<int> stop = router.StopRetainedAsync();
        await _store.SaveStarted(calls + 1).Within("the stop's retry");
        await _store.WhenIdleAsync("the stop's failed retry");
        int afterTheRetry = _store.SaveCalls;
        bool completedBefore = stop.IsCompleted;
        await _clock.AdvanceAsync(_store, 1);
        int afterOneSecond = _store.SaveCalls;
        await _clock.AdvanceAsync(_store, 1);
        int left = await stop.Within("the stop");

        // Assert
        afterTheRetry.ShouldBe(calls + 1);
        completedBefore.ShouldBeFalse();
        afterOneSecond.ShouldBe(calls + 1);
        _store.SaveCalls.ShouldBe(calls + 2);
        left.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a stop whose token is canceled while a save is held cancels the save's token, completes only when
    /// that save has ended, returns the number left, does not throw, and makes no call afterwards.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task StopRetainedAsync_TokenCanceledDuringAHeldSave_CompletesWhenThatSaveEndsAndReturnsWhatIsLeft()
    {
        // Arrange
        int saveCanceled = 0;
        _store.OnTokenCanceled = () => Interlocked.Increment(ref saveCanceled);
        MqttTopicRouter router = await _store.LoadedRouterAsync(_clock);
        IDisposable hold = _store.Hold();
        router.Set("a", 1);
        await _store.SaveStarted(1).Within("the save");
        using CancellationTokenSource cancel = new();

        // Act
        Task<int> stop = router.StopRetainedAsync(cancel.Token);
        await cancel.CancelAsync();
        bool completedWhileHeld = stop.IsCompleted;
        hold.Dispose();
        int left = await stop.Within("the stop");
        await Task.Delay(50);

        // Assert
        completedWhileHeld.ShouldBeFalse();
        Volatile.Read(ref saveCanceled).ShouldBe(1);
        left.ShouldBe(1);
        _store.SaveCalls.ShouldBe(1);
        router.UnsavedRetainedChanges.ShouldBe(1);
    }

    /// <summary>
    /// Proves that a stop whose token is canceled before the call does what one canceled during it does: with a save
    /// held it completes when that save has ended, and with none at once; neither makes another call.
    /// </summary>
    /// <param name="saveHeld">
    /// Whether a save is held when the stop is called.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task StopRetainedAsync_TokenCanceledBeforeTheCall_DoesTheSame(bool saveHeld)
    {
        // Arrange
        MqttTopicRouter router = await _store.LoadedRouterAsync(_clock);
        IDisposable? hold = saveHeld ? _store.Hold() : null;
        if (!saveHeld)
        {
            _store.FailNext(1);
        }

        router.Set("a", 1);
        await _store.SaveStarted(1).Within("the save");
        if (!saveHeld)
        {
            await _store.WhenIdleAsync("the failed save");
        }

        // Act
        Task<int> stop = router.StopRetainedAsync(new CancellationToken(canceled: true));
        bool completedWhileHeld = stop.IsCompleted;
        hold?.Dispose();
        int left = await stop.Within("the stop");

        // Assert
        if (saveHeld)
        {
            completedWhileHeld.ShouldBeFalse();
        }

        left.ShouldBe(1);
        _store.SaveCalls.ShouldBe(1);
    }

    /// <summary>
    /// Proves that a store's callback on the token of a save, which throws, reads the router or retains, makes
    /// neither the stop nor the host's own cancellation throw, and runs under no lock of the router.
    /// </summary>
    /// <param name="callback">
    /// What the callback does.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [MemberData(nameof(Callbacks))]
    public async Task StopRetainedAsync_StoreCallbackThrowsOrCallsTheRouter_DoesNotThrowAndRunsItUnderNoLock(
        string callback)
    {
        // Arrange
        MqttTopicRouter router = await _store.LoadedRouterAsync(_clock);
        _store.OnTokenCanceled = callback switch
        {
            "throws" => static () => throw new InvalidOperationException("The store's callback failed."),
            "reads" => () => _ = router.UnsavedRetainedChanges,
            _ => () => router.Set("b", 1),
        };
        IDisposable hold = _store.Hold();
        router.Set("a", 1);
        await _store.SaveStarted(1).Within("the save");
        using CancellationTokenSource cancel = new();
        Task<int> stop = router.StopRetainedAsync(cancel.Token);

        // Act
        Exception? fromCancel = await Record.ExceptionAsync(() => cancel.CancelAsync());
        hold.Dispose();
        Exception? fromStop = await Record.ExceptionAsync(() => stop.Within("the stop"));

        // Assert
        fromCancel.ShouldBeNull();
        fromStop.ShouldBeNull();
        _store.Violations.ShouldBeEmpty();
        _store.SaveCalls.ShouldBe(1);
    }

    /// <summary>
    /// Proves that a stop whose token is canceled after the writer checked it and took its round, and before the
    /// call of the store, makes no call: the writer looks at the token again with no lock held.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task StopRetainedAsync_TokenCanceledBetweenTheTakingAndTheCall_MakesNoCall()
    {
        // Arrange: A's save fails, so that A is held back; the stop's retry takes A, whose lifetime makes the round
        // read the wall clock, and the clock asks for the cancellation right there: under the router's lock, after
        // the writer looked at the token. The callbacks run on the thread pool, as a host's own cancellation's do.
        HookedClock clock = new(_clock);
        MqttTopicRouter router = new(new MqttTopicRouterOptions { RetainedMessageStore = _store }, clock);
        _store.Router = router;
        await router.LoadRetainedAsync().Within("the load");
        _store.FailNext(1);
        router.Set("a", 1, TimeSpan.FromSeconds(60));
        await _store.WhenIdleAsync("the failed save");
        using CancellationTokenSource cancel = new();
        Task? canceling = null;
        clock.OnUtcNow = () =>
        {
            clock.OnUtcNow = null;
            canceling = cancel.CancelAsync();
        };

        // Act
        int left = await router.StopRetainedAsync(cancel.Token).Within("the stop");
        await canceling.ShouldNotBeNull().Within("the cancellation's callbacks");

        // Assert
        left.ShouldBe(1);
        _store.SaveCalls.ShouldBe(1);
    }

    /// <summary>
    /// Proves that a stop with the storage down ends only by its token: it is not complete after a minute of
    /// retries, and returns what is left once its token is canceled.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task StopRetainedAsync_StoreDown_EndsOnlyByItsToken()
    {
        // Arrange
        MqttTopicRouter router = await _store.LoadedRouterAsync(_clock);
        _store.FailNext(int.MaxValue);
        router.Set("a", 1);
        using CancellationTokenSource cancel = new();

        // Act
        Task<int> stop = router.StopRetainedAsync(cancel.Token);
        await _clock.AdvanceAsync(_store, 60);
        bool completedBefore = stop.IsCompleted;
        await cancel.CancelAsync();
        int left = await stop.Within("the stop");

        // Assert
        completedBefore.ShouldBeFalse();
        left.ShouldBe(1);
    }

    /// <summary>
    /// Proves that a second stop returns the first one's task.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task StopRetainedAsync_CalledTwice_ReturnsTheSameTask()
    {
        // Arrange
        MqttTopicRouter router = await _store.LoadedRouterAsync(_clock);
        IDisposable hold = _store.Hold();
        router.Set("a", 1);
        await _store.SaveStarted(1).Within("the save");

        // Act
        Task<int> first = router.StopRetainedAsync();
        Task<int> second = router.StopRetainedAsync();
        hold.Dispose();
        int left = await first.Within("the stop");
        Task<int> third = router.StopRetainedAsync();

        // Assert
        second.ShouldBeSameAs(first);
        third.ShouldBeSameAs(first);
        left.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a stop returns 0 at once without a store, and before a load; and that a load after the stop of a
    /// router that never loaded throws.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task StopRetainedAsync_WithoutAStoreOrBeforeALoad_ReturnsZeroAtOnce()
    {
        // Arrange
        MqttTopicRouter withoutStore = new(new MqttTopicRouterOptions(), _clock);
        MqttTopicRouter notLoaded = new(new MqttTopicRouterOptions { RetainedMessageStore = _store }, _clock);

        // Act
        Task<int> first = withoutStore.StopRetainedAsync();
        Task<int> second = notLoaded.StopRetainedAsync();
        Exception? load = Record.Exception(() => { _ = notLoaded.LoadRetainedAsync(); });

        // Assert
        first.IsCompletedSuccessfully.ShouldBeTrue();
        (await first).ShouldBe(0);
        second.IsCompletedSuccessfully.ShouldBeTrue();
        (await second).ShouldBe(0);
        load.ShouldBeOfType<InvalidOperationException>();
    }

    /// <summary>
    /// Proves that a stop while a load runs throws, and changes nothing: the load then succeeds.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task StopRetainedAsync_WhileALoadRuns_Throws()
    {
        // Arrange
        _store.LoadOverride =
        [
            new MqttRetainedRecord(MqttTopic.Create("a"), new byte[] { 1 }, MqttQoS.AtMostOnce),
            new MqttRetainedRecord(MqttTopic.Create("b"), new byte[] { 1 }, MqttQoS.AtMostOnce),
        ];
        _store.LoadPause = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        MqttTopicRouter router = new(new MqttTopicRouterOptions { RetainedMessageStore = _store }, _clock);
        Task<int> load = router.LoadRetainedAsync();

        // Act
        Exception? exception = Record.Exception(() => { _ = router.StopRetainedAsync(); });
        _store.LoadPause.TrySetResult();
        int kept = await load.Within("the load");

        // Assert
        exception.ShouldBeOfType<InvalidOperationException>();
        kept.ShouldBe(2);
    }

    /// <summary>
    /// Proves that a load after the stop of a router that loaded throws.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task LoadRetainedAsync_AfterAStop_Throws()
    {
        // Arrange
        MqttTopicRouter router = await _store.LoadedRouterAsync(_clock);
        await router.StopRetainedAsync().Within("the stop");

        // Act
        Exception? exception = Record.Exception(() => { _ = router.LoadRetainedAsync(); });

        // Assert
        exception.ShouldBeOfType<InvalidOperationException>();
    }

    /// <summary>
    /// Proves that a retain after the stop changes the memory and calls no store, after the stop of a router that
    /// loaded and of one that never did.
    /// </summary>
    /// <param name="loaded">
    /// Whether the router loaded before its stop.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Retain_AfterTheStop_ChangesTheMemoryAndCallsNoStore(bool loaded)
    {
        // Arrange
        MqttTopicRouter router = loaded
            ? await _store.LoadedRouterAsync(_clock)
            : new MqttTopicRouter(new MqttTopicRouterOptions { RetainedMessageStore = _store }, _clock);
        await router.StopRetainedAsync().Within("the stop");

        // Act
        MqttRetainResult stored = router.Set("a", 1);
        MqttRetainResult cleared = router.Clear("a");
        MqttRetainResult again = router.Set("b", 1);
        bool writing = router.IsRetainedWriterRunning;

        // Assert
        stored.ShouldBe(MqttRetainResult.Stored);
        cleared.ShouldBe(MqttRetainResult.Cleared);
        again.ShouldBe(MqttRetainResult.Stored);
        router.RetainedCount.ShouldBe(1);
        writing.ShouldBeFalse();
        _store.SaveCalls.ShouldBe(0);
        router.UnsavedRetainedChanges.ShouldBe(0);
    }

    /// <summary>
    /// Proves that <see cref="MqttTopicRouter.UnsavedRetainedChanges"/> after the stop is the number the stop
    /// returned, and stays so.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task UnsavedRetainedChanges_AfterTheStop_IsWhatTheStopReturned()
    {
        // Arrange
        MqttTopicRouter router = await _store.LoadedRouterAsync(_clock);
        _store.FailNext(int.MaxValue);
        router.Set("a", 1);
        router.Set("b", 1);
        await _store.WhenIdleAsync("the failed saves");

        // Act
        int left = await router.StopRetainedAsync(new CancellationToken(canceled: true)).Within("the stop");
        router.Set("c", 1);

        // Assert
        left.ShouldBe(2);
        router.UnsavedRetainedChanges.ShouldBe(2);
    }

    /// <summary>
    /// Proves that no save begins after the stop has completed, while four threads go on retaining: the stop has a
    /// token canceled after 5 seconds, so that it ends whatever they do, and the calls of the store do not change
    /// while the threads retain 2,000 times more each.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task StopRetainedAsync_ThreadsStillRetaining_NoSaveBeginsAfterItCompleted()
    {
        // Arrange
        MqttTopicRouter router = await _store.LoadedRouterAsync(_clock,
            new MqttTopicRouterOptions { MaxRetainedMessages = 1_000 });
        _store.KeepHistory = false;
        int stopped = 0;
        int ended = 0;
        Thread[] threads = new Thread[4];
        for (int t = 0; t < threads.Length; t++)
        {
            string prefix = $"t{t}/";
            threads[t] = new Thread(() => RetainUntilAndThen(router, prefix, ref stopped, ref ended));
            threads[t].Start();
        }

        try
        {
            // Act
            using CancellationTokenSource cancel = new(TimeSpan.FromSeconds(5));
            await router.StopRetainedAsync(cancel.Token).Within("the stop");
            int calls = _store.SaveCalls;
            Volatile.Write(ref stopped, 1);
            foreach (Thread thread in threads)
            {
                thread.JoinWithin("a retaining thread");
            }

            // Assert
            Volatile.Read(ref ended).ShouldBe(threads.Length);
            _store.SaveCalls.ShouldBe(calls);
            router.IsRetainedWriterRunning.ShouldBeFalse();
        }
        finally
        {
            Volatile.Write(ref stopped, 1);
        }
    }

    /// <summary>
    /// Proves what a crash costs (5.4): a restart from the store's last state while the removal of a cleared message
    /// is held finds the message back, and one after the stop finds it gone.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Restart_BeforeAndAfterTheStopOfARouterThatClearedAMessage_TheMessageIsBackOrGone()
    {
        // Arrange
        MqttTopicRouter router = await _store.LoadedRouterAsync(_clock);
        router.Set("a", 1);
        await _store.WhenIdleAsync("the save");
        IDisposable hold = _store.Hold();
        router.Clear("a");
        await _store.SaveStarted(2).Within("the removal");

        // Act
        int before = await RestartFromAsync(_store.Records);
        Task<int> stop = router.StopRetainedAsync();
        hold.Dispose();
        int left = await stop.Within("the stop");
        int after = await RestartFromAsync(_store.Records);

        // Assert
        before.ShouldBe(1);
        left.ShouldBe(0);
        after.ShouldBe(0);
    }

    /// <summary>
    /// Retains on one topic and then on another while X's save is held, and lets X's save go: the round of the two
    /// after it fails, and so do the next failures minus one.
    /// </summary>
    /// <param name="router">
    /// The router.
    /// </param>
    /// <param name="failures">
    /// The calls after X's that fail.
    /// </param>
    /// <returns>
    /// A task that completes when the round of the two has failed.
    /// </returns>
    private async Task FailARoundOfTwoAsync(MqttTopicRouter router, int failures)
    {
        IDisposable hold = _store.Hold();
        router.Set("x", 1);
        await _store.SaveStarted(1).Within("the save of X");
        router.Set("a", 1);
        router.Set("b", 1);
        for (int call = 2; call < 2 + failures; call++)
        {
            _store.FailCall(call);
        }

        hold.Dispose();
        await _store.SaveStarted(2).Within("the round of the two");
    }

    /// <summary>
    /// Loads a router from a copy of a store's records, as a process that started again would.
    /// </summary>
    /// <param name="records">
    /// The records.
    /// </param>
    /// <returns>
    /// The number of messages the router kept.
    /// </returns>
    private async Task<int> RestartFromAsync(Dictionary<string, MqttRetainedRecord> records)
    {
        RecordingStore copy = new();
        foreach (MqttRetainedRecord record in records.Values)
        {
            copy.Put(record);
        }

        MqttTopicRouter router = new(new MqttTopicRouterOptions { RetainedMessageStore = copy }, _clock);
        return await router.LoadRetainedAsync().Within("the restart's load");
    }

    /// <summary>
    /// Retains on a thread's own topics until told to stop, then 2,000 times more, and notes that it ended.
    /// </summary>
    /// <param name="router">
    /// The router.
    /// </param>
    /// <param name="prefix">
    /// The start of the thread's topics.
    /// </param>
    /// <param name="stopped">
    /// Set to 1 when the stop has completed.
    /// </param>
    /// <param name="ended">
    /// Counts the threads that ended.
    /// </param>
    private static void RetainUntilAndThen(MqttTopicRouter router, string prefix, ref int stopped, ref int ended)
    {
        MqttTopic[] topics = new MqttTopic[50];
        for (int i = 0; i < topics.Length; i++)
        {
            topics[i] = MqttTopic.Create($"{prefix}{i}");
        }

        int step = 0;
        while (Volatile.Read(ref stopped) == 0)
        {
            router.Retain(topics[step % topics.Length], [(byte)(1 + (step % 200))], MqttQoS.AtMostOnce);
            step++;
        }

        for (int i = 0; i < 2_000; i++)
        {
            router.Retain(topics[i % topics.Length], [(byte)(1 + (i % 200))], MqttQoS.AtMostOnce);
        }

        Interlocked.Increment(ref ended);
    }

    /// <summary>
    /// A clock that runs a hook of the test's whenever the wall clock is read, over a fake clock.
    /// </summary>
    /// <param name="inner">
    /// The fake clock it reads.
    /// </param>
    private sealed class HookedClock(FakeTimeProvider inner) : TimeProvider
    {
        /// <summary>
        /// Gets or sets what runs whenever the wall clock is read, when set.
        /// </summary>
        public Action? OnUtcNow { get; set; }

        /// <summary>
        /// Gets the frequency of the fake clock's timestamps.
        /// </summary>
        public override long TimestampFrequency => inner.TimestampFrequency;

        /// <summary>
        /// Runs the hook, then reads the fake clock.
        /// </summary>
        /// <returns>
        /// The fake clock's moment.
        /// </returns>
        public override DateTimeOffset GetUtcNow()
        {
            OnUtcNow?.Invoke();
            return inner.GetUtcNow();
        }

        /// <summary>
        /// Reads the fake clock's timestamp.
        /// </summary>
        /// <returns>
        /// The timestamp.
        /// </returns>
        public override long GetTimestamp() => inner.GetTimestamp();

        /// <summary>
        /// Makes a timer of the fake clock.
        /// </summary>
        /// <param name="callback">
        /// What the timer calls.
        /// </param>
        /// <param name="state">
        /// What it is called with.
        /// </param>
        /// <param name="dueTime">
        /// The first wait.
        /// </param>
        /// <param name="period">
        /// The period.
        /// </param>
        /// <returns>
        /// The timer.
        /// </returns>
        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period) =>
            inner.CreateTimer(callback, state, dueTime, period);
    }
}
