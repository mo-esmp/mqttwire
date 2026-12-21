namespace MqttWire.Server.Internal;

/// <summary>
/// What a router with a store for its retained messages keeps for that store (the design of the store, 5.2 to 5.4):
/// the phase it is in, the table of the topics whose storage may differ from its memory, and the writer that saves
/// them.
/// </summary>
/// <remarks>
/// <para>
/// The writer never waits. It runs what is due, a try of a topic held back or a round, until nothing is, and ends;
/// one timer starts it again when a retry's wait is over. A change marked while no writer runs asks for one, which
/// the router queues on the thread pool once it has let its lock go, so that the store's code never runs on the
/// thread that retains, nor under the lock.
/// </para>
/// <para>
/// Every field but the phase and the ask is read and written under <see cref="Gate"/>. The lists of a round are the
/// writer's alone: one writer runs at a time.
/// </para>
/// </remarks>
internal sealed class RetainedSaver : IThreadPoolWorkItem
{
    /// <summary>
    /// The phase before a load has succeeded: a retain throws.
    /// </summary>
    public const int NotLoaded = 0;

    /// <summary>
    /// The phase while a load runs: a retain throws, and a second load does.
    /// </summary>
    public const int Loading = 1;

    /// <summary>
    /// The phase after a load succeeded: the memory changes, and the store is told of it.
    /// </summary>
    public const int Loaded = 2;

    /// <summary>
    /// The phase after a stop was asked for, until its last save has ended.
    /// </summary>
    public const int Stopping = 3;

    /// <summary>
    /// The phase after the stop: the store is called no more.
    /// </summary>
    public const int Stopped = 4;

    /// <summary>
    /// The first wait after a failure: 1 second.
    /// </summary>
    private static readonly TimeSpan s_firstWait = TimeSpan.FromSeconds(1);

    /// <summary>
    /// The longest wait after failures: 30 seconds.
    /// </summary>
    private static readonly TimeSpan s_longestWait = TimeSpan.FromSeconds(30);

    /// <summary>
    /// What the timer calls: the writer, when none runs. The state is never null: the timer is made with the saver as
    /// its state.
    /// </summary>
    private static readonly TimerCallback s_onTimer = static state => ((RetainedSaver)state!).OnTimer();

    /// <summary>
    /// What the stop's token calls when it is canceled. The state is never null: it is registered with the saver as
    /// its state.
    /// </summary>
    private static readonly Action<object?> s_onStopCanceled = static state => ((RetainedSaver)state!).OnStopCanceled();

    /// <summary>
    /// The task of a stop that had nothing to save: 0 at once.
    /// </summary>
    private static readonly Task<int> s_nothingLeft = Task.FromResult(0);

    /// <summary>
    /// The router, whose expired messages a round takes out of the memory.
    /// </summary>
    private readonly MqttTopicRouter _router;

    /// <summary>
    /// The changes of the round in progress, handed to the store.
    /// </summary>
    private readonly List<MqttRetainedChange> _changes = new(UnsavedTopics.RoundSize);

    /// <summary>
    /// The messages a round found past their lifetime, to be taken out of the memory.
    /// </summary>
    private readonly List<RetainedMessage> _expired = [];

    /// <summary>
    /// The source of the token every <c>SaveAsync</c> gets. It is canceled only for the stop's token, and never
    /// under the gate. It is never disposed: it has no timer, and the stop token's callback may cancel it at any
    /// moment, also after the stop has completed.
    /// </summary>
#pragma warning disable S2930 // Never disposed on purpose, as the summary says.
    private readonly CancellationTokenSource _saves = new();
#pragma warning restore S2930

    /// <summary>
    /// The phase, written under the gate and read with a volatile read.
    /// </summary>
    private int _phase;

    /// <summary>
    /// The topics left unsaved by the stop, which <see cref="UnsavedCount"/> gives once it has completed.
    /// </summary>
    private int _leftAtStop;

    /// <summary>
    /// The stop's token, which the writer looks at before each round and before each call of the store; the
    /// default value before the stop.
    /// </summary>
    private CancellationToken _stopToken;

    /// <summary>
    /// What completes the stop's task; <see langword="null"/> before the stop.
    /// </summary>
    private TaskCompletionSource<int>? _stopCompletion;

    /// <summary>
    /// The stop's task, which a second call returns; <see langword="null"/> before the stop.
    /// </summary>
    private Task<int>? _stopTask;

    /// <summary>
    /// The registration of <see cref="OnStopCanceled"/> with the stop's token, let go when the stop completes.
    /// </summary>
    private CancellationTokenRegistration _stopRegistration;

    /// <summary>
    /// 1 when a writer was asked for and is not queued yet; taken with an exchange by whoever queues it.
    /// </summary>
    private int _asked;

    /// <summary>
    /// Whether a writer runs, or was asked for: from the ask until it ends.
    /// </summary>
    private bool _running;

    /// <summary>
    /// The wait after the last round that failed; zero after one that succeeded.
    /// </summary>
    private TimeSpan _roundWait;

    /// <summary>
    /// The timestamp of the router's clock before which no round is made; 0 when one may be made now.
    /// </summary>
    private long _roundDueAt;

    /// <summary>
    /// The wait before the next try of a topic held back.
    /// </summary>
    private TimeSpan _tryWait = s_firstWait;

    /// <summary>
    /// The timestamp of the router's clock before which no try of a topic held back is made; 0 when one may be made
    /// now.
    /// </summary>
    private long _tryDueAt;

    /// <summary>
    /// Whether the last call of the store, a round's or a try's, failed. A round of one that fails holds its topic
    /// back and sets no wait for the rounds only after a call that succeeded: in an outage it waits like any round
    /// that failed, so that new topics that come one at a time do not each make a call at once.
    /// </summary>
    private bool _lastCallFailed;

    /// <summary>
    /// How many tries of topics held back the stop still owes at once: the number held back and waiting when it
    /// began, less those of them tried since. A try that was running when it began, and a topic held back after it
    /// began, count for nothing.
    /// </summary>
    private int _stopTries;

    /// <summary>
    /// Whether the stop still owes the rounds their one retry at once: set when it begins, and cleared when a round
    /// taken after it began completes. A round that was running when it began does not clear it.
    /// </summary>
    private bool _roundOwedByTheStop;

    /// <summary>
    /// Whether the round in progress was taken after the stop began.
    /// </summary>
    private bool _roundTakenInStop;

    /// <summary>
    /// The timer that starts the writer when a wait is over; made at the first wait.
    /// </summary>
    private ITimer? _timer;

    /// <summary>
    /// The timestamp the timer is set to fire at; 0 when it is not set.
    /// </summary>
    private long _timerDueAt;

    /// <summary>
    /// Creates what a router keeps for its store.
    /// </summary>
    /// <param name="router">
    /// The router.
    /// </param>
    /// <param name="store">
    /// The host's store.
    /// </param>
    /// <param name="gate">
    /// The router's lock of its retained messages, which guards the phase, the table and the writer's state.
    /// </param>
    /// <param name="time">
    /// The router's clock.
    /// </param>
    public RetainedSaver(MqttTopicRouter router, IMqttRetainedMessageStore store, Lock gate, TimeProvider time)
    {
        _router = router;
        Store = store;
        Gate = gate;
        Time = time;
    }

    /// <summary>
    /// Gets the host's store.
    /// </summary>
    public IMqttRetainedMessageStore Store { get; }

    /// <summary>
    /// Gets the router's lock of its retained messages.
    /// </summary>
    public Lock Gate { get; }

    /// <summary>
    /// Gets the router's clock.
    /// </summary>
    public TimeProvider Time { get; }

    /// <summary>
    /// Gets the topics whose storage may differ from the memory. Used under <see cref="Gate"/>.
    /// </summary>
    public UnsavedTopics Unsaved { get; } = new();

    /// <summary>
    /// Gets or sets the phase: one of <see cref="NotLoaded"/>, <see cref="Loading"/>, <see cref="Loaded"/>,
    /// <see cref="Stopping"/> and <see cref="Stopped"/>. It is set under <see cref="Gate"/>, and read with no lock.
    /// </summary>
    public int Phase
    {
        get => Volatile.Read(ref _phase);
        set => Volatile.Write(ref _phase, value);
    }

    /// <summary>
    /// Gets the number of topics whose storage may differ from the memory; after the stop, the number it left.
    /// </summary>
    public int UnsavedCount => Phase == Stopped ? Volatile.Read(ref _leftAtStop) : Unsaved.Count;

    /// <summary>
    /// Gets a value indicating whether a writer runs or was asked for, for the tests. It takes the gate.
    /// </summary>
    public bool IsWriting
    {
        get
        {
            lock (Gate)
            {
                return _running;
            }
        }
    }

    /// <summary>
    /// Throws when the router may not change its retained messages yet, because no load has succeeded.
    /// </summary>
    /// <exception cref="InvalidOperationException">
    /// No load has succeeded: the host retained before <see cref="MqttTopicRouter.LoadRetainedAsync"/> ended, which is its bug.
    /// </exception>
    public void ThrowIfNotLoaded()
    {
        if (Phase < Loaded)
        {
            Throw();
        }

        static void Throw() => throw new InvalidOperationException(
            "The router's retained messages are not loaded: a router with a store retains only after "
            + "LoadRetainedAsync has succeeded.");
    }

    /// <summary>
    /// Marks the topic of a message that was put into the memory, and asks for the writer when it is to run. The
    /// caller holds <see cref="Gate"/>. After the stop it does nothing.
    /// </summary>
    /// <param name="replaced">
    /// The message the new one replaced, or <see langword="null"/>.
    /// </param>
    /// <param name="message">
    /// The message now in the memory.
    /// </param>
    public void OnStored(RetainedMessage? replaced, RetainedMessage message)
    {
        if (_phase is not (Loaded or Stopping))
        {
            return;
        }

        Unsaved.MarkStored(replaced, message);
        AskForWriterLocked();
    }

    /// <summary>
    /// Marks the topic of a message that was taken out of the memory, and asks for the writer when it is to run.
    /// The caller holds <see cref="Gate"/>. After the stop it does nothing.
    /// </summary>
    /// <param name="message">
    /// The message that was taken out.
    /// </param>
    public void OnTakenOut(RetainedMessage message)
    {
        if (_phase is not (Loaded or Stopping))
        {
            return;
        }

        Unsaved.MarkTakenOut(message);
        AskForWriterLocked();
    }

    /// <summary>
    /// Asks for the writer when a topic waits for a round, none runs and the rounds do not wait for a retry; while
    /// they do, sees that the timer fires when their wait is over. The caller holds <see cref="Gate"/>, and calls
    /// <see cref="StartWriterIfAsked"/> once it has let the gate go.
    /// </summary>
    public void AskForWriterLocked()
    {
        if (_running || !Unsaved.HasWaiting)
        {
            return;
        }

        long now = 0;
        if (_roundDueAt == 0 || Now(ref now) >= _roundDueAt)
        {
            _running = true;
            Volatile.Write(ref _asked, 1);
            return;
        }

        if (_timerDueAt == 0 || _timerDueAt > _roundDueAt)
        {
            SetTimerLocked(_roundDueAt, now);
        }
    }

    /// <summary>
    /// Queues the writer on the thread pool when one was asked for and nobody queued it yet. Called with no lock
    /// held, on every way out of a call that may have marked a topic; costs one volatile read when nothing was
    /// asked.
    /// </summary>
    public void StartWriterIfAsked()
    {
        if (Volatile.Read(ref _asked) != 0 && Interlocked.Exchange(ref _asked, 0) != 0)
        {
            ThreadPool.UnsafeQueueUserWorkItem(this, preferLocal: false);
        }
    }

    /// <summary>
    /// Runs the writer that was asked for, on the thread pool.
    /// </summary>
    void IThreadPoolWorkItem.Execute() => _ = WriteAsync();

    /// <summary>
    /// Saves what is left and ends the saving for good (the design of the store, 5.2). Every retry that waits is made
    /// at once, once; canceling the token cancels the token of the save in progress, waits for it to end, and makes
    /// no other. No part of it runs the store's code, or a callback of it, under <see cref="Gate"/>.
    /// </summary>
    /// <param name="cancellationToken">
    /// Ends the stop without what is left being saved.
    /// </param>
    /// <returns>
    /// The stop's task: the number of topics left unsaved. A second call returns the first one's task; before a load
    /// the stop has nothing to save and returns 0 at once.
    /// </returns>
    /// <exception cref="InvalidOperationException">
    /// A load runs; nothing changes.
    /// </exception>
    public Task<int> StopAsync(CancellationToken cancellationToken)
    {
        TaskCompletionSource<int> completion;
        lock (Gate)
        {
            switch (_phase)
            {
                case NotLoaded:
                    Phase = Stopped;
                    _stopTask = s_nothingLeft;
                    return _stopTask;
                case Loading:
                    throw new InvalidOperationException(
                        "The router's retained messages are being loaded: stop them once the load has ended.");
                case Stopping or Stopped:
                    // Set under the gate with the phase that left NotLoaded and Loaded for one of these two.
                    return _stopTask!;
            }

            Phase = Stopping;
            completion = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
            _stopCompletion = completion;
            _stopTask = completion.Task;
            _stopToken = cancellationToken;

            // Every wait is over now, once, each topic held back's included: a failure after this waits as before. A
            // call already running when the stop begins uses up none of these.
            _roundDueAt = 0;
            _tryDueAt = 0;
            _stopTries = Unsaved.OweEachHeldBackATry();
            _roundOwedByTheStop = true;
            if (!_running && (Unsaved.HasWaiting || Unsaved.HasHeldBack))
            {
                _running = true;
                Volatile.Write(ref _asked, 1);
            }
        }

        // A token that is canceled already runs the callback right here, with no lock held.
        CancellationTokenRegistration registration = cancellationToken.UnsafeRegister(s_onStopCanceled, this);
        bool stopped;
        lock (Gate)
        {
            stopped = _phase == Stopped;
            if (!stopped)
            {
                _stopRegistration = registration;
            }
        }

        if (stopped)
        {
            registration.Unregister();
        }

        StartWriterIfAsked();
        TryCompleteStop();
        return completion.Task;
    }

    /// <summary>
    /// Gives the router's clock's timestamp, read once for the caller.
    /// </summary>
    /// <param name="now">
    /// The timestamp read so far by the caller, or 0 when none was.
    /// </param>
    /// <returns>
    /// The timestamp.
    /// </returns>
    private long Now(ref long now)
    {
        if (now == 0)
        {
            now = Time.GetTimestamp();
        }

        return now;
    }

    /// <summary>
    /// Gives the timestamp at which a wait that starts now is over.
    /// </summary>
    /// <param name="wait">
    /// The wait, at most 30 seconds.
    /// </param>
    /// <param name="now">
    /// The timestamp read so far by the caller, or 0 when none was.
    /// </param>
    /// <returns>
    /// The timestamp; never 0.
    /// </returns>
    private long DueAfter(TimeSpan wait, ref long now) =>
        Math.Max(1, Now(ref now) + (long)(wait.TotalSeconds * Time.TimestampFrequency));

    /// <summary>
    /// Starts the writer for the timer, when none runs.
    /// </summary>
    private void OnTimer()
    {
        lock (Gate)
        {
            _timerDueAt = 0;
            if (_running)
            {
                return;
            }

            _running = true;
        }

        _ = WriteAsync();
    }

    /// <summary>
    /// Runs every try and round that is due, until none is, and ends. It never waits for a timer, and nothing in it
    /// throws: what the store throws is a failed save.
    /// </summary>
    /// <returns>
    /// A task that completes when the writer has ended.
    /// </returns>
    private async Task WriteAsync()
    {
        while (true)
        {
            bool isTry;
            CancellationToken stop;
            lock (Gate)
            {
                stop = _stopToken;
                if (stop.IsCancellationRequested || _phase == Stopped || !TakeLocked(out isTry))
                {
                    EndLocked();
                    break;
                }
            }

            if (_changes.Count == 0)
            {
                // Every topic looked at was a message that expired and that the storage never had.
                continue;
            }

            bool succeeded = false;
            try
            {
                // Looked at again with no lock held: a stop canceled since the round was taken makes no call.
                if (!stop.IsCancellationRequested)
                {
                    await Store.SaveAsync(_changes, _saves.Token).ConfigureAwait(false);
                    succeeded = true;
                }
            }
#pragma warning disable CA1031 // The store is the host's code: whatever it throws, a null task included, is a failed save.
            catch (Exception)
#pragma warning restore CA1031
            {
                succeeded = false;
            }

            _changes.Clear();
            lock (Gate)
            {
                CompleteLocked(isTry, succeeded);
            }
        }

        TryCompleteStop();
    }

    /// <summary>
    /// Hands the cancellation of the stop's token on to the token of the save in progress, and completes the stop
    /// when no save runs. What the store's callbacks throw is theirs: it reaches neither the router nor the caller.
    /// </summary>
    private void OnStopCanceled()
    {
        try
        {
            _saves.Cancel();
        }
        catch (AggregateException)
        {
            // What the store's callbacks threw: the host's code, not the stop's. The stop waits for the save's end.
        }

        TryCompleteStop();
    }

    /// <summary>
    /// Completes the stop when it can be: no writer runs, and nothing is left unsaved or the stop's token was
    /// canceled. Whoever first finds that true completes it: the stop's call, its token's callback, or the writer at
    /// its end. The table is let go, and the timer, so the router calls the store no more.
    /// </summary>
    private void TryCompleteStop()
    {
        TaskCompletionSource<int>? completion;
        CancellationTokenRegistration registration;
        int left;
        lock (Gate)
        {
            if (_phase != Stopping || _running
                || (Unsaved.Count != 0 && !_stopToken.IsCancellationRequested))
            {
                return;
            }

            left = Unsaved.Count;
            Unsaved.Release();
            Volatile.Write(ref _leftAtStop, left);
            Phase = Stopped;
            _timer?.Dispose();
            _timer = null;
            _timerDueAt = 0;
            completion = _stopCompletion;
            registration = _stopRegistration;
            _stopRegistration = default;
        }

        registration.Unregister();
        completion?.TrySetResult(left);
    }

    /// <summary>
    /// Takes what is due: a try of a topic held back when one can be taken and its time has come, or else a round
    /// when a topic waits and the rounds' time has come; and takes the messages found expired out of the memory. A
    /// message held back while 256 removals are outstanding waits for the rounds that save them, not for a time. The
    /// caller holds <see cref="Gate"/>.
    /// </summary>
    /// <param name="isTry">
    /// Whether what was taken is a try of a topic held back.
    /// </param>
    /// <returns>
    /// <see langword="false"/> when nothing was due; the changes may be empty otherwise, when every topic looked at
    /// was a message the storage never had and that has expired.
    /// </returns>
    private bool TakeLocked(out bool isTry)
    {
        long now = 0;
        isTry = false;
        if (Unsaved.CanTakeHeldBack && (_tryDueAt == 0 || Now(ref now) >= _tryDueAt))
        {
            if (Unsaved.TakeHeldBack(_changes, Time, _expired))
            {
                _stopTries--;
            }

            isTry = _changes.Count != 0;
        }

        if (!isTry)
        {
            if (Unsaved.HasWaiting && (_roundDueAt == 0 || Now(ref now) >= _roundDueAt))
            {
                Unsaved.TakeRound(_changes, Time, _expired);
                _roundTakenInStop = _phase == Stopping;
            }
            else if (_expired.Count == 0)
            {
                return false;
            }
        }

        foreach (RetainedMessage message in _expired)
        {
            _router.TakeOutExpiredLocked(message);
        }

        _expired.Clear();
        return true;
    }

    /// <summary>
    /// Completes the round or the try in progress, and sets the waits: a round that succeeded makes the next at
    /// once, and one that failed waits 1 second, then twice the last, up to 30; a try that succeeded makes the next
    /// at once with a wait of 1 second after it, and one that failed waits twice the last, up to 30. A round of one
    /// that holds its topic back after a call that succeeded is that topic's first failure, and sets nothing for the
    /// rounds; after a call that failed it waits as any round that failed. While the stop still owes topics held back
    /// their try at once, a try that failed makes the next at once; while it still owes the rounds their retry at
    /// once, a round that failed and was taken before the stop began makes the next at once. The caller holds
    /// <see cref="Gate"/>.
    /// </summary>
    /// <param name="isTry">
    /// Whether it was a try of a topic held back.
    /// </param>
    /// <param name="succeeded">
    /// Whether the store's call succeeded.
    /// </param>
    private void CompleteLocked(bool isTry, bool succeeded)
    {
        bool heldBefore = Unsaved.HasHeldBack;
        bool newlyHeld = Unsaved.CompleteRound(succeeded);
        bool afterAFailure = _lastCallFailed;
        _lastCallFailed = !succeeded;
        long now = 0;
        if (isTry)
        {
            bool owedByTheStop = _stopTries > 0;
            if (succeeded)
            {
                _tryWait = s_firstWait;
                _tryDueAt = 0;
            }
            else
            {
                _tryWait = Twice(_tryWait);
                _tryDueAt = owedByTheStop ? 0 : DueAfter(_tryWait, ref now);
            }
        }
        else if (succeeded)
        {
            _roundOwedByTheStop &= !_roundTakenInStop;
            _roundTakenInStop = false;
            _roundWait = TimeSpan.Zero;
            _roundDueAt = 0;
        }
        else
        {
            _roundOwedByTheStop &= !_roundTakenInStop;
            _roundTakenInStop = false;
            if (!newlyHeld || afterAFailure)
            {
                _roundWait = _roundWait == TimeSpan.Zero ? s_firstWait : Twice(_roundWait);
                _roundDueAt = _roundOwedByTheStop ? 0 : DueAfter(_roundWait, ref now);
            }
        }

        if (newlyHeld && !heldBefore)
        {
            _tryWait = s_firstWait;
            _tryDueAt = DueAfter(s_firstWait, ref now);
        }

        static TimeSpan Twice(TimeSpan wait) => wait >= s_longestWait / 2 ? s_longestWait : wait * 2;
    }

    /// <summary>
    /// Ends the writer: no writer runs from now on, and the timer is set to the earliest moment that has work, or
    /// stopped when none has. The caller holds <see cref="Gate"/>.
    /// </summary>
    private void EndLocked()
    {
        _running = false;
        if (_phase == Stopped)
        {
            return;
        }

        long earliest = long.MaxValue;
        if (Unsaved.CanTakeHeldBack && _tryDueAt != 0)
        {
            earliest = _tryDueAt;
        }

        if (Unsaved.HasWaiting && _roundDueAt != 0)
        {
            earliest = Math.Min(earliest, _roundDueAt);
        }

        if (earliest != long.MaxValue)
        {
            long now = 0;
            SetTimerLocked(earliest, Now(ref now));
            return;
        }

        if (_timerDueAt != 0)
        {
            // A due time is set only by SetTimerLocked, which makes the timer first.
            _timer!.Change(Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
            _timerDueAt = 0;
        }
    }

    /// <summary>
    /// Sets the timer to fire at a timestamp, made at its first use. The caller holds <see cref="Gate"/>; the timer
    /// never fires on the caller's thread, since its wait is more than zero.
    /// </summary>
    /// <param name="dueAt">
    /// The timestamp.
    /// </param>
    /// <param name="now">
    /// The timestamp of now.
    /// </param>
    private void SetTimerLocked(long dueAt, long now)
    {
        _timer ??= Time.CreateTimer(s_onTimer, this, Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
        TimeSpan wait = Time.GetElapsedTime(now, dueAt);
        _timer.Change(wait > TimeSpan.Zero ? wait : TimeSpan.FromTicks(1), Timeout.InfiniteTimeSpan);
        _timerDueAt = dueAt;
    }
}
