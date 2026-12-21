using System.Diagnostics;
using System.Runtime.CompilerServices;
using MqttWire.Server;

namespace MqttWire.Tests.Server;

/// <summary>
/// The store for retained messages of the tests: it keeps its records in memory, notes every call, and can fail,
/// apply a batch in part, refuse a topic, hold a save, pause or fail a load, and note what the router must never do
/// to a store.
/// </summary>
internal sealed class RecordingStore : IMqttRetainedMessageStore
{
    /// <summary>
    /// Guards every field below.
    /// </summary>
    private readonly Lock _lock = new();

    /// <summary>
    /// The records, by the topic's bytes as hex.
    /// </summary>
    private readonly Dictionary<string, MqttRetainedRecord> _records = new(StringComparer.Ordinal);

    /// <summary>
    /// The topics of each batch, in their order, with "=" and the payload's first byte, or "-" for a removal.
    /// </summary>
    private readonly List<string[]> _batches = [];

    /// <summary>
    /// The violations of the router's promises.
    /// </summary>
    private readonly List<string> _violations = [];

    /// <summary>
    /// The topics an atomic store refuses, by their bytes as hex.
    /// </summary>
    private readonly HashSet<string> _refused = new(StringComparer.Ordinal);

    /// <summary>
    /// The numbers of the saves that are to fail.
    /// </summary>
    private readonly HashSet<int> _failCalls = [];

    /// <summary>
    /// The moment of the clock at which each save began, in their order.
    /// </summary>
    private readonly List<DateTimeOffset> _saveTimes = [];

    /// <summary>
    /// What completes when a numbered save has started.
    /// </summary>
    private readonly Dictionary<int, TaskCompletionSource> _started = [];

    /// <summary>
    /// The saves that are to fail.
    /// </summary>
    private int _failNext;

    /// <summary>
    /// The saves that are to throw before they return a task.
    /// </summary>
    private int _throwBeforeReturnNext;

    /// <summary>
    /// The saves that are to return <see langword="null"/>.
    /// </summary>
    private int _returnNullNext;

    /// <summary>
    /// The number of changes the next save applies before it fails; -1 for none.
    /// </summary>
    private int _applyThenFail = -1;

    /// <summary>
    /// The gate every save waits at while it is set.
    /// </summary>
    private TaskCompletionSource? _hold;

    /// <summary>
    /// The number of saves begun.
    /// </summary>
    private int _saveCalls;

    /// <summary>
    /// The number of saves in progress.
    /// </summary>
    private int _active;

    /// <summary>
    /// The most records the store has held.
    /// </summary>
    private int _peakRecords;

    /// <summary>
    /// Gets or sets the router the store serves, to check that it is never called under the router's lock.
    /// </summary>
    public MqttTopicRouter? Router { get; set; }

    /// <summary>
    /// Gets or sets the clock whose moment the store notes as each save begins, when set.
    /// </summary>
    public TimeProvider? Clock { get; set; }

    /// <summary>
    /// Gets or sets the thread that calls <c>Retain</c> in the test, on which the store is never called; 0 for none.
    /// </summary>
    public int RetainingThread { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether a batch with a refused topic fails whole, writing nothing.
    /// </summary>
    public bool Atomic { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether the store notes each batch; off for the measurements.
    /// </summary>
    public bool KeepHistory { get; set; } = true;

    /// <summary>
    /// Gets or sets what the store registers with the token of each save.
    /// </summary>
    public Action? OnTokenCanceled { get; set; }

    /// <summary>
    /// Gets or sets what a load waits for after its first record, when set.
    /// </summary>
    public TaskCompletionSource? LoadPause { get; set; }

    /// <summary>
    /// Gets or sets what a load throws after its first record, when set.
    /// </summary>
    public Exception? LoadFault { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether the enumerator of a load throws when it is disposed.
    /// </summary>
    public bool ThrowOnDispose { get; set; }

    /// <summary>
    /// Gets or sets the records a load gives instead of those the store holds, when set.
    /// </summary>
    public IReadOnlyList<MqttRetainedRecord>? LoadOverride { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether a load hands each payload over in one buffer of its own, which it
    /// overwrites as soon as the router asks for the next record.
    /// </summary>
    public bool LoadReusesBuffer { get; set; }

    /// <summary>
    /// Gets the number of saves begun, those that threw before they returned included.
    /// </summary>
    public int SaveCalls => Volatile.Read(ref _saveCalls);

    /// <summary>
    /// Gets the most records the store has held after a save.
    /// </summary>
    public int PeakRecords
    {
        get
        {
            lock (_lock)
            {
                return _peakRecords;
            }
        }
    }

    /// <summary>
    /// Gets a copy of the moments of <see cref="Clock"/> at which each save began.
    /// </summary>
    public List<DateTimeOffset> SaveTimes
    {
        get
        {
            lock (_lock)
            {
                return [.. _saveTimes];
            }
        }
    }

    /// <summary>
    /// Gets a copy of the records, by the topic's bytes as hex.
    /// </summary>
    public Dictionary<string, MqttRetainedRecord> Records
    {
        get
        {
            lock (_lock)
            {
                return new Dictionary<string, MqttRetainedRecord>(_records, StringComparer.Ordinal);
            }
        }
    }

    /// <summary>
    /// Gets a copy of the batches, each as its changes described.
    /// </summary>
    public List<string[]> Batches
    {
        get
        {
            lock (_lock)
            {
                return [.. _batches];
            }
        }
    }

    /// <summary>
    /// Gets a copy of the violations.
    /// </summary>
    public List<string> Violations
    {
        get
        {
            lock (_lock)
            {
                return [.. _violations];
            }
        }
    }

    /// <summary>
    /// Gets the key of a topic in <see cref="Records"/>.
    /// </summary>
    /// <param name="topic">
    /// The topic.
    /// </param>
    /// <returns>
    /// Its bytes as hex.
    /// </returns>
    public static string Key(string topic) => Convert.ToHexString(System.Text.Encoding.UTF8.GetBytes(topic));

    /// <summary>
    /// Puts a record into the store, as if an earlier router had saved it.
    /// </summary>
    /// <param name="record">
    /// The record.
    /// </param>
    public void Put(MqttRetainedRecord record)
    {
        lock (_lock)
        {
            _records[Convert.ToHexString(record.Topic.Utf8)] = record;
        }
    }

    /// <summary>
    /// Makes the next saves fail.
    /// </summary>
    /// <param name="times">
    /// How many.
    /// </param>
    public void FailNext(int times)
    {
        lock (_lock)
        {
            _failNext = times;
        }
    }

    /// <summary>
    /// Makes a numbered save fail.
    /// </summary>
    /// <param name="call">
    /// The number of the save, from 1.
    /// </param>
    public void FailCall(int call)
    {
        lock (_lock)
        {
            _failCalls.Add(call);
        }
    }

    /// <summary>
    /// Waits until the router's writer has ended: nothing runs, and what is left waits for its timer, or for
    /// nothing.
    /// </summary>
    /// <param name="what">
    /// What the test waits for, for the message of a timeout.
    /// </param>
    /// <returns>
    /// A task that completes when the writer has ended.
    /// </returns>
    /// <exception cref="TimeoutException">
    /// The writer still ran after the suite's limit.
    /// </exception>
    public async Task WhenIdleAsync(string what)
    {
        MqttTopicRouter router = Router ?? throw new InvalidOperationException("The store serves no router.");
        long started = Stopwatch.GetTimestamp();
        while (router.IsRetainedWriterRunning)
        {
            if (Stopwatch.GetElapsedTime(started) > BoundedWaits.Limit)
            {
                throw new TimeoutException($"The writer did not end within {BoundedWaits.Limit}: {what}.");
            }

            await Task.Delay(1);
        }
    }

    /// <summary>
    /// Makes the next saves throw before they return a task.
    /// </summary>
    /// <param name="times">
    /// How many.
    /// </param>
    public void ThrowBeforeReturnNext(int times) => Volatile.Write(ref _throwBeforeReturnNext, times);

    /// <summary>
    /// Makes the next saves return <see langword="null"/> instead of a task.
    /// </summary>
    /// <param name="times">
    /// How many.
    /// </param>
    public void ReturnNullNext(int times) => Volatile.Write(ref _returnNullNext, times);

    /// <summary>
    /// Makes the next save apply its first changes and then fail.
    /// </summary>
    /// <param name="records">
    /// The number of changes it applies.
    /// </param>
    public void ApplyThenFail(int records)
    {
        lock (_lock)
        {
            _applyThenFail = records;
        }
    }

    /// <summary>
    /// Makes an atomic store refuse every batch with the topic in it.
    /// </summary>
    /// <param name="topic">
    /// The topic.
    /// </param>
    public void Refuse(string topic)
    {
        lock (_lock)
        {
            _refused.Add(Key(topic));
        }
    }

    /// <summary>
    /// Makes the store take every topic again.
    /// </summary>
    public void RefuseNone()
    {
        lock (_lock)
        {
            _refused.Clear();
        }
    }

    /// <summary>
    /// Makes every save wait until the returned value is disposed.
    /// </summary>
    /// <returns>
    /// What lets the saves go.
    /// </returns>
    public IDisposable Hold()
    {
        TaskCompletionSource hold = new(TaskCreationOptions.RunContinuationsAsynchronously);
        lock (_lock)
        {
            _hold = hold;
        }

        return new Release(this, hold);
    }

    /// <summary>
    /// Gets a task that completes when a save has begun.
    /// </summary>
    /// <param name="call">
    /// The number of the save, from 1.
    /// </param>
    /// <returns>
    /// The task.
    /// </returns>
    public Task SaveStarted(int call)
    {
        lock (_lock)
        {
            return StartedLocked(call).Task;
        }
    }

    /// <summary>
    /// Gives the records, or those of <see cref="LoadOverride"/>, pausing or failing after the first as the test
    /// set.
    /// </summary>
    /// <param name="cancellationToken">
    /// The load's token.
    /// </param>
    /// <returns>
    /// The records.
    /// </returns>
    public async IAsyncEnumerable<MqttRetainedRecord> LoadAsync(
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        IReadOnlyList<MqttRetainedRecord> records;
        lock (_lock)
        {
            records = LoadOverride ?? [.. _records.Values];
        }

        try
        {
            byte[] buffer = new byte[64];
            for (int i = 0; i < records.Count; i++)
            {
                if (i == 1 && LoadPause is { } pause)
                {
                    await pause.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
                }

                if (i == 1 && LoadFault is { } fault)
                {
                    throw fault;
                }

                MqttRetainedRecord record = records[i];
                if (LoadReusesBuffer && !record.Topic.IsDefault)
                {
                    if (buffer.Length < record.Payload.Length)
                    {
                        buffer = new byte[record.Payload.Length];
                    }

                    record.Payload.CopyTo(buffer);
                    record = new MqttRetainedRecord(record.Topic, buffer.AsMemory(0, record.Payload.Length), record.QoS,
                        record.ExpiresAt, record.Properties);
                }

                yield return record;
                Array.Fill(buffer, (byte)0xEE);
            }
        }
        finally
        {
            if (ThrowOnDispose)
            {
                throw new InvalidOperationException("The store failed to end its load.");
            }
        }
    }

    /// <summary>
    /// Saves a batch, as the test set it to: it may throw before it returns, return <see langword="null"/>, wait
    /// for a hold, fail, apply a part, or refuse a topic.
    /// </summary>
    /// <param name="changes">
    /// The changes.
    /// </param>
    /// <param name="cancellationToken">
    /// The token of the save.
    /// </param>
    /// <returns>
    /// The save.
    /// </returns>
    /// <exception cref="InvalidOperationException">
    /// The test made the save throw before it returned.
    /// </exception>
    public Task SaveAsync(IReadOnlyList<MqttRetainedChange> changes, CancellationToken cancellationToken)
    {
        int call = Interlocked.Increment(ref _saveCalls);
        lock (_lock)
        {
            if (Router is { IsRetainGateHeld: true })
            {
                _violations.Add($"save {call} under the router's lock");
            }

            if (RetainingThread != 0 && Environment.CurrentManagedThreadId == RetainingThread)
            {
                _violations.Add($"save {call} on the thread that retains");
            }

            if (changes.Count == 0)
            {
                _violations.Add($"save {call} with no change");
            }

            if (Clock is { } clock)
            {
                _saveTimes.Add(clock.GetUtcNow());
            }

            StartedLocked(call).TrySetResult();
        }

        if (Interlocked.Decrement(ref _throwBeforeReturnNext) >= 0)
        {
            throw new InvalidOperationException("The store failed before it returned.");
        }

        if (Interlocked.Decrement(ref _returnNullNext) >= 0)
        {
            return null!;
        }

        return SaveCoreAsync(call, changes, cancellationToken);
    }

    /// <summary>
    /// Describes a change: its topic, and "=" with the payload's first byte or "-" for a removal.
    /// </summary>
    /// <param name="change">
    /// The change.
    /// </param>
    /// <returns>
    /// The description.
    /// </returns>
    public static string Describe(MqttRetainedChange change) =>
        System.Text.Encoding.UTF8.GetString(change.Topic.Utf8)
        + (change.Record is { } record
            ? "=" + record.Payload.Span[0].ToString(System.Globalization.CultureInfo.InvariantCulture)
            : "-");

    /// <summary>
    /// The part of a save after it returned its task.
    /// </summary>
    /// <param name="call">
    /// The number of the save.
    /// </param>
    /// <param name="changes">
    /// The changes.
    /// </param>
    /// <param name="cancellationToken">
    /// The token of the save.
    /// </param>
    /// <returns>
    /// The save.
    /// </returns>
    private async Task SaveCoreAsync(int call, IReadOnlyList<MqttRetainedChange> changes,
        CancellationToken cancellationToken)
    {
        if (Interlocked.Increment(ref _active) > 1)
        {
            lock (_lock)
            {
                _violations.Add($"save {call} while another runs");
            }
        }

        CancellationTokenRegistration registration = OnTokenCanceled is { } onCanceled
            ? cancellationToken.Register(() =>
            {
                if (Router is { IsRetainGateHeld: true })
                {
                    lock (_lock)
                    {
                        _violations.Add($"callback of save {call} under the router's lock");
                    }
                }

                onCanceled();
            })
            : default;
        try
        {
            Task? hold;
            lock (_lock)
            {
                hold = _hold?.Task;
            }

            if (hold is not null)
            {
                await hold.ConfigureAwait(false);
            }

            cancellationToken.ThrowIfCancellationRequested();
            Apply(call, changes);
        }
        finally
        {
            await registration.DisposeAsync().ConfigureAwait(false);
            Interlocked.Decrement(ref _active);
        }
    }

    /// <summary>
    /// Applies a batch as the test set the store to: in whole, in part, or not at all.
    /// </summary>
    /// <param name="call">
    /// The number of the save.
    /// </param>
    /// <param name="changes">
    /// The changes.
    /// </param>
    /// <exception cref="InvalidOperationException">
    /// The save is to fail.
    /// </exception>
    private void Apply(int call, IReadOnlyList<MqttRetainedChange> changes)
    {
        lock (_lock)
        {
            if (KeepHistory)
            {
                string[] batch = new string[changes.Count];
                for (int i = 0; i < changes.Count; i++)
                {
                    batch[i] = Describe(changes[i]);
                }

                _batches.Add(batch);
            }

            if (_failCalls.Remove(call))
            {
                throw new InvalidOperationException("The store failed this call.");
            }

            if (_failNext > 0)
            {
                _failNext--;
                throw new InvalidOperationException("The store is down.");
            }

            if (Atomic)
            {
                for (int i = 0; i < changes.Count; i++)
                {
                    if (_refused.Contains(Convert.ToHexString(changes[i].Topic.Utf8)))
                    {
                        throw new InvalidOperationException("The store refused a record of the batch.");
                    }
                }
            }

            int applied = _applyThenFail >= 0 ? Math.Min(_applyThenFail, changes.Count) : changes.Count;
            for (int i = 0; i < applied; i++)
            {
                string key = Convert.ToHexString(changes[i].Topic.Utf8);
                if (changes[i].Record is { } record)
                {
                    _records[key] = record;
                }
                else
                {
                    _records.Remove(key);
                }
            }

            _peakRecords = Math.Max(_peakRecords, _records.Count);
            if (_applyThenFail >= 0)
            {
                _applyThenFail = -1;
                throw new InvalidOperationException("The store failed part of the way.");
            }
        }
    }

    /// <summary>
    /// Gets what completes when a numbered save has begun, made when it is first asked for.
    /// </summary>
    /// <param name="call">
    /// The number of the save.
    /// </param>
    /// <returns>
    /// The completion source.
    /// </returns>
    private TaskCompletionSource StartedLocked(int call)
    {
        if (!_started.TryGetValue(call, out TaskCompletionSource? started))
        {
            started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _started.Add(call, started);
        }

        return started;
    }

    /// <summary>
    /// Lets the saves that wait for a hold go.
    /// </summary>
    /// <param name="store">
    /// The store.
    /// </param>
    /// <param name="hold">
    /// The hold this lets go.
    /// </param>
    private sealed class Release(RecordingStore store, TaskCompletionSource hold) : IDisposable
    {
        /// <summary>
        /// Lets the saves go, and clears the hold when it is still this one.
        /// </summary>
        public void Dispose()
        {
            lock (store._lock)
            {
                if (ReferenceEquals(store._hold, hold))
                {
                    store._hold = null;
                }
            }

            hold.TrySetResult();
        }
    }
}
