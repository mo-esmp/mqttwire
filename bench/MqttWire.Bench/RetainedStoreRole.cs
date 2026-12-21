using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using MqttWire.Server;
using MqttWire.Server.Internal;

namespace MqttWire.Bench;

/// <summary>
/// The workloads of the retained message store's measurement (the design of the store, section 9), each in this one
/// process: <c>slow</c>, <c>outage</c>, <c>recovery</c> and <c>refused</c>. Each run prints one line of numbers.
/// The stores keep no history, so that what they hold is not measured as the router's.
/// </summary>
internal static class RetainedStoreRole
{
    /// <summary>
    /// The number of threads that retain.
    /// </summary>
    private const int Producers = 4;

    /// <summary>
    /// How many steps behind its retain a producer of the outage clears a topic: 4 × 2,000 messages stay in memory,
    /// below the router's limit of 10,000.
    /// </summary>
    private const int Lag = 2_000;

    /// <summary>
    /// The steps of a producer of the outage between two notes of the time.
    /// </summary>
    private const int StepsPerNote = 1_024;

    /// <summary>
    /// The notes of the time each producer of the outage keeps.
    /// </summary>
    private const int Notes = 1 << 20;

    /// <summary>
    /// The bytes of a topic of the outage, <c>o/t/ssssssssss</c>.
    /// </summary>
    private const int OutageTopicBytes = 14;

    /// <summary>
    /// How often the samplers read the router.
    /// </summary>
    private static readonly TimeSpan s_sample = TimeSpan.FromMilliseconds(100);

    /// <summary>
    /// The longest the recovery waits for its backlog, and then for an empty table.
    /// </summary>
    private static readonly TimeSpan s_recoveryLimit = TimeSpan.FromSeconds(120);

    /// <summary>
    /// Runs a workload.
    /// </summary>
    /// <param name="workload">
    /// <c>slow</c>, <c>outage</c>, <c>recovery</c> or <c>refused</c>.
    /// </param>
    /// <returns>
    /// 0 when it ran; 1 when the workload is not one of them.
    /// </returns>
    public static async Task<int> RunAsync(string? workload)
    {
        switch (workload)
        {
            case "slow":
                await RunSlowAsync(delay: null).ConfigureAwait(false);
                await RunSlowAsync(TimeSpan.Zero).ConfigureAwait(false);
                await RunSlowAsync(TimeSpan.FromMilliseconds(100)).ConfigureAwait(false);
                return 0;
            case "outage":
                await RunOutageAsync(recover: false).ConfigureAwait(false);
                return 0;
            case "recovery":
                await RunOutageAsync(recover: true).ConfigureAwait(false);
                return 0;
            case "refused":
                await RunRefusedAsync(refuseOne: false).ConfigureAwait(false);
                await RunRefusedAsync(refuseOne: true).ConfigureAwait(false);
                return 0;
            default:
                await Console.Error.WriteLineAsync(
                    "Usage: MqttWire.Bench retained-store --workload slow|outage|recovery|refused").ConfigureAwait(false);
                return 1;
        }
    }

    /// <summary>
    /// Four threads change the messages of topics of their own for 10 seconds, after one of warm-up, while each
    /// save takes <paramref name="delay"/>; prints the mean and the 99th percentile of <c>Retain</c>.
    /// </summary>
    /// <param name="delay">
    /// How long each save takes: zero for a store that completes at once, and <see langword="null"/> for a router
    /// without a store.
    /// </param>
    /// <returns>
    /// A task that completes when the line is printed.
    /// </returns>
    private static async Task RunSlowAsync(TimeSpan? delay)
    {
        BenchStore store = new() { Delay = delay ?? TimeSpan.Zero };
        MqttTopicRouter router = delay is null ? new MqttTopicRouter() : await LoadedAsync(store).ConfigureAwait(false);
        MqttTopic[][] topics = MakeTopics('s', 1_000);
        byte[][] payloads = [new byte[64], [.. Enumerable.Repeat((byte)1, 64)]];
        LatencyRecorder[] recorders = new LatencyRecorder[Producers];
        int[] next = new int[Producers];
        for (int t = 0; t < Producers; t++)
        {
            recorders[t] = new LatencyRecorder();
        }

        int measuring = 0;
        using (ProducerThreads producers = new(t =>
        {
            int i = next[t]++;
            MqttTopic[] own = topics[t];
            long started = Stopwatch.GetTimestamp();
            router.Retain(own[i % own.Length], payloads[(i / own.Length) & 1], MqttQoS.AtMostOnce);
            long ended = Stopwatch.GetTimestamp();
            if (Volatile.Read(ref measuring) != 0)
            {
                recorders[t].Add(ended - started);
            }
        }))
        {
            Thread.Sleep(TimeSpan.FromSeconds(1));
            Volatile.Write(ref measuring, 1);
            Thread.Sleep(TimeSpan.FromSeconds(10));
            producers.Stop();
        }

        int left = await StopAsync(router).ConfigureAwait(false);
        LatencyRecorder all = LatencyRecorder.Merge(recorders);
        string label = delay switch
        {
            null => "none",
            { Ticks: 0 } => "instant",
            { } wait => string.Create(CultureInfo.InvariantCulture, $"{wait.TotalMilliseconds:F0}ms"),
        };
        Print($"slow store={label} retains={all.Count} mean_ns={all.MeanNanoseconds:F1} p99_ns={all.PercentileNanoseconds(0.99):F0} p999_ns={all.PercentileNanoseconds(0.999):F0} saves={store.Calls} topics_saved={store.SavedTopics} left={left}");
    }

    /// <summary>
    /// Four threads retain distinct topics, each cleared 2,000 steps later, for 60 seconds while every save fails;
    /// prints the peaks of the managed memory, of the unsaved topics and of their bytes, the calls made, and what
    /// the process allocated less what the producers and the sampler did. With <paramref name="recover"/> the store
    /// then comes back while the producers go on.
    /// </summary>
    /// <param name="recover">
    /// Whether the recovery follows.
    /// </param>
    /// <returns>
    /// A task that completes when the lines are printed.
    /// </returns>
    private static async Task RunOutageAsync(bool recover)
    {
        BenchStore store = new() { Failing = true };
        MqttTopicRouter router = await LoadedAsync(store).ConfigureAwait(false);
        OutageWork work = new(router);
        long allocatedBefore = GC.GetTotalAllocatedBytes(precise: true);
        long samplerBefore = GC.GetAllocatedBytesForCurrentThread();
        long started = Stopwatch.GetTimestamp();
        long peakMemory = 0;
        int peakUnsaved = 0;
        int callsAtHalf = 0;
        using ProducerThreads producers = new(work.Step);
        while (Stopwatch.GetElapsedTime(started) < TimeSpan.FromSeconds(60))
        {
            Thread.Sleep(s_sample);
            peakMemory = Math.Max(peakMemory, GC.GetTotalMemory(forceFullCollection: false));
            peakUnsaved = Math.Max(peakUnsaved, router.UnsavedRetainedChanges);
            if (callsAtHalf == 0 && Stopwatch.GetElapsedTime(started) >= TimeSpan.FromSeconds(30))
            {
                callsAtHalf = store.Calls;
            }
        }

        long samplerAllocated = GC.GetAllocatedBytesForCurrentThread() - samplerBefore;
        if (!recover)
        {
            long producersAllocated = producers.Stop();
            long allocated = GC.GetTotalAllocatedBytes(precise: true) - allocatedBefore;
            int bound = (2 * new MqttTopicRouterOptions().MaxRetainedMessages) + 512;
            Print($"outage seconds=60 retains={work.Steps} peak_managed_bytes={peakMemory} peak_unsaved={peakUnsaved} bound={bound} peak_topic_bytes={(long)peakUnsaved * OutageTopicBytes} calls={store.Calls} calls_last_30s={store.Calls - callsAtHalf} allocated_beside_producers={allocated - producersAllocated - samplerAllocated}");
            _ = await StopAsync(router, canceled: true).ConfigureAwait(false);
            return;
        }

        await RecoverAsync(router, store, work, producers).ConfigureAwait(false);
    }

    /// <summary>
    /// Takes the backlog the outage left with the producers paused, brings the store back, and measures the time
    /// until each of its topics was saved or changed again while the producers go on, sampling the age of the oldest
    /// change that waits, and for 5 seconds more once it is resolved; then stops the producers and measures the time
    /// until nothing waits.
    /// </summary>
    /// <param name="router">
    /// The router.
    /// </param>
    /// <param name="store">
    /// The store, failing.
    /// </param>
    /// <param name="work">
    /// The producers' work.
    /// </param>
    /// <param name="producers">
    /// The producers, running.
    /// </param>
    /// <returns>
    /// A task that completes when the line is printed.
    /// </returns>
    private static async Task RecoverAsync(MqttTopicRouter router, BenchStore store, OutageWork work,
        ProducerThreads producers)
    {
        RetainedSaver saver = SaverOf(router)!;
        producers.Pause();
        int backlog = work.TakeBacklog(saver);
        int unsavedAtEnd = router.UnsavedRetainedChanges;
        store.OnSaved = work.Saved;
        store.Failing = false;
        long started = Stopwatch.GetTimestamp();
        producers.Resume();

        List<double> ages = [];
        TimeSpan? resolved = null;
        while (resolved is null && Stopwatch.GetElapsedTime(started) < s_recoveryLimit)
        {
            Thread.Sleep(s_sample);
            ages.Add(work.OldestWaitingAge(saver).TotalMilliseconds);
            if (work.BacklogLeft == 0)
            {
                resolved = Stopwatch.GetElapsedTime(started, Math.Max(started, work.ResolvedAt));
            }
        }

        // The age while the producers go on, once the backlog is behind.
        double afterMax = 0;
        long resolvedAt = Stopwatch.GetTimestamp();
        while (resolved is not null && Stopwatch.GetElapsedTime(resolvedAt) < TimeSpan.FromSeconds(5))
        {
            Thread.Sleep(s_sample);
            afterMax = Math.Max(afterMax, work.OldestWaitingAge(saver).TotalMilliseconds);
        }

        producers.Stop();
        long stopped = Stopwatch.GetTimestamp();
        while (router.UnsavedRetainedChanges != 0 && Stopwatch.GetElapsedTime(stopped) < s_recoveryLimit)
        {
            Thread.Sleep(TimeSpan.FromMilliseconds(10));
        }

        TimeSpan drained = Stopwatch.GetElapsedTime(stopped);
        int leftAtDrain = router.UnsavedRetainedChanges;
        ages.Sort();
        double maxAge = ages.Count == 0 ? 0 : ages[^1];
        double medianAge = ages.Count == 0 ? 0 : ages[ages.Count / 2];
        Print($"recovery backlog={backlog} unsaved_at_end={unsavedAtEnd} backlog_resolved_s={(resolved is { } r ? r.TotalSeconds.ToString("F2", CultureInfo.InvariantCulture) : "not-within-120")} oldest_age_max_ms={maxAge:F0} oldest_age_median_ms={medianAge:F0} samples={ages.Count} oldest_age_max_next_5s_ms={afterMax:F0} drained_s={drained.TotalSeconds:F2} left_after_drain={leftAtDrain} calls={store.Calls} topics_saved={store.SavedTopics}");
        _ = await StopAsync(router).ConfigureAwait(false);
    }

    /// <summary>
    /// Four threads change 10,000 topics without pause for 25 seconds, against an atomic store that refuses one of
    /// them, or takes all; prints the topics saved in a second over the run and over its last 10 seconds, and when
    /// the refused topic was held back.
    /// </summary>
    /// <param name="refuseOne">
    /// Whether the store refuses one topic.
    /// </param>
    /// <returns>
    /// A task that completes when the line is printed.
    /// </returns>
    private static async Task RunRefusedAsync(bool refuseOne)
    {
        MqttTopic[][] topics = MakeTopics('r', 2_500);
        BenchStore store = new() { Refused = refuseOne ? topics[0][0].Utf8.ToArray() : null };
        MqttTopicRouter router = await LoadedAsync(store).ConfigureAwait(false);
        byte[][] payloads = [new byte[16], [.. Enumerable.Repeat((byte)1, 16)]];
        int[] next = new int[Producers];
        long started = Stopwatch.GetTimestamp();
        store.Started = started;
        long savedAt15 = 0;
        using (ProducerThreads producers = new(t =>
        {
            int i = next[t]++;
            MqttTopic[] own = topics[t];
            router.Retain(own[i % own.Length], payloads[(i / own.Length) & 1], MqttQoS.AtMostOnce);
        }))
        {
            Thread.Sleep(TimeSpan.FromSeconds(15));
            savedAt15 = store.SavedTopics;
            Thread.Sleep(TimeSpan.FromSeconds(10));
            producers.Stop();
        }

        long saved = store.SavedTopics;
        int left = await StopAsync(router, canceled: true).ConfigureAwait(false);
        string heldBack = store.HeldBackAt is { } at ? at.TotalSeconds.ToString("F2", CultureInfo.InvariantCulture) : "never";
        Print($"refused store={(refuseOne ? "refuses-one" : "takes-all")} seconds=25 topics_saved_per_s={saved / 25} last_10s_per_s={(saved - savedAt15) / 10} refused_alone_at_s={heldBack} calls={store.Calls} failed_calls={store.FailedCalls} left={left}");
    }

    /// <summary>
    /// Makes a router of the default limits with a store, and loads it.
    /// </summary>
    /// <param name="store">
    /// The store.
    /// </param>
    /// <returns>
    /// The loaded router.
    /// </returns>
    private static async Task<MqttTopicRouter> LoadedAsync(BenchStore store)
    {
        MqttTopicRouter router = new(new MqttTopicRouterOptions { RetainedMessageStore = store });
        _ = await router.LoadRetainedAsync().ConfigureAwait(false);
        return router;
    }

    /// <summary>
    /// Stops the saving, within 60 seconds, or at once with <paramref name="canceled"/>.
    /// </summary>
    /// <param name="router">
    /// The router.
    /// </param>
    /// <param name="canceled">
    /// Whether to stop without saving what is left.
    /// </param>
    /// <returns>
    /// The number of topics left unsaved.
    /// </returns>
    private static async Task<int> StopAsync(MqttTopicRouter router, bool canceled = false)
    {
        using CancellationTokenSource limit = new(canceled ? TimeSpan.Zero : TimeSpan.FromSeconds(60));
        return await router.StopRetainedAsync(limit.Token).ConfigureAwait(false);
    }

    /// <summary>
    /// Makes each producer's topics, <c>p/t/iiiiiiiiii</c>.
    /// </summary>
    /// <param name="prefix">
    /// The first character of the topics.
    /// </param>
    /// <param name="perProducer">
    /// The topics of each producer.
    /// </param>
    /// <returns>
    /// The topics, by producer.
    /// </returns>
    private static MqttTopic[][] MakeTopics(char prefix, int perProducer)
    {
        MqttTopic[][] topics = new MqttTopic[Producers][];
        for (int t = 0; t < Producers; t++)
        {
            topics[t] = new MqttTopic[perProducer];
            for (int i = 0; i < perProducer; i++)
            {
                topics[t][i] = MqttTopic.Create(string.Create(CultureInfo.InvariantCulture, $"{prefix}/{t}/{i:D10}"));
            }
        }

        return topics;
    }

    /// <summary>
    /// Prints a line of the run, with the runtime.
    /// </summary>
    /// <param name="line">
    /// The line.
    /// </param>
    private static void Print(FormattableString line) =>
        Console.WriteLine(string.Create(CultureInfo.InvariantCulture,
            $"{line.ToString(CultureInfo.InvariantCulture)} runtime=\"{RuntimeInformation.FrameworkDescription}\""));

    /// <summary>
    /// Reads the router's saver, which the router keeps to itself.
    /// </summary>
    /// <param name="router">
    /// The router.
    /// </param>
    /// <returns>
    /// The field.
    /// </returns>
    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_saver")]
    private static extern ref RetainedSaver? SaverOf(MqttTopicRouter router);

    /// <summary>
    /// Reads the slots of the table of unsaved topics.
    /// </summary>
    /// <param name="table">
    /// The table.
    /// </param>
    /// <returns>
    /// The field.
    /// </returns>
    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_slots")]
    private static extern ref UnsavedTopic[] SlotsOf(UnsavedTopics table);

    /// <summary>
    /// Reads the number of slots of the table that were ever used.
    /// </summary>
    /// <param name="table">
    /// The table.
    /// </param>
    /// <returns>
    /// The field.
    /// </returns>
    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_used")]
    private static extern ref int UsedOf(UnsavedTopics table);

    /// <summary>
    /// The work of the outage's producers: each retains a topic it never used and clears the one it retained
    /// <see cref="Lag"/> steps before, and notes the time every <see cref="StepsPerNote"/> steps. After the outage it
    /// also resolves the topics of the backlog it changes again.
    /// </summary>
    /// <param name="router">
    /// The router.
    /// </param>
    private sealed class OutageWork(MqttTopicRouter router)
    {
        /// <summary>
        /// The payload of every message.
        /// </summary>
        private readonly byte[] _payload = new byte[16];

        /// <summary>
        /// Each producer's next step.
        /// </summary>
        private readonly long[] _next = new long[Producers];

        /// <summary>
        /// Each producer's topics of its last <see cref="Lag"/> steps.
        /// </summary>
        private readonly MqttTopic[][] _recent = [.. Enumerable.Range(0, Producers).Select(_ => new MqttTopic[Lag])];

        /// <summary>
        /// Each producer's notes of the time, one every <see cref="StepsPerNote"/> steps.
        /// </summary>
        private readonly long[][] _notes = [.. Enumerable.Range(0, Producers).Select(_ => new long[Notes])];

        /// <summary>
        /// The topics of the backlog not yet saved or changed again, by producer and step.
        /// </summary>
        private readonly ConcurrentDictionary<long, bool> _backlog = new();

        /// <summary>
        /// The number of topics in <see cref="_backlog"/>.
        /// </summary>
        private int _backlogLeft;

        /// <summary>
        /// The timestamp at which the last topic of the backlog was resolved.
        /// </summary>
        private long _resolvedAt;

        /// <summary>
        /// Gets the steps all the producers made.
        /// </summary>
        public long Steps => _next.Sum();

        /// <summary>
        /// Gets the number of topics of the backlog not yet saved or changed again.
        /// </summary>
        public int BacklogLeft => Volatile.Read(ref _backlogLeft);

        /// <summary>
        /// Gets the timestamp at which the last topic of the backlog was resolved.
        /// </summary>
        public long ResolvedAt => Volatile.Read(ref _resolvedAt);

        /// <summary>
        /// Makes one step of a producer.
        /// </summary>
        /// <param name="t">
        /// The producer.
        /// </param>
        public void Step(int t)
        {
            long s = _next[t];
            if (s % StepsPerNote == 0 && s / StepsPerNote < Notes)
            {
                _notes[t][s / StepsPerNote] = Stopwatch.GetTimestamp();
            }

            ref MqttTopic slot = ref _recent[t][s % Lag];
            if (s >= Lag)
            {
                router.Retain(slot, [], MqttQoS.AtMostOnce);
                Resolve(Key(t, s - Lag));
            }

            slot = MqttTopic.Create(string.Create(CultureInfo.InvariantCulture, $"o/{t}/{s:D10}"));
            router.Retain(slot, _payload, MqttQoS.AtMostOnce);
            _next[t] = s + 1;
        }

        /// <summary>
        /// Takes the topics in the table as the backlog, under the router's lock; the producers are paused.
        /// </summary>
        /// <param name="saver">
        /// The router's saver.
        /// </param>
        /// <returns>
        /// The number of topics in the backlog.
        /// </returns>
        public int TakeBacklog(RetainedSaver saver)
        {
            lock (saver.Gate)
            {
                UnsavedTopic[] slots = SlotsOf(saver.Unsaved);
                int used = UsedOf(saver.Unsaved);
                for (int i = 0; i < used; i++)
                {
                    if (slots[i].Topic.Array is { } topic)
                    {
                        _backlog[KeyOf(topic)] = true;
                    }
                }
            }

            Volatile.Write(ref _backlogLeft, _backlog.Count);
            return _backlog.Count;
        }

        /// <summary>
        /// Resolves the topic of a change the store saved.
        /// </summary>
        /// <param name="change">
        /// The change.
        /// </param>
        public void Saved(MqttRetainedChange change) => Resolve(KeyOf(change.Topic.Utf8));

        /// <summary>
        /// Gives the age of the oldest change that waits in the table, under the router's lock: a message's change
        /// is its retain, a removal's the clear <see cref="Lag"/> steps later.
        /// </summary>
        /// <param name="saver">
        /// The router's saver.
        /// </param>
        /// <returns>
        /// The age; zero when nothing waits.
        /// </returns>
        public TimeSpan OldestWaitingAge(RetainedSaver saver)
        {
            long oldest = long.MaxValue;
            lock (saver.Gate)
            {
                UnsavedTopic[] slots = SlotsOf(saver.Unsaved);
                int used = UsedOf(saver.Unsaved);
                for (int i = 0; i < used; i++)
                {
                    if (slots[i].Topic.Array is not { } topic)
                    {
                        continue;
                    }

                    long key = KeyOf(topic);
                    long step = (key & ((1L << 40) - 1)) + (slots[i].Message is null ? Lag : 0);
                    oldest = Math.Min(oldest, NoteOf((int)(key >> 40), step));
                }
            }

            return oldest == long.MaxValue ? TimeSpan.Zero : Stopwatch.GetElapsedTime(oldest);
        }

        /// <summary>
        /// Gives the key of a producer's step.
        /// </summary>
        /// <param name="t">
        /// The producer.
        /// </param>
        /// <param name="s">
        /// The step.
        /// </param>
        /// <returns>
        /// The key.
        /// </returns>
        private static long Key(int t, long s) => ((long)t << 40) | s;

        /// <summary>
        /// Reads the producer and the step from a topic, <c>o/t/ssssssssss</c>.
        /// </summary>
        /// <param name="topic">
        /// The topic.
        /// </param>
        /// <returns>
        /// The key.
        /// </returns>
        private static long KeyOf(ReadOnlySpan<byte> topic)
        {
            long s = 0;
            for (int i = 4; i < OutageTopicBytes; i++)
            {
                s = (s * 10) + (topic[i] - '0');
            }

            return Key(topic[2] - '0', s);
        }

        /// <summary>
        /// Gives the last note of the time at or before a producer's step.
        /// </summary>
        /// <param name="t">
        /// The producer.
        /// </param>
        /// <param name="step">
        /// The step.
        /// </param>
        /// <returns>
        /// The timestamp.
        /// </returns>
        private long NoteOf(int t, long step)
        {
            long note = Math.Min(step / StepsPerNote, Notes - 1);
            while (note > 0 && Volatile.Read(ref _notes[t][note]) == 0)
            {
                note--;
            }

            return Volatile.Read(ref _notes[t][note]);
        }

        /// <summary>
        /// Takes a topic out of the backlog, when it is in it, and notes the time when it was the last.
        /// </summary>
        /// <param name="key">
        /// The topic's key.
        /// </param>
        private void Resolve(long key)
        {
            if (_backlog.TryRemove(key, out _) && Interlocked.Decrement(ref _backlogLeft) == 0)
            {
                Volatile.Write(ref _resolvedAt, Stopwatch.GetTimestamp());
            }
        }
    }

    /// <summary>
    /// Threads that each run a step without pause until stopped, and can be paused together.
    /// </summary>
    private sealed class ProducerThreads : IDisposable
    {
        /// <summary>
        /// The threads.
        /// </summary>
        private readonly Thread[] _threads = new Thread[Producers];

        /// <summary>
        /// What each thread allocated while it ran.
        /// </summary>
        private readonly long[] _allocated = new long[Producers];

        /// <summary>
        /// Lets paused threads go on.
        /// </summary>
        private readonly ManualResetEventSlim _resumed = new(initialState: true);

        /// <summary>
        /// The step.
        /// </summary>
        private readonly Action<int> _step;

        /// <summary>
        /// 1 when the threads are to end.
        /// </summary>
        private int _stopped;

        /// <summary>
        /// 1 when the threads are to pause.
        /// </summary>
        private int _pausing;

        /// <summary>
        /// The number of threads paused.
        /// </summary>
        private int _paused;

        /// <summary>
        /// Initializes a new instance of the <see cref="ProducerThreads"/> class, and starts the threads.
        /// </summary>
        /// <param name="step">
        /// The step, given the thread's number.
        /// </param>
        public ProducerThreads(Action<int> step)
        {
            _step = step;
            for (int t = 0; t < Producers; t++)
            {
                int number = t;
                _threads[t] = new Thread(() => Run(number)) { IsBackground = true };
                _threads[t].Start();
            }
        }

        /// <summary>
        /// Pauses every thread between two steps, and returns once all are paused.
        /// </summary>
        public void Pause()
        {
            _resumed.Reset();
            Volatile.Write(ref _pausing, 1);
            SpinWait.SpinUntil(() => Volatile.Read(ref _paused) == Producers);
        }

        /// <summary>
        /// Lets the paused threads go on.
        /// </summary>
        public void Resume()
        {
            Volatile.Write(ref _pausing, 0);
            _resumed.Set();
        }

        /// <summary>
        /// Ends the threads, once; waits for them.
        /// </summary>
        /// <returns>
        /// What they allocated while they ran.
        /// </returns>
        public long Stop()
        {
            Volatile.Write(ref _stopped, 1);
            Resume();
            foreach (Thread thread in _threads)
            {
                thread.Join();
            }

            return _allocated.Sum();
        }

        /// <summary>
        /// Ends the threads, when they run, and lets the event go.
        /// </summary>
        public void Dispose()
        {
            if (Volatile.Read(ref _stopped) == 0)
            {
                _ = Stop();
            }

            _resumed.Dispose();
        }

        /// <summary>
        /// Runs the step until the threads are to end.
        /// </summary>
        /// <param name="t">
        /// The thread's number.
        /// </param>
        private void Run(int t)
        {
            long before = GC.GetAllocatedBytesForCurrentThread();
            while (Volatile.Read(ref _stopped) == 0)
            {
                if (Volatile.Read(ref _pausing) != 0)
                {
                    Interlocked.Increment(ref _paused);
                    _resumed.Wait();
                    Interlocked.Decrement(ref _paused);
                    continue;
                }

                _step(t);
            }

            _allocated[t] = GC.GetAllocatedBytesForCurrentThread() - before;
        }
    }

    /// <summary>
    /// The durations of one thread's calls: their sum and count, and one in 64 kept for the percentiles.
    /// </summary>
    private sealed class LatencyRecorder
    {
        /// <summary>
        /// The most durations kept.
        /// </summary>
        private const int Capacity = 1 << 20;

        /// <summary>
        /// The durations kept, in timestamp ticks.
        /// </summary>
        private long[] _kept = new long[Capacity];

        /// <summary>
        /// The number of durations kept.
        /// </summary>
        private int _keptCount;

        /// <summary>
        /// The sum of every duration, in timestamp ticks.
        /// </summary>
        private long _sum;

        /// <summary>
        /// Gets the number of durations.
        /// </summary>
        public long Count { get; private set; }

        /// <summary>
        /// Gets the mean duration, in nanoseconds.
        /// </summary>
        public double MeanNanoseconds => Count == 0 ? 0 : _sum * 1e9 / Stopwatch.Frequency / Count;

        /// <summary>
        /// Puts the recorders of the threads together.
        /// </summary>
        /// <param name="recorders">
        /// The recorders.
        /// </param>
        /// <returns>
        /// One recorder with every duration, its kept ones sorted.
        /// </returns>
        public static LatencyRecorder Merge(LatencyRecorder[] recorders)
        {
            LatencyRecorder all = new() { _kept = new long[recorders.Sum(r => r._keptCount)] };
            foreach (LatencyRecorder recorder in recorders)
            {
                Array.Copy(recorder._kept, 0, all._kept, all._keptCount, recorder._keptCount);
                all._keptCount += recorder._keptCount;
                all._sum += recorder._sum;
                all.Count += recorder.Count;
            }

            Array.Sort(all._kept);
            return all;
        }

        /// <summary>
        /// Notes a duration.
        /// </summary>
        /// <param name="ticks">
        /// The duration, in timestamp ticks.
        /// </param>
        public void Add(long ticks)
        {
            _sum += ticks;
            if ((Count++ & 63) == 0 && _keptCount < Capacity)
            {
                _kept[_keptCount++] = ticks;
            }
        }

        /// <summary>
        /// Gives a percentile of the kept durations, which must be sorted.
        /// </summary>
        /// <param name="fraction">
        /// The percentile, as a fraction.
        /// </param>
        /// <returns>
        /// The duration, in nanoseconds.
        /// </returns>
        public double PercentileNanoseconds(double fraction) =>
            _keptCount == 0 ? 0 : _kept[Math.Min(_keptCount - 1, (int)(_keptCount * fraction))] * 1e9 / Stopwatch.Frequency;
    }

    /// <summary>
    /// A store for the workloads: it holds nothing, counts its calls and the topics it saved, and can take its time,
    /// fail every call, or refuse every batch with one topic in it.
    /// </summary>
    private sealed class BenchStore : IMqttRetainedMessageStore
    {
        /// <summary>
        /// The calls made.
        /// </summary>
        private int _calls;

        /// <summary>
        /// The calls that failed.
        /// </summary>
        private int _failedCalls;

        /// <summary>
        /// The topics saved.
        /// </summary>
        private long _savedTopics;

        /// <summary>
        /// 1 while every call fails.
        /// </summary>
        private int _failing;

        /// <summary>
        /// The timestamp of the first refusal of a batch of the refused topic alone; 0 before.
        /// </summary>
        private long _heldBackAt;

        /// <summary>
        /// Gets or sets how long each save takes.
        /// </summary>
        public TimeSpan Delay { get; set; }

        /// <summary>
        /// Gets or sets the topic whose batches are refused whole, or <see langword="null"/>.
        /// </summary>
        public byte[]? Refused { get; set; }

        /// <summary>
        /// Gets or sets the timestamp <see cref="HeldBackAt"/> counts from.
        /// </summary>
        public long Started { get; set; }

        /// <summary>
        /// Gets or sets what is told of each change a call saved, or <see langword="null"/>.
        /// </summary>
        public Action<MqttRetainedChange>? OnSaved { get; set; }

        /// <summary>
        /// Gets or sets a value indicating whether every call fails.
        /// </summary>
        public bool Failing
        {
            get => Volatile.Read(ref _failing) != 0;
            set => Volatile.Write(ref _failing, value ? 1 : 0);
        }

        /// <summary>
        /// Gets the calls made.
        /// </summary>
        public int Calls => Volatile.Read(ref _calls);

        /// <summary>
        /// Gets the calls that failed.
        /// </summary>
        public int FailedCalls => Volatile.Read(ref _failedCalls);

        /// <summary>
        /// Gets the topics saved.
        /// </summary>
        public long SavedTopics => Volatile.Read(ref _savedTopics);

        /// <summary>
        /// Gets the time from <see cref="Started"/> at which the refused topic was first refused alone, or
        /// <see langword="null"/>.
        /// </summary>
        public TimeSpan? HeldBackAt =>
            Volatile.Read(ref _heldBackAt) is var at and not 0 ? Stopwatch.GetElapsedTime(Started, at) : null;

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
        /// Takes its time, then fails or saves the batch.
        /// </summary>
        /// <param name="changes">
        /// The changes.
        /// </param>
        /// <param name="cancellationToken">
        /// Ends the wait.
        /// </param>
        /// <returns>
        /// The save.
        /// </returns>
        /// <exception cref="IOException">
        /// The store fails every call, or refuses the batch.
        /// </exception>
        public async Task SaveAsync(IReadOnlyList<MqttRetainedChange> changes, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _calls);
            if (Delay > TimeSpan.Zero)
            {
                await Task.Delay(Delay, cancellationToken).ConfigureAwait(false);
            }

            if (Failing)
            {
                Interlocked.Increment(ref _failedCalls);
                throw new IOException("The storage is down.");
            }

            if (Refused is { } refused)
            {
                for (int i = 0; i < changes.Count; i++)
                {
                    if (changes[i].Topic.Utf8.SequenceEqual(refused))
                    {
                        Interlocked.Increment(ref _failedCalls);
                        if (changes.Count == 1)
                        {
                            Interlocked.CompareExchange(ref _heldBackAt, Stopwatch.GetTimestamp(), 0);
                        }

                        throw new IOException("The storage refuses a record of the batch.");
                    }
                }
            }

            if (OnSaved is { } onSaved)
            {
                for (int i = 0; i < changes.Count; i++)
                {
                    onSaved(changes[i]);
                }
            }

            Interlocked.Add(ref _savedTopics, changes.Count);
        }
    }
}
