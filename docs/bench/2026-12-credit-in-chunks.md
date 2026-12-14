# What the server's total of waiting bytes costs several cores, and what credit in chunks leaves of it

With `MaxTotalOutgoingBytes` set, every message that waits is counted in one shared counter.
Issue #72 asks three things: what that costs in a shape a host would run, which of two causes
the cost has, and, if it is worth removing, a design that removes it and keeps the memory bound.
[The design](../specs/2026-12-14-credit-in-chunks-design.md) is credit in chunks; this report
holds the measurements it rests on: the shape a host would run, on `main` (section 3); a probe
that separates the two causes (section 4); and `main` beside the change (sections 5 to 8).

## 1. Summary

- **The cost is there in a shape a host would run, and grows with the part of the clients
  that is behind.** Four threads that broadcast through the router to 64 subscribers each, on
  `main`: with all 64 behind, a delivery took 114 to 147 ns of wall time with the limit set
  against 20 to 53 without it, 2.7 to 7.1 times; with 16 behind, in the runs that were steady,
  31 against 15 to 21 where the threads share nothing else, and 47 to 51 against 37 to 41
  where they share the subscribers; with 4 behind, nothing that can be told from the noise.
- **It has both causes, about half each:** the cache line of the total moving between the
  cores, and the compare-exchanges that lost it and are tried again, 1.7 to 2.9 times for each
  charge when every connection is behind.
- **With credit in chunks the limit costs such a broadcast nothing that the benchmark can
  show:** with all 64 behind, 25 to 29 ns and 51 to 57 ns with the limit against 25 to 29 and
  48 to 55 without it, 0.97 to 1.08 times. The total is charged a thirty-first as often, and a
  charge is tried again 2 times in a hundred, not 2 times each.
- **`ContendedHeld_TrySend`,** four threads that do nothing but queue: 19 to 24 ns with the
  limit against 17 to 24 without it, where `main` took 95 to 103 against 19 to 21, 4.5 to 5.4
  times. On dedicated threads, 5 to 20 ns are left of the 310 to 430 the total added to each
  message.
- **Nothing else moved.** One thread that queues (`Held_TrySend`), a message written at once,
  every benchmark without the option and the relief under overload are where they were, within
  what the runs differ by; the connection object takes 248 bytes, as before.

## 2. What was measured

On one machine: Windows 11 Pro 10.0.26300 on arm64, a virtual machine on Apple Silicon with 10
logical processors; .NET SDK 11.0.101 (`dotnet --version`, the same for every build); the
runtimes 10.0.16 and 11.0.1; BenchmarkDotNet 0.15.8, default job; Release builds. All of it on
2026-12-14, in one session.

**The commits.** "Before" is 70dcbe1, `main` with the eviction outside the relief lock (#64),
with the new benchmark's file added to it unchanged, since the benchmark is new. "After" is
f867e14, this branch: dc418c2 is credit in chunks, 116a937 keeps the connection object at its
size (section 7), eccf641 changes the new benchmark only (section 3), and f867e14 puts the
total 128 bytes behind the counter's other fields, where dc418c2 had left it 112 behind the
last of them. One commit after it changes code, for the review: b0c1889, which section 9
measures on its own. The others change documentation. Each side was built in a worktree of its
own outside the repository, with the command run from inside that worktree.

**The method.** BenchmarkDotNet, with `[MemoryDiagnoser]`, both runtimes in one run:

```
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter <filters>
```

Two pairs of runs, each pair `main` first and the change straight after it:

- run 1: `--filter "*TotalLimitBroadcast*" "*TotalLimitBenchmarks.*Held*"`;
- run 2: `--filter "*HeldWriteBenchmarks*" "*TotalLimitBenchmarks*" "*TotalLimitBroadcast*" "*TotalLimitOverload*"`,
  another set of benchmarks in the process, as the guidelines ask before a difference of a few
  nanoseconds is believed.

| Run | Side | Started | Ended | Benchmarks |
|---|---|---|---|---|
| 1 | `main` | 16:19 | 16:38 | 32 |
| 1 | the change | 16:38 | 17:05 | 32 |
| 2 | `main` | 17:05 | 17:39 | 68 |
| 2 | the change | 17:39 | 18:12 | 68 |

The probes on both sides ran straight after, 18:13 to 18:22; the probe of the two causes
(section 4) had run on `main` at about 15:20.

No build, test or other measurement ran during a run. The tables give the mean with the
standard deviation in brackets.

**The probes** are two small programs that are not part of the repository; section 4 gives the
patch they need. They run dedicated threads behind a barrier, with the limit off and on in turn
in one process, so the two are measured minutes apart at most, and report the time of each
thread for one message, not the wall time of them all: four threads that take 60 ns each for a
message show as 15 ns of wall time in a benchmark.

## 3. A shape a host would run

`TotalLimitBroadcastBenchmarks` is new. Four threads publish through one `MqttTopicRouter`, as
a host does from `OnPublish`: each publish is looked up, its payload copied once, and sent to 64
subscribers with 64 bytes of payload. Of every 64 subscribers, 4, 16 or all 64 have fallen
behind: their write is held, so what they are sent waits and is counted, 31 messages for each
in a round, until the thread has published its 32 messages and releases the writes, which
writes out what waited. The others are written at once and never counted.

- `OwnTopics_Publish`: each thread has a topic and 64 subscribers of its own. The threads share
  the router's table and the server's total, and nothing else.
- `OneTopic_Publish`: all four publish to one topic and its 64 subscribers, and share their
  locks too. The writes are held before the threads start, and each thread releases a quarter
  of them when all have published.

The limit, when set, is 1 GiB and never reached. An invocation is 8 rounds, 65,536 deliveries.

**The first version of the benchmark measured the thread pool.** Its invocation was one round:
about 120 µs of work for each of the four threads, started with `Parallel.For`. That is about
what the pool takes to wake the threads, and how long it takes differed from one benchmark
process to the next by more than the limit costs. Two things showed it. The same code, a
broadcast without the limit, which the change does not touch, measured 71.3 ns (deviation 23.6)
for `OneTopic_Publish` with 16 behind in the run on `main` and 36.8 ns (1.0) in the run on the
change, an hour later. And with the limit set, that version still showed 5 to 9 ns more for a
delivery after the change, with 4 subscribers behind as with 64, where the change leaves 32
atomic operations in 8,192 deliveries. A loop of 20,000 such invocations in one process, the
limit off and on in turn, took 145.4 and 146.3 µs for an invocation, and then 203.5 and 189.7 µs
when it was repeated: no difference between off and on, and 40 % between two repetitions of the
same thing; of the 145 µs, the threads' own work was 115. So an invocation became 8 rounds
(eccf641), and the figures of the one-round version are not used below.

**On `main`,** in nanoseconds of wall time for each delivery:

| Benchmark | Behind | Runtime | Run | Without the limit | With the limit | Times |
|---|---|---|---|---|---|---|
| `OwnTopics_Publish` | 4 of 64 | .NET 10 | 1 | 15.41 (1.22) | 14.88 (0.67) | 0.97 |
| `OwnTopics_Publish` | 4 of 64 | .NET 10 | 2 | 20.14 (2.30) | 20.63 (1.01) | 1.02 |
| `OwnTopics_Publish` | 4 of 64 | .NET 11 | 1 | 13.79 (0.77) | 15.22 (0.54) | 1.10 |
| `OwnTopics_Publish` | 4 of 64 | .NET 11 | 2 | 61.73 (16.21) | 19.31 (1.27) | 0.31 |
| `OwnTopics_Publish` | 16 of 64 | .NET 10 | 1 | 15.39 (0.54) | 31.37 (1.56) | 2.04 |
| `OwnTopics_Publish` | 16 of 64 | .NET 10 | 2 | 42.66 (13.40) | 31.06 (0.73) | 0.73 |
| `OwnTopics_Publish` | 16 of 64 | .NET 11 | 1 | 14.83 (0.38) | 30.82 (1.19) | 2.08 |
| `OwnTopics_Publish` | 16 of 64 | .NET 11 | 2 | 20.77 (1.15) | 30.94 (0.82) | 1.49 |
| `OwnTopics_Publish` | 64 of 64 | .NET 10 | 1 | 21.23 (0.58) | 130.4 (4.0) | 6.14 |
| `OwnTopics_Publish` | 64 of 64 | .NET 10 | 2 | 27.66 (0.97) | 114.3 (1.5) | 4.13 |
| `OwnTopics_Publish` | 64 of 64 | .NET 11 | 1 | 20.49 (0.34) | 144.6 (2.1) | 7.06 |
| `OwnTopics_Publish` | 64 of 64 | .NET 11 | 2 | 27.34 (1.10) | 119.1 (1.9) | 4.36 |
| `OneTopic_Publish` | 4 of 64 | .NET 10 | 1 | 37.39 (2.64) | 35.96 (1.09) | 0.96 |
| `OneTopic_Publish` | 4 of 64 | .NET 10 | 2 | 45.00 (5.61) | 40.28 (1.25) | 0.90 |
| `OneTopic_Publish` | 4 of 64 | .NET 11 | 1 | 39.82 (2.52) | 45.62 (4.55) | 1.15 |
| `OneTopic_Publish` | 4 of 64 | .NET 11 | 2 | 144.5 (17.5) | 42.43 (1.10) | 0.29 |
| `OneTopic_Publish` | 16 of 64 | .NET 10 | 1 | 36.58 (0.98) | 50.51 (2.39) | 1.38 |
| `OneTopic_Publish` | 16 of 64 | .NET 10 | 2 | 74.53 (36.13) | 48.94 (1.02) | 0.66 |
| `OneTopic_Publish` | 16 of 64 | .NET 11 | 1 | 38.39 (1.73) | 49.90 (1.45) | 1.30 |
| `OneTopic_Publish` | 16 of 64 | .NET 11 | 2 | 41.06 (1.47) | 46.90 (1.65) | 1.14 |
| `OneTopic_Publish` | 64 of 64 | .NET 10 | 1 | 46.07 (1.19) | 139.2 (1.4) | 3.02 |
| `OneTopic_Publish` | 64 of 64 | .NET 10 | 2 | 53.28 (2.10) | 142.7 (1.1) | 2.68 |
| `OneTopic_Publish` | 64 of 64 | .NET 11 | 1 | 44.67 (0.90) | 146.6 (1.6) | 3.28 |
| `OneTopic_Publish` | 64 of 64 | .NET 11 | 2 | 47.87 (0.83) | 139.8 (1.0) | 2.92 |

The benchmark is still not steady. In run 2 some cases without the limit, where nothing of
this is on the path, came out far above their figure in run 1, with deviations of 13 to 36 ns (`OwnTopics_Publish` with 4 behind on .NET 11 and with 16 behind on .NET 10,
`OneTopic_Publish` with 4 behind on .NET 11 and with 16 behind on .NET 10; four cases in all,
at two to four and a half times): a ratio far below 1 in the table is one of those, not a
limit that makes the server faster. And a whole run can lie several nanoseconds above another
for the same code: without the limit, `OwnTopics_Publish` on .NET 10 measured 15.41, 15.39 and
21.23 ns in run 1 and 20.14, 42.66 and 27.66 in run 2. The figures with the limit and 16 or 64
behind are steady, and so is what they show.

The same shape on dedicated threads, round after round with no thread pool in between (the
broadcast probe; nanoseconds for one delivery on each thread, the least and the most of six
measurements of 4,000 rounds each; the charges are those of one measurement, the
compare-exchanges tried again the least and the most):

| Runtime | Behind | Without the limit | With the limit | Charges | Tried again |
|---|---|---|---|---|---|
| .NET 10 | 4 of 64 | 46.9 to 63.1 | 52.9 to 57.1 | 1,984,000 | 312,988 to 526,636 |
| .NET 10 | 16 of 64 | 56.6 to 61.2 | 93.1 to 100.0 | 7,936,000 | 5,977,331 to 7,687,560 |
| .NET 10 | 64 of 64 | 75.6 to 83.9 | 383.3 to 445.5 | 31,744,000 | 57,311,217 to 74,997,927 |
| .NET 11 | 4 of 64 | 49.2 to 55.5 | 55.0 to 60.9 | 1,984,000 | 272,893 to 599,995 |
| .NET 11 | 16 of 64 | 57.0 to 66.4 | 94.7 to 107.3 | 7,936,000 | 6,846,550 to 8,326,101 |
| .NET 11 | 64 of 64 | 76.1 to 85.3 | 421.9 to 475.2 | 31,744,000 | 72,756,479 to 79,625,548 |

So the cost is there in a shape a host would run, and it grows with the part of the
subscribers that is behind: with 4 of 64 behind a few nanoseconds at
most; with 16 behind a seventh more to twice the wall time, and 1.6 times the time of each
thread; with all 64 behind 2.7 to 7.1 times the wall time, and about five times the time of
each thread. With all behind a compare-exchange is tried again about twice for each charge;
with 4 behind, once for every three to seven charges.

## 4. The two causes

A charge is a compare-exchange on the one total, and a release an atomic add. Several cores
that do both pay in two ways: the cache line of the total moves from core to core, and a
compare-exchange that lost the line in between is tried again. The runs of the limits' report
did not separate them.

**The patch.** In `OutgoingBudget` (not committed anywhere):

```csharp
[ThreadStatic] public static long t_charges;
[ThreadStatic] public static long t_retries;
public static readonly string ProbeMode = Environment.GetEnvironmentVariable("MQTTWIRE_PROBE") ?? "cas";
private static readonly bool s_addOnly = ProbeMode == "add";

public bool TryCharge(int bytes)
{
    t_charges++;
    if (s_addOnly)
    {
        Interlocked.Add(ref _total, bytes);   // never refused, never tried again
        return true;
    }

    long total = Volatile.Read(ref _total);
    while (true)
    {
        // ... as it was ...
        t_retries++;                          // the compare-exchange lost: counted, and tried again
        total = seen;
    }
}
```

and a program that runs the shape of `ContendedHeld_TrySend` on four dedicated threads: each
has 16 connections of its own and, in each of 2,000 rounds, sends a batch of 64 messages to
each of them; of the 16, all, 4 or 1 have their write held for the round, so that 63 of the 64
wait. Each thread reads its two counters when it has finished. Five measurements of each case
in one process, on each runtime, once with the compare-exchange (`cas`) and once with the
unconditional add (`add`). The thread-static counters cost a little themselves, in both modes
alike. The first measurement of a process, with every connection behind and the limit off, was
three to four times the other four, the code not being compiled to its last tier yet; it is
left out below.

Nanoseconds for one message on each thread, the least and the most of the measurements:

| Runtime | Charge | Behind | Without the limit | With the limit | Charges | Tried again, for each charge |
|---|---|---|---|---|---|---|
| .NET 10 | compare-exchange | 16 of 16 | 54.6 to 58.1 | 408.1 to 502.8 | 8,064,000 | 2.07 to 2.90 |
| .NET 10 | compare-exchange | 4 of 16 | 46.9 to 55.4 | 125.4 to 154.9 | 2,016,000 | 1.46 to 1.91 |
| .NET 10 | compare-exchange | 1 of 16 | 66.5 to 72.0 | 70.2 to 75.7 | 504,000 | 0.11 to 0.31 |
| .NET 10 | add | 16 of 16 | 80.7 to 86.7 | 258.7 to 318.6 | 8,064,000 | 0 |
| .NET 10 | add | 4 of 16 | 52.8 to 79.5 | 84.5 to 104.8 | 2,016,000 | 0 |
| .NET 10 | add | 1 of 16 | 64.3 to 73.1 | 65.7 to 77.8 | 504,000 | 0 |
| .NET 11 | compare-exchange | 16 of 16 | 78.8 to 82.5 | 451.5 to 594.8 | 8,064,000 | 1.75 to 2.53 |
| .NET 11 | compare-exchange | 4 of 16 | 56.3 to 65.1 | 118.8 to 160.6 | 2,016,000 | 1.18 to 1.46 |
| .NET 11 | compare-exchange | 1 of 16 | 48.3 to 75.9 | 50.2 to 103.8 | 504,000 | 0.11 to 0.24 |
| .NET 11 | add | 16 of 16 | 81.4 to 96.4 | 277.3 to 370.1 | 8,064,000 | 0 |
| .NET 11 | add | 4 of 16 | 64.1 to 70.5 | 95.8 to 105.5 | 2,016,000 | 0 |
| .NET 11 | add | 1 of 16 | 48.6 to 86.9 | 65.9 to 78.6 | 504,000 | 0 |

**Both causes are there.** With every connection behind, a compare-exchange was tried again
1.7 to 2.9 times for each charge: it fails more often than it succeeds. And with the
unconditional add, which never tries again, a message still took 3.0 to 4.5 times as long with
the limit as without it (259 to 370 ns against 81 to 96), for two atomic operations on a line
that three other cores write: the line itself. What the counter adds to a message was 350 to
515 ns with the compare-exchange and 172 to 289 ns with the add, so about half of it is the
line moving and the rest the compare-exchanges tried again. With 4 of 16 behind the proportions
are the same at a quarter of the size; with 1 of 16 the cost is within what the measurements
differ by.

A cheaper atomic on the same line would therefore take away about half of the cost and leave
the other half, and would bring back the moment in which a charge that is refused is counted.
What takes both away is writing the line less often.

## 5. Before and after: threads that do nothing but queue

`ContendedHeld_TrySend` is the benchmark the cost was found with: four threads, each with 16
connections of its own, send batches of 64 behind held writes and release them.
`Held_TrySend` is one thread doing the same with one connection, which must cost no more than
it did. Nanoseconds of wall time for each message:

| Benchmark | Runtime | Run | `main`, without | `main`, with | Times | Change, without | Change, with | Times |
|---|---|---|---|---|---|---|---|---|
| `ContendedHeld_TrySend` | .NET 10 | 1 | 19.16 (1.03) | 102.5 (1.2) | 5.35 | 23.19 (1.46) | 23.47 (1.60) | 1.01 |
| `ContendedHeld_TrySend` | .NET 10 | 2 | 21.24 (1.93) | 95.46 (1.61) | 4.49 | 17.36 (0.44) | 19.41 (0.34) | 1.12 |
| `ContendedHeld_TrySend` | .NET 11 | 1 | 18.68 (1.02) | 99.59 (1.27) | 5.33 | 24.40 (1.69) | 23.13 (1.44) | 0.95 |
| `ContendedHeld_TrySend` | .NET 11 | 2 | 19.14 (0.39) | 103.2 (1.9) | 5.39 | 16.89 (0.18) | 23.59 (0.68) | 1.40 |
| `Held_TrySend` | .NET 10 | 1 | 47.20 (0.51) | 47.80 (0.23) | 1.01 | 46.36 (0.21) | 46.47 (0.29) | 1.00 |
| `Held_TrySend` | .NET 10 | 2 | 46.11 (0.23) | 46.99 (0.54) | 1.02 | 45.91 (0.14) | 47.05 (0.20) | 1.02 |
| `Held_TrySend` | .NET 11 | 1 | 46.72 (0.59) | 47.05 (0.63) | 1.01 | 45.70 (0.19) | 46.20 (0.33) | 1.01 |
| `Held_TrySend` | .NET 11 | 2 | 45.67 (0.23) | 46.20 (0.21) | 1.01 | 59.51 (0.17) | 46.01 (0.18) | 0.77 |

With the limit set, the four threads now take 19 to 24 ns for a message where they took 95 to
103, and that is what they take without it: 17 to 24 on the change, 19 to 21 on `main`. The
ratios of the change, 0.95 to 1.40, are of two processes each, which differ by that much
without the limit alone (17.36 and 23.19 on .NET 10, 16.89 and 24.40 on .NET 11); the probe
below measures both in one process.

`Held_TrySend`, one thread, costs what it did: 46.0 to 47.1 ns with the limit on the change,
46.2 to 47.8 on `main`. One figure stands apart: 59.51 ns without the limit on .NET 11 in
run 2, on the change, with a deviation of 0.17. Run 1 measured the same benchmark at 45.70, and
the path without the option is the one it was; `Pooled_TrySend_WithLifetime` on `main` shows
the same kind of figure in the same run (80.44 against 50.40, section 7). It is the layout of
that benchmark process, which the guidelines warn of.

**The old numbers, read correctly.** The limits' report gave 6.2 to 8.8 times for
`ContendedHeld_TrySend`, and the limits' design quotes that range. The 8.8 is from the second
run on .NET 10 there, which was unsteady: `Held_TrySend`, one thread, has a deviation of 41 ns
in it. The three steady runs gave 6.2 to 7.0 times. Here `main` gave 4.5 to 5.4 times: 95 to 103 ns with
the limit against 19 to 21 without it, where run 1 there had 104 to 114 against 15 to 19.

**The probe of section 4 on the change** (f867e14, and `main` again in the same minutes), the compare-exchange counted as
before:

| Side | Runtime | Behind | Without the limit | With the limit | Charges | Tried again, for each charge |
|---|---|---|---|---|---|---|
| `main` | .NET 10 | 16 of 16 | 53.4 to 56.7 | 379.3 to 455.2 | 8,064,000 | 2.24 to 2.69 |
| `main` | .NET 10 | 4 of 16 | 46.3 to 46.9 | 111.5 to 116.5 | 2,016,000 | 1.46 to 1.68 |
| `main` | .NET 10 | 1 of 16 | 47.4 to 54.9 | 53.1 to 103.1 | 504,000 | 0.08 to 0.37 |
| change | .NET 10 | 16 of 16 | 65.5 to 81.3 | 72.9 to 98.9 | 128,000 | 0.02 to 0.03 |
| change | .NET 10 | 4 of 16 | 49.3 to 61.8 | 52.7 to 84.1 | 32,000 | 0.007 to 0.015 |
| change | .NET 10 | 1 of 16 | 58.8 to 85.2 | 52.5 to 69.1 | 8,000 | 0.001 to 0.002 |
| change | .NET 10 | 0 of 16 | 54.3 to 65.7 | 56.6 to 61.4 | 0 | |
| `main` | .NET 11 | 16 of 16 | 60.1 to 62.8 | 371.7 to 489.0 | 8,064,000 | 2.07 to 2.86 |
| `main` | .NET 11 | 4 of 16 | 45.9 to 50.3 | 111.2 to 123.0 | 2,016,000 | 1.35 to 1.71 |
| `main` | .NET 11 | 1 of 16 | 47.7 to 51.3 | 53.0 to 59.9 | 504,000 | 0.16 to 0.62 |
| change | .NET 11 | 16 of 16 | 57.1 to 61.0 | 66.6 to 72.4 | 128,000 | 0.02 |
| change | .NET 11 | 4 of 16 | 49.6 to 65.0 | 57.5 to 62.1 | 32,000 | 0.005 to 0.007 |
| change | .NET 11 | 1 of 16 | 53.7 to 54.9 | 53.6 to 57.0 | 8,000 | 0.001 to 0.002 |
| change | .NET 11 | 0 of 16 | 54.9 to 56.7 | 56.3 to 56.3 | 0 | |

The total is charged once for a batch, not once for a message: 128,000 charges against
8,064,000, a sixty-third, and two in a hundred are tried again. The process of the change on
.NET 10 was the unsteady one of the four, without the limit as with it; three more processes
of it gave 58.0 to 69.3 ns without the limit and 62.2 to 74.0 with it for 16 of 16. What is
left with every connection behind is therefore 5 to 20 ns for a message, against the 310 to
430 of `main` in the same minutes: the two atomic operations that each batch still costs
(section 10). The last row is a message written at once, which was added to the probe for the
change: no charge at all, and the same time with the limit as without it.

The probe was also built with the total where dc418c2 had it, 112 bytes behind the last of the
other fields, and run in turn with the build of f867e14, three processes each on .NET 10: with
16 of 16 behind, 63.0 to 73.4 ns and 62.2 to 74.0 ns with the limit. The 128 bytes are there
for the processors on which a line is that long and the object happens to lie so that the two
share one, one address in eight; they change nothing that was measured here.

## 6. Before and after: the broadcast

Nanoseconds of wall time for each delivery, `main` and the change, without the limit and with
it:

| Benchmark | Behind | Runtime | Run | `main`, without | `main`, with | Times | Change, without | Change, with | Times |
|---|---|---|---|---|---|---|---|---|---|
| `OwnTopics_Publish` | 4 of 64 | .NET 10 | 1 | 15.41 (1.22) | 14.88 (0.67) | 0.97 | 24.05 (1.33) | 19.71 (1.52) | 0.82 |
| `OwnTopics_Publish` | 4 of 64 | .NET 10 | 2 | 20.14 (2.30) | 20.63 (1.01) | 1.02 | 18.25 (0.67) | 22.86 (1.26) | 1.25 |
| `OwnTopics_Publish` | 4 of 64 | .NET 11 | 1 | 13.79 (0.77) | 15.22 (0.54) | 1.10 | 19.87 (1.40) | 20.40 (3.72) | 1.03 |
| `OwnTopics_Publish` | 4 of 64 | .NET 11 | 2 | 61.73 (16.21) | 19.31 (1.27) | 0.31 | 17.96 (1.39) | 20.30 (2.49) | 1.13 |
| `OwnTopics_Publish` | 16 of 64 | .NET 10 | 1 | 15.39 (0.54) | 31.37 (1.56) | 2.04 | 23.40 (1.83) | 21.52 (1.26) | 0.92 |
| `OwnTopics_Publish` | 16 of 64 | .NET 10 | 2 | 42.66 (13.40) | 31.06 (0.73) | 0.73 | 20.61 (1.08) | 20.36 (1.20) | 0.99 |
| `OwnTopics_Publish` | 16 of 64 | .NET 11 | 1 | 14.83 (0.38) | 30.82 (1.19) | 2.08 | 21.41 (1.35) | 20.83 (1.37) | 0.97 |
| `OwnTopics_Publish` | 16 of 64 | .NET 11 | 2 | 20.77 (1.15) | 30.94 (0.82) | 1.49 | 20.61 (0.38) | 19.77 (1.01) | 0.96 |
| `OwnTopics_Publish` | 64 of 64 | .NET 10 | 1 | 21.23 (0.58) | 130.4 (4.0) | 6.14 | 26.74 (1.07) | 28.88 (1.41) | 1.08 |
| `OwnTopics_Publish` | 64 of 64 | .NET 10 | 2 | 27.66 (0.97) | 114.3 (1.5) | 4.13 | 26.08 (1.14) | 27.16 (0.70) | 1.04 |
| `OwnTopics_Publish` | 64 of 64 | .NET 11 | 1 | 20.49 (0.34) | 144.6 (2.1) | 7.06 | 28.64 (1.23) | 27.85 (0.58) | 0.97 |
| `OwnTopics_Publish` | 64 of 64 | .NET 11 | 2 | 27.34 (1.10) | 119.1 (1.9) | 4.36 | 25.38 (0.98) | 25.26 (0.21) | 1.00 |
| `OneTopic_Publish` | 4 of 64 | .NET 10 | 1 | 37.39 (2.64) | 35.96 (1.09) | 0.96 | 42.72 (2.16) | 40.37 (0.95) | 0.94 |
| `OneTopic_Publish` | 4 of 64 | .NET 10 | 2 | 45.00 (5.61) | 40.28 (1.25) | 0.90 | 40.13 (2.53) | 37.62 (0.77) | 0.94 |
| `OneTopic_Publish` | 4 of 64 | .NET 11 | 1 | 39.82 (2.52) | 45.62 (4.55) | 1.15 | 40.11 (0.80) | 40.35 (1.69) | 1.01 |
| `OneTopic_Publish` | 4 of 64 | .NET 11 | 2 | 144.5 (17.5) | 42.43 (1.10) | 0.29 | 36.55 (0.47) | 41.88 (2.77) | 1.15 |
| `OneTopic_Publish` | 16 of 64 | .NET 10 | 1 | 36.58 (0.98) | 50.51 (2.39) | 1.38 | 41.88 (0.84) | 43.54 (1.40) | 1.04 |
| `OneTopic_Publish` | 16 of 64 | .NET 10 | 2 | 74.53 (36.13) | 48.94 (1.02) | 0.66 | 38.61 (0.36) | 40.84 (1.02) | 1.06 |
| `OneTopic_Publish` | 16 of 64 | .NET 11 | 1 | 38.39 (1.73) | 49.90 (1.45) | 1.30 | 42.12 (1.39) | 42.01 (1.09) | 1.00 |
| `OneTopic_Publish` | 16 of 64 | .NET 11 | 2 | 41.06 (1.47) | 46.90 (1.65) | 1.14 | 44.59 (1.91) | 41.49 (2.04) | 0.93 |
| `OneTopic_Publish` | 64 of 64 | .NET 10 | 1 | 46.07 (1.19) | 139.2 (1.4) | 3.02 | 55.29 (2.63) | 56.66 (3.14) | 1.02 |
| `OneTopic_Publish` | 64 of 64 | .NET 10 | 2 | 53.28 (2.10) | 142.7 (1.1) | 2.68 | 47.68 (0.43) | 51.68 (1.82) | 1.08 |
| `OneTopic_Publish` | 64 of 64 | .NET 11 | 1 | 44.67 (0.90) | 146.6 (1.6) | 3.28 | 48.88 (1.34) | 51.68 (1.09) | 1.06 |
| `OneTopic_Publish` | 64 of 64 | .NET 11 | 2 | 47.87 (0.83) | 139.8 (1.0) | 2.92 | 48.61 (1.00) | 50.69 (1.77) | 1.04 |

With every subscriber behind, a delivery with the limit set took 114 to 147 ns on `main` and
takes 25 to 29 ns where the threads share only the total, and 51 to 57 ns against 139 to 147
where they share the subscribers too: what it takes without the limit, 0.97 to 1.08 times.
With 16 behind, 20 to 22 ns against 31, and 41 to 44 against 47 to 51. With 4 behind there was
nothing to take away.

The figures without the limit are of code the change does not touch, and they differ between
the two sides as much as anything in the table: in run 1 every `OwnTopics_Publish` case
without the limit is 5 to 9 ns higher on the change than on `main` (with 16 behind, 23.40 and
21.41 against 15.39 and 14.83), and in run 2 it is equal or lower (20.61 and 20.61 against
42.66 and 20.77). `main` differs as much between its own two runs (section 3): it is the run,
not the side, and it is why the comparison within one process below is the one to rely on for
the size of what is left.

The broadcast on dedicated threads, as in section 3, `main` and the change one after the other
on each runtime:

| Side | Runtime | Behind | Without the limit | With the limit | Charges | Tried again |
|---|---|---|---|---|---|---|
| `main` | .NET 10 | 4 of 64 | 46.9 to 63.1 | 52.9 to 57.1 | 1,984,000 | 312,988 to 526,636 |
| change | .NET 10 | 4 of 64 | 47.1 to 65.9 | 51.0 to 56.2 | 64,000 | 132 to 188 |
| `main` | .NET 10 | 16 of 64 | 56.6 to 61.2 | 93.1 to 100.0 | 7,936,000 | 5,977,331 to 7,687,560 |
| change | .NET 10 | 16 of 64 | 58.8 to 63.3 | 59.4 to 63.4 | 256,000 | 1,671 to 2,127 |
| `main` | .NET 10 | 64 of 64 | 75.6 to 83.9 | 383.3 to 445.5 | 31,744,000 | 57,311,217 to 74,997,927 |
| change | .NET 10 | 64 of 64 | 82.9 to 113.3 | 86.9 to 94.8 | 1,024,000 | 19,706 to 22,873 |
| `main` | .NET 11 | 4 of 64 | 49.2 to 55.5 | 55.0 to 60.9 | 1,984,000 | 272,893 to 599,995 |
| change | .NET 11 | 4 of 64 | 48.9 to 75.0 | 49.7 to 77.3 | 64,000 | 116 to 297 |
| `main` | .NET 11 | 16 of 64 | 57.0 to 66.4 | 94.7 to 107.3 | 7,936,000 | 6,846,550 to 8,326,101 |
| change | .NET 11 | 16 of 64 | 61.9 to 68.8 | 59.6 to 67.9 | 256,000 | 1,631 to 2,232 |
| `main` | .NET 11 | 64 of 64 | 76.1 to 85.3 | 421.9 to 475.2 | 31,744,000 | 72,756,479 to 79,625,548 |
| change | .NET 11 | 64 of 64 | 86.2 to 90.1 | 87.3 to 91.9 | 1,024,000 | 19,872 to 23,942 |

On each thread a delivery with the limit set takes what it takes without it, at every part
behind: 87 to 95 ns against 83 to 113 with all 64 behind, where `main` took 383 to 475 against
76 to 85. The total is charged once for the 31 messages that wait for a subscriber in a round,
a thirty-first as often, and two charges in a hundred are tried again.

Without the limit the two sides run the same code, and with all 64 behind the change's
processes still lay 5 to 8 ns above those of `main` in this table. Two more processes of each
on .NET 11, in turn, gave 80.1 to 114.1 ns on `main` and 83.7 to 95.1 on the change: the
process again, not the code.

## 7. What costs nothing still costs nothing

**Without the option.** The send path reads the server's reference where it read it, and calls
nothing new. The benchmarks of a held write, with no limit set, in run 2 (nanoseconds for a
message, and the bytes allocated for one):

| Benchmark | Runtime | `main` | Change | Allocated, `main` | Allocated, change |
|---|---|---|---|---|---|
| `Burst_TrySend` | .NET 10 | 50.03 (0.26) | 50.25 (0.23) | 97 B | 97 B |
| `Burst_TrySend` | .NET 11 | 49.43 (0.20) | 49.37 (0.20) | 97 B | 97 B |
| `Burst_TrySend_WithIdentifier` | .NET 10 | 58.44 (0.29) | 58.96 (0.29) | 97 B | 97 B |
| `Burst_TrySend_WithIdentifier` | .NET 11 | 56.16 (0.21) | 56.20 (0.22) | 97 B | 97 B |
| `Burst_TrySend_WithLifetime` | .NET 10 | 54.31 (0.11) | 54.31 (0.32) | 97 B | 97 B |
| `Burst_TrySend_WithLifetime` | .NET 11 | 53.86 (0.13) | 54.09 (0.23) | 97 B | 97 B |
| `Burst_TrySend_WithProperties` | .NET 10 | 58.91 (1.11) | 57.89 (0.30) | 97 B | 97 B |
| `Burst_TrySend_WithProperties` | .NET 11 | 58.94 (0.26) | 58.66 (0.35) | 97 B | 97 B |
| `Pooled_TrySend` | .NET 10 | 46.11 (0.14) | 46.04 (0.26) | - | - |
| `Pooled_TrySend` | .NET 11 | 45.67 (0.24) | 45.68 (0.13) | - | - |
| `Pooled_TrySend_WithIdentifier` | .NET 10 | 54.36 (0.17) | 54.43 (0.32) | - | - |
| `Pooled_TrySend_WithIdentifier` | .NET 11 | 52.80 (0.13) | 52.74 (0.26) | - | - |
| `Pooled_TrySend_WithLifetime` | .NET 10 | 51.17 (0.80) | 50.49 (0.15) | - | - |
| `Pooled_TrySend_WithLifetime` | .NET 11 | 80.44 (0.44) | 50.40 (0.17) | - | - |
| `Pooled_TrySend_WithProperties` | .NET 10 | 54.37 (0.17) | 55.15 (0.39) | - | - |
| `Pooled_TrySend_WithProperties` | .NET 11 | 61.07 (0.91) | 60.82 (0.59) | - | - |

The same on both sides, to within a nanosecond, and nothing allocated that was not.
The one figure that stands apart is on `main`: `Pooled_TrySend_WithLifetime` on .NET 11, 80.44
against 50.40, the layout of that process.

**The connection object** takes 248 bytes on a 64-bit runtime, as on `main`. The new field
alone made it 256: the object's fields of less than eight bytes ended two bytes past a multiple
of eight with it. The client's Receive Maximum, at most 256, was kept in four bytes and is now
kept in two, which gives the two bytes back (116a937);
`Connection_ObjectItself_TakesNoMoreThanItDidBeforeItHeldCredit` holds the size there. Measured
as the bytes the thread allocates for an object of the type made without its constructor, the
second one, since the first costs the runtime allocations of its own.

**With the option, a message written at once** never reaches the counter, as before, and a
connection with nothing waiting holds no credit to look at. `FanOut_TrySend` and
`ContendedFanOut_TrySend`, in run 2:

| Benchmark | Runtime | `main`, without | `main`, with | Change, without | Change, with |
|---|---|---|---|---|---|
| `FanOut_TrySend` | .NET 10 | 39.68 (0.25) | 40.29 (0.11) | 39.42 (0.15) | 39.86 (0.33) |
| `FanOut_TrySend` | .NET 11 | 40.00 (0.11) | 39.99 (0.16) | 40.04 (0.21) | 40.02 (0.15) |
| `ContendedFanOut_TrySend` | .NET 10 | 14.60 (0.21) | 16.26 (0.71) | 14.28 (0.61) | 18.12 (1.28) |
| `ContendedFanOut_TrySend` | .NET 11 | 16.24 (0.51) | 16.82 (0.53) | 16.27 (0.49) | 22.17 (1.03) |

`FanOut_TrySend`, one thread, is the same on both sides. `ContendedFanOut_TrySend` with the
limit is 2 to 5 ns higher on the change (18.12 and 22.17 against 16.26 and 16.82), in the one
run that has it. No message of it waits, so none reaches the counter or a connection's credit
on either side; the last row of the probe in section 5 is that case on dedicated threads, the
limit off and on in one process, and shows no difference (54.3 to 65.7 and 56.6 to 61.4 ns on
.NET 10, 54.9 to 56.7 and 56.3 on .NET 11). The benchmark starts four threads for 60 µs of
work in each invocation, which is the kind section 3 found to measure the thread pool.

**With the option, one thread that queues:** `Held_TrySend` in section 5.

## 8. Under overload

`TotalLimitOverloadBenchmarks`: the total is at its limit of 64 KiB, filled by 1,024 or 4,096
small queues, and one message has to make room. The relief's first walk now reads one field
more for each connection, the credit, and near the limit finds none to take back. Run 2,
microseconds for the one message, and the bytes allocated for it:

| Benchmark | Queues | Runtime | `main` | Change | Allocated, `main` | Allocated, change |
|---|---|---|---|---|---|---|
| `TrySend_EvictsHalfTheQueues` | 1,024 | .NET 10 | 228.3 (14.4) | 251.9 (26.3) | 63408 B | 61048 B |
| `TrySend_EvictsHalfTheQueues` | 1,024 | .NET 11 | 314.8 (45.3) | 356.4 (70.2) | 89664 B | 89528 B |
| `TrySend_EvictsHalfTheQueues` | 4,096 | .NET 10 | 467.2 (129.5) | 553.0 (181.2) | 261040 B | 217432 B |
| `TrySend_EvictsHalfTheQueues` | 4,096 | .NET 11 | 715.2 (261.4) | 675.0 (292.2) | 264072 B | 203304 B |
| `TrySend_EvictsTheOneLargeQueue` | 1,024 | .NET 10 | 28.88 (3.33) | 27.48 (2.75) | 776 B | 776 B |
| `TrySend_EvictsTheOneLargeQueue` | 1,024 | .NET 11 | 25.95 (2.71) | 24.52 (2.11) | 776 B | 776 B |
| `TrySend_EvictsTheOneLargeQueue` | 4,096 | .NET 10 | 56.15 (8.36) | 60.41 (10.44) | 776 B | 776 B |
| `TrySend_EvictsTheOneLargeQueue` | 4,096 | .NET 11 | 55.53 (5.50) | 57.40 (6.34) | 776 B | 776 B |
| `TrySend_EvictsTwoOfTheQueues` | 1,024 | .NET 10 | 69.65 (8.94) | 60.78 (6.37) | 856 B | 856 B |
| `TrySend_EvictsTwoOfTheQueues` | 1,024 | .NET 11 | 51.93 (4.32) | 52.80 (3.62) | 856 B | 856 B |
| `TrySend_EvictsTwoOfTheQueues` | 4,096 | .NET 10 | 183.6 (39.9) | 184.1 (42.8) | 856 B | 856 B |
| `TrySend_EvictsTwoOfTheQueues` | 4,096 | .NET 11 | 172.0 (48.2) | 191.3 (52.0) | 856 B | 856 B |

Every pair lies within its deviations, which are large here, as they were in the report of
the eviction outside the relief lock. The bytes allocated when half the queues are evicted are
those of the evictions' own work on other threads, which BenchmarkDotNet counts with the
message's; they differ between the runtimes on `main` as much as between the sides, and where
one or two queues are evicted they are equal to the byte.

The benchmark fills its queues from an empty server, so on the change its setup meets the
credit the first queues took: the first three take a chunk each, which fills the total before
the queues do, and the reliefs on the way give that credit back and evict nobody. The setup's
check that every message is taken, and the count of the connections the measured message
evicts, are as they were.

## 9. After the review

b0c1889 answers the review of the pull request. A thread that records that the total has
become scarce, or no longer is, reads the total again behind a full barrier and records what it
reads; what a connection gives back is added and released as a 64-bit figure; and the credit
leaves the total before the connection's field is lowered. The first is on the path of a change
of the flag only, the others are the same instructions on a 64-bit runtime. The benchmarks of
section 5 on that commit, 18:42 to 18:47, `--filter "*TotalLimitBenchmarks.*Held*"`:

| Benchmark | Runtime | Without the limit | With the limit |
|---|---|---|---|
| `ContendedHeld_TrySend` | .NET 10 | 15.41 (0.32) | 21.67 (2.28) |
| `ContendedHeld_TrySend` | .NET 11 | 18.89 (1.01) | 21.59 (1.26) |
| `Held_TrySend` | .NET 10 | 46.11 (0.34) | 46.76 (0.21) |
| `Held_TrySend` | .NET 11 | 45.81 (0.63) | 46.39 (0.18) |

Where f867e14 was: 19 to 24 ns with the limit for the four threads, 46.0 to 47.1 for the one.
The broadcast, the overload and the probes were not run again.

## 10. What is left

- **A burst that is shorter than a chunk still costs two atomic operations,** one when the
  first message of the burst waits and one when the queue has drained. With every connection
  behind and a batch of 63 messages waiting for each, that is the 5 to 20 ns for a message the
  probe of section 5 still shows; in the broadcast, where a subscriber's 31 messages are a
  smaller part of what a thread does, nothing of it can be told from the noise.
- **A client that is one message behind** takes credit for each message and gives it back with
  each, as on `main` (the design, section 10).
- **The broadcast benchmark is noisy on this machine** even with 8 rounds in an invocation:
  a run can lie several nanoseconds above another, and a case now and then at a multiple of
  its figure (section 3). So is every benchmark here that starts threads for an invocation.
  The differences this report relies on are far larger; a difference of a few nanoseconds in
  one of them is not to be believed without the probe.
