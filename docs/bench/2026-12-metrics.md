# What the server's metrics cost

Issue #39 gives the server metrics ([the design](../specs/2026-12-16-metrics-design.md)). Its
section 9.2 asks what they cost: a message with nobody listening and with a listener, one sweep of
12,000 connections, an idle connection, and whether section 3, which chose cells per core over
`Counter<long>`, holds in the server's own path. This report holds the measurements. Two of its
limits were missed as first set and changed by the owner after the results were seen; both are
given here beside the limits that replaced them.

## 1. Summary

| Limit (design 9.2) | Figure | 95 % interval | Verdict |
|---|---|---|---|
| No listener, a message on one thread: **at most 1 ns more** (the first limit) | Up to +2.68 ns (12 processes a side) | Section 4 | **Missed**: 3 of 8 cases failed the rule fixed before the run |
| No listener, a message on one thread: **at most 5 ns more** (set by the owner after seeing the above, [10.5](../specs/2026-12-16-metrics-design.md#10-decided-by-the-owner-2026-12-16)) | +0.06 to +2.68 ns | Section 4 | **Passes**, all 8 cases |
| A listener, a message on one thread: at most 10 ns more | +2.13 to +9.87 ns (4264379, 12 processes a side). `FanOut_TrySend` on .NET 10: +9.87, 0.13 ns under the limit | [+7.13, +10.12] for that case, reaching over 10 ns; the rest within [+2.00, +9.27] | **Passes**, all 8 cases; the .NET 10 `FanOut_TrySend` narrowly |
| Four threads, with and without a listener | Reported, no limit | Sections 4 and 5 | Not decided: the intervals are 3.6 to 30 ns wide, and every one holds 0 |
| One sweep of 12,000, no listener: no change (at most 5 % more) | ×0.996 and ×0.999, the scan; 3.6 to 4.2 ns a sweep outside it (section 7) | [0.957, 1.005] and [0.992, 1.004] | **Passes** |
| One sweep of 12,000, a listener: **at most a tenth more** (the first limit) | ×1.370 and ×1.359 | [1.320, 1.379] and [1.350, 1.376] | **Missed** |
| One sweep of 12,000, a listener: **at most 5 ns more for each connection, 60 µs** (set by the owner after seeing the above, [10.6](../specs/2026-12-16-metrics-design.md#10-decided-by-the-owner-2026-12-16)) | +43.4 µs (3.62 ns) and +41.6 µs (3.46 ns), the scan; 3.6 to 4.2 ns a sweep outside it (section 7) | [+39.0, +44.4] and [+40.6, +43.4] µs | **Passes** |
| An idle connection: no change | −14 to −56 bytes, with a listener −66 to +5 | Section 7 | No change shown |
| `Counter<long>` in the server's path: does section 3 hold? | With OpenTelemetry: +133 to +188 ns for a message on four threads | All above 0 | **It holds** |

The sweep's figures are .NET 10 then .NET 11. Every interval is a bootstrap 95 % percentile interval:
10,000 resamples, the processes of each side resampled by themselves, seed 9.

- **The product code measured is d7580f9's**: no product code changed after it. The no-listener figures of
  1 and 5 ns are d7580f9's own. The listener's figures of section 5, the four threads with a listener and the
  idle connection of Task 9b came from a copy with the counting out of line,
  `[MethodImpl(MethodImplOptions.NoInlining)]` on `TrafficCells.Add`. That copy compiled to the same tier-1
  code as d7580f9 in every hot method, to within 8 bytes, **without a listener**: that is where the two were
  shown equal. With a listener the counting runs, and the JIT may inline `Add` in d7580f9, which the copy
  forbids; that was not looked at. So the copy's listener figures describe the copy, not the code that ships.
  Measured beside d7580f9 in the same rounds without a listener, the copy still differed from it by up to
  2.4 ns (section 4): that much is the noise of this machine.
- **Without a listener a message costs up to a few nanoseconds.** Each count adds a check of five dependent
  loads and two branches, about 70 bytes of code to its method.
- **With a listener, 2.1 to 9.9 ns for a message on one thread** (run L, the code that ships). All 8 cases
  pass 10 ns, but `FanOut_TrySend` on .NET 10 only just: +9.87 ns, 0.13 ns under the limit, with an
  interval of [+7.13, +10.12] that reaches over it; `HeldWrite.Pooled_TrySend` on .NET 10 is +8.83. A pass
  this narrow shows that the limit was met in this run, not that there is room under it. On .NET 11 the
  same two cases cost +5.01 and +4.61. The copy with the counting out of line had cost 2 to 8 ns.
- **A sweep of 12,000 connections takes about 0.12 ms back to back,** the same without a listener, and about
  42 µs more with one. That is 3.5 ns for each connection, once every 2 seconds. These figures time the scan; the
  sweep's number and the publication of its sums around it add about 4 ns a sweep (section 7).
- **`Counter<long>`, with OpenTelemetry 1.20.1 listening,** costs 133 to 188 ns more for a message on four
  threads than the cells, and 17 to 35 ns more on one. Section 3 measured 287 to 378 ns for two such counters
  in a loop that did nothing else. With a listener that does nothing, `Counter<long>` is 1 to 8.6 ns cheaper on
  one thread, since nothing shared is written then.
- **Two hosts in one process each export only their own numbers with the view of 5.1;** without it each
  exports the other's too, as 5.1 says.

## 2. What was measured

On one machine: Windows 11 Pro on arm64, a virtual machine on Apple Silicon with 10 logical processors and
32 GB, which others may use; the JIT reports the target as `armv8.0-a`, without LSE atomics. .NET SDK
11.0.101 for every build (`dotnet --version`); the runtimes 10.0.16 and 11.0.1; BenchmarkDotNet 0.15.8;
Release builds. All on 2026-12-17, but for run L, which ended at 01:02 on 2026-12-18.

**The commits.** "Before" is 99ff9ce, the branch before any metrics, with `ReceivePublishBenchmarks`
(Task 1). "After" is d7580f9, the metrics and the benchmarks' listener (Task 9); the commits after it change
only the benchmarks (1e1d536, 8cb1c71, 4264379) and documents. Up to run L, after's two
`ReceivePublishBenchmarks` cases on one thread had one more statement in their timed body than before's: an
add of 64 to a field for each batch of 64 messages, which 4264379 took out; the contended case had the same
add once for each invocation of 16,384 messages, in the first run's four-thread figures. Run L has it out on
both sides:
before is 99ff9ce with a patch, not committed, that gives `ReceivePublishBenchmarks` after's shape (the same
timed bodies, the same checks outside them, no listener). For the sweep, "before" is 99ff9ce with the
change of 1e1d536 and 8cb1c71 to `bench/MqttWire.Bench` applied and not committed, and "after" is 8cb1c71.
Each side was built and run from a detached worktree of its own outside the repository, with the command
run from inside it.

**The processes are the unit.** Inside one process a benchmark is steady, often to a tenth of a
nanosecond; between processes the same build jumps by 4 to 45 ns now and then (section 6). So every figure
is a median over processes, run in turns, one process of each side at a time, with the order rotated.

| Run | When | What | Processes |
|---|---|---|---|
| First (Task 9) | 04:59 to 07:20 | Before and d7580f9, with and without the listener, every case; default job | 6 a side and case |
| Second (Task 9b, step C) | 10:59 to 13:52 | No listener: before, d7580f9, the copy with the counting out of line, and a yardstick with a plain flag; two filters; `--warmupCount 8 --iterationCount 10` | 12 a side and case |
| Listener (Task 9b, step D) | 13:52 to 15:40 | The copy with and without the listener, every case; before, the one-thread cases | 12 a side; before 6 |
| Idle (Task 9b) | 15:41 to 16:19 | The idle benchmark: before, the copy, the copy with `--metrics` | 3 a side and runtime |
| Spaced sweeps (1e1d536) | 16:34 to 16:55 | The idle benchmark, one round, then stopped (section 3) | 1 a side and runtime |
| Pilots | 17:00 to 18:39 | Four ways of timing the sweep, "after" only | 3 or 5 a runtime |
| Sweep (8cb1c71) | 18:40 to 21:10 | The idle benchmark: before, after, after with `--metrics`; 8 rounds | 8 a side and runtime |
| `Counter<long>`, no-op listener | 21:11 to 22:26 | The cells against `Counter<long>`, with the benchmarks' `MeterListener` | 12 a side and case |
| `Counter<long>`, OpenTelemetry | 22:39 to 23:15 | The same with OpenTelemetry 1.20.1 as the listener | 6 a side and case |
| L (4264379) | 23:38 to 01:02 | Before (with the patch above) and 4264379 with the listener, the one-thread cases; two filters | 12 a side and case |

Every process that was started is counted; none failed, and none was left out, but for the spaced sweeps,
stopped during the first process of their second round, which gave no figure (section 3). Before and after
each run a snapshot of the processor took 10 seconds: 519 snapshots up to run L, with a median of 4.3 % of the
10 processors; run L's 96 had a median of 2.8 % and a highest of 13.7 %, none with a compiler or a test host.
A snapshot shows the 10 seconds it took: a compile that began and ended between two snapshots is not seen.
Up to run L, 18 were over 25 % or showed a compiler or a test host with CPU time:

| When | Snapshot | What it touches |
|---|---|---|
| 21:48:42 | 79.3 %, with a C# compiler (csc) at 37.6 CPU seconds in the 10 s | After round 6 of the no-op listener run (K), whose last process, the cells', had ended 11 s before; the compile may have begun during it |
| 21:48:54 | 50.4 % | Before round 7 of K, the cells' process |
| 21:10:54 | 58.8 % | After round 8 of the sweep, "before" on .NET 10, the slowest process of that side (140.4 µs) |
| 16:34 to 16:43 | 32.9 to 54.3 %, VBCSCompiler at 5.1 CPU seconds in the last | The spaced sweeps' one round (section 3), 7 snapshots, dropped with that method |
| 17:29, 17:34 | 27.5 and 32.4 % | Two pilots of the sweep's method, "after" only |
| 18:10 | 8.0 %, VBCSCompiler at 0.7 CPU seconds | A pilot of the sweep's method |
| 11:02 to 12:44 | 26.6 to 45.5 % | 5 of the 96 runs of the second run (step C) |

The compile of 21:48 was another program's on this machine: none of this work built anything then, and its
source is not known. Without rounds 6 and 7 of K (10 processes a side), the cells' `FanOut_TrySend` median is
50.53 and 45.61 ns, and `Counter<long>` minus the cells −8.75 ns [−10.72, −7.62] and −2.37 [−5.42, +2.99]
on one thread for `FanOut_TrySend`, −0.87 [−1.89, −0.37] and −1.79 [−2.53, −1.43] for `Receive_PublishQoS0`;
on four threads +2.44 [−23.96, +21.28] and +5.78 [−21.24, +25.20] for `ContendedFanOut_TrySend`, −1.45
[−11.44, +12.58] and +1.59 [−10.81, +10.16] for `ContendedReceive_PublishQoS0`. Only the .NET 11
`FanOut_TrySend` interval changes in kind: with every round it lay below 0, without the two it holds 0.
Without round 8 of the sweep (7 processes a side), before's idle median on .NET 10 is 117.4 µs, the ratio without a listener 0.995
[0.961, 1.002] and with one 1.369 [1.325, 1.378], the difference +43.3 µs [+39.4, +44.3]: the verdicts stand.
All the runs and their figures are kept.

The commands, from inside each worktree, each microbenchmark with `-c Release -f net10.0 --project
bench/MqttWire.Microbench -- --both-runtimes --filter <filters>`:

| Run | Filters | Job |
|---|---|---|
| First | `*TotalLimitBenchmarks*FanOut*` `*HeldWriteBenchmarks.Pooled_TrySend` `*ReceivePublishBenchmarks*` | Default |
| Second, filter 1 (odd rounds) | `*TotalLimitBenchmarks.FanOut_TrySend(TotalLimit: False, Listener: False)` `*HeldWriteBenchmarks.Pooled_TrySend(Listener: False)` `*ReceivePublishBenchmarks.Receive_PublishQoS0(Listener: False)` `*ReceivePublishBenchmarks.Receive_OnePublishPerRead(Listener: False)`; before without the `Listener: False` | `--warmupCount 8 --iterationCount 10` |
| Second, filter 2 (even rounds) | The same, one class to an invocation: the first; the second; the last two | The same |
| Listener (step D) | The copy: `*TotalLimitBenchmarks.FanOut_TrySend(TotalLimit: False, *` `*HeldWriteBenchmarks.Pooled_TrySend(*` `*ReceivePublishBenchmarks.Receive_PublishQoS0(*` `*ReceivePublishBenchmarks.Receive_OnePublishPerRead(*` `*TotalLimitBenchmarks.ContendedFanOut_TrySend(TotalLimit: False, *` `*ReceivePublishBenchmarks.ContendedReceive_PublishQoS0(*`; before: the first four without `, *` and `(*` | The same |
| K and OpenTelemetry | `*TotalLimitBenchmarks.FanOut_TrySend(TotalLimit: False, Listener: True)` `*TotalLimitBenchmarks.ContendedFanOut_TrySend(TotalLimit: False, Listener: True)` `*ReceivePublishBenchmarks.Receive_PublishQoS0(Listener: True)` `*ReceivePublishBenchmarks.ContendedReceive_PublishQoS0(Listener: True)` | The same |
| L, filters 1 and 2 | As the second run's, with `Listener: True` on after's side | The same |

The idle benchmark:

```
dotnet run -c Release -f net10.0 --project bench/MqttWire.Bench -- run --large 12000
dotnet run -c Release -f net10.0 --project bench/MqttWire.Bench -- run --large 12000 --metrics
```

and the same two with `-f net11.0`.

**The units.** Every microbenchmark divides its time by the messages. The contended ones,
`ContendedFanOut_TrySend` and `ContendedReceive_PublishQoS0`, run four threads at once and divide the
elapsed time by the messages of all four. A message on its own thread costs four times such a figure,
and four times a difference: that is the unit given for four threads here.

## 3. How the sweep came to be timed

The idle benchmark used to report the last sweep of the server's timer: one sample, which spread from
0.6 to 7.3 ms for one build. 1e1d536 timed 300 sweeps about 20 ms apart, after 100 to warm up, with the
timer held back so that no sweep of its own could be taken for one of them. After one round its
process medians at 12,000 idle were 425 to 2,072 µs, and inside one process the sweeps ranged from
155 µs to 13.7 ms, on every side alike:

| Runtime | Before | After | After with `--metrics` |
|---|---|---|---|
| .NET 10 | 605 (168 to 13,708) | 425 (161 to 8,299) | 471 (185 to 5,743) |
| .NET 11 | 563 (192 to 5,992) | 2,072 (155 to 7,919) | 1,215 (260 to 4,485) |

Medians and ranges in µs, one process each. Each sweep after a pause starts on a core that has done other
work since, perhaps descheduled; eight rounds of that could not show 5 or 10 %. The method was changed
after this round, because of the spread and before any comparison. Pilots on "after" alone followed:

| Method | .NET 10 process medians (µs) | .NET 11 |
|---|---|---|
| 2,000 back to back after 500 | 108.6 to 129.8 | 107.1 to 209.1 |
| 20 blocks of 100, 500 ms apart, 50 untimed before each | 155.4 to 185.3 | 154.8 to 182.9 |
| 10 blocks of 1,000, 1 s apart, 200 untimed before each (3 processes) | 112.2 to 117.9 | 110.2 to 118.7 |
| **20 blocks of 1,000, 1 s apart, 200 untimed before each** | **116.5 to 120.3** | **114.8 to 118.2** |

The last, within about 3 % from end to end in 5 processes, was fixed and committed as 8cb1c71. 500 sweeps
warm up first; the figure of a process is the median of its 20 blocks' medians, at 12,000 connections. A
disturbance of a quarter of a second, which moved the median of 2,000 sweeps in a row, is outvoted by the
other blocks. The sweeps are timed after the heap of the state has been measured, and allocate nothing
(0 bytes in every run), so they cannot change a heap figure.

**A warm sweep is the stricter test** of what a change adds: the same work added is a larger share of a
sweep that takes 0.12 ms than of a cold one. The cold picture is the timer's last sweep, still reported:
at 12,000 idle its median was 3.2 to 4.6 ms on every side, from 0.7 to 7.9 ms.

## 4. No listener: a message

The first run (6 processes a side, the default job) did not pass 1 ns: the median differences of d7580f9
against before were up to +2.34 ns (`FanOut_TrySend`, .NET 10) and +1.83 (`Receive_OnePublishPerRead`,
.NET 11). The rule for the second run was fixed before it: a case passed when its median was at most
1 ns above before's with each of two filters, and slow processes were not more frequent than before's
(Fisher's exact test, p ≥ 0.05). 12 processes a side:

| Case | Runtime | Before | d7580f9 | d7580f9 − before | Under 1 ns | Under 5 ns |
|---|---|---|---|---|---|---|
| `HeldWrite.Pooled_TrySend` | .NET 10 | 46.84 | 47.33 | +0.49 [−1.20, +1.26] | pass | pass |
| | .NET 11 | 46.36 | 47.30 | +0.94 [−0.17, +6.29] | **fail** | pass |
| `Receive_OnePublishPerRead` | .NET 10 | 57.75 | 59.26 | +1.51 [−0.15, +4.55] | **fail** | pass |
| | .NET 11 | 54.83 | 57.50 | +2.68 [−0.88, +9.96] | **fail** | pass |
| `Receive_PublishQoS0` | .NET 10 | 20.92 | 21.59 | +0.66 [−0.44, +1.35] | pass | pass |
| | .NET 11 | 20.20 | 20.48 | +0.28 [+0.03, +0.98] | pass | pass |
| `FanOut_TrySend`, no limit | .NET 10 | 40.08 | 40.78 | +0.70 [+0.05, +1.01] | pass | pass |
| | .NET 11 | 40.92 | 40.98 | +0.06 [−1.57, +0.81] | pass | pass |

ns per message, medians over 12 processes. Under 1 ns is the verdict of the rule fixed before the run, which
judged each filter's median by itself (6 processes a side); the filters of the three that failed:

| Case | Runtime | Filter 1: d7580f9 − before | Over 1 ns by | Filter 2: d7580f9 − before | Over 1 ns by |
|---|---|---|---|---|---|
| `HeldWrite.Pooled_TrySend` | .NET 11 | +1.16 | 0.16 | +1.93 | 0.93 |
| `Receive_OnePublishPerRead` | .NET 10 | +0.67 | | +3.23 | 2.23 |
| | .NET 11 | +0.30 | | +6.83 | 5.83 |

No case failed by its slow processes (Fisher's p 0.158 and above). Under 5 ns is
the limit the owner set afterwards ([9.2](../specs/2026-12-16-metrics-design.md#92-measurement)): the
median over all processes of a side. Every case passes it, and it is the stated rule; the upper ends of
two intervals go over 5 ns, which the rule does not ask about. In this run d7580f9's two
`ReceivePublishBenchmarks` cases had one statement more in their timed body than before's: a field's add
of 64 for each batch of 64 messages (section 2). Their differences include it.

- **The copy with the counting out of line** ran in the same rounds: its median differences from before were
  0.00 to +0.97 ns, and it differed from d7580f9 by up to 2.41 ns (`Receive_OnePublishPerRead`, .NET 11), with
  the same machine code. **A plain flag** in place of the instrument's `Enabled`, two loads fewer, did no
  better: +2.14 ns on that case. Neither changed the design.
- **The filter moves a figure by about 4.6 ns.** In the listener's run, with a third set of filters, the
  copy without a listener ran `Receive_OnePublishPerRead` on .NET 11 at 59.07 ns against 54.47 for before:
  +4.60 [+0.61, +6.43]. In the second run the same build took 55.10. Which benchmarks share the generated
  program changes this case by that much; why is not known.
- **Four threads, no listener.** Before and d7580f9 were run side by side only in the first run, 6
  processes a side. A message on its own thread: `ContendedFanOut_TrySend` +8.00 ns [−7.74, +21.94] on
  .NET 10 and +5.94 [−0.08, +21.48] on .NET 11; `ContendedReceive_PublishQoS0` +0.94 [−1.09, +2.54] and
  +1.86 [−9.69, +12.85]. Both medians of `ContendedFanOut_TrySend` are above 5 ns, and neither is decided:
  before alone spread from 12.4 to 20.4 ns a figure there. The design reports four threads without a limit.

## 5. A listener: a message

The listener is a `MeterListener` that enables every instrument of the server's meter and does nothing
with a measurement.

**The code that ships, run L.** The rule was written to the run's notes at 23:37:22, before its first
process: by the medians over the 12 processes, at most 10 ns more than before passes, more fails; the
bootstrap interval is given, and where it reaches over 10 ns the row says so; no rounds are added
afterwards. After is 4264379 with the listener (`Listener: True`). Before is 99ff9ce with a patch, not
committed, that gives `ReceivePublishBenchmarks` the shape of 4264379's: the same timed bodies and the same
checks outside them. 12 rounds: odd rounds ran the four cases in one invocation (filter 1), even rounds
each class in its own invocation, the sides interleaved class by class (filter 2); before went first in
rounds 1, 2, 5, 6, 9 and 10, after in the others. 192 processes, none missing, every case 0 B allocated.

| Case | Runtime | Before | 4264379, listener | Difference | 95 % interval | Verdict |
|---|---|---|---|---|---|---|
| `HeldWrite.Pooled_TrySend` | .NET 10 | 46.30 | 55.14 | +8.83 | [+6.56, +9.27] | Passes |
| | .NET 11 | 45.92 | 50.53 | +4.61 | [+4.39, +4.81] | Passes |
| `Receive_OnePublishPerRead` | .NET 10 | 57.50 | 65.06 | +7.56 | [+7.11, +8.19] | Passes |
| | .NET 11 | 53.92 | 60.47 | +6.55 | [+5.75, +7.02] | Passes |
| `Receive_PublishQoS0` | .NET 10 | 20.27 | 22.57 | +2.30 | [+2.08, +2.37] | Passes |
| | .NET 11 | 20.09 | 22.23 | +2.13 | [+2.00, +2.41] | Passes |
| `FanOut_TrySend`, no limit | .NET 10 | 39.99 | 49.86 | +9.87, 0.13 under the limit | [+7.13, +10.12]: **reaches over 10 ns** | Passes, narrowly |
| | .NET 11 | 40.16 | 45.16 | +5.01 | [+4.67, +5.22] | Passes |

ns per message, medians over 12 processes. Every case passes the rule. Two .NET 10 cases are near the
limit, and their after side is in two groups: `FanOut_TrySend` had 3 processes at 44.6 to 44.8 ns, 8 at
49.4 to 50.6 and one at 56.40; `HeldWrite.Pooled_TrySend` 3 at 50.4 to 51.0, 8 at 54.9 to 56.1 and one
at 63.38. Before's processes on those cases lay within 39.5 to 40.4 and 46.0 to 49.8. The median falls in
the larger group, so the difference is that group's; the cause of the two groups is not shown. On .NET 11
the same two cases cost +5.01 and +4.61, without two such groups (one process of `FanOut_TrySend` at
57.69). A pass this narrow shows that the limit was met in this run, not that there is room under it. The
difference by each filter alone (6 processes a side) is within 0.41 ns of the other filter's in every case;
for `FanOut_TrySend` on .NET 10 it is +9.71 and +9.86.

**The copy with the counting out of line,** step D: 12 processes against before's 6. These figures describe
the copy: it was shown to compile like d7580f9 only without a listener (section 1). d7580f9 itself, with
the listener, ran `FanOut_TrySend` on .NET 10 at a median of 49.47 ns in the first run and 50.44 in K,
against the copy's 43.89 here and before's 40.08 to 40.26 in the second run and here.

| Case | .NET 10 | .NET 11 |
|---|---|---|
| `HeldWrite.Pooled_TrySend` | +3.10 [+2.37, +3.71] | +4.49 [+2.83, +5.10] |
| `Receive_OnePublishPerRead` | +8.02 [+6.12, +9.43] | +8.17 [+6.12, +9.93] |
| `Receive_PublishQoS0` | +2.06 [+1.42, +3.01] | +2.75 [+1.92, +3.46] |
| `FanOut_TrySend`, no limit | +3.63 [+2.19, +4.95] | +4.14 [−1.38, +8.52] |

ns per message, the copy with the listener minus before, medians: the copy's. Against run L's differences
they are 5.73 and 6.24 ns lower on .NET 10 for `HeldWrite.Pooled_TrySend` and `FanOut_TrySend`, and from
0.87 ns lower to 1.62 higher in the other six. The first run gave +2.47 to +9.12 for d7580f9 itself, 6
pairs. The verdict on the limit is run L's.

**Four threads.** What the listener costs a message on its own thread, listener minus no listener, both of
the copy, 12 processes each; against the same on one thread:

| Case | Runtime | Four threads | One thread | Difference |
|---|---|---|---|---|
| `ContendedFanOut_TrySend` | .NET 10 | +5.74 [−2.78, +20.34] | +3.31 | +2.43 [−6.41, +17.06] |
| | .NET 11 | −1.56 [−8.88, +11.74] | +3.72 | −5.28 [−13.69, +8.33] |
| `ContendedReceive_PublishQoS0` | .NET 10 | +2.32 [−7.47, +6.84] | +2.20 | +0.12 [−10.07, +4.47] |
| | .NET 11 | +0.91 [−1.80, +5.95] | +2.79 | −1.88 [−4.74, +3.14] |

None is decided: whether the listener costs more on four threads than on one is not shown. The first
limit asked for that; the owner dropped it (10.5). The listener's cost on four threads against before is
not shown either: before ran its contended cases in the first run only, beside d7580f9's.

## 6. The jumps between processes

Some processes run a case 4 to 45 ns slower than the others of their side, steadily from their first
iteration to their last. Before has them too: 102.08 ns against a median of 57.75 for
`Receive_OnePublishPerRead` on .NET 10, 58.32 against 46.36 for `Pooled_TrySend` on .NET 11, 31.55 against
20.92 for `Receive_PublishQoS0`. In the second run, slow processes (more than 3 ns above their side's median)
were 5 for before, 10 for d7580f9, 2 for the copy and 10 for the plain flag, of 96 processes each; none of these differs from
before's by more than chance (Fisher, smallest p 0.158). The copy and d7580f9 have the same machine code.
The cause is not known; code layout and tiering are guesses, not shown.

## 7. The sweep and an idle connection

Timed with 8cb1c71's method, 8 processes a side and runtime, interleaved, the order rotated each round:

| Runtime | State | Before | After | After with `--metrics` | Ratio, no listener | Ratio, listener | Listener − before |
|---|---|---|---|---|---|---|---|
| .NET 10 | Idle | 117.5 | 116.9 | 160.8 | 0.996 [0.957, 1.005] | 1.370 [1.320, 1.379] | +43.4 µs [+39.0, +44.4], 3.62 ns a connection |
| | After activity | 116.9 | 116.8 | 161.2 | 1.000 [0.967, 1.007] | 1.379 [1.330, 1.414] | +44.3 µs [+40.0, +48.4], 3.70 ns |
| .NET 11 | Idle | 115.7 | 115.6 | 157.2 | 0.999 [0.992, 1.004] | 1.359 [1.350, 1.376] | +41.6 µs [+40.6, +43.4], 3.46 ns |
| | After activity | 116.2 | 115.4 | 156.9 | 0.993 [0.986, 1.002] | 1.350 [1.345, 1.363] | +40.7 µs [+40.1, +41.8], 3.39 ns |

Medians over the processes, µs, at 12,000 connections. The rule was fixed before the run: idle, without a
listener at most 5 % more (what "no change" is taken to mean), with one at most 10 % more; it passes when
the whole interval is within the limit, fails when the whole interval is over it. No listener passes. The
listener missed a tenth on both runtimes. The owner then set 5 ns for each connection, 60 µs for the
12,000 (10.6), which it passes. The states after activity are given, not judged. The difference without a
listener was −0.5 µs [−5.2, +0.6] and −0.1 µs [−0.9, +0.5] idle. With a listener the sweep reads each Active
connection's state, its waiting messages and its queued bytes: about 3.5 ns more for a connection.

**What these figures leave out.** The sweep records its time between two readings of the clock
(`LastSweepTicks`), and the benchmark reads that. Before the first reading a sweep with metrics takes its
number (`BeginSweep`, an interlocked increment); after the second it publishes its sums under a small lock,
or forgets them when nobody listens (`PublishQueues`, `ForgetQueues`). Neither is in the figures above, on
either side; before does neither. `SweepPublicationBenchmarks` measures the two together, once a sweep
whatever the number of connections: two runs of BenchmarkDotNet's default job on each runtime, on
2026-12-18, with the product code of 6cc5344 for these methods. 0 bytes allocated in every case.

| Runtime | No listener: `BeginSweep`, `ForgetQueues` | A listener: `BeginSweep`, `PublishQueues` |
|---|---|---|
| .NET 10 | 3.745 and 3.619 ns | 3.709 and 3.640 ns |
| .NET 11 | 4.222 and 4.169 ns | 4.219 and 4.160 ns |

They run back to back there, so what they touch stays in the cache; after a scan of 12,000 connections it may
not. Even a hundred times as much, 0.4 µs, would be 0.03 ns for each of the 12,000 connections and 0.3 % of a
sweep of 0.12 ms: neither verdict above changes. The idle benchmark goes on timing the scan alone, which is
what `LastSweepTicks` reports.

The process medians ranged 116.2 to 140.4 µs for before on .NET 10 (the 140.4 is round 8's, section 2), 115.0
to 119.7 after, 160.3 to 162.0 with `--metrics`; on .NET 11 113.5 to 117.2, 114.8 to 116.0 and 156.2 to 166.1.

**An idle connection,** bytes above the floor (the benchmark's row "1. MqttWire, idle"), medians:

| Runtime | Session | Before | After | After with `--metrics` |
|---|---|---|---|---|
| .NET 10 | The sweep, 8 runs | 602 (592 to 653) | 588 (535 to 606) | 608 (572 to 619) |
| | Task 9b, 3 runs, the copy as after | 597 (581 to 598) | 584 (577 to 587) | 611 (576 to 662) |
| | Spaced sweeps, 1 run | 624 | 625 | 522 |
| .NET 11 | The sweep, 8 runs | 716 (568 to 779) | 660 (580 to 757) | 650 (592 to 721) |
| | Task 9b, 3 runs | 695 (556 to 698) | 664 (661 to 742) | 666 (659 to 667) |
| | Spaced sweeps, 1 run | 600 | 636 | 660 |

The differences from before, bytes:

| Runtime | Runs | After − before | With `--metrics` − before |
|---|---|---|---|
| .NET 10 | The sweep's 8 | −14 [−34, +1] | +5 [−26, +16] |
| | All 12 of each side | −13 [−26, −2] | +8 [−25, +16] |
| .NET 11 | The sweep's 8 | −56 [−124, +70] | −66 [−123, +56] |
| | All 12 of each side | −34 [−76, +72] | −38 [−78, +68] |

No growth is shown, as the design expects: the metrics add nothing to a connection. The idle
target of the benchmark, floor + 1,024 bytes, was met in every run.

## 8. `Counter<long>` in the server's path

A throwaway build replaced the bodies of the four counting methods with `Counter<long>.Add`, a counter
for messages and one for bytes, each with its direction tag; the cells were left unused. Both sides had the
listener, in the four cases below, both runtimes, interleaved, the order alternating. The figure is
`Counter<long>` minus the cells, ns per message on its own thread (×4 for four threads), medians.

**With the benchmarks' listener,** which does nothing with a measurement (12 processes a side):

| Case | .NET 10 | .NET 11 |
|---|---|---|
| `FanOut_TrySend`, one thread | −8.61 [−10.07, −7.38] | −3.69 [−5.50, −1.87] |
| `ContendedFanOut_TrySend`, four threads | −2.04 [−23.24, +19.98] | −5.32 [−24.32, +21.92] |
| `Receive_PublishQoS0`, one thread | −1.04 [−2.02, −0.66] | −2.02 [−3.19, −1.54] |
| `ContendedReceive_PublishQoS0`, four threads | −0.83 [−11.55, +10.53] | −1.51 [−11.20, +7.40] |

**With OpenTelemetry 1.20.1 as the listener** (6 processes a side): a `MeterProvider` that listens to
`MqttWire.Server` with the view of 5.1, and the in-memory exporter, as in section 3's program. Its reader
collects only when asked, once, at the benchmark's cleanup, after every timed iteration. That collection
proved it listened: in every process the received messages it collected equalled the handler's own count,
and the bytes sent equalled what the links were given. The four threads of a contended benchmark share one
server, so one instrument. The rule was fixed before the run: section 3 holds in the server's path when the
whole interval of a contended case is above 0, does not hold when it is below 0.

| Case | .NET 10 | .NET 11 | |
|---|---|---|---|
| `FanOut_TrySend`, one thread | +33.33 [+32.23, +36.83] | +35.07 [+34.27, +36.13] | |
| `ContendedFanOut_TrySend`, four threads | +188.32 [+169.00, +230.14] | +183.86 [+166.96, +211.90] | holds |
| `Receive_PublishQoS0`, one thread | +16.97 [+15.28, +18.89] | +17.51 [+16.28, +18.47] | |
| `ContendedReceive_PublishQoS0`, four threads | +133.00 [+126.24, +152.66] | +139.89 [+132.80, +155.28] | holds |

The cells, d7580f9 with a listener, took 22.2 to 23.4 ns for `Receive_PublishQoS0` under the two
listeners, and 45.0 to 50.4 for `FanOut_TrySend`: 50.44 under the no-op listener on .NET 10, about 10 ns
above before's 40.1 to 40.3 without one (section 5). With OpenTelemetry, `Counter<long>` took 67.8 to 68.2 ns a figure for
`ContendedFanOut_TrySend` against 21.2 to 21.9 for the cells.

**What each run shows.** Section 3's loop, two `Counter<long>` with OpenTelemetry listening, cost 287 to
378 ns for a message on four threads; in the server's path the difference is 133 to 188 ns, as the path
does other work between two counts. The cost is the listener's: OpenTelemetry adds every measurement to
one shared point. With a listener that does nothing, `Counter<long>` writes nothing shared and is 1 to
8.6 ns cheaper than a cell on one thread, the processor's number and an atomic add, and on four threads
no difference is shown. So the first run shows what the cells cost against a counter nobody aggregates; it
cannot show what a host with OpenTelemetry pays. The second shows that, for one exporter and one version.

## 9. Two hosts in one process

A throwaway program, outside the repository, with OpenTelemetry 1.20.1: two hosts built with
`AddMqttWireServer`, each with a provider of its own and the in-memory exporter. Host A had 1 connection
open, 1 ended and 5 messages received; host B 2 open, 3 ended and 100 received. Without the view of 5.1
both exported 2 open connections, 100 messages and 1,736 bytes received, B's values, and 4 ended
connections in `mqttwire.server.connection.duration`, the sum of both. With it A exported 1, 1, 5 and 134
bytes, and B 2, 3, 100 and 1,736 bytes: each its own. The same on .NET 10 and .NET 11, as 5.1 says.

## 10. What this does not show

- **Linux and x64.** Everything ran on one arm64 virtual machine under Windows. The cells' atomic add
  and the processor's number may cost otherwise elsewhere, and CI does not measure.
- **The listener's cost on four threads against before,** and whether it is more than on one thread
  (section 5); and the no-listener medians of `ContendedFanOut_TrySend`, +8.0 and +5.9 ns for a message on
  its thread, above 5 ns and undecided, from 6 processes a side (section 4).
- **The cause of the jumps between processes** (section 6), of the 4.6 ns that the filter moves a case, and
  of the two groups of processes in run L on .NET 10 (section 5).
- **Room under the listener's limit** on .NET 10: `FanOut_TrySend` passed by 0.13 ns (section 5).
- **OpenTelemetry's cost** beyond one version and one exporter, or with more tags; and `Counter<long>` with a
  listener that aggregates in another way.
- **The cold sweep.** The sweep was judged warm; the timer's own sweep, once every 2 seconds on a cold
  core, takes milliseconds and spreads too widely to judge.
- **A host's real load:** the benchmarks feed and drain in memory, without sockets.
