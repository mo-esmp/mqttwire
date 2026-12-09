# What the limits across connections cost

Issue #40 adds two server-wide limits, `MaxConnections` and `MaxTotalOutgoingBytes`, both off by
default ([the design](../specs/2026-12-07-limits-across-connections-design.md)). The design asks
that they cost nothing when off and that the shared counter of `MaxTotalOutgoingBytes` add no
contention to the hot path. This report measures both: the send path before and after the change
with no limit set, and the send path with and without `MaxTotalOutgoingBytes` after it. Section 6
measures what the review of the pull request changed: the relief past the cap under overload,
and the charge made as one compare-exchange. Section 7 measures the relief that looks for the
largest queue before it rents or sorts anything, and section 8 what the one total costs when
several cores queue messages at once.
`MaxConnections` is checked once per CONNECT, under a lock the admission already takes, and is
not measured here.

## 1. Summary

- **With no limit set the send path costs what it did, and allocates what it did** (0 bytes per
  message, and 97 bytes for a burst whose queue grows). `Pooled_TrySend`, the steady state behind
  a held write, measured 44.3 to 44.6 ns after the change against 44.3 to 44.5 before on
  .NET 10, and 43.4 to 43.5 against 43.3 to 43.5 on .NET 11, in three pairs of runs.
- **Of the other five benchmarks of a held write, four were level or faster once repeated.** The fifth,
  `Pooled_TrySend_WithProperties`, was 4.3 to 4.8 ns slower on .NET 11 in three pairs (58.3 to
  58.5 ns against 53.7 to 54.0), and 1.2 to 2.0 ns faster on .NET 10 in the same runs. A
  version of the branch whose path differed only in where the counter was touched had measured
  it level (54.5 against 54.1), and marking the new methods not to be inlined did not change it;
  the cause was not found (section 3).
- **With `MaxTotalOutgoingBytes` set, a message written at once costs nothing more,** and four
  threads that send at once to clients that keep up are not slowed: 12.5 ns of wall time for each
  message against 11.7 without the limit on .NET 10, and 14.8 against 16.5 on .NET 11.
- **A message that waits costs two uncontended atomic adds:** 0.4 to 0.7 ns more behind a held
  write (45.1 against 44.4 ns on .NET 10, 44.2 against 43.8 on .NET 11).
- **The first versions of the change cost more, and were changed** (section 5). The first kept
  an exception handler in the method that decides on a message, which cost 3.1 to 3.6 ns per
  message with no limit set; and both counted the write in progress in the total, so that every message,
  even one written at once, made two atomic adds on the one shared counter: four threads that
  sent at once took 4.3 to 4.6 times as long for each message with the limit set.
- **Under overload the relief takes one walk, not one per eviction** (section 6). One message
  that has to evict half of 1,024 small queues took 0.19 to 0.25 ms against 4.2 to 4.4 ms with a
  walk per eviction; half of 4,096, 0.51 to 0.86 ms against 21.5 to 33.1 ms.
- **The usual overload, one connection that holds most of the total, is relieved without
  renting or sorting** (section 7): evicting the one large queue among 4,096 small ones took 53
  to 61 µs against 229 to 335 µs, and among 1,024, 23 to 29 µs against 43 to 62 µs. A relief
  that has to evict many pays one more walk for it, 8 to 95 µs slower at 1,024 queues in these
  runs and within the noise at 4,096.
- **Charging with one compare-exchange costs what the atomic add did:** `Held_TrySend` with the
  limit was within 0.4 ns of the version it replaced on both runtimes.
- **Several cores that queue messages at once do contend for the one total** (section 8). Four
  threads, each queueing batches behind held writes on connections of its own, took 104 to 186 ns
  of wall time for each message with the limit set, against 15 to 21 ns without it: 6.2 to 8.8
  times as long. Only messages that wait are charged, so this is the cost of a broadcast to
  clients that have fallen behind, not of one to clients that keep up.

## 2. What was measured

On one machine: Windows 11 Pro 10.0.26300 on arm64, a virtual machine on Apple Silicon with 10
logical processors; .NET SDK 11.0.100 (`dotnet --version`, the same for both builds); the
runtimes 10.0.15 and 11.0.0; BenchmarkDotNet 0.15.8, default job; Release builds.

**The commits.** "Before" is f4b7390, `main` with the properties of a PUBLISH (#38). "After" is
98534fc, this branch with the limits; the commits after it change documentation only. "Before"
was built and run from a worktree of its own outside the repository, with the command run from
inside it; "after" from the branch's own worktree, also outside the repository.

| What | Instrument | Runs |
|---|---|---|
| The send path with no limit, before and after | `HeldWriteBenchmarks`, with `--both-runtimes` | Two pairs on 2026-12-07 with two filters and in both orders: all six benchmarks, before then after, from 21:42 to 21:51; `Pooled_TrySend` and `Burst_TrySend` only, after then before, from 21:51 to 21:55. Two more pairs, after then before, of the benchmarks that differed, with two more filters: from 21:57 to 22:02, and from 22:03 to 22:09 with the methods that undo a charge marked `NoInlining` in the "after" build, which was then reverted |
| The cost of `MaxTotalOutgoingBytes` | `TotalLimitBenchmarks` (new), with and without the limit | One run of the branch on 2026-12-07, from 21:36 to 21:42 |
| The relief and the charge after the review (section 6) | `TotalLimitOverloadBenchmarks` (new) and `TotalLimitBenchmarks`, filter `*TotalLimit*` | Two pairs on 2026-12-07, before then after each time: from 22:40 to 23:02, and from 23:02 to 23:13 |
| The relief that looks for the largest first (section 7) | `TotalLimitOverloadBenchmarks`, with the second shape, filter `*TotalLimitOverload*` | Two pairs on 2026-12-08, before then after each time, from 09:49 to 09:52 |
| Several cores that queue at once (section 8) | `TotalLimitBenchmarks`, filter `*TotalLimitBenchmarks.*Held*` | Two runs of the branch on 2026-12-08, from 23:14 to 23:19 and from 23:19 to 23:30 |
| The versions that were changed (section 5) | The same two classes | One pair of `Pooled_TrySend` and `Burst_TrySend` for the first version, from about 21:00 to 21:03; for the second, two pairs with the two filters of the first two rows, before then after each time, and one run of `TotalLimitBenchmarks`, from 21:12 to 21:30 |

No build or test ran on the machine during any of these runs; documentation was edited.

The commands, each from inside its worktree:

```
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*HeldWriteBenchmarks*"
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*HeldWriteBenchmarks.Pooled_TrySend" "*HeldWriteBenchmarks.Burst_TrySend"
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*HeldWriteBenchmarks.*WithProperties" "*HeldWriteBenchmarks.Burst_TrySend"
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*HeldWriteBenchmarks.Pooled_TrySend*" "*HeldWriteBenchmarks.Burst_TrySend_WithLifetime"
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*TotalLimitBenchmarks*"
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*TotalLimit*"
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*TotalLimitBenchmarks.*Held*"
```

**`HeldWriteBenchmarks`** sends batches of QoS 0 messages to one connection of a started server
whose link holds the first write, so that the rest wait in the queue; `Pooled` sends a batch the
server's pooled queue holds, `Burst` one that grows it. **`TotalLimitBenchmarks`** runs three
shapes with `TotalLimit` false and true (1 GiB, never reached): `Held_TrySend`, a batch of 64
behind a held write; `FanOut_TrySend`, one message to each of 64 connections whose writes
complete at once, from one thread; and `ContendedFanOut_TrySend`, the same from four threads at
once, each 64 times to 16 connections of its own, reported per message.

## 3. With no limit set: before and after

Mean time per message, in nanoseconds. Allocation was the same in every run: nothing for
`Pooled`, 97 bytes for `Burst`.

| Benchmark | Runtime | Pair 1 before | Pair 1 after | Pair 2 before | Pair 2 after |
|---|---|---|---|---|---|
| `Pooled_TrySend` | .NET 10 | 44.34 | 44.41 | 44.33 | 44.34 |
| `Pooled_TrySend` | .NET 11 | 43.33 | 43.42 | 43.48 | 43.48 |
| `Burst_TrySend` | .NET 10 | 51.68 | 47.90 | 47.89 | 47.92 |
| `Burst_TrySend` | .NET 11 | 51.45 | 46.76 | 57.51 | 46.83 |
| `Pooled_TrySend_WithLifetime` | .NET 10 | 50.25 | 50.38 | | |
| `Pooled_TrySend_WithLifetime` | .NET 11 | 50.11 | 50.11 | | |
| `Pooled_TrySend_WithProperties` | .NET 10 | 55.29 | 53.32 | | |
| `Pooled_TrySend_WithProperties` | .NET 11 | 53.98 | 58.30 | | |
| `Burst_TrySend_WithLifetime` | .NET 10 | 53.91 | 53.58 | | |
| `Burst_TrySend_WithLifetime` | .NET 11 | 58.76 | 53.41 | | |
| `Burst_TrySend_WithProperties` | .NET 10 | 57.90 | 57.90 | | |
| `Burst_TrySend_WithProperties` | .NET 11 | 57.07 | 57.08 | | |

`Burst_TrySend` of `main` moved by 4 to 11 ns from one run to the next (47.89 to 51.68 on
.NET 10, 51.45 to 57.51 on .NET 11), while the branch's stayed within 0.1 ns. With no limit,
the branch adds to a message that waits one null check when it is queued and one when it leaves
the queue, and to every message the flag that says whether the total had room. Two figures differed by more than 1.5 ns in pair 1 only
in one direction each: `Pooled_TrySend_WithProperties` on .NET 11 was 4.3 ns slower after, and
`Burst_TrySend_WithLifetime` on .NET 11 5.4 ns faster. They were repeated with two more
filters, together with `Burst_TrySend` and `Burst_TrySend_WithProperties` in pair 3 and the
three `Pooled` benchmarks in pair 4:

| Benchmark | Runtime | Pair 3 before | Pair 3 after | Pair 4 before | Pair 4 after |
|---|---|---|---|---|---|
| `Pooled_TrySend` | .NET 10 | | | 44.50 | 44.61 |
| `Pooled_TrySend` | .NET 11 | | | 43.41 | 43.45 |
| `Pooled_TrySend_WithLifetime` | .NET 10 | | | 50.16 | 50.29 |
| `Pooled_TrySend_WithLifetime` | .NET 11 | | | 50.12 | 50.09 |
| `Pooled_TrySend_WithProperties` | .NET 10 | 54.81 | 53.58 | 55.07 | 53.72 |
| `Pooled_TrySend_WithProperties` | .NET 11 | 53.70 | 58.48 | 53.81 | 58.44 |
| `Burst_TrySend` | .NET 10 | 51.65 | 48.07 | | |
| `Burst_TrySend` | .NET 11 | 51.42 | 46.75 | | |
| `Burst_TrySend_WithLifetime` | .NET 10 | | | 53.52 | 54.08 |
| `Burst_TrySend_WithLifetime` | .NET 11 | | | 53.73 | 53.46 |
| `Burst_TrySend_WithProperties` | .NET 10 | 58.00 | 58.61 | | |
| `Burst_TrySend_WithProperties` | .NET 11 | 57.17 | 57.15 | | |

`Burst_TrySend_WithLifetime` was level. `Pooled_TrySend_WithProperties` on .NET 11 was not: the
branch measured 58.30, 58.48 and 58.44 ns against 53.98, 53.70 and 53.81 for `main`, a steady
4.3 to 4.8 ns, while on .NET 10 the branch was 1.2 to 2.0 ns faster in the same three pairs.
What the branch changes on this path, with no limit, is a null check when a message is queued
and one when it leaves the queue, and the flag of the decision; `Pooled_TrySend`, which takes
the same path without properties, was level on both runtimes. An earlier state of the branch
(section 5), which touched the counter in the same places but through a different method,
measured 54.49 against 54.08 on .NET 11. Marking the two methods that hold a `catch` as
`NoInlining`, in case .NET 11 inlined a handler back into the deciding method, did not move it
(pair 4). This report does not establish the cause; a difference that comes and goes with how
the code is laid out, and only for one runtime, is what
[the .NET 11 report](2026-11-net11.md) warns of, but this one held for three pairs.

## 4. `MaxTotalOutgoingBytes` on and off, after the change

Mean time per message, in nanoseconds; standard deviations in brackets. Nothing was allocated per
message; the contended shape allocates 1 byte per message, the `Parallel.For` of each
invocation spread over its messages, with the limit or without it.

| Benchmark | Runtime | Without the limit | With the limit |
|---|---|---|---|
| `Held_TrySend` | .NET 10 | 44.42 (0.18) | 45.09 (0.19) |
| `Held_TrySend` | .NET 11 | 43.81 (0.56) | 44.18 (0.09) |
| `FanOut_TrySend` | .NET 10 | 37.50 (0.39) | 37.12 (0.03) |
| `FanOut_TrySend` | .NET 11 | 38.76 (0.05) | 38.53 (0.02) |
| `ContendedFanOut_TrySend` | .NET 10 | 11.73 (0.09) | 12.50 (0.18) |
| `ContendedFanOut_TrySend` | .NET 11 | 16.46 (0.76) | 14.77 (0.06) |

A message that waits (`Held`) is counted when it is queued and taken out of the total when it
leaves the queue: two atomic adds on a line no other core writes in this benchmark, 0.4 to
0.7 ns. A message written at once (`FanOut`) is not counted, and the fan-out from four cores is
within the noise of the same run without the limit; the figure of .NET 11 without the limit has
the largest deviation of the table.

## 5. The versions that were changed

The first version of the change charged the server's total inside a `try` in the method that
decides on a message, and counted every message taken, the write in progress included, as
`MaxOutgoingBytes` counts it for one connection. Measured against the same `main`, one pair:

| Benchmark | Runtime | Before | First version |
|---|---|---|---|
| `Pooled_TrySend` | .NET 10 | 47.69 | 50.82 |
| `Pooled_TrySend` | .NET 11 | 46.78 | 50.35 |
| `Burst_TrySend` | .NET 10 | 51.39 | 54.20 |
| `Burst_TrySend` | .NET 11 | 55.47 | 53.62 |

`Pooled_TrySend` was 3.1 and 3.6 ns slower with no limit set. The second version moved the undo
for a pool that throws after a charge into small methods called only when the limit is set, so
that the deciding method kept no handler of its own; its two pairs had `Pooled_TrySend` at 44.99
and 44.95 ns after against 45.13 and 44.44 before on .NET 10, and 43.82 and 44.79 against 43.32
and 43.43 on .NET 11.

It still counted the write in progress, and so every message made two atomic adds on the shared
counter when the limit was set, even a message written at once. Its run of
`TotalLimitBenchmarks`:

| Benchmark | Runtime | Without the limit | With the limit |
|---|---|---|---|
| `Held_TrySend` | .NET 10 | 44.71 | 45.30 |
| `Held_TrySend` | .NET 11 | 43.98 | 44.49 |
| `FanOut_TrySend` | .NET 10 | 38.18 | 39.15 |
| `FanOut_TrySend` | .NET 11 | 39.02 | 39.99 |
| `ContendedFanOut_TrySend` | .NET 10 | 11.94 | 54.63 |
| `ContendedFanOut_TrySend` | .NET 11 | 11.87 | 50.52 |

One thread paid about 1 ns per message; four threads at once paid 4.3 to 4.6 times the time per
message, the four cores taking turns at the counter's cache line. The version measured in
sections 3 and 4 counts only what waits (the design, 5.1), which is what the issue asks for, the
bytes queued: a client that keeps up never touches the counter.

## 6. After the review: the relief under overload, and the charge

The review of the pull request found that the relief walked every slot of the registry once for
each connection it evicted, so that a message that had to evict many small queues walked the
slots thousands of times while holding the relief's lock; and that a charge that did not fit was
counted for a moment before it was taken back. The relief now walks the slots once, sorts the
connections that have bytes waiting, and evicts them largest first (the design, 5.3); the charge
is one compare-exchange that never counts bytes that do not fit (5.2).

**The commits.** "Before" is b983b76, the branch as first measured, with
`TotalLimitOverloadBenchmarks` copied into its worktree; "after" is the commit that adds this
section, measured from the working tree that became it. Both built with .NET SDK 11.0.100, each
from inside its own worktree outside the repository, on the machine of section 2.

**`TotalLimitOverloadBenchmarks`** starts a server whose limit for one connection and for all is
64 KiB, connects `Queues` connections, holds a write on each, and queues one small message
behind it, sized so that the queues fill the limit exactly (64 bytes for 1,024 queues, 16 for
4,096). A further connection, its write also held, is sent one message of 32 KiB, which has to
evict half the queues to fit. Each invocation is that one message, on a server made afresh in
`[IterationSetup]`, since evictions cannot be undone: one invocation per iteration, which
BenchmarkDotNet warns is short.

Mean time of the one message, with the median in brackets where the run reported it:

| Queues | Runtime | Pair 1 before | Pair 1 after | Pair 2 before | Pair 2 after |
|---|---|---|---|---|---|
| 1,024 | .NET 10 | 4.210 ms (4.187) | 0.249 ms (0.246) | 4.210 ms | 0.190 ms |
| 1,024 | .NET 11 | 4.349 ms (4.339) | 0.242 ms (0.249) | 4.418 ms | 0.192 ms |
| 4,096 | .NET 10 | 21.847 ms (21.449) | 0.641 ms (0.537) | 21.525 ms | 0.657 ms |
| 4,096 | .NET 11 | 32.679 ms (32.559) | 0.510 ms (0.459) | 33.131 ms | 0.862 ms |

A walk per eviction grows with the evictions times the slots: four times the queues took five to
eight times as long. One walk grows with the evictions and a sort: 2.6 to 4.5 times as long.
The figures after have a larger spread (a standard deviation of 0.13 to 0.37 ms at 4,096), from
an invocation of well under a millisecond on a server just filled. The allocation BenchmarkDotNet
reports for these runs (397 KB and 1,249 KB before, 82 to 318 KB after) is counted for the whole
process, and so takes in the work the aborts start on the thread pool, as far as it runs before
the invocation ends: the longer invocation before sees more of it. It varies between two runs of
the same build, and is not a measure of the relief, which rents its two arrays from the shared
pool and returns them.

**`TotalLimitBenchmarks`**, the same runs, mean time per message in nanoseconds:

| Benchmark | Runtime | Limit | Pair 1 before | Pair 1 after | Pair 2 before | Pair 2 after |
|---|---|---|---|---|---|---|
| `Held_TrySend` | .NET 10 | no | 47.01 | 43.92 | 44.10 | 43.92 |
| `Held_TrySend` | .NET 10 | yes | 49.15 | 44.91 | 44.55 | 44.67 |
| `Held_TrySend` | .NET 11 | no | 61.96 | 43.34 | 43.29 | 43.29 |
| `Held_TrySend` | .NET 11 | yes | 44.18 | 44.16 | 44.08 | 44.40 |
| `FanOut_TrySend` | .NET 10 | no | 38.22 | 37.38 | 37.15 | 37.41 |
| `FanOut_TrySend` | .NET 10 | yes | 47.96 | 37.37 | 37.35 | 37.43 |
| `FanOut_TrySend` | .NET 11 | no | 43.20 | 38.38 | 38.35 | 38.30 |
| `FanOut_TrySend` | .NET 11 | yes | 38.15 | 38.36 | 38.24 | 38.29 |
| `ContendedFanOut_TrySend` | .NET 10 | no | 28.68 | 20.71 | 15.08 | 13.46 |
| `ContendedFanOut_TrySend` | .NET 10 | yes | 20.95 | 13.52 | 13.22 | 14.57 |
| `ContendedFanOut_TrySend` | .NET 11 | no | 34.92 | 15.22 | 13.56 | 12.29 |
| `ContendedFanOut_TrySend` | .NET 11 | yes | 17.71 | 16.03 | 13.28 | 15.54 |

The first "before" run, the first of the session, was unsteady: standard deviations of 3.6 to
17.0 ns on figures that are otherwise steady to 0.1 ns. Leaving it out, a message that waits
with the limit set (`Held_TrySend`, the only shape that charges) measured 44.67 and 44.91 ns
after against 44.55 before on .NET 10, and 44.16 and 44.40 against 44.08 on .NET 11: the
compare-exchange costs what the add did when no other core charges at once. A message written
at once is not charged, before or after, and `FanOut_TrySend` is level. The contended shape
moved by up to 7 ns between two runs of the same build with no limit (13.46 to 20.71 on
.NET 10), so its differences here are not the change's: it charges nothing either way.

## 7. The relief that looks for the largest first

A second review found that the relief of section 6 always paid for its worst case: it rented two
arrays as long as the slot table, sorted every connection that had bytes waiting and cleared the
whole rented array, also when evicting the one largest queue made the room. The relief now walks
the slots for the largest queue without renting anything and evicts it; only when that is not
enough does it walk again, into arrays as long as the connections that have bytes waiting, and
sort (the design, 5.3).

**The commits.** "Before" is d881ca9, the relief of section 6, with the benchmark's second shape
copied into its worktree; "after" is the commit that adds this section, measured from the
working tree that became it. Both built with .NET SDK 11.0.100, each from inside its own
worktree outside the repository, on the machine of section 2. No build or test ran during the
runs.

**The second shape,** `TrySend_EvictsTheOneLargeQueue`: `Queues` connections, each with a write
held and a small message waiting, fill half the limit of 64 KiB between them, and one more
connection holds the other half in one message. The message of 32 KiB to the sender fits once
that one connection is evicted. `TrySend_EvictsHalfTheQueues` is the shape of section 6.

Mean time of the one message, in microseconds, with the standard deviation in brackets:

| Benchmark | Queues | Runtime | Pair 1 before | Pair 1 after | Pair 2 before | Pair 2 after |
|---|---|---|---|---|---|---|
| `TrySend_EvictsTheOneLargeQueue` | 1,024 | .NET 10 | 62.2 (11.0) | 27.9 (4.1) | 61.1 (11.8) | 26.0 (3.5) |
| `TrySend_EvictsTheOneLargeQueue` | 1,024 | .NET 11 | 47.9 (7.1) | 28.9 (5.6) | 43.1 (4.9) | 23.3 (2.8) |
| `TrySend_EvictsTheOneLargeQueue` | 4,096 | .NET 10 | 228.9 (15.6) | 60.7 (7.7) | 275.0 (51.1) | 59.5 (9.3) |
| `TrySend_EvictsTheOneLargeQueue` | 4,096 | .NET 11 | 272.7 (57.2) | 58.8 (12.4) | 335.3 (97.1) | 52.8 (8.3) |
| `TrySend_EvictsHalfTheQueues` | 1,024 | .NET 10 | 260.8 (49.7) | 269.0 (41.0) | 203.0 (27.9) | 297.8 (50.8) |
| `TrySend_EvictsHalfTheQueues` | 1,024 | .NET 11 | 244.3 (26.5) | 312.3 (61.2) | 210.2 (16.6) | 292.7 (68.5) |
| `TrySend_EvictsHalfTheQueues` | 4,096 | .NET 10 | 716.7 (245.1) | 617.5 (158.6) | 673.6 (242.3) | 558.9 (179.3) |
| `TrySend_EvictsHalfTheQueues` | 4,096 | .NET 11 | 844.6 (223.4) | 784.6 (244.8) | 685.4 (253.8) | 750.3 (322.9) |

Evicting the one large queue is 1.7 to 2.4 times as fast among 1,024 queues and 3.8 to 6.4 times
among 4,096: what is left is the walk, which reads two integers of each connection, and one
eviction. What went is the sort of every candidate and the clearing of the rented array.

A relief that has to evict many now walks the slots twice, once for the largest and once into
the arrays. Among 1,024 queues the two runs after were slower than the two before on both
runtimes, by 8 to 95 µs on means whose standard deviations are 17 to 69 µs; a walk of that many
connections costs about what the whole relief of the second shape does, 23 to 29 µs. Among
4,096 the means after were lower in three of the four comparisons, with standard deviations of
159 to 323 µs: no difference these runs can show.

The allocation BenchmarkDotNet reports for the second shape is 80 bytes before and after: in a
benchmark the shared pool holds the arrays from the iteration before, so the relief before
rented them without allocating. What the change saves in memory is not in these figures: the
relief of the second shape no longer rents at all, so it no longer allocates the two arrays,
each as long as the slot table, when the pool has given them up since the last relief.

## 8. Several cores that queue at once

A review of this report found that no benchmark charged the total from several cores at once:
`ContendedFanOut_TrySend` writes every message at once and never touches the total, and
`Held_TrySend` charges it from one thread. `ContendedHeld_TrySend`, added to
`TotalLimitBenchmarks`, does: four threads at once, each with 16 connections of its own, hold
the write of each, send it a batch of 64, the first of which becomes the held write while the
other 63 wait, and then release them, which writes what waited on the same thread. Each round
of each thread queues 1,008 messages; every one is charged when it is queued and released when
it leaves the queue, so with the limit set the four threads write the one counter, with a
compare-exchange and an atomic add per message. The limit is 1 GiB and never reached.

**The commit.** 54b99e1 with the new benchmark, measured from the working tree that became the
commit that adds this section; built with .NET SDK 11.0.101 from the branch's worktree outside
the repository, on the machine of section 2. No build or test ran during the runs.

Mean wall time per message, in nanoseconds, with the standard deviation in brackets.
`Held_TrySend` ran in the same runs:

| Benchmark | Runtime | Run 1 without | Run 1 with | Run 2 without | Run 2 with |
|---|---|---|---|---|---|
| `ContendedHeld_TrySend` | .NET 10 | 14.79 (0.14) | 104.12 (1.59) | 21.22 (2.62) | 185.81 (41.37) |
| `ContendedHeld_TrySend` | .NET 11 | 18.61 (0.47) | 114.49 (9.11) | 17.95 (1.89) | 125.58 (14.59) |
| `Held_TrySend` | .NET 10 | 45.24 (0.48) | 45.27 (0.73) | 48.47 (1.31) | 91.65 (40.90) |
| `Held_TrySend` | .NET 11 | 43.30 (0.06) | 44.55 (0.05) | 44.75 (0.83) | 48.24 (0.54) |

Nothing was allocated per message, with the limit or without it.

With the limit set, the four threads took 6.2 to 8.8 times as long for each message: about 90
to 165 ns more of wall time, which is 360 to 660 ns more on each thread, for two atomic
operations on a line the other three cores write as well. On one thread the same two cost 0 to
3.5 ns in these runs (`Held_TrySend`, run 1 and .NET 11 of run 2). The second run on .NET 10
was unsteady: `Held_TrySend` with the limit has a deviation of 41 ns there, and its figures for
.NET 10 with the limit are the least to be relied on. Run 1 alone gives 7.0 times on .NET 10
and 6.2 on .NET 11. The runs do not separate the line moving between the cores from the
compare-exchange trying again when another core changed the total in between.

This is the cost the design accepts for an exact total (5.2): only a message that waits is
charged, so a server whose clients keep up pays nothing (`ContendedFanOut_TrySend`, section 4),
and the cost falls on a broadcast to clients that have fallen behind, the case the limit exists
for. It is less than the first version's on the path that matters most, since that one charged
every message, also one written at once (section 5). A connection that took credit from the
total in chunks and counted its queue against that credit would write the shared counter
rarely, at the price of a total that is no longer exact; that is a change to the design, left
for an issue of its own.
