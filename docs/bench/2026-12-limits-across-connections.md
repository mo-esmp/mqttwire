# What the limits across connections cost

Issue #40 adds two server-wide limits, `MaxConnections` and `MaxTotalOutgoingBytes`, both off by
default ([the design](../specs/2026-12-07-limits-across-connections-design.md)). The design asks
that they cost nothing when off and that the shared counter of `MaxTotalOutgoingBytes` add no
contention to the hot path. This report measures both: the send path before and after the change
with no limit set, and the send path with and without `MaxTotalOutgoingBytes` after it.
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
| The versions that were changed (section 5) | The same two classes | One pair of `Pooled_TrySend` and `Burst_TrySend` for the first version, from about 21:00 to 21:03; for the second, two pairs with the two filters of the first two rows, before then after each time, and one run of `TotalLimitBenchmarks`, from 21:12 to 21:30 |

No build or test ran on the machine during any of these runs; documentation was edited.

The commands, each from inside its worktree:

```
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*HeldWriteBenchmarks*"
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*HeldWriteBenchmarks.Pooled_TrySend" "*HeldWriteBenchmarks.Burst_TrySend"
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*HeldWriteBenchmarks.*WithProperties" "*HeldWriteBenchmarks.Burst_TrySend"
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*HeldWriteBenchmarks.Pooled_TrySend*" "*HeldWriteBenchmarks.Burst_TrySend_WithLifetime"
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*TotalLimitBenchmarks*"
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
