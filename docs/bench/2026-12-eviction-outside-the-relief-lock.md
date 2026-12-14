# What an eviction's link work costs the senders that wait

Past `MaxTotalOutgoingBytes` a sender evicts the connections that hold the most, under one lock,
the relief lock. Issue #64 moves the link work of those evictions out of that lock: under it a
connection is only moved to Closing, and the sender logs its end, returns its buffers and aborts
its link once it has decided on its own message
([the design](../specs/2026-12-13-eviction-outside-the-relief-lock-design.md)). This report
measures what that changes for the senders that are short of room at the same moment, for the
sender that evicts, and for a message below the cap, before and after, on .NET 10 and .NET 11.

It holds two measurements. The first, of 2026-12-13 (sections 3 to 6), is of the change as it
was first written. The review of the pull request then changed two things past the cap: how
long an array a relief rents, and that the evicted connections' queues go back to their pool
before the first link is touched. The second measurement, of 2026-12-14 (section 7), is of the
code after that, beside `main` and beside the code that was reviewed, and where the two
measurements differ, the second is of what merges.

## 1. Summary

Of the code that merges (section 7), three rounds on two runtimes:

- **The senders that wait no longer wait for the links.** With one sender evicting half of
  1,024 small queues whose links take 10 µs each to abort, the slowest send of three other
  threads took 5.5 to 6.6 ms on `main` and 0.15 to 0.17 ms after; with 4,096 queues, 21.8 to
  35.8 ms and 0.32 to 0.40 ms. The three threads had sent all their 768 messages after 5.6 to
  6.7 ms on `main` and 0.24 to 0.28 ms after (1,024 queues), and after 21.8 to 35.9 ms and 0.40
  to 0.49 ms (4,096).
- **What is left of their wait is the relief itself:** the walks, the sort and the moves to
  Closing, without a link.
- **The round as a whole is as long as it was, and so is its throughput.** A round ends when
  the evicting sender has finished its links, which the design does not shorten: 769 messages
  in 5.6 to 6.7 ms after against 5.7 to 7.0 ms on `main` (1,024 queues), and in 21.8 to 26.2 ms
  against 22.0 to 35.4 ms (4,096). That is 114,000 to 137,000 messages a second against
  110,000 to 136,000, and 29,300 to 35,300 against 21,700 to 35,000. What changes is when the
  768 small messages are through: in the first 2 to 5 % of the round, not at its end.
- **The sender that evicts is not faster, as the design says, and not slower either:** its
  `TrySend` was within 0.3 ms of `main`'s in every round but those in which `main` was the
  slower. In the first measurement, of the code before the review, it was slower at 4,096
  queues in each of ten comparisons, by 0.1 to 7.2 ms (section 4); the code that was reviewed
  was again slower in this measurement in four rounds of six at 4,096, by 0.5 to 2.3 ms, and
  the code after the review was not.
- **The 99th percentile of the waiting threads' sends is 0.5 to 0.7 µs,** against 0.3 to 1.0 µs
  on `main`: in this shape only the first send of each thread waits for the lock (section 3).
- **Without links that take time, a relief costs what it did,** within the spread of these
  runs, whether it evicts one connection, two of thousands, or half of them (sections 4 and 7).
- **A message below the cap costs what it did** (section 5, first measurement; the review's
  changes are all past the cap). In the last two pairs the benchmarks of a held write were
  within 0.8 ns of each other before and after, on both runtimes, in all but one comparison,
  in which before was the slower; and none allocates more.
- **Memory.** The evicted connections' queues return to their pool after the sender's own
  message is decided on, and before any link is touched. A sender that needs its first queue
  for that message can no longer take the one an evicted connection just returned: 776 bytes
  against 80 for the relief that evicts one connection, the size of one new queue, when the
  pool holds no other. The waiting senders take their queues from the pool as on `main`: the
  round allocates 414.6 KB against 414.0 (1,024 queues, .NET 10) and 1,282.9 KB against
  1,282.2 (4,096), where the code before the review allocated about 120 KB more (sections 6 and 7).
  A relief that evicts two of 4,096 queues rents an array of 16 entries, where the code before
  the review rented 4,096 and allocated 196 KB for them when the pool had none (section 7).

## 2. What was measured

On one machine: Windows 11 Pro 10.0.26300 on arm64, a virtual machine on Apple Silicon with 10
logical processors; .NET SDK 11.0.101 (`dotnet --version`, the same for both builds); the
runtimes 10.0.16 and 11.0.1; BenchmarkDotNet 0.15.8; Release builds. All runs on 2026-12-13.

**The first measurement** (sections 3 to 6; the second is described in section 7).

**The commits.** "Before" is f10f1bb, `main` with enhanced authentication (#46), with the new
benchmark copied into its worktree: `TotalLimitReliefContentionBenchmarks.cs`, the three
`ReliefTimes*.cs` files of its columns, and `ServerConnections.cs`, whose link can take time to
abort. "After" is 406659b, this branch as it was first written; the commit after it changes
comments, tests and documents only, and 9167dcc, after the review, is measured in section 7. Each was built and run from a worktree of its own outside the repository, with
the command run from inside it.

| What | Instrument | Runs |
|---|---|---|
| Everything below, with `--both-runtimes` | The first command | Two pairs, before then after each time: from 21:06 to 21:25, and from 21:25 to 21:36 |
| The senders that wait, and the sender that evicts | `TotalLimitReliefContentionBenchmarks` (new), the second command | Three more pairs, before then after each time, from 21:39 to 21:45 |
| A message below the cap | The third to sixth commands | Four more pairs with four more filters and in both orders, pairs 6 to 9: before then after, and after then before, from 21:51 to 22:13; after then before, and before then after, from 22:13 to 22:31 |
| How many connections each build evicts | The contention benchmark with a count added to its cleanup, on .NET 10 | One run of each build, before then after, between 21:37 and 21:39 |

No build or test ran on the machine during any run. The first run of the first pair took 11
minutes where the three after it took 5 to 8, while a review of the change was reading the
repository's files; its figures below the cap are the noisy ones of section 5.

The commands, each from inside its worktree:

```
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*TotalLimitReliefContention*" "*TotalLimitOverload*" "*TotalLimitBenchmarks.Held_TrySend*" "*TotalLimitBenchmarks.FanOut_TrySend*" "*HeldWriteBenchmarks.Pooled_TrySend"
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*TotalLimitReliefContention*"
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*HeldWriteBenchmarks.Pooled_TrySend" "*HeldWriteBenchmarks.Burst_TrySend" "*TotalLimitBenchmarks.Held_TrySend*"
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*HeldWriteBenchmarks.Pooled_TrySend*" "*TotalLimitBenchmarks.Held_TrySend*" "*TotalLimitBenchmarks.FanOut_TrySend*"
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*HeldWriteBenchmarks.Burst_TrySend*"
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*HeldWriteBenchmarks*"
```

**`TotalLimitReliefContentionBenchmarks`** is the first shape of `TotalLimitOverloadBenchmarks`
with two things added. `Queues` connections, each with a write held and one small message
waiting, fill the server's total to its limit of 64 KiB, and one message of 32 KiB to one more
connection has to evict half of them. Added: the abort of a link spins for 10 µs, as the system
call of a socket's abort would take time; and three more threads start at the same moment, each
sending 256 messages of one byte to 64 connections of its own whose writes are held too, so
that each of those messages has to wait and needs room in a total that has none. One invocation
is one such round on a new server, and ends when all four threads have finished; 5 invocations
warm up and 40 are measured. BenchmarkDotNet's own time is of the whole invocation, which lasts
as long as the evicting sender. The benchmark measures four more times inside each invocation
with `Stopwatch` and reports the median of each over the 40 invocations, in columns of its own.
In the first measurement these medians were of 41 invocations: the 40, and the one more that
BenchmarkDotNet makes afterwards to measure the allocations, which the benchmark did not leave
out. The median of 41 lies between the 20th and the 22nd of the 40, so no figure of sections 3
and 4 moves by more than the gap between two neighbouring invocations; from the second
measurement on, the benchmark takes exactly the 40 and keeps no figure when BenchmarkDotNet
made another number of invocations than it expects. The columns:

- **Evicting send:** the time of the `TrySend` that evicts.
- **Waiters done:** from the common start until the last of the three threads had sent its last
  message.
- **Waiter P99** and **Waiter max:** the 99th percentile and the slowest of the 768 sends of
  the three threads.

The other benchmarks are those of
[the limits' report](2026-12-limits-across-connections.md), sections 2, 6 and 7.

## 3. The senders that wait

Each cell is the five pairs in the order they ran.

The slowest of the 768 sends of the three waiting threads, in microseconds:

| Queues | Runtime | Before | After |
|---|---|---|---|
| 1,024 | .NET 10 | 5,796.5, 6,342.5, 6,914.0, 5,751.5, 8,683.0 | 198.8, 262.9, 313.1, 244.5, 204.7 |
| 1,024 | .NET 11 | 6,464.3, 6,617.1, 7,462.0, 5,979.0, 7,661.4 | 180.4, 219.2, 339.9, 188.0, 191.5 |
| 4,096 | .NET 10 | 22,801.0, 23,261.7, 22,411.6, 22,287.3, 23,695.5 | 678.4, 591.5, 575.3, 441.9, 566.0 |
| 4,096 | .NET 11 | 25,382.8, 25,214.8, 23,574.5, 23,504.3, 24,382.7 | 663.8, 467.2, 726.0, 533.8, 540.7 |

Until the three threads had sent everything, in microseconds:

| Queues | Runtime | Before | After |
|---|---|---|---|
| 1,024 | .NET 10 | 5,998.7, 6,507.9, 7,172.3, 5,864.2, 10,380.8 | 384.2, 513.0, 567.2, 449.2, 399.5 |
| 1,024 | .NET 11 | 6,576.2, 6,790.8, 7,620.7, 6,128.5, 7,835.6 | 359.5, 391.0, 498.8, 346.3, 432.1 |
| 4,096 | .NET 10 | 23,004.7, 23,480.9, 22,476.1, 22,346.6, 23,856.7 | 753.0, 778.7, 672.7, 608.3, 726.3 |
| 4,096 | .NET 11 | 25,737.7, 25,299.2, 23,821.8, 23,794.6, 24,489.8 | 797.3, 576.0, 905.2, 641.5, 716.2 |

The 99th percentile of the 768 sends, in microseconds:

| Queues | Runtime | Before | After |
|---|---|---|---|
| 1,024 | .NET 10 | 1.5, 1.3, 1.2, 1.1, 1.8 | 1.5, 2.1, 1.7, 1.6, 1.5 |
| 1,024 | .NET 11 | 1.5, 1.5, 2.0, 1.2, 1.9 | 1.7, 1.7, 1.2, 1.6, 1.7 |
| 4,096 | .NET 10 | 1.0, 1.1, 0.8, 0.5, 0.8 | 1.2, 1.0, 1.1, 1.4, 1.1 |
| 4,096 | .NET 11 | 0.7, 0.8, 0.7, 0.7, 1.0 | 1.3, 1.0, 1.1, 1.2, 1.2 |

Before, the slowest send of the waiting threads took as long as the evicting send (section 4):
each thread's first message found no room, asked for relief, and waited for the lock through
every abort. After, it waits for the relief without the links: the slowest send was at least 16
times shorter at 1,024 queues (5,751.5 against 339.9 µs, the closest two runs) and at least 30
times at 4,096 (22,287.3 against 726.0), and the threads had finished at least 10 and 24 times
sooner.

The 99th percentile is one to two microseconds in both builds, because in this shape only the
first send of each thread waits. When the relief has ended, the largest queue on the server is
the 32 KiB message itself; the first waiting thread to ask evicts that connection, by the rule
of the largest first, and the room it frees takes all the other small messages. The run with
the count (section 4) confirms it: the evicting sender's connection had been evicted by the end
of all 48 invocations of each size in both builds. So the percentile says little here, and the
slowest send and the time until all had finished are the figures to read. After the change the
percentile was higher at 4,096 queues, by 0.3 to 0.4 µs on the average of the five runs; the
sends it measures now run while the evicting thread is at its links, not after it, which may be
why.

## 4. The sender that evicts

The design does not make the evicting sender faster: it still does the link work of every
connection it evicts. Its `TrySend` in the benchmark of section 3, in microseconds, the five
pairs in the order they ran:

| Queues | Runtime | Before | After |
|---|---|---|---|
| 1,024 | .NET 10 | 5,883.3, 6,286.7, 6,821.2, 5,669.8, 9,981.3 | 5,810.2, 8,097.7, 6,472.6, 5,820.7, 5,758.4 |
| 1,024 | .NET 11 | 6,377.9, 6,490.2, 7,320.2, 5,920.0, 7,677.6 | 6,643.0, 6,661.2, 6,420.8, 6,291.3, 6,931.9 |
| 4,096 | .NET 10 | 22,938.2, 23,202.6, 22,275.4, 22,133.3, 23,488.0 | 30,168.5, 29,429.1, 25,649.0, 23,256.5, 23,562.6 |
| 4,096 | .NET 11 | 25,228.0, 25,172.0, 23,434.2, 23,373.2, 24,280.2 | 31,175.3, 26,259.3, 28,173.0, 29,253.5, 27,038.8 |

At 1,024 queues the two builds are level: after was lower in five of the ten comparisons. At
4,096 after was higher in all ten, by 0.1 to 7.2 ms on 22 to 25 ms: 2,048 aborts of 10 µs are
20.5 ms of it in both builds, so the difference is 0.04 to 3.5 µs for each evicted connection.

The two builds evict the same connections. A run of each build on .NET 10 with a count added to
the benchmark's cleanup, of the connections of the `Queues` that were no longer open after each
of 48 invocations, gave: before, 512 at the least, 513 at the median and 523 at the most (1,024
queues), and 2,048, 2,048 and 2,112 (4,096); after, 512, 512 and 516, and 2,048, 2,048 and
2,084. (More than half are evicted in the invocations in which a waiting thread took some of
the room before the sender did; that happens in both builds.) In that run the evicting send
took 5,711.2 µs before and 5,666.0 after at 1,024 queues, and 33,493.6 µs before and 30,444.5
after at 4,096: one run of "before" as slow as the slowest of "after".

So the cause was not established. What differs for each evicted connection is when its second
half runs: before, right after its move to Closing, with the connection's memory just used;
after, once all 2,048 have been moved, which is a second visit to each connection, its lock,
its link and its queue, among 4,096 connections' worth of memory. That would cost more at
4,096 than at 1,024, as measured, but it was not measured by itself. The time is paid by the
thread that evicts, past the cap, and by nobody who waits for it.

**The round as a whole.** BenchmarkDotNet's own time is of the invocation: from the common
start until all four threads have finished, the evicting sender and the three that wait. It is
the time of the evicting send and little more in both builds, because the round ends when the
last link has been aborted. Mean in milliseconds, with the standard deviation in brackets, the
five pairs in the order they ran:

| Queues | Runtime | Before | After |
|---|---|---|---|
| 1,024 | .NET 10 | 6.664 (1.24), 6.801 (0.67), 7.180 (0.86), 5.919 (0.14), 14.400 (7.36) | 6.417 (0.88), 7.765 (1.25), 6.942 (1.07), 6.073 (0.53), 5.859 (0.29) |
| 1,024 | .NET 11 | 7.043 (1.00), 6.863 (0.42), 7.921 (0.75), 6.291 (0.36), 11.720 (6.19) | 6.608 (0.31), 7.068 (1.17), 6.671 (0.93), 6.347 (0.45), 6.969 (0.81) |
| 4,096 | .NET 10 | 23.651 (2.15), 23.507 (0.62), 22.505 (0.54), 22.392 (0.44), 23.810 (1.93) | 30.127 (2.77), 29.868 (2.29), 27.545 (5.29), 24.433 (2.46), 23.615 (1.43) |
| 4,096 | .NET 11 | 26.070 (4.02), 25.671 (2.13), 24.046 (0.81), 24.044 (0.99), 31.180 (12.92) | 31.267 (3.47), 26.316 (1.00), 28.382 (1.81), 28.966 (2.57), 28.287 (5.54) |

The throughput of the round, its 769 messages (768 small and the large one) divided by that
mean, in messages a second:

| Queues | Runtime | Before | After |
|---|---|---|---|
| 1,024 | .NET 10 | 115,396, 113,072, 107,103, 129,921, 53,403 | 119,838, 99,034, 110,775, 126,626, 131,251 |
| 1,024 | .NET 11 | 109,186, 112,050, 97,084, 122,238, 65,614 | 116,374, 108,800, 115,275, 121,160, 110,346 |
| 4,096 | .NET 10 | 32,514, 32,714, 34,170, 34,343, 32,297 | 25,525, 25,747, 27,918, 31,474, 32,564 |
| 4,096 | .NET 11 | 29,498, 29,956, 31,980, 31,983, 24,663 | 24,595, 29,222, 27,095, 26,548, 27,186 |

So the change does not raise the throughput of such a round, and in this measurement lowered
it at 4,096 queues with the evicting send: after was lower in eight of the ten comparisons
there, by up to 22 %, and at 1,024 higher in six of ten. The "Waiters done" of section 3 stops
at the last small message and says nothing of the links still to be aborted then; it is the
time the other senders are kept, which is what the change is for, and not a measure of the
work done. Section 7 has the same two tables for the code after the review, where the round
is as long as on `main`.

**Without links that take time,** `TotalLimitOverloadBenchmarks`: one message that evicts half
the queues, or the one large queue, with nothing else sending and links that abort at once.
Mean time in microseconds, with the standard deviation in brackets, the two pairs:

| Benchmark | Queues | Runtime | Pair 1 before | Pair 1 after | Pair 2 before | Pair 2 after |
|---|---|---|---|---|---|---|
| `TrySend_EvictsHalfTheQueues` | 1,024 | .NET 10 | 259.9 (33.8) | 258.7 (18.2) | 228.3 (19.0) | 302.1 (36.9) |
| `TrySend_EvictsHalfTheQueues` | 1,024 | .NET 11 | 503.8 (240.4) | 422.2 (60.1) | 302.4 (45.1) | 375.2 (77.0) |
| `TrySend_EvictsHalfTheQueues` | 4,096 | .NET 10 | 647.6 (325.1) | 815.0 (304.3) | 811.6 (331.5) | 653.4 (210.1) |
| `TrySend_EvictsHalfTheQueues` | 4,096 | .NET 11 | 545.1 (179.7) | 971.4 (431.7) | 760.1 (281.6) | 877.6 (354.0) |
| `TrySend_EvictsTheOneLargeQueue` | 1,024 | .NET 10 | 45.2 (19.3) | 39.9 (7.7) | 40.7 (7.0) | 36.4 (6.0) |
| `TrySend_EvictsTheOneLargeQueue` | 1,024 | .NET 11 | 41.0 (15.2) | 70.8 (30.7) | 61.8 (18.2) | 32.8 (4.1) |
| `TrySend_EvictsTheOneLargeQueue` | 4,096 | .NET 10 | 96.5 (44.5) | 120.8 (54.2) | 77.8 (19.7) | 72.9 (11.3) |
| `TrySend_EvictsTheOneLargeQueue` | 4,096 | .NET 11 | 65.3 (12.3) | 100.4 (24.3) | 97.7 (25.5) | 98.1 (38.0) |

Each benchmark is one invocation per iteration on a new server, and the means move by as much
between two runs of one build as between the builds: `TrySend_EvictsTheOneLargeQueue` among
1,024 queues on .NET 11 measured 41.0 and 61.8 µs before, and 70.8 and 32.8 µs after. Of the
sixteen comparisons after was lower in seven. On .NET 11 the relief of half of 4,096 queues was
higher after in both pairs (971.4 and 877.6 µs against 545.1 and 760.1), on means whose
standard deviations are 180 to 432 µs: these runs cannot show a difference, and do not rule out
the one of the table above, which would be some hundred microseconds here.

## 5. A message below the cap

These figures are of the first measurement. The review's changes (section 7) are in the relief
and in the finish of the evictions, which a message below the cap does not reach, so they were
not measured again.

Below the cap nothing asks for room. The method that takes a message calls the part that asks
only when the server's total refused the bytes, and that part is now a method of its own, not
inlined, so the question is whether the method around it changed. The benchmarks are those of
the limits' report: `Pooled_TrySend` and `Burst_TrySend`, a batch behind a held write with no
limit set, with their variants; `Held_TrySend`, the same with `MaxTotalOutgoingBytes` off and
on; and `FanOut_TrySend`, one message to each of 64 connections that write at once.

Mean time for each message in nanoseconds, the pairs in the order they ran. A figure with a
star is from a run whose standard deviation was 8 ns or more; every other was under 2.5 ns.

| Benchmark | Runtime | Pairs | Before | After |
|---|---|---|---|---|
| `Pooled_TrySend` | .NET 10 | 1, 2, 6, 7, 9 | 52.34\*, 47.47, 50.77, 50.29, 46.35 | 68.78\*, 56.14\*, 48.55, 48.09, 46.40 |
| `Pooled_TrySend` | .NET 11 | 1, 2, 6, 7, 9 | 47.25, 46.85, 47.11, 45.64, 45.48 | 47.83, 47.14, 48.39, 48.55, 45.75 |
| `Burst_TrySend` | .NET 10 | 6, 8, 9 | 53.02, 50.08, 49.86 | 51.92, 49.96, 49.94 |
| `Burst_TrySend` | .NET 11 | 6, 8, 9 | 52.20, 49.16, 48.99 | 70.02, 49.76, 49.64 |
| `Held_TrySend`, no limit | .NET 10 | 1, 2, 6, 7 | 99.65\*, 47.37, 48.28, 49.88 | 48.43, 49.78, 47.89, 49.27 |
| `Held_TrySend`, no limit | .NET 11 | 1, 2, 6, 7 | 45.60, 46.64, 48.12, 48.52 | 46.50, 47.62, 46.81, 47.48 |
| `Held_TrySend`, with the limit | .NET 10 | 1, 2, 6, 7 | 47.05, 48.03, 53.74, 50.09 | 48.01, 48.15, 49.33, 48.71 |
| `Held_TrySend`, with the limit | .NET 11 | 1, 2, 6, 7 | 93.49\*, 47.71, 50.28, 49.58 | 47.16, 47.28, 49.79, 47.09 |
| `FanOut_TrySend`, no limit | .NET 10 | 1, 2, 7 | 54.09\*, 40.85, 42.38 | 40.67, 41.06, 42.37 |
| `FanOut_TrySend`, no limit | .NET 11 | 1, 2, 7 | 61.89, 40.88, 42.76 | 41.37, 41.03, 40.81 |
| `FanOut_TrySend`, with the limit | .NET 10 | 1, 2, 7 | 40.25, 41.10, 43.03 | 40.91, 40.84, 41.12 |
| `FanOut_TrySend`, with the limit | .NET 11 | 1, 2, 7 | 59.66\*, 41.09, 42.33 | 57.42, 41.82, 42.38 |

The variants of the held write, each in two pairs:

| Benchmark | Runtime | Pairs | Before | After |
|---|---|---|---|---|
| `Pooled_TrySend_WithLifetime` | .NET 10 | 7, 9 | 51.75, 50.25 | 52.49, 50.72 |
| `Pooled_TrySend_WithLifetime` | .NET 11 | 7, 9 | 50.67, 50.70 | 55.22, 50.72 |
| `Pooled_TrySend_WithProperties` | .NET 10 | 7, 9 | 55.56, 54.43 | 60.54, 54.47 |
| `Pooled_TrySend_WithProperties` | .NET 11 | 7, 9 | 62.86, 55.32 | 61.58, 55.55 |
| `Pooled_TrySend_WithIdentifier` | .NET 10 | 7, 9 | 55.04, 54.81 | 58.85, 54.79 |
| `Pooled_TrySend_WithIdentifier` | .NET 11 | 7, 9 | 55.79, 52.69 | 57.00, 52.39 |
| `Burst_TrySend_WithLifetime` | .NET 10 | 8, 9 | 53.92, 53.77 | 54.46, 54.55 |
| `Burst_TrySend_WithLifetime` | .NET 11 | 8, 9 | 54.11, 53.77 | 54.16, 54.24 |
| `Burst_TrySend_WithProperties` | .NET 10 | 8, 9 | 58.12, 58.01 | 58.22, 57.92 |
| `Burst_TrySend_WithProperties` | .NET 11 | 8, 9 | 58.35, 70.75 | 58.89, 58.72 |
| `Burst_TrySend_WithIdentifier` | .NET 10 | 8, 9 | 58.50, 58.45 | 59.01, 58.87 |
| `Burst_TrySend_WithIdentifier` | .NET 11 | 8, 9 | 56.50, 55.92 | 56.31, 56.39 |

Pairs 8 and 9 ran last and undisturbed, with standard deviations under 0.4 ns. In pair 9, all
eight benchmarks of a held write on two runtimes, after was within 0.8 ns of before in fifteen
of the sixteen comparisons, higher in twelve of them, by 0.02 to 0.78 ns; in the sixteenth,
`Burst_TrySend_WithProperties` on .NET 11, before was 12 ns slower (70.75 against 58.72). In
pair 8, the four bursts alone, the eight comparisons were within 0.6 ns.

The differences of the earlier pairs did not repeat. `Burst_TrySend` on .NET 11 measured
70.02 ns after against 52.20 before in pair 6, and 49.76 against 49.16 and 49.64 against 48.99
in pairs 8 and 9. In pair 7, where after ran first, three variants were 3.8 to 5.0 ns slower
after on one runtime (`WithProperties` and `WithIdentifier` on .NET 10, `WithLifetime` on
.NET 11); in pair 9 each was within 0.5 ns. A benchmark that lands on 70 ns on .NET 11 where
its neighbours take 50 to 58 appeared twice in these runs, once after (pair 6) and once before
(pair 9), and `FanOut_TrySend` at 57 to 62 ns on .NET 11 in pair 1 is the same pattern, in both
builds: it comes with the set of benchmarks in the process, not with the build, as
[the report on .NET 11](2026-11-net11.md) found of how a process is laid out.

So nothing here shows a cost below the cap, and a difference of under a nanosecond in one
direction in most of pair 9 is not one these runs can tell from the process's layout.

Allocated for each message: nothing in every run of both builds, and 97 bytes for the bursts,
whose queue grows, before and after.

## 6. Memory

No field is added to a connection, and a message below the cap allocates what it did: nothing
(section 5).

A relief allocates differently in two ways.

**The array of the evictions begun.** A relief that evicts more than one connection rents a
third array from the shared pool, and returns it when the evictions are finished. In the first
measurement it was rented for every connection the second walk found, 48 bytes each; since the
review it is rented for the connections the relief expects to evict (section 7). A relief that evicts one connection rents nothing,
as before.

**The evicted connections' queues go back to their pool later.** Before, an evicted connection's
queue was back in the pool, under the relief lock, before the sender decided again on its
message. Now it goes back after that decision. `TrySend_EvictsTheOneLargeQueue` shows it: the
sender there has no queue yet, and on a new server the pool holds none, so before it took the
one the evicted connection had just returned, and now it allocates one. BenchmarkDotNet reports
80 bytes before and 776 after in every run on both runtimes; 696 bytes are what one new queue
would take, its object and its first array of 16 deliveries. On a server that has run for a while the pool holds queues from
connections that have ended, and the sender takes one of those. The evicted connection's queue
reaches the pool all the same, a moment later.

In the first measurement the contention benchmark showed the same for the three waiting threads, whose 192 connections
each need a first queue: before, they took them from the pool, which the evicted connections
had filled while the threads waited; now they send while the evicting thread is still at its
links, and most of those queues are new. Allocated for one invocation, in KB, the five pairs:

| Queues | Runtime | Before | After |
|---|---|---|---|
| 1,024 | .NET 10 | 414.1, 459.8, 413.8, 413.8, 457.6 | 538.9, 536.9, 518.9, 530.1, 532.9 |
| 1,024 | .NET 11 | 413.8, 425.8, 413.8, 435.8, 413.8 | 539.7, 536.2, 592.5, 538.3, 530.1 |
| 4,096 | .NET 10 | 1,287.8, 1,330.2, 1,282.1, 1,282.1, 1,292.8 | 1,406.1, 1,403.8, 1,648.2, 1,406.5, 1,404.7 |
| 4,096 | .NET 11 | 1,282.1, 1,330.2, 1,282.1, 1,282.1, 1,282.1 | 1,405.9, 1,404.6, 1,390.8, 1,405.9, 1,397.6 |

The difference is 59 to 179 KB at 1,024 queues and 61 to 366 KB at 4,096, and about 120 KB in
most runs, whatever the number of queues: 192 queues of 696 bytes are 134 KB. The figure is of
one invocation, which BenchmarkDotNet measures once for each benchmark.

Since the review the finish gives every evicted queue back before it touches a link, and the
waiting threads take their queues from the pool as they did on `main` (section 7).

## 7. The second measurement: the code after the review

The review of the pull request asked for two changes past the cap, both about memory:

- **The array of the unfinished evictions is rented for what the relief expects to evict.**
  Once its candidates are sorted, the relief reads how many bytes are still missing and counts
  how many of the largest queues cover them. Before, it rented for every candidate: 4,096
  entries of 48 bytes, 196,608 bytes, for a message that needs two of 4,096 queues.
- **The finish gives every evicted connection's queue and control buffer back to their pools
  first,** and then goes to the links. Before, each connection's queue went back as its own link
  was aborted, so the last of 2,048 waited through 2,047 aborts with its payloads alive, though
  their bytes had left the total and other senders could count as many again.

And for two changes to the benchmarks: the medians of the contention benchmark's own columns
are taken of exactly the 40 measured invocations (section 2), and `TotalLimitOverloadBenchmarks`
has a third shape, `TrySend_EvictsTwoOfTheQueues`: the queues fill the limit as in the first,
and the message is one byte more than one of them holds, so two connections have to go.

**What was measured.** The same machine, SDK and runtimes as in section 2, on 2026-12-14. Three
builds, each from a worktree of its own outside the repository, all three with the six
benchmark files of 9167dcc:

- **main:** f10f1bb, as "before" in the first measurement.
- **reviewed:** 7427415, the head of the pull request when it was reviewed. Its server code is
  that of 406659b, "after" in the first measurement.
- **final:** 9167dcc, with the two changes above.

Three rounds, each main, then reviewed, then final, from 13:59 to 14:09, a minute a run; no
build, test or other session ran on the machine meanwhile. The command, from inside each
worktree:

```
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*TotalLimitReliefContention*" "*TotalLimitOverload*"
```

Each cell below is the three rounds in the order they ran.

### 7.1 The senders that wait

The slowest of the 768 sends of the three waiting threads, in microseconds:

| Queues | Runtime | main | reviewed | final |
|---|---|---|---|---|
| 1,024 | .NET 10 | 5,540.6, 5,535.3, 5,683.8 | 208.4, 173.5, 381.7 | 173.0, 169.5, 168.1 |
| 1,024 | .NET 11 | 6,554.6, 6,638.6, 6,556.6 | 181.4, 160.8, 262.0 | 167.6, 172.3, 154.0 |
| 4,096 | .NET 10 | 21,841.3, 21,751.1, 21,836.5 | 464.2, 428.6, 459.9 | 360.1, 323.1, 368.0 |
| 4,096 | .NET 11 | 27,037.5, 35,770.3, 26,721.8 | 305.5, 411.2, 415.2 | 394.9, 325.3, 400.4 |

Until the three threads had sent everything, in microseconds:

| Queues | Runtime | main | reviewed | final |
|---|---|---|---|---|
| 1,024 | .NET 10 | 5,635.1, 5,629.8, 5,777.4 | 362.5, 263.0, 675.0 | 271.2, 270.7, 269.8 |
| 1,024 | .NET 11 | 6,679.8, 6,738.8, 6,650.6 | 354.1, 246.5, 495.0 | 269.4, 279.2, 243.8 |
| 4,096 | .NET 10 | 21,890.5, 21,825.7, 21,921.4 | 624.9, 539.6, 604.4 | 487.7, 396.9, 465.2 |
| 4,096 | .NET 11 | 27,098.7, 35,868.3, 26,875.4 | 403.0, 509.6, 503.9 | 472.4, 432.6, 463.7 |

The 99th percentile of the 768 sends, in microseconds:

| Queues | Runtime | main | reviewed | final |
|---|---|---|---|---|
| 1,024 | .NET 10 | 0.6, 0.6, 0.5 | 1.4, 0.7, 18.6 | 0.6, 0.6, 0.6 |
| 1,024 | .NET 11 | 0.8, 0.7, 0.7 | 1.7, 0.8, 17.6 | 0.6, 0.7, 0.6 |
| 4,096 | .NET 10 | 0.3, 0.3, 0.4 | 1.0, 0.8, 0.7 | 0.5, 0.5, 0.5 |
| 4,096 | .NET 11 | 0.4, 1.0, 0.4 | 0.7, 0.8, 0.7 | 0.5, 0.5, 0.6 |

The slowest send of a waiting thread is at least 32 times shorter in the final code than on
`main` at 1,024 queues (5,535.3 against 173.0 µs, the closest two runs) and at least 54 times
at 4,096 (21,751.1 against 400.4). The third round of the reviewed code was disturbed at 1,024
queues on both runtimes, as its percentile of 18 µs and its evicting send (7.2) show; nothing
else ran on the machine, and the cause is not known.

In nineteen of the twenty-four comparisons of the first two tables the final code is below the
reviewed code. The waiting threads now find the evicted connections' queues in the pool, where
with the reviewed code they made new ones (7.4); whether that is the whole of the difference
was not measured.

### 7.2 The sender that evicts, and the round as a whole

The `TrySend` that evicts, in microseconds:

| Queues | Runtime | main | reviewed | final |
|---|---|---|---|---|
| 1,024 | .NET 10 | 5,455.2, 5,429.6, 5,593.6 | 5,741.9, 5,482.0, 7,415.1 | 5,511.4, 5,614.3, 5,555.2 |
| 1,024 | .NET 11 | 6,471.9, 6,585.2, 6,502.9 | 7,287.9, 6,509.6, 8,890.7 | 6,465.2, 6,550.2, 6,436.0 |
| 4,096 | .NET 10 | 21,683.1, 21,657.9, 21,693.5 | 22,459.9, 22,180.5, 24,033.5 | 21,964.9, 21,741.2, 21,899.8 |
| 4,096 | .NET 11 | 26,903.7, 35,671.6, 26,577.5 | 29,029.8, 25,892.9, 25,940.8 | 25,984.9, 25,703.2, 25,751.5 |

The whole round, BenchmarkDotNet's mean in milliseconds with the standard deviation in
brackets:

| Queues | Runtime | main | reviewed | final |
|---|---|---|---|---|
| 1,024 | .NET 10 | 5.727 (0.16), 5.653 (0.05), 5.797 (0.15) | 5.791 (0.12), 5.620 (0.19), 7.555 (0.58) | 5.625 (0.18), 5.634 (0.17), 5.594 (0.12) |
| 1,024 | .NET 11 | 6.968 (0.48), 6.942 (0.43), 6.701 (0.24) | 7.308 (0.28), 6.614 (0.29), 8.945 (0.49) | 6.647 (0.32), 6.720 (0.37), 6.482 (0.16) |
| 4,096 | .NET 10 | 22.021 (0.40), 21.952 (0.39), 22.014 (0.42) | 22.392 (0.43), 22.134 (0.40), 23.572 (1.95) | 22.041 (0.43), 21.796 (0.31), 21.918 (0.51) |
| 4,096 | .NET 11 | 27.429 (1.12), 35.370 (4.65), 26.726 (1.03) | 28.902 (1.83), 26.120 (0.99), 25.984 (0.97) | 26.220 (0.93), 25.798 (0.79), 25.965 (1.02) |

The throughput of the round, 769 messages divided by that mean, in messages a second:

| Queues | Runtime | main | reviewed | final |
|---|---|---|---|---|
| 1,024 | .NET 10 | 134,276, 136,034, 132,655 | 132,792, 136,833, 101,787 | 136,711, 136,493, 137,469 |
| 1,024 | .NET 11 | 110,362, 110,775, 114,759 | 105,227, 116,269, 85,970 | 115,691, 114,435, 118,636 |
| 4,096 | .NET 10 | 34,921, 35,031, 34,932 | 34,343, 34,743, 32,623 | 34,890, 35,282, 35,085 |
| 4,096 | .NET 11 | 28,036, 21,742, 28,773 | 26,607, 29,441, 29,595 | 29,329, 29,809, 29,617 |

The round is as long in the final code as on `main`, and its throughput the same: the final
code's mean is below `main`'s in eleven of the twelve comparisons, by 0.02 to 1.2 ms and once
by 9.6 ms, and in the twelfth it is 0.02 ms above (22.041 against 22.021). The standard
deviations are 0.1 to 1.1 ms, so apart from the round in which `main` took 35 ms on .NET 11
these runs show no difference in either direction. The change neither costs nor gains
throughput in such a round; it moves the 768 small messages from the end of the round to its
first 2 to 5 %.

The evicting send by itself: at 4,096 queues on .NET 10 the final code was above `main` in all
three rounds, by 0.08 to 0.28 ms on 21.7 ms, and on .NET 11 below it in all three; at 1,024 it
was within 0.19 ms either way. The reviewed code was above `main` in nine of the twelve
comparisons, by 0.05 to 2.4 ms, which is what the first measurement found of the same code at
4,096 queues (section 4). The final code visits each evicted connection once more than the
reviewed code and is not slower than it, so the second visit that section 4 suspected is not
what cost the time. What did was not established here either; the queues that the waiting
threads allocate with the reviewed code, at the moment the evicting thread is at its links, are
the one thing that is known to differ.

**Without links that take time,** `TotalLimitOverloadBenchmarks`, mean in microseconds with the
standard deviation in brackets:

| Benchmark | Queues | Runtime | main | reviewed | final |
|---|---|---|---|---|---|
| `TrySend_EvictsHalfTheQueues` | 1,024 | .NET 10 | 267.2 (18.2), 261.3 (48.9), 264.8 (56.1) | 222.9 (14.0), 265.9 (59.2), 276.5 (60.4) | 349.6 (56.0), 259.2 (21.4), 242.8 (8.5) |
| `TrySend_EvictsHalfTheQueues` | 1,024 | .NET 11 | 237.7 (28.1), 254.7 (61.1), 245.1 (38.6) | 327.0 (80.0), 241.2 (16.8), 236.1 (13.5) | 342.4 (50.8), 318.2 (51.2), 268.7 (27.0) |
| `TrySend_EvictsHalfTheQueues` | 4,096 | .NET 10 | 747.4 (291.5), 667.1 (229.7), 482.1 (179.2) | 833.9 (383.6), 723.1 (247.2), 628.3 (280.4) | 596.2 (220.4), 656.2 (230.1), 608.4 (178.4) |
| `TrySend_EvictsHalfTheQueues` | 4,096 | .NET 11 | 825.3 (350.4), 857.6 (290.9), 943.9 (277.5) | 819.7 (350.0), 806.6 (328.9), 776.9 (373.0) | 769.0 (380.7), 803.9 (313.7), 683.5 (253.7) |
| `TrySend_EvictsTwoOfTheQueues` | 1,024 | .NET 10 | 68.2 (8.3), 70.1 (15.1), 77.2 (11.3) | 61.9 (6.8), 78.7 (10.5), 77.0 (12.0) | 69.9 (9.6), 75.5 (11.1), 74.5 (9.1) |
| `TrySend_EvictsTwoOfTheQueues` | 1,024 | .NET 11 | 83.4 (12.8), 60.5 (3.7), 62.8 (4.4) | 57.1 (4.1), 58.6 (4.2), 72.7 (11.8) | 71.0 (15.5), 58.7 (4.8), 57.6 (4.8) |
| `TrySend_EvictsTwoOfTheQueues` | 4,096 | .NET 10 | 195.0 (57.3), 182.7 (33.7), 206.3 (51.1) | 199.7 (48.7), 180.9 (39.5), 175.2 (46.6) | 200.1 (44.8), 182.0 (41.2), 187.4 (44.6) |
| `TrySend_EvictsTwoOfTheQueues` | 4,096 | .NET 11 | 238.3 (60.0), 219.3 (45.3), 215.1 (51.6) | 184.3 (51.4), 182.5 (48.3), 173.1 (46.4) | 201.1 (50.3), 187.9 (45.1), 177.6 (51.0) |
| `TrySend_EvictsTheOneLargeQueue` | 1,024 | .NET 10 | 32.9 (4.3), 28.6 (3.5), 30.2 (3.3) | 31.4 (5.2), 30.2 (4.1), 27.9 (2.9) | 32.5 (4.3), 30.7 (3.3), 30.1 (3.5) |
| `TrySend_EvictsTheOneLargeQueue` | 1,024 | .NET 11 | 28.3 (2.7), 29.0 (3.1), 28.5 (2.8) | 27.4 (3.3), 29.1 (3.0), 28.5 (3.4) | 30.3 (3.3), 30.4 (5.4), 27.0 (2.7) |
| `TrySend_EvictsTheOneLargeQueue` | 4,096 | .NET 10 | 60.7 (5.8), 59.8 (7.0), 66.5 (9.3) | 64.4 (11.7), 59.7 (7.2), 58.9 (7.7) | 61.4 (7.5), 61.7 (7.1), 57.8 (5.2) |
| `TrySend_EvictsTheOneLargeQueue` | 4,096 | .NET 11 | 77.7 (24.3), 58.8 (7.6), 64.8 (13.6) | 65.6 (11.5), 58.6 (7.1), 57.6 (9.3) | 79.6 (18.2), 57.8 (7.6), 57.4 (8.6) |

No shape shows a difference between the three builds that is larger than the difference
between two rounds of one build. The one row in which a build is above another in all three
rounds is the relief of half of 1,024 queues on .NET 11, where the final code's 342.4, 318.2
and 268.7 µs are above `main`'s 237.7, 254.7 and 245.1, on standard deviations of 27 to 61 µs;
on .NET 10 the same row has the final code below `main` in two rounds of three, and at 4,096
queues it is below in four of six. The relief of two of the queues takes as long as it did with
either array: with a warm pool, renting 4,096 entries costs no more time than renting 16.

### 7.3 The array a relief rents

Allocated by `TrySend_EvictsTwoOfTheQueues` in the one invocation BenchmarkDotNet measures, in
bytes:

| Queues | Runtime | main | reviewed | final |
|---|---|---|---|---|
| 1,024 | .NET 10 | 12,728, 12,728, 392 | 62,368, 856, 856 | 13,984, 856, 856 |
| 1,024 | .NET 11 | 12,912, 12,704, 368 | 62,368, 856, 856 | 13,984, 856, 856 |
| 4,096 | .NET 10 | 50,328, 840, 392 | 246,688, 856, 856 | 50,848, 856, 856 |
| 4,096 | .NET 11 | 49,592, 392, 392 | 246,688, 856, 856 | 50,848, 856, 856 |

In the second and third rounds the shared pool held the array, and the reviewed and the final
code allocate the same 856 bytes. In the first round it did not, in either build, and the
reviewed code allocated 195,840 bytes more than the final code at 4,096 queues and 48,384 more
at 1,024: 48 bytes for each of the 4,080 and the 1,008 entries by which an array for every
candidate is longer than the 16 the pool hands out for one. That is the allocation the review
found, made under the relief lock; with the final code the array is 16 entries, 768 bytes of
them, whatever the number of queues. What all three builds allocate in such a round, 12.7 KB
at 1,024 queues and 50 KB at 4,096, is the size of the two arrays of the candidates, 12 bytes
a candidate, which every relief past its first eviction rents (5.3 of the limits' design) and
this change leaves as they are. Why the pool held none of these arrays in the first round of
each build, and on `main` at 1,024 queues in the second, was not looked into; the shared pool
gives up arrays when the collector runs.

A unit test holds the count: a relief that has to evict three of forty queues holds an array
shorter than its thirty-nine candidates.

### 7.4 The queues of the evicted connections

Allocated for one invocation of the contention benchmark, in KB:

| Queues | Runtime | main | reviewed | final |
|---|---|---|---|---|
| 1,024 | .NET 10 | 447.96, 413.96, 413.96 | 601.24, 539.02, 536.01 | 450.71, 414.64, 414.64 |
| 1,024 | .NET 11 | 447.74, 435.75, 435.70 | 593.82, 536.25, 535.63 | 450.66, 414.80, 414.64 |
| 4,096 | .NET 10 | 1,330.12, 1,282.18, 1,282.23 | 1,884.74, 1,405.20, 1,402.54 | 1,427.20, 1,283.08, 1,282.86 |
| 4,096 | .NET 11 | 1,330.23, 1,282.18, 1,282.13 | 1,646.63, 1,407.30, 1,407.19 | 1,426.88, 1,282.86, 1,282.86 |

With the reviewed code the round allocated about 120 KB more than on `main`, the first queues
of the 192 connections of the waiting threads (section 6). With the final code it allocates
what it does on `main`, at most 1 KB more in the second and third rounds: the evicted
connections' queues are back in the pool before the first link is aborted, and the waiting
threads take them from there. In the first round at 4,096 queues the
final code allocated 97 KB more than `main`: the array for the 2,047 evictions that follow the
first, 98,304 bytes, in a round in which the pool did not hold it.

A unit test holds the order: with five of twelve queues evicted, the pool has all five back at
the first abort and at each abort after it.

What is unchanged since the first measurement: the relief that evicts one connection for a
sender that has no queue yet allocates 776 bytes against 80 on `main`, in every round of both
the reviewed and the final code on both runtimes, because the evicted queue still goes back
after the sender's decision (section 6).
