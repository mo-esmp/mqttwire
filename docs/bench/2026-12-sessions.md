# What sessions cost

Issue #43 keeps a session across a reconnect ([the design](../specs/2026-12-09-sessions-design.md)).
Its section 12 asks for three measurements: the idle memory of a connection with and without a
session, against the target of floor + 1 KB (design 6.14); the codec's and the server's delivery
benchmarks before and after, on .NET 10 and .NET 11; and the allocation tests, which must stay
at zero. This report gives all three, and what was done about the one cost that showed: the send
path of a connection without a session.

## 1. Summary

- **Idle, a connection is within the target with a session and without one.** Without a
  session it costs MqttWire 658 to 694 bytes above the floor in four runs. With one it costs
  736 to 783 in four runs. The session itself is about 90 to 125 bytes: the `ServerSession`
  object (96 bytes in a heap dump) and its lock.
- **After activity the figure against the idle floor moves as it did before sessions**: 683
  to 1,330 bytes without a session and 955 to 1,821 with one. What moves is Kestrel's buffer
  pool, as in [the idle-memory report](2026-11-idle-memory.md). A heap dump of a run with
  sessions puts the growth of MqttWire's own objects from idle to after activity at about
  10 bytes per connection.
- **The codec, the delivery encoding and the client cost what they did,** and allocate what
  they did. The codec measured within 0.4 ns of before on both runtimes. The encoding of a
  delivery measured within 0.03 ns for a 20-byte topic. The client's publish and receive
  measured within 2.4 ns.
- **A message to a connection without a session costs 1.5 to 2.1 ns more on .NET 10 when it
  waits behind a held write, and 0 to 1.1 ns more on .NET 11** (section 4). It still
  allocates nothing (0 bytes per message, 97 bytes for a burst that grows its queue, as
  before). The first version of the change cost 2.3 to 2.8 ns. A bisection found most of that
  in how the send path was split, and the version measured here takes about half of it back.
  What is left was not found in the source: with the path put back as it was, about 0.7 ns
  remained.
- **The allocation tests pass unchanged** on both runtimes, the client's and the server's,
  and so do the idle-cost tests, with their bound of 768 bytes.

## 2. What was measured

On one machine: the Windows 11 Pro 10.0.26300 virtual machine of the earlier reports, with 10
logical processors; .NET SDK 11.0.101 (`dotnet --version`, the same for every build); the
runtimes 10.0.15 and 11.0.0; BenchmarkDotNet 0.15.8, default job; Release builds. Other
Claude Code sessions were running on the machine throughout. They are the likely cause of the
runs that stand out below, and the reason every comparison here was repeated.

**The commits.** "Before" is 5ab7a7b, `main` with the limits across connections (#40).
"After" is 62dba11, this branch. Its first commit, 5d8aa4b, holds the sessions. The second,
62dba11, changes only the send path, to take back part of what the first cost (section 4). The
commits after it change documentation only. "Before" was built and run from a worktree of its
own outside the repository, with the command run from inside it. "After" ran from the branch's
own worktree, also outside the repository. The experiments of section 4 ran from worktrees of
5ab7a7b and 5d8aa4b, changed by hand and never committed.

| What | Instrument | Runs |
|---|---|---|
| Idle memory, with and without a session | `bench/MqttWire.Bench`, `run` and `run --session`, on .NET 11 | Four of each on 2026-12-09, from the branch's working tree before 5d8aa4b was committed, with the same code. One pair ran apart, one session run wrote heap dumps, and two pairs ran interleaved: without, with, without, with. |
| The codec, the delivery encoding and the client | `CodecBenchmarks`, `DeliveryEncodingBenchmarks`, `ClientBenchmarks`, with `--both-runtimes` | Two pairs: before then 5d8aa4b on 2026-12-09, and 62dba11 then before from 00:04 to 01:30 on 2026-12-10. |
| The send path behind a held write | `HeldWriteBenchmarks`, with `--both-runtimes` | Section 4: two pairs for 5d8aa4b, in both orders; six experiments, each against a run of before made just after it; and two interleaved pairs each for the trimmed path without and with inlining. The last was before, 62dba11, before, 62dba11. |

No build or test ran on the machine during any of these runs.

The commands, each from inside its worktree:

```
dotnet run -c Release -f net11.0 --project bench/MqttWire.Bench -- run
dotnet run -c Release -f net11.0 --project bench/MqttWire.Bench -- run --session
dotnet run -c Release -f net11.0 --project bench/MqttWire.Bench -- run --session --dumps <folder>
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*CodecBenchmarks.DecodePublishQoS1" "*CodecBenchmarks.EncodePublishQoS1" "*CodecBenchmarks.DecodeConnect" "*CodecBenchmarks.EncodeConnAckUserProperties" "*DeliveryEncodingBenchmarks.SizeSizeWrite_Vouched" "*HeldWriteBenchmarks.Pooled_TrySend" "*HeldWriteBenchmarks.Burst_TrySend" "*Microbench.ClientBenchmarks.PublishQoS0" "*ClientBenchmarks.PublishQoS1AwaitAck" "*ClientBenchmarks.ReceiveQoS1"
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*HeldWriteBenchmarks*"
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*HeldWriteBenchmarks.Pooled_TrySend" "*HeldWriteBenchmarks.Burst_TrySend"
```

**`--session`** is new in `bench/MqttWire.Bench`. The server grants sessions of up to one hour
(`MaxSessionExpiryInterval`). Every client connects with Clean Start 1 and a Session Expiry
Interval of 3,600 seconds. At the churn the clients close with a DISCONNECT that sets the
interval to 0, so that the sessions end with their connections, as the plain run's do. Without
`--session` the run is the one of the idle-memory report, and the server grants no session.

## 3. Idle memory

Bytes per connection above the floor, measured as a slope between 3,000 and 12,000 connections.
The floor is a bare WebSocket endpoint, 12,781 to 12,790 bytes in these runs (the idle-memory
report, section 2, says how the slope and the floor are measured).

| Run | Idle | After activity | After churn |
|---|---|---|---|
| Without a session, alone | 694 | 704 | 683 |
| Without a session, interleaved 1 | 658 | 683 | 669 |
| Without a session, interleaved 2 | 658 | 1,330 | 1,305 |
| With a session, alone | 736 | 987 | 986 |
| With a session, with heap dumps | 783 | 1,094 | 1,048 |
| With a session, interleaved 1 | 782 | 955 | 951 |
| With a session, interleaved 2 | 780 | 1,821 | 1,804 |

Idle, the target of floor + 1,024 bytes is met in all eight runs. After activity both kinds
of run pass it in some runs and not in others, as in November. The owner decided then that the
target is judged on MqttWire's own state (the idle-memory report, section 8). The heap dumps of
the session run separate the two. Between idle and after activity, per connection, MqttWire's
own types grew by about 10 bytes: `ExchangeRecords` 5.0, `PendingDelivery[]` 1.9, the pool's
slots for `ExchangeRecords` 1.8, `ExchangeRecord[]` 1.5. These are the server's pools after the
burst, at 1,024 objects at most. Kestrel's `MemoryPoolBlock` and the pipes' `BufferSegment`
grew by about 4 bytes in the same dumps. The rest of the difference between the two lines of
the table is not in the live heap the dumps saw: it moves with the floor run's Kestrel.

What the session adds when idle is the `ServerSession` object (96 bytes, one per connection in
the dump) and its lock. A connection without a session holds three more fields: the reference to its
session, the interval its CONNECT asked for, and its Clean Start. `MqttWireConnection` is 248
bytes in the dump.

## 4. The send path of a connection without a session

`HeldWriteBenchmarks` sends batches of QoS 0 messages to one connection whose link holds the
first write, so that the rest wait in the queue, then releases the write; each message is
taken by `TrySend` and later taken off the queue and encoded by the send loop. Mean per
message; every row is a run of the build against a run of before made just after or just
before it.

**The first version (5d8aa4b)** was slower on every benchmark of the class, on both runtimes, in
both orders:

| Benchmark | .NET 10 before | .NET 10 after | .NET 11 before | .NET 11 after |
|---|---|---|---|---|
| `Pooled_TrySend`, pair 1 | 44.29 | 46.85 | 43.27 | 45.71 |
| `Pooled_TrySend`, pair 2 | 44.53 | 47.28 | 43.32 | 45.31 |
| `Burst_TrySend`, pair 1 | 47.72 | 50.55 | 46.79 | 49.25 |
| `Burst_TrySend`, pair 2 | 47.84 | 50.76 | 46.73 | 49.20 |
| `Pooled_TrySend_WithLifetime`, pair 2 | 50.48 | 52.89 | 50.13 | 52.15 |
| `Pooled_TrySend_WithProperties`, pair 2 | 54.87 | 57.38 | 58.10 | 59.86 |

**The bisection.** The change had put three things on this path. The decision under the lock
had an out parameter that tells a session's link that is no longer Active to let the session
decide. `TakeDelivery` was split into itself, `TakeLinkDelivery` and `ActOnDecision`. The step
that takes a waiting message had moved into `TakeWaitingStep`, behind a check for deliveries a
resumed session sends again. Each experiment below is one build, measured on `Pooled_TrySend`
(ns):

| Build | .NET 10 | .NET 11 | Before, same session |
|---|---|---|---|
| 5d8aa4b, `TakeDelivery` and `ActOnDecision` marked `AggressiveInlining` | 47.26 | 45.55 | 44.62, 43.58 |
| 5d8aa4b, `TakeWaitingStep` marked `AggressiveInlining` | 47.27 | 45.68 | 44.65, 43.53 |
| Before, with three unused fields of the same types added to the connection | 44.71 | 43.48 | 44.54, 43.43 |
| 5d8aa4b without the check for a resend and with DUP a constant | 49.21 (sd 3.3) | 46.01 | 44.67, 43.47 |
| 5d8aa4b with the old body of `TakeDelivery` (A) | 46.13 | 45.25 | 44.56, 43.33 |
| A, and the out parameter removed (C), twice | 45.78, 45.62 | 44.22, 44.68 | 44.80 and 44.57, 43.54 and 43.51 |
| C, the check for a resend removed, DUP a constant and the waiting step inline (D), twice | 45.42, 45.25 | 44.21, 44.18 | 44.73 and 44.55, 43.49 and 43.51 |

The object's layout was not the cause: the padded "before" measured as before did. Inlining
the new methods did nothing alone. Neither did the check for a resend. The old shape of
`TakeDelivery` and the removal of the out parameter together took back about 1 ns, and D about
1.8 of the 2.6 ns. D is not a build that could ship: it loses the redirect, the resend and DUP.
The 0.7 ns it leaves is in what sessions need on this path or below what these runs resolve.
It was not looked for further.

**What 62dba11 does.** The out parameter is gone: a session's link that is no longer Active now
answers with an internal value, `Redirected`, that is not a member of `MqttSendResult` and never
reaches the host. Only the branch for a link that is not Active returns it, so a connection
without a session carries nothing for it. The waiting step is back inline in `TakeOpenStep`,
with the rarely taken body for the pieces of a large payload moved out instead.
`TakeDelivery` and `ActOnDecision` are marked `AggressiveInlining`, which was level on .NET 10
and 0.4 ns faster on .NET 11 in two pairs (45.01 and 45.10 without it, 44.62 and 44.65 with
it).

| `Pooled_TrySend` | .NET 10 before | .NET 10 after | .NET 11 before | .NET 11 after |
|---|---|---|---|---|
| Interleaved pair 1 | 44.66 | 46.10 | 49.15 | 44.62 |
| Interleaved pair 2 | 44.66 | 46.23 | 43.54 | 44.65 |
| Final pair | 44.00 | 46.11 | 44.34 | 44.17 |

The 49.15 stands alone: the same build measured 43.33 to 44.34 in every other run. In the
final pair (all ns):

| Benchmark | .NET 10 before | .NET 10 after | .NET 11 before | .NET 11 after |
|---|---|---|---|---|
| `Pooled_TrySend` | 44.00 | 46.11 | 44.34 | 44.17 |
| `Pooled_TrySend_WithLifetime` | 50.24 | 51.83 | 49.93 | 51.20 |
| `Pooled_TrySend_WithProperties` | 55.04 | 56.16 | 58.15 | 54.90 |
| `Burst_TrySend` | 47.59 | 49.70 | 46.96 | 52.77 |
| `Burst_TrySend_WithLifetime` | 53.73 | 55.51 | 53.36 | 65.62 |
| `Burst_TrySend_WithProperties` | 64.00 | 59.69 | 57.24 | 58.34 |

The `Burst` benchmarks are bimodal on this machine: "before" measured `Burst_TrySend` at 47.0
to 48.2 ns in most runs and at 53.1 to 53.3 in three, on .NET 10 and .NET 11 alike. Single
`Burst` figures are not read here. Allocation is unchanged in every run: 0 bytes per message
for a pooled queue, and 97 bytes for a burst that grows it.

## 5. The codec, the delivery encoding and the client

The first pair, before and 5d8aa4b (ns; allocations were identical, 0 bytes except
`PublishQoS1AwaitAck`'s 32):

| Benchmark | .NET 10 before | .NET 10 after | .NET 11 before | .NET 11 after |
|---|---|---|---|---|
| `DecodeConnect` | 28.38 | 28.05 | 28.46 | 28.47 |
| `EncodeConnAckUserProperties` | 1,066.3 | 1,072.7 | 908.8 | 909.6 |
| `EncodePublishQoS1` | 14.81 | 14.81 | 14.91 | 14.90 |
| `DecodePublishQoS1` | 24.28 | 8.56 | 7.86 | 7.81 |
| `SizeSizeWrite_Vouched`, topic 20 | 9.09 | 9.10 | 8.88 | 8.91 |
| `SizeSizeWrite_Vouched`, topic 60,000 | 981.7 | 968.2 | 985.9 | 967.6 |
| `ClientBenchmarks.PublishQoS0` | 68.47 | 68.85 | 68.49 | 68.83 |
| `ClientBenchmarks.ReceiveQoS1` | 102.61 | 100.43 | 101.97 | 104.35 |
| `ClientBenchmarks.PublishQoS1AwaitAck` | 1,999.8 | 1,935.6 | 1,445.2 | 1,351.4 |

The CONNECT and CONNACK codecs gained the fields of a session. They measured within 0.4 ns
(`DecodeConnect`) and 6.4 ns of 1,066 (`EncodeConnAckUserProperties`). The publish codec did
not change. The 24.28 of `DecodePublishQoS1` before on .NET 10 is one of that benchmark's two
modes: in the final pair it measured 8.50 before and 8.58 after. The client's publish path
gained a null check of its session at QoS 1 and 2. `PublishQoS0` does not reach it, and
measured within 0.4 ns. `PublishQoS1AwaitAck` waits for a loopback acknowledgement and moves by
hundreds of ns between runs: 2,002 against 2,466 and 2,089 against 1,553 in the final pair.
The final pair agrees with these figures within the same bounds, except where a benchmark
landed in its other mode: `PublishQoS0` measured 59.05 before on .NET 10 against 68.47 in this
pair.

## 6. The allocation tests

`dotnet test -c Release` on 62dba11 passed every test on both runtimes: 2,937 in
`MqttWire.Tests`, the client's and the server's `*AllocationTests` among them, and 66 in
`MqttWire.Interop.Tests`. The allocation tests measure a connection without a session, whose
paths are the ones measured above. A connection with a session pays for what it keeps. Its
records hold the message of each QoS 1 and 2 delivery in flight, so that a resumed link can
send it again. Their array of messages grows with the records' own, and the pool keeps it. A
message sent while the client is away is parked in a queue rented from the server's pool. On
the client, a session copies each QoS 1 and 2 PUBLISH into a buffer from the shared
`ArrayPool` until it is acknowledged. None of these paths is on a connection without a
session, and none was measured here.

## 7. The second review: ending many away sessions, and the client after the resumption fixes

Two changes of the review of 2026-12-12 touch a measured path. The registry kept its away
sessions in a list and found one to remove by a linear search, so the sweep or the stop that
ends N sessions at once did about N²/2 comparisons under the registry's lock. Each session now
keeps its place in the list, and removing one is one swap. The client's publish path now reads
one more field in its checks, whether a resumption still has publishes to send again, and so
does the end of each publish's write.

**The commits.** "Before" is 1d3e430, this branch before those changes, built and run from a
worktree of its own outside the repository, with the new benchmark copied into it. "After" is
the working tree that became the next commit, run from the branch's worktree. .NET SDK 11.0.101
for both; the same machine, BenchmarkDotNet and runtimes as section 2.

| What | Instrument | Runs, on 2026-12-12 (UTC) |
|---|---|---|
| Ending N away sessions | `AwaySessionBenchmarks`, new, with `--both-runtimes` | After from 09:21, then before from 09:23. |
| The client | `ClientBenchmarks`, with `--both-runtimes` | Before from 09:07, then after from 09:15. |
| The one client benchmark that moved | `ClientBenchmarks.PublishQoS0WithLargestCorrelationData`, with `--both-runtimes` | Before, after, before, after, from 09:28 to 09:32. |

`AwaySessionBenchmarks.Registry_EndAllAway` records N sessions as away and removes them all as
the sweep walks them, from the last to the first, in one hold of the lock. Mean, in µs:

| Sessions | Before, .NET 10 | After, .NET 10 | Before, .NET 11 | After, .NET 11 |
|---|---|---|---|---|
| 100 | 2.579 | 0.386 | 2.596 | 0.451 |
| 1,000 | 202.019 | 5.315 | 205.854 | 5.801 |
| 10,000 | 63,778.735 | 51.240 | 63,940.104 | 55.429 |

Both allocate nothing. Before grows with the square of the sessions: 64 ms of the registry's
lock, during which nothing is admitted, for 10,000 sessions that expire together. After grows
with their number.

`ClientBenchmarks`, mean in ns:

| Benchmark | Before, .NET 10 | After, .NET 10 | Before, .NET 11 | After, .NET 11 |
|---|---|---|---|---|
| `PublishQoS0` | 74.61 | 69.50 | 75.15 | 69.80 |
| `PublishQoS0WithProperties` | 123.00 | 118.26 | 116.66 | 119.81 |
| `PublishQoS0WithLargestCorrelationData` | 994.03 | 1,117.43 | 1,088.77 | 1,095.96 |
| `PublishQoS1AwaitAck` | 2,987.72 | 2,590.77 | 2,266.06 | 1,445.14 |
| `ReceiveQoS0` | 77.82 | 65.46 | 67.24 | 68.64 |
| `ReceiveQoS1` | 104.67 | 101.82 | 107.07 | 102.46 |
| `ReceiveQoS0WithProperties` | 245.96 | 239.55 | 237.37 | 233.45 |

Allocations are unchanged: none, and 32 bytes for `PublishQoS1AwaitAck`. The one figure that
moved against the change, `PublishQoS0WithLargestCorrelationData` on .NET 10, was run again
alone, interleaved, in µs:

| Run | .NET 10 | .NET 11 |
|---|---|---|
| Before | 1.085 | 1.063 |
| After | 1.096 | 1.075 |
| Before | 1.072 | 1.068 |
| After | 1.076 | 1.080 |

The two agree within each run's error of about 0.021 µs: the 994 ns of the first run was the
outlier. The change costs the client nothing these benchmarks can see.

## 8. The third review: what the reconnecting client notes when a connection ends

When a connection with a session ends, the reconnecting client notes, under its lock, the filters
the server may keep: every remembered one, and those whose unsubscribe had no answer. With even
one such unsubscribe it built a hash set over all the remembered filters to leave out the
duplicates, made a temporary list of the rest and grew the list it had just filled. Both tables
hold each filter once, so the list is now made in one piece, sized for both, and a filter whose
unsubscribe had no answer is added unless it is remembered again.

**The commits.** "Before" is 4d3d64d's code, moved unchanged into the method the benchmark calls
(`MqttWireReconnectingClient.SessionSnapshot`); "after" is the working tree that became the next
commit. Both were built and run from the branch's worktree, before first, on 2026-12-12: before
ended at 14:48 UTC, after at 14:53 UTC, with nothing else building. .NET SDK 11.0.101
for both; the same machine, BenchmarkDotNet and runtimes as section 2.

`SessionSnapshotBenchmarks.Reconnecting_SessionSnapshot`, new, with `--both-runtimes`:
`Remembered` filters, and `Unanswered` unsubscribes, of which the second is of a filter that is
remembered as well.

| Remembered | Unanswered | Before, .NET 10 | After, .NET 10 | Before, .NET 11 | After, .NET 11 | Allocated before | Allocated after |
|---|---|---|---|---|---|---|---|
| 16 | 0 | 46.38 ns | 43.77 ns | 26.82 ns | 27.40 ns | 184 B | 184 B |
| 16 | 1 | 249.80 ns | 47.29 ns | 251.82 ns | 34.02 ns | 1,184 B | 192 B |
| 16 | 2 | 254.31 ns | 51.43 ns | 248.73 ns | 38.40 ns | 1,184 B | 200 B |
| 4,095 | 0 | 8,990.38 ns | 8,711.04 ns | 5,022.85 ns | 4,936.90 ns | 32,816 B | 32,816 B |
| 4,095 | 1 | 56,660.72 ns | 8,820.06 ns | 51,038.06 ns | 5,609.47 ns | 195,960 B | 32,824 B |
| 4,095 | 2 | 56,258.32 ns | 8,860.37 ns | 50,549.06 ns | 5,766.57 ns | 195,960 B | 32,832 B |

The allocations are the same on both runtimes. With no unanswered unsubscribe nothing changed.
With one, the 4,095 remembered filters cost 191.4 KiB and about 51 to 57 µs of the lock before,
and 32.1 KiB and 6 to 9 µs after: the list alone, 8 bytes more for each filter added.
