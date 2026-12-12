# What shared subscriptions cost

Issue #44 adds shared subscriptions to `MqttTopicRouter`
([the design](../specs/2026-12-12-shared-subscriptions-design.md)). Section 13 of the design
asks for these measurements:

- the router's publish path before and after, on .NET 10 and .NET 11;
- a publish to a group, for each policy;
- four publishers on one group, with the plain cursor and with an interlocked one;
- the memory of a member and of a group;
- the size of `TopicRoute`.

This report gives them all, and one experiment the numbers called for: a variant that leaves out the type test.

## 1. Summary

- **A publish to plain subscribers costs about 0.5 to 1.3 ns more per subscriber, and
  allocates what it did.** It allocates 88 bytes, the payload copy, before and after.
  - At 100 subscribers: 4,120 to 4,205 ns after, against 4,027 to 4,092 ns before. That is
    1 to 3%.
  - At 1 subscriber the difference is −0.9 to 2.5 ns on .NET 10 and 0.8 to 3.3 ns on
    .NET 11.
  - The design gives the whole publish path one code path, whether the option is on or off.
    So this is also the cost for a router that never turns the option on (section 3).
- **The type test is not that cost.** A variant marked group slots with a flag bit in
  `Options` and read the target with `Unsafe.As`, without a type test. It was faster than
  the branch in 5 of 12 cells and slower in 7, with no gain that held, so the branch keeps the
  type test (section 4). Where the rest goes was not found.
- **A publish to a group costs what a publish to one subscriber does,** within 6 ns:
  - 71 to 77 ns, against 67 to 77 ns, for 2 and 10 members and every policy.
  - A plain subscriber and two groups of one topic, three deliveries, take 164 to 168 ns.
  - None allocates more than the payload copy.
- **Four publishers on one group are no slower than four on one topic:** 84 to 91 ns against
  97 to 101 ns. An interlocked cursor was no faster under that contention, at 127 to 161 ns
  against 122 to 146 ns in a noisier session, so the plain cursor stays (section 5).
- **Memory:**
  - A member of a group costs the router what a plain subscription does: 164 to 193 bytes
    each, against 163 to 192.
  - A connection in a group of its own costs 380 to 409 bytes, against 387 to 416 for a
    topic of its own.
  - `TopicRoute` is 40 bytes on both runtimes, as it was before: the count of plain
    subscribers fills its padding. A `ShareGroup` is 56 bytes (section 6).
- **The allocation tests pass** on both runtimes. They include the new ones: a client's
  message to a subscriber and a group allocates only the payload copy, and a host's message
  to a group allocates nothing, for each policy.

## 2. What was measured

**The machine.** One machine: the Windows 11 Pro 10.0.26300 virtual machine of the earlier
reports, Apple Silicon at 3.07 GHz, 10 logical processors, Arm64.

**The software.**
- .NET SDK 11.0.101 (`dotnet --version`, the same for every build).
- The runtimes 10.0.16 and 11.0.1.
- BenchmarkDotNet 0.15.8, with the default job.
- Release builds.

**The commits.**
- "Before" is 0dce45a, `main`.
- "After" is 6f84b79, this branch with the code, tests and benchmarks. The commit after it
  changes only documentation.
- Each was built and run from a detached worktree of its own, outside the repository, with
  the command run from inside it.
- The two experiments were also worktrees of 6f84b79, changed by hand and never committed:
  - the flag bit (section 4);
  - the interlocked cursor (section 5).

| Round | Order | Note |
|---|---|---|
| 1, 2026-12-12 | before, after, `RouterSharedBenchmarks` and the contention cases of after, before, after | No other Claude Code session was running, and no build or test ran on the machine. |
| 2, 2026-12-12 | twice: before, after, flag bit; then after, interlocked for the group contention case | No build or test ran. Other sessions were not checked. The machine drifted: before's 100-subscriber case moved from 4,049 to 4,230 ns between the two passes. |

The commands, each from inside its worktree:

```
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*RouterBenchmarks.Router_Publish" "*RouterBenchmarks.Router_PublishFrom" "*RouterContentionBenchmarks.Router_FourPublishers"
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*RouterSharedBenchmarks*" "*RouterContentionBenchmarks.Router_FourPublishersToOne*"
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*RouterBenchmarks.Router_Publish"
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*RouterContentionBenchmarks.Router_FourPublishersToOneGroup"
```

## 3. The plain publish path

Round 1. `RouterBenchmarks` publishes a client's message to 1, 10 and 100 plain subscribers
of one topic. The router was created with the default options, so shared subscriptions are
off. Each cell gives the first pass, then the second.

| Benchmark | Subscribers | Runtime | Before (ns) | After (ns) |
|---|---|---|---|---|
| `Router_Publish` | 1 | .NET 10 | 66.68, 64.18 | 65.75, 65.44 |
| `Router_Publish` | 1 | .NET 11 | 66.14, 64.81 | 68.31, 68.09 |
| `Router_PublishFrom` | 1 | .NET 10 | 66.80, 65.17 | 66.86, 67.66 |
| `Router_PublishFrom` | 1 | .NET 11 | 66.71, 65.98 | 67.49, 67.75 |
| `Router_Publish` | 10 | .NET 10 | 443.13, 434.67 | 438.14, 442.70 |
| `Router_Publish` | 10 | .NET 11 | 431.16, 428.40 | 439.90, 437.98 |
| `Router_PublishFrom` | 10 | .NET 10 | 438.37, 429.85 | 443.22, 439.37 |
| `Router_PublishFrom` | 10 | .NET 11 | 433.67, 428.55 | 437.56, 441.28 |
| `Router_Publish` | 100 | .NET 10 | 4,059.54, 4,056.87 | 4,166.50, 4,168.08 |
| `Router_Publish` | 100 | .NET 11 | 4,075.79, 4,027.04 | 4,119.97, 4,155.94 |
| `Router_PublishFrom` | 100 | .NET 10 | 4,092.31, 4,045.03 | 4,171.79, 4,147.69 |
| `Router_PublishFrom` | 100 | .NET 11 | 4,078.29, 4,072.58 | 4,151.33, 4,204.72 |
| `Router_FourPublishers` | 1 | .NET 10 | 23.62, 20.92 | 21.47, 24.16 |
| `Router_FourPublishers` | 1 | .NET 11 | 21.93, 20.38 | 21.92, 20.65 |

Every row allocated 88 bytes, before and after.

- At 100 subscribers, after is slower than before in each of the 8 pairs, by 44 to 132 ns.
- At 10 subscribers, after is slower in 7 of 8 pairs.
- `Router_FourPublishers`, four threads on one topic with one subscriber, is within the
  noise of its own runs.

What changed in the loop:
- `RouteMember.Connection` became `object? Target`.
- A type test tells a connection from a group.
- The delivery became a call that the JIT inlines on one arm, with a call to `SendToOne` on
  the other arm.

## 4. The flag-bit experiment

The design allows a flag bit and `Unsafe.As` in place of the type test, if the benchmark
shows the test. In the variant:
- a group's slot took `Options = 0x80`;
- the loop read `Unsafe.As<MqttWireConnection>(target)` when the bit was clear.

Round 2, `Router_Publish`, each cell giving the first pass, then the second:

| Subscribers | Runtime | Before (ns) | After (ns) | Flag bit (ns) |
|---|---|---|---|---|
| 1 | .NET 10 | 64.66, 68.41 | 66.44, 68.39 | 65.10, 71.85 |
| 1 | .NET 11 | 65.80, 67.32 | 68.91, 69.84 | 68.06, 70.36 |
| 10 | .NET 10 | 431.90, 451.37 | 455.61, 464.09 | 440.41, 466.19 |
| 10 | .NET 11 | 428.29, 437.25 | 445.37, 453.32 | 458.74, 462.90 |
| 100 | .NET 10 | 4,049.44, 4,229.52 | 4,191.49, 4,339.62 | 4,288.78, 4,276.50 |
| 100 | .NET 11 | 4,058.84, 4,180.97 | 4,217.09, 4,346.57 | 4,274.31, 4,305.55 |

- Against after in the same pass, the flag bit is faster in 5 of the 12 cells and slower in
  7. It is slower in both runtimes' first pass at 100 subscribers and faster in their
  second: no gain holds.
- After is again slower than before at 100 subscribers in each pass, by 110 to 166 ns.

The type test therefore stays: it needs no bit that every change has to keep right.

## 5. Groups

Round 1, `RouterSharedBenchmarks`. Each group's members are subscribed at QoS 1, and a host's
message is published at QoS 1. The baseline is a publish to one plain subscriber in the same
router. The last column is a plain subscriber and two groups of one topic, so three deliveries.

| Members | Policy | Runtime | One subscriber (ns) | A group (ns) | Subscriber and two groups (ns) |
|---|---|---|---|---|---|
| 2 | RoundRobin | .NET 10 | 67.55 | 71.12 | 163.67 |
| 2 | RoundRobin | .NET 11 | 69.57 | 72.95 | 168.12 |
| 2 | LeastQueued | .NET 10 | 68.07 | 71.09 | 166.42 |
| 2 | LeastQueued | .NET 11 | 72.73 | 76.56 | 165.58 |
| 2 | Random | .NET 10 | 67.29 | 72.39 | 167.09 |
| 2 | Random | .NET 11 | 68.05 | 73.31 | 164.62 |
| 10 | RoundRobin | .NET 10 | 76.59 | 72.11 | 165.75 |
| 10 | RoundRobin | .NET 11 | 69.35 | 75.48 | 164.11 |
| 10 | LeastQueued | .NET 10 | 67.35 | 72.23 | 168.36 |
| 10 | LeastQueued | .NET 11 | 71.49 | 72.86 | 165.45 |
| 10 | Random | .NET 10 | 71.43 | 72.57 | 166.85 |
| 10 | Random | .NET 11 | 68.40 | 72.19 | 164.46 |

Every row allocated 88 bytes.

- A group of 10 costs what a group of 2 does: the walk ends at the first member that takes
  the message.
- `LeastQueued` reads each connected member's byte count. With idle members that read costs
  no more than the cursor.

`RouterContentionBenchmarks`, four threads publishing at once, with one subscriber or one
group of two:

| Benchmark | Runtime | Round 1 (ns) |
|---|---|---|
| `Router_FourPublishersToOneTopic` | .NET 10 | 97.16 |
| `Router_FourPublishersToOneGroup` | .NET 10 | 90.85 |
| `Router_FourPublishersToOneTopic` | .NET 11 | 101.09 |
| `Router_FourPublishersToOneGroup` | .NET 11 | 84.38 |

**The cursor.** In the design, the round-robin cursor is read and written without an
interlocked operation: two publishes at once can pick the same member. The variant took
`Interlocked.Increment` of the cursor for `RoundRobin`. Round 2, interleaved:

| Runtime | Plain cursor (ns) | Interlocked (ns) |
|---|---|---|
| .NET 10 | 122.2, 145.7 | 130.9, 161.3 |
| .NET 11 | 123.2, 124.0 | 127.0, 152.1 |

The interlocked cursor is no faster and probably slower, so the design keeps the plain
cursor. Round 2 is slower than round 1 for both versions, which is the drift noted in
section 2.

## 6. Memory

**The router.** From `TopicRouterCostTests`, at 2,000 connections, as bytes per connection.
The smallest of three attempts is the measure, and each cell gives all three.

| Case | .NET 10 | .NET 11 |
|---|---|---|
| A plain subscription to one shared topic | 192, 192, 192 | 163, 192, 192 |
| A plain subscription to a topic of its own | 387, 387, 387 | 387, 416, 416 |
| A member of one group | 164, 193, 164 | 164, 164, 193 |
| A member of a group of its own (one topic each) | 380, 409, 380 | 409, 409, 380 |

These were measured at 414ba35, which has the same router as 6f84b79.

- The plain cases match [the router's report](2026-12-topic-router.md), at 165 to 190 and
  360 to 415.
- The tests bound a member at 256 bytes and a group of its own at 512.

**The objects.** Measured with `GC.GetAllocatedBytesForCurrentThread()` around one
constructor, less its initial slot array of 56 bytes, at 6f84b79, on both runtimes alike:

| Object | Bytes |
|---|---|
| `TopicRoute` | 40 |
| `ShareGroup` | 56 |

- On `main`, `TopicRoute` had 20 bytes of fields: the slot array, the topic and `_live`. The
  added count of plain subscribers takes the 4 bytes of padding, so the object stays at
  40 bytes.
- `ShareGroup` adds its parent, its slot in the parent and the cursor.
- A connection that is in no group costs no byte more: `MqttWireConnection` gained no field.

## 7. After the review

The review of the pull request changed three things:
- the random pick draws among the connected members when the slot drawn holds none;
- the least queued pick leaves out the connection that `except` names;
- a group whose one member is that connection is skipped before the payload is copied.

All three are in 13641d9. The plain walk now decides what it leaves out in an inlined helper.

`Router_Publish` was measured for 29e2b41 (before the review's changes) and 54e0468, run
alternately, with the same commands and on the same day:

| Subscribers | Runtime | 29e2b41 (ns) | 54e0468 (ns) |
|---|---|---|---|
| 1 | .NET 10 | 71.18, 71.83 | 69.24, 70.45 |
| 1 | .NET 11 | 73.55, 73.04 | 73.97, 74.74 |
| 10 | .NET 10 | 485.34, 480.31 | 480.51, 479.01 |
| 10 | .NET 11 | 472.48, 479.10 | 475.48, 476.47 |
| 100 | .NET 10 | 4,548.88, 4,508.56 | 4,507.25, 4,555.55 |
| 100 | .NET 11 | 4,471.20, 4,471.30 | 4,497.74, 4,534.61 |

The two commits measure within 1.5% of each other, in both directions.

**One run was misleading.** An earlier, single pass ran 29e2b41 and then 54e0468, rather than
alternating them. It put 54e0468 about 300 ns slower at 100 subscribers, and about 5 ns slower
for a publish to a group. Run alternately, the difference at 100 subscribers is gone: in the
single pass the machine had drifted. On this day every figure was 5 to 7% above the runs of
sections 3 to 5, so the figures of the two days are not compared.

The cost tests now read the heap as its size less its free space, after the collections
(54e0468). With that reading they gave the figures of section 6 again, on both runtimes, in two
runs each.

