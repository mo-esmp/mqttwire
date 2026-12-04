# What the properties of a PUBLISH cost

Issue #38 passes the properties of a PUBLISH to the host and the client: `MqttPublish` reads them,
`TrySend` and the client's `PublishAsync` and `TryPublish` send them, `MqttTopicRouter` sends them
on and keeps a retained message's, and a waiting delivery's slot grows from 32 bytes to 40
([the design](../specs/2026-12-03-publish-properties-design.md)). This report measures what that
added to the paths that were there, without properties, and what the new paths cost.

## 1. Summary

- **A publish without properties allocates what it did, everywhere except a retained message**,
  which is 8 bytes larger (section 6), and a message that waits behind a held write, whose slot
  is 8 bytes larger (section 5).
- **It does not cost the same time on every path, which the design's goal was** (section 10 of
  the design: "must not move"). The owner accepted what is left, after four rounds of changes
  made to bring it down (section 3):
  - **The server's `TrySend`: 3 ns more,** 41.0 to 41.5 ns before and 43.7 to 44.6 after, in two
    interleaved pairs on each runtime. It is the 40-byte slot, which is copied on the way to
    the encoder, and the length of the properties that the size checks now add.
  - **The router: 7 to 10 ns more at 1 subscriber,** 50 to 53 ns before and 60 to 61 after; **about
    5% more at 10 and 100,** 15 to 25 ns and 150 to 215 ns. That is about 1.6 ns for each
    recipient, the send above, and about 6 ns for each publish, the wider internal call that
    carries the lifetime and the properties.
  - **The client's `PublishAsync` at QoS 0: 2 to 8 ns more,** 60 to 67 ns before and 67 to 70
    after, with standard deviations of up to 6 ns. `TryPublish` is within its own noise: 146 to
    155 ns before, 152 to 159 after, with standard deviations of 7 to 9 ns.
  - **The server's delivery encoding: 0.5 to 1 ns more,** 7.8 to 8.4 ns before and 8.7 to 8.9
    after in the four runs of the pairs.
  - **The codec's encode and decode and the client's receive did not move** beyond what two runs
    of the same build differ by.
- **A publish with five properties** (a payload format, a content type, a response topic, 16 bytes
  of correlation data and two user properties, 106 bytes in all):
  - **the client sends it in 129 to 137 ns at QoS 0 and reads it in 239 to 261 ns,** and
    allocates nothing either way;
  - **the server takes it in 55 to 59 ns,** against 45 for one without, and allocates nothing;
  - **the router sends it on to one subscriber in 203 to 217 ns and allocates 224 bytes,** the copy
    of the payload and the one copy of the properties that every recipient shares, against 88
    bytes without.
- **A waiting delivery costs 97 bytes, against 78,** in a batch of 100 that regrows its queue each
  time; a batch of 64, whose queue the server's pool keeps, allocates nothing before and after.
- **The client's scratch buffer was replaced in review** (section 8): the properties are written
  straight into the packet, and a publish with 65,535 bytes of Correlation Data takes 1.02 to
  1.06 µs where it took 2.01 to 2.09.
- **The review's other changes** (section 8): a kept value's Payload Format Indicator is read in
  2.4 ns where it took 617, behind 128 user properties; a client's publish with a lifetime is
  copied for its subscribers in 37 ns where it took 110 to 118; and the router sends it on to one
  subscriber in 111 to 130 ns where it took 194 to 215, with one deadline for all of them.

## 2. What was measured

On one machine: Windows 11 10.0.26300 on arm64, a virtual machine on Apple Silicon with 10
logical processors; .NET SDK 11.0.100 (`dotnet --version`, the same for both builds); the
runtimes 10.0.15 and 11.0.0; BenchmarkDotNet 0.15.8, default job; Release builds.

**The commits.** "Before" is 34ad147, `main` with retained messages (#37). "After" is this branch,
the commit the pull request adds on top of it. Each was built and run from a worktree of its own,
with the command run from inside that worktree. The "before" worktree had one file added that
`main` does not have, `HeldWriteBenchmarks.cs`, without its cases that need the new API, and the
held link it uses added to `ServerConnections.cs`, so that the same benchmark measures both. The
other benchmarks are those of `main`; the branch adds cases to them and leaves the ones measured
here as they were.

| What | Instrument | Runs |
|---|---|---|
| Every path without properties, before and after | `ClientBenchmarks` (`PublishQoS0`, `ReceiveQoS0`), `CodecBenchmarks` (`DecodePublishQoS1`, `EncodePublishQoS1`), `DeliveryEncodingBenchmarks` (`SizeSizeWrite_Vouched`), `HeldWriteBenchmarks` (`Pooled_TrySend`, `Burst_TrySend`), `RouterBenchmarks` (`Router_Publish`), `UnreadPublishBenchmarks` (`TryPublish`), with `--both-runtimes` | Two pairs on 2026-12-04, in the order before, after, before, after, from 02:15 to 02:56 |
| The same, after the last changes of section 3 | The paths those changes touch: `PublishQoS0`, `Pooled_TrySend`, `Burst_TrySend`, `Router_Publish`, `TryPublish` | Two more pairs, before, after, before, after, from 03:00 to 03:27 |
| The full suites, before and after | `ClientBenchmarks`, `CodecBenchmarks`, `DeliveryEncodingBenchmarks`, `HeldWriteBenchmarks`, `RouterBenchmarks`, `RetainedPublishBenchmarks`, `UnreadPublishBenchmarks` | One run of each, from 22:53 on 2026-12-03 to 00:55 on 2026-12-04 |
| The new paths, on the final code | Every `*WithProperties*` case, `Router_PublishFrom*`, `RetainedPublishBenchmarks`, `DeliveryEncodingBenchmarks`, `HeldWriteBenchmarks` | One run of the branch, from 10:37 to 11:21 on 2026-12-04 |

No build or test ran during the pairs. During the last run a few rows were disturbed, with a
standard deviation of a tenth or more of the mean: the retained publish that repeats a message of
4 KiB on .NET 11 (2,194 ns, against 483 on .NET 10), `RetainThenPublish_TwoCopies` with 10
subscribers and 16 bytes on .NET 10, and `Router_PublishFrom` at 100 subscribers. They are left
out of what follows; the full run before it gives the same rows undisturbed.

The commands, each from inside its worktree:

```
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*Microbench.ClientBenchmarks.PublishQoS0" "*Microbench.ClientBenchmarks.ReceiveQoS0" "*CodecBenchmarks.DecodePublishQoS1" "*CodecBenchmarks.EncodePublishQoS1" "*SizeSizeWrite_Vouched" "*HeldWriteBenchmarks.Pooled_TrySend" "*HeldWriteBenchmarks.Burst_TrySend" "*RouterBenchmarks.Router_Publish" "*UnreadPublishBenchmarks.TryPublish"
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*Microbench.ClientBenchmarks.PublishQoS0" "*HeldWriteBenchmarks.Pooled_TrySend" "*HeldWriteBenchmarks.Burst_TrySend" "*RouterBenchmarks.Router_Publish" "*UnreadPublishBenchmarks.TryPublish"
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*WithProperties*" "*RouterBenchmarks.Router_PublishFrom*" "*RetainedPublishBenchmarks*" "*DeliveryEncodingBenchmarks*" "*HeldWriteBenchmarks*"
```

**The held write** (`HeldWriteBenchmarks`, new). A server connection's link holds one write,
`TrySend` sends a batch behind it, and the link then lets it go, so that every message but the
first waits in a slot and is encoded when the queue drains. `Pooled_` sends a batch of 64, whose
queue the server's pool keeps; `Burst_` a batch of 100, whose queue of 128 slots it does not keep,
so that the batch pays for its slots each time. The figures are for one message.

**The properties** of every `WithProperties` case are the same five (`BenchPackets.Properties`): a
payload format of UTF-8, a content type of 16 bytes, a response topic of 16, correlation data of 16
and two user properties, 106 bytes on the wire.

## 3. What was changed to keep a publish without properties where it was

The first full run after the change measured more than the pairs above, on every path that
sends. Each change below was measured in a pair before it was kept:

| Where | Change |
|---|---|
| The codec | `PublishCodec` writes a publish without properties as before, and a separate method writes the property block when there is one. |
| The client | The overloads without properties go straight to the topic's encoding, past the checks and the measurement of the properties; the properties are written by a method of their own, which is not inlined. |
| The server | `TrySend` without a lifetime and without properties takes the delivery itself again, instead of forwarding to the overload that has both; the router calls an internal `SendRouted`, which skips the checks it has made already. |
| The router | A publish whose property block is empty is sent on without reading its lifetime and without copying its properties. |

## 4. Without properties, before and after

Two pairs each, in ns; "before, after" for each pair. The first block is the last two pairs
(03:00 to 03:27), the second the two before it (02:15 to 02:56) for the paths the last changes did
not touch.

| Benchmark | Runtime | Pair 1 | Pair 2 | Allocated |
|---|---|---|---|---|
| Client `PublishQoS0` | .NET 10 | 60.6, 68.2 | 65.4, 70.3 | none, both |
| | .NET 11 | 67.1, 69.5 | 63.9, 66.8 | none, both |
| Client `TryPublish` | .NET 10 | 155.1, 156.8 | 150.8, 159.3 | none, both |
| | .NET 11 | 145.7, 153.8 | 147.3, 151.6 | none, both |
| `Pooled_TrySend` | .NET 10 | 41.5, 44.6 | 41.2, 44.5 | none, both |
| | .NET 11 | 41.0, 43.9 | 41.0, 43.7 | none, both |
| `Burst_TrySend` | .NET 10 | 45.1, 47.9 | 44.6, 48.1 | 78 B, 97 B |
| | .NET 11 | 44.1, 47.3 | 43.9, 47.2 | 78 B, 97 B |
| `Router_Publish`, 1 subscriber | .NET 10 | 50.5, 60.8 | 50.3, 59.8 | 88 B, both |
| | .NET 11 | 53.0, 60.8 | 53.1, 61.2 | 88 B, both |
| `Router_Publish`, 10 subscribers | .NET 10 | 397.7, 419.0 | 402.4, 417.5 | 88 B, both |
| | .NET 11 | 395.7, 420.5 | 394.1, 419.5 | 88 B, both |
| `Router_Publish`, 100 subscribers | .NET 10 | 3,794, 3,942 | 3,786, 3,958 | 88 B, both |
| | .NET 11 | 3,753, 3,960 | 3,752, 3,968 | 88 B, both |

| Benchmark | Runtime | Before | After | Allocated |
|---|---|---|---|---|
| Client `ReceiveQoS0` | both | about 69 | 67 to 70 | none, both |
| `DecodePublishQoS1` | .NET 10, .NET 11 | 8.6, 7.9 | the same within 0.2 | none, both |
| `EncodePublishQoS1` | .NET 10, .NET 11 | 15.2, 15.1 | 14.8, 15.5 | none, both |
| `SizeSizeWrite_Vouched`, topic of 20 bytes | .NET 10, .NET 11 | 8.3 to 8.4, 7.8 to 7.9 | 8.9, 8.7 to 8.9 | none, both |

One "after" run of `EncodePublishQoS1` on .NET 10 measured 21.4 ns; the other pair measured 14.8,
and the encoder of a publish without properties is the code it was before. It is the layout of the
benchmark process.

The router's figures fit a cost of about 6 ns for each publish and about 1.6 ns for each recipient:
7 to 10 ns at 1 subscriber, 15 to 25 at 10, 148 to 216 at 100. The send to each recipient is what
`Pooled_TrySend` measures, 3 ns more; the router's loop measures less than that, since the router
calls `SendRouted`, which does not check again what the router has checked.

## 5. A message that waits

`HeldWriteBenchmarks`, in ns for one message, on the final code; the "before" is the full run of
34ad147.

| Benchmark | .NET 10 before | .NET 10 after | .NET 11 before | .NET 11 after | Allocated before, after |
|---|---|---|---|---|---|
| `Pooled_TrySend` | 42.7 | 45.5 | 45.0 (median) | 45.1 | none, none |
| `Pooled_TrySend_WithLifetime` | 49.8 | 51.9 | 49.5 | 51.6 | none, none |
| `Pooled_TrySend_WithProperties` | — | 55.7 | — | 56.5 | none |
| `Burst_TrySend` | 47.9 | 49.4 | 47.4 | 48.4 | 78 B, 97 B |
| `Burst_TrySend_WithLifetime` | 54.9 | 55.8 | 55.7 | 55.6 | 78 B, 97 B |
| `Burst_TrySend_WithProperties` | — | 63.6 | — | 61.0 | 97 B |

The 19 bytes more for each message of a burst are the queues the batch grows through, whose slots
are 8 bytes larger. Properties add nothing to it: the slot references the host's array.

## 6. With properties

On the final code, in ns. The full run before it, on the code before section 3's last changes,
measured the same within 13 ns, apart from the router at 100 subscribers (5,355 and 5,391 ns).

| Benchmark | .NET 10 | .NET 11 | Allocated |
|---|---|---|---|
| Client `PublishQoS0WithProperties` | 132.5 | 128.7 | none |
| Client `ReceiveQoS0WithProperties`, read | 250.8 | 260.5 | none |
| Client `TryPublishWithProperties` | 233.3 | 255.5 | none |
| `EncodePublishQoS1WithProperties` | 25.5 | 21.1 | none |
| `DecodePublishQoS1WithProperties`, read | 167.7 | 158.5 | none |
| `SizeSizeWrite_VouchedWithProperties`, topic of 20 bytes | 15.2 | 16.1 | none |
| `Router_PublishFromWithProperties`, 1 subscriber | 212.7 | 202.8 | 224 B |
| `Router_PublishFromWithProperties`, 10 subscribers | 743.4 | 733.5 (the full run) | 224 B |
| `Router_PublishFromWithProperties`, 100 subscribers | 5,583 (disturbed) | 5,110 | 224 B |

The receive and the decode read every one of the five, the two user properties included; a publish
whose properties nobody reads costs what it did (section 4, `ReceiveQoS0`).

The router copies the properties once, for all recipients: 136 bytes more than a publish without
properties, the array of 106 bytes and its header. With them, a publish to one subscriber takes
about 150 ns more, and each further recipient 13 to 18 ns more. Section 8 brings the first figure
down to about 55 ns.

**A retained publish with properties** (`RetainedPublishBenchmarks`, 1 subscriber):

| Benchmark | Payload | .NET 10 | .NET 11 | Allocated |
|---|---|---|---|---|
| `RetainThenPublishWithProperties_Changes` | 16 B | 225.5 | 229.5 | 424 B |
| | 4 KiB | 648.3 | 673.4 | 8,584 B |
| `RetainThenPublishWithProperties_Repeats` | 16 B | 134.0 | 136.2 | 176 B |
| | 4 KiB | 483.4 | 465.3 (the full run) | 4,256 B |
| `RetainThenPublish_TwoCopies`, without properties | 16 B | 164.5 | 175.6 | 152 B, against 144 |
| | 4 KiB | 554.8 | 589.9 | 8,312 B, against 8,304 |

A retained message without properties is 8 bytes larger: `RetainedMessage` holds the properties'
array, `null` for none. One that changes keeps a copy of its properties beside the copy of its
payload; one that repeats the message kept allocates only what a publish without the retain flag
does, the copy of the payload and of the properties that the subscribers share.

The times of `RetainThenPublish_TwoCopies` at 16 bytes are 157 and 167 ns in the branch's full
run, against 138 and 135 in the full run of 34ad147 the same evening; it was not measured in a
pair. The 8 bytes are certain; the time is the router's cost of section 4, about 7 to 10 ns for a
publish, plus what the run does not settle.

## 7. What was not measured

- An idle connection's memory (design 6.14): nothing is added to a connection or to a client, so
  the idle-memory benchmark was not run.
- The client's receive of a publish whose properties are read in part: the design's cost is
  that of the properties read.
- Linux: CI runs the tests there, not the benchmarks.

## 8. Changed in review

The review of the pull request changed seven things
([the design](../specs/2026-12-03-publish-properties-design.md), section 11). This section
measures the five that touch a hot path. "Before" is be58245, the pull request as it was
reviewed. "After" is the commit that answers the review, on top of it. Both were built and run
from worktrees of their own outside the repository, on the machine of section 2, with .NET SDK
11.0.100 for both. The "before" worktree had the same benchmark files as the "after" one:
`MessagePropertiesBenchmarks.cs` (new), the case added to `ClientBenchmarks.cs`, and the router's
clock below.

| What | Instrument | Runs |
|---|---|---|
| The readers, the copy and the client | `MessagePropertiesBenchmarks` (new), `ClientBenchmarks` (`PublishQoS0`, `PublishQoS0WithProperties`, `PublishQoS0WithLargestCorrelationData`, new) | One pair on 2026-12-04, before from 17:04, after from 17:13 |
| The router | `RouterBenchmarks` (`Router_PublishFrom`, `Router_PublishFromWithProperties`), the router on the server's clock | Two pairs, before, after, before, after, from 17:45 to 18:02 |

```
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*MessagePropertiesBenchmarks*" "*ClientBenchmarks.PublishQoS0*" "*RouterBenchmarks.Router_PublishFrom*"
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*RouterBenchmarks.Router_PublishFrom*"
```

**The readers of a kept value walk once.** `MessagePropertiesBenchmarks` keeps a value with a
Payload Format Indicator, 4 bytes of Correlation Data and 128 short user properties behind them.

| Benchmark | .NET 10 before | .NET 10 after | .NET 11 before | .NET 11 after | Allocated |
|---|---|---|---|---|---|
| `ReadPayloadFormat` | 616.9 | 2.44 | 617.6 | 2.46 | none |
| `ReadCorrelationData` | 581.1 | 5.26 | 577.7 | 5.29 | none |
| `CopyFromPublishWithLifetime` | 117.5 | 36.6 | 110.1 | 36.8 | 136 B, both |

`CopyFromPublishWithLifetime` copies what a client's publish with a Message Expiry Interval and
the five properties of section 2 sends on. It measures the interval out with no walk, and copies
around it after a walk that stops at it. Both figures include the walk that rebuilds the block
from its bytes, which the benchmark makes on each call.

**The client writes the properties into the packet.**

| Benchmark | .NET 10 before | .NET 10 after | .NET 11 before | .NET 11 after | Allocated |
|---|---|---|---|---|---|
| `PublishQoS0WithLargestCorrelationData` | 2,086 | 1,061 | 2,007 | 1,020 | none, both |
| `PublishQoS0WithProperties` | 137.3 | 122.8 | 130.5 | 122.7 | none, both |
| `PublishQoS0`, without properties | 73.2 | 70.3 | 75.5 | 73.6 | none, both |

Before, 65,535 bytes of Correlation Data were encoded into a second buffer rented from the pool,
and copied into the packet. Now the one rent is the packet's. The publish without properties
did not change; its standard deviations are 0.8 to 6.7 ns.

**The router, with one deadline for all subscribers.** The router of `RouterBenchmarks` ran on
`TimeProvider.System`, and its server on a clock that stands still. So the benchmark measured a
look at the system clock for each subscriber that the router reads, and none for the one the
connection reads. A host has one clock for both: the registration gives the server
`TimeProvider.System`, which the router's public constructor takes too. The first run of the
fix measured on those two clocks, and cost about 16 ns more for each subscriber:
5,051 ns before and 6,693 after at 100 subscribers on .NET 10. That was the router's look at
the system clock, made in addition to the connection's. The fix now hands the connection's
reading to the lifetime when the two clocks are one. The benchmark's router now takes the
server's clock, as a host's does, in both worktrees, so the look at the clock costs the same
before and after and is not in the difference.

| Benchmark | Subscribers | .NET 10 before | .NET 10 after | .NET 11 before | .NET 11 after | Allocated |
|---|---|---|---|---|---|---|
| `Router_PublishFromWithProperties` | 1 | 208.9, 214.7 | 126.0, 118.0 | 194.7, 193.6 | 110.8, 129.7 | 224 B, both |
| | 10 | 684.1, 691.6 | 591.7, 592.0 | 652.0, 660.5 | 574.4, 577.0 | 224 B, both |
| | 100 | 5,052, 5,050 | 5,137, 5,060 | 4,875, 4,890 | 4,984, 4,999 | 224 B, both |
| `Router_PublishFrom`, without properties | 1 | 59.4, 60.1 | 65.1, 65.4 | 60.8, 61.0 | 63.4, 63.1 | 88 B, both |
| | 10 | 411.7, 459.6 | 418.7, 458.7 | 414.3, 414.0 | 429.0, 427.9 | 88 B, both |
| | 100 | 3,909, 3,910 | 3,964, 3,963 | 3,930, 3,932 | 4,044, 4,046 | 88 B, both |

- **A publish with a lifetime and properties costs about 85 to 95 ns less** at 1 and 10
  subscribers. It is the walks of the block that are no longer made: the copy is measured with
  no walk and copied after a walk that stops at the interval.
- **For each further subscriber it costs about 1 ns more**: 10 to 110 ns at 100. That is the
  lifetime counted once for the whole fan-out. Each subscriber is handed what is left of it,
  where before it was handed the interval as it came.
- **A publish without properties costs 2.5 to 6 ns more at 1 subscriber, and up to about
  1 ns more for each further subscriber** (54 ns on .NET 10 and 114 ns on .NET 11 at 100). It
  reads no clock, as before. What is left is the router's send, which is now an instance method
  that carries the lifetime (an empty one here) to each connection and stops when a connection
  answers that it has expired. Differences of a few nanoseconds can come from where the code
  lies in memory ([an example](2026-11-net11.md)), but the two pairs agree on these.
