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
- **The client's scratch buffer stays 256 bytes on the stack** (point 9 of section 7 of the
  design): `TryPublishWithProperties` takes 233 to 256 ns and allocates nothing; the properties
  are encoded into the scratch buffer and copied behind the header, so writing them straight into
  the packet, at the price of a second walk of the values, was not done.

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
about 150 ns more, and each further recipient 13 to 18 ns more.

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
