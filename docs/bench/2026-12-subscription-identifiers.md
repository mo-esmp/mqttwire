# What subscription identifiers cost

Issue #45 adds subscription identifiers: the server hands the identifier of a SUBSCRIBE to the
host and `TrySend` writes one with a delivery, `MqttTopicRouter` keeps each subscription's and
sends it, and the client subscribes with one and reads those of a message
([the design](../specs/2026-12-12-subscription-identifiers-design.md)). Section 10 of the design
asks that the paths that were there do not move, and for the cost of the new ones. This report
measures both, and two changes the measurements called for (sections 5 and 7.2). One
difference it found is not explained (section 7.3). Section 10 measures a change the review of
the pull request called for, in the reconnecting client.

## 1. Summary

- **Nothing allocates more.** Every benchmark allocates the bytes it did, and the cases with an
  identifier allocate what the same cases without one do.
- **Nothing grew.** A waiting delivery is 40 bytes and a member of a route 16, as before; a
  client that never connects allocates 528 bytes before and after, on both runtimes.
  `MqttSubscribeOptions` is 8 bytes where it was 1 (section 8).
- **Without an identifier, the codec, the delivery's encoding, the router's publish and the
  client did not move** beyond what two runs of one build differ by (sections 3 and 7), but
  for what the next four points name:
  - `EncodePublishQoS1` 14.83 ns before and 14.95 after on .NET 10, 14.51 and 14.55 on .NET 11;
  - the delivery's encoding 9.18 ns before and 9.13 after, and 8.93 and 8.94;
  - `Router_Publish` to 100 subscribers 4,139 to 4,198 ns before and 4,150 to 4,228 after on
    .NET 10, and 4,162 to 4,196 before and 4,149 to 4,162 after on .NET 11, in three pairs.
- **Without an identifier, three things did move:**
  - **The plain `TrySend` on .NET 11: 0.6 to 0.9 ns more,** 44.6 to 44.9 ns before and 45.3 to
    45.6 after in three pairs. On .NET 10 it is level, 46.0 to 46.2 before and 45.8 to 46.2
    after.
  - **A subscribe and unsubscribe in the router: 2 to 4 ns more,** 82.1 to 86.1 ns on .NET 10
    and 76.6 to 78.4 on .NET 11. A subscribe that repeats one is 0.2 to 0.9 ns more, at 18 ns
    (section 6). The options of a subscribe are 8 bytes now.
  - **`TrySend` with properties on .NET 11: 1 to 2 ns more,** 58.8 to 59.2 ns before and 60.0
    to 61.2 after, on the final code. On .NET 10 the same send is 2 to 3 ns faster than before
    (section 5). The router's publish of a message with a lifetime and properties shows the
    same on .NET 11, as about 1 ns for each recipient (section 7.3).
- **Two costs were found and removed.**
  - **The overloads of `TrySend` that carry something** (section 5). As first written, those
    with a lifetime or properties called a private method that held their body, and a retained
    message sent at a subscribe took about 2 ns more: 84.0 to 85.2 ns before and 85.5 to 87.7
    after on .NET 10, 80.7 to 81.6 and 83.1 to 83.3 on .NET 11. That method is now compiled
    into each overload: the retained send takes 83.1 to 83.6 ns and 80.0 to 80.6, and a
    `TrySend` with a lifetime 50.0 to 50.6 ns where it took 51.3 to 52.5 before the branch.
  - **The decode of a PUBLISH with properties on .NET 10** (section 7.2). It took 160.0 to
    163.0 ns on the branch, and 171.6 twice, where it took 153.0 to 158.8 before: the loop
    that validates a property block held a new choice between two reason codes. The choice is
    now in a method of its own, and the decode takes 152.1 to 156.7 ns. On .NET 11 it did not
    move.
- **One difference is not explained** (section 7.3). The router's publish of a client's
  message with a lifetime and properties, to 100 subscribers on .NET 10, took 5,254 to 5,394
  ns before in thirteen runs. On the branch eight of twenty runs measured 5,466 to 6,791 ns,
  in stretches of the session, and the other twelve 5,302 to 5,412. With dynamic PGO off no run
  is slow and the branch takes 2 to 5% more. At 1 and 10 subscribers, on .NET 11 and for
  every publish without a lifetime it is level, or 1 ns more for each recipient. The cause was
  not found.
- **Two are not settled.** The client's QoS 1 publish that waits for its acknowledgement read
  14 to 558 ns more on the final code on .NET 11 in six pairs, at 1,300 to 2,000 ns, in a
  benchmark whose runs differ by as much; the branch changes no code on its path (section
  7.1). And `Router_CheckAndPublish` to 100 subscribers on .NET 10 read 2.6 and 2.9% more in
  its two pairs, where `Router_Publish` is within 0.7% (section 7.4).
- **With an identifier:**
  - **`TrySend` takes 7 to 9 ns more than a plain one,** 54.5 to 54.7 ns on .NET 10 and 52.5 to
    52.8 on .NET 11, against 45.9 to 46.1 and 45.4 to 45.5. That is beside a send with a
    lifetime (50.0 to 50.6) and one with five properties (53.9 to 54.6 on .NET 10, 60.0 to
    61.2 on .NET 11).
  - **The router takes about 8 ns more for each recipient on .NET 10 and about 7 on .NET 11:**
    4,983 to 5,003 ns for 100 subscribers on .NET 10, against 4,150 to 4,228 without, and
    4,809 to 4,834 on .NET 11, against 4,149 to 4,162.
  - **The codec's part of that is 2.5 ns:** the delivery's encoding takes 11.65 ns on .NET 10
    and 11.44 on .NET 11, against 9.13 and 8.94.
  - **A SUBSCRIBE with one is encoded in 13.5 ns on .NET 10 and 9.0 on .NET 11,** against 11.1
    and 8.0 without.
  - **The client reads a message with two identifiers, and both of them, in 74 to 75 ns.** A
    message without properties takes 63 to 84 ns in the same runs, before and after.

## 2. What was measured

On one machine: Windows 11 10.0.26300 on arm64, a virtual machine on Apple Silicon with 10
logical processors; .NET SDK 11.0.101 (`dotnet --version`, the same in every worktree); the
runtimes 10.0.16 and 11.0.1; BenchmarkDotNet 0.15.8, default job; Release builds. All runs are
of 2026-12-13.

**The commits.** Each was built and run from a worktree of its own outside the repository,
with the command run from inside that worktree.

| Name | Commit | What it is |
|---|---|---|
| Before | e824d1c | `main`, with shared subscriptions (#44). The worktree had one benchmark added that `main` does not have, `CodecBenchmarks.EncodeSubscribe`, as commit 085e605 of the branch adds it, so that the same case measures both. |
| After | 5adf956 | The branch with all of its code and benchmarks, as first written. |
| Final | 1e0fc62 | The branch with the change of section 5. Between 5adf956 and it lie ecbf74f, which changes documents and XML remarks, and the change itself. The runs of section 5 measured ecbf74f with the two lines of the change (an attribute and its `using`); 1e0fc62 adds a remark to them. The runs of section 7 measured 1e0fc62. |
| Last | a0c853d | Final with the change of section 7.2. The four rounds of that section measured 1e0fc62 with the code of the change, whose remark a0c853d words differently; "the last" and "the end" measured a0c853d. The commit after it, b5ea386, adds a test. |
| Final under `main`'s classes | none | 1e0fc62 with `ClientBenchmarks.cs` and `RouterBenchmarks.cs` of e824d1c and `CodecBenchmarks.cs` of 085e605: the branch's code under the benchmark classes "before" ran, to tell a difference of the product from one of the benchmark class. |
| Tried | none | 1e0fc62 with `AggressiveInlining` on `MqttWireConnection.SendRouted`; and a0c853d with the benchmark's setup changed (section 7.3). Neither is in the branch. |

**The runs.** The first two were disturbed and are not relied on; what they measured is in
section 9. Each later pair was run in the order the table gives, so that half of them run
"after" first.

| What | Benchmarks | Order and time |
|---|---|---|
| Disturbed | The key paths of section 3 | before 00:44, after 01:00 |
| Disturbed | The classes of section 6, with `RetainedSubscribeBenchmarks` | before 01:30, after 02:15 |
| The send path | `CodecBenchmarks` (`EncodeSubscribe`, `DecodeSubscribe`, `DecodePublishQoS1`, `EncodePublishQoS1`), `DeliveryEncodingBenchmarks` (`SizeSizeWrite_Vouched`), `HeldWriteBenchmarks` (`Pooled_TrySend`, `Burst_TrySend`), and their cases with an identifier | after 02:47, before 02:58 |
| The flow | `ClientBenchmarks` (`ReceiveQoS0`, `ReceiveQoS1`, `PublishQoS0`), `RouterBenchmarks` (`Router_Publish`, `Router_PublishFrom`), and their cases with identifiers | before 03:04, after 03:10 |
| The subscribes | `RetainedSubscribeBenchmarks`, `RouterSubscribeBenchmarks`, `RouterContentionBenchmarks` | after 03:18, before 03:25 |
| The limits | `TotalLimitBenchmarks`, `UnreadPublishBenchmarks`, `RouterSharedBenchmarks` | before 03:33, after 03:52 |
| The read | `CodecBenchmarks.Decode*`, `ClientBenchmarks.Receive*`, `Router_Publish`, `Router_PublishWithIdentifiers` | Two pairs: before 04:11, after 04:18, after 04:27, before 04:37 |
| The overloads | `HeldWriteBenchmarks`, `RetainedSubscribeBenchmarks`, for before, after and the change of section 5 | Two rounds: before 04:44, after, changed, changed 05:06, after 05:13, before 05:22 |
| The overloads again | `HeldWriteBenchmarks.*_With*`, for before and the change | Two pairs: before 05:28, changed, changed 05:36, before 05:41 |
| The full classes | `CodecBenchmarks`, `DeliveryEncodingBenchmarks`, `ClientBenchmarks`, `RouterBenchmarks`, for before and final | final 05:45, before 06:23 |
| The six again | The six cases of section 7 that differed | Two pairs: before 06:57, final 07:05, final 07:13, before 07:22 |
| The four again | `Router_PublishFromWithProperties`, `PublishQoS1AwaitAck`, `ReceiveQoS0`, `DecodePublishQoS1WithProperties`, for before, after and final | Three rounds: before 07:31, after, final; final 07:43, after, before; after 07:54, final, before |
| The causes | The four again, for the final code under `main`'s classes; `CodecBenchmarks.Decode*`, for the change of section 7.2, final and before; `Router_PublishFromWithProperties` with dynamic PGO off, for before and final | `main`'s classes 08:07, 08:26, 08:43; changed 08:11, final, before, and before 08:30, final, changed; PGO off before 08:21, final, and final 08:39, before |
| The router alone | `Router_PublishFromWithProperties` without `--both-runtimes`, for final, `SendRouted` inlined and before | Five rounds in that order, 08:49 to 09:06 |
| The decoder again | `Decode*WithProperties`, `DecodeSubscribe`, `DecodeConnect`, `ReceiveQoS0WithProperties`, for before, the change and final | Two rounds: before 09:06, changed, final; final 09:15, changed, before |
| The router again | `Router_PublishFromWithProperties`, for final and before | final 09:25, before, final, before, final 09:34 |
| The last | `ClientBenchmarks.Receive*`, `CodecBenchmarks.Decode*`, `FrameStream`, for last and final | last 09:38, final 09:46 |
| The setup | `Router_PublishFromWithProperties`, for the changed setup and final | changed 09:52, final, changed, changed, final, changed, changed, final, changed 10:09 (this one disturbed) |
| Five again | Five single readings of section 7, for before and last | Disturbed: before 10:13, last 10:21. Again: last 10:31, before 10:38 |
| The end | `ClientBenchmarks.Receive*` and `PublishQoS1AwaitAck`; then `ReceiveQoS1`, `ReceiveQoS0WithProperties` and `DecodePublishQoS1WithProperties`, for before and last | before 10:45, last 10:49; then last 10:54, before, before, last |

No build or test ran during a run: the changes of sections 5 and 7.2 were built and tested
between runs, and so were the builds that were only tried. The worktree of the change of
section 5 was checked out during the pairs of "the read". Twice the repository was searched
during a run: the last run of "the setup" and the pair "five again" are marked as disturbed
where they are used. From 10:13 on the machine was less steady: the errors of a run are 1 to 5
ns where they were 0.2 to 0.5, and `PublishQoS1AwaitAck` took 2,100 to 2,900 ns on both
builds where it had taken 1,300 to 2,300.

The command, from inside each worktree, with the filters of the row:

```
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*.CodecBenchmarks.EncodeSubscribe" "*.CodecBenchmarks.DecodeSubscribe" "*.CodecBenchmarks.DecodePublishQoS1" "*.CodecBenchmarks.EncodePublishQoS1" "*.DeliveryEncodingBenchmarks.SizeSizeWrite_Vouched" "*.HeldWriteBenchmarks.Pooled_TrySend" "*.HeldWriteBenchmarks.Burst_TrySend"
```

A filter without a wildcard at its end names one case: the "after" runs added the filters of
the cases with an identifier.

**The cases with an identifier** (new):

| Case | What it does |
|---|---|
| `CodecBenchmarks.EncodeSubscribeWithIdentifier` | Measures and writes a SUBSCRIBE to `sensors/+/temperature` with the identifier 16,384, which takes three bytes; `EncodeSubscribe` is the same without it. |
| `DeliveryEncodingBenchmarks.SizeSizeWrite_VouchedWithIdentifier` | The three steps of the server's send for one delivery at QoS 1 with the identifier 16,384: the size for the limits, the size of the packet, the write. |
| `HeldWriteBenchmarks.Pooled_TrySend_WithIdentifier`, `Burst_TrySend_WithIdentifier` | `TrySend` with the identifier 16,384 behind a held write, in a batch of 64, whose queue the pool keeps, and of 100, whose queue it does not; the figures are for one message. |
| `RouterBenchmarks.Router_PublishWithIdentifiers` | A publish of the host's through a router whose subscribers each subscribed with an identifier of their own, from 16,384 up. |
| `ClientBenchmarks.ReceiveQoS0WithSubscriptionIdentifiers` | The client receives a PUBLISH at QoS 0 with the identifiers 7 and 16,384, and its handler adds them up. |

## 3. Without an identifier, before and after

In ns; each cell is "before, after" of one pair. No case allocates anything, except the burst
(97 bytes for a message, before and after) and the router's publish (88 bytes, the copy of the
payload, before and after).

**The send path.** The first pair is "the send path", the next two are the two rounds of "the
overloads".

| Benchmark | Runtime | Pair 1 | Pair 2 | Pair 3 |
|---|---|---|---|---|
| `EncodeSubscribe` | .NET 10 | 11.57, 11.14 | | |
| | .NET 11 | 8.04, 8.03 | | |
| `EncodePublishQoS1` | .NET 10 | 14.83, 14.95 | | |
| | .NET 11 | 14.51, 14.55 | | |
| `SizeSizeWrite_Vouched`, topic of 20 bytes | .NET 10 | 9.18, 9.13 | | |
| | .NET 11 | 8.93, 8.94 | | |
| `SizeSizeWrite_Vouched`, topic of 60,000 bytes | .NET 10 | 990.4, 968.3 | | |
| | .NET 11 | 959.7, 981.0 | | |
| `Pooled_TrySend` | .NET 10 | 46.0, 46.2 | 46.2, 45.8 | 46.2, 45.9 |
| | .NET 11 | 44.9, 45.6 | 44.6, 45.5 | 44.7, 45.3 |
| `Burst_TrySend` | .NET 10 | 50.2, 49.8 | 49.9, 49.8 | 49.8, 49.9 |
| | .NET 11 | 48.3, 48.8 | 48.5, 49.1 | 48.4, 49.1 |

On .NET 11 the plain `TrySend` is 0.6 to 0.9 ns slower in every pair, and the burst 0.5 to
0.7. `TotalLimitBenchmarks.Held_TrySend`, which is the same send, agrees: 44.5 to 45.2 ns and
44.8 to 45.9 on .NET 11, 45.8 to 45.6 and 46.5 to 46.7 on .NET 10 (section 6). What a send
without an identifier does more than before is unpack the QoS and the retain flag from the word
they share with the identifier, and test that word for an identifier where the delivery is
measured and where it is encoded.

**The decode, the router's publish and the client.** The first pair is "the send path" for the
codec and "the flow" for the others; the next two are the two pairs of "the read".

| Benchmark | Runtime | Pair 1 | Pair 2 | Pair 3 |
|---|---|---|---|---|
| `DecodePublishQoS1` | .NET 10 | 8.58, 8.59 | 8.59, 8.61 | 8.61, 8.52 |
| | .NET 11 | 7.82, 10.24 | 7.91, 7.83 | 7.84, 7.81 |
| `DecodeSubscribe` | .NET 10 | 13.01, 13.07 | 12.95, 12.97 | 13.02, 13.23 |
| | .NET 11 | 12.88, 12.84 | 12.50, 12.14 | 12.40, 12.81 |
| `DecodeConnect` | .NET 10 | | 27.9, 28.5 | 28.2, 28.3 |
| | .NET 11 | | 28.1, 28.7 | 28.3, 28.5 |
| `DecodePublishQoS1WithProperties` | .NET 10 | | 152.7, 157.5 | 155.6, 157.3 |
| | .NET 11 | | 155.4, 151.9 | 152.8, 155.2 |
| `Router_Publish`, 1 subscriber | .NET 10 | 63.7, 66.4 | 65.3, 66.2 | 65.5, 65.8 |
| | .NET 11 | 68.1, 67.6 | 67.2, 68.3 | 68.1, 67.9 |
| `Router_Publish`, 10 subscribers | .NET 10 | 444.5, 448.8 | 448.9, 445.4 | 442.5, 443.8 |
| | .NET 11 | 440.9, 442.6 | 439.6, 440.2 | 440.2, 440.4 |
| `Router_Publish`, 100 subscribers | .NET 10 | 4,191, 4,222 | 4,139, 4,150 | 4,198, 4,228 |
| | .NET 11 | 4,196, 4,149 | 4,162, 4,158 | 4,172, 4,162 |
| `Router_PublishFrom`, 1 subscriber | .NET 10 | 66.8, 65.9 | | |
| | .NET 11 | 66.2, 66.5 | | |
| `Router_PublishFrom`, 10 subscribers | .NET 10 | 444.3, 448.9 | | |
| | .NET 11 | 442.8, 443.3 | | |
| `Router_PublishFrom`, 100 subscribers | .NET 10 | 4,195, 4,158 | | |
| | .NET 11 | 4,174, 4,138 | | |
| Client `PublishQoS0` | .NET 10 | 73.9, 74.4 | | |
| | .NET 11 | 71.1, 71.3 | | |
| Client `ReceiveQoS0` | .NET 10 | 68.4, 68.3 | 62.9, 67.5 | 68.8, 84.1 |
| | .NET 11 | 67.0, 72.5 | 72.6, 73.6 | 68.7, 67.8 |
| Client `ReceiveQoS1` | .NET 10 | 101.0, 101.3 | 107.4, 100.4 | 104.0, 102.7 |
| | .NET 11 | 104.5, 103.6 | 103.8, 103.4 | 104.4, 103.2 |
| Client `ReceiveQoS0WithProperties` | .NET 10 | | 237.1, 227.1 | 238.4, 230.8 |
| | .NET 11 | | 243.1, 230.6 | 232.4, 233.2 |

Three rows need a word:

- **`DecodePublishQoS1` measured 10.24 ns once, "after" on .NET 11,** with a standard deviation
  of 0.01 ns, and 7.81 and 7.83 in the two pairs run for it with another filter. A PUBLISH
  without properties does not enter the loop the branch changed (section 7.2). It is the
  layout of the benchmark process ([an example](2026-11-net11.md)).
- **`DecodePublishQoS1WithProperties` is 4.9 and 1.7 ns slower on .NET 10** in its two pairs
  here. Section 7.2 measures it ten times on each build, finds about 5 ns, and removes them.
- **`ReceiveQoS0` wanders between 63 and 84 ns** from run to run, before and after alike: 62.9,
  68.4 and 68.8 before and 67.5, 68.3 and 84.1 after on .NET 10. The client's read loop did not
  change, and `ReceiveQoS1`, which runs through it, is level.

The router's publish at 1 subscriber on .NET 10 is 2.7 ns slower in the first pair and 0.3 to
0.9 in the other two; at 10 and 100 subscribers it is within 1.2% in every pair, in both
directions.

## 4. With an identifier

In ns; each cell lists the runs of the case, in the order of section 2. The held write's are
the four runs of the final code; the others ran on "after", whose code for them is the final
one (section 5 changes the host's `TrySend`, which the router does not call).

| Benchmark | .NET 10 | .NET 11 | Without, .NET 10 | Without, .NET 11 | Allocated |
|---|---|---|---|---|---|
| `EncodeSubscribeWithIdentifier` | 13.52 | 9.02 | 11.14 | 8.03 | none |
| `SizeSizeWrite_VouchedWithIdentifier`, topic of 20 bytes | 11.65 | 11.44 | 9.13 | 8.94 | none |
| `SizeSizeWrite_VouchedWithIdentifier`, topic of 60,000 bytes | 988.0 | 961.7 | 968.3 | 981.0 | none |
| `Pooled_TrySend_WithIdentifier` | 54.7, 54.5, 54.5, 54.6 | 52.5, 52.8, 52.5, 52.5 | 45.9 to 46.1 | 45.4 to 45.5 | none |
| `Burst_TrySend_WithIdentifier` | 58.4, 58.6, 58.6, 58.8 | 56.3, 56.4, 56.1, 56.0 | 49.7 to 49.8 | 48.8 | 97 B, as without |
| `Router_PublishWithIdentifiers`, 1 subscriber | 75.3, 75.6, 77.0 | 75.7, 73.5, 74.4 | 65.8 to 66.4 | 67.6 to 68.3 | 88 B, as without |
| `Router_PublishWithIdentifiers`, 10 subscribers | 534.5, 529.1, 529.0 | 638.5, 507.4, 506.8 | 443.8 to 448.8 | 440.2 to 442.6 | 88 B, as without |
| `Router_PublishWithIdentifiers`, 100 subscribers | 4,983, 4,993, 5,003 | 4,834, 4,809, 4,817 | 4,150 to 4,228 | 4,149 to 4,162 | 88 B, as without |
| Client `ReceiveQoS0WithSubscriptionIdentifiers` | 74.6, 74.0, 74.9 | 73.9, 74.2, 74.6 | 67.5 to 84.1 | 67.8 to 73.6 | none |

- **The codec.** The identifier adds 2.5 ns to the three steps of a delivery's encoding and
  1.0 to 2.4 ns to a SUBSCRIBE. Behind a topic of 60,000 bytes it is lost in the copy.
- **`TrySend`.** 8.4 to 8.8 ns more than a plain send on .NET 10, and 7.0 to 7.4 on .NET 11.
  Of that, 2.5 ns are the codec's; the rest is the overload itself, which checks the
  identifier, takes the lifetime and the properties as arguments, and encodes in a method of
  its own. A send with a lifetime and no identifier pays 4 to 5 ns of it (section 5).
- **The router.** Against the publish without identifiers of the same run, about 8 ns more for
  each recipient on .NET 10 (8.9 to 11.2 ns at 1 subscriber, 84 to 86 at 10, 761 to 843 at
  100) and about 7 on .NET 11 (5.2 to 8.1, 66 to 67, 651 to 685). One run on .NET 11 measured
  638.5 ns at 10 subscribers, with a standard deviation of 2.3 ns, where the two pairs after it
  measured 507; the same run's figures at 1 and 100 subscribers are with the others.
- **The client.** A message with two identifiers, both read, takes 74 to 75 ns in every run.
  That is inside the range of a message with no property at all, whose own figure wanders
  (section 3); the two identifiers are found by one walk over six bytes of properties.

## 5. The overloads of `TrySend` that carry something

The branch first gave the overloads of `TrySend` one body: the overload with a lifetime and
properties, which held it, and the new one with an identifier both called a private method,
`SendChecked`. The pairs of section 3 measure the plain `TrySend`, which has a body of its
own. The retained message sent at a subscribe, which goes through the overload with
properties, showed the call: 3.2 and 2.5 ns more in the pair of "the subscribes" (84.5 to 87.7
ns on .NET 10, 80.7 to 83.2 on .NET 11).

The change marks `SendChecked` to be compiled into each overload (`AggressiveInlining`), so
that each holds its body again. Three builds, in ns for one message; "before" has four runs,
"after" two, "final" four (two for the retained subscribe), in the order of section 2.

| Benchmark | Runtime | Before | After | Final |
|---|---|---|---|---|
| `Pooled_TrySend` | .NET 10 | 46.2, 46.2 | 45.8, 45.9 | 46.1, 45.9 |
| | .NET 11 | 44.6, 44.7 | 45.5, 45.3 | 45.4, 45.5 |
| `Pooled_TrySend_WithLifetime` | .NET 10 | 51.9, 52.1, 52.4, 52.5 | 52.1, 52.0 | 50.2, 50.0, 50.1, 50.0 |
| | .NET 11 | 51.5, 51.5, 51.5, 51.3 | 51.8, 51.7 | 50.5, 50.6, 50.6, 50.4 |
| `Pooled_TrySend_WithProperties` | .NET 10 | 56.6, 56.4, 56.8, 56.5 | 55.9, 56.1 | 54.0, 53.9, 54.1, 54.6 |
| | .NET 11 | 59.1, 58.8, 59.2, 59.1 | 61.8, 62.1 | 60.6, 60.0, 61.2, 61.1 |
| `Pooled_TrySend_WithIdentifier` | .NET 10 | | 56.7, 56.3 | 54.7, 54.5, 54.5, 54.6 |
| | .NET 11 | | 53.7, 53.8 | 52.5, 52.8, 52.5, 52.5 |
| `Burst_TrySend` | .NET 10 | 49.9, 49.8 | 49.8, 49.9 | 49.8, 49.7 |
| | .NET 11 | 48.5, 48.4 | 49.1, 49.1 | 48.8, 48.8 |
| `Burst_TrySend_WithLifetime` | .NET 10 | 55.8, 55.6, 55.6, 55.7 | 56.0, 56.3 | 53.6, 53.8, 53.7, 53.7 |
| | .NET 11 | 54.7, 54.9, 54.8, 55.1 | 55.2, 55.2 | 53.9, 54.0, 54.0, 54.1 |
| `Burst_TrySend_WithProperties` | .NET 10 | 60.5, 60.4, 60.2, 60.1 | 59.1, 59.9 | 57.8, 57.6, 57.9, 58.2 |
| | .NET 11 | 58.7, 58.6, 58.4, 58.3 | 60.0, 59.4 | 58.0, 76.4, 58.2, 58.2 |
| `Burst_TrySend_WithIdentifier` | .NET 10 | | 60.4, 60.5 | 58.4, 58.6, 58.6, 58.8 |
| | .NET 11 | | 57.1, 57.4 | 56.3, 56.4, 56.1, 56.0 |
| `Subscribe_Again_SendsTheRetainedMessage` | .NET 10 | 84.5, 85.2, 84.0 | 87.7, 86.6, 85.5 | 83.6, 83.1 |
| | .NET 11 | 80.7, 81.6, 81.0 | 83.2, 83.3, 83.1 | 80.6, 80.0 |
| `Subscribe_Again_DoNotSend` | .NET 10 | 17.94, 17.78, 17.69 | 17.66, 17.82, 18.05 | 17.71, 17.78 |
| | .NET 11 | 17.88, 17.93, 17.95 | 18.21, 33.2, 17.89 | 17.87, 17.99 |
| `SubscribeAndUnsubscribe_SendsTheRetainedMessage` | .NET 10 | 159.2, 157.1, 157.3 | 161.3, 159.2, 159.8 | 156.3, 158.4 |
| | .NET 11 | 154.2, 183.0, 156.0 | 156.5, 156.1, 156.8 | 154.4, 152.4 |

The retained subscribe's first figure in "before" and "after" is the pair of "the subscribes";
the others are the two rounds of "the overloads". The allocations are those of section 3, and
172 bytes for a subscribe and unsubscribe, in every build.

- **A send with a lifetime is 0.7 to 2.5 ns faster than before the branch,** and one with an
  identifier 1 to 2 ns faster than as first written. The overload with a lifetime calls the one
  with properties, which held the body before and holds it now; where the gain over "before"
  comes from was not looked for.
- **A send with properties is 2 to 3 ns faster than before on .NET 10, and 1 to 2 ns slower on
  .NET 11** (58.8 to 59.2 ns before, 60.0 to 61.2 final). The burst of the same sends on .NET 11
  is level, 58.3 to 58.7 before and 58.0 to 58.2 final. As first written it was 2.6 to 3.3 ns
  slower there.
- **The retained message at a subscribe is back:** 83.1 to 83.6 ns on .NET 10, against 84.0 to
  85.2 before, and 80.0 to 80.6 on .NET 11, against 80.7 to 81.6.
- **Three figures stand alone:** 76.4 ns for the burst with properties on .NET 11 in one round
  of the final code, where the three other runs measured 58.0 to 58.2; 33.2 ns for
  `Subscribe_Again_DoNotSend` in one "after" run; 183.0 ns for the subscribe and unsubscribe in
  one "before" run. Each has a standard deviation of 0.4 ns or less, and none came back.

## 6. The remaining classes

One pair each, "the subscribes" and "the limits" of section 2, in ns. These ran on "after"; the
change of section 5 touches none of them (the router calls `SendRouted`, and the plain
`TrySend` has a body of its own).

| Benchmark | .NET 10 before | .NET 10 after | .NET 11 before | .NET 11 after | Allocated |
|---|---|---|---|---|---|
| `RouterSubscribeBenchmarks.Subscribe_Again` | 18.18 | 19.06 | 18.17 | 18.41 | none, both |
| `RouterSubscribeBenchmarks.SubscribeAndUnsubscribe` | 82.1 | 86.1 | 76.6 | 78.4 | 172 B, both |
| `RouterContentionBenchmarks.LockedTable_FourPublishers` | 122.0 | 122.5 | 101.5 | 97.5 | 184 B, both |
| `RouterContentionBenchmarks.SnapshotTable_FourPublishers` | 89.6 | 90.2 | 95.8 | 106.8 | 144 B, both |
| `RouterContentionBenchmarks.Router_FourPublishers` | 24.5 | 21.8 | 27.5 | 21.0 | 88 B, both |
| `RouterContentionBenchmarks.Router_FourPublishersToOneTopic` | 99.9 | 97.3 | 99.5 | 92.8 | 88 B, both |
| `RouterContentionBenchmarks.Router_FourPublishersToOneGroup` | 97.7 | 88.0 | 91.0 | 87.5 | 88 B, both |
| `UnreadPublishBenchmarks.PublishAsyncResultNotRead` | 166.3 | 167.5 | 162.6 | 170.2 | 64 B, both |
| `UnreadPublishBenchmarks.TryPublish` | 152.4 | 153.7 | 152.9 | 151.4 | none, both |
| `UnreadPublishBenchmarks.TryPublishWithProperties` | 214.5 | 213.4 | 206.4 | 208.3 | none, both |

- **A subscribe costs more.** A subscribe and unsubscribe is 4.0 ns slower on .NET 10 and 1.8
  on .NET 11, and the disturbed pair of section 9 measured 3.9 ns on .NET 10 for it too. A
  subscribe that repeats one is 0.9 and 0.2 ns slower. The options of a subscribe are 8 bytes
  where they were 1, and the router keeps and compares a word of 4 bytes where it kept a byte.
  It was not looked into further: a subscribe is not on the path of a message.
- **The contended cases** run four publishers at once, and differ by a tenth between two runs.
  The first two rows are tables of the benchmark's own, which hold no code of MqttWire's, and
  one of them is 11.0 ns slower "after" on .NET 11; the router's own three rows are level or
  faster.
- **The client's publish** did not change; `PublishAsyncResultNotRead` is 7.6 ns slower on
  .NET 11 in this pair and 1.2 on .NET 10.

`TotalLimitBenchmarks`, in ns for one send:

| Benchmark | Total limit | .NET 10 before | .NET 10 after | .NET 11 before | .NET 11 after | Allocated |
|---|---|---|---|---|---|---|
| `Held_TrySend` | off | 45.8 | 45.6 | 44.5 | 45.2 | none, both |
| `Held_TrySend` | on | 46.5 | 46.7 | 44.8 | 45.9 | none, both |
| `FanOut_TrySend` | off | 39.2 | 39.6 | 39.3 | 39.3 | none, both |
| `FanOut_TrySend` | on | 38.4 | 39.7 | 39.3 | 39.4 | none, both |
| `ContendedFanOut_TrySend` | off | 11.85 | 12.25 | 11.94 | 12.15 | 1 B, both |
| `ContendedFanOut_TrySend` | on | 13.18 | 12.45 | 18.68 | 11.96 | 1 B, both |
| `ContendedHeld_TrySend` | off | 16.26 | 15.26 | 14.92 | 19.74 | none, both |
| `ContendedHeld_TrySend` | on | 110.0 | 109.3 | 97.0 | 98.5 | none, both |

The held send on .NET 11 is 0.7 and 1.1 ns slower, as in section 3. The contended rows go both
ways, by up to 6.7 ns.

`RouterSharedBenchmarks`, in ns; every case allocates 88 bytes, before and after:

| Benchmark | Members | Policy | .NET 10 before | .NET 10 after | .NET 11 before | .NET 11 after |
|---|---|---|---|---|---|---|
| `Router_PublishToOneSubscriber` | 2 | RoundRobin | 68.0 | 68.6 | 69.6 | 68.4 |
| `Router_PublishToOneSubscriber` | 2 | LeastQueued | 70.1 | 69.3 | 70.0 | 73.4 |
| `Router_PublishToOneSubscriber` | 2 | Random | 70.0 | 68.1 | 72.8 | 69.4 |
| `Router_PublishToOneSubscriber` | 10 | RoundRobin | 67.6 | 68.7 | 83.0 | 69.5 |
| `Router_PublishToOneSubscriber` | 10 | LeastQueued | 70.0 | 69.3 | 68.9 | 68.3 |
| `Router_PublishToOneSubscriber` | 10 | Random | 68.7 | 69.0 | 69.9 | 73.0 |
| `Router_PublishToAGroup` | 2 | RoundRobin | 72.7 | 72.0 | 72.8 | 73.0 |
| `Router_PublishToAGroup` | 2 | LeastQueued | 73.2 | 74.3 | 73.6 | 72.8 |
| `Router_PublishToAGroup` | 2 | Random | 73.1 | 73.4 | 73.7 | 73.6 |
| `Router_PublishToAGroup` | 10 | RoundRobin | 71.1 | 73.5 | 73.2 | 73.8 |
| `Router_PublishToAGroup` | 10 | LeastQueued | 72.0 | 73.5 | 73.6 | 74.8 |
| `Router_PublishToAGroup` | 10 | Random | 76.5 | 73.0 | 74.7 | 93.6 |
| `Router_PublishToASubscriberAndTwoGroups` | 2 | RoundRobin | 164.1 | 167.1 | 166.4 | 166.8 |
| `Router_PublishToASubscriberAndTwoGroups` | 2 | LeastQueued | 165.8 | 167.2 | 168.4 | 167.2 |
| `Router_PublishToASubscriberAndTwoGroups` | 2 | Random | 167.1 | 193.6 | 170.2 | 169.6 |
| `Router_PublishToASubscriberAndTwoGroups` | 10 | RoundRobin | 164.7 | 169.2 | 167.1 | 166.9 |
| `Router_PublishToASubscriberAndTwoGroups` | 10 | LeastQueued | 164.6 | 168.8 | 168.4 | 166.8 |
| `Router_PublishToASubscriberAndTwoGroups` | 10 | Random | 168.8 | 169.7 | 170.9 | 168.0 |

Of the 36 cells, 33 differ by 4.4 ns or less, 18 of them slower "after" and 15 faster. Three
stand out, one of them faster: 83.0 ns "before" for one subscriber beside a group of 10 on
.NET 11, 93.6 ns "after" for a group of 10 with the random policy on .NET 11, and 193.6 ns
"after" for a subscriber and two groups of 2 with the random policy on .NET 10. No policy and
no group size shows a difference that the cell beside it repeats. The three deliveries of the
last benchmark are 0.9 to 4.4 ns slower on .NET 10 in the five other cells, and level on
.NET 11; it was measured once.

## 7. The full classes on the final code

One pair of four classes whole, the final code at 05:45 and "before" at 06:23, in ns. A case
with an identifier has no "before".

`CodecBenchmarks`:

| Benchmark | .NET 10 before | .NET 10 final | .NET 11 before | .NET 11 final | Allocated |
|---|---|---|---|---|---|
| `DecodePublishQoS1` | 8.58 | 8.56 | 7.81 | 7.82 | none |
| `EncodePublishQoS1` | 14.88 | 14.73 | 14.56 | 14.63 | none |
| `SizeAndEncodePublishQoS1` | 16.80 | 16.77 | 16.34 | 16.35 | none |
| `DecodePublishQoS1WithProperties` | 156.6 | 171.6 | 153.8 | 151.7 | none |
| `EncodePublishQoS1WithProperties` | 22.3 | 22.1 | 20.3 | 20.8 | none |
| `EncodePublishLongTopic` | 21.7 | 21.8 | 21.8 | 20.9 | none |
| `SizeAndEncodePublishLongTopic` | 27.9 | 28.4 | 28.2 | 28.4 | none |
| `EncodeConnAckUserProperties` | 1,073 | 1,077 | 916.8 | 912.9 | none |
| `DecodeConnect` | 28.3 | 28.4 | 28.4 | 28.4 | none |
| `FrameStream` | 296.6 | 298.5 | 296.9 | 296.7 | none |
| `DecodeSubscribe` | 12.93 | 12.98 | 12.90 | 12.38 | none |
| `EncodeSubscribe` | 11.60 | 11.22 | 8.09 | 8.05 | none |
| `EncodeSubscribeWithIdentifier` |  | 13.51 |  | 8.93 | none |

`DeliveryEncodingBenchmarks`:

| Benchmark | Topic, bytes | .NET 10 before | .NET 10 final | .NET 11 before | .NET 11 final | Allocated |
|---|---|---|---|---|---|---|
| `SizeSizeWrite_Checked` | 20 | 13.54 | 13.52 | 13.04 | 13.05 | none |
| `SizeSizeWrite_Checked` | 60,000 | 5,571 | 5,568 | 5,561 | 5,572 | none |
| `SizeSizeWrite_Vouched` | 20 | 9.13 | 9.13 | 8.97 | 8.97 | none |
| `SizeSizeWrite_Vouched` | 60,000 | 963.0 | 964.6 | 954.5 | 965.2 | none |
| `SizeSizeWrite_VouchedWithIdentifier` | 20 |  | 11.79 |  | 11.44 | none |
| `SizeSizeWrite_VouchedWithIdentifier` | 60,000 |  | 956.8 |  | 962.3 | none |
| `SizeSizeWrite_VouchedWithProperties` | 20 | 15.15 | 15.47 | 18.72 | 14.78 | none |
| `SizeSizeWrite_VouchedWithProperties` | 60,000 | 972.0 | 971.3 | 949.8 | 969.1 | none |

`ClientBenchmarks`:

| Benchmark | .NET 10 before | .NET 10 final | .NET 11 before | .NET 11 final | Allocated |
|---|---|---|---|---|---|
| `PublishQoS0WithProperties` | 122.7 | 121.6 | 117.4 | 117.0 | none |
| `PublishQoS0WithLargestCorrelationData` | 1,071 | 1,111 | 1,050 | 1,082 | none |
| `PublishQoS0` | 73.4 | 74.2 | 70.9 | 72.9 | none |
| `PublishQoS1AwaitAck` | 2,051 | 2,200 | 1,760 | 1,973 | 32 B |
| `ReceiveQoS0` | 63.4 | 69.3 | 67.0 | 74.7 | none |
| `ReceiveQoS1` | 105.9 | 103.0 | 103.9 | 104.0 | none |
| `ReceiveQoS0WithProperties` | 242.8 | 230.2 | 239.3 | 240.8 | none |
| `ReceiveQoS0WithSubscriptionIdentifiers` |  | 73.0 |  | 75.1 | none |

`RouterBenchmarks`:

| Benchmark | Subscribers | .NET 10 before | .NET 10 final | .NET 11 before | .NET 11 final | Allocated |
|---|---|---|---|---|---|---|
| `LockedTable_Publish` | 1 | 79.9 | 79.9 | 81.9 | 78.2 | 184 B |
| `LockedTable_Publish` | 10 | 464.7 | 467.4 | 466.0 | 462.6 | 184 B |
| `LockedTable_Publish` | 100 | 4,179 | 4,254 | 4,188 | 4,242 | 184 B |
| `SnapshotTable_Publish` | 1 | 61.8 | 62.1 | 62.4 | 70.2 | 144 B |
| `SnapshotTable_Publish` | 10 | 424.3 | 427.5 | 431.5 | 430.9 | 144 B |
| `SnapshotTable_Publish` | 100 | 3,973 | 3,962 | 3,991 | 4,024 | 144 B |
| `Router_Publish` | 1 | 65.7 | 65.8 | 68.6 | 67.2 | 88 B |
| `Router_Publish` | 10 | 441.6 | 443.6 | 438.1 | 440.3 | 88 B |
| `Router_Publish` | 100 | 4,168 | 4,175 | 4,165 | 4,151 | 88 B |
| `Router_PublishWithIdentifiers` | 1 |  | 77.0 |  | 74.4 | 88 B |
| `Router_PublishWithIdentifiers` | 10 |  | 529.6 |  | 513.7 | 88 B |
| `Router_PublishWithIdentifiers` | 100 |  | 4,964 |  | 4,834 | 88 B |
| `SnapshotTable_CheckAndPublish` | 1 | 75.9 | 72.0 | 70.1 | 67.9 | 144 B |
| `SnapshotTable_CheckAndPublish` | 10 | 433.7 | 438.0 | 439.1 | 441.9 | 144 B |
| `SnapshotTable_CheckAndPublish` | 100 | 3,993 | 4,023 | 4,015 | 4,014 | 144 B |
| `Router_CheckAndPublish` | 1 | 71.3 | 71.6 | 69.3 | 69.6 | 88 B |
| `Router_CheckAndPublish` | 10 | 458.1 | 462.1 | 444.1 | 444.4 | 88 B |
| `Router_CheckAndPublish` | 100 | 4,269 | 4,378 | 4,158 | 4,188 | 88 B |
| `Router_PublishFrom` | 1 | 67.9 | 65.5 | 67.5 | 67.7 | 88 B |
| `Router_PublishFrom` | 10 | 441.6 | 444.6 | 443.9 | 442.1 | 88 B |
| `Router_PublishFrom` | 100 | 4,189 | 4,146 | 4,151 | 4,163 | 88 B |
| `Router_PublishFromWithProperties` | 1 | 127.9 | 122.7 | 121.5 | 120.8 | 224 B |
| `Router_PublishFromWithProperties` | 10 | 639.6 | 630.9 | 591.0 | 599.0 | 224 B |
| `Router_PublishFromWithProperties` | 100 | 5,261 | 6,618 | 5,223 | 5,236 | 224 B |
| `Router_RetainThenPublishFrom` | 1 | 63.3 | 65.5 | 64.9 | 66.6 | 88 B |
| `Router_RetainThenPublishFrom` | 10 | 444.1 | 438.9 | 438.8 | 440.8 | 88 B |
| `Router_RetainThenPublishFrom` | 100 | 4,188 | 4,196 | 4,167 | 4,176 | 88 B |

Every case allocates what it did, and the cases with an identifier measure what section 4
has. Of the cases without one, most are within 2% in either direction. Six differed by more
and were run again with another filter, in two pairs ("the six again"); four of those were
then run in three rounds on before, after and final ("the four again"). What they turned out
to be is in the three parts below. Five more single readings were run again at the end
(section 7.4).

### 7.1 Four that are no difference, and one that is not settled

In ns; the runs of "the full classes" and "the six again", in the order of section 2.

| Benchmark | Runtime | Before | Final |
|---|---|---|---|
| `SizeSizeWrite_VouchedWithProperties`, topic of 20 bytes | .NET 10 | 15.15, 15.10, 15.12 | 15.47, 15.18, 15.20 |
| | .NET 11 | 18.72, 14.74, 14.78 | 14.78, 14.75, 14.64 |
| `SnapshotTable_Publish`, 1 subscriber | .NET 10 | 61.8, 61.8, 62.3 | 62.1, 66.1, 62.7 |
| | .NET 11 | 62.4, 73.5, 62.5 | 70.2, 61.7, 67.7 |

- **The delivery's encoding with properties** measured 18.72 ns once, "before" on .NET 11,
  and 14.64 to 14.78 in the five other runs of both builds. On .NET 10 it is 0.1 to 0.3 ns
  slower on the final code.
- **`SnapshotTable_Publish`** is a table of the benchmark's own. It wanders between 62 and 74
  ns on both builds.

The two cases of the client, with the three rounds of "the four again" and the three runs of
the final code under `main`'s benchmark classes (section 2):

| Benchmark | Runtime | Before, six runs | After, three | Final, six | Final under `main`'s classes, three |
|---|---|---|---|---|---|
| `ReceiveQoS0` | .NET 10 | 63.4, 67.0, 66.5, 70.1, 69.0, 66.2 | 72.9, 66.4, 68.2 | 69.3, 72.2, 71.3, 65.2, 66.7, 64.6 | 69.1, 66.3, 66.5 |
| | .NET 11 | 67.0, 73.1, 72.9, 73.8, 68.2, 69.0 | 73.4, 73.2, 74.8 | 74.7, 73.4, 89.5, 72.0, 73.1, 72.0 | 73.0, 73.2, 73.0 |
| `PublishQoS1AwaitAck` | .NET 10 | 2,051, 2,260, 2,066, 1,996, 2,111, 2,064 | 2,055, 2,151, 2,075 | 2,200, 2,065, 1,951, 2,009, 2,109, 2,099 | 2,108, 2,106, 2,019 |
| | .NET 11 | 1,760, 1,350, 1,327, 1,334, 1,278, 1,347 | 1,417, 1,468, 1,381 | 1,973, 1,497, 1,455, 1,892, 1,322, 1,361 | 1,394, 1,349, 1,312 |

- **`ReceiveQoS0` wanders on every build,** as section 3 has it: 63.4 to 70.1 ns before and
  64.6 to 72.2 on the final code on .NET 10, and 67.0 to 73.8 and 72.0 to 74.7 on .NET 11,
  with 89.5 once. The final code was the slower one in the first three pairs on .NET 10 and
  the faster one in the last three.
- **`PublishQoS1AwaitAck` is level on .NET 10,** 1,996 to 2,260 ns before and 1,951 to 2,200
  on the final code.
- **`PublishQoS1AwaitAck` on .NET 11 is not settled.** The final code read higher than
  "before" in each of the six pairs, by 14 to 558 ns: 1,278 to 1,350 ns before, with 1,760
  once, and 1,322 to 1,497 final, with 1,892 and 1,973. The same code under `main`'s benchmark
  class measured 1,312 to 1,394. The benchmark crosses to the read loop and back for each
  message; two runs of one build differ by 70 to 175 ns, and three runs here read 400 ns or more
  above the others of their build.
  The branch changes nothing on the path of a publish or of its acknowledgement: in the client
  it adds the reading of one CONNACK property, the subscribe with an identifier and one flag.
  A cause in the product was not found, and a difference of 50 to 150 ns is not ruled out.

### 7.2 The decode of a PUBLISH with properties, and the change it called for

`DecodePublishQoS1WithProperties` took more on .NET 10 in every run of the branch. The branch
changes one thing on its path: in the loop of `PropertyBlock.TryRead` that validates each
property, the branch for a property that came twice chose between two reason codes where it
returned one, since a second Subscription Identifier in a SUBSCRIBE is a protocol error
(decision 11 of the design). No valid packet takes that branch, but the loop around it was
compiled differently. The change (a0c853d) moves the choice into a method of its own,
`GetRepeatFault`, which is never compiled into the loop.

In ns. "Before" and "final" have the runs of "the full classes", "the six again", "the four
again" and the four rounds run for the change; "changed" has those four rounds.

| Runtime | Before, ten runs | After, three | Final, ten | Changed, four |
|---|---|---|---|---|
| .NET 10 | 156.6, 155.2, 158.1, 153.0, 155.7, 155.8, 167.2, 155.3, 158.8, 154.8 | 166.9, 165.0, 157.3 | 171.6, 161.6, 160.0, 171.7, 160.9, 160.7, 160.8, 162.7, 161.4, 163.0 | 154.3, 155.6, 152.1, 156.7 |
| .NET 11 | 153.8, 165.0, 164.1, 153.3, 163.7, 153.4, 151.4, 158.4, 155.3, 152.8 | 152.4, 160.9, 153.1 | 151.7, 151.2, 151.4, 159.0, 156.0, 155.9, 160.0, 154.8, 159.2, 153.7 | 154.0, 153.4, 151.1, 152.8 |

- **On .NET 10 the final code took 160.0 to 163.0 ns, and 171.6 and 171.7 twice,** where
  "before" took 153.0 to 158.8, and 167.2 once: about 5 ns more. With the change it takes
  152.1 to 156.7.
- **On .NET 11 the three builds overlap.** "Before" and the final code each measure at two
  levels, 151 to 156 and 158 to 165; the changed code measured 151.1 to 154.0 in its four
  runs.

The other cases of those four rounds, in the same order (before, final, changed):

| Benchmark | Runtime | Before | Final | Changed |
|---|---|---|---|---|
| `DecodePublishQoS1` | .NET 10 | 8.56, 8.57 | 8.59, 8.57 | 8.58, 8.60 |
| | .NET 11 | 7.83, 7.83 | 7.80, 7.84 | 10.29, 7.83 |
| `DecodeSubscribe` | .NET 10 | 13.15, 12.90, 13.26, 13.21 | 13.07, 13.19, 13.28, 13.21 | 13.32, 13.30, 12.99, 12.97 |
| | .NET 11 | 12.42, 12.87, 12.84, 11.57 | 12.17, 12.19, 12.18, 12.76 | 12.81, 14.54, 12.80, 12.92 |
| `DecodeConnect` | .NET 10 | 28.6, 28.8, 28.0, 28.9 | 28.3, 27.9, 28.3, 28.1 | 28.5, 28.4, 28.1, 28.4 |
| | .NET 11 | 28.6, 28.5, 28.4, 28.6 | 28.7, 28.9, 28.5, 28.3 | 28.6, 28.4, 28.4, 28.5 |
| Client `ReceiveQoS0WithProperties` | .NET 10 | 242.8, 238.7 | 231.2, 228.2 | 233.9, 239.5 |
| | .NET 11 | 239.2, 245.0 | 228.3, 236.3 | 231.2, 236.4 |

They are level. Two figures of the changed code stand alone, each with a standard deviation
under 0.05 ns: 10.29 ns for `DecodePublishQoS1` on .NET 11, which "after" measured once too
(10.24, section 3) and which does not enter the loop, and 14.54 ns for `DecodeSubscribe` on
.NET 11, beside 12.80 to 12.92 in the three other runs.

**The commit itself** (a0c853d, "last") was measured against the final code in one pair, "the
last", on the cases that read a property block and on the client's receives:

| Benchmark | Runtime | Final | Last |
|---|---|---|---|
| `DecodePublishQoS1WithProperties` | .NET 10 | 166.5 | 154.7 |
| | .NET 11 | 153.0 | 155.3 |
| `DecodePublishQoS1` | .NET 10 | 8.56 | 8.54 |
| | .NET 11 | 7.85 | 8.25 |
| `DecodeSubscribe` | .NET 10 | 13.00 | 13.40 |
| | .NET 11 | 14.16 | 13.06 |
| `DecodeConnect` | .NET 10 | 28.1 | 27.7 |
| | .NET 11 | 28.5 | 28.5 |
| `FrameStream` | .NET 10 | 297.6 | 301.0 |
| | .NET 11 | 297.4 | 303.3 |
| Client `ReceiveQoS0` | .NET 10 | 64.4 | 69.3 |
| | .NET 11 | 72.6 | 73.7 |
| Client `ReceiveQoS1` | .NET 10 | 102.6 | 101.7 |
| | .NET 11 | 104.0 | 115.2 |
| Client `ReceiveQoS0WithProperties` | .NET 10 | 227.8 | 241.3 |
| | .NET 11 | 226.6 | 234.8 |
| Client `ReceiveQoS0WithSubscriptionIdentifiers` | .NET 10 | 73.1 | 74.9 |
| | .NET 11 | 74.1 | 74.5 |

- **The decode with properties** is where the four rounds have it.
- **The client's receive with properties gives back what the branch had gained there.** The
  same loop reads the properties of that message, behind another caller. On .NET 10 "before"
  took 235.6 to 242.8 ns in seven runs of sections 3 and 7, and the branch as first written
  and the final code 227.1 to 231.2 in seven of eight, with 236.5 once: about 9 ns less. With
  the change it takes 233.9, 239.5 and 241.3. So the loop as the branch first compiled it was
  5 ns slower in the codec's benchmark and 9 ns faster in the client's, and the change puts
  both where "before" has them. On .NET 11 the three overlap: 231.7 to 245.0 ns before, 226.6
  to 240.8 on the branch, 231.2 to 236.4 changed.
- **`ReceiveQoS1` read 115.2 ns once on .NET 11,** against 104.0. Its message has no
  properties and does not enter the loop. It was run again in "the end", when the machine was
  no longer steady (section 2), with a standard deviation of up to 13.5 ns in one run of that
  case, and of 147 ns in one run of the decode:

| Benchmark | Runtime | Before, three runs | Last, three runs |
|---|---|---|---|
| Client `ReceiveQoS1` | .NET 10 | 111.0, 104.7, 105.3 | 109.0, 110.2, 101.9 |
| | .NET 11 | 106.3, 119.3, 109.1 | 111.0, 114.3, 106.0 |
| Client `ReceiveQoS0WithProperties` | .NET 10 | 240.4, 247.4, 254.5 | 244.4, 252.8, 237.7 |
| | .NET 11 | 238.2, 257.1, 234.3 | 251.8, 260.9, 238.5 |
| `DecodePublishQoS1WithProperties` (two runs) | .NET 10 | 165.4, 159.9 | 309.4, 158.1 |
| | .NET 11 | 155.3, 162.4 | 164.9, 155.9 |

Both builds read between 102 and 119 ns for `ReceiveQoS1` there. These runs show that the two
builds overlap on that machine, and settle no more than that.

### 7.3 The router's publish with properties to 100 subscribers: not explained

`Router_PublishFromWithProperties` is the publish of a client with a Message Expiry Interval
and the properties of a request: the router copies the properties once and sends the message
to every subscriber with the time it has left, for which each send reads the clock. In ns, in
runs that measure both runtimes; "before" and "final" have "the full classes", "the six
again", "the four again" and "the router again", and every case allocates 224 bytes in every
build.

| Subscribers | Runtime | Before, eight runs | After, three | Final, nine | Final under `main`'s classes, three |
|---|---|---|---|---|---|
| 1 | .NET 10 | 127.9, 122.2, 123.0, 123.3, 122.0, 122.6, 123.0, 125.9 | 122.4, 127.5, 121.6 | 122.7, 125.2, 128.1, 129.3, 121.1, 127.5, 123.3, 130.1, 127.5 | 122.9, 126.5, 125.4 |
| 1 | .NET 11 | 121.5, 118.8, 157.5, 123.0, 119.0, 117.8, 115.5, 121.7 | 118.0, 118.5, 116.7 | 120.8, 120.8, 118.1, 120.2, 118.7, 119.3, 121.1, 120.5, 117.9 | 155.4, 116.0, 115.1 |
| 10 | .NET 10 | 639.6, 627.2, 630.4, 620.0, 636.2, 626.3, 633.4, 639.7 | 634.2, 626.2, 633.5 | 630.9, 639.9, 638.0, 634.4, 624.4, 626.1, 635.6, 631.2, 627.7 | 633.2, 635.4, 631.5 |
| 10 | .NET 11 | 591.0, 590.3, 589.7, 596.9, 596.8, 644.8, 589.7, 595.6 | 596.5, 608.5, 597.5 | 599.0, 597.1, 608.0, 635.4, 598.6, 608.1, 603.1, 601.5, 607.9 | 603.0, 591.2, 603.7 |
| 100 | .NET 10 | 5,261, 5,321, 5,299, 5,394, 5,306, 5,310, 5,294, 5,275 | 5,795, 5,321, 5,858 | 6,618, 6,791, 5,380, 5,854, 5,366, 5,352, 5,621, 5,992, 5,466 | 5,425, 5,475, 5,479 |
| 100 | .NET 11 | 5,223, 5,138, 5,220, 5,156, 5,167, 5,172, 5,115, 5,142 | 5,224, 5,253, 5,210 | 5,236, 5,218, 5,248, 5,254, 5,241, 5,256, 5,256, 5,254, 5,248 | 5,204, 5,494, 5,508 |

- **At 100 subscribers on .NET 10 the branch is slower in two runs of three.** "Before"
  measured 5,261 to 5,394 ns in its eight runs. The branch measured 5,321 to 5,380 in four of
  its twelve ("after" and "final"), and 5,466 to 6,791 in the other eight: 1 to 15 ns more for
  each recipient. Each run is steady in itself, with a standard deviation of 32 to 88 ns in
  the slow ones; the difference is between one launch of the benchmark and the next.
- **At 1 and 10 subscribers on .NET 10 it is level.**
- **On .NET 11 it is about 1 ns more for each recipient:** 597.1 to 608.1 ns at 10
  subscribers against 589.7 to 596.9, with one run of each build 40 ns above its others, and
  5,218 to 5,256 at 100 against 5,115 to 5,223. A send with properties costs 1 to 2 ns more on
  .NET 11 in section 5 too.
- **Under `main`'s benchmark class** the final code measured 5,425 to 5,479 ns at 100
  subscribers on .NET 10, and at two levels on .NET 11.

What was tried, at 100 subscribers on .NET 10 unless a row says otherwise:

| What | Before | Final | Changed |
|---|---|---|---|
| Dynamic PGO off (`DOTNET_TieredPGO=0`), .NET 10 | 7,289, 7,177 | 7,413, 7,504 | |
| Dynamic PGO off, .NET 11 | 7,318, 7,626 | 7,710, 7,681 | |
| Dynamic PGO off, 10 subscribers, .NET 10 | 854.9, 857.8 | 845.7, 847.4 | |
| Dynamic PGO off, 10 subscribers, .NET 11 | 854.5, 849.6 | 873.7, 873.5 | |
| Runs for .NET 10 alone (without `--both-runtimes`), five each | 5,254, 5,336, 5,373, 5,257, 5,322 | 5,302, 5,373, 5,411, 5,314, 5,377 | 5,511, 5,284, 5,481, 5,376, 5,477 |
| The benchmark's setup changed, both runtimes | | 5,393, 5,329, 5,412 | 5,397, 5,310, 5,518, 5,303, 5,346, (6,126) |

"Changed" is `SendRouted` compiled into its callers (`AggressiveInlining`) in the row before
the last. In the last row it is the benchmark's setup, which calls every case once before the
measurement: the branch added the call of the case with identifiers at its end, behind the
call of this case, and the changed setup makes it first. The last of its six runs was
disturbed (the repository was searched while it ran, and its figures at 10 subscribers and on
.NET 11 are high as well).

- **With dynamic PGO off, no run is slow by a tenth:** the final code takes 2 to 5% more than
  "before" at 100 subscribers on .NET 10 and 1 to 5% on .NET 11, and at 10 subscribers 1% less
  on .NET 10 and 2 to 3% more on .NET 11.
- **In runs for .NET 10 alone, the final code is 1% slower** in the mean of five, 5,355 ns
  against 5,308, and none of its five runs is slow. The pair of runs on both runtimes that
  followed them showed the slow runs again: 5,621, 5,992 and 5,466 ns, beside 5,294 and 5,275
  "before".
- **`SendRouted` compiled into its callers** does not help, and is not in the branch.
- **The order of the setup's calls does not decide it.** With the call of the case with
  identifiers first, one run of five undisturbed ones measured 5,518 ns; the final code beside
  them measured 5,329 to 5,412 in its three, none of them slow.

The slow runs come in stretches. Of the branch's runs on both runtimes, five of nine were
slow between 05:45 and 08:05, three of three between 09:25 and 09:36, and none of three
between 09:54 and 10:09; none of the five for .NET 10 alone, between 08:49 and 09:06, was.
Whether that is the kind of run or the hour, these runs cannot tell: both kinds start .NET
10.0.16 with the same settings, as their logs have it. "Before" has no slow run among its
thirteen, which ran between the branch's. With dynamic PGO off there is none either, which
points at something the JIT decides from the profile of a launch, about code the branch
changed. Which decision was not found. The publishes without a lifetime go through the same
loop and the same send, and are level in every pair (sections 3 and 7).

### 7.4 Five single readings, again

Five cases of the full classes were 2 to 4% slower on the final code in that one pair and were
not among the six. They were run again at the end on "before" and on the last commit, "five
again". The first try was disturbed; both are given, each cell "before, last", beside the pair
of the full classes ("before, final"). The machine was less steady by then (section 2), and
both builds read higher than in the morning.

| Benchmark | Runtime | The full classes | Five again | Five again, disturbed |
|---|---|---|---|---|
| Client `PublishQoS0WithLargestCorrelationData` | .NET 10 | 1,071, 1,111 | 1,125, 1,076 | 1,103, 1,084 |
| | .NET 11 | 1,050, 1,082 | 1,074, 1,084 | 1,080, 1,080 |
| Client `PublishQoS0` | .NET 10 | 73.4, 74.2 | 64.8, 66.0 | 65.6, 64.2 |
| | .NET 11 | 70.9, 72.9 | 74.3, 65.8 | 74.3, 64.8 |
| `EncodePublishQoS1WithProperties` | .NET 10 | 22.3, 22.1 | 24.8, 24.7 | 25.2, 24.5 |
| | .NET 11 | 20.3, 20.8 | 21.0, 21.0 | 21.6, 21.1 |
| `Router_RetainThenPublishFrom`, 1 subscriber | .NET 10 | 63.3, 65.5 | 65.7, 66.7 | 65.4, 69.2 |
| | .NET 11 | 64.9, 66.6 | 68.0, 68.0 | 70.0, 69.4 |
| `Router_RetainThenPublishFrom`, 10 subscribers | .NET 10 | 444.1, 438.9 | 454.2, 460.7 | 463.7, 465.6 |
| | .NET 11 | 438.8, 440.8 | 455.9, 468.3 | 466.3, 461.1 |
| `Router_RetainThenPublishFrom`, 100 subscribers | .NET 10 | 4,188, 4,196 | 4,339, 4,378 | 4,385, 4,366 |
| | .NET 11 | 4,167, 4,176 | 4,416, 4,327 | 4,461, 4,624 |
| `Router_CheckAndPublish`, 1 subscriber | .NET 10 | 71.3, 71.6 | 74.6, 76.2 | 75.3, 75.4 |
| | .NET 11 | 69.3, 69.6 | 72.9, 73.8 | 71.5, 71.4 |
| `Router_CheckAndPublish`, 10 subscribers | .NET 10 | 458.1, 462.1 | 472.2, 480.7 | 475.3, 521.3 |
| | .NET 11 | 444.1, 444.4 | 457.0, 465.7 | 473.3, 469.0 |
| `Router_CheckAndPublish`, 100 subscribers | .NET 10 | 4,269, 4,378 | 4,419, 4,547 | 4,430, 4,639 |
| | .NET 11 | 4,158, 4,188 | 4,333, 4,316 | 4,299, 4,617 |

- **Three are no difference:** the client's two publishes and the encoding with properties go
  both ways between the pairs. `PublishQoS0` reads at two levels, near 65 and near 74 ns, on
  both builds.
- **The publish behind a retain** is 2.2 and 1.0 ns slower at 1 subscriber on .NET 10 in the
  two pairs that were not disturbed, with an error of 0.9 ns in the second; on .NET 11 it is
  1.7 ns slower in the first and level in the second, and at 10 and 100 subscribers it goes
  both ways.
- **`Router_CheckAndPublish` at 100 subscribers on .NET 10 is not settled:** 2.6% more in the
  pair of the full classes and 2.9% in the one that was not disturbed, about 1 ns for each
  recipient, with an error of 33 to 59 ns in the second. `Router_Publish`, whose send is the
  same, is within 0.7% in four pairs (sections 3 and 7), and on .NET 11 the case is level.

## 8. Sizes

| What | Before | After | How it is known |
|---|---|---|---|
| A waiting delivery (`PendingDelivery`) | 40 bytes | 40 bytes | `PendingDeliveryTests.Size_WithTheSubscriptionIdentifier_Is40Bytes`, `BufferCapacityTests.WaitingDeliveries_ThousandWaiting_AreHeldIn1024SlotsOf40Bytes` |
| A member of a route (`RouteMember`) | 16 bytes | 16 bytes | `TopicRouterCostTests.RouteMember_WithTheSubscriptionIdentifier_Is16Bytes` |
| The options of a subscribe (`MqttSubscribeOptions`) | 1 byte | 8 bytes | `MqttSubscribeOptionsTests.Size_WithItsIdentifier_IsEightBytes` |
| A client that never connects | 528 bytes | 528 bytes | 10,000 of them made in a loop, counted with `GC.GetAllocatedBytesForCurrentThread()`, against the client of e824d1c and of 5adf956, on .NET 10.0.16 and .NET 11.0.1 |
| A connection of the server | no field added | | `IdleCostTests` keeps its bound of 768 bytes |

The identifier takes 28 bits that were free in the word that holds a waiting delivery's QoS
and retain flag, and 28 that were free beside the four option bits of a member of a route. The
options of a subscribe are passed by value, once for a filter; the router keeps the word, not
the struct. The client keeps one more flag, in padding its fields had.

## 9. What was not measured, and the disturbed runs

- **The first two runs are not relied on.** Between 00:44 and 02:46 code that the branch does
  not touch moved as much as code it does. In the first pair the delivery's encoding behind a
  topic of 60,000 bytes, which is a copy, took 1,014 ns before and 1,098 after on .NET 10, and
  every case of the codec 14 to 32% more "after", except `DecodePublishQoS1` on .NET 10, which
  took twice as long, 8.05 and 16.89 ns. In the second, the two tables of the contention
  benchmark that hold no code of MqttWire's took 24 to 47% more "after", the contended sends
  of `TotalLimitBenchmarks` 35 to 72% less, and the client's unread publishes 10 to 16% less.
  Every case of those runs was measured again in the pairs above. One figure of them is quoted
  here: the subscribe and unsubscribe of section 6.
- **An idle connection's memory** (design 6.14): a connection gets no field and a client no
  byte (section 8), so the idle-memory benchmark was not run.
- **Several identifiers written in one delivery:** `TrySend` takes one (the design, section 6).
- **The reconnecting client's subscribe again with an identifier:** it is the client's
  subscribe, once for a filter after a reconnect.
- **The last commit on every path.** The change of section 7.2 was measured on the cases that
  read a property block and on the client's receives. The other figures of this report are of
  the builds its sections name; the change touches one method, `PropertyBlock.TryRead`.
- **The cause of the slow runs of section 7.3,** and whether `PublishQoS1AwaitAck` on .NET 11
  moved (section 7.1).
- **Linux:** CI runs the tests there, not the benchmarks.

## 10. After the review: the end of a connection with a session

The review of the pull request found that the reconnecting client, when a connection with a
session ended, searched the list of unconfirmed filters once for each filter it added to it
(design, section 5.8): with n remembered filters that each have a request without an answer,
n(n-1)/2 comparisons of strings under the client's lock. The list is now built anew with one
lookup for each filter (f32b926, `MqttWireReconnectingClient.UnconfirmedFilters`).

**What was measured.** `SessionSnapshotBenchmarks.Reconnecting_UnconfirmedFilters`, which
f32b926 adds, on the machine of section 2, on 2026-12-13. "Before" is 4ae9065 with the old
loop made a static method of the same name, so that the benchmark can call it, and with the
benchmark class of f32b926; "after" is f32b926. Two pairs: before 12:12 and after 12:36, with
both benchmarks of the class; after 13:16 and before 13:25, with this one alone. In ns.

| Remembered | Without an answer | Runtime | Before | After | Allocated, both |
|---|---|---|---|---|---|
| 16 | 0 | .NET 10 | 0.52, 0.51 | (1.49), 0.52 | 0 B |
| | | .NET 11 | 0.85, 0.49 | (1.20), 0.52 | 0 B |
| 16 | 1, not remembered | .NET 10 | 4.06, 4.00 | (12.07), 4.17 | 0 B |
| | | .NET 11 | 3.95, 4.77 | (4.82), 3.92 | 0 B |
| 16 | 2, one of them remembered | .NET 10 | 17.9, 21.2 | (24.6), 19.5 | 88 B |
| | | .NET 11 | 16.9, 20.5 | (43.9), 18.4 | 88 B |
| 16 | 4,095, of which 16 remembered | .NET 10 | 16,879, 16,743 | (27,104), 15,668 | 328 B |
| | | .NET 11 | 16,969, 16,119 | (29,045), 15,472 | 328 B |
| 4,095 | 0 | .NET 10 | 2.05, 0.55 | 0.03, 0.52 | 0 B |
| | | .NET 11 | 0.53, 0.53 | 0.54, 0.53 | 0 B |
| 4,095 | 1, not remembered | .NET 10 | 3.56, 3.52 | 3.51, 4.19 | 0 B |
| | | .NET 11 | 3.28, 3.25 | 4.05, 3.84 | 0 B |
| 4,095 | 2, one of them remembered | .NET 10 | 38.3, 20.6 | 22.3, 21.7 | 88 B |
| | | .NET 11 | 21.0, 20.3 | 20.5, 21.5 | 88 B |
| 4,095 | 4,095, all remembered | .NET 10 | 17,905,336, 17,162,274 | 39,809, 40,702 | 65,800 B |
| | | .NET 11 | 11,439,342, 10,902,929 | 42,451, 37,824 | 65,800 B |

- **With 4,095 remembered filters that each have a request without an answer, the end of a
  connection took 17 to 18 ms under the lock on .NET 10 and 11 ms on .NET 11, and takes 38 to
  42 µs.** It allocates what it did: the list grows by doubling, to 65,800 bytes.
- **The other cases do the same work in both builds, and are level** as far as these runs can
  tell. The figures in brackets are of the first "after" run, whose cases with 16 remembered
  filters were disturbed: 12.07 ns where the three other readings are 4.00 to 4.17, with
  standard deviations of 0.7 to 11 ns at the six small ones and of 7,981 and 9,576 at the two
  large ones. Other single readings have a large deviation too, on a machine that was no
  longer steady (section 2): 2.05 and 38.3 ns "before" on .NET 10 (1.2 and 11.2), and 21.2 and
  20.5 "before" (3.3 and 2.8). The 0.03 ns "after" is a method BenchmarkDotNet could not tell
  from an empty one.
- **One request for a filter that is not remembered, beside 4,095 remembered ones, is not
  settled:** it reads 0.6 to 0.8 ns more "after" in three of four readings (3.25 to 3.56 ns
  before; 3.51, 3.84, 4.05 and 4.19 after), and is level beside 16. Both builds make one
  lookup there and add nothing.
- **`Reconnecting_SessionSnapshot`,** whose method f32b926 does not change, ran in the first
  pair only. With 4,095 remembered filters it is level: 9,363 to 9,478 ns before and 9,053 to
  10,030 after on .NET 10, 6,082 to 6,452 and 5,282 to 6,060 on .NET 11, and 38,528 and 37,379
  ns, 35,577 and 33,773, with 4,095 requests without an answer. Its cases with 16 remembered
  filters are among the disturbed ones of that "after" run (65 to 108 ns, with a standard
  deviation of 12 to 24, against 28 to 51 before) and were not run again.

**The resume.** The same review found that resuming a session with nothing to confirm made a
task for an outcome that was at hand: 80 bytes for each reconnect, as the reviewer measured
it. `ResumeSubscriptionsAsync` returns the outcome in a `ValueTask` now, and
`ClientAllocationTests.ResumeSubscriptions_NothingToConfirm_AllocatesNothing` measures 1,000
resumes at 0 bytes on both runtimes. No benchmark was run for it.
