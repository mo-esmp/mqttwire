# What retained messages cost

Issue #37 adds retained messages: the options of a SUBSCRIBE and the Message Expiry Interval of
a PUBLISH reach the host, `TrySend` takes a retain flag, and `MqttTopicRouter` keeps one
retained message for a topic ([the design](../specs/2026-12-01-retained-messages-design.md)).
This report measures what that added to the paths that were there, and what the new paths cost.

## 1. Summary

- **After the pull request's review** the figures did not move beyond the noise of a busier
  session, and a full store of 10,000 messages refuses in 25 to 27 ns (section 11).
- **A publish without the retain flag allocates what it did, and takes no lock.** Through the
  router it still allocates 88 bytes for a payload of 64, the one copy its recipients share.
- **With one subscriber its time did not change:** 49 to 54 ns before and after, in four pairs
  of runs on each runtime.
- **With 10 and 100 subscribers it measured about 1 ns more for each recipient,** 1 to 7% of
  the publish. The branch was above `main` in all 8 pairs on .NET 10, by 9 to 25 ns at 10
  subscribers and by 73 to 169 ns at 100, and in 6 of 8 on .NET 11. It is what each send now
  carries: the retain flag through `TrySend` to the encoder, and the subscription's options,
  which are looked at for each recipient. The design's goal was "costs what it costs today";
  in time it costs this much more.
- **`PublishFrom`, which honours No Local, costs what `Publish` costs:** within 3 ns of it at 1
  and 10 subscribers and within 10 ns at 100, in one run.
- **A call of `Retain` for a publish without the flag takes 4.2 to 4.4 ns** and allocates
  nothing, so a host may make it for every publish.
- **A retained publish that repeats the message that is kept takes 19 to 20 ns at 16 bytes and
  111 to 127 ns at 4 KiB, allocates nothing and takes no lock.** Four threads that repeat one
  topic's message at once take 4.7 to 5.0 ns of wall time for each.
- **A retained publish that changes the message takes 74 to 76 ns at 16 bytes and 234 to 255 ns
  at 4 KiB,** and allocates the copy of its payload and 64 bytes for the message: 104 and 4,184
  bytes.
- **Changes take turns at one lock.** Four threads that change retained messages at once take
  113 to 142 ns of wall time for each message of 64 bytes, on four topics or on one: together
  they get through no more than one thread does alone.
- **A subscribe that is sent a retained message takes 73 to 74 ns** when the subscription is
  there, against 18 ns for one that is sent none, and allocates nothing. A subscribe of a
  router that keeps no retained message takes 2 to 2.5 ns more than before the change: 18 ns
  against 15 to 16.
- **Sending the stored copy on in place of a second copy halves what a retained publish of
  4 KiB allocates** and, with one subscriber, takes 30% less time; at 16 bytes the time is
  level. The router does not do it by itself in this version (section 8).
- **A retained message costs its topic, its payload and 186 to 219 bytes more.**
- **The client's receive path showed no change that the runs establish:** at QoS 0 the branch
  was within 3.4 ns of `main` either way; at QoS 1 it was above in 6 of 8 pairs and below in 2,
  while `main` alone ranged over 17 ns from run to run.

## 2. What was measured

On one machine: Windows 11 Pro 10.0.26200 on arm64, a virtual machine on Apple Silicon with 10
logical processors; .NET SDK 11.0.100 (`dotnet --version`, the same for both builds); the
runtimes 10.0.15 and 11.0.0; BenchmarkDotNet 0.15.8, default job; Release builds.

**The commits.** "Before" is ff50509, `main` with the router of #36. "After" is 911ff2c, this
branch with retained messages; the commits behind it change documentation only. Each was built
and run from a worktree of its own outside the repository, with the command run from inside
that worktree. The "before" worktree had one file added that `main` does not have,
`bench/MqttWire.Microbench/RouterSubscribeBenchmarks.cs`, which uses only members the router
had before, so that the same benchmark measures both.

| What | Instrument | Runs |
|---|---|---|
| A publish without the retain flag, a subscribe, and the client's receive, before and after | `RouterBenchmarks` (`Router_Publish`, `Router_CheckAndPublish`), `RouterSubscribeBenchmarks`, `ClientBenchmarks` (`ReceiveQoS0`, `ReceiveQoS1`), with `--both-runtimes` | Two pairs on 2026-12-01, in the order before, after, before, after, from 23:36 to 00:12. Two more pairs on 2026-12-02 with a narrower filter (`Router_Publish` and the two receives only) and in the other order, after, before, after, before, from 12:27 to 12:44 |
| The new paths | `RouterBenchmarks` (all five router methods), `RetainedBenchmarks`, `RetainedPublishBenchmarks`, `RetainedSubscribeBenchmarks`, `RetainedContentionBenchmarks` | One run of the branch, from 00:12 to 00:34 on 2026-12-02 |
| The memory of a retained message | `TopicRouterCostTests.Retain_TwoThousandMessages_CostTheirBytesAndABoundedOverheadEach` in `tests/MqttWire.Tests`, with its bound lowered so that the figures are printed | Once on each runtime, three measurements each, on 2026-12-01 before the benchmark runs |

No build or test ran during the first two pairs and the run of the new paths. During the two
pairs of 2026-12-02 documentation was edited on the same machine, and their standard deviations
are larger: up to 86 ns at 100 subscribers, against 6 to 33 ns the night before.

The commands, each from inside its worktree:

```
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*RouterBenchmarks.Router_Publish" "*RouterBenchmarks.Router_CheckAndPublish" "*ClientBenchmarks.Receive*" "*RouterSubscribeBenchmarks*"
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*RouterBenchmarks.Router_Publish" "*Microbench.ClientBenchmarks.Receive*"
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*RouterBenchmarks.Router_*" "*RetainedBenchmarks*" "*RetainedPublishBenchmarks*" "*RetainedSubscribeBenchmarks*" "*RetainedContentionBenchmarks*"
```

**How a publish and a subscribe are measured.** As in
[the router's report](2026-12-topic-router.md): the recipients are real connections of a
started server whose links take every write at once and throw the bytes away, so every send
goes through the whole of `TrySend`, the encoding of the PUBLISH included. A publish is one
message of 64 bytes at QoS 0 to `groups/benchmark`.

**What was not measured.** There is no benchmark of the server's own receive path, so what
handing the properties of a PUBLISH to `MqttPublish` costs the server in time is not measured;
its allocation tests show that it allocates nothing. `DeliveryEncodingBenchmarks` measures the
codec, which did not change, and was not run again: the encoding of a delivery with the new
field is measured inside every router publish.

All times below are means in nanoseconds, with BenchmarkDotNet's standard deviation.

## 3. A publish without the retain flag, before and after

`Router_Publish`: the router's `Publish` of a client's message. Pairs 1 and 2 are of
2026-12-01, pairs 3 and 4 of 2026-12-02.

| Subscribers | Runtime | Pair | Before | StdDev | After | StdDev | Difference |
|---|---|---|---|---|---|---|---|
| 1 | .NET 10 | 1 | 49.98 | 0.39 | 50.28 | 0.21 | +0.30 |
| 1 | .NET 10 | 2 | 51.45 | 0.10 | 49.72 | 0.09 | -1.73 |
| 1 | .NET 10 | 3 | 50.08 | 0.09 | 51.03 | 0.79 | +0.95 |
| 1 | .NET 10 | 4 | 52.90 | 1.00 | 49.30 | 0.30 | -3.60 |
| 1 | .NET 11 | 1 | 51.37 | 0.80 | 50.81 | 0.24 | -0.56 |
| 1 | .NET 11 | 2 | 49.47 | 0.15 | 51.13 | 0.20 | +1.66 |
| 1 | .NET 11 | 3 | 50.19 | 0.13 | 51.99 | 1.01 | +1.80 |
| 1 | .NET 11 | 4 | 52.34 | 1.39 | 54.45 | 1.59 | +2.11 |
| 10 | .NET 10 | 1 | 379.12 | 4.14 | 389.12 | 1.38 | +10.00 |
| 10 | .NET 10 | 2 | 374.75 | 1.16 | 388.20 | 1.72 | +13.45 |
| 10 | .NET 10 | 3 | 377.09 | 2.23 | 402.07 | 5.07 | +24.98 |
| 10 | .NET 10 | 4 | 401.66 | 4.73 | 410.94 | 7.29 | +9.28 |
| 10 | .NET 11 | 1 | 379.34 | 2.91 | 378.27 | 2.19 | -1.07 |
| 10 | .NET 11 | 2 | 370.95 | 1.60 | 376.04 | 0.98 | +5.09 |
| 10 | .NET 11 | 3 | 471.38 | 1.39 | 386.11 | 5.58 | -85.27 |
| 10 | .NET 11 | 4 | 399.53 | 10.07 | 403.18 | 6.70 | +3.65 |
| 100 | .NET 10 | 1 | 3,595.92 | 9.18 | 3,678.51 | 6.46 | +82.59 |
| 100 | .NET 10 | 2 | 3,586.61 | 11.61 | 3,659.43 | 9.44 | +72.82 |
| 100 | .NET 10 | 3 | 3,631.34 | 65.21 | 3,799.84 | 18.52 | +168.50 |
| 100 | .NET 10 | 4 | 3,823.59 | 70.83 | 3,907.54 | 70.84 | +83.95 |
| 100 | .NET 11 | 1 | 3,549.45 | 33.32 | 3,592.68 | 7.99 | +43.23 |
| 100 | .NET 11 | 2 | 3,521.76 | 14.67 | 3,598.82 | 17.95 | +77.06 |
| 100 | .NET 11 | 3 | 3,595.50 | 59.89 | 3,680.66 | 76.49 | +85.16 |
| 100 | .NET 11 | 4 | 3,780.31 | 85.92 | 3,864.98 | 36.50 | +84.67 |

Every one of these allocated 88 bytes.

With one subscriber the branch is above `main` in 5 pairs and below in 3, by at most 3.6 ns:
no change. With 10 and 100 the branch is above in 14 of the 16 pairs. One of the two
exceptions is a single odd figure of `main`, 471.38 ns in pair 3 on .NET 11, which is 70 to 100
ns above the other three of its kind; the other is 1 ns. At 100 subscribers the difference is
43 to 169 ns in every pair, 0.4 to 1.7 ns for each recipient and 1.2 to 4.6% of the publish; at
10 it is 3.7 to 25 ns in the six pairs that are not the two exceptions, up to 6.6%.

The second two pairs were made with another filter, so with another set of benchmarks in the
process, and in the other order (AGENTS.md, "Hot Paths"). The sign did not change, so this is
taken as a cost and not as the layout of one process. What a send does more than before: the
router reads the subscription's options byte, where it read its QoS, and tests it for No Local
and for Retain As Published; and `TrySend` carries the retain flag to the waiting message and
to the encoder.

`Router_CheckAndPublish`, the publish behind the check that the publisher is subscribed, in the
first two pairs:

| Subscribers | Runtime | Pair | Before | StdDev | After | StdDev | Difference |
|---|---|---|---|---|---|---|---|
| 1 | .NET 10 | 1 | 56.21 | 1.23 | 57.44 | 0.83 | +1.23 |
| 1 | .NET 10 | 2 | 55.90 | 0.15 | 56.40 | 0.08 | +0.50 |
| 1 | .NET 11 | 1 | 55.25 | 0.25 | 55.38 | 0.30 | +0.13 |
| 1 | .NET 11 | 2 | 56.18 | 0.31 | 55.52 | 0.06 | -0.66 |
| 10 | .NET 10 | 1 | 384.77 | 0.59 | 394.76 | 0.83 | +9.99 |
| 10 | .NET 10 | 2 | 386.30 | 0.79 | 395.22 | 1.16 | +8.92 |
| 10 | .NET 11 | 1 | 380.99 | 1.75 | 386.59 | 1.58 | +5.60 |
| 10 | .NET 11 | 2 | 375.49 | 0.81 | 385.97 | 2.67 | +10.48 |
| 100 | .NET 10 | 1 | 3,623.11 | 13.01 | 3,682.16 | 15.72 | +59.05 |
| 100 | .NET 10 | 2 | 3,589.33 | 19.44 | 3,669.86 | 8.88 | +80.53 |
| 100 | .NET 11 | 1 | 3,546.40 | 12.52 | 3,594.00 | 8.60 | +47.60 |
| 100 | .NET 11 | 2 | 3,535.20 | 8.16 | 3,601.01 | 5.22 | +65.81 |

The same picture: level with one subscriber, and 0.5 to 1 ns more for each recipient with 10
and 100.

## 4. The router's publishes beside each other

One run of the branch. `PublishFrom` is the publish that honours No Local; "Retain, then
PublishFrom" is what a host that keeps retained messages does for every publish, here for one
without the retain flag.

| Subscribers | Runtime | `Publish` | `PublishFrom` | Retain, then `PublishFrom` |
|---|---|---|---|---|
| 1 | .NET 10 | 49.41 (0.11) | 50.28 (0.14) | 57.61 (0.20) |
| 1 | .NET 11 | 50.02 (0.21) | 50.51 (0.17) | 54.65 (0.20) |
| 10 | .NET 10 | 384.42 (0.98) | 381.94 (1.42) | 393.45 (0.71) |
| 10 | .NET 11 | 376.15 (1.31) | 373.22 (0.95) | 386.24 (0.95) |
| 100 | .NET 10 | 3,663.83 (8.49) | 3,653.73 (29.71) | 3,694.77 (24.70) |
| 100 | .NET 11 | 3,583.63 (19.32) | 3,583.01 (14.05) | 3,656.66 (8.67) |

The standard deviation is in brackets. All allocated 88 bytes.

`PublishFrom` is within 3 ns of `Publish` at 1 and 10 subscribers and within 10 ns at 100,
above it twice and below it four times. The call of `Retain` in front adds 4 to 7 ns with one
subscriber, which agrees with the 4.2 to 4.4 ns it takes alone (section 6). At 10 and 100 the
figures with it are 11 to 74 ns above, which is more than that call can cost: one run does not
say what it is.

## 5. A subscribe

`RouterSubscribeBenchmarks`, a router that keeps no retained message, before and after, in the
two pairs of 2026-12-01:

| Method | Runtime | Pair | Before | After | Difference | Allocated |
|---|---|---|---|---|---|---|
| Subscribe again | .NET 10 | 1 | 15.96 | 18.00 | +2.04 | 0 |
| Subscribe again | .NET 10 | 2 | 15.89 | 17.98 | +2.09 | 0 |
| Subscribe again | .NET 11 | 1 | 15.29 | 17.65 | +2.36 | 0 |
| Subscribe again | .NET 11 | 2 | 15.35 | 17.89 | +2.54 | 0 |
| Subscribe and unsubscribe | .NET 10 | 1 | 84.33 | 87.16 | +2.83 | 172 B |
| Subscribe and unsubscribe | .NET 10 | 2 | 84.64 | 86.63 | +1.99 | 172 B |
| Subscribe and unsubscribe | .NET 11 | 1 | 75.58 | 76.78 | +1.20 | 172 B |
| Subscribe and unsubscribe | .NET 11 | 2 | 77.19 | 76.83 | -0.36 | 172 B |

The standard deviations are 0.02 to 0.79 ns. A subscribe that replaces a subscription takes 2
to 2.5 ns more than before in all four pairs: the options are made and passed, and the store's
count is looked at twice. The allocation is unchanged.

`RetainedSubscribeBenchmarks`, a router that keeps a retained message of 64 bytes for the
topic, one run of the branch:

| Method | Runtime | Mean | StdDev | Allocated |
|---|---|---|---|---|
| Subscribe again, is sent the retained message | .NET 10 | 73.55 | 0.22 | 0 |
| Subscribe again, is sent the retained message | .NET 11 | 72.89 | 0.40 | 0 |
| Subscribe again, Retain Handling 2 | .NET 10 | 17.73 | 0.07 | 0 |
| Subscribe again, Retain Handling 2 | .NET 11 | 17.77 | 0.05 | 0 |
| Subscribe, is sent the retained message, and unsubscribe | .NET 10 | 150.34 | 0.49 | 172 B |
| Subscribe, is sent the retained message, and unsubscribe | .NET 11 | 145.32 | 0.65 | 172 B |

Being sent the retained message adds 55 to 56 ns to a subscribe that is there, and 63 to 69 ns
to a new one, which also looks first whether the connection is subscribed. Most of it is the
send itself: a publish to one subscriber takes about 50 ns (section 3). A subscribe that asks
for no retained message costs what a subscribe costs where none is kept.

## 6. Keeping a retained message

`RetainedBenchmarks`, nobody subscribed, one run of the branch:

| Method | Payload | Runtime | Mean | StdDev | Allocated |
|---|---|---|---|---|---|
| A publish without the flag | 16 | .NET 10 | 4.44 | 0.03 | 0 |
| A publish without the flag | 16 | .NET 11 | 4.30 | 0.05 | 0 |
| A publish without the flag | 4,096 | .NET 10 | 4.34 | 0.02 | 0 |
| A publish without the flag | 4,096 | .NET 11 | 4.25 | 0.03 | 0 |
| Repeats the message that is kept | 16 | .NET 10 | 19.57 | 0.17 | 0 |
| Repeats the message that is kept | 16 | .NET 11 | 18.93 | 0.10 | 0 |
| Repeats the message that is kept | 4,096 | .NET 10 | 111.36 | 0.93 | 0 |
| Repeats the message that is kept | 4,096 | .NET 11 | 127.08 | 0.70 | 0 |
| Changes the message | 16 | .NET 10 | 76.12 | 0.12 | 104 B |
| Changes the message | 16 | .NET 11 | 73.75 | 0.18 | 104 B |
| Changes the message | 4,096 | .NET 10 | 234.17 | 0.95 | 4,184 B |
| Changes the message | 4,096 | .NET 11 | 254.91 | 1.84 | 4,184 B |

A message that repeats what is kept is a lookup and a comparison of the bytes, about 92 to 108
ns of it for 4 KiB. One that changes the message allocates the copy of its payload, 40 bytes
for 16 and 4,120 for 4,096, and 64 bytes for the object that holds the message; the entry of
the table is written in place. The allocation test asserts the same sum exactly.

## 7. Four threads that retain at once

`RetainedContentionBenchmarks`: each of four threads retains 2,000 messages of 64 bytes in one
invocation, and the time is divided by the 8,000 messages, so it is wall time for a message.
One run of the branch.

| Method | Runtime | Mean | StdDev | Allocated |
|---|---|---|---|---|
| Change the message, four topics | .NET 10 | 122.16 | 0.54 | 152 B |
| Change the message, four topics | .NET 11 | 112.95 | 0.51 | 152 B |
| Change the message, one topic | .NET 10 | 127.47 | 0.41 | 152 B |
| Change the message, one topic | .NET 11 | 141.61 | 0.80 | 152 B |
| Repeat the message, one topic | .NET 10 | 4.72 | 0.03 | 0 |
| Repeat the message, one topic | .NET 11 | 4.96 | 0.05 | 0 |

A message that changes the store takes the store's lock, on its own topic or on a shared one.
Four threads together take 113 to 142 ns of wall time for a message, where one thread alone
takes 74 to 76 ns for a message of 16 bytes (section 6): four threads get through no more than
one. That is the price of one lock for the store, which the design chose for exact limits. A
message that repeats what is kept takes no lock, and four threads get through four times what
one does: 4.7 to 5.0 ns of wall time against 19 to 20.

## 8. One copy of the payload or two

`RetainedPublishBenchmarks`: a retained publish that changes the topic's message and is sent on
to its subscribers. "Two copies" is what the design's example does, `Retain` and then
`PublishFrom`: the payload is copied for the store and again for the subscribers. "One copy" is
`Retain(publish, out stored)` and then `Publish(stored.Topic, stored.Payload, qos)`: the copy
the store made is what the subscribers are sent. One run of the branch.

| Subscribers | Payload | Runtime | Two copies | One copy | Ratio | Allocated |
|---|---|---|---|---|---|---|
| 1 | 16 | .NET 10 | 139.7 (1.0) | 139.1 (3.6) | 1.00 | 144 B, 104 B |
| 1 | 16 | .NET 11 | 136.3 (0.5) | 130.7 (1.1) | 0.96 | 144 B, 104 B |
| 1 | 4,096 | .NET 10 | 518.9 (6.1) | 360.8 (3.4) | 0.70 | 8,304 B, 4,184 B |
| 1 | 4,096 | .NET 11 | 500.5 (4.1) | 348.2 (1.8) | 0.70 | 8,304 B, 4,184 B |
| 10 | 16 | .NET 10 | 480.3 (2.9) | 455.1 (1.9) | 0.95 | 144 B, 104 B |
| 10 | 16 | .NET 11 | 462.0 (1.6) | 442.6 (1.5) | 0.96 | 144 B, 104 B |
| 10 | 4,096 | .NET 10 | 1,336.3 (6.5) | 1,392.1 (6.6) | 1.04 | 8,304 B, 4,184 B |
| 10 | 4,096 | .NET 11 | 1,255.3 (5.2) | 1,115.8 (7.1) | 0.89 | 8,304 B, 4,184 B |

One copy allocates 28% less at 16 bytes and half at 4 KiB, always. In time it is level to 5%
below at 16 bytes, and 30% below at 4 KiB with one subscriber. With ten subscribers at 4 KiB
one runtime has it 11% below and the other 4% above, in one run, so nothing is said of that
case.

**What was decided.** The design left to these figures whether the router should share the
copy by itself. It does not, in this version. To do it the router would have to find out that
the publish it sends on is the message it stored, which is a lookup and a comparison of the
bytes: 19 to 20 ns at 16 bytes and 111 to 127 ns at 4 KiB (section 6, a message that repeats).
At 16 bytes that is more than the second copy costs, since the times of the two ways are level
there. At 4 KiB the second copy costs about 150 ns with one subscriber, so about a quarter of
the gain would be left, and half of the allocation. A host whose retained payloads are large
can have all of it with the two calls of "one copy" above; that publish carries the retain flag
0 for every subscriber and does not look at No Local.

## 9. The client's receive, before and after

`ClientBenchmarks`: a PUBLISH read by the client and handed to its message handler. The client
now hands the properties of the packet to `MqttPublish`. Nothing allocated, before or after.

| Method | Runtime | Pair | Before | StdDev | After | StdDev | Difference |
|---|---|---|---|---|---|---|---|
| Receive QoS 0 | .NET 10 | 1 | 71.89 | 0.69 | 73.14 | 0.30 | +1.25 |
| Receive QoS 0 | .NET 10 | 2 | 67.67 | 0.35 | 67.49 | 0.37 | -0.18 |
| Receive QoS 0 | .NET 10 | 3 | 69.01 | 0.97 | 69.98 | 0.26 | +0.97 |
| Receive QoS 0 | .NET 10 | 4 | 65.63 | 1.04 | 64.06 | 0.88 | -1.57 |
| Receive QoS 0 | .NET 11 | 1 | 65.84 | 1.36 | 69.26 | 0.45 | +3.42 |
| Receive QoS 0 | .NET 11 | 2 | 63.43 | 0.37 | 65.00 | 0.29 | +1.57 |
| Receive QoS 0 | .NET 11 | 3 | 68.19 | 1.35 | 67.96 | 0.40 | -0.23 |
| Receive QoS 0 | .NET 11 | 4 | 72.36 | 1.38 | 69.31 | 0.30 | -3.05 |
| Receive QoS 1 | .NET 10 | 1 | 102.87 | 2.19 | 108.25 | 4.94 | +5.38 |
| Receive QoS 1 | .NET 10 | 2 | 98.88 | 0.28 | 103.79 | 0.25 | +4.91 |
| Receive QoS 1 | .NET 10 | 3 | 107.77 | 1.30 | 117.26 | 0.68 | +9.49 |
| Receive QoS 1 | .NET 10 | 4 | 115.61 | 2.17 | 108.49 | 0.20 | -7.12 |
| Receive QoS 1 | .NET 11 | 1 | 107.08 | 3.37 | 108.81 | 4.85 | +1.73 |
| Receive QoS 1 | .NET 11 | 2 | 100.36 | 0.62 | 106.29 | 4.88 | +5.93 |
| Receive QoS 1 | .NET 11 | 3 | 112.55 | 0.30 | 116.88 | 1.04 | +4.33 |
| Receive QoS 1 | .NET 11 | 4 | 117.16 | 2.00 | 112.91 | 0.22 | -4.25 |

At QoS 0 the branch is above in 4 pairs and below in 4, by at most 3.4 ns: no change. At QoS 1
it is above in 6 pairs, by 1.7 to 9.5 ns, and below in 2, by 4.3 and 7.1 ns. `main` alone
ranges from 98.9 to 115.6 ns on .NET 10 and from 100.4 to 117.2 ns on .NET 11 over its four
runs, more than any of the differences. So a cost of a few nanoseconds at QoS 1 is possible and
is not established; what changed there is one more argument of 24 bytes to a constructor, the
same at QoS 0, where nothing shows.

## 10. The memory of a retained message

2,000 messages, each on a topic of its own of 14 bytes with a payload of 16: the managed heap
is read after full, blocking collections, before and after they are stored, and the difference
is divided by 2,000. What is left when the 30 bytes of the topic and the payload are taken off:

| Runtime | The three measurements |
|---|---|
| .NET 11 | 219, 219, 219 bytes |
| .NET 10 | 186, 190, 190 bytes |

It is the two arrays that hold the topic and the payload (24 bytes of header and length each,
and the padding to eight), the message's object of 64 bytes, and the entry and the share of the
bucket array in the table. The test holds it to 256 bytes. A connection costs nothing more: the
tests of the idle cost pass unchanged, with their bound of 768 bytes.

## 11. After the pull request's review

The review changed the send path (a delivery carries the end of its lifetime, and one that
expires while it waits is dropped), the router (No Local by client id) and the store (no pass
over the table when nothing can have expired). Measured again on 2026-12-02, from 20:20 to
21:17: `main` (ff50509) against the branch after the review (357fe5f), in the order before,
after, after, before, with the filter of the first two pairs; then the branch's own paths. The
machine was busier than the night before: at 100 subscribers the standard deviations reached
177 ns, against 6 to 33 then.

`Router_Publish`, a publish without the retain flag:

| Subscribers | Runtime | Pair | Before | After | Difference |
|---|---|---|---|---|---|
| 1 | .NET 10 | 5 | 51.38 | 50.14 | -1.24 |
| 1 | .NET 10 | 6 | 52.38 | 53.63 | +1.25 |
| 1 | .NET 11 | 5 | 52.92 | 53.42 | +0.50 |
| 1 | .NET 11 | 6 | 53.36 | 56.20 | +2.84 |
| 10 | .NET 10 | 5 | 407.68 | 396.77 | -10.91 |
| 10 | .NET 10 | 6 | 403.47 | 417.37 | +13.90 |
| 10 | .NET 11 | 5 | 393.18 | 392.79 | -0.39 |
| 10 | .NET 11 | 6 | 393.25 | 415.26 | +22.01 |
| 100 | .NET 10 | 5 | 3,839.35 | 3,749.79 | -89.56 |
| 100 | .NET 10 | 6 | 3,861.43 | 3,978.48 | +117.05 |
| 100 | .NET 11 | 5 | 3,860.62 | 3,843.52 | -17.10 |
| 100 | .NET 11 | 6 | 3,751.96 | 3,954.48 | +202.52 |

All allocated 88 bytes. In pair 5 the branch is below `main` or level, in pair 6 above it, and
the two runs of the branch, made one after the other, differ from each other by more than
either differs from `main`. So this round neither confirms nor refutes the cost of about 1 ns
for each recipient that section 3 found, and shows nothing that the review's changes add to a
publish without a lifetime: such a delivery carries a zero where the end of its lifetime would
be, and its drop check is one comparison with zero.

`Subscribe_Again` took 19.0 to 19.4 ns after against 16.3 to 17.1 before, in three of four
pairs; one run of the branch on .NET 11 measured 35.88 ns with a standard deviation of 12.4,
which is not taken as a figure. That is 2 to 3 ns, as section 5 found.

**A store that is full refuses at the cost of a lookup and the lock.** With 10,000 messages that
do not expire, the default limit, a refused retained publish took 26.7 ns on .NET 10 and 25.2 ns
on .NET 11 on one thread, and 99.7 and 91.7 ns of wall time for each on four threads, which take
turns at the store's lock. None allocated. There is no figure from before the review: the
benchmark is new, and before it every such refusal looked at all 10,000 messages under that
lock.

The branch's own paths, the router's publishes, keeping a retained message, a subscribe that is
sent one and four threads that retain, measured 2 to 10% above their figures of the night before
(sections 4 to 7), in a session in which `main` measured about 5% above its own. They were not
interleaved with a run of the earlier commit, so nothing is said of that difference.
