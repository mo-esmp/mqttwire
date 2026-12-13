# What enhanced authentication costs

Issue #46 adds enhanced authentication at the connect: the AUTH packet in the codec, the
exchange through the host in the server, and the method, the two callbacks and the server's
last word in the client
([the design](../specs/2026-12-13-enhanced-authentication-design.md)). Section 10 of the design
asks that an idle connection of the server costs nothing more, that the allocation tests stay
at their figures, and for a before and after of what shares code with the change: the codec and
the client's receive path. This report measures those. The second pair of runs was disturbed by
this work itself (section 2.3), three differences are not explained (section 4), and one
question stays open on the final code (section 9.4).

## 1. Summary

- **Nothing allocates more.** Every benchmark allocates what it did: nothing, but for
  `PublishQoS1AwaitAck`, 32 bytes before and after.
- **The server's connection did not grow:** `MqttWireConnection` is 248 bytes with 37 fields
  before and after, on both runtimes (section 6).
- **An idle connection of the server meets the target on both runtimes,** before and after:
  581 bytes above the floor before and 589 after on .NET 10, 681 and 703 on .NET 11, where the
  target is 1,024. The 8 and 22 bytes between them are of the size the floor itself moved by
  between the two runs, 5 and 14 bytes (section 5).
- **A client is 8 bytes larger:** a client that never connects allocates 536 bytes where it
  allocated 528, for the reference to the method's bytes. The count of the handshake's writes
  in flight, which the review added, took no more (section 6).
- **The codec did not move** beyond what two runs of one build differ by (section 3):
  `DecodeConnect`, which now also reads the two authentication properties, takes 28.79 and
  29.12 ns before and 28.58 and 28.97 after on .NET 10, and 28.93 and 29.38 before and 28.11
  and 29.49 after on .NET 11.
- **The new packet:** an AUTH with a method of 13 bytes and 64 bytes of data is decoded in 23.1
  to 23.9 ns on .NET 10 and 23.2 to 25.4 on .NET 11, and encoded in 17.6 to 18.5 ns and 12.6 to
  13.2, without an allocation.
- **The client's receive path shows no cost of the flag it gained** (section 4). Two runs of
  one build differ there by more than the builds do: `ReceiveQoS0` on .NET 10 took 75.44 and
  69.92 ns before and 68.86 and 63.72 after. The report does not claim the 6 ns in favour of
  the change.
- **The final code was measured again** (section 9), since the review changed two methods
  that the client's benchmarks run. `PublishQoS0` and the receive benchmarks are level, and
  over a socket a QoS 1 round trip and a burst take what they took. **`PublishQoS1AwaitAck` is
  not decided:** its runs are too far apart on this machine to show or to exclude a cost of
  about 0.1 μs on .NET 11 (section 9.4).
- **Not measured:** the server's own benchmarks (`ServerBenchmarks`, the router). The design
  did not ask for them; what protects the server's paths is in section 7.

## 2. What was measured

### 2.1 The commits

| | Commit | What it is |
|---|---|---|
| Before | `3f9b13b` | `main`, the base of the branch |
| After | `093eb31` | the branch as the pull request was opened |

The changes the review of the pull request called for came after `093eb31`. Section 8 says what
they touch, and section 9 measures the client again on the final code, `1d70e72`.

### 2.2 The machine and the method

- Windows 11 (10.0.26300), arm64, a virtual machine on Apple Silicon, 10 logical processors.
- .NET SDK 11.0.101 for every build (`dotnet --version` in both worktrees); the runtimes are
  .NET 10.0.16 and .NET 11.0.1, Arm64 RyuJIT.
- BenchmarkDotNet 0.15.8 with `[MemoryDiagnoser]` and its default job, started on .NET 10 with
  `--both-runtimes`, so each run measures both runtimes.
- Each commit was built in its own worktree outside the repository, and the command was run
  from inside that worktree:

  ```
  dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter *CodecBenchmarks.DecodeConnect *CodecBenchmarks.EncodeConnAckUserProperties *CodecBenchmarks.DecodePublishQoS1 *CodecBenchmarks.FrameStream *ClientBenchmarks.Receive* *ClientBenchmarks.PublishQoS0 *ClientBenchmarks.PublishQoS1AwaitAck
  ```

  The after runs add `*CodecBenchmarks.DecodeAuth *CodecBenchmarks.EncodeAuth`, which the
  branch adds.
- The idle-memory benchmark of design 6.14, one run for each commit and runtime:
  `dotnet run -c Release -f <net10.0|net11.0> --project bench/MqttWire.Bench -- run`.

### 2.3 The runs, in order, on 2026-12-13

| Run | Commit | From | To |
|---|---|---|---|
| before 1 | `3f9b13b` | 16:57:12 | 17:03:47 |
| after 1 | `093eb31` | 17:03:48 | 17:12:42 |
| after 2 | `093eb31` | 17:12:42 | 17:23:18 |
| before 2 | `3f9b13b` | 17:23:18 | 17:31:14 |
| idle, before, .NET 10 | `3f9b13b` | 17:31:14 | 17:33:00 |
| idle, after, .NET 10 | `093eb31` | 17:33:00 | 17:34:50 |
| idle, after, .NET 11 | `093eb31` | 17:34:50 | 17:37:06 |
| idle, before, .NET 11 | `3f9b13b` | 17:37:06 | 17:39:17 |

**The second pair was disturbed.** During "after 2" the branch was pushed and the pull request
was opened from the same machine, and during "before 2" the work on the review read and edited
files in the repository. Both runs of the second pair are slower than the first, by 2 to 4 %
in the codec, and the benchmark over a real WebSocket is unusable in it (section 4). The first
pair is the one to read; the second is kept because it shows how far one build moves.

## 3. The codec

Mean, in nanoseconds. No benchmark allocates.

**.NET 10**

| Benchmark | before 1 | after 1 | after 2 | before 2 |
|---|---|---|---|---|
| `DecodePublishQoS1` | 8.646 | 8.595 | 8.972 | 8.917 |
| `EncodeConnAckUserProperties` | 1,087.442 | 1,086.839 | 1,113.080 | 1,116.408 |
| `DecodeConnect` | 28.791 | 28.581 | 28.965 | 29.119 |
| `FrameStream` | 306.898 | 305.191 | 317.416 | 315.992 |
| `DecodeAuth` | – | 23.113 | 23.904 | – |
| `EncodeAuth` | – | 18.505 | 17.597 | – |

**.NET 11**

| Benchmark | before 1 | after 1 | after 2 | before 2 |
|---|---|---|---|---|
| `DecodePublishQoS1` | 7.887 | 7.836 | 8.184 | 8.132 |
| `EncodeConnAckUserProperties` | 925.510 | 923.053 | 955.949 | 948.509 |
| `DecodeConnect` | 28.931 | 28.112 | 29.485 | 29.378 |
| `FrameStream` | 303.596 | 303.791 | 316.574 | 321.403 |
| `DecodeAuth` | – | 23.234 | 25.361 | – |
| `EncodeAuth` | – | 12.581 | 13.237 | – |

The standard deviations are below 0.3 ns for the small benchmarks, at most 10.6 ns for
`EncodeConnAckUserProperties` and at most 3.4 ns for `FrameStream`; `DecodeAuth` on .NET 11 in
"after 2" has 1.02 ns.

- **In each pair the two builds are within 1 % of each other,** but for `DecodeConnect` on
  .NET 11 in the first pair (28.93 before, 28.11 after, 2.8 % in favour of the change) and
  `FrameStream` on .NET 11 in the second (321.40 before, 316.57 after, 1.5 %). Neither is
  claimed: the other pair does not show it.
- **The CONNECT's decode gained two properties to read** and shows no cost: a CONNECT without
  them takes the same time.
- **`DecodeAuth` and `EncodeAuth` are the new packet,** a method of 13 bytes (`SCRAM-SHA-256`)
  and 64 bytes of data.

## 4. The client

Mean, in nanoseconds; `ReceiveQoS0OverWebSocket` in microseconds. `PublishQoS1AwaitAck`
allocates 32 bytes in every run, the others nothing.

**.NET 10**

| Benchmark | before 1 | after 1 | after 2 | before 2 |
|---|---|---|---|---|
| `PublishQoS0` | 74.36 | 74.43 | 74.35 | 76.13 |
| `PublishQoS1AwaitAck` | 2,277.79 | 2,168.85 | 2,079.93 | 2,805.86 |
| `ReceiveQoS0` | 75.44 | 68.86 | 63.72 | 69.92 |
| `ReceiveQoS1` | 106.79 | 103.64 | 104.02 | 104.84 |
| `ReceiveQoS0WithProperties` | 237.65 | 235.24 | 249.86 | 247.80 |
| `ReceiveQoS0WithSubscriptionIdentifiers` | 74.58 | 73.61 | 76.57 | 74.90 |
| `ReceiveQoS0OverWebSocket` (μs) | 1.641 | 1.663 | 3.380 | 6.511 |

**.NET 11**

| Benchmark | before 1 | after 1 | after 2 | before 2 |
|---|---|---|---|---|
| `PublishQoS0` | 72.35 | 72.77 | 74.66 | 75.44 |
| `PublishQoS1AwaitAck` | 1,365.42 | 1,463.92 | 2,178.18 | 2,196.83 |
| `ReceiveQoS0` | 76.91 | 74.23 | 75.13 | 75.26 |
| `ReceiveQoS1` | 105.20 | 105.77 | 108.40 | 119.37 |
| `ReceiveQoS0WithProperties` | 240.04 | 238.64 | 248.71 | 240.68 |
| `ReceiveQoS0WithSubscriptionIdentifiers` | 74.18 | 75.08 | 76.43 | 75.71 |
| `ReceiveQoS0OverWebSocket` (μs) | 1.699 | 1.697 | 2.390 | 7.023 |

The standard deviations of the receive benchmarks and of `PublishQoS0` are at most 2.5 ns, but
for `ReceiveQoS0WithProperties` on .NET 10 in "after 2", 8.1 ns. `PublishQoS1AwaitAck` has 21 to
157 ns. `ReceiveQoS0OverWebSocket` has 0.015 to 0.036 μs in the first pair, and 0.17 to 4.98 μs
in the second.

What the change added to this path is one test of a field where the receive buffer gives an
array back to the pool, which a receive of a message that fits the buffer does not reach.

- **The receive path shows no cost.** In the first pair every receive benchmark is level or
  lower after the change, but for three: `ReceiveQoS0WithSubscriptionIdentifiers` and
  `ReceiveQoS1` on .NET 11, which are 0.9 and 0.6 ns higher, and `ReceiveQoS0OverWebSocket` on
  .NET 10, 0.022 μs higher with a standard deviation of 0.015 to 0.029 μs. In the second pair
  the first two are 0.7 ns higher and 11 ns lower.
- **Not explained: `ReceiveQoS0` on .NET 10** is lower after the change in both pairs, by 6.6
  and 6.2 ns, while the two runs of each build differ by 5.5 and 5.1 ns. The code of that path
  is the same in both builds. A difference of this size between two builds can be the layout
  of the benchmark process ([an example](2026-11-net11.md)); it is not claimed as a gain.
- **Not explained: `ReceiveQoS1` on .NET 11 in "before 2",** 119.37 ns where the three other
  runs have 105.20 to 108.40. It is the disturbed run.
- **Not explained: `PublishQoS1AwaitAck`,** which moves between 1,365 and 2,197 ns for the
  build before the change on .NET 11, and between 2,080 and 2,806 across the four runs on
  .NET 10. It waits for an acknowledgement
  across threads, and the change does not touch the publish path. In the first pair it is
  109 ns lower after the change on .NET 10 and 98 ns higher on .NET 11.
- **`ReceiveQoS0OverWebSocket` in the second pair is not usable:** 3.4 and 6.5 μs with
  standard deviations of 1.3 and 3.7 μs. In the first pair it is 1.641 before and 1.663 after
  on .NET 10, and 1.699 and 1.697 on .NET 11.

## 5. The idle connection of the server

The idle-memory benchmark of design 6.14: live managed bytes for each connection, as the slope
between 3,000 and 12,000 connections. The target is the floor plus 1,024 bytes for an idle
connection.

| | .NET 10, before | .NET 10, after | .NET 11, before | .NET 11, after |
|---|---|---|---|---|
| Floor, idle | 10,768 | 10,773 | 12,776 | 12,790 |
| Traffic floor, idle | 10,808 | 10,858 | 12,848 | 12,839 |
| Traffic floor, after activity | 11,335 | 10,831 | 13,574 | 14,551 |
| MqttWire, idle | 11,348 | 11,362 | 13,457 | 13,493 |
| MqttWire, idle, above the floor | 581 | 589 | 681 | 703 |
| MqttWire, after activity | 12,356 | 11,902 | 14,622 | 13,930 |
| MqttWire, after churn | 12,338 | 11,877 | 14,520 | 13,916 |
| Live managed bytes at 12,000 idle connections | 138,178,512 | 138,422,832 | 163,147,520 | 163,475,688 |
| Target for an idle connection | met | met | met | met |

- **The target is met in all four runs.**
- **Idle, MqttWire is 8 bytes further above the floor on .NET 10 and 22 on .NET 11.** The floor
  is an endpoint without MqttWire, the same code in both runs, and it moved by 5 and 14 bytes
  between them: the difference is of the size of what one run varies by. The connection's own
  object did not grow (section 6), and `IdleCostTests` hold their bound unchanged (section 7).
- **After activity and after churn the heap also holds what Kestrel's pool kept,** and those
  rows move by hundreds of bytes in both directions, as the traffic floor does (527 bytes from
  its idle slope in one run, -26 in the next). The benchmark does not judge the target on them.

## 6. The size of the two objects

Measured with `GC.GetAllocatedBytesForCurrentThread()` around the allocation, in a small
program that loads the built library of each commit; "final" is the branch with the review's
changes (section 8). The same on .NET 10 and .NET 11.

| | Before (`3f9b13b`) | After (`093eb31`) | Final |
|---|---|---|---|
| `MqttWireConnection`, the object alone | 248 bytes, 37 fields | 248 bytes, 37 fields | 248 bytes, 37 fields |
| `MqttWireClient`, the object alone | 400 bytes, 50 fields | 408 bytes, 51 fields | 408 bytes, 52 fields |
| A client that never connects, all it allocates | 528 bytes | 536 bytes | 536 bytes |

- **The server's connection has no new field,** as section 5.9 of the design says: what an
  exchange needs lives in the locals of the connect and in the request, and is gone at the
  CONNACK.
- **A client has one reference more,** to the method's bytes, 8 bytes. The count of the
  handshake's writes in flight, which the review added, is an `int` that fits where the object
  had room. The wait it serves uses a field the client had.

## 7. The tests that hold the figures

- `IdleCostTests` (the server's bytes for each idle connection and what its pool keeps) are
  unchanged by the branch and pass.
- `ServerAllocationTests` and `ClientAllocationTests` are unchanged and pass: the paths after
  the CONNACK allocate nothing, as before.
- The codec's `AllocationTests` gained the AUTH packet and the CONNECT and CONNACK with the two
  authentication properties, decoded and encoded, at zero bytes.
- `dotnet test -c Release` on the final code: `MqttWire.Tests` 3,361 passed on .NET 10 and on
  .NET 11, `MqttWire.Interop.Tests` 85 passed on each.

## 8. After the measured commit

The review of the pull request led to these changes after `093eb31`:

| Change | Where | On a measured path? |
|---|---|---|
| The exchange's token is looked at before an answer is framed | the server's exchange, before the CONNACK | no: only a connect with a method reaches it |
| `OnAuthenticated` checks the server's last word before the client is connected | the client's handling of the CONNACK | no: one test of a reference for each connect |
| The read loop waits for an answer's write before it handles the next packet | `ReadAndHandleAsync`: one more test of the step, behind the one that ends a read with nothing left to do; its handling of a link the server ended moved to a method of its own | **yes:** every receive benchmark runs the method, though none reaches the new test |
| A write of the handshake is counted down at its end | `EndWrite`: the DISCONNECT's branch moved, with the new one, to a method that only a write which is neither a PUBLISH nor answers calls | **yes:** every publish and every answer runs `EndWrite`; a PUBLISH and answers take the tests they took, the answers one fewer |
| Neither client keeps the result of a connect; the method in it is the string of the options | the connect, the reconnecting client's attempt | no |

Two of them change methods that the client's benchmarks of section 4 run. The sizes of section 6
were taken on the final code, and section 9 measures the client again on it. Sections 3 to 5
describe `093eb31`.

## 9. The final code, measured again

`1d70e72`, the final code, against `3f9b13b`, on the same machine later the same day, with the
builds and the method of section 2.2.

### 9.1 The runs

| Run | Commit | From | To |
|---|---|---|---|
| before 3 | `3f9b13b` | 18:03:58 | 18:10:01 |
| after 3 | `1d70e72` | 18:10:01 | 18:18:58 |
| after 4 | `1d70e72` | 18:18:58 | 18:29:21 |
| before 4 | `3f9b13b` | 18:29:21 | 18:36:24 |
| before 5 | `3f9b13b` | 18:37:14 | 18:41:05 |
| after 5 | `1d70e72` | 18:41:05 | 18:46:54 |
| after 6 | `1d70e72` | 18:46:54 | 18:51:01 |
| before 6 | `3f9b13b` | 18:51:01 | 18:56:03 |
| the probe, four runs on each runtime in turns | both | 18:56:59 | the last started at 19:01:15 |

Runs 3 and 4 take the client's benchmarks of section 4
(`--filter *ClientBenchmarks.Receive* *ClientBenchmarks.PublishQoS0 *ClientBenchmarks.PublishQoS1AwaitAck`).
Runs 5 and 6 repeat three of them with another filter
(`*ClientBenchmarks.PublishQoS1AwaitAck *ClientBenchmarks.PublishQoS0 *ClientBenchmarks.ReceiveQoS1`),
so that the benchmark process is laid out differently.

Nothing of this work ran beside these runs. The machine was less quiet than in the afternoon
all the same: four measurements, marked \*, have a standard deviation of 31 to 54 ns where
every other one of that kind has at most 5, and `PublishQoS1AwaitAck` has 30 to 1,027 ns where
it had 21 to 157.

### 9.2 BenchmarkDotNet

Mean, in nanoseconds; `ReceiveQoS0OverWebSocket` in microseconds. `PublishQoS1AwaitAck`
allocates 32 bytes in every run, the others nothing.

**.NET 10**

| Benchmark | before 3 | after 3 | after 4 | before 4 | before 5 | after 5 | after 6 | before 6 |
|---|---|---|---|---|---|---|---|---|
| `PublishQoS0` | 75.41 | 139.02\* | 75.29 | 74.70 | 75.24 | 74.92 | 75.17 | 75.19 |
| `PublishQoS1AwaitAck` | 2,069.17 | 3,630.10 | 3,243.24 | 3,172.08 | 2,652.12 | 4,056.27 | 3,269.62 | 5,089.82 |
| its standard deviation | 36.51 | 711.17 | 509.87 | 600.88 | 420.87 | 1,027.39 | 564.09 | 835.61 |
| `ReceiveQoS0` | 74.79 | 71.89 | 63.08 | 70.74 | | | | |
| `ReceiveQoS1` | 105.14 | 105.35 | 104.15 | 102.62 | 104.27 | 185.97\* | 102.87 | 153.05\* |
| `ReceiveQoS0WithProperties` | 237.82 | 239.42 | 238.30 | 246.54 | | | | |
| `ReceiveQoS0WithSubscriptionIdentifiers` | 74.15 | 72.91 | 126.04\* | 74.53 | | | | |
| `ReceiveQoS0OverWebSocket` (μs) | 2.515 | 2.053 | 2.080 | 1.688 | | | | |

**.NET 11**

| Benchmark | before 3 | after 3 | after 4 | before 4 | before 5 | after 5 | after 6 | before 6 |
|---|---|---|---|---|---|---|---|---|
| `PublishQoS0` | 72.04 | 72.15 | 73.19 | 74.34 | 73.94 | 72.78 | 73.28 | 75.01 |
| `PublishQoS1AwaitAck` | 1,820.98 | 2,588.15 | 2,120.20 | 1,646.44 | 2,563.73 | 2,063.25 | 2,305.62 | 2,195.29 |
| its standard deviation | 200.34 | 478.96 | 425.76 | 30.46 | 759.63 | 383.74 | 610.56 | 588.07 |
| `ReceiveQoS0` | 68.62 | 69.10 | 70.50 | 73.62 | | | | |
| `ReceiveQoS1` | 105.61 | 106.92 | 109.54 | 104.79 | 107.15 | 104.96 | 106.65 | 110.13 |
| `ReceiveQoS0WithProperties` | 235.62 | 239.12 | 228.44 | 230.37 | | | | |
| `ReceiveQoS0WithSubscriptionIdentifiers` | 80.65 | 75.68 | 75.36 | 73.90 | | | | |
| `ReceiveQoS0OverWebSocket` (μs) | 2.792 | 2.000 | 4.044 | 1.919 | | | | |

`ReceiveQoS0OverWebSocket` has a standard deviation of 0.33 to 1.66 μs in the first three runs
and 0.04 and 0.11 μs in "before 4": it compares nothing here.

- **`PublishQoS0` and the receive benchmarks are level.** Leaving the four marked measurements
  out, no benchmark is higher after the change by more than two runs of one build differ.
  `PublishQoS0` takes 74.70 to 75.41 ns before and 74.92 to 75.29 after on .NET 10, and 72.04
  to 75.01 and 72.15 to 73.28 on .NET 11. `ReceiveQoS1` takes 102.62 to 105.14 ns before and
  102.87 to 105.35 after on .NET 10, and 104.79 to 110.13 and 104.96 to 109.54 on .NET 11.
  `ReceiveQoS0` on .NET 10 is again lower after the change (71.89 and 63.08 against 74.79 and
  70.74), as in section 4, and again it is not claimed.
- **`PublishQoS1AwaitAck` is not decided.** The mean of its four runs is 3,246 ns before and
  3,550 after on .NET 10, and 2,057 and 2,269 on .NET 11: 9 and 10 % higher after the change.
  But the four runs of the build before the change lie between 2,069 and 5,090 ns on .NET 10
  and between 1,646 and 2,564 on .NET 11, and every run after it lies inside those, but for
  one on .NET 11 that is 24 ns above. The per-iteration results in the logs say the same of
  the machine: within one run the slowest iteration takes up to 3.4 times the fastest.

  | `PublishQoS1AwaitAck`, μs | before 3 | after 3 | after 4 | before 4 | before 5 | after 5 | after 6 | before 6 |
  |---|---|---|---|---|---|---|---|---|
  | .NET 10, fastest iteration | 2.016 | 2.428 | 2.456 | 2.432 | 2.005 | 2.004 | 2.412 | 2.990 |
  | .NET 10, first quartile | 2.054 | 3.126 | 2.768 | 2.645 | 2.353 | 3.430 | 2.723 | 4.787 |
  | .NET 11, fastest iteration | 1.401 | 1.585 | 1.646 | 1.591 | 1.616 | 1.663 | 1.680 | 1.547 |
  | .NET 11, first quartile | 1.721 | 2.177 | 1.765 | 1.627 | 1.882 | 1.781 | 1.800 | 1.761 |

  On .NET 10 the fastest iterations show no direction (2.005 to 2.990 μs before, 2.004 to 2.456
  after). On .NET 11 they are 1.401 to 1.616 μs before and 1.585 to 1.680 after: **a cost of
  about 0.1 μs for a QoS 1 publish and its acknowledgement on .NET 11 is not excluded by these
  runs,** and is not shown by them either. Section 4 has the same picture at `093eb31`, before
  the two methods were changed: 98 ns higher on .NET 11 and 109 ns lower on .NET 10.

What the branch changed on this path, by reading it: a PUBLISH takes the first branch at the
end of its write, as before; the PUBACK ends its turn of the read loop at the test that was
there, before the new one; and an AUTH is looked for only before the CONNACK. None of these is
work of 100 ns. The benchmark hands the acknowledgement from the read loop's thread to the
publisher's, and what it measures depends on how the two threads meet.

### 9.3 The interleaved probe

`bench/MqttWire.Probe`, built as its `Program.cs` says: `3f9b13b` as `MqttWire.Before` from
inside its worktree, with `-f net10.0` and `-f net11.0`, and the probe in the worktree of
`1d70e72` against it, both with .NET SDK 11.0.101. Both clients and MQTTnet's are connected to
one MQTTnet broker on loopback and take turns; 30 rounds of 1,000 operations, the median, in
microseconds for each operation (for each message in a burst of 50). Each cell is before / after
and their ratio.

**.NET 10**

| Scenario | run 1 | run 2 | run 3 | run 4 |
|---|---|---|---|---|
| QoS 1 round trip, blocking | 147.7 / 148.7, 1.01 | 122.2 / 135.3, 1.11 | 105.8 / 105.4, 1.00 | 103.1 / 102.8, 1.00 |
| QoS 1 round trip, awaiting | 107.3 / 100.0, 0.93 | 88.9 / 98.5, 1.11 | 88.8 / 85.3, 0.96 | 84.2 / 81.7, 0.97 |
| QoS 1 burst, blocking | 31.5 / 32.1, 1.02 | 20.8 / 20.4, 0.98 | 16.9 / 16.8, 0.99 | 16.5 / 16.3, 0.98 |
| QoS 1 burst, awaiting | 25.9 / 23.0, 0.89 | 18.5 / 18.4, 1.00 | 18.5 / 18.1, 0.98 | 19.2 / 16.8, 0.88 |

**.NET 11**

| Scenario | run 1 | run 2 | run 3 | run 4 |
|---|---|---|---|---|
| QoS 1 round trip, blocking | 327.4 / 313.0, 0.96 | 105.3 / 111.8, 1.06 | 87.8 / 91.3, 1.04 | 113.2 / 107.5, 0.95 |
| QoS 1 round trip, awaiting | 71.2 / 69.5, 0.98 | 79.5 / 85.5, 1.08 | 73.2 / 72.6, 0.99 | 85.3 / 90.0, 1.06 |
| QoS 1 burst, blocking | 42.7 / 44.3, 1.04 | 21.0 / 20.0, 0.95 | 20.0 / 16.3, 0.82 | 16.8 / 17.9, 1.07 |
| QoS 1 burst, awaiting | 28.1 / 30.9, 1.10 | 21.8 / 18.5, 0.85 | 15.1 / 14.8, 0.98 | 18.7 / 17.0, 0.91 |

Of the 32 ratios 11 are above 1.00, 3 are 1.00 and 18 are below, between 0.82 and 1.11. The
bytes allocated for each operation, counted over the whole process, are 0.99 to 1.01 of what
they were in all 32.

- **Over a socket the final code is not slower:** a QoS 1 round trip and a burst take what they
  took, within what two runs differ by.
- **The probe does not settle section 9.2.** A round trip takes 70 to 330 μs here and its ratio
  moves by a tenth from run to run, so the probe would show a cost of ten microseconds, not one
  of a tenth of a microsecond.

### 9.4 What stays open

Whether a QoS 1 publish with its acknowledgement, over a link in memory, costs about 0.1 μs more
on .NET 11 than at `3f9b13b`. To decide it takes the same eight runs on a machine as quiet as it
was for the first pair of section 2.3, where the benchmark's standard deviation was 21 to
157 ns. Everything else this report measures is level or accounted for.
