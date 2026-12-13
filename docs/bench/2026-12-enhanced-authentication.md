# What enhanced authentication costs

Issue #46 adds enhanced authentication at the connect: the AUTH packet in the codec, the
exchange through the host in the server, and the method, the two callbacks and the server's
last word in the client
([the design](../specs/2026-12-13-enhanced-authentication-design.md)). Section 10 of the design
asks that an idle connection of the server costs nothing more, that the allocation tests stay
at their figures, and for a before and after of what shares code with the change: the codec and
the client's receive path. This report measures those. The second pair of runs was disturbed by
this work itself (section 2.3), and three differences are not explained (section 4).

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
- **Not measured:** the server's own benchmarks (`ServerBenchmarks`, the router). The design
  did not ask for them; what protects the server's paths is in section 7.

## 2. What was measured

### 2.1 The commits

| | Commit | What it is |
|---|---|---|
| Before | `3f9b13b` | `main`, the base of the branch |
| After | `093eb31` | the branch as the pull request was opened |

The changes the review of the pull request called for came after `093eb31`. Section 8 says what
they touch and which numbers were taken again on the final code.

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
- `dotnet test -c Release` on the final code: `MqttWire.Tests` 3,358 passed on .NET 10 and on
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
were taken on the final code. The client's benchmarks are to be taken again on it; until a
section 9 says what they show, sections 3 to 5 describe `093eb31`.
