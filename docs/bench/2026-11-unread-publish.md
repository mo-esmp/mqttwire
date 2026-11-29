# A QoS 1 publish whose result nobody reads

Issue #53 adds `TryPublish`, a publish that keeps no completion for its acknowledgement
([the design](../specs/2026-11-29-client-try-publish-design.md)). This report measures what
that saves against a `PublishAsync` whose task is dropped, and checks that `PublishAsync`
itself costs what it did, since the two now share private methods.

## 1. Summary

- **An unread QoS 1 `PublishAsync` allocates 64 bytes per publish; `TryPublish` allocates
  nothing.** The 64 bytes are the `RequestCompletion`, which goes back to its pool only when
  its result is read. The issue had not measured its size.
- **`TryPublish` is 5 to 11% faster for the same exchange,** a publish and its PUBACK: 154 to
  165 ns against 174 to 177 ns, in two runs on each runtime. That is the rent, the completing
  and the garbage it leaves. The difference is 9 to 20 ns, against standard deviations of 1 to
  6 ns, on a noisy machine.
- **`PublishAsync` is not slower than before, as far as these runs can tell.** A QoS 0 publish
  on the final code measured a median of 66.04 ns against 66.03 ns before on .NET 10, and
  64.04 ns against 63.96 ns on .NET 11. Three earlier pairs, of the code before the review,
  agree: the median after was at or below the median before in all six comparisons. It
  allocates nothing, as before. A QoS 1 publish that awaits its PUBACK allocates 32 bytes, as
  before, and its time, which depends on the thread pool, scattered too much between runs to
  compare (section 4).

## 2. What was measured

All on 2026-11-29, in two sessions: between 17:08 and 17:36, and, after the pull request's
review, between 18:28 and 18:39. One machine: Windows 11 Pro 10.0.26200 on arm64, a virtual
machine on Apple Silicon with 10 logical processors; .NET SDK 11.0.100; the runtimes 10.0.15
and 11.0.0; BenchmarkDotNet 0.15.8, default job; Release builds. The VM is noisy: the second
and third pairs of section 4 took two to three times as long to run as the first (240 to 330
seconds a run, against 100 and 174) and scattered several times as much, so something else was
at work then. The first and the fourth pair, and both runs of section 3, are the undisturbed
ones.

Two commits of the branch were measured. 59b964b is the change as first submitted. ec0b7d6 is
the change after the review: `TryPublish` now reports a hand-over that the send path refuses,
for which the private publish method was split in two and reads what the send path answers,
and the benchmark of section 3 was corrected (below). "Before" is `main` at 373b947. Each side
was built from a checkout of its own, with the command run from inside it, by the same SDK,
11.0.100.

| What | Instrument | Commits | How the two sides were kept comparable |
|---|---|---|---|
| An unread QoS 1 publish with its PUBACK, by `PublishAsync` and by `TryPublish` | `UnreadPublishBenchmarks` in `bench/MqttWire.Microbench --both-runtimes` | ec0b7d6 | Both are benchmarks of one class in one BenchmarkDotNet run; `PublishAsync` with the task dropped is the baseline. Two runs |
| `PublishAsync` at QoS 0, and at QoS 1 awaiting the PUBACK, before and after | `ClientBenchmarks` in `bench/MqttWire.Microbench --both-runtimes` | 373b947 against 59b964b in pairs 1 to 3, against ec0b7d6 in pair 4 | The runs alternate, before then after, each with the same filter |

The commands:

```
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*UnreadPublishBenchmarks*"
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*ClientBenchmarks.PublishQoS0" "*ClientBenchmarks.PublishQoS1AwaitAck"
```

**How the unread publish is measured.** `UnreadPublishBenchmarks` connects a client over the
in-memory `LoopbackLink`, told to leave the publishes unacknowledged. Each invocation publishes
64 bytes at QoS 1 and then plays the PUBACK back itself, so the whole exchange runs on the
benchmark's thread and has ended when the method returns, with one publish in flight at a time.

Both methods are checked the same way, at the link. The link keeps the packet identifier of the
PUBLISH it received, and the PUBACK is made for that identifier. An invocation whose publish did
not reach the link throws, so a publish that the client refused cannot pass for a measurement:
with the link's CONNACK changed to a Maximum Packet Size of 16 bytes, both benchmarks end with
that exception and the program exits with 1. Neither method reads the outcome the client
reports. The cleanup also fails the run if the client did not end connected with nothing in
flight.

**What the review corrected.** As first submitted, the benchmark counted the packet identifiers
itself and checked only the cleanup's condition, which a refused publish also meets. And its
baseline read `IsCompleted` on the task before dropping it, which asks the pooled completion for
its status, work that a caller who drops the task does not do. That run, of 59b964b, measured
180.7 and 178.9 ns for `PublishAsync` and 169.1 and 169.3 ns for `TryPublish` on .NET 10 and
.NET 11, with the same 64 and 0 bytes. Section 3 replaces it.

## 3. An unread QoS 1 publish and its PUBACK

Two runs of ec0b7d6, 9 minutes apart.

| Run | Method | Runtime | Mean | Error | StdDev | Median | Iterations | Allocated |
|---|---|---|---|---|---|---|---|---|
| 1 | `PublishAsync`, task dropped | .NET 10 | 177.2 ns | 3.31 ns | 5.25 ns | 177.6 ns | 33 | 64 B |
| 1 | `TryPublish` | .NET 10 | 163.9 ns | 3.27 ns | 6.30 ns | 164.6 ns | 46 | 0 |
| 1 | `PublishAsync`, task dropped | .NET 11 | 174.4 ns | 2.24 ns | 1.87 ns | 173.9 ns | 13 | 64 B |
| 1 | `TryPublish` | .NET 11 | 165.0 ns | 2.85 ns | 5.94 ns | 164.9 ns | 53 | 0 |
| 2 | `PublishAsync`, task dropped | .NET 10 | 175.3 ns | 0.93 ns | 0.83 ns | 175.2 ns | 14 | 64 B |
| 2 | `TryPublish` | .NET 10 | 161.4 ns | 3.15 ns | 3.24 ns | 161.1 ns | 17 | 0 |
| 2 | `PublishAsync`, task dropped | .NET 11 | 173.6 ns | 3.44 ns | 6.12 ns | 174.5 ns | 40 | 64 B |
| 2 | `TryPublish` | .NET 11 | 153.6 ns | 3.10 ns | 6.13 ns | 155.8 ns | 48 | 0 |

The ratio of the means is 0.93 and 0.95 in the first run, and 0.92 and 0.89 in the second. The
allocation tests (`ClientAllocationTests`) assert the zero, at QoS 1 and at QoS 2, over 1,000
exchanges on each runtime.

The baseline is 4 to 5 ns lower here than in the first numbers, which is about what the dropped
status read should save, though the two were measured on different commits and an hour apart.
The difference between the two methods did not shrink with it: the first numbers had
`TryPublish` 10 to 12 ns ahead, these have it 9 to 20 ns ahead.

A caller that publishes 1,000 commands a second at QoS 1 and reads no result therefore leaves
64,000 bytes a second to the garbage collector with `PublishAsync`, and none with `TryPublish`.

## 4. `PublishAsync` before and after

`PublishAsync` now goes through private methods that both public methods share: one that checks
the arguments and encodes the topic, one that takes the publish's place under the lock, and one
that encodes and hands the packet over and reads whether the send path took it. The benchmarks
are those of `ClientBenchmarks`, unchanged.

**QoS 0** (`PublishQoS0`), median and mean in nanoseconds; nothing allocated in any run:

| Pair | After is | Runtime | Before, median | After, median | Before, mean | After, mean |
|---|---|---|---|---|---|---|
| 1 | 59b964b | .NET 10 | 68.64 | 68.07 | 68.68 | 66.51 |
| 1 | 59b964b | .NET 11 | 67.38 | 66.04 | 67.36 | 64.52 |
| 2 | 59b964b | .NET 10 | 72.90 | 71.48 | 72.06 | 69.91 |
| 2 | 59b964b | .NET 11 | 70.82 | 69.60 | 70.09 | 91.45 |
| 3 | 59b964b | .NET 10 | 64.36 | 63.53 | 61.47 | 62.07 |
| 3 | 59b964b | .NET 11 | 111.55 | 65.81 | 106.85 | 69.10 |
| 4 | ec0b7d6 | .NET 10 | 66.03 | 66.04 | 65.47 | 65.57 |
| 4 | ec0b7d6 | .NET 11 | 63.96 | 64.04 | 63.86 | 61.46 |

Two runs were disturbed. The mean of 91.45 ns after, in the second pair, is of a run whose
iterations ranged from 57 to 177 ns (standard deviation 37.9 ns); its median is 69.60 ns. The
111.55 ns before, in the third pair, is of a run that ranged from 64 to 166 ns (standard
deviation 36.1 ns); it says nothing in favour of the change. Without those two, the standard
deviations are 0.3 to 6.8 ns, and no pair shows the change costing anything. The fourth pair is
the one that measures the code as it is merged, and its medians differ by 0.01 and 0.08 ns.

**QoS 1, awaiting the PUBACK** (`PublishQoS1AwaitAck`), median in microseconds; 32 B allocated
in every run, before and after:

| Pair | After is | Runtime | Before | After |
|---|---|---|---|---|
| 1 | 59b964b | .NET 10 | 2.636 | 2.588 |
| 1 | 59b964b | .NET 11 | 2.124 | 2.026 |
| 2 | 59b964b | .NET 10 | 3.786 | 5.382 |
| 2 | 59b964b | .NET 11 | 2.788 | 2.493 |
| 3 | 59b964b | .NET 10 | 4.462 | 2.781 |
| 3 | 59b964b | .NET 11 | 2.311 | 2.241 |
| 4 | ec0b7d6 | .NET 10 | 2.481 | 2.667 |
| 4 | ec0b7d6 | .NET 11 | 2.374 | 2.054 |

This benchmark hands the PUBACK over from the thread pool and continues the awaiting caller on
it, so its time is mostly the thread pool's, and it moves with whatever else the machine does:
the same build, before the change, measured 2.5, 2.6, 3.8 and 4.5 µs on .NET 10 in the four
pairs. It says that the allocation is the same, and nothing finer about the time.

## 5. What this does not show

- A workload. The numbers are of one publish and its acknowledgement on an in-memory link, not
  of a GrainWire command, which allocates and waits for far more than this.
- QoS 2 in time. Its allocation is asserted by the allocation test; it was not benchmarked.
- A difference of a nanosecond or two in `PublishAsync`. The runs agree within their scatter,
  and a difference that small can be the layout of the benchmark process
  ([an example](2026-11-net11.md)).
