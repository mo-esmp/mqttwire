# A QoS 1 publish whose result nobody reads

Issue #53 adds `TryPublish`, a publish that keeps no completion for its acknowledgement
([the design](../specs/2026-11-29-client-try-publish-design.md)). This report measures what
that saves against a `PublishAsync` whose task is dropped, and checks that `PublishAsync`
itself costs what it did, since the two now share a private method with two more parameters.

## 1. Summary

- **An unread QoS 1 `PublishAsync` allocates 64 bytes per publish; `TryPublish` allocates
  nothing.** The 64 bytes are the `RequestCompletion`, which goes back to its pool only when
  its result is read. The issue had not measured its size.
- **`TryPublish` is 5 to 6% faster for the same exchange,** a publish and its PUBACK: 169 ns
  against 181 ns on .NET 10, and 169 ns against 179 ns on .NET 11. That is the rent, the
  completing and the garbage it leaves; it is 10 to 12 ns in both jobs of the one run, which is
  more than the 4 to 7 ns of standard deviation, but one run on a noisy machine.
- **`PublishAsync` is not slower than before, as far as these runs can tell.** In three pairs
  of runs on each runtime, the median of a QoS 0 publish after the change is at or below the
  median before in all six comparisons: 64 to 73 ns before, leaving out one disturbed run, and
  64 to 71 ns after. In the one pair that ran undisturbed the two differ by 0.6 and 1.3 ns. It
  allocates nothing, as before. A QoS 1 publish that awaits its PUBACK allocates 32 bytes, as
  before, and its time, which depends on the thread pool, scattered too much between runs to
  compare (section 4).

## 2. What was measured

All on 2026-11-29, between 17:08 and 17:36. One machine: Windows 11 Pro 10.0.26200 on arm64,
a virtual machine on Apple Silicon with 10 logical processors; .NET SDK 11.0.100; the runtimes
10.0.15 and 11.0.0; BenchmarkDotNet 0.15.8, default job; Release builds. The VM is noisy: the
second and third pairs of section 4 took two to three times as long to run as the first (240
to 330 seconds a run, against 100 and 174) and scattered several times as much, so something
else was at work then. The first pair and the run of section 3 are the undisturbed ones.

"After" is the branch at 59b964b. "Before" is `main` at 373b947, in a worktree of its own, with
the command run from inside it; both were built by the same SDK, 11.0.100.

| What | Instrument | How the two sides were kept comparable |
|---|---|---|
| An unread QoS 1 publish with its PUBACK, by `PublishAsync` and by `TryPublish` | `UnreadPublishBenchmarks` in `bench/MqttWire.Microbench --both-runtimes` | Both are benchmarks of one class in one BenchmarkDotNet run, after; `PublishAsync` with the task dropped is the baseline |
| `PublishAsync` at QoS 0, and at QoS 1 awaiting the PUBACK, before and after | `ClientBenchmarks` in `bench/MqttWire.Microbench --both-runtimes`, in the worktree and in the branch | The runs alternate: before, after, three times over, each with the same filter |

The commands:

```
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*UnreadPublishBenchmarks*"
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*ClientBenchmarks.PublishQoS0" "*ClientBenchmarks.PublishQoS1AwaitAck"
```

**How the unread publish is measured.** `UnreadPublishBenchmarks` connects a client over the
in-memory `LoopbackLink`, told to leave the publishes unacknowledged. Each invocation publishes
64 bytes at QoS 1 and then plays the PUBACK for that packet identifier back itself, so the whole
exchange runs on the benchmark's thread and has ended when the method returns: one publish is
in flight at a time, and the identifiers are given in order, wrapping at 65,535. The cleanup
fails the run if the client did not end connected with nothing in flight, so a PUBACK that did
not match its publish cannot pass for a measurement.

## 3. An unread QoS 1 publish and its PUBACK

One run, after (59b964b).

| Method | Runtime | Mean | Error | StdDev | Median | Iterations | Allocated |
|---|---|---|---|---|---|---|---|
| `PublishAsync`, task dropped | .NET 10 | 180.7 ns | 3.60 ns | 5.92 ns | 182.6 ns | 35 | 64 B |
| `TryPublish` | .NET 10 | 169.1 ns | 3.32 ns | 5.26 ns | 170.8 ns | 33 | 0 |
| `PublishAsync`, task dropped | .NET 11 | 178.9 ns | 3.55 ns | 6.84 ns | 181.4 ns | 46 | 64 B |
| `TryPublish` | .NET 11 | 169.3 ns | 3.32 ns | 4.32 ns | 169.2 ns | 24 | 0 |

The ratio of the means is 0.94 on .NET 10 and 0.95 on .NET 11. The allocation tests
(`ClientAllocationTests`) assert the zero, at QoS 1 and at QoS 2, over 1,000 exchanges on each
runtime.

A caller that publishes 1,000 commands a second at QoS 1 and reads no result therefore leaves
64,000 bytes a second to the garbage collector with `PublishAsync`, and none with `TryPublish`.

## 4. `PublishAsync` before and after

`PublishAsync` now calls a private method that both public methods share, which takes one more
argument and returns the completion through an `out` parameter. The benchmarks are those of
`ClientBenchmarks`, unchanged.

**QoS 0** (`PublishQoS0`), median and mean in nanoseconds; nothing allocated in any run:

| Pair | Runtime | Before, median | After, median | Before, mean | After, mean |
|---|---|---|---|---|---|
| 1 | .NET 10 | 68.64 | 68.07 | 68.68 | 66.51 |
| 1 | .NET 11 | 67.38 | 66.04 | 67.36 | 64.52 |
| 2 | .NET 10 | 72.90 | 71.48 | 72.06 | 69.91 |
| 2 | .NET 11 | 70.82 | 69.60 | 70.09 | 91.45 |
| 3 | .NET 10 | 64.36 | 63.53 | 61.47 | 62.07 |
| 3 | .NET 11 | 111.55 | 65.81 | 106.85 | 69.10 |

Two runs were disturbed. The mean of 91.45 ns after, in the second pair, is of a run whose
iterations ranged from 57 to 177 ns (standard deviation 37.9 ns); its median is 69.60 ns. The
111.55 ns before, in the third pair, is of a run that ranged from 64 to 166 ns (standard
deviation 36.1 ns); it says nothing in favour of the change. Without those two, the standard
deviations are 0.3 to 6.8 ns, and no pair shows the change costing anything.

**QoS 1, awaiting the PUBACK** (`PublishQoS1AwaitAck`), median in microseconds; 32 B allocated
in every run, before and after:

| Pair | Runtime | Before | After |
|---|---|---|---|
| 1 | .NET 10 | 2.636 | 2.588 |
| 1 | .NET 11 | 2.124 | 2.026 |
| 2 | .NET 10 | 3.786 | 5.382 |
| 2 | .NET 11 | 2.788 | 2.493 |
| 3 | .NET 10 | 4.462 | 2.781 |
| 3 | .NET 11 | 2.311 | 2.241 |

This benchmark hands the PUBACK over from the thread pool and continues the awaiting caller on
it, so its time is mostly the thread pool's, and it moves with whatever else the machine does:
the same build, before the change, measured 2.6, 3.8 and 4.5 µs on .NET 10 in the three pairs.
It says that the allocation is the same, and nothing finer about the time.

## 5. What this does not show

- A workload. The numbers are of one publish and its acknowledgement on an in-memory link, not
  of a GrainWire command, which allocates and waits for far more than this.
- QoS 2 in time. Its allocation is asserted by the allocation test; it was not benchmarked.
- A difference of a nanosecond or two in `PublishAsync`. The runs agree within their scatter,
  and a difference that small can be the layout of the benchmark process
  ([an example](2026-11-net11.md)).
