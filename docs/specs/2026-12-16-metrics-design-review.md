# Server metrics design review

Reviewed the [16 December 2026 draft](2026-12-16-metrics-design.md) at `f923f7d` against the server at `228fca4`. The two revisions differ only by the draft. The review covers performance, allocation, availability and telemetry isolation.

**Recommendation — revise before approval.** Resolve findings 1 and 2 before implementation. Keep the bounded traffic cells, fixed tag vocabulary and reuse of the deadline sweep. They fit the idle-memory goal. The proposed server instrumentation has yet to be built, so its latency and memory budgets remain unverified.

## 1. P1 — Separate hosts can export each other's metrics

[§§5.1 and 11.7](2026-12-16-metrics-design.md#51-the-meter) describe incorrect aggregation under one provider. **Two independent providers can also send the other host's data to their own destinations.** This matters when hosts in one process have different operators or access policies. Refusal reasons, activity and traffic volumes can cross that boundary even with perfectly bounded tags. The meter itself opens no network endpoint.

I tested two service containers with distinct default `IMeterFactory` instances, same-name meters and two OpenTelemetry 1.20.1 providers with independent in-memory exporters. Each host supplied its own value to a synchronous counter and an observable counter. Both runtimes gave the following results.

| Selection | A exported, synchronous / observable | B exported, synchronous / observable |
|---|---:|---:|
| Expected from each host | 5 / 5 | 100 / 100 |
| Both providers used only `AddMeter("MqttWire.Server")` | 105 / 100 | 105 / 100 |
| Each also filtered by its own factory | 5 / 5 | 100 / 100 |

The observable winner is an observation from this run. Consumers cannot assume which host wins.

**Change.** Put the isolation warning beside the registration example. For a provider dedicated to one host using the default factory, I verified this [OpenTelemetry view](https://github.com/open-telemetry/opentelemetry-dotnet/blob/main/docs/metrics/customizing-the-sdk/README.md#drop-an-instrument) with `factory` resolved from that host. It adds no series or per-message work.

```csharp
metrics.AddMeter("MqttWire.Server")
    .AddView(i => i.Meter.Name == "MqttWire.Server" && !ReferenceEquals(i.Meter.Scope, factory)
        ? MetricStreamConfiguration.Drop : null);
```

Verify the actual scope for custom factories and test the complete provider configuration, including other views. This filter controls a cooperating exporter. Use separate processes for mutually untrusted hosts. Keep the scoped `MeterListener` unit test and repeat the two-exporter check in the integration report.

## 2. P1 — A slow listener can delay unrelated connections and hold pooled memory

[§§6.1 and 7.3](2026-12-16-metrics-design.md#73-rules) put synchronous `Add` and `Record` calls beside `LogEnd`. Catching exceptions protects the close once the callback returns. It places no bound on the time the callback holds up other work.

- [Admission](../../src/MqttWire.Server/MqttWireServer.cs#L498) holds `Registry.Gate` across `OnAdmit`. In the draft's close-inside-admission case the listener runs under that gate. An unrelated admission, registry lookup or stop can wait behind it. The [existing test](../../tests/MqttWire.Tests/Server/AdmissionTests.cs#L357) exercises this close.
- The [sweep](../../src/MqttWire.Server/MqttWireServer.cs#L971) checks deadlines sequentially. In [AbortStalledWrite](../../src/MqttWire.Server/MqttWireConnection.Close.cs#L738) the proposed callback precedes both returning the detached queue and issuing the abort. A batch of simultaneous expirations accumulates callback time before the sweep reaches later slots. [FinishClose](../../src/MqttWire.Server/MqttWireConnection.Close.cs#L250) has the same ordering.

**Change.** Defer the admission case until the gate is released, carrying only the winning cause and code. Decide whether deadline processing must remain independent of synchronous observers. If yes, aggregate on the producer side or defer emission with a bounded buffer and specify overflow and ordering against `OnClosed`. If keeping inline emission, explicitly require fast, nonblocking listeners and narrow the guarantee in §2. Avoid a task per close or an unbounded queue.

**Check.** Hold a measurement callback with a bounded test barrier during admission and during the first of two due aborts. Check unrelated registry progress, the second abort and pool returns against the chosen contract. Measure a batch of refusals and timeouts with an actual collector. The idle sweep benchmark exercises neither case.

## 3. P2 — An older sweep can replace a newer queue sample

[§6.4](2026-12-16-metrics-design.md#64-the-queues) promises freshness. The server uses [TimeProvider.System](../../src/MqttWire.Server/MqttWireServiceCollectionExtensions.cs#L72) with a [periodic timer](../../src/MqttWire.Server/MqttWireServer.cs#L319). [Its callbacks can overlap](https://learn.microsoft.com/en-us/dotnet/api/system.threading.timer?view=net-10.0#remarks). Sweep A reads nine waiting deliveries and stalls on a later slot. The queue drains. Sweep B publishes zero, then A finishes and publishes nine. The same ordering can undo a no-listener invalidation. An unsubscribe and resubscribe entirely between sweeps is invisible to an `Enabled` poll.

**Change.** Order publication and invalidation by sweep start, with stopped state taking precedence. Serialize only the short publisher update, keep observable reads lock-free and allow deadline checks to continue. Define freshness relative to the last completed eligible sweep. State what a listener attaching between sweeps can see. Use `long` totals and clamp each [possibly negative byte estimate](../../src/MqttWire.Server/MqttWireConnection.cs#L297) before summing so it cannot cancel another connection's backlog.

**Check.** Force the A/B completion order above, repeat with B invalidating, and collect after a rapid listener swap. Include a combined queue exceeding 2 GiB and a negative estimate alongside a positive one.

## 4. P2 — Cancellation can overwrite the duration start after close

[§6.1](2026-12-16-metrics-design.md#61-connections) bounds the error at ten seconds. [CancelAuthentication](../../src/MqttWire.Server/MqttWireConnection.Close.cs#L916) reads the source, then writes `_stateEnteredAt` **before** checking whether it still owns cancellation. Pause it after the read. The host can [release the source](../../src/MqttWire.Server/MqttWireConnection.Connect.cs#L444), complete admission and [stamp the close](../../src/MqttWire.Server/MqttWireConnection.Close.cs#L1028). Resume cancellation before the histogram reads the start. The write succeeds even though the compare-exchange loses. The start can now be later than the end, producing a negative duration. Sweep scheduling also prevents a strict ten-second error bound.

**Change.** Preserve a stable timestamp before publishing Active. One option is to keep the authentication start in a local across authentication, restore it at admission and coordinate the cancellation writer with that transition. Check async state-machine size as well as connection size. Clamping alone hides lost time. Force the ordering above with a controlled clock and assert the exact histogram value, unchanged cancellation semantics and existing idle bounds.

## 5. P2 — Listener failure during publication escapes the proposed guard

[§§7.3 and 9.1](2026-12-16-metrics-design.md#73-rules) cover exceptions during measurement. In a separate probe, an already started listener throwing from [InstrumentPublished](https://learn.microsoft.com/en-us/dotnet/api/system.diagnostics.metrics.meterlistener.instrumentpublished?view=net-10.0) caused `CreateCounter` to throw on both runtimes. Constructing the instruments in the [server singleton factory](../../src/MqttWire.Server/MqttWireServiceCollectionExtensions.cs#L72) can therefore prevent startup. In a second check, when the first measurement callback threw, the next listener received zero of one event even though the producer caught the exception.

**Change.** Define the startup policy for a faulty in-process listener. If server availability takes precedence, isolate instrument initialization, handle partial publication and avoid retaining a half-initialized server through callbacks. Keep configuration errors distinguishable. Define exactly-once as one recording attempt by the winning transition. Test a publication failure partway through registration and two measurement listeners, including disposal. Never retry a partially delivered event.

## 6. P2 — The allocation tests omit recording an end and collecting observations

[§7.3](2026-12-16-metrics-design.md#73-rules) promises allocation-free ends. [§9.1 item 8](2026-12-16-metrics-design.md#91-tests) covers traffic and sweeps. Enabling an observable instrument does not execute its collection callback.

I used `GC.GetAllocatedBytesForCurrentThread()` on Windows arm64, SDK 11.0.101, Release, with a no-op `MeterListener`. Each of three rounds on each runtime gave these totals. The measurements cover isolated API examples only.

| 10,000 iterations per round | .NET 10.0.16 | .NET 11.0.1 |
|---|---:|---:|
| One two-tag `Counter<long>.Add` and one single-tag `Histogram<double>.Record` with prebuilt tags | 0 B | 0 B |
| One `RecordObservableInstruments()` with a callback returning a fresh two-element `Measurement<long>[]`, one direction tag per element | 1,680,000 B | 1,680,000 B |

**Change.** Exercise the actual end and refusal helpers with one and two tags, including `_OTHER`. Use the [individual tag overloads](https://learn.microsoft.com/en-us/dotnet/core/diagnostics/metrics-instrumentation) and a nonallocating listener. Measure collection separately, including empty queue observations. A small bounded cost per collection may be acceptable. Sharing one mutable results array between overlapping collectors risks mixed results. Confirm the test and benchmark servers [created through the internal constructor](../../bench/MqttWire.Microbench/ServerConnections.cs#L52) have a real meter even for the no-listener baseline.

## 7. P2 — Four workers cannot establish contention-free scaling

[§7.2](2026-12-16-metrics-design.md#72-the-cells) caps the array at 64 usable cells. [Processor IDs are cached and need not be zero-based](https://learn.microsoft.com/en-us/dotnet/api/system.threading.thread.getcurrentprocessorid?view=net-10.0#remarks). With 64 cells, IDs 0 and 64 select the same cell under a mask. Padding separates adjacent cells, while updates to the same cell still contend. The proposed `Interlocked` updates preserve counts.

**Change.** Describe reduced contention as the goal. Specify the index as `1 + (processorId & (usableCellCount - 1))` to skip the padding cell. Keep the memory cap pending measurements. Add a forced-collision case and concurrent collection to [§9.2](2026-12-16-metrics-design.md#92-measurement), report throughput and allocation on both runtimes, and distinguish one large fragmented packet from one small packet. The byte update runs once per piece.

## Additional acceptance checks

- **Security and cardinality.** Preserve the [fixed tag lists](2026-12-16-metrics-design.md#53-the-tags). Capture every emitted key and value while varying client IDs, topics, authentication data and host reason strings. Assert the exact allowlist, including all 256 reason-code bytes, omitted codes and `_OTHER`. A client DISCONNECT during a challenge must contribute no refusal tags. Keep checks on the raw measurements before exporter filtering.
- **Fault compatibility.** The proposed new run-fault cause affects [packet suppression](../../src/MqttWire.Server/MqttWireConnection.Close.cs#L409), [reason narrowing](../../src/MqttWire.Server/MqttWireConnection.Close.cs#L477), [session retention](../../src/MqttWire.Server/MqttWireConnection.Session.cs#L99) and [logging](../../src/MqttWire.Server/MqttWireConnection.Close.cs#L1083). Test an unexpected read failure before and after admission with metrics enabled and disabled. Assert the same wire output, event IDs, host reason and session resumability as today.
- **Read accounting.** A cancelled [authentication read](../../src/MqttWire.Server/MqttWireConnection.Authentication.cs#L237) can finish successfully while [the cancellation path drains it](../../src/MqttWire.Server/MqttWireConnection.Authentication.cs#L282) and returns zero to the caller. Decide whether those discarded bytes count under §6.3. Test that case alongside a CONNECT and PUBLISH arriving in one read.
