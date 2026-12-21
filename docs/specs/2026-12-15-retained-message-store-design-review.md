# Retained message store design review

Review of the [15 December 2026 draft](2026-12-15-retained-message-store-design.md).

**Recommendation — revise before implementation.** Keep the single writer and mark changed
topics under `_retainGate`. Reading each topic's current state when assembling a batch lets
frequent updates share one write. Resolve the three P1 findings and define how the writer
stops before committing to the public API.

## Findings

### 1. P1 — Defer writes until loading succeeds

Sections 5.3 and 5.5 start the writer on the first marked topic and mark expired records
during loading. An expired first record can therefore trigger `SaveAsync` while `LoadAsync`
still has a reader open. If enumeration then fails, clearing the router's memory leaves a
write from the failed attempt in progress. That write can overlap the next load.

Stage records and removals during loading. Reject concurrent loads. Publish the loaded state
and enable the writer only after enumeration and disposal of the reader succeed. On failure
or cancellation, discard all staged state and allow a fresh attempt.

**Test.** Yield an expired record, pause enumeration, then throw or cancel. Verify that no
save began, memory and pending work are empty, and a second load succeeds.

### 2. P1 — Preserve deletions across partially applied batches

Section 5.1 permits non-atomic saves. Section 5.3 lets the router forget a topic cleared
before its first write. The distinction between a pending insert and an in-flight insert
matters when a batch fails.

1. The writer hands a batch containing new topics A and B to the store.
2. The store commits A. A client clears A while the batch is in progress.
3. Writing B fails and the store throws.

If the router treats A as never written, it can forget the deletion and restore A on restart.
Mark every upsert as potentially present in storage before handing the batch to the store.
Preserve that state through failures until a successful deletion confirms absence. Retrying
must use the current state of each affected topic.

**Test.** Have the fake store apply A and fail on B in the sequence above. Flush after
recovery and load a second router. Verify that A is absent and B has its latest value.

### 3. P1 — Bound startup memory independently of the size of the store

Section 5.5 admits every live record even when both configured limits are exceeded. A router
configured for 16 MiB could attempt to load a 2 GiB database after a configuration change.
Section 5.3 also sizes its pending-work bound using the loaded count. Expired records staged
for deletion consume memory even though they never enter the live count.

Fail loading by default when the live count or byte budget would be exceeded. Report the
limit and observed usage, leave storage intact, and let the operator raise the limits
deliberately. Bound staged removal keys as well. If recovery from a partially applied batch
requires extra capacity, specify a finite allowance for both count and bytes.

**Test.** Exceed each limit separately, then exercise a load containing only expired records.
Verify bounded staging, no partial writes on failure, and a successful retry with sufficient
capacity.

### 4. P2 — Define when expired records leave storage

The current router discovers expiry during a lookup or a capacity sweep. A saved topic that
nobody accesses again can remain in storage indefinitely. A pending upsert can also expire
during a retry delay. Sections 2 and 5.3 leave the expected outcome of both cases unclear.
[Retained lookup and sweep](../../src/MqttWire.Server/MqttTopicRouter.Retained.cs)

Check expiry while taking a batch. For an expired topic that storage may hold, emit a
deletion. Specify whether the router cleans up idle topics lazily or on a schedule, and
whether a flush discovers expired records or only drains known changes.

**Test.** Advance the fake clock past expiry during an outage. Verify that recovery removes
the previous stored value and that a restart cannot replay it. Cover idle expiry separately.

### 5. P2 — Give the writer a shutdown contract

Section 5.2 makes cancellation end the flush wait while retries continue. The host can then
dispose the store's dependencies while the writer still uses them. The sample also assumes
that shutdown always drains connections. The server's lifecycle service returns early if
the host cancels its shutdown token while the server is still stopping.
[Server shutdown behavior](../../src/MqttWire.Server/Internal/MqttWireServerLifetime.cs)

Define a permanent stop operation or asynchronous disposal. Specify who owns the store, when
new changes stop being accepted, how an in-flight save is cancelled or awaited, and when the
host may dispose dependencies. Document what happens when the shutdown deadline expires.

**Test.** Stop during retry backoff and during a held save. Verify that the writer starts no
further calls after stopping and that the host can tell when the store is safe to dispose.

### 6. P2 — Ensure pending topics eventually get a turn

Section 5.3 prioritizes removals and caps each batch at 256 topics. If selection repeatedly
starts at the same table entries, 256 frequently updated topics could occupy every batch.
A later topic could remain unsaved even while storage accepts every write.

Use FIFO order within each category. Preserve the position of a topic already waiting and
place a topic changed during its save at the tail. State how the selection policy preserves
the removal bound and makes progress for older pending work.

**Test.** Hold the first batch, enqueue another topic, and change all 256 in-flight topics
before each completion. Verify that the waiting topic reaches storage while updates continue.

### 7. P2 — Clarify what a crash can undo

Section 2 rules out a cleared message returning after restart. Section 5.4 permits a crash to
lose acknowledged changes. If A is durable, a client clears A, and the process dies after
PUBACK but before the delete commits, the next load restores A.

Document that a crash can lose new messages, replacements and deletions. Guarantee convergence
after a successful flush once changes have stopped. If acknowledged clears must survive a
crash, the acknowledgement must wait for durable deletion.

**Test.** Simulate restart from the last committed snapshot before and after flushing a clear.
Check both outcomes against the documented durability guarantee.

## API clarifications

| Area | Recommended contract |
|---|---|
| `UnsavedRetainedChanges` | Count distinct pending and in-flight topics, including a topic changed again while being saved. A blocked save must remain visible. |
| `LoadAsync` | Require one record per topic. Define how duplicate keys, default records and invalid data fail the load. |
| `SaveAsync` | Once a call completes or fails, its work must be unable to commit later and overwrite a newer successful batch. |
| `TryDecode` | Preserve repeated User Properties in order. Reject duplicate properties where the [codec](../../src/MqttWire/Codec/PropertyBlock.cs) requires uniqueness. |
| Topic identity | Require byte-exact topic keys. Include a store round trip for two topics differing only in case. |
| Writer startup | Schedule the writer off the connection's read path. An async method can run synchronously through the first call into the store. |
| Expiry | Define how restoration handles an absolute deadline more than [the maximum supported lifetime](../../src/MqttWire/Codec/Lifetimes.cs) into the future. |

## Recommendations for the four owner decisions

| Decision | Recommendation | Reason |
|---|---|---|
| Storage implementation | Ship the interface and a SQLite sample. | Demonstrate repeatable batch writes while keeping database dependencies outside the server package. |
| Acknowledgement timing | Acknowledge after the in-memory change. | Preserves the synchronous handler. Document the crash behavior in finding 7. |
| Load and flush ownership | Keep both calls with the host. | The host owns the router and coordinates its storage dependencies. |
| Loading past limits | Fail by default and preserve the stored records. | Makes startup memory predictable and gives the operator a recovery path. |

## Additional measurements

Extend the benchmarks in section 9 with three workloads on both runtimes.

- **Outage.** Retain and clear distinct topics while saves fail. Record peak managed memory,
  allocation rate, pending topic count and retained key bytes.
- **Recovery.** Drain a full backlog while new publishes continue. Record time to drain,
  throughput and the age of the oldest pending change.
- **Slow storage.** Delay each batch by 100 ms and measure `Retain` latency under contention
  against the same workload with an immediately completing store.
