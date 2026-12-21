# Plan review for #79 — Retained message store

Reviewed the [21 December implementation plan](2026-12-21-retained-message-store-plan.md) against the [revised design](../specs/2026-12-15-retained-message-store-design.md), [earlier design review](../specs/2026-12-15-retained-message-store-design-review.md) and router at `8c691d3`. The two additional commits in the local `origin/main` reference at `799ed2b` leave `src` unchanged. Line numbers below refer to the supplied plan.

**Revise before implementation.** Keep the single writer, per-topic coalescing, staging through enumerator disposal and marking of possible partial writes before a save. The most important changes concern progress after a failed transaction, memory limits during loading and cancellation during shutdown.

| Priority | Finding | Plan lines |
|---|---|---|
| P1 | One rejected record can block unrelated durable changes forever | 217–220, 300–309, 328, 399 |
| P1 | The loader can allocate beyond its budget before rejecting a record | 123–126, 260, 269, 399 |
| P1 | Stop can execute store callbacks under the router lock or propagate their exceptions | 347–360 |
| P2 | Loading can restore messages when retention is disabled | 22, 260–276 |
| P2 | Expiry can defeat the round limit or produce empty saves | 37, 197, 217, 300–306 |
| P2 | A capacity sweep can mark removals and return before starting the writer | 293–295, 333–335 |
| P2 | The SQLite sample accepts ambiguous keys and lacks a shutdown budget | 399–403 |
| P2 | The model and recovery workload use unreliable success conditions | 259, 316, 357, 370–388 |

## 1. Isolate records that repeatedly fail a batch

Task 4 moves a failed batch to the tail. With just two waiting topics A and B, that recreates the same batch. If B always fails, Task 10's transaction rolls A back every time. A can be a deletion, so a client can clear a retained message and still see it after restart despite the store being able to delete it. The retry delay only changes how long each attempt takes.

I reproduced this with the proposed SQLite table, a transaction writing A then B and a test trigger that rejects B. After three rolled-back attempts A was still absent on both runtimes. A fake that applies a prefix before throwing misses this case.

**Change and test.** After repeated failures, split the affected work into smaller groups down to single topics. Give other groups a turn and back off failing topics. Re-read current state before retrying and keep `MayBeStored` until a successful removal. Preserve the limit on outstanding removals when admitting new inserts. Bound the total retry rate during a complete outage. With an atomic fake rejecting only B, prove that A is saved, a subsequent deletion of A succeeds, B stays visible as unsaved, and a cancelled stop reports B alone.

## 2. Enforce the byte budget before copying

Task 5 checks bytes **after** staging. With a 16 MiB limit, one 128 MiB live payload can force a 128 MiB router copy before the 32 MiB allowance rejects it. A store can also allocate the original BLOB and Task 2's property copy before yielding a record. Expired records count only their keys, so the allowance cannot bound how much data the adapter materializes.

**Change and test.** Determine expiry and compute the [64-bit charge](../../src/MqttWire.Server/Internal/RetainedMessage.cs#L89) from lengths first. Reject excess before copying or inserting. Widen `N + 256` before addition and saturate the doubled byte allowance for valid [large options](../../src/MqttWire.Server/MqttTopicRouterOptions.cs#L15). Compare against the remaining budget. Distinguish the router's staged bytes from the store's own working memory. In the sample, inspect BLOB types and lengths before fetching full values and cap individual fields before decoding. Keep validation of the owned property copy.

Use a tiny budget and a preallocated oversized payload, then measure the rejected load separately from fixture construction. Assert no payload-sized copy, no published state, no save and a successful retry. Include expired rows with large bodies, aggregate overflow boundaries, `int.MaxValue` and `long.MaxValue` options.

## 3. Treat cancellation callbacks as host code

Task 7 registers the caller's token during the stop transition. [UnsafeRegister](https://learn.microsoft.com/en-us/dotnet/api/system.threading.cancellationtoken.unsaferegister?view=net-10.0) invokes a callback immediately for an already-cancelled token. Forwarding it through [Cancel](https://learn.microsoft.com/en-us/dotnet/api/system.threading.cancellationtokensource.cancel?view=net-10.0) can run arbitrary store callbacks synchronously. In an isolated test with an active save registration, the callback observed the enclosing lock held and a throwing callback propagated `AggregateException` from registration on both runtimes. Catching exceptions around `SaveAsync` does not cover this path.

**Change and test.** Publish one stop task and the stopping state under the gate. Register and forward cancellation outside it. Prevent another round from starting during that handoff, handle callback exceptions, and release the registration outside the gate once no callback can use disposed state. Specify who owns completion if cancellation races with the last save. Test a pre-cancelled stop during a held save, a reentrant or throwing callback, cancellation between selection and dispatch, and a second stop. Assert no callback under the gate, no extra save, and completion only after the active call ends.

## 4. Resolve the recovery allowance at zero and above capacity

[MaxRetainedMessages](../../src/MqttWire.Server/MqttTopicRouterOptions.cs#L10) promises that zero keeps no messages. Task 5 would load up to 256 live rows at zero with the default byte budget, making old data available for [subscription replay](../../src/MqttWire.Server/MqttTopicRouter.Retained.cs#L273). The same allowance lets a store start with 260 rows for N = 4, while the global constraint claims it never holds more than 259. With five live rows for N = 4 and spare bytes, the proposed predicate also admits a **larger** replacement. The planned test covers only a smaller one.

**Change and test.** Fail loading live rows at zero without modifying storage, or explicitly agree on a different zero-limit contract. Separate the permitted initial population from the bound on new writes. Decide whether growth is allowed while over the count limit and test both count-only and byte-only excess. Cover zero, N + 255, N + 256 and N + 257, including replay and an unchanged store after rejection.

## 5. Bound work under the gate by slots examined

A round can visit an expired message that was never offered to storage, free its slot and append nothing. A loop bounded only by `changes.Count` can therefore scan an entire backlog under `_retainGate`. A limit of 256 visited slots avoids this, but now a round can yield zero changes while more work waits. Task 6 unconditionally calls `SaveAsync`. An empty batch can start an unnecessary transaction or trigger backoff. The separate `expired` list also needs clearing before a slow save to release payload references.

**Change and test.** Count visits independently of emitted changes. Remove expired entries and clear the scratch list under the gate. Release the gate after at most 256 visits, skip empty saves and continue if work remains. Hold a preceding save, queue 512 short-lived new messages followed by one permanent message, advance the clock and release. Verify bounded visits, no empty calls, no retained expired payloads and eventual persistence of the last message.

## 6. Start the writer on every exit that can mark work

[Keep](../../src/MqttWire.Server/MqttTopicRouter.Retained.cs#L452) can call [MakeRoomLocked](../../src/MqttWire.Server/MqttTopicRouter.Retained.cs#L590), remove expired entries and still return `Full` inside the lock. A start call placed after that block is skipped. With no subsequent traffic, the removal can wait until shutdown. [Put](../../src/MqttWire.Server/MqttTopicRouter.Retained.cs#L510) and [RemoveRetained](../../src/MqttWire.Server/MqttTopicRouter.Retained.cs#L558) also return inside their locks.

**Change and test.** Make the obligation to queue the writer explicit on every exit after a mark. Use a shared exit or a guaranteed cleanup path outside the lock. Keep the unconfigured path cheap. Save one expiring record, advance time, then submit a record larger than the entire budget. Assert `Full` and observe deletion without another retain or stop. Cover a failed final capacity check after another writer fills the available space.

Task 5 also narrows the [pre-load contract](../specs/2026-12-15-retained-message-store-design.md#52-what-the-router-gains). Decide which results may bypass the guard before documenting it, and test those results while loading. Check the actual number of saver checks on the no-store path after combining Tasks 5 and 6.

## 7. Validate persisted SQLite values and bound lock waits

I created Task 10's exact schema and inserted text `'a'` and BLOB `X'61'` as separate keys. Both reported hex `61`. Deleting the binary key left one row. The schema also accepted QoS 257, which becomes 1 under an unchecked byte conversion. Normal parameterized writes can use the right types throughout. The risk arises when opening malformed or externally edited storage.

**Change and test.** Use [SQLite STRICT tables](https://www.sqlite.org/stricttables.html) or explicit storage-class checks. Verify existing tables on read, bind binary parameters, reject empty payloads and validate the full integer QoS before narrowing. Check timestamp range and property decoding. Fail a malformed row with a bounded, escaped identifier. Avoid logging payloads, property contents or full raw topic names. Exercise mixed key types, bad QoS, invalid properties and a transaction interrupted between two writes.

[Microsoft.Data.Sqlite runs async methods synchronously](https://learn.microsoft.com/en-us/dotnet/standard/data/sqlite/async). Its [default busy timeout is 30 seconds](https://learn.microsoft.com/en-us/dotnet/standard/data/sqlite/database-errors#locking-retries-and-timeouts), longer than the design example's ten-second stop token. Set finite connection and command timeouts, check cancellation between operations, and finish rollback before the task ends. Test with a competing transaction. Explain that stop still waits for the current call. Ensure the sample stops the writer in a cleanup path even if host startup fails after loading.

## 8. Make the model and recovery measurements reproducible

- **Expiry.** Task 8 compares raw rows with subscriber output. [Design §5.4](../specs/2026-12-15-retained-message-store-design.md#54-when-the-storage-fails-and-what-a-crash-can-undo) allows an untouched expired row to remain after a successful stop. Compare live state at one frozen instant, then reload a second router and verify replay and cleanup separately.
- **Scheduling.** The writer can remove a loaded expired row before line 259 checks the pending count. It can also take a first round before line 316 clears a topic. Hold the save for the first test and control dispatch before selection for the second. A fixed random seed alone does not determine worker interleavings. Bound the continuous-publisher stop test with cancellation and release workers in cleanup.
- **Recovery.** `2N + 512` is an upper bound. The plan gives no sequence that reaches it. Continuous writes can also prevent the pending count from ever reaching zero. Record the achieved backlog, track the initial topics through successful saves or superseding changes, then stop producers and time the final drain separately. Include writer allocations and peak live bytes alongside caller-thread allocations. Keep the fake store's call history out of the memory measurement.

## Verification scope

Temporary Release probes ran on Windows arm64 with .NET 10.0.16 and 11.0.1. Field-equivalent types using the local MqttWire assemblies gave 32-byte slots and 64-byte records and changes via `Unsafe.SizeOf`. Across 10,000 allocations per shape, the message object averaged 72 bytes both with and without the slot field. Keep the planned assertions on the real types.

The SQLite checks used cached Microsoft.Data.Sqlite 10.0.13 on both runtimes. The cancellation checks used a minimal token-forwarding example. These checks cover the proposed mechanisms only. Actual router throughput, contention, allocation and shutdown behavior remain to be verified once the implementation exists.
