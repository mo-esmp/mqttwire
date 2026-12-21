# A store for the router's retained messages — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `MqttTopicRouter` loads its retained messages from a storage the host supplies and writes their changes to it in the background, so that they outlive the process (mo-esmp/mqttwire#79).

**Architecture:** The router gets one field, a `RetainedSaver`, which is `null` without a store. Under `_retainGate`, `Put` and `TakeOut` mark the changed topic in `UnsavedTopics`, a table of slots in one array with three first-in, first-out lines linked by index: removals, messages, and the topics held back. A writer on the thread pool looks at up to 256 topics a round, reads what the memory holds for each, and calls the store with no lock held. It never waits: when it has to, it ends, and one timer starts it again. Loading stages everything apart and takes it over in one step.

**Tech Stack:** .NET 10 and 11, C# 14, xUnit + Shouldly, `Microsoft.Extensions.TimeProvider.Testing`, BenchmarkDotNet 0.15.8. `Microsoft.Data.Sqlite` in the sample only.

**Spec:** [docs/specs/2026-12-15-retained-message-store-design.md](../specs/2026-12-15-retained-message-store-design.md), revised after [its review](../specs/2026-12-15-retained-message-store-design-review.md) and after the review of this plan. Section numbers below are the spec's.

**Revised on 2026-12-21** after [its review](2026-12-21-retained-message-store-plan-review.md), whose eight findings all hold. The last section says where each is answered.

## Global Constraints

- `AGENTS.md` and `.editorconfig` apply to every line: no `var`, target-typed `new`, `s_` statics, braces always, AAA comments, bounded waits, test names `Method_State_Expected`, multi-line XML documentation on every type and member in `src`, `tests` and `bench`. The code blocks below leave the documentation out; the code does not.
- New `.cs` files are UTF-8 with a BOM and CRLF. Files git already tracks are not normalized.
- "No new package dependency in `MqttWire` or `MqttWire.Server`." "`MqttTopicRouter` and `MqttTopicRouterOptions` have shipped: this only adds to them."
- The server's own code does not change. Nothing in `src/MqttWire/Link` changes, and the client does not change. The codec gains one method, used by the server only; `PropertyBlock.TryRead` is not edited.
- "A host without a store pays a few tests of one reference where a retained message is stored, removed or taken out expired, and nothing on any other path: not for a message that repeats what is kept, a publish without the retain flag, a plain publish, or a subscribe that takes no expired message out."
- Never: "A call to the host's storage under a lock of the router, or on a connection's read path." That covers a callback the store registered with the token of `SaveAsync`. "A queue that grows with the number of publishes."
- "The hot-path rules for `Retain`: no LINQ, no closure, no boxing, no string. `TrySend` is never called under a lock."
- The spec's numbers, used as they are:
  - A round looks at at most 256 topics. A round with a topic of n failures in a row in it holds at most 256 / 2^n topics.
  - A round that failed is followed by another after 1, 2, 4 … up to 30 seconds. A topic held back is tried alone after 1, 2, 4 … up to 30 seconds.
  - A load reads at most `MaxRetainedMessages` + 256 records and at most twice `MaxRetainedBytes`, and no message at all when `MaxRetainedMessages` is 0.
  - At most 2N + 512 unsaved topics. The storage holds at most N + 255 topics by the router's own writing, and N + 256 after a load.
- Both runtimes: every test command runs on `net10.0` and `net11.0` unless it says `-f`.
- Every commit: `dotnet build -c Release` with 0 warnings and `dotnet test -c Release` green. One imperative sentence ending with a period, **no co-author trailer**. Stage only the task's files; `docs/plans/2026-12-12-issue-4{4,5}-plan-review.md` stay untracked.
- Do not push, open a pull request, comment on the issue or tag without the owner's word.

## Performance and memory

What each path costs, and what holds it there. Task 9 measures all of it on both runtimes.

| Path | Cost added | Held by |
|---|---|---|
| `Retain`, no store | Three branches on `_saver`, which is `null`, for a change: the check against the load, the mark, and the start of the writer behind the lock; a fourth while the router is at a limit. None for a repeated message. `RetainedMessage` stays 72 bytes: the slot number sits in the padding beside the QoS. | `RetainedBenchmarks`, `RetainedContentionBenchmarks` before and after; the existing allocation and cost tests, unchanged. |
| `Retain`, repeated message, with a store | Nothing: it still returns before the lock. | Allocation test: 0 bytes. |
| `Retain`, changed message, with a store | Under the lock: a few field writes in a slot. **No hash and no allocation for a replacement**: the new message takes the slot number of the one it replaces. A hash only for a topic that was removed and is set again, and only while removals wait. | Allocation test: what a change allocates without a store. `Retain_Changed` with a store that completes at once. |
| Starting the writer | One `IThreadPoolWorkItem` queued, the saver itself: no closure, no delegate. It is queued **after** the lock is let go. While a round's retry waits, a mark queues nothing. | Benchmark with four threads, with and without a store. |
| A round | At most 256 slots looked at under the lock, whatever they yield, with no lookup in the router's table: a slot holds the current message. One `List<MqttRetainedChange>`, reused, that grows to 256 entries of 64 bytes. | Slow-storage workload: `Retain` takes the same time while each batch takes 100 ms. |
| Waiting for a retry | No task and no thread: the writer ends, and one `ITimer`, made at the first failure and reused, starts it again. | Outage workload: the calls made, and what the writer's thread allocated. |
| An unsaved topic | 32 bytes in one array, no object each; the count of its failures fits the padding. A waiting removal also has an entry in a dictionary by topic. The array is let go once the table has emptied past 1,024 slots. | `UnsavedTopic_Is32Bytes`; cost tests; outage workload against 2N + 512. |
| Loading | One dictionary of what was read, dropped after the take-over. Each payload copied once, and only after the record passed the limits. | Loading benchmark of 10,000 messages; the test of a record past the bytes. |

## Decisions this plan makes

Each is mine and open to the owner's no. The first three change something a user can see. What the review of this plan settled is in the spec now, in section 7, items 11 to 15.

1. **The changelog heading is `## 1.0.0`.** The spec's section 10 says "above `0.1.0-preview.6`"; since then `v0.1.0-preview.7` was tagged, and the roadmap names 1.0.0 as the release with #79. Section 10 is corrected in Task 10.
2. **`MqttRetainedChange` gets two public constructors,** `(in MqttRetainedRecord record)` and `(MqttTopic removed)`, so that a host can test its own store. The spec shows none. After 1.0.0 adding them is easy and removing them is not; say no and they are `internal`.
3. **A sample of its own,** `samples/RetainedStore`, with `SqliteRetainedMessageStore`. It pins `Microsoft.Data.Sqlite` in `Directory.Packages.props`, in the two groups that follow the framework. The package is used by the sample and by one test class, never by `src`.
4. **`LoadRetainedAsync` and `StopRetainedAsync` throw `InvalidOperationException` for a wrong state before they return a task.** A load past its limits, and a bad record, fail the task.
5. **`UnsavedRetainedChanges` keeps the number the stop returned.** The table itself is let go at the stop.
6. **`PropertyBlock.TryReadWithoutLength` repeats the loop of `TryRead`** and does not share it. `TryRead` is on the read path of every PUBLISH and moved by 5 ns for less (`docs/bench/2026-12-subscription-identifiers.md`, section 7). A test holds the two together.
7. **The writer never waits.** It is a plain `async Task` that runs what is due and ends; one `ITimer` of the router's `TimeProvider` starts it again for a retry. A `Task.Delay` in the loop would keep a new change waiting behind the retry of a topic held back.
8. **A message held back is not tried while 256 or more removals are unsaved,** as no other message is written then (5.3). Its try is skipped, and it goes to the end of its line.
9. **Names:** `RetainedSaver`, `UnsavedTopics`, `UnsavedTopic`, `UnsavedState` in `src/MqttWire.Server/Internal`; the part `MqttTopicRouter.Store.cs`; `RecordingStore` in the tests.

## Review Focus

Five inputs the spec implies and its test list does not name. Each has a test in the task named.

1. **A `SaveAsync` that throws before it returns a task, or returns `null`.** It is a failed save: the writer retries and never ends with topics left (Task 6).
2. **A record whose `ExpiresAt` is `DateTimeOffset.MaxValue`, `MinValue`, or has an offset other than zero.** No overflow: the first is cut to the longest lifetime, the second has expired, the third is compared as a moment (Task 5).
3. **A `LoadAsync` whose enumerator throws when it is disposed.** The load fails as one that throws while it reads: nothing is left behind, and a second load succeeds (Task 5).
4. **`TryDecode` given a buffer the caller changes afterwards, and one longer than a packet can hold.** The value does not change; the long one is `false` (Task 2).
5. **Threads that retain while the stop completes.** No call of the store begins after `StopRetainedAsync` has completed, and the memory still takes every message (Task 7).

---

## File structure

| File | Change | Responsibility |
|---|---|---|
| `src/MqttWire/Codec/PropertyBlock.cs` | modify | `TryReadWithoutLength`. |
| `src/MqttWire.Server/MqttMessageProperties.cs` | modify | `Encoded`, `TryDecode`. |
| `src/MqttWire.Server/IMqttRetainedMessageStore.cs`, `MqttRetainedRecord.cs`, `MqttRetainedChange.cs` | create | What the host implements and is handed. |
| `src/MqttWire.Server/MqttTopicRouterOptions.cs` | modify | `RetainedMessageStore`. |
| `src/MqttWire.Server/Internal/UnsavedTopics.cs`, `UnsavedTopic.cs`, `UnsavedState.cs` | create | The table of topics that differ from the storage. No lock, no clock of its own, no async. |
| `src/MqttWire.Server/Internal/RetainedSaver.cs` | create | The writer: rounds, tries, the waits, the phases, the stop. |
| `src/MqttWire.Server/MqttTopicRouter.Store.cs` | create | `LoadRetainedAsync`, `StopRetainedAsync`, `UnsavedRetainedChanges`; the staging and the take-over. |
| `src/MqttWire.Server/MqttTopicRouter.Retained.cs`, `MqttTopicRouter.cs`, `Internal/RetainedMessage.cs` | modify | The check against the load, the two marks, the start of the writer on every way out, `HasRoomLocked`, the constructor, the slot number. |
| `tests/MqttWire.Tests/Server/RecordingStore.cs` | create | The store of the tests. |
| `tests/MqttWire.Tests/Server/UnsavedTopicsTests.cs`, `RetainedRecordTests.cs`, `RetainedStoreLoadTests.cs`, `RetainedStoreSaveTests.cs`, `RetainedStoreWriterTests.cs`, `RetainedStoreStopTests.cs`, `RetainedStoreModelTests.cs` | create | One file for each concern. |
| `tests/MqttWire.Tests/Codec/PropertyBlockTests.cs`, `Server/MessagePropertiesTests.cs`, `ServerAllocationTests.cs`, `TopicRouterCostTests.cs` | modify | |
| `tests/MqttWire.Interop.Tests/RetainedStoreInteropTests.cs`, `SqliteRetainedMessageStoreTests.cs` | create | Over Kestrel with MQTTnet; the sample's store. |
| `samples/RetainedStore/RetainedStore.Server/*`, `samples/RetainedStore/README.md` | create | The SQLite sample. |
| `bench/MqttWire.Microbench/RetainedStoreBenchmarks.cs`, `RetainedLoadBenchmarks.cs`, `bench/MqttWire.Bench/RetainedStoreRole.cs` | create | Section 9. |
| `docs/bench/2026-12-retained-message-store.md` | create | The report. |

---

### Task 1: The branch, the documents and the benchmarks of "before"

It comes before any change in `src`, so that its commit is the "before" of Task 9.

**Files:**
- Create: `bench/MqttWire.Microbench/RetainedStoreBenchmarks.cs`
- Commit as they are: the spec, its review, this plan and its review.

**Interfaces:**
- Produces: `RetainedStoreBenchmarks` with `[MemoryDiagnoser]`, `[Params(false, true)] bool WithStore`, and `Retain_Changed`, `Retain_Unchanged`, `ContendedRetain_OwnTopics` (four threads, 2,000 retains each, shaped like `RetainedContentionBenchmarks`). In this task `WithStore` is ignored: both rows measure today's router.

- [ ] **Step 1:** `git pull --ff-only` (local `main` is two commits behind), then `git switch -c feature/79-retained-message-store`.
- [ ] **Step 2:** Write `RetainedStoreBenchmarks`. Its setup throws when a retain does not answer `Stored` or `Unchanged` as its benchmark expects.
- [ ] **Step 3:** Run `dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --filter "*RetainedStoreBenchmarks*" --job Dry`. Expected: three benchmarks, two rows each, none throws.
- [ ] **Step 4:** Build and test. Commit the four documents: `Add the design of the retained message store, its plan and their reviews.` Commit the benchmark: `Add a benchmark of retaining with and without a store.`

### Task 2: The properties of a message as bytes

**Files:**
- Modify: `src/MqttWire/Codec/PropertyBlock.cs`, `src/MqttWire.Server/MqttMessageProperties.cs`
- Test: `tests/MqttWire.Tests/Codec/PropertyBlockTests.cs`, `tests/MqttWire.Tests/Server/MessagePropertiesTests.cs`

**Interfaces:**
- Produces:
  - `public static bool PropertyBlock.TryReadWithoutLength(ReadOnlySpan<byte> properties, PropertyContext context, out PropertyBlock block)`: `true` exactly where `TryRead` answers `Success` for the same bytes behind their length.
  - `public ReadOnlyMemory<byte> MqttMessageProperties.Encoded { get; }`: the value's own bytes, empty for none.
  - `public static bool MqttMessageProperties.TryDecode(ReadOnlySpan<byte> encoded, out MqttMessageProperties properties)`.

- [ ] **Step 1: Write the failing tests.**
  - `TryReadWithoutLength_EveryCaseOfTryRead_AgreesWithIt`: a theory over the rows the existing `TryRead` theories use, in the contexts Publish and Will; the bytes without the length give `true` exactly when `TryRead` gives `Success`.
  - `Encoded_ValueFromCreate_IsItsBytesAndDecodesToTheSame`: `Create` with every property and the two user properties `k=v`, `k=w`; `TryDecode(created.Encoded.Span, out decoded)` is `true`, `decoded.Encoded.Span` equals the bytes, and `Describe(decoded)` is `"Utf8|text|text|r/1|r/1|0102|k=v,k=w"`.
  - `Encoded_DefaultValue_IsEmptyAndDecodesToTheDefault`.
  - `TryDecode_BytesItRefuses_IsFalse`, a theory: a value cut short (`03 00 04 74`); an unknown identifier (`7F 00`); a second Content Type; each of `02 00 00 00 3C`, `0B 05` and `23 00 01` alone; a Will Delay Interval (`18 00 00 00 01`); a Response Topic with `+`. Each leaves `properties` the default.
  - `TryDecode_BufferChangedAfterwards_KeepsWhatItRead` and `TryDecode_LongerThanAPacketHolds_IsFalse` (Review Focus 4). The long buffer is valid: user properties with values of 65,535 bytes, repeated to the first length past `VariableByteInteger.MaxValue`, so that the test fails without the check. It is 256 MiB, made once, in the collection of `ServerAllocationTests`, which runs alone.
- [ ] **Step 2:** Run `dotnet test tests/MqttWire.Tests -c Release -f net11.0 --filter "FullyQualifiedName~PropertyBlockTests|FullyQualifiedName~MessagePropertiesTests"`. Expected: the build fails, the members are missing.
- [ ] **Step 3:** Add `TryReadWithoutLength` beside `TryRead`, with the same loop over the span it is given. Do not touch `TryRead`.
- [ ] **Step 4:** Add `Encoded` and `TryDecode`. `TryDecode` answers `true` with the default for no bytes and `false` for more than `VariableByteInteger.MaxValue`; otherwise it copies first and checks the copy, as `MqttTopic.Create` does, with `PropertyContext.Publish`, and refuses a block whose `HoldsNotForwarded` is set.
- [ ] **Step 5:** Run the two test classes, then all of `MqttWire.Tests`. Expected: PASS.
- [ ] **Step 6:** Commit: `Read and restore the properties of a message as bytes.`

### Task 3: What the host implements

**Files:**
- Create: `src/MqttWire.Server/IMqttRetainedMessageStore.cs`, `MqttRetainedRecord.cs`, `MqttRetainedChange.cs`
- Modify: `src/MqttWire.Server/MqttTopicRouterOptions.cs`
- Test: `tests/MqttWire.Tests/Server/RetainedRecordTests.cs`

**Interfaces:**
- Produces, as in 5.1:

```csharp
public interface IMqttRetainedMessageStore
{
    IAsyncEnumerable<MqttRetainedRecord> LoadAsync(CancellationToken cancellationToken);
    Task SaveAsync(IReadOnlyList<MqttRetainedChange> changes, CancellationToken cancellationToken);
}

public readonly struct MqttRetainedRecord
{
    public MqttRetainedRecord(MqttTopic topic, ReadOnlyMemory<byte> payload, MqttQoS qos,
        DateTimeOffset? expiresAt = null, MqttMessageProperties properties = default);
    // Topic, Payload, QoS, ExpiresAt, Properties
}

public readonly struct MqttRetainedChange
{
    public MqttRetainedChange(in MqttRetainedRecord record);
    public MqttRetainedChange(MqttTopic removed);
    public MqttTopic Topic { get; }
    public MqttRetainedRecord? Record { get; }
}
```

  and `public IMqttRetainedMessageStore? RetainedMessageStore { get; set; }` on the options.
- `MqttRetainedChange` holds one `MqttRetainedRecord` field and no second topic: a removal is a record with the topic and an empty payload, which no caller can make. `Record` is `null` for it. That is 64 bytes an entry, not 80.

- [ ] **Step 1: Write the failing tests.** `Constructor_DefaultTopicBadQoSOrEmptyPayload_Throws` (three `ArgumentException`s, the parameter named). `Constructor_ExpiresAtWithAnOffset_KeepsTheMoment`. `Change_OfARecord_HasItsTopicAndTheRecord`; `Change_OfARemoval_HasTheTopicAndNoRecord`; `Change_RemovalOfTheDefaultTopic_Throws`. `Options_RetainedMessageStore_IsNullByDefault`. `MqttRetainedChange_Is64Bytes` with `Unsafe.SizeOf`.
- [ ] **Step 2:** Run the class. Expected: the build fails.
- [ ] **Step 3:** Write the three types and the option. The contract table of 5.1 goes into the XML documentation of `LoadAsync` and `SaveAsync`, whole: one record a topic, repeatable saves, a batch that may be one transaction, one call at a time, nothing written once the task has ended, the token's callbacks, a topic as a key by its exact bytes, and what a store checks when it reads.
- [ ] **Step 4:** Run the class, then the build. Expected: PASS, 0 warnings. A `cref` to `MqttTopicRouter.Retain` names its overload.
- [ ] **Step 5:** Commit: `Add the interface of a retained message store and its records.`

### Task 4: The table of unsaved topics

**Files:**
- Create: `src/MqttWire.Server/Internal/UnsavedTopics.cs`, `UnsavedTopic.cs`, `UnsavedState.cs`
- Modify: `src/MqttWire.Server/Internal/RetainedMessage.cs`
- Test: `tests/MqttWire.Tests/Server/UnsavedTopicsTests.cs`

**Interfaces:**
- Produces:

```csharp
[Flags] internal enum UnsavedState : byte
{
    None = 0, Waiting = 1, InRound = 2, SentAsRemoval = 4, Changed = 8, MayBeStored = 16, HeldBack = 32,
}

internal struct UnsavedTopic   // 32 bytes
{
    public MqttTopic Topic; public RetainedMessage? Message; public int Next; public int Previous;
    public UnsavedState State; public byte Failures;   // the rounds in a row that failed with it in them, 0 to 8
}

internal sealed class UnsavedTopics
{
    public const int RoundSize = 256;
    public int Count { get; }             // slots in use: waiting, held back or in the round; a volatile read
    public bool HasWaiting { get; }       // a topic in the removal or the message line
    public bool HasHeldBack { get; }
    public void MarkStored(RetainedMessage? replaced, RetainedMessage message);
    public void MarkTakenOut(RetainedMessage message);
    public void AddLoadedRemoval(MqttTopic topic);   // a loaded message needs no call: it is saved, so it has no slot
    public void TakeRound(List<MqttRetainedChange> changes, TimeProvider time, List<RetainedMessage> expired);
    public void TakeHeldBack(List<MqttRetainedChange> changes, TimeProvider time, List<RetainedMessage> expired);
    public bool CompleteRound(bool succeeded);       // true when a topic was held back by it
    public void Release();
}
```

  and `internal int UnsavedSlot` on `RetainedMessage`: the slot's index plus 1, and 0 for none, so that the constructor writes nothing more. It is read and written under the router's `_retainGate` only; the class's summary says that this one field changes.
- Every method is called with the router's `_retainGate` held, or from one thread in the tests.

**The rules**, which are 5.3 and 5.4 as steps. A slot with no message is in `_removed`, a `Dictionary<byte[], int>` with `Utf8TopicComparer`, made at the first removal. Its count is the number of topics that wait to be removed, those held back and the one in the round included.

| Call | The topic has | What happens |
|---|---|---|
| `MarkStored` | no slot (`replaced` has none, and `_removed` is empty or does not hold the topic) | A new slot at the end of the message line. `MayBeStored` when `replaced` is not `null`: that one left the table saved. |
| | a slot waiting in the message line | The slot takes the message and keeps its place. |
| | a slot waiting in the removal line | It leaves `_removed` and goes to the end of the message line. |
| | a slot in the round, or held back | It takes the message, leaves `_removed` when it was there, and stays where it is; in the round it is `Changed`. |
| `MarkTakenOut` | no slot | The message was saved: a new slot with `MayBeStored` at the end of the removal line. |
| | a slot waiting in the message line | With `MayBeStored`, to the end of the removal line. Without, the slot is freed: the storage never had it. |
| | a slot in the round, or held back | It loses the message, enters `_removed`, and stays where it is; in the round it is `Changed`. Such a slot has `MayBeStored`: it was in a round. |
| `TakeRound` | | It looks at slots from the head of the removal line, then of the message line, and stops after 256 **looked at**, whatever came of them. Messages are looked at only when `_removed` holds fewer than 256. A slot with `Failures` n is taken only into a round of at most 256 >> n: the taking stops before a slot that would break that for those already taken. A message whose lifetime has passed at `time.GetTimestamp()` is added to `expired` and treated as taken out: written as a removal with `MayBeStored`, freed without. Every other message gets `MayBeStored` **now**, before the call, and a record whose `ExpiresAt` is `time.GetUtcNow()` plus what is left on the clock. The clock is read only when a message looked at has a lifetime. `changes` may come back empty while topics still wait. |
| `TakeHeldBack` | | The head of the held-back line, as a round of one, by the same rules. A message is not taken while `_removed` holds 256 or more: it goes to the end of its line, and `changes` stays empty. |
| `CompleteRound(true)` | sent as a removal | `MayBeStored` is cleared. No message now: freed, whatever happened meanwhile. A message now: to the end of the message line. |
| | sent as a message | Not `Changed`: freed. `Changed`: to the end of the line its state now belongs to. |
| | every slot that stays | `Failures` is 0, and it is no longer held back. |
| `CompleteRound(false)` | the round held one topic | It is held back: to the end of the held-back line. The result is `true` when it was not held back before. |
| | the round held more | `Failures` rises by one, to 8 at most. Every slot goes to the end of the line its state now belongs to. Nothing about `MayBeStored` changes. |

  A freed slot clears its message's `UnsavedSlot`, its references and goes on a free list. The array starts at 16 slots and doubles. When the last slot is freed and the array is longer than 1,024, the array and `_removed` are let go.

- [ ] **Step 1: Write the failing tests**, each over the table alone, with `RetainedMessage`s made by hand and a `FakeTimeProvider`:
  - `UnsavedTopic_Is32Bytes`; `RetainedMessage_WithTheSlotNumber_IsStill72Bytes` (what one message allocates, measured as `ServerAllocationTests` does; run it against the code before the field is added to see 72 first).
  - `MarkStored_TopicChangedManyTimes_IsOneSlotWithTheLastMessage`.
  - `MarkTakenOut_MessageNoRoundHad_LeavesNothing`; `MarkTakenOut_MessageThatWasSaved_WaitsAsARemoval`.
  - `TakeRound_RemovalsAndMessages_TakesRemovalsFirstUpTo256`; `TakeRound_256RemovalsWaitOrAreHeldBack_TakesNoMessage`.
  - `TakeRound_TopicChangedWhileItWaits_KeepsItsPlace`; `CompleteRound_TopicChangedInItsRound_GoesToTheEnd`; `CompleteRound_Failed_GoesToTheEnd`.
  - `CompleteRound_MessageClearedDuringAFailedRound_IsWrittenAsARemoval` (A and B in a round, A cleared, the round fails; a later round removes A).
  - `CompleteRound_RemovalSetAndClearedDuringItsRound_LeavesTheTable`; `CompleteRound_RemovalRetainedAgainDuringItsRound_WaitsWithTheMessage`.
  - `TakeRound_AfterFailures_HoldsHalfAsManyEachTime`: 256 topics, every round fails; the rounds that hold the first topic have 256, 128, 64, 32, 16, 8, 4, 2 and 1 topics, and the ninth failure holds it back.
  - `TakeRound_TopicsWithAndWithoutFailures_StopsBeforeTheOneThatWouldBreakTheSize`.
  - `CompleteRound_OnlyTopicFails_IsHeldBackAndLeavesTheLines`; `TakeHeldBack_Succeeds_LeavesTheTableWithNoFailures`; `MarkStored_TopicHeldBack_StaysHeldBackWithTheNewMessage`.
  - `TakeHeldBack_MessageWhile256RemovalsWait_IsSkippedToTheEnd`.
  - `TakeRound_MessagePastItsLifetime_IsARemovalWhenItWasSavedAndNothingWhenNot`.
  - `TakeRound_512ExpiredUnsavedMessagesThenOne_LooksAt256EachTimeAndTakesTheLastInTheThird`: the first two calls give no change and 256 expired each.
  - `TakeRound_MessageWithALifetime_HasTheWallClockEndOfIt` (clock at 2026-12-21T10:00:00Z, 60 s left: `ExpiresAt` is 10:01:00Z).
  - `Release_AfterManyTopics_FreesTheArray`, and `CompleteRound_LastSlotFreedPast1024_LetsTheArrayGo`.
- [ ] **Step 2:** Run the class. Expected: the build fails.
- [ ] **Step 3:** Write the three types and the field, by the rules above.
- [ ] **Step 4:** Run the class, then all of `MqttWire.Tests` (`TopicRouterCostTests` and `ServerAllocationTests` must pass unchanged: the message did not grow). Expected: PASS.
- [ ] **Step 5:** Commit: `Add the table of the topics that differ from the storage.`

### Task 5: Loading

**Files:**
- Create: `src/MqttWire.Server/Internal/RetainedSaver.cs` (the phases only), `src/MqttWire.Server/MqttTopicRouter.Store.cs`, `tests/MqttWire.Tests/Server/RecordingStore.cs`
- Modify: `src/MqttWire.Server/MqttTopicRouter.cs` (constructor), `MqttTopicRouter.Retained.cs` (`Keep`, `RemoveRetained`, `HasRoomLocked`)
- Test: `tests/MqttWire.Tests/Server/RetainedStoreLoadTests.cs`

**Interfaces:**
- Consumes: `UnsavedTopics` (Task 4), the types of Task 3.
- Produces:
  - `private readonly RetainedSaver? _saver` on the router: made in the constructor when `options.RetainedMessageStore` is not `null`.
  - `internal sealed class RetainedSaver(IMqttRetainedMessageStore store, Lock gate, TimeProvider time)` with `UnsavedTopics Unsaved`, `int Phase` (`NotLoaded`, `Loading`, `Loaded`, `Stopping`, `Stopped`, written under the gate, read with a volatile read) and `void ThrowIfNotLoaded()`.
  - `public Task<int> LoadRetainedAsync(CancellationToken cancellationToken = default)` and `public int UnsavedRetainedChanges { get; }` (5.2).
  - For the tests: `internal bool IsRetainGateHeld` (`_retainGate.IsHeldByCurrentThread`) and `internal RetainedMessage[] SnapshotRetained()`, the messages as the table holds them, with no look at their lifetimes.
  - `RecordingStore : IMqttRetainedMessageStore` in the tests: `Records` (by the topic's bytes as a hex string), `SaveCalls`, `Batches`, `FailNext(int times)`, `ApplyThenFail(int records)`, `Atomic` with `Refuse(MqttTopic topic)` (a batch with a refused topic throws and writes nothing), `IDisposable Hold()` (the next save waits until it is disposed), `Task SaveStarted(int call)`, `LoadPause` and `LoadFault` for a load that stops in the middle, `ThrowOnDispose`, `OnTokenCanceled` (a callback it registers with each save's token), and `Violations`, which notes a call or a callback under the router's lock, a second call before the first ended, a call on the thread that called `Retain`, and an empty batch. Its history can be turned off for the measurements.

- [ ] **Step 1: Write the failing tests** (section 8, "Load and stop", and Review Focus 2 and 3). A test that reads `UnsavedRetainedChanges` after a load holds the store's saves first, so that it stays right once Task 6 has a writer:
  - `LoadRetainedAsync_StoreWithRecords_SendsASubscriberEachAsItWasStored`: payload, QoS, properties, and 60 s of a lifetime left with the clock 40 s on: the subscriber is sent 20.
  - `LoadRetainedAsync_ExpiredRecordThenAFaultOrACancellation_LeavesNothingAndASecondLoadSucceeds`, a theory over fault, cancellation and `ThrowOnDispose`: `SaveCalls` is 0, `RetainedCount` is 0, `UnsavedRetainedChanges` is 0.
  - `LoadRetainedAsync_ExpiredRecord_IsNotKeptAndWaitsToBeRemoved`: with the saves held, `UnsavedRetainedChanges` is 1.
  - `LoadRetainedAsync_AtAndPastTheAllowance_LoadsOrFailsAndNamesTheLimit`, a theory with `MaxRetainedMessages` 4 over 259, 260 and 261 records: the first two load, the third throws `InvalidOperationException` whose message holds `MaxRetainedMessages`, `4` and `261`; the same with only expired records; the same for bytes at twice `MaxRetainedBytes` and one more. After each failure: no save, the store as it was, and a router with raised limits loads it.
  - `LoadRetainedAsync_RecordPastTheBytes_FailsBeforeItCopiesThePayload`: `MaxRetainedBytes` 1,024 and one record of 8 MiB, made before the measurement; the failed load allocates less than 1 MiB (`GC.GetTotalAllocatedBytes(precise: true)`, in the collection of `ServerAllocationTests`); a second load of a small store succeeds. The same for an expired record with a large payload.
  - `LoadRetainedAsync_LimitsAtTheLargestValues_DoNotOverflow`: `int.MaxValue` and `long.MaxValue`; three records load.
  - `LoadRetainedAsync_LimitOfZero_FailsForALiveRecordAndRemovesAnExpiredOne`: the failure names `MaxRetainedMessages` and `0`, leaves the store as it is, and no subscriber is sent anything.
  - `LoadRetainedAsync_MoreThanTheNumber_IsFullForANewTopicAndTakesALargerReplacement`; `LoadRetainedAsync_MoreThanTheBytes_TakesOnlyAReplacementThatIsNoLarger`.
  - `LoadRetainedAsync_RecordTheRouterCouldNotHaveWritten_FailsAndNamesTheTopic`, a theory: the default record, a topic twice, `$share/g/a`: `InvalidDataException`.
  - `LoadRetainedAsync_ExpiresAtAtTheEdges_NeverOverflows`: `MaxValue` is kept with `Lifetimes.Longest`, `MinValue` has expired, `+02:00` is compared as its moment.
  - `LoadRetainedAsync_PayloadTheStoreReuses_IsCopied`.
  - `LoadRetainedAsync_WrongState_Throws`, a theory: no store, a second load at once, a load after one succeeded.
  - `Retain_BeforeTheLoadWithAStore_ThrowsAndChangesNothing`, a theory: a message, a removal with nothing to remove, a message larger than `MaxRetainedBytes`, each also while a load is paused. `Retain_WithoutTheFlagBeforeTheLoad_IsNotRetained`. `Retain_WithoutAStore_NeedsNoLoad`.
- [ ] **Step 2:** Run the class. Expected: the build fails.
- [ ] **Step 3:** Write `RecordingStore`, the saver's phases and the constructor's line.
- [ ] **Step 4: Write `LoadRetainedAsync`.** The state check runs under the gate, before any `await`. For each record, in this order, and nothing of it is copied before the last:
  1. The default record and a `$share/` topic fail the load.
  2. Whether it has expired: `ExpiresAt` against `_time.GetUtcNow()`.
  3. The number: one more than those read, against `(long)_maxRetainedMessages + 256`. With `_maxRetainedMessages` at 0, a record that has not expired fails here.
  4. The bytes: its charge from its lengths (`RetainedMessage.GetCharge`; the topic alone for an expired one) against what is left of the allowance, which is twice `_maxRetainedBytes` and `long.MaxValue` where that would overflow.
  5. Its topic goes into the one staging `Dictionary<byte[], RetainedMessage?>` with `Utf8TopicComparer`; a topic that is there already fails the load.
  6. The payload is copied and the message made: the lifetime is what is left, cut to `Lifetimes.Longest`, and its end on the router's clock is worked out at the moment of step 2. An expired record stays `null`.

  After the enumeration has ended and was disposed, one hold of the gate puts every message into `_retained` with its counts and its expiry, hands every expired topic to `AddLoadedRemoval`, and sets `Loaded`. Any exception sets `NotLoaded` and drops the dictionary.
- [ ] **Step 5: Change `HasRoomLocked`** to the rule of 5.5, each limit judged by itself:

```csharp
bool fitsCount = replaced is not null || _retainedCount < _maxRetainedMessages;
long bytes = _retainedBytes - (replaced?.Charge ?? 0) + charge;
bool fitsBytes = bytes <= _maxRetainedBytes || (replaced is not null && charge <= replaced.Charge);
return fitsCount && fitsBytes;
```

  Within the limits it answers as before: the existing tests of `Full` must pass unchanged. The first look in `Keep`, with no lock, stays as it is: past a limit it only sends the call to the look under the lock, which is this one.
- [ ] **Step 6: The check against the load** (5.2): `_saver?.ThrowIfNotLoaded()` in `Keep`, behind the return of `Unchanged` and before the first look at the limits, and as the first line of `RemoveRetained`. A call that answers `NotRetained` has returned before either. `Unchanged` for a kept message cannot come before a load, since the memory is empty until the take-over. The three `Retain` overloads get the `<exception cref="InvalidOperationException">` of 5.2, and the sentence "It never throws for a publish" gains its exception: a host that set a store and has not loaded it.
- [ ] **Step 7:** Run the class, then all of `MqttWire.Tests`. Expected: PASS.
- [ ] **Step 8:** Commit: `Load the router's retained messages from a store.`

### Task 6: Marking and writing

**Files:**
- Modify: `src/MqttWire.Server/Internal/RetainedSaver.cs`, `MqttTopicRouter.Retained.cs` (`Put`, `TakeOut`, `RemoveRetained`, `FindRetained`, `Keep`), `MqttTopicRouter.Store.cs`
- Test: `tests/MqttWire.Tests/Server/RetainedStoreSaveTests.cs`, `RetainedStoreWriterTests.cs`

**Interfaces:**
- Consumes: Tasks 4 and 5.
- Produces on `RetainedSaver`, which now implements `IThreadPoolWorkItem`:
  - `void OnStored(RetainedMessage? replaced, RetainedMessage message)` and `void OnTakenOut(RetainedMessage message)`, called under the gate: they mark while the phase is `Loaded` or `Stopping`, and do nothing when it is `Stopped`. They ask for the writer when none runs and no round's retry waits for the timer.
  - `void StartWriterIfAsked()`, called after the gate is let go: one volatile read, and for the caller that wins an `Interlocked.Exchange`, `ThreadPool.UnsafeQueueUserWorkItem(this, preferLocal: false)`.
  - `internal void TakeOutExpiredLocked(RetainedMessage message)` on the router: out of `_retained` and the counts, with no mark.
- The saver's state, all under the gate: whether a writer runs; for the rounds and for the tries of topics held back, each a delay and the timestamp before which none is made (0 for now); one `ITimer?`, made at the first failure with `time.CreateTimer` and a static callback that calls `Execute`, and set again with `Change`.

**The writer.** It never waits. `Execute` returns at once when a writer runs already.

```text
repeat
    under the gate:
        the stop's token is canceled                              → end
        a topic is held back and its time has come                → TakeHeldBack   (a try)
        else a topic waits and the rounds' time has come          → TakeRound      (a round)
        else                                                      → end
        take each expired message out of the memory; clear that list
        nothing to write                                          → repeat
    with no lock:
        the stop's token is canceled                              → failed, with no call
        else try await store.SaveAsync(list, saveToken)           → succeeded
             catch any exception, a null task included            → failed
        clear the list
    under the gate: CompleteRound(succeeded)
        a round:  succeeded → its delay is 0
                  failed    → 1 s, then twice the last, at most 30 s; none before now + the delay
        a try:    succeeded → its delay is 1 s, and the next try is due now
                  failed    → twice the last, at most 30 s; none before now + the delay
        a topic was held back and no other was                    → the first try is due in 1 s
end: under the same hold of the gate: no writer runs; the timer is set to the earliest time
     that has work, or stopped; the stop is completed if it can be (Task 7)
```

  The clock is read only while a time is set. A try's failure sets nothing for the rounds, and a round's nothing for the tries.

- [ ] **Step 1: Write the failing tests.** In `RetainedStoreSaveTests` (section 8, "What reaches the storage"), each ending with a second router that loads the same `RecordingStore`:
  - `Retain_StoredReplacedClearedOrExpired_ReachesTheStoreAsItsLastState`, a theory of the four.
  - `Retain_TwoThreadsOnOneTopic_TheStoreEndsWithWhatTheMemoryHolds` (with `Gate`, 200 rounds).
  - `Retain_TopicChangedManyTimesDuringAHeldSave_IsWrittenOnceMoreWithTheLast`: `SaveCalls` is 2.
  - `Retain_ClearedBeforeAnyRound_NeverReachesTheStore`: another topic is retained first and its save held, so that no round can take A before it is cleared; A is in no batch.
  - `Retain_BatchAppliedInPart_TheClearedTopicIsRemovedAfterTheRecovery` (A applied, A cleared during the call, B fails).
  - `Retain_ClearOfALoadedAndOfALongSavedMessage_RemovesItFromTheStore`.
  - `Retain_AgainWhileItsRemovalRuns_TheStoreEndsWithTheMessage`.
  - `Retain_ExpiresDuringAnOutage_IsRemovedWhenAnEarlierOneWasSavedAndNotWrittenWhenNoneWas`; `Retain_ExpiresIdle_StaysInTheStoreUntilALoadDropsIt`.
  - `Retain_TwoTopicsThatDifferInCase_AreTwoRecords`.

  In `RetainedStoreWriterTests` ("The writer", and Review Focus 1):
  - `SaveAsync_Fails_IsTriedAgainAfter1And2And4SecondsAndAfterASuccessAfter1`, with the fake clock advanced a second at a time.
  - `SaveAsync_ThrowsBeforeItReturnsOrReturnsNull_IsAFailedSave`, a theory.
  - `SaveAsync_RoundWhoseTopicsAllChange_DoesNotKeepAWaitingTopicFromTheNextRound`.
  - `SaveAsync_256TopicsSetAndClearedDuringEveryRound_DoNotKeepAWaitingMessageFromTheStore`.
  - `SaveAsync_AtomicStoreThatRefusesB_SavesAAndItsRemovalAndHoldsBBack`: A and B retained together with the store `Atomic` and B refused. A is in the store; A is cleared and is gone from it; `UnsavedRetainedChanges` stays 1; B is tried alone after 1, 2 and 4 seconds; a stop whose token is canceled returns 1.
  - `SaveAsync_RemovalTheStoreRefuses_DoesNotKeepMessagesFromIt`.
  - `SaveAsync_EveryCallFails_MakesAtMostTwoCallsIn30SecondsOnceTheWaitsHaveGrown`.
  - `SaveAsync_StoreBackAfter256TopicsFailedTwice_SavesThemInFourRoundsOf64`: the sizes are in `store.Batches`; a topic that changes afterwards is in a round with every other that waits.
  - `SaveAsync_NewTopicWhileOnlyAHeldBackTopicWaits_IsSavedAtOnce`: the fake clock is not advanced.
  - `SaveAsync_512MessagesThatExpireUnsavedThenOne_MakesNoEmptyCallAndSavesTheLast`: a round held, the 513 retained, the clock advanced, the hold let go; `store.Violations` is empty and the expired payloads are collected (a `WeakReference` to one of them, with `IsCollectedWithinLimit`).
  - `Retain_FullAfterItTookAnExpiredMessageOut_StartsTheWriter`: one message with a lifetime saved, the clock advanced, then a message larger than `MaxRetainedBytes`: `Full`, and the removal reaches the store with no other call of the router. `Retain_FullAtTheLastLookAfterAnotherThreadTookTheRoom_StartsTheWriterToo`.
  - `SaveAsync_StoreDownWhileTopicsComeAndGo_StaysWithinTheBound`: `MaxRetainedMessages` 8, 5,000 distinct topics retained and cleared with every save failing: `UnsavedRetainedChanges` never passes 2 × 8 + 512, and after the recovery the store never held more than 8 + 255.
  - `SaveAsync_AnyRun_IsNeverUnderTheLockOnTheCallersThreadOrTwiceAtOnce`: `Retain` from a thread of the test's own; `store.Violations` is empty.
  - `UnsavedRetainedChanges_TopicInAHeldSave_IsCountedOnceAlsoWhenItChangedAgain`.
- [ ] **Step 2:** Run both classes. Expected: FAIL, nothing reaches the store.
- [ ] **Step 3: The marks.** In `Put`, after the message is in `_retained`: `_saver?.OnStored(replaced, message)`. In `TakeOut`, inside the `if` of the removal: `_saver?.OnTakenOut(message)`.
- [ ] **Step 4: The start, on every way out.** `Keep`, `Put` and `RemoveRetained` return from inside their `lock (_retainGate)` today, `Keep` and `Put` with `Full` after `MakeRoomLocked` may have taken expired messages out. Each keeps its answer in a local, leaves the lock, calls `_saver?.StartWriterIfAsked()`, and returns then: no `return` stays inside a lock of the three. `FindRetained` gets the call behind its lock. `LoadRetainedAsync` does the same after its take-over.
- [ ] **Step 5:** Write the writer in `RetainedSaver`, as above. Its own code has no path that throws; the one `catch` is around the call of the store.
- [ ] **Step 6:** Run both classes, then all of `MqttWire.Tests`. Expected: PASS. Count the branches on `_saver` that a changed message passes without a store: three, and four at a limit. Should the code have more, the spec's 5.6 is corrected with the number.
- [ ] **Step 7:** Commit: `Write the changes of the router's retained messages to its store.`

### Task 7: The stop

**Files:**
- Modify: `src/MqttWire.Server/Internal/RetainedSaver.cs`, `MqttTopicRouter.Store.cs`
- Test: `tests/MqttWire.Tests/Server/RetainedStoreStopTests.cs`

**Interfaces:**
- Produces: `public Task<int> StopRetainedAsync(CancellationToken cancellationToken = default)` (5.2).
- The saver holds one `CancellationTokenSource`, made with it, whose token every `SaveAsync` gets. It is canceled only for the stop's token, and never under the gate.

**The stop**, in three parts. A callback of the store's is host code: none of the three runs one under the gate.

```text
StopRetainedAsync(token)
    under the gate:   read the phase:
                        no store, or NotLoaded → Stopped; a completed task of 0
                        Loading                → throw
                        Stopping, Stopped      → the first call's task
                        Loaded                 → Stopping; make the completion source; keep the token;
                                                 every wait is due now, once
    with no lock:     register OnStopCanceled with the token (UnsafeRegister, a static callback);
                      a token that is canceled already runs it right here
                      queue the writer; TryCompleteStop()
    return the source's task

OnStopCanceled        try { cancel the saves' source } catch (Exception) { }   // the store's callbacks
                      TryCompleteStop()

TryCompleteStop()
    under the gate:   Stopping, no writer runs, and nothing is unsaved or the stop's token is canceled
                        → Stopped; keep Unsaved.Count; Unsaved.Release(); stop the timer
    with no lock:     when it did: complete the source with that count; dispose the registration
```

  The writer reads the stop's own token, not the saves' source, so no round starts between the cancellation and its handing on. Whoever first holds the gate while the condition is true completes the stop: the call, the callback, or the writer at its end, which calls the same method. The source runs its continuations asynchronously and is completed with `TrySetResult`.

- [ ] **Step 1: Write the failing tests:**
  - `StopRetainedAsync_EverythingSaved_ReturnsZeroAndTheStoreEqualsTheMemory`.
  - `StopRetainedAsync_DuringARetrysWait_SavesAtOnce`, a theory over a round's wait and a held-back topic's: the fake clock is not advanced.
  - `StopRetainedAsync_FailsAgainAfterItsOneRetry_WaitsAsBefore`: no third call until the clock is advanced.
  - `StopRetainedAsync_TokenCanceledDuringAHeldSave_CompletesWhenThatSaveEndsAndReturnsWhatIsLeft`: the save's token is canceled, the stop's task is not complete until the hold is let go, it returns the number left, it does not throw, and `SaveCalls` does not rise afterwards.
  - `StopRetainedAsync_TokenCanceledBeforeTheCall_DoesTheSame`, with a save held and with none.
  - `StopRetainedAsync_StoreCallbackThrowsOrCallsTheRouter_DoesNotThrowAndRunsItUnderNoLock`, a theory: `OnTokenCanceled` throws, reads `UnsavedRetainedChanges`, or calls `Retain`; the host's own `Cancel()` does not throw either; `store.Violations` is empty.
  - `StopRetainedAsync_TokenCanceledBetweenTheTakingAndTheCall_MakesNoCall`: a clock of the test's that, read inside the round for a message with a lifetime, waits (bounded) until the token's `IsCancellationRequested` is set by the test's thread. That is under the gate and after the token was checked; `SaveCalls` does not rise, and the stop returns 1.
  - `StopRetainedAsync_StoreDown_EndsOnlyByItsToken`.
  - `StopRetainedAsync_CalledTwice_ReturnsTheSameTask`.
  - `StopRetainedAsync_WithoutAStoreOrBeforeALoad_ReturnsZeroAtOnce`; `StopRetainedAsync_WhileALoadRuns_Throws`; `LoadRetainedAsync_AfterAStop_Throws`.
  - `Retain_AfterTheStop_ChangesTheMemoryAndCallsNoStore`, also after the stop of a router that never loaded; `UnsavedRetainedChanges_AfterTheStop_IsWhatTheStopReturned`.
  - `StopRetainedAsync_ThreadsStillRetaining_NoSaveBeginsAfterItCompleted` (Review Focus 5: four threads retain until told to end; the stop has a token that is canceled after 5 seconds, so that it ends whatever they do; after its task completes, `SaveCalls` is read, the threads run on for 2,000 retains each, and it has not changed; a `finally` ends the threads).
  - `Restart_BeforeAndAfterTheStopOfARouterThatClearedAMessage_TheMessageIsBackOrGone` (5.4: a copy of the store's records taken while the removal is held, and one taken after the stop).
- [ ] **Step 2:** Run the class. Expected: the build fails.
- [ ] **Step 3:** Write the three parts as above.
- [ ] **Step 4:** Run the class, then all of `MqttWire.Tests`. Expected: PASS.
- [ ] **Step 5:** Commit: `Stop the saving of the router's retained messages for good.`

### Task 8: The model, the allocations and the cost

**Files:**
- Create: `tests/MqttWire.Tests/Server/RetainedStoreModelTests.cs`
- Modify: `tests/MqttWire.Tests/Server/ServerAllocationTests.cs`, `TopicRouterCostTests.cs`

- [ ] **Step 1:** `RandomSteps_WithFailuresPartBatchesAndRefusals_AfterAStopThatReturnsZeroTheStoreEqualsTheMemory`: seeds 1 to 20, 2,000 steps each over 40 topics, all steps from one thread. A step retains, replaces, clears, retains with a lifetime, advances the clock, makes the next save fail or apply a part, makes the store atomic and refuse a topic for a while, or lets a held save go. The seed fixes the steps, not what the writer's thread does between them, so nothing is asserted on the way. At the end the store's faults are turned off, the clock is advanced by 60 seconds and stands still, and the stop is given a token of the suite's limit: it returns 0. Then:
  - `store.Records` equals `router.SnapshotRetained()`, topic by topic: payload, QoS, the properties' bytes, and `ExpiresAt` against the clock's now plus what is left. No subscribe is made before this: an expired message nobody asked for is in both.
  - A second router loads the store. A subscriber of each of the 40 topics is sent by it what one is sent by the first, and after its own stop the store holds no expired record.

  A failing seed is in the assertion's message.
- [ ] **Step 2:** In `ServerAllocationTests`: `RouterRetain_WithAStore_PublishThatRepeatsWhatIsKept_AllocatesNothing`; `RouterRetain_WithAStore_PublishThatChangesTheMessage_AllocatesWhatItDoesWithoutOne`, after a warm-up of 64 changes, against a store that completes at once. The existing three `RouterRetain_*` tests are not edited.
- [ ] **Step 3:** In `TopicRouterCostTests`: `Unsaved_TenThousandWaitingMessages_CostAtMost64BytesEach` and `Unsaved_TenThousandWaitingRemovals_CostAtMost160BytesEachBesideTheirTopic`, with the store held and its history off; `Unsaved_BacklogSaved_GivesItsMemoryBack`. Should a bound not hold, find out why before it is raised, and put the measured number in the report.
- [ ] **Step 4:** Run `dotnet test tests/MqttWire.Tests -c Release`. Expected: PASS on both runtimes. Run the model test 20 times in a loop on `net11.0`: no failure.
- [ ] **Step 5:** Commit: `Test the retained message store against a model, and bound what it allocates.`

### Task 9: The measurement

**Files:**
- Modify: `bench/MqttWire.Microbench/RetainedStoreBenchmarks.cs` (`WithStore` now sets a store that completes at once), `bench/MqttWire.Bench/Program.cs`
- Create: `bench/MqttWire.Microbench/RetainedLoadBenchmarks.cs`, `bench/MqttWire.Bench/RetainedStoreRole.cs`, `docs/bench/2026-12-retained-message-store.md`

**Interfaces:**
- Produces: the role `retained-store --workload slow|outage|recovery|refused` of `MqttWire.Bench`, which prints one line of numbers for each run. Its stores keep no history, so that what they hold is not measured as the router's.

- [ ] **Step 1:** Write `RetainedLoadBenchmarks` (`LoadRetainedAsync` of 10,000 records of 64 bytes) and the role, by section 9:
  - **slow:** four threads retain for 10 s while each batch takes 100 ms, against a store that completes at once: the mean and the 99th percentile of `Retain`.
  - **outage:** distinct topics retained and cleared for 60 s while every save fails: the peak of `GC.GetTotalMemory`, of `UnsavedRetainedChanges` and of the bytes of the waiting topics; the calls made; and what the process allocated less what the producers' threads did. The backlog reached is reported beside 2N + 512, which it need not reach.
  - **recovery:** the backlog the outage left, with four threads going on: the time until every topic of that backlog was saved or changed again, and the age of the oldest change that waits, sampled each 100 ms. Then the producers stop, and the time until `UnsavedRetainedChanges` is 0 is reported by itself.
  - **refused:** 10,000 topics that change, one of which an atomic store never takes: the topics saved in a second, against a store that takes all.
- [ ] **Step 2:** Commit the benchmark code. Check `list_sessions`: no other session and no subagent runs during a timing run. Add two worktrees outside the repository, one of the commit of Task 1 and one of `HEAD`, and record `dotnet --version` in each.
- [ ] **Step 3:** In each worktree: `dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*RetainedStoreBenchmarks*" "*RetainedBenchmarks*" "*RetainedContentionBenchmarks*" "*CodecBenchmarks.DecodePublish*"`, before then after, twice. Expected: without a store, nothing moves beyond the noise; a difference of a few nanoseconds is repeated with another `--filter` before it is believed.
- [ ] **Step 4:** Run the four workloads and the loading benchmark on both runtimes. Expected: **slow** agrees with the store that completes at once; **outage** stays at or below 2N + 512 topics and two calls in 30 seconds.
- [ ] **Step 5:** Write the report: the two commits, the machine, the method, the run counts and every number relied on. Remove the worktrees.
- [ ] **Step 6:** Commit: `Measure the retained message store.`

### Task 10: The sample, the interop test and the documentation

**Files:**
- Create: `samples/RetainedStore/RetainedStore.Server/{RetainedStore.Server.csproj,Program.cs,StateHandler.cs,SqliteRetainedMessageStore.cs}`, `samples/RetainedStore/README.md`, `tests/MqttWire.Interop.Tests/RetainedStoreInteropTests.cs`, `SqliteRetainedMessageStoreTests.cs`
- Modify: `MqttWire.slnx`, `Directory.Packages.props`, `tests/MqttWire.Interop.Tests/MqttWire.Interop.Tests.csproj`, `docs/router.md`, `docs/mqtt-support.md`, `docs/api-reference.md`, `docs/roadmap.md`, `CHANGELOG.md`, `README.md`, `AGENTS.md` (the map), the spec, and the sections of the two designs it amends.

**Interfaces:**
- Produces: `SqliteRetainedMessageStore(string connectionString) : IMqttRetainedMessageStore, IAsyncDisposable`.
  - **The table:** `retained(topic BLOB NOT NULL PRIMARY KEY, payload BLOB NOT NULL CHECK (length(payload) > 0), qos INTEGER NOT NULL CHECK (qos BETWEEN 0 AND 2), expires_at INTEGER, properties BLOB) STRICT, WITHOUT ROWID`. A strict table refuses a key that is text, so `'a'` and `X'61'` cannot be two rows. A table of that name that is not strict, or has other columns, is refused when the store opens (`pragma_table_list`, `pragma_table_info`).
  - **Saving:** one transaction of `INSERT … ON CONFLICT(topic) DO UPDATE` and `DELETE`, the commands prepared once, every parameter bound with its type. `expires_at` is Unix milliseconds. The token is looked at between two commands, and the transaction is rolled back before the task ends.
  - **Loading:** each row's `typeof` and `length` of the three BLOBs are read first, and a value is fetched only when it is no longer than the store's limit for it (65,526 for a topic, 268,435,455 for the others, each an option). The QoS is checked as the 64-bit number it is read as, the time against what a `DateTimeOffset` holds, and the properties with `TryDecode`. A row that fails throws `InvalidDataException` that names the column and the key as its length and at most 32 bytes of it in hex: no payload, no properties, no whole topic.
  - **Time limits:** `Default Timeout=5` in the connection string, below the 10 seconds the sample gives the stop. Microsoft.Data.Sqlite runs its async methods synchronously and waits 30 seconds for a lock by default; the README says both, and that the stop still waits for the call in progress.

- [ ] **Step 1: Write the failing tests.**
  - `RetainedStoreInteropTests.Retain_HostRestartsOnTheSameStore_ASubscriberIsSentTheMessage`: MQTTnet retains `state/1` at QoS 1 with a Content Type, the host is stopped after `StopRetainedAsync` returned 0, a new host loads the same in-memory store, and MQTTnet is sent the payload, the retain flag and the Content Type when it subscribes.
  - `SqliteRetainedMessageStoreTests`, on a file in a temporary folder, through a router: `SaveAsync_RecordsWithEveryField_LoadTheSame`; `SaveAsync_SameBatchTwice_IsRepeatable`; `SaveAsync_RemovalOfATopicItDoesNotHold_Succeeds`; `SaveAsync_TwoTopicsThatDifferInCase_AreTwoRows`.
  - Against a file the test writes itself: `Open_TableThatIsNotStrict_IsRefused`; `LoadAsync_PropertiesThatDoNotDecodeOrATimeOutOfRange_FailsAndNamesTheKeyBounded`, whose message holds neither the payload nor more than 32 bytes of the key; `LoadAsync_ValueLongerThanItsLimit_FailsBeforeItIsRead`.
  - `SaveAsync_SecondTopicRejectedByATrigger_RollsBackAndTheRouterSavesTheFirstAlone`: the finding the review reproduced, end to end.
  - `SaveAsync_WhileAnotherConnectionHoldsTheLock_FailsWithinItsTimeoutAndIsSavedAfterwards`.
- [ ] **Step 2:** Pin `Microsoft.Data.Sqlite` for each target at the newest patch of 10.0 and of 11.0 on nuget.org. Write the sample: `Program.cs` is the host of 5.2, with the load before `StartAsync` and the stop in a `finally`, so that a start that fails after the load still ends the saving. Add the project to the solution and reference it from the interop tests.
- [ ] **Step 3:** Run `dotnet test tests/MqttWire.Interop.Tests -c Release --filter "FullyQualifiedName~RetainedStore|FullyQualifiedName~SqliteRetainedMessageStore"`. Expected: PASS. Run the sample on `net11.0`, retain a message with MQTT.js or MQTTnet, restart it, subscribe: the message is there.
- [ ] **Step 4: The documents.**
  - `docs/router.md`: in "Retained messages", the bullet "The store is in memory" becomes a section on the store: the two methods to implement, the two to call with the stop in a `finally`, what a crash can undo (5.4), what happens to a record the storage refuses, the limits of a load and the limit of 0, `UnsavedRetainedChanges` for a health check, what a store checks when it reads, and that one store serves one server.
  - `docs/mqtt-support.md`: "at a glance", the limits (the allowance of a load, the rounds and the waits), and section 8, where a storage for retained messages leaves "not implemented".
  - `docs/api-reference.md`: the new types, the option, the three members of the router, `Encoded` and `TryDecode`.
  - `CHANGELOG.md`: `## 1.0.0` above `0.1.0-preview.7`, under `### MqttWire.Server`.
  - `docs/roadmap.md`, `README.md`, the map of `AGENTS.md` (`samples/RetainedStore`), and the XML documentation that still says "in memory" only: the summaries of `MqttTopicRouter`, of `MqttTopicRouterOptions` and of `Retain(in MqttPublish, out MqttRetainedMessage)`.
  - The spec: its status line, section 10 (decision 1), and a new section 13, "Settled while it was built", with the decisions of this plan that the owner accepted and the measured numbers. Sections 3, 6.2, 6.10, 6.11 and 6.13 of the design, and section 2, 5.2 and section 6, item 5, of the retained messages' design, each get the sentence that points here.
- [ ] **Step 5:** `dotnet build -c Release` and `dotnet test -c Release`: 0 warnings, green on both runtimes. Build `tests/MqttWire.TestHost` and `tests/MqttWire.MqttNetWorker` and run `npm ci` and `npm test` in `tests/interop-js`: green.
- [ ] **Step 6:** Commit: `Add a SQLite sample of the retained message store, and document the store.` Then stop: the push and the pull request `#79 - Add a store for the router's retained messages.` wait for the owner's word.

---

## Where the review's findings are answered

| Finding | In the spec | In this plan |
|---|---|---|
| 1. One rejected record blocks the others | 5.4, "A record the storage does not take"; 5.3 | Task 4: `Failures`, the held-back line, `TakeHeldBack`. Task 6: the tries and their waits. Task 10: the trigger test on SQLite. |
| 2. The loader copies before it rejects | 5.5, 5.1 | Task 5, step 4, in its order; the tests of a record past the bytes and of the largest limits. Task 10: lengths before values. |
| 3. Callbacks under the lock at the stop | 5.1, 5.2 | Task 7: the three parts, and their tests. |
| 4. Zero, and above capacity | 5.5, 5.3; section 7, items 12 and 13 | Task 5: the limit of 0, 259, 260 and 261 records, the two tests of a replacement. The constraint on the storage's bound. |
| 5. Work under the gate, and empty saves | 5.3 | Task 4: 256 looked at. Task 6: no call for nothing, the expired list cleared under the gate. |
| 6. The writer's start, and the check before the load | 5.3, 5.2, 5.6 | Task 6, step 4, and its two tests of `Full`. Task 5, step 6. |
| 7. The SQLite sample | 5.1, 5.2 | Task 10's interfaces and tests. |
| 8. The model and the workloads | sections 8 and 9 | Task 5 and Task 6 hold a save where a count is read. Task 8, step 1. Task 9, step 1. |
