# Metrics of the server — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `MqttWire.Server` reports its connections, refusals, traffic and queues through one meter, `MqttWire.Server`, at next to no cost when nobody listens (mo-esmp/mqttwire#39).

**Architecture:** `ServerMetrics`, one for each server, owns the meter (from the host's `IMeterFactory`) and its eight instruments. Ends and refusals are pushed where their log line is written. Messages and bytes are added to padded cells per core and read by observable counters. The open and away numbers are fields the registry keeps, and the sweep measures the queues. A connection gets no field.

**Tech Stack:** .NET 10 and 11, C# 14, `System.Diagnostics.Metrics` and `Microsoft.Extensions.Diagnostics` (both in the shared framework), xUnit + Shouldly, BenchmarkDotNet 0.15.8.

**Spec:** [docs/specs/2026-12-16-metrics-design.md](../specs/2026-12-16-metrics-design.md), approved on 2026-12-16. Section numbers below are the spec's unless said otherwise. It amends [the design](../specs/2026-11-19-mqttwire-design.md).

## Global Constraints

- `AGENTS.md` and `.editorconfig` apply to every line: no `var`, target-typed `new`, `s_` statics, braces always, AAA comments in tests, bounded waits (`.Within("what")`), and multi-line XML documentation on every type and member in `src`, `tests` and `bench`. Types are `internal sealed`. The code blocks below leave the documentation out; the code does not.
- New C# files are UTF-8 with a BOM and CRLF line ends. Do not normalize files git already tracks.
- **No new package**, in any project. **No public type or member.** Nothing in `src/MqttWire` changes.
- **"`MqttWireConnection` gets no field."** The bounds of `IdleCostTests` stay: 768 and 248 bytes.
- "Nothing is allocated on a path of a message. An end with a listener allocates nothing either."
- "A callback of an instrument takes no lock." "Nothing is recorded under the lock of a connection, nor under the relief's."
- "A client id, a topic, a user name, an address and a reason string are never a tag." Every tag value is a string literal.
- Instrument names, units and tags are copied from 5.2 and 5.3 exactly. They are a contract once released.
- Both runtimes: every test command runs on `net10.0` and `net11.0` unless it says `-f`.
- Every commit: `dotnet build -c Release` with 0 warnings and `dotnet test -c Release` green. One imperative sentence ending with a period, **no co-author trailer**. Stage only the task's files.
- Do not push, open a pull request, comment on the issue or tag without the owner's word.

## Decisions this plan makes

1. **Names:** `ServerMetrics`, `TrafficCells`, `TrafficKind`, `MetricTags` in `src/MqttWire.Server/Internal`, and a new part `MqttWireConnection.Metrics.cs`. The new `CloseCause` is `RunFaulted`.
2. **`MqttWireServer.Metrics` is `null` without a factory.** The internal constructor gets a last, optional parameter `IMeterFactory? meterFactory = null`, so existing tests compile and run unchanged, without metrics.
3. **The cells are one flat `long[]`,** 20 `long`s (160 bytes) for each cell: four counts and 128 bytes of padding. This is the layout of 7.2 without `unsafe` or `StructLayout`.
4. **Bytes are counted whenever a read returns more than 0,** in Closing too, where the bytes are thrown away (6.3: "what each read of the link returned"). The one exception is the late answer to a challenge.
5. **"Nothing measured" is -1** in the two queue fields, and the instruments' callbacks then return no measurement.
6. ~~**A moment in which `active` is one too high is accepted.**~~ Reversed by the review of the pull request (2026-12-18): when an away session ends, the registry's away list and its table now change together and the counts are written once (`ConnectionRegistry.EndAwayLocked`), so a lock-free read never sees it open; design 6.2 says its end changes only `away`.
7. **A clock that throws while a close is stamped leaves that end uncounted,** as it leaves it unlogged today.

## Review Focus

Five conditions the design implies but its test list does not name. Each has a test in the task named.

1. **A listener that comes when connections are open already.** `active` is right in its first collection, not only for connections opened later (Task 4).
2. **A listener that asks the server something while an end is recorded,** such as `ConnectionCount`. It gets its answer and nothing waits for ever (Task 5).
3. **A client that resumes a session an hour old and leaves after 5 seconds.** Its duration is 5 seconds: the link's, not the session's (Task 5).
4. **A listener that leaves and one that comes later.** The totals stand still in between and go on from where they were; they never go back (Task 6).
5. **A server stopped before it was started.** Its queue instruments report 0, and collecting does not throw (Task 7).

---

## File structure

| File | Change | Responsibility |
|---|---|---|
| `src/MqttWire.Server/Internal/ServerMetrics.cs` | create | The meter, the instruments, what they report. |
| `src/MqttWire.Server/Internal/MetricTags.cs` | create | Reason, cause and code to their tag strings. |
| `src/MqttWire.Server/Internal/TrafficCells.cs`, `TrafficKind.cs` | create | The counts per core. |
| `src/MqttWire.Server/MqttWireConnection.Metrics.cs` | create | Where an end goes: the histogram, the refusals or nowhere. |
| `src/MqttWire.Server/Internal/CloseCause.cs` | modify | `RunFaulted`. |
| `src/MqttWire.Server/Internal/ConnectionRegistry.cs` | modify | `OpenNow` and `AwayNow`, read without the lock. |
| `src/MqttWire.Server/MqttWireServer.cs` | modify | Takes the factory; the sweep measures; the stop ends the measuring. |
| `src/MqttWire.Server/MqttWireServiceCollectionExtensions.cs` | modify | `AddMetrics()`; hands the factory over. |
| `src/MqttWire.Server/MqttWireConnection.{Close,Answers,Run,Session,Read,Authentication,Packets,Send}.cs`, `MqttWireConnection.cs` | modify | The hooks of 7.1. |
| `tests/MqttWire.Tests/Server/TestMeterFactory.cs`, `MeterCapture.cs` | create | A factory and a listener for tests. |
| `tests/MqttWire.Tests/Server/ServerMetricsTests.cs`, `MetricTagsTests.cs`, `EndMetricsTests.cs`, `RefusalMetricsTests.cs`, `TrafficCellsTests.cs`, `TrafficMetricsTests.cs`, `QueueMetricsTests.cs` | create | One file for each concern. |
| `tests/MqttWire.Interop.Tests/MetricsTests.cs` | create | Over Kestrel. |
| `bench/MqttWire.Microbench/ReceivePublishBenchmarks.cs`, `FeedingLink.cs` | create | The server's read path, which has no benchmark. |
| `docs/metrics.md`, `docs/bench/2026-12-metrics.md` | create | Tasks 9 and 10. |

---

### Task 1: A benchmark of the server's read path

It comes before any change in `src`, so that its commit is the "before" of Task 9.

**Files:**
- Create: `bench/MqttWire.Microbench/FeedingLink.cs`, `bench/MqttWire.Microbench/ReceivePublishBenchmarks.cs`
- Modify: `bench/MqttWire.Microbench/ServerConnections.cs`

**Interfaces:**
- Produces:
  - `internal sealed class FeedingLink(byte[] connect) : IMqttLink, IValueTaskSource` with `void Feed(ReadOnlyMemory<byte> bytes)`: completes the pending `WaitForDataAsync` inline, so the server has handled all the bytes when it returns. It allocates nothing. Writes complete at once and are dropped.
  - `ServerConnections.Connect(string clientId, out FeedingLink link)`.
  - `ServerConnections.PublishesReceived`, a `long` that its handler's `OnPublish` counts.

- [ ] **Step 1:** Write `FeedingLink`. `WaitForDataAsync` gives a `ValueTask` over a `ManualResetValueTaskSourceCore<bool>` with inline continuations once the CONNECT has been read; `ReadAsync` hands out as much of what was fed as fits, and while some is left the next wait completes at once (the server reads into 4,096 bytes, less than the batch of Step 2). Share the CONNECT bytes with `DiscardingLink` through one private helper of `ServerConnections`.
- [ ] **Step 2:** Write `ReceivePublishBenchmarks` with `[MemoryDiagnoser]`: `Receive_PublishQoS0`, one thread, feeds a prebuilt buffer of 64 PUBLISH packets (topic `devices/benchmark/state`, payload 64 bytes), `OperationsPerInvoke = 64`; `Receive_OnePublishPerRead`, the same 64 in 64 feeds; `ContendedReceive_PublishQoS0`, four threads with 16 connections each, shaped like `TotalLimitBenchmarks.ContendedFanOut_TrySend`. `Setup` throws when `PublishesReceived` did not rise by the number fed, as that class's `Check` does.
- [ ] **Step 3:** Run `dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --filter "*ReceivePublishBenchmarks*" --job Dry`. Expected: three benchmarks finish, none throws.
- [ ] **Step 4:** Build and test. Commit: `Add a benchmark of the server's read path.`

### Task 2: The time a connection was accepted is never overwritten

**Files:**
- Modify: `src/MqttWire.Server/MqttWireConnection.Close.cs` (`CancelAuthentication`)
- Test: `tests/MqttWire.Tests/Server/ServerConnectTests.cs`

**Interfaces:**
- Produces: from the admission on, `_stateEnteredAt` is the moment the CONNECT passed MqttWire's checks, and nothing writes it again.
  `internal TimeSpan ConnectedFor` on `MqttWireConnection`: `_server.Time.GetElapsedTime(_stateEnteredAt, _closingAt)`, both read with `Volatile.Read`; meaningful once the connection that was Active is Closing.

- [ ] **Step 1: Write the failing test** `CancelAuthentication_HostAnswersAtTheDeadline_KeepsTheTimeOfTheConnect`. The host's answer is a `TaskCompletionSource<MqttConnectResult>`. `harness.Timers.ReadingTimestamp` is called by every reading of the clock: in the sweep at 10 s the first is the sweep's own and the second is the cancellation's, after it has read the source. There, clear the hook, complete the host's answer from `Task.Run`, and wait at most 1 s with `SpinWait.SpinUntil` for the connection to be Active (with the fix it cannot become so yet, which is expected). After the sweep, wait for Active, advance 1 s, and close.

```csharp
connection.ConnectedFor.ShouldBe(TimeSpan.FromSeconds(11));
```

- [ ] **Step 2:** Add `ConnectedFor` and run `dotnet test tests/MqttWire.Tests -c Release --filter "FullyQualifiedName~CancelAuthentication_HostAnswers"`. Expected: FAIL, 1 second and not 11.
- [ ] **Step 3: Change `CancelAuthentication`.** This is the algorithm of 6.1; the handing over to the thread pool that follows stays as it is, outside the lock:

```csharp
CancellationTokenSource? source;
lock (_sendLock)
{
    source = Volatile.Read(ref _authentication);
    if (source is null || ReferenceEquals(source, s_hostCallCancelled))
    {
        return;
    }

    long entered = _stateEnteredAt;
    Volatile.Write(ref _stateEnteredAt, _server.Time.GetTimestamp());
    if (!ReferenceEquals(Interlocked.CompareExchange(ref _authentication, s_hostCallCancelled, source), source))
    {
        // The host answered first. The admission step takes this lock, so it has not passed yet.
        Volatile.Write(ref _stateEnteredAt, entered);
        return;
    }
}
```

  Bring the method's documentation in step: why the lock, and that the stamp is put back.
- [ ] **Step 4:** Run the test, then all of `MqttWire.Tests`. Expected: PASS, the authentication, blocked-host and stop tests among them.
- [ ] **Step 5:** Commit: `Keep the time of a CONNECT when the host answers at the deadline.`

### Task 3: A bug that ends a run has a cause of its own

**Files:**
- Modify: `src/MqttWire.Server/Internal/CloseCause.cs`, `MqttWireConnection.Run.cs` (`RunCoreAsync`), `MqttWireConnection.Close.cs` (`TryNarrow`, `EncodeClosingPacket`, `WriteRemoteEndLine`, `WriteClientIdEndLine`), `MqttWireConnection.Session.cs` (`KeepsSession`)
- Test: `tests/MqttWire.Tests/Server/CloseCauseTests.cs`, `LoggingTests.cs`, `SessionTests.cs`

**Interfaces:**
- Produces: `CloseCause.RunFaulted`, the last member. `RunCoreAsync` closes with it when `!IsLinkFailure(exception)`, and with `ConnectionLost` otherwise. Everything the peer, the host and the log see is as before.

- [ ] **Step 1: Write the failing tests.**
  - `CloseCauseTests.TryNarrow_EveryCause_GivesThePublicReasonOrNone`: an arm that expects `MqttCloseReason.ConnectionLost` for `RunFaulted`.
  - `CloseCauseTests.KeepsSession_RunFaulted_KeepsItAsALostConnectionDoes`: `KeepsSession(CloseCause.RunFaulted).ShouldBeTrue()`.
  - `LoggingTests.End_RunEndsWithAnExceptionThatIsNotALinkFailure_IsAnErrorWithTheException` and `End_RunFaultsBeforeAnyConnect_NamesTheRemoteEndPoint`: add `connection.TakeWritten().ShouldBeEmpty()` after the CONNACK of the first, and in the second that the lines are exactly 18, then 21. These pass before and after, and pin the behaviour.
  - `SessionTests.RunFaults_WithASession_KeepsIt`: a connection with a session whose `Link.FailReads(new InvalidOperationException("A bug."))` ends it leaves `Registry.AwayCount` at 1, and no `OnClosed`.
- [ ] **Step 2:** Run `dotnet test tests/MqttWire.Tests -c Release --filter "FullyQualifiedName~CloseCauseTests"`. Expected: the build fails, `RunFaulted` does not exist.
- [ ] **Step 3:** Add the member and treat it as `ConnectionLost` in the five places above. The end's line comes from the winner (event 18), and the line with the exception (21) from `RunCoreAsync` as today, which still passes `CloseCause.ConnectionLost` to `LogEnd`. Look for other comparisons with `grep -n "CloseCause.ConnectionLost" src/MqttWire.Server/*.cs`: the rest are callers of `BeginClose` and stay.
- [ ] **Step 4:** Run all of `MqttWire.Tests`. Expected: PASS.
- [ ] **Step 5:** Commit: `Give a run that a bug ended a close cause of its own.`

### Task 4: The meter, open connections and away sessions

**Files:**
- Create: `src/MqttWire.Server/Internal/ServerMetrics.cs`, `tests/MqttWire.Tests/Server/TestMeterFactory.cs`, `MeterCapture.cs`, `ServerMetricsTests.cs`
- Modify: `ConnectionRegistry.cs`, `MqttWireServer.cs` (constructors), `MqttWireServiceCollectionExtensions.cs`, `tests/MqttWire.Tests/Server/ServerHarness.cs`, `HostingTests.cs`

**Interfaces:**
- Produces:
  - `internal sealed class ServerMetrics(IMeterFactory factory, ConnectionRegistry registry)` with `public const string MeterName = "MqttWire.Server"`. It creates the meter through `factory.Create(new MeterOptions(MeterName) { Version = … })`; the version is the assembly's informational version up to its `+`. It does not dispose the meter: the factory does.
  - `MqttWireServer.Metrics`: `internal ServerMetrics? Metrics { get; }`.
  - Both internal constructors of `MqttWireServer` take `IMeterFactory? meterFactory = null` last.
  - `ConnectionRegistry.OpenNow` and `AwayNow`: `int`, read without the lock. One private method, called under `Gate` after every change of `_table` or `_away` (`SetCurrent`, `RemoveFromTable`, `RemoveFromTableLocked`, `AddAwayLocked`, `RemoveAwayLocked`), writes `_table.Count` less the away count, and the away count, with `Volatile.Write`.
  - Tests: `TestMeterFactory : IMeterFactory` (meters with itself as scope; one meter for a name; `Dispose` disposes them). `MeterCapture : IDisposable`, a started `MeterListener` for the instruments whose `Meter.Scope` is the factory given, with `List<Measured> Pushed()` (what `Add` and `Record` gave, oldest first), `List<Measured> Collect()` (what one `RecordObservableInstruments` gave), and `Action<Instrument>? Measuring`, called first in every callback. `readonly record struct Measured(string Instrument, double Value, IReadOnlyDictionary<string, object?> Tags)`.
  - `ServerHarness.Create(…, IMeterFactory? meters = null)`.

- [ ] **Step 1: Write the failing tests** in `ServerMetricsTests`:
  - `Collect_ConnectionsOpenBeforeTheListener_AreCounted` (Review Focus 1): two clients connect, then the capture starts; `mqttwire.server.connection.active` is 2 and `mqttwire.server.session.away` is 0, with no tags.
  - `Collect_AfterATakeover_IsUnchanged`: 1 before and after the second `c1`.
  - `Collect_SessionAcrossAReconnect_MovesBetweenActiveAndAway`: (active, away) is (1, 0), then (0, 1) when the link drops, (1, 0) when the client resumes, (0, 1) and at last (0, 0) when the session has expired.
  - `Collect_WhileOnAdmitIsHeld_Completes`: the host's `OnAdmit` waits on an event on another thread, and `Collect()` from the test's thread returns within the bound.
  - `Collect_TwoServers_KeepTheirNumbersApartByScope`: two harnesses with a factory each; one capture for each reports 1 and 2.
  - `Meter_Created_HasTheNameAndTheVersionOfThePackage`: the name, and a version that is not empty and has no `+`.
- [ ] **Step 2: Write the failing tests** in `HostingTests`:
  - `AddMqttWireServer_HostWithoutAMeterFactory_RegistersOne`: on a bare `ServiceCollection` with `AddLogging()`, the server resolves and `Metrics` is not null.
  - `AddMqttWireServer_HostWithAMeterFactory_UsesIt`: with a `TestMeterFactory` registered first, the meter's scope is that instance.
  - `Dispose_OfTheContainer_LeavesNoInstrument`: after the provider is disposed, a `MeterListener` started then is given no instrument with that factory as its scope.
- [ ] **Step 3:** Run `dotnet test tests/MqttWire.Tests -c Release --filter "FullyQualifiedName~ServerMetricsTests|FullyQualifiedName~HostingTests"`. Expected: the build fails.
- [ ] **Step 4:** Implement. The two instruments are `CreateObservableUpDownCounter<int>` with the units `{connection}` and `{session}` and the last column of 5.2 as their description. `AddMqttWireServer` calls `services.AddMetrics()` and passes `provider.GetRequiredService<IMeterFactory>()`.
- [ ] **Step 5:** Run the filter, then everything. Expected: PASS, `IdleCostTests` and `PublicTypesTests` included.
- [ ] **Step 6:** Commit: `Add the server's meter, with its open connections and away sessions.`

### Task 5: Ends and refusals

**Files:**
- Create: `src/MqttWire.Server/Internal/MetricTags.cs`, `src/MqttWire.Server/MqttWireConnection.Metrics.cs`, `tests/MqttWire.Tests/Server/MetricTagsTests.cs`, `EndMetricsTests.cs`, `RefusalMetricsTests.cs`
- Modify: `ServerMetrics.cs`, `MqttWireConnection.Close.cs` (`FinishClose`, `AbortStalledWrite`, `EndUnanswered`, `AbortFromAccepted`), `MqttWireConnection.Answers.cs` (`RefuseUnencodableConnAck`)

**Interfaces:**
- Consumes: `ConnectedFor` (Task 2), `CloseCause.RunFaulted` (Task 3), `ServerMetrics`, `MeterCapture` (Task 4).
- Produces:
  - `MetricTags`, static: `string GetCloseReason(MqttCloseReason reason)`; `string GetRefusalReason(CloseCause cause)`; `string? GetReasonCode(MqttReasonCode code)`, which is `null` below `0x80` and `_OTHER` for a code MQTT does not define. All three are `switch` expressions over literals.
  - `ServerMetrics.RecordEnd(CloseCause cause, TimeSpan lasted)` and `RecordRefusal(CloseCause cause, MqttReasonCode code)`. They may throw what a listener throws.
  - `private void RecordEnd(ConnectionState left, CloseCause cause, MqttReasonCode code)` on the connection, which never throws.

- [ ] **Step 1: Write the failing tests** in `MetricTagsTests`:
  - `GetCloseReason_EveryReason_IsItsNameInSnakeCase`: over `Enum.GetValues<MqttCloseReason>()`.
  - `GetReasonCode_EveryByte_IsFromTheList`: for 0 to 255: `null` below `0x80`; the enum's name in snake case where it is defined (`QoS` becomes `qos`: `qos_not_supported`); `_OTHER` otherwise.
  - `GetRefusalReason_EveryCauseBeforeAdmission_IsTheTablesValue`: the eleven values of 5.3, with both `SendPathFaulted` and `RunFaulted` as `server_fault`.
- [ ] **Step 2: Write the failing tests** in `EndMetricsTests`. Each looks at `mqttwire.server.connection.duration`, one tag, `mqttwire.close.reason`:
  - `End_EachReason_IsRecordedOnceWithItsTag`: a theory with the scenarios of `LoggingTests.End_EachReason_IsLoggedOnceWithItsEventId` that end an admitted connection, moved into a helper both classes use. With `session_expired` it covers the sixteen values of 5.3.
  - `End_EvictedForTheServersTotal_IsOutgoingLimitPassed`, and `End_SendPathFaults_IsConnectionLost`.
  - `End_AfterATime_RecordsHowLongItLasted`: the host takes 3 s, the client leaves 5 s after its CONNACK: 8 seconds.
  - `End_HostAnswersAtTheDeadline_RecordsTheWholeTime`: the arrangement of Task 2's test, 11 seconds; and with the cancellation first, one refusal and no duration.
  - `End_OfAResumedLink_LastsFromItsOwnConnect` (Review Focus 3): away for an hour, resumed, left after 5 s: 5 seconds, not 3,605.
  - `End_LinkDropsAndTheSessionIsKept_IsRecordedWithoutOnClosed`, and `End_ResumedOverAnOpenLink_IsTakenOverForTheOldLink`.
  - `End_SessionExpiresWhileItsClientWaitsToResume_RecordsBothLinks`: the last row of 6.2; the arrangement is in `SessionTests`.
  - `End_ClosedBeforeItsConnAckIsWritten_IsRecorded`: the client id is taken over between the admission and the CONNACK, as in `AdmissionTests`: one `taken_over`, no refusal, and `active` is 1 after it.
  - `End_IsThereWhenOnClosedIsCalled`: the handler's `Closed` reads the capture and finds one value.
  - `End_ListenerAsksTheServer_GetsItsAnswer` (Review Focus 2): `Measuring` reads `server.ConnectionCount` and calls `TryGetConnection`; the run ends within the bound.
  - `End_ListenerThrows_ClosesAllTheSame`: the same packets, log lines and `OnClosed` as without one, and one call of the listener.
  - `End_WhileTheListenerIsHeld_WhatWaitedIsBackInThePools`: a connection with a held write and 10 messages behind it passes the write deadline; inside `Measuring`, `GetCounts().WaitingDeliveries` is 0 and the queue pool of a `CountingObjectPool` has its queue back.
- [ ] **Step 3: Write the failing tests** in `RefusalMetricsTests`, on `mqttwire.server.connection.refusals`:
  - `Refusal_EachReason_IsCountedOnceWithItsTags`: a theory with one scenario for each row of the table in 5.3, both tags checked, and that a missing code is a missing tag. `server_stopping` has its three variants and `server_fault` its two.
  - `Refusal_CodeMqttDoesNotDefine_IsOther`: the host refuses with `(MqttReasonCode)0xF0`.
  - `Refusal_ClientLeavesFirst_IsNotCounted`: a theory: the link ends before the CONNECT, while the host decides, and by a DISCONNECT in place of an answer to a challenge. No refusal and no duration.
  - `Refusal_HostNeverAnswers_IsCountedAtTheDeadline`, and `Refusal_HostBlocksItsThread_IsCountedACloseDeadlineLater` with the host of `BlockedHostTests`: nothing at 10 s, one at the first sweep 2 s later.
  - `Refusal_ClosedInsideOnAdmit_IsClosedByHost`: also that there is no duration, though `OnClosed` is called.
  - `Refusal_ListenerThrows_RefusesAllTheSame`: the CONNACK is the one without a listener.
  - `Tags_WhateverTheClientAndTheHostSay_AreFromTheLists`: client id, topic, user name, authentication data and the host's reason string all carry the text `MARKER`, over a refusal, an end and a message; every key and value captured is in the lists of 5.3, which the test holds as literals.
- [ ] **Step 4:** Run `dotnet test tests/MqttWire.Tests -c Release --filter "FullyQualifiedName~MetricsTests|FullyQualifiedName~MetricTagsTests"`. Expected: the build fails.
- [ ] **Step 5: Implement.**
  - The histogram is a `Histogram<double>` in `s` with `InstrumentAdvice<double>` and the buckets 0.1, 1, 10, 30, 60, 300, 1800, 3600, 21600, 43200, 86400. The refusals are a `Counter<long>` in `{connection}`. Tags go through the overloads that take one or two `KeyValuePair<string, object?>`, never an array. `ServerMetrics.RecordEnd` narrows the cause with `MqttWireConnection.TryNarrow`.
  - The connection's `RecordEnd`: nothing without metrics; from `Active`, the histogram with `ConnectedFor`; from an earlier state, nothing for `ConnectionLost` and `ClientDisconnected`, and the refusals for every other cause. An exception is swallowed as in `LogEnd`, with the same pragma and reason.
  - Call it after `LogEnd` and `ReleaseDetached`, and before the abort or the closing packet: in `FinishClose` with `pending.Left`; in `AbortStalledWrite` with `Active`; in `RefuseUnencodableConnAck` with `Active`, only when it won; in `EndUnanswered` with `Authenticating`; in `AbortFromAccepted` with `Accepted`. The code is the one given to `LogEnd`.
- [ ] **Step 6:** Run the filter, then everything. Expected: PASS.
- [ ] **Step 7:** Commit: `Record how connections end and why they are refused.`

### Task 6: Messages and bytes

**Files:**
- Create: `src/MqttWire.Server/Internal/TrafficKind.cs`, `TrafficCells.cs`, `tests/MqttWire.Tests/Server/TrafficCellsTests.cs`, `TrafficMetricsTests.cs`
- Modify: `ServerMetrics.cs`, `MqttWireConnection.Read.cs` (`ReadConnectAsync`, `HandleAvailableAsync`, `FeedSkip`), `MqttWireConnection.Authentication.cs` (`ReadForAnswerAsync`), `MqttWireConnection.Packets.cs` (`HandlePublish`), `MqttWireConnection.Send.cs` (`StartSending`, `WriteTakenDelivery`, `TryTakeNextPiece`)

**Interfaces:**
- Produces:
  - `internal enum TrafficKind { ReceivedMessages = 0, ReceivedBytes = 1, SentMessages = 2, SentBytes = 3 }`.
  - `internal sealed class TrafficCells(int cells)`, `cells` a power of two from 1 to 64; `static TrafficCells Create()` rounds `Environment.ProcessorCount` up to one and caps it at 64; `void Add(TrafficKind kind, int amount)`; `long Sum(TrafficKind kind)`.
  - `ServerMetrics.CountReceivedMessage()`, `CountReceivedBytes(int)`, `CountSentMessage()`, `CountSentBytes(int)`: each adds only when its instrument is `Enabled`.

- [ ] **Step 1: Write the failing tests** in `TrafficCellsTests`:
  - `Sum_AfterAddsOfEveryKind_KeepsThemApart`.
  - `Add_FromManyThreadsWhileAnotherSums_NeverGoesBackAndEndsExact`: a theory with 1, 4 and 64 cells; 8 threads add 100,000 times 1 and 87 while another sums all the time. Each sum is at least the one before it; at the end 800,000 and 69,600,000.
  - `Create_ForThisMachine_IsAPowerOfTwoUpTo64`, and `Constructor_NotAPowerOfTwoOrOver64_Throws` (3, 0, 128).
- [ ] **Step 2: Write the failing tests** in `TrafficMetricsTests`. Values come from `Collect()`, by `network.io.direction`:
  - `Bytes_OfAWholeConnection_AreThoseOfTheLink`: CONNECT, a QoS 1 PUBLISH in and out, PINGREQ and DISCONNECT: `receive` is the sum of what was delivered, `transmit` the length of everything taken with `TakeWritten()`.
  - `Bytes_OfARefusedConnect_AreCounted`.
  - `Bytes_OfALateAnswerToAChallenge_AreNotCounted`: the arrangement of `EnhancedAuthenticationTests.Exchange_ClientDoesNotAnswerAChallengeInTime_AnswersConnAck0x82`, which then delivers the answer in place of `EndFromPeer()`: `receive` is the length of the CONNECT alone.
  - `Messages_Received_CountEveryOneDecodedOrSkipped`: a theory over QoS 0, 1 and 2 with the number expected for: one message, a repetition of a QoS 2 identifier (2), one the host refuses (1), one skipped for its size (1), one whose header alone ends the connection (0), and a CONNECT and a PUBLISH in one read (1).
  - `Messages_Sent_CountOnceWhateverTheirPieces`: 200,000 bytes is 1, while the bytes are the link's.
  - `Messages_Sent_WaitingOnes_CountWhenTheirTurnComes`: behind a held write 3 wait: 1, then 4 once released.
  - `Messages_Sent_ExpiredOrDroppedWhileWaiting_AreNot`.
  - `Messages_Sent_AgainToAResumedSession_CountAgain`: 2.
  - `Traffic_ListenerLeavesAndAnotherComes_GoesOnFromWhereItWas` (Review Focus 4): 2 messages, the capture is disposed, 5 messages, a new capture: 2; one more message: 3.
- [ ] **Step 3:** Run `dotnet test tests/MqttWire.Tests -c Release --filter "FullyQualifiedName~Traffic"`. Expected: the build fails.
- [ ] **Step 4: Implement.**
  - `TrafficCells` holds one `long[]` of `(cells + 1) * 20`; a count is at `((1 + (Thread.GetCurrentProcessorId() & (cells - 1))) * 20) + (int)kind`, added with `Interlocked.Add` and summed with `Volatile.Read`.
  - The instruments are `CreateObservableCounter<long>` in `{message}` and `By`, each with a callback that returns two measurements, tagged `receive` and `transmit` with prebuilt tags.
  - The hooks, all as `_server.Metrics?.Count…`: bytes received after each read that gave more than 0 (in `ReadForAnswerAsync` only on the way that returns them); a received message after the decoding in `HandlePublish` succeeded, and in `FeedSkip` when the skip is complete; bytes sent at the top of `StartSending`'s loop, before `StartWrite`; a sent message after `EncodeDelivery` in `WriteTakenDelivery` and in the `Deliver` and `Resend` steps.
- [ ] **Step 5:** Run the filter, then everything. Expected: PASS.
- [ ] **Step 6:** Commit: `Count the messages and bytes of the server, per core.`

### Task 7: The queues

**Files:**
- Create: `tests/MqttWire.Tests/Server/QueueMetricsTests.cs`
- Modify: `ServerMetrics.cs`, `MqttWireServer.cs` (`Sweep`, `StopAsync`, `CompleteStopAsync`), `MqttWireConnection.cs`

**Interfaces:**
- Produces:
  - `MqttWireConnection.WaitingMessagesNow`: `internal int`, the count of the waiting queue, 0 without one, read without the lock; a hint, as `QueuedBytesNow` is.
  - `ServerMetrics.MeasuresQueues`: whether either queue instrument is `Enabled`.
  - `ServerMetrics.BeginSweep()`: a `long`, 1 for the first call and one more for each later one (`Interlocked.Increment`).
  - `ServerMetrics.PublishQueues(long sweep, long messages, long bytes)` and `ForgetQueues(long sweep)`: they change what is reported only when `sweep` is higher than that of the last change and the server has not stopped. Both run under a small lock of their own, which no callback takes.
  - `ServerMetrics.StopQueues()`: 0 and 0 from now on, whatever comes after.

- [ ] **Step 1: Write the failing tests** in `QueueMetricsTests`:
  - `Queues_BeforeTheFirstSweep_ReportNothing`: `Collect()` holds neither instrument.
  - `Queues_BehindHeldWrites_AreTheSumsOverTheConnections`: two connections with a held write and 3 and 5 messages sent: length 2 + 4 = 6 after a sweep; size is the sum of their `QueuedBytesNow`, and over 0. Released and swept again: 0 and 0.
  - `Queues_BehindAFullWindow_Count`: a client with Receive Maximum 1 and three QoS 1 messages: 2.
  - `Queues_OfAnAwaySession_AreNotCounted`.
  - `Queues_ClosedConnection_LeavesThem`.
  - `Queues_AfterATimeWithoutAListener_ReportNothingUntilTheNextSweep`.
  - `PublishQueues_FromAnOlderSweep_ChangesNothing`: on `ServerMetrics` itself: sweeps 1 and 2 begin, 2 publishes (0, 0), 1 publishes (9, 900): 0 and 0. The same with 2 forgetting: nothing is reported.
  - `PublishQueues_OverTwoGibibytes_IsExact`: 3,000,000,000 bytes.
  - `Queues_AfterTheStop_AreZeroWhateverASweepPublishes`.
  - `Queues_StoppedBeforeTheStart_AreZero` (Review Focus 5).
- [ ] **Step 2:** Run `dotnet test tests/MqttWire.Tests -c Release --filter "FullyQualifiedName~QueueMetricsTests"`. Expected: the build fails.
- [ ] **Step 3: Implement.**
  - Both instruments are `CreateObservableUpDownCounter<long>`, in `{message}` and `By`, whose callbacks return one measurement, or an empty array while the field is -1.
  - `Sweep`: take the number at its start, before the clock is read; ask `MeasuresQueues` once; after each `CheckDeadlines`, when measuring and the connection is still `Active`, add `WaitingMessagesNow` and `Math.Max(0, QueuedBytesNow)` to two `long`s; at the end publish, or forget when nobody listened.
  - `StopQueues` is called in `CompleteStopAsync` after the timer is disposed and before `stopped` completes, and on the path of a `StopAsync` before `Start`.
- [ ] **Step 4:** Run the filter, then everything. Expected: PASS, `SweepTimingTests` included: the sweep reads the clock as often as before.
- [ ] **Step 5:** Commit: `Report what waits in the server's outgoing queues.`

### Task 8: Allocation, idle cost, stress and Kestrel

**Files:**
- Modify: `tests/MqttWire.Tests/Server/ServerAllocationTests.cs`, `IdleCostTests.cs`, `ServerStressTests.cs`
- Create: `tests/MqttWire.Interop.Tests/MetricsTests.cs`

**Interfaces:**
- Consumes: everything above. For the allocation tests, a `MeterListener` whose callbacks do nothing, since `MeterCapture` allocates.

- [ ] **Step 1: Allocation.** A theory with and without a listener, both with a meter factory, for: `Receive_PublishQoS0ToTheHost`, `TrySend_QoS0OnAnOpenSocket`, `TrySend_LargePayloadInPieces`, `TrySend_BehindAHeldWrite` and `Sweep_ThousandIdleConnections`. New: `RecordEnd_WithAListener_AllocatesNothing` and `RecordRefusal_WithAListener_AllocatesNothing` on `ServerMetrics`, 1,000 times, the second with a defined code, without one, and with `0xF0`; and `Collect_OneConnectionOrAThousand_AllocatesTheSame`.
- [ ] **Step 2: Idle cost.** Run `Connect_TwoThousandIdleConnections_KeepAtMost768BytesEach` with a meter factory and a listener as well. Bounds unchanged.
- [ ] **Step 3: Stress.** `Metrics_AfterManyConnectsTakeoversRefusalsAndCloses_AddUp`, with a `MeterCapture` from the start: 8 threads, each connecting 500 times under one of 50 client ids and then leaving, dropping its link or staying to be taken over, while the host refuses every fifth. When every run has ended: `active` is 0; the count of durations is the number of connections the handler admitted; refusals are the number the host refused.
- [ ] **Step 4: Kestrel.** `MetricsTests.Host_OfAddMqttWireServer_ReportsAConnectionItsMessagesAndItsEnd`: a `ServerHost`, a `MeterListener` for the scope `host.Services.GetRequiredService<IMeterFactory>()`, and an MQTTnet client that connects, publishes at QoS 1 and disconnects. `active` is 1, then 0 (bounded polling); `messages` with `receive` is 1; `network.io` is over 0 both ways; one duration with `client_disconnected`. And `Request_ThatIsNoMqttWebSocket_CountsNowhere`: a plain GET that gets 400 changes no instrument.
- [ ] **Step 5:** Run `dotnet test -c Release`. Expected: PASS on both runtimes. A failure here is a fault of Tasks 4 to 7: fix it there, with its test.
- [ ] **Step 6:** Commit: `Prove what the server's metrics cost and that they add up.`

### Task 9: The measurement

**Files:**
- Modify: `bench/MqttWire.Microbench/ServerConnections.cs`, `TotalLimitBenchmarks.cs`, `HeldWriteBenchmarks.cs`, `ReceivePublishBenchmarks.cs`, `bench/MqttWire.Bench/Program.cs`, `ServerRole.cs`, `RunRole.cs`
- Create: `docs/bench/2026-12-metrics.md`

**Interfaces:**
- Produces: `ServerConnections(Action<MqttWireServerOptions>? configure, bool listens = false)`, which always gives the server a meter factory, and with `listens` starts a `MeterListener` that enables every instrument of that factory. The three benchmark classes get `[Params(false, true)] public bool Listener`. `MqttWire.Bench` gets `--metrics`, handed from `run` to `server`, which does the same there.

- [ ] **Step 1:** Make those changes. Run the three classes with `--job Dry`. Expected: none throws. Commit: `Measure the server with and without a metrics listener.`
- [ ] **Step 2: Before and after.** "Before" is the commit of Task 1, "after" the one of Step 1. Use two checkouts outside this repository: BenchmarkDotNet fails in one that has nested worktrees. Same machine, same session, alternating before, after, before, after:

```
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*TotalLimitBenchmarks*FanOut*" "*HeldWriteBenchmarks.Pooled_TrySend" "*ReceivePublishBenchmarks*"
```

  Then each class again alone, with its own `--filter`, before a difference of a few nanoseconds is believed.
- [ ] **Step 3: The idle benchmark,** before, after, and after with `--metrics`: `dotnet run -c Release -f net10.0 --project bench/MqttWire.Bench -- run --large 12000`, and on `net11.0`. Take the bytes of a connection, and `/sweep`.
- [ ] **Step 4: `Counter<long>` in the server's path.** In the "after" checkout only, never committed: replace the bodies of the four `Count…` methods with `Counter<long>.Add`, and run the contended benchmarks with the listener.
- [ ] **Step 5: Two hosts, by hand,** in a throwaway program outside the repository with OpenTelemetry 1.20.1: two hosts built with `AddMqttWireServer`, a provider each, without and with the view of 5.1. Expected: with it each exports only its own numbers.
- [ ] **Step 6: Judge** against 9.2:

| What | To pass |
|---|---|
| No listener, per message | at most 1 ns more than before |
| A listener, per message | at most 10 ns more, and no more on four threads than on one |
| One sweep of 12,000 | no listener: no change; listener: at most a tenth more |
| An idle connection | no change |

  **A figure that does not pass stops the work:** report the number to the owner, and change neither the limit nor the design.
- [ ] **Step 7:** Write the report as `AGENTS.md` asks: commits, machine, method, run counts, every number it relies on, and what it does not show. Commit: `Report what the server's metrics cost.`

### Task 10: The documents

**Files:**
- Create: `docs/metrics.md`
- Modify: `README.md`, `docs/server.md`, `docs/mqtt-support.md`, `docs/roadmap.md`, `CHANGELOG.md`, `AGENTS.md`, `docs/specs/2026-11-19-mqttwire-design.md`, `docs/specs/2026-12-16-metrics-design.md`

- [ ] **Step 1: `docs/metrics.md`,** in this order: how to turn it on (the `AddMeter` line); the eight instruments (5.2) and their tags with every value (5.3); how to read them together (refusals at `MaxConnections` with `active` and `away`; a growing queue with `outgoing_limit_passed`); sessions (the table of 6.2); two hosts in one process, with the view of 5.1 and what it does not solve; what a listener must not do (7.3: it must be fast and must not block; one that throws when an instrument is published stops the host from starting); the limits: queues up to 2 s late, totals that count only while somebody listens, bytes without framing and TLS; the cost, from the report.
- [ ] **Step 2: The others.**
  - `README.md`: the line "No metrics. …" leaves "Limits", and the new page joins the list of documents. `docs/server.md`: a short section "Metrics" that links to it.
  - `docs/mqtt-support.md`: "Metrics" leaves the list; the limit on how fast clients connect stays.
  - `docs/roadmap.md`: Metrics (#39) leaves "Later" for a new row `0.1.0-preview.7`.
  - `CHANGELOG.md`: a new heading `## 0.1.0-preview.7` above preview.6, whose tag has been pushed. Under `MqttWire.Server`: the meter, the instruments and tags as a contract, that `AddMqttWireServer` registers the meter factory, and a link to the page.
  - `AGENTS.md`: `docs/metrics.md` in the map and in the list of documents kept in step.
  - The main design: the header names the amendment with sections 3, 6.6, 6.12, 6.13 and 6.14, and those sections say what changed, `CancelAuthentication`'s lock among it.
  - The metrics design: its status says that it is built; where the code had to differ, the section says how.
- [ ] **Step 3:** Check that every relative link resolves, and that every name in `docs/metrics.md` occurs in `ServerMetrics.cs` or `MetricTags.cs`.
- [ ] **Step 4:** Run the MQTT.js interop, as `AGENTS.md` says, for both frameworks, and pack both projects. Expected: green.
- [ ] **Step 5:** Commit: `Document the server's metrics.`

## Afterwards

Nothing is pushed. The owner decides on the pull request (`#39 - <the issue's title>.`, with `Closes #39`), the release and its tag. CI on Linux has to be green before a merge. GrainWire adopts the release with a pull request of its own.

Not part of this work: the old link of a session that moves to a new link seems to write no log line for its end, against design 6.12. It was found by reading and is not confirmed.
