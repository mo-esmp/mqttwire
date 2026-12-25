# Agent Guidelines

MqttWire is a lean MQTT 5 connection server and client for .NET 10 and .NET 11 (C# 14), over
WebSockets. It is a connection server, not a broker: the host decides who connects, what a subscription means and
where a message goes. [The design](docs/specs/2026-11-19-mqttwire-design.md) is the authority.

## Map

| Path | What it holds |
|---|---|
| `src/MqttWire` | Package `MqttWire`: the client, the reconnecting client, the client's internals (`Client/`: the send queue, the waiting answers, the limits), the internal codec (`Codec/`) and the link (`Link/`). No dependencies; runs in Blazor WebAssembly. |
| `src/MqttWire.Server` | Package `MqttWire.Server`: the connection server for ASP.NET Core, and `MqttTopicRouter`, the optional table a host routes with. Uses `MqttWire`'s internals and depends on exactly its own version of it. Its internals are in `Internal/`. |
| `tests/MqttWire.Tests` | Unit tests over the in-memory link. No network. |
| `tests/MqttWire.Interop.Tests` | Loopback tests against MQTTnet, and of the server's WebSocket endpoint. |
| `tests/interop-js`, `tests/MqttWire.TestHost`, `tests/MqttWire.MqttNetWorker` | The MQTT.js interop, the host it runs against, and the MQTTnet client it runs beside MQTT.js in its mixed tests. |
| `bench/MqttWire.Microbench` | BenchmarkDotNet: the codec, the client, the server's delivery encoding, the router, and comparisons with MQTTnet. |
| `bench/MqttWire.Bench` | The idle-memory benchmark of design 6.14, with a server role and a client role in two processes. |
| `bench/MqttWire.Probe` | The interleaved before/after probe; its `Program.cs` remarks give the build commands. |
| `samples/GroupChat` | Shared topics through the host and `MqttTopicRouter`, with a Blazor WebAssembly client. |
| `samples/RetainedStore` | A host whose router keeps its retained messages in SQLite through `IMqttRetainedMessageStore`. Its store is tested in `MqttWire.Interop.Tests`. |
| `docs/specs`, `docs/plans`, `docs/bench` | Designs and their reviews, implementation plans, measurement reports. |
| `docs/mqtt-support.md`, `docs/roadmap.md` | The part of MQTT 5 that is implemented, with its limits and deadlines; the releases and the order of work. |
| `docs/metrics.md` | The server's metrics: the meter, the instruments, their tags with every value, and when each counts. |
| `skills` | The agent skills for developers who use the packages, one for each package and packed into it: `mqttwire-client` in `MqttWire`, `mqttwire-server` in `MqttWire.Server`. They are not guidelines for work in this repository. |
| `assets` | The package icon (`icon.svg`, and the `icon.png` packed into both packages). |
| `.github` | CI (`workflows/ci.yml`, with the `publish` job on `v*` tags), Dependabot and the issue templates. |

Large types are partial classes split by concern: `MqttWireClient.ReadLoop.cs`,
`MqttWireConnection.Close.cs` and so on. Put new code in the part it belongs to.

## Commands

```
dotnet build -c Release
dotnet test -c Release
dotnet test tests/MqttWire.Tests -c Release -f net11.0 --filter "FullyQualifiedName~WebSocketLinkTests"
dotnet pack src/MqttWire -c Release -o artifacts/packages
dotnet pack src/MqttWire.Server -c Release -o artifacts/packages
```

Every project builds for `net10.0` and `net11.0` with the .NET 11 SDK (`global.json`), and
`dotnet test` runs each test project on both runtimes; `-f` narrows a build or a test run to
one. `dotnet run` needs `-f`, since it does not choose between two targets.

The build treats warnings as errors and enforces code style (`EnforceCodeStyleInBuild`), with the
Meziantou, Sonar, Roslynator and xUnit analyzers, so a style slip fails the build. For the MQTT.js
interop, build `tests/MqttWire.TestHost` and `tests/MqttWire.MqttNetWorker`, then run `npm ci` and `npm test` in `tests/interop-js`;
`MQTTWIRE_TEST_FRAMEWORK=net10.0` runs it against the host on .NET 10 instead of .NET 11.

## Design

* Follow the .NET Framework Design Guidelines and library-design best practices.
* Performance and memory come first: prefer the faster, lower-allocation design when it conflicts with convenience.
* `internal` by default; a type becomes public only when a consumer needs it. Tests, benchmarks and `MqttWire.Server` reach internals through `InternalsVisibleTo`.
* Classes are `sealed` unless designed for inheritance. A change to a shipped public API is a breaking change.
* No new package dependency in `MqttWire` or `MqttWire.Server` without the owner's approval; versions are pinned centrally in `Directory.Packages.props`.
* **The client and the server share `src/MqttWire/Link` and `src/MqttWire/Codec`.** A change made for one side changes the other: say in the design which side it is for, keep the other side's behaviour unless the design changes it, and run the interop tests.
* An internal change can break `MqttWire.Server`, so both packages always ship together at one version.
* **Both packages build for `net10.0` and `net11.0` from one source, in C# 14.** A code path for one target only (`#if NET11_0_OR_GREATER`) is a design decision: say so in the design, measure it before and after on both runtimes, and keep both paths tested. Runtime-async stays off: it does not work in Blazor WebAssembly ([the design](docs/specs/2026-11-27-net11-target-design.md)).

## Hot Paths

The codec, framing, the link and the read/write loops:

* Allocate nothing: no LINQ, closures, boxing, string concatenation, `params` arrays or `ToArray()`.
* `Span<T>`/`ReadOnlySpan<T>`, `stackalloc` for small fixed buffers, `ArrayPool<byte>` for large ones. Allocation tests (`*AllocationTests`) enforce this.
* An async method that often suspends uses `PoolingAsyncValueTaskMethodBuilder`, and one that usually completes at once returns the inner `ValueTask` without a state machine.
* A performance claim needs a BenchmarkDotNet run with `[MemoryDiagnoser]`, before and after. `--both-runtimes` runs the chosen benchmarks on .NET 10 and .NET 11 in one run (`dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter ...`); BenchmarkDotNet 0.15.8 cannot be started on .NET 11 itself.
* A difference of a few nanoseconds between two runtimes, two builds or two sets of benchmarks in one run can be the layout of the benchmark process: repeat it with another `--filter` before believing it ([an example](docs/bench/2026-11-net11.md)).

## Errors

* Malformed network input is an error result, never an exception. Exceptions are only for caller bugs.
* Argument checks use the throw helpers: `ArgumentNullException.ThrowIfNull`, `ArgumentOutOfRangeException.ThrowIfNegative` and the like.

## Code Style

Follow `.editorconfig`; these supplement it:

* File-scoped namespaces; a file's namespace is its full folder path (`MqttWire.Codec`). Project-wide `global using`s only in the project's `GlobalUsings.cs`.
* Primary constructors for services; constructor injection only.
* Name the type on the left, infer it on the right: never `var`, and target-typed `new` (`MqttWriter writer = new(destination);`). Both are build errors. Where the left names no type, spell it out (`return new ConnAckPacket();`, `List<string> filters = [];`).
* Private static fields take `s_`. Expression-bodied members for one-liners; braces on every control statement; guard clauses and early return; a blank line after each property when a class has more than one.
* Async: methods end in `Async`; `ValueTask` on hot paths; `ConfigureAwait(false)` in library code; `CancellationToken` is the last parameter; never `async void`, `.Result` or `.Wait()`.
* Nullable reference types are on. No `!` without a comment saying why it is safe.
* All code is documented: every type and every member has XML documentation, whatever its accessibility (public, internal, private) and whichever project it is in (`src`, `tests`, `bench`). A test's summary says in one sentence what it proves. Say what the signature cannot: what a `false` or an error result means, what throws and why, whether a failed call changes state. Avoid one-line XML doc comments; use the multi-line form:

  ```csharp
  /// <summary>
  /// This is a sample
  /// </summary>
  ```

## Testing

* xUnit + Shouldly, with hand-written fakes such as the in-memory `MemoryLink` and `ScriptedSendWebSocket`; no mocking library. AAA comments in every test.
* Test names follow `MethodName_StateUnderTest_ExpectedBehavior`, e.g. `TryRead_ValueCutShort_ReturnsNeedMoreData`.
* Protocol code is tested against known byte sequences from the standard. MQTTnet is used only in tests and benchmarks, as an independent cross-check.
* Unit tests (`MqttWire.Tests`) use no network, sockets or real broker. Loopback sockets belong in `MqttWire.Interop.Tests`.
* Every wait in a test is bounded (`.Within("what")` from `BoundedWaits`, or `WaitAsync`), so a broken run fails instead of hanging the suite. No outcome may depend on the bound.
* Allocation tests measure with `GC.GetAllocatedBytesForCurrentThread()`. The client's and the server's run in a collection with parallelization disabled, so that other tests do not disturb them.
* A fix for a bug comes with a test that fails without it.

## Benchmarks

* Before and after are measured on the same machine in the same session; the probe interleaves them, and BenchmarkDotNet runs are minutes apart on a drifting VM.
* To compare with an older client, build it under the assembly name `MqttWire.Before` in a worktree, with the command run from inside that worktree, and reference it under the extern alias `before`. The SDK is chosen by the `global.json` above the folder the command runs in: built from here, the older client gets this repository's SDK and compiler, not its own. Record `dotnet --version` for each build. Put the `using` aliases inside the file-scoped namespace: outside it, `MqttWireClient` resolves to the current client in the enclosing `MqttWire` namespace. Check that the built before contestant really holds `MqttWire.Before` types.
* A report in `docs/bench/YYYY-MM-topic.md` names the commits measured, the machine, the method and the run counts, and keeps every number it relies on.

## Build, CI & Docs

* Before every commit: `dotnet build -c Release` with 0 warnings, and `dotnet test` green.
* CI runs on Linux (`.github/workflows/ci.yml`): the build, both test projects, both packs and the MQTT.js interop, each for `net10.0` and `net11.0`, and on a `v*` tag the publish to nuget.org. A green run on Windows is not enough, since socket timing differs; check CI after every push.
* `docs/specs` is the authority. Code that has to diverge from a spec updates the spec in the same pull request. A change to an approved design is written as a dated amendment design that names the section it amends.
* Keep these in step with the code in the same pull request:
  * `CHANGELOG.md`: an entry under the newest heading, by package, for every change a user can see. The newest heading is the next release; if its tag has been pushed, start a new heading above it with the next version.
  * `docs/mqtt-support.md`: packets, properties, limits and deadlines, whenever protocol behaviour changes.
  * `docs/metrics.md`: the instruments, their tags and values, and when each counts, whenever the server's metrics change.
  * `README.md`: whenever usage changes.
  * `docs/getting-started.md`: whenever the setup or the API its code uses changes; run its code against the change.
  * `docs/api-reference.md`: whenever the public API of either package changes.
  * `skills`: whenever an API, a default or a behaviour a skill names changes; compile its code against the change. A stale skill makes assistants write wrong code. Keep each under 120 lines: add only what an assistant gets wrong or has to search for, and leave the rest to the docs.

## Branches, Commits & Pull Requests

* Branch: `feature/<issue-number>-<brief-issue-title>`, kebab-case, e.g. `feature/233-attachment-entity-options-switch`.
* Commit message: one imperative sentence ending with a period, e.g. `Add the codec's field reader and writer.` No `Co-Authored-By` trailer.
* Commit only the files of the change; leave unrelated local files untracked.
* Pull request title: `#<IssueNumber> - <IssueTitle>.` The squash commit on `main` takes it, with the PR number appended. The description links the issue with `Closes #<IssueNumber>`.
* Answer each review comment in its thread. Resolve the thread when the change is pushed; leave it open when the answer is a disagreement or a deferral to another issue.
* Tags, GitHub releases and publishing to nuget.org are the owner's call. Ask first. A release is the tag alone: pushing `v0.1.0-preview.4` builds, tests and packs both packages as `0.1.0-preview.4` (the version comes from the tag, through `Directory.Build.props`; every other build is `0.0.0-dev`), and CI's `publish` job pushes them to nuget.org through Trusted Publishing once the build and the interop pass. CI refuses a tag that does not name the newest heading of `CHANGELOG.md`. No commit names the version.

## Code Review Rules

For the review of a pull request. Codex reads them on GitHub, where it reports P0 and P1 findings only.

* Read the linked issue (`Closes #<IssueNumber>`) and evaluate every acceptance criterion; without an issue, use the pull request's description. A missing or partly implemented requirement is P1.
* The host authorizes, through `IMqttWireHandler`. Trace its answer through the whole connection: `OnConnectAsync`, `OnAdmit`, `OnSubscribe`, `OnPublish`, a takeover and a resumed session. Anything admitted, resumed, handled or delivered without the host's consent is P1; so is a refusal that tells an unauthenticated client which client ids are connected.
* After taking a lock (`_sendLock`, `_gate`, `_retainGate`, `ConnectionRegistry.Gate`) or an `await`, check again what was read before it: the connection closed, the session was taken over, the queue drained. Acting on the old value is P1.
* Check that a success is true and usable. `Taken`, `Completed`, `Stored`, a granted SUBACK or Session Present 1 for something already refused or dropped is P1; so is a packet past the peer's Maximum Packet Size or Receive Maximum.
* Check compatibility for the users of the published packages: public types, defaults of options, the names in `docs/metrics.md`, and the interfaces hosts implement (`IMqttWireHandler`, `IMqttRetainedMessageStore`), where a new member without a default body breaks every host. A break that `CHANGELOG.md` does not list as breaking is P1.
* Look for tests that pass although the behaviour is wrong: a `ValueTask` nobody awaits, a refused publish nobody notices, a `MemoryLink` that stands in for the faulty layer, a stress test that never reaches the race. It is P1 when no other test covers the requirement.
* Follow every byte that `OutgoingBudget`, a connection, a session or the router's retained messages count, through close, eviction, resume, expiry and a pool that throws. A count that is released twice or never, or that can overflow, is P1.
* Follow a QoS 1 or 2 message and a subscription through a lost connection and a resumed session, on both sides (`MqttClientSession`, `ServerSession`). One that is lost, handed over twice or delivered after its expiry is P1.
* Look for the worst a peer can cause with a stalled write or thousands of small queues. Memory without a limit, or a scan of all connections or messages under a shared lock, is P1.
* Do not run or trigger tests; review the existing results. They are in the pull request's checks (`ci.yml`: both test projects and the MQTT.js interop, on .NET 10 and 11). Benchmark results are in `docs/bench` and the description. A change to documentation alone starts no run.
