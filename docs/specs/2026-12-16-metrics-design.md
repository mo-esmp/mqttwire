# Metrics of the server

An addition to `MqttWire.Server`, for issue #39. It amends section 3 ("What it is not"),
section 6.6 ("The server connection": "Deadlines", what the sweep does), section 6.12 ("Logging:
why a connection ended"), section 6.13 ("Tests") and section 6.14 ("Measurement and the memory
target") of [the design](2026-11-19-mqttwire-design.md), which stays the authority for everything
else.

This is for the server only. Nothing in `src/MqttWire` changes: not the codec, not the link, not
the client. No public type or member is added; the names of section 5 are what a host relies on.

Status: written on 2026-12-16, before the change, and revised the same day after
[its review](2026-12-16-metrics-design-review.md); section 14 says what was taken from it. The owner
made the choices of section 10 and approved the design, with those of section 11, on 2026-12-16. The
limits of 9.2 were changed by the owner on 2026-12-17, after the first measurements (section 10).
Built on 2026-12-16 and 2026-12-17 on the branch of #39, and measured in
[the report](../bench/2026-12-metrics.md). Where the code had to say more than this document
did, the section now says how: the second write of the CONNECT's time (6.1), a refusal by the
host during the stop and the values for a cause or a reason that cannot occur (5.3), and the
bytes of an answer to a challenge that comes too late (6.3). The page for users is
[`docs/metrics.md`](../metrics.md).

## 1. Intent

An operator cannot see what the server is doing: how many connections are open, how much goes in
and out, how often a client is refused or is disconnected for falling behind.

What there is today:

- `MqttWireServer.ConnectionCount`, which counts the sessions of clients that are away too;
- one log line for every end of a connection, at debug level for most reasons (6.12);
- the reason in `OnClosed`, for a connection the host admitted. A refusal gives no `OnClosed`.
  With sessions on, neither does a link that ends and leaves its session: the host is not told.

So a host can count part of it, in its handler. It cannot count what MqttWire refuses itself,
the links that drop under a session, the bytes, or what waits.

The first consumer is GrainWire (mo-esmp/grainwire#14). Its design leaves connections and bytes to
MqttWire and asks for:

| GrainWire needs | Here |
|---|---|
| open connections | `mqttwire.server.connection.active` |
| ended connections, by `MqttCloseReason` | `mqttwire.server.connection.duration`, whose count is the number of ends |
| refused connections by reason code, those over `MaxConnections` included | `mqttwire.server.connection.refusals` |
| messages and bytes, in and out | `mqttwire.server.messages`, `mqttwire.server.network.io` |
| what waits in the outgoing queues | `mqttwire.server.queue.length`, `mqttwire.server.queue.size` |
| meters from the host's `IMeterFactory` | section 5.1 |
| no client id and no topic as a tag | section 5.3 |

## 2. Goals, non-goals, anti-goals

Goals:

- The numbers above, through `System.Diagnostics.Metrics`, with no package dependency.
- With no listener, next to nothing: a check for each message and each write, no allocation.
- With a listener, little contention: cores that send to different connections seldom wait for each
  other because somebody watches.
- An idle connection costs what it costs today. `MqttWireConnection` gets no field.

Non-goals:

- Metrics of the client (section 8).
- Numbers for one client, one topic or one session. The host knows its clients; a metric cannot
  hold them.
- Traces, and a dashboard.

Anti-goals (failures even if it works):

- A client can create time series: by its client id, a topic, a user name, or a reason code of
  its own choosing.
- A listener that throws breaks or ends a connection. (One that is slow does delay the server, as a
  slow logging provider does: section 7.3 says where.)
- A number that only the ends of some connections reach, so that the sums drift.

## 3. What was measured first

The limits across connections and the credit in chunks both found that two atomic adds on one
shared line for every message make four cores several times slower
([report](../bench/2026-12-limits-across-connections.md),
[report](../bench/2026-12-credit-in-chunks.md)). A `Counter<long>` does that too, inside the
listener. A throwaway program measured it on 2026-12-16: one message and its bytes counted in a
loop that does nothing else, on dedicated threads, with OpenTelemetry 1.20.1 as the listener. The
figures are nanoseconds for a message on each thread, the fastest and slowest of five rounds, on
.NET 10.0.16 and 11.0.1 together (Windows on arm64, 10 logical processors):

| | One thread | Four threads |
|---|---|---|
| Two `Counter<long>`, no listener | 0.5 to 0.6 | 0.5 to 0.6 |
| Cells per core, no listener | 0.3 | 0.3 |
| Two `Counter<long>`, OpenTelemetry listening | 13 to 51 | 287 to 378 |
| Cells per core, OpenTelemetry listening | 2.3 to 2.5 | 2.4 to 2.5 |

The loop is the worst case, since nothing lies between two messages. It is enough to choose by,
not to claim by: what the server's paths really pay is measured with BenchmarkDotNet when this is
built (section 9.2).

## 4. Approaches

**How messages and bytes are counted:**

- **A. Cells per core, read by an observable counter (chosen).** The server adds to a cell of the
  core it runs on; the cells are summed when somebody collects. It costs a small class of our own.
- **B. `Counter<long>.Add` for each message and write.** The least code. Turning metrics on would
  bring back the contention #72 removed, on the path of every message, also of clients that keep
  up.
- **C. Fields on each connection, summed on collection.** No contention, but 32 bytes more for
  every idle connection, and a closing connection has to hand its sums over. Ruled out by the
  issue.

**How the queues are measured:**

- **A. In the sweep (chosen).** It visits every connection every 2 seconds anyway. While somebody
  listens it also adds up what waits, and the instruments report the last sum.
- **B. A walk in the instrument's callback.** Fresher, but a walk of its own, on the collector's
  thread, for each instrument and each listener.
- **C. A running total, changed whenever something is queued or written.** The shared counter of
  #72 again, now for every host.
- **D. The counter of `MaxTotalOutgoingBytes`.** It exists only with the option set, and holds
  unused credit besides what waits. Both earlier designs left it open for this; it is not used.

## 5. The instruments

### 5.1 The meter

One meter, `MqttWire.Server`, after the package and its root namespace, as GrainWire names its
own. Its version is the package's. A host adds it by name:

```csharp
builder.Services.AddOpenTelemetry().WithMetrics(metrics => metrics.AddMeter("MqttWire.Server"));
```

- **It comes from the host's `IMeterFactory`, always.** `AddMqttWireServer` calls `AddMetrics()`,
  which registers the factory when the host has none and changes nothing when it has one. The
  types are in ASP.NET Core's shared framework. So there is no meter created "otherwise", and
  nothing to dispose: the factory disposes its meters with the container.
- A `MqttWireServer` made without a factory has no metrics. Only the internal constructor of the
  tests and the benchmarks can make one.
- **Two hosts in one process have two meters,** with the same name and with their own factory as
  `Meter.Scope`. A listener that looks at the scope, as a test does, keeps them apart.
  **OpenTelemetry does not:** it selects by name, so every provider in the process sees both meters
  and takes them for one, also when each host has a provider of its own. Each then exports the other
  host's numbers: for an observable instrument, the counts of messages and bytes among them, the
  value of one host replaces the other's, and what is recorded as it happens, the histogram of the
  ends and the counter of the refusals, is added up (checked with 1.20.1 and a provider for each
  host: with 5 and 100 messages received both exported 100, and with 1 and 3 ends both exported 4).
- **A provider for each host can be told to take only its own,** with a view that drops what comes
  from another factory. `docs/metrics.md` gives it beside the first example:

  ```csharp
  builder.Services.ConfigureOpenTelemetryMeterProvider((services, metrics) =>
  {
      IMeterFactory factory = services.GetRequiredService<IMeterFactory>();
      metrics.AddView(instrument =>
          instrument.Meter.Name == "MqttWire.Server"
          && !ReferenceEquals(instrument.Meter.Scope, factory)
              ? MetricStreamConfiguration.Drop
              : null);
  });
  ```

  With it each host exported its own numbers, histograms included. It relies on the scope being the
  factory, which holds for .NET's own factory; a host with another one has to check. **One provider
  for both hosts stays unsolved:** it would take a tag on the meter, which would mark every series
  of every host for the sake of a rare one. None of this is a wall between hosts that do not trust
  each other: code in one process can read all of it. Those need processes of their own.
- **A listener that throws when an instrument is published stops the host from starting.** The
  exception comes out of the instrument's creation, for every library that has instruments. It is
  left so: it shows at once, at the start, and its stack names the listener at fault.

### 5.2 The list

| Instrument | Kind, unit | Tags | What it says |
|---|---|---|---|
| `mqttwire.server.connection.active` | Observable up-down counter, `{connection}` | | Connections that are admitted and have not ended |
| `mqttwire.server.session.away` | Observable up-down counter, `{session}` | | Sessions kept for a client that is away |
| `mqttwire.server.connection.duration` | Histogram, `s` | `mqttwire.close.reason` | One value for each admitted connection, when its end is decided: how long it lasted. Its count is the number of ends. |
| `mqttwire.server.connection.refusals` | Counter, `{connection}` | `mqttwire.refusal.reason`, `mqttwire.reason_code` | Connections the server ended before they were admitted |
| `mqttwire.server.messages` | Observable counter, `{message}` | `network.io.direction` | PUBLISH packets received and sent |
| `mqttwire.server.network.io` | Observable counter, `By` | `network.io.direction` | Bytes of MQTT packets received and sent |
| `mqttwire.server.queue.length` | Observable up-down counter, `{message}` | | Messages waiting to be written, all connections together |
| `mqttwire.server.queue.size` | Observable up-down counter, `By` | | Bytes waiting to be written, all connections together |

**The names** follow OpenTelemetry's conventions: lower case, dots, seconds, `By`, `{thing}` for
counts, no plural for an up-down counter, `.io` with `network.io.direction` for a flow in both
directions. MQTT has no conventions of its own there, so everything else carries the prefix
`mqttwire.`. `network.io.direction` is a release candidate in the conventions, not yet stable.

`mqttwire.server.session.away` was not asked for. It is there because an away session takes a
place of `MaxConnections`: without it, a server that refuses clients at 600 open connections of
1,000 cannot be understood.

### 5.3 The tags

Every value comes from a fixed list, as a string that is made once. **A client id, a topic, a
user name, an address and a reason string are never a tag.**

**`network.io.direction`:** `receive` (from clients) and `transmit` (to clients).

**`mqttwire.close.reason`:** the name of the `MqttCloseReason`, in snake case:
`client_disconnected`, `connection_lost`, `malformed_packet`, `protocol_error`,
`keep_alive_timed_out`, `partial_packet_timed_out`, `write_timed_out`,
`acknowledgement_timed_out`, `outgoing_limit_passed`, `receive_maximum_passed`,
`message_too_large_to_send`, `taken_over`, `closed_by_host`, `handler_threw`, `server_stopping`.

- It is what `TryNarrow` makes of the connection's `CloseCause`, as for `OnClosed`: an eviction for
  the server's total is `outgoing_limit_passed`, and a fault inside MqttWire is `connection_lost`.
  The log tells those apart (events 24, 20 and 21).
- `session_expired` is the sixteenth, and rare: only a client that was about to resume its session
  as it expired ends with it (6.2). `SessionResumed` never appears: it is not the end of a
  connection.
- A value `MqttCloseReason` does not define, which no caller passes, gives `connection_lost`, what
  a fault inside MqttWire is told as, so that a recording on the close path never throws and
  never leaves the list.

**`mqttwire.refusal.reason`** says who refused, and why:

| Value | When | `mqttwire.reason_code` |
|---|---|---|
| `refused_by_host` | `OnConnectAsync` refused, also during the stop; `OnAdmit` refused while the server was not stopping | the host's |
| `connection_limit_reached` | the server held `MaxConnections` | `quota_exceeded` |
| `authentication_timed_out` | `OnConnectAsync` did not answer in time | `server_unavailable` |
| `authentication_exchange_timed_out` | the client did not answer a challenge in time, or did not take it | `protocol_error` |
| `connect_timed_out` | no complete CONNECT within the deadline | none |
| `handler_threw` | `OnConnectAsync` or `OnAdmit` threw, or returned what cannot be used | `implementation_specific_error` |
| `malformed_packet` | the first packet, or an answer to a challenge, was malformed | `malformed_packet` |
| `protocol_error` | the first packet was no CONNECT, MqttWire's own checks refused it (6.6, step 3), or an exchange got a packet it does not allow | the code of that check |
| `closed_by_host` | the host closed the connection from inside its own `OnAdmit` | the code given to `Close`, when it is an error |
| `server_stopping` | the server was stopping | `server_shutting_down`; none when no CONNECT had arrived; the host's own when `OnAdmit` refused during the stop |
| `server_fault` | a fault inside MqttWire (events 20 and 21) | none |

- **Only a refusal from `OnAdmit` during the stop is `server_stopping`.** The admission step tells
  a refusal during the stop by the server's state when the answer comes, as the log does
  (event 16). A refusal from `OnConnectAsync` is `refused_by_host` whenever it comes, as its log
  line (event 3) is: the code that ends the connection then does not look at the stop.
- **`server_fault` is also the value for any other cause,** one that cannot end a connection
  before its admission. Meeting one there would be a fault inside MqttWire, and the value stays
  in the list and the close path free of a throw.

**`mqttwire.reason_code`** is the code the CONNACK carried, or would have carried where none could
be written: the name of the `MqttReasonCode` in snake case (`not_authorized`,
`bad_user_name_or_password`, `qos_not_supported`). The tag is left out when the close has no code of
`0x80` or above. A host can pass a number that MQTT does not define; that is `_OTHER`.

Two tags, because a code alone does not say who refused: `0x97` is the server's connection limit,
and a host uses the same code for limits of its own. Summed over `mqttwire.refusal.reason`, the
counter is by reason code, which is what GrainWire asked for.

### 5.4 The buckets of the duration

Advice, which a host can override: 0.1, 1, 10, 30, 60, 300, 1800, 3600, 21600, 43200 and 86400
seconds. Kestrel and SignalR stop at 300 seconds; an MQTT connection that is well lasts for hours.
The low end shows clients that connect and drop at once.

Sixteen reasons and twelve buckets bound the histogram at 224 series for a server, with sums and
counts, and most servers see a handful of reasons.

## 6. When each one counts

### 6.1 Connections

**A connection moves to Closing exactly once, and that move decides.** The state it leaves says
where the end is counted, so no connection is counted twice and none is missed:

- it was **Active**: one value in `connection.duration`, with the reason of this close;
- it was **Accepted or Authenticating**: one in `connection.refusals`, unless it was the client
  that went: a link lost, or a DISCONNECT in place of an answer to a challenge. Those are no
  refusals and are in no metric; the log has them (events 18 and 17). A first message that is text
  is among them: the link reports it as an end, like any other.

**A bug is not a client that went.** Today the run closes a connection as "connection lost" for any
exception, and only then logs event 21 for one that no broken link gives (`RunCoreAsync`). Before
the admission that would hide a bug from the metrics. So such an end gets a `CloseCause` of its
own, which counts as `server_fault` when the connection was not admitted. In everything else it is
`ConnectionLost`, as today: what `OnClosed` says, whether a session is kept, and the two log lines.

It is counted when the end is decided, beside its log line, not when the connection is gone. So a
refusal for `OnConnectAsync` not answering counts at the deadline, also while the host's call hangs
for ever. When that call blocks its thread it counts one close deadline (2 s) later, when the sweep
gives up on it, and it counts even if the client had left meanwhile: the thread that would notice
is inside the host.

`connection.active` is the number of client ids in the registry's table, less the away sessions.
Without sessions it is `ConnectionCount`. A closing connection is in it until just before its
`OnClosed`, at most a few seconds after its end was counted.

| What happens | `active` | `duration` | `refusals` |
|---|---|---|---|
| Admitted: `OnAdmit` accepted | +1 | | |
| Admitted in place of a connection with its client id | no change | `taken_over`, for the old one | |
| Refused by the host, in `OnConnectAsync` or `OnAdmit` | | | +1 |
| Refused for `MaxConnections` | | | +1 |
| A CONNECT that MqttWire's checks refuse; a connect deadline | | | +1 |
| The client goes before it is admitted | | | |
| Admitted, and closed before its CONNACK was written | +1, then -1 | +1 | |
| Closed by the host inside its own `OnAdmit`, which then accepts | +1, then -1 | | +1, `closed_by_host` |
| The server stops: an admitted connection | -1 | `server_stopping` | |
| The server stops: one not admitted yet | | | +1, `server_stopping` |
| A request that is no MQTT WebSocket (400), or comes during the stop (503) | | | |

- The row of a connection closed inside its own `OnAdmit` is the one place where the metrics and
  the host differ without sessions: the host gets an `OnClosed` for it, the metrics call it
  refused. It never was Active and its client never got a CONNACK.
- The last row is ASP.NET Core's to count: `http.server.request.duration` has the status.
  `kestrel.upgraded_connections` has the open WebSockets, those not admitted yet included, though
  only those over HTTP/1.1.

**The duration** runs from the moment the CONNECT passed MqttWire's checks to the decision to
close, so it includes the host's authentication. Both moments are in fields the connection has
already, `_stateEnteredAt` and `_closingAt`.

**One thing in the code has to change for it.** `CancelAuthentication`, which the sweep and the stop
call, writes `_stateEnteredAt` before it knows whether it or the host's answer came first. When the
answer did, the stamp is wrong, and the write can even come after the admission and the close: a
test that forced the order got a duration of -1 second, and one of 1 second in place of 11. So
`CancelAuthentication` reads the source, writes the stamp and makes the exchange in one hold of the
send path's lock, and puts the old stamp back when it loses the exchange. The admission step takes
the same lock after the source is gone, so no write can follow the admission, and the duration is
exact. The work item for the thread pool is queued after the lock is released, as today without
one. Which side wins, and what happens then, does not change.

**The CONNECT's time is written back a second time.** The cancellation can win the exchange and
the host's answer still come through before the work item has cancelled the token: the connect
phase then has a final answer, while the field holds the cancellation's stamp. So
`AuthenticateAsync` keeps the CONNECT's time in a local, and when the host's answer is final
(not a challenge) it writes that time to `_stateEnteredAt` again, after it has taken the source,
or the cancellation's mark, out of its field and before the admission. Either way the admission
finds the CONNECT's time.

### 6.2 Connections with a session

A connection here is a WebSocket from its admission to its end, whatever becomes of its session
(section 10, decision 2):

| What happens | `active` | `away` | `duration` | `OnClosed` |
|---|---|---|---|---|
| A link ends and its session is kept | -1 | +1 | its reason | none |
| The client comes back and resumes | +1 | -1 | | `SessionResumed`, for the new connection object |
| It comes back while its old link is open | no change | no change | `taken_over`, for the old link | `SessionResumed`, for the new connection object |
| An away session expires, or ends otherwise | | -1 | | the session's reason |
| A link ends and its session with it | -1 | | the link's reason | the session's reason |
| It comes back while its old link is open, and the session ends before it could resume | -1 | | one for each link: the old one's reason, and the session's for the new one | the session's reason, for both connection objects |

While a client resumes over an open link, its session is away for a moment; a collection at that
moment sees it so.

So with sessions on, the count of `duration` is not the number of `OnClosed` calls. It shows the
keep-alive timeouts and lost links of clients that come back, which the host is never told of. A
link that ends with its session can show two reasons: one that is lost holding more than the limits
allow is `connection_lost` here and `OutgoingLimitPassed` for the host. In the last row the new link
is closed because the session ended, so it carries that reason, as `OnClosed` does.

### 6.3 Messages and bytes

**Received messages:** every PUBLISH that was decoded, and every one that was skipped for its size
(6.6, "Reading"), when its last byte has been read. A repetition the server answers without asking
the host counts, and so does a message the host refuses. One that ends the connection on its fixed
header alone does not.

**Sent messages:** every PUBLISH that is handed to the link, once however many pieces it is written
in, and once more when a resumed session sends it again. A message `TrySend` took counts when its
turn comes. One that expires while it waits, or is dropped when its connection closes, never does.

**Received bytes** are what each read of the link returned, **sent bytes** the pieces handed to it,
every packet included: CONNECT, CONNACK, acknowledgements and pings, also of connections that are
refused. They are bytes of MQTT. WebSocket frames and TLS come on top. A write that fails or is
aborted has been counted. **Every read that returns bytes counts, but for one: the read for an
answer to a challenge that the exchange stopped waiting for.** When an authentication exchange
runs out of time, or the server stops during it, while a read for the client's answer is
pending, the server gives that read up and lets it end, and its bytes, if any, are thrown away
untaken (`TryAwaitClientAsync`); those do not count. A read for an answer that completes at
once counts, even when the deadline has passed and its answer is not handed to the host; so do
the bytes read while a connection is closing, which are thrown away too.

Counting starts when somebody listens, and stops when nobody does. The sums go on from where they
were, so a rate is right and the total since the start of the process is not promised.

### 6.4 The queues

`queue.length` counts the deliveries that wait, as `MaxOutgoingMessages` does. `queue.size` is what
`MaxOutgoingBytes` counts less the delivery being written: the deliveries that wait and the
acknowledgements behind a write. Both are sums over the Active connections. What an away session
has parked is in neither, as it is outside `MaxTotalOutgoingBytes`.

- **They are measured by the sweep, so a value is up to 2 seconds old,** plus the time of one
  sweep. A queue that fills and empties between two sweeps does not show; a client that is evicted
  in between shows in `connection.duration`.
- The sweep reads without the connections' locks, as it and the relief do today
  (`QueuedBytesNow`). Under load the sum is of moments a little apart. At rest it is exact. A
  connection read in the middle of a change can count with too little or too much: without what it
  has waiting, or with the delivery it is writing; with the length of a queue it has just given back
  to the pool. It never counts as less than 0, and the next sweep is right again.
- **What is reported is the newest sweep that has finished.** Two sweeps can run at once, since the
  timer does not wait for a slow one. So a sweep publishes its sums, or that it found no listener,
  only if it began later than the one published last. A number taken at its start tells, not the
  clock, which may stand still between two.
- A sweep that finds no listener throws the last sum away, and until a sweep has measured again the
  instruments report nothing, not 0. A listener that comes in the place of another between two
  sweeps is given the last sum, which is no older than any other.
- After the server has stopped they report 0, whatever a sweep that was still running found.

## 7. How it is built

Rules for the builder. The names of types are proposals.

### 7.1 Where the code goes

| What | Where |
|---|---|
| `Internal/ServerMetrics.cs`, new | The meter, the instruments, the tags' strings; `MqttWireServer` holds it, or `null` without a factory |
| `Internal/TrafficCells.cs`, new | The cells of 7.2 |
| An end | The five places that move a connection to Closing and log it: `FinishClose`, which has the state left in `PendingClose.Left`; `AbortStalledWrite` and the winner of `RefuseUnencodableConnAck`, always Active; `EndUnanswered` and `AbortFromAccepted`, never admitted |
| The `CloseCause` of a bug (6.1) | `RunFaulted`: `RunCoreAsync` closes with it. It is `ConnectionLost` in `TryNarrow`, `KeepsSession`, `EncodeClosingPacket` and the lines of `LogEnd` (18, then 21). Its value comes after `SessionExpired`, up to which `TryNarrow` converts by number |
| The start of the duration | `CancelAuthentication` (6.1) |
| Received bytes | The three callers of `link.ReadAsync`: `ReadConnectAsync`, `HandleAvailableAsync`, `ReadForAnswerAsync` |
| Received messages | `HandlePublish` after the decoding; `FeedSkip` when a skip is complete |
| Sent bytes | The loop of `StartSending`, the one caller of `link.WriteAsync`, before the piece is handed over |
| Sent messages | After `EncodeDelivery` has succeeded: `WriteTakenDelivery`, and the steps `Deliver` and `Resend` of `TryTakeNextPiece` |
| The queues | `MqttWireServer.Sweep`, after each connection's `CheckDeadlines` |
| Open and away | `ConnectionRegistry`, which keeps the two numbers (7.3) |
| The factory | `AddMqttWireServer`: `AddMetrics()`, and `GetRequiredService<IMeterFactory>()` for the server |

### 7.2 The cells

- A cell is four `long`s, messages and bytes, in and out, and 128 bytes of padding: the longest
  cache line there is. The padding is whole because the runtime aligns an array to 8 bytes only; 128
  bytes for cell and padding together would let two cells meet in one line. There is one cell for
  each processor, rounded up to a power of two and at most 64, and one unused in front, so that the
  first does not share a line with the array's header. That is about 3 KB for a server on 10
  processors and about 10.4 KB at most, whatever the number of connections.
- An add takes the cell `1 + (Thread.GetCurrentProcessorId() & (cells - 1))`, where `cells` leaves
  out the unused one, and adds with `Interlocked`: the thread may be moved between the two, so a
  plain add could lose a count. The line is almost always the core's own, which is what makes it
  cheap. Two cores can share a cell, above 64 processors or where their numbers have gaps: they then
  wait for each other as with an ordinary counter, and the counts stay right.
- A collection sums the cells with volatile reads. A sum is never less than the one before it.
- It is asked for only when its instrument's `Enabled` says that somebody listens.

### 7.3 Rules

- **A callback of an instrument takes no lock.** `ConnectionCount` takes the registry's lock, under
  which a host's `OnAdmit` runs; a collector must not wait for a host, nor be one half of a
  deadlock with it. The registry writes the open and the away number to two fields, under the lock
  it holds wherever its table or its away list changes, and the callbacks read them.
- **Nothing is recorded under the lock of a connection, nor under the relief's.** Recording in the
  histogram or the refusals runs the listener's code. The ends are recorded where the log line is
  written, which is outside those locks already. (A host that closes a connection from inside
  `OnAdmit` has both run under the registry's lock.)
- **An end is recorded by whoever won the move to Closing, never inside `LogEnd`,** which runs a
  second time for an end that has an exception to log. It is recorded after the log line and after
  what the close detached has gone back to its pools (`ReleaseDetached`), so that a listener does
  not hold up the memory of what waited, and before the link is aborted or given its last packet.
  The run cannot end before that, so the count is there when `OnClosed` is called.
- **A slow listener delays the server by the time it takes.** Its code runs where the log line is
  written: on the sweep's thread for a deadline, so the connections after it are looked at later,
  and under the registry's lock for a host that closes a connection inside its own `OnAdmit`, so
  admissions wait. The log line has the same cost today. A buffer between the two would keep the
  listener away from both, at the price of a rule for when it is full and of ends that are not
  counted yet when `OnClosed` is called; it is not worth that. `docs/metrics.md` says that a
  listener must be fast and must not block. OpenTelemetry's only adds to its own sums in memory.
- **A listener that throws breaks nothing.** `Add` and `Record` let the listener's exception out.
  It is swallowed, as that of a logging provider is in `LogEnd`, and the close goes on. An end is
  recorded once, and never again after an exception: the listeners behind the one that threw do not
  get it.
- **The sweep asks once for each run whether somebody listens to the queues,** and reads nothing
  more from a connection when nobody does. The sums are `long`s, and a connection whose bytes read
  as less than 0 adds 0. The publishing (6.4) has a small lock of its own, which no callback takes.
- Nothing is allocated on a path of a message. An end with a listener allocates nothing either: its
  tags are strings that exist, passed one by one and not as an array. A collection allocates a
  little each time, for the measurements with a tag (168 bytes for two of them in a trial), which
  does not grow with the connections.

## 8. Left out

- **The client.** Its application learns of every end in `OnClosed` and can count its own messages,
  and GrainWire's client has instruments of its own. Should it come to be wanted, it needs no
  container: a static meter `MqttWire`, with instruments `mqttwire.client.*`. Both names are kept
  free for it.
- **Connections opened.** Ends and the change of `active` together give it.
- **Connections not admitted yet.** Over HTTP/1.1, Kestrel's open WebSockets less `active` gives it
  for a host that serves no others.
- **What `TrySend` answered,** and messages that expired while they waited. The host has the first.
  The second is the one thing here that nobody can see; it waits for somebody who needs it.
- **The QoS of a message, the packets that are not PUBLISH,** and the time `OnConnectAsync` took,
  which is the host's own code.
- **The bytes parked in away sessions,** and how many connections have something waiting.
- **`MqttTopicRouter`.** It has `SharedMessagesDropped`, and the host calls it.
- **A public constant for the meter's name,** and an option to turn metrics off: no listener is off.

## 9. Proof

### 9.1 Tests

Over the in-memory link, with a `MeterListener` that takes only the meter of the server under test,
by its scope. No new test package.

1. **Ends:** each of the sixteen reasons, once, with its tag; two causes that narrow to one reason;
   a theory over `MqttCloseReason` and `MqttReasonCode`, so that a new member without a name fails;
   the duration from a clock the test moves, also when the authentication deadline meets the host's
   answer, in both orders; the count is there when `OnClosed` is called.
2. **Refusals:** every row of the table in 5.3 with its two tags; a code MQTT does not define; a
   host that never answers counts at the deadline, and one that blocks its thread one close deadline
   later; a client that goes first counts nowhere. A bug is `server_fault` before the admission and
   `connection_lost` after it, with the packets, the log lines, the host's reason and the kept
   session of today.
3. **Every row of the tables in 6.1 and 6.2,** takeovers, the close inside `OnAdmit` and the stop
   among them, and a session that ends while its client waits to resume it. After a stress run of
   connects, takeovers, refusals and closes, `active` is 0, and admissions that became Active equal
   the ends.
4. **Messages and bytes:** exact sums for a known exchange at QoS 0, 1 and 2, with a message in
   pieces, one skipped for its size, a repetition, a resend, one that expires while it waits, and a
   refused CONNECT, a CONNECT and a PUBLISH in one read, and an answer to a challenge that comes too
   late. Many threads that count while another collects, also all on one cell: the sums never go
   back, and at the end they are exact.
5. **Queues:** nothing before the first sweep; the sums behind held writes and behind a full window;
   without the delivery being written; 0 once written, closed or stopped, also when a sweep ends
   after the stop; nothing again after a time without a listener; a sweep that ends after a later
   one changes nothing, whether it has sums or found no listener; sums over 2 GiB.
6. **The meter:** it comes from the host's factory, also when the host registered none; two hosts in
   one process keep their numbers apart by scope; after the container is disposed no instrument is
   left.
7. **The rules of 7.3:** a listener that throws, at an end and at a refusal, leaves the close as it
   was and is called once; a collection completes while a host's `OnAdmit` is held; while a listener
   is held at an end, what waited for that connection is back in its pools.
8. **Allocation** (`ServerAllocationTests`): reading, `TrySend`, a delivery in pieces and the sweep
   allocate nothing, without a listener and with one, nor does recording an end or a refusal,
   `_OTHER` included. A collection allocates the same with one connection as with many.
9. **Idle cost** (`IdleCostTests`): the bounds stay, 768 bytes for a connection and 248 for its
   object.
10. **Over Kestrel** (interop): a host built with `AddMqttWireServer` reports a connection, its
    messages and its end. Two hosts with a provider each, and the view of 5.1, are checked by hand
    with OpenTelemetry for the report of 9.2, since the tests get no new package.
11. **Nothing else in a tag:** every key and value that the tests of ends and refusals see is in the
    lists of 5.3, whatever the client id, the topic, the authentication data and the host's reason
    string, and for each of the 256 values of a reason code.

### 9.2 Measurement

A report, `docs/bench/2026-12-metrics.md`, before and after on both runtimes, as `AGENTS.md` asks.
The servers of the benchmarks come from the internal constructor, so they have to be given a meter
factory, also for "no listener": without one only a check for `null` would be measured.

| What | With | To pass |
|---|---|---|
| A message written at once, one thread and four | `TotalLimitBenchmarks`, `FanOut_TrySend` and `ContendedFanOut_TrySend` without the limit | No listener: at most 5 ns more than before, on one thread, by the medians over at least 12 processes a side (the first limit, 1 ns, is below). On four threads: reported, without a limit |
| A message that waits | `HeldWriteBenchmarks` | The same |
| A received PUBLISH | A new benchmark of the server's read path, none exists | The same |
| The same three with a listener | A new parameter, a `MeterListener` that enables every instrument | At most 10 ns more for a message. On four threads: reported, beside `Counter<long>`, without a limit |
| `Counter<long>` in the server's path | A throwaway build, for the report | It shows whether section 3 holds outside its loop |
| One sweep of 12,000 connections | `bench/MqttWire.Bench`, which times many sweeps in each process | No listener: no change. Listener: at most 5 ns more for each connection, 60 us for the 12,000 (the first limit, a tenth, is below) |
| An idle connection | `bench/MqttWire.Bench` | No change |

Should a figure not pass, the design comes back to the owner with the number.

**Changed on 2026-12-17.** The limit without a listener was 1 ns, and the limit with one also asked
for no more on four threads than on one. The first measurements did not pass: a message cost up to a
few nanoseconds more where nobody listened, and the same code differed by up to 4.6 ns with the
benchmarks it was run beside, so 1 ns could not be told from the noise of the machine. Counting out
of line gave the same machine code, and a plain flag in place of `Enabled` did no better, so the
code stayed as it was. The owner set 5 ns after seeing these numbers. The figures of four threads
spread too widely to decide anything; `Counter<long>` in the same path is what they are compared
with. The report keeps the results that failed.

**The limit of the sweep with a listener was changed the same day.** It was a tenth more. Timed many
times in each process, a sweep of 12,000 connections took 0.12 ms before, the same without a
listener, and 36 to 37 % more with one: about 43 us, or 3.6 ns for each connection, once every
2 seconds. A tenth of so short a sweep is 1 ns for a connection, less than it takes to read the
connection's state and its queue. The owner set 5 ns for each connection after seeing these numbers,
with the code as it is.

## 10. Decided by the owner (2026-12-16)

1. **Messages and bytes are counted per core,** not with ordinary counters (sections 3 and 4).
2. **An end is the end of a network link,** not a call of `OnClosed` (6.2). Without sessions the two
   are the same, but for a connection the host closes inside its own `OnAdmit` (6.1).
3. **The server only, for now** (section 8).
4. **Ends are recorded in place, like their log line,** and a slow listener may delay the server by
   the time it takes (7.3). Decided after the review.
5. **At most 5 ns more for a message when nobody listens,** in place of 1 ns, with the code as it
   is; four threads are reported without a limit (9.2). Decided on 2026-12-17, after the first
   measurements.
6. **At most 5 ns more for each connection in a sweep when somebody listens,** in place of a tenth
   more, with the code as it is (9.2). Decided on 2026-12-17, after the sweep was measured.

## 11. Proposed by Claude, approved by the owner (2026-12-16)

1. **The eight instruments and their names** (5.2). Once released they are a contract: renaming one,
   a tag or a value is a breaking change, listed as such in the changelog.
2. **One histogram for the ends,** whose count is the number of ends, as Kestrel and SignalR do it,
   in place of a counter beside it.
3. **`connection.refusals` has two tags,** who refused and the reason code (5.3), and leaves out
   clients that went by themselves (6.1).
4. **The close reasons are exactly `MqttCloseReason`'s,** so the two finer causes the log knows stay
   in the log (5.3).
5. **The queues are measured by the sweep,** up to 2 seconds late (6.4).
6. **`AddMqttWireServer` registers the meter factory** when the host has none (5.1).
7. **Two hosts in one process:** a view keeps them apart when each has an OpenTelemetry provider of
   its own; under one provider it is documented, not solved (5.1). It does not depend on decision 1
   alone: open connections and queues can only be observable.
8. **`session.away` is added** though nobody asked for it (5.2).
9. **A bug before the admission gets a `CloseCause` of its own** (6.1), so that it is not taken for
   a client that went. Nothing but the metrics changes by it.
10. **The buckets** (5.4) **and the limits a measurement has to pass** (9.2).
11. **A listener that throws at the start stops the host** (5.1).
12. **Bytes thrown away after an authentication exchange ran out of time do not count** (6.3).

## 12. Documents that change, with the code

- `docs/metrics.md`, new: the meter, the instruments and their tags, how to turn them on, how to
  read them together (refusals at `MaxConnections` with `active` and `away`; a growing queue with
  `outgoing_limit_passed`), the view for two hosts (5.1), what a listener must not do (7.3), and the
  limits of 5.1 and 6.4.
- `README.md`: "No metrics" leaves the limits, and the new page joins the list. `docs/server.md`
  links to it.
- `docs/mqtt-support.md`: "Metrics" leaves the list of what is not there.
- `docs/specs/2026-11-19-mqttwire-design.md`: the header and the sections named at the top of this
  document.
- `docs/roadmap.md`, and `CHANGELOG.md` under a new heading, since the tag of `0.1.0-preview.6` has
  been pushed.
- `AGENTS.md`: the map, and `docs/metrics.md` among the documents kept in step.

GrainWire adopts the release with a pull request of its own. Its `AddMeter("GrainWire*")` does not
match `MqttWire.Server`, so its documentation has to name both.

## 13. What was checked

- The code this names, at `228fca4`, by the author and by a second reader who had only this
  document.
- With .NET 10.0.16 and 11.0.1, in throwaway programs: the table of section 3; `IMeterFactory` is
  registered by the web host's builder, and a second `AddMetrics()` adds no second one; a factory
  returns the same meter for the same name and another factory another, with the factory as its
  scope; `Enabled` of an observable instrument follows the listener; a listener's exception comes
  out of `Add`; disposing the container removes the instruments; what OpenTelemetry 1.20.1 does with
  two meters of one name.
- OpenTelemetry's semantic conventions, on 2026-12-16: the metrics of Kestrel and SignalR, the
  attributes of `network`, the rules for names. The registry lists no namespace for MQTT.
- **Where the issue is out of date:** it calls the log line and `ConnectionCount` the only signals;
  `OnClosed` gives the host a reason too. And the limits across connections (#40) are merged, whose
  counting section 4 looks at and does not use.
- For the revision, on both runtimes: two hosts with an OpenTelemetry provider each, without and
  with the view of 5.1; a listener that throws when an instrument is published, and one that throws
  before another; what recording and collecting allocate; that the callbacks of a timer overlap. In
  a copy of the repository: the wrong durations of 6.1 as the code is, the exact ones with the
  change, and the server's 1,058 unit tests with it.

## 14. What was taken from the review

| Finding | Taken |
|---|---|
| 1. Two hosts export each other's metrics | Yes: the warning and the view (5.1) |
| 2. A slow listener delays other connections | In part: pooled memory goes back first, and the promise is narrower. No buffer, and no delay of the close inside `OnAdmit` (7.3, decision 4) |
| 3. An older sweep replaces a newer value | Yes (6.4) |
| 4. A cancellation overwrites the start of the duration | Yes, with the lock in place of a second copy of the time (6.1) |
| 5. A listener that throws when an instrument is published | Documented, with no guard (5.1) |
| 6. Allocation of ends and of collections | Yes (7.3, 9.1) |
| 7. Contention above 64 processors | The wording, the index and a test of the counts. No benchmark of a shared cell: section 3 has measured shared counters |
| The additional checks | Yes (6.3, 7.1, 9.1) |
