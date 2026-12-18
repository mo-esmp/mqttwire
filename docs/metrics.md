# Metrics of the server

`MqttWire.Server` reports what it does through .NET's `System.Diagnostics.Metrics`: the
connections that are open, the sessions kept for clients that are away, how connections end
and why they are refused, the messages and bytes in and out, and what waits to be written. It
needs no package, and nothing is counted until somebody listens. The client has no metrics:
its application learns of every end in `OnClosed` and can count its own messages.
[The design](specs/2026-12-16-metrics-design.md) has the details.

## Turning them on

All of it comes from one meter, `MqttWire.Server`. Add it by name to whatever collects your
metrics. With OpenTelemetry (the packages `OpenTelemetry.Extensions.Hosting` and an exporter,
here `OpenTelemetry.Exporter.OpenTelemetryProtocol`):

```csharp
using MqttWire.Server;
using OpenTelemetry.Metrics;

WebApplicationBuilder builder = WebApplication.CreateBuilder(args);
builder.Services.AddMqttWireServer<ChatHandler>();
builder.Services.AddOpenTelemetry().WithMetrics(metrics => metrics
    .AddMeter("MqttWire.Server")
    .AddOtlpExporter());

WebApplication app = builder.Build();
app.UseWebSockets();
app.MapMqttWire("/mqtt");
app.Run();
```

> **Two hosts in one process?** Then this example is not enough: OpenTelemetry selects the meter by
> its name, so each host's provider exports both hosts' numbers. Every observable instrument, the
> messages, bytes, connections and queues among them, then shows one host's value for both, and
> the ends and refusals are added up over both hosts. Add the view of
> [two hosts in one process](#two-hosts-in-one-process) before you export.

- **The meter comes from the host's `IMeterFactory`.** `AddMqttWireServer` registers .NET's
  meter factory when the host has none, and keeps the host's when it has one. The factory
  disposes the meter with the container. The meter's version is the package's.
- **Select it by its name.** Over Kestrel, ASP.NET Core's own meters come from the same
  factory, so a `MeterListener` of your own that takes every meter of the host's factory
  (`Meter.Scope`) gets Kestrel's too: check the name `MqttWire.Server` as well.
- **There is no option to turn them off:** without a listener nothing is counted, and a message
  costs a check (see [the cost](#what-they-cost)).

## The instruments

| Instrument | Kind, unit | Tags | What it says |
|---|---|---|---|
| `mqttwire.server.connection.active` | Observable up-down counter, `{connection}` | | Connections that are admitted and have not ended |
| `mqttwire.server.session.away` | Observable up-down counter, `{session}` | | Sessions kept for a client that is away |
| `mqttwire.server.connection.duration` | Histogram, `s` | `mqttwire.close.reason` | How long each admitted connection lasted, recorded when its end is decided. Its count is the number of ends. |
| `mqttwire.server.connection.refusals` | Counter, `{connection}` | `mqttwire.refusal.reason`, `mqttwire.reason_code` | Connections the server ended before they were admitted |
| `mqttwire.server.messages` | Observable counter, `{message}` | `network.io.direction` | PUBLISH packets received and sent |
| `mqttwire.server.network.io` | Observable counter, `By` | `network.io.direction` | Bytes of MQTT packets received and sent |
| `mqttwire.server.queue.length` | Observable up-down counter, `{message}` | | Messages waiting to be written, all connections together |
| `mqttwire.server.queue.size` | Observable up-down counter, `By` | | Bytes waiting to be written, all connections together |

The names, the tags and their values are a contract: renaming one is a breaking change, listed
as such in [the changelog](../CHANGELOG.md). They follow OpenTelemetry's conventions;
`network.io.direction` is a release candidate there, not yet stable.

- **`connection.active`** counts a connection from the moment `OnAdmit` accepts it. A closing
  connection is in it until just before its `OnClosed`, at most a few seconds after its end was
  counted. Without sessions it is `MqttWireServer.ConnectionCount`.
- **`connection.duration`** has one value for each admitted connection, when its end is
  decided: the time from the moment its CONNECT passed MqttWire's checks, so the host's
  authentication is included. Its buckets are advice, which you can override: 0.1, 1, 10, 30,
  60, 300, 1800, 3600, 21600, 43200 and 86400 seconds.
- **`connection.refusals`** counts a connection that ended before its admission, unless it was
  the client that went: a link lost, or a DISCONNECT in place of an answer to a challenge. Those
  are in no metric; the log has them.
- **Received messages** are every PUBLISH decoded, and every one skipped for its size, when its
  last byte has been read: a repetition the server answers itself and a message the host
  refuses count. **Sent messages** are every PUBLISH handed to the link, once however many
  pieces it is written in, and once more when a resumed session sends it again. A message that
  expires while it waits, or is dropped when its connection closes, never counts.
- **Bytes** are what each read of the link returned and the pieces handed to it, every packet
  included: CONNECT, CONNACK, acknowledgements and pings, also of refused connections.
- **`queue.length`** counts the deliveries that wait, as `MaxOutgoingMessages` does.
  **`queue.size`** is what `MaxOutgoingBytes` counts less the delivery being written: the
  deliveries that wait and the acknowledgements behind a write. Both are sums over the
  connections that are admitted and open; what an away session has parked is in neither.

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

A connection closed inside its own `OnAdmit` is the one place where the metrics and your handler
differ without sessions: you get an `OnClosed` for it, the metrics count it as refused, since
its client never got a CONNACK. The last row is ASP.NET Core's to count:
`http.server.request.duration` has the status.

### The tags

Every value comes from a fixed list. **A client id, a topic, a user name, an address and a
reason string are never a tag,** so no client can create series of its own.

**`network.io.direction`:** `receive` (from clients) and `transmit` (to clients).

**`mqttwire.close.reason`** is the `MqttCloseReason` your `OnClosed` would get, in snake case:
`client_disconnected`, `connection_lost`, `malformed_packet`, `protocol_error`,
`keep_alive_timed_out`, `partial_packet_timed_out`, `write_timed_out`,
`acknowledgement_timed_out`, `outgoing_limit_passed`, `receive_maximum_passed`,
`message_too_large_to_send`, `taken_over`, `closed_by_host`, `handler_threw`, `server_stopping`
and `session_expired`.

- An eviction for `MaxTotalOutgoingBytes` is `outgoing_limit_passed`, as for one client's
  limits, and a fault inside MqttWire is `connection_lost`, as for a lost link. The log tells
  them apart (events 24, 20 and 21).
- `session_expired` is rare: only a client that was about to resume its session as it expired
  ends with it ([sessions](#sessions)). `session_resumed` never appears: it is not the end of a
  connection.

**`mqttwire.refusal.reason`** says who refused, and why:

| Value | When | `mqttwire.reason_code` |
|---|---|---|
| `refused_by_host` | `OnConnectAsync` refused, also during the stop; or `OnAdmit` refused while the server was not stopping | the host's |
| `connection_limit_reached` | the server held `MaxConnections` | `quota_exceeded` |
| `authentication_timed_out` | `OnConnectAsync` did not answer in time | `server_unavailable` |
| `authentication_exchange_timed_out` | the client did not answer a challenge in time, or did not take it | `protocol_error` |
| `connect_timed_out` | no complete CONNECT within the deadline | none |
| `handler_threw` | `OnConnectAsync` or `OnAdmit` threw, or returned what cannot be used | `implementation_specific_error` |
| `malformed_packet` | the first packet, or an answer to a challenge, was malformed | `malformed_packet` |
| `protocol_error` | the first packet was no CONNECT, MqttWire's own checks refused it, or an exchange got a packet it does not allow | the code of that check |
| `closed_by_host` | you closed the connection from inside its own `OnAdmit` | the code given to `Close`, when it is an error |
| `server_stopping` | the server was stopping | `server_shutting_down`; none when no CONNECT had arrived; the host's own when `OnAdmit` refused during the stop |
| `server_fault` | a fault inside MqttWire (events 20 and 21) | none |

**`mqttwire.reason_code`** is the code the CONNACK carried, or would have carried where none
could be written: the name of the `MqttReasonCode` in snake case. It is left out when the code is
below `0x80`. The values: `unspecified_error`, `malformed_packet`, `protocol_error`,
`implementation_specific_error`, `unsupported_protocol_version`, `client_identifier_not_valid`,
`bad_user_name_or_password`, `not_authorized`, `server_unavailable`, `server_busy`, `banned`,
`server_shutting_down`, `bad_authentication_method`, `keep_alive_timeout`, `session_taken_over`,
`topic_filter_invalid`, `topic_name_invalid`, `packet_identifier_in_use`,
`packet_identifier_not_found`, `receive_maximum_exceeded`, `topic_alias_invalid`,
`packet_too_large`, `message_rate_too_high`, `quota_exceeded`, `administrative_action`,
`payload_format_invalid`, `retain_not_supported`, `qos_not_supported`, `use_another_server`,
`server_moved`, `shared_subscriptions_not_supported`, `connection_rate_exceeded`,
`maximum_connect_time`, `subscription_identifiers_not_supported`,
`wildcard_subscriptions_not_supported`, and `_OTHER` for a number MQTT does not define, which a
host may pass.

Two tags, because a code alone does not say who refused: `0x97` is the server's connection
limit, and a host may use the same code for limits of its own. Summed over
`mqttwire.refusal.reason`, the counter is by reason code.

## Reading them together

- **Refusals at `MaxConnections`.** A rise of `connection.refusals` with
  `mqttwire.refusal.reason` = `connection_limit_reached` means the server is full. Read it with
  `connection.active` **and** `session.away`: an away session takes a place of
  `MaxConnections`, and their sum is what the limit is held against. A server that refuses
  clients at 600 open connections of 1,000 has about 400 sessions away.
- **A growing queue, then `outgoing_limit_passed`.** `queue.length` and `queue.size` that grow
  from one collection to the next mean that clients read more slowly than you send to them. When
  `connection.duration` then counts ends with `outgoing_limit_passed`, clients are being
  disconnected for it, for their own limits or for `MaxTotalOutgoingBytes`; the log tells which
  (events 10 and 24). A queue that fills and empties between two sweeps does not show in the
  queues, but a client evicted in between shows in `connection.duration`.
- **Connections opened** are not an instrument of their own: the ends (the count of
  `connection.duration`) and the change of `connection.active` together give them.
- **Connections not admitted yet:** over HTTP/1.1, Kestrel's `kestrel.upgraded_connections` less
  `connection.active` gives them, for a host that serves no other WebSockets.
- **Messages and bytes** are counters: read their rates.

## Sessions

With [sessions](server.md#sessions) on, a connection in the metrics is a WebSocket from its
admission to its end, whatever becomes of its session:

| What happens | `active` | `away` | `duration` | `OnClosed` |
|---|---|---|---|---|
| A link ends and its session is kept | -1 | +1 | its reason | none |
| The client comes back and resumes | +1 | -1 | | `SessionResumed`, for the new connection object |
| It comes back while its old link is open | no change | no change | `taken_over`, for the old link | `SessionResumed`, for the new connection object |
| An away session expires, or ends otherwise | | -1 | | the session's reason |
| A link ends and its session with it | -1 | | the link's reason | the session's reason |
| It comes back while its old link is open, and the session ends before it could resume | -1 | | one for each link: the old one's reason, and the session's for the new one | the session's reason, for both connection objects |

- So with sessions on, the count of `connection.duration` is not the number of `OnClosed`
  calls. It shows the keep-alive timeouts and lost links of clients that come back, which your
  handler is never told of.
- A link that ends with its session can show two reasons: one that is lost while its session
  holds more than the limits allow is `connection_lost` here and `OutgoingLimitPassed` in
  `OnClosed`.
- While a client resumes over an open link, its session is away for a moment; a collection at
  that moment sees it so.

## Two hosts in one process

Two hosts in one process have two meters, both named `MqttWire.Server`, each with its own
factory as `Meter.Scope`. A listener that looks at the scope keeps them apart. **OpenTelemetry
does not:** it selects by name, so every provider in the process sees both meters and takes them
for one, also when each host has a provider of its own. Each provider then exports the other
host's numbers too. Every observable instrument, the counts of messages and bytes among them,
shows one host's value in place of the other's; what is recorded as it happens, the histogram of
the ends and the counter of the refusals, is added up over both hosts.

Give each host's provider a view that drops what comes from another factory:

```csharp
using System.Diagnostics.Metrics;
using OpenTelemetry.Metrics;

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

With it each host exports its own numbers, histograms included. What it does not solve:

- **One provider for both hosts.** It would take a tag on the meter, which would mark every
  series of every host for the sake of a rare one.
- **Another meter factory.** The view relies on the scope being the factory, which holds for
  .NET's own; a host with another factory has to check.
- **Hosts that do not trust each other.** None of this is a wall: code in one process can read
  all of it. Those need processes of their own.

## What a listener must not do

- **It must be fast and must not block.** An end and a refusal are recorded where their log line
  is written, and your listener's code runs there: on the sweep's thread for a deadline, so the
  connections after it are looked at later, and under the server's admission lock for a
  connection you close inside its own `OnAdmit`, so admissions wait. OpenTelemetry's listener
  only adds to its own sums in memory.
- **One that throws when an end or a refusal is recorded breaks nothing.** The exception is
  swallowed and the close goes on. The end is recorded once and never again: the listeners
  behind the one that threw do not get it.
- **One that throws when an instrument is published stops the host from starting.** The
  exception comes out of the instrument's creation, as it does for every library that has
  instruments, when the server is first resolved. It shows at once, and its stack names the
  listener at fault.

## Limits

- **The queues are up to 2 seconds late.** The sweep that enforces the deadlines adds them up
  every 2 seconds, so a value is up to 2 seconds old, plus the time of one sweep. Under load the
  sum is of moments a little apart; at rest it is exact. Before the first sweep that found a
  listener, and after a sweep that found none, the queues report nothing, not 0. After the
  server has stopped they report 0.
- **The totals count only while somebody listens.** Messages and bytes are counted while
  somebody listens to their instrument, and the sums go on from where they were when counting
  starts again. So a rate is right, and a total since the start of the process is not promised.
- **Bytes are bytes of MQTT.** WebSocket frames and TLS come on top. A write that fails or is
  aborted has been counted. Bytes read while a connection closes count, though they are thrown
  away; the bytes of a read for the answer to a challenge that was still waiting when the
  exchange ran out of time, or the server stopped, are never taken, and do not count.
- **Not there:** metrics of the client; numbers for one client, one topic or one session; what
  `TrySend` answered, and messages that expired while they waited; the QoS of a message and the
  packets that are not PUBLISH; the time `OnConnectAsync` took; the bytes parked in away
  sessions. `MqttTopicRouter` has `SharedMessagesDropped` of its own.

## What they cost

Measured before and after on one machine, a Windows 11 virtual machine on arm64 with 10 logical
processors, on .NET 10.0.16 and 11.0.1; a message's figure is the median over 12
processes a side ([the report](bench/2026-12-metrics.md), section 1):

| What | Measured | Limit |
|---|---|---|
| A message, nobody listening, one thread | +0.06 to +2.68 ns | At most 5 ns: met, in all 8 cases |
| A message, a listener, one thread | +2.13 to +9.87 ns | At most 10 ns: met, in all 8 cases. On .NET 10 `FanOut_TrySend` met it only narrowly, at +9.87 ns, with an interval that reaches over 10 |
| A message on four threads, with or without a listener | Reported, not decided | None |
| One sweep of 12,000 connections, nobody listening | No change | At most 5 % more: met |
| One sweep of 12,000 connections, a listener | About 42 µs more (+43.4 on .NET 10, +41.6 on .NET 11): 3.62 and 3.46 ns for each connection, once every 2 seconds | At most 5 ns for each connection: met |
| An idle connection | No change shown: from -14 to -56 bytes, with a listener from -66 to +5 | No change: `MqttWireConnection` has no field for the metrics |

- **Two limits are not the first ones.** The first limits, 1 ns more for a message without a
  listener and a tenth more for a sweep with one, were missed; the owner set the present ones on
  2026-12-17, after seeing the figures, with the code as it is
  ([the design](specs/2026-12-16-metrics-design.md#10-decided-by-the-owner-2026-12-16), items 5
  and 6; [the report](bench/2026-12-metrics.md) keeps the results that missed).
- **Without a listener a message costs a few nanoseconds at most,** a check for each count.
- **With a listener, 2.1 to 9.9 ns for a message on one thread.** The limit was met, on .NET 10
  narrowly: that run shows that it was met, not that there is room under it.
- **Messages and bytes are counted in cells, one for each processor,** read when somebody
  collects. A `Counter<long>` in the same place, with OpenTelemetry listening, cost 133 to 188 ns
  more for a message on four threads, since every core would write one shared line.
