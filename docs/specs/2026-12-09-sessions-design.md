# Sessions that survive a reconnect

MQTT 5 sessions in the server and in the client, for issue #43: a client that asks for a session
and comes back before it expires finds its subscriptions in force, gets again the QoS 1 and 2
messages it had not acknowledged, and gets the messages the host sent it while it was away. It
amends section 3 ("What it is not"), section 6.2 ("Public API: the server"), section 6.3
("Public API: the client", the reconnecting client among it), section 6.4 ("The codec"),
section 6.6 ("The server connection": "Admission and takeover", "Sending", "QoS 1 and 2 inside a
connection", "Closing, bounded", "When the host stops"), section 6.7 ("What is done with each MQTT
property"), section 6.9 ("The client connection"), section 6.12 ("Logging"), section 6.13
("Tests") and section 6.14 ("Measurement and the memory target") of
[the design](2026-11-19-mqttwire-design.md), which stays the authority for everything else, and
section 4 of [the limits across connections](2026-12-07-limits-across-connections-design.md).

It is for both sides. The codec changes for both (section 7): the CONNECT gains the Clean Start
flag and a Session Expiry Interval for the client to write, and the CONNACK a Session Present
flag for the server to write. Both default to what is written today, so a side that does not
use them sends the same bytes as before. Nothing in `src/MqttWire/Link` changes.

Status: written on 2026-12-09, before the change, and built; the details below follow the code as
built. The choices of section 9 were made by Claude, for the owner to check in the review of the
pull request.

Amended since: [subscription identifiers](2026-12-12-subscription-identifiers-design.md), for
issue #45, amends section 5.3: the reconnecting client subscribes again, on the connection that
resumes a session, to a remembered filter whose replacement the server did not confirm.
[Credit in chunks](2026-12-14-credit-in-chunks-design.md), for issue #72, amends "Across the
server" in section 4.5: a link takes credit from the server's total for what waits on it; it
gives that credit back with what waits when it begins to close, so an away session holds none,
and what was parked enters the total on attach as the bytes that wait again, without credit.
While what was parked has the total past its limit, no connection queues out of the credit it
holds: it asks the relief for room, as a charge does. The text below is as it was approved.

## 1. Intent

Today every connection starts empty and ends empty (design 3): QoS 1 and 2 are complete
exchanges inside one connection, and a client that loses its socket loses with it whatever was
in flight and whatever the host sent while it reconnected. A host that wants more has to build
it above MqttWire, and it cannot, because only MqttWire knows which deliveries the client had
not acknowledged.

MQTT 5 has the answer in the protocol: Clean Start 0 and a Session Expiry Interval over 0 ask the
server to keep the session, and Session Present 1 in the CONNACK says it did. MQTTnet, MQTT.js
and most clients use it. What a session holds (MQTT 5, 4.1) is, on the server, the
subscriptions, the QoS 1 and 2 messages sent and not completely acknowledged, the messages that
wait for the client, the QoS 2 messages received and not completely acknowledged, and the
session's expiry; on the client, the QoS 1 and 2 messages it sent and the QoS 2 messages it
received that are not completely acknowledged.

MqttWire is a connection server: the host keeps the subscriptions. So the server's part of a
session is what only it can keep, the exchanges and the queue, and **the host's connection
handle**: a host keeps its subscriptions against an `MqttWireConnection`, so the session keeps
that object across links, and the subscriptions stay in force without a new SUBSCRIBE because
the host never sees them end.

## 2. Goals, non-goals, anti-goals

Goals:

- A host turns sessions on with one option and changes nothing else: its subscriptions,
  `MqttTopicRouter` included, keep working across a reconnect, because the connection it holds
  stays the same object.
- A client that asks for no session, and a server that grants none, behave exactly as today, and
  cost what they cost today.
- Every byte and every message a session holds is bounded per client and in time, as a
  connection's are; the server's caps of #40 count away sessions too (section 4.8).
- The client keeps a session in an object the application holds, so that one survives the
  `MqttWireClient` instances of the reconnecting client.

Non-goals:

- **Sessions that survive the process.** A session lives in memory; the server's stop ends every
  session, as it ends every connection. A host that needs more stores what it needs itself.
- **Queuing for a client that never connected, or that asked for no session.** `TrySend` to a
  connection that has ended still answers `NotOpen`.
- **Will messages and the Will Delay Interval**, which belong with sessions in MQTT 5 but are not
  implemented (design 3).
- **The client's subscriptions.** The reconnecting client remembers its own filters, as it does
  today, and subscribes again only when the server says it kept no session.

Anti-goals:

- A host has to know whether a client is connected now to send it a message.
- A session that nobody comes back for holds memory past its expiry.
- An away session lets a host queue without a bound, or holds memory that `MaxConnections` and
  `MaxTotalOutgoingBytes` do not see.
- A connection without a session pays for sessions on a hot path: more than a null check.

## 3. The server's options

One new option on `MqttWireServerOptions`:

| Option | Default | What it does |
|---|---|---|
| `MaxSessionExpiryInterval` | `TimeSpan.Zero` | The longest a session is kept for a client that is away. Zero, the default, keeps none: a client that asks for one gets CONNACK Session Expiry Interval 0, as today. Otherwise a client's Session Expiry Interval is capped to it, and the CONNACK says the interval the server uses whenever it differs from what the client asked. Whole seconds; at most 4,294,967,295, which MQTT means as "never expires". |

The validator refuses a negative value, one over 4,294,967,295 seconds, and one with a fraction of
a second.

## 4. The server

### 4.1 The session and its links

A session is an internal object, `ServerSession`, made in the admission step for a client whose
CONNECT asks for a Session Expiry Interval over 0 on a server that grants one, and never for any
other client. It holds:

- **The handle**, the `MqttWireConnection` of the session's first link: the object the host was
  given in `OnAdmit`, keeps its subscriptions against, and sends to. It stays the same object
  until the session ends; `OnClosed` is called for it once, then.
- **The current link**, an `MqttWireConnection` too, which runs the socket: the handle itself for
  the first link, a new object for each later one; or none while the client is away.
- **What is parked** while the client is away: the queue of waiting deliveries, the exchange
  records with the messages of the deliveries in flight, the last packet identifier handed out,
  and the bytes these count.
- **Its expiry**: the Session Expiry Interval the server granted, which the CONNECT of each link
  and a DISCONNECT of the client set, and the moment the client went away.
- **Its lock.** The lock order is: the registry's, then a session's, then a link's send path.

A link knows its session in one field (`_session`), null for a connection without one. The host
sees only the handle:

- `OnSubscribe`, `OnUnsubscribe` and `OnPublish` of a later link are called with the handle.
- `TrySend` on the handle goes to the current link, as a send on a connection without a session
  does; while the client is away it parks the message (section 4.5). A send on a connection
  without a session reads one null field more than before; what it costs is in section 12.
- `Close` on the handle ends the session: it closes the current link with `ClosedByHost`, or,
  while the client is away, ends the session at once, with `OnClosed` queued to the thread pool,
  since it never runs inside the host's own `Close`.
- `MqttWireServer.TryGetConnection` and `ConnectionCount` count the handle, connected or away.

### 4.2 Admission, resumption and takeover

The admission step (design 6.6, "Admission and takeover") finds the connection that has the
client id, as today. What follows depends on the CONNECT and on what it finds:

| The new CONNECT | What has the client id | What happens |
|---|---|---|
| any | nothing, or a connection without a session | As today. A session is made for the new connection when it asks for one and the server grants it; the CONNACK says Session Present 0. |
| Clean Start 1 | a session | As today's takeover: `OnAdmit(new, replaces: handle)`; when the host accepts, the session ends with `TakenOver`, its link (when connected) closed with DISCONNECT `0x8E`, and `OnClosed(handle, TakenOver)` called; the new connection starts empty, with a session of its own if it asks for one, and Session Present 0. |
| Clean Start 0 | a session | **Resumption.** The new connection's `SessionPresent` is true, and `OnAdmit(new, replaces: handle)` is called. When the host accepts, the new connection becomes the session's link and the handle stays the host's: the CONNACK says Session Present 1, and `OnClosed(new, SessionResumed)` is called once the new link is attached, so that every connection `OnAdmit` accepted still gets one `OnClosed`, and the host can let go of whatever it made for that connection in `OnConnectAsync`. The handle keeps its `State`. |

A host tells a resumed session from a new one by `MqttWireConnection.SessionPresent` in `OnAdmit`
(and `MqttConnectRequest.CleanStart` in `OnConnectAsync`). Refusing a resumption leaves the
session as it was, away or connected.

**Attaching.** When the session is away, the new link is attached in the admission step: under the
session's lock and its own send path's, the parked queue and records move into it and it becomes
the current link. When the session's link is still connected (the client came back before the
server saw the old socket die), that link is closed with DISCONNECT `0x8E` and keeps the session
(section 4.3); the new link waits, in its connect phase, until the old link's run has ended and
parked what it held, which the old link's close deadline bounds, and is attached then. Should the
session end meanwhile (the host closed it, the server stopped), the new link is aborted without a
CONNACK and `OnClosed` reports for it why the session ended; the client connects again and starts
clean.

**After the CONNACK**, in this order on the send path (MQTT 5, 4.4 and 4.6):

1. PUBREL for every delivery that had its PUBREC, in the order the PUBRECs came.
2. Every delivery that had no PUBACK or PUBREC, again, with DUP 1 and its first packet
   identifier, in the order it was first sent. Its acknowledgement deadline starts again. These
   count against the client's new Receive Maximum: when it is smaller than what is in flight,
   the rest are sent again as acknowledgements free places.
3. The messages that waited, in the order the host sent them, as usual.

A client that comes back with a smaller Maximum Packet Size than the link before it is not sent
what has become too large for it: before the new link takes them, each waiting message and each
delivery in flight that still has its message is checked against the new size, and those too
large are dropped, as MQTT has the server discard a packet too large for the client "as if it
had completed sending" it (MQTT 5, 3.1.2.25). The host is not told, since the client asked for the
smaller size; a delivery in flight that is dropped frees its packet identifier.

The client's own QoS 2 publishes that wait for PUBREL are remembered across the gap, so a
PUBLISH it sends again is answered PUBREC without reaching the host a second time.

### 4.3 What ends a session, and what keeps it

A link's end keeps its session when the session's Session Expiry Interval is over 0, the server
is not stopping, and the link ended for one of these reasons, which are the client's or the
network's:

- the connection was lost, the client disconnected (with its last Session Expiry Interval over 0),
  and a resumption that took the session to a new link;
- the keep-alive, partial-packet, write and acknowledgement deadlines;
- a malformed packet, a protocol error, the receive maximum passed.

Every other reason ends the session with the link, and the host's `OnClosed(handle, reason)`
reports it: the host closed it (`ClosedByHost`), an outgoing limit (`OutgoingLimitPassed`, for
the connection's or the server's), a message too large to send, a handler that threw, the
server's stop, and a takeover by a clean start.

A link that keeps its session parks it when its run ends, not when it begins to close: in the
hold of the registry's lock, the session's and the link's send-path lock that ends the run.
Between the two, the link writes nothing more, and a message the host sends then goes to the
session's own queue; when the run ends, what waited on the link is put in front of it, so the
messages keep the order the host sent them in, and none is lost. The control packets that waited are
dropped: they were answers, and MQTT has the client send again what they answered.

A Session Expiry Interval in a DISCONNECT changes the session's: 0 ends the session with the link
(`ClientDisconnected`), more than 0 keeps it, capped as in the CONNECT. A client whose CONNECT had
0 may not ask for more in its DISCONNECT (MQTT-3.14.2-2): that is a protocol error, `0x82`.

### 4.4 Expiry

The sweep looks at the away sessions every time it runs (every 2 s), in a hold of the registry's
lock: one whose Session Expiry Interval has passed since its link ended is removed from the
client-id table, and `OnClosed(handle, SessionExpired)` is queued to the thread pool, since no
host code runs on the sweep's thread. What it held goes back to the pools then. An expired
session therefore holds its memory up to one sweep past its expiry. An interval of 4,294,967,295
seconds never expires.

The registry keeps each away session's place in its list of away sessions, so ending one is one
swap: the sweep or the stop that ends many at once holds the registry's lock for as many steps,
not for their square.

A CONNECT for the client id of an away session that has expired, but that the sweep has not yet
reached, ends that session the same way during its admission, before Session Present is decided:
it is never resumed, and gets Session Present 0. Only the reclaiming of a session nobody asks for
waits for the sweep.

The server's stop ends every away session with `ServerStopping`, in the same way, and waits for
their `OnClosed` as it waits for the connections'.

### 4.5 The bounds of a session

**Per client.** A session counts what it parks against the same limits as a connection, and a
send that would pass one ends the session, as it evicts a connection:

| What | Bound | Past it |
|---|---|---|
| Messages queued while away | `MaxOutgoingMessages` (1,000) | the session ends with `OutgoingLimitPassed`; `TrySend` answers `Evicted` |
| Bytes queued while away, with the messages in flight it keeps | `MaxOutgoingBytes` (1 MiB): topics, payloads and properties | the same |
| A message too large for the client's last Maximum Packet Size | | the session ends with `MessageTooLargeToSend`; `TrySend` answers `TooLarge` |
| Deliveries in flight, kept with their messages for sending again | the client's Receive Maximum, at most 256 | the window, as today |
| Time away | the Session Expiry Interval, at most `MaxSessionExpiryInterval` | the session expires |
| A message's lifetime | its Message Expiry Interval | dropped when it would be written, as today; a delivery in flight is sent again whatever its lifetime, since its onward delivery had begun (MQTT 5, 3.3.2.3.3) |

A session keeps, for each delivery in flight at QoS 1, and at QoS 2 until its PUBREC, the message
(its topic, payload and properties, referenced and not copied, as a waiting one is). While the
client is away these bytes count against `MaxOutgoingBytes` with the queue's; on a connected link
the client's window bounds them, as it bounds what is in flight today. A connection without a
session keeps none of it.

The bounds hold at the moment the session is parked too. When a link's run ends, what it would park
(its waiting deliveries, what the host sent while it ended, and the messages in flight) is checked
against `MaxOutgoingMessages` and `MaxOutgoingBytes`; past either, the session ends with
`OutgoingLimitPassed` instead of being kept. A message the host sends while the link ends counts
what the link still holds with what is parked, so it is refused, and the session ends with the
link, rather than taken and found past the bound only when the link parks.

All QoS are parked while the client is away, QoS 0 too: the host chose the QoS, and a session
that drops QoS 0 would deliver a stream out of order once the QoS 1 messages around it came.

**Across the server** (amends [the limits across connections](2026-12-07-limits-across-connections-design.md),
section 4 and 5.1):

- `MaxConnections` counts an away session as a connection: its handle stays in the client-id
  table, which is what the cap counts. A client that resumes replaces its own session, and so
  always has a place, as a takeover does.
- `MaxTotalOutgoingBytes` counts what waits on connected links, as before. What an away session
  parks is outside that total: it is bounded by `MaxOutgoingBytes` per session and so, across
  the server, by `MaxConnections` × `MaxOutgoingBytes`. When the link is attached, what was
  parked enters the total, without a check, since it is no more than it was before.

**How the host learns.** A message parked is `Taken`. A message that passes a bound is not taken,
and the session ends with the reason `OnClosed` then reports, as for a connected client; nothing
is dropped silently except what MQTT drops (an expired message) and the waiting answers of a link
that ends.

### 4.6 The public API

| Member | What it is |
|---|---|
| `MqttWireServerOptions.MaxSessionExpiryInterval` | Section 3. |
| `MqttWireConnection.SessionPresent` | Whether this connection's CONNACK says Session Present 1: true on the new connection of a resumption, from before `OnAdmit`; false otherwise. |
| `MqttWireConnection.IsConnected` | Whether the connection has a link now: false for a session that is away, and for a connection that has ended. A host need not look: `TrySend` parks for an away session. |
| `MqttConnectRequest.CleanStart` | The CONNECT's Clean Start flag. |
| `MqttConnectRequest.SessionExpiryInterval` | The CONNECT's Session Expiry Interval, before the server's cap. |
| `MqttCloseReason.SessionResumed` | The reason `OnClosed` gives the new connection of a resumption once its link is the session's. |
| `MqttCloseReason.SessionExpired` | The reason `OnClosed` gives a session nobody came back for. |

New members of an enum are a breaking change for a host that switches over it without a default;
the changelog says so.

## 5. The client

### 5.1 `MqttClientSession`

A public, sealed class that holds a client's side of a session across `MqttWireClient` instances:

- `new MqttClientSession(TimeSpan expiryInterval)`: the Session Expiry Interval to ask for, more
  than zero, whole seconds, at most 4,294,967,295 seconds.
- `MqttWireClientOptions.Session`: the session a client connects with, or `null` for none, the
  default.
- `ExpiryInterval`, and `GrantedExpiryInterval`: what the last CONNACK said the server uses.
- One client at a time: `ConnectAsync` of a second client with a session that a connected client
  holds throws `InvalidOperationException`.

A client with a session connects with Clean Start 1 the first time the session is used and 0 every
time after, with the session's interval. A CONNACK with Session Present 0 clears the session; one
with Session Present 1 to a Clean Start 1 is a protocol error, as today.

### 5.2 What the client keeps, and sends again

While connected with a session, the client copies each QoS 1 and 2 PUBLISH it writes, encoded,
into a buffer from the shared `ArrayPool<byte>`, kept by the session under its packet identifier,
until the PUBACK or PUBREC; a successful PUBREC keeps only the identifier, for the PUBREL, until
PUBCOMP. The copy is made before the publish is handed to the send path, so an acknowledgement
always finds it. When the
connection ends, the session also takes the identifiers of the QoS 2 messages the client received
and has not had PUBREL for.

On a CONNACK with Session Present 1, before `ConnectAsync` completes, the client:

1. puts the kept identifiers back in use, so that no new publish takes one;
2. sends PUBREL for each released publish, in the order the PUBRECs came;
3. sends each kept PUBLISH again, as it was encoded with DUP 1, in the order it was first sent.
   Every one counts as in flight from the CONNACK on, and each is copied from the session, into
   the new client's pool, only when it is handed to the send path: when the server's new Receive
   Maximum has a place for it, and the bytes waiting to be written leave room for it within the
   1 MiB a stalled link may hold, which its own bytes then join until its write ends. The rest
   wait, as identifiers and sizes, and go as acknowledgements free places and writes end; a
   write's bytes count as given back only once its buffer is back in the pool, so that whichever
   of the two takes the room rents the next copy after it. The acknowledgement deadline of each
   starts when it is handed over. A new publish is refused with
   `SendQueueFull` while any waits, so none goes before them. A resumption therefore holds at
   most 1 MiB of copies beyond what the session keeps, however much it keeps. One larger than the
   server's new Maximum Packet Size cannot be sent (MQTT 5, 3.2.2.3.6): it is dropped from the
   session;
4. remembers again the QoS 2 messages it received, so that one the server sends again is not
   handed to the application twice.

A publish sent again has nobody waiting for it: the `PublishAsync` that sent it completed with
`ConnectionLost` when its connection was lost, as today. Its acknowledgement frees its place, and
nothing more. The application learns from the CONNACK (`MqttConnectAck.SessionPresent`) that the
server kept its session.

A client with no session keeps nothing and copies nothing, as today.

Only the client that holds the session changes it: what a client keeps, releases or forgets after
it has released the session, to a successor that may already have taken it, is ignored. A
`TryPublish` whose connection's end begins while the call runs, after the session kept its copy
and before the send path took the packet, therefore ends in one of two ways, decided under the
session's lock: while its client holds the session the copy is forgotten and the call reports
`NotConnected`; once the client has released the session the copy is the session's, the next
connection sends it, and the call reports the message taken. A publish reported as not sent is
never sent later.

### 5.3 The reconnecting client

`MqttWireReconnectOptions.SessionExpiryInterval`, `TimeSpan.Zero` by default: over zero, the
reconnecting client makes one `MqttClientSession` for its lifetime and connects every attempt with
it; the options its `ClientOptions` callback returns must then leave `Session` null. On a CONNACK
with Session Present 1 it does not subscribe again: the server kept the subscriptions. A filter
the application unsubscribed while the client was away is unsubscribed on the resumed connection
before `OnConnected`, as one unsubscribed during a re-subscribe is today; so is one whose
UNSUBSCRIBE was sent but had no UNSUBACK when the connection ended, since the server may still
keep it. Every UNSUBSCRIBE of a connection is counted for that, each on its own: those the
application makes, two of one filter included, and those the resumed connection makes itself.
The client forgets an ended connection in the same hold of its lock in which it notes what the
session may keep, so that an unsubscribe made as the connection ends either finds the connection,
and is counted, or finds its filter noted. With Session Present 0 it subscribes again as today. A session the server started anew
(Session Present 0) whose re-subscribe the connection's end cut short does not hold every filter:
when it is resumed, it is subscribed again, and what that re-subscribe was granted counts among
what the server may keep; so does the filter whose SUBSCRIBE was sent and had no SUBACK when the
connection ended, since the server may have made the subscription. The same holds for a
SUBSCRIBE of the application's: one whose connection ended before its SUBACK (`ConnectionLost`),
or whose wait was cancelled, is counted like an unanswered UNSUBSCRIBE, and its filter, which is
not remembered, is unsubscribed on the resumed connection. A resumed session thus holds what a
new one would: the remembered filters, and no other. `OnConnected` tells which through `MqttConnectedInfo.Ack.SessionPresent`.

## 6. Bounds and costs on the client

The client's kept publishes are bounded by the server's Receive Maximum (at most 65,535, and the
client's own `MaxPublishesInFlight`), each a copy of its packet; the received QoS 2 identifiers by
the client's 256. A resumption copies them again only as they are written, at most 1 MiB at a
time (section 5.2). Without a session nothing is copied.

## 7. The codec (amends 6.4)

| Type | Change | Which side writes it |
|---|---|---|
| `ConnectFields` | `ResumeSession` (default `false`, written as Clean Start 1; `true` writes Clean Start 0), `SessionExpiryInterval` (default `null`, written as no property) | the client |
| `ConnAckFields` | `SessionPresent` (default `false`) | the server |
| `DisconnectPacket` | already carries its properties; the server reads the Session Expiry Interval from them | the server |

With the defaults both write the same bytes as before, so the interop of a side that does not use
sessions is unchanged.

## 8. What changes for a host that does nothing

Nothing but one check MQTT asks for. `MaxSessionExpiryInterval` is zero, no session is ever made,
the CONNACK carries Session Expiry Interval 0 to a client that asks for one, and a CONNECT's Clean
Start 0 is accepted with Session Present 0, as today. The new members of `MqttCloseReason` are
never reported. A DISCONNECT that asks for a Session Expiry Interval over 0 after a CONNECT that
asked for 0 is now a protocol error (MQTT-3.14.2-2): the server answers DISCONNECT `0x82` and
`OnClosed` says `ProtocolError` where it said `ClientDisconnected`. The connection ended either way.

## 9. Decisions (Claude's, for the owner to check)

1. **The handle stays the host's object** (section 4.1), so subscriptions, the router and every
   host's own table work unchanged across a reconnect. The alternative, a new connection object
   per link with the host moving its subscriptions in `OnAdmit`, would make every host write that
   move, and `OnAdmit` must be quick and must not call back into the server.
2. **The new link gets `OnClosed(SessionResumed)`** right after it is attached, so that the rule
   "every connection `OnAdmit` accepted gets one `OnClosed`" still holds.
3. **QoS 0 is parked too** (section 4.5).
4. **Parked bytes are outside `MaxTotalOutgoingBytes`** (section 4.5), bounded by `MaxConnections`
   × `MaxOutgoingBytes`. Counting them would make the server's relief evict away sessions, which
   the relief cannot see in its walk of the slots without a second structure; this can follow if
   a host needs it.
5. **What ends a session** (section 4.3): the reasons that are the host's or the server's end it,
   those that are the client's or the network's keep it.
6. **A message that passes a bound ends the session** (section 4.5), as it evicts a connection,
   rather than being dropped while the session lives on: a session that silently loses messages
   is worse than one that ends with a reason the host is told.
7. **A smaller Receive Maximum on the new link holds the re-sending back**: the deliveries in
   flight are sent again only while the new window has room for them, the rest wait for
   acknowledgements to free places, as new deliveries do (section 4.2); none is sent past it.
8. **The client keeps encoded copies** of its unacknowledged publishes (section 5.2), the simplest
   way to send exactly what was sent, with DUP set.

## 10. Logging (amends 6.12)

| Event | What | Level, and what the line carries besides the client id |
|---|---|---|
| 25 | a session was kept: its link ended for a reason that keeps it (the link's own end is logged too, with its event) | debug; the Session Expiry Interval |
| 26 | a session was resumed by a new link | debug; how many deliveries are sent again |
| 27 | a session expired | debug |
| 28 | an away session ended, for a reason other than expiry (the host closed it, a bound, a takeover, the server's stop) | debug; the reason |

The end of a link that keeps its session is logged with its own event, as every end is; event 25
says the session lives on.

## 11. Tests (amends 6.13)

Unit tests over the in-memory link:

- The options: `MaxSessionExpiryInterval` defaults to zero; negative, over 4,294,967,295 s or with
  a fraction fails validation.
- Without sessions: a client that asks for one gets Session Expiry Interval 0 and Session Present 0,
  and its end is as today; a server with sessions and a client that asks for none, the same.
- Resumption: a client that comes back with Clean Start 0 gets Session Present 1; the host's
  `OnAdmit` sees `SessionPresent` and the handle as `replaces`; the handle is what `OnPublish` and
  `OnSubscribe` get on the new link; `TrySend` on the handle reaches the new link; the new
  connection gets `OnClosed(SessionResumed)` and the handle none.
- Expiry: an away session expires after its interval, is removed from the table and gets
  `OnClosed(SessionExpired)`; a capped interval shows in the CONNACK.
- Clean Start 1 to a session: Session Present 0, the old session ends with `TakenOver`.
- Sending again: QoS 1 and 2 deliveries without acknowledgement are sent again with DUP and their
  identifiers, in order; a QoS 2 delivery past PUBREC continues with PUBREL; messages queued while
  away follow, in order.
- Bounds: a session that parks past `MaxOutgoingMessages` or `MaxOutgoingBytes` ends with
  `OutgoingLimitPassed` and `TrySend` answers `Evicted`; an away session counts in
  `MaxConnections`.
- Takeover: a resumption while the old link is still connected closes it with `0x8E`, and the
  new link gets what the old one held.
- DISCONNECT with Session Expiry Interval 0 ends the session; one over 0 after a CONNECT with 0
  is a protocol error.
- The server's stop ends away sessions with `ServerStopping`.
- The client: a session asks for Clean Start 1 then 0; Session Present 1 sends again the kept
  publishes with DUP and the PUBRELs; Session Present 0 clears the session; two clients cannot
  hold one session.
- The reconnecting client does not subscribe again on Session Present 1.
- Allocation: `TrySend` on a connection without a session allocates nothing, as before, and on a
  connected session allocates nothing in the steady state either.

Interop: MQTTnet's and MQTT.js's clients resume a session against MqttWire's server; MqttWire's
client resumes a session against MQTTnet's server (with its persistent sessions turned on, which
MQTTnet's server leaves off by default) and against MqttWire's.

## 12. Benchmarks (amends 6.14)

- The idle-memory benchmark measures an idle connection with and without a session; without one
  it stays within the target of floor + 1 KB, and the unit tests' bound of 768 bytes holds.
- The codec's and the server's delivery benchmarks are measured before and after, on .NET 10 and
  .NET 11, to show what a connection without a session pays.

The results are in [the report](../bench/2026-12-sessions.md). Idle, a connection costs 658 to
694 bytes above the floor without a session and 736 to 783 with one: the target is met with
and without. The codec, the delivery encoding and the client measured as before. A message
that waits behind a held write, on a connection without a session, costs 1.5 to 2.1 ns more on
.NET 10 and 0 to 1.1 ns more on .NET 11, and allocates nothing, as before. The decision under
the lock therefore takes no out parameter for the redirect of 4.3, where a message sent while
the link ends goes to the session: a session's link that is no longer Active answers with an
internal value that is not a member of `MqttSendResult` and never reaches the host.
