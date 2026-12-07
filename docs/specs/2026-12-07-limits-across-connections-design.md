# Limits across connections: a cap on connections and a cap on the bytes queued for all of them

Two additions to `MqttWireServerOptions`, and what the server does with them, for issue #40. It
amends section 3 ("What it is not"), section 6.2 ("Public API: the server", the options),
section 6.6 ("The server connection": "Admission and takeover" and "Sending"), section 6.12
("Logging: why a connection ended") and section 6.13 ("Tests") of
[the design](2026-11-19-mqttwire-design.md), which stays the authority for everything else.

This is for the server only. Nothing in `src/MqttWire/Codec`, `src/MqttWire/Link` or the client
changes.

Status: written on 2026-12-07, before the change, and built as written. The choices of section 6
were made by Claude, for the owner to check in the review of the pull request.

## 1. Intent

Every limit in MqttWire is per connection: `MaxOutgoingMessages`, `MaxOutgoingBytes`,
`MaxPublishPayloadBytes`, the deadlines. Nothing bounds the server as a whole:

- **The number of connections.** A host can refuse past a count it keeps in `OnConnectAsync`,
  but that count races with every other connection's admission, and the host has already spent
  its authentication on a client it cannot take.
- **The bytes queued across connections.** With the defaults, 10,000 connections may each hold
  1 MiB on the way out: 10 GiB, which no host can see coming, since it cannot see what waits.

Kestrel caps open WebSockets (`MaxConcurrentUpgradedConnections`), but it knows nothing about
MQTT: it cannot answer with a CONNACK, and it cannot tell a connection that holds a megabyte from
one that holds nothing.

## 2. Goals, non-goals, anti-goals

Goals:

- A host caps the connections the server admits; a client past the cap is refused with a
  CONNACK that says why, before the host is asked anything.
- A host caps the bytes queued on the way out for all connections together; past it, the
  connections that have the most queued are evicted first, so that one slow reader is evicted rather
  than many healthy ones.
- Both are off by default and cost nothing when off: not an instruction on the send path, not a
  byte per connection.

Non-goals:

- **A limit on the rate of CONNECTs.** ASP.NET Core's rate limiter does it for any endpoint,
  with every policy (fixed window, sliding window, token bucket, concurrency, partitioned by
  address or anything else), and `MapMqttWire` returns the endpoint's convention builder:
  `app.MapMqttWire("/mqtt").RequireRateLimiting("mqtt")`. It refuses the WebSocket upgrade
  itself, with HTTP 429, before a socket or a buffer is taken, which is earlier and cheaper than
  anything MqttWire could do after the upgrade. MqttWire adds nothing to it.
- A cap on connections that are not admitted yet (Accepted, Authenticating). Their memory and
  their time are bounded by the connect and authentication deadlines (6.6) and their number by
  Kestrel's cap and the rate limiter.
- Metrics (#39). The counter of section 5.2 is one a metric could read; that is #39's to decide.

Anti-goals (failures even if it works):

- A connection with nothing queued is evicted while one that holds more stays open.
- A takeover, a client that reconnects with its own client id, is refused because the server is
  full: it replaces a connection, it adds none.
- The cap on bytes is passed while no connection is evicted, or more connections are evicted
  than needed to bring the total back under it.
- The cost of the cap falls on hosts that do not set it, or the counter makes cores that send
  to different connections wait for each other more than one atomic add each.

## 3. The options

| Option | Default | Meaning |
|---|---|---|
| `MaxConnections` | `null` | The most connections admitted at once, as `ConnectionCount` counts them. At least 1. `null` is no limit. |
| `MaxTotalOutgoingBytes` | `null` | The most bytes waiting to be sent for all open connections together: what `MaxOutgoingBytes` counts for each, less the one delivery it is writing (5.1). At least `MaxOutgoingBytes`. `null` is no limit. |

`int?` and `long?`, as Kestrel's own `MaxConcurrentConnections` is `long?`: no limit is the
absence of a value, not a magic number, and both bind from configuration. `MaxTotalOutgoingBytes`
is a `long` because the total of thousands of connections passes 2 GiB. It may not be lower than
`MaxOutgoingBytes`, so that one message that a connection may hold always fits the total; this is
also what makes the eviction of section 5.3 end.

## 4. `MaxConnections`

What is counted is what `MqttWireServer.ConnectionCount` returns: the connections in the
client-id table, from their admission until just before their `OnClosed`.

**Where it is checked.** Twice, both under the registry's lock:

1. **Before the host is asked** (`OnConnectAsync`), right after the server's own checks of the
   CONNECT and the check of the server's stop. A server that is full refuses there, so that a
   client it cannot admit costs the host no authentication. This check reads the table under the
   lock for a moment, only when the option is set.
2. **In the admission step**, before `OnAdmit` (6.6, "Admission and takeover"). This one is exact:
   admission runs under the lock that adds to the table, so two connections that both passed the
   first check while the server had one place left cannot both come in. The host's `OnAdmit` is
   not called for a connection refused here.

**A takeover is never refused for the cap.** A connection whose client id is in the table
replaces the connection that has it, so the count does not change: both checks let it through
when the table holds its client id, even when the server is full. That includes a client whose
old connection is closing but not yet gone, which is the common case of a client that lost its
network and reconnects.

**The refusal.** CONNACK `0x97` (quota exceeded) with the reason string "The server has reached
its connection limit.", shaped as every reason string is (the client's Request Problem
Information and Maximum Packet Size). `0x97` rather than `0x89` (server busy): MQTT 5 defines
`0x97` as "an implementation or administrative imposed limit has been exceeded", which is what
this is; `0x89` says nothing about why. MqttWire's reconnecting client treats both as temporary
and retries with its backoff, and so do MQTT.js and MQTTnet.

The connection was never admitted: no `OnClosed`, and the log line is a new event (section 7).

## 5. `MaxTotalOutgoingBytes`

### 5.1 What is counted

What waits: the sum, over every connection that is not closing, of what that connection counts
against `MaxOutgoingBytes` less the one delivery it is writing. So the topic, the payload and the
properties of every message queued behind a write, and the control packets that wait (6.6,
"Sending"). A delivery enters the total when it is queued and leaves it when it is taken off
the queue to be written, or dropped; a control packet when it is added behind a write and when
its batch is handed to the link. Each change is made in the same hold of the connection's lock
as the change of its own count.

**A message written at once is not counted,** nor is the write a connection has handed to the
link. This is what the issue asks for, the bytes queued, and it is what keeps the counter off the
hot path: a client that keeps up, whose writes complete at once, never touches it (5.2). What
it leaves out is bounded without it: one delivery per connection, at most `MaxOutgoingBytes`,
and the connections by `MaxConnections` or by Kestrel. Counting it, as a first version of this
design did, cost two atomic adds on one shared line for every message, and four cores that sent
at once to clients that kept up took 4.3 to 4.6 times as long for each message
([the report](../bench/2026-12-limits-across-connections.md), section 4).

**A connection that begins to close leaves the total at once,** with whatever still waits for
it, in the hold of its lock that moves it to Closing. From that hold on nothing is added to it and
nothing more is taken away from it until its send path drops what it holds (6.6, "Closing,
bounded"), so the total stays the exact sum over the connections that are not closing. What a
closing connection still holds goes back to the pool when its write in progress ends: at once
for a link that is idle, when its abort completes for one with a write stuck, at the close
deadline (2 seconds) at the latest. So memory can exceed the cap by what closing connections
hold, for no longer than that. This is what lets an eviction count as relief the moment it is
decided, and so evict no more connections than needed (section 5.3).

### 5.2 The counter, and what it costs

One `long`, changed with `Interlocked.Add`, in an object of its own that the server holds only
when the option is set. The connection reads the server's reference once per decision; when it
is `null`, nothing else happens: no atomic, no branch beyond the null check, no field per
connection. A pool that throws after a charge (the queues' or the control buffer's) has to give
the charge back; that undo sits in small methods of its own, called only
when the counter is there, so that the method that decides on a delivery keeps no exception
handler of its own and is, without the option, the one it was before.

When it is set, a delivery written at once costs nothing more, and one that waits two atomic
adds (one when it is queued, one when it is taken off the queue); a control packet that waits
costs two, and an answer written at once none. The counter sits alone on its cache line, padded
on both sides, so that its writes do not invalidate the lines of the server's fields that every
send reads (the options, the clock, the pool) on other cores: the only sharing is of the counter
itself, by the cores that queue at the same moment.

A charge is an add followed by a check: `Interlocked.Add` returns the new total, and an add that
took it past the cap is taken back at once with a second add. Two cores near the cap may so see
a total a moment too high and both look for relief; section 5.3 finds the room there and evicts
nothing. A compare-exchange loop would avoid that but costs a retry per collision on every
charge, not only near the cap.

### 5.3 Past the cap: the largest first

A message (or a control packet that would wait) whose charge would take the total past the cap
is not taken in that hold. The caller, outside the connection's lock, asks the server for room:

1. Under one lock of the server's (relief is rare, and one relief at a time cannot evict twice
   for one shortfall), it checks the total again: another relief may have made the room already,
   and then nothing is evicted.
2. Otherwise it walks the connection slots, as the sweep does, without the registry's lock, and
   finds the open connection that has the most bytes waiting now. The caller's own connection is
   one of them, with what waits for it, not with the message it wants to add: the message is not
   queued yet, and a connection with nothing waiting is never the one evicted to make room for
   others.
3. That connection is evicted, with DISCONNECT `0x97`, as `MaxOutgoingBytes` evicts. What waits
   for it leaves the total in that close (section 5.1), so the check of step 1 sees the room at once.
   The host's `OnClosed` gets `OutgoingLimitPassed`, as for the per-connection limit; the log
   tells the two apart (section 7).
4. Back to step 1 until there is room, or until the caller's own connection was the one
   evicted.

Then the caller takes the message as it would have: there is room. When its own connection was
the one evicted, `TrySend` answers `Evicted`, as it does for the per-connection limits, and an
answer to the client is dropped with its connection, as for the per-connection limits.

**It ends.** Each turn evicts one open connection that has bytes waiting, or finds room, so it turns at
most once per connection. Since the cap is at least `MaxOutgoingBytes` and a message is never
over that (it would be `TooLarge`), the caller's connection, once it is the largest or the only
one left, makes room by its own eviction. A walk that finds no connection with bytes waiting (all
of the total is in charges being made at that moment) evicts the caller's connection.

**What it costs.** Nothing until the cap is reached. Then one walk of the slots per eviction,
reading two integers per connection: tens of microseconds for ten thousand connections, on the
thread that sends, which is the price of the eviction itself. The walk runs under the server's
relief lock and never under a connection's or the registry's; the eviction takes the evicted
connection's lock, which is the order every close takes, and calls no host code (`OnClosed` runs
later, on the thread pool), so no lock is ever taken in the opposite order.

**Why not the sweep.** The sweep runs every 2 seconds; in between, a burst can queue
`MaxOutgoingBytes` for every connection. The cap is a hard bound only if it is checked where the
bytes are added.

## 6. Decisions (Claude's, for the owner to check)

1. The rate of CONNECTs is left to ASP.NET Core's rate limiter (section 2), which MqttWire
   documents in the README instead of reproducing.
2. `0x97` for the connection cap, not `0x89` (section 4).
3. Past the byte cap the largest queue is evicted first, counted without the message being
   added (section 5.3); the alternative, refusing the message and evicting the connection that
   sent it, would evict a healthy client whose message happened to come last.
4. A connection evicted for the server's cap is reported to `OnClosed` as `OutgoingLimitPassed`,
   with no new member of `MqttCloseReason`: to the host it is the same thing, a connection that
   held too much on the way out. The log line has its own event, for the operator.
5. No new `MqttSendResult`: the message is either taken, after the room was made, or its
   connection was evicted (`Evicted`).

## 7. Logging (amends 6.12)

| Event | Reason | Level, and what the line carries besides the client id |
|---|---|---|
| 23 | connection limit reached: the server was full, and the CONNECT was refused with CONNACK `0x97` | debug |
| 24 | server outgoing limit passed: the connection had the most bytes waiting when the server's total reached `MaxTotalOutgoingBytes`, and was evicted | debug |

Event 23 is an end before admission, like events 3, 4 and 5: logged, never reported to
`OnClosed`. Event 24 is reported as `OutgoingLimitPassed`.

## 8. Tests (amends 6.13)

Unit tests over the in-memory link, with the harness:

- The options: both default to `null`; `MaxConnections` below 1 and `MaxTotalOutgoingBytes`
  below `MaxOutgoingBytes` fail validation.
- `MaxConnections`: a client past the cap gets CONNACK `0x97` with the reason string and
  `OnConnectAsync` is not called; a client that takes over its own client id while the server is
  full is admitted; a place freed by a close is taken by the next client; two clients that both
  pass the first check with one place left are settled by the admission step (one in, one
  refused, `OnAdmit` called once); events 23.
- `MaxTotalOutgoingBytes`: the total is the sum of what waits on the connections, through
  queued deliveries, waiting control packets, dropped expired deliveries and closing, leaving out
  the delivery each is writing, and is back to 0 when every connection has closed; a message
  written at once is taken with the total at the cap, and evicts nobody; a message that would
  wait and pass the cap evicts the connection that has the most waiting, not the sender, and is
  taken; a sender that has the most waiting is evicted itself and `TrySend` answers `Evicted`; a
  connection with nothing waiting is never evicted; an answer that passes the cap makes room the
  same way; `OnClosed` says `OutgoingLimitPassed`, event 24.
- A pool that throws after a charge, the queues' for a message that waits or the control
  buffer's for an answer that waits, ends the connection as before and leaves nothing in the
  total.
- Allocation: `TrySend` with the cap set allocates nothing in the steady state, as without it.
- A stress test: many threads send to many connections with a cap set, half of the links held,
  so that the cap is passed again and again; once the senders have finished the total is exactly
  the sum of what waits on the open connections, and within the cap; it is 0 once every connection
  has ended, every connection gets one `OnClosed` and every buffer is back.
- Interop: an MQTTnet client refused for the connection cap sees `QuotaExceeded` and the reason
  string.

Benchmarks: `TrySend` with writes held, before and after the change with no cap set (the cost
for hosts that set none), and with and without the cap after it (the cost of the counter).
