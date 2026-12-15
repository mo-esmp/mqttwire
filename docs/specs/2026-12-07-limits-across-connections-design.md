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

Amended since: [the link work of an eviction outside the relief lock](2026-12-13-eviction-outside-the-relief-lock-design.md),
for issue #64, amends section 5.3: under the relief lock a candidate is only moved to Closing,
which takes what waits for it out of the total; the caller logs its end, returns its buffers and
aborts its link, or writes its DISCONNECT, once the lock is released and it has decided again on
its own message.
[Credit in chunks](2026-12-14-credit-in-chunks-design.md), for issue #72, amends sections 5.1,
5.2 and 5.3: a connection that has bytes waiting takes its share of the total a chunk at a time
and counts its queue against that under its own lock, so the total is what waits and the credit
the connections hold unused, no longer the exact sum of what waits; within an eighth of the cap
it is counted as below; and a relief takes unused credit back before it evicts anyone. Of the
"6.2 to 8.8 times" that section 5.2 quotes from the measurement, the 8.8 is from a run that was
unsteady and is not to be relied on: the three steady runs gave 6.2 to 7.0 times.
The text below stays as it was approved.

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
  CONNACK that says why, and that tells an unauthenticated client nothing about the clients that
  are connected.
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
  itself, before a socket or a buffer is taken (with HTTP 429 when its `RejectionStatusCode` says
  so; its default is 503), which is earlier and cheaper than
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

**Where it is checked.** Once, in the admission step, after the host's `OnConnectAsync` has
accepted the client and before `OnAdmit` (6.6, "Admission and takeover"). It is exact: admission
runs under the lock that adds to the table, so two connections whose hosts accepted them while
the server had one place left cannot both come in. The host's `OnAdmit` is not called for a
connection refused here.

**Not before the host is asked.** A first draft also checked before `OnConnectAsync`, so that a
full server would spend no authentication on a client it could not admit. But that check has to
let a takeover through, and so depends on whether the client id is connected: a client that has
not authenticated could send CONNECTs with chosen client ids to a full server and learn, from
`0x97` or the host's own answer, which of them are connected. The check is made only once the
host has accepted the client, which tells it nothing it may not know. A full server therefore
still authenticates every client that arrives; the rate at which they arrive is the rate
limiter's to bound (section 2), and those not admitted yet are Kestrel's to count.

**A takeover is never refused for the cap.** A connection whose client id is in the table
replaces the connection that has it, so the count does not change: the check lets it through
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

**A connection that begins to close leaves the total at once, and lets go of what waits in
the same hold** (amends 6.6, "Closing, bounded", step 4). In the hold of its lock that moves it
to Closing, the connection takes what still waits for it out of the total, and takes the queue
of deliveries and the control packets away from itself; they go back to their pools once the
lock is released. Nothing is added to a closing connection, so the total stays the exact sum
over the connections that are not closing, and what it no longer counts is no longer held:
only the write in progress remains, whose buffer its write returns when it ends (6.8), and
whose payload is the host's. A first version left the queue attached until that write ended;
a write that never ended, which an abort does not guarantee, kept the queue for as long, while
the total counted it no more. This is what lets an eviction count as relief the moment it is
decided, and so evict no more connections than needed (section 5.3).

### 5.2 The counter, and what it costs

One `long`, charged with a compare-exchange and released with `Interlocked.Add`, in an object of
its own that the server holds only when the option is set. The connection reads the server's reference once per decision; when it
is `null`, nothing else happens: no atomic, no branch beyond the null check, no field per
connection. A pool that throws after a charge (the queues' or the control buffer's) has to give
the charge back; that undo sits in small methods of its own, called only
when the counter is there, so that the method that decides on a delivery keeps no exception
handler of its own and is, without the option, the one it was before.

When it is set, a delivery written at once costs nothing more, and one that waits two atomic
operations (one when it is queued, one when it is taken off the queue); a control packet that waits
costs two, and an answer written at once none. The counter sits alone on its cache line, padded
on both sides, so that its writes do not invalidate the lines of the server's fields that every
send reads (the options, the clock, the pool) on other cores: the only sharing is of the counter
itself, by the cores that queue at the same moment.

A charge is a compare-exchange: it reads the total, refuses the bytes when they are more than
the room left (`limit - total`), and writes the new total only if no other core changed it in
between, or tries again. Bytes that do not fit are never counted, not even for a moment, so no
core ever sees the total past the cap and looks for relief that is not needed; and since the
total never passes the cap, the room is never negative and the check cannot overflow, whatever
the cap, `long.MaxValue` included. (A first version added and then took a refused charge back
with a second add; for that moment another core could see the total too high and evict for
nothing, and a cap near `long.MaxValue` could wrap.) Two cores that charge at once retry, but
only messages that wait are charged.

What the sharing costs was measured (the report, section 8): four cores that each queue
messages behind held writes, on connections of their own, take 6.2 to 8.8 times as long for
each message with the cap set. That falls only on a broadcast to clients that have fallen
behind, the case the cap exists for; a server whose clients keep up does not pay it. It is the
price of an exact total. Credit taken from the total in chunks, and counted per connection,
would make the shared writes rare at the price of a total that is no longer exact; that is left
for an issue of its own.

### 5.3 Past the cap: the largest first

A message (or a control packet that would wait) whose charge would take the total past the cap
is not taken in that hold. The caller, outside the connection's lock, asks the server for room:

1. Under one lock of the server's (relief is rare, and one relief at a time cannot evict twice
   for one shortfall), it checks the total again: another relief may have made the room already,
   and then nothing is evicted.
2. Otherwise it walks the connection slots, as the sweep does, without the registry's lock, for
   the open connection that has the most bytes waiting, and counts those that have any. It rents
   and sorts nothing for this: in the usual overload, one reader that holds most of the total,
   evicting that one connection is the whole relief. The caller's own connection is one of the
   candidates, with what waits for it, not with the message it wants to add: the message is not
   queued yet, and a connection with nothing waiting is never the one evicted to make room for
   others. The walk reads each connection's figures without its lock, so it only nominates.
3. Before an eviction, it checks the total again, and asks the caller's connection, under its
   lock, whether what it wants to add would still wait: its write may have ended in the
   meantime, so that the message is now written at once, or the connection may have closed. When
   there is room, or nothing would wait any more, it stops.
4. The candidate is evicted, with DISCONNECT `0x97`, as `MaxOutgoingBytes` evicts, if something
   still waits for it when its lock is held, in the hold that moves it to Closing: since the walk
   its queue may have been written out, or the walk may have read two of its counts at different
   moments. When nothing waits, it is left open. What waits for it leaves the total in that close
   (section 5.1), so the check of step 3 sees the room at once. The host's `OnClosed` gets
   `OutgoingLimitPassed`, as for the per-connection limit; the log tells the two apart
   (section 7).
5. When the largest did not free enough and the walk counted more connections with bytes
   waiting, it walks the slots a second time, into two arrays rented from the shared pool for as
   many connections as the first walk counted (not for the slots, of which a server that once
   held many connections has many), sorts them by the bytes each has waiting, and takes them
   largest first: step 3, then step 4, for each, until there is room, or the caller no longer
   needs it, or the caller's own connection was the one evicted. Only the entries written are
   cleared before the connections' array goes back to the pool. Should more connections have
   bytes waiting by then than the arrays hold, the walk stops when they are full, and those it
   did not reach are left for the next relief.

**A walk that finds nothing is not believed.** A connection changes its two counts, what it holds
and what it is writing, in two statements under its lock, and a walk that reads them between
the two can take what waits for it for nothing. The eviction's own check under the lock makes a
figure that is too high harmless. One that is too low is not: when a single connection holds
the total, the walk then finds no candidate at all, and a relief that took its word would evict
the caller, a connection with nothing waiting, in place of the one that holds everything. So
when the first walk finds no connection with bytes waiting, the slots are walked again with each
open connection's lock taken for its figure, which waits for such a change to end. That costs a
lock per connection, in a case that needs two threads at one moment.

Then the caller decides again, in a new hold of its lock, as if the message had just come: it is
written at once, or charged, or, should the total be past the cap again by then, the caller asks
for room again. When its own connection was the one evicted, `TrySend` answers `Evicted`, as it
does for the per-connection limits, and an answer to the client is dropped with its connection,
as for the per-connection limits. An answer of the read path (a PUBACK, a PINGRESP) asks the same
way, and so is asked again before each eviction whether it would still wait.

**It ends.** Each candidate is either evicted or left open because its queue was written out
since the walk, which took its bytes out of the total; so one relief evicts each connection at
most once. Since the cap is at least `MaxOutgoingBytes` and a message is never over that (it
would be `TooLarge`), the caller's connection, once it is the largest or the only one left,
makes room by its own eviction. When the walk under the locks finds no connection with bytes
waiting either (all of the total is in charges being made at that moment), the caller's
connection is evicted, if it still needs the room. A relief that runs out of candidates without room has the caller decide again and ask
again; that goes on only for as long as other threads keep emptying the queues the walk chose,
and filling queues again, in the moment between a walk and its checks.

**What it costs.** Nothing until the cap is reached. Then one walk of the slots, reading two
integers per connection, and the eviction of the largest queue: no array, no sort. Only a relief
that has to evict more than one connection walks a second time, rents two arrays as long as the
connections that have bytes waiting, and sorts them: when many small queues have to go to make
room for one message, they go in one relief, not one walk each. The arrays come from the shared
pool and go back to it, so that relief allocates nothing while the pool holds them; the pool
gives up arrays that lie unused, and a later relief of that kind then allocates them again, in
proportion to the connections that have bytes waiting. The cost is on the thread that sends,
which is the price of the evictions themselves; the overload benchmark measures both kinds
(section 8). The walk runs under the server's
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
6. The total counts what waits, not the write each connection has handed to the link
   (section 5.1).
7. `MaxConnections` is checked only after the host has accepted the client (section 4): a full
   server spends an authentication on a client it then refuses, rather than tell clients that
   have not authenticated which client ids are connected.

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
- `MaxConnections`: a client past the cap gets CONNACK `0x97` with the reason string after
  `OnConnectAsync` accepted it, and `OnAdmit` is not called; on a full server a client the host
  refuses gets the host's answer whether its client id is connected or not; a client that takes
  over its own client id while the server is full is admitted; a place freed by a close is taken
  by the next client; two clients whose hosts accept them with one place left are settled by the
  admission step (one in, one refused, `OnAdmit` called once); events 23.
- The counter: a charge that would pass the cap counts nothing, with the cap at `long.MaxValue`
  and the total near it too; four threads that charge at the cap while a fifth reads the total
  never let it be seen past the cap.
- `MaxTotalOutgoingBytes`: the total is the sum of what waits on the connections, through
  queued deliveries, waiting control packets, dropped expired deliveries and closing, leaving out
  the delivery each is writing, and is back to 0 when every connection has closed; a message
  written at once is taken with the total at the cap, and evicts nobody; a message that would
  wait and pass the cap evicts the connection that has the most waiting, not the sender, and is
  taken; a sender that has the most waiting is evicted itself and `TrySend` answers `Evicted`; a
  connection with nothing waiting is never evicted, also when the walk chose it; a walk that
  reads the counts of the connection that holds the total between its two changes of them, and
  so finds nothing waiting anywhere, evicts that connection all the same, not the sender; one relief
  evicts many small queues, largest first, to make room for one message; a sender whose write
  ends while the first candidate is being evicted stops the relief, and its message is written at
  once; a sender that closes then stops it too, and answers `NotOpen`; an answer that passes the
  cap makes room the same way; `OnClosed` says `OutgoingLimitPassed`, event 24.
- The close: a connection that begins to close with its write stuck gives its queue and its
  waiting control packets back to their pools in that close, not when the write ends.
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
for hosts that set none), and with and without the cap after it (the cost of the counter). An
overload case (`TotalLimitOverloadBenchmarks`): 1,024 or 4,096 connections, each with a write
held and a small message waiting, fill the cap between them, and one message of half the cap
has to evict half of them; measured with a relief that walks the slots once per eviction and
with the one walk of section 5.3. And the usual overload: the small queues fill half the cap and
one connection the other half, so that evicting that one is enough; measured with a relief that
rents and sorts for every candidate and with one that only looks for the largest. And several
cores that queue at once (`ContendedHeld_TrySend`): four threads, each queueing batches behind
held writes on connections of its own, with and without the cap.
