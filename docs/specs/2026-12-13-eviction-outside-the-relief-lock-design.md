# Evictions for the server's total: the link work outside the relief lock

A change to the inside of `MqttWire.Server`, for issue #64. It amends section 5.3 ("Past the
cap: the largest first") of
[the limits across connections](2026-12-07-limits-across-connections-design.md): what of an
eviction happens under the relief lock, and when the rest happens. It also splits the close of
section 5.1 of that design, and of 6.6 ("Closing, bounded") of
[the design](2026-11-19-mqttwire-design.md), into two halves, without changing what a close
does or in which order. Everything else in those designs stands, and so does section 4.5 of
[the sessions' design](2026-12-09-sessions-design.md): what a session's link gives up when it
is evicted is the same.

This is for the server only. Nothing in `src/MqttWire/Codec`, `src/MqttWire/Link` or the client
changes, and no public API.

Status: written on 2026-12-13, with the change. The choices of section 7 were made by Claude,
for the owner to check in the review of the pull request. Changed on 2026-12-14 for that
review: how long an array the relief rents (4.2, 4.6), and that the finish gives every evicted
queue back before it touches a link (4.3, 4.5); decisions 7 and 8.

## 1. Intent

Past `MaxTotalOutgoingBytes`, a sender asks the server for room, and the server evicts the
connections that have the most waiting, under one lock, the relief lock (5.3). As built, each
eviction ran whole under that lock, on the thread that called `TrySend`: the move to Closing,
then the log line, the return of the detached queue and control buffer to their pools, and the
abort of the link, or the encoding and the write of its DISCONNECT.

Only the first of these makes room. The rest is work for the evicted client, and the abort of a
socket is a system call. A message that evicts thousands of small queues made thousands of
`Abort` calls under the lock, while every other sender that was short of room waited for it. It
falls only on a server that sets the option and has reached the cap, which is the moment the
option exists for.

## 2. Goals, non-goals, anti-goals

Goals:

- Under the relief lock, a relief does only what makes room and what decides whom to evict.
- The relief stays exact: it evicts a connection only while the total is short and the sender
  still needs the room, asked before each eviction (5.3, step 3).
- The room a relief makes goes to the message it was made for, as surely as it did before.
- A connection moved to Closing always gets the rest of its close, whatever fails in between.
- No field is added to `MqttWireConnection`, and the path of a message below the cap is the one
  it was.

Non-goals:

- **The evicting sender does not get faster.** It still does the link work of the connections
  it evicts, as section 5.3 says ("the cost is on the thread that sends").
- **The contention on the total itself** when several cores queue at once (section 5.2, and the
  report's section 8) is issue #72.

Anti-goals:

- A relief that evicts more than it did before in the common case, or evicts again because
  another sender took the room it made.
- A second lock, or the relief lock taken once for each victim.

## 3. Approaches

**A. Two halves; the sender finishes the evictions after it has decided again (chosen).** Under
the relief lock each victim is only moved to Closing. That hold already takes its bytes out of
the total, detaches what waits and registers the abort or takes the send path. The relief hands
what is left of each close back to the sender, which finishes them outside every lock. It
finishes them after it has decided again on its own message, for the reason of approach B, and
when that decision finds the total short again, after it has asked again.

**B. Two halves; the evictions finished as soon as the lock is released.** This is what the
issue first describes. It has a flaw that A avoids. The sender that made the room would spend
the time of all those aborts before it counts its own message. The senders that waited for the
lock get it at that moment, find the room, and take it. The first sender then finds the total
short again, evicts more connections, and goes to their links again, while the others take that
room too. One large message could evict far more than it needs. As built before this change,
the window between the end of the relief and the sender's new decision was a few instructions
long; approach A keeps it that short.

**C. Release the lock around each victim's link work and take it again for the next** (the
issue's first alternative). It keeps a pause between two evictions, in which the sender's write
can end and stop the relief (section 4.4, point 3). But it takes the lock once per victim, lets
another relief run between two evictions of this one, and still makes each waiting sender wait
for one abort at least. Not chosen.

**D. Hand the link work to the thread pool.** The sender would return at once. It costs a work
item for each relief, moves the price of an eviction off the thread that caused it, which 5.3
chose to keep there, and lets evictions pile up faster than the pool finishes them. Not chosen.

**E. Leave it.** The cost is bounded by the evictions of one relief and paid only past the cap.
The measurement (section 6) says what it is.

**Where the unfinished closes are kept.** A close between its two halves has to keep what its
hold detached: the queue, the control buffer, the link whose abort was registered. Keeping them
in fields of the connection would let the relief keep its victims in the array it already
rents, as the issue suggests, but every connection of every server would carry those fields,
about 40 bytes, for something that happens once in its life and only past a cap. They are kept
in a value instead (`PendingClose`, 48 bytes): on the stack for a close that finishes at once
and for the relief's first victim, and in one more array from the shared pool for a relief that
evicts more than one.

## 4. The design

### 4.1 A close in two halves

`BeginCloseWithStatus`, through which every close goes, becomes two methods that it calls one
after the other:

- `TryBeginClose`: the one hold of the send path's lock. It moves the connection to Closing,
  takes what waits for it out of the server's total, detaches the queue of deliveries and the
  waiting control packets (a session's link keeps its queue, as before), and either registers
  the abort of the link (a write is in progress) or takes the send path for the close. It
  leaves a `PendingClose`: the connection, the state it left, whether it was writing, the link
  to abort, and what was detached.
- `FinishClose`: outside every lock. It logs the end, gives what was detached back to its
  pools, and issues the abort, or encodes and writes the packet that carries the reason code
  and hands the WebSocket close to the link.

For every close but an eviction for the total nothing changes: the same steps, in the same
order, on the same thread, with nothing in between. `PendingClose` is a local of that call.

### 4.2 The relief

`MqttWireServer.TryMakeRoom` does what 5.3 says, with one difference: where it evicted a
connection it now only begins the eviction (`TryBeginClose`, with the check that something
still waits), and keeps the `PendingClose` in a `PendingEvictions` that its caller handed in by
reference. `PendingEvictions` holds the first eviction in itself and the others in an array it
rents before the first of them is moved. The array is rented for the evictions the relief
expects, not for every connection the second walk found: once the candidates are sorted, the
relief reads how many bytes are still missing and counts, from the largest queue down, how many
of them cover that. A walk that finds thousands of small queues for a message that needs two of
them rents for one, where an array for them all would be 48 bytes for each, allocated under the
relief lock when the pool has none that long. The figures are those of the walk, so the count
can be short: a queue may have been written out since, or another sender may have taken room.
The relief then begins the next eviction all the same, and the array is exchanged for a longer
one. The requester's own eviction, when nothing waits anywhere, is begun the same way. A caller
that asks again for the same message hands the same `PendingEvictions` in, with what the
relief before began still in it: the new ones go behind them, in a longer array if need be.

Step 4 of 5.3 now reads: *the candidate is moved to Closing, if something still waits for it
when its lock is held; what waits for it leaves the total in that hold, so the check of step 3
sees the room at once. Its end is logged, its buffers returned and its link aborted, or its
DISCONNECT `0x97` written, by the caller, once the relief lock is released (4.3).*

### 4.3 Who finishes, and when

The connection that asked for room does, in the two places that ask (`TrySend`, and an answer of
the read path), each now in a method of its own that is not inlined, so that the path of a
message that does not ask is the one it was:

1. ask the server for room, under the relief lock;
2. decide again, in a new hold of its own lock, as 5.3 says: the message is written at once,
   or counted and queued, or the total is short again;
3. if the total was short again in step 2, go back to step 1, with the evictions begun so far
   still unfinished;
4. give back what every eviction begun in step 1 detached, the queue of deliveries and the
   control packets' array, each to its pool;
5. finish every eviction begun in step 1, in the order they were begun: log its end, and abort
   its link or write its DISCONNECT. Each entry is cleared as it is done.

The total is short again in step 2 when another sender took the room in the moment between
the two steps, or when the relief began with the one queue there was and it freed too little
(5.3 leaves that to the next ask). Going to the links first would open, in just those cases,
the window approach B has: the room that is left would stand free for as long as the aborts
take, and the next relief would have to make it all again.

Step 4 comes before any link is touched because nothing needs those buffers any more and their
bytes have left the total: other senders may count as many again while the links take their
time, so a queue that waited for the links of the connections evicted before it would keep its
payloads alive beside the new ones. With 2,048 evictions and links that take 10 µs each, the
last queue would be held for 20 ms. A session's link keeps its queue for its run, as before
(4.1), and has nothing to give back here.

Steps 4 and 5 run in a `finally`: also when the relief or the decision throws, and also when
the requester itself was evicted, in which case its own close is among those finished and
`TrySend` answers `Evicted` after it, as before.

### 4.4 What is kept, and how

1. **The question before each eviction** (5.3, step 3). Unchanged: the total and
   `StillNeedsRoom` are asked before each move to Closing, and the relief stops when there is
   room or the requester no longer needs it.
2. **The tests' seam between two evictions.** Two tests change the sender while the first
   victim is being evicted, and assert that the next is left open. They did so from the first
   victim's `Abort`, which now runs when every victim has been chosen. The one thing a relief
   still calls between two evictions that a test can reach is the server's clock: the move to
   Closing stamps the time, in its hold. The tests' clock gets a callback on that read
   (`CountingTimeProvider.ReadingTimestamp`), and both tests use it. They prove what they
   proved, and pass before and after the change.
3. **How often the relief stops early.** Before, the time an abort took was time in which the
   sender's write could end, which stops the relief. Now the moves to Closing follow each other
   with nothing in between but the question, so in that race a relief may evict a connection
   it would have left open. This is accepted: the pause was the cost this change removes, not
   a rule of the design; it only ever helped when a write happened to end in those
   microseconds; and the relief still stops the moment the question says so.
4. **Every registered abort is issued.** A victim's move to Closing sets its abort in flight, or
   takes its send path, and its run does not end until that is undone. Between the move and the
   finish, the relief may throw: the clock, as the next victim is stamped, or the shared pool.
   The finish is in a `finally` of the caller (4.3), and no second half of a close throws. A
   test makes the clock throw on the second victim and proves that the first is aborted, logged
   and ended; another does the same for an answer of the read path, and a third makes the pool
   of the queues throw at the sender's new decision. What is not changed here: the connection
   whose own stamp threw has moved to Closing before its time is read, so it is left Closing
   with no abort registered and nothing detached, as a clock that throws leaves any close
   (section 8).
5. **The lock order, and no host code.** The finish runs outside the relief lock and outside
   every connection's lock, where the caller already was when it asked. `OnClosed` still runs
   later, on the thread pool: the run of an evicted connection waits for its abort to return
   and carries on there.

### 4.5 A connection between its two halves

It is Closing, with its abort in flight or its send path taken, for as long as the rest of the
relief and the requester's decision take: no link work, no host code. To everything else it
looks as a closing connection did in the moment between the hold and the abort:

- nothing is added to it, and the total does not count it;
- another relief skips it (it is not Active);
- the sweep's close deadline is measured from the stamp of the move, and an abort it issues
  meanwhile is either the one in flight, and then does nothing, or aborts a link whose close
  had the send path, which the DISCONNECT then finds aborted, as it could before;
- its run cannot end before the finish: it waits for the abort to return or the send path to be
  given up.

What this costs, and is accepted:

- **A registered abort has no second issuer.** While it is in flight the sweep's abort does
  nothing, so a victim's socket stays open until the thread that asked finishes it. That time
  was the hold of the relief lock; it is now the rest of the relief, the sender's decision and
  every repeat of the two (4.3, step 3), and the finishes of the victims before it. Neither
  loop has a bound, here or before, but each round is short and calls no code of the host's
  but its clock, and the `finally` is what the victims rely on.
- **A sender whose own write is free again does the link work before it writes.** When the new
  decision finds the sender's write ended, the message takes the send path in that hold, and
  is handed to the link after the finish, not before: for that long nothing is written to the
  sender, and what is sent to it waits. Before, this gap was a few instructions.
- **The evicted queues return to their pool after the decision,** so a sender that needs a
  queue for the first time in that decision takes another from the pool, or a new one, where
  before it could take one an evicted connection had just returned. They all return before the
  first link is touched (4.3, step 4), so they wait for the decision only, not for the links.

### 4.6 Cost

Below the cap, nothing: `TrySend` and the answer path call a method that is not inlined only
when the total refused the bytes. A close builds a 48-byte value on its stack in place of five
locals. No field is added to a connection.

Past the cap, the relief that evicts one connection rents nothing, as before. The relief that
evicts more rents a third array from the shared pool beside the two of 5.3, 48 bytes for each
connection it expects to evict after the first (4.2), and returns it when the evictions are
finished, with every entry written cleared. Counting how many it expects is one pass over the
sorted figures, from the largest down, that stops when they cover what is missing. The finish
visits each evicted connection twice, once for its buffers and once for its link. The issue expected the victims to fit the array of candidates; they do
not, without fields on the connection (section 3). A sender that has to ask again rents again
only when its evictions no longer fit the array it holds, and then moves them to a longer one.

## 5. Tests (amends 8 of the limits' design)

- The two tests of point 2 use the clock's callback, and assert where it ran: the first victim
  Closing, the next still Active.
- A connection evicted for the total has its link aborted with the relief lock not held, and
  with the sender's message already counted; so has the connection evicted by an answer of the
  read path, and the sender evicted because nothing waits anywhere.
- A relief that evicts five of twelve queues has moved all five to Closing before the first
  abort, and aborts them in the order it evicted them, none under the lock.
- A victim whose send path is free (its deliveries wait for the client's window) gets its
  DISCONNECT `0x97` written with the relief lock not held.
- The clock throws as the second victim is moved: the first is still aborted, logged and ended
  (point 4).
- The two halves by themselves: the first makes the room and touches neither the log nor the
  link; the second logs and aborts.
- A sender whose relief evicted the one queue there was, and freed too little, asks again
  before it aborts that connection's link: the second relief evicts the sender, and only then
  are the two links aborted, in that order.
- Forty evictions begun one behind the other, with nothing reserved, are all kept and finished
  in order.
- A relief that evicts five of twelve queues has given all five queues back to the pool at the
  first abort, and at each abort after it; none is given back twice.
- A relief that has to evict three of forty queues holds an array shorter than its thirty-nine
  candidates; and the count of the largest queues that cover a shortfall is right at its edges:
  one queue enough, all together too little, nothing missing, sums past an `int`.

Each of the new tests was run against a build with the defect it is for, and fails there: one
that finishes under the lock, one that finishes before the decision, one that finishes between
two asks, one without the `finally`, one that loses an entry when the array grows, one that
gives each queue back only as its link is aborted, and one that rents for every candidate.

## 6. Measurement

[The report](../bench/2026-12-eviction-outside-the-relief-lock.md), on .NET 10 and .NET 11,
`main` beside the change as it was reviewed and as it is after the review:

- `TotalLimitReliefContentionBenchmarks`, new: one sender evicts half of 1,024 or 4,096 small
  queues whose links take 10 microseconds to abort, while three threads send messages that
  need room. It reports the evicting sender's time, when the three had finished, and the 99th
  percentile and the slowest of their sends. The slowest send of the three went from 5.5 to
  6.6 ms to 0.15 to 0.17 ms with 1,024 queues, and from 21.8 to 35.8 ms to 0.32 to 0.40 ms with
  4,096. The round as a whole, which ends with the evicting sender's last link, is as long as
  it was, and so the throughput of the round is what it was: the change moves the waiting
  senders' messages to the start of the round and does no work less. The evicting sender was
  within 0.3 ms of `main`. As first written, with each queue given back as its link was
  aborted, it was 0.1 to 7.2 ms slower with 4,096 queues, for a cause the report did not
  establish, and the round allocated about 120 KB more, the waiting senders' new queues.
- `TotalLimitOverloadBenchmarks`, three shapes: no difference these runs can show. The relief
  that evicts one connection allocates one queue more when the pool holds none (4.5). The
  relief that evicts two of 4,096 queues rents 16 entries; rented for every candidate, the
  array was 196 KB, allocated when the pool had none.
- `Held_TrySend`, `FanOut_TrySend`, `Pooled_TrySend` and `Burst_TrySend`: the path below the
  cap, measured on the change as first written; the review changed nothing on it.

## 7. Decisions (Claude's, for the owner to check)

1. The evictions are finished after the sender has decided again on its message, and after it
   has asked again when that decision found the total short, not as soon as the relief lock is
   released (section 3, approaches A and B, and 4.3). The issue describes B.
2. A relief may evict a connection it would have left open before, when the sender's write ends
   in the time the aborts used to take (4.4, point 3): accepted.
3. The unfinished closes are kept in a value on the stack and, past the first, in a third
   rented array, not in fields of the connection (section 3).
4. The seam of the two tests is the clock (4.4, point 2).
5. A relief that throws is not caught for a message: `TrySend` throws what the clock threw, as
   before, with the evictions begun before it finished. For an answer of the read path it ends
   the reading connection as a fault, as before.
6. The three costs of 4.5 are accepted rather than designed away.
7. The array of the unfinished evictions is rented for the evictions the relief expects from
   the figures of its walk, and grows when they were too few, rather than for every candidate
   (4.2). Asked for in the review, with a relief measured to rent 4,096 entries for one.
8. The finish gives every evicted connection's buffers back before it touches the first link
   (4.3, step 4), at the price of a second visit to each connection. Asked for in the review.

## 8. Found, and left as it was

A clock that throws as a connection is moved to Closing leaves that connection Closing with
nothing begun for it: no abort registered, nothing detached, and what waited for it still in
the server's total when the hold ends, since the move is made before the time is read and the
total is changed after. This is so for every close, was so before this change, and is not changed by
it: a relief in which the clock throws finishes the evictions it began before, and leaves the
one whose stamp threw as it would have been left. It wants an issue of its own.
