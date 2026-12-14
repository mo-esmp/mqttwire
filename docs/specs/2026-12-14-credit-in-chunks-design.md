# The server's total of waiting bytes: credit in chunks

A change to the inside of `MqttWire.Server`, for issue #72. It amends sections 5.1 ("What is
counted"), 5.2 ("The counter, and what it costs") and 5.3 ("Past the cap: the largest first") of
[the limits across connections](2026-12-07-limits-across-connections-design.md), and the last
paragraph of "Across the server" in section 4.5 of
[the sessions' design](2026-12-09-sessions-design.md). Everything else in those designs stands,
and so does [the eviction outside the relief lock](2026-12-13-eviction-outside-the-relief-lock-design.md):
what a relief does once it has to evict is what it did.

This is for the server only. Nothing in `src/MqttWire/Codec`, `src/MqttWire/Link` or the client
changes, and no public API.

Status: written on 2026-12-14, with the change, after the investigation the issue asks for
first (section 3). The choices of section 9 were made by Claude, for the owner to check in the
review of the pull request.

## 1. Intent

With `MaxTotalOutgoingBytes` set, every message that waits is counted in one shared counter
with a compare-exchange when it is queued, and taken out of it with an atomic add when it
leaves the queue (5.2). The cores that queue at the same moment share that cache line. The
limits' design measured the cost with a benchmark that does nothing but queue, accepted it as
the price of an exact total, and left the alternative, credit taken in chunks, for an issue of
its own. This is that issue.

The issue asks for an investigation first: what the counter costs in a shape a host would run,
and which of its two possible causes the cost has. Section 3 gives both answers. They are the
reason for the change.

## 2. Goals, non-goals, anti-goals

Goals:

- The cores that queue at the same moment write the shared counter once for many messages, not
  twice for each.
- The memory bound holds as it does today: what waits never passes `MaxTotalOutgoingBytes` by
  more than the delivery each connection is writing (5.1) and what a resumed session brings
  (sessions, 4.5).
- Nobody is evicted for room the server has: credit that is held and not used is taken back
  before anyone is evicted, and a connection is chosen by the bytes that wait for it, never by
  its credit.
- Where the limit decides, near the cap, the total is what it is today: what waits, and no
  more.
- What costs nothing today costs nothing: nothing without the option, nothing for a message
  written at once, and no more for one thread that queues.

Non-goals:

- **A total that is the exact sum of what waits at every moment.** Far from the cap it is that
  sum and the unused credit, less than two chunks for each connection that has something
  waiting (section 5.5).
- **A client that is one message behind.** A connection whose queue holds one message at a
  time, each written out before the next comes, takes credit for each and gives it back with
  each: two atomic operations for a message, as today (section 10).
- **Metrics** (#39). A metric that reads the counter reads the credit with it.

Anti-goals:

- Credit makes the cap bite later, or lets the total pass it.
- A connection that has nothing waiting is evicted, or holds credit.
- The relief walks the connections more often than it does today, or takes a lock for each of
  them.
- A field on every connection that costs a host without the option memory.

## 3. The investigation

[The report](../bench/2026-12-credit-in-chunks.md) holds the numbers; this is what they say.

**A shape a host would run.** `TotalLimitBroadcastBenchmarks`, new: four threads publish
through one `MqttTopicRouter`, as a host does from `OnPublish`, each message to 64 subscribers,
of which 4, 16 or all 64 have fallen behind (their write is held, so what they are sent
waits). In one shape each thread has a topic and subscribers of its own, so that the threads
share the router's table and the server's total and nothing else; in the other all four
publish to one topic and share its subscribers' locks too.

On `main`, with all 64 behind, a delivery took 114 to 147 ns of wall time with the limit set
and 20 to 53 without it: 2.7 to 7.1 times. With 16 behind it took 31 ns against 15 to 21 in
the first shape and 47 to 51 against 37 to 41 in the second. With 4 behind the limit cost
nothing that could be told from the noise. On dedicated threads, where each thread's own time
is measured and no thread pool is in between, a delivery took each thread 383 to 475 ns with
the limit and 76 to 85 without it when all were behind, 93 to 107 against 57 to 66 with 16
behind, and a few nanoseconds more at most with 4. So the cost is not one of the benchmark
that found it: a broadcast pays it in proportion to the part of its subscribers that is
behind, which is the moment the limit is there for.

**What was known.** The limits' report gave 6.2 to 8.8 times for `ContendedHeld_TrySend`, four
threads that do nothing but queue, and section 5.2 of the limits' design quotes that range. The
8.8 is from a run that was unsteady (one thread's `Held_TrySend` has a deviation of 41 ns in
it) and is not to be relied on: the three steady runs gave 6.2 to 7.0 times. The runs of this
change gave 4.5 to 5.4 on `main`.

**The two causes.** A probe build of `OutgoingBudget` counted, on each thread, the charges and
the compare-exchanges that had to be tried again; the same build, told to, charged with an
unconditional atomic add, which never tries again. Four threads sent batches of 64 to 16
connections of their own each, of which 16, 4 or 1 had a write held.

With every connection behind, a message took 408 to 595 ns on each thread with the limit,
against 55 to 83 without it, and a compare-exchange was tried again 1.7 to 2.9 times for each
charge: it failed more often than it succeeded. With the unconditional add, which never tries
again, a message still took 259 to 370 ns against 81 to 96: two atomic operations on a line
that three other cores write. With a quarter of the connections behind the proportions were
the same at a quarter of the size, and with one in sixteen behind the cost was within what the
measurements differ by.

So the cost has both causes, about half of it each: the line that moves between the cores, and
the compare-exchanges that lost it and are tried again. A cheaper atomic on the same line
removes the second and leaves the first, twice for each message. What removes both is writing
the line less often.

## 4. Approaches

**A. Credit in chunks (chosen).** A connection takes credit from the total a chunk at a time,
counts what it queues against that credit under its own lock, which it holds anyway, and gives
back what it no longer needs. The shared counter is written once for each chunk. The total is
then no longer the exact sum of what waits; sections 5.3 to 5.5 say what it is instead, and how
the bounds of the limits' design are kept.

**B. A striped counter**, one for each core, summed on a check. The charge becomes cheap, but
every message that waits has to check the cap, so every message reads every stripe, and the sum
is of stripes read at different moments. Not chosen (the issue rules it out too).

**C. The same counter with a cheaper atomic**: an unconditional add in place of the
compare-exchange. The probe measured it (section 3): it takes away about half of what the
counter adds and leaves the rest, because the line still moves between the cores twice for
each message. It would also bring back the moment in which a refused charge is counted (5.2).
Not chosen.

**D. Leave it.** The cost is paid only by a server that sets the option, and only for messages
that wait. But those are the messages the option exists for: a broadcast to clients that have
fallen behind is the moment the server is closest to its cap, and section 3 shows what the
counter takes from it then.

## 5. The design

### 5.1 What a connection holds

One more field, `_creditBytes`: the bytes the server's total counts for this connection beyond
what waits for it. It is guarded by the send path's lock, as the connection's other counts are.
For a connection that is Active on a server with the option:

- the total counts, for this connection, what waits for it (what `MaxOutgoingBytes` counts,
  less the delivery being written, as in 5.1) and its credit;
- the credit is 0 while nothing waits for the connection: a connection that keeps up holds
  none, and is never counted;
- the credit is less than two chunks otherwise.

A chunk is 16 KiB (`OutgoingBudget.ChunkBytes`): 188 messages of 64 bytes to a topic of 23, and
a quarter of the least `MaxOutgoingBytes`.

### 5.2 Taking credit

A message, or an answer, that has to wait is counted out of the connection's credit, in the
hold of its lock that queues it. Only when the credit does not cover it does the connection go
to the shared counter, for the bytes that are missing, and the counter decides in its one
compare-exchange how much it counts:

- **far from the cap, a chunk**, when the missing bytes are less than one and the chunk leaves
  an eighth of the limit free; what the message does not use stays with the connection as
  credit, and the messages queued behind it are counted there;
- **otherwise the missing bytes alone**, when they fit;
- **nothing**, when they do not. Bytes that do not fit are never counted, not even for a
  moment, as in 5.2, and the connection asks the server for room (section 5.4).

So credit is never the reason a charge is refused within an eighth of the limit, and never
takes the last eighth: a chunk is counted only while as much room is left after it.

A pool that throws after the bytes were counted (the queues', or the control buffer's) makes
them credit again; the fault closes the connection, and the close gives the credit back
(section 5.3). The undo sits in the two small methods that held it before, called only with the
option set.

### 5.3 Giving credit back

When bytes leave the queue (a delivery is taken off it to be written, an expired one is
dropped, the waiting control packets are handed to the link) they become credit again, in the
same hold, and the connection gives back to the total:

- **everything, when nothing waits for it any more.** The queue has drained; the connection
  holds no credit while it keeps up.
- **everything, while the total is scarce:** within an eighth of the limit (section 5.5) the
  connection keeps no credit for what has left its queue.
- **otherwise nothing until two chunks are unused, and then all but one.** A long queue that
  is written out so writes the counter once for each chunk, and never holds two chunks unused.

A connection that begins to close gives its credit back with what waits for it, in the hold
that moves it to Closing (5.1): the whole of what the total counted for it leaves at once.

### 5.4 The relief takes credit back before it evicts

Section 5.3 of the limits' design stands, with one step more. The first walk of a relief, the
one that looks for the connection with the most bytes waiting, also reads each open
connection's credit, one field, without its lock. For a connection that holds some, it takes
that connection's lock and gives the credit back to the total. Then comes the check that was
there: when the bytes fit now, or the requester no longer needs the room, nobody is evicted.

- **Unused credit is taken back before anyone is evicted,** the requester's own too. The
  relief evicts only when the total is short of what actually waits.
- **Victims are chosen by the bytes that wait** (`QueuedBytesNow`), as before. The credit is
  not in that figure, and the eviction's own check, under the victim's lock, is still that
  something waits for it. A connection with nothing waiting holds no credit and is never
  evicted.
- **The read is of one field,** so it cannot mix two moments as the two counts of 5.3 can: a
  credit read as 0 was 0 at that moment. What a connection takes after the walk has passed it
  is taken from room that was there then.
- **Credit leaves the total before the field is lowered.** A connection that gives credit back
  takes it out of the total first, so the walk never reads as none credit the total still
  counts: it reads the higher figure, takes that connection's lock, and finds what is left.
  The bytes that are leaving a queue at that moment are another matter, and as they were
  before credit: the queue shows them gone an instant before the total does (5.3: a figure may
  be a moment late), and a relief that looks in that instant can evict for room that is on its
  way. Closing that too needs the connection's counts written in a fixed order that another
  core is sure to see, on the path of every message that leaves a queue; it is left as it was.
- **The walk costs one read more for each connection,** and a lock and an atomic add only for
  those that hold credit. Near the cap that is the first relief alone: the total is scarce
  then, no chunk is handed out and no credit kept (5.2, 5.3), so the reliefs that follow find
  none.
- **A relief that only gives credit back is rare.** When the credit was the room, the total
  falls back to what waits, and chunks are handed out again only while an eighth of the limit
  stays free after them. Before the next such relief the bytes that wait have therefore grown
  by that eighth, less the message that asks: for messages that are small beside an eighth of
  the limit, a handful of such walks on the way from an empty server to a full one. A message
  that is larger can meet the cap while chunks are still handed out; its relief takes the
  credit back on the walk it makes anyway.

When the walk that reads without the locks finds nothing waiting anywhere, the walk under the
locks follows as before, unless giving credit back has made the room meanwhile.

### 5.5 What the total is now (amends 5.1)

The total is the sum, over the connections that are not closing, of what waits for each and of
its unused credit. So:

- **It is never less than what waits.** The cap bounds what waits exactly as before: by the
  delivery each connection is writing, and by what a resumed session brings.
- **It is more than what waits by the credit, which makes the cap bite earlier, never later,**
  and only so far: within an eighth of the limit no chunk is counted and no credit is kept for
  what leaves a queue, so there the total is what waits, with one exception. A connection that
  took a chunk while the total was far from the cap, and has neither queued nor written since,
  still holds what it did not use: less than two chunks. The first relief takes that back
  (5.4) before it evicts. So the cap can be reached early by at most two chunks for each
  connection that has something waiting and is standing still, and the price of reaching it
  early is one walk that gives the credit back, not an eviction.
- **It is 0 when nothing waits anywhere,** since a connection with nothing waiting holds no
  credit.

**Scarce.** The counter keeps one more thing: whether less than an eighth of the limit is
free. It is written only when it changes, by a thread that changed the total, and lies with
the limit on a line of its own: the total is 128 bytes behind the last of them, the longest
cache line there is, and a test holds it there. So reading it costs a connection nothing while
the total keeps away from the cap. Two threads that change the total at the same moment can
come to record their changes in the other order, and the one that changed it first would then
leave the flag wrong; near the cap it could stay wrong for as long as the connections queue
out of credit they kept, since nothing changes the total then. So a thread that writes the
flag reads the total again behind a full barrier, and writes again should the total have
crossed back: either the other thread saw the write and records its own change, or its change
is in the second read. The flag can be a change behind while changes are being made; once they
have ended it is right. While it is behind, a connection may keep credit it would have given
back, or give back credit it would have kept: the first is what the relief's walk is for, the
second costs an atomic add. The call that finds nothing to write, the usual one, is the one
comparison it was.

**64 bits.** What waits for a connection is at most `MaxOutgoingBytes`, an `int` with no upper
bound of its own, and its credit comes on top. The two are added, given back and released as
64-bit figures, so that a host that sets the option near its most cannot make the sum wrap
round when such a connection closes. What a connection keeps is less than two chunks and stays
an `int`.

### 5.6 Sessions (amends 4.5 of the sessions' design)

What an away session parks is outside the total, as before. What credit a session's link holds:

- **On attach, none.** What was parked enters the total without a check and without credit
  (`ChargeOver`): exactly the bytes that wait again. The total can pass the cap by them, as
  before, and until it is back under every charge is refused and no chunk is handed out.
- **On Closing, none.** The link gives its credit back with the bytes that wait for it, in the
  hold that moves it to Closing, though it keeps its queue until its run ends.
- **When it parks, none,** since it has been Closing since.

### 5.7 Cost

**Without the option:** no atomic, and no instruction that was not there. The connection reads
the server's reference where it read it before, and the two methods that undo a charge are
still called only when the counter is there. The new field is four bytes, and the connection
object is no larger for it: the client's Receive Maximum, at most 256, which the connection
kept in four bytes, is now kept in the two it has on the wire, and the object takes 248 bytes
on a 64-bit runtime, as it did. A test holds it there.

**With the option, a message written at once:** nothing, as before. It never reaches the
counter, and a connection with nothing waiting holds no credit to look at.

**With the option, a message that waits:** a subtraction and a comparison under the lock the
connection holds anyway, when its credit covers the message; one compare-exchange for each
chunk otherwise. When it leaves the queue: an addition, a comparison, and a read of the
counter's scarce flag; one atomic add for each chunk, and one when the queue has drained.

**Near the cap** every message that waits is counted alone, as before.

## 6. The issue's conditions, and where each is met

| Condition | Where |
|---|---|
| The memory bound holds; a chunk counts against the cap when it is taken | 5.2, 5.5: the total is never less than what waits, and a chunk is counted in the compare-exchange that takes it |
| Unused credit is taken back before anyone is evicted | 5.4 |
| Victims are chosen by the bytes actually queued; a connection with nothing waiting is never evicted, whatever credit it holds | 5.4, and 5.1: it holds none |
| Sessions: what credit a link holds on attach, on Closing, and when it parks | 5.6: none at each |
| A closing connection leaves the total at once, with its unused credit | 5.3 |
| What costs nothing today still costs nothing | 5.7, and section 8 |

## 7. Tests (amends 8 of the limits' design)

The tests of the total's exactness say what the total promises now:

- The counter: far from the cap a charge of less than a chunk counts a chunk, and one of a
  chunk or more its own bytes; a chunk is counted only while it leaves an eighth of the limit
  free; the scarce flag follows every change of the total, a charge, a release and what a
  resumed session brings; what a connection gives back when bytes leave its queue.
- `OutgoingBudget_Total_FollowsWhatWaitsOnEveryConnection`: the total is what waits on the
  connections and their credit, each connection's credit is less than a chunk after it has
  queued, and both are 0 when the writes have ended.
- Many small messages behind one held write change the total once.
- A queue that drains gives its credit back with its last delivery, not later; a long queue
  that is written out never holds two chunks unused.
- Within an eighth of the limit, a message that waits is counted alone and leaves the total
  alone.
- A relief that finds the total full of credit takes it back and evicts nobody; one that is
  still short after that evicts the connection with the most bytes waiting, not the one with
  the most credit.
- A connection that closes gives back its credit in the hold that moves it to Closing.
- A session's link that is attached, evicted or parked leaves no credit behind.
- A pool that throws after a charge leaves nothing in the total once the connection has closed.
- `TrySend_ManyThreadsPastTheLimit_KeepsTheTotalExact`: once the senders have finished, the
  total is the sum of what waits on the open connections and of their credit, within the cap,
  and 0 when every connection has ended.
- Every test that compares a connection's counts with the idle ones now proves, with them,
  that it holds no credit.
- The connection object is no larger than it was: 248 bytes on a 64-bit runtime.
- The total shares its cache line with none of the counter's other fields, with lines of up to
  128 bytes.
- Two changes of the total that meet at the boundary of the last eighth leave the scarce flag
  right, whichever thread records its change last.
- A release of more than an `int` holds takes that much away, and a connection that closes with
  that much waiting and credit together leaves the total empty.

The tests that put a charge into the total by hand, as one being made on another thread looks
to the relief, now make it before they fill the queues: far from the cap a queue takes a chunk,
and the hand-made charge would not fit beside it.

## 8. Measurement

[The report](../bench/2026-12-credit-in-chunks.md), on .NET 10 and .NET 11, `main` beside the
change, each pair in one session:

- **The broadcast with every subscriber behind:** 25 to 29 ns for a delivery with the limit
  where `main` took 114 to 147, and 51 to 57 where it took 139 to 147 with the subscribers
  shared: 0.97 to 1.08 times what it takes without the limit. With 16 of 64 behind, 20 to 22
  against 31, and 41 to 44 against 47 to 51. The total is charged a thirty-first as often, and
  2 charges in a hundred are tried again where each was tried again about twice.
- **`ContendedHeld_TrySend`:** 19 to 24 ns with the limit against 17 to 24 without it, where
  `main` took 95 to 103 against 19 to 21. Measured on dedicated threads in one process, the
  total still adds 5 to 20 ns to a message that waits behind a held write, of 310 to 430: the
  two atomic operations of a batch that is shorter than a chunk.
- **`Held_TrySend`,** one thread: 46.0 to 47.1 ns with the limit, 46.2 to 47.8 on `main`.
- **Without the option,** the benchmarks of a held write are the same to within a nanosecond
  and allocate what they did, and the connection object takes 248 bytes.
- **A message written at once** reaches neither the counter nor the credit, on dedicated
  threads the same with the limit as without it.
- **Under overload** (`TotalLimitOverloadBenchmarks`, both shapes and the one large queue) every
  pair lies within its deviations.
- **The broadcast benchmark itself** had to change on the way: with one round in an
  invocation it measured how long the thread pool takes to wake four threads, which differed
  between processes by more than the limit costs. An invocation is 8 rounds now, and the
  report says what is still not to be read from it.

## 9. Decisions (Claude's, for the owner to check)

1. The investigation ends in the change, not in leaving the counter (sections 3 and 4).
2. A chunk is 16 KiB, a constant, not an option and not a fraction of `MaxOutgoingBytes`: large
   enough that a batch of small messages is counted once, small enough that two of them for
   each connection that has something waiting is little beside any cap a host would set.
3. Within an eighth of the limit the total is counted as before, message by message (5.2, 5.3,
   5.5). The alternative, chunks up to the cap with the relief taking them back, makes the
   server walk its connections every time the credit, not the queues, fills the last room.
4. A connection gives all its credit back when nothing waits for it (5.3), so a connection that
   keeps up holds none and the path of a message written at once is untouched. The alternative,
   keeping a chunk for the next time it falls behind, saves the two atomic operations of a
   client that is one message behind, at the price of a check where every write ends and of
   credit held by connections with nothing waiting.
5. The credit is kept as what is unused, one field, not as what is reserved: the relief reads
   it without the lock and cannot mix two moments (5.4).
6. The relief takes back all the credit its walk finds, not only as much as the requester
   needs: it walks every slot anyway to find the largest queue.
7. The credit is a field of every connection, also of a server without the option, and costs
   such a connection no memory: the object keeps its size, because the client's Receive
   Maximum gave up two bytes for it (5.7). The alternative, an object of its own that only a
   server with the option makes, costs every connection a reference, which is more.

## 10. Found, and left as it was

**A client that is one message behind** takes credit for each message and gives it back with
each (section 2). Keeping the credit while a write is in progress would make that case free of
the shared counter too; it needs a check where a write ends, on the path of every message
written at once, and is left for a measurement of its own.

**A clock that throws as a connection is moved to Closing** leaves what waited for it in the
total, as the eviction's design found (its section 8). It now leaves the connection's credit
there too. Not changed here.
