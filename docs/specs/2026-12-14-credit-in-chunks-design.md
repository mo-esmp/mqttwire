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

- **far from the cap, a chunk**, when the missing bytes are less than one, the chunk leaves an
  eighth of the limit free and no relief is at work (section 5.4); what the message does not
  use stays with the connection as credit, and the messages queued behind it are counted
  there;
- **otherwise the missing bytes alone**, when they fit;
- **nothing**, when they do not. Bytes that do not fit are never counted, not even for a
  moment, as in 5.2, and the connection asks the server for room (section 5.4).

So credit is never the reason a charge is refused within an eighth of the limit, and never
takes the last eighth: a chunk is counted only while as much room is left after it.

**A connection that holds no credit shows that it is about to, before it asks for a chunk**
(section 5.4): its credit field is set to a figure that is not 0, and a full barrier follows,
before the counter looks whether a relief is at work. The field takes the real figure when the
counter has answered.

**While the total is past the cap, credit is not spent** (section 5.6).

A pool that throws after the bytes were counted (the queues', or the control buffer's) counts
them no more, as bytes that leave a queue are (section 5.3): they are credit again, or out of
the total when nothing else waits for the connection. The fault closes the connection, and the
close gives back what credit is left. The undo sits in the two small methods that held it
before, called only with the option set.

### 5.3 Giving credit back

When bytes leave the queue (a delivery is taken off it to be written, an expired one is
dropped, the waiting control packets are handed to the link) they become credit again, in the
same hold, and the connection gives back to the total:

- **everything, when nothing waits for it any more.** The queue has drained; the connection
  holds no credit while it keeps up.
- **everything, while the total is scarce:** within an eighth of the limit (section 5.5) the
  connection keeps no credit for what has left its queue.
- **everything, while a relief is at work** (section 5.4).
- **otherwise nothing until two chunks are unused, and then all but one.** A long queue that
  is written out so writes the counter once for each chunk, and never holds two chunks unused.

A connection that begins to close gives its credit back with what waits for it, in the hold
that moves it to Closing (5.1): the whole of what the total counted for it leaves at once.

### 5.4 The relief takes credit back before it evicts

Section 5.3 of the limits' design stands, with one step more: before a relief evicts anyone, it
takes back the credit the open connections hold and do not use, and it sees to it that none
comes into being behind it. A relief that evicted while a connection held unused credit would
close a client for room the server has.

- **No credit is made while a relief is at work.** The relief sets a flag in the counter before
  its walk, and clears it when it ends, its evictions included. While the flag is set no chunk
  is counted (5.2) and a connection keeps no credit for what leaves its queue (5.3): a
  connection that queues again once the walk has passed it counts its new bytes alone. The flag
  lies on the line every connection reads anyway (5.5).
- **The walk reads each open connection's credit, one field, without its lock,** and takes the
  lock only of a connection that shows some: under it, it gives the credit back and reads what
  waits for that connection. The flag is written behind a full barrier, so the read is no
  older than the flag. That is all the order the read needs, so it is an ordinary read, not a
  volatile one: on arm64 a volatile read is an acquiring load, and as a fifth beside the four
  the walk makes for a connection anyway it cost a relief under overload 5 to 29 % until it
  was measured in one process with `main` (the report, section 11).
- **A credit read as 0 means that the connection holds none and comes to hold none until the
  relief ends.** A connection can be in the middle of making credit when the relief begins, in
  a hold of its lock that read the flag clear. So a connection that holds no credit shows that
  it is about to before it reads the flag, in both places where credit comes from nothing:
  - *before it asks for a chunk* (5.2), the field is set to a figure that is not 0;
  - *before it keeps credit for what leaves its queue* (5.3), the field is set to what it would
    keep;

  and in both a full barrier follows, and only then is the flag read. Of the two, the
  connection's write and read and the relief's, one sees the other: either the connection
  finds the relief at work, and takes or keeps nothing, or the walk finds the field set, takes
  the connection's lock, which waits for the hold to end, and takes back what it made. A
  connection that holds credit already shows it, since an earlier hold of its lock left it
  there.
- **What leaves a connection's counts has left the total first.** Credit leaves the total
  before the field is lowered, so the walk never reads as none credit the total still counts.
  And bytes that leave a queue, to be written or dropped, leave the total, or become credit,
  before the connection's counts show them gone, so the walk never finds a queue shorter than
  what the total counts for it: a figure that is a moment late errs towards room that is
  already there, and the eviction checks the queue again under its lock.
- **Then comes the check that was there:** when the bytes fit now, or the requester no longer
  needs the room, nobody is evicted. The unused credit has been taken back by then, the
  requester's own too, so the relief evicts only when the total is short of what actually
  waits.
- **Victims are chosen by the bytes that wait** (`QueuedBytesNow`, or the figure read under the
  lock for a connection that showed credit), as before. The credit is in neither, and the
  eviction's own check, under the victim's lock, is still that something waits for it. A
  connection with nothing waiting holds no credit and is never evicted.
- **The walk costs one read more for each connection,** and a lock and an atomic add only for
  those that show credit. Near the cap that is the first relief alone: the total is scarce
  then, no chunk is handed out and no credit kept (5.2, 5.3), so the reliefs that follow find
  none, and cost what they did before credit but for that read and its branch: 0.3 to 0.8 ns
  for a connection, measured inside a relief that evicts one large queue (the report, section
  11).
- **A connection pays a barrier where its credit comes from nothing:** with the chunk it takes
  when it falls behind, beside the compare-exchange it makes then anyway, and when it keeps
  credit having used up exactly what it had. Not for a message its credit covers, and not
  where a chunk would no longer be counted, which the counter's level tells it (5.5): there it
  asks for none. That holds a chunk's width before the total is scarce too, where a connection
  without credit would otherwise pay the barrier for every message it queues behind another
  and get no chunk for it.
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

**Scarce, and past the cap.** The counter keeps one more thing, in one byte: whether a chunk
asked for would still be counted, whether less than an eighth of the limit is free, and whether
the total is past the limit, which what a resumed session brought can make it (5.6). The first
is the comparison a charge makes (5.2), a chunk's width before the second: a connection reads
it before it asks for credit, so that it asks, and shows the relief that it is about to hold
some (5.4), only where a chunk comes of it. It is written only when it changes, by a thread that changed
the total, and lies with the limit and the relief's flag (5.4) on a line of its own: the total
is 128 bytes behind the last of them, the longest cache line there is, and a test holds it
there. So reading it costs a connection nothing while the total keeps away from the cap. Two threads that change the total at the same moment can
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

**While the total is past the cap, credit is not spent.** The other connections keep the credit
they held when the session came back, and a connection that queued out of it would be refused
nothing: what waits on all connections together would grow past the cap by more than the
session brought, which the limits' design does not allow (its 5.2: until the total is back
under, every charge goes to the relief). So a message or an answer that the connection's credit
covers is refused as one the total has no room for is, while the total is past the limit, and
asks the relief for room. The relief takes every connection's credit back (5.4), and evicts
when what waits is still too much, as it does for a charge. The connection reads the counter's
level for this (5.5), from the line it reads anyway, and the total itself only when the level
says that it is past the limit, so that a level that is a change behind sends nobody to the
relief for nothing. A send that read the level just before the session's bytes arrived came
before them, and is counted as it would have been. So is one that reads the level while they
arrive, after the total has them and before the level says so (`ChargeOver` adds, then
records): the attach has not ended, the send changes nothing in the total, and what it leaves
is what the same send would have left just before the attach. The total is past the cap by no
more than the session brought either way, and what waits is never more than the total. Reading
the total itself for every message that credit covers would close that moment, at the price
of a read, for each message that waits, of the line that every chunk writes; it is not done.

### 5.7 Cost

**Without the option:** no atomic, and no instruction that was not there. The connection reads
the server's reference where it read it before, and the two methods that undo a charge are
still called only when the counter is there. The new field is four bytes, and the connection
object is no larger for it: the client's Receive Maximum, at most 256, which the connection
kept in four bytes, is now kept in the two it has on the wire, and the object takes 248 bytes
on a 64-bit runtime, as it did. A test holds it there.

**With the option, a message written at once:** nothing, as before. It never reaches the
counter, and a connection with nothing waiting holds no credit to look at.

**With the option, a message that waits:** a subtraction, a comparison and a read of the
counter's level under the lock the connection holds anyway, when its credit covers the
message; one compare-exchange for each chunk otherwise, behind a full barrier when the
connection held no credit (5.4). When it leaves the queue: an addition, a comparison, and a
read of the counter's level and of the relief's flag, two bytes of one line that is written
only when one of them changes; one atomic add for each chunk, and one when the queue has
drained; a barrier when credit is kept where none was held.

**A relief** reads one field more of each connection, and takes the lock of those that show
credit (5.4).

**Near the cap** no chunk is handed out and no credit kept (5.2, 5.3): a connection uses up
the credit it still holds, less than two chunks and gone with the next delivery that leaves its
queue, and every message that waits after that is counted alone, as before.

## 6. The issue's conditions, and where each is met

| Condition | Where |
|---|---|
| The memory bound holds; a chunk counts against the cap when it is taken | 5.2, 5.5: the total is never less than what waits, and a chunk is counted in the compare-exchange that takes it; 5.6: credit is not spent while the total is past the cap |
| Unused credit is taken back before anyone is evicted | 5.4: no credit is made while a relief is at work, and credit being made as it begins is shown to its walk first |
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
- Within an eighth of the limit, a message that waits for a connection without credit is
  counted alone and leaves the total alone.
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
- The counter: a charge told to take no credit counts its bytes alone; while a relief is at
  work no chunk is counted and nothing is kept of what leaves a queue, and both are again once
  it has ended; the total is known to be past its limit exactly while it is.
- A connection that queues again behind the relief's walk counts only its new bytes, and nobody
  is evicted: the walk is held at the next connection's lock while the first queues.
- While one thread makes a connection take a chunk where it held no credit, or keep credit
  where it held none, 20,000 times, another begins reliefs, takes back what the connection
  shows, and finds it without credit under its lock every time. Without either barrier, or
  without the flag, it finds credit in every run.
- With the total past its limit by what a resumed session brought, a delivery or an answer that
  another connection's credit covers asks for room: the credit is taken back, the largest queue
  is evicted, and what waits stays within the cap.

Each of these fails with its part of the change taken out.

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
- **Under overload** (`TotalLimitOverloadBenchmarks`) BenchmarkDotNet runs minutes apart could
  not tell the sides apart: every pair of the first measurement lies within its deviations, a
  tenth to a quarter of the figures, and the runs after the second review disagree with each
  other (the report, sections 8 and 10). With both builds in one process and their
  measurements in turns (the report, section 11), the message that evicts one large queue
  takes 1 % less to 5 % more than on `main` with 1,024 queues and 5 to 9 % more with 4,096 on
  .NET 10, and 4 to 12 % and 11 to 20 % more on .NET 11: at most 1.7 µs and 2 to 10 µs, for
  the read of each connection's credit. Where two or half of the queues are evicted, 1 to
  5 %. Before that measurement the read was a volatile one, and the same message took 5 to
  17 % and 14 to 29 % more.
- **A relief that only takes credit back,** from 3,584 connections that hold a chunk each:
  49 to 88 µs for the message that asks, where `main`, which has no credit and so room for
  it, takes 1.3 to 2.0; the same 696 bytes allocated. Every connection stays (the report,
  section 10).
- **The shared topic with queues that fit the pool** (`OneTopic_PublishPooled`): 2 bytes
  allocated for a delivery where the longer rounds allocate 7 to 78, on both sides; with all
  64 behind 52 to 54 ns with the limit against 51 to 54 without it, where `main` takes 131
  to 142 against 50 to 51.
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
8. The relief's walk stays free of locks but for the connections that show credit, and a
   connection shows credit before it takes or keeps any where it held none (5.4). The
   alternative was measured first: a walk that takes the lock of every connection that holds
   anything needs no barrier on the connection's side, and made a relief under overload cost
   48 and 47 µs where `main` takes 28 and 26 with 1,024 queues, and 85 and 91 where it takes
   56 and 52 with 4,096 (the report, section 10). The barrier is paid once for a chunk, beside
   the compare-exchange that takes it.
9. While the total is past the cap, a connection does not queue out of its credit (5.6): it
   reads one byte more where it queues. The alternative, taking all credit back in the attach
   that takes the total past the cap, costs the path nothing but walks every connection under
   the registry's and the session's locks.
10. The walk reads a connection's credit with an ordinary read (5.4), and a relief under
    overload is left 0.3 to 0.8 ns dearer for each connection than on `main` (the report,
    section 11). The read cannot be left out for a connection with nothing waiting, although
    such a connection holds no credit: one that is about to take its first chunk shows that
    in the credit field before anything waits for it, and the walk has to see it.

## 10. Found, and left as it was

**A client that is one message behind** takes credit for each message and gives it back with
each (section 2). Keeping the credit while a write is in progress would make that case free of
the shared counter too; it needs a check where a write ends, on the path of every message
written at once, and is left for a measurement of its own.

**A clock that throws as a connection is moved to Closing** leaves what waited for it in the
total, as the eviction's design found (its section 8). It now leaves the connection's credit
there too. Not changed here.

**A connection that is moving to Closing** changes its state before it takes what it counted
out of the total, in one hold of its lock, as on `main`. A relief whose walk passes it between
the two sees a total that is about to fall by what waited for it, and by its credit, and can
evict for room that is on its way (5.4). The state cannot be changed second: the move can lose
to another, and then nothing may have left the total. Not changed here.
