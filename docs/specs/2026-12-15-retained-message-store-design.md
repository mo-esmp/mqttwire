# A store for the router's retained messages

A storage that `MqttTopicRouter` loads its retained messages from at start and writes their
changes to, so that they outlive the process, for issue #79. The host supplies the storage, a file
or a database, behind one small interface. The router keeps serving every subscribe from memory.

It amends section 3 ("What it is not"), section 6.2 ("Public API: the server"), section 6.10
("Shared topics through the host"), section 6.11 ("Kept open for later") and section 6.13
("Tests") of [the design](2026-11-19-mqttwire-design.md), and section 2 (the non-goal "a storage
the router writes to"), section 5.2 and section 6, item 5, of
[the retained messages' design](2026-12-01-retained-messages-design.md). Both stay the authority
for everything else.

This is for the server side, and only for the router. The server's own code does not change: it
still does not know the router. Nothing in `src/MqttWire/Link` changes, and the client does not
change. The shared codec gains one internal helper, used by the server only: `PropertyBlock`
validates properties that follow their length in a packet, and stored ones have no length in front
of them (section 5.1).

Status: a draft of 2026-12-15, revised the same day after
[its review](2026-12-15-retained-message-store-design-review.md); section 11 lists what the review
changed. The owner checked it and had the issue opened the same day. It was revised again on
2026-12-21 after [the review of its plan](../plans/2026-12-21-retained-message-store-plan-review.md):
section 12 lists what that changed, and section 7, items 11 to 15, what the owner has still to
check. Built on 2026-12-21 from [its plan](../plans/2026-12-21-retained-message-store-plan.md),
on the branch for #79; section 13 has what was settled while it was built, and the numbers
measured.

## 1. Intent

A restart of the server loses every retained message. A client that subscribes afterwards gets
nothing until the next publish on the topic, which for a device that reports its state once a day
can be a day.

The retained messages' design left storage to the host and gave it two calls: `Retain(publish,
out stored)` hands out the message to write, and `Retain(topic, payload, ...)` takes it back at
start. A host that uses them finds that the rest is the hard part:

- **Order.** Two clients that retain on one topic at the same moment can reach the host's writer
  in the other order than the router's memory. The storage then holds another message than the
  subscribers are sent, until the topic is published to again. Only a lock of the host's around
  `Retain` and the hand-over prevents it.
- **Expiry.** The router takes a message out when its lifetime has passed, and tells nobody. The
  host's storage keeps it until the host itself looks.
- **A storage that is slow or down.** The host needs a queue between `OnPublish`, which must
  return quickly, and its storage, and that queue needs a bound.
- **The properties of a message.** `MqttMessageProperties` is read one property at a time, so a
  host writes a format of its own for them.

Every host that persists would solve these four again. The router can solve them once, because it
makes every change to its memory under one lock and so knows their order.

## 2. Goals, non-goals, anti-goals

Goals:

- A host gets retained messages that survive a restart by implementing two methods and calling
  two: one at start and one at stop.
- **The storage moves towards what the memory holds,** whatever the order in which clients publish
  and however often a write fails. After a stop that saved everything, the two are the same.
- A record the storage does not take keeps no other topic from the storage.
- An expired message is never sent after a restart, and a message the router takes out, cleared or
  expired, leaves the storage too.
- `OnPublish` and `OnSubscribe` never wait for the storage.
- What waits to be written is bounded, also while the storage is down, and so is what a start
  reads into memory.
- After the stop the host knows that the router will not call its store again.
- A host without a store pays a few tests of one reference where a retained message is stored,
  removed or taken out expired, and nothing on any other path: not for a message that repeats what
  is kept, a publish without the retain flag, a plain publish, or a subscribe that takes no expired
  message out.

Non-goals:

- **A publisher that waits until its message is saved.** `OnPublish` is synchronous, so a QoS 1 or
  2 publish is acknowledged when the message is in memory. What was not written yet is lost when
  the process is killed (section 5.4).
- **One store for several servers.** Each router loads at start and then trusts its own memory, so
  two routers on one store would overwrite each other. Each server needs a store of its own.
- **More messages than fit in memory.** The store is a copy of the memory, not an extension of it.
- **Sessions that outlive the process,** and stored history for clients that come back. Neither is
  a retained message.
- **Wildcards.** The router keeps exact topics.

Anti-goals:

- A call to the host's storage under a lock of the router, or on a connection's read path.
- A queue that grows with the number of publishes.
- A message that a client cleared, and that comes back after a stop that saved everything. After a
  crash it can come back (section 5.4).
- A dependency on a database in `MqttWire.Server`.

## 3. Constraints

- `MqttTopicRouter` and `MqttTopicRouterOptions` have shipped: this only adds to them.
- No new package dependency in `MqttWire` or `MqttWire.Server`.
- The hot-path rules for `Retain`: no LINQ, no closure, no boxing, no string. `TrySend` is never
  called under a lock (design 6.10).
- The router has no logger and is created by the host, not by dependency injection (the router's
  design, section 2).
- A timestamp of the router's clock means nothing in another process, so the end of a lifetime is
  stored as a moment of the wall clock.

## 4. Approaches

**How a change reaches the storage.** Three were weighed:

1. Events, as MQTTnet has them: one to load and one after each change, with the host writing in
   the handler. The router would await host code, or fire it and lose the order. It leaves the
   queue and its bound to the host, which is the problem of section 1.
2. A queue of every change, written by a loop. The order is right. A topic that changes a thousand
   times while the storage is slow is written a thousand times, and the queue grows with the
   publishes, so it must drop or block when it is full.
3. **A table of the topics that differ from the storage.** A change marks its topic, under the
   lock that made it. A writer takes marked topics and writes what the memory holds for each
   **at that moment**. A topic that changes a thousand times meanwhile is written once, the table
   is bounded by the number of topics, and the storage always moves towards the memory.
   **Proposed.**

**Where the store is given to the router.** Two were weighed:

1. **An option of the router,** `MqttTopicRouterOptions.RetainedMessageStore`. The marking happens
   inside the router's lock, so it must be the router's anyway. **Proposed.**
2. A separate class around the router. It would need an internal hook for the same lock, and a
   host could change the router past it.

**What the host implements.** Two were weighed:

1. One method to save a message and one to remove one. Simple, and a database does one round trip
   for each.
2. **One method that takes a batch of changes.** A database writes it in one transaction and a
   file in one append. A host that does not care loops over it. **Proposed.**

## 5. The design

### 5.1 What the host implements

```csharp
namespace MqttWire.Server;

public interface IMqttRetainedMessageStore
{
    IAsyncEnumerable<MqttRetainedRecord> LoadAsync(CancellationToken cancellationToken);

    Task SaveAsync(IReadOnlyList<MqttRetainedChange> changes, CancellationToken cancellationToken);
}

public readonly struct MqttRetainedChange
{
    public MqttTopic Topic { get; }
    public MqttRetainedRecord? Record { get; }   // null: the topic has no retained message any more
}

public readonly struct MqttRetainedRecord
{
    public MqttRetainedRecord(MqttTopic topic, ReadOnlyMemory<byte> payload, MqttQoS qos,
        DateTimeOffset? expiresAt = null, MqttMessageProperties properties = default);

    public MqttTopic Topic { get; }
    public ReadOnlyMemory<byte> Payload { get; }
    public MqttQoS QoS { get; }
    public DateTimeOffset? ExpiresAt { get; }    // UTC; null: does not expire
    public MqttMessageProperties Properties { get; }
}
```

| Member | Contract |
|---|---|
| `LoadAsync` | Gives every record the storage holds, in any order, one for each topic. Called by `LoadRetainedAsync`, once for each attempt. A record the store cannot read is the store's to skip or to throw for. The router checks a record against its limits by its lengths, before it copies anything of it (5.5). What the store itself reads into memory to hand a record over is the store's to bound. |
| `SaveAsync` | Makes the storage hold, for each topic in the batch, the record given or none. A topic is in a batch once. The router makes one call at a time and never the next before the last has ended. A call that throws is followed by others with the same topics, so **it must be repeatable**: an insert-or-replace, and a delete that may find nothing. A batch need not be atomic, since every change says what the topic holds, not what to do to it. A store may as well write it in one transaction: the topics of a batch that failed are tried again in smaller batches, down to one (5.4). The list is valid until the returned task has ended; the topics and payloads in it never change. |
| `SaveAsync`, its end | **When the task has ended, successful, failed or canceled, nothing of that call may be written any more.** A store that gives up on its database after a time limit, and leaves the command running, could have an old batch overwrite a newer one. The token is canceled only by a stop (5.2). |
| `SaveAsync`, its token | A callback the store registers with the token is the store's code, like the call itself: the router cancels the token with no lock of its own held, and what such a callback throws reaches neither the router's state nor the caller of the stop. |
| A topic | Is a key by its exact bytes. A column that compares without case, or that trims, would make one of two topics. |
| What a store reads | Is input, like a packet: a storage can be edited or damaged. A store checks a row before it makes a record of it: the type and the length of the key, a QoS of 0, 1 or 2 before the number is narrowed, a payload that is not empty, and the properties with `TryDecode`. It looks at the length of a large value before it reads the value. |
| `MqttRetainedRecord(...)` | Throws `ArgumentException` for the default topic, a QoS that is not 0, 1 or 2, and an empty payload, which is not a message but the removal of one. |

`MqttMessageProperties` gains two members, so that a store keeps the properties as one column:

```csharp
public ReadOnlyMemory<byte> Encoded { get; }                                          // empty for none
public static bool TryDecode(ReadOnlySpan<byte> encoded, out MqttMessageProperties properties);
```

The bytes are the properties as MQTT encodes them, without their length, so there is no format of
MqttWire's own to keep compatible. `TryDecode` checks them as the codec checks a packet's and
copies them: a storage is input like any other, and a bad value is a `false`, not an exception. It
also refuses the three properties the type never holds: a Message Expiry Interval, a Subscription
Identifier and a Topic Alias. User properties may repeat, and keep their order; any other property
that is there twice is refused, as in a packet.

### 5.2 What the router gains

```csharp
public sealed class MqttTopicRouterOptions
{
    public IMqttRetainedMessageStore? RetainedMessageStore { get; set; }   // null by default
}

public sealed partial class MqttTopicRouter
{
    public Task<int> LoadRetainedAsync(CancellationToken cancellationToken = default);
    public Task<int> StopRetainedAsync(CancellationToken cancellationToken = default);
    public int UnsavedRetainedChanges { get; }
}
```

| Member | Contract |
|---|---|
| `LoadRetainedAsync` | Reads the store into memory and returns how many messages it kept. The host calls it before it takes connections. A load that fails or is canceled leaves nothing behind and may be called again (5.5). Throws `InvalidOperationException` without a store, while another load runs, after one has succeeded and after a stop. |
| `StopRetainedAsync` | Saves what is left and then ends the saving for good. Returns how many topics were not saved: 0 when the storage holds what the memory holds. **When it has completed, the router never calls the store again,** and the host may dispose the store and what it uses. Every retry that waits (5.4), that of a topic held back included, is made at once, once; a failure after that waits as before, until the token is canceled. Canceling the token does not throw, whatever the store's callbacks do: it cancels the token of the `SaveAsync` in progress, waits for that call to end, makes no other, and returns. A token that is canceled already when the call is made does the same. With a storage that is down, or a record it never takes, the stop therefore ends only by its token, so a host gives it one. A second call returns the first one's task. Returns 0 at once without a store and when nothing was loaded; throws `InvalidOperationException` while a load runs. |
| `UnsavedRetainedChanges` | How many topics wait to be saved or are in a save that has not ended, each counted once. A save that hangs stays visible in it. For a health check or a metric. 0 without a store. |
| `Retain`, all overloads | As before. With a store set, a call before `LoadRetainedAsync` has succeeded throws `InvalidOperationException`, whatever the message: also one that would be answered `Full`, and the removal of a message that is not there. Only a call that answers `NotRetained`, for a publish without the retain flag or a topic the router keeps no message for, returns as before. After the stop, also that of a router that never loaded, it changes the memory only, and nothing of it is saved. |

`Retain` throws there because the alternatives are silent. A host that forgot to load would write
over its storage, or never write to it, and find out at a restart. It is the caller's bug, and no
client can cause it once the host has loaded.

The store is the host's: the router never disposes it. A host with it:

```csharp
MqttTopicRouter router = new(new MqttTopicRouterOptions { RetainedMessageStore = store });
builder.Services.AddSingleton(router);
WebApplication app = builder.Build();
// UseWebSockets, MapMqttWire

await router.LoadRetainedAsync();
try
{
    await app.StartAsync();
    await app.WaitForShutdownAsync();
}
finally
{
    using CancellationTokenSource limit = new(TimeSpan.FromSeconds(10));
    int unsaved = await router.StopRetainedAsync(limit.Token);
    // From here the store may be disposed. Log 'unsaved' when it is not 0.
}
```

The stop is in a `finally`, so that a start that fails after the load still ends the saving. The
stop waits for the `SaveAsync` in progress, so its limit means something only when the store's own
limits are shorter: a store on SQLite, whose driver blocks and waits 30 seconds for a lock by
default, sets its timeouts below it.

`WaitForShutdownAsync` normally returns when every connection has ended. When the host's shutdown
time limit passes first, the server goes on closing in the background
(`MqttWireServerLifetime.StoppingAsync`), and a connection can still retain a message. What it
changes before the stop has completed is saved; what it changes afterwards is lost with the
process. A store that dependency injection owns is disposed with the host, so it must outlive the
call above: `RunAsync` disposes the host before it returns, and the two calls in the example do not.

`OnPublish` and `OnSubscribe` stay as they are. A host that prefers a hosted service loads in
`IHostedLifecycleService.StartingAsync`, which runs before Kestrel starts to listen, and stops in
`StoppedAsync`, which runs after the server's `StoppingAsync`.

### 5.3 Marking and writing

- **A change marks its topic** in a table of unsaved topics, inside the store's lock
  (`_retainGate`), in the two places where the memory changes: `Put` and `TakeOut`. So a message
  that is taken out because it expired is marked like one a client cleared. `Unchanged`,
  `NotRetained` and `Full` change nothing and mark nothing.
- **The writer is started by the first mark after the load has succeeded,** on the thread pool. The
  call of `Retain` that starts it never runs the store's code, not even its first lines. Every
  call that marked a topic starts it, whatever it answers: also one that took an expired message
  out and then answered `Full`. It ends when the table is empty: there is no parked task and no
  timer while nothing changes. While a retry waits (5.4) there is a timer, and no task.
- **A round** looks at at most 256 topics under the lock, reads what the memory holds for each,
  lets the lock go and calls `SaveAsync`. A topic it looks at and has nothing to write for, an
  expired message the storage never had, counts among the 256: the lock is never held for the
  whole table. A round with nothing to write makes no call, and the next follows at once. Nothing
  is delayed to gather a larger batch: a slow storage gathers one by itself.
- **A message that has expired by then** is taken out of the memory as the round is taken, and is
  written as a removal. For the others the end of the lifetime is worked out at that moment: the
  wall clock's now and what is left on the router's clock.
- **A topic stays in the table until the storage is known to hold what the memory holds.** When a
  round has succeeded, each of its topics is compared: one for which the memory still holds the
  very message that was written, or still none after a removal, leaves the table. One that differs
  waits again.

**What the storage may hold.** The table notes for each topic whether the storage may hold a record
of it. It may:

- for every record that was loaded;
- for a topic that has a message and is not in the table, since it left the table saved;
- from the moment a round with its message is handed to the store, before the call.

It stays so until a removal of the topic has succeeded. A round that failed may have been written
in part, so it changes nothing about that. A message that is cleared when none of the three holds
leaves the table without a removal. Every other one is removed from the storage, also when the
round it was in failed or still runs.

**The order.** Topics that wait to be removed and topics that wait with a message stand in two
lines, each first in, first out:

- A topic that changes again while it waits keeps its place. One that changed during its own round,
  or whose round failed, goes to the end. So 256 topics that never stop changing cannot keep
  another from its turn. A record the storage never takes is in 5.4.
- A round takes removals first and fills up with messages. While 256 or more topics wait to be
  removed, those held back (5.4) included, no message is written. That ends: without messages
  written no new topic comes into the storage, and each round that succeeds takes up to 256 out of
  it. A client that sets and clears the same topics
  during every round does not prolong it, because a topic that is removed and still has no message
  leaves the table (above).
- A topic that switches between a message and none changes lines, and goes to the end of the other.
  One that switches without pause behind long lines may wait until it stays the same for one pass.

**The bound.** Let N be `MaxRetainedMessages`. A round has a message in it only when fewer than 256
removals wait, and a topic that is new to the storage is one of the at most N in memory. So the
router's own writing never brings the storage past N + 255 topics. A load takes at most N + 256
records (5.5), one more than that, and no more come of it: the router takes no new topic until it
is below N. The storage therefore never holds more than N + 256. The table holds the topics in
memory and those to be removed, each at most N + 256: 2N + 512 in all however long the storage is
down, or 20,512 at the default. A message that waits costs its place in the table; its payload is
the one the memory holds anyway. A removal keeps its topic's bytes: together at most those of the
messages that were in memory, which `MaxRetainedBytes` counts, and of 256 topics more. A round in
progress
can keep up to 256 replaced payloads alive besides.

### 5.4 When the storage fails, and what a crash can undo

- **A `SaveAsync` that throws** is followed by another round after 1 second, then 2, 4 and so on up
  to 30. A round that succeeds resets it. A topic that is tried again is written as the memory
  holds it then, not as it failed.
- **The router does not log it and raises no event.** The exception came from the host's own class,
  which can log it there. `UnsavedRetainedChanges` shows that it goes on.
- **A `SaveAsync` that never ends** stops the writing, and a stop waits for it. The host's class
  sets its own time limits, within the rule for its end (5.1).
- **A crash loses every change that was not saved:** new messages, replacements and removals alike,
  though their publishers were told they were accepted. So a message that a client cleared can be
  back after a crash, and a topic can be back at an older message. With a healthy storage these are
  the changes of the last moments; after an outage, those since it began. This is the price of a
  read path that never waits, and the documentation says so.
- **What is promised** is that the storage holds what the memory holds when `StopRetainedAsync`
  has returned 0.

**A record the storage does not take.** A round that fails does not say which of its topics was at
fault, and a store that writes a batch in one transaction has then written none of them. Were the
same topics tried together again, one record the storage refuses would keep every topic beside it
from the storage for good, a removal among them: a message a client cleared would be back after a
restart, though the storage could have deleted it. So:

- **Each topic counts the rounds in a row that failed with it in them,** and a round with a topic
  of count n in it holds at most 256 / 2^n topics. Topics that failed together are so tried in
  smaller rounds each time, and after eight failures alone. A round that succeeds sets the count of
  its topics back to 0.
- **A topic whose round fails with nothing else in it is held back.** It leaves the two lines and
  is tried alone: the first time after 1 second, then after 2, 4 and so on up to 30, one of the
  topics held back for each try, the removals first and each in the order they came, so that a try
  looks at one topic however many are held back. A try that succeeds makes the next at
  once. A try that fails delays no other round, and the wait of 1 to 30 seconds after a round that
  failed delays no try.
- **A topic that is held back stays so when it changes,** and is written as the memory holds it at
  its try. It counts in `UnsavedRetainedChanges`, and among the removals that wait when it has no
  message (5.3). It keeps what the storage may hold of it until a removal has succeeded.
- **In an outage** every call fails, so at most two are made in 30 seconds: one round, and one try
  of a topic held back. A topic's count rises by one for each failing call it is in, so the rounds
  are smaller when the storage is back: topics that failed n times go 256 / 2^n at a time, and
  those held back one at a time, each try that succeeds followed by the next at once. Saving what
  waits then takes about as many calls as failed during the outage, and one more for each 256
  topics: the price of not knowing an outage from a record that is refused. While only topics held
  back wait, nothing runs between two tries but a timer.
- **A storage that refuses 256 removals for good** stops every new message, as 5.3 has it. That is
  a storage that cannot delete, and `UnsavedRetainedChanges` shows it.

**Messages that expire while nobody asks.** The router has no timer for lifetimes: it finds an
expired message when a subscribe or a retained publish looks at its topic, when a full store looks
for room, and now when a round is taken. A message nobody asks for stays in the memory, as today,
and so in the storage. It is harmless there: it is never sent, and the next load drops it. A stop
saves the changes that are known and does not look for expired messages.

### 5.5 Loading

- **Nothing is taken over before everything was read.** The records, and the topics of those to be
  removed, are kept apart until the store's enumeration has ended and was disposed. Only then does
  the router take them over and the writer may start. A load that fails or is canceled drops them:
  the memory is empty, nothing waits, and `SaveAsync` was never called.
- **An expired record is not kept,** and its topic waits to be removed.
- **The load fails when the storage holds more than the router may.** At most N + 256 records are
  read, expired ones included, and the messages kept and the topics to be removed may together have
  at most twice `MaxRetainedBytes`. Past either, the load throws `InvalidOperationException` that
  names the limit, its value and what was read, and the storage is left as it is. The operator
  raises the limit and starts again.
- **A record is checked before anything of it is copied or kept.** Whether it has expired is worked
  out first, then what it counts with, from its lengths and in 64 bits, against what is left of
  the allowance. So a record that is too large costs the router no copy of it. Neither sum can
  overflow at the largest value an option holds: the number is added in 64 bits, and twice the
  bytes stops at the largest value.
- **The limits bound what the router keeps, not what the store reads.** A store has read a
  record's values before it hands the record over, also those of an expired one, of which the
  router then counts only the topic. A store that can hold large values looks at their lengths
  before it reads them (5.1).
- **A router that keeps no message loads none.** With `MaxRetainedMessages` at 0 there is no
  allowance for a message: a record that has not expired fails the load as one past the limit
  does, and the storage is left as it is. Expired records are still read, up to 256, and removed.
- **Why there is an allowance at all:** a crash in the middle of changes can leave more in the
  storage than the memory ever held at once, and a server that ran within its limits must be able
  to start again. For the number, 256 is enough (the bound in 5.3). For the bytes, twice the limit
  is a judgement and not proved: topics that are written large, shrink and are not written again
  before a crash can add up past it in an unusual order of writes. The load then fails as above.
- **A router that loaded more than its limits is full,** and each limit is then judged by itself.
  Past the number, it takes no new topic until it is below it; a message that replaces another
  leaves the number as it is, and is taken, larger or not, when the bytes allow it. Past the bytes,
  it takes a replacement that is no larger than the message it replaces, and nothing that adds
  bytes. `HasRoomLocked` refuses both today. Within the limits nothing changes.
- **A record the router could not have written fails the load** with `InvalidDataException` that
  names the topic: the default value, a topic that is there twice, and a topic that begins with
  `$share/`.
- **A lifetime longer than a Message Expiry Interval can say** is cut to that, as `Retain` does.
- **The payload is copied,** as in `Retain(MqttTopic, ...)`, so a store may reuse its buffer.
- **The wall clock decides what has expired while the server was down.** A clock that was set
  back meanwhile keeps a message longer.

### 5.6 Cost

- **Without a store:** one field in the router, and tests of it where a retained message changes:
  where the call is checked against the load, in `Put` and `TakeOut`, and where the writer is
  started behind the lock. Three or four branches on a reference that is always null, for a change;
  none for a repeated message.
- **With one:** for each changed message one lookup in the table of unsaved topics, under a lock
  `Retain` already takes, and an entry when the topic was not in it. A repeated message still
  takes no lock and allocates nothing. Subscribes and plain publishes do not change.
- **At start:** each payload is copied as it is read, so a store that gives each record a new array
  has both alive until the collector runs.
- These are expectations. Section 9 has what must be measured.

## 6. Decided by the owner (2026-12-15)

1. **MqttWire ships the interface only,** with a SQLite store as a sample. A database package stays
   out of `MqttWire.Server`. Turned down: a file store in the package, which needs an append log,
   checksums, a torn last record and compaction, and a package of its own to version and publish.
2. **A publisher is acknowledged when its message is in memory,** before it is saved. `OnPublish`
   stays synchronous. What a crash can undo is in section 5.4.
3. **The host calls load and stop.** The router is the host's object, and the server does not know
   it.
4. **A load past the limits fails,** and leaves the storage as it is, with the allowance of section
   5.5. The draft had proposed to load everything; the review showed that a limit of 16 MiB could
   then read 2 GiB into memory.

## 7. Proposed by Claude (owner to check)

1. The names: `IMqttRetainedMessageStore`, `MqttRetainedRecord`, `MqttRetainedChange`,
   `RetainedMessageStore`, `LoadRetainedAsync`, `StopRetainedAsync`, `UnsavedRetainedChanges`,
   `Encoded`, `TryDecode`.
2. `MqttRetainedRecord` is a type of its own beside `MqttRetainedMessage`, whose lifetime is a
   length counted from the moment it was stored and so cannot be stored itself.
3. 256 topics a round; retries from 1 to 30 seconds. Neither is an option until a host needs one.
4. The allowance of a load: 256 records, and twice the bytes (5.5).
5. `Retain` throws before the load has succeeded, when a store is set, and works on in memory after
   the stop (5.2).
6. One call that saves and ends, `StopRetainedAsync`, and none that only flushes: a flush whose wait
   is canceled leaves the writer running, and nothing needs one yet.
7. No timer for lifetimes (5.4).
8. A round that failed goes to the end of the line, not back to its place (5.3).
9. No logger and no event for a failed save (5.4).
10. `Retain(publish, out stored)` stays for a host that persists in a way of its own.

Added after the review of the plan (2026-12-21):

11. After a failure a topic's rounds halve, a topic that fails alone is held back, and it is tried
    again after 1 to 30 seconds (5.4). None of the three numbers is an option.
12. With `MaxRetainedMessages` at 0, a load that finds a record that has not expired fails (5.5).
    Turned down: to load up to 256 messages into a router that says it keeps none.
13. Past its limits a router takes a replacement that makes neither limit worse: any that the
    bytes allow while only the number is past, and one that is no larger while the bytes are (5.5).
14. `Retain` before the load throws for every call that does not answer `NotRetained` (5.2).
15. After the stop's one retry at once, a failure waits as before, until the stop's token is
    canceled (5.2). A retry without a wait would spin against a storage that is down.

## 8. Tests

Unit tests with a hand-written store that can hold, fail, apply a part of a batch and count its
calls, and the tests' clock.

What reaches the storage:

- a message retained, replaced, cleared or expired reaches the store as its last state, and a
  second router that loads the store sends a subscriber the same payload, QoS, properties and
  what is left of the lifetime;
- two threads that retain on one topic: the store ends with the message the memory holds;
- a topic changed many times while a save is held is written once more, with the last message;
- a message cleared before any round had it never reaches the store;
- **a batch applied in part:** the store takes A, A is cleared while the call runs, B fails. After
  the recovery a second router finds no A, and B at its last message;
- a message that was loaded, and one that was saved long ago, are removed from the store when a
  client clears them;
- a removal in progress while the topic is retained again: the store ends with the message;
- a message that expires during an outage is written as a removal when its earlier version was
  saved, and not at all when none was; one that expires idle stays in the store, and a load drops
  it and removes it;
- two topics that differ only in case are two records.

The writer:

- a save that fails is tried again at 1, 2 and 4 seconds and after a success at 1 again;
- with a round held, all 256 of its topics changed before each completion and one more topic
  waiting, that topic is saved in the next round;
- 256 topics set and cleared during every round do not keep a waiting message from the store;
- **a store that writes a batch whole and refuses B:** A, which is in B's round, is saved; A is
  then cleared, and its removal is saved; B stays in `UnsavedRetainedChanges` and is tried alone
  after 1, 2 and 4 seconds; a stop whose token is canceled returns 1;
- a removal the store refuses does not keep messages from the store;
- with every call failing, at most two calls are made in 30 seconds once the waits have grown; 256
  topics that failed twice are saved in four rounds of 64 when the store is back, and a topic that
  changes afterwards is in a round of 256 again;
- with a round held, 512 messages that expire unsaved and one that does not expire: no call has an
  empty batch, no round looks at more than 256 topics, and the last message is saved;
- a retain that took an expired message out and was then answered `Full` starts the writer: the
  removal is saved with no other call of the router;
- the bound: with the store down, clients that retain and clear ever new topics leave at most
  2N + 512 unsaved topics, and the store never holds more than N + 255;
- random steps against a model, with failures, batches applied in part and batches refused whole
  at random and a fixed seed: after a stop that returns 0 the store equals the memory, the two
  compared as they are at one moment of the clock, with no subscribe between, since an expired
  message nobody asked for is still in both (5.4). A second router that loads the store then sends
  what the first would, and removes what has expired;
- no call of the store is made under a lock of the router, on the thread that called `Retain`, or
  twice at once;
- `UnsavedRetainedChanges` counts a topic in a held save, once, also when it changed again.

Load and stop:

- a load that gives an expired record, pauses and then throws or is canceled: no save was made,
  the memory is empty, nothing waits, and a second load succeeds;
- N + 256 records are loaded and one more fails; the same for the bytes, and for a storage of
  expired records only; a failed load writes nothing, and one with raised limits succeeds;
- a record past the bytes fails the load before its payload is copied: the load allocates less
  than the payload; limits of `int.MaxValue` and `long.MaxValue` do not overflow;
- with `MaxRetainedMessages` at 0, a record that has not expired fails the load and leaves the
  store as it is, and an expired one is removed;
- a router that loaded past N answers `Full` for a new topic and takes a replacement, a larger one
  too, while the bytes allow it; one that loaded past the bytes takes only a replacement that is
  no larger;
- a topic twice, a default record and a `$share/` topic fail the load;
- `Retain` before the load throws, also for a message that would be `Full` and for a removal, and
  not for a publish without the retain flag; a load without a store, two at once and a second one
  throw;
- a stop whose token is canceled before the call, and one whose store registered a callback with
  its token that throws or calls the router: no callback runs under a lock of the router, the stop
  does not throw, and no call follows it;
- a stop during a retry's wait saves at once; a stop whose token is canceled during a held save
  completes when that save has ended, returns the number left, and no call follows;
- a `Retain` after the stop changes the memory and calls no store;
- a restart from the store's last state before and after the stop of a router that cleared a
  message: the message is back in the first case and gone in the second (5.4).

`Encoded` and `TryDecode` give every property back, repeated user properties in order, and
`TryDecode` refuses cut and unknown properties, a second one of those that may be there once, and
the three that are never held.

Allocation tests: without a store `Retain` allocates what it does today; with one, a repeated
message allocates nothing.

Interop: MQTTnet retains a message, the host stops and a new one starts on the same store, and
MQTTnet is sent the message when it subscribes.

## 9. Measurement

On both runtimes. BenchmarkDotNet, before and after: `Retain` without a store, for a changed and
for a repeated message, which must not move beyond the noise; `Retain` with a store that completes
at once; and four threads that retain on topics of their own with and without a store, since the
marking lengthens the one lock they share.

Workloads beside them:

- **Slow storage:** the time of `Retain` from four threads while each batch takes 100 ms, against a
  store that completes at once. The two must agree, since no lock is held during a save.
- **Outage:** distinct topics retained and cleared while every save fails: the most managed memory,
  the number of unsaved topics and the bytes of their topics, against the bound of 5.3. The bound
  is a limit and need not be reached: the report says what was. With them the calls made, against
  two in 30 seconds, and what the writer's thread allocated, which the caller's count does not
  show.
- **Recovery:** the backlog an outage left, saved while publishes go on: how long until every topic
  of that backlog was saved or changed again, and the age of the oldest change that waits. With
  producers running the table may never be empty, so they are then stopped, and the time until
  nothing waits is measured by itself. What the test's own store keeps is not counted as memory.
- **A record that is refused:** one topic the store never takes among 10,000 that change, with a
  store that writes a batch whole: the rate at which the others are saved, against a store that
  takes all of them.
- **Loading** 10,000 messages.

The report is `docs/bench/<year>-<month>-retained-message-store.md`.

## 10. What changes in the documentation

`docs/mqtt-support.md` (at a glance, the router's limits, and section 8, where storage leaves "not
implemented"), the router's guide (`docs/router.md`), `docs/api-reference.md`, `CHANGELOG.md`
under `## 1.0.0`, above `0.1.0-preview.7`, whose tag was pushed after this design was written,
`docs/roadmap.md`, `README.md`, and the sections of the two designs named at the top. The SQLite
store of decision 1 is the sample `samples/RetainedStore`, with a README of its own.

## 11. Changed in the review

[The review](2026-12-15-retained-message-store-design-review.md) had seven findings and a table of
points on the API. All hold against the draft, and each is answered where it belongs:

1. **Writes could begin during a load.** The draft marked expired records as it read them, and the
   first mark started the writer. Now nothing is taken over, and nothing written, before the whole
   load has succeeded (5.5).
2. **A deletion could be forgotten after a batch applied in part.** The draft said that the table
   notes what the storage may hold, and not when. It is from before the batch is handed over until
   a removal has succeeded (5.3).
3. **A start had no bound on memory.** A load past the limits fails (5.5; section 6, item 4). Beyond
   the review: the allowance for a crash is 256 records, which follows from the order of writing,
   and twice the bytes, which is a judgement.
4. **Expired messages that nobody asks for** stay in the storage until a load, which the draft's
   goal denied. A round now checks the lifetime, and 5.4 says what is lazy.
5. **The writer had no end.** `FlushRetainedAsync` is replaced by `StopRetainedAsync`, after which
   the router never calls the store (5.2). The example no longer claims that every connection has
   ended.
6. **A waiting topic might never have its turn.** Both lines are first in, first out. Beyond the
   review: that alone lets topics that are set and cleared during every round fill each one with
   removals, so a topic whose removal succeeded, and that still has no message, leaves the table
   (5.3).
7. **The draft promised more than a crash allows.** 5.4 says what a crash can undo, and what is
   promised instead.

The points on the API are in 5.1, 5.2 and 5.5, and the three workloads in section 9.

## 12. Changed in the review of the plan

[The review of the plan](../plans/2026-12-21-retained-message-store-plan-review.md) had eight
findings. All hold. Six of them reach this design; the plan answers all eight.

1. **One refused record kept its round from the storage for good.** The draft sent a failed round
   to the end of the line and said that a record the storage never takes "holds up only the round
   it is in". With few topics waiting that round is the same each time, and a store that writes a
   batch in one transaction then saves none of it. Now a topic's rounds halve with each failure,
   and one that fails alone is held back and tried alone (5.4; 5.3; section 7, item 11).
2. **A load could copy a record before it refused it,** and its sums could overflow at the largest
   limits. A record is now checked by its lengths first. What the store reads is the store's to
   bound, and the design says so (5.5, 5.1).
3. **A callback of the store's could run under the router's lock, or throw into the stop.**
   Canceling a token runs what was registered with it, at once. The callbacks are now named as the
   store's code, with what the router owes them (5.1, 5.2). How the stop hands the cancellation on
   is in the plan.
4. **The allowance of a load reached a router that keeps no message, and the two bounds differed
   by one.** A router with a limit of 0 loads no message; the storage holds at most N + 255 by the
   router's own writing and N + 256 after a load; and what a router takes while it is past a limit
   is said for each limit (5.5, 5.3; section 7, items 12 and 13).
5. **A round was bounded by what it wrote, not by what it looked at,** so a table of expired
   messages was walked under the lock in one go, and a round could call the store with nothing
   (5.3).
6. **`Retain` before the load, and the writer's start.** The plan threw in fewer cases than 5.2
   said; 5.2 now names the one case that does not throw. A call that marked a topic and then
   returned early left the writer unstarted; 5.3 now says that every such call starts it. Both cost
   a host without a store a test more than the draft's "one", and the goal and 5.6 say what it is
   (5.2, 5.3, 5.6; section 7, item 14).

Findings 7 and 8 are the sample's and the tests': what a store checks when it reads is in 5.1, the
example's `finally` and the store's time limits in 5.2, and the tests and the workloads in sections
8 and 9.

## 13. Settled while it was built

The owner had [the plan](../plans/2026-12-21-retained-message-store-plan.md) built as it was
written (2026-12-21), with its decisions:

1. **The changelog heading is `## 1.0.0`** (section 10).
2. **`MqttRetainedChange` has two public constructors,** `(in MqttRetainedRecord record)` and
   `(MqttTopic removed)`, so that a host can test its own store. The first throws
   `ArgumentException` for the default record.
3. **The sample `samples/RetainedStore`** has `SqliteRetainedMessageStore`, on `Microsoft.Data.Sqlite`,
   which `Directory.Packages.props` pins for the sample and the interop tests only. It checks what
   it reads as 5.1 asks, its table is `STRICT` and `WITHOUT ROWID` with the topic as a `BLOB` key,
   and it refuses a table of that name of another shape. Its tests run against a file.
4. **`LoadRetainedAsync` and `StopRetainedAsync` throw `InvalidOperationException` for a wrong
   state before they return a task;** a load past its limits and a bad record fail the task.
5. **`UnsavedRetainedChanges` keeps the number the stop returned;** the table is let go at the
   stop.
6. **The writer never waits:** it runs what is due and ends, and one timer of the router's
   `TimeProvider` starts it again for a retry.
7. **A message held back is not tried while 256 or more removals wait,** as no other message is
   written then (5.3). It is tried as soon as they are fewer, with no wait of its own: the review
   of the pull request found that a wait set while it could not be tried outlasted a stop.

And what the building settled, each a case this design left open:

8. **A loaded record whose topic is over 65,526 bytes fails the load** with
   `InvalidDataException`, beside the three of 5.5: `Retain` keeps no message for such a topic, so
   the router could not have written it.
9. **`MqttRetainedRecord.ExpiresAt` is kept in UTC;** a time given with another offset is the same
   moment.
10. **The stop's token is looked at twice by the writer,** when a round is taken and again just
    before the call, with no lock held, so that a stop canceled between the two makes no call.
    The `SaveAsync` in progress gets a token of the router's own, which the stop cancels.
11. **A round of one that fails holds its topic back without a wait for the rounds only when the
    call before it succeeded,** so that a new topic is saved at once beside one the storage refuses.
    After a call that failed it waits as any round that failed: in an outage, new topics that come
    one at a time would otherwise each make a call at once, past the two in 30 seconds of 5.4. The
    review of the branch found it.
12. **The stop tries every topic held back at once,** one try each, the removals first and each in
    the order they were held back, before a failed try waits again (5.2); the first version tried
    only the first of them at once. The review of the branch found it. Each topic held back when
    the stop begins is marked as owed its try, and a call already running then, a try or a round,
    uses up none of the stop's tries nor the rounds' retry at once: the review of the pull request
    found that a try running at the stop took the turn of the topic behind it.
13. **The removals and the messages held back are two lines,** so that choosing a try takes the
    head of one of them, under the lock, whatever their length (5.3 bounds a round to 256 topics
    looked at). The first version looked through every message held back while 256 removals were
    outstanding. The review of the pull request found it.
14. **The sample's store checks a message's topic, payload and properties against its limits
    before it writes,** the limits its load holds a row to, so that a change it could not load is
    refused and stays unsaved instead of failing the next start. Its table must be keyed by the
    topic alone. The review of the pull request found both.

**Measured** (the tests in `TopicRouterCostTests`, on .NET 10 and 11): a message that waits to be
saved costs 51 to 52 bytes beside what the memory holds anyway, within the 64 the tests allow; a
removal that waits, 138 to 140 bytes besides its topic, within 160; and a backlog of 10,000 topics,
once saved, leaves nothing measurable (0 to -2 bytes a topic; 46 to 49 when the table's arrays
are kept instead of let go). A change of a retained
message allocates with a store what it allocates without one, and one that repeats what is kept
allocates nothing (`ServerAllocationTests`). The timings are in
[the measurements](../bench/2026-12-retained-message-store.md).
