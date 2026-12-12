# `MqttTopicRouter`: a topic table and fan-out on top of the handler

An addition to the public API of `MqttWire.Server`, for issue #36. It amends section 3 ("What
it is not"), section 6.2 ("Public API: the server"), section 6.10 ("Shared topics through the
host"), section 6.11 ("Kept open for later") and section 6.13 ("Tests", item 8) of
[the design](2026-11-19-mqttwire-design.md), which stays the authority for everything else.

This is for the server side only. Nothing in `src/MqttWire/Link` or `src/MqttWire/Codec`
changes, and the client does not change. Nothing in the server's own connection code changes
either: the router is a class beside it that uses `MqttWireConnection.TrySend`. So the server
behaves as before for a host that does not use the router.

Status: written on 2026-12-01 with the change itself. The owner chose the shape, exact topics
only, and no retained messages that day (section 6); the rest is for the owner to check in the
pull request. Amended in the pull request's review, the same day: section 11 lists what
changed.

Amended since: [the retained messages' design](2026-12-01-retained-messages-design.md), for
issue #37, amends section 2 (the router now keeps retained messages, and honours Retain
Handling, Retain As Published and No Local) and section 5 (its new members). The text below is
as it was approved.

Amended since: [the properties of a PUBLISH](2026-12-03-publish-properties-design.md), for
issue #38, amends section 5: the router sends a publish on with what is left of its lifetime and
its other properties, unaltered, and does not send on a live publish whose lifetime is 0; a
retained message keeps its properties. The text below is as it was approved.

Amended since: [shared subscriptions](2026-12-12-shared-subscriptions-design.md), for issue
#44, amends section 2 (shared subscriptions are kept when the host turns them on), section 5
(a group is one slot of its topic, and no subscription, rather than no connection, gets one
publish twice) and section 7, item 8. The text below is as it was approved.

Amended since: [subscription identifiers](2026-12-12-subscription-identifiers-design.md), for
issue #45, amends section 2: the server now passes a subscription's identifier with its options,
and the router keeps it and attaches it to what the subscription delivers. The text below is as
it was approved.

## 1. Intent

MqttWire does no routing between clients (design 3). A host that wants clients to talk to each
other keeps a table of who is subscribed to which topic, finds the subscribers of each publish
and sends to each. The repository did it twice, in `tests/MqttWire.TestHost/ExactTopicHandler.cs`
and in `samples/GroupChat`, and each had to get the same things right:

- the payload of a publish is valid only during `OnPublish`, so it is copied, once;
- a subscriber gets a message at no higher QoS than it was granted;
- `TrySend` is not called under the host's lock, because it can end a connection whose
  `OnClosed` then waits for that lock (design 6.10);
- the table is cleaned in `OnUnsubscribe` and in `OnClosed`.

Both also paid for it on every publish: a string for the topic, a lock that every publishing
connection takes, and in the test host a copy of the recipients and a second encoding of the
topic.

The router does this once, for every host. A chat host is left with its authorization checks.

Design 6.11 said that what the helper should do "is clearer once a messaging app is built on
it", and the issue put GrainWire's move to MqttWire first. The owner asked for the router on
2026-12-01, before that move. What is known is enough for this version: GrainWire does not use
shared topics (it delivers to each member's own inbox, an exact topic), and `GroupChat` uses one
exact topic for each group. Neither needs more than this version does.

## 2. Goals, non-goals, anti-goals

Goals:

- A host routes between clients with one call in each of four handler methods, after its own
  checks.
- A publish finds its subscribers without a lock and without an allocation of the table's: no
  string for the topic, no encoded topic, no copy of the recipients. The one allocation left is
  the copy of the payload, which `TrySend` needs.
- Adding and removing a subscription cost a constant amount of time and memory when averaged
  over many, whatever the number of subscribers of the topic.
- A connection that subscribed to nothing costs the router nothing, and a host that does not
  use the router pays nothing for it (design 6.14).
- `TrySend` is never called under a lock.

Non-goals:

- **Wildcards** (`+`, `#`). A filter with one is not added. See section 4.
- **Shared subscriptions** (`$share/...`). Not added.
- **Retained messages.** The router stores none. Issue #37 stays open.
- **Authorization.** The host decides before it calls the router.
- **No Local, Retain As Published, Retain Handling, subscription identifiers.** The server does
  not pass them to the host ([docs/mqtt-support.md](../mqtt-support.md), SUBSCRIBE).
- **Subscriptions that outlive a connection.** There are no sessions (design 3).
- A registration with dependency injection. The host creates the router; a host that wants it
  from the container registers it itself.

Anti-goals:

- A field on `MqttWireConnection`, or any other cost for a host that does not use the router.
- A lock on the publish path.
- A table that keeps a connection for ever when the host does what the documentation says.
- MqttWire grows into a broker: the router is one optional class, and the server does not know
  it.

## 3. Constraints

- The public API of a shipped package: an addition, not a change (AGENTS.md, "Design").
- No new package dependency.
- The hot-path rules for a publish: no LINQ, no closure, no boxing, no string.
- Both targets from one source; no code path for one target only.
- `OnClosed` never runs inside `TrySend` (design 6.2), so a fan-out is never re-entered by the
  end of one of its recipients.

## 4. Approaches

**What the host sees.** Two shapes were put to the owner:

1. **A table the handler calls.** A sealed `MqttTopicRouter` that the host creates and calls
   from its own `IMqttWireHandler`. Nothing changes in the server or in dependency injection,
   and authorization stays ordinary host code in front of each call. **Chosen.**
2. A ready-made handler. MqttWire ships the `IMqttWireHandler`, and the host implements a
   smaller authorizer interface and registers it with a new call. Less host code, but a second
   interface and a second registration to keep stable, and a host with logic of its own in
   `OnPublish` has to fit it into the authorizer.

A base class to derive from was not put forward: classes are sealed unless designed for
inheritance, and design 5 turned the same idea down for the connection.

**Which filters match.** Two were put to the owner:

1. **Exact topics only.** A filter is a topic; a publish finds it with one hash lookup. **Chosen.**
2. Wildcards as well, in a tree of topic levels beside the exact table. It needs a topic encoded
   for every publish that matches through a wildcard, since the subscribed filter is then not
   the topic to send with, and a rule for a connection that matches through several filters.
   No host of the repository needs it. It can be added later without a change to the members
   below: `Subscribe` would start to return `true` for such filters.

**Retained messages.** Put to the owner: leave them to #37, or store the last retained publish
for each topic in the router. **Left to #37.** They need limits on number and size, and the
SUBSCRIBE's retain options, which do not reach the host today.

**How the table is kept.** Three ways were weighed:

1. One dictionary under one lock, read under it. A publish takes a lock that every other
   publish takes, and must copy the recipients out before it sends, as the test host did.
2. Immutable snapshots, replaced on every change, as the sample did. A publish copies nothing,
   but a join to a topic with 10,000 subscribers allocates and copies 160 KB, and a publish
   still takes the lock to find the snapshot.
3. **Arrays that are appended to and tombstoned in place, and replaced only when full or mostly
   empty, in tables that are read without a lock.** A publish takes no lock and copies nothing;
   a join or a leave costs a constant amount when averaged. **Chosen**; section 5 has the rules
   that make reading it without a lock safe.

## 5. The design

```csharp
public sealed class MqttTopicRouter
{
    public MqttTopicRouter();

    public bool Subscribe(MqttWireConnection connection, string topicFilter, MqttQoS qos);
    public bool Unsubscribe(MqttWireConnection connection, string topicFilter);
    public int Remove(MqttWireConnection connection);

    public int Publish(in MqttPublish publish, MqttWireConnection? except = null);
    public int Publish(MqttTopic topic, ReadOnlyMemory<byte> payload, MqttQoS qos, MqttWireConnection? except = null);

    public bool IsSubscribed(MqttWireConnection connection, ReadOnlySpan<byte> utf8Topic);
    public int CountSubscribers(ReadOnlySpan<byte> utf8Topic);
}
```

A chat host with it:

```csharp
private readonly MqttTopicRouter _router = new();

public MqttSubscribeResult OnSubscribe(MqttWireConnection connection, string topicFilter, MqttQoS requested) =>
    MayJoin(connection, topicFilter) && _router.Subscribe(connection, topicFilter, requested)
        ? MqttSubscribeResult.Granted(requested)
        : MqttSubscribeResult.NotAuthorized;

public void OnUnsubscribe(MqttWireConnection connection, string topicFilter) =>
    _router.Unsubscribe(connection, topicFilter);

public MqttPublishResult OnPublish(MqttWireConnection connection, in MqttPublish publish)
{
    if (!_router.IsSubscribed(connection, publish.Topic)) return MqttPublishResult.Refuse(MqttReasonCode.NotAuthorized);
    _router.Publish(publish);
    return MqttPublishResult.Accepted;
}

public void OnClosed(MqttWireConnection connection, MqttCloseReason reason) => _router.Remove(connection);
```

**What each member means**

| Member | Contract |
|---|---|
| `Subscribe` | Adds the connection to the topic's subscribers, or replaces the QoS of the subscription it has. `true` when the connection is subscribed now. `false` when nothing changed: the filter is not a topic a message can be sent to (it holds `+` or `#`, is a shared subscription, is empty or over 65,526 UTF-8 bytes, or holds U+0000 or an unpaired surrogate), or the connection is closing or has ended. It never throws for a filter, which comes from a client; it throws `ArgumentNullException` for a null argument and `ArgumentOutOfRangeException` for a QoS that is not 0, 1 or 2. The QoS to pass is the one granted; the QoS the client asked for is a correct value, because the server lowers the SUBACK and every delivery to `MaxQoS`. |
| `Unsubscribe` | Removes the subscription. `true` when it was there; `false` changes nothing. |
| `Remove` | Removes every subscription of a connection and returns how many there were. For `OnClosed`. |
| `Publish(in MqttPublish, …)` | Sends a client's message to every subscriber of its topic, each at the lower of the message's QoS and the QoS granted. The payload is copied once, when there is a subscriber to send to, and every recipient shares the copy. Returns the number of connections that took the message (`MqttSendResult.Taken`: accepted, not delivered); 0 when nobody is subscribed. |
| `Publish(MqttTopic, …)` | The same for a message of the host's own. The payload is referenced, not copied, as by `TrySend`. Throws `ArgumentException` for the default topic and for a QoS that is not 0, 1 or 2, as `TrySend` does. |
| `except` | A connection that does not get the message although it is subscribed: usually the publisher, for a host that does not echo. `null` sends to all, the publisher included when it is subscribed. |
| `IsSubscribed` | Whether the connection is subscribed to exactly this topic, given as UTF-8 bytes such as `MqttPublish.Topic`. For a host that lets only subscribers publish. |
| `CountSubscribers` | The number of connections subscribed to the topic now. |

**The rules for a host**

- **Call `Remove` from `OnClosed`** for every connection the host ever subscribes. The router
  keeps a subscribed connection, and sends to it, until then; a `TrySend` to a connection that
  has ended answers "not open" and is not counted.
- **A subscription is never added for a connection that is closing or has ended.** `Subscribe`
  and `Remove` take the same lock, and a connection moves to Closing before its `OnClosed` and
  never back. So whichever of a `Subscribe` and the host's `Remove` takes the lock second finds
  the other's work, and a host that subscribes from another thread just as a connection ends
  leaves nothing behind.
- **A host that subscribes inside `OnAdmit` does so only once it has decided to accept.** A host
  may subscribe a connection of its own accord from `OnAdmit` on. But `OnClosed` is called only
  for a connection that `OnAdmit` accepted: when the handler subscribes and then refuses, or
  throws, nothing removes that connection, and the router keeps it and sends to it for as long
  as the router lives. So the handler subscribes as the last thing before it returns the
  acceptance, or calls `Remove` itself on the path that refuses or throws. The same is in the
  remarks of the class and of `Subscribe`.
- **A publish that runs while a subscription changes may or may not see the change.** A
  connection can get a message that was published just as it unsubscribed, and can miss one
  published just as it subscribed. A connection that stays subscribed gets every message once.
- **No connection gets one publish twice,** also when it unsubscribes and subscribes again while
  that publish is being sent: the subscription it makes then is not part of that fan-out
  ("Inside", below).
- **A subscriber that cannot take a message does not stop the others.** One that has fallen too
  far behind, or for which the message is too large, is closed by `TrySend` (design 6.6), and
  the fan-out goes on.
- **`Subscribe` and `Unsubscribe` search the connection's own subscriptions**, so their time
  grows with the number of subscriptions that connection holds, not with the subscribers of the
  topic. How many subscriptions a connection may hold is the host's to bound, as the length of
  its topics is.
- **Where it is called from does not matter.** Every member may be called from any thread, from
  inside a handler method or not.

**Threads and locks**

- `Publish`, `IsSubscribed` and `CountSubscribers` take no lock of the router's.
- `Subscribe`, `Unsubscribe` and `Remove` take one lock of the router, for a few field updates
  and, now and then, the copy of one array. It is never held across `TrySend` or any code of
  the host's.
- **What the router removes is the contention of the table, and no other.** `TrySend` takes the
  lock of its connection's own send path for a moment (design 6.6). Two publishes with a
  recipient in common therefore still take turns at that connection, as any two sends to one
  connection do, whatever table found it. Publishes whose recipients differ do not meet.
- So the router adds nothing to the lock-order rule of design 6.2: it takes no lock of the
  server and calls no host code.

**Inside**

- **Two tables**, both `ConcurrentDictionary`, which is read without a lock:
  - topic → `TopicRoute`, keyed by the topic's UTF-8 bytes. The key is the array of the route's
    `MqttTopic`, and the table is looked up by a span (`GetAlternateLookup<ReadOnlySpan<byte>>`),
    so the topic of a publish, a view of the packet's buffer, finds its route as it is. The hash
    is `System.HashCode`'s, seeded at random for each process: topics come from clients.
  - connection → `ConnectionRoutes`, present only while the connection has a subscription.
- **A `TopicRoute`** holds the topic, encoded once, and an array of 16-byte slots: the
  connection, the QoS granted, and where the connection keeps its entry for this topic.
- **A `ConnectionRoutes`** holds an array of 16-byte entries: the route, and the connection's
  slot in it. So removing a subscription, or a whole connection, searches no topic's
  subscribers.
- **How an array changes**, which is what makes reading it without a lock safe:
  - a new slot is written behind the last one used, and only then made visible, with a volatile
    write: in a topic's array by counting it (below), in a connection's array by the reference
    a reader looks for, written last. A reader that sees the slot sees all of it;
  - a slot is emptied by clearing its reference, and is never filled again. So a reader never
    pairs one subscriber's connection with another's QoS;
  - when the array is full, or at most a quarter of it is still in use (for arrays of 8 slots
    and more), what is left is copied to a new array of twice its number, which then replaces
    the old one. The slot numbers the two sides keep of each other are corrected in the same
    step, under the lock. A reader that holds the old array goes on over it;
  - subscribing again replaces the QoS in place: one byte.
- **A publish walks a fixed part of a topic's array.** The first slot of a topic's array is a
  header that holds no subscriber: it holds the number of slots filled so far in that array. A
  publish reads the array and then that number, once, and walks only that many slots. The
  number is in the array, not in a field beside it, so that it is always the number of the
  array the reader holds. A slot filled after the publish began lies behind what it walks, or
  in a newer array, so the publish does not see it. This is what keeps a connection that leaves
  and subscribes again during a fan-out from getting the message twice: its old slot may have
  been sent to already, and its new one is not walked. No set of the recipients of one publish
  is kept for it. `IsSubscribed` walks a connection's whole array instead: it stops at the first
  entry of the route, so an entry added meanwhile changes nothing but the answer to a question
  that was asked just as it changed.
- **The first array of each has room for one**, so a topic with one subscriber and a connection
  with one subscription, an inbox, hold no spare slot; a topic's array has its header beside it.
- **A filter is encoded on the stack** when it is at most 85 characters, and into a rented
  buffer otherwise: of three bytes for each character, but never of more than 65,526 bytes, the
  longest topic that is kept, so that the largest buffer comes from the pool's 64 KiB arrays and
  not, for a filter of 65,526 characters, from its 256 KiB ones. A filter that would encode to
  more does not fit and is not a topic the router keeps. Subscribing to a topic that already has
  a route makes no array for the topic.
- `MqttTopic` gains two internal members for this: `TryEncode`, which says without throwing
  what `Create(string)` says with an exception, and `CopyValidated`.

**Cost**

- **For a host that does not use it:** nothing. `MqttWireConnection` has no new field, and the
  server no new code path.
- **For a connection that subscribed to nothing:** nothing in the router.
- **Memory for a subscription**, measured over 2,000 connections
  ([the report](../bench/2026-12-topic-router.md)): 163 to 192 bytes for a connection's one
  subscription to a topic many share, and 358 to 416 bytes for a connection's one subscription
  to a topic of its own, the topic's entry included. Every further subscription of a connection
  and every further subscriber of a topic is one 16-byte entry and one 16-byte slot, in arrays
  that are at most twice, and after many removals four times, what is in use.
- **Time for a publish:** one hash of the topic's bytes, one lookup, and a walk over the
  topic's filled slots. The report has the figures against the two tables it replaces: less
  than either with one subscriber, and with a hundred possibly about 1 ns more for each
  recipient than a table of immutable snapshots, which the runs point to and do not settle.
- **A rebuild** of a topic's array looks up each subscriber's connection once. It happens when
  the number of subscribers has doubled or fallen to a quarter, so it is constant when averaged,
  but one `Subscribe` to a topic with very many subscribers can hold the router's lock for the
  time that takes. Publishes do not wait for it.

## 6. Decided by the owner

1. **The shape:** a table the handler calls (2026-12-01, the first of the two in section 4).
2. **Exact topics only** in this version (2026-12-01).
3. **No retained messages in the router;** they stay with #37 (2026-12-01).
4. **Now,** before GrainWire's move to MqttWire (2026-12-01, by asking for it).

## 7. Proposed by Claude (owner to check)

1. **The name** `MqttTopicRouter`, and the member names of section 5.
2. **`Subscribe` returns a `bool`,** not an `MqttSubscribeResult` and not an enum. A host can
   act on a `bool` whether it calls from `OnSubscribe` or of its own accord, and a host with
   checks of its own has usually refused a wildcard before the router sees it.
3. **`Subscribe` refuses a connection that is closing or has ended,** so that a late call
   cannot leave a subscription that is never removed.
4. **The router does not remove a connection by itself** when a send to it answers "not open".
   That would put a change of the table on the publish path, and would clean only the topics
   that are published to. `Remove` from `OnClosed` is the one rule.
5. **`except`,** so that a host can decide whether a publisher gets its own message back, which
   design 6.10 lists as the host's decision.
6. **A second `Publish` for the host's own messages,** which neither copies the payload nor
   needs an `MqttPublish`, which only the server can make.
7. **`IsSubscribed` and `CountSubscribers` take the topic as UTF-8 bytes,** which is what a
   handler has in `OnPublish`.
8. **A shared subscription is not added.** Kept as an exact topic it would never match a
   publish, and the client would believe it had one.
9. **No removal of an empty connection's or topic's entry is delayed:** the entry of a topic
   goes with its last subscriber, and that of a connection with its last subscription.
10. **`ExactTopicHandler` and `samples/GroupChat` now use the router,** so the interop tests,
    the MQTT.js tests and the sample exercise it, and the sample shows the few lines a host is
    left with. The sample's `GroupTable`, `Group` and `ChatMember` are removed.
11. **`MqttWire.Server` lets `MqttWire.Microbench` see its internals,** so that the benchmark
    can make connections without Kestrel.

## 8. What changes in the design

In the same pull request:

- Section 3: the non-goal "routing between clients" now says that MqttWire's server does none,
  and that the optional router is there for a host that wants it.
- Section 6.2: the sentence on the whole public surface names the router.
- Section 6.10: the example uses the router, and the text says what the router does for the
  host and what is still the host's.
- Section 6.11: the routing helper is no longer "kept open"; it points here. Retained messages
  stay.
- Section 6.13, item 8: the small host is the router's.

`README.md` gains a section on routing with the router. `CHANGELOG.md` gets an entry for
`MqttWire.Server` under a new heading, `0.1.0-preview.5`. `docs/mqtt-support.md` says, at a
glance and in section 8, that the server keeps no subscriptions and that the router is the
optional table for exact topics. `docs/roadmap.md` moves #36 out of "later".
`samples/GroupChat/README.md` describes the handler as it is now.

## 9. Tests

Unit tests over the in-memory link, with real connections of a server (`TopicRouterTests`):

- an exact topic is kept, counted and found, and gets a message;
- what is not added and changes nothing: wildcards in every position, shared subscriptions, an
  empty filter, U+0000, an unpaired surrogate;
- the length limit in characters of one, two and three bytes: 65,526 bytes are kept and 65,527
  are not, as `MqttTopic.Create` has it;
- a topic of non-ASCII characters matches by its bytes, and another case does not;
- the lower of the two QoS; subscribing again replaces the QoS and adds nothing;
- `except`; nobody subscribed; a message of the host's own;
- the caller's bugs throw and change nothing;
- unsubscribing removes only that subscription; removing a connection removes all of its own
  and no other's;
- a connection that ended is not subscribed (fails without the check of the state);
- a subscriber that ended and was not removed is skipped, and those behind it get the message;
- 200 subscribers join one topic, 190 leave from the middle outwards, 50 come back: each
  publish reaches exactly those subscribed, once;
- 20,000 random steps over 24 connections and 9 topics against a model, with a fixed seed:
  after every step the counts agree, and every publish reaches exactly the model's subscribers
  at the model's QoS. It fails when either side stops telling the other of a moved slot;
- through a handler: SUBSCRIBE, PUBLISH, UNSUBSCRIBE and the end of a connection.

A stress test (`TopicRouterStressTests`): four threads publish 5,000 messages each while two
threads subscribe, unsubscribe and remove 24 connections of the same topic. Three connections
that stay subscribed get every message once and in each publisher's order, and the table ends
with exactly what each thread left.

Allocation tests (`ServerAllocationTests`, parallelization disabled): a client's publish that
the host checks with `IsSubscribed` and routes to two subscribers allocates exactly the copy of
its payload; a publish nobody is subscribed to allocates nothing; a message of the host's own
to three subscribers allocates nothing.

Memory tests (`TopicRouterCostTests`, in the collection of `IdleCostTests`): 2,000 connected
connections that subscribed to nothing leave the router empty; one subscription each to a
shared topic costs at most 256 bytes; one each to a topic of its own at most 512.

The tests that were there cover it too: `SharedTopicTests`, the interop tests and the MQTT.js
tests run through `ExactTopicHandler`, which is now the router's.

Added in the review:

- three and four subscribers, of which the first leaves and subscribes again from inside the
  write to the second, so between two sends of one publish: it gets the message once, `Publish`
  returns the number of subscribers, and the next message reaches all. With three, the new
  subscription takes an unused slot of the array being walked, and the test fails when the walk
  covers the whole array; with four, a new array is made;
- the stress test also reads what each connection got whose subscription came and went: the
  sequence numbers from each publisher rise strictly, so none came twice. It fails, too, when
  the walk covers the whole array. And a publisher that fails now still counts as done, so the
  other threads end and the test reports what was thrown instead of a timeout.

## 10. Measurement

[The report](../bench/2026-12-topic-router.md): a publish to 1, 10 and 100 subscribers through
the router and through the two tables it replaces, with and without the check that the
publisher is subscribed; four threads publishing at once; and the memory of a subscription. On
both runtimes.

## 11. Changed in the review

1. **`IsSubscribed` reads each entry with a volatile read** (794f558), as the entry is written.
2. **A topic's array carries the number of its filled slots, and a publish walks only those**
   (533e5c1). Before, a publish walked the whole array, unused slots included, and a connection
   that left and subscribed again during a fan-out could be appended into a slot the publish
   had not reached yet and get the message a second time. The owner found and reproduced it.
3. **The buffer a filter is encoded into is capped at 65,526 bytes** (533e5c1). Before, a filter
   of 65,526 characters asked the shared pool for 196,578 bytes and got one of its 256 KiB
   arrays.
4. **The documentation says which contention the router removes** (the table's, not that of a
   connection's send path), and **what a host that subscribes inside `OnAdmit` must do** when it
   then refuses or throws.
5. **The benchmark's baseline for the sample's former handler makes one string of the topic,**
   as the sample did, not two. The report has the figures of the corrected baseline.
