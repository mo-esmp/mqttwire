# Shared subscriptions in `MqttTopicRouter`

MQTT 5 shared subscriptions as a feature of the optional router, for issue #44: a client that
subscribes to `$share/{ShareName}/{topic}` joins a group, and each message published to the
topic goes to one member of each group, while the plain subscribers of the topic still get
theirs. It amends section 3 ("What it is not"), section 6.6 ("The server connection":
"Sending"), section 6.7 ("What is done with each MQTT property"), section 6.10 ("Shared topics
through the host"), section 6.11 ("Kept open for later") and section 6.13 ("Tests") of
[the design](2026-11-19-mqttwire-design.md), which stays the authority for everything else, and
section 2 ("Goals, non-goals, anti-goals"), section 5 ("The design") and section 7, item 8, of
[the router's design](2026-12-01-topic-router-design.md).

It is for the server. The router does the work; one fix in the server's send path (section 5)
makes what a refused send means true for every host. The codec gains one helper that splits a
shared filter, used by the server only: what it accepts is what `Topics.IsValidFilter` accepts
today, so the client and the server's check of a SUBSCRIBE do not change. Nothing in
`src/MqttWire/Link` changes, and the client does not change: it can already subscribe to a
`$share/` filter.

Status: written on 2026-12-12, before the change, after a review of its plan
(`docs/plans/2026-12-12-issue-44-plan-review.md`, whose findings are taken in). The choices of
section 9 were made by the owner on 2026-12-12; those of section 10 by Claude, for the owner to
check in the review of the pull request.

## 1. Intent

A shared subscription is how MQTT load-balances workers: every worker subscribes to
`$share/workers/jobs`, and each job published to `jobs` goes to one of them (MQTT 5, 4.8.2).
Today MqttWire passes the filter to the host like any other (design 6.10), and the router
refuses it (router design, 7.8): a host that wants the standard behaviour parses the filter,
keeps the groups, and picks a member itself, and gets the same things to get right as the
router took over for plain topics (router design, 1): a lock off the publish path, one copy of
the payload, the lower QoS, the clean-up in `OnClosed`.

The router does it once, for every host that turns it on.

## 2. Goals, non-goals, anti-goals

Goals:

- A host that routes with the router turns shared subscriptions on with one option and writes
  no other code: `Subscribe`, `Unsubscribe` and `Remove` take a shared filter as they take a
  topic.
- Each message reaches exactly one member of each group of its topic, at the lower of its QoS
  and the QoS that member was granted; two groups on one topic get one copy each, and the plain
  subscribers of the topic theirs (MQTT 4.8.2).
- A member that cannot take a message does not lose it for the group while another member can.
- The member is picked by a policy the host chooses: round-robin, least queued or random.
- A connection with no shared subscription, and a host that does not turn the option on, pay
  nothing more, in memory or on the publish path.

Non-goals:

- **Wildcards in a group's filter.** The router keeps exact topics (router design, 6.2), and a
  group's filter is a topic too: `$share/g/a/+` is not added.
- **Moving a message that a member took to another member** when the member leaves (section 7).
- **Shared Subscription Available in the CONNACK** (section 8).
- **Shared subscriptions in the server without the router.** The server keeps no subscription
  (design 3); a host without the router still gets the whole filter in `OnSubscribe`.

Anti-goals:

- A field on `MqttWireConnection`, or a byte more for a topic, a subscription or a connection
  that has no shared subscription.
- A second lookup, or any work per publish, for a topic that has no group.
- A lock on the publish path.
- A host's own check on a filter bypassed by an upgrade: a host that refuses `admin/...` must
  not find `$share/x/admin/y` accepted by a router it did not reconfigure.

## 3. The options and the counter

```csharp
public enum MqttSharedSubscriptionPolicy
{
    RoundRobin = 0,
    LeastQueued = 1,
    Random = 2,
}

public sealed class MqttTopicRouterOptions
{
    public bool SharedSubscriptions { get; set; }                               // false
    public MqttSharedSubscriptionPolicy SharedSubscriptionPolicy { get; set; }  // RoundRobin
}

public sealed partial class MqttTopicRouter
{
    public long SharedMessagesDropped { get; }
}
```

- `SharedSubscriptions` off, the default: `Subscribe` returns `false` for a `$share/` filter and
  adds nothing, as before. On: `Subscribe` keeps `$share/{ShareName}/{topic}` (section 4.1).
- `SharedSubscriptionPolicy`: how a group picks the member a message goes to (section 6). An
  undefined value makes the router's constructor throw `ArgumentOutOfRangeException`, as a
  negative limit does. Both are read once, in the constructor.
- `SharedMessagesDropped`: the number of times a group had a message for which no member could
  take it (section 6). It is raised with one interlocked add, only then, and read with a
  volatile read. It names neither the group nor the publish; a host that wants more keeps its
  own count of `Publish`'s results.

## 4. The table

### 4.1 Which filters are kept

With the option on, `Subscribe(connection, "$share/{ShareName}/{rest}", options)` keeps the
membership when:

- the filter splits: a share name of at least one character with none of `+`, `#` or `/`, then
  `/`, then a rest of at least one character (MQTT-4.8.2-1, MQTT-4.8.2-2), which
  `Topics.TrySplitShared` checks;
- the rest is an exact topic the router can keep, as a plain filter must be (`MqttTopic.TryEncode`:
  no `+` or `#`, no U+0000, no unpaired surrogate, at most 65,526 UTF-8 bytes for the whole
  filter), and does not itself start with `$share/`;
- No Local is not set: MQTT makes it a protocol error on a shared filter (MQTT-3.8.3-4), which
  the codec refuses on the wire; a host that builds the options itself gets `false`;
- the connection is not closing and has not ended, as for a plain filter.

`$share/g//finance` is kept: its rest, `/finance`, is a topic. One share name on two topics is
two groups. Subscribing again to the same shared filter replaces the member's options in place,
as for a plain filter, and one `Unsubscribe` of the filter removes the membership.

### 4.2 A group is one slot of its topic

`TopicRoute` (router design, 5, "Inside") becomes an unsealed internal class with one subclass,
`ShareGroup`. A group is a route whose members are its connections, kept by the same rules
(slots appended and tombstoned in place, a header that counts the filled slots, a new array when
full or three quarters empty); each member's `ConnectionRoutes` has an entry whose route is the
group. So `Unsubscribe`, `Remove` and `IsSubscribed` find a membership as they find a
subscription, by the route's reference: a connection subscribed to `t`, to `$share/a/t` and to
`$share/b/t` holds three entries, of three routes.

A group takes **one slot in the member array of its topic's route**, beside the plain
subscribers. `RouteMember.Connection` becomes `object? Target`: a connection or a group. A
publish walks the topic's slots as before and tells the two apart by type,
`target is MqttWireConnection`, against a sealed class, on the object a send reads next anyway.
A plain subscriber costs one compare and a branch that is never taken; a group slot calls the
pick of section 6, which is not inlined into the walk.

`ShareGroup` adds to `TopicRoute`: its parent route, its slot in the parent, and the cursor of
section 6. Its own `Topic` is the whole filter, `$share/{ShareName}/{rest}`, whose array is its
key. The deliveries of a group are sent with the parent's topic.

`TopicRoute` gains one `int`: **the number of plain subscribers**, which `CountSubscribers` reads
with one volatile read. `_live` still counts every filled slot, which a rebuild needs. The int
takes 4 bytes of padding the object has (8 for the array, 8 for the topic, 4 for `_live`, in a
body of 24), so a route costs what it did; the report checks it on both runtimes.

The groups are found, on the change path only, in a `Dictionary<byte[], ShareGroup>` keyed by
the filter's bytes and looked up by a span, created with the router and touched only under the
router's lock. A publish never reads it.

### 4.3 What changes in the change path

- **Adding the first member** creates the group, then takes a slot for it in the parent route,
  creating the parent route when the topic had no subscriber. The group's slot is filled after
  the group's first member, so a publish that sees the group sees a member.
- **Removing a member** tombstones its slot in the group. **Removing the last** takes the group
  out of the group table and its slot out of the parent; the parent leaves `_routes` when no
  slot is left. The group's object stays whole for a publish that is walking it: every slot of
  it is empty, so that publish sends nothing through it.
- **Rebuilding the parent's array** moves a group's slot as it moves a connection's, and tells
  the group its new slot instead of telling a connection's `ConnectionRoutes`.
- A group's own array is rebuilt by the rules of every route, not on every removal: the pick
  walks past empty slots.

Every one of these runs under the router's one lock, as every change does.

### 4.4 What a publish can see while the table changes

The rules of the router's design hold, for a subscription in place of a connection:

- a membership that is made or removed while a publish runs may or may not get it;
- **no subscription gets one publish twice**: a publish reads a group's filled slots once, stops
  at the first member that takes the message, and does not see a slot filled after it began, so
  a member that leaves and joins again during it, or a group that loses its last member and is
  made again, gets the message at most once;
- a connection that holds several subscriptions that match gets one copy for each (section 10.4).

## 5. A refused send holds nothing (amends 6.6, "Sending")

A group tries another member when one refuses, so a refusal must mean that the refusing member
will never deliver the message. `TrySend`'s documentation says so: a message that was not taken
is held nowhere. One path broke it. When the send path is free, `DecideDelivery` takes the QoS 1
or 2 exchange record of the delivery, and only then is the PUBLISH encoded; when the encoding
throws (a pool fault), `WriteTakenDelivery` faults the send path and answers `NotOpen`. The cause,
`SendPathFaulted`, keeps a session, so the record was parked with the session and the message
was sent again, with DUP 1, when the client came back: the host was told "not taken", and the
client got it. With a group, a second member got it too.

The fix: in that catch, the record is taken back under the send path's lock before the fault
ends the connection. A connection without a session drops its records at the end anyway; one
with a session no longer parks a message it said it did not take. Every result other than
`Taken` now means that the connection holds nothing of the message, which is what the pick of
section 6 relies on.

## 6. The pick

A publish that reaches a group's slot calls the pick with the payload already copied (the one
copy every recipient shares, router design 5) and everything else by value, so that the plain
walk's locals stay in registers. When the payload is still to be copied and the publish leaves a
connection out (`except`), a group whose one member is that connection is skipped before the
copy: it has nobody to send to, so `Publish(publish, except: member)` to a topic with only that
group allocates nothing. A group with another member is not skipped, whether or not that member
can take the message. The pick returns whether a member took the message, or whether
its lifetime had passed, which ends the whole fan-out as it does for plain subscribers.

1. **Read the group's filled slots once**, and choose where to start. A candidate is a connected
   member other than `except`:
   - **Round-robin**: at the cursor. After a member takes the message the cursor moves to the
     slot after it, so empty slots do not give the member behind them a double share. The
     cursor is read and written without an interlocked operation: two publishes at once can
     start at one member, so the spread is even over many messages, not over each one. The
     report measures an interlocked cursor beside it, under four publishers.
   - **Random**: at a slot drawn from `Random.Shared` (the tests give the router a seeded one,
     through the internal constructor that already takes their clock), when it holds a
     candidate. When it does not (an empty slot, `except`, or a member whose client is away),
     one candidate is drawn among all of them by reservoir sampling, in one pass over the slots
     and allocating nothing, so every candidate is as likely as the others. Going on from the
     drawn slot instead would give a run of empty slots to the member after it: with 64 members
     of which the first 47 left, the first of the 17 left would start 48 of every 64 picks. With
     no candidate, the walk starts at the drawn slot and reaches the away members in its
     second pass. *(Amended in review: the first version walked on from the drawn slot.)*
   - **Least queued**: at the candidate that holds the fewest bytes for its client, the first
     from the cursor among equals, so that ties rotate. `except` is not ranked: an idle
     publisher would otherwise win the pick, be skipped, and leave the message to the next
     member however busy. *(Amended in review.)* The bytes are those of the
     member's current link, waiting and being written: for a session, the handle the router
     holds follows the session to its current link, as `IsConnected` does, reading
     `session.Current` once. The read takes no lock and may be a moment old. Its cost grows with
     the size of the group.
2. **First pass, connected members**, in ring order from the start: the first that answers
   `Taken` gets the message. `Expired` ends the fan-out. `NotOpen`, `Evicted` and `TooLarge`
   pass to the next member; as for a plain subscriber, the attempt that answers `Evicted` or
   `TooLarge` has closed that member (design 6.6). Connected first is best effort: a link that
   drops after the check parks the message in its session.
3. **Second pass**, only when the first met a member that was not connected: every member again,
   so that one that came back between the two passes is not missed. A session whose client is
   away parks the message (sessions design, 4.5).
4. **Nobody took it**: the group gets nothing, and `SharedMessagesDropped` is raised.

Each delivery is at the lower of the message's QoS and the QoS that member was granted, with the
retain flag of the publish when that member asked for Retain As Published and 0 otherwise.
`except` is skipped as a member, and the pick goes on to the next. No Local does not apply: a
shared subscription has none, so `PublishFrom` can pick the publisher when it is a member.

## 7. A member that leaves

A message a member has taken stays with it: the router keeps nothing per message.

| What happens | What the router does | MQTT 5 (4.8.2, 4.3.3) |
|---|---|---|
| QoS 2, the member's link drops and the client comes back | The session completes the exchange with it: the PUBLISH again with DUP 1 before PUBREC, the PUBREL again after | MUST complete with that member |
| QoS 2, the member's session ends before it comes back | The message is gone | MUST NOT go to another member |
| A member answers PUBACK or PUBREC with a code of 0x80 or more | The message is gone | MUST be discarded, and go to no other member |
| QoS 1, the member's link drops and the client comes back | The session sends it again with DUP 1 | MAY wait for that member |
| QoS 1, the member's session ends before it comes back, or it has no session | The message is gone | SHOULD go to another member |

The last row departs from a SHOULD. Moving the message needs the server to hand a session's
unacknowledged messages to the router when the session ends, and the router to keep which group
each came from: a hook in the server and memory per message in flight. It is left out of this
version and written down in `docs/mqtt-support.md` as a difference.

## 8. The CONNACK (amends 6.7)

Unchanged. The server cannot know whether a host uses the router, or turned groups on, so it
does not announce Shared Subscription Available. MQTT reads the property's absence as
"available" (3.2.2.3.15). A host that does not keep shared filters answers them in the SUBACK
with Shared Subscriptions Not Supported (`0x9E`), which a client must take as its answer. A
`$share/` filter that is not a valid filter is still answered `0x8F` by the server, before the
host is asked, and a retained message is still never stored for a `$share/` topic.

No retained message is sent when a shared subscription is made (3.8.4): the shared path of
`Subscribe` does not go through the retained store.

## 9. Decided by the owner (2026-12-12)

1. **The pick is an option with three policies**: round-robin, the default; least queued;
   random.
2. **A member keeps what it took** (section 7).
3. **The CONNACK does not change** (section 8).
4. **Opt-in**, off by default: a host whose check on a filter's text does not know `$share/` is
   not bypassed by an upgrade.
5. **A dropped message is counted on the router** (`SharedMessagesDropped`), not reported per
   call: the publish path pays nothing for it and no overload is added.

## 10. Decisions (Claude's, for the owner to check)

1. **It lives in the router.** Picking a member is routing, and the router already keeps the
   table, the lock-free walk and the clean-up; the server keeps no subscription.
2. **Exact topics only** in a group, as for a plain filter. Wildcards can come to both later,
   in one change.
3. **A group is a slot of its topic** (section 4.2). Two other shapes cost more for the hosts
   that use no group: an array of groups on every route is 8 bytes more per topic, which for a
   host with an inbox per connection is 8 bytes more per connection; a second table of groups
   by topic costs every publish to a topic with a group a second lookup, and every other
   publish a check.
4. **Overlapping subscriptions each get their copy.** A connection that holds `orders`,
   `$share/workers/orders` and `$share/audit/orders` gets three copies of one publish, as MQTT
   has it. The router's promise that "no connection gets one publish twice" becomes "no
   subscription gets one publish twice", and `Publish` returns the number of deliveries that
   were taken. For a router without groups the two read as before.
5. **`IsSubscribed` and `CountSubscribers` see plain subscriptions only.** A host that lets only
   subscribers publish asks about the topic, and a group is not a subscriber of it.
6. **No Local on a shared filter is not added** (section 4.1), rather than dropped silently.
7. **The interop of MQTTnet and MQTT.js in one group** needs a small MQTTnet process that the
   MQTT.js tests start, `tests/MqttWire.MqttNetWorker`, so that `dotnet test` does not depend
   on Node.

## 11. What changes for a host that does nothing

Nothing. A router whose option is off refuses `$share/` filters as before, and its table,
publish path and costs are as before but for the type test per subscriber of section 4.2. A
host that does not use the router sees no change but the fix of section 5, which makes `TrySend`
do what it says.

## 12. Tests (amends 6.13)

Unit tests over the in-memory link, with real connections of a server
(`TopicRouterSharedTests`, `TopicRouterSharedSessionTests` and `TopicRouterSharedPolicyTests`):

- the filter: kept with the option on; not added with it off, nor for a filter that does not
  split, a nested one, a wildcard in the rest, No Local, a connection that has ended; the split
  itself in `TopicsTests`, with `$share/g//finance`, a share name that is not ASCII and the
  longest filter;
- the table: a group made with its first member and removed with its last, the topic, group and
  connection counts back to 0; one share name on two topics; subscribing again replaces the
  options; `Remove` of a connection in two groups and subscribed plainly leaves the plain
  subscribers receiving; `CountSubscribers` stays the number of plain subscribers while groups
  come and go on another thread; a random model test of the router with shared filters and
  plain subscriptions, 24 connections on 3 topics, enough to rebuild the topics' arrays;
- the delivery: one member per message; two groups and the plain subscribers; the three copies
  of section 10.4, with three granted QoS, and the count; the round stays even when members
  left; the lower QoS; Retain As Published per member; `except`; `PublishFrom` picking the
  publisher; a member that ended, and one that is evicted, passed over; nobody takes it, and
  the counter; an away session tried last, and parking the message when no connected member
  takes it; no retained message on a shared subscribe; `Expired` stops the fan-out. A member
  that comes back between the two passes is not staged: nothing in a publish runs between the
  check of the first pass and the second, so the second pass, which sends to every member
  whatever its state, is what covers it;
- the policies: a seeded random draw, and a draw among the candidates after one of an empty
  slot; an even spread over the 17 members left of 64 after the first 47 left; least queued,
  with ties rotating, a resumed member whose new link is busy losing to an idle member while the
  cursor points at it, and `except` not ranked;
- during a fan-out (the hook in the in-memory link's write): a member that leaves and joins
  again, and a group that loses its last member and is made again, get the message at most once.
  Joining again can rebuild the group's array, which moves the slots, so the member after the
  cursor is not fixed then; the turn stays even over the next messages;
- section 7: a QoS 1 message in flight when the member's session ends is not sent to the other
  member; QoS 2 resumed before and after PUBREC; a negative PUBACK and PUBREC go to no other
  member;
- section 5: a session's encoding fault at QoS 1 and 2 answers `NotOpen`, and the resumed client
  gets no PUBLISH of it; the test fails without the fix;
- stress (`TopicRouterStressTests`): publishes to a group while its members come and go; every
  message reaches the group once.

Allocation (`ServerAllocationTests`): a client's message to a group allocates only the copy of
its payload, and a host's message nothing; a client's message to a group whose one member is the
publisher left out allocates nothing; the router's existing cases keep their numbers.
Memory (`TopicRouterCostTests`): the existing bounds hold, and a group and a member are
measured.

Interop: MQTTnet clients in one group and a plain subscriber, against the test host, each id
once across the group and once at the plain subscriber; the same with one MQTT.js and one
MQTTnet member in one group, from the MQTT.js tests.

## 13. Benchmarks (amends 6.14)

`RouterBenchmarks` and `RouterContentionBenchmarks`, before (`main`) and after, on .NET 10 and
.NET 11 in one run each: a publish to 1, 10 and 100 plain subscribers. The option changes what
`Subscribe` keeps and nothing in the publish path, which is one code path for both, so the
plain path's before and after is its measure. After only, in `RouterSharedBenchmarks`: a
publish to a group of 2 and 10 members for each policy beside one to a plain subscriber, and
the three overlapping subscriptions; in `RouterContentionBenchmarks`, four publishers on one
group beside four on one topic, with the plain cursor and, in a build patched for the
measurement only, the interlocked one. The memory of a group and of a member, and the size of
`TopicRoute` on both runtimes. The results are in
[the report](../bench/2026-12-shared-subscriptions.md).

Measured: the plain path costs about 0.5 to 1.3 ns more per subscriber, on both runtimes and
with the option off. A variant with a flag bit and `Unsafe.As` in place of the type test showed
no gain that held, so the type test stays. The interlocked cursor was no faster under four
publishers, so the plain cursor stays.
