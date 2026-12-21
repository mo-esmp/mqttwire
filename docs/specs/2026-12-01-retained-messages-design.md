# Retained messages: the subscribe options, a retain flag on `TrySend`, and a store in `MqttTopicRouter`

A change and an addition to the public API of `MqttWire.Server`, and two new public types and
one new member in `MqttWire`, for issue #37. It amends section 3 ("What it is not"), section 6.2
("Public API: the server"), section 6.6 ("The server connection": the SUBSCRIBE row of "What
each packet does", and "Sending"), section 6.7 ("What is done with each MQTT property": the
Message Expiry Interval of a PUBLISH), section 6.10 ("Shared topics through the host"),
section 6.11 ("Kept open for later") and section 6.13 ("Tests") of
[the design](2026-11-19-mqttwire-design.md), and section 2 ("Goals, non-goals, anti-goals") and
section 5 ("The design") of [the router's design](2026-12-01-topic-router-design.md). Both stay
the authority for everything else.

This is for the server side. Nothing in `src/MqttWire/Link` changes. The codec already reads the
options of a SUBSCRIBE and the properties of a PUBLISH, and already writes the retain flag of a
PUBLISH (design 6.4); since the pull request's review it also writes one property of a PUBLISH,
the Message Expiry Interval, when the server gives it one (section 13). The client never does. The client still publishes without the retain
flag and subscribes with a QoS and no other option. One thing reaches it: `MqttPublish`, which
the server and the client both make from a decoded PUBLISH, gains `MessageExpiryInterval`, and
reads the same on both sides (section 5.1). The two new types in `MqttWire` are plain values
that only the server uses in this version.

Status: written on 2026-12-01, before the change, and revised the same day after
[its review](2026-12-01-retained-messages-design-review.md); section 11 lists what the review
changed. The owner chose where the messages are kept, the change of `OnSubscribe`, the server
side only, and how each finding of the review is answered (section 6); the rest is for the owner
to check here, before any code is written. The owner approved it on 2026-12-01, and it was built
as written; section 12 lists what the building and the measurement settled. The owner's review of
the pull request, on 2026-12-02, changed four things, which section 13 lists; where it and an
earlier section differ, section 13 holds.

Amended since: [the properties of a PUBLISH](2026-12-03-publish-properties-design.md), for
issue #38, amends section 2 (a publish the router forwards live is now sent with what is left of
its lifetime, and with its other properties), section 5.2 (a retained message keeps its
properties, which count against `MaxRetainedBytes` and in `Unchanged`) and section 13 (a waiting
delivery's slot, `PendingDelivery`, grows from 32 bytes to 40, where 5.2 and 13 say it stays 32).
The text below is as it was approved.

## 1. Intent

A client that subscribes to a topic gets nothing until the next publish on it. MQTT's retained
messages give a new subscriber the last message at once: the state of a device, the topic of a
chat room. MqttWire has none. It passes the retain flag of a publish to the host
(`MqttPublish.Retain`) and stops there (design 3 and 6.11).

A host cannot do it well on top of what is there, for three reasons:

- **The options of a SUBSCRIBE do not reach the host.** The codec reads No Local, Retain As
  Published and Retain Handling, and the server drops them before it calls `OnSubscribe`
  (design 6.6: "passed on to nobody"). So a host cannot honour a client that asks for no
  retained message, or for one only when the subscription is new.
- **`TrySend` cannot set the retain flag.** MQTT asks for the flag on a message that is sent
  because of a new subscription (3.3.1.3), and on a forwarded message when the subscriber asked
  for Retain As Published (3.3.1-13).
- **Nothing keeps the last message of a topic.** Every host would write that store, its limits
  and its races itself.

The router (#36) left retained messages to this issue, because "they need limits on number and
size, and the SUBSCRIBE's retain options, which do not reach the host today"
(the router's design, section 4). This design gives the server the two missing primitives, for
every host, and puts the store in the router, for the host that uses it.

## 2. Goals, non-goals, anti-goals

Goals:

- A host with the router keeps retained messages with one more call in `OnPublish`, and by
  passing the options it now gets in `OnSubscribe` on to the router.
- A host without the router has what it needs to keep its own: the options, the retain flag on
  what it sends, and the lifetime a publish asks for.
- Retain Handling, Retain As Published and No Local are honoured as MQTT 5 says (3.3.1.3,
  3.8.3.1, 3.8.4), by the router for the host that uses it.
- A retained message that carries a Message Expiry Interval is not sent after it has expired
  (MQTT 3.3.1.3).
- A limit on how many messages are kept and on how many bytes they hold. A full store says so,
  and nothing a subscriber is sent afterwards contradicts what the publisher was told.
- A publish without the retain flag costs what it costs today: no lock, and no allocation of the
  router's.
- A retained publish that repeats what is stored allocates nothing and takes no lock: a device
  that sends its unchanged state again and again costs a comparison.
- An idle connection costs nothing more (design 6.14): `MqttWireConnection` gets no field, and a
  retained message is kept for a topic, not for a connection.
- Nothing changes on the wire for a host that keeps no retained message.

Non-goals:

- **Wildcards and shared subscriptions.** The router keeps exact topics only, so a subscription
  matches at most one retained message, and no topic is matched against a filter. MQTT sends no
  retained message to a shared subscription in any case (3.8.4).
- **The other properties of a PUBLISH** (#38): content type, user properties and the rest. A
  retained message is a topic, a payload, a QoS and a lifetime. **Sending the remaining
  lifetime on** is with them: a message to a client still has no properties (design 6.7), so a
  retained message is sent without the Message Expiry Interval that MQTT 3.3.2-6 asks for, as a
  forwarded publish is today.
- **A storage the router writes to: a file, a database, an interface to plug one in.** The store
  is in memory. A subscribe is answered on the connection's read path and cannot wait for a
  database, so the message it sends is read from memory whatever lies behind; what a storage can
  add is a load at start and a write after each change. The host does both itself, around calls
  it already makes, and gets what it needs for them: a result that says whether anything
  changed, and the message as the router keeps it (section 5). The router calls no code of the
  host's, as before. Amended by [the store's design](2026-12-15-retained-message-store-design.md): the router now loads from and writes
  to a store the host implements, still answering every subscribe from memory.
- **A store shared between servers.** A host on several servers keeps its own with the two
  primitives.
- **The client.** The retain flag on `PublishAsync` and `TryPublish`, and the options on
  `SubscribeAsync`, are a follow-up issue with a design of its own: they touch the client's
  publish path.
- **Will messages**, which stay refused (design 3).
- **Announcing "retain available".** CONNACK stays as it is; an absent property means retained
  messages are supported (MQTT 3.2.2.3.5), which design 6.11 left so on purpose.

Anti-goals:

- The server stores a message, or learns of the router. It does neither: the server passes on
  what the client asked for and sets a flag it is given.
- A lock or an allocation on the path of a publish without the retain flag.
- A store that grows without bound because clients publish to ever new topics.
- A full store that silently drops what another client stored, to make room.
- A subscriber that is sent one message while the publisher of another was told "kept".

## 3. Constraints

- `OnSubscribe` is on an interface of a shipped package: changing it breaks every host. The
  packages are previews, and the changelog says that the public API may change between previews
  and that such a change is listed as breaking. The owner chose the change (section 6).
- `MqttTopicRouter` shipped in `0.1.0-preview.5`, tagged on 2026-12-01. This design only adds
  members to it. A host that never calls `Retain` sees no change: the store is then empty, and
  every member that was there does what it did. What the class says of itself changes with the
  store, and is rewritten: "it keeps no retained message", and "no connection gets one publish
  twice", which now has one exception (section 5.2).
- No new package dependency.
- The hot-path rules for a publish, for a received publish and for the server's delivery
  encoding: no LINQ, no closure, no boxing, no string.
- Both targets from one source; no code path for one target only.
- `TrySend` is never called under a lock (design 6.10; the router's design, section 2).
- The topic and the payload of an `MqttPublish` are valid only during `OnPublish`, so what is
  kept is a copy of both.
- A topic's subscriber slot stays 16 bytes, and the reviewed rules that make reading the
  router's arrays without a lock safe stay as they are (the router's design, section 5,
  "Inside").

## 4. Approaches

**Where the messages are kept.** Put to the owner, twice: before it was known that the router
had been merged, and after.

1. **In `MqttTopicRouter`.** The router knows whether a subscription is new, which Retain
   Handling 1 needs and the server cannot know, since it keeps no subscriptions. It has a slot
   for each subscription, with room for Retain As Published and No Local. Exact topics make the
   lookup one hash. The host still makes one call for each thing it decides. **Chosen.**
2. A separate class beside the router. The router's code stays untouched, and the store could
   later serve wildcard filters by itself. But the host makes two calls where it makes one, and
   the router must still say whether a subscription was new.
3. In the server, switched on by an option. Less host code, and the retained message could
   follow the SUBACK. But the server would store messages and decide where they go, which
   design 1 says it does not, and Retain Handling 1 would still need the host.
4. The two primitives only, and no store. The smallest change. It does not do what the issue
   asks for: "store the last retained publish per topic".

**How the options reach the host.** Put to the owner:

1. **Change `OnSubscribe`:** the options replace the QoS parameter. One method, and every host
   changes one line. **Chosen.**
2. A second `OnSubscribe` with a default implementation that calls the first. Nothing breaks,
   and the interface carries two methods for one decision from then on.

**How a message gets into the store.** Two were weighed:

1. **A call of its own, `Retain`, which the host makes before it sends the publish on.** The
   host decides who may set a retained message, and what a full store answers to the publisher.
   **Chosen.**
2. Inside `Publish`, whenever the publish has the retain flag. One call less, but `Publish`
   returns the number of connections that took the message and has no way to say "not stored",
   and a host could not let some clients retain and not others without clearing the flag, which
   it cannot do: only the server makes an `MqttPublish`.

**How the store is kept.** Three were weighed:

1. One dictionary under one lock, read under it, as MQTTnet does. Every subscribe and every
   retained publish take the lock, also the one that changes nothing.
2. A field on the router's `TopicRoute`. No second table and no second lookup. But a route lives
   only while its topic has a subscriber, so its lifetime would have to change, and with it the
   code that was reviewed for reading without a lock.
3. **A third table beside the router's two, read without a lock and changed under a lock of its
   own.** One more lookup for a retained publish and for a subscribe, none for anything else.
   **Chosen.**

**When a new subscription is sent the retained message.** Three were weighed; the review found
the fault of the first, which was the design before it.

1. Add the subscription, then read the store and send. A publish that is sent to the new
   subscriber between that read and that send arrives first, and the older retained message
   after it. Reading the store again after the send finds only a change of the store, so a
   publish without the retain flag is never corrected.
2. Send under a lock that publishes take as well. It would order the two, and it would put a
   lock on the path of every publish and hold one across `TrySend`, both of which section 2 and
   section 3 rule out.
3. **Read the store and send, then add the subscription, then read the store again.** Nothing
   can be sent to a subscription that is not there yet, so the retained message is handed to the
   connection before any publish the subscription brings. The second read finds a message that
   was stored in between, whose publish may have missed the subscriber. **Chosen**; section 5.2
   says what order a client can rely on.

**A retained publish that expires.** Put to the owner after the review:

1. **Keep the lifetime and stop sending the message when it has passed.** `MqttPublish` shows
   the Message Expiry Interval, and the store keeps the moment it ends. **Chosen.**
2. Keep no message that expires, and do not send it on. Smaller, and it turns away every client
   that sets a lifetime on its state.
3. Go on ignoring the property. A message with a lifetime of one second would be sent to
   subscribers for as long as the process runs, which MQTT 3.3.1.3 rules out.

**No Local.** Put to the owner after the review:

1. **The router keeps the option and honours it** when the host names the publisher. The option
   lies in the byte the slot has. **Chosen.**
2. The example and the test host refuse a subscription that asks for it. Nothing is added, and
   a client that asks for No Local, as a bridge does, cannot subscribe.
3. Pass the option to the host and do nothing with it, as the design had it. A host with the
   router then cannot honour it at all: `except` leaves out a publisher whether it asked or
   not.

**What MQTTnet 5.2 does**, which the owner asked to be looked at, and what is taken from it:

| | MQTTnet 5.2 | This design |
|---|---|---|
| The store | `Dictionary<string, MqttApplicationMessage>` under a lock; the message is kept by reference | A table by the topic's UTF-8 bytes, read without a lock; the topic and the payload are copied, since they are views |
| Limits | None, on number or on bytes | Both; a full store answers `Full` and changes nothing |
| On a publish | Stored first, then sent to the subscribers | The same order, which the host keeps by calling `Retain` first |
| An unchanged value | Not replaced when the payload and the QoS are equal | The same, and without a lock or an allocation |
| An empty payload | Removes the message; the publish still goes to the subscribers | The same |
| On a subscribe | Every retained message is compared with the filter | One lookup |
| Retain Handling 1 | A lookup of the filter in the session's subscriptions | The router's own answer to "is it new" |
| The retain flag of a retained delivery | The stored message's flag | Always 1 |
| Retain As Published | Kept for a forwarded message | The same |
| No Local | Honoured for a forwarded message | The same, when the host names the publisher |
| Retained and SUBACK | SUBACK queued first, then the retained messages | The retained message may come first (section 5.2) |
| A publish that races a subscribe | The store is read before the subscription is made, with no lock over the two, and not again | Read, send, add, read again (section 5.2) |
| Message expiry | Kept with the message and copied into the packet that is sent; no comparison with the clock was found where a retained message is sent | Compared with the clock when a retained message is sent; not sent on |
| Storage | In memory, with events to load at start and after every change | In memory, with no event: the host makes each call, is told whether it changed anything and is given the message as it is kept; an overload loads |

## 5. The design

### 5.1 The primitives, for every host

```csharp
namespace MqttWire;

public enum MqttRetainHandling : byte
{
    SendOnSubscribe = 0,
    SendIfNew = 1,
    DoNotSend = 2,
}

public readonly struct MqttSubscribeOptions
{
    public MqttSubscribeOptions(MqttQoS qos, bool noLocal = false, bool retainAsPublished = false,
        MqttRetainHandling retainHandling = MqttRetainHandling.SendOnSubscribe);

    public MqttQoS QoS { get; }
    public bool NoLocal { get; }
    public bool RetainAsPublished { get; }
    public MqttRetainHandling RetainHandling { get; }

    public MqttSubscribeOptions WithQoS(MqttQoS qos);
}

public readonly ref struct MqttPublish
{
    public TimeSpan? MessageExpiryInterval { get; }   // new; the other members as they are
}
```

```csharp
namespace MqttWire.Server;

public interface IMqttWireHandler
{
    // was: OnSubscribe(MqttWireConnection connection, string topicFilter, MqttQoS requested)
    MqttSubscribeResult OnSubscribe(MqttWireConnection connection, string topicFilter, MqttSubscribeOptions options);
}

public sealed partial class MqttWireConnection
{
    public MqttSendResult TrySend(MqttTopic topic, ReadOnlyMemory<byte> payload, MqttQoS qos);              // as it is
    public MqttSendResult TrySend(MqttTopic topic, ReadOnlyMemory<byte> payload, MqttQoS qos, bool retain); // new
}

public readonly struct MqttTopic
{
    public ReadOnlySpan<byte> Utf8 { get; }    // was internal
    public override string ToString();         // new
}
```

- **`MqttSubscribeOptions`** is what the client asked for one filter: the options byte of
  MQTT 3.8.3.1, kept in one byte. `QoS` is the QoS asked for, which `requested` was. The
  constructor throws `ArgumentOutOfRangeException` for a QoS or a Retain Handling that is not 0,
  1 or 2, the caller's bug; the server never passes such a value, because a SUBSCRIBE that
  carries one is a protocol error before the host is called (design 6.6). `WithQoS` gives the
  same options at another QoS, for a host that grants less than was asked. The default value is
  QoS 0 with no option, which is what a plain subscribe means.
- **`OnSubscribe`** gets the options in place of the QoS. Nothing else about the call changes:
  once for each filter, in order, on the read path; the SUBACK carries the lowest of the host's
  grant, `options.QoS` and `MaxQoS`. The server still keeps no record of the subscription, and
  the options have no effect inside the server: what they mean is the host's, as the QoS is.
- **`TrySend` with `retain`** writes the PUBLISH with the retain flag as given. The overload
  without it sends with the flag 0, as today. Everything else is the same call: the same
  results, the same limits, the same charge. The flag travels with the waiting message
  (`PendingDelivery`, which stays 32 bytes) and is set when the packet is encoded.
- **`MqttPublish.MessageExpiryInterval`** is the Message Expiry Interval of the PUBLISH, or
  `null` when it carries none, which means that the message does not expire. It is read from
  the packet's properties when it is asked for: a publish whose handler never asks pays nothing
  for it. The server and the client both make an `MqttPublish` from a decoded PUBLISH, so it
  reads the same in `OnPublish` and in the client's message handler. The server does nothing
  with it by itself, as with the retain flag: what it means is the host's.
- **`MqttTopic.Utf8` and `ToString`** let a host read a topic it holds, to write it to a storage
  of its own. The default value is empty.
- **What a host does with them** is MQTT's rule, and the host's to keep: retain 1 on a message
  it sends because of a new subscription; on a message it forwards, the publish's flag for a
  subscriber that asked for Retain As Published, and 0 for the others; no message back to the
  client that published it, when that client's subscription asked for No Local; and no retained
  message whose lifetime has passed.

### 5.2 The store, in the router

[The store's design](2026-12-15-retained-message-store-design.md) adds an option and three members to what follows, for a storage
that keeps the retained messages across a restart (its 5.2).

```csharp
public sealed class MqttTopicRouterOptions
{
    public int MaxRetainedMessages { get; set; } = 10_000;
    public long MaxRetainedBytes { get; set; } = 16 * 1024 * 1024;
}

public enum MqttRetainResult
{
    NotRetained = 0,
    Stored,
    Unchanged,
    Cleared,
    Full,
}

public readonly struct MqttRetainedMessage
{
    public MqttTopic Topic { get; }
    public ReadOnlyMemory<byte> Payload { get; }
    public MqttQoS QoS { get; }
    public TimeSpan? MessageExpiryInterval { get; }
}

public sealed partial class MqttTopicRouter
{
    public MqttTopicRouter();                                // as it is: the default options
    public MqttTopicRouter(MqttTopicRouterOptions options);  // new

    public MqttRetainResult Retain(in MqttPublish publish);                                  // new
    public MqttRetainResult Retain(in MqttPublish publish, out MqttRetainedMessage stored);  // new
    public MqttRetainResult Retain(MqttTopic topic, ReadOnlySpan<byte> payload, MqttQoS qos,
        TimeSpan? expiresIn = null);                                                         // new

    public bool Subscribe(MqttWireConnection connection, string topicFilter, MqttQoS qos);                  // as it is
    public bool Subscribe(MqttWireConnection connection, string topicFilter, MqttSubscribeOptions options); // new

    public int Publish(in MqttPublish publish, MqttWireConnection? except = null);   // as it is
    public int PublishFrom(MqttWireConnection publisher, in MqttPublish publish);    // new
    public int Publish(MqttTopic topic, ReadOnlyMemory<byte> payload, MqttQoS qos,
        MqttWireConnection? except = null);                                          // as it is

    // Unsubscribe, Remove, IsSubscribed, CountSubscribers: as they are.
}
```

A chat host with it:

```csharp
private readonly MqttTopicRouter _router = new();

public MqttSubscribeResult OnSubscribe(MqttWireConnection connection, string topicFilter, MqttSubscribeOptions options) =>
    MayJoin(connection, topicFilter) && _router.Subscribe(connection, topicFilter, options)
        ? MqttSubscribeResult.Granted(options.QoS)
        : MqttSubscribeResult.NotAuthorized;

public MqttPublishResult OnPublish(MqttWireConnection connection, in MqttPublish publish)
{
    if (!_router.IsSubscribed(connection, publish.Topic)) return MqttPublishResult.Refuse(MqttReasonCode.NotAuthorized);
    if (_router.Retain(publish) == MqttRetainResult.Full) return MqttPublishResult.Refuse(MqttReasonCode.QuotaExceeded);
    _router.PublishFrom(connection, publish);
    return MqttPublishResult.Accepted;
}
```

`OnUnsubscribe` and `OnClosed` are as they were.

**What each member means**

| Member | Contract |
|---|---|
| `MaxRetainedMessages` | The most topics that have a retained message at once. 0 keeps none: every message with a payload is then `Full`. The constructor throws `ArgumentOutOfRangeException` for a negative value. |
| `MaxRetainedBytes` | The most bytes the retained messages hold together, counted as `TrySend` counts a message: the bytes of the topic and of the payload, for each message. The constructor throws for a negative value. The options are read once, by the constructor. |
| `Retain(in MqttPublish)` | For `OnPublish`, before the publish is sent on. A publish without the retain flag is `NotRetained` and changes nothing, so a host may call it for every publish. With the flag: the payload is copied and kept as the one retained message of the topic, with the lifetime the publish asks for, in place of what was there (`Stored`); an empty payload, or a lifetime of zero, removes the topic's message (`Cleared`). `Unchanged` when the store is as it was: the payload and the QoS are those of the message that is kept and neither has a lifetime, or there was nothing to remove. `Full` when the message would take the number or the bytes past a limit: nothing changes, and the message that was kept for the topic stays. A topic the router adds no subscription for (one over 65,526 bytes, or one that begins with `$share/`) is `NotRetained` too, with the flag or without: no subscriber could ever be sent its message, so none is kept and none of the limits is spent on it. It never throws for a publish, which comes from a client. |
| `Retain(in MqttPublish, out stored)` | The same, and it hands out the message as the router keeps it: the topic, the payload, the QoS and the lifetime the publish asked for. For `Stored` and `Unchanged` it is the message the topic has after the call; for `Cleared` it is the topic of the message that was removed, with an empty payload; otherwise the default value, whose topic is empty. Every part of it stays valid after `OnPublish` returns: the topic and the payload are the router's own, so a host that writes retained messages to a storage of its own copies neither again. The payload is shared with every subscriber it is sent to: it is read-only, and the host does not change it by other means. |
| `Retain(MqttTopic, …)` | The same for a message of the host's own: one it loads from its own storage at start, or one it sets itself. **The payload is copied**, unlike by `TrySend`: the caller may change or reuse its buffer as soon as the call returns. There is no flag to look at: a payload is kept, an empty one removes. `expiresIn` is what is left of the message's lifetime; `null` is a message that does not expire, and zero or less is one that has expired, which removes. The results are those of the first overload, `NotRetained` for a topic that begins with `$share/`. Throws `ArgumentException` for the default topic and for a QoS that is not 0, 1 or 2, as `TrySend` does. |
| `Subscribe(…, options)` | Adds or replaces the subscription, as `Subscribe(…, qos)` does, at `options.QoS`, and keeps Retain As Published and No Local with it. It sends the topic's retained message, if there is one that has not expired, when Retain Handling says so: `SendOnSubscribe` always, also for a subscription that was there (MQTT 3.8.4-4); `SendIfNew` only when the connection was not subscribed to the topic; `DoNotSend` never. The message goes out with the retain flag 1, at the lower of the QoS it was kept with and `options.QoS`. The result is as before: `true` when the connection is subscribed now, whatever became of the retained message; `false` when nothing changed. |
| `Subscribe(…, qos)` | The same with no option: Retain Handling `SendOnSubscribe`, Retain As Published and No Local off. So a host that kept this call gets retained messages as soon as it calls `Retain`. |
| `PublishFrom(publisher, in MqttPublish)` | For `OnPublish`. Sends the message to every subscriber of its topic, as `Publish` does, but not to `publisher` when its own subscription to the topic asked for No Local (MQTT 3.8.3-3). A publisher that is not subscribed, or that did not ask, changes nothing: it gets its message when it is subscribed. Throws `ArgumentNullException` for a null publisher. |
| `Publish(in MqttPublish, except)` | As before: `except` is left out whatever it asked for, and No Local is not looked at. For a host that has a rule of its own on who gets a message back. |
| Both of them | A subscriber that asked for Retain As Published gets the message with the retain flag the publish has; every other subscriber gets it with 0 (MQTT 3.3.1-12, 3.3.1-13). Neither stores anything. |
| `Publish(MqttTopic, …)` | As before; the retain flag is 0 for every subscriber. |
| `Unsubscribe`, `Remove` | As before. They never touch a retained message: it stays when the topic's last subscriber leaves. |

**The rules for a host**, added to those of the router's design:

- **Call `Retain` before the publish is sent on.** A message is in the store before it is sent
  to the subscribers, so a connection that subscribes at that moment gets it one way or the
  other.
- **After `Full`, do not send the publish on.** The store still holds the message it had, and
  it is what the next subscriber is sent. A publish that went to the subscribers and was not
  kept would leave them with one message and the next subscriber with another, and its
  publisher with an acknowledgement for a message that was not kept (MQTT 3.3.1-5). So the host
  refuses it and returns, as the example does: the server answers a QoS 1 publish with PUBACK
  0x97 and a QoS 2 publish with PUBREC 0x97 (quota exceeded), and nobody is sent it. A QoS 0
  publish has no answer: it is dropped, and its publisher is not told, as MQTT has it for
  QoS 0. The same holds for a message that is `Full` because the topic is new and the store has
  no room: nobody is sent it.
- **What a client can rely on about the order.**
  - *A new subscription:* the retained message is handed to the connection before any publish
    that the subscription brings. `Subscribe` sends it first and makes the subscription
    afterwards, and no publish is sent to a subscription that is not there yet.
  - *A message that is stored while the subscribe runs:* it is sent as well, with the retain
    flag 1, and it can come after publishes that were sent meanwhile. A client tells it by the
    flag: a message with the flag 1 is the store's, not a new publish.
  - *A subscription that was there* (`SendOnSubscribe`): the retained message comes among the
    publishes the subscription already brings, and so can follow a newer one. MQTT itself asks
    for that re-send (3.8.4-4).
  - *A message that is removed while the subscribe runs* can still be sent.
- **A message can come twice to a connection that is just subscribing:** once as the retained
  message, with the flag 1, and once as the publish, when the two meet. A connection that stays
  subscribed gets every publish once, as before.
- **The retained message can reach the client before the SUBACK.** `Subscribe` is called inside
  `OnSubscribe`, and the SUBACK is written after the host has answered for every filter of the
  packet. MQTT allows it: "The Server is permitted to start sending PUBLISH packets matching
  the Subscription before the Server sends the SUBACK packet" (3.8.4).
- **A retained message counts against the subscriber's limits like any other** (design 6.6): a
  message that is too large for the client, or one more than the connection may hold, ends that
  connection, as a publish to it would. With exact topics a subscription brings at most one.
- **A connection that is not open yet takes no message.** A host that subscribes a connection
  from inside `OnAdmit` gets the subscription and no retained message: `TrySend` answers "not
  open" there, and nothing sends the message later. A client that needs the retained message of
  such a topic subscribes to it itself, which sends it (`SendOnSubscribe`), or the host calls
  `Subscribe` for it again from a later handler call.
- **Whether a subscription is new is what `Subscribe` finds when it begins.** The handler calls
  of one connection come one at a time (design 6.2), so the answer is the right one there. A
  host that subscribes one connection to one topic from two threads at once can have
  `SendIfNew` answered either way.
- **Who may set a retained message is the host's**, as who may publish is: it calls `Retain`
  only for a publish it lets do so.
- **A message that expires is kept until its time has passed**, counted from the moment
  `Retain` is called. After that no subscriber is sent it. It is taken out of the store, and
  out of the count and the bytes, when it is next looked at: by a subscribe or a retained
  publish for its topic, or by a `Retain` that would otherwise be `Full`.
- **Keeping the messages across a restart is the host's**, in a file, a database or whatever it
  has. In `OnPublish` it calls `Retain(publish, out stored)`. For `Stored` it hands `stored` to
  its own writer, which writes the topic (`stored.Topic.Utf8`), the payload, the QoS and, for a
  message with a lifetime, the time it ends. For `Cleared` it hands over `stored.Topic`, to be
  deleted. `Unchanged`, `NotRetained` and `Full` are nothing to write. The writer does its work
  off the read path: `OnPublish` must return quickly (design 6.2), and the router neither waits
  for that write nor knows of it. At start, before it takes connections, the host reads its
  records and calls `Retain(MqttTopic, …)` for each, with what is left of the lifetime.
- **Two clients that retain on one topic at the same moment can reach the host's writer in the
  other order than the router's store.** The storage then holds the one message and the memory
  the other until the topic is published to again. A host that cannot have that orders its
  writes itself, by a lock of its own around `Retain` and the hand-over to its writer; it is
  not held across `PublishFrom` or `Publish`, which call `TrySend` (design 6.10).

**Threads and locks**

- `Retain` takes no lock when the publish has no retain flag, and none when the store is as it
  was. Otherwise it takes one lock, the store's own, for a lookup, the count and the bytes, and
  one write of the table. The lock is not the router's lock for subscriptions: a retained
  publish and a subscribe do not wait for each other.
- `Subscribe` reads the store with no lock, and calls `TrySend` with none held. It takes the
  store's lock only to take out a message it found expired.
- `PublishFrom` and `Publish` are as `Publish` was: no lock. They do not read the store.
- The lock-order rule of design 6.2 is as before: the router takes no lock of the server and
  calls no host code.

**Inside**

- **A third table,** `ConcurrentDictionary<byte[], RetainedMessage>`, with the comparer of the
  routes' table (`Utf8TopicComparer`) and looked up by a span, so the topic of a publish finds
  its entry as it is. The key is the array of the entry's `MqttTopic`.
- **A `RetainedMessage`** is an immutable object: the topic, encoded once; the payload; the QoS;
  the lifetime that was asked for and the moment it ends. Replacing a topic's message puts a
  new object in the table and keeps the topic's array, so a reader holds a whole message, the
  old one or the new one. `MqttRetainedMessage` is a view of one.
- **The clock** is a `TimeProvider`: the system's for a host, and one the tests set, through an
  internal constructor. The moment a lifetime ends is kept as a timestamp of it, which does not
  move when the wall clock is set.
- **The copy is made outside the lock,** and the limits are checked inside it. A message that is
  then `Full` leaves a copy for the collector; a first look at the count and the bytes without
  the lock keeps that for the publish that meets the limit just as another fills it.
- **Before it answers `Full`, the store takes out every message that has expired,** once, under
  its lock, and looks again. That pass is over the whole table and happens only then.
- **A member's slot keeps the QoS, No Local and Retain As Published in one byte,** the three
  fields as they lie in the options byte of a SUBSCRIBE. Subscribing again still replaces one
  byte in place, so a reader never pairs the QoS of one subscribe with the option of another,
  and the slot stays 16 bytes.
- **`Add` says whether the subscription is new,** which it knows already: it looks for the
  connection's entry before it adds one.
- **How `Subscribe` sends.** It finds out, with no lock, whether the connection is subscribed to
  the topic already, as `IsSubscribed` does.
  - *Not subscribed, and Retain Handling is not `DoNotSend`:* it reads the store and sends what
    it finds, then adds the subscription, then reads the store again. When the store then holds
    another message than the one that was sent, or holds one where it held none, that message
    is sent too.
  - *Subscribed already, and Retain Handling is `SendOnSubscribe`:* it replaces the
    subscription's byte, then reads the store and sends.
  - *After every send behind the adding,* it reads the store once more and sends again when the
    message is another one. It stops when the message it reads is the one it sent, and after 8
    sends in any case, so that a topic that changes without pause cannot fill a subscriber's
    queue.
  - *When the adding fails,* because the connection is closing, the result is `false`; a
    retained message that was sent before it went to a connection that is ending.
- **Why that order holds.** A publisher stores and then sends; a new subscriber sends, then adds
  itself, then reads again. A publish reaches only a subscription that is there, so none
  reaches the connection before the first retained message was handed to it. A message stored
  before the second read is found by it; one stored after it is sent by its publisher to the
  subscription, which is there by then. So no stored message is missed. What is left is the
  order of a second retained message among the publishes of that moment, which the rules above
  name.
- **Two publishers of one topic** are stored in one order and sent in an order of their own, as
  two publishes are today. MQTT orders the messages of one publisher, not of two.
- **One copy or two.** `Retain` copies the payload, and the publish copies it again for the
  subscribers. The publish could take the stored copy when it has the retain flag and the
  stored bytes are its bytes. Whether that pays was left to the measurement (section 10), and
  [the report](../bench/2026-12-retained-messages.md) decided it: **the router does not share
  the copy by itself in this version.** Sending the stored copy on saves the second copy, which
  is half of what a retained publish of 4 KiB allocates and, with one subscriber, 30% of its
  time; at 16 bytes the time is level. But the router would first have to find out that the
  publish it sends on is the message it stored, by a lookup and a comparison of the bytes, and
  that costs a small payload about what the copy saves. A host whose retained payloads are large
  can send the stored copy on itself: `Retain(publish, out stored)`, then
  `Publish(stored.Topic, stored.Payload, publish.QoS)`. That publish carries the retain flag 0
  for every subscriber and does not look at No Local, as a message of the host's own does not.

**Cost**

- **For a host that keeps no retained message:** one field in the waiting message of the
  server's send path, in padding that was there, and one test of the retain flag in `Retain` if
  the host calls it. `MqttWireConnection` has no new field.
- **For a publish, received or handed to a handler:** `MqttPublish` carries the view of the
  packet's properties that the codec has made already, and reads nothing from it until it is
  asked.
- **For a subscription:** nothing more. The options lie in a byte the slot had.
- **For a retained message:** its topic and its payload, the object that holds them, and its
  entry in the table. The tests bound what is added to the topic and the payload (section 9).
- **For a publish without the retain flag:** as before; `PublishFrom` compares each member with
  the publisher, as `Publish` compares it with `except`.
- **For a retained publish that changes the message:** the copy of the payload, the object, a
  lookup and the lock. For one that repeats it: a lookup and a comparison of the bytes.
- **For a subscribe:** a look at the connection's own subscriptions, one or two lookups in the
  store, and one send when there is a message to send.

## 6. Decided by the owner

1. **The messages are kept in `MqttTopicRouter`** (2026-12-01, the first of the four in
   section 4, asked again once the router was known to be merged).
2. **`OnSubscribe` changes:** the options replace the QoS parameter (2026-12-01).
3. **The server side only;** the client's retain flag and subscribe options are a follow-up
   issue (2026-12-01).
4. **MQTTnet's implementation is looked at first** (2026-12-01); section 4 has what it does.
5. **The store stays in memory, and a host that writes the messages to a storage of its own
   gets two things for it:** the result `Unchanged`, and the message as the router keeps it
   (2026-12-01, asked whether the storage can be a file or a database). Since amended: the router
   writes to a store the host implements, as [the store's design](2026-12-15-retained-message-store-design.md) has it (#79).
6. **The six findings of the review are answered as section 11 has it** (2026-12-01, "as
   recommended"), among them the two that were choices: a retained message's lifetime is kept
   and honoured, and the router honours No Local.

## 7. Proposed by Claude (owner to check)

1. **`MqttSubscribeOptions` and `MqttRetainHandling` live in the package `MqttWire`,** beside
   `MqttQoS` and `MqttPublish`, so that the client's follow-up can take the same types without
   moving them.
2. **The names:** `MqttSubscribeOptions`, `MqttRetainHandling` and its three values,
   `MqttRetainResult` and its five, `MqttRetainedMessage`, `MqttTopicRouterOptions`, `Retain`,
   `PublishFrom`, `MessageExpiryInterval`, `expiresIn`.
3. **`WithQoS`,** so that a host that grants less than was asked passes the options on in one
   expression.
4. **`Retain` is a call of its own,** made before the publish is sent on (section 4).
5. **`Retain` does nothing for a publish without the flag,** so that the host's line needs no
   `if`.
6. **A full store changes nothing and removes nothing.** No message is dropped to make room: the
   one that would go was stored by another client, which was told it is kept.
7. **The defaults:** 10,000 messages and 16 MiB. A message is at most `MaxPublishPayloadBytes`,
   64 KiB by default, so the bytes are the limit that holds first for large messages and the
   number for small ones.
8. **`Subscribe(…, qos)` sends the retained message,** as a SUBSCRIBE with no option does.
9. **An unchanged message is not stored again,** as in MQTTnet. **The message is handed out by
   an overload with an `out` parameter,** not by a lookup: a lookup could answer with the
   message another client stored a moment later.
10. **The second read after the adding, and the bound of 8** on the sends behind it.
11. **`PublishFrom` is a member of its own,** not a third parameter of `Publish`: `except` and
    the publisher are two rules, and a host wants the one or the other.
12. **No public member reads the store** (a count, a lookup): nothing needs one yet. The tests
    read it through internal members.
13. **`ExactTopicHandler` calls `Retain` and `PublishFrom` and passes the options,** so that the
    interop tests and the MQTT.js tests exercise retained messages and No Local.
    `samples/GroupChat` changes its `OnSubscribe`, and its publish to `PublishFrom`.
14. **A topic the router adds no subscription for is `NotRetained`,** not a sixth result: for
    the host it is the same as a publish without the flag, a message of which nothing is kept
    and for which nothing is refused.
15. **An empty retained publish for a topic that has no message is `Unchanged`,** not `Cleared`,
    so that `Cleared` always names a message that was removed, and a host that writes to a
    storage has a record to delete for it.
16. **A message with a lifetime is never `Unchanged`:** publishing it again starts its lifetime
    again, which is a change. **A lifetime of zero removes,** as an empty payload does.
17. **An expired message is taken out when it is next looked at,** and by one pass before a
    `Full`; no timer runs for it. Until then it counts against the limits.
18. **`MqttPublish.MessageExpiryInterval` is a `TimeSpan?`** and is read when asked for, on the
    server and on the client alike. It is the first property of a PUBLISH to reach a handler;
    the others stay with #38.
19. **`MqttTopic.Utf8` becomes public and `ToString` is added,** since a host that keeps a
    retained message's topic must be able to read it.
20. **`Retain(MqttTopic, …)` takes the payload as a span and copies it.** A reference would be
    held for as long as the message is kept and by every delivery that still waits, with no
    moment at which the caller may use its buffer again; and a small part of a large buffer
    would keep all of it, past what the bytes limit counts.
21. **`SendIfNew` is decided by a look without the lock** at the start of `Subscribe`.
22. **The order is proved by tests that act from inside a write,** and the stress test has one
    publisher to a topic (section 9).

## 8. What changes in the design

In the same pull request:

- [The design](2026-11-19-mqttwire-design.md):
  - Section 3: "retained messages as a built-in feature" now says that the server stores none,
    and that the router does for a host that wants it.
  - Section 6.2: `OnSubscribe` with the options; the row of `MqttSubscribeOptions`; `TrySend`
    with `retain`; `MqttPublish.MessageExpiryInterval`; `MqttTopic.Utf8`; the router's new
    members in the sentence on the whole public surface.
  - Section 6.3: `MqttPublish.MessageExpiryInterval` in the client's row of `MqttPublish`.
  - Section 6.6, "What each packet does", SUBSCRIBE: the options are passed to the host and
    have no effect inside the server. "Sending": a delivery carries the retain flag the host
    gave.
  - Section 6.7: the Message Expiry Interval of a PUBLISH is passed to the host and to the
    client's handler, and is not sent on.
  - Section 6.10: the example passes the options and calls `Retain` and `PublishFrom`.
  - Section 6.11: message retention is no longer "kept open"; it points here. Stored history
    for clients that come back stays the application's.
  - Section 6.13: the tests of section 9.
- [The router's design](2026-12-01-topic-router-design.md): a line under its status that
  sections 2 and 5 are amended here. Its text stays as it was approved.

`README.md`: the server's example and rules, and the router's section, which says today that
the router stores no retained message. `CHANGELOG.md`: entries for `MqttWire` and
`MqttWire.Server` under a new heading, `0.1.0-preview.6`, since the tag of `0.1.0-preview.5` is
pushed; the change of `OnSubscribe` is marked as breaking. `docs/mqtt-support.md`: at a glance;
the SUBSCRIBE row, which says today that the options have no effect; the row of the Message
Expiry Interval, which says "ignored"; the delivery's retain flag in section 5; and section 8.
`docs/roadmap.md`: #37 moves out of "later"; the client's follow-up goes in once the owner has
opened its issue. `samples/GroupChat/README.md`, where it shows the handler. The remarks of
`MqttTopicRouter` and of its members, which shipped saying that it keeps no retained message
and that no connection gets one publish twice.

## 9. Tests

Unit tests over the in-memory link.

The primitives:

- `PacketTests`: each option of a SUBSCRIBE reaches the host, alone and together, for each
  filter of a packet with several; the test that pinned "the options are ignored" becomes its
  opposite. Retain Handling 3 is still a protocol error before the host is called. The SUBACK is
  lowered as before. A PUBLISH with a Message Expiry Interval reaches the host with it, and one
  without reaches it with `null`.
- The client's receive tests: the same two for the client's message handler.
- `SendTests`: `TrySend` with `retain` writes a PUBLISH whose first byte has bit 0 set, at each
  QoS, when it is written at once and when it waited in the queue; without it, and with
  `false`, the bytes are what they were.
- `MqttSubscribeOptions`: every combination reads back; `WithQoS` keeps the options; the
  constructor throws for a QoS and a Retain Handling of 3.
- `MqttTopic`: `Utf8` and `ToString` give the topic back, non-ASCII included; the default value
  is empty.

The router (`TopicRouterRetainedTests`):

- a retained publish is kept, and a later subscriber gets it with the flag 1;
- a publish without the flag is `NotRetained` and neither stores nor removes;
- a second message replaces the first; an empty payload removes it (`Cleared`), and is
  `Unchanged` when there was none;
- the same payload at the same QoS is `Unchanged` and keeps the object that was there; the same
  payload at another QoS is `Stored`;
- the lower of the two QoS, for each pair;
- Retain Handling: `SendOnSubscribe` sends to a new subscription and to one that was there;
  `SendIfNew` sends to a new one, not to one that was there, and again after an unsubscribe;
  `DoNotSend` sends nothing;
- Retain As Published: a subscriber with it gets a retained publish with the flag 1 and a plain
  one with 0; a subscriber without it gets 0 for both; subscribing again changes the option;
  the same through `Publish` and through `PublishFrom`;
- No Local: `PublishFrom` leaves out a publisher that asked for it and sends to one that did
  not; other subscribers that asked for it still get the message; subscribing again changes
  it; a publisher that is not subscribed changes nothing; `Publish` with `except` does not look
  at it; a subscriber with No Local is still sent the retained message;
- the number limit and the bytes limit: `Full`, the table as it was, the topic's own message
  still there; replacing a message within the limits is not `Full` at the limit; removing one
  makes room;
- a replacement that does not fit, through a handler that refuses on `Full`: the publisher of a
  QoS 1 publish is written PUBACK 0x97 and that of a QoS 2 publish PUBREC 0x97; a subscriber
  that was there is written nothing; a subscriber that comes afterwards is written the message
  that was kept. The same at QoS 0: nothing is written to anyone, and the later subscriber is
  written the message that was kept;
- `MaxRetainedMessages` 0 keeps nothing; negative options throw;
- the message stays after `Unsubscribe` and after `Remove`, and for a topic nobody ever
  subscribed to;
- a topic of 65,526 bytes is kept and one of 65,527 is `NotRetained`, through a publish; a
  topic that begins with `$share/` is `NotRetained` through a publish and through the host's
  overload; none of them spends a limit;
- lifetime, with the tests' clock: a message is sent before its time and not after it; an
  expired message is taken out by the subscribe that finds it, and the count and the bytes fall;
  a store that is full of expired messages takes a new one; a message with a lifetime that is
  published again is `Stored`, and its time starts again; a lifetime of zero removes; a later
  message without a lifetime does not expire;
- `stored`: for `Stored` its topic and its payload are the router's own and still hold the
  message after the receive buffer was overwritten, with the QoS and the lifetime of the
  publish; for `Unchanged` it is the kept message; for `Cleared` the topic of the message that
  was removed, with an empty payload; the default value otherwise; a subscriber is sent the same
  memory;
- a round trip: a QoS 1 retained publish is kept by one router and handed out; the receive
  buffer is overwritten; a second router is given `stored.Topic`, `stored.Payload.Span` and
  `stored.QoS`, and its subscriber is written the same message at QoS 1;
- a message of the host's own is copied: two messages are loaded from one buffer that is
  refilled between them, and each subscriber is written its own; the buffer is changed after
  the call, also while a delivery of the message still waits, and what is written is the
  message as it was given; `expiresIn` is honoured, and zero or less removes; the caller's bugs
  throw and change nothing;
- a filter the router does not add (a wildcard, a shared subscription) sends nothing;
- a subscriber that has ended gets nothing and `Subscribe` answers `false`;
- a topic of non-ASCII characters finds its message by its bytes;
- through a handler: PUBLISH with the flag, then SUBSCRIBE from a second connection.

The order, in tests that do not depend on timing (`TopicRouterRetainedTests`). They use the
link's hook for a write, which the router's tests already use to act between two sends:

- *The retained message is sent before the subscription is there.* From inside the write of the
  retained message, a publish to the topic is taken by nobody, and the new subscriber is written
  the retained message and nothing else. After `Subscribe` has returned, a publish reaches it.
  With the subscription added first, that publish from inside the write is taken, and the test
  fails.
- *A message stored in between is sent too.* From inside the write of the retained message, a
  second message is retained. The subscriber is written the first with the flag 1 and then the
  second with the flag 1. Without the second read the second is missing, and the test fails.
- *The bound.* A message is retained from inside every write of a retained message; the
  subscriber is written 8 of them and no more.
- *A subscription that was there* is written the retained message again with `SendOnSubscribe`,
  behind a publish it got before.

A stress test (`TopicRouterStressTests`): one thread for each of two topics retains and
publishes rising numbers, one publisher to a topic, since two publishers of one topic have no
order between them; other threads subscribe and unsubscribe connections to those topics. When
a `Subscribe` has returned and the publishers have stopped, the last message each subscribed
connection holds for a topic is the one the store holds. The numbers a connection got as
publishes rise strictly, as in the router's stress test, and no publish comes before the first
retained message of the subscription that brought it. A subscribe that reached the bound of 8
is counted and not judged.

Allocation tests (`ServerAllocationTests`, parallelization disabled): a retained publish that
repeats what is kept allocates nothing; one that changes it allocates the copy of the payload
and the message's object, and no more; `Retain` for a publish without the flag allocates
nothing; a subscribe that sends a retained message allocates no more than one that does not;
`TrySend` with `retain` allocates nothing, as without; `PublishFrom` allocates what `Publish`
does; a publish with a Message Expiry Interval, received by the server and by the client,
allocates nothing more, whether the interval is read or not.

Memory tests (`TopicRouterCostTests`, in the collection of `IdleCostTests`): the cost of an idle
connection is what it was (768 bytes holds); 2,000 retained messages cost their topics and
payloads and at most a fixed number of bytes each, which the test names once it is measured.

Interop: against MQTTnet (`ServerInteropTests`) and MQTT.js (`tests/interop-js`), through
`ExactTopicHandler`: a retained publish, then a subscriber that gets it with the retain flag;
Retain Handling 2 gets none; an empty retained publish, then a subscriber that gets none; a
subscriber with No Local that publishes and does not get its message back, beside one that
does. They also show that both clients take a retained message that arrives before the SUBACK.

## 10. Measurement

BenchmarkDotNet with `[MemoryDiagnoser]`, before and after, on both runtimes, in one session:

- a publish without the retain flag through the router, to 1, 10 and 100 subscribers, through
  `Publish` and through `PublishFrom`, with and without a call of `Retain` in front: it must not
  move beyond what two runs differ by;
- the server's delivery encoding and `TrySend`, with the new field;
- a publish received by the server and one received by the client, with `MqttPublish` carrying
  the properties: they must not move either;
- a retained publish that changes the message, and one that repeats it, at 16 bytes and at
  4 KiB;
- a subscribe to a topic with and without a retained message, new and repeated;
- four threads retaining at once, on one topic and on four;
- a retained publish to 1 and to 10 subscribers with one copy and with two, which decides the
  last point of "Inside".

The report, `docs/bench/2026-12-retained-messages.md`, names the commits, the machine, the
method and the run counts, and keeps every number it relies on.

## 11. Changed in the review

[The review](2026-12-01-retained-messages-design-review.md) had six findings and two notes. All
six hold against the design as it was written, and each is answered here.

1. **A subscriber could be left with an older message last.** The design added the subscription
   and then sent the retained message, and promised that the newest message arrives last. A
   publish without the retain flag that reached the new subscriber between the store's lookup
   and the send broke that, and the second read could not see it. `Subscribe` now sends before
   it adds the subscription (section 4, "When a new subscription is sent the retained
   message"), and the promise is replaced by the four statements under "What a client can rely
   on about the order". What cannot be had without a lock across `TrySend` is named there.
2. **A message that expires was sent for ever.** The Message Expiry Interval of a PUBLISH was
   ignored, which did no harm while nothing was kept. `MqttPublish` now shows it, and the store
   keeps and honours it (5.1, 5.2). The remaining lifetime is still not sent on, as no property
   is (section 2).
3. **A full store let a publisher be told "kept" for a message that was not.** The design said
   that a host may accept a publish after `Full` and send it on. It may not: the rule is now
   "after `Full`, do not send the publish on", with the answer at each QoS, and a test of the
   publisher's acknowledgement and of the next subscriber.
4. **The example granted No Local and sent the publisher its own message.** The router now keeps
   the option and `PublishFrom` honours it; the example, the test host and the sample use it.
5. **The payload of the host's own message had no moment at which its buffer was free again.**
   That overload now copies, and takes a span to say so.
6. **The hand-over to a host's storage had the payload and neither an owned topic nor the
   QoS.** `Retain` now hands out the whole message, `MqttRetainedMessage`, and `MqttTopic` can
   be read. A round trip at QoS 1 with an overwritten receive buffer is in section 9.

The two notes: the boundary of 65,526 and 65,527 bytes is in section 9, and the host's overload
names `NotRetained` for a topic that begins with `$share/`, which `MqttTopic.Create` accepts.

Changed with them: an empty retained publish for a topic with no message is `Unchanged`, so
that `Cleared` always names a removed message (7.15).

## 12. Settled while it was built

The design was built as written. What the building and
[the measurement](../bench/2026-12-retained-messages.md) settled, and where the result is not
what a sentence above says:

1. **A publish without the retain flag costs a little more time.** The goal in section 2 was
   that it "costs what it costs today". It takes no lock and allocates what it did, as the goal
   says. In time it measured about 1 ns more for each recipient with 10 and 100 subscribers, 1
   to 7% of the publish, in 14 of 16 pairs of runs, and no change with one subscriber. It is
   what each send now carries: the retain flag, through `TrySend` to the encoder, and the
   subscription's options, which are looked at for each recipient.
2. **A subscribe costs 2 to 2.5 ns more** where no retained message is kept: 18 ns against 15
   to 16.
3. **One copy or two** was decided by the figures: the router does not share the copy by
   itself ("Inside", section 5.2).
4. **The bound on a retained message's memory is 256 bytes** beyond its topic and its payload;
   it measured 186 to 219.
5. **Changes of the store take turns at its one lock:** four threads that change retained
   messages at once get through no more than one thread does alone. A message that repeats what
   is kept takes no lock.
6. **The stress test is not the proof of the order.** With the retained message sent after the
   subscription is made, the tests of section 9 that act from inside a write fail every time,
   and the stress test failed in one run of five. The stress test also differs from its
   description in section 9: its subscribing ends well before its publishing does, so that no
   subscribe is on its way when the last messages are sent and every assertion is exact;
   it therefore counts no subscribe that reached the bound of 8.
7. **Two measurements of section 10 were not made:** the server's own receive path has no
   benchmark, so what handing the properties to `MqttPublish` costs the server in time is not
   measured (its allocation test shows that it allocates nothing); and the codec's delivery
   benchmark was not run again, since the codec did not change and the encoding of a delivery
   is inside every router publish that was measured.
8. **`MqttRetainHandling` is also the name of an enum of MQTTnet.** A file that uses both, as
   two test files do, names MQTTnet's with its namespace.

## 13. Changed in the pull request's review

The owner reviewed the pull request on 2026-12-02 with four findings, and Copilot's reviewer
with one on wording. All five hold against the code, and each is answered here. Where this
section and an earlier one differ, this one holds.

1. **A retained message is sent with what is left of its lifetime, and is not written after
   it.** Before, a retained message passed the store's check when a connection subscribed, but
   could then wait behind another write, or at QoS 1 and 2 for the client's window, past the
   end of its lifetime and still be written; and a message written at once lost its lifetime on
   the wire. Now:
   - `MqttWireConnection` gains
     `TrySend(MqttTopic topic, ReadOnlyMemory<byte> payload, MqttQoS qos, bool retain, TimeSpan? expiresIn)`.
     A message with a lifetime is written with what is left of it as the packet's Message
     Expiry Interval, counted in whole seconds when the packet is encoded (MQTT 5, 3.3.2.3.3).
     One that still waits when its lifetime ends is dropped instead of written (MQTT-3.3.2-5):
     it takes no packet identifier, and its bytes count no more. A lifetime of zero or less is
     not taken, and answers the new `MqttSendResult.Expired`. `null` sends as the overload
     without a lifetime.
   - The end of the lifetime travels with the waiting message, as a whole second of the
     server's clock counted from the server's start (`MqttWireServer.StartedAt`), in four bytes
     the value had spare: a waiting message stays 32 bytes. It is rounded down, so a message is
     never written after its time, and one that waits can be dropped up to a second before it.
     A message written in its last second is written with an interval of 1, since 0 would say
     that it has expired.
   - The codec writes the Message Expiry Interval as a PUBLISH's one property, identifier 0x02
     and five bytes, when `PublishFields.MessageExpiryInterval` is set; otherwise the property
     length is 0, as before. Only the server sets it. The five bytes count when a message is
     judged against the client's Maximum Packet Size.
   - The router sends a retained message that has a lifetime through that overload.
   - This replaces section 2's non-goal "Sending the remaining lifetime on": a retained message
     is sent with what is left of its lifetime. A publish that the router or a host forwards
     live is still sent without its lifetime, as no other property is sent on (#38).
2. **A store that is full refuses without looking through what it keeps, unless something can
   have expired.** Before, every refusal made a pass over the whole table under the store's
   lock: with 10,000 messages that do not expire, every refused publish looked at all 10,000
   while every other retained publish waited. Now the store keeps the number of messages that
   have a lifetime and the earliest moment one of them can end, and makes the pass only when a
   message that would otherwise be refused finds that moment passed. After the pass the moment
   is exact again. Section 5.2's "Before it answers `Full`, the store takes out every message
   that has expired" holds with that condition. `RetainedContentionBenchmarks` has the case of a
   full store, refusing on one thread and on four.
3. **No Local goes by the client id.** The router compared the connections, and MQTT names the
   client id (MQTT-3.8.3-3). The two differ while a client id is taken over: the connection
   that is replaced can still be handing a publish on when its replacement, with the same
   client id, has subscribed with No Local, and the publish came back to the same client.
   `PublishFrom` now leaves out a subscriber with No Local that is the publisher or has its
   client id, compared by its characters. Only a subscriber that asked for No Local is asked.
4. **The bytes a retained message counts with are added in 64 bits.** The host's overload takes
   a span whose length can be close to what an `int` holds; adding the topic's length to it as
   an `int` could wrap to a negative number, which would pass for room and take the store's
   count of bytes down. The charge is now a `long` throughout. A lifetime longer than a Message
   Expiry Interval can say, 4,294,967,295 seconds, is kept as that, so that its end cannot
   overflow either.
5. **The documentation of `MaxRetainedMessages`** says plainly that a message for one more topic
   is refused, and that one that replaces a topic's message is still taken.

Tests that fail without each change: a retained message that waits for the window past its
lifetime is not written; one that waits is written with what is left; a delivery that expires
behind a held write is dropped and counted no more; the router counts the property's seconds
down; a store full of messages that do not expire makes no pass however often it refuses, and
one with lifetimes makes one only when one has passed; the takeover of a client id with No
Local; the 64-bit charge; and the codec's bytes of the property, with MQTTnet and MQTT.js
reading it from a retained message.
