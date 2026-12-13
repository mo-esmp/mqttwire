# Subscription identifiers: taken by the server, attached by `TrySend` and `MqttTopicRouter`, sent and read by the client

Additions to the public API of `MqttWire` and `MqttWire.Server`, for issue #45. It amends
section 3 ("What it is not"), section 6.2 ("Public API: the server"), section 6.3 ("Public API:
the client"), section 6.4 ("The codec"), section 6.6 ("The server connection": "Sending"),
section 6.7 ("What is done with each MQTT property"), section 6.8 ("Who owns a buffer"),
section 6.9 ("The client connection"), section 6.13 ("Tests") and section 6.14 ("Measurement and
the memory target") of [the design](2026-11-19-mqttwire-design.md), which stays the authority
for everything else; section 2 of [the router's design](2026-12-01-topic-router-design.md);
sections 2 and 5.2 of [the publish properties' design](2026-12-03-publish-properties-design.md);
and section 5.3 of [the sessions' design](2026-12-09-sessions-design.md).

This is for both sides. It changes `src/MqttWire/Codec`, which the client and the server share
(section 5.9 says what changes on each side). Nothing in `src/MqttWire/Link` changes.

Status: written on 2026-12-12, before the change, after a review of its plan
(`docs/plans/2026-12-12-issue-45-plan-review.md`, whose findings are taken in). The choices of
section 6 were made by the owner on 2026-12-12; those of section 7 by Claude, for the owner to
check in the review of the pull request.

## 1. Intent

A client tags a SUBSCRIBE with a number, the Subscription Identifier, and the server puts that
number on every PUBLISH the subscription delivers (MQTT 5, 3.8.2.1.2 and 3.3.2.3.8). The client
then hands a message to the right handler by the number, without matching the topic against its
filters again.

MqttWire refuses them (design 3 and 6.7; `docs/mqtt-support.md`, section 5):

- the server announces Subscription Identifiers Available 0;
- it ends a connection whose SUBSCRIBE carries one, with DISCONNECT `0xA1`;
- it treats one in a client's PUBLISH as a protocol error, `0x82`, which stays;
- the client never sends one, and does not read the ones a server sends.

A host cannot add them itself: the server refuses the property before the host sees it, and
`TrySend` cannot write it. The owner takes the feature on with this design.

## 2. Goals, non-goals, anti-goals

Goals:

- A host turns identifiers on with one server option. A host that routes with
  `MqttTopicRouter` then writes no other code: the router keeps each subscription's identifier
  and attaches it to what that subscription delivers.
- A host with its own routing gets the identifier in `OnSubscribe`, with the options of the
  subscription, and attaches it to a delivery through `TrySend`.
- The client subscribes with an identifier, and its message handler reads every identifier a
  message carries, as a view valid during the call.
- The reconnecting client subscribes again with the identifier it was granted with.
- Nothing is allocated for an identifier: not when it is read, written, kept with a waiting
  message, or kept with a subscription.
- Nothing grows: a waiting message stays 40 bytes, a member of a route 16, and neither
  `MqttWireConnection` nor an idle client costs more (design 6.14).
- A server with the option off, a delivery without an identifier and a client that uses none
  write the bytes they write today.

Non-goals:

- **Several identifiers in one delivery.** Issue #45 asks that `TrySend` attach "one or more".
  It attaches one (section 6, decision 3). MQTT lets a server send one PUBLISH for each matching
  subscription, each with that subscription's identifier (MQTT-3.3.4-5), and that is what a
  host with overlapping filters does, and what the router does. The acceptance criterion is
  deferred; an overload for several can be added without a break.
- **Subscriptions in the server.** The server still keeps none (design 3). It passes the
  identifier to the host and writes the one the host gives back; which subscription a message
  matches is the host's.
- **The client's dispatch.** The client hands the identifiers to the application's handler; the
  table from identifier to handler is the application's.
- **The other options of the client's subscribe** (No Local, Retain As Published, Retain
  Handling), which are the follow-up of #37.

Anti-goals:

- An allocation, or a larger slot, on a path that carries no identifier.
- A copy of a message's shared properties for each recipient because its identifier differs.
- An identifier on a message that a subscription without one caused, or one that the client did
  not give for that subscription (3.3.4: a protocol error).
- An identifier sent on: one received in a PUBLISH never reaches another connection.

## 3. Constraints

- The hot-path rules (no LINQ, closure, boxing, string, `params` or `ToArray` on the codec, the
  loops and the send path); the allocation tests enforce them.
- Both targets from one source; no code path for one target only.
- `src/MqttWire/Codec` is shared. Every byte-exact test of a packet without an identifier passes
  unchanged on both sides.
- `PendingDelivery` is 40 bytes with 38 in use, and `RouteMember` 16 with 13 in use; tests pin
  the first, and the router's cost tests bound the second.
- The newest tag is `v0.1.0-preview.5`. `MqttSubscribeOptions` came with #37 and is in no tag,
  so its constructor can still change shape. `MqttRequestStatus` and the clients' `SubscribeAsync`
  shipped: they only gain a member and an overload.
- No new package dependency.

## 4. Approaches

**How the server comes to announce 1.** Put to the owner:

1. **An option, off by default.** A host that ignores the identifier would break a client that
   relies on it, so the announcement is the host's promise. **Chosen.**
2. Always. Every host with its own routing would have to attach identifiers, or mislead its
   clients, on an upgrade.

**How the host gets the identifier.** Put to the owner:

1. **In `MqttSubscribeOptions`.** `OnSubscribe` keeps its signature, and a host that hands the
   options to the router gets identifiers with no change. The struct grows from 1 byte to 8.
   **Chosen.**
2. A fourth parameter of `OnSubscribe`. It breaks every handler again, and every host has to
   pass it on to the router by hand.

**How many identifiers a delivery carries, and what a waiting message holds.** Put to the owner:

1. **One, in bits the slot has spare.** The QoS (2 bits), the retain flag (1 bit) and an
   identifier (28 bits, its whole range) are one `uint`. The slot stays 40 bytes. **Chosen.**
2. One as above, and several as an immutable value that wraps their wire bytes, as
   `MqttMessageProperties` does. The slot grows to 48 bytes for every host; the last growth, from
   32 to 40, cost about 3 ns for each delivery (publish properties' design, 5.7).
3. Several in the message's `MqttMessageProperties`. One array could then no longer be shared by
   the recipients of a message, which is what that type is for.

**Where the router keeps a subscription's identifier.** `RouteMember` holds 4 option bits in a
byte. With the 28 bits of an identifier they are exactly one `uint`, in the room the byte and its
padding take. One aligned write replaces both, so a publish, which reads the word once, never
pairs the options of one subscribe with the identifier of another. An array of identifiers
beside the slots, or a reference in each member, would cost 8 bytes a member or more.

**How the codec writes it.** Two were weighed:

1. **Entry points of its own in `PublishCodec`,** beside the ones that exist, over the same two
   private methods, which already take the properties' length apart from the properties: the
   core is called with no properties and the combined length, and the identifier and the shared
   bytes are written at the offset it returns. The paths that exist are not touched, and neither
   is the client's publish. **Chosen.**
2. A field in `PublishFields`. Simpler to read, but the size and the write of every publish, the
   client's included, would test it.

**What the client does on a server that announced 0.** Put to the owner:

1. **Fail at once,** with a status of its own, as a publish above the server's Maximum QoS does.
   **Chosen.**
2. Subscribe without the identifier. The application would get messages it cannot dispatch, and
   would not be told.

## 5. The design

### 5.1 The option and the CONNACK

```csharp
namespace MqttWire.Server;

public sealed class MqttWireServerOptions
{
    public bool SubscriptionIdentifiers { get; set; }   // new; false
}
```

- **Off:** the CONNACK carries Subscription Identifiers Available 0 (`29 00`), and a SUBSCRIBE
  with a Subscription Identifier ends the connection with DISCONNECT `0xA1`, before the host is
  asked. As today, byte for byte.
- **On:** the CONNACK carries `29 01`, and the identifier of a SUBSCRIBE reaches the host
  (section 5.2). The host promises to attach it to what the subscription delivers; the router
  does (section 5.5).
- It is read when a connection is accepted and when a SUBSCRIBE arrives. Neither the server nor
  `MqttWireConnection` gets a field.

### 5.2 The SUBSCRIBE and `MqttSubscribeOptions`

```csharp
namespace MqttWire;

public readonly struct MqttSubscribeOptions
{
    public MqttSubscribeOptions(MqttQoS qos, bool noLocal = false, bool retainAsPublished = false,
        MqttRetainHandling retainHandling = MqttRetainHandling.SendOnSubscribe,
        uint subscriptionIdentifier = 0);               // new parameter
    public uint SubscriptionIdentifier { get; }         // new; 0 when the subscription has none
}
```

- **One identifier for the packet, given with every filter.** A SUBSCRIBE carries at most one
  identifier, which is that of each subscription it makes (3.8.2.1.2). The server reads it once
  and puts it in the options `OnSubscribe` is called with, for every filter whose text is valid.
- **Errors, with the option on or off:**

  | In a SUBSCRIBE | Answer |
  |---|---|
  | An identifier of 0 | Protocol error, `0x82`, as today. |
  | Two identifiers | Protocol error, `0x82`. Today `0x81`, as for every property sent twice; this property in a SUBSCRIBE gets the answer the standard names (3.8.2.1.2). The other properties keep theirs. |
  | An identifier cut short, or over four bytes | Malformed packet, `0x81`, as today. |

- **The constructor** throws `ArgumentOutOfRangeException` for an identifier above 268,435,455.
  `WithQoS` keeps the identifier, so a host that grants less still hands the router the
  identifier. The default value has none.
- **Subscribing again** to a filter replaces its identifier, and a SUBSCRIBE without one clears
  it (3.8.4). The server passes what the packet has; keeping it is the host's, and the router's.
- **The size.** The struct grows from 1 byte to 8. It is passed by value, once for a filter of a
  SUBSCRIBE, and nothing keeps it: the router keeps a word of its own (section 5.5).

### 5.3 Sending one: `TrySend`

```csharp
public sealed partial class MqttWireConnection
{
    // new; the overloads that exist send no identifier
    public MqttSendResult TrySend(MqttTopic topic, ReadOnlyMemory<byte> payload, MqttQoS qos, bool retain,
        TimeSpan? expiresIn, MqttMessageProperties properties, uint subscriptionIdentifier);
}
```

- **0 sends none,** and the PUBLISH is then byte for byte the one the overload without the
  parameter writes. Above 268,435,455 it throws `ArgumentOutOfRangeException`, and nothing is
  taken.
- **On the wire** the identifier is a property of its own (`0B` and a variable byte integer of
  one to four bytes), behind the Message Expiry Interval when the message has a lifetime, and
  before the properties of `MqttMessageProperties`. Those stay one array shared by the
  recipients of a message; the identifier is one recipient's and never part of them.
- **It counts against `MaxOutgoingBytes`** while the message is held, at its wire size (2 to 5
  bytes), with the topic, the payload and the properties; the same sum decides `TooLarge`, and
  the packet with the identifier is measured against MQTT's and the client's Maximum Packet
  Size. So the header asked for is still the delivery's charge without its payload, plus the 18
  bytes of `ServerLimits.MaxPublishFramingBytes`. The longest topic, 65,526 bytes, with a
  five-byte identifier gives a header of 65,538 bytes at QoS 0 without a lifetime (the fixed
  header 4, the topic's length 2, the property length 1), and of 65,545 at most, with a packet
  identifier and a Message Expiry Interval; either is held in 131,072, as a header with
  properties is (publish properties' design, 5.3).
- **A waiting message keeps it in the 40 bytes it has** (section 4): `PendingDelivery` packs the
  QoS, the retain flag and the identifier into one `uint`.
- **The host attaches only what the client gave** for the subscription that matched: another
  identifier is a protocol error at the client (3.3.4). `TrySend` writes what it is given,
  whatever the option says: a check would cost every send, and the router's sends, which pass
  no check, would not have it.
- **A host with overlapping filters** (its own wildcards, say `orders/+` with identifier 7 and
  `orders/42` with 12, on one connection) sends one copy for each subscription that matched,
  each with its identifier and at its granted QoS (MQTT-3.3.4-5). One copy with both identifiers
  is the deferred part (section 2).

### 5.4 A delivery that is sent again

A session keeps a delivery that was not acknowledged and sends it again on the session's next
link, with DUP (sessions' design, 4.2). The kept delivery is the `PendingDelivery` itself, and
the packet is encoded from it again, so **a delivery sent again carries the identifier it was
first sent with**, also when the client has replaced the subscription since:

| Event | Identifier |
|---|---|
| Message A is sent at QoS 1 and not acknowledged | 7 |
| The client subscribes again with 12; message B is sent | 12 |
| The session is resumed; A is sent again with DUP | 7 |

MQTT 3.8.4 allows it in so many words: after a subscription was remade with another identifier,
"the Server is allowed to use the identifiers from the first transmission in any
retransmission". It may use the new ones instead, and must not go back to the old one for a
message it has sent with the new one. A message here is never moved to the new identifier, so it
never goes back. The server could not move it: the host owns the subscriptions, and a kept
delivery does not say which subscription caused it; two subscriptions can share an identifier or
a topic. Since the identifier of a kept delivery never changes, neither do its size and its
charge. After PUBREC the session sends PUBREL again, which carries no identifier.

### 5.5 The router

`MqttTopicRouter` gains no member and no option.

- **A member keeps its identifier** in the word that holds its options: the QoS, No Local and
  Retain As Published in bits 0 to 3, the identifier in bits 4 to 31. `RouteMember` stays 16
  bytes. `Subscribe(connection, filter, options)` takes it from the options; the overload with a
  QoS alone keeps none.
- **Every delivery of a subscription carries its identifier:** a live message; the retained
  message sent at the subscribe, with the identifier of the subscription that asked for it
  (3.3.4: a message "published as the result of the subscriptions"); and, for a shared
  subscription, the identifier of the member that is picked, never another member's.
- **Subscribing again** replaces the word, options and identifier together, in one write: with
  another identifier it replaces it, without one it clears it. A publish that runs beside the
  change delivers with the old pair or the new one.
- **Overlap.** A connection that is a plain subscriber of a topic and a member of a group on it
  gets a copy for each, as before (shared subscriptions' design), each with its own identifier.
- **With the server's option off** no identifier reaches `OnSubscribe`, so none reaches the
  router.

### 5.6 Subscribing with one: the client

```csharp
namespace MqttWire;

public enum MqttRequestStatus
{
    // ...
    SubscriptionIdentifiersNotSupported,                // new
}

public sealed partial class MqttWireClient              // and MqttWireReconnectingClient
{
    public ValueTask<MqttRequestResult> SubscribeAsync(string topicFilter, MqttQoS qos,
        uint subscriptionIdentifier, CancellationToken cancellationToken = default);   // new
}
```

- **The identifier is 1 to 268,435,455;** 0 and anything above throw
  `ArgumentOutOfRangeException`, the caller's bug, and nothing is sent. The overload that exists
  sends none, and its bytes do not change.
- **The client reads Subscription Identifiers Available from the CONNACK;** absent means
  available. On a server that announced 0 the call fails at once with
  `SubscriptionIdentifiersNotSupported`: nothing is sent and no packet identifier is used, as for
  `QoSNotSupported`. The client gets one `bool`, in bytes the object has spare.
- **The SUBSCRIBE is measured with the identifier,** so `PacketTooLarge` counts it.
- **Subscribing again** with another identifier, or with the overload without one, replaces or
  clears it at the server (3.8.4).

### 5.7 Reading them: `MqttPublish`

```csharp
public readonly ref struct MqttPublish
{
    public MqttSubscriptionIdentifierEnumerator SubscriptionIdentifiers { get; }   // new
}

public ref struct MqttSubscriptionIdentifierEnumerator
{
    public MqttSubscriptionIdentifierEnumerator GetEnumerator();
    public bool MoveNext();
    public uint Current { get; }
}
```

- **Every identifier of the PUBLISH, in the order it carries them,** repeated values included:
  a server that sends one copy for several subscriptions with the same identifier sends that
  identifier several times (3.3.4). MQTT gives their order no meaning.
- **It reads the packet's validated properties when asked,** as `UserProperties` does: a bit test
  when the PUBLISH has none, one walk when it has. `MqttPublish` gets no field, and nothing is
  allocated. The view is valid during the handler only (design 6.8, rule 1).
- **In the server's `OnPublish` it is always empty:** an identifier in a client's PUBLISH is a
  protocol error before the host is asked (MQTT-3.3.4-6).
- **They are never sent on.** `MqttMessageProperties.CopyFrom` leaves them out, as before.

### 5.8 The reconnecting client

- **It remembers the identifier with the QoS,** for a granted subscription, and subscribes again
  with both on a new session. A later subscribe without an identifier clears the remembered one.
- **The checks hold when not connected:** an identifier of 0 or above the maximum throws whether
  there is a connection or not.
- **A refusal is for a subscribe the client makes.** When it subscribes again and the server of
  the new connection announced 0, the subscribe fails with
  `SubscriptionIdentifiersNotSupported`: the filter is reported with `OnSubscriptionRefused` and
  forgotten, as any refusal is, and unsubscribed on that connection when the session may still
  hold it. A session that is resumed whole sends no SUBSCRIBE (sessions' design, 5.3), so nothing
  is refused there, whatever that CONNACK announces: the server kept the subscriptions, and what
  a server that kept them and now announces 0 sends is that server's.
- **An unconfirmed replacement is made certain again** (amends sessions' design, 5.3). A
  SUBSCRIBE to a filter that is remembered, whose SUBACK had not come when its connection ended
  or whose wait was cancelled, may have replaced the subscription in the server's session: the
  server would then deliver with the new identifier, or at the new QoS, while the client
  remembers the old. Such a filter is noted when the connection ends. On the connection that
  resumes the session the client subscribes to it again, with the QoS and the identifier it
  remembers, before `OnConnected`; a session with no such filter is resumed with no SUBSCRIBE,
  as today. A replacement the server refused was answered: it leaves the grant as it was, and
  nothing is sent for it. Until that `OnConnected`, a message may carry the identifier of the
  subscribe whose outcome the application was told was `ConnectionLost` or cancelled; and a
  message the server kept from before carries the identifier it was first sent with (section
  5.4). The same gap exists today for the QoS, and this closes it.
  - **A subscribe for which nothing was sent is not such a SUBSCRIBE:** one whose token was
    cancelled before the call, or before the connection made the packet, and one that fails at
    once. It is not left counted, and the resumed session is left as it is. Counted, it would
    have a filter nothing touched subscribed again, or unsubscribed, and on a server that now
    announces 0 a subscription with an identifier would be lost to a refusal. The connection
    tells the reconnecting client whether it handed a SUBSCRIBE to the send path
    (`SendSubscribeAsync`, internal): the task alone does not, since one that is cancelled when
    the call returns may be of a wait cancelled just after the send, which does stay counted.
  - **A grant that is noted too late is not remembered.** The SUBACK of a SUBSCRIBE may have
    come while the client's note of it was still to run when the connection ended; the filter
    then counts as not answered, and the connection that resumes the session subscribes to it
    again as it is remembered, or unsubscribes it when it is not remembered. A grant noted
    after that connection, or one that subscribes to everything again, has begun to settle the
    session would leave the client with a subscription the server no longer holds. It is
    dropped, and the subscribe ends with `ConnectionLost`, which says what happened: the
    server may have made the subscription, and the next connection settled the filter. A grant
    noted before that is remembered as any other, and the resumed connection subscribes again
    with it.
  - **What it costs when a connection ends:** one lookup for each filter with a request that
    had no answer, and nothing for a connection with none; resuming a session with nothing to
    confirm allocates nothing (the benchmark report, section 10).

### 5.9 The codec, and what changes on each side

- **`PropertyBlock`** gains `SubscriptionIdentifiers`, over an internal
  `SubscriptionIdentifierEnumerator` (a ref struct, as `UserPropertyEnumerator` is); it is the
  default value, which yields nothing, when the presence bit is clear. `TryRead` answers
  `ProtocolError` for a second Subscription Identifier where the property may come once (a
  SUBSCRIBE); nothing else in it changes.
- **`PropertyWriter`** gains the size and the write of a variable byte integer property.
- **`SubscribeCodec`** measures and writes a SUBSCRIBE with an identifier. With none it writes
  the property length 0, as today.
- **`PublishCodec`** gains the size, the whole packet and the header alone of a PUBLISH with an
  identifier (section 4). `PublishFields`, `GetRemainingLength`, `WriteHeaderCore` and
  `MeasureRemainingLength` do not change; the server adds the identifier's size to the
  properties' length it already passes to the last.
- **The decoder of a PUBLISH does not change:** it accepts identifiers from a server and refuses
  one from a client.
- **The client** uses the reader, and `SubscribeCodec` with an identifier. Its publish path is
  not touched. **The server** uses the `PublishCodec` entry points in `EncodeDelivery`, which
  branches once, on a delivery that has an identifier, to a method of its own.
- **On the wire, for a sender that uses no identifier, nothing changes,** on either side.

### 5.10 Cost

| What | Today | After |
|---|---|---|
| A waiting message's slot (`PendingDelivery`) | 40 bytes | 40 bytes |
| A member of a route (`RouteMember`) | 16 bytes | 16 bytes |
| `MqttSubscribeOptions`, passed by value | 1 byte | 8 bytes |
| An idle connection of the server | - | nothing more |
| A client | - | one `bool`, in bytes it has spare |
| `TrySend` with an identifier, at once or after waiting | - | 0 allocated |
| A router publish to subscribers with identifiers | the payload's copy | the same |
| A receive whose handler reads the identifiers | - | 0 allocated |
| A delivery's charge against `MaxOutgoingBytes` | topic, payload, properties | and 2 to 5 bytes with an identifier |

In time: a delivery without an identifier pays the unpacking of the QoS and the retain flag from
the word, and one test of the word where the delivery is encoded and charged; a publish through
the router unpacks the options from the member's word. Section 10 measures both, and the paths
that must not move.

## 6. Decided by the owner (2026-12-12)

1. **The server announces identifiers by an option, off by default:**
   `MqttWireServerOptions.SubscriptionIdentifiers`.
2. **The host gets the identifier in `MqttSubscribeOptions`;** `OnSubscribe` keeps its signature.
3. **One identifier for a delivery,** as a `uint` of `TrySend`. The issue's "one or more" is
   deferred (section 2).
4. **The client fails at once on a server that announced 0,** with
   `MqttRequestStatus.SubscriptionIdentifiersNotSupported`.

## 7. Proposed by Claude (owner to check)

1. **The router keeps and attaches the identifier,** to live and retained messages and for each
   member of a group its own, at no byte for a subscription (section 5.5). It gets no option.
2. **A waiting message stays 40 bytes,** by the packed word (section 4).
3. **The identifier counts against `MaxOutgoingBytes`** at its wire size, so the framing bound
   stays 18 bytes (section 5.3).
4. **It is a parameter of its own, never part of `MqttMessageProperties`,** and lies behind the
   lifetime and before the shared properties on the wire.
5. **The codec's entry points of its own,** which leave the client's publish path untouched
   (section 4).
6. **The names:** `SubscriptionIdentifiers` (the option, and the member of `MqttPublish`),
   `SubscriptionIdentifier`, `subscriptionIdentifier`, `MqttSubscriptionIdentifierEnumerator`,
   `SubscriptionIdentifiersNotSupported`.
7. **The client takes an overload,** not an optional parameter on the shipped method, and a
   `uint` that throws for 0, not a nullable.
8. **Two identifiers in a SUBSCRIBE are `0x82`,** as the standard and the issue have it; the one
   answer of a server with the option off that changes (section 5.2).
9. **`TrySend` writes the identifier it is given, whatever the option says** (section 5.3).
10. **`MqttSubscribeOptions` grows to 8 bytes, and its constructor gains a parameter:** the type
    is in no tag. `WithQoS` keeps the identifier.
11. **A delivery sent again keeps its first identifier** (section 5.4).
12. **The reconnecting client subscribes again to a filter whose replacement was not confirmed,**
    on the connection that resumes the session (section 5.8); and "reported and forgotten" is for
    a subscribe it makes.
13. **`MqttPublish.SubscriptionIdentifiers` yields repeated values as they come,** and no member
    gives "the first" or a count: adding them later breaks nothing.
14. **The test host takes a flag,** `--subscription-identifiers`; `ExactTopicHandler` and the
    `GroupChat` sample need no change of code.

## 8. What changes for a host that does nothing

Nothing, but for one answer. The option is off: the CONNACK, the refusal of a SUBSCRIBE with an
identifier, every delivery and every size are what they are. A SUBSCRIBE with two Subscription
Identifiers is answered `0x82` where it was `0x81`; the connection ends either way.

A host that builds `MqttSubscribeOptions` itself is not affected: the new parameter has a
default. A client that calls nothing new writes what it wrote; it now reads one more property of
the CONNACK. An application that switches over every `MqttRequestStatus` meets a new member only
when it calls the new overload.

## 9. Tests

Unit tests over the in-memory link, and byte sequences written by hand from the standard.

The codec:

- `PropertyBlockTests`: an identifier at each length of the integer (1, 127, 128, 16,383,
  16,384, 2,097,151, 2,097,152 and 268,435,455); several in one block, `[7, 12]` and `[7, 7]`;
  one between user properties; none. Two in a SUBSCRIBE are `ProtocolError`, where every other
  property sent twice stays `MalformedPacket`; one cut short stays `MalformedPacket`.
- `SubscribeCodecTests`: the bytes with an identifier at the eight values; with none, the bytes
  of today; what is measured is what is written; MQTTnet's formatter reads the same.
- `PublishCodecTests`: the identifier's bytes at the eight values, with and without a lifetime
  and properties, as a whole packet and as a header; the property length and the remaining
  length across 127/128 and 16,383/16,384; a destination too short is not written; it decodes to
  the same; MQTTnet's formatter reads the same. Every existing test passes unchanged.
- `AllocationTests`: encoding and enumerating allocate nothing.

The client:

- `SubscribeTests`: the bytes written; 0 and above the maximum throw and write nothing; on a
  server that announced 0, the status, nothing written and no packet identifier used; absent and
  1 are sent; `PacketTooLarge` counts the identifier.
- `ConnectTests`: the announcement read from `29 00`, `29 01` and its absence.
- `ReceiveTests`: one identifier, `[7, 12]`, `[7, 7]`, none; a PUBLISH with several identifiers,
  a lifetime and user properties is copied by `MqttMessageProperties.CopyFrom` without them.
- `ReconnectingClientTests` and `ReconnectSessionTests`: subscribes again with the identifier;
  the checks hold when not connected; a later plain subscribe clears it; `29 00` with Session
  Present 0 (reported and forgotten, a plain filter stays), with 1 after a whole session (no
  SUBSCRIBE, nothing reported) and with 1 after a rebuild that was cut short; a replacement whose
  SUBACK is lost, and one whose wait is cancelled, changing and clearing the identifier: the
  traffic of the resumed connection, and the value used on a later new session; a refused
  replacement keeps the grant and sends nothing.
- `ClientAllocationTests`: a receive that enumerates the identifiers allocates nothing.

The server:

- `OptionsTests`, `ServerConnectTests`, `PacketTests`: the table of section 5.2 with the option
  off and on; `29 00` and `29 01`; the host sees the identifier on every filter of a SUBSCRIBE;
  one in a client's PUBLISH stays `0x82`.
- `MqttSubscribeOptionsTests`: the identifier, the throw, `WithQoS` keeping it.
- `SendTests`: the bytes at QoS 0, 1 and 2, with retain, a lifetime and properties, at once and
  after waiting, whole and in pieces; with 0, the bytes of today; the throw; the charge while
  held and after; the limit met exactly and passed by one byte; the client's Maximum Packet Size.
- `BufferCapacityTests`: `PendingDelivery` is 40 bytes; the longest topic with a five-byte
  identifier.
- `SessionTests`: the sequence of section 5.4 at QoS 1, and at QoS 2 before PUBREC with a change
  from 127 to 128; after PUBREC, PUBREL with the packet identifier; two subscriptions on one
  topic; a message parked while away keeps its identifier; a resumed link with a smaller packet
  size drops it.
- `TopicRouterTests`, `TopicRouterRetainedTests`, `TopicRouterSharedTests`: each subscriber its
  identifier and its QoS; one without gets none; replaced and cleared by a new subscribe; the
  retained message at the subscribe; each member of a group its own; a subscriber that is also a
  member gets two copies with the right identifiers. `RouteMember` is 16 bytes.
- `TopicRouterStressTests`: one connection changes between (QoS 1, identifier A) and (QoS 2 with
  Retain As Published, identifier B) while publishers send with the retain flag; every delivery
  pairs retain 0 with A or retain 1 with B.
- `ServerAllocationTests`, `TopicRouterCostTests`, `IdleCostTests`: nothing allocated for an
  identifier; the router's bytes and an idle connection's do not move.

Interop:

- `ServerInteropTests`: with the option on, MQTTnet reads Subscription Identifiers Available 1,
  subscribes with an identifier and receives it on a live message, a retained one and as a member
  of a group; the default host still announces 0.
- `ClientInteropTests`: MqttWire's client subscribes with an identifier on MQTTnet's broker and
  reads it in `OnMessage`.
- `ClientServerInteropTests`: two filters with two identifiers, MqttWire on both sides.
- `tests/interop-js`: MQTT.js subscribes with an identifier and receives it.

## 10. Measurement

BenchmarkDotNet with `[MemoryDiagnoser]`, before and after, on both runtimes, in one session:

- must not move beyond what two runs differ by: the codec (`CodecBenchmarks`), the delivery's
  encoding (`DeliveryEncodingBenchmarks`), the send path behind a held write
  (`HeldWriteBenchmarks`), the router (`RouterBenchmarks`, `RouterSharedBenchmarks`,
  `RouterContentionBenchmarks`, `RouterSubscribeBenchmarks`, `RetainedSubscribeBenchmarks`), the
  client (`ClientBenchmarks`, `UnreadPublishBenchmarks`) and the limits (`TotalLimitBenchmarks`);
- new cases: a SUBSCRIBE encoded with and without an identifier; a delivery encoded with one; a
  held write with one; a router publish to subscribers with identifiers; a receive that reads
  them.

A difference of a few nanoseconds is repeated with another `--filter` before it is believed. The
sizes of `PendingDelivery`, `RouteMember` and `MqttSubscribeOptions` are tests; the client's size
is read before and after. The report, `docs/bench/2026-12-subscription-identifiers.md`, names the
commits, the machine, the method and the run counts, and keeps every number it relies on.
