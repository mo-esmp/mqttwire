# The properties of a PUBLISH: read by the host and the client, written by `TrySend` and the client, and sent on by `MqttTopicRouter`

Additions to the public API of `MqttWire` and `MqttWire.Server`, and a change in what
`MqttTopicRouter` sends, for issue #38. It amends section 3 ("What it is not"), section 6.2
("Public API: the server"), section 6.3 ("Public API: the client"), section 6.4 ("The codec"),
section 6.6 ("The server connection": "Sending"), section 6.7 ("What is done with each MQTT
property"), section 6.8 ("Who owns a buffer"), section 6.9 ("The client connection"),
section 6.13 ("Tests") and section 6.14 ("Measurement and the memory target") of
[the design](2026-11-19-mqttwire-design.md); section 5 of
[the router's design](2026-12-01-topic-router-design.md); and sections 2, 5.2 and 13 of
[the retained messages' design](2026-12-01-retained-messages-design.md). They stay the
authority for everything else.

This is for both sides. It changes `src/MqttWire/Codec`, which the client and the server share
(section 5.6 says what changes on each side). Nothing in `src/MqttWire/Link` changes.

Status: written on 2026-12-03, before the change. The owner chose four things before it was
written (section 6); the rest is for the owner to check here, and for its review, before any code
is written. The owner accepted all of section 7 on 2026-12-03, and it was built as written; point
4 of section 7 records what MQTTnet's broker does with a lifetime of 0.

Amended since: [subscription identifiers](2026-12-12-subscription-identifiers-design.md), for
issue #45, amends section 2 (subscription identifiers are no longer refused by a server that
turns them on) and section 5.2 (a delivery can carry one, beside its properties and never among
them). The text below is as it was approved.

## 1. Intent

A PUBLISH in MQTT 5 carries, besides its topic and payload, the properties that make
request/response and metadata possible (MQTT 5, 3.3.2.3):

| Property | Identifier | What it is for |
|---|---|---|
| Payload Format Indicator | 0x01 | Says whether the payload is UTF-8 text (3.3.2.3.2). |
| Message Expiry Interval | 0x02 | The message's lifetime in seconds (3.3.2.3.3). |
| Response Topic | 0x08 | Where the receiver sends its answer (3.3.2.3.5). |
| Correlation Data | 0x09 | Ties the answer to the request (3.3.2.3.6). |
| User Property | 0x26 | Name and value pairs, in order, repeatable (3.3.2.3.7). |
| Content Type | 0x03 | The payload's type, such as `application/json` (3.3.2.3.9). |

MqttWire reads all of them for form and then drops all but one. Since #37 the Message Expiry
Interval reaches the host and the client's handler; the five others do not (design 6.7;
`docs/mqtt-support.md`, section 5). Nothing writes any of them but the server, which writes a
lifetime the host gives it:

- **The host cannot read them** in `OnPublish`, so it cannot answer a request or route by a user
  property.
- **The host cannot send them** with `TrySend`.
- **The client neither sends nor receives them.**
- **`MqttTopicRouter` sends a publish on without them,** where MQTT says a server must send them
  on unaltered (MQTT-3.3.2-4, -15, -16, -17, -18, -20), and without what is left of its lifetime
  (MQTT-3.3.2-6). A retained message is kept without them, where MQTT keeps a retained message
  whole (3.3.1.3).

So request/response over MQTT 5, and metadata in user properties, cannot be used through
MqttWire, and the router breaks a "must" of the standard for every client that sends them.

## 2. Goals, non-goals, anti-goals

Goals:

- The host reads every property of a publish in `OnPublish`, and the client in its message
  handler, through the `MqttPublish` both already get, with nothing allocated whether they are
  read or not.
- The host sends any of them with a message, through `TrySend`; a message that waits in the
  queue keeps them, and they count against `MaxOutgoingBytes`.
- The client publishes with any of them, and with a Message Expiry Interval, with nothing
  allocated in the steady state, also when the Correlation Data changes with every request.
- `MqttTopicRouter` sends a client's publish on with its properties unaltered and with what is
  left of its lifetime, as MQTT asks; and keeps a retained message's properties with it and sends
  them with it.
- One copy of a publish's properties for all its recipients, never one for each.
- A publish without properties costs what it costs today, on every path, in time and in memory.
- An idle connection costs nothing more (design 6.14): neither `MqttWireConnection` nor
  `MqttWireClient` gets a field.

Non-goals:

- **Checking that a payload marked UTF-8 is UTF-8.** MQTT lets a receiver check it
  (3.3.2.3.2) and does not ask it to. A host that wants to refuses the publish with
  `PayloadFormatInvalid` (0x99) from `OnPublish`.
- **The properties of a Will message.** Will messages stay refused (design 3).
- **Topic aliases and subscription identifiers,** which stay refused (design 3; #45). They are
  never sent on.
- **The client's retain flag and subscribe options,** which are the follow-up of #37 with an
  issue and a design of their own.
- **The properties of the other packets** (user properties of SUBSCRIBE, PUBACK and the rest),
  which stay ignored.

Anti-goals:

- An allocation on a path that allocates nothing today: receiving a publish, on either side;
  `TrySend`; the client's `PublishAsync` at QoS 0 and `TryPublish`; a retained publish that
  repeats what is kept.
- A copy of the properties for each recipient.
- A string made from a property that nobody asked for.
- A property the router sends on that the publisher did not send, or one it changed, but for the
  lifetime, which it counts down as MQTT asks.

## 3. Constraints

- `MqttPublish` is a view over the read buffer, valid only during the handler (design 6.8,
  rule 1). What outlives the handler is a copy.
- What the host hands to `TrySend` stays the host's memory and is referenced, never copied
  (design 6.8, rule 2).
- The hot-path rules: no LINQ, no closure, no boxing, no string, no `params`, no `ToArray` on the
  codec, the read and write loops and the send path. The allocation tests enforce them.
- Both targets from one source; no code path for one target only.
- `src/MqttWire/Codec` is shared: a change made for one side changes the other. Every existing
  byte-exact test of a PUBLISH without properties must pass unchanged on both sides.
- The newest tag is `v0.1.0-preview.5`. The overloads #37 added (`TrySend` with `expiresIn`,
  `Retain(MqttTopic, …, expiresIn)`) have not shipped, so they can still change shape without a
  breaking change. Everything that shipped only gains overloads and members.
- No new package dependency.

## 4. Approaches

**How a reader sees the properties.** Two were weighed:

1. **Members of `MqttPublish` that read the packet's bytes when asked,** as
   `MessageExpiryInterval` does: spans for the byte values, an enumerator of spans for the user
   properties, and methods that make a string for a caller that wants one. Nothing is read or
   allocated until a member is asked. **Chosen.**
2. A property bag made when the packet is decoded. Every publish would pay for it, read or not.

**How a message keeps its properties while it waits, or is kept.** Three were weighed:

1. **Their wire bytes, encoded once, in one array that an immutable value wraps:**
   `MqttMessageProperties`, made from values or copied from a publish. Every delivery of a
   message shares the one array, and encoding a delivery is one copy of it behind the header.
   **Chosen.**
2. The values, kept as strings and arrays, and encoded for each delivery. One object for each
   property, and each delivery walks and encodes them again.
3. A reference to the host's own memory, as for the payload. A host would have to encode the
   properties itself, which MqttWire's codec does and checks.

**What a waiting delivery holds.** Put to the owner:

1. **The value above, one reference more in `PendingDelivery`, which grows from 32 bytes to
   40.** A full backlog of 1,000 messages takes 40 KiB of slots in place of 32 KiB; an idle
   connection holds no ring, so it costs nothing more. **Chosen.**
2. Keep 32 bytes, with an array of references beside the ring, made the first time a delivery
   with properties waits. Nothing for a host that never sends a property; but one more argument
   on about eight methods of the most delicate code of the server, and two arrays that must stay
   in step.

**What the client takes.** Put to the owner:

1. **A `ref struct` of values, `MqttPublishProperties`, and the lifetime as a parameter of its
   own.** The client encodes a publish before the call returns (design 6.9) and keeps nothing,
   so a view is enough: Correlation Data that changes with every request costs no allocation.
   **Chosen.**
2. As well, the owned `MqttMessageProperties`, for a bridge that publishes again what it
   received. It would move that type into `MqttWire`, and nothing needs it yet.

**What the router sends on.** Put to the owner:

1. **The properties, unaltered, and what is left of the lifetime, and the retained message with
   its properties.** All that MQTT asks of a server that sends a publish on. **Chosen.**
2. The properties only; the lifetime later.
3. Neither; the host's primitives only.

**A header larger than 64 KiB.** A client may send properties up to the size of its payload
limit (section 5.3), and the router sends them on. Put to the owner:

1. **Allow it.** The header buffer is rented at the size of the header, as the whole packet is
   up to 16 KiB; it is bounded by `MaxOutgoingBytes`, which the properties count against.
   Design 6.8 and the remark on `ServerLimits.MaxTopicBytes`, which say that every header fits
   64 KiB, are amended. **Chosen.**
2. Refuse such a message as too large to send, which closes the subscriber's connection for a
   message it was entitled to.

## 5. The design

### 5.1 Reading the properties, on both sides

```csharp
namespace MqttWire;

public enum MqttPayloadFormat : byte
{
    Unspecified = 0,
    Utf8 = 1,
}

public readonly ref struct MqttPublish
{
    public MqttPayloadFormat PayloadFormat { get; }        // new; Unspecified when absent
    public ReadOnlySpan<byte> ContentType { get; }         // new; UTF-8, empty when absent
    public ReadOnlySpan<byte> ResponseTopic { get; }       // new; UTF-8, empty when absent
    public ReadOnlySpan<byte> CorrelationData { get; }     // new; empty when absent
    public MqttUserPropertyEnumerator UserProperties { get; } // new; in wire order
    public string? GetContentType();                        // new; null when absent; allocates
    public string? GetResponseTopic();                      // new; null when absent; allocates
    // Topic, Payload, QoS, Retain, MessageExpiryInterval and GetTopic() as they are
}

public ref struct MqttUserPropertyEnumerator
{
    public MqttUserPropertyEnumerator GetEnumerator();
    public bool MoveNext();
    public MqttUtf8UserProperty Current { get; }
}

public readonly ref struct MqttUtf8UserProperty
{
    public ReadOnlySpan<byte> Name { get; }
    public ReadOnlySpan<byte> Value { get; }
    public string GetName();                                // allocates
    public string GetValue();                               // allocates
    public MqttWireUserProperty ToUserProperty();           // allocates two strings
}
```

- **Every member reads the packet's validated property block when it is asked,** as
  `MessageExpiryInterval` does: a bit test of the block's presence mask when the property is
  absent, one walk of the block when it is there. `MqttPublish` gets no field and stays the size
  it is. A handler that reads nothing pays nothing.
- **A span is empty when the property is absent.** A Content Type of zero bytes, which MQTT
  allows, also reads empty; `GetContentType()` tells the two apart (`""` and `null`). Correlation
  Data of zero bytes reads as absent.
- **The user properties come in the order they were sent,** repeated names included
  (MQTT-3.3.2-18). The enumerator is a public wrapper over the codec's internal one, so
  `Codec/` stays internal.
- **The server and the client read the same,** since both make `MqttPublish` from a decoded
  PUBLISH. What the properties mean is the host's and the application's: the server does nothing
  with them by itself, as with the retain flag.
- **Nothing changes in the decoder.** It already checks every property for form, type and
  repetition, a Payload Format Indicator above 1 and a Response Topic that is empty or holds a
  wildcard (design 6.7).

### 5.2 Properties a message keeps: `MqttMessageProperties`, on the server

```csharp
namespace MqttWire.Server;

public readonly struct MqttMessageProperties
{
    public static MqttMessageProperties Create(in MqttPublishProperties properties);
    public static MqttMessageProperties CopyFrom(in MqttPublish publish);

    public bool IsEmpty { get; }
    public int Length { get; }
    public MqttPayloadFormat PayloadFormat { get; }
    public ReadOnlySpan<byte> ContentType { get; }
    public ReadOnlySpan<byte> ResponseTopic { get; }
    public ReadOnlySpan<byte> CorrelationData { get; }
    public MqttUserPropertyEnumerator UserProperties { get; }
    public string? GetContentType();
    public string? GetResponseTopic();
}
```

- **It wraps one array: the properties' wire bytes,** without the length in front, as a PUBLISH
  carries them. It never changes, so a host keeps one and hands it to any number of `TrySend`
  calls, from any thread, as it does an `MqttTopic`. The default value holds none: `IsEmpty`,
  and `Length` 0.
- **`Create`** checks and encodes the values (section 5.5 lists the checks) into one array of
  their exact size; nothing set gives the default value, never an empty array.
- **`CopyFrom`** copies the properties of a publish that are sent on: all but the Message Expiry
  Interval, which is counted down and sent as `expiresIn` (section 5.4), and the Subscription
  Identifier and Topic Alias, which a client's publish cannot carry anyway (design 6.7). One
  array, or the default value for a publish without such properties. A host that keeps a
  publish beyond its handler, to answer it later or to send it on from another thread, copies
  its properties with it.
- **The readers** are those of `MqttPublish`, over the kept bytes.
- **It is in `MqttWire.Server`,** since only the server keeps a message; the client encodes
  before its call returns (section 5.5).

### 5.3 Sending them: `TrySend`

```csharp
public sealed partial class MqttWireConnection
{
    // new; the three overloads that exist call it, with retain: false, expiresIn: null and properties: default
    public MqttSendResult TrySend(MqttTopic topic, ReadOnlyMemory<byte> payload, MqttQoS qos, bool retain,
        TimeSpan? expiresIn, MqttMessageProperties properties);
}
```

- **The PUBLISH carries the properties as they are kept,** behind the Message Expiry Interval
  when the message has a lifetime. The default value sends no property, as the overloads that
  exist do, byte for byte.
- **They count against `MaxOutgoingBytes` while the message is held:** the charge of a delivery
  becomes the bytes of its topic, its payload and its properties. A message is too large to send
  when those together pass `MaxOutgoingBytes`, or when its packet, properties included, passes
  what MQTT or the client's Maximum Packet Size allows: `TooLarge`, which ends the connection with
  `MessageTooLargeToSend`, as today. MQTT lets a server leave out user properties to make a
  packet fit only for packets other than a PUBLISH (3.1.2.11.4), so they are never left out.
- **A waiting delivery keeps the value,** in `PendingDelivery`, which grows from 32 bytes to 40
  (section 4). The array is the host's or the router's, referenced and never pooled, as a
  payload is (design 6.8, rule 2).
- **Encoding.** The properties always go into the rented buffer with the header; the payload goes
  behind them when the whole packet is at most 16 KiB, and is written from the host's memory in
  pieces otherwise, as today. The header buffer was at most 64 KiB, which `MaxTopicBytes`
  ensured; with properties it is rented at the header's size. Three numbers bound it, and they
  differ: the delivery's charge against `MaxOutgoingBytes` (topic, payload and properties); the
  header asked for, which is the topic and the properties of that charge plus at most 18 bytes
  of framing (`ServerLimits.MaxPublishFramingBytes`: the fixed header 5, the topic's length 2,
  the packet identifier 2, the property length 4, the Message Expiry Interval 5); and the array
  the pool holds it in, the next power of two of that. With `MaxOutgoingBytes` at 65,536, a
  header of 65,545 bytes is asked for and held in 131,072 (section 11).
- **The incoming side does not change:** the topic and the properties of a client's PUBLISH
  share the 5,120 bytes the server reads beyond `MaxPublishPayloadBytes` (`docs/mqtt-support.md`,
  section 6). A publish with a small payload may carry larger properties, up to the same total.

### 5.4 Sending them on: `MqttTopicRouter`

```csharp
public sealed partial class MqttTopicRouter
{
    // as they are; they now send the properties and the lifetime on
    public int Publish(in MqttPublish publish, MqttWireConnection? except = null);
    public int PublishFrom(MqttWireConnection publisher, in MqttPublish publish);

    // new: a message of the host's own with a lifetime and properties
    public int Publish(MqttTopic topic, ReadOnlyMemory<byte> payload, MqttQoS qos, TimeSpan? expiresIn,
        MqttMessageProperties properties, MqttWireConnection? except = null);

    // changed before it shipped: gains the properties, to load a retained message with them
    public MqttRetainResult Retain(MqttTopic topic, ReadOnlySpan<byte> payload, MqttQoS qos,
        TimeSpan? expiresIn = null, MqttMessageProperties properties = default);
}

public readonly struct MqttRetainedMessage
{
    public MqttMessageProperties Properties { get; }       // new
}
```

- **A client's publish is sent on with its properties unaltered:** the bytes it was read with,
  in the order they came, but for the Message Expiry Interval (MQTT-3.3.2-4, -15, -16, -17, -18,
  -20). They are copied once, beside the payload's one copy, when the topic's first recipient is
  found; every recipient shares the copy, and a topic without a subscriber copies nothing. A
  publish without properties copies nothing more than today.
- **And with what is left of its lifetime** (MQTT-3.3.2-6): the publish's Message Expiry
  Interval is handed to `TrySend` as `expiresIn`, so a subscriber is written what is left of it,
  and a delivery that still waits when it ends is dropped (MQTT-3.3.2-5). A publish without one
  is sent without one, as today, and costs no look at the clock. The lifetime starts once, when
  the router starts sending, for all the subscribers: each is handed what is left of it when its
  turn comes, less the whole seconds that have gone by, and once it has passed nobody further is
  sent the message. A write that holds the router up does not give the subscribers after it a
  lifetime of their own (section 11).
- **A retained message keeps its properties,** and is sent with them to a later subscriber
  (3.3.1.3). They count against `MaxRetainedBytes`. A publish that repeats the kept message is
  `Unchanged` only when its properties are the same bytes as well; a request whose Correlation
  Data changes is therefore stored each time, which is what it is.
  `MqttRetainedMessage.Properties` hands them to a host that writes retained messages to a
  storage of its own, and `Retain(MqttTopic, …)` takes them back when it loads.
- **The new `Publish` overload** lets a host send a message of its own with a lifetime and
  properties, such as the copy `Retain` handed out, without a `TrySend` loop of its own.

### 5.5 Publishing them: the client

```csharp
namespace MqttWire;

public readonly ref struct MqttPublishProperties
{
    public MqttPayloadFormat PayloadFormat { get; init; }
    public string? ContentType { get; init; }
    public string? ResponseTopic { get; init; }
    public ReadOnlySpan<byte> CorrelationData { get; init; }
    public ReadOnlySpan<MqttWireUserProperty> UserProperties { get; init; }
}

public sealed partial class MqttWireClient   // and MqttWireReconnectingClient, the same two
{
    public ValueTask<MqttRequestResult> PublishAsync(string topic, ReadOnlyMemory<byte> payload, MqttQoS qos,
        TimeSpan? expiresIn, in MqttPublishProperties properties);

    public bool TryPublish(string topic, ReadOnlySpan<byte> payload, MqttQoS qos, TimeSpan? expiresIn,
        in MqttPublishProperties properties, out MqttRequestStatus failure);
}
```

- **The properties are checked and encoded before the call returns,** with the topic and the
  payload, so the caller may reuse every buffer it passed at once. A property left at its default
  is not sent; a default `MqttPublishProperties` with a `null` lifetime sends what the overloads
  that exist send, byte for byte.
- **The checks** (`ArgumentException`, nothing sent and no packet identifier used, as for a bad
  topic): a string MQTT cannot carry (U+0000, an unpaired surrogate, over 65,535 UTF-8 bytes); a
  Response Topic that is empty or holds `+` or `#`; Correlation Data over 65,535 bytes; a
  `PayloadFormat` that is not 0 or 1. A Content Type of `""` is sent; one of `null` is not.
- **`expiresIn`** is written as the Message Expiry Interval in whole seconds, rounded down, at
  least 1, at most 4,294,967,295; zero or less throws `ArgumentOutOfRangeException`. The client
  writes a property for the first time: the lifetime and the rest are in one block.
- **The size:** the packet, properties included, is measured before anything is reserved, so
  `PacketTooLarge` counts them, and so does the 1 MiB of publishes that may wait.
- **The cost.** The values are encoded straight into the packet, at the offset their measured
  size gives: the codec writes the header and the payload around the room it leaves for them
  (`PublishCodec.WriteLeavingPropertyRoom`), with no buffer of their own and no copy, whatever
  their size. Nothing is allocated when the user properties are a span over an array the caller
  keeps. Should they not have the size they were measured with when they are written (a caller
  that changes one on another thread, its bug), the call throws `ArgumentException` and gives
  back what it took, as a refused hand-over does: the record, the packet identifier, the bytes
  among those waiting, and the buffer (section 11).
- **The reconnecting client** checks the topic, the properties and the lifetime when it is not
  connected too, as it checks the topic today, and passes the call on when it is. Its overloads
  without properties pass the call to the client's own overloads without properties, which
  measure none (section 11).

### 5.6 The codec, and what changes on each side

- **`PropertyBlock`** gains lookups over bytes already checked, which walk them once and stop at
  the first match (for the readers of `MqttMessageProperties`), the walk that rebuilds a block
  from such bytes, and the length and copy of the properties that are sent on. When the presence
  mask shows none of the three that are left out, the copy is one copy of the block. When it
  shows only the Message Expiry Interval, the only one of the three a client's publish brings to
  the server's host, the length is the block's less 5 bytes with no walk, and the copy and the
  comparison are two, around the interval, after a walk that stops at it. `TryRead` does not
  change.
- **`PublishFields`** gains `Properties`: the wire bytes of properties already checked, which
  never hold a Message Expiry Interval, a Subscription Identifier or a Topic Alias.
  `MessageExpiryInterval` is now set by both sides.
- **`PublishCodec`** measures and writes the property length as a variable byte integer of one to
  four bytes (it is one byte today, which holds no block over 127 bytes), then the Message Expiry
  Interval when there is one, then a copy of `Properties`. `MeasureRemainingLength`, which the
  server judges a message by and the client now measures with, takes the properties' length.
  With neither a lifetime nor properties it writes one byte 0, as today.
- **`PropertyWriter`** gains a binary property; a new internal `PublishPropertiesWriter`
  measures, checks and writes the values of `MqttPublishProperties`, in the order Payload Format
  Indicator, Content Type, Response Topic, Correlation Data, User Properties, checking each
  string once.
- **The client** uses the writer to write into the room the codec leaves in the packet, and
  `PublishFields` for the packet; its own `MeasurePublish` goes. **The server** uses the writer in `Create`, the copy in `CopyFrom`
  and in the router, and `PublishFields` for every delivery. The lifetime's arithmetic that the
  server keeps in `Lifetimes` moves to the codec, since the client needs it too.
- **On the wire, for a sender that uses no property, nothing changes,** on either side. The
  existing byte-exact tests prove it.

### 5.7 Cost

| Path | Today | After |
|---|---|---|
| Receiving a publish, on either side, read or not | 0 | 0 |
| `TrySend` with a properties value made beforehand | 0 | 0 |
| The client's `PublishAsync` at QoS 0 and `TryPublish`, with properties | — | 0 |
| The router, a publish without properties | the payload's copy | the same |
| The router, a publish with properties | the payload's copy | and one array of the properties, for all recipients |
| `Retain`, a publish that repeats the kept message | 0 | 0 |
| `Retain`, a publish that changes it | the payload's copy and the message | and the properties' array |
| A waiting delivery's slot | 32 bytes | 40 bytes |
| An idle connection, server or client | — | nothing more |

In time: a publish nobody reads the properties of costs nothing more; one copy of the
properties' bytes for each delivery that has some; the router reads a publish's lifetime, which
is a bit test when it has none.

Settled while it was built (2026-12-04): a publish without properties allocates what it did,
apart from the 8 bytes of the slot and 8 bytes more in a retained message, which holds its
properties' array. In time it does not cost what it did on every path, and the owner accepted
what is left: about 3 ns for each delivery the server takes (the 40-byte slot and the
properties' length in the size checks), about 6 ns more for each publish through the router,
and 2 to 8 ns more for the client's `PublishAsync` at QoS 0. The codec and the client's receive
did not move. The figures and what was done to bring them down are in
[the report](../bench/2026-12-publish-properties.md).

## 6. Decided by the owner

1. **A waiting delivery's slot grows from 32 bytes to 40** (2026-12-03), the first of the two in
   section 4.
2. **The router sends the properties on, unaltered, with what is left of the lifetime, and
   keeps a retained message's properties,** all in #38 (2026-12-03).
3. **A header larger than 64 KiB is allowed,** and the bound in design 6.8 and `ServerLimits` is
   amended (2026-12-03).
4. **The client takes `in MqttPublishProperties` and `TimeSpan? expiresIn`** (2026-12-03), not
   the owned type.

## 7. Proposed by Claude (owner to check)

1. **The names:** `MqttPayloadFormat` and its two values, `MqttPublishProperties`,
   `MqttMessageProperties`, `MqttUserPropertyEnumerator`, `MqttUtf8UserProperty`, `CopyFrom`,
   `Create`, `expiresIn`.
2. **`MqttMessageProperties` is a `readonly struct` that wraps one array,** as `MqttTopic` is,
   not a class: one allocation in place of two, and its default value holds none, with no
   `null` to check.
3. **The byte values read as spans, and two methods make strings,** as `Topic` and `GetTopic()`
   do. No `GetCorrelationData()`, `HasCorrelationData` or list of user properties: adding them
   later breaks nothing.
4. **A live publish with a Message Expiry Interval of 0 is not sent on.** `TrySend` answers
   `Expired` for a lifetime of zero, and `Retain` removes for it (retained design, section 7,
   point 16), so the router is consistent with both. MQTT does not say what 0 means in a
   PUBLISH; what MQTTnet's broker does is to be checked, and written here, before the code.
   Checked: MQTTnet takes 0 as "no lifetime". Its formatter writes no Message Expiry Interval
   for 0 and reads a missing one as 0, so a message that says 0 would live for ever there. The
   router drops it, as `TrySend` does, rather than send on a message that has expired; the
   owner chose this on 2026-12-03.
5. **`Retain(MqttTopic, …)` changes shape** rather than gaining one more overload: it has not
   shipped.
6. **The router gains `Publish(MqttTopic, …, expiresIn, properties, except)`;** `PublishFrom`
   gains nothing, since it is for a client's publish, which carries its own.
7. **The properties are copied once, beside the payload,** and not given their own place in
   the payload's array: two arrays, the second only for a publish that has properties.
8. **No check that a payload marked UTF-8 is UTF-8,** on either side (section 2).
9. **The client's scratch buffer is 256 bytes on the stack.** The measurement (section 10)
   decides whether writing the properties straight into the packet is worth a second walk of
   the values. Replaced in review (section 11): the properties are written straight into the
   packet, with no scratch buffer and no second walk, since their measured size gives where
   they go.
10. **The test host and the sample need no change of code:** `ExactTopicHandler` and
    `GroupChat` call `Retain` and `PublishFrom`, which now send the properties on. Their remarks
    change.

## 8. What changes in the design

In the same pull request:

- [The design](2026-11-19-mqttwire-design.md):
  - Section 3: the properties of a PUBLISH are no longer "ignored".
  - Section 6.2: the new `TrySend` overload; `MqttMessageProperties`; `MqttPublish`'s new
    members; the router's new members.
  - Section 6.3: `MqttPublishProperties`, the new `PublishAsync` and `TryPublish` overloads, and
    `MqttPublish`'s new members in the client's row.
  - Section 6.4: the codec writes properties, with a property length of one to four bytes.
  - Section 6.6, "Sending": the charge includes the properties; a waiting slot is 40 bytes.
  - Section 6.7: the PUBLISH rows: the five properties are passed to the host and the client's
    handler, and sent on by the router; the Message Expiry Interval is sent on live.
  - Section 6.8: the header buffer can pass 64 KiB, bounded by `MaxOutgoingBytes`; the table's
    "32 bytes each … 32 KiB" becomes "40 bytes each … 40 KiB".
  - Section 6.9: the client writes the properties and the lifetime of a publish.
  - Section 6.13 and 6.14: the tests of section 9 and the measurement of section 10.
- [The router's design](2026-12-01-topic-router-design.md) and
  [the retained messages' design](2026-12-01-retained-messages-design.md): a line under each
  status that the sections named at the top are amended here. Their text stays as it was
  approved. The remark on `Retain(in MqttPublish)` that "the lifetime that is left is not sent
  on" is wrong since #37's review, and is corrected.

`docs/mqtt-support.md`: at a glance; section 5, the PUBLISH rows, "Everything else the server
writes" and the client's "own publishes … carry no properties"; section 6, that the topic and
the properties share the 5,120 bytes above the payload limit; section 8, the item on the
properties of a PUBLISH goes. `docs/roadmap.md`: #38 moves into 0.1.0-preview.6. `README.md`: a
request and its answer, on the server and the client. `CHANGELOG.md`: entries for `MqttWire` and
`MqttWire.Server` under `0.1.0-preview.6`, whose tag is not pushed; the change of what the router
sends, and that the properties count against `MaxOutgoingBytes` and `MaxRetainedBytes`, under
"Changed". The remarks on `ServerLimits.MaxTopicBytes`, `PendingDelivery`, and those of
`MqttTopicRouter` that say a publish is sent on without its lifetime.

## 9. Tests

Unit tests over the in-memory link, and byte sequences written by hand from the standard.

The codec:

- `PublishCodecTests`: each property's bytes, alone and all together, behind a Message Expiry
  Interval and without; the property length at 127 and 128 bytes and at 16,383 and 16,384; what
  is measured is what is written; what is written decodes to the same; MQTTnet's formatter reads
  the same values. Every existing test of a PUBLISH without properties passes unchanged.
- `PropertyBlockTests`: the copy that is sent on leaves out the Message Expiry Interval, the
  Subscription Identifier and the Topic Alias, wherever they lie, and keeps the order of the
  rest; the rebuilt block reads the same as the one it came from.
- `PublishPropertiesWriterTests` (new): each check throws `ArgumentException` and writes
  nothing; the bytes of each property; a Content Type of `""` is written, one of `null` is not.
- `AllocationTests`: encoding a PUBLISH with properties allocates nothing.

The client:

- `ReceiveTests`: the handler reads each property; none reads empty or `null`; user properties
  with a repeated name come in order.
- `PublishTests`: `PublishAsync` and `TryPublish` write the properties and the lifetime; a
  lifetime under a second is written as 1, and zero or less throws; `PacketTooLarge` counts the
  properties; a bad property throws, sends nothing and uses no packet identifier; the default
  writes the bytes of today.
- `ReconnectingClientTests`: the checks hold when not connected; the call is passed on when
  connected.
- `ClientAllocationTests`: a publish with properties at QoS 0 and at QoS 1 allocates nothing; a
  receive that reads every property allocates nothing.

The server:

- `PacketTests`: `Publish_IgnoredProperties_AreValidatedAndWithoutEffect` becomes its opposite:
  every property reaches `OnPublish` (the recording handler writes them); the form checks stay.
- `SendTests`: the properties are written behind the lifetime and without it; they count until
  the write ends, and no more when an expired delivery is dropped; they make a message
  `TooLarge` against `MaxOutgoingBytes` and against the client's Maximum Packet Size; a large
  payload is written in pieces behind them; a header over 64 KiB is written whole; the default
  writes the bytes of today, at once and after waiting.
- `MessagePropertiesTests` (new): `Create` and `CopyFrom` read back; nothing set and a publish
  without properties give the default value; a value is shared by threads unchanged.
- `BufferCapacityTests`: a waiting slot is 40 bytes.
- `ServerAllocationTests`: `TrySend` with properties allocates nothing, written at once and after
  waiting; a receive whose host reads every property allocates nothing; `PublishFrom` of a publish
  with properties allocates the payload's copy and the properties' copy, and no more; a retained
  publish with properties that repeats the kept message allocates nothing.
- `TopicRouterTests`: every subscriber is written the properties unaltered, and the one array
  is shared; the lifetime that is left is written to a subscriber, and a delivery that waits past
  it is dropped; a lifetime of 0 is not sent; the new `Publish` overload.
- `TopicRouterRetainedTests`: a later subscriber is written the properties; other properties are
  `Stored`, the same are `Unchanged`; the properties count against `MaxRetainedBytes` and can make
  the store `Full`; `MqttRetainedMessage.Properties`; a message stored with properties is loaded
  by `Retain(MqttTopic, …)` into a second router and written the same.
- `TopicRouterStressTests`: one properties value sent by several threads.
- `IdleCostTests`: what an idle connection costs does not move.

Interop, through `ExactTopicHandler`:

- `ServerInteropTests` (MQTTnet publishes, MqttWire's server and router, MQTTnet subscribes): each
  property arrives unaltered, user properties in order; the lifetime arrives counted down; a
  retained message arrives with its properties.
- `ClientInteropTests`: MqttWire's client publishes with properties to MQTTnet's broker and reads
  those a MQTTnet client sends.
- `ClientServerInteropTests`: a request and its answer, with Response Topic and Correlation Data,
  between two MqttWire clients through the server.
- `tests/interop-js`: the same three with MQTT.js.

## 10. Measurement

BenchmarkDotNet with `[MemoryDiagnoser]`, before and after, on both runtimes, in one session:

- the server's delivery encoding (`DeliveryEncodingBenchmarks`) and the codec's
  (`CodecBenchmarks`): without properties they must not move beyond what two runs differ by;
  with properties, a new case each;
- the client's publish and receive (`ClientBenchmarks`, `UnreadPublishBenchmarks`): without
  properties they must not move; with properties, a new case each, which decides point 9 of
  section 7;
- the router's publish to 1, 10 and 100 subscribers (`RouterBenchmarks`), with and without
  properties;
- a retained publish that repeats and one that changes, with properties
  (`RetainedPublishBenchmarks`);
- the send path behind a held write, before and after the 40-byte slot
  (`HeldWriteBenchmarks`). Settled while it was built: this is a BenchmarkDotNet benchmark and
  not a run of `bench/MqttWire.Probe`, which measures only the client. A server connection's
  link holds one write, `TrySend` sends a batch behind it, and the link then lets it go, so
  that every message but the first waits in a slot and is encoded when the queue drains. It
  sends a batch of 64, whose queue the server's pool keeps, and a batch of 100, whose queue
  of 128 slots it does not keep, so that one pays for its slots each time. The "before" was
  measured with the same file copied into a worktree of the commit before the change.

The report, `docs/bench/2026-12-publish-properties.md`, names the commits, the machine, the
method and the run counts, and keeps every number it relies on.

Settled while it was built (2026-12-04): the paths without properties moved, and the owner
accepted what is left (section 5.7). Point 9 of section 7 stood at first: `TryPublishWithProperties`
allocates nothing with the 256-byte scratch buffer on the stack. The review replaced it
(section 11): the 106-byte case of the report missed the pooled case, where 65,535 bytes of
Correlation Data were encoded into a second rented buffer and copied.

## 11. Changed in review (2026-12-04)

The review of the pull request found seven things; each is changed here, in the code, and in
the tests, and the report measures them.

1. **One deadline for the router's fan-out** (section 5.4). Each subscriber was handed the
   publish's whole interval, counted from its own turn, so a write that held the router up gave
   the subscribers after it a lifetime of their own: with two subscribers and 5 seconds, a first
   write that took 6 left the second written all 5, and `Publish` answered 2. The router now
   starts the lifetime once (`FanOutLifetime`), hands each subscriber what is left of it, and
   stops when it has passed. What has gone by is taken off in whole seconds, the unit of the
   interval and of a waiting delivery (`PendingDelivery.ExpiresAtSecond`), so a message sent on
   at once keeps all of its interval, and none is ever given more than a second beyond what is
   truly left. A publish without a lifetime reads no clock. One with a lifetime reads it once when
   the router starts and once for each subscriber, as it did before: the subscriber's connection
   reads its clock, and the lifetime uses that reading when it is the router's clock, as it is
   for a host whose router and server both keep `TimeProvider.System`. A first version that read
   the router's clock as well cost about 16 ns more for each subscriber, which the report shows.
2. **The header buffer's bound** (section 5.3, design 6.8 and its table). The memory contract
   said the header with properties was bounded by `MaxOutgoingBytes`; it is bounded by the
   delivery's charge plus 18 bytes of framing, and held in the next power of two. A test pins
   the boundary: a limit of 65,536, the topic `a/b`, an empty payload and 65,530 bytes of
   Correlation Data are taken, asked for at 65,545 bytes and held in 131,072.
3. **The client writes the properties into the packet** (section 5.5, section 7 point 9). A
   large block was encoded into a second rented buffer and copied into the packet.
4. **The readers of `MqttMessageProperties` walk once** (sections 5.2 and 5.6). Each rebuilt
   the presence mask with a walk over every property and then searched: `PayloadFormat`, which
   `Create` writes first, paid for every user property behind it. They now search the bytes once
   and stop at the first match, and `UserProperties` reads the bytes directly.
5. **A client's publish with a lifetime is not walked three times on its way on** (section 5.6).
   Reading the interval, measuring what is sent on and copying it each walked the whole block.
   When the block holds the interval and none of the other two, the measure is a subtraction and
   the copy two copies around the interval, after a walk that stops at it; the retained store's
   check and comparison gain the same.
6. **The client gives back what it took when the properties are not the size measured**
   (section 5.5). They are measured before the publish takes its place and written after, from a
   span over the caller's array: a value changed in between overran the room, or left it part
   empty and the bytes waiting counted for good. The written size is now compared with the
   measured one in every build.
7. **The reconnecting client's publish without properties takes the client's own overload
   without them** (section 5.5), which measures none, as `MqttWireClient`'s does.
