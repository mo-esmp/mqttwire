# The part of MQTT 5 that MqttWire implements

This is the stated scope of MqttWire: what its server and its client do with every packet and
property of MQTT 5, the limits and deadlines they hold, and what is not implemented. It is kept
in step with the code, so the copy at a release's tag (`v0.1.0-preview.4`, say) is the scope of
that release. A difference between this document and what MqttWire does on the wire is a bug in
one of the two; please report it.

MqttWire speaks **MQTT 5.0 over WebSockets only**: binary messages, WebSocket sub-protocol
`mqtt`. A request to the server's endpoint that does not ask for that sub-protocol is answered
with HTTP 400, and a text message closes the WebSocket with status 1003. The client does the
same from its side: a server that does not answer with the sub-protocol `mqtt` is closed with
status 1002 and the connect fails, and a text message closes the WebSocket with status 1003. A
write that begins after that close has started is dropped; a write that had already begun may
still complete, and then follows the close frame.

**MQTT packets and WebSocket messages are not the same thing.** Both sides read the incoming
messages as one stream of bytes: a packet may span messages, and a message may hold several
packets. What each side writes:

- **The server** writes acknowledgements that wait together as one message, and a PUBLISH whose
  packet is over 16,384 bytes as several messages: its header, then its payload in pieces of at
  most 65,536 bytes. A client must not assume one packet per message.
- **The client** writes the answers it owes (PUBACK, PUBREC, PUBREL, PUBCOMP) that wait
  together as one message: when it has read all that has arrived, and at the latest before it
  handles the sixteenth packet after the oldest of them. Every other packet goes in a message
  of its own. `0.1.0-preview.1` wrote one packet per message. A server must not assume one
  packet per message either.

After a refusing CONNACK or a DISCONNECT, the WebSocket is closed with status 1000.

The server is a connection server, not a broker: it handles the protocol for each connection
and leaves who may connect, what a subscription means and where a message goes to the host's
handler. Where this document says "the host", that handler decides.

## 1. At a glance

| | |
|---|---|
| Protocol | MQTT 5.0. A CONNECT for another version is refused with `0x84`. |
| Transport | WebSockets, on ASP.NET Core (server) and `ClientWebSocket` (client). No raw TCP. |
| Frameworks | .NET 10 and .NET 11. Each package carries a build for each, from the same source: everything in this document holds on both. `0.1.0-preview.2` and earlier were built for .NET 10 only. |
| QoS | 0, 1 and 2, in both directions, as complete exchanges inside one connection. |
| Sessions | Off by default: every connection starts with nothing, a client that asks for a session is answered Session Expiry Interval 0 and Session Present 0, and nothing is sent a second time. With `MaxSessionExpiryInterval` set, the server keeps the session of a client that asks for one while it is away, in memory and within the outgoing limits: the host's connection object, the deliveries in flight and the messages the host sends meanwhile. A client that comes back with Clean Start 0 before it expires gets Session Present 1 and what was in flight again (section 4). The client keeps its side in an `MqttClientSession`. |
| Subscriptions | Passed to the host, filter by filter, each with the QoS and the options the client asked for. The server keeps no subscription table and matches no wildcard. A host can keep its subscriptions in `MqttTopicRouter`, an optional table for exact topics that sends each publish to a topic's subscribers; the server does not use it. |
| Shared subscriptions | Passed to the host like any other filter. `MqttTopicRouter` keeps them, for exact topics, when the host turns them on (`SharedSubscriptions`): each message to a topic goes to one member of each group, while its plain subscribers get theirs (section 3). |
| Subscription identifiers | Off by default: the server announces that it supports none and refuses a SUBSCRIBE that carries one. With `SubscriptionIdentifiers` on, it passes the identifier of a SUBSCRIBE to the host with each filter's options, and writes the one identifier the host gives a delivery (`TrySend`); `MqttTopicRouter` keeps each subscription's and sends it with the subscription's messages, live, retained and shared. The client subscribes with one and reads every identifier of a message it receives (sections 3 and 5). |
| Retained messages | Not stored by the server. It passes the retain flag and the properties of a publish, its Message Expiry Interval among them, and the retain options of a subscription, to the host, and writes the retain flag, the lifetime and the properties the host gives a message. `MqttTopicRouter` keeps one retained message for a topic for a host that wants it: in memory, within limits, no longer than the message's lifetime, and sent to a subscriber as its Retain Handling says (section 3). With a store the host implements (`IMqttRetainedMessageStore`), the router loads them at start and writes their changes in the background, so that they outlive the process; a crash loses the changes not yet saved. |
| Properties of a PUBLISH | Read by the host and the client's handler, written by the host (`TrySend`) and the client (`PublishAsync`, `TryPublish`), and sent on, unaltered, by `MqttTopicRouter`: the Message Expiry Interval, Payload Format Indicator, Content Type, Response Topic, Correlation Data and user properties (section 5). |
| Authentication | User name and password in CONNECT, checked by the host. Enhanced authentication (a challenge and response exchange with AUTH packets, MQTT 5, 4.12) at the connect, when the server's `EnhancedAuthentication` is on: the host runs the exchange, and MqttWire carries the method's name and the data. Off, the default, a CONNECT that names a method is refused. The client names a method and answers each challenge in a callback. Re-authentication on a live connection is not implemented (sections 3 and 8). |
| Not implemented | Will messages, topic aliases, re-authentication, more than one subscription identifier on a delivery, sessions that outlive the server's process, MQTT 3.x (section 8). |

## 2. Packets

| Packet | Server reads | Server writes | Client reads | Client writes |
|---|---|---|---|---|
| CONNECT | yes | | | yes |
| CONNACK | | yes | yes | |
| PUBLISH (QoS 0, 1, 2) | yes | yes | yes | yes |
| PUBACK, PUBREC, PUBREL, PUBCOMP | yes | yes | yes | yes |
| SUBSCRIBE | yes | | | yes |
| SUBACK | | yes | yes | |
| UNSUBSCRIBE | yes | | | yes |
| UNSUBACK | | yes | yes | |
| PINGREQ | yes | | | yes |
| PINGRESP | | yes | yes | |
| DISCONNECT | yes | yes | yes | yes |
| AUTH | reads `0x18` (continue authentication) during the exchange of a connect; anywhere else, recognised only to refuse it | writes `0x18` | reads `0x18` before the CONNACK | writes `0x18` |

Malformed input is answered with a reason code and the end of the connection, never with an
exception in the host.

## 3. What the server does with each packet

**The first packet** must be a complete CONNECT, within 10 seconds of the WebSocket being
accepted.

The checks run in the order of this table, and the first row that applies answers:

| CONNECT | Answer |
|---|---|
| The first packet is not a CONNECT, or its fixed header is malformed | No MQTT packet; the WebSocket is closed with status 1002. |
| Longer than 16,384 bytes | CONNACK `0x95` (packet too large). |
| The protocol name or version is not that of MQTT 5 | CONNACK `0x84` (unsupported protocol version). |
| Malformed, or holding something that is not allowed | CONNACK with the reason code of the fault: `0x81`, `0x82` (Authentication Data without an Authentication Method is one such), or `0x90` (topic name invalid) for a Will topic that is empty or holds a wildcard. |
| Carries an Authentication Method while `EnhancedAuthentication` is off, its default; or one that is empty or longer than 256 bytes | CONNACK `0x8C` (bad authentication method). |
| Carries a Will | CONNACK `0x87` (not authorized), "Will messages are not supported." |
| Maximum Packet Size below 4,096 | CONNACK `0x95`. |
| The client id is empty, longer than 256 bytes, or holds a control character (U+0001 to U+001F, U+007F to U+009F) or a line or paragraph separator (U+2028, U+2029) | CONNACK `0x85` (client identifier not valid). |
| The server is stopping | CONNACK `0x8B` (server shutting down); a new WebSocket request gets HTTP 503. |
| The host refuses | CONNACK with the host's reason code (`0x80` or above) and reason string. |
| The host does not answer within 10 seconds | CONNACK `0x88` (server unavailable). |
| The host answers with a challenge (`MqttConnectResult.Continue`), for a CONNECT that names an Authentication Method | AUTH `0x18` with the method and the host's data; the exchange below. |
| Accepted | CONNACK success with the properties of section 5. |

So a CONNECT with a Will and an Authentication Method gets `0x8C` while `EnhancedAuthentication`
is off, and one with an empty client id and a Maximum Packet Size of 100 gets `0x95`.

**Enhanced authentication.** With `EnhancedAuthentication` on, a CONNECT that names an
Authentication Method reaches the host with the method and the Authentication Data
(`MqttConnectRequest.AuthenticationMethod` and `AuthenticationData`). The host accepts, refuses
(`0x8C` for a method it does not know, `0x87`, or a code of its own) or sends a challenge. After
a challenge the server waits for one packet of the client's:

| The client sends | Answer |
|---|---|
| AUTH `0x18` with the CONNECT's Authentication Method | The host is asked again, with the AUTH's data. |
| AUTH with another reason code (`0x00`, `0x19`), with another method or with none | CONNACK `0x82` (protocol error). |
| DISCONNECT | The connection is closed; no CONNACK is sent. |
| Any other packet | CONNACK `0x82`. |
| A packet over 16,384 bytes | CONNACK `0x95`. |
| A malformed packet | CONNACK `0x81`. |
| Nothing, until 10 seconds have passed since the CONNECT | CONNACK `0x82`. |

The host may send at most 8 challenges for one connection, each with at most 2,048 bytes of
data; a ninth is the host's mistake and is refused with CONNACK `0x83`. The accepting CONNACK
names the method, and carries the host's last data when it gave some. Authentication Data that
is empty is not sent, and a packet without it reads as empty. The exchange ends before the
connection is admitted: a client is not connected, and can neither publish nor subscribe, until
the CONNACK. The method and the data are never logged.

**Re-authentication is not implemented:** an AUTH after the CONNACK, `0x19` included, ends the
connection with DISCONNECT `0x82`, and so does an AUTH from a client whose CONNECT named no
method.

A refusing CONNACK respects the Maximum Packet Size the CONNECT announced: its reason string is
left out when the packet would not fit, and when not even its five bytes fit, no MQTT packet is
written and the WebSocket is closed with status 1002. Two refusals cannot respect a limit,
because it is not known when they are written: the one for a CONNECT that is malformed, and
the one for a CONNECT over 16,384 bytes.

**One connection per client id.** A new connection with a client id that is in use takes the
old one over, when the host allows it: the old connection gets DISCONNECT `0x8E` (session taken
over). A client that comes back with Clean Start 0 to a session the server keeps resumes it
instead (section 4).

**After the CONNACK:**

| Packet | What the server does |
|---|---|
| PUBLISH, QoS 0 | Handed to the host. No answer. |
| PUBLISH, QoS 1 | Handed to the host. PUBACK: success, or the host's refusal. |
| PUBLISH, QoS 2 | Handed to the host once. PUBREC: success, or the host's refusal. A repeated identifier that is still remembered is answered with PUBREC success again and not handed on, whatever its DUP flag says. |
| PUBLISH above the server's highest QoS | DISCONNECT `0x9B` (QoS not supported). The CONNACK announced Maximum QoS 1 in that case. |
| PUBLISH with a payload over the server's limit | Refused with `0x97` (quota exceeded), "The message is too large.": a PUBACK at QoS 1, a failing PUBREC at QoS 2, nothing at QoS 0. The connection stays open. The host is not called. |
| PUBLISH too large to be read at all (below) | DISCONNECT `0x95` (packet too large). |
| PUBREL | PUBCOMP. For an identifier that is not remembered, PUBCOMP `0x92` (packet identifier not found). |
| PUBACK, PUBREC, PUBCOMP | They end, or move on, the exchange of a message the server sent (section 4). |
| SUBSCRIBE | The host is asked once per filter. SUBACK carries one reason code per filter, and the reason string of the host's first refusal. A grant is the lowest of what the host granted, what the client asked for and the server's highest QoS. A filter that is not a valid MQTT filter gets `0x8F` (topic filter invalid) without the host being asked. The subscription options (No Local, Retain As Published, Retain Handling) are passed to the host with the QoS of each filter and have no effect inside the server: what they mean is the host's to do. A Retain Handling of 3 and No Local on a `$share/` filter are protocol errors (`0x82`), as MQTT says. A host that keeps its subscriptions in `MqttTopicRouter` and passes the options on gets all three honoured: the topic's retained message is sent by the Retain Handling (always; only to a subscription that is new; never), with the retain flag 1 and possibly before the SUBACK, which MQTT allows (3.8.4); a forwarded message keeps its retain flag for a subscriber that asked for Retain As Published; and a publisher that asked for No Local does not get its own message back. With `MqttTopicRouterOptions.SharedSubscriptions` on, the router also keeps `$share/{ShareName}/{topic}` of an exact topic: the connection joins that group, and each message to the topic goes to one member of each group, picked by `SharedSubscriptionPolicy` (round-robin by default, the fewest bytes held, or at random), at the lower of its QoS and that member's grant, with that member's Retain As Published; no retained message is sent for a shared subscription (3.8.4). A member that cannot take the message (ended, evicted, too large) is passed over for the next; members whose client is away are tried after the connected ones; a message no member takes is counted in `SharedMessagesDropped`. A connection subscribed to a topic plainly and through groups gets one copy for each subscription (MQTT 4.8.2). With the option off, its default, the router refuses a `$share/` filter, and a host answers as it chooses, `0x9E` for one that offers none. A Subscription Identifier in the SUBSCRIBE ends the connection with DISCONNECT `0xA1` while `SubscriptionIdentifiers` is off, its default. With it on, the host gets the identifier in the options of every filter of the packet (`MqttSubscribeOptions.SubscriptionIdentifier`, 0 for a SUBSCRIBE without one), and it is the host's to send it with every message it delivers because of that subscription, and to replace or clear it when the client subscribes again (MQTT 5, 3.8.4). A host that passes the options to `MqttTopicRouter` gets that done: the router keeps the identifier with the subscription, at no cost in memory, and writes it into the subscription's messages, the retained message sent at the subscribe included, and for a member of a group the member's own. An identifier of 0 and a second identifier in one SUBSCRIBE are protocol errors (`0x82`), with the option on or off. |
| UNSUBSCRIBE | The host is told once per filter. UNSUBACK success. |
| PINGREQ | PINGRESP. |
| DISCONNECT | The connection is closed; no DISCONNECT is sent back. |
| A second CONNECT; AUTH; CONNACK, SUBACK, UNSUBACK, PINGRESP; the reserved type 0 | DISCONNECT `0x82` (protocol error). |
| A malformed packet | DISCONNECT `0x81` (malformed packet). |
| A PUBLISH whose topic holds `+` or `#` | DISCONNECT `0x90` (topic name invalid). |
| Any packet other than PUBLISH over 16,384 bytes | DISCONNECT `0x95` (packet too large). |

Where MQTT names a more specific reason code than `0x81` or `0x82`, that one is used.

**How large a PUBLISH may be.** The server judges a PUBLISH from its Remaining Length, which
covers the topic, the packet identifier, the properties and the payload, in this order:

1. **Up to the payload limit plus 5,120 bytes: read whole,** then judged exactly. A payload
   over the limit is refused with `0x97`; anything else goes to the host. The 5,120 bytes are
   room for the topic and the properties together: a client that sends large properties has that
   much less room for its topic.
2. **Above that, up to 16 times the payload limit: skipped.** The packet is not buffered; it is
   discarded as it arrives, and then refused with `0x97` like the first.
3. **Above both: DISCONNECT `0x95`.**

The first step comes first whatever the limit is. So a connection can make the server buffer a
PUBLISH of up to the payload limit plus 5,120 bytes, however small the limit: with a limit of 1
byte, a PUBLISH with a 20-byte topic and a 1-byte payload is read and accepted. And with a
limit below 342 bytes there is no second step, because 16 times the limit is then less than
the limit plus 5,120.

**Reason codes the server sends on its own account,** besides those above:

| Code | When |
|---|---|
| `0x83` implementation specific error | The host's handler threw. |
| `0x8B` server shutting down | The host is stopping. |
| `0x8D` keep alive timeout | No packet from the client for 1.5 times the keep-alive. |
| `0x93` receive maximum exceeded | The client has more than 256 publishes at QoS 1 or 2 unanswered. |
| `0x94` topic alias invalid | A PUBLISH carries a Topic Alias. |
| `0x95` packet too large | A message the host sends does not fit the client's Maximum Packet Size, or is over the outgoing byte limit. Also a SUBACK or UNSUBACK that would not fit the client's Maximum Packet Size: the connection ends before the host is asked. |
| `0x97` quota exceeded | The client has fallen too far behind: more messages or bytes wait for it than the outgoing limits allow, or more than 1,024 acknowledgements, or 65,536 bytes of them. |
| `0xA1` subscription identifiers not supported | A SUBSCRIBE carries a Subscription Identifier while `SubscriptionIdentifiers` is off, its default. |
| Any code the host chooses | The host closes a connection itself (`MqttWireConnection.Close`), with a reason code and a reason string of its own. |

When a write to the client is already in progress as the server decides to end a connection,
the link is aborted and no DISCONNECT is sent: a socket that is not taking data is not asked to
carry its own notice.

## 4. QoS

All three levels work in both directions. The connecting client chooses the QoS of what it
publishes; the host chooses the QoS of what it sends. The server's `MaxQoS` option (1 or 2) caps
both.

- **The exchanges are complete and standard.** Without a session they live inside one
  connection and add no guarantee across reconnects: a message is never sent a second time. With
  a session they survive a reconnect (below).
- **From the client, QoS 2:** the identifier is remembered from PUBREC until PUBREL. A publish
  the host refuses is answered with a failing PUBREC and is not remembered.
- **To the client, QoS 1 and 2:** the server honours the client's Receive Maximum, at most 256.
  A message that has to wait for a free place counts towards the outgoing limits.
- **Acknowledgements the server does not expect:** one for an unknown identifier is ignored,
  except that an unknown PUBREC without a failure code is answered with PUBREL `0x92`. One of
  the wrong kind for a known identifier is a protocol error (`0x82`).
- **A phase of an exchange that the client does not complete within 30 seconds** ends the
  connection with `0x82`.
- **A message the server did not take is held nowhere.** Every answer of `TrySend` other than
  `Taken` means that the connection keeps nothing of the message, also when the encoding of the
  PUBLISH throws on a connection with a session: its exchange record is taken back, so the
  message is not sent when the client resumes. `MqttTopicRouter` relies on it to try another
  member of a group.
- **A message a member of a group took stays with that member.** At QoS 2 the exchange is
  completed with it after a resume; a negative PUBACK or PUBREC discards the message, as MQTT
  says (4.8.2). At QoS 1, a message the member had not acknowledged when its session ends is not
  sent to another member, where MQTT says it SHOULD be (section 8).
- **Unsubscribing does not cancel a message the server has already taken from the host.**
  `TrySend` answering `Taken` means accepted, not delivered: the message is written when the
  socket allows, also after an UNSUBSCRIBE, and it is dropped if the connection closes or is
  evicted first. It is not a delivery receipt.

The client (`MqttWireClient`) follows the same rules from its side: it announces a Receive
Maximum of 1,024, honours the server's (a publish past it fails at once with
`ReceiveMaximumReached` and is not sent), never has more than 1,024 publishes in flight, and
treats the connection as lost when an acknowledgement is outstanding for longer than twice the
keep-alive interval. That holds for a publish made with `TryPublish` as for one made with
`PublishAsync`: the packets are the same, and `TryPublish` only keeps nothing through which the
caller could be told how the exchange ended, so a refusal in a PUBACK or PUBREC is not reported.

**Sessions** (off unless `MaxSessionExpiryInterval` is set;
[the design](specs/2026-12-09-sessions-design.md)):

- **What is kept.** A client that connects with a Session Expiry Interval over 0 gets a session,
  its interval capped to `MaxSessionExpiryInterval`. When its link ends for a reason of the
  client's or the network's (the connection lost, a DISCONNECT, a deadline, a malformed packet, a
  protocol error), the session is kept for the interval: the host's `MqttWireConnection` stays
  the same object with its subscriptions, `TrySend` to it parks the message and answers `Taken`,
  and no `OnClosed` is called. All QoS are parked, QoS 0 too.
- **Resumption.** A client that comes back with Clean Start 0 gets CONNACK Session Present 1,
  then a PUBREL for each delivery past its PUBREC, then each delivery that had no acknowledgement
  again, with DUP 1 and its packet identifier, within the client's new Receive Maximum, then the
  messages parked while it was away, in order. A client that comes back with a smaller Maximum
  Packet Size is not sent the parked messages and deliveries in flight that are too large for it:
  they are dropped, as MQTT 5 3.1.2.25 asks, and the host is not told. The new connection's `SessionPresent` is true in
  `OnAdmit`; `OnClosed(SessionResumed)` is called for it once it carries the session. A client
  that comes back while its old link is still open has that link closed with `0x8E`, and resumes
  once it has ended.
- **What ends a session**, with the reason `OnClosed` gives the host's connection: Clean Start 1
  (`TakenOver`); its interval passing while the client is away (`SessionExpired`, up to one
  sweep late, but a CONNECT for its client id after its interval never resumes it); the host's `Close` (`ClosedByHost`); a parked message that would pass
  `MaxOutgoingMessages` or `MaxOutgoingBytes`, which count the deliveries in flight it keeps
  while the client is away (`OutgoingLimitPassed`; `TrySend` answers `Evicted`), and a link that
  ends holding more than they allow, its deliveries in flight counted (`OutgoingLimitPassed`), or that is too
  large for the client's last Maximum Packet Size (`MessageTooLargeToSend`; `TooLarge`); a
  DISCONNECT with Session Expiry Interval 0 (`ClientDisconnected`); every other end of a link
  that is the host's or the server's; and the server's stop (`ServerStopping`).
- **Across the server,** an away session counts in `MaxConnections`; what it parks is outside
  `MaxTotalOutgoingBytes`, and joins it when its client comes back.

The client takes part with `MqttWireClientOptions.Session`, an `MqttClientSession` that asks for
its interval, with Clean Start 1 the first time and 0 after. It keeps a copy of each QoS 1 and 2
publish until its PUBACK or PUBREC, and the identifier of each released one until its PUBCOMP; on
Session Present 1 it sends those PUBRELs and those publishes again, with DUP 1, before
`ConnectAsync` completes. Those past the server's new Receive Maximum, or past the 1 MiB of
publishes waiting to be written, wait, and are sent as acknowledgements free places and writes
end; a new publish meanwhile gets `SendQueueFull`. One larger than the server's new Maximum
Packet Size is dropped. A QoS 2
publish it received and had no PUBREL for is not handed to the application again. One client
holds a session at a time. The reconnecting client's `SessionExpiryInterval` gives it one session
for its lifetime; on Session Present 1 it subscribes again only when the session's last
re-subscribe did not complete, and unsubscribes what the application unsubscribed while away or
had no UNSUBACK for.

## 5. Properties

"Ignored" means: checked for form, then without effect, which MQTT 5 allows for that property.
An ignored property must still be one that is allowed in its packet, appear no more often than
it may, and hold a value of the right type; otherwise the packet is malformed (`0x81`). A value
that is of the right type but not allowed, such as a Payload Format Indicator of 2 or a Response
Topic with a wildcard, is a protocol error (`0x82`).

**Which error is which:**

- **Malformed packet (`0x81`):** the bytes do not form a valid packet. A length that runs past
  the packet, a bad variable-length integer, invalid UTF-8, wrong reserved flags, an unknown
  property, a property in a packet it does not belong to, a once-only property twice (except a
  second Subscription Identifier in a SUBSCRIBE, which MQTT names a protocol error).
- **Protocol error (`0x82`):** the packet is well formed, but not allowed now or with that
  value. A second CONNECT, an acknowledgement of the wrong kind, Receive Maximum 0, Maximum
  Packet Size 0, a Subscription Identifier in a client's PUBLISH, a Subscription Identifier of 0
  or a second one in a SUBSCRIBE, a packet identifier of 0, an AUTH packet outside the exchange
  of a connect, and, inside it, an AUTH with another reason code than `0x18` or another
  Authentication Method than the CONNECT's.

**CONNECT, read by the server**

| Property | Treatment |
|---|---|
| Session Expiry Interval | Passed to the host (`MqttConnectRequest.SessionExpiryInterval`). Without sessions, overridden: when the client asks for more than 0, the CONNACK carries Session Expiry Interval 0. With them, honoured up to `MaxSessionExpiryInterval`, and the CONNACK says the interval the server uses when it differs from what the client asked. |
| Clean Start flag | Passed to the host (`MqttConnectRequest.CleanStart`). With sessions, 0 resumes the client's session and 1 ends it; without, it changes nothing. |
| Receive Maximum | Honoured for what the server sends at QoS 1 and 2, up to 256. 0 is a protocol error. |
| Maximum Packet Size | Honoured for everything the server sends, the refusing CONNACK included. 0 is a protocol error; less than 4,096 is refused. |
| Topic Alias Maximum | Ignored: the server never uses aliases. |
| Request Response Information | Ignored. |
| Request Problem Information | Honoured. When it is 0, PUBACK, PUBREC, PUBREL, PUBCOMP, SUBACK and UNSUBACK carry their reason code but no reason string. |
| User Property | Passed to the host. |
| Authentication Method, Authentication Data | With `EnhancedAuthentication` off, refused: CONNACK `0x8C`. With it on, passed to the host (section 3). A method that is empty or longer than 256 bytes is refused with `0x8C` either way; data without a method is a protocol error (`0x82`). |
| Will flag and Will properties | Refused: CONNACK `0x87`. |

**PUBLISH, SUBSCRIBE, UNSUBSCRIBE and DISCONNECT, read by the server**

| Property | Treatment |
|---|---|
| Message Expiry Interval (in a PUBLISH) | Passed to the host with the publish, and by the client to its message handler (`MqttPublish.MessageExpiryInterval`). The server does nothing with it itself. `MqttTopicRouter` keeps a retained message no longer than it says, and sends a publish on, live or retained, with what is left of it, counted once for all the subscribers of a live publish: none is sent it once it has passed; a live publish whose interval is 0 has expired and is sent to nobody. |
| Payload Format Indicator, Content Type, Response Topic, Correlation Data, User Property (in a PUBLISH) | Passed to the host with the publish, and by the client to its message handler (`MqttPublish`). The server does nothing with them itself; it does not check that a payload marked UTF-8 is UTF-8, which MQTT allows. `MqttTopicRouter` sends them on, unaltered, live and retained. |
| Topic Alias | Refused: DISCONNECT `0x94`. A Topic Alias of 0 is a protocol error (`0x82`). |
| Subscription Identifier in a PUBLISH | From a client, a protocol error (`0x82`). The client reads every one of a PUBLISH it receives, in order (`MqttPublish.SubscriptionIdentifiers`). |
| Subscription Identifier in a SUBSCRIBE | With `SubscriptionIdentifiers` off, refused: DISCONNECT `0xA1`. With it on, passed to the host with every filter of the packet. A Subscription Identifier of 0, and a second one in the packet, are protocol errors (`0x82`) either way. |
| Session Expiry Interval (in a DISCONNECT) | For a connection with a session, 0 ends the session with the connection, and more keeps it, capped as in the CONNECT. More than 0 after a CONNECT that asked for 0 is a protocol error (`0x82`), with or without sessions. |
| User Property, Reason String (in the other packets) | Ignored. |

**CONNACK, written by the server**

| Property | When |
|---|---|
| Session Present | 1 when the connection resumed a session; 0 otherwise. |
| Receive Maximum | Always 256. |
| Subscription Identifiers Available | Always: 0, or 1 when the server's `SubscriptionIdentifiers` is on. |
| User Property | The ones the host returned, at most 1,024 bytes. |
| Maximum QoS | 1, only when the server's `MaxQoS` is 1. |
| Session Expiry Interval | Without sessions, 0, only when the client asked for more. With them, the interval the server uses, only when it differs from what the client asked. |
| Authentication Method, Authentication Data | Only for a CONNECT that named a method and that the host accepted: the method, and the host's last data when it gave some, at most 2,048 bytes. |
| Server Keep Alive | 60, only when the client asked for none or for more than 60 seconds. |
| Reason String | On a refusal, when there is one. A refusing CONNACK carries nothing else. |

Maximum Packet Size, Retain Available, Wildcard Subscription Available and Shared Subscription
Available are not announced. What a host does with a large or a retained publish, or with a
wildcard or shared filter, is its own answer in the acknowledgement: absent, Shared Subscription
Available means available, and a host that offers none refuses a `$share/` filter in the SUBACK
(`0x9E`).

**Everything else the server writes.** A message to a client is a PUBLISH with the host's
topic, payload and QoS. It has no property, except those the host asks for: a message handed over
with a lifetime (`TrySend` with `expiresIn`, which `MqttTopicRouter` uses for a retained
message that has one) carries what is left of it as its Message Expiry Interval, in whole
seconds when the packet is written, and is dropped instead of written should it still wait,
behind another write or for the client's window, when its lifetime ends. Its retain flag is what
the host gave: 0 unless the host asked for it
(`TrySend` with `retain`), which `MqttTopicRouter` does for a topic's retained message and for
a subscriber that asked for Retain As Published. A message handed over with properties
(`TrySend` with an `MqttMessageProperties`, which `MqttTopicRouter` uses for a publish it sends
on) carries them, unaltered, behind the Message Expiry Interval; they count against
`MaxOutgoingBytes` and in the packet's size, and its user properties are never left out to make
it fit. A message handed over with a Subscription Identifier (`TrySend` with
`subscriptionIdentifier`, which `MqttTopicRouter` uses for a subscription that has one) carries
that one identifier, behind the Message Expiry Interval and before the other properties; its 2
to 5 bytes count as the properties do. The server writes the identifier it is given, whatever
`SubscriptionIdentifiers` says, and a message that is sent again after a reconnect keeps the
identifier it was first sent with (MQTT 5, 3.8.4). A host with its own routing whose client
holds several subscriptions that match one message sends one copy for each, each with its
identifier and at its QoS (MQTT-3.3.4-5): one delivery carries one identifier. The header of a
message with properties or an identifier is encoded into a buffer of its own size, which may pass
64 KiB: its topic and its properties, and up to 18 bytes of framing. Acknowledgements and
DISCONNECT carry a reason code and, for a refusal, a Reason String of at most 256 bytes.

**CONNECT, written by the client**

| Field or property | Value |
|---|---|
| Clean Start | 1, or 0 when the client has a session that has connected before. |
| Keep Alive | The `KeepAlive` option, 1 to 65,535 seconds; 15 by default. |
| Receive Maximum | 1,024. |
| Maximum Packet Size | The `MaxIncomingPacketBytes` option, 4,096 to 268,435,460; 1 MiB by default. |
| Client id, user name, password | From the options. |
| Session Expiry Interval | The session's interval, when the client has a session; otherwise not sent. |
| Authentication Method, Authentication Data | The `AuthenticationMethod` and `AuthenticationData` options; without a method, neither is sent. The data is at most 65,535 bytes. |
| Will, user properties | Never sent. |

**CONNACK, read by the client**

| Property | Treatment |
|---|---|
| Session Present | Must be 0 unless the client asked to resume a session; otherwise the client ends the connection with DISCONNECT `0x82`. With a session, 1 resumes it and 0 clears it. |
| Reason String, User Property | Given to the caller in the connect result. |
| Server Keep Alive, Receive Maximum, Maximum Packet Size | Honoured. Maximum Packet Size limits every packet sent after the CONNACK: a publish, subscribe or unsubscribe over it fails with `PacketTooLarge` and is not sent. |
| Maximum QoS | Honoured: a publish above it fails at once and is not sent. |
| Subscription Identifiers Available | Honoured: when it is 0, a subscribe with a Subscription Identifier fails at once with `SubscriptionIdentifiersNotSupported` and is not sent. Absent means available. |
| Authentication Method, Authentication Data | Given to the caller in the connect result, for an acceptance and for a refusal. A client that named a method ends the connection with DISCONNECT `0x82` when an accepting CONNACK names another method or none (MQTT-4.12.0-5). |
| Everything else | Ignored. |

**Enhanced authentication in the client.** Until the CONNACK, a client whose options name an
`AuthenticationMethod` answers each AUTH `0x18` of the server that names the same method: the
`OnAuthenticate` callback is given the challenge's Authentication Data and returns the data of
the client's AUTH `0x18`, at most 65,535 bytes. An AUTH with another reason code or another
method ends the connect with DISCONNECT `0x82`; so does any AUTH for a client that named no
method, and any AUTH after the CONNACK. A challenge the application cannot answer (the callback
throws, returns too much, or there is none) ends the connect with DISCONNECT `0x83` and the
failure `AuthenticationFailed`. After a challenge the client handles the next packet only once
its answer is written: a server that sends challenges without waiting for the answers makes at
most one answer wait, and a CONNACK does not complete the connect before the answers are
written. The Authentication Data of an accepting CONNACK is handed to the `OnAuthenticated`
callback before the client is connected: when the callback returns `false` or throws, the
connect ends with DISCONNECT `0x83` and `AuthenticationFailed`, no session is resumed, and
nothing a session kept is sent. Both callbacks run on the read loop, and the connect's deadline
of 10 seconds does not interrupt them: `ConnectAsync` waits for a callback that does not return.

**What else the client does with what it reads.** A PUBLISH with a Topic Alias ends the
connection with DISCONNECT `0x94`; a packet over `MaxIncomingPacketBytes` with `0x95`, before
it is buffered; a QoS 1 or 2 publish while 1,024 QoS 2 publishes from the server wait for
their PUBREL with `0x93`. A repeat of a QoS 2 publish that waits for its PUBREL is answered with
PUBREC and not handed to the application again. A PUBLISH may carry any number of Subscription
Identifiers; the application reads them from `MqttPublish.SubscriptionIdentifiers`, in the order
they arrived. The client's unsubscriptions carry no properties, and its subscriptions one at
most: the Subscription Identifier the application gave (`SubscribeAsync` with
`subscriptionIdentifier`, from 1 to 268,435,455), which counts in the packet's size. The
reconnecting client remembers it with the filter's QoS and subscribes again with it. Its publishes carry the Message Expiry
Interval and the properties the application gives (`expiresIn` and `MqttPublishProperties`), and
none otherwise; they count in the packet's size. A publish never sets the retain flag, and a
SUBSCRIBE asks for one filter with a QoS and none of the subscription options.

**How the client ends a connection:**

| When | What it sends |
|---|---|
| The server's packet is malformed, or not allowed | DISCONNECT `0x81` or `0x82`. |
| The application's `OnMessage` throws | DISCONNECT `0x83`. |
| The application disposes the client | DISCONNECT `0x00`. |
| A timeout, or a failed read or write | Nothing: the link is aborted. |
| An acknowledgement or a PINGREQ it owes is over the server's Maximum Packet Size | Nothing: the link is aborted (reason `0x95`). |

## 6. Limits

**The server's options:**

| Option | Default | Range | Meaning |
|---|---|---|---|
| `MaxQoS` | 2 | 1 or 2 | The highest QoS accepted from clients and used towards them. |
| `MaxPublishPayloadBytes` | 65,536 | 1 to 16,777,216 | The largest payload a client may publish. |
| `MaxOutgoingMessages` | 1,000 | at least 1 | How many messages may wait for one client. |
| `MaxOutgoingBytes` | 1,048,576 | at least 65,536 | How many bytes may wait for one client: the topic, the properties, the Subscription Identifier and the payload of every message taken and not yet written, and the waiting acknowledgements. |
| `MaxConnections` | none | at least 1 | How many connections the server admits at once. |
| `MaxTotalOutgoingBytes` | none | at least `MaxOutgoingBytes` | How many bytes may wait for all clients together: what `MaxOutgoingBytes` counts for each, less the message being written. |
| `MaxSessionExpiryInterval` | 0 | 0 to 4,294,967,295 s, whole seconds | The longest a session is kept for a client that is away; 0 keeps none (section 4). |

A client that falls further behind than the two outgoing limits allow is disconnected.

A client that connects while the server holds `MaxConnections` connections is refused with
CONNACK `0x97` (quota exceeded) and the reason string "The server has reached its connection
limit.", after the host has accepted it and before `OnAdmit`, so that the refusal tells an
unauthenticated client nothing about which client ids are connected; a client whose client id belongs to one of those connections
takes its place and is never refused for the limit. When a message, or an acknowledgement, that
has to wait would take the bytes waiting for all clients past `MaxTotalOutgoingBytes`, the
connection that has the most waiting is disconnected with DISCONNECT `0x97`, and the next, until
there is room. A message written at once does not wait, and is not counted ([the design](specs/2026-12-07-limits-across-connections-design.md)).

**The server's fixed limits:**

| What | Limit |
|---|---|
| Receive Maximum announced to clients | 256 |
| Messages in flight to a client at QoS 1 and 2 | the client's Receive Maximum, at most 256 |
| Any packet other than PUBLISH | 16,384 bytes |
| An Authentication Method in a CONNECT | 1 to 256 bytes |
| The Authentication Data a host sends in a challenge or with the CONNACK | 2,048 bytes |
| Challenges of one enhanced authentication | 8 |
| A PUBLISH read whole into a buffer | a Remaining Length of up to the payload limit plus 5,120 bytes, however small the limit |
| A PUBLISH skipped unbuffered and refused with `0x97` | a Remaining Length above that, up to 16 times the payload limit |
| A PUBLISH that ends the connection with `0x95` | a Remaining Length above both |
| Client id | 1 to 256 bytes, no control character |
| Maximum Packet Size a client may announce | at least 4,096 |
| Keep-alive | what the client asks for, at most 60 seconds |
| Topic of a message the host sends | 65,526 bytes |
| Reason String the server sends | 256 bytes |
| User properties in a CONNACK | 1,024 bytes |
| Acknowledgements waiting to be written | 1,024 packets and 65,536 bytes; a client that lets more wait is disconnected with `0x97` |

**The limits of `MqttTopicRouter`'s retained messages** (`MqttTopicRouterOptions`), for a host
that uses the router:

| Option | Default | Allowed | What it limits |
|---|---|---|---|
| `MaxRetainedMessages` | 10,000 | 0 or more | How many topics have a retained message at once. 0 keeps none. |
| `MaxRetainedBytes` | 16,777,216 | 0 or more | The bytes the retained messages hold together: the topic, the payload and the properties of each. |

A retained publish that would pass either is not kept, and nothing is removed to make room for
it: the router answers "full", and a host refuses such a publish (`0x97`, quota exceeded, at
QoS 1 and 2; a QoS 0 publish is dropped) and sends it to nobody, so that a later subscriber is
not sent another message than the one the publisher was told is kept. A message whose lifetime
has passed is taken out when it is next looked at, and before the router answers "full". One
subscribe is sent at most 8 retained messages: the topic's, and those that replaced it while
the subscribe ran.

**The store of `MqttTopicRouter`'s retained messages** (`MqttTopicRouterOptions.RetainedMessageStore`),
for a host that sets one. None of these is an option:

| What | Limit |
|---|---|
| Records a load reads | `MaxRetainedMessages` + 256, expired ones included; past it the load fails and the storage is left as it is |
| Bytes a load keeps | Twice `MaxRetainedBytes`, the messages kept and the topics to be removed together; past it the load fails |
| Topics in one `SaveAsync` | 256; 256 / 2^n for a batch with a topic that failed n times in a row |
| Wait after a `SaveAsync` that failed | 1 second, then 2, 4 and so on up to 30; a call that succeeds resets it |
| A topic that fails alone | Held back and tried by itself, after 1 second, then 2, 4 and so on up to 30; the others go on being saved |
| Topics the storage holds | At most `MaxRetainedMessages` + 256 |
| Topics waiting to be saved | At most 2 × `MaxRetainedMessages` + 512 (20,512 by default), however long the storage is down |
| Messages while 256 removals or more wait | None is written until the removals are saved |

`StopRetainedAsync` makes every wait end at once, once, and waits for the `SaveAsync` in progress;
its token ends it. A message that expires while nobody asks for it stays in the storage until the
next load drops it.

**Shared subscriptions in `MqttTopicRouter`** (`MqttTopicRouterOptions`):

| Option | Default | Allowed | What it does |
|---|---|---|---|
| `SharedSubscriptions` | `false` | `true`, `false` | Whether `$share/{ShareName}/{topic}` of an exact topic is kept. Off, the router refuses it, as before. |
| `SharedSubscriptionPolicy` | `RoundRobin` | `RoundRobin`, `LeastQueued`, `Random` | How a group picks the member a message goes to. Another value is refused by the router's constructor. |

**The client's limits:**

| What | Limit |
|---|---|
| Largest packet accepted (`MaxIncomingPacketBytes`) | 1 MiB by default; 4,096 to 268,435,460 |
| Receive Maximum announced | 1,024 |
| Publishes in flight at QoS 1 and 2 | the server's Receive Maximum, at most 1,024; one more fails at once with `ReceiveMaximumReached` and is not sent |
| QoS 2 publishes from the server waiting for PUBREL | 1,024; a new QoS 1 or 2 publish beyond them ends the connection with `0x93` |
| Publish bytes waiting for a slow link | 1 MiB; a publish beyond it fails with `SendQueueFull`, except that one is always taken when nothing waits |
| Answers waiting to be written (PUBACK, PUBREC, PUBREL, PUBCOMP) | 4,096, checked after each batch of up to 16 is handed over, so at most 4,112 wait; once the count passes 4,096 the client stops reading until enough of them are written to bring it back to 4,096 or fewer |

## 7. Deadlines

The server measures every deadline on a monotonic clock and enforces them in one sweep that
runs every 2 seconds, so a deadline is acted on up to 2 seconds after it passes. The lengths are
fixed.

| Deadline | Length | What happens |
|---|---|---|
| Connect | 10 s from the WebSocket's acceptance to a complete CONNECT | The link is aborted. |
| Authentication | 10 s for the host to answer; for an enhanced authentication, 10 s from the CONNECT to the host's last answer, all challenges and all answers of the client's included | While the host is waited for: CONNACK `0x88`, then close. While the client's AUTH is waited for, or a challenge is being written: CONNACK `0x82`, then close; the link is aborted when the challenge is still being written. |
| Partial packet | 10 s from the start of a packet to its last byte | Close, `0x82`. |
| Keep-alive | 1.5 times the connection's keep-alive without a packet from the client | Close, `0x8D`. |
| Write | 15 s for one piece of at most 64 KiB to be taken by the network | The link is aborted. |
| Acknowledgement | 30 s for each phase of a QoS 1 or 2 exchange | Close, `0x82`. |
| Close | 2 s from the decision to close | The link is aborted. |
| Session expiry | The session's Session Expiry Interval, from the end of its link | The away session ends; `OnClosed(SessionExpired)`. |

**When the host stops,** a new WebSocket request gets HTTP 503, every connection is closed with
`0x8B` within the close deadline, every away session ends, and the server waits until all have
ended. Two exceptions:

- **A connection with a write in progress** is aborted and gets no `0x8B`, like every close
  that meets a write in progress.
- **A host whose `OnConnectAsync` blocks its calling thread and ignores its token** is not
  waited for. Two seconds after the token was cancelled the server aborts that connection's
  link, logs the call (event 22) and stops waiting for it. The stop then completes while the
  call is still running, and what only that call's return releases stays alive until then: the
  connection's slot, its request, and a read buffer if packets came behind the CONNECT.

**The client:**

| Deadline | Length | What happens |
|---|---|---|
| Connect | 10 s to open the WebSocket and receive the CONNACK, every challenge of an enhanced authentication and its answer included | The connect fails. |
| Keep-alive | The Server Keep Alive from the CONNACK when there is one, else `KeepAlive`. A PINGREQ is sent when nothing was sent for half the interval. | A PINGRESP that does not come within one interval ends the connection. |
| Acknowledgement | Twice the keep-alive interval for the oldest unanswered request | The connection is treated as lost. |
| Close | 2 s | The link is aborted. |

**When the CONNACK sets Server Keep Alive to 0,** the client sends no PINGREQ and has no ping
deadline. The acknowledgement deadline stays, at twice the client's own `KeepAlive`: with a
`KeepAlive` of 10 seconds, an unanswered publish at QoS 1 ends the connection after 20.

The reconnecting client (`MqttWireReconnectingClient`) makes a new connection for every
attempt. By default it waits 500 ms before the first retry and doubles the wait up to 15
seconds (`InitialDelay` and `MaxDelay`), each with a random part of ±20 %. It subscribes again
to what was subscribed through it, unless its session was resumed (`SessionExpiryInterval`,
Session Present 1); without a session it sends nothing a second time. It stops for good on
CONNACK `0x84`, `0x85`, `0x86`, `0x87`, `0x8A` and `0x8C`. It runs an enhanced authentication
again on every connection, with the method, the data and the callback of that attempt's
options; a challenge the application could not answer is a failed attempt, and is retried.

## 8. Not implemented

**Not planned:**

- **Sessions that outlive the server's process:** a session is kept in memory only.
- **Will messages.**
- **Topic aliases,** in either direction.
- **Re-authentication** (AUTH `0x19` on a live connection). Enhanced authentication at the
  connect is implemented (section 3).
- **MQTT 3.1 and 3.1.1.**
- **A raw TCP endpoint,** and WebSocket compression.

**Not in this version; each may come later, with a design of its own:**

- **Routing between clients in the server.** A host does it on top. `MqttTopicRouter` is the
  table and the fan-out for it, for exact topics: it keeps no filter with `+` or `#`, and a host
  that wants wildcards matches them itself. It keeps shared subscriptions of exact topics when
  the host turns them on; the server passes a `$share/` filter to the host like any other.
  `samples/GroupChat` shows a host that uses it.
- **Retained messages in the server itself.** `MqttTopicRouter` keeps them for a host that calls
  it, and saves them to the host's `IMqttRetainedMessageStore` when it has one; the server alone
  keeps none.
- **Retained messages from MqttWire's own client:** it never sets the retain flag of a publish
  and asks for no subscription option. It does hand on the retain flag and the Message Expiry
  Interval of what it receives.
- **More than one Subscription Identifier on one delivery.** `TrySend` takes one, and the router
  sends one copy of a message for each subscription that matched it. A host with its own
  routing does the same for a client whose overlapping filters have identifiers. The client
  already reads several from a server that sends them in one PUBLISH.
- **A limit on how fast clients connect,** which ASP.NET Core's rate limiter does on the
  endpoint.
- **A QoS 1 message sent to another member of a group** when the member that took it ends its
  session before it acknowledged it, which MQTT says a server SHOULD do (4.8.2): the router keeps
  nothing of a message it handed over, and the server has no hook that hands a session's
  unacknowledged messages to the host.

[The roadmap](roadmap.md) is where this is decided.

## 9. What it is tested against

Besides its own tests, which check the codec against byte sequences from the standard, MqttWire
is run against two independent MQTT 5 implementations. Their versions are pinned, and raising
one is a deliberate change.

| Implementation | Version | What is run |
|---|---|---|
| [MQTTnet](https://github.com/dotnet/MQTTnet) | 5.2.0.1603 | Its client against MqttWire's server, and MqttWire's client against its broker, over Kestrel. |
| [MQTT.js](https://github.com/mqttjs/MQTT.js) | 5.16.1 | Its client against MqttWire's server, in Node 24. |

Each at QoS 0, 1 and 2 in both directions, and with an enhanced authentication of one challenge
and its answer; MqttWire's client is also run against MqttWire's server. The tests are `tests/MqttWire.Interop.Tests` and `tests/interop-js`. Other clients and
brokers have not been tried.
