# Changelog

What changed in each release of the packages `MqttWire` and `MqttWire.Server`. The two always
carry the same version. Versions follow [semantic versioning](https://semver.org); until 1.0
the public API may change between previews, and such a change is listed here as breaking.

The newest heading is the next release until its tag is pushed: a change goes under it, and
pushing the tag `v` and its version (`v0.1.0-preview.4` for `## 0.1.0-preview.4`) publishes
both packages to nuget.org. CI refuses a tag that does not name the newest heading. Once that
tag is pushed, the next change starts a new heading above it. A heading's date, where it has
one, is the day the release was tagged; nuget.org and the tag also record it.

## 1.0.0

### MqttWire

- **An agent skill in the package**, `skills/mqttwire-client/SKILL.md`: what a coding assistant needs to use the client
  well. `dotnet-package-skills install` copies it into a repository. See
  [With a coding assistant](README.md#with-a-coding-assistant).

### MqttWire.Server

- **An agent skill in the package**, `skills/mqttwire-server/SKILL.md`: the same for the server and the router.
- **A store for the router's retained messages** (#79): a host implements
  `IMqttRetainedMessageStore` over its own database or files, with `LoadAsync` and `SaveAsync`,
  and sets it with `MqttTopicRouterOptions.RetainedMessageStore`. The router reads it at start
  (`MqttTopicRouter.LoadRetainedAsync`), writes every change of its retained messages to it in
  the background, in batches of up to 256 topics, off the read path, and saves what is left when
  the host ends (`StopRetainedAsync`, which returns how many topics were not saved), so that
  retained messages survive a restart of the server. `OnPublish` never waits for the storage. A
  storage that fails is tried again after 1 to 30 seconds, and a record it refuses is tried alone
  while the others are saved; `UnsavedRetainedChanges` counts what waits, for a health check. A
  load is bounded by the router's limits and checks every record. A crash loses the changes not
  yet saved. Without a store nothing changes; with one, `Retain` throws
  `InvalidOperationException` until the load has succeeded. The records are
  `MqttRetainedRecord` and `MqttRetainedChange`, and `MqttMessageProperties` gains `Encoded` and
  `TryDecode`, so that a store keeps the properties as one column. See
  [Keeping retained messages across a restart](docs/router.md#keeping-retained-messages-across-a-restart),
  and `samples/RetainedStore`, a host with a store on SQLite.

## 0.1.0-preview.7 (2026-12-19)

### MqttWire.Server

- **Metrics** (#39): the server reports through `System.Diagnostics.Metrics`, with one meter,
  `MqttWire.Server`, whose version is the package's. A host adds it by name, for example with
  OpenTelemetry's `AddMeter("MqttWire.Server")`. Its eight instruments:
  `mqttwire.server.connection.active` and `mqttwire.server.session.away`, the connections open
  and the sessions kept for clients that are away; `mqttwire.server.connection.duration`, how
  long each admitted connection lasted, tagged with `mqttwire.close.reason`, whose count is the
  number of ends; `mqttwire.server.connection.refusals`, the connections ended before their
  admission, tagged with `mqttwire.refusal.reason` and `mqttwire.reason_code`;
  `mqttwire.server.messages` and `mqttwire.server.network.io`, the PUBLISH packets and the bytes
  of MQTT received and sent, tagged with `network.io.direction`; and
  `mqttwire.server.queue.length` and `mqttwire.server.queue.size`, what waits to be written, all
  connections together, measured by the sweep every 2 seconds. Every tag's value comes from a
  fixed list: no client id, topic, user name, address or reason string is ever a tag.
- **The names of the instruments, their tags and the tags' values are a contract** from this
  release: renaming one is a breaking change, and will be listed here as such.
- **`AddMqttWireServer` registers .NET's meter factory** (`AddMetrics()`) when the host has
  none; one the host registered stays. The meter comes from it and is disposed with the
  container.
- Nothing is counted until somebody listens. With a listener, the messages and bytes are
  counted per processor, so that cores sending to different connections seldom wait for each
  other; an idle connection costs what it cost. A listener must be fast and must not block, and
  one that throws when an instrument is published stops the host from starting.
  ([the page](docs/metrics.md), [the design](docs/specs/2026-12-16-metrics-design.md),
  [the measurement](docs/bench/2026-12-metrics.md)).

## 0.1.0-preview.6 (2026-12-15)

### MqttWire

- **`MqttPublish.MessageExpiryInterval`** (#37): the Message Expiry Interval of a received
  PUBLISH, or `null` when it carries none. It reads the same in the server's `OnPublish` and in
  the client's message handler, is read from the packet only when it is asked for, and
  allocates nothing. It was ignored before.
- **`MqttSubscribeOptions` and `MqttRetainHandling`** (#37): what a client asks for one filter
  of a SUBSCRIBE, which the server now hands to a host. The client itself still subscribes with
  a QoS and no option, and still publishes without the retain flag.
- **`MqttPublish` reads the other properties of a PUBLISH** (#38): `PayloadFormat` (the new
  `MqttPayloadFormat`), `ContentType` and `ResponseTopic` as UTF-8 bytes, with
  `GetContentType()` and `GetResponseTopic()` for strings, `CorrelationData`, and
  `UserProperties`, which enumerates `MqttUtf8UserProperty` values in order. They read the same
  in the server's `OnPublish` and in the client's message handler, are read from the packet
  only when asked for, and allocate nothing but the strings. They were ignored before.
- **The client publishes with a lifetime and properties** (#38): the overloads
  `PublishAsync(topic, payload, qos, expiresIn, properties)` and
  `TryPublish(topic, payload, qos, expiresIn, properties, out failure)`, on `MqttWireClient` and
  `MqttWireReconnectingClient`, write `expiresIn` as the Message Expiry Interval and the
  properties of the new `MqttPublishProperties`: the Payload Format Indicator, Content Type,
  Response Topic, Correlation Data and user properties. They are checked and encoded before the
  call returns; a bad one throws and nothing is sent, as does a call whose user properties
  another thread changes while it runs. The properties are encoded straight into the packet,
  whatever their size. The overloads without them send the same bytes as before, and the
  reconnecting client's take the same path as `MqttWireClient`'s
  ([the design](docs/specs/2026-12-03-publish-properties-design.md),
  [the measurement](docs/bench/2026-12-publish-properties.md)).
- **Sessions across a reconnect** (#43), off unless asked for: the new `MqttClientSession`,
  given in `MqttWireClientOptions.Session`, asks the server to keep the session for its
  `ExpiryInterval`, with Clean Start 1 the first time and 0 after. While connected, the client
  keeps a copy of each QoS 1 and 2 publish until its acknowledgement; on Session Present 1 it
  sends the PUBRELs it owed and those publishes again, with DUP 1, before `ConnectAsync`
  completes: those past the server's new Receive Maximum, or past the 1 MiB of publishes waiting
  to be written, as places and room are freed (a new publish meanwhile gets `SendQueueFull`), and
  none larger than its new Maximum Packet Size. A QoS 2 message it received and had no PUBREL
  for is not handed over twice. A `TryPublish` that reports nothing sent is not sent by the
  session later; one the session has kept as its connection ended reports the message taken.
  `MqttConnectAck.SessionPresent` says whether the server kept the session, and
  `GrantedExpiryInterval` what the server uses. One client holds a session at a time; a second
  one's `ConnectAsync` throws `InvalidOperationException`. A client without a session sends the
  same bytes and keeps nothing, as before
  ([the design](docs/specs/2026-12-09-sessions-design.md),
  [the measurement](docs/bench/2026-12-sessions.md)).
- **The reconnecting client keeps a session** (#43) when `MqttWireReconnectOptions.SessionExpiryInterval`
  is over zero: one `MqttClientSession` for its lifetime, used by every attempt. On Session
  Present 1 it does not subscribe again, unless the session's last re-subscribe was cut short,
  and unsubscribes on the new connection what the application unsubscribed while it was away,
  or without an UNSUBACK before the connection ended, and a filter whose SUBSCRIBE had no SUBACK
  and is not remembered: one of a re-subscribe, or one of a `SubscribeAsync` that ended with
  `ConnectionLost` or was cancelled. The options its `ClientOptions` callback returns
  must then leave `Session` null.
- **The client subscribes with a Subscription Identifier, and reads those of a message** (#45):
  the overload `SubscribeAsync(topicFilter, qos, subscriptionIdentifier, cancellationToken)`, on
  `MqttWireClient` and `MqttWireReconnectingClient`, writes the identifier, from 1 to
  268,435,455, as the one property of the SUBSCRIBE; 0 and anything above throw
  `ArgumentOutOfRangeException`, connected or not. The server then sends it with each message of
  that subscription, and `MqttPublish.SubscriptionIdentifiers` enumerates the identifiers of a
  received message, in the order they arrived, through the new
  `MqttSubscriptionIdentifierEnumerator`, without allocating; it is empty for a message that
  has none, and always in the server's `OnPublish`. The client now reads Subscription
  Identifiers Available from the CONNACK: on a server that announced 0, a subscribe with an
  identifier fails at once with `SubscriptionIdentifiersNotSupported`, uses no packet
  identifier and sends nothing. A subscribe without an identifier sends the same bytes as
  before ([the design](docs/specs/2026-12-12-subscription-identifiers-design.md),
  [the measurement](docs/bench/2026-12-subscription-identifiers.md)).
- **Breaking: `MqttRequestStatus` has a new member** (#45), `SubscriptionIdentifiersNotSupported`.
  A `switch` over the statuses that has no default needs a case for it.
- **Breaking in source: a bare `default` as the third argument of `SubscribeAsync`** (#45) no
  longer compiles, since it could be the cancellation token or the identifier:
  `SubscribeAsync("a", qos, default)` becomes `SubscribeAsync("a", qos)` or
  `SubscribeAsync("a", qos, CancellationToken.None)`.
- **`MqttSubscribeOptions.SubscriptionIdentifier`** (#45): the Subscription Identifier of the
  SUBSCRIBE a filter came in, 0 for none, given as a fifth, optional parameter of the
  constructor, which throws `ArgumentOutOfRangeException` above 268,435,455. `WithQoS` keeps
  it. The value is 8 bytes where it was 1; it is passed by value, once for a filter.
- **The reconnecting client remembers a subscription's identifier** (#45) with its QoS, and
  subscribes again with both. A later subscribe to the same filter without an identifier clears
  it. A server that announces Subscription Identifiers Available 0 after a reconnect is reported
  through `OnSubscriptionRefused` for each filter the client then subscribes to with an
  identifier, and the filter is forgotten, as for any refusal.
- **Fixed: the reconnecting client subscribes again, on a resumed session, to a filter whose
  replacement had no answer** (#45). A `SubscribeAsync` to a filter that was already remembered,
  whose SUBACK did not come before the connection ended or whose wait was cancelled, may or may
  not have replaced the subscription in the server's session, and on Session Present 1 the
  client sent no SUBSCRIBE, so the server could keep a QoS, or an identifier, other than the one
  the client remembers. It now subscribes to each such filter again, with what it remembers,
  before `OnConnected`; a resumed session with no such filter still sends no SUBSCRIBE. A
  subscribe whose token was cancelled before the call sends nothing and is not such a
  subscribe. A grant the client notes only after a later connection has resumed the session,
  or has subscribed again on it, now ends with `ConnectionLost` and is not remembered, since
  that connection has settled the filter: before, the client could remember a subscription the
  resumed connection had just unsubscribed.
- **Enhanced authentication** (#46), a challenge and response exchange at the connect (MQTT 5,
  4.12): with the new `MqttWireClientOptions.AuthenticationMethod` the CONNECT names the method
  and carries `AuthenticationData`, and each challenge of the server (AUTH `0x18`) is answered
  by the new `OnAuthenticate` callback (`MqttAuthenticationHandler`), which runs on the read
  loop, gets the challenge as a view valid during the call and returns the answer.
  `MqttConnectAck.AuthenticationMethod` and `AuthenticationData` hold the server's last word,
  for an acceptance and for a refusal. The new `OnAuthenticated` callback
  (`MqttAuthenticatedHandler`) checks the data of an accepting CONNACK, the server's proof in a
  mechanism such as SCRAM, before the client is connected: when it returns `false` or throws,
  the connect ends with `AuthenticationFailed`, no session is resumed and nothing a session
  kept is sent. The exchange shares the 10 seconds of the connect, which do not interrupt a
  callback. After a challenge the client handles the next packet only once its answer is
  written, so at most one answer waits for a slow link and no CONNACK completes the connect
  before the answers are sent. Neither client keeps the result of a connect once the caller has
  it. An
  AUTH with another reason code or method, and an accepting CONNACK that does not name the
  method, end the connect with `ProtocolError`. A challenge the application cannot answer (the
  callback throws, returns more than 65,535 bytes, or there is none) ends it with the new
  failure `AuthenticationFailed`, the exception in `MqttConnectAck.Exception`, and DISCONNECT
  `0x83`; `ConnectAsync` does not throw for it. Data or either callback without a method throws
  `ArgumentException` when the client is created. What held Authentication Data is cleared
  before it goes back to a pool. The reconnecting client runs the exchange on every connection,
  with the options of that attempt, reports an `AuthenticationFailed` to `OnCallbackError` and
  tries again. MqttWire implements no mechanism: SCRAM, Kerberos or another is the
  application's code. Re-authentication on a live connection is not supported. A client that
  names no method sends the same bytes and accepts the same packets as before
  ([the design](docs/specs/2026-12-13-enhanced-authentication-design.md),
  [the measurement](docs/bench/2026-12-enhanced-authentication.md)).
- **Breaking: `MqttClientCloseReason` has a new member** (#46), `AuthenticationFailed`. Only a
  client whose options name an authentication method meets it; a `switch` over the reasons that
  has no default needs a case for it.
- **Changed: the reconnecting client stops on CONNACK `0x8C`** (#46), bad authentication
  method, as it does on the other refusals that the same CONNECT would meet again; it retried
  before.

### MqttWire.Server

- **Breaking: `IMqttWireHandler.OnSubscribe` takes the options of the subscription** (#37):
  `OnSubscribe(MqttWireConnection connection, string topicFilter, MqttSubscribeOptions options)`
  in place of `MqttQoS requested`. The QoS that was asked for is `options.QoS`; beside it are
  No Local, Retain As Published and Retain Handling, which the server read and dropped before.
  They have no effect inside the server: what they mean is the host's to do. A host changes one
  line: `Granted(requested)` becomes `Granted(options.QoS)`.
- **`TrySend` can set the retain flag** (#37): the new overload
  `TrySend(MqttTopic topic, ReadOnlyMemory<byte> payload, MqttQoS qos, bool retain)` writes the
  PUBLISH with the flag as given; the overload without it sends with the flag 0, as before.
- **`TrySend` can give a message a lifetime** (#37): the overload
  `TrySend(MqttTopic topic, ReadOnlyMemory<byte> payload, MqttQoS qos, bool retain, TimeSpan? expiresIn)`
  writes the message with what is left of `expiresIn` as its Message Expiry Interval, and drops
  it instead of writing it should it still wait, behind another write or for the client's window,
  when its lifetime ends. A lifetime of zero or less is not taken and answers the new
  `MqttSendResult.Expired`. A message without a lifetime has no property, as before.
- **`MqttTopicRouter` keeps retained messages** (#37), for a host that calls it:
  - `Retain(publish)` in `OnPublish` keeps a message that has the retain flag as the one
    retained message of its topic, removes it for an empty payload, and does nothing for a
    publish without the flag. It answers `Stored`, `Unchanged`, `Cleared`, `NotRetained` or
    `Full`. The limits are `MqttTopicRouterOptions.MaxRetainedMessages` (10,000) and
    `MaxRetainedBytes` (16 MiB); a message that would pass one is `Full`, and nothing is
    removed to make room. After `Full` a host refuses the publish and does not send it on.
  - `Subscribe(connection, topicFilter, options)` sends the topic's retained message as the
    Retain Handling says: always, only to a subscription that is new, or never. It is sent with
    the retain flag 1, to a new subscription before any publish, and inside `OnSubscribe` it
    can reach the client before the SUBACK, which MQTT allows.
  - `PublishFrom(publisher, publish)` sends a publish on as `Publish` does and honours No
    Local: a publisher whose subscription asked for it does not get its own message back, and
    neither does a connection with the same client id, such as the one that is taking it over.
    Both give a subscriber that asked for Retain As Published the retain flag of the publish.
  - A message with a Message Expiry Interval is kept no longer than that, and a subscriber is
    sent it with what is left of it.
  - `Retain(publish, out stored)` hands out the message as the router keeps it, and
    `Retain(topic, payload, qos, expiresIn)` takes one of the host's own, for a host that
    writes retained messages to a storage of its own. The router's store is in memory.
  - A host that never calls `Retain` keeps none, and its subscribes send nothing: the router
    behaves as in `0.1.0-preview.5`.

  ([the design](docs/specs/2026-12-01-retained-messages-design.md),
  [the measurement](docs/bench/2026-12-retained-messages.md)).
- **`MqttTopic.Utf8` is public, and `MqttTopic.ToString()` gives the topic** (#37), so that a
  host can read a topic it holds.
- **A host can keep and send the properties of a message** (#38): the new
  `MqttMessageProperties` holds them, from `CopyFrom(publish)` or `Create(properties)`, and
  reads them back; the overload
  `TrySend(topic, payload, qos, retain, expiresIn, properties)` writes them, unaltered, behind
  the Message Expiry Interval. A message without them has no property but its lifetime, as
  before. `MqttTopicRouter.Publish(topic, payload, qos, expiresIn, properties, except)` sends a
  host's own message with them, `Retain(topic, payload, qos, expiresIn, properties)` keeps them,
  and `MqttRetainedMessage.Properties` hands them out.

- **Changed: `MqttTopicRouter` sends a publish on with its properties** (#38): `Publish(publish)` and
  `PublishFrom(publisher, publish)` send what is left of its Message Expiry Interval and its
  other properties, unaltered, where they sent neither before; a retained message keeps its
  properties and a subscriber is sent them. The lifetime is counted once for all the
  subscribers: each is sent what is left of it when its turn comes, and once it has passed
  nobody further is sent the message. A live publish whose Message Expiry Interval is 0 has
  expired, and is sent to nobody.
- **Changed: the properties count against the limits** (#38): those of a delivery against
  `MaxOutgoingBytes`, with its topic and its payload, and in the packet's size; those of a
  retained message against `MaxRetainedBytes`, and a retained publish whose properties differ is
  `Stored`, not `Unchanged`. A waiting delivery's slot grows from 32 bytes to 40. The header of
  a delivery with properties is encoded into a buffer of its own size: its topic and its
  properties, at most `MaxOutgoingBytes`, and up to 18 bytes of framing, held in the next power
  of two.
- The `GroupChat` sample passes the subscription's options to its router and sends with
  `PublishFrom`.
- **Limits across connections** (#40), both off by default and costing nothing then:
  - `MqttWireServerOptions.MaxConnections` caps the connections the server admits at once, as
    `ConnectionCount` counts them. A client past it is refused with CONNACK `0x97` (quota
    exceeded) after `OnConnectAsync` has accepted it and before `OnAdmit` is called, and gets no
    `OnClosed`; checked only then, the refusal tells an unauthenticated client nothing about
    which client ids are connected. A client that takes over its own client id is never refused
    for it.
  - `MqttWireServerOptions.MaxTotalOutgoingBytes` caps the bytes waiting for all clients
    together: what `MaxOutgoingBytes` counts for each, less the message being written. It may
    not be lower than `MaxOutgoingBytes`. A message written at once is not counted, so clients
    that keep up never touch the shared count. When a message, or an acknowledgement, that has
    to wait would pass it, the connection that has the most waiting is disconnected with `0x97`,
    and the next, until there is room; `OnClosed` says `OutgoingLimitPassed`. The message is
    then taken, or `TrySend` answers `Evicted` when its own connection had the most waiting. A
    connection with nothing waiting is never disconnected for it, and the disconnections stop as
    soon as the message would no longer wait.
  - A connection that begins to close while its write is stuck gives the messages and
    acknowledgements waiting behind that write back at once, not when the write ends, with or
    without the limits.
  - Two new log events: 23 for a client refused for the connection limit, 24 for a connection
    evicted for the total.
  - A sender that has to disconnect many connections to make room no longer keeps the other
    senders that are short of room waiting while it ends those connections (#64). Under the
    server's lock it only takes them out of the count; it aborts their links, or writes their
    DISCONNECT, after it has queued its own message. What is disconnected, and in which order,
    is the same
    ([the design](docs/specs/2026-12-13-eviction-outside-the-relief-lock-design.md),
    [the measurement](docs/bench/2026-12-eviction-outside-the-relief-lock.md)).
  - Threads that queue for clients that have fallen behind no longer write the server's one
    total for every message (#72). A connection counts what waits for it out of credit it takes
    from the total 16 KiB at a time, and gives the credit back when its queue has drained, when
    it closes, and when another sender is short of room, before anyone is disconnected.
    Four threads that broadcast to 64 subscribers each, all of them behind, took 114 to 147 ns
    for a delivery with the limit set and take 25 to 29, what they take without it. Within an
    eighth of the limit no credit is handed out and none is kept: a connection uses up what it
    still holds, and every message after that is counted alone, as before. So the limit is met
    where it was, and a connection is still chosen by what waits for it. The message that has to
    disconnect a client for room reads one field more of every connection: among 4,096
    connections it takes 5 to 9 % longer on .NET 10 and 11 to 20 % on .NET 11, 2 to 10 µs.
    Without the limit nothing changes, and the connection object keeps its size
    ([the design](docs/specs/2026-12-14-credit-in-chunks-design.md),
    [the measurement](docs/bench/2026-12-credit-in-chunks.md)).
  - A limit on how fast clients connect is left to ASP.NET Core's rate limiter, on the endpoint
    `MapMqttWire` returns
  ([the design](docs/specs/2026-12-07-limits-across-connections-design.md),
  [the measurement](docs/bench/2026-12-limits-across-connections.md)).
- **Sessions across a reconnect** (#43), off by default: with
  `MqttWireServerOptions.MaxSessionExpiryInterval` set, the server keeps the session of a client
  that asks for one, its Session Expiry Interval capped to the option, while the client is away.
  - The `MqttWireConnection` the host was given stays the same object across the reconnect, so
    its subscriptions, `MqttTopicRouter`'s included, stay in force. `TrySend` to it while the
    client is away is `Taken` and waits, QoS 0 included; the new
    `MqttWireConnection.IsConnected` says whether the client is connected now.
  - A client that comes back with Clean Start 0 gets Session Present 1, then a PUBREL for each
    delivery past its PUBREC, then the unacknowledged deliveries again with DUP 1 and their
    packet identifiers, within its new Receive Maximum, then what waited, in order. What is too
    large for a smaller Maximum Packet Size it comes back with is dropped (MQTT 5, 3.1.2.25). The
    new connection has `SessionPresent` true in `OnAdmit`, with the session's connection as
    `replaces`, and gets `OnClosed(SessionResumed)` once the session is its own.
  - A session ends, with one `OnClosed` for the host's connection: `SessionExpired` once its
    interval passes (a CONNECT after it never resumes it, though the sweep has not run), `TakenOver` for Clean Start 1, `OutgoingLimitPassed` for a waiting message
    past `MaxOutgoingMessages` or `MaxOutgoingBytes` (`TrySend` answers `Evicted`), or for a
    link that ends holding more than they allow, its deliveries in flight counted,
    `MessageTooLargeToSend` for one too large for the client (`TooLarge`), `ClosedByHost`,
    `ServerStopping`, or a DISCONNECT with Session Expiry Interval 0.
  - An away session counts in `MaxConnections`; what it holds is outside
    `MaxTotalOutgoingBytes` while the client is away.
  - `MqttConnectRequest.CleanStart` and `MqttConnectRequest.SessionExpiryInterval` tell
    `OnConnectAsync` what the client asked for.
  - Four new log events: 25 a session kept, 26 a session resumed, 27 a session expired, 28 an
    away session ended.

  ([the design](docs/specs/2026-12-09-sessions-design.md),
  [the measurement](docs/bench/2026-12-sessions.md)).
- **Breaking: `MqttCloseReason` has two new members** (#43), `SessionResumed` and
  `SessionExpired`, reported only when sessions are on. A `switch` over it without a default
  case no longer covers every value.
- **Changed: a DISCONNECT that asks for a session after a CONNECT that asked for none is a
  protocol error** (#43, MQTT-3.14.2-2): the server answers DISCONNECT `0x82`, and `OnClosed`
  says `ProtocolError` where it said `ClientDisconnected`.
- **`MqttTopicRouter` keeps shared subscriptions** (#44), off by default: with
  `MqttTopicRouterOptions.SharedSubscriptions` on, `Subscribe` keeps
  `$share/{ShareName}/{topic}` of an exact topic, and the connection joins that group.
  - Each message to the topic goes to one member of each group, at the lower of its QoS and that
    member's grant, with that member's Retain As Published, while the plain subscribers of the
    topic get theirs. The new `MqttTopicRouterOptions.SharedSubscriptionPolicy` picks the
    member: `MqttSharedSubscriptionPolicy.RoundRobin`, the default, `LeastQueued`, the member
    holding the fewest bytes for its client, or `Random`.
  - A member that cannot take the message (ended, evicted, too large) is passed over for the
    next, and members whose client is away are tried after the connected ones. A message no
    member takes is sent to nobody and counted in the new `MqttTopicRouter.SharedMessagesDropped`.
  - A message a member took stays with it. A QoS 1 message the member had not acknowledged when
    its session ends is not sent to another member, which MQTT says a server SHOULD do.
  - No retained message is sent for a shared subscription (MQTT 5, 3.8.4), and a shared filter
    with No Local, a wildcard or a nested `$share/` is not kept. `Unsubscribe` and `Remove` take
    a shared filter as they take a topic. `IsSubscribed` and `CountSubscribers` see plain
    subscriptions only.
  - Changed, with the option on: a connection subscribed to a topic plainly and through groups
    gets one copy for each subscription (MQTT 4.8.2), and `Publish` returns the number of
    deliveries taken. With it off, nothing changes: a `$share/` filter is refused, as before.
  - A member costs the router what a plain subscription does, and a publish to a group what
    one to a single subscriber does. The publish walk now tells a group from a connection,
    which costs about 1 ns per subscriber, with the option on or off
  ([the design](docs/specs/2026-12-12-shared-subscriptions-design.md),
  [the measurement](docs/bench/2026-12-shared-subscriptions.md)).
- **Fixed: a message whose encoding throws is not sent on resume** (#44): `TrySend` answers
  `NotOpen` when the encoding of a PUBLISH throws and the connection ends, but a connection with
  a session kept the exchange record of a QoS 1 or 2 message and sent it again when its client
  came back. A message that was not taken is now held nowhere.
- **Subscription identifiers** (#45), off by default: with the new
  `MqttWireServerOptions.SubscriptionIdentifiers` on, the server announces Subscription
  Identifiers Available 1 and takes a SUBSCRIBE that carries a Subscription Identifier.
  - **The host gets the identifier with each filter**, in
    `MqttSubscribeOptions.SubscriptionIdentifier`, the same for every filter of one SUBSCRIBE
    and 0 for a SUBSCRIBE without one. `IMqttWireHandler.OnSubscribe` keeps its signature.
  - **`TrySend` takes one**: the new overload
    `TrySend(topic, payload, qos, retain, expiresIn, properties, subscriptionIdentifier)` writes
    it into the PUBLISH, behind the Message Expiry Interval and before the properties; 0 writes
    none, and a value above 268,435,455 throws `ArgumentOutOfRangeException`. One delivery
    carries one identifier: a host with its own routing sends one copy of a message for each
    matching subscription of a client. The identifier's 2 to 5 bytes count against
    `MaxOutgoingBytes` and `MaxTotalOutgoingBytes` and in the packet's size for `TooLarge`. A
    delivery that is sent again when a session is resumed keeps the identifier it was first
    sent with (MQTT 5, 3.8.4). The server writes what it is given, with the option on or off.
  - **`MqttTopicRouter` keeps each subscription's identifier and sends it** with the
    subscription's messages: a live publish, the retained message sent at the subscribe, and
    for a member of a shared subscription the member's own. Subscribing again replaces it, or
    clears it when the new SUBSCRIBE has none. A host that hands `OnSubscribe`'s options to
    `Subscribe` needs no other code, and the router has no option for it.
  - **It costs no memory**: a waiting delivery stays 40 bytes and a subscription in the router
    16, since the identifier takes bits that were free in each, and a connection gets no field.
  - With the option off, its default, the CONNACK says 0 and a SUBSCRIBE with an identifier ends
    the connection with DISCONNECT `0xA1`, as before
  ([the design](docs/specs/2026-12-12-subscription-identifiers-design.md),
  [the measurement](docs/bench/2026-12-subscription-identifiers.md)).
- **Changed: a second Subscription Identifier in one SUBSCRIBE is a protocol error** (#45):
  DISCONNECT `0x82`, as MQTT 3.8.2.1.2 names it, where it was malformed (`0x81`) like any other
  property sent twice. It holds with `SubscriptionIdentifiers` on and off.
- **Enhanced authentication** (#46), off by default: with the new
  `MqttWireServerOptions.EnhancedAuthentication` on, a CONNECT that names an Authentication
  Method reaches `OnConnectAsync`, which runs the challenge and response exchange (MQTT 5,
  4.12). `IMqttWireHandler` does not change.
  - **`MqttConnectRequest.AuthenticationMethod`, `AuthenticationData` and
    `AuthenticationState`:** the method of the CONNECT, the data of the CONNECT and then of
    each AUTH of the client's, and what the host's last challenge kept. One request is handed
    to every call of an exchange.
  - **`MqttConnectResult.Continue(authenticationData, state)`** sends a challenge, AUTH `0x18`
    with the method, and has `OnConnectAsync` called again with the client's answer; the new
    overload **`Accept(state, userProperties, authenticationData)`** puts the host's last data
    into the CONNACK, which names the method. The data is at most 2,048 bytes, beyond which
    both throw `ArgumentException`, and a connection gets at most 8 challenges. A `Continue`,
    or an `Accept` with data, for a CONNECT that named no method, and a ninth `Continue`, are
    treated as a handler that threw: CONNACK `0x83`.
  - **Bounded as every connect is:** the authentication deadline, 10 seconds, covers the whole
    exchange, from the CONNECT to the host's last answer. A client that does not answer a
    challenge in time, answers with another reason code or method, or sends another packet, is
    refused with CONNACK `0x82` (`0x81` for a malformed packet, `0x95` for one over 16,384
    bytes); a DISCONNECT ends the exchange without a CONNACK. A method that is empty or longer
    than 256 bytes is refused with `0x8C` before the host is asked. The connection is admitted,
    and `OnAdmit` called, only after the host accepts.
  - **Nothing of it stays:** `MqttWireConnection` has no new field and an idle connection costs
    what it cost. What the server reads of an exchange is cleared in its buffer, what it writes
    is not pooled, and neither the method nor the data is logged. The new log event 29, at
    debug, says that a client let an exchange time out.
  - Off, the default, a CONNECT with an Authentication Method is refused with CONNACK `0x8C`
    before the host is asked, and a host compiles and behaves as before. With it on, the host
    must look at `AuthenticationMethod` in every call and refuse a method it does not know. An
    AUTH after the CONNACK, re-authentication included, stays a protocol error
    ([the design](docs/specs/2026-12-13-enhanced-authentication-design.md),
    [the measurement](docs/bench/2026-12-enhanced-authentication.md)).

## 0.1.0-preview.5 (2026-12-01)

### MqttWire.Server

- **`MqttTopicRouter` routes between clients for a host** (#36): an optional table of who is
  subscribed to which topic, with the sending of each message to a topic's subscribers. A host
  creates one and calls it from its own handler, after its own checks: `Subscribe`,
  `Unsubscribe`, `Publish` and, from `OnClosed`, `Remove`; `IsSubscribed` and `CountSubscribers`
  ask it. It keeps exact topics only: a filter with `+` or `#` and a shared subscription are not
  added, and it stores no retained message. A publish copies the payload once for all
  recipients, sends to each at the lower of the message's QoS and the QoS granted, takes no lock
  of the router's and makes no string for the topic. The server itself does not use it, so a
  host that does not use it pays nothing, and a connection that subscribed to nothing costs it
  nothing
  ([the design](docs/specs/2026-12-01-topic-router-design.md),
  [the measurement](docs/bench/2026-12-topic-router.md)).
- The `GroupChat` sample routes with `MqttTopicRouter`; its own table is gone.

## 0.1.0-preview.4 (2026-11-30)

### MqttWire

- **`TryPublish` publishes without keeping anything for the acknowledgement** (#53), on
  `MqttWireClient` and `MqttWireReconnectingClient`:
  `bool TryPublish(string topic, ReadOnlySpan<byte> payload, MqttQoS qos, out MqttRequestStatus failure)`.
  It returns `true` when the message was taken, and `false` with the reason when nothing was
  sent. The payload is copied before it returns, and its messages go out in call order with
  those of `PublishAsync`. A QoS 1 or 2 message is acknowledged as before and still counts
  against the server's Receive Maximum and the acknowledgement deadline, but nobody is told how
  its exchange ended. It allocates nothing in the steady state at every QoS. A `PublishAsync` at
  QoS 1 or 2 whose result is never read keeps allocating one completion per publish, as its
  documentation now says: the completion returns to its pool only when the result is read
  ([the design](docs/specs/2026-11-29-client-try-publish-design.md),
  [the measurement](docs/bench/2026-11-unread-publish.md)).
- **`DisposeAsync` no longer completes before the task of the `ConnectAsync` it ends** (#55).
  Disposing a client while it connects makes `ConnectAsync` throw `ObjectDisposedException`, and
  the dispose waits for that. It could complete a moment too early, while the task `ConnectAsync`
  had returned was not yet complete; now that task is complete first.

## 0.1.0-preview.3 (2026-11-28)

### MqttWire and MqttWire.Server

- **Both packages are built for .NET 11 as well as .NET 10** (#47): each carries a `net10.0` and
  a `net11.0` assembly, and NuGet gives an application the one for its framework. The two come
  from the same source, so the protocol, the public API, the limits and the deadlines are the
  same on both. Every test, the allocation tests included, and the MQTTnet and MQTT.js interop
  now run on both runtimes. MqttWire allocates the same on both and adds the same 600 to 700
  bytes to an idle connection; ASP.NET Core 11 itself holds about 2,000 bytes more for an idle
  WebSocket connection than ASP.NET Core 10. The measurements are in
  [docs/bench/2026-11-net11.md](docs/bench/2026-11-net11.md).
- **The packages have an icon** (#32) on nuget.org and in package managers, drawn from
  `assets/icon.svg`.

## 0.1.0-preview.2 (2026-11-26)

### MqttWire

- **The client writes the acknowledgements it owes that wait together in one WebSocket
  message.** The PUBACK, PUBREC, PUBREL and PUBCOMP it decides on while it handles what has
  arrived go out in one write, before it waits for more and at the latest before the sixteenth
  packet after the oldest of them. A server must not assume one packet per message
  ([docs/mqtt-support.md](docs/mqtt-support.md)).
- **The client's WebSocket link sends nothing once its own close has started,** as when a text
  message from the server makes it close with 1003: a write that begins then is dropped, rather
  than failing and aborting the link during the close handshake.
- **Receiving at QoS 1 and 2 takes fewer writes:** a run of incoming messages is acknowledged in
  one write instead of one write each.
- **A slow write no longer holds up the messages that arrive behind it** (#13): the client hands
  every packet to a send path that queues it behind the write in progress, so a send that waits
  for another write allocates nothing, and the client goes on reading. A server that floods it
  past 4,096 acknowledgements waiting to be written sees it stop reading until enough of them are
  written.

## 0.1.0-preview.1 (2026-11-23)

The first release, tagged but not published on nuget.org; its contents first shipped there in
0.1.0-preview.2. .NET 10 only.

### MqttWire.Server

- **A connection server for ASP.NET Core, over WebSockets.** It is not a broker: it handles the
  protocol for every connection, and the host decides who connects, what a subscription means
  and where each message goes, through the six methods of `IMqttWireHandler` and a state slot on
  each connection.
- **Registration and mapping:** `AddMqttWireServer<THandler>` and `MapMqttWire`. The four
  options of `MqttWireServerOptions` are checked when the host starts.
- **QoS 0, 1 and 2 in both directions,** as complete exchanges inside one connection.
- **Sending never waits:** `MqttWireConnection.TrySend` returns at once. It keeps the topic and
  the payload it is given, so a host can hand one payload to any number of connections without
  a copy of its own. When a message is written, a packet of at most 16,384 bytes is copied into
  a pooled buffer, once for each connection; a larger payload is written from the host's
  memory, in pieces.
- **Every connection is bounded** in bytes and in time: two outgoing limits that disconnect a
  client that falls behind, a limit on what a client may publish, and fixed deadlines for the
  CONNECT, the host's answer, a partial packet, the keep-alive, a write, an acknowledgement and
  the close.
- **A bounded stop:** when the host stops, every connection is closed with `0x8B` and the
  server waits until all have ended. Two exceptions: a connection with a write in progress is
  aborted and gets no `0x8B`; and a host whose `OnConnectAsync` blocks its calling thread is
  not waited for, so the stop can complete while that call still runs and still holds its
  connection's slot, its request and, if packets came behind the CONNECT, a read buffer.
- **One log line for the end of every connection,** with its reason.
- **An idle connection holds no buffer, no queue, no timer and no QoS record.** Measured, it
  costs about 600 bytes on top of a bare ASP.NET Core WebSocket
  ([the report](docs/bench/2026-11-idle-memory.md)).

### MqttWire

- **`MqttWireClient`:** an MQTT 5 client over WebSockets. One instance is one connection, at any
  QoS; it never reconnects, never sends anything twice and keeps no session. It works in Blazor
  WebAssembly.
- **`MqttWireReconnectingClient`,** opt-in: a new client for every attempt, with a growing
  delay, fresh options before each attempt, and the subscriptions made through it made again.
- The package has no dependencies.

### Both

- **The part of MQTT 5 that is implemented** is written down packet by packet and property by
  property in [docs/mqtt-support.md](docs/mqtt-support.md), with what is not: routing between
  clients, stored sessions, retained messages, Will messages, topic aliases, shared
  subscriptions, subscription identifiers, enhanced authentication, MQTT 3.x and raw TCP.
- **Tested against** MQTTnet 5.2.0.1603 and MQTT.js 5.16.1, at QoS 0, 1 and 2 in both
  directions.
- **`MqttWire.Server` depends on exactly its own version of `MqttWire`:** it uses the codec
  inside that package.
- A sample, [`samples/GroupChat`](samples/GroupChat): a group chat with a topic per group, on a
  server and a Blazor WebAssembly client.
