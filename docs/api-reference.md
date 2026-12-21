# API reference

Every public API of MqttWire, with what each one is for.

- [The server](#the-server): what a host registers, implements and calls in `MqttWire.Server`:
  the handler, the connection, sending, and the options.
- [The router](#the-router): `MqttTopicRouter`, the optional table of subscriptions a handler
  routes with, in `MqttWire.Server`.
- [The client](#the-client): `MqttWireClient` and `MqttWireReconnectingClient`, in `MqttWire`.
- [Shared types](#shared-types): the types both sides use, such as `MqttQoS`, `MqttReasonCode`
  and `MqttPublish`, in `MqttWire`.

The [GroupChat sample](../samples/GroupChat) shows most of them in use:
[`ChatHandler.cs`](../samples/GroupChat/GroupChat.Server/ChatHandler.cs) on the server, with the
router, and [`ChatSession.cs`](../samples/GroupChat/GroupChat.Client/ChatSession.cs) for the
reconnecting client.

This page says what exists. For how things behave, read [the server](server.md),
[the router](router.md), [the client](client.md) and [the metrics](metrics.md) guides; for what
MqttWire does with each packet and property of MQTT 5, read [MQTT 5 support](mqtt-support.md).

The server's types are in the namespace `MqttWire.Server`, in the package `MqttWire.Server`. The
client's and the shared types are in the namespace `MqttWire`, in the package `MqttWire`, which
`MqttWire.Server` brings in. A server host usually needs both namespaces.

## The server

A host registers the server, maps its endpoint, and implements one handler for all connections.
[Getting started](getting-started.md) walks through a first host.

The server has five kinds of API:

| Kind | What it is | Examples |
|---|---|---|
| [Setup](#setup) | Registers the server and maps its endpoint. | `AddMqttWireServer`, `MapMqttWire` |
| [The handler](#the-handler) | The interface you implement. The server calls it. | `OnConnectAsync`, `OnSubscribe`, `OnPublish` |
| [Results](#results) | What the handler answers. | `MqttConnectResult.Accept`, `MqttSubscribeResult.Granted` |
| [The connection](#the-connection) | One client's connection, given to every call of the handler. | `TrySend`, `Close`, `State` |
| [Options](#options) | The limits and the MQTT 5 features a host turns on. | `MaxOutgoingBytes`, `MaxSessionExpiryInterval` |

### Setup

| API | Purpose |
|---|---|
| `services.AddMqttWireServer<THandler>(configure)` (`MqttWireServiceCollectionExtensions`) | Registers the handler as a singleton, the options, the server and the meter factory, and ties the server to the host: when the host stops, every connection is closed with `0x8B`, or aborted when a write to it is in progress, and the server waits for them to end. `configure` sets the [options](#options), and is optional. The handler must not depend on scoped services. |
| `app.MapMqttWire(pattern)` (`MqttWireEndpointRouteBuilderExtensions`) | Maps the endpoint, for example `"/mqtt"`, and returns its `IEndpointConventionBuilder`, for authorization, rate limiting and other conventions. `app.UseWebSockets()` must come before it. A request that is not a WebSocket request, or does not ask for the sub-protocol `mqtt`, is answered with HTTP 400; once the server is stopping, with HTTP 503. |
| `MqttWireServer` | The server, from dependency injection: see [below](#the-server-object). |

An invalid option throws `OptionsValidationException` when the server is first resolved, or at
the latest when the host starts, which then does not start.

The server reports metrics through one meter, `MqttWire.Server`; nothing is counted until
somebody listens. [Metrics](metrics.md) lists the instruments and their tags.

### The handler

`IMqttWireHandler` is the interface you implement: one object for every connection. The server
calls it at set moments.

| Method | Called when | In the GroupChat sample |
|---|---|---|
| `ValueTask<MqttConnectResult> OnConnectAsync(MqttConnectRequest request, CancellationToken cancellationToken)` | A client sends CONNECT. It may take time and do I/O; the token fires after about 10 seconds, when the client goes away or when the server stops. With enhanced authentication it is called once more for every answer of the client's ([Enhanced authentication](server.md#enhanced-authentication)). | Takes the user name as the member's name. |
| `MqttAdmitResult OnAdmit(MqttWireConnection connection, MqttWireConnection? replaces)` | The client is let in. It runs inside the server's admission step, which lets one connection per client id in: it must be quick and must not call back into the server. `replaces` is the connection that has the same client id, or `null`. | Accepts. |
| `MqttSubscribeResult OnSubscribe(MqttWireConnection connection, string topicFilter, MqttSubscribeOptions options)` | The client subscribes to a filter, once for each filter of a SUBSCRIBE. `options` holds the QoS and the MQTT 5 options it asked for. | Grants a group's topic and subscribes the connection in the router. |
| `void OnUnsubscribe(MqttWireConnection connection, string topicFilter)` | The client unsubscribes from a filter. | Unsubscribes the connection in the router. |
| `MqttPublishResult OnPublish(MqttWireConnection connection, in MqttPublish publish)` | The client publishes. `publish` is valid only during the call. | Lets only a member publish to its group, and sends the message on with the router. |
| `void OnClosed(MqttWireConnection connection, MqttCloseReason reason)` | A connection `OnAdmit` accepted has ended. Called exactly once for it, after every other call for it. | Removes the connection from the router. |

`OnSubscribe`, `OnUnsubscribe` and `OnPublish` are called one at a time for a connection, in the
order the packets arrived, and must return quickly. What happens when a method of the handler
throws depends on the method:

| Method that throws | What happens |
|---|---|
| `OnConnectAsync`, `OnAdmit` | The connection is refused with CONNACK `0x83`, and the exception is logged. It was never admitted, so `OnClosed` is not called for it: clean up what you set up for it before you throw. |
| `OnSubscribe`, `OnUnsubscribe`, `OnPublish` | The connection is closed with `0x83`, and `OnClosed` reports `HandlerThrew`. |
| `OnClosed` | The exception is logged, and the connection still ends. |

The server keeps no record of subscriptions and sends nothing on by itself: where a message goes
is the handler's decision, or [the router's](#the-router) when the handler uses one.

### Results

Each result type fails closed: only the members that accept do, and `default` is a refusal with
`0x87` (not authorized), so a handler that returns `default` lets nothing through.

| Type | Members | Purpose |
|---|---|---|
| `MqttConnectResult` | `Accept(state, userProperties)` | Accepts the client. `state` is your object for the connection, read back as `connection.State`; the user properties go into the CONNACK. Both are optional. |
| | `Accept(state, userProperties, authenticationData)` | Accepts a client that authenticated with a method, with the data that ends the exchange, at most 2,048 bytes, in the CONNACK. |
| | `Continue(authenticationData, state)` | Sends a challenge of an enhanced authentication, and calls `OnConnectAsync` again with the client's answer. `state` comes back as `request.AuthenticationState`. At most 8 challenges, each with at most 2,048 bytes. |
| | `Refuse(reasonCode, reasonString)` | Refuses the client: the CONNACK carries the code, `0x80` or above, and the reason string, cut to 256 UTF-8 bytes. |
| `MqttAdmitResult` | `Accepted`, `Refuse(reasonCode, reasonString)` | Your answer from `OnAdmit`. Accepting a connection that `replaces` another closes the other with "session taken over". |
| `MqttSubscribeResult` | `Granted(qos)`, `NotAuthorized`, `Refuse(reasonCode, reasonString)` | Your answer from `OnSubscribe`. The SUBACK carries the lowest of the granted QoS, the QoS the client asked for and `MaxQoS`. |
| `MqttPublishResult` | `Accepted`, `Refuse(reasonCode, reasonString)` | Your answer from `OnPublish`. The server sends it in the form the message's QoS calls for. |

`Refuse` throws `ArgumentOutOfRangeException` for a reason code below `0x80`, and
`ArgumentException` for a reason string with U+0000 or an unpaired surrogate.

### The connect request

`MqttConnectRequest` is the CONNECT as `OnConnectAsync` needs it. It owns copies of what the
CONNECT held, so it can be used across awaits.

| Property | Type | Purpose |
|---|---|---|
| `ClientId` | `string` | The client id: never empty, at most 256 UTF-8 bytes, without control characters. The server assigns none: a CONNECT without a valid one is refused with `0x85` before the handler is asked. |
| `UserName` | `string?` | The user name, or `null` when the client sent none. |
| `HasPassword` | `bool` | Whether the client sent a password; an empty password is a password. |
| `Password` | `ReadOnlyMemory<byte>` | The password bytes. |
| `UserProperties` | `IReadOnlyList<MqttWireUserProperty>` | The user properties the client sent, in order. |
| `RemoteEndPoint` | `IPEndPoint?` | The client's address, or `null` when it is not known. |
| `IsSecure` | `bool` | Whether the WebSocket request came over HTTPS. |
| `HttpContext` | `HttpContext` | The WebSocket request: headers, cookies and the authenticated user. It is the request's own object, valid while the connection lives: take what you need from it during `OnConnectAsync`. |
| `CleanStart` | `bool` | Whether the client asked for a clean start; `false` when it asked to resume its session. |
| `SessionExpiryInterval` | `TimeSpan` | The Session Expiry Interval the client asked for, before the server caps it to `MaxSessionExpiryInterval`. |
| `AuthenticationMethod` | `string?` | The Authentication Method the CONNECT named, or `null`. Set only while `EnhancedAuthentication` is on. |
| `AuthenticationData` | `ReadOnlyMemory<byte>` | The data of the step `OnConnectAsync` is asked about: the CONNECT's in the first call, then the client's answer to the last challenge. |
| `AuthenticationState` | `object?` | What you handed to `Continue` in the step before; `null` in the first call. |

### The connection

`MqttWireConnection` is one client's connection, the same object in every call of the handler for
it. With [sessions](server.md#sessions) it stays the same object while the client is away and
after it comes back.

| Member | Purpose |
|---|---|
| `ClientId` | The client id. |
| `State` | The object you gave `MqttConnectResult.Accept`. The server never looks at it. |
| `SessionPresent` | Whether this connection's CONNACK says Session Present 1: true, from `OnAdmit` on, for the new connection of a client that resumed its session. |
| `IsConnected` | Whether the connection has a link to its client now: `false` for a session whose client is away, and for a connection that has ended. You need not look before you send. |
| `TrySend(topic, payload, qos)` | Hands a message to the connection. See [Sending](#sending). |
| `Close(reason, reasonString)` | Ends the connection, from any thread and any number of times. It never waits for the network: the client is sent DISCONNECT with the reason code when nothing is being written, and the socket is aborted otherwise. `OnClosed` reports `ClosedByHost`, unless the connection was already ending for another reason. On a connection with a session, it ends the session. |

### Sending

`TrySend` returns at once, whatever the network does. It keeps the topic and the payload you give
it and does not copy them, so one payload can go to any number of connections: do not change it
afterwards.

| Overload | Purpose |
|---|---|
| `TrySend(topic, payload, qos)` | Sends a message with the retain flag 0 and no property. The QoS is lowered only to `MaxQoS`: sending at no higher QoS than you granted is yours to do. |
| `TrySend(topic, payload, qos, retain)` | The same, with the retain flag you give. |
| `TrySend(topic, payload, qos, retain, expiresIn)` | The same, with a lifetime: the message is written with what is left of it, and dropped should it still wait when it ends. A lifetime of zero or less answers `Expired`. |
| `TrySend(topic, payload, qos, retain, expiresIn, properties)` | The same, with properties (`MqttMessageProperties`, below). |
| `TrySend(topic, payload, qos, retain, expiresIn, properties, subscriptionIdentifier)` | The same, with the Subscription Identifier of the subscription the message is for, from 1 to 268,435,455; 0 for none. For a server with `SubscriptionIdentifiers` on. See [Subscription identifiers](server.md#subscription-identifiers). |

What `TrySend` answers (`MqttSendResult`):

| Result | Meaning |
|---|---|
| `Taken` | The message is accepted, not delivered: it is written when the socket allows, and dropped if the connection ends first. For a session whose client is away, it waits for the client. |
| `NotOpen` | The connection is not open: not yet, or closing, or closed. Nothing changed. |
| `TooLarge` | The message is larger than the client accepts, than `MaxOutgoingBytes`, or than MQTT can carry. The connection is being closed with `0x95`. |
| `Evicted` | The connection could not keep up: the message would have passed `MaxOutgoingMessages`, `MaxOutgoingBytes` or `MaxTotalOutgoingBytes`. The connection is being closed with `0x97`. |
| `Expired` | The message had expired already. Nothing changed. |

`MqttTopic` is a topic name encoded once. Keep one for a topic you send to often.

| Member | Purpose |
|---|---|
| `MqttTopic.Create(string)` | Encodes a topic. Throws `ArgumentException` for an empty topic, one with `+`, `#` or U+0000, or one over 65,526 UTF-8 bytes. |
| `MqttTopic.Create(ReadOnlySpan<byte>)` | The same from UTF-8 bytes, which it copies. |
| `Utf8` | The topic's bytes, which never change. |
| `ToString()` | The topic as a string. Allocates. |

`MqttMessageProperties` holds the properties of a message a host keeps and sends: one array of
the encoded properties, shared by every connection it is handed to. The `default` value has none.
See [Properties](server.md#properties-a-request-and-its-answer).

| Member | Purpose |
|---|---|
| `MqttMessageProperties.Create(in MqttPublishProperties)` | Builds them from values. |
| `MqttMessageProperties.CopyFrom(in MqttPublish)` | Copies those of a publish, leaving out the Message Expiry Interval, which `TrySend` takes as `expiresIn`. |
| `IsEmpty`, `Length` | Whether there are none, and their encoded size in bytes. |
| `PayloadFormat`, `ContentType`, `ResponseTopic`, `CorrelationData`, `UserProperties` | Read them back, as [`MqttPublish`](#receiving) does. |
| `GetContentType()`, `GetResponseTopic()` | The same as strings, or `null`. |
| `Encoded` | The properties as MQTT encodes them, without their length: empty for none. For a store that keeps them as one column. |
| `MqttMessageProperties.TryDecode(encoded, out properties)` | Checks such bytes as the codec checks a packet's and copies them. `false` for bytes that do not decode, a property that is there twice (user properties may repeat), and a Message Expiry Interval, Subscription Identifier or Topic Alias, which the type never holds. Never throws for bad bytes. |

### The server object

`MqttWireServer`, from dependency injection; your handler may take it in its constructor.

| Member | Purpose |
|---|---|
| `TryGetConnection(clientId, out connection)` | Finds the connection that has a client id, from its admission until just before its `OnClosed`, so it may be closing already. |
| `ConnectionCount` | The number of connections, from their admission until just before their `OnClosed`, so a closing one included. |

Both take the lock `OnAdmit` runs under for a moment: never call them while you hold a lock of
your own that your `OnAdmit` also takes.

### Options

The options of the server (`MqttWireServerOptions`). The deadlines and the other bounds are fixed.

| Option | Default | Purpose |
|---|---|---|
| `MaxQoS` | `ExactlyOnce` | The highest QoS accepted from clients and used towards them: `AtLeastOnce` or `ExactlyOnce`. |
| `MaxPublishPayloadBytes` | 65,536 | The largest payload a client may publish, from 1 to 16,777,216. |
| `MaxOutgoingMessages` | 1,000 | How many messages may wait for one client. A client that falls further behind is disconnected. |
| `MaxOutgoingBytes` | 1,048,576 | How many bytes may wait for one client, at least 65,536: the topic, the properties and the payload of every message taken and not yet written. A client that falls further behind is disconnected. |
| `MaxConnections` | `null` (no limit) | How many connections the server admits at once. A client past it is refused with `0x97`. |
| `MaxTotalOutgoingBytes` | `null` (no limit) | How many bytes may wait for all clients together, at least `MaxOutgoingBytes`. Past it, the clients that have the most waiting are disconnected first. |
| `MaxSessionExpiryInterval` | `TimeSpan.Zero` (no sessions) | The longest the server keeps the session of a client that is away. See [Sessions](server.md#sessions). |
| `SubscriptionIdentifiers` | `false` | Whether clients may tag subscriptions with an identifier, which the handler then puts on their messages. See [Subscription identifiers](server.md#subscription-identifiers). |
| `EnhancedAuthentication` | `false` | Whether clients may authenticate with a method, in an exchange the handler runs. See [Enhanced authentication](server.md#enhanced-authentication). |

### Why a server connection ended

What `OnClosed` reports (`MqttCloseReason`):

| Reason | Meaning |
|---|---|
| `ClientDisconnected` | The client sent DISCONNECT. |
| `ConnectionLost` | The link ended without a DISCONNECT: the client went away, a write failed, or a fault inside the server ended it (logged as an error). |
| `MalformedPacket` | The client sent a malformed packet. |
| `ProtocolError` | The client broke the protocol, or sent what the server does not take: a packet too large, a topic alias, a QoS above `MaxQoS`, or a subscription identifier the server does not take. |
| `KeepAliveTimedOut` | The client sent nothing within one and a half times its keep-alive. |
| `PartialPacketTimedOut` | A packet stayed incomplete for too long. |
| `WriteTimedOut` | A write to the client took too long. |
| `AcknowledgementTimedOut` | The client did not acknowledge a packet in time. |
| `OutgoingLimitPassed` | More waited for the client than the options allow, or it held the most when all clients together reached `MaxTotalOutgoingBytes`. |
| `ReceiveMaximumPassed` | The client sent more unacknowledged QoS 1 and 2 publishes than its receive maximum allows. |
| `MessageTooLargeToSend` | A message handed to `TrySend` was larger than the client accepts, or than `MaxOutgoingBytes`. |
| `TakenOver` | A new connection with the same client id took its place. |
| `ClosedByHost` | You called `Close`. |
| `HandlerThrew` | `OnSubscribe`, `OnUnsubscribe` or `OnPublish` threw. |
| `ServerStopping` | The server is stopping: the connection was closed with `0x8B`, or aborted when a write to it was in progress. |
| `SessionResumed` | The client resumed the session of the connection it replaces: your connection for that session carries on, and this one is no longer yours to use. |
| `SessionExpired` | The client did not come back within its Session Expiry Interval. |

## The router

`MqttTopicRouter` is the optional table of subscriptions a handler routes with: exact topics,
shared subscriptions and retained messages. The server does not know it; a handler creates one and
calls it after its own checks. Every member is safe to call from any thread. See
[Routing with MqttTopicRouter](router.md).

| Method | Purpose | Called from |
|---|---|---|
| `new MqttTopicRouter()`, `new MqttTopicRouter(options)` | Creates a router, with the default options or yours. A negative limit throws. | |
| `Subscribe(connection, topicFilter, options)` | Subscribes a connection to an exact topic with the options the client asked for, or replaces them, and sends the topic's retained message when they say so. Returns `false`, and adds nothing, for a filter with a wildcard, a shared subscription while they are off, a topic no message can be sent to, or a connection that has ended. | `OnSubscribe` |
| `Subscribe(connection, topicFilter, qos)` | The same with no option, for a subscription you make yourself. | `OnAdmit` on |
| `Unsubscribe(connection, topicFilter)` | Removes a subscription, or a membership of a shared group. Returns `false` when there was none. | `OnUnsubscribe` |
| `Remove(connection)` | Removes every subscription and membership of a connection, and returns how many. The router sends to a connection until this is called. | `OnClosed`, always |
| `PublishFrom(publisher, publish)` | Sends a client's publish to every subscriber of its topic, each at the lower of the message's QoS and its grant; leaves the publisher out when its subscription asked for No Local; gives a subscriber that asked for Retain As Published the publish's retain flag. Copies the payload once, for all. Returns how many took it. | `OnPublish` |
| `Publish(publish, except)` | The same, but leaves out `except` whatever it asked for, for a rule of your own. | `OnPublish` |
| `Publish(topic, payload, qos, except)` | Sends a message of your own. The payload is referenced, not copied. | Anywhere |
| `Publish(topic, payload, qos, expiresIn, properties, except)` | The same with a lifetime and properties. | Anywhere |
| `Retain(publish)` | Keeps a publish that has the retain flag as its topic's retained message; one with an empty payload removes it. Returns an `MqttRetainResult`. Call it before the publish is sent on. | `OnPublish` |
| `Retain(publish, out stored)` | The same, and hands out the message as the router keeps it, for a host that writes retained messages to a storage of its own. | `OnPublish` |
| `Retain(topic, payload, qos, expiresIn, properties)` | Keeps a message of your own, such as one loaded from storage at start. The payload is copied. | Anywhere |
| `LoadRetainedAsync(cancellationToken)` | With a store (`RetainedMessageStore`), reads it into memory and returns how many messages it kept. A load that fails or is canceled leaves nothing behind and may be called again. Throws `InvalidOperationException` without a store, while another load runs, after one has succeeded, after a stop, and for a storage past the router's limits; `InvalidDataException` for a record the router could not have written. Until it has succeeded, `Retain` throws `InvalidOperationException` for a message that has the retain flag. | Before the server takes connections |
| `StopRetainedAsync(cancellationToken)` | Saves what is left, then ends the saving for good, and returns how many topics were not saved: 0 when the storage holds what the memory holds. Once it has completed the router never calls the store again. Canceling the token cancels the `SaveAsync` in progress, waits for it, and returns; it never throws for that. A second call returns the first one's task. 0 at once without a store or a load; throws `InvalidOperationException` while a load runs. | In a `finally`, when the host ends |
| `UnsavedRetainedChanges` | How many topics wait to be saved or are in a save that has not ended. 0 without a store. | A health check or a metric |
| `IsSubscribed(connection, utf8Topic)` | Whether a connection is subscribed to exactly this topic, for a host that lets only subscribers publish. Takes no lock and makes no string. | `OnPublish` |
| `CountSubscribers(utf8Topic)` | How many connections are subscribed to a topic itself; members of its shared groups are not counted. | Anywhere |
| `SharedMessagesDropped` | How many messages a shared group had to send and no member of it took. | Anywhere |

The options of a router (`MqttTopicRouterOptions`):

| Option | Default | Purpose |
|---|---|---|
| `MaxRetainedMessages` | 10,000 | The most topics that have a retained message at once. 0 keeps none. |
| `MaxRetainedBytes` | 16 MiB | The most bytes the retained messages hold together: the topic, the payload and the encoded properties of each. |
| `RetainedMessageStore` | `null` | An `IMqttRetainedMessageStore` the retained messages are loaded from and saved to, so that they outlive the process. See [Keeping retained messages across a restart](router.md#keeping-retained-messages-across-a-restart). The router never disposes it. |
| `SharedSubscriptions` | `false` | Whether the router keeps shared subscriptions, `$share/{group}/{topic}`. See [Shared subscriptions](router.md#shared-subscriptions). |
| `SharedSubscriptionPolicy` | `RoundRobin` | An `MqttSharedSubscriptionPolicy`: which member of a group gets each message: `RoundRobin`, `LeastQueued` (the member whose client has the fewest bytes waiting) or `Random`. |

What `Retain` answers (`MqttRetainResult`):

| Result | Meaning |
|---|---|
| `Stored` | The message is kept, in place of the topic's last one. Also the answer for the same payload and QoS with other properties, and for a message with a lifetime, which starts its lifetime again. A host with storage writes `stored`. |
| `Unchanged` | Nothing changed: the payload, the QoS and the properties are those of the kept message and neither has a lifetime, or there was no message to remove. In the second case `stored` is the `default` value, with an empty topic. Nothing to write. |
| `Cleared` | An empty payload, or a lifetime of zero or less, removed the topic's retained message. `stored` holds the topic, with an empty payload: a host with storage deletes it. |
| `NotRetained` | The publish has no retain flag, or its topic is one the router adds no subscription for: one that begins with `$share/`, or one over 65,526 bytes. Nothing changed. |
| `Full` | The message would pass `MaxRetainedMessages` or `MaxRetainedBytes`; what was kept stays. Refuse the publish with `0x97` and do not send it on. |

`MqttRetainedMessage`, what `Retain(publish, out stored)` hands out, has `Topic`, `Payload`, `QoS`,
`MessageExpiryInterval` and `Properties`. Its topic and payload are the router's own copies, and
stay valid after `OnPublish` returns.

The store a host implements, `IMqttRetainedMessageStore`, and what passes through it:

| Member | Purpose |
|---|---|
| `IMqttRetainedMessageStore.LoadAsync(cancellationToken)` | Gives every record the storage holds, in any order, one for each topic. Called by `LoadRetainedAsync`, once for each attempt. |
| `IMqttRetainedMessageStore.SaveAsync(changes, cancellationToken)` | Makes the storage hold, for each topic of the batch, the record given or none. Must be repeatable: a call that throws is followed by others with the same topics. When its task has ended, nothing of the call may be written any more. The router makes one call at a time; the token is canceled only by a stop. The list is valid until the task has ended. |
| `MqttRetainedRecord(topic, payload, qos, expiresAt, properties)` | A retained message as a storage holds it: `Topic`, `Payload`, `QoS`, `ExpiresAt` (UTC, `null` for none) and `Properties`. Throws `ArgumentException` for the default topic, a QoS that is not 0, 1 or 2, and an empty payload. The router copies the payload it is given at a load. |
| `MqttRetainedChange` | One topic of a batch: `Topic`, and `Record`, the record the topic has, or `null` when it has none any more. |

## The client

`MqttWireClient` is a general MQTT 5 client over WebSockets. One instance is one connection: it
never reconnects. `MqttWireReconnectingClient` is the opt-in client that does. Both run wherever
.NET 10 or .NET 11 runs, Blazor WebAssembly included. [Getting started](getting-started.md)
builds a first client with each, and [The client](client.md) covers the rest.

### Connecting

| Member | Purpose |
|---|---|
| `new MqttWireClient(options)` | Creates a client. The options are checked here: a bad one throws. |
| `ConnectAsync(cancellationToken)` | Opens the link, sends CONNECT and waits for the CONNACK, at most 10 seconds. Returns an `MqttConnectAck` for every outcome of the network and the server. It throws `InvalidOperationException` when it was called before (a client serves one connection) or when the `Session` is held by another client that is connected, `ObjectDisposedException` for a disposed client, and `OperationCanceledException` for the caller's own cancellation; an exception thrown by `ConfigureWebSocket` comes out of it as it is. After a failure, thrown or reported, the client is finished; a new connection needs a new client. |
| `IsConnected` | Whether the client is connected: from an accepting CONNACK until the end of the connection begins. |
| `DisposeAsync()` | Ends the connection and waits until it has ended: sends DISCONNECT `0x00` and closes the link, waiting at most two seconds for the server, or cancels a connect in progress. Calling it again only waits. |

The options of a client (`MqttWireClientOptions`):

| Option | Default | Purpose |
|---|---|---|
| `Uri` | | The server's address, an absolute `ws` or `wss` URI. Required. |
| `ClientId` | | The client id: not empty, at most 65,535 UTF-8 bytes. Required. |
| `UserName`, `Password` | `null` | Sent in CONNECT. |
| `KeepAlive` | 15 s | From 1 to 65,535 s: a quiet connection is checked with a ping, and counts as lost when the server does not answer. |
| `MaxIncomingPacketBytes` | 1,048,576 | The largest packet the client accepts, from 4,096 to 268,435,460 bytes. Announced to the server. |
| `ConfigureWebSocket` | `null` | Configures the `ClientWebSocketOptions` before the link opens: request headers, TLS, a proxy. In Blazor WebAssembly the browser supports only part of them. |
| `OnMessage` | `null` | The [message handler](#receiving). It runs on the read loop: it must not wait synchronously for a request to this client. If it throws, the client ends the connection. |
| `OnClosed` | `null` | Called once at the end of a connection that was reported as connected, with an [`MqttClientCloseInfo`](#why-a-client-connection-ended). It must not wait synchronously for `DisposeAsync`. |
| `Session` | `null` | An `MqttClientSession` that keeps the client's side of a session across clients. See [Sessions](#sessions). |
| `AuthenticationMethod` | `null` | The Authentication Method of an enhanced authentication. See [Authenticating with a challenge](client.md#authenticating-with-a-challenge). |
| `AuthenticationData` | empty | The data of the exchange's first step, sent in CONNECT. Needs a method. |
| `OnAuthenticate` | `null` | An `MqttAuthenticationHandler` that answers each challenge of the server's: `ReadOnlyMemory<byte> (ReadOnlySpan<byte> challenge)`. Runs on the read loop. |
| `OnAuthenticated` | `null` | An `MqttAuthenticatedHandler` that checks the server's last word, the data of the accepting CONNACK, before the client is connected: `bool (ReadOnlySpan<byte> authenticationData)`. `false` or an exception ends the connect with `AuthenticationFailed`. |

What `ConnectAsync` reports (`MqttConnectAck`):

| Property | Purpose |
|---|---|
| `IsConnected` | Whether the client is connected. |
| `Failure` | Why not: `ConnectRefused`, `Unreachable`, `ConnectTimedOut`, `ProtocolError` or `AuthenticationFailed`; `null` when connected. |
| `ReasonCode`, `ReasonString` | The CONNACK's; `UnspecifiedError` when no valid CONNACK arrived. |
| `SessionPresent` | Whether the server kept the session the client asked to resume. |
| `UserProperties` | The CONNACK's user properties. |
| `AuthenticationMethod`, `AuthenticationData` | The CONNACK's, the server's last word of an enhanced authentication. |
| `Exception` | The network error behind `Unreachable`, or what is behind `AuthenticationFailed`. |

### Publishing and subscribing

| Method | Purpose |
|---|---|
| `PublishAsync(topic, payload, qos)` | Publishes and waits for the acknowledgement: the PUBACK at QoS 1, the PUBCOMP at QoS 2. At QoS 0 it completes at once, when the message is handed to the send path. The payload is copied before it returns. |
| `PublishAsync(topic, payload, qos, expiresIn, properties)` | The same with a lifetime (the Message Expiry Interval, in whole seconds, or `null`) and [properties](#publish-properties). A bad one throws and sends nothing. |
| `TryPublish(topic, payload, qos, out failure)` | Publishes and keeps nothing for the acknowledgement, for a caller that does not need it. Returns `true` when the message was taken, and `false` with the reason when nothing was sent. Allocates nothing in the steady state. |
| `TryPublish(topic, payload, qos, expiresIn, properties, out failure)` | The same with a lifetime and properties. |
| `SubscribeAsync(topicFilter, qos, cancellationToken)` | Subscribes to a filter. `GrantedQoS` of the result is the QoS the server granted. |
| `SubscribeAsync(topicFilter, qos, subscriptionIdentifier, cancellationToken)` | The same with a Subscription Identifier, from 1 to 268,435,455, which the server sends back with the subscription's messages. |
| `UnsubscribeAsync(topicFilter, cancellationToken)` | Unsubscribes from a filter. |

The messages of `PublishAsync` and `TryPublish` go out in the order of the calls.

A request's outcome (`MqttRequestResult`) has `Status`, the server's `ReasonCode`, `IsSuccess`
(the exchange completed and the code is not a refusal) and `GrantedQoS` (for a subscribe). The
status (`MqttRequestStatus`):

| Status | Meaning |
|---|---|
| `Completed` | The exchange ended; `ReasonCode` is the server's. |
| `ConnectionLost` | The connection ended first: the server may or may not have received the request. |
| `NotConnected` | The client is not connected. Nothing was sent. |
| `ReceiveMaximumReached` | The server's Receive Maximum of unacknowledged messages is reached. Nothing was sent. |
| `PacketTooLarge` | The packet is larger than the server accepts. Nothing was sent. |
| `QoSNotSupported` | The server does not support the QoS. Nothing was sent. |
| `NoFreePacketIdentifier` | All 65,535 packet identifiers are in use. Nothing was sent. |
| `SendQueueFull` | 1 MiB of publishes already waits for a slow link. Nothing was sent; trying again later may succeed. |
| `SubscriptionIdentifiersNotSupported` | The server announced that it supports no Subscription Identifier. Nothing was sent. |

### Publish properties

`MqttPublishProperties` gives a publish its properties. It is a `ref struct`: build it in the
call.

```csharp
await client.PublishAsync("some/request", payload, MqttQoS.AtLeastOnce, expiresIn: TimeSpan.FromSeconds(30),
    new MqttPublishProperties { ResponseTopic = "some/answers", CorrelationData = requestId });
```

| Property | Purpose |
|---|---|
| `PayloadFormat` | `Unspecified` or `Utf8`. MqttWire does not check that a `Utf8` payload is. |
| `ContentType` | A MIME type or the like, or `null`. |
| `ResponseTopic` | Where to answer, or `null`. |
| `CorrelationData` | Bytes that tie the answer to the request. |
| `UserProperties` | Name and value pairs (`MqttWireUserProperty`), in order. |

### Receiving

`OnMessage` is an `MqttMessageHandler`: `void (in MqttPublish message)`. An `MqttPublish` is valid
only while the handler runs: copy what must outlive it. The server's `OnPublish` gets the same type.

| Member | Purpose |
|---|---|
| `Topic`, `Payload` | The topic and the payload, as bytes. |
| `GetTopic()` | The topic as a string. Allocates. |
| `QoS`, `Retain` | The QoS and the retain flag. |
| `MessageExpiryInterval` | What is left of the message's lifetime, or `null` for one that does not expire. |
| `PayloadFormat`, `ContentType`, `ResponseTopic`, `CorrelationData` | The properties, as bytes; empty when the message has none. |
| `GetContentType()`, `GetResponseTopic()` | The same as strings, or `null`. |
| `UserProperties` | An `MqttUserPropertyEnumerator`: enumerates the user properties in order, without allocating. Each is an `MqttUtf8UserProperty` with `Name` and `Value` as bytes, `GetName()`, `GetValue()` and `ToUserProperty()`. |
| `SubscriptionIdentifiers` | An `MqttSubscriptionIdentifierEnumerator`: enumerates the Subscription Identifiers of the subscriptions the message is for (`uint`), without allocating. |

Both enumerators are structs with `GetEnumerator()`, which returns the enumerator itself so that
`foreach` takes it, `MoveNext()` and `Current`: an `MqttUtf8UserProperty` or a `uint`.

```csharp
foreach (MqttUtf8UserProperty property in message.UserProperties)
{
    Log(property.GetName(), property.GetValue());
}
```

### Sessions

`MqttClientSession` keeps the client's side of a session across `MqttWireClient` instances. Give
the same one to each client you connect, one at a time. See
[Client sessions](client.md#client-sessions).

| Member | Purpose |
|---|---|
| `new MqttClientSession(expiryInterval)` | Creates a session that asks for this Session Expiry Interval: more than zero, whole seconds. |
| `ExpiryInterval` | The interval the session asks for. |
| `GrantedExpiryInterval` | The interval the server said it uses in the last CONNACK; `null` before the first connection. |

### The reconnecting client

`MqttWireReconnectingClient` makes a new `MqttWireClient` for every attempt, backs off between
attempts, and subscribes again to what you subscribed to through it, as `SubscribeAsync` below
says. It stops when retrying cannot help, such as a bad password. See
[Reconnecting client](client.md#reconnecting-client).

| Member | Purpose |
|---|---|
| `new MqttWireReconnectingClient(options)` | Creates the client. The options are checked here. |
| `StartAsync(cancellationToken)` | Starts the cycle. Completes with the CONNACK of the first connection, or with the refusal that stopped the client (see `OnStopped`); every other failure is retried, so it waits until a connection is made. The token stops the client while the start is pending. |
| `SubscribeAsync` | As on `MqttWireClient`, and remembered when the server grants it: the subscription is made again, with its QoS and Subscription Identifier, on every new connection that does not resume a session (see `SessionExpiryInterval` below). A subscribe that fails, `NotConnected` included, is not remembered. |
| `UnsubscribeAsync` | As on `MqttWireClient`, and forgotten whatever the outcome: a call while disconnected answers `NotConnected` and still forgets the filter. A session that kept it is unsubscribed from it on the next connection that resumes it. |
| `PublishAsync`, `TryPublish` | As on `MqttWireClient`. Nothing is queued while disconnected: a publish then answers `NotConnected`. |
| `DisposeAsync()` | Stops everything at once and waits until it has stopped. Do not wait for it inside a callback. |

The options (`MqttWireReconnectOptions`):

| Option | Default | Purpose |
|---|---|---|
| `ClientOptions` | | Builds the options of each connection; called before every attempt, so an expired token can be replaced. The options it returns must leave `OnMessage` and `OnClosed` unset, and `Session` too when `SessionExpiryInterval` is set. Required. |
| `InitialDelay` | 500 ms | The delay before the first retry; each later retry doubles it, with a random part of ±20 %. |
| `MaxDelay` | 15 s | The longest delay, and how long a connection must last for the next retry to wait only `InitialDelay` again. |
| `SessionExpiryInterval` | `TimeSpan.Zero` (no session) | Over zero, the client keeps one session for its lifetime, and what was in flight is sent again. On Session Present 1 it does not subscribe again to what the server confirmed, but it does subscribe again to a filter the server may not hold: one whose subscribe again, or whose replacement, the end of a connection left unanswered. It also unsubscribes from a filter the server may keep and the client does not remember: one forgotten while away, one whose unsubscribe was left unanswered, and one whose first subscribe was left unanswered or cancelled. On Session Present 0 it subscribes again to everything it remembers. |
| `OnConnected` | `null` | Called for each connection, after the subscriptions were made again, with an `MqttConnectedInfo`: `IsReconnect` (false for the first) and `Ack`. A reconnect is your signal to catch up. |
| `OnDisconnected` | `null` | Called once for the end of each connection `OnConnected` reported, with an `MqttClientCloseInfo`. |
| `OnSubscriptionRefused` | `null` | Called with the filter and the result when the server refused a subscription that was made again. It is no longer remembered. |
| `OnStopped` | `null` | Called once with the refusal that ended the client for good: `0x84`, `0x85`, `0x86`, `0x87` or `0x8A`. |
| `OnMessage` | `null` | The message handler. If it throws, that connection ends and the client connects again. |
| `OnCallbackError` | `null` | Called with an exception another callback or `ClientOptions` threw. The client carries on. |

The callbacks run one at a time: none may wait synchronously for a request to the client.

### Why a client connection ended

`OnClosed` and `OnDisconnected` are given an `MqttClientCloseInfo`: `Reason`, `ReasonCode` (of the
DISCONNECT received or sent), `ReasonString` (of the DISCONNECT received) and `Exception`.

| Reason (`MqttClientCloseReason`) | Meaning |
|---|---|
| `Disposed` | You disposed the client. |
| `ServerDisconnected` | The server sent DISCONNECT. |
| `ConnectionLost` | The link ended or a read failed. |
| `WriteFailed` | A write failed. |
| `KeepAliveTimedOut` | The server did not answer a ping in time. |
| `AcknowledgementTimedOut` | The server left a request unacknowledged for too long. |
| `MessageHandlerThrew` | `OnMessage` threw. |
| `ProtocolError` | The server sent a packet the client cannot accept. |
| `Unreachable`, `ConnectTimedOut`, `ConnectRefused`, `AuthenticationFailed` | A connect failed. Only `MqttConnectAck.Failure` reports these. |
| `None` | Only a `default` `MqttClientCloseInfo` carries it. The client never reports it. |

## Shared types

These are in the `MqttWire` namespace and package, and both sides use them.

| Type | Values or members | Purpose |
|---|---|---|
| `MqttQoS` | `AtMostOnce` (0), `AtLeastOnce` (1), `ExactlyOnce` (2) | The quality of service of a message or a subscription. |
| `MqttReasonCode` | See [below](#reason-codes) | The reason codes of MQTT 5, 2.4. |
| `MqttSubscribeOptions` | `new MqttSubscribeOptions(qos, noLocal = false, retainAsPublished = false, retainHandling = SendOnSubscribe, subscriptionIdentifier = 0)`, `QoS`, `NoLocal`, `RetainAsPublished`, `RetainHandling`, `SubscriptionIdentifier`, `WithQoS(qos)` | What a client asked for one filter. `OnSubscribe` gets it, and passes it to the router; `WithQoS` gives the same options at a lower QoS, for a host that grants less. The constructor is for a subscription a host makes itself, or for a test; it throws `ArgumentOutOfRangeException` for a QoS or a retain handling out of range, or an identifier over 268,435,455. |
| `MqttRetainHandling` | `SendOnSubscribe`, `SendIfNew`, `DoNotSend` | When a subscriber is sent the topic's retained message: at every subscribe, only when the subscription is new, or never. |
| `MqttPayloadFormat` | `Unspecified`, `Utf8` | The Payload Format Indicator. |
| `MqttWireUserProperty` | `new MqttWireUserProperty(name, value)`, `Name`, `Value` | A user property as strings, for a CONNECT, a CONNACK or a publish. |
| `MqttPublish` | See [Receiving](#receiving) | A message received: by the client's `OnMessage`, and by the server's `OnPublish`. |

`MqttWireUserProperty`, `MqttRequestResult`, `MqttConnectedInfo` and `MqttClientCloseInfo` are
record structs, with value equality and a public constructor:
`MqttRequestResult(status, reasonCode)`, `MqttConnectedInfo(isReconnect, ack)` and
`MqttClientCloseInfo(reason, reasonCode, reasonString, exception)`. The client makes these three;
their constructors are for tests and fakes.

`MqttWireClient` does not set the retain flag or the subscription options yet; other MQTT 5
clients do, and the server and the router honour them.

### Reason codes

`MqttReasonCode` holds the reason codes of MQTT 5, 2.4. A code below `0x80` is a success; one of
`0x80` or above is a refusal or an error. The handler's results take a refusal of `0x80` or
above, and `connection.Close` takes any code.

| Code | Name |
|---|---|
| `0x00` | `Success` |
| `0x01` | `GrantedQoS1` |
| `0x02` | `GrantedQoS2` |
| `0x04` | `DisconnectWithWillMessage` |
| `0x10` | `NoMatchingSubscribers` |
| `0x11` | `NoSubscriptionExisted` |
| `0x18` | `ContinueAuthentication` |
| `0x19` | `ReAuthenticate` |
| `0x80` | `UnspecifiedError` |
| `0x81` | `MalformedPacket` |
| `0x82` | `ProtocolError` |
| `0x83` | `ImplementationSpecificError` |
| `0x84` | `UnsupportedProtocolVersion` |
| `0x85` | `ClientIdentifierNotValid` |
| `0x86` | `BadUserNameOrPassword` |
| `0x87` | `NotAuthorized` |
| `0x88` | `ServerUnavailable` |
| `0x89` | `ServerBusy` |
| `0x8A` | `Banned` |
| `0x8B` | `ServerShuttingDown` |
| `0x8C` | `BadAuthenticationMethod` |
| `0x8D` | `KeepAliveTimeout` |
| `0x8E` | `SessionTakenOver` |
| `0x8F` | `TopicFilterInvalid` |
| `0x90` | `TopicNameInvalid` |
| `0x91` | `PacketIdentifierInUse` |
| `0x92` | `PacketIdentifierNotFound` |
| `0x93` | `ReceiveMaximumExceeded` |
| `0x94` | `TopicAliasInvalid` |
| `0x95` | `PacketTooLarge` |
| `0x96` | `MessageRateTooHigh` |
| `0x97` | `QuotaExceeded` |
| `0x98` | `AdministrativeAction` |
| `0x99` | `PayloadFormatInvalid` |
| `0x9A` | `RetainNotSupported` |
| `0x9B` | `QoSNotSupported` |
| `0x9C` | `UseAnotherServer` |
| `0x9D` | `ServerMoved` |
| `0x9E` | `SharedSubscriptionsNotSupported` |
| `0x9F` | `ConnectionRateExceeded` |
| `0xA0` | `MaximumConnectTime` |
| `0xA1` | `SubscriptionIdentifiersNotSupported` |
| `0xA2` | `WildcardSubscriptionsNotSupported` |
