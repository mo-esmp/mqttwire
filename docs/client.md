# The client

`MqttWire` is the client package: `MqttWireClient`, and the opt-in reconnecting client. It has
no dependencies and runs wherever .NET 10 or .NET 11 runs, Blazor WebAssembly included. [Getting
started](getting-started.md) builds a first client of each kind; this page covers the rest.

## Connecting, subscribing and publishing

`MqttWireClient` is a general MQTT 5 client over WebSockets. One instance is one connection. It
never reconnects, and without a session ([below](#client-sessions)) it re-sends nothing, so
nothing of a broken connection survives into the next one.

```csharp
await using MqttWireClient client = new(new MqttWireClientOptions
{
    Uri = new Uri("wss://example.com/mqtt"),
    ClientId = "my-client",
    UserName = "user",
    Password = token,
    KeepAlive = TimeSpan.FromSeconds(15),
    ConfigureWebSocket = ws => ws.SetRequestHeader("X-Thing", "value"),
    OnMessage = (in MqttPublish message) =>
    {
        // message.Payload is valid only during this call.
    },
    OnClosed = info => { },
});

MqttConnectAck ack = await client.ConnectAsync(cancellationToken);
if (!ack.IsConnected)
{
    // ack.Failure says why; ack.ReasonCode is the server's, when it refused.
    return;
}

MqttRequestResult subscribed = await client.SubscribeAsync("some/topic", MqttQoS.AtMostOnce, cancellationToken);
```

There are two ways to publish. When the acknowledgement matters, await it:

```csharp
MqttRequestResult published = await client.PublishAsync("some/topic", payload, MqttQoS.AtLeastOnce);
if (!published.IsSuccess)
{
    // published.Status says whether it was sent; published.ReasonCode is the server's.
}
```

When it does not, use `TryPublish`, which keeps nothing for it:

```csharp
if (!client.TryPublish("some/topic", payload, MqttQoS.AtLeastOnce, out MqttRequestStatus failure))
{
    // Nothing was sent; failure says why.
}
```

Both take a lifetime and properties. A request, with where to answer and what ties the answer to
it, and its answer read in `OnMessage`:

```csharp
MqttRequestResult asked = await client.PublishAsync("some/request", payload, MqttQoS.AtLeastOnce,
    expiresIn: TimeSpan.FromSeconds(30),
    new MqttPublishProperties { ResponseTopic = "some/answers", CorrelationData = requestId });

// In OnMessage:
if (message.CorrelationData.SequenceEqual(requestId))
{
    // The answer to the request; message.GetContentType() and message.UserProperties say more.
}
```

A subscription can carry a Subscription Identifier, which the server sends back with each of the
subscription's messages:

```csharp
await client.SubscribeAsync("alarms/+", MqttQoS.AtLeastOnce, subscriptionIdentifier: 7, cancellationToken);

// In OnMessage:
foreach (uint identifier in message.SubscriptionIdentifiers)
{
    // 7 for a message of the subscription above; nothing for a subscription without one.
}
```

- `ConnectAsync` returns an `MqttConnectAck` for every outcome: connected, refused by the server,
  or no valid CONNACK. It throws only for a caller bug or the caller's own cancellation.
- `PublishAsync`, `SubscribeAsync` and `UnsubscribeAsync` return an `MqttRequestResult`: a
  status and the server's reason code. `Completed` means the exchange ended; check `IsSuccess`
  for the reason code. `NotConnected`, `ReceiveMaximumReached`, `PacketTooLarge`,
  `QoSNotSupported`, `SubscriptionIdentifiersNotSupported`, `NoFreePacketIdentifier` and
  `SendQueueFull` mean the request was not sent.
  `SendQueueFull` means 1 MiB of publishes already waits for a slow link; trying again later may
  succeed.
  `ConnectionLost` means the connection ended first, so the server may or may not have received
  it. `PublishAsync` has copied the payload before it returns.
- `TryPublish` is for a caller that does not care about the acknowledgement. It returns `true`
  when the message was taken, and `false` with the reason (one of the statuses above that mean
  "not sent") when it was not, in which case a session does not send it later either; the payload is copied before it returns, and the messages of both
  methods go out in the order of the calls. A QoS 1 or 2 message is acknowledged as usual, but
  nobody is told how the exchange ended, so a server's refusal is not reported. In the steady
  state it allocates nothing at any QoS: what a connection allocates once, such as the record of
  a publish in flight when more are in flight than ever before, is kept and reused. A
  `PublishAsync` at QoS 1 or 2 whose result is never read costs one small object for every
  publish instead.
- `expiresIn` is the message's Message Expiry Interval, in whole seconds, at least 1; the
  properties are checked and encoded before the call returns, and a bad one throws and sends
  nothing. They count in the packet's size. The overloads without them send no property.
- A Subscription Identifier is from 1 to 268,435,455; anything else throws. On a server that
  announced that it supports none, the subscribe fails at once with
  `SubscriptionIdentifiersNotSupported` and nothing is sent. A message carries several
  identifiers when the server sends one copy for several of your subscriptions;
  `SubscriptionIdentifiers` enumerates them in the order they arrived and allocates nothing.
- An `MqttPublish` is valid only while `OnMessage` runs. Copy what must outlive the call. If
  `OnMessage` throws, the client ends the connection.
- `MaxIncomingPacketBytes` (default 1 MiB) is the largest packet the client accepts.
- The client may write several acknowledgements in one WebSocket message, so the server must
  read the messages as one byte stream, as MQTT over WebSockets requires. Any MQTT 5 broker
  does.

## Client sessions

An `MqttClientSession` holds the client's side of a session across `MqttWireClient` instances.
Give the same one to each client you connect, one at a time:

```csharp
MqttClientSession session = new(TimeSpan.FromMinutes(10));

await using MqttWireClient client = new(new MqttWireClientOptions
{
    Uri = new Uri("wss://example.com/mqtt"),
    ClientId = "my-client",
    Session = session,
});
MqttConnectAck ack = await client.ConnectAsync(cancellationToken);
bool resumed = ack.SessionPresent;
```

The first connection asks for a clean start, the later ones for the session. While connected,
the client keeps a copy of each QoS 1 and 2 publish until it is acknowledged; when the server
says Session Present 1, it sends those again with DUP 1 before `ConnectAsync` completes, and the
server's subscriptions are still in force. With Session Present 0 the session starts empty. A
publish sent again completed with `ConnectionLost` when its connection was lost: its second
acknowledgement is not reported.

## Authenticating with a challenge

To authenticate with an exchange of several steps (MQTT 5, 4.12; the server must support the
method), name the method, give the data of the first step, and answer the server's challenges in
`OnAuthenticate`:

```csharp
ScramClient scram = new("user", "password");                         // your code: MqttWire implements no mechanism

await using MqttWireClient client = new(new MqttWireClientOptions
{
    Uri = new Uri("wss://example.com/mqtt"),
    ClientId = "my-client",
    AuthenticationMethod = "SCRAM-SHA-256",
    AuthenticationData = scram.FirstMessage(),
    OnAuthenticate = challenge => scram.Answer(challenge),           // the challenge is valid only during the call
    OnAuthenticated = lastWord => scram.Verify(lastWord),            // the server's proof, before anything else is sent
});
MqttConnectAck ack = await client.ConnectAsync(cancellationToken);
```

- `OnAuthenticate` runs on the client's read loop, once for each challenge: compute the answer
  and return it, as in `OnMessage`. What it needs between two challenges it keeps itself. The
  connect's deadline cannot interrupt your code: `ConnectAsync` waits for a callback that does
  not return. It is not called for the next challenge before its last answer is written.
- The exchange is part of the connect and shares its 10 seconds. A refusal is in the result as
  any other (`ack.Failure`, `ack.ReasonCode`), with the data the server sent with it.
- If the callback throws, or the server sends a challenge and there is no callback,
  `ack.Failure` is `AuthenticationFailed` and `ack.Exception` says why; `ConnectAsync` does not
  throw for it.
- A mechanism in which the server proves itself too puts its proof in the CONNACK: check it in
  `OnAuthenticated`, which gets that data before the client is connected. Return `false`, or
  throw, and the connect ends with `AuthenticationFailed`: no session is resumed, and none of
  the messages a `Session` kept is sent to a server that has not proved itself. Checking
  `ack.AuthenticationData` after `ConnectAsync` would be too late for those.
- Without `AuthenticationMethod` the client connects as before.

## Reconnecting client

`MqttWireReconnectingClient` is opt-in. It makes a new `MqttWireClient` for every attempt, calls
your `ClientOptions` callback before each one (so an expired token can be replaced), backs off
between attempts, and subscribes again to what you subscribed to through it, with the QoS and
the Subscription Identifier you gave. It stops when
retrying cannot help, such as a bad password. A client that authenticates with a challenge does
so again on every connection, with the method, the data, the `OnAuthenticate` and the
`OnAuthenticated` of the options your callback returns for that attempt; an exchange your
callback could not answer, or whose last word it did not accept, is reported to
`OnCallbackError` when there is an exception, and tried again.

By default it does not bring back messages missed while disconnected, does not queue publishes
while disconnected, and does not send anything a second time. `OnConnected` with `IsReconnect`
is your signal to catch up by your own means. With `SessionExpiryInterval` set, it keeps one
session for its lifetime: a server that kept it sends the messages missed meanwhile, the client
sends again what was in flight, and on Session Present 1 (`OnConnected`'s
`info.Ack.SessionPresent`) it does not subscribe again to what the server confirmed. It does
subscribe again to a filter whose subscribe the end of a connection left unanswered, and
unsubscribes from one you unsubscribed from while away, since the server may still hold it. A
subscription is remembered only once the server grants it, and `UnsubscribeAsync` forgets the
filter whatever it answers, `NotConnected` included.

## Blazor WebAssembly

The client works in Blazor WebAssembly. There the browser supports only part of
`ClientWebSocketOptions`: `ConfigureWebSocket` cannot set request headers, TLS or proxy settings.
