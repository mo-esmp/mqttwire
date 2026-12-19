# The server

`MqttWire.Server` is the connection server for ASP.NET Core. This page covers the handler, the
registration and the options, and the MQTT 5 features a host turns on. [Getting
started](getting-started.md) builds a first server and client. Routing messages between clients
with `MqttTopicRouter` has [a page of its own](router.md).

## The handler

The server runs inside ASP.NET Core. You implement `IMqttWireHandler`: one object for all
connections, with a state slot on each connection for your own data. This handler sends every
message a client publishes back to that client, if it subscribed to the topic:

```csharp
using MqttWire;
using MqttWire.Server;

public sealed class EchoHandler : IMqttWireHandler
{
    public ValueTask<MqttConnectResult> OnConnectAsync(MqttConnectRequest request, CancellationToken cancellationToken) =>
        ValueTask.FromResult(request.UserName is null
            ? MqttConnectResult.Refuse(MqttReasonCode.BadUserNameOrPassword, "A user name is required.")
            : MqttConnectResult.Accept(state: new Dictionary<string, MqttQoS>()));   // this connection's subscriptions

    public MqttAdmitResult OnAdmit(MqttWireConnection connection, MqttWireConnection? replaces) =>
        MqttAdmitResult.Accepted;   // a new connection with the same client id takes over the old one

    public MqttSubscribeResult OnSubscribe(MqttWireConnection connection, string topicFilter, MqttSubscribeOptions options)
    {
        Subscriptions(connection)[topicFilter] = options.QoS;   // the QoS the client asked for
        return MqttSubscribeResult.Granted(options.QoS);
    }

    public void OnUnsubscribe(MqttWireConnection connection, string topicFilter) =>
        Subscriptions(connection).Remove(topicFilter);

    public MqttPublishResult OnPublish(MqttWireConnection connection, in MqttPublish publish)
    {
        string topic = publish.GetTopic();
        if (Subscriptions(connection).TryGetValue(topic, out MqttQoS granted))
        {
            // Rule 1: send at no higher QoS than you granted. MqttWire keeps no record of subscriptions.
            MqttQoS qos = publish.QoS < granted ? publish.QoS : granted;

            // Rule 2: publish.Payload is valid only during this call, and TrySend keeps what it is given: send a copy.
            connection.TrySend(MqttTopic.Create(topic), publish.Payload.ToArray(), qos);
        }

        return MqttPublishResult.Accepted;
    }

    public void OnClosed(MqttWireConnection connection, MqttCloseReason reason) { }

    private static Dictionary<string, MqttQoS> Subscriptions(MqttWireConnection connection) =>
        (Dictionary<string, MqttQoS>)connection.State!;   // OnConnectAsync accepts only with this state.
}
```

- `OnConnectAsync` may take time and do I/O; its token fires after about 10 seconds, when the
  client goes away or when the server stops. The request carries the user name, the password, the
  client's user properties and the `HttpContext` of the WebSocket request (headers, cookies, the
  authenticated user).
- `OnAdmit` runs inside the server's admission step, which lets at most one connection per client
  id in: it must be quick and must not call back into the server.
- `OnSubscribe`, `OnUnsubscribe` and `OnPublish` are called one at a time for a connection, in the
  order the packets arrived, and must return quickly. `OnClosed` is called exactly once for every
  connection `OnAdmit` accepted, after the last other call for it. An exception from
  `OnConnectAsync` or `OnAdmit` refuses the client with CONNACK `0x83`, and no `OnClosed` follows,
  since it was never admitted; one from `OnSubscribe`, `OnUnsubscribe` or `OnPublish` closes the
  connection with `0x83` and `OnClosed(HandlerThrew)`; one from `OnClosed` is only logged.
- The result types fail closed: only `Accept`, `Accepted` and `Granted` accept, and `default` is
  a refusal with `0x87` (not authorized).
- The server keeps no record of subscriptions: remembering them, and sending at no higher QoS
  than you granted, is the handler's, or [the router's](router.md) when the handler uses one.
- `OnSubscribe` gets what the client asked for the filter: `options.QoS`, and the MQTT 5 options
  `NoLocal`, `RetainAsPublished` and `RetainHandling`. The server does nothing with the three
  options itself: what they mean is the handler's to do, or the router's.
- `TrySend` returns at once, whatever the network does: `Taken`, `NotOpen`, `TooLarge` or
  `Evicted`. It keeps the topic and the payload you give it and does not copy them when it takes
  the message, so one payload can be handed to any number of connections; do not change it
  afterwards. When a message is written, a packet of at most 16,384 bytes is copied once into a
  pooled buffer, for each connection; a larger payload is written from your memory, in pieces. Keep an `MqttTopic` you send to often.
  `TrySend(topic, payload, qos, retain)` writes the PUBLISH with the retain flag you give; without
  it the flag is 0. `TrySend(topic, payload, qos, retain, expiresIn)` gives the message a lifetime:
  it is written with what is left of it, and dropped should it still wait when it ends.
  `TrySend(topic, payload, qos, retain, expiresIn, properties)` writes properties too
  ([below](#properties-a-request-and-its-answer)).
- `MqttWireServer` (from dependency injection; your handler may take it in its constructor)
  finds a connection by client id with `TryGetConnection` and counts the connections with
  `ConnectionCount`. Both include a
  connection that is closing, until it has closed; `TrySend` on one that is closing answers
  `NotOpen`. `connection.Close(reasonCode)` ends a connection.

## Registering the server

[Getting started](getting-started.md#2-write-the-handler) shows the registration:
`AddMqttWireServer<THandler>`, then `UseWebSockets()` and `MapMqttWire("/mqtt")`. The options
are set in `AddMqttWireServer`'s callback:
`AddMqttWireServer<EchoHandler>(options => options.MaxOutgoingBytes = 4 * 1_048_576)`.

`AddMqttWireServer<THandler>` registers your handler as a singleton (it must not depend on scoped
services; it is created when the host starts), the options and the server, and ties the server
to the host: when the host stops, every connection is closed with `0x8B` (server shutting
down), or aborted when a write to it is in progress, and the server waits for the connections to
end, every `OnClosed` included, before the web server stops. `MapMqttWire` maps
the endpoint and returns its `IEndpointConventionBuilder`, so you can add authorization and other
conventions to it. Clients must ask for the WebSocket sub-protocol `mqtt`. `UseWebSockets()` must
come before the endpoint.

## Options

| Option | Default | Meaning |
|---|---|---|
| `MaxQoS` | `ExactlyOnce` | The highest QoS accepted from clients and used towards them: `AtLeastOnce` or `ExactlyOnce`. |
| `MaxPublishPayloadBytes` | 65,536 | The largest payload a client may publish, from 1 to 16,777,216. |
| `MaxOutgoingMessages` | 1,000 | How many messages may wait for one client. A client that falls further behind is disconnected. |
| `MaxOutgoingBytes` | 1,048,576 | How many bytes may wait for one client, at least 65,536: the topic, the properties and the payload of every message taken and not yet written, and the acknowledgements that wait. A client that falls further behind is disconnected. |
| `MaxConnections` | `null` (no limit) | How many connections the server admits at once, at least 1. A client past it is refused with CONNACK `0x97` after your `OnConnectAsync` accepts it and before `OnAdmit`, so an unauthenticated client cannot learn which client ids are connected; one that takes over its own client id is always let in. |
| `MaxTotalOutgoingBytes` | `null` (no limit) | How many bytes may wait for all clients together, at least `MaxOutgoingBytes`: the messages and acknowledgements queued behind each client's write in progress. A message written at once does not count. Past it, the clients that have the most waiting are disconnected first, until there is room. |
| `MaxSessionExpiryInterval` | `TimeSpan.Zero` (no sessions) | The longest the server keeps the session of a client that is away, in whole seconds; a client's Session Expiry Interval is capped to it ([below](#sessions)). |

An invalid option throws `OptionsValidationException` when the server is first resolved (in a
`WebApplication`, at `MapMqttWire`), or at the latest when the host starts, which then does not
start.
The deadlines and the other bounds are fixed.

## Limiting how fast clients connect

To limit how fast clients connect, put ASP.NET Core's rate limiter on the endpoint: it refuses
an upgrade before a socket is taken. It answers HTTP 503 unless you set `RejectionStatusCode`.

```csharp
builder.Services.AddRateLimiter(options =>
{
    options.RejectionStatusCode = StatusCodes.Status429TooManyRequests;
    options.AddFixedWindowLimiter("mqtt", limiter =>
    {
        limiter.PermitLimit = 100;
        limiter.Window = TimeSpan.FromSeconds(1);
    });
});
app.UseWebSockets();
app.UseRateLimiter();
app.MapMqttWire("/mqtt").RequireRateLimiting("mqtt");
```

## Metrics

The server reports its open connections, the sessions of clients that are away, how
connections end and why they are refused, the messages and bytes in and out, and what waits to
be written, through one meter, `MqttWire.Server`. `AddMqttWireServer` registers the meter
factory it comes from; add the meter by name to what collects your metrics. Nothing is counted
until somebody listens. [The metrics page](metrics.md) lists the instruments and their tags, and
says how to read them.

## Properties: a request and its answer

A publish carries properties beside its payload: the Payload Format Indicator, Content Type,
Response Topic, Correlation Data and user properties. `MqttPublish` reads them, without
allocating but for the strings you ask for, and the router sends them on unaltered. A host that
answers a request itself reads where to answer and what ties the answer to the request:

```csharp
public MqttPublishResult OnPublish(MqttWireConnection connection, in MqttPublish publish)
{
    string? responseTopic = publish.GetResponseTopic();
    if (responseTopic is not null)
    {
        // Kept and sent by value: the correlation data and the user properties are copied into one array.
        MqttMessageProperties answerProperties = MqttMessageProperties.Create(new MqttPublishProperties
        {
            CorrelationData = publish.CorrelationData,
            ContentType = "application/json",
        });
        connection.TrySend(MqttTopic.Create(responseTopic), Answer(publish.Payload), MqttQoS.AtLeastOnce,
            retain: false, expiresIn: null, answerProperties);
    }

    return MqttPublishResult.Accepted;
}
```

- `MqttMessageProperties` is what a host keeps and sends: one array of the encoded properties,
  shared by every connection it is handed to. `CopyFrom(publish)` copies those of a publish,
  leaving out the Message Expiry Interval, which `TrySend` takes as `expiresIn`; `Create` builds
  them from values. It reads them back as `MqttPublish` does.
- `publish.UserProperties` enumerates the user properties in order, as UTF-8 bytes
  (`property.Name`, `property.Value`), with `GetName()` and `GetValue()` for strings.
- The properties count against `MaxOutgoingBytes` with the topic and the payload, and in the
  packet's size; a message they make too large is `TooLarge`.
- A host that keeps none pays nothing: a message without properties is written as before.

## Subscription identifiers

A client can tag a subscription with a number, and the server then puts that number on every
message the subscription delivers, so that the client knows which of its subscriptions a message
is for without matching the topic again (MQTT 5, 3.8.2.1.2). They are off until you turn them
on:

```csharp
builder.Services.AddMqttWireServer<ChatHandler>(options => options.SubscriptionIdentifiers = true);
```

- **With [`MqttTopicRouter`](router.md) your handler changes nothing.** The identifier arrives in the
  `MqttSubscribeOptions` that `OnSubscribe` already hands to `Subscribe`. The router keeps it
  with the subscription and writes it into the subscription's messages: live, retained, and for
  a member of a shared subscription the member's own. Subscribing again replaces it, and
  subscribing again without one clears it.
- **A host with its own routing** keeps `options.SubscriptionIdentifier` with whatever it keeps
  for the subscription (0 means the SUBSCRIBE had none) and passes it to `TrySend`:

  ```csharp
  connection.TrySend(topic, payload, qos, retain: false, expiresIn: null, properties: default,
      subscriptionIdentifier);
  ```

  One delivery carries one identifier. When several subscriptions of one client match a message,
  send one copy for each, each with its identifier and at its QoS, which MQTT allows.
- Off, the default, the server announces that it supports none and closes a connection whose
  SUBSCRIBE carries one (`0xA1`), as before. Turn the option on only when your handler attaches
  the identifiers: the server does not check that it does.
- It costs no memory: a waiting message, a subscription in the router and an idle connection
  are the size they were. The identifier's 2 to 5 bytes count against `MaxOutgoingBytes` with
  the topic and the payload, and in the packet's size.

## Sessions

Sessions are off until you set `MaxSessionExpiryInterval`. Then a client that connects with a
Session Expiry Interval over 0 keeps its session while it is away, for that interval at most:

```csharp
builder.Services.AddMqttWireServer<ChatHandler>(options =>
    options.MaxSessionExpiryInterval = TimeSpan.FromMinutes(10));
```

- **Your handler changes nothing.** The `MqttWireConnection` you were given in `OnAdmit` stays
  the same object while the client is away and after it comes back, so the subscriptions you
  keep against it, in `MqttTopicRouter` or in your own table, stay in force. `TrySend` to it
  while the client is away is taken and waits, QoS 0 included, within `MaxOutgoingMessages`
  and `MaxOutgoingBytes`.
- **When the client comes back** with Clean Start 0, it gets Session Present 1, then what was in
  flight again (a PUBREL for a QoS 2 message past its PUBREC, the unacknowledged messages with
  DUP 1), then what waited, in order. The new connection has `SessionPresent` true in `OnAdmit`
  and gets `OnClosed(SessionResumed)` once the session is its own; publishes and subscribes on it
  reach your handler with the connection you already hold.
- **A session ends** with one `OnClosed` for your connection: `SessionExpired` when nobody came
  back in time, `TakenOver` for a client that connects with Clean Start 1, `OutgoingLimitPassed`
  when a waiting message would pass a limit (`TrySend` answers `Evicted`), `ClosedByHost` for
  your own `Close`, `ServerStopping` when the host stops. A client that disconnects with a
  Session Expiry Interval of 0 ends its session too.
- An away session counts in `MaxConnections`. What it holds is outside `MaxTotalOutgoingBytes`
  while the client is away.

`MqttConnectRequest.CleanStart` and `SessionExpiryInterval` tell `OnConnectAsync` what the client
asked for. [The design](specs/2026-12-09-sessions-design.md)
has the details.

## Enhanced authentication

A client can ask to authenticate with an exchange of several steps instead of a password: its
CONNECT names an Authentication Method, the server answers with a challenge, the client answers
that, and so on until the server accepts or refuses (MQTT 5, 4.12). SCRAM and Kerberos work
this way. It is off until you turn it on:

```csharp
builder.Services.AddMqttWireServer<ChatHandler>(options => options.EnhancedAuthentication = true);
```

Your `OnConnectAsync` then runs the exchange. It is called once for the CONNECT and once more
for every answer of the client's, each time with the same request:

```csharp
public ValueTask<MqttConnectResult> OnConnectAsync(MqttConnectRequest request, CancellationToken cancellationToken)
{
    if (request.AuthenticationMethod is null)
    {
        return ValueTask.FromResult(CheckPassword(request));             // no method: as before
    }

    if (request.AuthenticationMethod != "SCRAM-SHA-256")
    {
        return ValueTask.FromResult(MqttConnectResult.Refuse(MqttReasonCode.BadAuthenticationMethod));
    }

    if (request.AuthenticationState is not ScramExchange exchange)
    {
        // The first call: AuthenticationData is the CONNECT's. Send a challenge, and keep the exchange.
        exchange = new ScramExchange();
        byte[] challenge = exchange.Begin(request.AuthenticationData.Span);
        return ValueTask.FromResult(MqttConnectResult.Continue(challenge, state: exchange));
    }

    // A later call: AuthenticationData is the client's answer to the challenge.
    return ValueTask.FromResult(exchange.TryFinish(request.AuthenticationData.Span, out byte[] lastWord)
        ? MqttConnectResult.Accept(state: exchange.UserName, userProperties: null, authenticationData: lastWord)
        : MqttConnectResult.Refuse(MqttReasonCode.NotAuthorized));
}
```

`ScramExchange` and `CheckPassword` stand for your code: MqttWire implements no mechanism.

- **Look at the method in every call.** With the option on, every CONNECT that names a method
  reaches your handler, and accepting one without running its exchange lets the client in.
  Refuse a method you do not know with `BadAuthenticationMethod`.
- **`Continue` sends a challenge** (an AUTH packet with your data) and hands your `state` back
  in `request.AuthenticationState` on the next call, with the client's answer in
  `request.AuthenticationData`. Up to 8 challenges for one connection, each with at most 2,048
  bytes of data; the data of `Accept` goes into the CONNACK.
- **The whole exchange has the 10 seconds `OnConnectAsync` always had,** from the CONNECT to
  your last answer. A client that does not answer a challenge in time, or sends anything but
  its answer, is refused, and your handler is not called again. The connection is admitted
  (`OnAdmit`) only after you accept.
- **Nothing of it stays.** An idle connection costs what it cost, whether it authenticated this
  way or not, and neither the method nor the data is ever logged.
- Off, the default, a CONNECT that names a method is refused with `0x8C` before your handler is
  asked, as before.

[The design](specs/2026-12-13-enhanced-authentication-design.md)
has the details.
