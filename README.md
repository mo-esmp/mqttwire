# MqttWire

[![NuGet](https://img.shields.io/nuget/v/MqttWire.svg)](https://www.nuget.org/packages/MqttWire)

A lean MQTT 5 connection server and client for .NET, over WebSockets. Your app decides who
connects, what a subscription means, and where each message goes.

| Package | What it holds |
|---|---|
| `MqttWire.Server` | The connection server for ASP.NET Core. It depends on `MqttWire` of the same version. |
| `MqttWire` | The client, and the opt-in reconnecting client. No dependencies. Works in Blazor WebAssembly. |

In an ASP.NET Core host, add the server. It brings `MqttWire` with it:

```
dotnet add package MqttWire.Server --prerelease
```

In a client, whether a console application, a service or a Blazor WebAssembly application, add
the client only:

```
dotnet add package MqttWire --prerelease
```

`MqttWire.Server` needs ASP.NET Core, so it cannot be added to a Blazor WebAssembly project.

Both need .NET 10 or .NET 11, and each package carries a build for each. Keep the two on the
same version: `MqttWire.Server` works only with the `MqttWire` of its own version, and says so
in its dependency. This is a preview: the public API may still change until 1.0.
[What changed](https://github.com/mo-esmp/mqttwire/blob/main/CHANGELOG.md) is in the changelog, and
[the part of MQTT 5 that is implemented](https://github.com/mo-esmp/mqttwire/blob/main/docs/mqtt-support.md) is written down
packet by packet and property by property.

## What it is, and what it is not

MqttWire is **a connection server, not a broker.** It speaks MQTT 5 over WebSockets with each
client: connections, the protocol, QoS 0, 1 and 2, limits, deadlines and shutdown. It does not
decide who may connect, what a subscription means or where a published message goes. Your
application decides all of that, through one small handler interface, and sends messages to
connections itself. An idle connection costs MqttWire almost nothing, and every connection is
bounded in bytes and in time, including one that has stopped reading
([the measurements](#performance)).

What it does not do:

- **No routing between clients in the server.** It keeps no subscription table, matches no
  wildcard and does no fan-out. Your handler does that on top, by itself or with
  `MqttTopicRouter`, an optional table for exact topics, which can also keep shared
  subscriptions ([below](#routing-between-clients)).
- **Sessions only when you turn them on, and only in memory.** By default nothing is stored for
  a client that is away, and nothing is sent a second time: QoS 1 and 2 are complete exchanges
  inside one connection. With `MaxSessionExpiryInterval` set, a client that asks for a session
  keeps it across a reconnect ([below](#sessions)); a stop of the server ends every session.
- **No retained messages in the server.** It stores none: it passes the retain flag of a publish
  and the retain options of a subscription to your handler, which keeps them itself or with
  `MqttTopicRouter` ([below](#retained-messages)).
- **Subscription identifiers only when you turn them on.** By default the server announces that
  it supports none. With `SubscriptionIdentifiers` on, it passes the identifier of a SUBSCRIBE
  to your handler, which attaches it to the subscription's messages itself or with
  `MqttTopicRouter` ([below](#subscription-identifiers)).
- **Enhanced authentication only when you turn it on.** By default a client that asks for a
  challenge and response exchange (MQTT 5, 4.12) is refused. With `EnhancedAuthentication` on,
  your `OnConnectAsync` runs the exchange; MqttWire carries the method's name and the data, and
  the mechanism (SCRAM, Kerberos, your own) is your code ([below](#enhanced-authentication)).
  Re-authentication on a live connection is not supported.
- No Will messages, topic aliases or WebSocket compression.
- No raw TCP endpoint and no MQTT 3.x: MQTT 5 over WebSockets only.
- No metrics. The log says why each connection ended.

The full list, with what happens to every packet and property, is in
[docs/mqtt-support.md](https://github.com/mo-esmp/mqttwire/blob/main/docs/mqtt-support.md).

## Performance

All figures come from one machine, a Windows 11 virtual machine on Apple Silicon with 10 cores,
which is noisy: no number here is good to more than a few percent. Each one is taken from a
report in [docs/bench](https://github.com/mo-esmp/mqttwire/tree/main/docs/bench), which gives
the commits, the method and every run.

### The client against MQTTnet

MqttWire's client and the client of MQTTnet 5.2.0.1603, connected to one MQTTnet broker over a
loopback WebSocket, with a 64-byte payload, taking turns within each round in one process. A
round trip is a QoS 1 publish to a topic the client is subscribed to, until both its PUBACK and
its own message have come back; a burst is 50 QoS 1 publishes started together, counted per
message. "Blocking" means the caller blocks on each operation, "awaiting" that it awaits it.
MqttWire's time as a share of MQTTnet's, the median of three runs of 30 rounds of 1,000
operations on each runtime and, in brackets, the lowest and highest run; and the bytes the
process allocates per operation on .NET 10
([the report](https://github.com/mo-esmp/mqttwire/blob/main/docs/bench/2026-12-mqttnet-comparison.md)):

| Scenario | Time, .NET 10 | Time, .NET 11 | Bytes, MqttWire | Bytes, MQTTnet |
|---|---|---|---:|---:|
| Round trip, blocking | 0.89 (0.82 to 0.90) | 0.79 (0.76 to 0.91) | 2,349 | 6,445 |
| Round trip, awaiting | 0.92 (0.82 to 0.95) | 0.85 (0.81 to 0.92) | 2,267 | 6,742 |
| Burst of 50, blocking, per message | 0.51 (0.40 to 0.55) | 0.37 (0.24 to 0.44) | 1,939 | 5,997 |
| Burst of 50, awaiting, per message | 0.51 (0.29 to 0.56) | 0.50 (0.41 to 0.52) | 1,936 | 5,965 |

- **MqttWire's client is faster in every run,** and a burst takes it about half of MQTTnet's
  time or less. In BenchmarkDotNet a QoS 0 publish, timed to the broker's receipt, takes it 7.2
  and 6.9 microseconds on .NET 10 and .NET 11, against 15.1 and 13.2 for MQTTnet's.
- **The bytes are those of the whole process for each operation,** the broker and the WebSocket
  transport included, so they are not the client's own: the broker is the same for both
  clients, but its work depends on how each client writes. On .NET 11 they are within 5% of
  these.

### The codec against MQTTnet

MqttWire's codec and MQTTnet's MQTT 5 formatter on the same bytes, each reusing its buffers as
it does on a connection. Nanoseconds, MqttWire / MQTTnet, in the second of two BenchmarkDotNet
runs, which agree:

| Operation | .NET 10 | .NET 11 | Allocated, MqttWire / MQTTnet |
|---|---:|---:|---:|
| Decode a PUBLISH with 1 KB of payload | 8.6 / 70.7 | 7.8 / 71.7 | 0 / 1,232 B |
| Decode a CONNECT | 31.5 / 56.2 | 28.6 / 49.9 | 0 / 272 B |
| Decode a SUBSCRIBE | 13.0 / 41.2 | 12.9 / 38.9 | 0 / 272 B |
| Encode a PUBLISH with 1 KB of payload | 21.7 / 16.7 | 15.2 / 17.1 | 0 / 0 B |

MqttWire decodes into a view of the bytes, where MQTTnet builds a packet object with strings and
a copy of the payload. Encoding, MqttWire copies the payload into its buffer, while MQTTnet
writes the header and hands the payload back beside it for the transport to write; with that
extra copy MqttWire's encode is 4 to 5 ns slower than MQTTnet's on .NET 10, and faster on .NET 11.

### Allocation on the hot paths

Over the in-memory link, with BenchmarkDotNet's memory diagnoser, the codec, the receive paths
and the server's delivery encoding allocate nothing on either runtime: decoding or encoding a QoS
1 PUBLISH takes 8 to 16 ns, and receiving a QoS 1 message, its PUBACK included, 100 to 113 ns.
A QoS 1 publish that is awaited until its PUBACK allocates 32 bytes
([the .NET 11 report](https://github.com/mo-esmp/mqttwire/blob/main/docs/bench/2026-11-net11.md)).
Allocation tests in the test suite hold these paths at zero.

### An idle connection

Measured at 3,000 and 12,000 connections, as the slope between them, an idle connection costs
MqttWire 583 to 711 bytes on .NET 10 and 602 to 706 bytes on .NET 11, on top of what a bare
ASP.NET Core WebSocket costs: about 10,750 bytes on .NET 10 and about 12,770 bytes on .NET 11,
which is the framework's, not MqttWire's
([the .NET 11 report](https://github.com/mo-esmp/mqttwire/blob/main/docs/bench/2026-11-net11.md),
[the idle-memory report](https://github.com/mo-esmp/mqttwire/blob/main/docs/bench/2026-11-idle-memory.md)).

### Running them

```
dotnet build -c Release
dotnet run -c Release -f net10.0 --no-build --project bench/MqttWire.Microbench -- --both-runtimes --filter "*ClientComparisonBenchmarks*" "*CodecComparisonBenchmarks*"
dotnet bench/MqttWire.Probe/bin/Release/net10.0/MqttWire.Probe.dll
dotnet bench/MqttWire.Probe/bin/Release/net11.0/MqttWire.Probe.dll
dotnet run -c Release -f net10.0 --no-build --project bench/MqttWire.Microbench -- --both-runtimes --filter "*.CodecBenchmarks.*" "*ClientBenchmarks*"
dotnet run -c Release -f net10.0 --no-build --project bench/MqttWire.Bench -- run
```

The second compares the clients and the codecs with MQTTnet's on .NET 10 and .NET 11 in one
BenchmarkDotNet run, the third and fourth are the probe on .NET 10 and on .NET 11, the fifth
times MqttWire's codec and client alone, and the last is the idle-memory benchmark.

## Server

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
  connection `OnAdmit` accepted, after the last other call for it. A handler method that throws
  closes its connection with reason code `0x83`.
- The result types fail closed: only `Accept`, `Accepted` and `Granted` accept, and `default` is
  a refusal with `0x87` (not authorized).
- The server keeps no record of subscriptions: remembering them, and sending at no higher QoS
  than you granted, is the handler's, or the router's when the handler uses one.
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

Register the server and map its endpoint:

```csharp
using MqttWire.Server;

WebApplicationBuilder builder = WebApplication.CreateBuilder(args);
builder.Services.AddMqttWireServer<EchoHandler>(options => options.MaxOutgoingBytes = 4 * 1_048_576);

WebApplication app = builder.Build();
app.UseWebSockets();
app.MapMqttWire("/mqtt");
app.Run();
```

`AddMqttWireServer<THandler>` registers your handler as a singleton (it must not depend on scoped
services; it is created when the host starts), the options and the server, and ties the server
to the host: when the host stops,
every connection is closed with `0x8B` (server shutting down), and the server waits for the
connections to end, every `OnClosed` included, before the web server stops. `MapMqttWire` maps
the endpoint and returns its `IEndpointConventionBuilder`, so you can add authorization and other
conventions to it. Clients must ask for the WebSocket sub-protocol `mqtt`. `UseWebSockets()` must
come before the endpoint.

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

### Routing between clients

A host that wants clients to talk to each other needs a table of who is subscribed to which
topic. `MqttTopicRouter` is that table, with the sending: create one, and call it from your
handler after your own checks.

```csharp
public sealed class ChatHandler : IMqttWireHandler
{
    private readonly MqttTopicRouter _router = new();

    public MqttSubscribeResult OnSubscribe(MqttWireConnection connection, string topicFilter, MqttSubscribeOptions options) =>
        MayJoin(connection, topicFilter) && _router.Subscribe(connection, topicFilter, options)
            ? MqttSubscribeResult.Granted(options.QoS)
            : MqttSubscribeResult.NotAuthorized;

    public void OnUnsubscribe(MqttWireConnection connection, string topicFilter) =>
        _router.Unsubscribe(connection, topicFilter);

    public MqttPublishResult OnPublish(MqttWireConnection connection, in MqttPublish publish)
    {
        if (!_router.IsSubscribed(connection, publish.Topic))   // only a member may send to its group
        {
            return MqttPublishResult.Refuse(MqttReasonCode.NotAuthorized);
        }

        // To every subscriber of the topic; the publisher too, unless its subscription asked for No Local.
        _router.PublishFrom(connection, publish);
        return MqttPublishResult.Accepted;
    }

    public void OnClosed(MqttWireConnection connection, MqttCloseReason reason) =>
        _router.Remove(connection);   // always: the router keeps a subscriber until it is removed

    // OnConnectAsync, OnAdmit and MayJoin are yours, as above.
}
```

- **Exact topics only.** `Subscribe` returns `false`, and adds nothing, for a filter with the
  wildcard `+` or `#`, for a shared subscription (`$share/...`) unless you turn them on
  ([below](#shared-subscriptions)), and for a topic no message can be sent to; your handler
  refuses it in the SUBACK. It also returns `false` for a connection
  that is closing or has ended.
- **Pass the subscription's options on.** `Subscribe(connection, topicFilter, options)` keeps
  No Local and Retain As Published with the subscription and honours them when a message is
  sent on. `Subscribe(connection, topicFilter, qos)` is for a subscription you make yourself,
  with no option.
- **`PublishFrom` does what a handler most easily gets wrong.** It copies the payload once, for
  all recipients, and only when the topic has a subscriber; it sends to each at the lower of the
  message's QoS and the QoS of the subscription; it leaves the publisher out when its own
  subscription asked for No Local, and so a connection that has the publisher's client id; and it gives a subscriber that asked for Retain As Published
  the retain flag of the publish, and the others 0. It returns how many connections took the
  message. `Publish(publish, except: connection)` is for a rule of your own: it leaves that
  connection out whatever it asked for. `Publish(MqttTopic, ReadOnlyMemory<byte>, MqttQoS)`
  sends a message of your own, and copies nothing; the overload with `expiresIn` and
  `MqttMessageProperties` sends it with a lifetime and properties. A publish is sent on with its
  properties, unaltered, and with what is left of its lifetime; one whose Message Expiry
  Interval is 0 has expired, and goes to nobody.
- **Finding the subscribers takes no lock and makes no string.** A publish finds them by the
  topic's bytes, so publishes never wait for each other at the table, and a subscriber that
  cannot take a message is closed by `TrySend` without stopping the others. `Subscribe`,
  `Unsubscribe` and `Remove` take one lock for a moment. That is the table's contention, and the
  only one the router removes: every `TrySend` still takes the lock of its own connection's send
  path for a moment, so two publishes with a recipient in common take turns at that connection.
- **A publish that runs while a subscription changes may or may not see the change,** but no
  subscription gets one publish twice, also when it is removed and made again meanwhile.
  The one exception is a retained message stored just as a connection subscribes (below).
- **Call `Remove` from `OnClosed`.** The router keeps a subscriber, and sends to it, until then.
  `OnClosed` is called only for a connection `OnAdmit` accepted: if you subscribe a connection
  inside `OnAdmit`, do it only once you have decided to accept, and call `Remove` yourself when
  you refuse or throw after subscribing. Every member is safe to call from any thread.
- **It costs nothing when it is not used:** the server does not know it, and a connection that
  subscribed to nothing is not in it. A connection's one subscription to a topic others share
  takes 165 to 190 bytes, and one to a topic of its own 360 to 415
  ([the measurements](https://github.com/mo-esmp/mqttwire/blob/main/docs/bench/2026-12-topic-router.md)).

### Shared subscriptions

A shared subscription spreads a topic's messages over a group of workers: each client that
subscribes to `$share/workers/jobs` joins the group `workers`, and each message published to
`jobs` goes to one of them (MQTT 5, 4.8.2). The router does it when you turn it on; the handler
above stays as it is.

```csharp
    private readonly MqttTopicRouter _router = new(new MqttTopicRouterOptions
    {
        SharedSubscriptions = true,                                      // off by default
        SharedSubscriptionPolicy = MqttSharedSubscriptionPolicy.RoundRobin,
    });
```

- **One member of each group gets each message,** at the lower of its QoS and that member's
  grant, while the topic's plain subscribers get theirs. The policy picks the member:
  `RoundRobin` (the default), `LeastQueued`, the member holding the fewest bytes for its
  client, or `Random`. A connection subscribed to a topic plainly and through groups gets one
  copy for each subscription, and `PublishFrom` returns the number of copies taken.
- **A member that cannot take a message is passed over** for the next: one that has ended, or
  that the message closes for falling too far behind. Members whose client is away, with a
  session, are tried after the connected ones. A message no member takes goes to nobody and is
  counted in `SharedMessagesDropped`.
- **A message a member took stays with it.** At QoS 1, one the member had not acknowledged when
  its session ends is not sent to another member, where MQTT says it should be.
- **What a shared subscription is not sent, or cannot be:** no retained message (MQTT 5,
  3.8.4); No Local, a wildcard and a nested `$share/` are refused. `Unsubscribe` and `Remove`
  take a shared filter as they take a topic; `IsSubscribed` and `CountSubscribers` see plain
  subscriptions only, so a check like the one above lets only a plain subscriber publish.
- **Your checks come first,** as for any filter: `MayJoin` sees the whole filter,
  `$share/workers/jobs`. With the option off, the router refuses every `$share/` filter, as
  before; MQTT's code for a server that offers none is `0x9E`.
- **It costs what a plain subscription does:** a member takes 165 to 195 bytes, and a group of
  its own about 380 to 410. A publish to a group costs what one to a single subscriber does.
  The publish walk tells a group from a connection, which costs about 1 ns per subscriber,
  whether or not the option is on
  ([the measurements](https://github.com/mo-esmp/mqttwire/blob/main/docs/bench/2026-12-shared-subscriptions.md)).

### Retained messages

The router also keeps the last retained message of each topic, so that a client that subscribes
gets it at once. One more call in `OnPublish`, before the publish is sent on:

```csharp
    public MqttPublishResult OnPublish(MqttWireConnection connection, in MqttPublish publish)
    {
        if (!_router.IsSubscribed(connection, publish.Topic))
        {
            return MqttPublishResult.Refuse(MqttReasonCode.NotAuthorized);
        }

        // Keeps a publish that has the retain flag; does nothing for one that has not.
        if (_router.Retain(publish) == MqttRetainResult.Full)
        {
            return MqttPublishResult.Refuse(MqttReasonCode.QuotaExceeded);   // and it is not sent on
        }

        _router.PublishFrom(connection, publish);
        return MqttPublishResult.Accepted;
    }
```

- **`Retain` keeps one message for a topic.** A publish with the retain flag replaces what was
  kept; one with an empty payload removes it; one without the flag changes nothing. It answers
  `Stored`, `Unchanged` (the same payload and QoS again, which costs no copy), `Cleared`,
  `NotRetained` or `Full`. Whether a client may set a retained message is your check, before
  the call.
- **A subscriber is sent it as its Retain Handling says:** at every subscribe, only when the
  subscription is new, or never. It arrives with the retain flag 1, at the lower of its QoS and
  the subscription's. A new subscription gets it before any publish; inside `OnSubscribe` it can
  reach the client before the SUBACK, which MQTT allows. A message stored just as a connection
  subscribes can reach it twice: once from the store, with the flag 1, and once as the publish.
- **There are limits, and a full store drops nothing.** `new MqttTopicRouter(new MqttTopicRouterOptions { ... })`
  sets `MaxRetainedMessages` (10,000 by default) and `MaxRetainedBytes` (16 MiB, the topic,
  the payload and the properties of each). A message that would pass one is `Full`, and what was kept stays. Refuse
  that publish and do not send it on, as above: otherwise the subscribers of that moment hold one
  message and the next subscriber is sent another.
- **A message is kept no longer than its Message Expiry Interval,** which a handler can also
  read: `publish.MessageExpiryInterval`. A subscriber is sent it with what is left of that
  lifetime, and not after it: it is dropped should it still wait for the client when it ends.
- **The store is in memory.** To keep the messages across a restart, call
  `Retain(publish, out MqttRetainedMessage stored)` and hand `stored` to a writer of your own
  for `Stored`, and its topic for `Cleared`: its topic and its payload are the router's own
  copies and stay valid after `OnPublish` returns. At start, give each record back with
  `Retain(MqttTopic, ReadOnlySpan<byte>, MqttQoS, TimeSpan? expiresIn, MqttMessageProperties properties)`,
  which copies the payload. A retained message keeps the properties of its publish, and a
  subscriber is sent them; `stored.Properties` hands them to your writer.
- **A host without the router** has what it needs to keep its own: the options in `OnSubscribe`,
  `publish.Retain` and `publish.MessageExpiryInterval` in `OnPublish`, and the retain flag on
  `TrySend`.
- A retained message costs its topic and its payload and about 190 to 220 bytes more
  ([the measurements](https://github.com/mo-esmp/mqttwire/blob/main/docs/bench/2026-12-retained-messages.md)).
  MqttWire's own client does not set the retain flag or the subscription options yet; other
  MQTT 5 clients do.

### Properties: a request and its answer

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

### Subscription identifiers

A client can tag a subscription with a number, and the server then puts that number on every
message the subscription delivers, so that the client knows which of its subscriptions a message
is for without matching the topic again (MQTT 5, 3.8.2.1.2). They are off until you turn them
on:

```csharp
builder.Services.AddMqttWireServer<ChatHandler>(options => options.SubscriptionIdentifiers = true);
```

- **With `MqttTopicRouter` your handler changes nothing.** The identifier arrives in the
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

### Sessions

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
asked for. [The design](https://github.com/mo-esmp/mqttwire/blob/main/docs/specs/2026-12-09-sessions-design.md)
has the details.

### Enhanced authentication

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

[The design](https://github.com/mo-esmp/mqttwire/blob/main/docs/specs/2026-12-13-enhanced-authentication-design.md)
has the details.

### Sample: a group chat

[`samples/GroupChat`](https://github.com/mo-esmp/mqttwire/tree/main/samples/GroupChat) is a chat with a topic per group and every member
subscribed: an ASP.NET Core server whose handler is all of the chat's logic, and a Blazor
WebAssembly client on the reconnecting client. It shows how a host puts many connections on one
topic with `MqttTopicRouter`: one copy of a payload goes to every member, each at no higher QoS
than it was granted, and a member that stops reading is disconnected without delaying the others.

```
dotnet run --project samples/GroupChat/GroupChat.Server -f net11.0
```

Then open <http://localhost:5210> in two browser tabs. The sample builds for .NET 10 as well
(`-f net10.0`). The sample is in the repository, not in
the packages.

## Client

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

### Client sessions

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

### Authenticating with a challenge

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

### Reconnecting client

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
`info.Ack.SessionPresent`) it does not subscribe again.

### Blazor WebAssembly

The client works in Blazor WebAssembly. There the browser supports only part of
`ClientWebSocketOptions`: `ConfigureWebSocket` cannot set request headers, TLS or proxy settings.

## Security

To report a vulnerability, follow the
[security policy](https://github.com/mo-esmp/mqttwire/security/policy) and do not open a public
issue. The policy also says what MqttWire bounds on each connection and across them, and what
it leaves to your host: authentication, TLS and how fast clients may connect.

## Building from source

```
dotnet build -c Release
dotnet test -c Release
```

To try a change as a package, pack both projects into a folder and add the folder as a package
source. `MqttWire.Server` depends on exactly its own version of `MqttWire`, because it uses the
codec inside it, so pack the two together and give each pack a new version, above the latest
on nuget.org so that the local one wins (`99.0.0-local.1` stays above every release; without
`-p:Version`, a local build is `0.0.0-dev`):

```
dotnet pack src/MqttWire -c Release -o artifacts/packages -p:Version=99.0.0-local.1
dotnet pack src/MqttWire.Server -c Release -o artifacts/packages -p:Version=99.0.0-local.1
```

`artifacts/` is not committed.
