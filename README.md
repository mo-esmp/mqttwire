# MqttWire

[![CI](https://github.com/mo-esmp/MqttWire/actions/workflows/ci.yml/badge.svg)](https://github.com/mo-esmp/MqttWire/actions/workflows/ci.yml)
[![NuGet](https://img.shields.io/nuget/v/MqttWire.svg)](https://www.nuget.org/packages/MqttWire)

A lean MQTT 5 connection server and client for .NET, over WebSockets. Your app decides who
connects, what a subscription means, and where each message goes.

MqttWire is **a connection server, not a broker.** It speaks MQTT 5 with each client:
connections, the protocol, QoS 0, 1 and 2, limits, deadlines and shutdown. Your application
decides everything else through one small handler interface, and sends messages to connections
itself.

> **Status: preview.** The packages are on NuGet as prereleases. The public API may still change
> until 1.0.

```csharp
// The server: Program.cs of an ASP.NET Core host.
using MqttWire;
using MqttWire.Server;

WebApplicationBuilder builder = WebApplication.CreateBuilder(args);
builder.Services.AddMqttWireServer<ChatHandler>();

WebApplication app = builder.Build();
app.UseWebSockets();
app.MapMqttWire("/mqtt");
app.Run();

public sealed class ChatHandler : IMqttWireHandler
{
    private readonly MqttTopicRouter _router = new();

    public ValueTask<MqttConnectResult> OnConnectAsync(MqttConnectRequest request, CancellationToken cancellationToken) =>
        ValueTask.FromResult(request.UserName is null   // who may connect: check a token or a password here
            ? MqttConnectResult.Refuse(MqttReasonCode.BadUserNameOrPassword, "A user name is required.")
            : MqttConnectResult.Accept());

    public MqttAdmitResult OnAdmit(MqttWireConnection connection, MqttWireConnection? replaces) =>
        MqttAdmitResult.Accepted;   // a new connection with the same client id takes over the old one

    public MqttSubscribeResult OnSubscribe(MqttWireConnection connection, string topicFilter, MqttSubscribeOptions options) =>
        _router.Subscribe(connection, topicFilter, options)
            ? MqttSubscribeResult.Granted(options.QoS)
            : MqttSubscribeResult.NotAuthorized;

    public void OnUnsubscribe(MqttWireConnection connection, string topicFilter) =>
        _router.Unsubscribe(connection, topicFilter);

    public MqttPublishResult OnPublish(MqttWireConnection connection, in MqttPublish publish)
    {
        _router.PublishFrom(connection, publish);   // to every subscriber, each at no higher QoS than granted
        return MqttPublishResult.Accepted;
    }

    public void OnClosed(MqttWireConnection connection, MqttCloseReason reason) =>
        _router.Remove(connection);   // always: the router keeps a subscriber until it is removed
}
```

```csharp
// The client, in a console application, a service or Blazor WebAssembly.
await using MqttWireClient client = new(new MqttWireClientOptions
{
    Uri = new Uri("wss://example.com/mqtt"),
    ClientId = "my-client",
    OnMessage = (in MqttPublish message) => Console.WriteLine(message.GetTopic()),
});

MqttConnectAck ack = await client.ConnectAsync(cancellationToken);
await client.SubscribeAsync("rooms/lobby", MqttQoS.AtLeastOnce, cancellationToken);
MqttRequestResult published = await client.PublishAsync("rooms/lobby", payload, MqttQoS.AtLeastOnce);
```

[Getting started](https://github.com/mo-esmp/mqttwire/blob/main/docs/getting-started.md) turns this into a running chat, with a
console client, in about ten minutes.

## What you get

- **Your rules, not a broker's.** The handler decides who connects (with the `HttpContext` of
  the WebSocket request at hand), what each subscription is granted and what happens to each
  publish. Its results fail closed: anything but an explicit accept is a refusal.
- **Bounded connections.** Every connection is bounded in bytes and in time, including one that
  has stopped reading; a client that falls too far behind is disconnected without delaying the
  others. Limits across all connections are options too.
- **Cheap when idle.** An idle connection costs MqttWire about 600 to 700 bytes on top of what
  ASP.NET Core's WebSocket costs.
- **No allocation on the hot paths.** The codec, the receive paths and the server's delivery
  encoding allocate nothing, and allocation tests hold them there.
- **An optional router.** `MqttTopicRouter` is a table of exact topics a handler routes with:
  one copy of a payload for every subscriber, shared subscriptions, retained messages, No Local
  and Retain As Published, and no lock taken to find a topic's subscribers.
- **MQTT 5 features when you turn them on.** Sessions kept in memory across a reconnect,
  subscription identifiers, and enhanced authentication (the AUTH packet) with a mechanism of
  your own. Request and response properties pass through unaltered.
- **A client with no dependencies.** It runs in Blazor WebAssembly, takes an opt-in
  reconnecting client, and is faster than MQTTnet's client in every run of
  [the comparison](https://github.com/mo-esmp/mqttwire/blob/main/docs/performance.md).

## Packages

| Package | For |
|---|---|
| `MqttWire.Server` | ASP.NET Core hosts: the connection server and `MqttTopicRouter`. It depends on `MqttWire` of the same version. |
| `MqttWire` | Clients: the client, and the opt-in reconnecting client. No dependencies. Works in Blazor WebAssembly. |

An ASP.NET Core host adds the server, which brings `MqttWire` with it. A client, whether a
console application, a service or a Blazor WebAssembly application, adds the client only
([Getting started](https://github.com/mo-esmp/mqttwire/blob/main/docs/getting-started.md) shows both). `MqttWire.Server` needs ASP.NET
Core, so it cannot be added to a Blazor WebAssembly project.

Both need .NET 10 or .NET 11, and each package carries a build for each. Keep the two on the
same version: `MqttWire.Server` works only with the `MqttWire` of its own version, and says so
in its dependency.

## Documentation

- [Getting started](https://github.com/mo-esmp/mqttwire/blob/main/docs/getting-started.md): a server and a console client chatting, in about ten minutes
- [The server](https://github.com/mo-esmp/mqttwire/blob/main/docs/server.md): the handler, registration, options, properties, subscription identifiers, sessions and enhanced authentication
- [The client](https://github.com/mo-esmp/mqttwire/blob/main/docs/client.md): connecting, publishing, sessions, authenticating with a challenge, the reconnecting client and Blazor WebAssembly
- [API reference](https://github.com/mo-esmp/mqttwire/blob/main/docs/api-reference.md): every public type and member of both packages, with its purpose
- [Routing with MqttTopicRouter](https://github.com/mo-esmp/mqttwire/blob/main/docs/router.md): routing between clients, shared subscriptions, retained messages and a store that keeps them across a restart
- [MQTT 5 support](https://github.com/mo-esmp/mqttwire/blob/main/docs/mqtt-support.md): what happens to every packet and property, with the limits and deadlines
- [Performance](https://github.com/mo-esmp/mqttwire/blob/main/docs/performance.md): the measurements, the comparison with MQTTnet, and how to run the benchmarks
- [Metrics of the server](https://github.com/mo-esmp/mqttwire/blob/main/docs/metrics.md): turning them on, the instruments and their tags, and how to read them
- [Group chat sample](https://github.com/mo-esmp/mqttwire/tree/main/samples/GroupChat): shared topics through a handler and `MqttTopicRouter`, with a Blazor WebAssembly client
- [Changelog](https://github.com/mo-esmp/mqttwire/blob/main/CHANGELOG.md) and [roadmap](https://github.com/mo-esmp/mqttwire/blob/main/docs/roadmap.md)

## With a coding assistant

Each package after `0.1.0-preview.7` carries a small [agent skill](https://agentskills.io): what an assistant needs to
use this version of the package well, and what is easy to get wrong. The tool `dotnet-package-skills` copies the skills
of the packages a project references into the repository:

```
dotnet tool install -g dotnet-package-skills --prerelease
dotnet-package-skills install
```

It writes to `.agents/skills`; `-d .claude/skills` puts them where Claude Code looks. Run it again after an upgrade.
You can also copy a folder of [`skills`](https://github.com/mo-esmp/mqttwire/tree/main/skills) by hand. A skill is
text your assistant follows, so read it first.

## Limits

- **No routing in the server itself.** It keeps no subscription table, matches no wildcard and
  does no fan-out: your handler does that, by itself or with `MqttTopicRouter`, which takes
  exact topics only.
- **Sessions in memory only, and only when you turn them on.** By default nothing is stored for
  a client that is away, and nothing is sent a second time. A stop of the server ends every
  session.
- **No retained messages in the server itself.** Your handler keeps them, by itself or with
  `MqttTopicRouter`, which saves them to a store you implement so that they outlive a restart;
  a crash loses the changes not yet saved.
- No Will messages, topic aliases or WebSocket compression, and no re-authentication on a live
  connection.
- No raw TCP endpoint and no MQTT 3.x: MQTT 5 over WebSockets only.

The full list is in
[docs/mqtt-support.md](https://github.com/mo-esmp/mqttwire/blob/main/docs/mqtt-support.md).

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

## License

[MIT](https://github.com/mo-esmp/mqttwire/blob/main/LICENSE)
