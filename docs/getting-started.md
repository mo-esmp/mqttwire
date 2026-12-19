# Getting started

Build a small chat: an ASP.NET Core server whose handler decides who may talk where, and a
console client to talk with. It takes about ten minutes. You need the .NET 10 or .NET 11 SDK.

## 1. Create the server

```bash
dotnet new web -n ChatServer
```

```bash
cd ChatServer
```

```bash
dotnet add package MqttWire.Server --prerelease
```

`MqttWire.Server` brings in `MqttWire`, the client package, at the same version.

## 2. Write the handler

Replace `Program.cs` with:

```csharp
using System.Text;
using MqttWire;
using MqttWire.Server;

WebApplicationBuilder builder = WebApplication.CreateBuilder(args);
builder.Services.AddMqttWireServer<ChatHandler>();

WebApplication app = builder.Build();
app.UseWebSockets();
app.MapMqttWire("/mqtt");
app.Run("http://localhost:5000");

public sealed class ChatHandler : IMqttWireHandler
{
    private readonly MqttTopicRouter _router = new();

    public ValueTask<MqttConnectResult> OnConnectAsync(MqttConnectRequest request, CancellationToken cancellationToken) =>
        ValueTask.FromResult(string.IsNullOrWhiteSpace(request.UserName)
            ? MqttConnectResult.Refuse(MqttReasonCode.BadUserNameOrPassword, "Say who you are.")
            : MqttConnectResult.Accept(state: request.UserName));

    public MqttAdmitResult OnAdmit(MqttWireConnection connection, MqttWireConnection? replaces) =>
        MqttAdmitResult.Accepted;

    public MqttSubscribeResult OnSubscribe(MqttWireConnection connection, string topicFilter, MqttSubscribeOptions options) =>
        topicFilter.StartsWith("chat/", StringComparison.Ordinal) && _router.Subscribe(connection, topicFilter, options)
            ? MqttSubscribeResult.Granted(options.QoS)
            : MqttSubscribeResult.NotAuthorized;

    public void OnUnsubscribe(MqttWireConnection connection, string topicFilter) =>
        _router.Unsubscribe(connection, topicFilter);

    public MqttPublishResult OnPublish(MqttWireConnection connection, in MqttPublish publish)
    {
        if (!_router.IsSubscribed(connection, publish.Topic))
        {
            return MqttPublishResult.Refuse(MqttReasonCode.NotAuthorized, "Join the room first.");
        }

        string line = $"{connection.State}: {Encoding.UTF8.GetString(publish.Payload)}";
        _router.Publish(MqttTopic.Create(publish.GetTopic()), Encoding.UTF8.GetBytes(line), publish.QoS);
        return MqttPublishResult.Accepted;
    }

    public void OnClosed(MqttWireConnection connection, MqttCloseReason reason)
    {
        _router.Remove(connection);
        Console.WriteLine($"{connection.State} left: {reason}");
    }
}
```

What is in there:

- `AddMqttWireServer<ChatHandler>()` registers the server and your handler; `MapMqttWire("/mqtt")`
  is the WebSocket endpoint clients connect to. `UseWebSockets()` must come before it.
- MqttWire is a connection server, not a broker: it speaks MQTT 5 with each client, and asks
  your handler at every step. One handler serves every connection.
- `OnConnectAsync` decides who connects. Here, anyone with a user name, which is a nickname the
  user picks: nothing checks it, and two people can pick the same one. A real host checks a token
  or a password, and has the `HttpContext` of the WebSocket request at hand. The name goes into
  the connection's state slot, `connection.State`.
- `OnSubscribe` decides what a subscription means. Here, a client may join any room under
  `chat/`, and the `MqttTopicRouter` remembers it. The server itself keeps no subscriptions.
- `OnPublish` decides where a message goes. Here, only a member of a room may speak in it, and
  the line goes to the room labelled with `connection.State`, the name the client connected
  with: a client cannot change its label by what it writes in the message. That the label names
  the right person holds only for a host whose `OnConnectAsync` verifies the user.
- `OnClosed` is called once for every connection that was let in. The router sends to a
  connection until you remove it.
- The results fail closed: anything but an explicit accept is a refusal.

## 3. Write the client

In another folder, next to `ChatServer`:

```bash
dotnet new console -n ChatClient
```

```bash
cd ChatClient
```

```bash
dotnet add package MqttWire --prerelease
```

Replace `Program.cs` with:

```csharp
using System.Text;
using MqttWire;

Console.Write("Your name? ");
string name = Console.ReadLine() ?? "";

await using MqttWireClient client = new(new MqttWireClientOptions
{
    Uri = new Uri("ws://localhost:5000/mqtt"),
    ClientId = $"chat-{name}",
    UserName = name,
    OnMessage = (in MqttPublish message) => Console.WriteLine(Encoding.UTF8.GetString(message.Payload)),
    OnClosed = info => Console.WriteLine($"(disconnected: {info.Reason} {info.ReasonCode})"),
});

MqttConnectAck ack = await client.ConnectAsync();
if (!ack.IsConnected)
{
    Console.WriteLine($"(not connected: {ack.ReasonString ?? ack.Failure.ToString()})");
    return;
}

MqttRequestResult joined = await client.SubscribeAsync("chat/lobby", MqttQoS.AtLeastOnce);
if (!joined.IsSuccess)
{
    Console.WriteLine($"(not in chat/lobby: {joined.Status} {joined.ReasonCode})");
    return;
}

Console.WriteLine("(in chat/lobby: type a line and press Enter)");

while (Console.ReadLine() is { } text)
{
    MqttRequestResult published = await client.PublishAsync("chat/lobby", Encoding.UTF8.GetBytes(text), MqttQoS.AtLeastOnce);
    if (!published.IsSuccess)
    {
        Console.WriteLine($"(not sent: {published.Status} {published.ReasonCode})");
    }
}
```

- `ConnectAsync` returns an `MqttConnectAck` for every outcome, a refusal included; it does not
  throw for one.
- `OnMessage` gets each message as an `MqttPublish`, which is valid only while the handler runs:
  copy what must outlive it.
- `SubscribeAsync` reports its outcome rather than throwing: a refusal from your `OnSubscribe`,
  or `ConnectionLost` when the connection ended before the server answered. Check it before you
  count on the subscription.
- `PublishAsync` at QoS 1 completes with the server's acknowledgement. A refusal from your
  `OnPublish` comes back in it, as `IsSuccess` false and the reason code.
- The client id names the connection: the server lets one connection per client id in.

## 4. Run it

Start the server in its folder:

```bash
dotnet run
```

Then start the client in two more terminals, with two different names, and chat:

```
Your name? alice
(in chat/lobby: type a line and press Enter)
hello bob
alice: hello bob
bob: hi alice
```

Each line comes back to its sender too, since the sender is subscribed to the room.

Things to try:

- **Give no name.** Your `OnConnectAsync` refuses the client, and it prints your reason:
  `(not connected: Say who you are.)`.
- **Start a client with a name that is already connected.** The new connection takes over: the
  old client prints `(disconnected: ServerDisconnected SessionTakenOver)`, and the server prints
  `bob left: TakenOver`.
- **Stop the server** with Ctrl+C. A client that is idle, as these are, is told
  `ServerShuttingDown`; one the server is writing to at that moment sees its link lost instead.
  The server calls `OnClosed` for each before it stops.

In both cases the connection has ended, and an `MqttWireClient` never reconnects; the program
has not ended, though. Its input loop still runs, and a line typed now prints
`(not sent: NotConnected UnspecifiedError)`. Leave it with Ctrl+C, or end its input (Ctrl+D, or
Ctrl+Z and Enter on Windows).

## 5. Reconnect by yourself

`MqttWireReconnectingClient` makes a new connection after each one ends, backs off between
attempts, and subscribes again to what you subscribed to through it. Replace the client's
`MqttWireClient` and `ConnectAsync` with:

```csharp
await using MqttWireReconnectingClient client = new(new MqttWireReconnectOptions
{
    ClientOptions = _ => ValueTask.FromResult(new MqttWireClientOptions
    {
        Uri = new Uri("ws://localhost:5000/mqtt"),
        ClientId = $"chat-{name}",
        UserName = name,
    }),
    OnMessage = (in MqttPublish message) => Console.WriteLine(Encoding.UTF8.GetString(message.Payload)),
    OnConnected = info => Console.WriteLine(info.IsReconnect ? "(back)" : "(connected)"),
    OnDisconnected = info => Console.WriteLine($"(disconnected: {info.Reason})"),
});

MqttConnectAck ack = await client.StartAsync();
```

Keep the rest, the check of the subscription included: the client subscribes again on every new
connection only to what the server granted. Now stop the server and start it again: the client
prints `(disconnected: ServerDisconnected)`, then `(back)` once the server is up, and is in
`chat/lobby` again.

What happened while it was away is gone. A line typed while the server is down is not sent:
`PublishAsync` answers `NotConnected` at once, and nothing is queued, with a session or without.
The lines the others sent meanwhile are not brought back either: the server holds nothing for a
client that is away, unless the host turns [sessions](server.md#sessions) on and the client asks
for one with `SessionExpiryInterval`, and sessions are kept in memory, so a server that stops
ends them all. A session covers a client that loses its
connection while the server stays up: when it comes back, it is sent the messages the server
held for it, and its QoS 1 and 2 publishes that were in flight are sent again.

`ClientOptions` is called before every attempt, so a token that has expired can be replaced
there.

## What you did not have to write

The MQTT 5 protocol, QoS 1 and its acknowledgements, keep-alive, the one connection per client
id, a table of subscribers, one copy of a message for every subscriber, the bounds on what may
wait for a slow client, and an orderly shutdown. What is left is yours: who connects, what a
subscription means, and where each message goes.

## Next

- [The server](server.md): the handler in depth, the options, properties, subscription
  identifiers, sessions and enhanced authentication.
- [The client](client.md): publishing without waiting, properties, sessions, authenticating with
  a challenge, and Blazor WebAssembly.
- [API reference](api-reference.md): every public type and member, with its purpose.
- [Routing with MqttTopicRouter](router.md): shared subscriptions and retained messages.
- [The GroupChat sample](../samples/GroupChat): the same idea with groups and a Blazor
  WebAssembly client.
