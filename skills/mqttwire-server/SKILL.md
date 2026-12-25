---
name: mqttwire-server
description: Build an MQTT 5 over WebSockets server in ASP.NET Core with the MqttWire.Server package (AddMqttWireServer, IMqttWireHandler, MqttTopicRouter). Use when writing or reviewing code that accepts MQTT clients, routes topics, keeps retained messages or sends to connected devices with MqttWire.
license: MIT
---

# MqttWire.Server

MqttWire.Server is a **connection server, not a broker**. It speaks MQTT 5 with each client and asks your
`IMqttWireHandler` who connects, what a subscription means and where a message goes. Nothing is routed, matched or
retained unless the handler does it, by itself or with `MqttTopicRouter`. MQTT 5 over WebSockets only: no TCP
endpoint, no MQTT 3.1.1, no Will messages.

## A complete host

One device publishes to its own topic; others follow it, and get its latest value when they subscribe.

```csharp
using MqttWire;
using MqttWire.Server;

WebApplicationBuilder builder = WebApplication.CreateBuilder(args);
builder.Services.AddSingleton<MqttTopicRouter>();
builder.Services.AddMqttWireServer<HubHandler>(options => options.MaxTotalOutgoingBytes = 256 * 1_048_576);

WebApplication app = builder.Build();
app.UseWebSockets();                 // before MapMqttWire
app.MapMqttWire("/mqtt");
app.Run();

public sealed class HubHandler(MqttTopicRouter router) : IMqttWireHandler   // one instance for all connections
{
    public ValueTask<MqttConnectResult> OnConnectAsync(MqttConnectRequest request, CancellationToken cancellationToken) =>
        ValueTask.FromResult(IsValid(request.UserName, request.Password.Span)
            ? MqttConnectResult.Accept(state: request.UserName)     // read back as connection.State
            : MqttConnectResult.Refuse(MqttReasonCode.BadUserNameOrPassword));

    // The same client id takes over the old connection: allow it to the same user only.
    public MqttAdmitResult OnAdmit(MqttWireConnection connection, MqttWireConnection? replaces) =>
        replaces is null || Equals(replaces.State, connection.State)
            ? MqttAdmitResult.Accepted
            : MqttAdmitResult.Refuse(MqttReasonCode.ClientIdentifierNotValid);

    public MqttSubscribeResult OnSubscribe(MqttWireConnection connection, string topicFilter, MqttSubscribeOptions options) =>
        MayRead(connection, topicFilter) && router.Subscribe(connection, topicFilter, options)
            ? MqttSubscribeResult.Granted(options.QoS)
            : MqttSubscribeResult.NotAuthorized;

    public void OnUnsubscribe(MqttWireConnection connection, string topicFilter) =>
        router.Unsubscribe(connection, topicFilter);

    public MqttPublishResult OnPublish(MqttWireConnection connection, in MqttPublish publish)
    {
        if (publish.GetTopic() != $"devices/{connection.State}/value")
        {
            return MqttPublishResult.Refuse(MqttReasonCode.NotAuthorized);
        }

        if (router.Retain(publish) == MqttRetainResult.Full)        // keeps it only if the client set the retain flag
        {
            return MqttPublishResult.Refuse(MqttReasonCode.QuotaExceeded);   // and do not send it on
        }

        router.PublishFrom(connection, publish);
        return MqttPublishResult.Accepted;
    }

    public void OnClosed(MqttWireConnection connection, MqttCloseReason reason) =>
        router.Remove(connection);   // always, or the router keeps a dead subscriber
}
```

`IsValid` and `MayRead` are yours.

## What is easy to get wrong

- **The router takes exact topics.** `Subscribe` returns `false` for `+` and `#`. To offer `sites/a/+/value`, accept
  that filter in `OnSubscribe` and subscribe the connection to each concrete topic (and undo it in `OnUnsubscribe`),
  or publish each message to one more topic for the whole site. `$share/...` needs `SharedSubscriptions = true`.
- **Retained messages.** `Retain(publish)` does nothing for a publish without the retain flag, and MqttWire's own
  client cannot set that flag. To keep the latest value whatever the client sent, use the overload
  `router.Retain(MqttTopic.Create(topic), publish.Payload, publish.QoS, publish.MessageExpiryInterval, MqttMessageProperties.CopyFrom(publish))`.
  An empty payload removes the message. The defaults hold 10,000 messages and 16 MiB, in memory; set
  `MqttTopicRouterOptions.RetainedMessageStore` to survive a restart.
- **`publish` is valid only during `OnPublish`**: its payload, topic and properties. `connection.TrySend` and
  `router.Publish(topic, payload, qos)` keep the array you give them, so pass `publish.Payload.ToArray()`.
  `PublishFrom` copies for you.
- **Handler calls must be quick.** All but `OnConnectAsync` are synchronous. Do not block on I/O or on a `Task`: copy
  what you need into a bounded `Channel<T>` and work there. `OnAdmit` must not call back into the server.
- **Sending from outside a client's publish** (an endpoint, a job): `router.Publish(...)` returns how many
  connections took the message; `connection.TrySend(...)` returns `MqttSendResult`, and only `Taken` means it was
  accepted for sending, not that it arrived. `MqttWireServer.TryGetConnection(clientId)` finds a connection by a
  client id that the *client* chose, so check that its `State` is the user you mean.
- **Send at no higher QoS than you granted.** The router does this; with `TrySend` it is yours to do.
- **Slow clients are bounded already.** Past `MaxOutgoingMessages` (1,000) or `MaxOutgoingBytes` (1 MiB) a client is
  disconnected without delaying others. Do not add queues of your own per client. A client that gets many retained
  messages at once needs limits that hold them. `MaxTotalOutgoingBytes` and `MaxConnections` are off by default.
- **Clients that are away get nothing** unless `MaxSessionExpiryInterval` is set and the client asks for a session.
- **Every result fails closed**: `default` is a refusal. The handler is a singleton, so no scoped dependencies.

## More

Read only what the task needs, at `https://raw.githubusercontent.com/mo-esmp/mqttwire/main/docs/`: `server.md`
(options, sessions, properties, enhanced authentication), `router.md` (shared subscriptions, retained messages, the
store), `mqtt-support.md` (every packet and limit), `metrics.md`. They describe the latest source, which can be ahead
of the installed package; the XML documentation beside the package's DLL matches it exactly.
