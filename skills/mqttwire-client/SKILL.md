---
name: mqttwire-client
description: Connect .NET apps, services and Blazor WebAssembly to an MQTT 5 server over WebSockets with the MqttWire package (MqttWireClient, MqttWireReconnectingClient). Use when writing or reviewing code that publishes, subscribes or reconnects with MqttWire.
license: MIT
---

# MqttWire client

MQTT 5 over WebSockets (`ws://`, `wss://`) only: no `mqtt://` TCP and no MQTT 3.1.1. It is not MQTTnet: there is no
factory, options builder or message builder.

- `MqttWireClient`: one instance is one connection. It never reconnects.
- `MqttWireReconnectingClient`: reconnects with a back-off and subscribes again by itself. Use it for anything that
  stays connected.

```csharp
await using MqttWireReconnectingClient client = new(new MqttWireReconnectOptions
{
    // Called before every attempt, so get a fresh token here.
    ClientOptions = async ct => new MqttWireClientOptions
    {
        Uri = new Uri("wss://example.com/mqtt"),
        ClientId = "meter-17",                       // stable: a second connection with it takes over the first
        UserName = "meter-17",
        Password = await tokens.GetTokenAsync(ct),
    },
    OnMessage = (in MqttPublish message) => incoming.Writer.TryWrite((message.GetTopic(), message.Payload.ToArray())),
    OnConnected = info => log.LogInformation("Online (again: {IsReconnect})", info.IsReconnect),
    OnDisconnected = info => log.LogWarning("Offline: {Reason} {Code}", info.Reason, info.ReasonCode),
    OnSubscriptionRefused = (filter, result) => log.LogError("Refused: {Filter} {Code}", filter, result.ReasonCode),
    OnStopped = ack => log.LogCritical("Refused for good: {Code} {Reason}", ack.ReasonCode, ack.ReasonString),
    OnCallbackError = error => log.LogError(error, "A callback failed"),
});

MqttConnectAck ack = await client.StartAsync(stoppingToken);                       // waits for the first connection
MqttRequestResult subscribed = await client.SubscribeAsync("meters/17/commands", MqttQoS.AtLeastOnce, stoppingToken);
MqttRequestResult sent = await client.PublishAsync("meters/17/reading", payload, MqttQoS.AtLeastOnce);
```

## What is easy to get wrong

- **Outcomes are results, not exceptions.** Check `ack.IsConnected` and `result.IsSuccess`. A refusal by the server is
  `Status == Completed` with a `ReasonCode` of 0x80 or more.
- **Nothing is queued while offline.** `PublishAsync` answers `NotConnected` at once, also in the reconnecting client.
  What must not be lost goes into a queue of your own (on disk if it must survive a restart), is published at QoS 1
  or 2, and leaves the queue only on `IsSuccess`. At QoS 0 `IsSuccess` says only that the message was handed over for
  sending, not that the server has it. At QoS 1 and 2:

  | `Status` | Meaning | Do |
  |---|---|---|
  | `Completed`, `IsSuccess` | The server has it | Remove it |
  | `Completed`, not `IsSuccess` | The server refused it | Log it. Send it again only for a cause that passes, such as `QuotaExceeded` |
  | `ConnectionLost` | It may or may not have arrived | Send again, with an id of yours so that the receiver can drop a duplicate |
  | `NotConnected`, `SendQueueFull`, `ReceiveMaximumReached`, `NoFreePacketIdentifier` | Not sent | Try again later |
  | `PacketTooLarge`, `QoSNotSupported` | Not sent | Will never work as it is |

- **Bad credentials end the reconnecting client for good.** On `BadUserNameOrPassword`, `NotAuthorized`, `Banned`,
  `ClientIdentifierNotValid`, `UnsupportedProtocolVersion` or `BadAuthenticationMethod` it calls `OnStopped` and never
  tries again. A service that must recover (a token refused by a passing fault) disposes it, waits and starts a new one.
- **Other failed attempts are not reported**: the reconnecting client just tries again. To log why a connect failed (DNS,
  TLS, a refused upgrade), write your own loop over `MqttWireClient`, whose `ConnectAsync` returns `Failure` and
  `Exception`.
- **`OnMessage` runs on the read loop.** The `MqttPublish` is valid only during the call: copy what you keep. Do not
  block or wait for a request of the same client in it, and do not use `async` there: hand over to a `Channel<T>`.
  An exception from it ends the connection.
- **Do not subscribe again in `OnConnected`.** The reconnecting client does that for what the server granted.
- **Messages missed while away are lost** unless `SessionExpiryInterval` is set *and* the server keeps sessions
  (`info.Ack.SessionPresent`). Otherwise fetch the current state by your own means in `OnConnected`.
- **The client cannot set the retain flag or a Will.**

## More

`https://raw.githubusercontent.com/mo-esmp/mqttwire/main/docs/client.md` has sessions, request and response
properties, subscription identifiers and enhanced authentication. It describes the latest source, which can be ahead
of the installed package; the XML documentation beside the package's DLL matches it exactly.
