# Routing with MqttTopicRouter

The server keeps no subscription table and sends nothing on by itself: where a message goes is
your handler's decision. `MqttTopicRouter`, in `MqttWire.Server`, is the optional table a
handler routes with: exact topics, shared subscriptions and retained messages. It builds on the
handler of [the server guide](server.md).

## Routing between clients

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

    // OnConnectAsync, OnAdmit and MayJoin are yours, as in the server guide.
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
  ([the measurements](bench/2026-12-topic-router.md)).

## Shared subscriptions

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
  ([the measurements](bench/2026-12-shared-subscriptions.md)).

## Retained messages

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
  ([the measurements](bench/2026-12-retained-messages.md)).
  MqttWire's own client does not set the retain flag or the subscription options yet; other
  MQTT 5 clients do.

## Sample: a group chat

[`samples/GroupChat`](../samples/GroupChat) is a chat with a topic per group and every member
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
