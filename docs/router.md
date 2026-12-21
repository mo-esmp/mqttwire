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
- **The messages are kept in memory,** and lost with the process, unless the router has a
  store: see [Keeping them across a restart](#keeping-retained-messages-across-a-restart).
- **A host without the router** has what it needs to keep its own: the options in `OnSubscribe`,
  `publish.Retain` and `publish.MessageExpiryInterval` in `OnPublish`, and the retain flag on
  `TrySend`.
- A retained message costs its topic and its payload and about 190 to 220 bytes more
  ([the measurements](bench/2026-12-retained-messages.md)).
  MqttWire's own client does not set the retain flag or the subscription options yet; other
  MQTT 5 clients do.


## Keeping retained messages across a restart

Give the router a store and it loads the retained messages at start and writes every change to
the store in the background. `OnPublish` and `OnSubscribe` stay as they are: `Retain` never waits
for the storage, and the storage never sees a lock of the router's.

You implement `IMqttRetainedMessageStore` over your own database or files, with two methods:

```csharp
public interface IMqttRetainedMessageStore
{
    // Every record the storage holds, in any order, one for each topic.
    IAsyncEnumerable<MqttRetainedRecord> LoadAsync(CancellationToken cancellationToken);

    // For each topic, the record given, or none when the change's Record is null.
    Task SaveAsync(IReadOnlyList<MqttRetainedChange> changes, CancellationToken cancellationToken);
}
```

And you call two methods of the router, the load before the server takes connections and the stop
in a `finally`, so that a start that fails after the load still ends the saving:

```csharp
MqttTopicRouter router = new(new MqttTopicRouterOptions { RetainedMessageStore = store });
builder.Services.AddSingleton(router);
builder.Services.AddMqttWireServer<StateHandler>();
await using WebApplication app = builder.Build();
app.UseWebSockets();
app.MapMqttWire("/mqtt");

await router.LoadRetainedAsync();
try
{
    await app.StartAsync();
    await app.WaitForShutdownAsync();
}
finally
{
    using CancellationTokenSource limit = new(TimeSpan.FromSeconds(10));
    int unsaved = await router.StopRetainedAsync(limit.Token);
    // From here the router never calls the store again, and you may dispose it.
}
```

[`samples/RetainedStore`](https://github.com/mo-esmp/mqttwire/tree/main/samples/RetainedStore)
is such a host, with a store on SQLite.

- **`SaveAsync` must be repeatable.** A call that throws is followed by others with the same
  topics, so write an insert-or-replace and a delete that may find nothing. A batch need not be
  atomic; one transaction is fine. The router makes one call at a time, from the thread pool, and
  tries again after 1 second, then 2, 4 and so on up to 30. It does not log a failure: your class
  can. **When the returned task has ended, nothing of that call may be written any more:** a store
  that gives up after a time limit and leaves its command running could have an old batch
  overwrite a newer one. Set the storage's own timeouts short; the token is canceled only by a
  stop.
- **A topic is a key by its exact bytes** (`MqttTopic.Utf8`). A column that compares without case,
  or trims, would make one of two topics.
- **The stop saves what is left, then ends the saving for good.** It returns how many topics were
  not saved: 0 means the storage holds what the memory holds. It makes every retry that waits at
  once, once, and waits for the `SaveAsync` in progress; canceling its token cancels that call's
  token, makes no other, and returns. With a storage that is down the stop ends only by its token,
  so give it one. Log the number when it is not 0.
- **A crash loses every change that was not saved:** new messages, replacements and removals alike,
  though their publishers were told they were kept. A message a client cleared can be back after
  a crash, and a topic can be back at an older message. With a healthy storage that is the last
  moments; after an outage, everything since it began. That is the price of a read path that never
  waits.
- **A record the storage refuses does not hold back the others.** A batch that fails is tried
  again in smaller batches, and a topic that fails alone is held back and tried by itself, after 1
  second and then up to every 30, while the rest are saved. A storage that refuses 256 removals for
  good stops new messages from being saved.
- **`UnsavedRetainedChanges`** counts the topics that wait to be saved or are in a save that has
  not ended. It is the number for a health check or a metric: it grows while the storage is down
  or slow, and stays above 0 while a record is refused.
- **The load checks what it reads against the limits.** It reads at most
  `MaxRetainedMessages` + 256 records, which may together hold at most twice `MaxRetainedBytes`;
  past either it fails, names the limit, and leaves the storage as it is: raise the limit and start
  again. An expired record is not kept, and its topic is removed from the storage. A record the
  router could not have written (a topic there twice, a topic that begins with `$share/`) fails
  the load. With `MaxRetainedMessages` at 0 a record that has not expired fails it too. A load that
  fails leaves nothing behind and may be called again.
- **What a store reads is input,** like a packet: a storage can be edited or damaged. Check a row
  before you make a record of it: the type and the length of the key, a QoS of 0, 1 or 2 before
  you narrow the number, a payload that is not empty, and the properties with
  `MqttMessageProperties.TryDecode`. Look at the length of a large value before you read it. Keep
  the properties as one column: `MqttMessageProperties.Encoded` gives their bytes, as MQTT encodes
  them.
- **`Retain` before the load has succeeded throws** `InvalidOperationException`: a host that forgot
  to load would otherwise write over its storage. After the stop, `Retain` changes the memory only.
- **One store serves one server.** Two servers on one storage would write over each other's
  messages.
- **A host that keeps a storage of its own** beside the router, without a store, calls
  `Retain(publish, out MqttRetainedMessage stored)` and hands `stored` to its writer for `Stored`,
  and its topic for `Cleared`; their topic and payload are the router's own copies and stay valid
  after `OnPublish` returns. At start it gives each record back with
  `Retain(MqttTopic, ReadOnlySpan<byte>, MqttQoS, TimeSpan? expiresIn, MqttMessageProperties properties)`,
  which copies the payload. The store above does all of that, and orders the writes for you.
- Waiting messages cost about 64 bytes each and removals about 160 besides their topic, and a
  saved backlog gives its memory back
  ([the measurements](bench/2026-12-retained-message-store.md)).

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
