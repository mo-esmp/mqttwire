# GroupChat

A group chat on MqttWire: a topic per group, every member subscribed. It shows shared topics
through the host (design 6.10): MqttWire's server does not route, the sample's handler decides
who may join and send, and an `MqttTopicRouter` keeps who is in which group and sends each
message to its members.

| Project | What it is |
|---|---|
| `GroupChat.Server` | An ASP.NET Core host with MqttWire's server at `/mqtt`. `ChatHandler` is all of the chat's logic; its `MqttTopicRouter` is the table of who is in which group. It also serves the client. |
| `GroupChat.Client` | A Blazor WebAssembly page. `ChatSession` wraps one `MqttWireReconnectingClient`. |

## Running it

```
dotnet run --project samples/GroupChat/GroupChat.Server -f net11.0
```

The sample builds for .NET 10 and .NET 11, like the packages, and `-f` chooses which one runs:
`-f net10.0` for .NET 10. The Blazor WebAssembly client is the build of the same target.

Open <http://localhost:5210> in two browser tabs, give each a name, join the same group in both
and send a message from each.

## What to look at

**`ChatHandler`** (the server's side):

- `OnConnectAsync` accepts a client that gives a name as its user name, and puts the name into
  the connection's state slot. A real host checks a password or a token here.
- `OnSubscribe` is "join a group": the handler's check first, then the router. It grants a
  filter of the form `groups/<name>`, with a name of at most 64 characters, and refuses every
  other, wildcards included. The options the client asked for are passed on to the router as
  they are, so a client that asks for No Local does not get its own messages back.
- `OnPublish` is "send to a group". It refuses a topic the sender has not joined, which it asks
  the router (`IsSubscribed`), by the topic's bytes. Then `PublishFrom` does what a host most
  easily gets wrong:
  - **the payload is copied, once.** `publish.Payload` is valid only during the call, and
    `TrySend` keeps what it is given, so one copy is shared by every member;
  - **each member gets the message at no higher QoS than it was granted.** The server keeps no
    record of subscriptions; the router remembers the QoS and uses the lower of it and the
    publish's.
- **A publish copies nothing but the payload,** makes no string for the topic and takes no lock.
  The router keeps each topic encoded once, and its members in an array that a publish reads
  as it is.
- The members are sent to with no lock held: `TrySend` can disconnect a member that has fallen
  too far behind, and nothing waits for that member's `OnClosed`.
- `OnUnsubscribe` and `OnClosed` take the connection out of the router. A host that uses a
  router always calls `Remove` from `OnClosed`.
- The chat keeps no retained message: a group has no "last message" to show a member who joins.
  A host that wants one calls the router's `Retain` before `PublishFrom`
  ([the router guide](../../docs/router.md#retained-messages)).

**`ChatSession`** (the client's side):

- The options of every connection come from a callback, which is where a real application
  fetches a fresh token before each attempt.
- A granted subscription is remembered by the reconnecting client and made again on every later
  connection. Stop the server and start it again: both tabs show `reconnecting`, then
  `connected`, and the next message arrives in both without a reload.
- Nothing is brought back: a message sent while a tab was disconnected never reaches it, and a
  message sent from a disconnected tab is refused at once (`NotConnected`), not queued.
- In a browser the WebSocket is the browser's own, so the client sets no request header, no TLS
  or proxy setting and no WebSocket keep-alive option on it.

## Checked in a browser

Design 6.13 item 9 asks for the client to be run once in Blazor WebAssembly by hand.

| | |
|---|---|
| Date | 2026-11-23 |
| Browser | Chromium 156.0.8078.75 on Windows 11 (the browser pane of the Claude desktop app, driven by Claude) |
| Build | Release, .NET SDK 10.0.404, ASP.NET Core 10.0.15 |

1. **Two names join the group `demo`; a message from each appears in both tabs.** Passed: `ada`
   and `bob` joined, and `bob: hello from bob` and `ada: hello from ada` appeared in both.
2. **The server is stopped and started again.** Passed, with `bob` and a third tab, `cy`: both
   showed `reconnecting` within 3 seconds of the stop and `connected` again after the start,
   without a reload. `bob: back again`, sent after that, appeared in both, so the subscription
   had been made again. (The tool that restarts the server reloads the tab it opened first,
   which is why `ada`'s tab was not one of the two.)
3. **The browser's console.** No error and no warning while the server was up. While it was
   down, the browser itself logged `WebSocket connection to 'ws://localhost:5210/mqtt' failed`
   once for each attempt to reconnect, and the .NET runtime a `MONO_WASM: WebSocket error`
   warning beside it. A page cannot turn those lines off; the application logged nothing.

Not checked: any other browser, a phone, and `wss` behind TLS.

On 2026-12-01, when the handler moved to `MqttTopicRouter`, step 1 was run again in the same
browser pane, on a Release build for .NET 11: `ada` and `bob` joined `demo`, and
`bob: hello from bob` appeared in both tabs. Steps 2 and 3 were not repeated.
