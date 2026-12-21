# RetainedStore

A state server on MqttWire whose retained messages outlive a restart: a client retains the state
of a device on a topic, `state/lamp` say, and a client that subscribes later is sent it, also
after the server was stopped or killed and started again. `MqttTopicRouter` keeps the messages in
memory and saves their changes in the background to `SqliteRetainedMessageStore`, a store of
the sample's own over a SQLite file. MqttWire itself ships only the interface,
`IMqttRetainedMessageStore`; a host writes the store for its own database.

| File | What it is |
|---|---|
| `Program.cs` | The host: it opens the store, loads the router before the server takes connections, and stops the saving in a `finally`. |
| `StateHandler.cs` | The handler: exact topics through the router, and `Retain` before each publish is sent on. Nothing in it is about the store. |
| `SqliteRetainedMessageStore.cs` | The store: one table, a load that checks every row, and a save of each batch in one transaction. |

## Running it

```
dotnet run --project samples/RetainedStore/RetainedStore.Server -f net11.0
```

It listens on <http://localhost:5000> (set `ASPNETCORE_URLS` for another address) with MQTT at
`/mqtt`, and keeps the messages in `retained.db` in the folder it runs in. Another file:

```
dotnet run --project samples/RetainedStore/RetainedStore.Server -f net11.0 -- --ConnectionStrings:Retained "Data Source=C:/data/retained.db;Default Timeout=5"
```

Retain a message with any MQTT 5 client over WebSockets, stop the server, start it again, and
subscribe to the topic: the message is there, with its retain flag and its properties. The log
says how many messages were loaded at the start, and how many were not saved at the stop when it
is not 0.

## What to look at

**`Program.cs`**:

- **The load comes before `StartAsync`,** so that no client can retain a message before the
  router knows what the storage holds. A `Retain` before the load has succeeded throws.
- **The stop is in a `finally`,** with a limit of 10 seconds, so that a start that fails after
  the load still ends the saving. It returns how many topics were not saved: 0 means the file
  holds what the memory held. Only after it has completed is the store disposed (`await using`):
  the router never calls it again.
- **A crash loses what was not saved yet.** The router acknowledges a publish when the message is
  in memory, and saves it a moment later. Killing the process loses the changes of that moment;
  stopping it saves them.

**`SqliteRetainedMessageStore.cs`**:

- **The topic is a `BLOB` key,** compared by its exact bytes, in a `STRICT` table `WITHOUT ROWID`.
  The store refuses to open a file whose table `retained` has another shape or another primary key,
  and changes nothing in it.
- **A save is repeatable:** an upsert, and a delete that may find nothing, in one transaction that
  is rolled back when anything fails. A message whose topic, payload or properties are longer than
  the store's limits fails the save before anything is written, so the file never holds a row its
  load refuses. The router tries a batch that failed again, in smaller
  batches, and a topic the file refuses alone is held back while the others are saved.
- **A load checks every row before it reads it:** the type and the length of the topic, the
  payload and the properties, a QoS of 0, 1 or 2, a time a `DateTimeOffset` can hold, and the
  properties with `MqttMessageProperties.TryDecode`. A row that fails the checks fails the load
  with a message that names the topic by its length and at most 32 of its bytes, and never holds
  the payload. Raise `MaxPayloadBytes` and the other limits to read larger rows.
- **Microsoft.Data.Sqlite runs its asynchronous methods synchronously,** on the thread that calls
  them. The router calls the store from the thread pool, never from a connection's read path, so
  a save that blocks holds up the saving and nothing else.
- **It waits 30 seconds for a lock by default.** The sample's connection string sets
  `Default Timeout=5`, below the stop's limit of 10: the stop waits for the save in progress, so
  its limit means something only when the store's own is shorter. A save that times out is tried
  again; when its task has ended, nothing of it is written any more, as the interface asks.
- **One store serves one server.** Two servers on one file would write over each other's
  messages.

See [Keeping retained messages across a restart](../../docs/router.md#keeping-retained-messages-across-a-restart)
for what the store must do, and [the design](../../docs/specs/2026-12-15-retained-message-store-design.md).
