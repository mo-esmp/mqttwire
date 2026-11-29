# `TryPublish`: a publish that keeps nothing for its acknowledgement

An addition to the public API of `MqttWireClient` and `MqttWireReconnectingClient`, for issue
#53. It amends section 6.3 ("Public API: the client") and section 6.9 ("The client
connection", the bullet on packet identifiers) of [the design](2026-11-19-mqttwire-design.md),
which stays the authority for everything else.

This changes the client only. Nothing in `src/MqttWire/Link` or `src/MqttWire/Codec` changes,
and `MqttWire.Server` does not use what changes: its behaviour is the same, and the interop
tests pass as they did.

Status: written on 2026-11-29 with the change itself. The owner chose the name and the shape
that day (section 6); the rest is for the owner to check in the pull request.

## 1. Intent

`PublishAsync` says that a caller that does not care about the acknowledgement need not await
its result. That is safe, but at QoS 1 and 2 it costs an object per publish:

- every accepted QoS 1 or 2 publish rents a `RequestCompletion` from the pool of its
  connection;
- the PUBACK, the PUBCOMP or the end of the connection completes it;
- it goes back to the pool only when its result is read (`RequestCompletion.GetResult`).

A caller that drops the task never reads the result. The pool stays empty, and every such
publish makes a new completion for the garbage collector: 64 bytes
([the measurement](../bench/2026-11-unread-publish.md)). It is the only allocation of the send
path that the caller cannot avoid.

`GrainWire.Client` is such a caller (mo-esmp/grainwire#8). It publishes every command, join and
sync at QoS 1 and waits for the room's reply, not for the PUBACK.

The caller cannot fix this well from outside. Reading the result returns the completion, but a
completion runs its continuation asynchronously (design 10, item 6, so that application code
never runs on the read loop): a continuation registered only to read the result costs a
thread-pool work item for every acknowledgement and an awaiter object of the caller's own.
Awaiting in an `async` method costs a state machine or a `Task` per publish instead.

## 2. Goals, non-goals, anti-goals

Goals:

- A way to publish that reports what is known at once, taken or why not, and keeps nothing for
  the caller.
- It allocates nothing in the steady state, at every QoS.
- It keeps what `PublishAsync` promises about order: the message is checked, encoded and queued
  before the call returns, behind every message of an earlier call of either method.
- A QoS 1 or 2 message is still a QoS 1 or 2 message on the wire, with everything the client
  does for one: the packet identifier, the place in the server's Receive Maximum, the PUBREL
  after a PUBREC, the acknowledgement deadline.

Non-goals:

- Changing what `PublishAsync` does or costs. It gains two sentences of documentation.
- Telling the caller later how the exchange ended. A caller that wants the server's reason code
  uses `PublishAsync`.
- The same for `SubscribeAsync` and `UnsubscribeAsync`: their result is the point of the call.

Anti-goals:

- A completion handed to two publishes at once (section 4, the approach that was dropped).
- A second send path. There is one, and both methods use it.

## 3. Constraints

- The public API of a shipped package: an addition, not a change (AGENTS.md, "Design").
- The hot-path rules: no allocation, `Span<T>`, no closures.
- Both targets from one source; no code path for one target only.
- It must not block a thread and must work in Blazor WebAssembly, like the rest of the client.

## 4. Approaches

**What the caller sees.** Three shapes were put to the owner:

1. `bool TryPublish(string topic, ReadOnlySpan<byte> payload, MqttQoS qos, out MqttRequestStatus failure)`.
   The .NET `Try` pattern: `true` when the message was taken, `false` with the reason when
   nothing was sent. No existing status changes its meaning. **Chosen.**
2. A method that returns the `MqttRequestStatus` itself. One value to read, but `Completed`
   ("the exchange completed") would then also mean "taken and queued" at QoS 1 and 2.
3. A flag on `PublishAsync`. One name, but it returns a task that is always complete, needs a
   new status for "taken, acknowledgement not reported", keeps `ReadOnlyMemory<byte>`, and is a
   boolean flag, which the Framework Design Guidelines advise against.

Because the method is synchronous, the payload is a `ReadOnlySpan<byte>`: an array, a
`ReadOnlyMemory<byte>.Span` and a buffer on the stack all fit.

**What happens inside.** Two ways to keep the pool from running empty:

1. **The record holds no completion.** A record is what an exchange needs (the identifier, the
   kind, when its phase began); the completion is only how a caller is told. A publish made
   with `TryPublish` gets a record without one, and its acknowledgement, or the end of the
   connection, frees the record and tells nobody. Nothing is rented, nothing is returned, and
   the pool's lock is not taken. **Chosen.**
2. A completion that goes back to the pool when it is completed. It works only for a publish
   whose task was never handed out, so it needs the same new method, and then pays a rent and a
   return, each under the pool's lock, for a result nobody can read.

The alternative the issue names, returning every completion to the pool when it is completed
and not when it is read, is not safe for `PublishAsync`: a caller that does await would read a
completion that may already serve another publish.

## 5. The design

```csharp
public bool TryPublish(string topic, ReadOnlySpan<byte> payload, MqttQoS qos, out MqttRequestStatus failure);
```

on `MqttWireClient`, and the same on `MqttWireReconnectingClient`, which passes it to the
current connection.

- **`true`:** the send path took the message, to write it now or in its turn. It does not say
  that the message was written, or that the server has it: a connection that ends drops what
  still waits to be written. `failure` is `Completed`.
- **`false`:** nothing was sent and no packet identifier is used. `failure` says why, with the
  statuses `PublishAsync` fails at once with: `NotConnected`, `QoSNotSupported`,
  `PacketTooLarge`, `ReceiveMaximumReached`, `SendQueueFull`, `NoFreePacketIdentifier`. On the
  reconnecting client it is `NotConnected` while there is no connection: there is no queue.
- **A hand-over the send path refuses is a `false`.** The check against the connection and the
  hand-over to the send path are two steps, and the end of the connection can begin between
  them, a dispose for one. The send path then refuses the packet and gives its buffer back.
  `TryPublish` reports that as `false` with `NotConnected`, and removes the record it had put
  in place, so that the identifier and the place in the Receive Maximum are free when it
  returns. `PublishAsync` keeps its contract for the same case: a QoS 0 publish counts as handed
  over, and a QoS 1 or 2 publish completes with `ConnectionLost` when the connection has ended.
  Its caller is told either way; a caller of `TryPublish` would never be, which is why the two
  differ (amended in the pull request's review).
- **It throws** what `PublishAsync` throws, for a caller's bug only: `ArgumentNullException`
  for a null topic, `ArgumentException` for a topic MQTT cannot carry, and
  `ArgumentOutOfRangeException` for a QoS above 2. The reconnecting client throws them whether
  connected or not.
- **Order and the payload:** as `PublishAsync`. The two methods share the check, the record,
  the encoding and the hand-over to the send path, so calls of either go out in call order, and
  the payload is copied before the call returns.
- **At QoS 0** it does what `PublishAsync` does, without wrapping the outcome in a task.
- **At QoS 1 and 2** the record is in place before the packet reaches the send path, as for
  `PublishAsync`, but holds no completion:
  - the PUBACK, the PUBCOMP, or a PUBREC with a reason code of `0x80` or more frees the record,
    its identifier and its place in the Receive Maximum. A refusal is not reported;
  - a PUBREC below `0x80` is answered with PUBREL, and the record waits for the PUBCOMP;
  - an acknowledgement of the wrong kind for the identifier is still a protocol error
    (`0x82`);
  - the record counts for the acknowledgement deadline: left unacknowledged for twice the
    keep-alive, it ends the connection with `AcknowledgementTimedOut`;
  - the end of the connection frees the record. The message is not sent again, and nobody is
    told: the server may or may not have it.

**Inside.** `OutgoingRecord.Completion` becomes nullable: null for a `TryPublish` record and
for a record idle in the pool. `OutgoingRecords.TryAdd` takes a null completion. The private
`Publish` returns the immediate status and, through an `out` parameter, the completion when
one was asked for; `PublishAsync` turns that into its task and `TryPublish` into its `bool`.
The send path's `Send` returns whether it took the packet, which only this path reads.
`HandlePublishAck` and the drain at the end of a connection complete a record's completion
only when it has one. A subscribe or unsubscribe always has one.

**`PublishAsync`** is unchanged in behaviour. Its documentation now says that a QoS 1 or 2
publish whose result is not read leaves its completion to the garbage collector, and points to
`TryPublish`.

## 6. Decided by the owner

1. The shape and the name: `bool TryPublish(string, ReadOnlySpan<byte>, MqttQoS, out MqttRequestStatus)`
   (2026-11-29, the first of the three in section 4).

## 7. Proposed by Claude (owner to check)

1. **The record holds no completion** (section 4), rather than a completion that recycles
   itself.
2. **`MqttWireReconnectingClient` gets the method too.** It mirrors `PublishAsync` there, and a
   caller of the wrapper should not have to choose between reconnecting and this.
3. **The payload is a `ReadOnlySpan<byte>`,** not a `ReadOnlyMemory<byte>` as in
   `PublishAsync`.
4. **`failure` is `Completed` when the result is `true`.** An `out` parameter needs a value;
   `Completed` is the one `PublishAsync` reports for a QoS 0 publish that was handed over, and
   the documentation says it then means only "taken".
5. **A server's refusal in a PUBACK or PUBREC is dropped,** not logged and not counted. The
   client has no log and no counters; a caller that wants refusals uses `PublishAsync`.
6. **Subscribe and unsubscribe stay as they are** (section 2).

## 8. What changes in the design

Section 6.3 of the design, in the same pull request: the code sample gains a `TryPublish`
line, and a bullet describes the method after the one on `PublishAsync`. The sentence "a
caller that does not care about the acknowledgement does not await it" now names the cost and
the method.

Section 6.9 of the design, in the same pull request: the bullet on packet identifiers says
that a record is the same whichever method made the publish, and that only the way a caller is
told differs.

`README.md` shows the method in the client's sample and describes it. `CHANGELOG.md` gets an
entry under `## Unreleased` for `MqttWire`. `docs/mqtt-support.md` says, where it gives the
client's rules for its own publishes, that they hold for both methods; no packet, property,
limit or deadline changes.

## 9. Tests

Unit tests over the in-memory link (`PublishTests`, `KeepAliveTests`,
`ReconnectingClientTests`, `OutgoingRecordsTests`):

- QoS 0, 1 and 2: what is written, that the result is `true` at once, that the identifier is
  held until the PUBACK or PUBCOMP and freed by it, and by a refusing PUBACK or PUBREC.
- Every immediate failure, with nothing written: not connected (before the connect and after
  the end), above the Maximum QoS, over the Maximum Packet Size, the Receive Maximum reached
  (and a PUBACK making room again), the queued-byte limit.
- The caller's bugs throw and use no identifier.
- Order and the copy of the payload, between calls of `PublishAsync`, while a write is held.
- A `TryPublish` and a `PublishAsync` in flight together: each PUBACK ends its own, and only
  the awaited one is completed.
- The end of the connection with such publishes in flight, one of them after its PUBREC:
  nothing is left in flight, the end is reported once, every buffer comes back.
- A dispose that begins between the check and the hand-over (`SendPathTests`): at each QoS
  `TryPublish` returns `false` with `NotConnected`, nothing is in flight when it returns, and
  only the DISCONNECT is written; a QoS 1 `PublishAsync` in the same place still completes with
  `ConnectionLost`.
- A PUBACK for a QoS 2 `TryPublish` is still a protocol error.
- The acknowledgement deadline ends the connection for an unacknowledged `TryPublish`.
- The reconnecting client: `NotConnected` before the start and during a back-off, the message
  written once connected, the caller's bugs thrown connected or not.

Allocation tests (`ClientAllocationTests`): a QoS 1 `TryPublish` with its PUBACK, and a QoS 2
`TryPublish` with its PUBREC, PUBREL and PUBCOMP, allocate nothing over 1,000 exchanges, each
with the next packet identifier. Both fail when `TryPublish` is made to keep a completion.

## 10. Measurement

[The report](../bench/2026-11-unread-publish.md): a QoS 1 publish with its PUBACK, by
`PublishAsync` with the task dropped and by `TryPublish`, on both runtimes; and `PublishAsync`
itself before and after the change, since the two methods now share the private methods that
check, record, encode and hand over a publish.
