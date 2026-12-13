# Enhanced authentication: a challenge and response exchange at the connect, on both sides

Additions to the public API of `MqttWire` and `MqttWire.Server`, for issue #46. It amends
section 3 ("What it is not"), section 6.2 ("Public API: the server"), section 6.3 ("Public API:
the client"), section 6.4 ("The codec"), section 6.6 ("The server connection": "States",
"Deadlines", "Life of a connection" and "What each packet does"), section 6.7 ("What is done with
each MQTT property"), section 6.8 ("Who owns a buffer"), section 6.9 ("The client connection"),
section 6.11 ("Kept open for later"), section 6.12 ("Logging: why a connection ended") and
section 6.13 ("Tests") of [the design](2026-11-19-mqttwire-design.md), which stays the authority
for everything else.

This is for both sides. It changes `src/MqttWire/Codec`, which the client and the server share
(section 5.8 says what changes on each side). Nothing in `src/MqttWire/Link` changes.

Status: written on 2026-12-13, before the change, and brought in step with it where the
implementation showed a better way (the method kept once, section 5.3; the interop tests in one
file, section 9) and where the review of the pull request found a gap (the check of the
server's last word, the wait for an answer's write and the result the client lets go of,
section 5.5; proposals 14 to 17 of section 7). The choices of section 6 were made by the owner on 2026-12-13; those of
section 7 by Claude, for the owner to check in the review of the pull request.

## 1. Intent

MQTT 5 lets a client and a server authenticate with an exchange of several steps (MQTT 5, 4.12):
the CONNECT names an Authentication Method and may carry Authentication Data, the server answers
with AUTH packets that carry a challenge, the client answers each with an AUTH of its own, and
the CONNACK ends it. SCRAM and Kerberos work this way.

MqttWire authenticates with the user name and the password of the CONNECT alone, which the host
checks in `OnConnectAsync` (design 3 and 6.7; `docs/mqtt-support.md`, sections 1, 3 and 5):

- the server refuses a CONNECT with an Authentication Method, with CONNACK `0x8C`;
- an AUTH packet ends a connection with `0x82`;
- the client sends neither.

A host cannot do it itself: the server refuses the properties and the packet before the host
sees them. The roadmap listed it as not planned; the owner takes it on with this design.

## 2. Goals, non-goals, anti-goals

Goals:

- A host turns the exchange on with one server option, and runs it in the method it already has:
  `OnConnectAsync` gets the method and the data, and answers with a challenge, an acceptance or a
  refusal. `IMqttWireHandler` does not change.
- A host that does nothing refuses as today, with CONNACK `0x8C`, byte for byte, and compiles
  unchanged.
- The client names a method and first data, answers each challenge in a callback, and hands the
  server's final data to the caller with the connect's result. The reconnecting client runs the
  exchange again on every connection.
- A connection that has not authenticated stays bounded in bytes and in time (design 3, the
  second anti-goal) at every step of the exchange, and over the whole of it.
- Nothing of the exchange outlives the CONNACK: `MqttWireConnection` gets no field, and an idle
  connection costs what it costs today, whether it authenticated this way or not (design 6.14).
- A client and a server that use no method write the bytes they write today.

Non-goals:

- **Re-authentication** (AUTH `0x19` on a live connection, MQTT 5, 4.12.1). An AUTH after the
  CONNACK stays a protocol error, `0x82`, on both sides (section 6, decision 2). The server would
  have to keep the method for every connection that used one, and to call the host while
  messages flow. A client that must renew a token connects again, which the reconnecting client
  does with fresh options. It is kept open in design 6.11.
- **A mechanism.** MqttWire carries the method's name and the data; SCRAM, Kerberos or anything
  else is the host's and the application's code.
- **An asynchronous challenge callback in the client.** The callback answers on the read loop,
  as `OnMessage` does (section 7, proposal 6).

Anti-goals:

- A client that has not authenticated makes the server hold more than the fixed amount of design
  6.6, or hold it past the authentication deadline, by drawing the exchange out.
- A host that has not turned the option on is handed a CONNECT with a method, and accepts a
  client that asked for an exchange without running one.
- Authentication Data in a log line, or left in a buffer that goes back to a pool.
- A field, a timer or an allocation for a connection that uses no method.

## 3. Constraints

- The hot-path rules; the allocation tests enforce them. The connect phase is not a hot path,
  but the read loops of both sides are, and neither may gain work for a packet after the CONNACK.
- Both targets from one source; no code path for one target only.
- `src/MqttWire/Codec` is shared. Every byte-exact test of a CONNECT and of a CONNACK without a
  method passes unchanged.
- The newest tag is `v0.1.0-preview.5`. `MqttConnectRequest`, `MqttConnectResult`,
  `MqttWireClientOptions`, `MqttConnectAck` and `MqttClientCloseReason` shipped: they only gain
  members and overloads.
- The deadlines stay the sweep's (design 6.6): no timer for a connection, and no cancellation
  source but the one of the Authenticating state.
- No new package dependency.

## 4. Approaches

**How a host takes part.** Put to the owner:

1. **An option, off by default, and `OnConnectAsync` for every step.**
   `MqttConnectRequest` carries the method and the data; `MqttConnectResult.Continue` sends a
   challenge, and the method is called again with the client's answer. The interface, and a host
   that does nothing, do not change. **Chosen.**
2. A second, optional interface with its own method, request and result. No option, but three
   new types beside the three that exist, and two places in which a host decides who a client is.

**Whether re-authentication is built.** Put to the owner:

1. **No.** Only the exchange at the connect. **Chosen** (section 2).
2. Yes: a field for the method in every connection that used one, a host call beside the read
   path, and a method of the client. A much larger change, with the idle cost to measure again.

**How the exchange is bounded in time.** Two were weighed:

1. **One deadline over the whole exchange:** the authentication deadline of design 6.6, 10 s,
   now from the CONNECT to the host's last answer, whoever is being waited for. It is the one
   cancellation source and the one stamp the Authenticating state already has, held for the
   whole exchange in place of one call. A connection without a method sees no change. **Chosen.**
2. A deadline for each step. A client could then hold a connection that has not authenticated
   for the number of steps times the deadline, and the sweep would need a second stamp.

**How the exchange is bounded in steps.** The deadline bounds the time, and the 16 KB of a
control packet (design 6.6) bound a step. A cap on the challenges, 8, bounds what a client can
make a host process before it is authenticated, and stops a host whose mechanism never ends.
SCRAM needs one challenge, Kerberos one or two.

**Where the challenge is written.** Before the CONNACK the send path is used by nothing but a
close (design 6.6, "No MQTT packet precedes the CONNACK"). Two were weighed:

1. **Through the send path,** taken for the AUTH as a close takes it, with the connect phase
   waiting until the path is given up before it reads the answer. A close that comes meanwhile
   finds a write in progress and aborts, as for any write. **Chosen.**
2. A write of the connect phase's own on the link. Every rule of design 6.6 about who may write,
   and what a close does to a write in progress, would need a second implementation.

**How the client answers a challenge.** Two were weighed:

1. **A synchronous callback on the read loop,** given the challenge as a view and returning the
   answer. The read loop's packet handlers are synchronous and see a packet as a span; SCRAM and
   Kerberos (`NegotiateAuthentication`) compute their answer without waiting. **Chosen.**
2. An asynchronous callback. The read loop would have to copy the challenge and suspend inside
   the handling of a packet, for a wait that the mechanisms named do not need. It can be added
   as a second delegate without a break.

## 5. The design

### 5.1 The option

```csharp
namespace MqttWire.Server;

public sealed class MqttWireServerOptions
{
    public bool EnhancedAuthentication { get; set; }   // new; false
}
```

- **Off:** a CONNECT with an Authentication Method is refused with CONNACK `0x8C` before the
  host is asked. As today, byte for byte.
- **On:** such a CONNECT reaches `OnConnectAsync` (section 5.2). The host promises to look at the
  method in every call: it refuses one it does not know with `0x8C`.
- A method that is empty, or longer than 256 bytes of UTF-8, is refused with `0x8C` in both
  cases, before the host is asked. The server keeps the method for the length of the exchange,
  and writes it back in every AUTH and in the CONNACK.
- A CONNECT with Authentication Data and no Authentication Method stays a protocol error,
  CONNACK `0x82`, from the codec (MQTT 5, 3.1.2.11.10), whatever the option says.
- An AUTH packet after the CONNACK, or from a client whose CONNECT named no method, stays a
  protocol error, `0x82`, whatever the option says.
- It is read when a CONNECT is checked. Neither the server nor `MqttWireConnection` gets a field.

### 5.2 The host's part: `MqttConnectRequest` and `MqttConnectResult`

```csharp
public sealed class MqttConnectRequest
{
    public string? AuthenticationMethod { get; }             // new; null when the CONNECT named none
    public ReadOnlyMemory<byte> AuthenticationData { get; }  // new; of the CONNECT, then of each AUTH
    public object? AuthenticationState { get; }              // new; what the last Continue gave
}

public readonly struct MqttConnectResult
{
    // new
    public static MqttConnectResult Continue(ReadOnlyMemory<byte> authenticationData, object? state = null);
    public static MqttConnectResult Accept(object? state, MqttWireUserProperty[]? userProperties,
        ReadOnlyMemory<byte> authenticationData);
}
```

| The host answers | The server |
|---|---|
| `Continue(data, state)` | writes AUTH `0x18` with the method and the data, waits for the client's AUTH `0x18` with the same method, and calls `OnConnectAsync` again with the same request: `AuthenticationData` is then the client's answer and `AuthenticationState` is `state`. |
| `Accept(...)` | goes on to the admission step, and writes CONNACK `0x00` with the method, and with the data when the host gave some. |
| `Refuse(code, reason)` | writes CONNACK with the code (`0x8C`, `0x87` or the host's own), as for any refusal. |

- **One request for the exchange.** It is the object of the first call; its two members are
  replaced before each later call, when the previous call has returned. Each step's data is a
  copy the request owns, so the host may read it across awaits; a host that keeps one step's data
  for a later step takes it in that step.
- **Data that is empty is not sent,** and a packet without Authentication Data reads as empty:
  the two are not told apart, in either direction.
- **The host's data is at most 2,048 bytes;** `Continue` and `Accept` throw `ArgumentException`
  beyond it. With a method of at most 256 bytes and the 1,024 bytes of user properties, every
  AUTH and CONNACK the server writes fits the smallest Maximum Packet Size a client may announce,
  4,096 (design 6.6), so no answer has to be left out for a client's limit.
- **A host's mistake is a handler that threw** (design 6.2): `Continue` for a CONNECT that named
  no method, a ninth `Continue` for one connection, and `Accept` with data for a CONNECT that
  named no method are logged with event 15, naming `OnConnectAsync`, and refused with CONNACK
  `0x83`. MQTT allows none of the three packets they would write.
- **A default value fails closed,** as before: it is a refusal with `0x87`.

### 5.3 The exchange in the server connection

The connection stays Authenticating from the CONNECT to the host's last answer.

- **What it holds:** the request, with the method, one step's data and the host's state; the
  cancellation source; and a read buffer only while a packet of the client is being read. The
  method is kept once, as the request's string: to compare it with an AUTH's, it is written as
  UTF-8 into 256 bytes of the stack. Nothing of the exchange is a field of the connection, but
  the source, which is one already. All of it is let go when the host has given its last answer
  or the connection ends, whichever comes first.
- **Reading the client's answer.** The connect phase waits for data holding no buffer, as the
  read loop does, then reads one packet. It is judged by its fixed header before it is buffered:

  | The client sends | The server answers |
  |---|---|
  | AUTH `0x18` with the CONNECT's method | the host's next call |
  | AUTH with another reason code, with another method or with none | CONNACK `0x82` |
  | DISCONNECT | nothing, and no CONNACK; the connection ends as "the client disconnected" |
  | any other packet | CONNACK `0x82` |
  | a packet over 16 KB | CONNACK `0x95`, from its fixed header |
  | a malformed packet | CONNACK `0x81` |

  Bytes that came behind the CONNECT are read as the answer to the first challenge. Bytes behind
  the last AUTH are handled by the read loop after the CONNACK, as bytes behind a CONNECT are.
- **The deadline is one, over the whole exchange:** 10 s, nominal, from the CONNECT, as design
  6.6 measures it. Its token is the one `OnConnectAsync` is called with, each time. What happens
  when it passes depends on who was being waited for:

  | Waited for | At the deadline | When the server stops |
  |---|---|---|
  | the host | CONNACK `0x88`, event 4; aborted when the call has not come back 2 s later (as today) | CONNACK `0x8B` (as today) |
  | the client's AUTH, or the write of a challenge | CONNACK `0x82`, event 29, when nothing is being written; otherwise the link is aborted | CONNACK `0x8B` likewise |

  A read that is left pending by either is awaited to its end, which the close brings within the
  close deadline, before its buffer goes back (design 6.8, rule 4). The token is looked at once
  more before an answer is framed: an answer that needed no wait, because it lay in the buffer
  or was read at once, is not handed to the host of an exchange whose deadline has passed.
- **At most 8 challenges** for one connection (section 5.2).
- **The admission step, the CONNACK and everything after are as they are.** `OnAdmit` and
  `OnClosed` see no difference. A connection is admitted only after the exchange, so an exchange
  that ends without an acceptance ends before admission: it is logged, and never reaches
  `OnClosed` (design 6.12). `MqttCloseReason` gains no member.

### 5.4 The buffers (design 6.8, rule 7)

- **The read buffer** is cleared as it is for a CONNECT: each AUTH when it has been decoded and
  its data copied out, the array a growth leaves, and the whole array when the connect phase ends
  without an Active connection.
- **What the server writes** for a CONNECT with a method, each AUTH and the accepting CONNACK, is
  encoded into an array of its own, not a pooled one, so no pooled buffer holds the host's data.
- **The client** clears the AUTH it has written before the buffer goes back, as it does the
  CONNECT; and, from a CONNECT with a method to its CONNACK, clears what leaves its receive
  buffer: each packet when it has been handled, what a compaction vacates, and an array before
  the pool has it back. It clears them itself and does not leave it to the pool. After the
  CONNACK the receive path tests one flag for a packet and clears nothing.
- **No log line holds the method or the data** (design 6.12).

### 5.5 The client

```csharp
namespace MqttWire;

public delegate ReadOnlyMemory<byte> MqttAuthenticationHandler(ReadOnlySpan<byte> challenge);   // new

public sealed class MqttWireClientOptions
{
    public string? AuthenticationMethod { get; init; }             // new
    public ReadOnlyMemory<byte> AuthenticationData { get; init; }  // new; sent in the CONNECT
    public MqttAuthenticationHandler? OnAuthenticate { get; init; } // new
    public MqttAuthenticatedHandler? OnAuthenticated { get; init; } // new
}

public delegate bool MqttAuthenticatedHandler(ReadOnlySpan<byte> authenticationData);            // new

public sealed class MqttConnectAck
{
    public string? AuthenticationMethod { get; }                   // new; the CONNACK's
    public ReadOnlyMemory<byte> AuthenticationData { get; }        // new; the CONNACK's, a copy
}

public enum MqttClientCloseReason
{
    // ...
    AuthenticationFailed,                                          // new
}
```

- **The options are checked when the client is created:** the method is not empty, holds no
  U+0000 and no unpaired surrogate, and is at most 65,535 bytes of UTF-8; the data is at most
  65,535 bytes; data or either callback without a method throws `ArgumentException`.
- **With a method,** the CONNECT carries it, and the data when there is some. Until the CONNACK
  the client accepts an AUTH `0x18` that names the same method: `OnAuthenticate` is called on the
  read loop with the challenge's data, a view valid during the call, and what it returns is sent
  as the data of an AUTH `0x18`. The callback keeps what it needs between two challenges itself.
- **The server's last word is checked before the client is connected.** An accepting CONNACK
  must name the same method (MQTT-4.12.0-5). Its data is handed to `OnAuthenticated`, on the read
  loop, before anything is done with the acceptance: before a session is resumed, before what
  the session kept is sent again, and before `ConnectAsync` completes. A mechanism in which the
  server proves itself (the server's signature of SCRAM) is checked there. When the callback
  returns `false` or throws, the connect ends with `AuthenticationFailed` and DISCONNECT `0x83`,
  and the server has been sent nothing but the exchange: a server that sends an accepting
  CONNACK with Session Present 1 and a proof that does not hold gets none of the session's
  messages. Checking after `ConnectAsync` would be too late for them. The data, and that of a
  refusal, is also in `MqttConnectAck.AuthenticationData`.
- **Faults of the server** end the connect with `ProtocolError` and DISCONNECT `0x82`: an AUTH
  with another reason code or another method, an accepting CONNACK with another method or none,
  and, as today, any AUTH for a client that named no method or after the CONNACK.
- **`AuthenticationFailed`** is the connect's `Failure` when the client could not answer:
  `OnAuthenticate` threw, returned more than 65,535 bytes, or there is none and the server sent a
  challenge; and when `OnAuthenticated` did not accept the server's last word. The exception is in `MqttConnectAck.Exception`, which is `null`
  when `OnAuthenticated` returned `false`. The client sends DISCONNECT `0x83` and closes.
  `ConnectAsync` does not throw for it.
- **The read loop waits for an answer's write before it handles the next packet.** A server
  cannot send a challenge before it has the answer to the last, but one that does, while a write
  of the client's does not complete, would otherwise have the application asked again and again
  and an answer of up to 65,535 bytes rented for each; and a CONNACK behind the challenge would
  complete the connect before the answer was written. So after a challenge the loop handles
  nothing more until the handshake's writes, the CONNECT and the answers, have ended: at most
  one answer waits to be written, the callback is not called again before then, and a write
  that fails ends the attempt, with `Unreachable` as for the CONNECT's. A write that ends at
  once, the usual case, costs a hold of a lock; the wait uses the field the loop already waits
  on for answers past the cap (design 6.9), which nothing uses before the CONNACK, and the end
  of the connection releases it in the same way.
- **The result is the caller's.** The client lets go of the connect's completion source once it
  is completed, and the reconnecting client of its start's and of each connection's CONNACK, so
  that the result, with its copy of the server's data of up to 65,535 bytes, lives as long as
  the caller keeps it and no longer. The method in the result of an accepted connect is the
  string of the options, whose bytes the CONNACK's were compared with; none is decoded.
- **The connect deadline bounds the exchange:** 10 seconds for the link, every challenge and the
  CONNACK together, as before. It cannot interrupt the application's code: the callbacks run on
  the read loop, as `OnMessage` does, and must compute and return. `ConnectAsync`, and the
  disposal of the client, wait for a callback that does not return, because the connect
  completes only when the connection has ended, its buffers are back and its session is free
  for the next client; the deadline has by then aborted the link, and what the callback returns
  is dropped.
- **Without a method** nothing changes: the bytes of the CONNECT, and what the client accepts.

### 5.6 The reconnecting client

- **It runs the exchange on every connection:** the options of an attempt, the method, the data
  and the callbacks with whatever they captured, come from `ClientOptions`, which is called
  before each one. `OnAuthenticated` checks the server of every connection before the session
  is resumed on it.
- **`0x8C` (bad authentication method) stops it,** as the refusals do that the same CONNECT would
  meet again (design 6.3).
- **`AuthenticationFailed` counts as a failed attempt,** which is retried; its exception goes to
  `OnCallbackError`. An `OnAuthenticated` that returned `false` has no exception and is not
  reported: the application's own code said no.
- **The final data** is in `MqttConnectedInfo.Ack`, which `OnConnected` already gets.

### 5.7 Logging (design 6.12)

| Event | Reason | Level |
|---|---|---|
| 29 | authentication exchange timed out: the client did not answer a challenge, or did not take one, within the authentication deadline; refused with CONNACK `0x82`, or aborted | debug |

The other ends of an exchange use the events that exist: 1 and 2 for a packet of the client's
that is malformed or not allowed, 3 for the host's refusal, 4 for a host that did not answer, 15
for a host's mistake, 16 for the stop, 17 for a client that disconnected, 18 for a lost link.

### 5.8 The codec, and what changes on each side

- **`AuthCodec`, new,** with `AuthPacket`: decodes an AUTH (a remaining length of 0 is success
  without properties, 3.15.2.1; otherwise a reason code and a property block, which must hold an
  Authentication Method, 3.15.2.2.2), and measures and writes one with a reason code, a method
  and data. The reason code is given as sent; whoever reads it checks it.
- **`ConnectCodec`** measures and writes a CONNECT with a method and data, behind the properties
  it writes today. Without a method it writes the bytes of today. Its decoder does not change.
- **`ConnAckCodec`** measures and writes a CONNACK with a method and data, behind Server Keep
  Alive. Without a method it writes the bytes of today. Its decoder does not change: the
  properties are read from the validated block.
- **`PropertyBlock`** does not change: it knows both properties in all three packets already.
- **The server** uses the decoder of AUTH and the two writers; **the client** the writer of
  CONNECT, the decoder and the writer of AUTH.
- **On the wire, for a side that uses no method, nothing changes.**

### 5.9 Cost

| What | Today | After |
|---|---|---|
| `MqttWireConnection` | - | no field |
| An idle connection of the server | - | nothing more |
| A connect without a method, server | - | one test of the CONNECT's properties, which it already made |
| A connect with a method, server | refused | the method as a string, a copy of each step's data, an array for each AUTH and for the CONNACK, and two small objects for a wait for the client that does not end at once |
| `MqttConnectRequest` | - | three references |
| A client | - | one reference (the method's bytes), one count of the handshake's writes in flight, and one flag in its receive buffer |
| A packet after the CONNACK, either side | - | nothing more |

## 6. Decided by the owner (2026-12-13)

1. **Enhanced authentication is taken on;** it leaves the list of what is not planned.
2. **Re-authentication is not in scope:** an AUTH on a live connection stays a protocol error,
   `0x82`.
3. **The host takes part through an option, off by default, and `OnConnectAsync`,** called for
   every step: `MqttWireServerOptions.EnhancedAuthentication`, the three members of
   `MqttConnectRequest`, `MqttConnectResult.Continue` and the overload of `Accept`.

## 7. Proposed by Claude (owner to check)

1. **One deadline over the whole exchange,** the authentication deadline, and at most 8
   challenges (section 4).
2. **A client that does not answer in time gets CONNACK `0x82`,** as a partial packet and a late
   acknowledgement do, with an event of its own, 29, at debug: it is the client's doing, where
   event 4, an error, is the host's.
3. **An exchange never reaches `OnClosed`,** because it ends before the admission, so
   `MqttCloseReason` gains no member (section 5.3). The issue asks that it say why an exchange
   ended; the log does, and `OnClosed` stays exactly-once for admitted connections.
4. **The limits:** a method of 1 to 256 bytes, and 2,048 bytes of the host's data, so that
   nothing the server writes in an exchange can pass a client's Maximum Packet Size (section 5.2).
5. **A host's mistake is a handler that threw,** `0x83` and event 15 (section 5.2).
6. **The client's callback is synchronous,** and gets the challenge as a view (section 4).
7. **`AuthenticationFailed`,** a result and not an exception of `ConnectAsync`, with DISCONNECT
   `0x83` (section 5.5).
8. **The client insists on the method in an accepting CONNACK,** as MQTT-4.12.0-5 has it: a
   server that leaves it out may have authenticated the client some other way.
9. **`0x8C` stops the reconnecting client** (section 5.6).
10. **Empty data is not sent, and absent data reads as empty** (section 5.2).
11. **What the server writes in an exchange is not pooled;** what both sides read is cleared
    (section 5.4).
12. **The names:** `EnhancedAuthentication`, `AuthenticationMethod`, `AuthenticationData`,
    `AuthenticationState`, `Continue`, `OnAuthenticate`, `MqttAuthenticationHandler`,
    `AuthenticationFailed`.
13. **The test host takes a flag,** `--enhanced-authentication`, and then runs a method of its
    own for the MQTT.js interop.

Added in the review of the pull request, each for a gap the review found:

14. **`OnAuthenticated` checks the server's last word before the client is connected,** and
    before a session is resumed (section 5.5). The first version left the check to the
    application, after `ConnectAsync`, by when a resumed session's messages were on their way.
15. **The read loop waits for an answer's write before it handles the next packet**
    (section 5.5). The first answer to the review was a cap of 16 challenges for one connect;
    the wait replaced it, since it bounds what waits at one answer, sets no limit MQTT does not
    have, and keeps a CONNACK from completing the connect before the answers are written.
16. **A blocked callback is the application's, and the connect waits for it** (section 5.5),
    as the client's disposal waits for a blocked `OnMessage`. The review asked that the connect
    complete at its deadline all the same; it does not, because a completed connect promises
    that the connection has ended and its session is free.
17. **Neither client keeps the result of a connect** (section 5.5), and the method in it is
    the string of the options.

## 8. What changes for a host that does nothing

Nothing. The option is off: a CONNECT with a method is refused with `0x8C` and an AUTH ends a
connection with `0x82`, as before, and the handler compiles unchanged. A client that names no
method writes what it wrote; an application that switches over every `MqttClientCloseReason`
meets the new member only when it names one. A reconnecting client that a server refuses with
`0x8C` now stops where it retried.

## 9. Tests

Unit tests over the in-memory link, and byte sequences written by hand from the standard.

The codec:

- `AuthCodecTests`: each reason code (`0x00`, `0x18`, `0x19`); a remaining length of 0; with and
  without data; with a reason string and user properties; and as error results: a reason code
  without a property length, no method, a method twice, data without a method, a property that
  does not belong, a length that runs past the packet, bytes left over. What is measured is what
  is written; MQTTnet's formatter reads and writes the same.
- `ConnectCodecTests`, `ConnAckCodecTests`: the bytes with a method, with and without data;
  without one, the bytes of today; a property length across 127/128.
- `AllocationTests`: decoding and encoding an AUTH allocate nothing.

The server (`EnhancedAuthenticationTests`, and the files that exist):

- the option off: `0x8C`, and the host not asked; on: the host sees the method and the data;
- an exchange of one step and of several; the request, the data and the state at each call; the
  CONNACK's method and data; a refusal by the host at the first and at a later step;
- the client's packets of the table in section 5.3, each with its CONNACK and its log event;
- the deadline while the host is asked and while the client is waited for, at the first step and
  at a later one; a partial AUTH; a challenge the client does not take; the deadline passing
  before an answer that lay in the buffer is framed;
- too many challenges, `Continue` without a method, data over the limit, a method too long;
- the server stopping in each of the two waits; the link lost;
- bytes behind the CONNECT and behind the last AUTH;
- the pool: every buffer back and cleared, on every way out; `IdleCostTests` unchanged;
- an AUTH on a live connection, with and without a method at its CONNECT, stays `0x82`.

The client (`AuthenticationTests`, and the files that exist):

- the CONNECT's bytes with a method and data; the options' checks;
- one challenge and several; what the callback is given and what is sent; the CONNACK's data in
  the result, for an acceptance and for a refusal;
- the faults of section 5.5, each with its `Failure` and its DISCONNECT;
- the callback throwing, none, and too much data;
- the server's last word accepted, refused and throwing; refused on a resumed session, with
  nothing the session kept sent;
- a second challenge and the CONNACK behind a challenge whose answer is still being written:
  neither is handled before the write ends; an answer's write that fails;
- the result of a connect, and of a reconnecting client's start, collected while the client is
  connected; the method in the result the string of the options;
- the connect deadline in the middle of an exchange;
- the buffers cleared; without a method, the bytes of today and no change in what is accepted.

The reconnecting client: the exchange on each connection, `0x8C` stopping it, and
`AuthenticationFailed` retried and reported.

Interop:

- `AuthenticationInteropTests`: an MQTTnet client completes an exchange against the server;
  MqttWire's client completes one against MQTTnet's broker; and MqttWire on both sides, over a
  WebSocket. Each with a refusal for a wrong answer.
- `tests/interop-js`: an MQTT.js client completes one against the test host, and is refused for
  a wrong answer and for another method.

## 10. Measurement

- The idle-memory benchmark of design 6.14, before and after: the server's own state for an idle
  connection must not move.
- `IdleCostTests`, `ServerAllocationTests`, `ClientAllocationTests` and the codec's
  `AllocationTests` stay at their figures.
- BenchmarkDotNet with `[MemoryDiagnoser]`, before and after, for what shares code with the
  change: the codec (`CodecBenchmarks`) and the client's receive path (`ClientBenchmarks`), which
  gains one test of a flag where its buffer goes back to the pool.

[The report](../bench/2026-12-enhanced-authentication.md) names the commits, the machine, the
method and the run counts, and keeps every number it relies on. It found a client 8 bytes
larger, for the reference to the method's bytes, and nothing else that moved.
