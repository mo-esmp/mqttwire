# Security Policy

## Supported Versions

| Version | Supported |
|---------|-----------|
| 0.x (latest pre-release) | Yes |
| Earlier pre-releases | No |

`MqttWire` and `MqttWire.Server` always ship together at one version. A fix is released in a new
pre-release of both; it is not backported to an earlier one.

## Reporting a Vulnerability

If you discover a security vulnerability, please report it responsibly:

1. **Do not** open a public issue, discussion or pull request.
2. Use [GitHub's private vulnerability reporting](https://github.com/mo-esmp/mqttwire/security/advisories/new).
3. Include a description of the vulnerability, the version and the side it is on (the client,
   the reconnecting client or the server), steps to reproduce (the bytes a peer sends are the
   most useful), and its potential impact.

We will acknowledge receipt within 48 hours and aim to release a fix within 7 days for critical
issues. Once a fix is released, the advisory is published with credit to the reporter, unless
they ask not to be named.

## Security Model

MqttWire is a connection server, not a broker. It handles the MQTT 5 protocol for each
connection and leaves every decision about trust to the host:

- **The host authenticates and authorizes.** MqttWire first refuses on its own what MQTT 5
  forbids or what it does not implement, such as a malformed packet, an invalid topic filter or
  a topic alias; the host never sees those. Every CONNECT that passes those checks reaches
  `IMqttWireHandler.OnConnectAsync`, which sees the user name, the password, the user properties
  and the `HttpContext` of the WebSocket request, and no connection is admitted without it. Every
  subscription and every publish that passes them reaches the handler before anything happens.
  The result types fail closed: `default` is a refusal with `0x87` (not authorized), and a
  handler method that throws closes its connection with `0x83`.
- **Malformed input is never an exception in the host.** It ends the connection: with a
  reason code where MQTT allows one, and otherwise by closing the WebSocket, as with status 1002
  when the first packet is not a CONNECT or its fixed header is malformed.
- **Every connection is bounded in bytes and in time.** Packet sizes, the payload of a publish,
  the messages and bytes that may wait for a client, and the acknowledgements waiting to be
  written all have limits, and a client that exceeds one is disconnected. Fixed deadlines end a
  connection that does not send its CONNECT, does not finish a packet, falls silent, stops
  reading or stops acknowledging. The client bounds the packets it accepts in the same way. The
  limits and deadlines are listed in
  [docs/mqtt-support.md](docs/mqtt-support.md), sections 6 and 7.
- **Nothing is stored.** There are no sessions, retained messages or queued messages for a
  client that is away: what a connection holds ends with it.
- **No dependencies.** The packages depend on nothing beyond .NET and ASP.NET Core.

What MqttWire leaves to the host, and is not a vulnerability in MqttWire:

- **Transport security.** MqttWire runs over the WebSocket that ASP.NET Core accepts and adds no
  encryption of its own. The password in a CONNECT is sent as it is: serve the endpoint over
  HTTPS (`wss://`) only.
- **Limits across connections, unless you set them.** MqttWire limits each connection. How many
  it admits (`MaxConnections`) and how many bytes may wait for all of them
  (`MaxTotalOutgoingBytes`) are limited only when you set them; neither counts connections that
  have not been admitted yet. How fast connections arrive is not limited: use ASP.NET Core rate
  limiting on the endpoint, Kestrel's limits (`MaxConcurrentUpgradedConnections`) or a proxy in
  front.
- **The origin of browser requests.** MqttWire does not check the `Origin` header. A host that
  authenticates with cookies should check it in `OnConnectAsync`, through the request's
  `HttpContext`.
- **What the handler does** with topics, payloads and the identities it accepts.
