# MQTT.js against MqttWire's server

[MQTT.js](https://github.com/mqttjs/MQTT.js) is the second independent MQTT 5 implementation that
checks MqttWire's server (design 6.13 item 7); MQTTnet, in `tests/MqttWire.Interop.Tests`, is the
first. The tests connect over WebSockets to `tests/MqttWire.TestHost`, a small host with an
exact-topic fan-out handler, which `host.mjs` starts as a process of its own on a free port.
For the test that mixes the two clients, `host.mjs` also starts `tests/MqttWire.MqttNetWorker`, an
MQTTnet client in a process of its own, beside the test's MQTT.js clients.

They cover QoS 0, 1 and 2 in both directions, the CONNACK properties, a refused user name
(`0x86`), a takeover (`0x8E`), a publish over the server's limit (`0x97`, and the connection
stays open), a payload of 200,000 bytes, two hundred QoS 2 publishes in a row, and the host
stopping (`0x8B`). They also cover retained messages: one is sent to a later subscriber with the
retain flag, at each QoS and before the SUBACK; Retain Handling 2 gets none; an empty payload
removes one; and a client that asked for No Local does not get its own publish back. And they
cover a group of shared subscribers with an MQTT.js member and an MQTTnet member: each message
reaches one member, in turn, and a plain subscriber of the topic gets every one. And they cover
enhanced authentication against a host started with `--enhanced-authentication true`: MQTT.js names
the host's method, answers its challenge and gets the host's last word with the CONNACK; a wrong
answer is refused with `0x87`, another method with `0x8C`, and so is any method by a host that takes
no part.

## Running them

Node 24 or later and the .NET 11 SDK are needed, and the .NET 10 runtime with ASP.NET Core to run
the host on .NET 10. From the repository's root:

```
dotnet build tests/MqttWire.TestHost -c Release
dotnet build tests/MqttWire.MqttNetWorker -c Release
cd tests/interop-js
npm ci
npm test
```

The host and the worker must be built first: `host.mjs` runs them with `--no-build`. The build is for both targets,
and the tests run against one of them: the `net11.0` host unless the environment variable
`MQTTWIRE_TEST_FRAMEWORK` says `net10.0`. CI runs the same steps once for each target, in the
`interop-js` job of `.github/workflows/ci.yml`.

## The pinned version

| Package | Version |
|---|---|
| `mqtt` (MQTT.js) | 5.16.1 |

The version is exact in `package.json`, and `package-lock.json` pins everything below it.
Raising it is a deliberate change (design 6.15): change the version, run `npm install`, run the
tests, and update this table.
