# Performance

What MqttWire costs in time and memory, on the client and on the server, and how it compares
with MQTTnet.

All figures come from one machine, a Windows 11 virtual machine on Apple Silicon with 10 cores,
which is noisy: no number here is good to more than a few percent. Each one is taken from a
report in [docs/bench](bench), which gives
the commits, the method and every run.

## The client against MQTTnet

MqttWire's client and the client of MQTTnet 5.2.0.1603, connected to one MQTTnet broker over a
loopback WebSocket, with a 64-byte payload, taking turns within each round in one process. A
round trip is a QoS 1 publish to a topic the client is subscribed to, until both its PUBACK and
its own message have come back; a burst is 50 QoS 1 publishes started together, counted per
message. "Blocking" means the caller blocks on each operation, "awaiting" that it awaits it.
MqttWire's time as a share of MQTTnet's, the median of three runs of 30 rounds of 1,000
operations on each runtime and, in brackets, the lowest and highest run; and the bytes the
process allocates per operation on .NET 10
([the report](bench/2026-12-mqttnet-comparison.md)):

| Scenario | Time, .NET 10 | Time, .NET 11 | Bytes, MqttWire | Bytes, MQTTnet |
|---|---|---|---:|---:|
| Round trip, blocking | 0.89 (0.82 to 0.90) | 0.79 (0.76 to 0.91) | 2,349 | 6,445 |
| Round trip, awaiting | 0.92 (0.82 to 0.95) | 0.85 (0.81 to 0.92) | 2,267 | 6,742 |
| Burst of 50, blocking, per message | 0.51 (0.40 to 0.55) | 0.37 (0.24 to 0.44) | 1,939 | 5,997 |
| Burst of 50, awaiting, per message | 0.51 (0.29 to 0.56) | 0.50 (0.41 to 0.52) | 1,936 | 5,965 |

- **MqttWire's client is faster in every run,** and a burst takes it about half of MQTTnet's
  time or less. In BenchmarkDotNet a QoS 0 publish, timed to the broker's receipt, takes it 7.2
  and 6.9 microseconds on .NET 10 and .NET 11, against 15.1 and 13.2 for MQTTnet's.
- **The bytes are those of the whole process for each operation,** the broker and the WebSocket
  transport included, so they are not the client's own: the broker is the same for both
  clients, but its work depends on how each client writes. On .NET 11 they are within 5% of
  these.

## The codec against MQTTnet

MqttWire's codec and MQTTnet's MQTT 5 formatter on the same bytes, each reusing its buffers as
it does on a connection. Nanoseconds, MqttWire / MQTTnet, in the second of two BenchmarkDotNet
runs, which agree:

| Operation | .NET 10 | .NET 11 | Allocated, MqttWire / MQTTnet |
|---|---:|---:|---:|
| Decode a PUBLISH with 1 KB of payload | 8.6 / 70.7 | 7.8 / 71.7 | 0 / 1,232 B |
| Decode a CONNECT | 31.5 / 56.2 | 28.6 / 49.9 | 0 / 272 B |
| Decode a SUBSCRIBE | 13.0 / 41.2 | 12.9 / 38.9 | 0 / 272 B |
| Encode a PUBLISH with 1 KB of payload | 21.7 / 16.7 | 15.2 / 17.1 | 0 / 0 B |

MqttWire decodes into a view of the bytes, where MQTTnet builds a packet object with strings and
a copy of the payload. Encoding, MqttWire copies the payload into its buffer, while MQTTnet
writes the header and hands the payload back beside it for the transport to write; with that
extra copy MqttWire's encode is 4 to 5 ns slower than MQTTnet's on .NET 10, and faster on .NET 11.

## Allocation on the hot paths

Over the in-memory link, with BenchmarkDotNet's memory diagnoser, the codec, the receive paths
and the server's delivery encoding allocate nothing on either runtime: decoding a QoS 1 PUBLISH
takes 7.8 to 9.0 ns and encoding one 14.5 to 15.0 ns, and receiving a QoS 1 message, its PUBACK
included, 103 to 110 ns. A QoS 1 publish that is awaited until its PUBACK allocates 32 bytes
([the enhanced-authentication report](bench/2026-12-enhanced-authentication.md),
[the subscription-identifiers report](bench/2026-12-subscription-identifiers.md)). Allocation
tests in the test suite hold these paths at zero.

## The server's send path

`TrySend` to a connection whose write is in progress, so that the message waits, takes 43 to
47 ns and allocates nothing; the encoding of a delivery is 8.9 to 9.2 ns of it. A lifetime makes
it 50 ns, a Subscription Identifier 52.5 to 54.7 ns, and five properties 54 to 61 ns. A burst
that makes a connection's queue grow costs 97 bytes for each message that waits
([the limits report](bench/2026-12-limits-across-connections.md),
[the subscription-identifiers report](bench/2026-12-subscription-identifiers.md),
[the publish-properties report](bench/2026-12-publish-properties.md),
[the metrics report](bench/2026-12-metrics.md)). Each report compares its before and after in one
session; between reports, weeks apart, the code and the machine's speed both moved, so a range
here spans several reports.

## The router

What `MqttTopicRouter` costs a host that routes with it:

| What | Time | Allocated |
|---|---|---|
| A publish of 64 bytes to one subscriber | about 60 ns | 88 bytes: the one copy of the payload that every recipient shares |
| The same to 100 subscribers | 4,150 to 4,230 ns, about 42 ns for each | 88 bytes |
| A publish to a shared group, any policy, 2 or 10 members | 71 to 77 ns, what one subscriber costs | the payload copy |
| Four threads, each publishing to recipients of its own | 18 to 19 ns of wall time for each publish | |
| `Retain` for a publish without the retain flag | 4.2 to 4.4 ns | nothing |
| A retained publish that repeats the kept message | 19 to 20 ns at 16 bytes, 111 to 127 ns at 4 KiB | nothing |
| A retained publish that changes the kept message | 74 to 76 ns at 16 bytes, 234 to 255 ns at 4 KiB | the payload copy and the message's own object |
| A subscribe that is sent a retained message | 80 to 84 ns, against 18 ns for one that is sent none | nothing |

- **Changes to retained messages take turns at one lock:** four threads that change them at once
  get through no more than one does alone. A retained publish that repeats the kept message
  takes no lock.
- **Memory:** a subscription costs the router 163 to 192 bytes when its topic has other
  subscribers, and 358 to 416 bytes when the topic is the connection's own, the topic's entry
  included; a member of a shared group costs what a subscription does. A retained message costs
  its topic, its payload and about 200 bytes more.

The reports: [the router](bench/2026-12-topic-router.md),
[retained messages](bench/2026-12-retained-messages.md),
[publish properties](bench/2026-12-publish-properties.md),
[shared subscriptions](bench/2026-12-shared-subscriptions.md) and
[subscription identifiers](bench/2026-12-subscription-identifiers.md).

## The limits across connections

`MaxConnections` and `MaxTotalOutgoingBytes` are off by default, and cost nothing then. With
`MaxTotalOutgoingBytes` set:

- **A message written at once costs nothing more, and one that waits 0.4 to 0.7 ns more**
  ([the limits report](bench/2026-12-limits-across-connections.md)).
- **A broadcast to clients that have fallen behind costs nothing the benchmark can show:** four
  threads broadcasting through the router to 64 subscribers each, all of them behind, took 25 to
  29 ns and 51 to 57 ns for a delivery with the limit, against 25 to 29 and 48 to 55 without it
  ([the credit-in-chunks report](bench/2026-12-credit-in-chunks.md)).
- **Past the limit, a relief that evicts one large queue among 4,096 small ones took 53 to
  61 µs,** and one that evicts half of 1,024 queues 0.19 to 0.25 ms, when the limits were added
  ([the limits report](bench/2026-12-limits-across-connections.md)). Credit in chunks later made
  a relief up to a fifth slower: 5 to 20% at 4,096 queues, at most 10 µs for the message that
  asks ([the credit-in-chunks report](bench/2026-12-credit-in-chunks.md)). Other senders short of room
  at that moment do not wait for the evicted links to close: with links that take 10 µs each to
  abort, their slowest send took 0.15 to 0.17 ms at 1,024 queues
  ([the eviction report](bench/2026-12-eviction-outside-the-relief-lock.md)).

## Metrics

From [the metrics report](bench/2026-12-metrics.md):

- **With nobody listening, a message costs at most 2.7 ns more;** with a listener, 2.1 to 9.9 ns
  more on one thread.
- **The sweep that measures the queues** reads 12,000 connections in about 0.12 ms every 2
  seconds, with or without metrics, and about 42 µs more with a listener: 3.5 ns for each
  connection.
- **Metrics add nothing to an idle connection.**

## An idle connection

Measured at 3,000 and 12,000 connections, as the slope between them, an idle connection costs
MqttWire 535 to 606 bytes on .NET 10 and 580 to 757 bytes on .NET 11, in eight runs on each, on
top of what a bare ASP.NET Core WebSocket costs: about 10,770 bytes on .NET 10 and about 12,780
bytes on .NET 11, which is the framework's, not MqttWire's
([the metrics report](bench/2026-12-metrics.md),
[the enhanced-authentication report](bench/2026-12-enhanced-authentication.md)). A connection
with a session costs about 90 to 125 bytes more: 736 to 783 bytes in four runs, against 658 to
694 without one ([the sessions report](bench/2026-12-sessions.md)). The
target of [the design](specs/2026-11-19-mqttwire-design.md), the floor plus 1,024 bytes, was met
in every run. [The idle-memory report](bench/2026-11-idle-memory.md) explains the method, and
why the figure after activity moves with Kestrel's buffer pool.

## Running them

```
dotnet build -c Release
dotnet run -c Release -f net10.0 --no-build --project bench/MqttWire.Microbench -- --both-runtimes --filter "*ClientComparisonBenchmarks*" "*CodecComparisonBenchmarks*"
dotnet bench/MqttWire.Probe/bin/Release/net10.0/MqttWire.Probe.dll
dotnet bench/MqttWire.Probe/bin/Release/net11.0/MqttWire.Probe.dll
dotnet run -c Release -f net10.0 --no-build --project bench/MqttWire.Microbench -- --both-runtimes --filter "*.CodecBenchmarks.*" "*ClientBenchmarks*"
dotnet run -c Release -f net10.0 --no-build --project bench/MqttWire.Microbench -- --both-runtimes --filter "*HeldWriteBenchmarks*" "*DeliveryEncodingBenchmarks*" "*.RouterBenchmarks.*"
dotnet run -c Release -f net10.0 --no-build --project bench/MqttWire.Bench -- run
```

The second compares the clients and the codecs with MQTTnet's on .NET 10 and .NET 11 in one
BenchmarkDotNet run, the third and fourth are the probe on .NET 10 and on .NET 11, the fifth
times MqttWire's codec and client alone, the sixth the server's send path and the router, and
the last is the idle-memory benchmark.
