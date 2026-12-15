# Performance

What MqttWire costs in time and memory, and how it compares with MQTTnet.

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
and the server's delivery encoding allocate nothing on either runtime: decoding or encoding a QoS
1 PUBLISH takes 8 to 16 ns, and receiving a QoS 1 message, its PUBACK included, 100 to 113 ns.
A QoS 1 publish that is awaited until its PUBACK allocates 32 bytes
([the .NET 11 report](bench/2026-11-net11.md)).
Allocation tests in the test suite hold these paths at zero.

## An idle connection

Measured at 3,000 and 12,000 connections, as the slope between them, an idle connection costs
MqttWire 583 to 711 bytes on .NET 10 and 602 to 706 bytes on .NET 11, on top of what a bare
ASP.NET Core WebSocket costs: about 10,750 bytes on .NET 10 and about 12,770 bytes on .NET 11,
which is the framework's, not MqttWire's
([the .NET 11 report](bench/2026-11-net11.md),
[the idle-memory report](bench/2026-11-idle-memory.md)).

## Running them

```
dotnet build -c Release
dotnet run -c Release -f net10.0 --no-build --project bench/MqttWire.Microbench -- --both-runtimes --filter "*ClientComparisonBenchmarks*" "*CodecComparisonBenchmarks*"
dotnet bench/MqttWire.Probe/bin/Release/net10.0/MqttWire.Probe.dll
dotnet bench/MqttWire.Probe/bin/Release/net11.0/MqttWire.Probe.dll
dotnet run -c Release -f net10.0 --no-build --project bench/MqttWire.Microbench -- --both-runtimes --filter "*.CodecBenchmarks.*" "*ClientBenchmarks*"
dotnet run -c Release -f net10.0 --no-build --project bench/MqttWire.Bench -- run
```

The second compares the clients and the codecs with MQTTnet's on .NET 10 and .NET 11 in one
BenchmarkDotNet run, the third and fourth are the probe on .NET 10 and on .NET 11, the fifth
times MqttWire's codec and client alone, and the last is the idle-memory benchmark.
