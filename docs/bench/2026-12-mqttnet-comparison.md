# MqttWire against MQTTnet

This report measures MqttWire's client and codec against MQTTnet's on `main` as it stands after
#72, on .NET 10 and .NET 11, for the comparison in the README. The last comparison of the
clients was in [the report on QoS 1 latency](2026-11-qos1-latency.md#the-send-path-of-13-before-and-after),
on .NET 10 only; the codecs had not been compared in a report before.

## 1. Summary

- **MqttWire's client is faster than MQTTnet's in every scenario of the interleaved probe, on
  both runtimes:** a QoS 1 round trip takes 0.76 to 0.95 of MQTTnet's time, and a message in a
  burst of 50 QoS 1 publishes 0.24 to 0.56, in six runs. The process allocates 0.32 to 0.37 of
  the bytes per operation with MqttWire's client that it does with MQTTnet's.
- **BenchmarkDotNet agrees on the bursts and on QoS 0, and does not resolve the round trips.**
  It puts MqttWire's bursts at 0.36 to 0.43 of MQTTnet's time (MQTTnet's ratio 2.31 to 2.75)
  and a QoS 0 publish at about half (1.91 and 2.09). Its round trips are level on .NET 10 and
  MqttWire's on .NET 11, and its single QoS 1 publish is level on .NET 10 and MQTTnet's on
  .NET 11, with standard deviations of up to 20 µs and several distributions it calls bimodal;
  one run each, the two clients minutes apart, cannot hold a difference of 10%. The probe, which
  interleaves them, is the measure for those.
- **MqttWire's decoder is 1.6 to 9.2 times as fast as MQTTnet's and allocates nothing,** where
  MQTTnet's allocates 272 B for a CONNECT or a SUBSCRIBE and 1,232 B for a PUBLISH with 1 KB of
  payload.
- **Encoding a PUBLISH, MQTTnet's codec is faster on .NET 10 and MqttWire's on .NET 11,** in
  both runs: 21.7 to 22.2 ns for MqttWire against 16.7 to 17.8 ns for MQTTnet on .NET 10, and
  15.2 to 17.2 ns against 17.1 to 31.7 ns on .NET 11. The two do not do the same work: MqttWire
  copies the 1 KB payload into its buffer, and MQTTnet writes the header and hands the payload
  back beside it for the transport to write. Neither allocates.
- **The machine was slower than in November,** for both clients alike: MQTTnet's blocking round
  trip took 184 to 419 µs in the probe, against 88 µs on 2026-11-26. The ratios, taken within
  one process, are what this report relies on; the absolute times are not comparable with the
  earlier reports'.

## 2. What was measured

All on 2026-12-15, between 13:01 and 13:42 (WEST). One machine: Windows 11 Pro 10.0.26300 on
arm64, a virtual machine on Apple Silicon with 10 logical processors; .NET SDK 11.0.101; the
runtimes 10.0.16 and 11.0.1; BenchmarkDotNet 0.15.8, default job; MQTTnet 5.2.0.1603 (client,
server and ASP.NET Core integration); Release builds. No other session or agent was at work on
the machine during the runs.

The code is `main` at 6c9ac6d, built in a checkout of its own outside the repository, from
inside it.

| What | Instrument | Runs |
|---|---|---|
| The two clients end to end: QoS 0 and QoS 1 publishes, QoS 1 round trips and bursts, over a loopback WebSocket to one MQTTnet broker in the same process | `ClientComparisonBenchmarks` in `bench/MqttWire.Microbench --both-runtimes` | One, 13:01 to 13:31, together with the codec's first run |
| The same round trips and bursts, the two clients taking turns within each round | `bench/MqttWire.Probe`, built without `before` | Six, in the order .NET 10, 11, 11, 10, 10, 11, 13:31 to 13:35 |
| The two codecs on the same bytes: decoding a PUBLISH, a CONNECT and a SUBSCRIBE, encoding a PUBLISH | `CodecComparisonBenchmarks` in `bench/MqttWire.Microbench --both-runtimes` | Two: with the client comparison, and alone with another filter, 13:35 to 13:42 |

The commands, from the root of the checkout:

```
dotnet build -c Release
dotnet run -c Release -f net10.0 --no-build --project bench/MqttWire.Microbench -- --both-runtimes --filter "*ClientComparisonBenchmarks*" "*CodecComparisonBenchmarks*"
dotnet bench/MqttWire.Probe/bin/Release/net10.0/MqttWire.Probe.dll
dotnet bench/MqttWire.Probe/bin/Release/net11.0/MqttWire.Probe.dll
dotnet run -c Release -f net10.0 --no-build --project bench/MqttWire.Microbench -- --both-runtimes --filter "MqttWire.Microbench.CodecComparisonBenchmarks.*"
```

Both clients publish a 64-byte payload. A round trip is a QoS 1 publish to a topic the client
is subscribed to, until its PUBACK and the message itself have come back; a burst is 50 QoS 1
publishes started together, counted per message. "Blocking" means the caller blocks on each
operation, "awaiting" that it awaits it. A QoS 0 operation in BenchmarkDotNet is a batch of
publishes timed to the broker's receipt of the whole batch, per publish. Every publish's result
is checked, and a lost connection fails the run.

**The bytes are the whole process's,** in both instruments: the broker, Kestrel and the
WebSocket transport are in every figure. The broker is the same for both clients, but its work
depends on how each client writes, so the differences are end-to-end figures, not the clients'
own.

## 3. The probe

Microseconds per operation (per message for a burst), the median of 30 rounds of 1,000
operations in each run, and the ratio of MqttWire to MQTTnet within the run.

**.NET 10**

| Scenario | Run 1 | Run 4 | Run 5 | Ratio, median (range) |
|---|---|---|---|---|
| Round trip, blocking | 178.6 / 216.7, 0.82 | 189.2 / 211.2, 0.90 | 200.4 / 225.8, 0.89 | 0.89 (0.82 to 0.90) |
| Round trip, awaiting | 140.1 / 151.9, 0.92 | 157.5 / 191.8, 0.82 | 137.9 / 145.8, 0.95 | 0.92 (0.82 to 0.95) |
| Burst, blocking | 23.8 / 60.0, 0.40 | 41.3 / 74.6, 0.55 | 31.7 / 62.5, 0.51 | 0.51 (0.40 to 0.55) |
| Burst, awaiting | 34.1 / 61.3, 0.56 | 25.1 / 86.5, 0.29 | 39.6 / 78.4, 0.51 | 0.51 (0.29 to 0.56) |

**.NET 11**

| Scenario | Run 2 | Run 3 | Run 6 | Ratio, median (range) |
|---|---|---|---|---|
| Round trip, blocking | 140.7 / 184.4, 0.76 | 328.9 / 418.7, 0.79 | 374.8 / 412.8, 0.91 | 0.79 (0.76 to 0.91) |
| Round trip, awaiting | 112.6 / 138.8, 0.81 | 200.5 / 235.3, 0.85 | 193.8 / 210.8, 0.92 | 0.85 (0.81 to 0.92) |
| Burst, blocking | 26.1 / 69.8, 0.37 | 31.6 / 130.5, 0.24 | 49.4 / 113.2, 0.44 | 0.37 (0.24 to 0.44) |
| Burst, awaiting | 30.2 / 58.3, 0.52 | 40.8 / 98.5, 0.41 | 47.1 / 93.9, 0.50 | 0.50 (0.41 to 0.52) |

Each cell is MqttWire / MQTTnet, then the ratio. The absolute times move by a factor of up to
2.7 between runs of the same build (the .NET 11 blocking round trip: 140.7 µs in run 2 and
374.8 µs in run 6), and both clients move together; the ratios move far less. All 24 ratios are
below 1.

Bytes allocated per operation, by the whole process, the median of 30 rounds:

| Scenario | MqttWire, .NET 10 | MQTTnet, .NET 10 | MqttWire, .NET 11 | MQTTnet, .NET 11 |
|---|---|---|---|---|
| Round trip, blocking | 2,351.8, 2,348.8, 2,342.2 | 6,445.2, 6,492.3, 6,421.7 | 2,414.1, 2,404.2, 2,405.9 | 6,481.4, 6,480.9, 6,488.4 |
| Round trip, awaiting | 2,266.9, 2,279.1, 2,266.3 | 6,741.9, 6,745.5, 6,730.7 | 2,269.4, 2,266.0, 2,264.0 | 6,728.9, 6,627.3, 6,596.2 |
| Burst, blocking | 1,959.8, 1,913.3, 1,938.7 | 6,065.1, 5,996.7, 5,957.2 | 1,968.8, 1,917.1, 1,903.6 | 6,107.9, 5,748.6, 5,744.0 |
| Burst, awaiting | 1,952.4, 1,935.5, 1,909.0 | 6,089.0, 5,937.6, 5,964.5 | 1,966.5, 1,911.4, 1,901.5 | 6,135.5, 5,825.5, 5,841.5 |

The ratios are 0.36 to 0.37 for the blocking round trip, 0.34 for the awaiting one and 0.32 to
0.33 for the bursts, in every run. MqttWire's figures are within 3% of the .NET 11 report's
(2,342.7 to 2,410.1 B for the round trips, 1,959.5 to 1,970.0 B for the bursts).

## 4. BenchmarkDotNet: the clients

Mean ± standard deviation in microseconds, the ratio of MQTTnet to MqttWire as BenchmarkDotNet
prints it (MqttWire is the baseline), and the bytes allocated per operation by the process.

| Category | Runtime | MqttWire | MQTTnet | MQTTnet / MqttWire | MqttWire, bytes | MQTTnet, bytes |
|---|---|---:|---:|---:|---:|---:|
| `PublishQoS0` | .NET 10 | 7.232 ± 0.090 | 15.146 ± 0.807 | 2.09 | 870 | 1,067 |
| `PublishQoS0` | .NET 11 | 6.911 ± 0.136 | 13.226 ± 0.583 | 1.91 | 873 | 1,075 |
| `PublishQoS1` | .NET 10 | 88.607 ± 10.864 | 88.555 ± 10.726 | 1.02 | 1,438 | 3,455 |
| `PublishQoS1` | .NET 11 | 102.630 ± 19.956 | 89.962 ± 11.563 | 0.91 | 1,424 | 3,440 |
| `RoundTripQoS1` | .NET 10 | 92.582 ± 6.264 | 92.391 ± 11.450 | 1.00 | 2,292 | 6,688 |
| `RoundTripQoS1` | .NET 11 | 74.737 ± 1.552 | 109.431 ± 13.173 | 1.46 | 2,300 | 6,559 |
| `RoundTripQoS1Awaiting` | .NET 10 | 79.420 ± 5.447 | 82.013 ± 5.215 | 1.04 | 2,271 | 6,773 |
| `RoundTripQoS1Awaiting` | .NET 11 | 58.337 ± 2.838 | 70.930 ± 1.888 | 1.22 | 2,281 | 6,777 |
| `BurstQoS1` | .NET 10 | 18.693 ± 1.805 | 46.253 ± 4.042 | 2.50 | 1,993 | 6,172 |
| `BurstQoS1` | .NET 11 | 17.044 ± 1.057 | 46.745 ± 4.419 | 2.75 | 1,999 | 6,191 |
| `BurstQoS1Awaiting` | .NET 10 | 18.836 ± 1.193 | 45.141 ± 2.882 | 2.41 | 1,991 | 6,216 |
| `BurstQoS1Awaiting` | .NET 11 | 17.753 ± 1.697 | 40.580 ± 4.126 | 2.31 | 1,994 | 6,231 |

BenchmarkDotNet called six distributions bimodal: both clients' `PublishQoS1` on .NET 11,
MQTTnet's on .NET 10, MQTTnet's `RoundTripQoS1` on .NET 10, and both clients'
`BurstQoS1Awaiting` on .NET 11. It removed up to 17 outliers from a row, all of them slow ones.

- **The bursts and QoS 0 are clear:** the ratios are 1.91 to 2.75, many standard deviations away
  from 1, and agree with the probe's bursts.
- **The round trips and `PublishQoS1` are not.** On .NET 10 they are level, on .NET 11 MqttWire
  is ahead on the round trips and behind on `PublishQoS1`, and the standard deviations are 2 to
  20% of the means. One run per runtime, with each benchmark minutes from its rival, does not
  settle a difference of this size; the probe's interleaved rounds do, and put MqttWire ahead in
  every run.
- **Bytes:** a QoS 1 publish allocates 0.41 to 0.42 of MQTTnet's in the process, a round trip
  0.33 to 0.35 and a burst 0.32; a QoS 0 publish 0.81.

## 5. BenchmarkDotNet: the codecs

Mean ± standard deviation in nanoseconds, in each of the two runs, and the bytes allocated per
operation. MqttWire decodes into a view of the bytes; MQTTnet builds a packet object, with
strings and a copy of the payload. Both reuse their buffers as they do on a connection. The
PUBLISH carries the 25-byte topic `sensors/room1/temperature`, QoS 1 and 1 KB of payload.

| Category | Runtime | MqttWire, run 1 | MQTTnet, run 1 | Ratio | MqttWire, run 2 | MQTTnet, run 2 | Ratio | MqttWire, bytes | MQTTnet, bytes |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `DecodePublish` | .NET 10 | 8.838 ± 0.037 | 72.430 ± 0.914 | 8.20 | 8.611 ± 0.061 | 70.719 ± 0.786 | 8.21 | 0 | 1,232 |
| `DecodePublish` | .NET 11 | 8.024 ± 0.043 | 72.137 ± 0.487 | 8.99 | 7.837 ± 0.032 | 71.739 ± 0.587 | 9.15 | 0 | 1,232 |
| `DecodeConnect` | .NET 10 | 29.180 ± 0.062 | 55.599 ± 0.256 | 1.91 | 31.534 ± 4.365 | 56.195 ± 0.385 | 1.81 | 0 | 272 |
| `DecodeConnect` | .NET 11 | 29.430 ± 0.162 | 47.271 ± 0.239 | 1.61 | 28.638 ± 0.091 | 49.890 ± 0.235 | 1.74 | 0 | 272 |
| `DecodeSubscribe` | .NET 10 | 13.338 ± 0.085 | 42.213 ± 0.169 | 3.16 | 13.021 ± 0.113 | 41.154 ± 0.202 | 3.16 | 0 | 272 |
| `DecodeSubscribe` | .NET 11 | 13.191 ± 0.095 | 39.751 ± 0.302 | 3.01 | 12.909 ± 0.111 | 38.867 ± 0.173 | 3.01 | 0 | 272 |
| `EncodePublish` | .NET 10 | 22.195 ± 0.171 | 17.822 ± 0.712 | 0.80 | 21.692 ± 0.090 | 16.703 ± 0.083 | 0.77 | 0 | 0 |
| `EncodePublish` | .NET 11 | 17.221 ± 1.384 | 31.746 ± 10.001 | 1.86 | 15.229 ± 0.050 | 17.066 ± 0.309 | 1.12 | 0 | 0 |

The ratio is MQTTnet's time over MqttWire's. The decoders keep their ratios from one run to the
other within 0.16. MQTTnet's .NET 11 encode in run 1 had a standard deviation of 10 ns and a
median of 35.1 ns, against 16.9 ns in run 2; run 2 is the one to read, and in it MqttWire's
encode is 0.89 of MQTTnet's time. On .NET 10 MqttWire's encode is the slower in both runs, by
4 to 5 ns, while it does more of the work (section 1). MqttWire's own encode is 6.5 ns faster on
.NET 11 than on .NET 10 in run 2, as `EncodePublishLongTopic` was in
[the .NET 11 report](2026-11-net11.md); the cause was not looked into.

## 6. What was not measured

- **The server against MQTTnet's broker.** MqttWire's server is not a broker and has no rival
  for the same work in MQTTnet; the probe and BenchmarkDotNet use MQTTnet's broker for both
  clients.
- **The clients' own bytes.** Both instruments count the process; `ClientAllocationTests`
  measure MqttWire's client alone, over the in-memory link.
- **A second BenchmarkDotNet run of the clients.** The probe was run instead, as the instrument
  that interleaves them.
- **Linux and x64.** One machine, a virtual one on arm64.
