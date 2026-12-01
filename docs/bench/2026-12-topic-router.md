# What a publish costs through `MqttTopicRouter`

Issue #36 adds `MqttTopicRouter`, a table of who is subscribed to which topic, with the fan-out
([the design](../specs/2026-12-01-topic-router-design.md)). This report measures a publish
through it against the two tables it replaces in this repository, and what a subscription costs
it in memory.

## 1. Summary

- **The router's table allocates nothing for a publish.** A publish of 64 bytes allocates 88
  bytes through the router, which is the one copy of the payload that its recipients share. The
  test host's former table allocated 184 bytes and the sample's former table 144, and 200 with
  its check that the publisher is a member: a string for the topic each time, and in the test
  host a second encoding of the topic.
- **With one subscriber, a publish takes 49 to 50 ns through the router,** against 54 to 58 ns
  through the sample's table and 70 to 72 ns through the test host's, in two runs on each
  runtime. With the check that the publisher is subscribed it takes 54 to 56 ns against 68 to
  75 ns.
- **With 10 and 100 subscribers the sends are nearly all of the cost,** about 34 to 44 ns each,
  and the three tables are within a few percent of each other. The router is not slower: its
  mean is below the test host's table in 7 of 8 comparisons, and within 5% of the sample's in 6
  of 8; the differences change sign between runs and are not to be believed either way.
- **Four threads that publish at once do not hold each other up.** Each publishing to a topic of
  its own, they take 20 ns of wall time for a publish through the router, against 101 to 116 ns
  through either table with a lock: 5 to 6 times as much gets through.
- **A connection's one subscription costs 163 to 192 bytes** when the topic is shared with
  others, and **342 to 401 bytes** when the topic is the connection's own, the topic's entry
  included. A connection that subscribed to nothing costs the router nothing.

## 2. What was measured

All on 2026-12-01, on one machine: Windows 11 Pro 10.0.26200 on arm64, a virtual machine on
Apple Silicon with 10 logical processors; .NET SDK 11.0.100; the runtimes 10.0.15 and 11.0.0;
BenchmarkDotNet 0.15.8, default job; Release builds. The benchmark runs were between 09:03 and
09:36, and no other build or test ran during them. The memory figures were read in the same
session, before and after those runs.

The commit is 57fae2f. Run 1 was made from the working tree a few minutes before it was
committed, when the benchmarks' setup did not yet check that every table sends to every
subscriber; that check is in the setup only, and run 2 has it.

| What | Instrument | Runs |
|---|---|---|
| A publish to 1, 10 and 100 subscribers, through each table, with and without the membership check | `RouterBenchmarks` in `bench/MqttWire.Microbench --both-runtimes` | Two. Run 1 with the filter `*Router*`, so in one process set with the contention benchmarks; run 2 with `*RouterBenchmarks*` alone |
| Four threads publishing at once | `RouterContentionBenchmarks`, the same | Two. Run 1 with `*Router*`; run 2 with `*RouterContentionBenchmarks*` alone |
| The memory of a subscription | `TopicRouterCostTests` in `tests/MqttWire.Tests`, with its bounds lowered so that the figures are printed | Three times on .NET 11 and once on .NET 10, three measurements of each kind every time |

The commands:

```
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*Router*"
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*RouterContentionBenchmarks*"
dotnet run -c Release -f net10.0 --project bench/MqttWire.Microbench -- --both-runtimes --filter "*RouterBenchmarks*"
```

**What is compared.** There is no "before" for a class that did not exist. What existed is what
a host had to write, and the repository had written it twice. Both are kept in the benchmark as
they were, so that the comparison can be run again:

- **The locked table** is the table of `tests/MqttWire.TestHost/ExactTopicHandler.cs` at
  8d3eb56: a dictionary of dictionaries under one lock. A publish makes a string of the topic,
  copies the recipients into a rented array under the lock, copies the payload, encodes the
  topic again and sends.
- **The snapshot table** is `GroupTable` of `samples/GroupChat` at 8d3eb56: for each topic an
  immutable array of its members with the topic encoded once. A publish makes a string of the
  topic, takes the lock to find the snapshot, copies the payload and sends. Its membership
  check makes a second string and looks it up in the publisher's own set.
- **The router** finds the route by the topic's bytes with no lock, copies the payload and
  sends.

**How a publish is measured.** The recipients are real connections of a started server
(`ServerConnections`): each was connected with a CONNECT, and its link takes every write at once
and throws the bytes away. So every send goes through the whole of `TrySend`, the encoding of
the PUBLISH included, and costs the same whichever table found the recipient. The server's
clock stands still, so no deadline passes during a run. Each invocation publishes one message
of 64 bytes at QoS 0 to the topic `groups/benchmark`; the setup fails unless every table sends
it to every subscriber.

**How the four publishers are measured.** Each of four threads publishes 2,000 messages to a
topic of its own with one subscriber of its own, so the threads share nothing but the table.
One invocation is `Parallel.For` over the four, and the time is divided by the 8,000 publishes:
it is wall time for a publish, not processor time.

**How the memory is measured.** 2,000 connections are connected, the managed heap is read after
full, blocking collections, each connection subscribes to one topic, and the heap is read
again. The difference, divided by 2,000, is what the router holds for a subscription.

## 3. A publish to the subscribers of its topic

Mean, with BenchmarkDotNet's error (half of the 99.9% confidence interval) and standard
deviation, in nanoseconds. "Check" is the publish behind the check that the publisher is
subscribed.

**One subscriber**

| Run | Method | Runtime | Mean | Error | StdDev | Allocated |
|---|---|---|---|---|---|---|
| 1 | Locked table | .NET 10 | 72.42 | 0.46 | 0.43 | 184 B |
| 1 | Snapshot table | .NET 10 | 57.86 | 0.23 | 0.20 | 144 B |
| 1 | Router | .NET 10 | 48.85 | 0.09 | 0.08 | 88 B |
| 1 | Snapshot table, check | .NET 10 | 71.65 | 0.59 | 0.50 | 200 B |
| 1 | Router, check | .NET 10 | 54.94 | 0.26 | 0.20 | 88 B |
| 1 | Locked table | .NET 11 | 70.12 | 0.39 | 0.35 | 184 B |
| 1 | Snapshot table | .NET 11 | 54.25 | 0.45 | 0.40 | 144 B |
| 1 | Router | .NET 11 | 49.82 | 0.32 | 0.30 | 88 B |
| 1 | Snapshot table, check | .NET 11 | 70.36 | 1.37 | 1.40 | 200 B |
| 1 | Router, check | .NET 11 | 54.52 | 0.11 | 0.09 | 88 B |
| 2 | Locked table | .NET 10 | 71.83 | 0.32 | 0.30 | 184 B |
| 2 | Snapshot table | .NET 10 | 57.36 | 0.54 | 0.50 | 144 B |
| 2 | Router | .NET 10 | 49.08 | 0.21 | 0.20 | 88 B |
| 2 | Snapshot table, check | .NET 10 | 75.22 | 0.29 | 0.26 | 200 B |
| 2 | Router, check | .NET 10 | 55.95 | 0.18 | 0.17 | 88 B |
| 2 | Locked table | .NET 11 | 70.84 | 1.12 | 1.00 | 184 B |
| 2 | Snapshot table | .NET 11 | 54.36 | 0.14 | 0.13 | 144 B |
| 2 | Router | .NET 11 | 49.69 | 0.07 | 0.05 | 88 B |
| 2 | Snapshot table, check | .NET 11 | 68.24 | 0.18 | 0.16 | 200 B |
| 2 | Router, check | .NET 11 | 54.22 | 0.23 | 0.20 | 88 B |

The router is 20 to 24 ns below the locked table and 4 to 9 ns below the snapshot table, in
both runs on both runtimes, with standard deviations of at most 1 ns. The second run was made
with another filter, so with another set of benchmarks in the process (AGENTS.md, "Hot Paths");
the figures moved by at most 1.2 ns, except the snapshot table's check on .NET 10 and .NET 11,
which moved by 3.6 and 2.1 ns in opposite directions.

The allocations are the same in every run. The 88 bytes are an array of 64 bytes. The 56 more
of the snapshot table are the string of the 16-character topic; the further 56 of its check are
the second string; and the locked table's further 40 are the second encoding of the topic, an
array of 16 bytes.

**After the review.** `IsSubscribed` now reads each entry of the connection with a volatile
read, as the entry is written (the commit after ef22771). The publish behind the check, with
one subscriber, was measured once more, between 09:50 and 09:55, with the filter
`*RouterBenchmarks.Router_CheckAndPublish *RouterBenchmarks.Router_Publish`: 54.91 ns
(standard deviation 0.22) on .NET 10 and 53.99 ns (0.20) on .NET 11, against 54.94 and 55.95,
and 54.52 and 54.22, before; the publish without the check measured 48.59 and 49.15 ns in the
same run. The publisher of the benchmark holds one subscription, so this is one such read; a
connection with many subscriptions makes one for each, which was not measured.

**Ten subscribers**

| Run | Method | Runtime | Mean | Error | StdDev | Allocated |
|---|---|---|---|---|---|---|
| 1 | Locked table | .NET 10 | 428.78 | 5.34 | 4.73 | 184 B |
| 1 | Snapshot table | .NET 10 | 390.46 | 7.80 | 8.01 | 144 B |
| 1 | Router | .NET 10 | 384.94 | 5.06 | 4.73 | 88 B |
| 1 | Snapshot table, check | .NET 10 | 419.42 | 7.04 | 6.58 | 200 B |
| 1 | Router, check | .NET 10 | 398.97 | 7.29 | 6.82 | 88 B |
| 1 | Locked table | .NET 11 | 403.22 | 1.75 | 1.55 | 184 B |
| 1 | Snapshot table | .NET 11 | 371.46 | 1.78 | 1.66 | 144 B |
| 1 | Router | .NET 11 | 378.87 | 5.73 | 5.08 | 88 B |
| 1 | Snapshot table, check | .NET 11 | 387.63 | 1.70 | 1.50 | 200 B |
| 1 | Router, check | .NET 11 | 393.76 | 7.85 | 8.39 | 88 B |
| 2 | Locked table | .NET 10 | 420.55 | 1.30 | 1.21 | 184 B |
| 2 | Snapshot table | .NET 10 | 415.33 | 0.98 | 0.92 | 144 B |
| 2 | Router | .NET 10 | 409.72 | 1.81 | 1.52 | 88 B |
| 2 | Snapshot table, check | .NET 10 | 443.69 | 1.26 | 1.12 | 200 B |
| 2 | Router, check | .NET 10 | 418.04 | 1.91 | 1.79 | 88 B |
| 2 | Locked table | .NET 11 | 399.49 | 1.00 | 0.93 | 184 B |
| 2 | Snapshot table | .NET 11 | 369.45 | 0.67 | 0.60 | 144 B |
| 2 | Router | .NET 11 | 372.42 | 1.02 | 0.96 | 88 B |
| 2 | Snapshot table, check | .NET 11 | 386.36 | 2.00 | 1.87 | 200 B |
| 2 | Router, check | .NET 11 | 380.18 | 1.36 | 1.13 | 88 B |

**A hundred subscribers**

| Run | Method | Runtime | Mean | Error | StdDev | Allocated |
|---|---|---|---|---|---|---|
| 1 | Locked table | .NET 10 | 3,949.9 | 15.7 | 13.1 | 184 B |
| 1 | Snapshot table | .NET 10 | 3,632.6 | 71.3 | 87.5 | 144 B |
| 1 | Router | .NET 10 | 3,680.1 | 55.8 | 52.2 | 88 B |
| 1 | Snapshot table, check | .NET 10 | 3,574.1 | 12.9 | 12.1 | 200 B |
| 1 | Router, check | .NET 10 | 3,653.9 | 57.1 | 53.4 | 88 B |
| 1 | Locked table | .NET 11 | 3,644.9 | 15.2 | 12.7 | 184 B |
| 1 | Snapshot table | .NET 11 | 3,473.7 | 52.0 | 48.6 | 144 B |
| 1 | Router | .NET 11 | 3,973.3 | 159.8 | 468.7 | 88 B |
| 1 | Snapshot table, check | .NET 11 | 3,472.8 | 11.5 | 9.6 | 200 B |
| 1 | Router, check | .NET 11 | 3,552.6 | 10.0 | 9.3 | 88 B |
| 2 | Locked table | .NET 10 | 4,057.3 | 13.3 | 11.8 | 184 B |
| 2 | Snapshot table | .NET 10 | 3,935.6 | 14.0 | 12.5 | 144 B |
| 2 | Router | .NET 10 | 3,580.1 | 8.7 | 8.2 | 88 B |
| 2 | Snapshot table, check | .NET 10 | 3,551.1 | 5.7 | 5.3 | 200 B |
| 2 | Router, check | .NET 10 | 3,908.9 | 22.7 | 18.9 | 88 B |
| 2 | Locked table | .NET 11 | 3,658.0 | 9.0 | 8.0 | 184 B |
| 2 | Snapshot table | .NET 11 | 3,432.1 | 6.6 | 6.2 | 144 B |
| 2 | Router | .NET 11 | 3,587.8 | 7.6 | 6.8 | 88 B |
| 2 | Snapshot table, check | .NET 11 | 3,447.8 | 8.4 | 7.4 | 200 B |
| 2 | Router, check | .NET 11 | 3,559.9 | 9.1 | 8.5 | 88 B |

One run was disturbed: the router on .NET 11 in run 1 has a standard deviation of 469 ns, and
its median was 3,680 ns against a mean of 3,973.

With ten and a hundred subscribers a publish is the sends: 34 to 44 ns for each recipient. What
the table adds is the 20 ns that separate the three with one subscriber, which is 5% of the
total at ten and 0.5% at a hundred, less than the runs differ among themselves. The tables do
not order the same way twice: at a hundred on .NET 10 the router is 48 ns above the snapshot
table in run 1 and 355 ns below it in run 2, and with the check it is 80 above and then 358
above; a publish with the check is measured faster than the same publish without it in several
pairs, which cannot be. These differences are the layout of the benchmark process and the
machine, not the tables. What can be said is that no table is measurably slower than another
here, and that the router walks its array of 16-byte slots as fast as the snapshot table walks
its immutable array.

## 4. Four threads publishing at once

Wall time for a publish, in nanoseconds: the time of 8,000 publishes on four threads, divided
by 8,000.

| Run | Method | Runtime | Mean | Error | StdDev | Allocated |
|---|---|---|---|---|---|---|
| 1 | Locked table | .NET 10 | 116.10 | 0.58 | 0.48 | 184 B |
| 1 | Snapshot table | .NET 10 | 102.46 | 0.85 | 0.75 | 144 B |
| 1 | Router | .NET 10 | 20.66 | 0.36 | 0.86 | 88 B |
| 1 | Locked table | .NET 11 | 112.45 | 1.72 | 1.44 | 184 B |
| 1 | Snapshot table | .NET 11 | 105.87 | 1.01 | 0.94 | 144 B |
| 1 | Router | .NET 11 | 19.86 | 0.36 | 0.34 | 88 B |
| 2 | Locked table | .NET 10 | 104.40 | 1.56 | 1.46 | 184 B |
| 2 | Snapshot table | .NET 10 | 106.11 | 1.09 | 0.96 | 144 B |
| 2 | Router | .NET 10 | 19.63 | 0.27 | 0.23 | 88 B |
| 2 | Locked table | .NET 11 | 105.04 | 2.08 | 2.04 | 184 B |
| 2 | Snapshot table | .NET 11 | 100.79 | 0.34 | 0.30 | 144 B |
| 2 | Router | .NET 11 | 19.67 | 0.28 | 0.25 | 88 B |

One thread takes 49 ns for a publish through the router (section 3), and four threads take 20
ns of wall time for one: they run side by side, less than four times as fast because the
payload copies of all four come from one heap and the machine is a VM. Through a table with a
lock, four threads take 101 to 116 ns of wall time for a publish that takes one thread 54 to 72
ns: they are slower together than one of them alone. The lock is held for one dictionary
lookup, or for the copy of one recipient, and still costs more than the rest of the publish
once it is passed from thread to thread.

This is the worst case for a lock and the best for the router: every publish goes to another
connection. Publishers that send to the same subscribers meet in `TrySend`, at the lock of each
connection's send path (design 6.6), whatever table found them.

## 5. The memory of a subscription

Bytes for each of 2,000 connections, three measurements in a row every time:

| What | Runtime | Figures |
|---|---|---|
| One subscription each to one shared topic | .NET 11 | 163, 163, 192; 166, 192, 192; 163, 163, 192 |
| One subscription each to one shared topic | .NET 10 | 163, 163, 192 |
| One subscription each to a topic of its own (14 bytes) | .NET 11 | 342, 371, 371; 371, 400, 400; 371, 401, 400 |
| One subscription each to a topic of its own (14 bytes) | .NET 10 | 342, 372, 371 |

The figures come in steps of 29 bytes: 163 or 192, and 342, 371 or 400. A step is 58 KB over
the 2,000 connections. The likely cause is the size of a `ConcurrentDictionary`'s table, which
grows when one of its locks guards too many entries, and so depends on how the hashes of these
2,000 keys fall; the shared topic has one such table that grows with connections and the own
topics have two, which matches one step and two. This was not confirmed by looking into the
tables.

What the smallest figures are made of, by the sizes of the objects on a 64-bit runtime:

- for a connection with a subscription: its node in the table of connections (48 bytes) and its
  share of that table's buckets and locks, its `ConnectionRoutes` (32) and the array of one
  entry (40), and its slot among the topic's subscribers (16, in an array that is up to twice
  what is in use);
- for a topic: its node in the table of topics (48) and its share of the buckets and locks, its
  `TopicRoute` (40), the array of the encoded topic (24 and its bytes) and the array of one
  slot (40).

The unit tests hold the two to 256 and 512 bytes (`TopicRouterCostTests`), on both runtimes.

A connection that subscribed to nothing is in neither table: after 2,000 connections were
connected, and before any subscribed, the router held no topic and no connection. Nothing was
added to `MqttWireConnection`, so the cost of an idle connection
([the report](2026-11-idle-memory.md)) is what it was; `IdleCostTests` passes unchanged.

## 6. What was not measured

- **Subscribing and unsubscribing.** Their cost is in the design: a search of the connection's
  own subscriptions, a slot written, and now and then an array copied. No benchmark measures
  it, and none measures a topic's array being rebuilt under a join storm.
- **A real network.** The links here take every write at once. With sockets, the sends are a
  larger part still, and the table a smaller one.
- **More than four publishing threads,** and publishers that share subscribers.
- **Long topics.** The topic has 16 bytes. A longer one costs the router a longer hash and
  comparison, and costs the two older tables a longer string.
- **x64.** Every figure is from one arm64 virtual machine.
