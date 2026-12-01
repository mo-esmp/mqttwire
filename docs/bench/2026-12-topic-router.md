# What a publish costs through `MqttTopicRouter`

Issue #36 adds `MqttTopicRouter`, a table of who is subscribed to which topic, with the fan-out
([the design](../specs/2026-12-01-topic-router-design.md)). This report measures a publish
through it against the two tables it replaces in this repository, and what a subscription costs
it in memory.

## 1. Summary

- **The router's table allocates nothing for a publish.** A publish of 64 bytes allocates 88
  bytes through the router, which is the one copy of the payload that its recipients share. The
  sample's former table allocated 144 bytes, with or without its check that the publisher is a
  member: one string for the topic. The test host's former table allocated 184: that string and
  a second encoding of the topic.
- **With one subscriber, a publish takes 52 to 54 ns through the router,** against 56 to 61 ns
  through the sample's table and 72 to 80 ns through the test host's, in two runs on each
  runtime. With the check that the publisher is subscribed it takes 57 to 60 ns against 69 to
  73 ns.
- **With 10 and 100 subscribers the sends are nearly all of the cost,** about 34 to 46 ns each.
  The router is below the test host's table in all 8 comparisons. Against the sample's table
  it is level at 10 subscribers, and **at 100 it measured 1 to 11% above it in all 8
  comparisons**, about 1 ns for each recipient; a third run of those two alone had it 7% below
  on one runtime and 2% above on the other. So a small cost for each recipient is possible and
  is not established.
- **Four threads that publish at once, each to recipients of its own, do not hold each other
  up.** They take 18 to 19 ns of wall time for a publish through the router (28 in one
  disturbed run), against 101 to 117 ns through either table with a lock: 5 to 6 times as much
  gets through. This is the table's contention only: publishers that share a recipient still
  take turns at that connection's send path.
- **A connection's one subscription costs 163 to 192 bytes** when the topic is shared with
  others, and **358 to 416 bytes** when the topic is the connection's own, the topic's entry
  included. A connection that subscribed to nothing costs the router nothing.

## 2. What was measured

All on 2026-12-01, on one machine: Windows 11 Pro 10.0.26200 on arm64, a virtual machine on
Apple Silicon with 10 logical processors; .NET SDK 11.0.100; the runtimes 10.0.15 and 11.0.0;
BenchmarkDotNet 0.15.8, default job; Release builds.

The commit is 533e5c1, the router after the pull request's review. Two things changed there
that this report depends on, and the figures of sections 3 to 5 are of that commit:

- a publish now reads how many slots of a topic's array are filled and walks only those, so
  that a connection that subscribes again during a fan-out is not sent the message twice;
- the baseline for the sample's former handler made two strings of the topic where the sample
  made one. It now makes one, as `ChatHandler.OnPublish` did at 8d3eb56, and its check
  allocates 144 bytes, not 200.

Section 6 keeps what the first measurement, of 57fae2f, had found.

| What | Instrument | Runs |
|---|---|---|
| A publish to 1, 10 and 100 subscribers, through each table, with and without the membership check | `RouterBenchmarks` in `bench/MqttWire.Microbench --both-runtimes` | Two. Run A with the filter `*Router*`, so in one process set with the contention benchmarks, from 11:04 to 11:19; run B with `*RouterBenchmarks*` alone, from 11:23 to 11:35 |
| Four threads publishing at once | `RouterContentionBenchmarks`, the same | Two. Run A with `*Router*`; run B with `*RouterContentionBenchmarks*` alone, from 11:19 to 11:23 |
| The memory of a subscription | `TopicRouterCostTests` in `tests/MqttWire.Tests`, with its bounds lowered so that the figures are printed | Twice on each runtime, three measurements of each kind every time, after the benchmark runs |

No other build or test ran during the benchmark runs. The commands:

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
  topic, takes the lock to find the snapshot, copies the payload and sends. With the membership
  check, the same string is first looked up in the publisher's own set.
- **The router** finds the route by the topic's bytes with no lock, copies the payload and
  sends. Its membership check is `IsSubscribed`, by the topic's bytes.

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
| A | Locked table | .NET 10 | 80.46 | 1.59 | 1.56 | 184 B |
| A | Snapshot table | .NET 10 | 59.83 | 1.21 | 1.34 | 144 B |
| A | Router | .NET 10 | 51.87 | 0.65 | 0.61 | 88 B |
| A | Snapshot table, check | .NET 10 | 73.39 | 0.68 | 0.56 | 144 B |
| A | Router, check | .NET 10 | 57.12 | 0.15 | 0.14 | 88 B |
| A | Locked table | .NET 11 | 71.98 | 0.38 | 0.29 | 184 B |
| A | Snapshot table | .NET 11 | 56.28 | 0.79 | 0.70 | 144 B |
| A | Router | .NET 11 | 53.72 | 1.05 | 1.25 | 88 B |
| A | Snapshot table, check | .NET 11 | 69.52 | 1.08 | 0.96 | 144 B |
| A | Router, check | .NET 11 | 59.88 | 0.78 | 0.69 | 88 B |
| B | Locked table | .NET 10 | 77.56 | 1.54 | 1.58 | 184 B |
| B | Snapshot table | .NET 10 | 61.48 | 1.24 | 1.43 | 144 B |
| B | Router | .NET 10 | 52.98 | 1.04 | 1.02 | 88 B |
| B | Snapshot table, check | .NET 10 | 71.66 | 1.49 | 1.46 | 144 B |
| B | Router, check | .NET 10 | 59.25 | 1.17 | 1.21 | 88 B |
| B | Locked table | .NET 11 | 76.51 | 1.49 | 1.40 | 184 B |
| B | Snapshot table | .NET 11 | 58.50 | 1.19 | 1.12 | 144 B |
| B | Router | .NET 11 | 53.00 | 1.07 | 1.00 | 88 B |
| B | Snapshot table, check | .NET 11 | 68.94 | 1.21 | 1.13 | 144 B |
| B | Router, check | .NET 11 | 58.14 | 1.12 | 1.10 | 88 B |

The router is 18 to 29 ns below the locked table and 3 to 9 ns below the snapshot table, in
both runs on both runtimes; with the check it is 10 to 16 ns below the snapshot table. The
standard deviations are 0.1 to 1.6 ns, so the smallest of these differences, 2.6 ns on .NET 11
in run A, is not far above them. The second run was made with another filter, so with another
set of benchmarks in the process (AGENTS.md, "Hot Paths"); the order of the three did not
change.

The allocations are the same in every run. The 88 bytes are an array of 64 bytes. The 56 more
of the snapshot table are the string of the 16-character topic, the same string for its check
and its lookup. The locked table's further 40 are the second encoding of the topic, an array of
16 bytes.

**Ten subscribers**

| Run | Method | Runtime | Mean | Error | StdDev | Allocated |
|---|---|---|---|---|---|---|
| A | Locked table | .NET 10 | 461.85 | 9.17 | 15.06 | 184 B |
| A | Snapshot table | .NET 10 | 417.23 | 8.24 | 14.22 | 144 B |
| A | Router | .NET 10 | 397.04 | 7.74 | 10.60 | 88 B |
| A | Snapshot table, check | .NET 10 | 408.20 | 3.21 | 3.00 | 144 B |
| A | Router, check | .NET 10 | 397.72 | 3.67 | 3.43 | 88 B |
| A | Locked table | .NET 11 | 423.27 | 8.16 | 10.61 | 184 B |
| A | Snapshot table | .NET 11 | 391.40 | 7.83 | 10.18 | 144 B |
| A | Router | .NET 11 | 379.21 | 4.09 | 3.82 | 88 B |
| A | Snapshot table, check | .NET 11 | 383.81 | 1.17 | 1.03 | 144 B |
| A | Router, check | .NET 11 | 386.09 | 5.14 | 4.81 | 88 B |
| B | Locked table | .NET 10 | 452.98 | 8.98 | 11.36 | 184 B |
| B | Snapshot table | .NET 10 | 413.49 | 6.74 | 6.30 | 144 B |
| B | Router | .NET 10 | 405.91 | 7.76 | 7.96 | 88 B |
| B | Snapshot table, check | .NET 10 | 425.82 | 8.40 | 9.68 | 144 B |
| B | Router, check | .NET 10 | 412.63 | 7.66 | 7.16 | 88 B |
| B | Locked table | .NET 11 | 425.34 | 8.19 | 9.43 | 184 B |
| B | Snapshot table | .NET 11 | 394.57 | 7.18 | 6.71 | 144 B |
| B | Router | .NET 11 | 396.17 | 5.94 | 5.56 | 88 B |
| B | Snapshot table, check | .NET 11 | 404.93 | 8.14 | 7.61 | 144 B |
| B | Router, check | .NET 11 | 405.70 | 7.47 | 6.98 | 88 B |

**A hundred subscribers**

| Run | Method | Runtime | Mean | Error | StdDev | Allocated |
|---|---|---|---|---|---|---|
| A | Locked table | .NET 10 | 4,166.5 | 11.5 | 10.2 | 184 B |
| A | Snapshot table | .NET 10 | 3,878.2 | 16.4 | 15.3 | 144 B |
| A | Router | .NET 10 | 3,900.1 | 13.8 | 11.5 | 88 B |
| A | Snapshot table, check | .NET 10 | 3,589.3 | 22.2 | 17.3 | 144 B |
| A | Router, check | .NET 10 | 3,720.1 | 68.5 | 147.4 | 88 B |
| A | Locked table | .NET 11 | 3,662.2 | 12.2 | 10.8 | 184 B |
| A | Snapshot table | .NET 11 | 3,434.1 | 8.9 | 7.4 | 144 B |
| A | Router | .NET 11 | 3,544.8 | 13.4 | 10.5 | 88 B |
| A | Snapshot table, check | .NET 11 | 3,495.2 | 29.8 | 27.8 | 144 B |
| A | Router, check | .NET 11 | 3,568.1 | 13.0 | 10.1 | 88 B |
| B | Locked table | .NET 10 | 4,417.8 | 85.6 | 105.1 | 184 B |
| B | Snapshot table | .NET 10 | 4,148.9 | 19.7 | 18.4 | 144 B |
| B | Router | .NET 10 | 4,232.2 | 81.8 | 94.2 | 88 B |
| B | Snapshot table, check | .NET 10 | 3,807.3 | 76.0 | 129.1 | 144 B |
| B | Router, check | .NET 10 | 4,201.7 | 77.6 | 76.2 | 88 B |
| B | Locked table | .NET 11 | 3,915.0 | 47.8 | 44.7 | 184 B |
| B | Snapshot table | .NET 11 | 3,432.2 | 22.2 | 19.7 | 144 B |
| B | Router | .NET 11 | 3,799.3 | 72.7 | 68.0 | 88 B |
| B | Snapshot table, check | .NET 11 | 3,694.9 | 70.0 | 74.9 | 144 B |
| B | Router, check | .NET 11 | 3,842.2 | 27.6 | 25.8 | 88 B |

With ten and a hundred subscribers a publish is the sends: 34 to 46 ns for each recipient. What
the tables differ by with one subscriber, 3 to 29 ns, is at most 8% of the total at ten and
0.8% at a hundred.

**Against the locked table** the router is lower in all 8 comparisons at ten and a hundred
subscribers, by 3 to 14%.

**Against the snapshot table** the two sizes differ:

- At ten, the router is within 5% in all 8 comparisons, below in 5 and above in 3. Level.
- At a hundred, the router is above in all 8: by 0.6, 3.2, 2.0 and 10.7% without the check and
  by 3.6, 2.1, 10.4 and 4.0% with it. That is 22 to 394 ns over a hundred recipients, mostly
  about 1 ns for each. Eight of eight is more than chance would give, though the runs are not
  clean: in half of the pairs the same publish is measured faster with the check than without
  it, which cannot be, by up to 342 ns.
- What could cost the router that nanosecond is known: for each slot it reads the connection
  with a volatile read and tests it for an empty slot and for `except`, where the snapshot
  table walks an immutable array that has neither. An ordinary read in place of the volatile
  one was tried, and the two benchmarks run alone, from 11:36 to 11:42: the router was then
  3,855 against 4,147 ns on .NET 10, 7% below, and 3,762 against 3,688 ns on .NET 11, 2% above,
  with errors of 68 to 79 ns. That does not show the volatile read to be the cost, and it was
  kept.

So at a hundred subscribers the router may cost about 1 ns more for each recipient than a table
of immutable snapshots, out of 34 to 46 ns for the send. These runs point that way and do not
settle it. What the snapshot table pays for its immutable array is not in this benchmark: every
join and every leave copies the whole array.

## 4. Four threads publishing at once

Wall time for a publish, in nanoseconds: the time of 8,000 publishes on four threads, divided
by 8,000.

| Run | Method | Runtime | Mean | Error | StdDev | Allocated |
|---|---|---|---|---|---|---|
| A | Locked table | .NET 10 | 111.26 | 1.31 | 1.09 | 184 B |
| A | Snapshot table | .NET 10 | 105.48 | 1.98 | 2.36 | 144 B |
| A | Router | .NET 10 | 18.93 | 0.26 | 0.41 | 88 B |
| A | Locked table | .NET 11 | 112.99 | 1.98 | 2.58 | 184 B |
| A | Snapshot table | .NET 11 | 101.04 | 1.26 | 1.18 | 144 B |
| A | Router | .NET 11 | 18.21 | 0.33 | 0.35 | 88 B |
| B | Locked table | .NET 10 | 111.68 | 1.28 | 1.19 | 184 B |
| B | Snapshot table | .NET 10 | 107.53 | 0.74 | 0.83 | 144 B |
| B | Router | .NET 10 | 18.83 | 0.26 | 0.22 | 88 B |
| B | Locked table | .NET 11 | 116.80 | 2.25 | 2.41 | 184 B |
| B | Snapshot table | .NET 11 | 102.94 | 1.12 | 0.88 | 144 B |
| B | Router | .NET 11 | 27.61 | 0.87 | 2.51 | 88 B |

One run was disturbed: the router on .NET 11 in run B, with a standard deviation of 2.5 ns
where the other three have 0.2 to 0.4.

One thread takes 52 to 54 ns for a publish through the router (section 3), and four threads
take 18 to 19 ns of wall time for one: they run side by side, less than four times as fast
because the payload copies of all four come from one heap and the machine is a VM. Through a
table with a lock, four threads take 101 to 117 ns of wall time for a publish that takes one
thread 56 to 80 ns: they are slower together than one of them alone. The lock is held for one
dictionary lookup, or for the copy of one recipient, and still costs more than the rest of the
publish once it is passed from thread to thread.

**This is the table's contention, and the best case for the router:** every publish goes to
another connection. `TrySend` takes the lock of its connection's send path (design 6.6), so
publishers that send to the same subscriber take turns there, whatever table found it. That
case was not measured: the router does not change it.

## 5. The memory of a subscription

Bytes for each of 2,000 connections, three measurements in a row every time, of 533e5c1:

| What | Runtime | Figures |
|---|---|---|
| One subscription each to one shared topic | .NET 10 | 163, 163, 192; 163, 163, 192 |
| One subscription each to one shared topic | .NET 11 | 163, 163, 192; 163, 163, 192 |
| One subscription each to a topic of its own (14 bytes) | .NET 10 | 387, 416, 416; 358, 387, 387 |
| One subscription each to a topic of its own (14 bytes) | .NET 11 | 387, 416, 416; 387, 416, 416 |

The figures come in steps of 29 bytes: 163 or 192, and 358, 387 or 416. A step is 58 KB over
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
  `TopicRoute` (40), the array of the encoded topic (24 and its bytes) and the array of its
  header and one slot (56).

The header is what the review added: 16 bytes for each topic, which is why a topic of its own
costs 358 to 416 bytes where the first measurement had 342 to 401. A shared topic has one
header for all its subscribers, and its figures did not move.

The unit tests hold the two to 256 and 512 bytes (`TopicRouterCostTests`), on both runtimes.

A connection that subscribed to nothing is in neither table: after 2,000 connections were
connected, and before any subscribed, the router held no topic and no connection. Nothing was
added to `MqttWireConnection`, so the cost of an idle connection
([the report](2026-11-idle-memory.md)) is what it was; `IdleCostTests` passes unchanged.

## 6. The first measurement, of 57fae2f

Made between 09:03 and 09:36, before the review, in two runs with the same filters. It is
superseded: the router walked a topic's whole array then, and the snapshot table's check made
two strings.

| One subscriber, mean in ns | .NET 10, runs 1 and 2 | .NET 11, runs 1 and 2 | Allocated |
|---|---|---|---|
| Locked table | 72.42 and 71.83 | 70.12 and 70.84 | 184 B |
| Snapshot table | 57.86 and 57.36 | 54.25 and 54.36 | 144 B |
| Router | 48.85 and 49.08 | 49.82 and 49.69 | 88 B |
| Snapshot table, check, with two strings | 71.65 and 75.22 | 70.36 and 68.24 | 200 B |
| Router, check | 54.94 and 55.95 | 54.52 and 54.22 | 88 B |
| Four publishers, locked table | 116.10 and 104.40 | 112.45 and 105.04 | 184 B |
| Four publishers, snapshot table | 102.46 and 106.11 | 105.87 and 100.79 | 144 B |
| Four publishers, router | 20.66 and 19.63 | 19.86 and 19.67 | 88 B |

What it says about the review's changes:

- **The corrected baseline** allocates 144 bytes where the benchmark had it allocate 200, and
  measures 69 to 73 ns where it measured 68 to 75: the second string cost 56 bytes and no time
  that these runs can show.
- **The router's publish** measured 49 to 50 ns then and 52 to 54 ns now, 3 to 4 ns more. The
  two tables that did not change measured 1 to 8 ns more in the same later session (the locked
  table 72 to 80 ns against 70 to 72), so the machine was slower by about as much, and what the
  read of the count costs cannot be told apart from that. It is at most the 3 to 4 ns.
- Between the two, `IsSubscribed` was changed to read each entry with a volatile read
  (794f558). The publish behind the check, with one subscriber, was measured once then, from
  09:50 to 09:55: 54.91 ns on .NET 10 and 53.99 ns on .NET 11, as before it.

## 7. What was not measured

- **Subscribing and unsubscribing.** Their cost is in the design: a search of the connection's
  own subscriptions, a slot written, and now and then an array copied. No benchmark measures
  it, and none measures a topic's array being rebuilt under a join storm.
- **Publishers that share a recipient,** which take turns at that connection's send path under
  every table.
- **A real network.** The links here take every write at once. With sockets, the sends are a
  larger part still, and the table a smaller one.
- **More than four publishing threads.**
- **A connection with many subscriptions.** The publisher of the benchmark holds one, so its
  membership check reads one entry; a connection with many reads up to all of them.
- **Long topics.** The topic has 16 bytes. A longer one costs the router a longer hash and
  comparison, and costs the two older tables a longer string.
- **x64.** Every figure is from one arm64 virtual machine.
