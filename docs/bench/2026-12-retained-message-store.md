# What the store of retained messages costs

Issue #79 gives `MqttTopicRouter` a store for its retained messages: the host implements
`IMqttRetainedMessageStore`, the router loads it at start and writes every change to it in the
background ([the design](../specs/2026-12-15-retained-message-store-design.md)). This report
measures what that added to `Retain` without a store and with one, and what the writer does
when the storage is slow, down, or refuses a record.

## 1. Summary

- **Without a store nothing moved beyond the noise.** `Retain` that changes a message took 78 to
  89 ns before (one reading of 108 ns on .NET 11) and 80 to 93 ns after at 16 bytes, and 242 to 254 ns against 245 to 255 ns at
  4 KiB; a repeated message 18 to 24 ns before and after; four threads at once 114 to 150 ns
  before and after. Every allocation is the same to the byte. Decoding a PUBLISH, whose property
  reader the codec shares with the new `TryDecode`, did not move.
- **A repeated message costs the same with a store:** 17 to 22 ns, no lock, nothing allocated
  (one reading of 34 ns on .NET 11, not repeated, in section 4).
- **A changed message with a store that saves at once costs about twice as much: 162 to 168 ns
  against 80 to 93 ns,** and 166 to 172 ns against 117 to 127 ns for four threads on topics of
  their own; one reading of 240 ns on .NET 11. It allocates what it allocates without a store,
  160 bytes. The cost is the writer's: a store that is done before the next change makes each
  change start the writer again, one work item queued, and the writer takes the router's lock
  beside the threads that retain.
- **With a store that takes 100 ms for each save, `Retain` costs what it costs without one.** Four
  threads retaining as fast as they can took 727 and 751 ns a call against 732 and 733 ns with no
  store, on .NET 10 and .NET 11, while a store that saves at once made them 1,252 and 1,325 ns.
  While a save runs, a change marks its topic and queues nothing. A real storage, a database or a
  file, is slow in this sense; the store that saves at once is the worst case.
- **An outage of 60 seconds** with 114 to 118 million retains left 8,256 topics unsaved at most,
  against a bound of 20,512, with 115,584 bytes of topics. The writer made 6 calls, 1 in the last
  30 seconds, and its thread allocated 28 to 43 KB beside the producers.
- **After the outage** the backlog of 8,256 topics was saved, or changed again, within 0.96 to
  0.99 s while the producers went on; the oldest change waiting was then 5 to 6 ms old.
- **One record the store refuses** among 10,000 topics that change was held back alone after 8 s
  and 13 failed calls; from then on the others were saved at 3.67 to 4.06 million topics a second,
  as fast as with a store that takes all (3.54 to 3.72 million).
- **Loading 10,000 records of 64 bytes takes 6.0 to 6.2 ms** and allocates 4.0 to 4.2 MB.
- **The memory of what waits** (the tests, section 7): 51 to 52 bytes for a message, 138 to 140
  bytes for a removal besides its topic, and nothing measurable once a backlog is saved.

## 2. What was measured

| | |
|---|---|
| Before | `8fb9fbc`: `main` at `799ed2b` and the benchmark of retaining with and without a store, in which `WithStore` changes nothing: there is no store yet |
| After | `c7f7f2e`, the store with its benchmarks and workloads; the workloads of the outage, the recovery and the refused record again at `b4542ad`, after the review's fix of the waits (section 6) |
| Machine | Apple Silicon at 3.07 GHz, 10 cores, Windows 11 on Arm (10.0.26300), a virtual machine; nothing else running (checked before each series) |
| SDK and runtimes | .NET SDK 11.0.101 for both builds; .NET 10.0.16 and .NET 11.0.1, Arm64 RyuJIT |
| Microbenchmarks | BenchmarkDotNet 0.15.8 with `--both-runtimes`, `[MemoryDiagnoser]`, default job; before and after from two worktrees outside the repository, run before, after, before, after, 13 minutes each, 21:37 to 22:29 |
| Filter | `*RetainedStoreBenchmarks*`, `*RetainedBenchmarks*`, `*RetainedContentionBenchmarks*`, `*CodecBenchmarks.DecodePublish*`; then `*RetainedLoadBenchmarks*` once, after |
| Workloads | `MqttWire.Bench -- retained-store --workload slow\|outage\|recovery\|refused`, once on each runtime, after; the last three again on `b4542ad` |

`WithStore = true` in the benchmarks after is `InstantStore`, whose `SaveAsync` returns a
completed task, loaded before the first retain. The ranges below are the two runs of each side;
each cell lists .NET 10 then .NET 11.

## 3. `Retain` without a store, before and after

`RetainedBenchmarks`, one thread, one topic (ns; allocated bytes):

| | Before, run 1 | Before, run 2 | After, run 1 | After, run 2 | Allocated |
|---|---|---|---|---|---|
| Without the flag, 16 B | 5.29, 5.17 | 4.89, 4.80 | 5.23, 5.13 | 5.04, 4.99 | 0 |
| Unchanged, 16 B | 20.36, 23.78 | 18.28, 22.68 | 19.88, 23.79 | 19.00, 22.58 | 0 |
| Changed, 16 B | 85.83, 86.33 | 78.46, 78.00 | 89.36, 86.99 | 82.64, 83.46 | 112 |
| Unchanged, 4 KiB | 130.21, 124.51 | 119.06, 115.80 | 119.84, 122.25 | 121.05, 115.10 | 0 |
| Changed, 4 KiB | 248.79, 253.87 | 242.04, 242.28 | 252.54, 254.72 | 251.57, 244.56 | 4,192 |

`RetainedContentionBenchmarks`, four threads, wall time for each message (ns):

| | Before, run 1 | Before, run 2 | After, run 1 | After, run 2 |
|---|---|---|---|---|
| Changed, four topics | 125.25, 114.15 | 124.46, 126.13 | 124.36, 134.63 | 123.31, 122.07 |
| Changed, one topic | 141.81, 144.01 | 140.85, 144.17 | 144.87, 149.90 | 138.92, 150.36 |
| Unchanged, one topic | 5.49, 5.39 | 4.72, 5.31 | 5.01, 5.26 | 4.77, 5.01 |
| Refused, full, four threads | 95.60, 85.91 | 99.21, 90.70 | 89.61, 93.19 | 94.41, 101.25 |
| Refused, full, one thread | 24.13, 22.70 | 21.33, 21.63 | 24.31, 23.52 | 22.99, 23.20 |

Allocations are 160 bytes for a change and 0 otherwise, before and after. `CodecBenchmarks`:
`DecodePublishQoS1` 9.27, 8.41 and 9.23, 8.50 before, 9.26, 8.50 and 8.70, 8.06 after;
`DecodePublishQoS1WithProperties` 166.8, 165.4 and 165.1, 158.3 before, 167.6, 164.7 and 155.3,
157.1 after; nothing allocated.

The differences in these tables go both ways between runs of one side as much as between the
sides: the second run of each side was faster than its first on most rows, by up to 10 ns. The
branch adds three tests of a null reference to a change, which this does not resolve.

## 4. `Retain` with a store that saves at once

`RetainedStoreBenchmarks` after (ns; 160 bytes for a change, 0 otherwise, in every row):

| | No store, run 1 | No store, run 2 | Store, run 1 | Store, run 2 |
|---|---|---|---|---|
| Changed, one thread | 93.03, 86.85 | 85.19, 79.79 | 167.42, 168.58 | 162.01, 240.05 |
| Unchanged, one thread | 20.37, 21.98 | 19.90, 20.82 | 20.94, 33.90 | 17.30, 20.27 |
| Four threads, own topics | 117.80, 122.31 | 127.32, 121.14 | 172.00, 167.62 | 166.51, 165.47 |

Before, where both rows have no store: changed 87.79, 108.00 and 81.58, 83.89, and 85.45, 89.43
and 80.55, 86.59; unchanged 19.83 to 21.80; four threads 120.24 to 127.36.

**A change costs about 80 ns more with this store,** and four threads about 45 ns more each. A
change marks its topic in the table, a few writes in a slot under the lock `Retain` already
takes, and the design expected little more. The rest is the writer: `InstantStore` completes
before the next change, the writer ends, and the next change queues it again and meets it at
the lock while it takes its round. The two readings of 240 and 34 ns on .NET 11 were not
repeated by the other run and are the same contest gone differently. **The workload in section 5
shows that this is the worst case:** with a store that takes time, a change queues nothing.

## 5. A slow store

Four threads change the messages of 1,000 topics of their own each, as fast as they can, for
10 s after a second of warm-up; each call is timed (`Stopwatch` ticks, 41.7 ns apart on this
machine, so the means carry the timer's own cost and the percentiles are multiples of it):

| Store | Runtime | Retains | Mean | p99 | p99.9 | Saves | Topics saved |
|---|---|---|---|---|---|---|---|
| None | .NET 10 | 51.5 M | 732.4 ns | 5,250 ns | 14,250 ns | 0 | 0 |
| None | .NET 11 | 52.0 M | 732.8 ns | 4,167 ns | 11,292 ns | 0 | 0 |
| 100 ms a save | .NET 10 | 52.1 M | 726.9 ns | 5,042 ns | 11,042 ns | 117 | 29,645 |
| 100 ms a save | .NET 11 | 50.8 M | 750.8 ns | 3,958 ns | 11,125 ns | 116 | 29,363 |
| At once | .NET 10 | 30.9 M | 1,252.1 ns | 7,417 ns | 115,833 ns | 3.38 M | 31.4 M |
| At once | .NET 11 | 29.2 M | 1,325.3 ns | 8,000 ns | 133,042 ns | 2.35 M | 31.0 M |

The design asked that a slow store and a fast one cost `Retain` the same, since no lock is held
during a save. They do not: the slow one costs what no store costs, and the fast one costs more
(section 4). Every topic was saved by the stop after each run: none was left.

## 6. An outage, the recovery, and a record that is refused

**Outage:** 60 s of retains and clears on distinct topics while every save fails.

| Commit | Runtime | Retains | Peak unsaved | Bound | Peak topic bytes | Calls | In the last 30 s | Allocated beside the producers | Peak managed memory |
|---|---|---|---|---|---|---|---|---|---|
| `c7f7f2e` | .NET 10 | 118.2 M | 8,256 | 20,512 | 115,584 | 6 | 1 | 28,080 B | 62.6 MB |
| `c7f7f2e` | .NET 11 | 118.1 M | 8,256 | 20,512 | 115,584 | 6 | 1 | 37,224 B | 62.3 MB |
| `b4542ad` | .NET 10 | 114.2 M | 8,256 | 20,512 | 115,584 | 6 | 1 | 28,240 B | 62.2 MB |
| `b4542ad` | .NET 11 | 114.5 M | 8,256 | 20,512 | 115,584 | 6 | 1 | 43,416 B | 62.4 MB |

The bound of 5.3 is a limit and was not reached: the workload's topics come and go within the
limit of 10,000 messages. The calls are within the design's two in 30 seconds.

**Recovery:** the outage, then the store is back while the producers go on; the backlog is the
topics that waited when it came back.

| Commit | Runtime | Backlog | Saved or changed again within | Oldest change waiting, before | After, 5 s | Drained once the producers stopped |
|---|---|---|---|---|---|---|
| `c7f7f2e` | .NET 10 | 8,256 | 0.98 s | 60,917 ms (median 60,460) | 6 ms | 0.00 s, 0 left |
| `c7f7f2e` | .NET 11 | 8,256 | 0.98 s | 60,916 ms (median 60,465) | 6 ms | 0.00 s, 0 left |
| `b4542ad` | .NET 10 | 8,256 | 0.96 s | 60,927 ms (median 60,479) | 5 ms | 0.00 s, 0 left |
| `b4542ad` | .NET 11 | 8,256 | 0.99 s | 61,006 ms (median 60,570) | 6 ms | 0.00 s, 0 left |

**A record that is refused:** 10,000 topics that change for 25 s, against a store that writes a
batch whole and refuses every batch with one of them in it, and against one that takes all.

| Commit | Runtime | Store | Saved a second, 25 s | Last 10 s | Refused topic alone at | Failed calls |
|---|---|---|---|---|---|---|
| `c7f7f2e` | .NET 10 | Takes all | 3.53 M | 3.54 M | | 0 |
| `c7f7f2e` | .NET 10 | Refuses one | 2.50 M | 3.67 M | 8.00 s | 13 |
| `c7f7f2e` | .NET 11 | Takes all | 3.43 M | 3.55 M | | 0 |
| `c7f7f2e` | .NET 11 | Refuses one | 2.67 M | 3.93 M | 8.00 s | 13 |
| `b4542ad` | .NET 10 | Takes all | 3.59 M | 3.72 M | | 0 |
| `b4542ad` | .NET 10 | Refuses one | 2.58 M | 3.75 M | 8.00 s | 13 |
| `b4542ad` | .NET 11 | Takes all | 3.47 M | 3.60 M | | 0 |
| `b4542ad` | .NET 11 | Refuses one | 2.79 M | 4.06 M | 8.00 s | 13 |

The 13 failed calls are the rounds that halved around the refused topic until it failed alone,
and its own tries once it was held back; from then on the others go at full speed. Each run ends with a stop whose
token is canceled already, which returns what is unsaved at that instant: 1, the refused topic,
in every run but the first on .NET 11 at `c7f7f2e`, which caught 5,784 topics of the last round
in flight.

## 7. Loading, and the memory of what waits

`RetainedLoadBenchmarks`, 10,000 records of 64 bytes from a store that holds them in an array,
after:

| Runtime | Mean | Gen0 | Gen1 | Gen2 | Allocated |
|---|---|---|---|---|---|
| .NET 10 | 5.976 ms | 773 | 625 | 297 | 4.03 MB |
| .NET 11 | 6.218 ms | 797 | 672 | 320 | 4.22 MB |

What a message that waits to be saved costs, from `TopicRouterCostTests` (heap growth of a router
with a store whose save is held, less that of one without a store doing the same retains, 10,000
topics, on .NET 10 and .NET 11, run with the suite): 51 to 52 bytes a message, within the 64 the
test allows; 138 to 140 bytes a removal besides its topic, within 160; and once the backlog is
saved, 0 to -2 bytes a topic, against 46 to 49 when the table keeps its arrays.

## 8. What it means

- A host that does not set a store pays nothing measurable.
- A host with a store pays nothing on the read path for a repeated message, and for a change pays
  what its storage's speed decides: nothing measurable while a save runs, about 80 ns when the
  store completes before the next change. A store that completes at once is the case where saving
  is cheap anyway; whether its cost to `Retain` is worth a change of the design (a writer that
  waits a moment for more before it ends, say) is the owner's call. The design chose a writer
  that never waits, so that no change is delayed to gather a batch.
- The outage, the recovery and the refused record behave as the design says, before and after the
  review's fix.
