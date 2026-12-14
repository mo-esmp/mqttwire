using System.Diagnostics;
using BenchmarkDotNet.Attributes;
using MqttWire.Server;

namespace MqttWire.Microbench;

/// <summary>
/// Measures what the senders that are short of room at the same moment pay for one relief of
/// <see cref="MqttWireServerOptions.MaxTotalOutgoingBytes"/> that evicts many connections (the design of the eviction
/// outside the relief lock). The shape is the first of <see cref="TotalLimitOverloadBenchmarks"/>: many connections,
/// each with a write held and one small message waiting, fill the server's total to its limit of 64 KiB, and one
/// message of 32 KiB has to evict half of them. Here the abort of an evicted connection's link takes time, 10
/// microseconds of spinning, as the system call of a socket's abort would, and three more threads send at that
/// moment, each 256 messages of one byte to 64 connections of its own whose writes are held too: every one of those
/// messages has to wait, so it needs room in the total, which has none, and asks for relief in its turn.
/// </summary>
/// <remarks>
/// BenchmarkDotNet's own columns are of the invocation as a whole, which lasts until every sender has finished, and
/// so for as long as the evicting sender's own link work: that work is the same before and after the change, and so
/// is that time. What the change is for is in the four columns the class adds
/// (<see cref="ReliefTimesColumnsAttribute"/>), measured inside each invocation and kept as medians over the
/// invocations that follow the warm-up. The class is not sealed because BenchmarkDotNet generates a class that
/// derives from it.
/// </remarks>
[MemoryDiagnoser]
[InvocationCount(1)]
[WarmupCount(Warmups)]
[IterationCount(Iterations)]
[ReliefTimesColumns]
public class TotalLimitReliefContentionBenchmarks
{
    /// <summary>
    /// The server's limit for one connection and for all together: 64 KiB, the least the options allow.
    /// </summary>
    private const int Limit = 65_536;

    /// <summary>
    /// The topic and payload of the message that asks for room: half the limit, so half the queues have to go.
    /// </summary>
    private const int AskedFor = Limit / 2;

    /// <summary>
    /// How many threads send small messages while the relief runs.
    /// </summary>
    private const int Waiters = 3;

    /// <summary>
    /// How many connections each of those threads sends to, each with a write held.
    /// </summary>
    private const int ConnectionsPerWaiter = 64;

    /// <summary>
    /// How many times each of those threads sends to each of its connections: few enough that none of them ever
    /// has as much waiting as a small queue, so that the relief never chooses one.
    /// </summary>
    private const int Rounds = 4;

    /// <summary>
    /// How many messages each of those threads sends in one invocation.
    /// </summary>
    private const int SendsPerWaiter = ConnectionsPerWaiter * Rounds;

    /// <summary>
    /// How many invocations BenchmarkDotNet warms up with.
    /// </summary>
    private const int Warmups = 5;

    /// <summary>
    /// How many invocations BenchmarkDotNet measures.
    /// </summary>
    private const int Iterations = 40;

    /// <summary>
    /// How many invocations BenchmarkDotNet makes of the benchmark with this job: one to compile it, the warm-up,
    /// those it measures, and one more to measure the allocations.
    /// </summary>
    private const int Invocations = 1 + Warmups + Iterations + 1;

    /// <summary>
    /// How long the abort of an evicted connection's link takes, in microseconds.
    /// </summary>
    private const int AbortMicroseconds = 10;

    /// <summary>
    /// The time each waiting sender's sends took in the invocation that just ran, in ticks of
    /// <see cref="Stopwatch"/>; each thread writes its own part.
    /// </summary>
    private readonly long[] _sendTicks = new long[Waiters * SendsPerWaiter];

    /// <summary>
    /// When each waiting sender's last send returned in the invocation that just ran, as a timestamp of
    /// <see cref="Stopwatch"/>.
    /// </summary>
    private readonly long[] _waiterDone = new long[Waiters];

    /// <summary>
    /// The evicting sender's time of every invocation so far, in ticks.
    /// </summary>
    private readonly List<long> _evictingSends = [];

    /// <summary>
    /// The time until the last waiting sender had finished, of every invocation so far, in ticks.
    /// </summary>
    private readonly List<long> _waitersDone = [];

    /// <summary>
    /// The 99th percentile of the waiting senders' sends of every invocation so far, in ticks.
    /// </summary>
    private readonly List<long> _waiterP99s = [];

    /// <summary>
    /// The slowest of the waiting senders' sends of every invocation so far, in ticks.
    /// </summary>
    private readonly List<long> _waiterMaxima = [];

    /// <summary>
    /// The topic of every message, one byte long, so that a message counts its payload and one byte more.
    /// </summary>
    private MqttTopic _topic;

    /// <summary>
    /// The payload of each small message, sized so that the queues fill the limit exactly; set in [GlobalSetup].
    /// </summary>
    private byte[] _small = null!;

    /// <summary>
    /// The payload of the message that asks for room; set in [GlobalSetup].
    /// </summary>
    private byte[] _large = null!;

    /// <summary>
    /// The one byte each waiting sender sends; set in [GlobalSetup].
    /// </summary>
    private byte[] _tiny = null!;

    /// <summary>
    /// The threads that send while the relief runs; set in [GlobalSetup].
    /// </summary>
    private Thread[] _threads = null!;

    /// <summary>
    /// What the evicting sender and the waiting ones start an invocation on together, and end it on; set in
    /// [GlobalSetup].
    /// </summary>
    private Barrier _round = null!;

    /// <summary>
    /// The server and its connections of the coming invocation; set in [IterationSetup], before each.
    /// </summary>
    private ServerConnections _server = null!;

    /// <summary>
    /// The links of the coming invocation's connections, every one with a write held. Set in [IterationSetup].
    /// </summary>
    private ServerConnections.DiscardingLink[] _links = null!;

    /// <summary>
    /// The connections the waiting senders send to, <see cref="ConnectionsPerWaiter"/> for each in turn; set in
    /// [IterationSetup].
    /// </summary>
    private MqttWireConnection[] _waiterConnections = null!;

    /// <summary>
    /// The connection the large message is sent to; set in [IterationSetup].
    /// </summary>
    private MqttWireConnection _sender = null!;

    /// <summary>
    /// When the barrier last let its threads go, as a timestamp of <see cref="Stopwatch"/>: at the start of an
    /// invocation, and again at its end.
    /// </summary>
    private long _releasedAt;

    /// <summary>
    /// When the senders of the invocation that just ran started together, as a timestamp of
    /// <see cref="Stopwatch"/>; read from <see cref="_releasedAt"/> by the evicting sender as it starts.
    /// </summary>
    private long _startedAt;

    /// <summary>
    /// How long the evicting sender's <c>TrySend</c> took in the invocation that just ran, in ticks.
    /// </summary>
    private long _evictingTicks;

    /// <summary>
    /// How many of the waiting senders' messages were not taken in the invocation that just ran; written by all of
    /// them.
    /// </summary>
    private int _refused;

    /// <summary>
    /// Whether the threads are to end at the next start; written before the barrier is signalled for it.
    /// </summary>
    private volatile bool _stopping;

    /// <summary>
    /// Gets or sets how many connections have a message waiting, and so how many small queues fill the limit; half of
    /// them are evicted.
    /// </summary>
    [Params(1_024, 4_096)]
    public int Queues { get; set; }

    /// <summary>
    /// Makes the payloads, the topic and the threads, and runs one invocation to check that every message is taken,
    /// since one that was not would pass for a fast one.
    /// </summary>
    /// <exception cref="InvalidOperationException">
    /// A message was not taken.
    /// </exception>
    [GlobalSetup]
    public void Setup()
    {
        _topic = MqttTopic.Create("t");
        _small = new byte[(Limit / Queues) - 1];
        _large = new byte[AskedFor - 1];
        _tiny = new byte[1];
        _round = new Barrier(Waiters + 1, _ => _releasedAt = Stopwatch.GetTimestamp());
        _threads = new Thread[Waiters];
        for (int i = 0; i < Waiters; i++)
        {
            int waiter = i;
            _threads[i] = new Thread(() => RunWaiter(waiter)) { IsBackground = true, Name = $"Waiter {i}" };
            _threads[i].Start();
        }

        Fill();
        Check(TrySend_EvictsHalfTheQueues_WhileOthersSend());
        Drain();
        _evictingSends.Clear();
        _waitersDone.Clear();
        _waiterP99s.Clear();
        _waiterMaxima.Clear();
    }

    /// <summary>
    /// Starts a server with the limit and connects the <see cref="Queues"/> connections, the sender and the waiting
    /// senders' connections, each with a write held, and a small message waiting on each of the first, so that the
    /// server's total is at its limit. The abort of each link then takes its time.
    /// </summary>
    /// <exception cref="InvalidOperationException">
    /// A message was not taken.
    /// </exception>
    [IterationSetup]
    public void Fill()
    {
        _server = new ServerConnections(static options =>
        {
            options.MaxOutgoingBytes = Limit;
            options.MaxTotalOutgoingBytes = Limit;
        });
        _links = new ServerConnections.DiscardingLink[Queues + 1 + (Waiters * ConnectionsPerWaiter)];
        _waiterConnections = new MqttWireConnection[Waiters * ConnectionsPerWaiter];
        for (int i = 0; i < Queues; i++)
        {
            Check(Connect($"q{i}", i).TrySend(_topic, _small, MqttQoS.AtMostOnce));
        }

        _sender = Connect("sender", Queues);
        for (int i = 0; i < _waiterConnections.Length; i++)
        {
            _waiterConnections[i] = Connect($"w{i}", Queues + 1 + i);
        }

        long abortTicks = Stopwatch.Frequency * AbortMicroseconds / 1_000_000;
        foreach (ServerConnections.DiscardingLink link in _links)
        {
            link.AbortTicks = abortTicks;
        }

        Volatile.Write(ref _refused, 0);
    }

    /// <summary>
    /// Sends the message that has to make room, while the three other threads send theirs: it evicts half the
    /// connections, then waits behind the sender's write. The invocation ends when every sender has finished.
    /// </summary>
    /// <returns>
    /// What <c>TrySend</c> answered: <see cref="MqttSendResult.Taken"/>.
    /// </returns>
    [Benchmark]
    public MqttSendResult TrySend_EvictsHalfTheQueues_WhileOthersSend()
    {
        _round.SignalAndWait();
        _startedAt = _releasedAt;
        long started = Stopwatch.GetTimestamp();
        MqttSendResult result = _sender.TrySend(_topic, _large, MqttQoS.AtMostOnce);
        _evictingTicks = Stopwatch.GetTimestamp() - started;
        _round.SignalAndWait();
        return result;
    }

    /// <summary>
    /// Keeps the times of the invocation that just ran, then releases every held write, so that the evicted
    /// connections end and the others write out what waits, and ends every connection.
    /// </summary>
    /// <exception cref="InvalidOperationException">
    /// A waiting sender's message was not taken.
    /// </exception>
    [IterationCleanup]
    public void Drain()
    {
        long started = _startedAt;
        Array.Sort(_sendTicks);
        _evictingSends.Add(_evictingTicks);
        _waitersDone.Add(_waiterDone.Max() - started);
        _waiterP99s.Add(_sendTicks[(_sendTicks.Length * 99 / 100) - 1]);
        _waiterMaxima.Add(_sendTicks[^1]);
        foreach (ServerConnections.DiscardingLink link in _links)
        {
            link.AbortTicks = 0;
            link.Release();
        }

        _server.Close();
        int refused = Volatile.Read(ref _refused);
        if (refused != 0)
        {
            throw new InvalidOperationException($"{refused} messages of the waiting senders were not taken.");
        }
    }

    /// <summary>
    /// Ends the threads and leaves the medians of the measured invocations where the program that started the run
    /// reads them (<see cref="ReliefTimes"/>), unless BenchmarkDotNet made another number of invocations than this
    /// job's (<see cref="Invocations"/>): the medians are then of no known window, and none is left.
    /// </summary>
    [GlobalCleanup]
    public void Cleanup()
    {
        _stopping = true;
        _round.SignalAndWait();
        foreach (Thread thread in _threads)
        {
            thread.Join();
        }

        _round.Dispose();
        if (_evictingSends.Count != Invocations)
        {
            // The medians would not be of the invocations the report says they are of: the columns then show "?".
            Console.WriteLine(
                $"// The relief times are not kept: {_evictingSends.Count} invocations ran, not {Invocations}.");
            return;
        }

        double[] nanoseconds = new double[ReliefTimes.Count];
        nanoseconds[ReliefTimes.EvictingSend] = MedianNanoseconds(_evictingSends);
        nanoseconds[ReliefTimes.WaitersDone] = MedianNanoseconds(_waitersDone);
        nanoseconds[ReliefTimes.WaiterP99] = MedianNanoseconds(_waiterP99s);
        nanoseconds[ReliefTimes.WaiterMax] = MedianNanoseconds(_waiterMaxima);
        ReliefTimes.Write(Queues, Environment.Version.Major, nanoseconds);
    }

    /// <summary>
    /// What one waiting sender's thread does: at every start it sends <see cref="Rounds"/> times one byte to each of
    /// its connections, timing each send, and then waits for the invocation's end.
    /// </summary>
    /// <param name="waiter">
    /// Which of the waiting senders this is, from 0.
    /// </param>
    private void RunWaiter(int waiter)
    {
        int firstConnection = waiter * ConnectionsPerWaiter;
        int firstSend = waiter * SendsPerWaiter;
        while (true)
        {
            _round.SignalAndWait();
            if (_stopping)
            {
                return;
            }

            int refused = 0;
            int send = firstSend;
            for (int round = 0; round < Rounds; round++)
            {
                for (int i = firstConnection; i < firstConnection + ConnectionsPerWaiter; i++)
                {
                    long before = Stopwatch.GetTimestamp();
                    MqttSendResult result = _waiterConnections[i].TrySend(_topic, _tiny, MqttQoS.AtMostOnce);
                    long after = Stopwatch.GetTimestamp();
                    _sendTicks[send++] = after - before;
                    refused += result == MqttSendResult.Taken ? 0 : 1;
                }
            }

            _waiterDone[waiter] = Stopwatch.GetTimestamp();
            Interlocked.Add(ref _refused, refused);
            _round.SignalAndWait();
        }
    }

    /// <summary>
    /// Connects a client and holds its first write with an empty message, so that what is sent to it next waits.
    /// </summary>
    /// <param name="clientId">
    /// The client id.
    /// </param>
    /// <param name="index">
    /// Where its link goes in <see cref="_links"/>.
    /// </param>
    /// <returns>
    /// The connection, its write held.
    /// </returns>
    /// <exception cref="InvalidOperationException">
    /// The connection was not admitted, or the message was not taken.
    /// </exception>
    private MqttWireConnection Connect(string clientId, int index)
    {
        MqttWireConnection connection = _server.Connect(clientId, out ServerConnections.DiscardingLink link);
        _links[index] = link;
        link.HoldNextWrite();
        Check(connection.TrySend(_topic, ReadOnlyMemory<byte>.Empty, MqttQoS.AtMostOnce));
        return connection;
    }

    /// <summary>
    /// Gets the median of the measured invocations, in nanoseconds: of exactly <see cref="Iterations"/> of them,
    /// those that follow the one invocation BenchmarkDotNet runs to compile the benchmark and the
    /// <see cref="Warmups"/> it warms up with. The invocation it runs afterwards to measure the allocations is left
    /// out, as the others are.
    /// </summary>
    /// <param name="ticks">
    /// The times of every invocation, in the order they ran: <see cref="Invocations"/> of them.
    /// </param>
    /// <returns>
    /// The median: the mean of the two in the middle, there being an even number.
    /// </returns>
    private static double MedianNanoseconds(List<long> ticks)
    {
        long[] measured = [.. ticks.GetRange(1 + Warmups, Iterations)];
        Array.Sort(measured);
        int middle = measured.Length / 2;
        double median = measured.Length % 2 == 1 ? measured[middle] : (measured[middle - 1] + measured[middle]) / 2.0;
        return median * 1_000_000_000 / Stopwatch.Frequency;
    }

    /// <summary>
    /// Throws unless a message was taken.
    /// </summary>
    /// <param name="result">
    /// What <c>TrySend</c> answered.
    /// </param>
    /// <exception cref="InvalidOperationException">
    /// It was not taken.
    /// </exception>
    private static void Check(MqttSendResult result)
    {
        if (result != MqttSendResult.Taken)
        {
            throw new InvalidOperationException($"A message was not taken: {result}.");
        }
    }
}
