using BenchmarkDotNet.Attributes;

namespace MqttWire.Microbench;

/// <summary>
/// Measures the server's read path, the cost of a QoS 0 PUBLISH from the bytes the link hands the server to the call of
/// the host's handler, whose answer is at once and whose only work is to count: the framing, the decoding and the
/// bookkeeping of a received message, which nothing else in this project measures. Three shapes: a batch of 64 PUBLISH
/// packets fed to one connection in one feed, which the server reads in two reads of its 4,096-byte buffer; the same 64
/// packets in 64 feeds, each read on its own, as a connection that sends little at a time is read; and four threads
/// at once, each feeding the batch to 16 connections of its own, which would contend for whatever the server's read path
/// shares between connections. Each thread's feed runs the server's read inline (<see cref="FeedingLink"/>), so an
/// invocation has ended when the method returns. The class is not sealed because BenchmarkDotNet generates a class that
/// derives from it.
/// </summary>
[MemoryDiagnoser]
public class ReceivePublishBenchmarks
{
    /// <summary>
    /// The PUBLISH packets of a batch.
    /// </summary>
    private const int Batch = 64;

    /// <summary>
    /// The connections of the contended shape.
    /// </summary>
    private const int Connections = 64;

    /// <summary>
    /// The threads of the contended shape.
    /// </summary>
    private const int Threads = 4;

    /// <summary>
    /// How many times each thread of the contended shape feeds the batch to each of its connections in one
    /// invocation.
    /// </summary>
    private const int Rounds = 4;

    /// <summary>
    /// The topic of every PUBLISH, 23 bytes.
    /// </summary>
    private static readonly byte[] s_topic = "devices/benchmark/state"u8.ToArray();

    /// <summary>
    /// The length of one PUBLISH packet: the fixed header, the topic with its length, the empty properties and the
    /// 64-byte payload.
    /// </summary>
    private static readonly int s_packetLength = 2 + 2 + s_topic.Length + 1 + 64;

    /// <summary>
    /// The server and its connections; set in [GlobalSetup], before any benchmark runs, so it is never read as null.
    /// </summary>
    private ServerConnections _server = null!;

    /// <summary>
    /// The link of the connection the one-thread shapes feed; set in [GlobalSetup].
    /// </summary>
    private FeedingLink _link = null!;

    /// <summary>
    /// The links of the connections of the contended shape; set in [GlobalSetup].
    /// </summary>
    private FeedingLink[] _links = null!;

    /// <summary>
    /// <see cref="Batch"/> PUBLISH packets one after the other; set in [GlobalSetup].
    /// </summary>
    private byte[] _packets = null!;

    /// <summary>
    /// Gets or sets a value indicating whether a listener enables every instrument of the server's meter (the design
    /// of metrics, 9.2); without one the server has its meter and nobody listens.
    /// </summary>
    [Params(false, true)]
    public bool Listener { get; set; }

    /// <summary>
    /// Starts the server, with or without the listener, connects the connections and builds the packets; checks
    /// that the handler is given every message of each benchmark, since a server that dropped them would pass for a
    /// fast one.
    /// </summary>
    /// <exception cref="InvalidOperationException">
    /// The handler was given fewer messages than were fed.
    /// </exception>
    [GlobalSetup]
    public void Setup()
    {
        _packets = new byte[Batch * s_packetLength];
        for (int i = 0; i < Batch; i++)
        {
            Span<byte> packet = _packets.AsSpan(i * s_packetLength, s_packetLength);
            packet[0] = 0x30;
            packet[1] = (byte)(s_packetLength - 2);
            packet[2] = 0x00;
            packet[3] = (byte)s_topic.Length;
            s_topic.CopyTo(packet[4..]);

            // The properties are empty, and the payload that follows is 64 zero bytes.
            packet[4 + s_topic.Length] = 0x00;
        }

        _server = new ServerConnections(configure: null, Listener);
        _server.Connect("receiver", out _link);
        _links = new FeedingLink[Connections];
        for (int i = 0; i < Connections; i++)
        {
            _server.Connect($"contended-{i}", out _links[i]);
        }

        Check(Receive_PublishQoS0, Batch);
        Check(Receive_OnePublishPerRead, Batch);
        Check(ContendedReceive_PublishQoS0, Threads * Rounds * (Connections / Threads) * Batch);
    }

    /// <summary>
    /// Checks that every connection is still open and that the handler was given whole batches only, since a server
    /// that ended a connection or stopped delivering during the run would pass for a fast one; then ends every
    /// connection. The invocations count nothing themselves, so that their timed bodies hold only the feeds: a
    /// connection that is still open was given every byte fed to it, and the server hands the handler each PUBLISH it
    /// reads or ends the connection.
    /// </summary>
    /// <exception cref="InvalidOperationException">
    /// A connection ended during the run, or the handler was given a number that is not a whole number of batches.
    /// </exception>
    [GlobalCleanup]
    public void Cleanup()
    {
        long received = _server.PublishesReceived;
        int open = _server.Server.ConnectionCount;
        _server.Close();
        if (open != Connections + 1)
        {
            throw new InvalidOperationException($"{Connections + 1 - open} connections ended during the run.");
        }

        if (received == 0 || received % Batch != 0)
        {
            throw new InvalidOperationException($"The handler was given {received} messages, not whole batches of {Batch}.");
        }
    }

    /// <summary>
    /// Feeds the batch to one connection in one feed.
    /// </summary>
    [Benchmark(Baseline = true, OperationsPerInvoke = Batch)]
    public void Receive_PublishQoS0() => _link.Feed(_packets);

    /// <summary>
    /// Feeds the same packets to one connection one at a time.
    /// </summary>
    [Benchmark(OperationsPerInvoke = Batch)]
    public void Receive_OnePublishPerRead()
    {
        for (int i = 0; i < Batch; i++)
        {
            _link.Feed(_packets.AsMemory(i * s_packetLength, s_packetLength));
        }
    }

    /// <summary>
    /// Feeds from four threads at once, each <see cref="Rounds"/> times the batch to each of its 16 connections.
    /// <see cref="Parallel.For(int, int, ParallelOptions, Action{int})"/> allocates once for each invocation; divided
    /// by the 16,384 operations of an invocation, that shows as "-" in the allocated column.
    /// </summary>
    [Benchmark(OperationsPerInvoke = Threads * Rounds * (Connections / Threads) * Batch)]
    public void ContendedReceive_PublishQoS0()
    {
        Parallel.For(0, Threads, new ParallelOptions { MaxDegreeOfParallelism = Threads }, thread =>
        {
            int first = thread * (Connections / Threads);
            for (int round = 0; round < Rounds; round++)
            {
                for (int i = first; i < first + (Connections / Threads); i++)
                {
                    _links[i].Feed(_packets);
                }
            }
        });
    }

    /// <summary>
    /// Runs a benchmark once and throws unless the handler was given the messages it fed.
    /// </summary>
    /// <param name="benchmark">
    /// The benchmark.
    /// </param>
    /// <param name="expected">
    /// The messages it feeds.
    /// </param>
    /// <exception cref="InvalidOperationException">
    /// The handler was given a different number.
    /// </exception>
    private void Check(Action benchmark, int expected)
    {
        long before = _server.PublishesReceived;
        benchmark();
        long received = _server.PublishesReceived - before;
        if (received != expected)
        {
            throw new InvalidOperationException($"The handler was given {received} of {expected} messages.");
        }
    }
}
