using BenchmarkDotNet.Attributes;
using MqttWire.Server;

namespace MqttWire.Microbench;

/// <summary>
/// Measures what <see cref="MqttWireServerOptions.MaxTotalOutgoingBytes"/> costs the server's send path when it is set
/// and never reached, against the same server without it (the design of the limits across connections, 5.2): a message
/// that waits is counted in the server's total with one compare-exchange and taken out of it with an atomic add when it
/// leaves the queue; one written at once is not counted. Four shapes: a batch that waits behind a held write on one
/// connection; one message to each of 64 connections whose writes complete at once, from one thread; the same from four
/// threads at once, each to 16 connections of its own, which would contend for the one total if it counted them; and
/// four threads at once, each queueing batches behind held writes on 16 connections of its own, which do contend for
/// it. The limit, when set, is far above what the benchmarks hold. The class is not sealed because BenchmarkDotNet
/// generates a class that derives from it.
/// </summary>
[MemoryDiagnoser]
public class TotalLimitBenchmarks
{
    /// <summary>
    /// The messages of a batch behind a held write, whose waiting ones fit a queue the server's pool keeps.
    /// </summary>
    private const int Batch = 64;

    /// <summary>
    /// The connections a fan-out sends to.
    /// </summary>
    private const int FanOut = 64;

    /// <summary>
    /// The threads of the contended fan-out.
    /// </summary>
    private const int Threads = 4;

    /// <summary>
    /// How many times each thread of the contended fan-out sends to each of its connections in one invocation.
    /// </summary>
    private const int Rounds = 64;

    /// <summary>
    /// How many times each thread of the contended held shape holds and releases each of its connections in one
    /// invocation.
    /// </summary>
    private const int HeldRounds = 4;

    /// <summary>
    /// The payload of every message, 64 bytes.
    /// </summary>
    private readonly byte[] _payload = new byte[64];

    /// <summary>
    /// The server and its connections; set in [GlobalSetup], before any benchmark runs, so it is never read as null.
    /// </summary>
    private ServerConnections _server = null!;

    /// <summary>
    /// The connection whose write is held; set in [GlobalSetup].
    /// </summary>
    private MqttWireConnection _held = null!;

    /// <summary>
    /// The link of <see cref="_held"/>; set in [GlobalSetup].
    /// </summary>
    private ServerConnections.DiscardingLink _heldLink = null!;

    /// <summary>
    /// The connections of the fan-out, whose writes complete at once; set in [GlobalSetup].
    /// </summary>
    private MqttWireConnection[] _fanOut = null!;

    /// <summary>
    /// The links of <see cref="_fanOut"/>, which the contended held shape holds; set in [GlobalSetup].
    /// </summary>
    private ServerConnections.DiscardingLink[] _fanOutLinks = null!;

    /// <summary>
    /// The topic of every message.
    /// </summary>
    private MqttTopic _topic;

    /// <summary>
    /// Gets or sets a value indicating whether the server has <see cref="MqttWireServerOptions.MaxTotalOutgoingBytes"/>
    /// set, to 1 GiB.
    /// </summary>
    [Params(false, true)]
    public bool TotalLimit { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether a listener enables every instrument of the server's meter (the design
    /// of metrics, 9.2); without one the server has its meter and nobody listens.
    /// </summary>
    [Params(false, true)]
    public bool Listener { get; set; }

    /// <summary>
    /// Starts the server, with or without the limit and the listener, and connects the connections; checks that every message of each
    /// benchmark is taken, since one that was not would pass for a fast one.
    /// </summary>
    /// <exception cref="InvalidOperationException">
    /// A message was not taken.
    /// </exception>
    [GlobalSetup]
    public void Setup()
    {
        _topic = MqttTopic.Create("devices/benchmark/state");
        _server = new ServerConnections(
            TotalLimit ? static options => options.MaxTotalOutgoingBytes = 1L << 30 : null,
            Listener);
        _held = _server.Connect("held", out _heldLink);
        _fanOut = new MqttWireConnection[FanOut];
        _fanOutLinks = new ServerConnections.DiscardingLink[FanOut];
        for (int i = 0; i < FanOut; i++)
        {
            _fanOut[i] = _server.Connect($"fan-{i}", out _fanOutLinks[i]);
        }

        Check(Held_TrySend(), Batch);
        Check(FanOut_TrySend(), FanOut);
        Check(ContendedFanOut_TrySend(), Threads * Rounds * (FanOut / Threads));
        Check(ContendedHeld_TrySend(), Threads * HeldRounds * (FanOut / Threads) * Batch);
    }

    /// <summary>
    /// Ends every connection.
    /// </summary>
    [GlobalCleanup]
    public void Cleanup() => _server.Close();

    /// <summary>
    /// Sends a batch behind a held write, then releases it: each message is counted when it is taken and uncounted
    /// when written.
    /// </summary>
    /// <returns>
    /// The number of messages taken.
    /// </returns>
    [Benchmark(Baseline = true, OperationsPerInvoke = Batch)]
    public int Held_TrySend()
    {
        _heldLink.HoldNextWrite();
        int taken = 0;
        for (int i = 0; i < Batch; i++)
        {
            taken += _held.TrySend(_topic, _payload, MqttQoS.AtMostOnce) == MqttSendResult.Taken ? 1 : 0;
        }

        _heldLink.Release();
        return taken;
    }

    /// <summary>
    /// Sends one message to each connection of the fan-out from this thread; each is written at once.
    /// </summary>
    /// <returns>
    /// The number of messages taken.
    /// </returns>
    [Benchmark(OperationsPerInvoke = FanOut)]
    public int FanOut_TrySend()
    {
        int taken = 0;
        foreach (MqttWireConnection connection in _fanOut)
        {
            taken += connection.TrySend(_topic, _payload, MqttQoS.AtMostOnce) == MqttSendResult.Taken ? 1 : 0;
        }

        return taken;
    }

    /// <summary>
    /// Sends from four threads at once, each <see cref="Rounds"/> times to each of its 16 connections.
    /// </summary>
    /// <returns>
    /// The number of messages taken.
    /// </returns>
    [Benchmark(OperationsPerInvoke = Threads * Rounds * (FanOut / Threads))]
    public int ContendedFanOut_TrySend()
    {
        int taken = 0;
        Parallel.For(0, Threads, new ParallelOptions { MaxDegreeOfParallelism = Threads }, thread =>
        {
            int mine = 0;
            int first = thread * (FanOut / Threads);
            for (int round = 0; round < Rounds; round++)
            {
                for (int i = first; i < first + (FanOut / Threads); i++)
                {
                    mine += _fanOut[i].TrySend(_topic, _payload, MqttQoS.AtMostOnce) == MqttSendResult.Taken ? 1 : 0;
                }
            }

            Interlocked.Add(ref taken, mine);
        });
        return taken;
    }

    /// <summary>
    /// Sends from four threads at once, each to 16 connections of its own whose writes it holds: in each of
    /// <see cref="HeldRounds"/> rounds a thread holds the write of each of its connections, sends it a batch, the
    /// first message of which becomes the held write and the others wait, and then releases them all, which writes
    /// what waited on that thread. Every message that waits is counted in the server's one total when it is taken and
    /// uncounted when it leaves the queue, so with the limit set the four threads write the same counter.
    /// </summary>
    /// <returns>
    /// The number of messages taken.
    /// </returns>
    [Benchmark(OperationsPerInvoke = Threads * HeldRounds * (FanOut / Threads) * Batch)]
    public int ContendedHeld_TrySend()
    {
        int taken = 0;
        Parallel.For(0, Threads, new ParallelOptions { MaxDegreeOfParallelism = Threads }, thread =>
        {
            int mine = 0;
            int first = thread * (FanOut / Threads);
            int end = first + (FanOut / Threads);
            for (int round = 0; round < HeldRounds; round++)
            {
                for (int i = first; i < end; i++)
                {
                    MqttWireConnection connection = _fanOut[i];
                    _fanOutLinks[i].HoldNextWrite();
                    for (int message = 0; message < Batch; message++)
                    {
                        mine += connection.TrySend(_topic, _payload, MqttQoS.AtMostOnce) == MqttSendResult.Taken ? 1 : 0;
                    }
                }

                for (int i = first; i < end; i++)
                {
                    _fanOutLinks[i].Release();
                }
            }

            Interlocked.Add(ref taken, mine);
        });
        return taken;
    }

    /// <summary>
    /// Throws unless every message of a benchmark was taken.
    /// </summary>
    /// <param name="taken">
    /// The messages taken.
    /// </param>
    /// <param name="expected">
    /// The messages sent.
    /// </param>
    /// <exception cref="InvalidOperationException">
    /// Fewer were taken.
    /// </exception>
    private static void Check(int taken, int expected)
    {
        if (taken != expected)
        {
            throw new InvalidOperationException($"{taken} of {expected} messages were taken.");
        }
    }
}
