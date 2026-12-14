using BenchmarkDotNet.Attributes;
using MqttWire.Server;

namespace MqttWire.Microbench;

/// <summary>
/// Measures the first send that needs the credit of many small queues. The 3,584 queues of 16 bytes reserve
/// 56 MiB of a 64 MiB total in chunks. A send of 8 MiB plus one byte needs relief only with credit enabled,
/// and fits without evicting anyone on either build. BenchmarkDotNet derives from this class.
/// </summary>
[MemoryDiagnoser]
[InvocationCount(1)]
public class TotalLimitReclaimBenchmarks
{
    /// <summary>
    /// The number of 16 KiB chunks that fit before the last eighth of the total.
    /// </summary>
    private const int Holders = 3_584;

    /// <summary>
    /// The one byte counted in addition to the payload of each message.
    /// </summary>
    private readonly MqttTopic _topic = MqttTopic.Create("t");

    /// <summary>
    /// Each small delivery counts 16 bytes.
    /// </summary>
    private readonly byte[] _small = new byte[15];

    /// <summary>
    /// The payload that fills the last eighth of the total by itself.
    /// </summary>
    private readonly byte[] _large = new byte[8 << 20];

    /// <summary>
    /// The holders followed by the sender, set in setup.
    /// </summary>
    private readonly MqttWireConnection[] _connections = new MqttWireConnection[Holders + 1];

    /// <summary>
    /// The links of those connections in the same order.
    /// </summary>
    private readonly ServerConnections.DiscardingLink[] _links = new ServerConnections.DiscardingLink[Holders + 1];

    /// <summary>
    /// The server shared by all iterations, set in setup.
    /// </summary>
    private ServerConnections _server = null!;

    /// <summary>
    /// Connects the clients once. Each iteration starts and ends with all queues empty.
    /// </summary>
    [GlobalSetup]
    public void Setup()
    {
        _server = new ServerConnections(static options =>
        {
            options.MaxTotalOutgoingBytes = 64 << 20;
            options.MaxOutgoingBytes = 16 << 20;
        });
        for (int i = 0; i < _connections.Length; i++)
        {
            _connections[i] = _server.Connect($"c{i}", out _links[i]);
        }
    }

    /// <summary>
    /// Holds the first write on each link and queues a small message on each holder.
    /// </summary>
    [IterationSetup]
    public void Fill()
    {
        for (int i = 0; i < _connections.Length; i++)
        {
            _links[i].HoldNextWrite();
            Check(_connections[i].TrySend(_topic, ReadOnlyMemory<byte>.Empty, MqttQoS.AtMostOnce));
            if (i < Holders)
            {
                Check(_connections[i].TrySend(_topic, _small, MqttQoS.AtMostOnce));
            }
        }
    }

    /// <summary>
    /// Queues the large message on the last connection while all the others still hold their credit.
    /// </summary>
    [Benchmark]
    public void TrySend_ReclaimsUnusedCredit() =>
        Check(_connections[Holders].TrySend(_topic, _large, MqttQoS.AtMostOnce));

    /// <summary>
    /// Checks that every connection survived, then drains the queues outside the measured send.
    /// </summary>
    [IterationCleanup]
    public void Drain()
    {
        for (int i = 0; i < _connections.Length; i++)
        {
            if (!_connections[i].IsConnected)
            {
                throw new InvalidOperationException("Reclaiming unused credit evicted a connection.");
            }

            _links[i].Release();
        }

        if (_server.Server.OutgoingBudget?.Total != 0)
        {
            throw new InvalidOperationException("The drained queues did not give back their credit.");
        }
    }

    /// <summary>
    /// Ends the connections after the last iteration.
    /// </summary>
    [GlobalCleanup]
    public void Cleanup() => _server.Close();

    /// <summary>
    /// Rejects a measurement in which the server did less work than expected.
    /// </summary>
    /// <param name="result">
    /// The result of the send.
    /// </param>
    private static void Check(MqttSendResult result)
    {
        if (result != MqttSendResult.Taken)
        {
            throw new InvalidOperationException($"A message was not taken: {result}.");
        }
    }
}
