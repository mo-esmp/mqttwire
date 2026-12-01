using BenchmarkDotNet.Attributes;
using MqttWire.Server;

namespace MqttWire.Microbench;

/// <summary>
/// Measures the retained messages of <see cref="MqttTopicRouter"/> with nobody subscribed: what
/// <see cref="MqttTopicRouter.Retain(in MqttPublish)"/> costs for a publish without the retain flag, for one that
/// repeats the message that is kept, and for one that changes it. The class is not sealed because BenchmarkDotNet
/// generates a class that derives from it.
/// </summary>
[MemoryDiagnoser]
public class RetainedBenchmarks
{
    /// <summary>
    /// The topic of every message, as the bytes of the packet.
    /// </summary>
    private static readonly byte[] s_topic = "state/benchmark"u8.ToArray();

    /// <summary>
    /// The router whose message is never changed.
    /// </summary>
    private readonly MqttTopicRouter _steady = new();

    /// <summary>
    /// The router whose message is changed by every call.
    /// </summary>
    private readonly MqttTopicRouter _changing = new();

    // Set in [GlobalSetup]: the two payloads that take turns.
    private byte[] _first = null!;

    // Set in [GlobalSetup]: see _first.
    private byte[] _second = null!;

    /// <summary>
    /// Which of the two payloads the next changing publish carries.
    /// </summary>
    private bool _turn;

    /// <summary>
    /// Gets or sets the length of the payload: a small state, and one of 4 KiB.
    /// </summary>
    [Params(16, 4096)]
    public int PayloadBytes { get; set; }

    /// <summary>
    /// Makes the two payloads and stores the first in both routers.
    /// </summary>
    [GlobalSetup]
    public void Setup()
    {
        _first = new byte[PayloadBytes];
        _second = new byte[PayloadBytes];
        Array.Fill(_second, (byte)1);
        if (_steady.Retain(new MqttPublish(s_topic, _first, MqttQoS.AtMostOnce, retain: true)) != MqttRetainResult.Stored
            || _changing.Retain(new MqttPublish(s_topic, _first, MqttQoS.AtMostOnce, retain: true)) != MqttRetainResult.Stored
            || Retain_WithoutTheFlag() != MqttRetainResult.NotRetained
            || Retain_Unchanged() != MqttRetainResult.Unchanged
            || Retain_Changed() != MqttRetainResult.Stored)
        {
            throw new InvalidOperationException("A retained publish did not do what its benchmark measures.");
        }
    }

    /// <summary>
    /// A publish without the retain flag, which a host may hand to the router like any other.
    /// </summary>
    /// <returns>
    /// The result, so the call is not optimized away.
    /// </returns>
    [Benchmark]
    public MqttRetainResult Retain_WithoutTheFlag() =>
        _steady.Retain(new MqttPublish(s_topic, _first, MqttQoS.AtMostOnce, retain: false));

    /// <summary>
    /// A retained publish that repeats the message that is kept: a lookup and a comparison of the bytes.
    /// </summary>
    /// <returns>
    /// The result.
    /// </returns>
    [Benchmark]
    public MqttRetainResult Retain_Unchanged() =>
        _steady.Retain(new MqttPublish(s_topic, _first, MqttQoS.AtMostOnce, retain: true));

    /// <summary>
    /// A retained publish that changes the message: the copy of the payload, the message's object and the lock.
    /// </summary>
    /// <returns>
    /// The result.
    /// </returns>
    [Benchmark]
    public MqttRetainResult Retain_Changed()
    {
        _turn = !_turn;
        return _changing.Retain(new MqttPublish(s_topic, _turn ? _second : _first, MqttQoS.AtMostOnce, retain: true));
    }
}
