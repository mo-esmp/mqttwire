using BenchmarkDotNet.Attributes;
using MqttWire.Codec;
using MqttWire.Server;

namespace MqttWire.Microbench;

/// <summary>
/// Measures what reading and copying the properties of a message costs on the server: a reader of a value a host
/// keeps (<see cref="MqttMessageProperties"/>), behind many user properties, and the copy of what a client's publish
/// with a lifetime sends on. The class is not sealed because BenchmarkDotNet generates a class that derives from it.
/// </summary>
[MemoryDiagnoser]
public class MessagePropertiesBenchmarks
{
    /// <summary>
    /// The topic of the publish <see cref="CopyFromPublishWithLifetime"/> copies from.
    /// </summary>
    private static readonly byte[] s_topic = "a/b"u8.ToArray();

    /// <summary>
    /// The payload of that publish.
    /// </summary>
    private static readonly byte[] s_payload = "hi"u8.ToArray();

    /// <summary>
    /// A Payload Format Indicator, four bytes of Correlation Data and 128 short user properties behind them, as
    /// <see cref="MqttMessageProperties.Create"/> writes them.
    /// </summary>
    private MqttMessageProperties _manyUserProperties;

    /// <summary>
    /// The properties of a client's publish as the codec read them: a Message Expiry Interval and those of
    /// <see cref="BenchPackets.Properties"/>.
    /// </summary>
    private byte[] _publishProperties = [];

    /// <summary>
    /// Builds the values the benchmarks read and copy.
    /// </summary>
    [GlobalSetup]
    public void Setup()
    {
        MqttWireUserProperty[] userProperties = new MqttWireUserProperty[128];
        for (int i = 0; i < userProperties.Length; i++)
        {
            userProperties[i] = new MqttWireUserProperty("k" + i.ToString(System.Globalization.CultureInfo.InvariantCulture), "v");
        }

        _manyUserProperties = MqttMessageProperties.Create(new MqttPublishProperties
        {
            PayloadFormat = MqttPayloadFormat.Utf8,
            CorrelationData = [1, 2, 3, 4],
            UserProperties = userProperties,
        });
        _publishProperties = [0x02, 0x00, 0x00, 0x0E, 0x10, .. BenchPackets.EncodeProperties()];
    }

    /// <summary>
    /// Reads the Payload Format Indicator of a kept value, the first of its properties, with 128 user properties
    /// behind it.
    /// </summary>
    /// <returns>
    /// The format.
    /// </returns>
    [Benchmark]
    public MqttPayloadFormat ReadPayloadFormat() => _manyUserProperties.PayloadFormat;

    /// <summary>
    /// Reads the Correlation Data of a kept value, the second of its properties, with 128 user properties behind it.
    /// </summary>
    /// <returns>
    /// Its length.
    /// </returns>
    [Benchmark]
    public int ReadCorrelationData() => _manyUserProperties.CorrelationData.Length;

    /// <summary>
    /// Copies what a client's publish with a Message Expiry Interval sends on, as the router does for its first
    /// recipient: the block is measured without the interval and copied around it. The block is rebuilt from its
    /// bytes on each call, one walk, as the router's benchmark does, since it cannot be kept between calls.
    /// </summary>
    /// <returns>
    /// The length of the copy.
    /// </returns>
    [Benchmark]
    public int CopyFromPublishWithLifetime() =>
        MqttMessageProperties.CopyFrom(new MqttPublish(s_topic, s_payload, MqttQoS.AtMostOnce, retain: false,
            PropertyBlock.FromValidated(_publishProperties))).Length;
}
