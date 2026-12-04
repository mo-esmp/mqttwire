using MqttWire.Codec;

namespace MqttWire.Microbench;

/// <summary>
/// The packets more than one benchmark class reads, spelled once. Each property returns a view of data compiled
/// into the assembly, so reading one allocates nothing; a benchmark that needs an array copies it once, in setup.
/// </summary>
internal static class BenchPackets
{
    /// <summary>
    /// Gets a 26-byte CONNECT with a Receive Maximum property of 1,024 and a client id, user name and password.
    /// </summary>
    public static ReadOnlySpan<byte> Connect =>
    [
        0x10, 0x18, 0x00, 0x04, 0x4D, 0x51, 0x54, 0x54, 0x05, 0xC2, 0x00, 0x0F, 0x03, 0x21, 0x04, 0x00,
        0x00, 0x02, 0x63, 0x31, 0x00, 0x01, 0x75, 0x00, 0x01, 0x70,
    ];

    /// <summary>
    /// Gets a SUBSCRIBE with two topic filters, <c>a/+</c> at QoS 1 and <c>x</c> with the options byte 0x2D.
    /// </summary>
    public static ReadOnlySpan<byte> Subscribe =>
    [
        0x82, 0x0D, 0x00, 0x01, 0x00, 0x00, 0x03, 0x61, 0x2F, 0x2B, 0x01, 0x00, 0x01, 0x78, 0x2D,
    ];

    /// <summary>
    /// The user properties of <see cref="Properties"/>: a trace id and a tenant.
    /// </summary>
    private static readonly MqttWireUserProperty[] s_userProperties = [new("trace-id", "4bf92f3577b34da6"), new("tenant", "contoso")];

    /// <summary>
    /// Gets the properties the benchmarks "with properties" send: what a request carries, a Payload Format Indicator,
    /// a Content Type, a Response Topic, 16 bytes of Correlation Data and two user properties, 106 bytes encoded.
    /// </summary>
    public static MqttPublishProperties Properties => new()
    {
        PayloadFormat = MqttPayloadFormat.Utf8,
        ContentType = "application/json",
        ResponseTopic = "replies/client-1",
        CorrelationData = "request-00000042"u8,
        UserProperties = s_userProperties,
    };

    /// <summary>
    /// Encodes <see cref="Properties"/> as a PUBLISH carries them, without the length in front of them.
    /// </summary>
    /// <returns>
    /// A new array of the encoded properties.
    /// </returns>
    public static byte[] EncodeProperties()
    {
        MqttPublishProperties properties = Properties;
        byte[] encoded = new byte[(int)PublishPropertiesWriter.Measure(properties)];
        PublishPropertiesWriter.Write(encoded, properties);
        return encoded;
    }
}
