using System.Runtime.InteropServices;

namespace MqttWire;

/// <summary>
/// The properties a publisher gives a message (MQTT 5, 3.3.2.3), beside its lifetime, which is passed apart. A
/// property left at its default is not sent: the default value sends none. The values are checked and encoded when
/// the call they are passed to returns, so every buffer they refer to may be reused at once.
/// </summary>
[StructLayout(LayoutKind.Auto)]
public readonly ref struct MqttPublishProperties
{
    /// <summary>
    /// Gets what the payload is, sent as the Payload Format Indicator unless it is
    /// <see cref="MqttPayloadFormat.Unspecified"/>. Any other value than the two named throws when it is passed.
    /// </summary>
    public MqttPayloadFormat PayloadFormat { get; init; }

    /// <summary>
    /// Gets the Content Type, such as a MIME type; <see langword="null"/>, the default, sends none, and an empty
    /// string sends an empty one. It must be a string MQTT can carry: no U+0000, no unpaired surrogate, at most
    /// 65,535 UTF-8 bytes.
    /// </summary>
    public string? ContentType { get; init; }

    /// <summary>
    /// Gets the topic the receiver is asked to answer on, the Response Topic; <see langword="null"/>, the default,
    /// sends none. It must be a topic name: not empty, without <c>+</c>, <c>#</c> or U+0000, without an unpaired
    /// surrogate and at most 65,535 UTF-8 bytes.
    /// </summary>
    public string? ResponseTopic { get; init; }

    /// <summary>
    /// Gets the Correlation Data, which ties an answer to its request; empty, the default, sends none. At most
    /// 65,535 bytes.
    /// </summary>
    public ReadOnlySpan<byte> CorrelationData { get; init; }

    /// <summary>
    /// Gets the user properties, sent in this order, repeated names included; empty, the default, sends none. Each
    /// name and value must be a string MQTT can carry.
    /// </summary>
    public ReadOnlySpan<MqttWireUserProperty> UserProperties { get; init; }
}
