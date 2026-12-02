using System.Runtime.InteropServices;
using System.Text;
using MqttWire.Codec;

namespace MqttWire;

/// <summary>
/// A received message: a view over the packet's buffer, valid only while the handler that received it runs.
/// </summary>
[StructLayout(LayoutKind.Auto)]
public readonly ref struct MqttPublish
{
    /// <summary>
    /// The properties of the PUBLISH the message was read from; empty for a message that was made without one.
    /// </summary>
    private readonly PropertyBlock _properties;

    /// <summary>
    /// Creates a view of a message that has no properties.
    /// </summary>
    /// <param name="topic">
    /// The topic, as validated UTF-8.
    /// </param>
    /// <param name="payload">
    /// The payload.
    /// </param>
    /// <param name="qos">
    /// The QoS of the message.
    /// </param>
    /// <param name="retain">
    /// Whether the message is retained.
    /// </param>
    internal MqttPublish(ReadOnlySpan<byte> topic, ReadOnlySpan<byte> payload, MqttQoS qos, bool retain)
        : this(topic, payload, qos, retain, properties: default)
    {
    }

    /// <summary>
    /// Creates a view of a message that was read from a PUBLISH.
    /// </summary>
    /// <param name="topic">
    /// The topic, as validated UTF-8.
    /// </param>
    /// <param name="payload">
    /// The payload.
    /// </param>
    /// <param name="qos">
    /// The QoS of the message.
    /// </param>
    /// <param name="retain">
    /// Whether the message is retained.
    /// </param>
    /// <param name="properties">
    /// The properties of the PUBLISH, as the codec validated them: a view of the packet, like the topic. Nothing is
    /// read from them until a member asks.
    /// </param>
    internal MqttPublish(ReadOnlySpan<byte> topic, ReadOnlySpan<byte> payload, MqttQoS qos, bool retain,
        PropertyBlock properties)
    {
        Topic = topic;
        Payload = payload;
        QoS = qos;
        Retain = retain;
        _properties = properties;
    }

    /// <summary>
    /// Gets the topic as UTF-8 bytes.
    /// </summary>
    public ReadOnlySpan<byte> Topic { get; }

    /// <summary>
    /// Gets the payload.
    /// </summary>
    public ReadOnlySpan<byte> Payload { get; }

    /// <summary>
    /// Gets the QoS the message was delivered with.
    /// </summary>
    public MqttQoS QoS { get; }

    /// <summary>
    /// Gets a value indicating whether the message is retained.
    /// </summary>
    public bool Retain { get; }

    /// <summary>
    /// Gets the lifetime the publisher gave the message, its Message Expiry Interval (MQTT 5, 3.3.2.3.3), or
    /// <see langword="null"/> when the PUBLISH carries none, which means that the message does not expire. It is read
    /// from the packet when it is asked for, and allocates nothing.
    /// </summary>
    public TimeSpan? MessageExpiryInterval =>
        _properties.TryGetInteger(PropertyId.MessageExpiryInterval, out uint seconds)
            ? TimeSpan.FromSeconds((long)seconds)
            : null;

    /// <summary>
    /// Gets the topic as a string. Allocates; prefer <see cref="Topic"/> on hot paths.
    /// </summary>
    /// <returns>
    /// The topic.
    /// </returns>
    public string GetTopic() => Encoding.UTF8.GetString(bytes: Topic);
}
