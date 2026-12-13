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
    /// Gets what the publisher says the payload is, its Payload Format Indicator (MQTT 5, 3.3.2.3.2);
    /// <see cref="MqttPayloadFormat.Unspecified"/> when the PUBLISH carries none. MqttWire does not check that a
    /// payload said to be UTF-8 is.
    /// </summary>
    public MqttPayloadFormat PayloadFormat => _properties.PayloadFormat;

    /// <summary>
    /// Gets the Content Type as UTF-8 bytes (MQTT 5, 3.3.2.3.9); empty when the PUBLISH carries none, and also when
    /// it carries an empty one, which <see cref="GetContentType"/> tells apart.
    /// </summary>
    public ReadOnlySpan<byte> ContentType => _properties.GetBytes(PropertyId.ContentType);

    /// <summary>
    /// Gets the Response Topic as UTF-8 bytes (MQTT 5, 3.3.2.3.5), the topic an answer is asked for on; empty when
    /// the PUBLISH carries none. The decoder refused one that is empty or holds a wildcard.
    /// </summary>
    public ReadOnlySpan<byte> ResponseTopic => _properties.GetBytes(PropertyId.ResponseTopic);

    /// <summary>
    /// Gets the Correlation Data (MQTT 5, 3.3.2.3.6), which ties an answer to its request; empty when the PUBLISH
    /// carries none, and also when it carries zero bytes of it.
    /// </summary>
    public ReadOnlySpan<byte> CorrelationData => _properties.GetBytes(PropertyId.CorrelationData);

    /// <summary>
    /// Gets the user properties in the order they were sent, repeated names included (MQTT 5, 3.3.2.3.7). A
    /// PUBLISH without one yields nothing, and is not walked.
    /// </summary>
    public MqttUserPropertyEnumerator UserProperties => new(_properties.UserProperties);

    /// <summary>
    /// Gets the subscription identifiers of the message in the order they were sent (MQTT 5, 3.3.2.3.8): for a
    /// client, the identifier of each of its subscriptions the server sent the message for, by which it finds the
    /// subscription without matching the topic against its filters again. A server that sends one copy for
    /// several matching subscriptions puts all their identifiers on it, so the same value can come more than once;
    /// a server that sends a copy for each puts one on each. A PUBLISH without one yields nothing, and is not
    /// walked. It is always empty for a server's host: a client must not send one (MQTT-3.3.4-6), and the server
    /// closes the connection of one that does.
    /// </summary>
    public MqttSubscriptionIdentifierEnumerator SubscriptionIdentifiers => new(_properties.SubscriptionIdentifiers);

    /// <summary>
    /// Gets the properties of the PUBLISH as the codec validated them, for a copy that outlives the message.
    /// </summary>
    internal PropertyBlock Properties => _properties;

    /// <summary>
    /// Gets the topic as a string. Allocates; prefer <see cref="Topic"/> on hot paths.
    /// </summary>
    /// <returns>
    /// The topic.
    /// </returns>
    public string GetTopic() => Encoding.UTF8.GetString(bytes: Topic);

    /// <summary>
    /// Gets the Content Type as a string. Allocates; prefer <see cref="ContentType"/> on hot paths.
    /// </summary>
    /// <returns>
    /// The Content Type; <see langword="null"/> when the PUBLISH carries none, and an empty string for an empty one.
    /// </returns>
    public string? GetContentType() => _properties.GetString(PropertyId.ContentType);

    /// <summary>
    /// Gets the Response Topic as a string. Allocates; prefer <see cref="ResponseTopic"/> on hot paths.
    /// </summary>
    /// <returns>
    /// The Response Topic; <see langword="null"/> when the PUBLISH carries none.
    /// </returns>
    public string? GetResponseTopic() => _properties.GetString(PropertyId.ResponseTopic);
}
