using System.Runtime.InteropServices;

namespace MqttWire.Server;

/// <summary>
/// A retained message as a storage keeps it: what an <see cref="IMqttRetainedMessageStore"/> writes for a topic, and
/// gives back when the router loads. The default value holds no message: its topic is the default value, which no
/// store is handed and which a load refuses.
/// </summary>
[StructLayout(LayoutKind.Auto)]
public readonly struct MqttRetainedRecord
{
    /// <summary>
    /// Creates the record of a message.
    /// </summary>
    /// <param name="topic">
    /// The topic, as UTF-8 bytes; a store keys a record by them exactly.
    /// </param>
    /// <param name="payload">
    /// The payload, not empty. The record refers to it and does not copy it: the router copies what a store loads,
    /// and what it hands a store is its own copy, which never changes.
    /// </param>
    /// <param name="qos">
    /// The QoS the message was published with.
    /// </param>
    /// <param name="expiresAt">
    /// The moment the message's lifetime ends, kept as UTC; <see langword="null"/> for a message that does not
    /// expire.
    /// </param>
    /// <param name="properties">
    /// The properties a subscriber is sent with the message; the default value for none.
    /// </param>
    /// <exception cref="ArgumentException">
    /// <paramref name="topic"/> is the default value, which holds no topic; <paramref name="qos"/> is not 0, 1 or 2;
    /// or <paramref name="payload"/> is empty, which is not a message but the removal of one.
    /// </exception>
    public MqttRetainedRecord(MqttTopic topic, ReadOnlyMemory<byte> payload, MqttQoS qos,
        DateTimeOffset? expiresAt = null, MqttMessageProperties properties = default)
    {
        if (topic.IsDefault)
        {
            throw new ArgumentException("The topic is the default value, which holds no topic.", nameof(topic));
        }

        if (qos > MqttQoS.ExactlyOnce)
        {
            throw new ArgumentException("The QoS is not 0, 1 or 2.", nameof(qos));
        }

        if (payload.IsEmpty)
        {
            throw new ArgumentException("The payload is empty, which is the removal of a message.", nameof(payload));
        }

        Topic = topic;
        Payload = payload;
        QoS = qos;
        ExpiresAt = expiresAt?.ToUniversalTime();
        Properties = properties;
    }

    /// <summary>
    /// Creates what a change holds for the removal of a topic's message: the topic and no payload, which no caller
    /// can make.
    /// </summary>
    /// <param name="removed">
    /// The topic, which the caller checked.
    /// </param>
    internal MqttRetainedRecord(MqttTopic removed) => Topic = removed;

    /// <summary>
    /// Gets the topic.
    /// </summary>
    public MqttTopic Topic { get; }

    /// <summary>
    /// Gets the payload, which is not empty. In a change the router hands a store, it is the router's own copy and
    /// never changes; the store must not change it either.
    /// </summary>
    public ReadOnlyMemory<byte> Payload { get; }

    /// <summary>
    /// Gets the QoS the message was published with.
    /// </summary>
    public MqttQoS QoS { get; }

    /// <summary>
    /// Gets the moment the message's lifetime ends, as UTC; <see langword="null"/> for a message that does not expire.
    /// </summary>
    public DateTimeOffset? ExpiresAt { get; }

    /// <summary>
    /// Gets the properties a subscriber is sent with the message. A store keeps them as
    /// <see cref="MqttMessageProperties.Encoded"/> and makes them again with <see cref="MqttMessageProperties.TryDecode"/>.
    /// </summary>
    public MqttMessageProperties Properties { get; }
}
