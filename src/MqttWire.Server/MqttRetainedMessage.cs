using System.Runtime.InteropServices;
using MqttWire.Server.Internal;

namespace MqttWire.Server;

/// <summary>
/// A retained message as an <see cref="MqttTopicRouter"/> keeps it, handed out by
/// <see cref="MqttTopicRouter.Retain(in MqttPublish, out MqttRetainedMessage)"/> for a host that writes retained
/// messages to a storage of its own. Unlike the <see cref="MqttPublish"/> it was made from, every part of it stays
/// valid after the handler returns: the topic and the payload are the router's own copies. The default value holds
/// no message: its topic is empty.
/// </summary>
[StructLayout(LayoutKind.Auto)]
public readonly struct MqttRetainedMessage
{
    /// <summary>
    /// Creates the view of a message the router keeps.
    /// </summary>
    /// <param name="message">
    /// The message.
    /// </param>
    internal MqttRetainedMessage(RetainedMessage message)
    {
        Topic = message.Topic;
        Payload = message.Payload;
        QoS = message.QoS;
        MessageExpiryInterval = message.Lifetime;
        Properties = message.Properties;
    }

    /// <summary>
    /// Creates what is handed out for a message that was removed: its topic, and no payload.
    /// </summary>
    /// <param name="topic">
    /// The topic of the message that was removed.
    /// </param>
    internal MqttRetainedMessage(MqttTopic topic) => Topic = topic;

    /// <summary>
    /// Gets the topic of the message, which the router encoded once and keeps. Its
    /// <see cref="MqttTopic.Utf8"/> is empty in the default value.
    /// </summary>
    public MqttTopic Topic { get; }

    /// <summary>
    /// Gets the payload the router keeps: its own copy, which every subscriber the message is sent to shares. It
    /// never changes, and the host must not change it by other means. Empty for a message that was removed.
    /// </summary>
    public ReadOnlyMemory<byte> Payload { get; }

    /// <summary>
    /// Gets the QoS the message was published with. A subscriber is sent it at the lower of this and the QoS of its
    /// subscription.
    /// </summary>
    public MqttQoS QoS { get; }

    /// <summary>
    /// Gets the lifetime the message was stored with, counted from the moment it was stored, or
    /// <see langword="null"/> for a message that does not expire.
    /// </summary>
    public TimeSpan? MessageExpiryInterval { get; }

    /// <summary>
    /// Gets the properties the message is sent with: the router's own copy, which never changes. A host that writes
    /// retained messages to a storage of its own writes what their readers give, and at start makes them again with
    /// <see cref="MqttMessageProperties.Create"/> and hands them to
    /// <see cref="MqttTopicRouter.Retain(MqttTopic, ReadOnlySpan{byte}, MqttQoS, TimeSpan?, MqttMessageProperties)"/>.
    /// The default value, which holds none, for a message without properties and for one that was removed.
    /// </summary>
    public MqttMessageProperties Properties { get; }
}
