using System.Runtime.InteropServices;
using MqttWire.Codec;

namespace MqttWire.Server.Internal;

/// <summary>
/// A message the host handed to <see cref="MqttWireConnection.TrySend(MqttTopic, ReadOnlyMemory{byte}, MqttQoS)"/>, kept until it has been written. The topic,
/// the payload and the properties are the host's memory (design 6.8 rule 2): they are referenced, never copied into a
/// pool and never changed. A waiting message is 40 bytes: the QoS, the retain flag and the Subscription Identifier
/// share one word, beside the four bytes of the lifetime's end.
/// </summary>
[StructLayout(LayoutKind.Auto)]
internal readonly record struct PendingDelivery
{
    /// <summary>
    /// Selects the QoS, in bits 0 and 1 of <see cref="_word"/>.
    /// </summary>
    private const uint QosMask = 0b11;

    /// <summary>
    /// The retain flag, bit 2 of <see cref="_word"/>.
    /// </summary>
    private const uint RetainFlag = 0b100;

    /// <summary>
    /// The position of the Subscription Identifier in <see cref="_word"/>: its 28 bits fill bits 4 to 31.
    /// </summary>
    private const int SubscriptionIdentifierShift = 4;

    /// <summary>
    /// The QoS, the retain flag and the Subscription Identifier in one word, so that a waiting message is no larger
    /// for the identifier.
    /// </summary>
    private readonly uint _word;

    /// <summary>
    /// Creates a message to keep until it has been written.
    /// </summary>
    /// <param name="topic">
    /// The topic of the message.
    /// </param>
    /// <param name="payload">
    /// The payload of the message.
    /// </param>
    /// <param name="qos">
    /// The QoS to deliver with, 0 to 2, already lowered to <see cref="MqttWireServerOptions.MaxQoS"/>.
    /// </param>
    /// <param name="retain">
    /// The retain flag the PUBLISH is written with.
    /// </param>
    /// <param name="expiresAtSecond">
    /// When the message's lifetime ends (<see cref="ExpiresAtSecond"/>); 0 for a message that does not expire.
    /// </param>
    /// <param name="properties">
    /// The properties the PUBLISH carries beside its lifetime and its Subscription Identifier.
    /// </param>
    /// <param name="subscriptionIdentifier">
    /// The Subscription Identifier the PUBLISH carries, from 1 to 268,435,455, which the caller has checked; 0 for
    /// none.
    /// </param>
    public PendingDelivery(MqttTopic topic, ReadOnlyMemory<byte> payload, MqttQoS qos, bool retain = false,
        uint expiresAtSecond = 0, MqttMessageProperties properties = default, uint subscriptionIdentifier = 0)
    {
        Topic = topic;
        Payload = payload;
        ExpiresAtSecond = expiresAtSecond;
        Properties = properties;
        _word = (uint)qos | (retain ? RetainFlag : 0) | (subscriptionIdentifier << SubscriptionIdentifierShift);
    }

    /// <summary>
    /// Gets the topic of the message.
    /// </summary>
    public MqttTopic Topic { get; }

    /// <summary>
    /// Gets the payload of the message.
    /// </summary>
    public ReadOnlyMemory<byte> Payload { get; }

    /// <summary>
    /// Gets the QoS to deliver with, already lowered to <see cref="MqttWireServerOptions.MaxQoS"/>.
    /// </summary>
    public MqttQoS QoS => (MqttQoS)(_word & QosMask);

    /// <summary>
    /// Gets a value indicating whether the PUBLISH is written with the retain flag, as the host gave it.
    /// </summary>
    public bool Retain => (_word & RetainFlag) != 0;

    /// <summary>
    /// Gets the Subscription Identifier the PUBLISH is written with, from 1 to 268,435,455; 0 for none. It is the
    /// one the message was first sent with for as long as the message is kept: a delivery of a resumed session is
    /// sent again with it, whatever the subscription has become since (MQTT 5, 3.8.4).
    /// </summary>
    public uint SubscriptionIdentifier => _word >> SubscriptionIdentifierShift;

    /// <summary>
    /// Gets when the message's lifetime ends, as a whole second of the server's clock counted from the server's
    /// start (<see cref="MqttWireServer.StartedAt"/>); 0 for a message that does not expire. A message that waits
    /// until that second is dropped instead of written. It is kept in whole seconds, which is what a Message Expiry
    /// Interval is counted in, so that it fits four bytes. The end is rounded down, so a message is never written
    /// after its time and can be dropped up to a second before it.
    /// </summary>
    public uint ExpiresAtSecond { get; }

    /// <summary>
    /// Gets the properties the PUBLISH carries beside its lifetime and its Subscription Identifier, the host's or
    /// the router's array, referenced and never pooled, as the payload is.
    /// </summary>
    public MqttMessageProperties Properties { get; }

    /// <summary>
    /// Gets the bytes the PUBLISH carries for the message's properties and its Subscription Identifier: the
    /// properties as they were encoded and, for a message that has an identifier, the two to five bytes of that
    /// property. The lifetime's five bytes are not in it. It is what the message's size and its charge both count,
    /// so that the two always agree; it never changes while the message is kept.
    /// </summary>
    public int PropertyBytes
    {
        get
        {
            uint identifier = SubscriptionIdentifier;
            return identifier == 0
                ? Properties.Length
                : Properties.Length + PropertyWriter.VariableByteIntegerSize((int)identifier);
        }
    }

    /// <summary>
    /// Gets what the message is charged against <see cref="MqttWireServerOptions.MaxOutgoingBytes"/> for as long as
    /// it is held: the UTF-8 bytes of its topic, the bytes of its payload and those of its properties and its
    /// Subscription Identifier (<see cref="PropertyBytes"/>). Never more than the limit for a message that was
    /// taken, so it fits an <see cref="int"/>.
    /// </summary>
    public int Charge => Topic.Utf8.Length + Payload.Length + PropertyBytes;
}
