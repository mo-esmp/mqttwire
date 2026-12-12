using System.Runtime.InteropServices;
using MqttWire.Codec;

namespace MqttWire;

/// <summary>
/// What a client asks for one topic filter of a SUBSCRIBE: the QoS and the three options of MQTT 5, 3.8.3.1, and
/// the Subscription Identifier of its SUBSCRIBE (MQTT 5, 3.8.2.1.2), which is the same for every filter of the
/// packet. The default value is a plain subscription: QoS 0, no option, retained messages sent at the subscribe,
/// and no identifier.
/// </summary>
[StructLayout(LayoutKind.Auto)]
public readonly struct MqttSubscribeOptions
{
    /// <summary>
    /// The position of the Subscription Identifier in <see cref="SubscriptionWord"/>, above the four bits of the
    /// options.
    /// </summary>
    internal const int SubscriptionIdentifierShift = 4;

    /// <summary>
    /// Selects the options of <see cref="SubscriptionWord"/>: the QoS, No Local and Retain As Published.
    /// </summary>
    internal const uint SubscriptionOptionsMask = 0b1111;

    /// <summary>
    /// The Subscription Identifier, from 1 to 268,435,455; 0 for none.
    /// </summary>
    private readonly uint _subscriptionIdentifier;

    /// <summary>
    /// The options as the byte a SUBSCRIBE carries them in: the QoS in bits 0 and 1, No Local in bit 2, Retain As
    /// Published in bit 3 and the Retain Handling in bits 4 and 5.
    /// </summary>
    private readonly byte _value;

    /// <summary>
    /// Creates the options of a subscription.
    /// </summary>
    /// <param name="qos">
    /// The highest QoS the subscriber takes messages at.
    /// </param>
    /// <param name="noLocal">
    /// Whether the subscriber does not want its own publishes back.
    /// </param>
    /// <param name="retainAsPublished">
    /// Whether a message forwarded to the subscriber keeps the retain flag it was published with.
    /// </param>
    /// <param name="retainHandling">
    /// When the retained message of the topic is sent to the subscriber.
    /// </param>
    /// <param name="subscriptionIdentifier">
    /// The Subscription Identifier the client gave the subscription, from 1 to 268,435,455; or 0, the default, for
    /// none.
    /// </param>
    /// <exception cref="ArgumentOutOfRangeException">
    /// <paramref name="qos"/> is not 0, 1 or 2, <paramref name="retainHandling"/> is not one of its three values,
    /// or <paramref name="subscriptionIdentifier"/> is above 268,435,455, the largest MQTT can carry (the caller's
    /// bug).
    /// </exception>
    public MqttSubscribeOptions(MqttQoS qos, bool noLocal = false, bool retainAsPublished = false,
        MqttRetainHandling retainHandling = MqttRetainHandling.SendOnSubscribe, uint subscriptionIdentifier = 0)
    {
        if (qos > MqttQoS.ExactlyOnce)
        {
            throw new ArgumentOutOfRangeException(paramName: nameof(qos), actualValue: qos,
                message: "A subscription asks for QoS 0, 1 or 2.");
        }

        if (retainHandling > MqttRetainHandling.DoNotSend)
        {
            throw new ArgumentOutOfRangeException(paramName: nameof(retainHandling), actualValue: retainHandling,
                message: "The Retain Handling of a subscription is 0, 1 or 2.");
        }

        ArgumentOutOfRangeException.ThrowIfGreaterThan(subscriptionIdentifier, (uint)VariableByteInteger.MaxValue);

        _subscriptionIdentifier = subscriptionIdentifier;
        _value = (byte)((byte)qos
            | (noLocal ? SubscribeCodec.NoLocalFlag : 0)
            | (retainAsPublished ? SubscribeCodec.RetainAsPublishedFlag : 0)
            | ((byte)retainHandling << SubscribeCodec.RetainHandlingShift));
    }

    /// <summary>
    /// Gets the highest QoS the subscriber takes messages at.
    /// </summary>
    public MqttQoS QoS => (MqttQoS)(_value & SubscribeCodec.QosMask);

    /// <summary>
    /// Gets what a subscription keeps of the options for as long as it lasts, in one byte: the QoS in bits 0 and 1,
    /// No Local in bit 2 and Retain As Published in bit 3, as they lie in the byte of a SUBSCRIBE. The Retain
    /// Handling is not in it: it matters only at the moment of the subscribe.
    /// </summary>
    internal byte SubscriptionBits =>
        (byte)(_value & (SubscribeCodec.QosMask | SubscribeCodec.NoLocalFlag | SubscribeCodec.RetainAsPublishedFlag));

    /// <summary>
    /// Gets what a subscription keeps for as long as it lasts, in one word that is read and replaced in one step:
    /// <see cref="SubscriptionBits"/> in bits 0 to 3 and the Subscription Identifier in bits 4 to 31, which its 28
    /// bits fill exactly. A word whose upper 28 bits are 0 has no identifier.
    /// </summary>
    internal uint SubscriptionWord => SubscriptionBits | (_subscriptionIdentifier << SubscriptionIdentifierShift);

    /// <summary>
    /// Gets the Subscription Identifier the client gave the subscription in its SUBSCRIBE, from 1 to 268,435,455;
    /// or 0 when it gave none. A server that announced
    /// <c>MqttWireServerOptions.SubscriptionIdentifiers</c> puts it on every message the subscription delivers
    /// (MQTT-3.3.4-3); a server that did not never shows a host one, since it closes a connection whose SUBSCRIBE
    /// carries one.
    /// </summary>
    public uint SubscriptionIdentifier => _subscriptionIdentifier;

    /// <summary>
    /// Gets a value indicating whether the subscriber does not want its own publishes back: a message is not
    /// forwarded to the connection of the client that published it (MQTT-3.8.3-3).
    /// </summary>
    public bool NoLocal => (_value & SubscribeCodec.NoLocalFlag) != 0;

    /// <summary>
    /// Gets a value indicating whether a message forwarded to the subscriber keeps the retain flag it was published
    /// with; otherwise it is forwarded with the flag 0 (MQTT-3.3.1-12, MQTT-3.3.1-13).
    /// </summary>
    public bool RetainAsPublished => (_value & SubscribeCodec.RetainAsPublishedFlag) != 0;

    /// <summary>
    /// Gets when the retained message of the topic is sent to the subscriber.
    /// </summary>
    public MqttRetainHandling RetainHandling =>
        (MqttRetainHandling)((_value >> SubscribeCodec.RetainHandlingShift) & SubscribeCodec.RetainHandlingMask);

    /// <summary>
    /// Gives the same options at another QoS, for a host that grants less than the client asked for.
    /// </summary>
    /// <param name="qos">
    /// The QoS.
    /// </param>
    /// <returns>
    /// The options with <paramref name="qos"/> in place of <see cref="QoS"/>, the Subscription Identifier kept;
    /// this value is not changed.
    /// </returns>
    /// <exception cref="ArgumentOutOfRangeException">
    /// <paramref name="qos"/> is not 0, 1 or 2 (the caller's bug).
    /// </exception>
    public MqttSubscribeOptions WithQoS(MqttQoS qos) =>
        new(qos, NoLocal, RetainAsPublished, RetainHandling, _subscriptionIdentifier);
}
