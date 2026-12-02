using System.Runtime.InteropServices;
using MqttWire.Codec;

namespace MqttWire;

/// <summary>
/// What a client asks for one topic filter of a SUBSCRIBE: the QoS and the three options of MQTT 5, 3.8.3.1. The
/// default value is a plain subscription: QoS 0, no option, and retained messages sent at the subscribe.
/// </summary>
[StructLayout(LayoutKind.Auto)]
public readonly struct MqttSubscribeOptions
{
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
    /// <exception cref="ArgumentOutOfRangeException">
    /// <paramref name="qos"/> is not 0, 1 or 2, or <paramref name="retainHandling"/> is not one of its three values
    /// (the caller's bug).
    /// </exception>
    public MqttSubscribeOptions(MqttQoS qos, bool noLocal = false, bool retainAsPublished = false,
        MqttRetainHandling retainHandling = MqttRetainHandling.SendOnSubscribe)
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
    /// The options with <paramref name="qos"/> in place of <see cref="QoS"/>; this value is not changed.
    /// </returns>
    /// <exception cref="ArgumentOutOfRangeException">
    /// <paramref name="qos"/> is not 0, 1 or 2 (the caller's bug).
    /// </exception>
    public MqttSubscribeOptions WithQoS(MqttQoS qos) => new(qos, NoLocal, RetainAsPublished, RetainHandling);
}
