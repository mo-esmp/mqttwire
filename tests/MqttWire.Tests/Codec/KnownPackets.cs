namespace MqttWire.Tests.Codec;

/// <summary>
/// Byte sequences of whole packets that the tests decode and expect the encoders to write.
/// </summary>
internal static class KnownPackets
{
    /// <summary>
    /// CONNECT with client id "c1", user name "u", password 0x70, keep-alive 15, clean start and a receive maximum
    /// of 1,024.
    /// </summary>
    public static readonly byte[] Connect = Hex.Parse("10 18 00 04 4D 51 54 54 05 C2 00 0F 03 21 04 00 00 02 63 31 00 01 75 00 01 70");

    /// <summary>
    /// The CONNECT of <see cref="Connect"/> with a Maximum Packet Size of 1,048,576 after the receive maximum: what
    /// the client sends with its default options.
    /// </summary>
    public static readonly byte[] ConnectWithMaximumPacketSize = Hex.Parse(
        "10 1D 00 04 4D 51 54 54 05 C2 00 0F 08 21 04 00 27 00 10 00 00 00 02 63 31 00 01 75 00 01 70");

    /// <summary>
    /// CONNECT with client id "c" and nothing else: no user name, no password, no Will, no properties.
    /// </summary>
    public static readonly byte[] ConnectMinimal = Hex.Parse("10 0E 00 04 4D 51 54 54 05 02 00 00 00 00 01 63");

    /// <summary>
    /// CONNECT with client id "c" and a Will with topic "w" and payload "x".
    /// </summary>
    public static readonly byte[] ConnectWithWill = Hex.Parse("10 15 00 04 4D 51 54 54 05 06 00 00 00 00 01 63 00 00 01 77 00 01 78");

    /// <summary>
    /// CONNACK with success, a receive maximum of 256 and subscription identifiers not available.
    /// </summary>
    public static readonly byte[] ConnAck = Hex.Parse("20 08 00 00 05 21 01 00 29 00");

    /// <summary>
    /// PUBLISH at QoS 0 with topic "t" and an empty payload.
    /// </summary>
    public static readonly byte[] PublishQoS0 = Hex.Parse("30 04 00 01 74 00");

    /// <summary>
    /// PUBLISH at QoS 1 with topic "a/b", packet identifier 10 and payload "hi".
    /// </summary>
    public static readonly byte[] PublishQoS1 = Hex.Parse("32 0A 00 03 61 2F 62 00 0A 00 68 69");

    /// <summary>
    /// PUBLISH with DUP, QoS 2 and retain, topic "t", packet identifier 1 and payload "x".
    /// </summary>
    public static readonly byte[] PublishQoS2 = Hex.Parse("3D 07 00 01 74 00 01 00 78");

    /// <summary>
    /// PUBACK for packet identifier 10 in the short form: success, no reason code.
    /// </summary>
    public static readonly byte[] PubAck = Hex.Parse("40 02 00 0A");

    /// <summary>
    /// PUBREC for packet identifier 10 refused with quota exceeded and no reason string.
    /// </summary>
    public static readonly byte[] PubRecRefused = Hex.Parse("50 03 00 0A 97");

    /// <summary>
    /// PUBREL for packet identifier 10 in the short form; its flags are 0b0010.
    /// </summary>
    public static readonly byte[] PubRel = Hex.Parse("62 02 00 0A");

    /// <summary>
    /// PUBCOMP for packet identifier 10 with packet identifier not found.
    /// </summary>
    public static readonly byte[] PubCompNotFound = Hex.Parse("70 03 00 0A 92");

    /// <summary>
    /// PUBACK for packet identifier 10 with quota exceeded and the reason string "x".
    /// </summary>
    public static readonly byte[] PubAckWithReason = Hex.Parse("40 08 00 0A 97 04 1F 00 01 78");

    /// <summary>
    /// PINGREQ.
    /// </summary>
    public static readonly byte[] PingReq = Hex.Parse("C0 00");

    /// <summary>
    /// PINGRESP.
    /// </summary>
    public static readonly byte[] PingResp = Hex.Parse("D0 00");

    /// <summary>
    /// DISCONNECT in the short form: normal disconnection, no reason code.
    /// </summary>
    public static readonly byte[] Disconnect = Hex.Parse("E0 00");

    /// <summary>
    /// DISCONNECT with the session taken over and nothing else.
    /// </summary>
    public static readonly byte[] DisconnectTakenOver = Hex.Parse("E0 01 8E");

    /// <summary>
    /// DISCONNECT with the session taken over and the reason string "x".
    /// </summary>
    public static readonly byte[] DisconnectWithReason = Hex.Parse("E0 06 8E 04 1F 00 01 78");

    /// <summary>
    /// AUTH in the short form: success, no reason code and no property.
    /// </summary>
    public static readonly byte[] Auth = Hex.Parse("F0 00");

    /// <summary>
    /// AUTH that continues authentication with the method "m" and the data 01 02.
    /// </summary>
    public static readonly byte[] AuthContinue = Hex.Parse("F0 0B 18 09 15 00 01 6D 16 00 02 01 02");

    /// <summary>
    /// AUTH that continues authentication with the method "m" and no data.
    /// </summary>
    public static readonly byte[] AuthContinueWithoutData = Hex.Parse("F0 06 18 04 15 00 01 6D");

    /// <summary>
    /// AUTH that starts re-authentication with the method "m".
    /// </summary>
    public static readonly byte[] AuthReAuthenticate = Hex.Parse("F0 06 19 04 15 00 01 6D");

    /// <summary>
    /// AUTH with success in the full form, naming the method "m".
    /// </summary>
    public static readonly byte[] AuthSuccess = Hex.Parse("F0 06 00 04 15 00 01 6D");

    /// <summary>
    /// The CONNECT of <see cref="Connect"/> with the Authentication Method "m" and the Authentication Data 01 02
    /// behind its Receive Maximum.
    /// </summary>
    public static readonly byte[] ConnectWithAuthentication = Hex.Parse(
        "10 21 00 04 4D 51 54 54 05 C2 00 0F 0C 21 04 00 15 00 01 6D 16 00 02 01 02 00 02 63 31 00 01 75 00 01 70");

    /// <summary>
    /// The CONNACK of <see cref="ConnAck"/> with the Authentication Method "m" and the Authentication Data 01 02
    /// behind its other properties.
    /// </summary>
    public static readonly byte[] ConnAckWithAuthentication = Hex.Parse("20 11 00 00 0E 21 01 00 29 00 15 00 01 6D 16 00 02 01 02");

    /// <summary>
    /// SUBSCRIBE with packet identifier 1 and the one filter "a/+" at QoS 1, no other option.
    /// </summary>
    public static readonly byte[] Subscribe = Hex.Parse("82 09 00 01 00 00 03 61 2F 2B 01");

    /// <summary>
    /// SUBSCRIBE with packet identifier 1 and two filters: "a/+" at QoS 1, then "x" with options 0x2D (QoS 1, No
    /// Local, Retain As Published, Retain Handling 2).
    /// </summary>
    public static readonly byte[] SubscribeTwo = Hex.Parse("82 0D 00 01 00 00 03 61 2F 2B 01 00 01 78 2D");

    /// <summary>
    /// SUBACK for packet identifier 1 granting QoS 1.
    /// </summary>
    public static readonly byte[] SubAck = Hex.Parse("90 04 00 01 00 01");

    /// <summary>
    /// UNSUBSCRIBE with packet identifier 2 and the one filter "a/+".
    /// </summary>
    public static readonly byte[] Unsubscribe = Hex.Parse("A2 08 00 02 00 00 03 61 2F 2B");

    /// <summary>
    /// UNSUBACK for packet identifier 2 with success.
    /// </summary>
    public static readonly byte[] UnsubAck = Hex.Parse("B0 04 00 02 00 00");

    /// <summary>
    /// PUBLISH at QoS 1 with topic "a/b", packet identifier 10 and a payload of 128 bytes "x", so its remaining
    /// length, 136, takes two bytes (88 01).
    /// </summary>
    public static readonly byte[] PublishTwoByteLength = [.. Hex.Parse("32 88 01 00 03 61 2F 62 00 0A 00"), .. Enumerable.Repeat((byte)'x', 128)];
}
