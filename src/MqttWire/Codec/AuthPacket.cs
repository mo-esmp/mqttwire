using System.Runtime.InteropServices;

namespace MqttWire.Codec;

/// <summary>
/// A decoded AUTH packet: views over the bytes it was decoded from, so it is only valid while they are.
/// </summary>
[StructLayout(LayoutKind.Auto)]
internal readonly ref struct AuthPacket
{
    /// <summary>
    /// The reason code as sent; <see cref="MqttReasonCode.Success"/> when the packet has a remaining length of 0.
    /// Its value is not checked: which codes a side may send is for the reader of the packet to decide.
    /// </summary>
    public MqttReasonCode ReasonCode { get; init; }

    /// <summary>
    /// The Authentication Method as UTF-8 bytes. It is empty only when the packet has a remaining length of 0, or
    /// when the sender named a method of zero bytes.
    /// </summary>
    public ReadOnlySpan<byte> Method { get; init; }

    /// <summary>
    /// The Authentication Data; empty when the packet holds none.
    /// </summary>
    public ReadOnlySpan<byte> Data { get; init; }
}
