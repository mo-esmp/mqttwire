using System.Runtime.InteropServices;

namespace MqttWire.Client;

/// <summary>
/// A kept publish a resumed session sends again, as the client schedules it: its identifier, its size and its QoS,
/// without its bytes, which are copied from the session only when it is handed to the send path.
/// </summary>
/// <param name="PacketIdentifier">
/// The publish's packet identifier.
/// </param>
/// <param name="Length">
/// The encoded packet's length.
/// </param>
/// <param name="QoS">
/// The publish's QoS, 1 or 2.
/// </param>
[StructLayout(LayoutKind.Auto)]
internal readonly record struct KeptResend(ushort PacketIdentifier, int Length, MqttQoS QoS);
