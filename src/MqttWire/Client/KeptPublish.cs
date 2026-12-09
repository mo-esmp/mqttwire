namespace MqttWire.Client;

/// <summary>
/// A QoS 1 or 2 PUBLISH a session keeps until its acknowledgement, encoded as it was written, to be sent again with
/// DUP set on the session's next connection.
/// </summary>
/// <param name="PacketIdentifier">
/// The publish's packet identifier.
/// </param>
/// <param name="Packet">
/// The buffer that holds the packet, rented from the shared pool, or, in a copy handed to a client, from the client's.
/// </param>
/// <param name="Length">
/// The packet's length in <paramref name="Packet"/>.
/// </param>
internal readonly record struct KeptPublish(ushort PacketIdentifier, byte[] Packet, int Length)
{
    /// <summary>
    /// Gets the QoS the packet was written with, from its first byte.
    /// </summary>
    public MqttQoS QoS => (MqttQoS)((Packet[0] >> 1) & 0x03);
}
