using System.Runtime.InteropServices;

namespace MqttWire.Server.Internal;

/// <summary>
/// A message the host handed to <see cref="MqttWireConnection.TrySend(MqttTopic, ReadOnlyMemory{byte}, MqttQoS)"/>, kept until it has been written. The topic,
/// the payload and the properties are the host's memory (design 6.8 rule 2): they are referenced, never copied into a
/// pool and never changed.
/// </summary>
/// <param name="Topic">
/// The topic of the message.
/// </param>
/// <param name="Payload">
/// The payload of the message.
/// </param>
/// <param name="QoS">
/// The QoS to deliver with, already lowered to <see cref="MqttWireServerOptions.MaxQoS"/>.
/// </param>
/// <param name="Retain">
/// The retain flag the PUBLISH is written with, as the host gave it. It lies beside <paramref name="QoS"/> in bytes
/// the value had spare, so a waiting message is no larger for it.
/// </param>
/// <param name="ExpiresAtSecond">
/// When the message's lifetime ends, as a whole second of the server's clock counted from the server's start
/// (<see cref="MqttWireServer.StartedAt"/>); 0 for a message that does not expire. A message that waits until that
/// second is dropped instead of written. It is kept in whole seconds, which is what a Message Expiry Interval is
/// counted in, so that it fits the four bytes the value still had spare. The end is rounded down, so a message is
/// never written after its time and can be dropped up to a second before it.
/// </param>
/// <param name="Properties">
/// The properties the PUBLISH carries beside its lifetime, the host's or the router's array, referenced and never
/// pooled, as the payload is. With them a waiting message is 40 bytes.
/// </param>
[StructLayout(LayoutKind.Auto)]
internal readonly record struct PendingDelivery(MqttTopic Topic, ReadOnlyMemory<byte> Payload, MqttQoS QoS,
    bool Retain = false, uint ExpiresAtSecond = 0, MqttMessageProperties Properties = default)
{
    /// <summary>
    /// Gets what the message is charged against <see cref="MqttWireServerOptions.MaxOutgoingBytes"/> for as long as
    /// it is held: the UTF-8 bytes of its topic, the bytes of its payload and those of its properties, all of which a
    /// held message keeps alive. Never more than the limit for a message that was taken, so it fits an
    /// <see cref="int"/>.
    /// </summary>
    public int Charge => Topic.Utf8.Length + Payload.Length + Properties.Length;
}
