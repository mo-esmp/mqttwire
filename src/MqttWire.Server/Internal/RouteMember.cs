using System.Runtime.InteropServices;

namespace MqttWire.Server.Internal;

/// <summary>
/// One subscriber of a topic, as <see cref="TopicRoute"/> keeps it: a slot of the array a publish walks with no lock
/// held. A mutable struct changed in place, 16 bytes.
/// </summary>
/// <remarks>
/// A slot is filled once: <see cref="QoS"/> and <see cref="EntryIndex"/> are written first and
/// <see cref="Connection"/> last, with a volatile write, so a reader that finds a connection finds its QoS. A slot is
/// emptied by clearing <see cref="Connection"/> alone and is never filled again; the members that are left move to
/// a new array instead. So no reader ever pairs one member's connection with another member's QoS.
/// </remarks>
[StructLayout(LayoutKind.Auto)]
internal struct RouteMember
{
    /// <summary>
    /// The subscribed connection; <see langword="null"/> in a slot that was never filled or whose member has left.
    /// Read by publishes with no lock held.
    /// </summary>
    public MqttWireConnection? Connection;

    /// <summary>
    /// Where the connection's own <see cref="ConnectionRoutes"/> keeps its entry for this topic, so that the entry
    /// is found without a search when the member moves to a new array. Read and written only under the router's
    /// lock.
    /// </summary>
    public int EntryIndex;

    /// <summary>
    /// The QoS the subscription was granted. Subscribing again replaces it in place: one byte, so a reader sees the
    /// old value or the new one.
    /// </summary>
    public MqttQoS QoS;
}
