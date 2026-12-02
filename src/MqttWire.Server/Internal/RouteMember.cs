using System.Runtime.InteropServices;

namespace MqttWire.Server.Internal;

/// <summary>
/// One subscriber of a topic, as <see cref="TopicRoute"/> keeps it: a slot of the array a publish walks with no lock
/// held. A mutable struct changed in place, 16 bytes.
/// </summary>
/// <remarks>
/// <para>
/// A slot is filled once, and only then counted in its array's header, with a volatile write: a reader walks the
/// slots the header counts, so every slot it reads is whole. A slot is emptied by clearing <see cref="Connection"/>
/// alone and is never filled again; the members that are left move to a new array instead. So no reader ever
/// pairs one member's connection with another member's options.
/// </para>
/// <para>
/// The first slot of an array is its header and holds no member: its <see cref="Connection"/> stays
/// <see langword="null"/>, and its <see cref="EntryIndex"/> is the number of member slots filled in that array
/// (<see cref="TopicRoute"/>).
/// </para>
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
    /// In a member's slot: where the connection's own <see cref="ConnectionRoutes"/> keeps its entry for this
    /// topic, so that the entry is found without a search when the member moves to a new array; read and written
    /// only under the router's lock. In the header: the number of member slots filled in the array, which a publish
    /// reads with no lock.
    /// </summary>
    public int EntryIndex;

    /// <summary>
    /// What the subscription keeps of its options (<see cref="MqttSubscribeOptions.SubscriptionBits"/>): the QoS it
    /// was granted in bits 0 and 1, No Local in bit 2 and Retain As Published in bit 3. Subscribing again replaces
    /// it in place: it is one byte, so a reader sees the old options or the new ones, never the QoS of one subscribe
    /// with an option of another.
    /// </summary>
    public byte Options;
}
