using System.Runtime.InteropServices;

namespace MqttWire.Server.Internal;

/// <summary>
/// One member of a route, as <see cref="TopicRoute"/> keeps it: a slot of the array a publish walks with no lock
/// held. In a topic's route a member is a subscribed connection or a group of shared subscribers
/// (<see cref="ShareGroup"/>), which takes one slot for all of its members; in a group's route every member is a
/// connection. A mutable struct changed in place, 16 bytes.
/// </summary>
/// <remarks>
/// <para>
/// A slot is filled once, and only then counted in its array's header, with a volatile write: a reader walks the
/// slots the header counts, so every slot it reads is whole. A slot is emptied by clearing <see cref="Target"/>
/// alone and is never filled again; the members that are left move to a new array instead. So no reader ever
/// pairs one member's connection with another member's options, nor a group with a connection's options.
/// </para>
/// <para>
/// The first slot of an array is its header and holds no member: its <see cref="Target"/> stays
/// <see langword="null"/>, and its <see cref="EntryIndex"/> is the number of member slots filled in that array
/// (<see cref="TopicRoute"/>).
/// </para>
/// </remarks>
[StructLayout(LayoutKind.Auto)]
internal struct RouteMember
{
    /// <summary>
    /// The member: the subscribed <see cref="MqttWireConnection"/>, or a <see cref="ShareGroup"/> in a topic's
    /// route; <see langword="null"/> in a slot that was never filled or whose member has left. Read by publishes with
    /// no lock held, which tell the two kinds apart by type.
    /// </summary>
    public object? Target;

    /// <summary>
    /// In a connection's slot: where the connection's own <see cref="ConnectionRoutes"/> keeps its entry for this
    /// route, so that the entry is found without a search when the member moves to a new array; read and written
    /// only under the router's lock. In a group's slot: unused, since the group itself keeps its slot
    /// (<see cref="ShareGroup.ParentSlot"/>). In the header: the number of member slots filled in the array, which a
    /// publish reads with no lock.
    /// </summary>
    public int EntryIndex;

    /// <summary>
    /// In a connection's slot, what the subscription keeps of its options
    /// (<see cref="MqttSubscribeOptions.SubscriptionWord"/>): the QoS it was granted in bits 0 and 1, No Local in bit
    /// 2, Retain As Published in bit 3, and its Subscription Identifier in bits 4 to 31, 0 for none. Subscribing
    /// again replaces it in place: it is one aligned word, written and read in one step, so a reader sees the old
    /// subscribe or the new one, never the QoS or an option of one subscribe with the identifier of another. It
    /// takes the four bytes the slot had spare behind <see cref="EntryIndex"/>, so a member is no larger for its
    /// identifier. In a group's slot: 0, unused.
    /// </summary>
    public uint Options;
}
