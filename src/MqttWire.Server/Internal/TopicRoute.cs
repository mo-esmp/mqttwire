using System.Collections.Concurrent;
using System.Diagnostics;

namespace MqttWire.Server.Internal;

/// <summary>
/// The subscribers of one topic in a <see cref="MqttTopicRouter"/>: the topic, encoded once, and an array of
/// <see cref="RouteMember"/> that a publish walks with no lock held. A route exists while its topic has a
/// subscriber. Its members are the connections subscribed to the topic and the groups of shared subscribers of the
/// topic, one slot for each group. It is not sealed for one subclass, <see cref="ShareGroup"/>: a group is a route
/// whose members are its connections, kept by the same rules, so that a connection's entries and the removals find
/// a membership as they find a subscription.
/// </summary>
/// <remarks>
/// <para>
/// Every method that changes the route is called under the router's lock; <see cref="Members"/> and
/// <see cref="Live"/> may be read from any thread. The array is only ever appended to and tombstoned in place: a new
/// member takes the next unused slot, and a member that leaves has its slot cleared. When the array is full, or when
/// three quarters of it are tombstones and unused slots, the members that are left move to a new array
/// (<see cref="Rebuild"/>), which then replaces the old one. So adding and removing a member cost a constant amount
/// of work and memory when averaged over many, whatever the number of subscribers, and a publish that is walking
/// the old array goes on over what it holds.
/// </para>
/// <para>
/// The first slot of every array is its header: it holds no member, and its <see cref="RouteMember.EntryIndex"/>
/// is the number of member slots filled so far in that array. The count is in the array, and not beside it in a
/// field of the route, so that a reader gets the two together: an array and the count of another array would let
/// it walk slots that are filled later. A publish reads the count once and walks only that many slots, so a
/// connection that leaves and subscribes again while the publish runs, and so takes a slot behind the count or a
/// slot of a new array, is not sent the same message a second time.
/// </para>
/// </remarks>
/// <param name="topic">
/// The topic, which every delivery of the route is sent with.
/// </param>
internal class TopicRoute(MqttTopic topic)
{
    /// <summary>
    /// The index of the header in every array; the member slots follow it.
    /// </summary>
    private const int Header = 0;

    /// <summary>
    /// The smallest number of member slots that is ever replaced by a smaller one: below it there is nothing worth
    /// giving back.
    /// </summary>
    private const int SmallestCapacityToShrink = 8;

    /// <summary>
    /// The header, then the members and the slots of those that left. Replaced as a whole by
    /// <see cref="Rebuild"/>, with a volatile write; a slot is written in place.
    /// </summary>
    private RouteMember[] _slots = new RouteMember[Header + 2];

    /// <summary>
    /// The number of members, connections and groups.
    /// </summary>
    private int _live;

    /// <summary>
    /// The number of members that are connections, which <see cref="CountSubscribers"/> reads; the groups are the
    /// rest of <see cref="_live"/>. In the four bytes the object leaves after <see cref="_live"/>, so a route costs
    /// what it did before there were groups.
    /// </summary>
    private int _subscribers;

    /// <summary>
    /// Gets the topic, encoded once for the life of the route; for a <see cref="ShareGroup"/>, its whole filter.
    /// </summary>
    public MqttTopic Topic { get; } = topic;

    /// <summary>
    /// Gets the member slots filled so far, for a reader with no lock: every slot of the span may be read, and a
    /// slot whose <see cref="RouteMember.Target"/> is <see langword="null"/> holds no member. The span never
    /// grows: a member added after it was taken is not in it. A member that leaves meanwhile is cleared from it
    /// only while its array is still the route's.
    /// </summary>
    public Span<RouteMember> Members
    {
        get
        {
            RouteMember[] slots = Volatile.Read(ref _slots);

            // The count is this array's own, written after the slot it counts: every slot below it is whole.
            return slots.AsSpan(Header + 1, Volatile.Read(ref slots[Header].EntryIndex));
        }
    }

    /// <summary>
    /// Gets the number of members, connections and groups; it may be read with no lock, and may change right after.
    /// </summary>
    public int Live => Volatile.Read(ref _live);

    /// <summary>
    /// Gets the number of members that are connections, the plain subscribers of the topic, with one read and no
    /// lock: a count of its own, so that it never mixes two moments of the groups. It may change right after.
    /// </summary>
    public int CountSubscribers => Volatile.Read(ref _subscribers);

    /// <summary>
    /// Gets a value indicating whether every member slot was used, so that <see cref="Rebuild"/> must run before
    /// <see cref="Add"/>.
    /// </summary>
    public bool IsFull => _slots[Header].EntryIndex == _slots.Length - 1;

    /// <summary>
    /// Adds a connection in the next unused slot. The caller has made room (<see cref="IsFull"/>) and knows that the
    /// connection is not a member already.
    /// </summary>
    /// <param name="connection">
    /// The subscribing connection.
    /// </param>
    /// <param name="entryIndex">
    /// Where the connection's <see cref="ConnectionRoutes"/> will keep its entry for this route.
    /// </param>
    /// <param name="options">
    /// What the subscription keeps of its options: the QoS granted, No Local, Retain As Published and the
    /// Subscription Identifier (<see cref="MqttSubscribeOptions.SubscriptionWord"/>).
    /// </param>
    /// <returns>
    /// The slot the member took: its index in the array, which is at least 1.
    /// </returns>
    public int Add(MqttWireConnection connection, int entryIndex, uint options)
    {
        int slot = Fill(connection, entryIndex, options);
        Volatile.Write(ref _subscribers, _subscribers + 1);
        return slot;
    }

    /// <summary>
    /// Adds a group of the topic's shared subscribers in the next unused slot, after its first member was added to
    /// it, so that a publish that finds the group finds a member in it. The caller has made room
    /// (<see cref="IsFull"/>).
    /// </summary>
    /// <param name="group">
    /// The group, whose topic is a shared filter of this route's topic.
    /// </param>
    /// <returns>
    /// The slot the group took, which the group keeps (<see cref="ShareGroup.ParentSlot"/>).
    /// </returns>
    public int AddGroup(ShareGroup group) => Fill(group, entryIndex: 0, options: 0);

    /// <summary>
    /// Replaces the options and the Subscription Identifier of a member in place: one aligned word, so a publish
    /// that reads it meanwhile sees the old subscribe or the new one, whole. A subscribe without an identifier
    /// clears the one the member had (MQTT 5, 3.8.4).
    /// </summary>
    /// <param name="slot">
    /// The member's slot.
    /// </param>
    /// <param name="options">
    /// What the subscription keeps of its options now (<see cref="MqttSubscribeOptions.SubscriptionWord"/>).
    /// </param>
    public void SetOptions(int slot, uint options) => _slots[slot].Options = options;

    /// <summary>
    /// Fills the next unused slot and makes it visible to a publish.
    /// </summary>
    /// <param name="target">
    /// The member, a connection or a group.
    /// </param>
    /// <param name="entryIndex">
    /// For a connection, where its <see cref="ConnectionRoutes"/> keeps its entry; 0 for a group.
    /// </param>
    /// <param name="options">
    /// For a connection, its subscription's options; 0 for a group.
    /// </param>
    /// <returns>
    /// The slot taken.
    /// </returns>
    private int Fill(object target, int entryIndex, uint options)
    {
        Debug.Assert(!IsFull, "The caller makes room before it adds a member.");
        RouteMember[] slots = _slots;
        int slot = slots[Header].EntryIndex + 1;
        ref RouteMember member = ref slots[slot];
        member.EntryIndex = entryIndex;
        member.Options = options;
        member.Target = target;

        // Last, and volatile: a publish that counts the slot finds it whole, and one that read the count before
        // does not walk it.
        Volatile.Write(ref slots[Header].EntryIndex, slot);
        Volatile.Write(ref _live, _live + 1);
        return slot;
    }

    /// <summary>
    /// Notes that a member's connection now keeps its entry for this route at another index.
    /// </summary>
    /// <param name="slot">
    /// The member's slot.
    /// </param>
    /// <param name="entryIndex">
    /// The new index of the entry.
    /// </param>
    public void SetEntryIndex(int slot, int entryIndex)
    {
        Debug.Assert(slot != Header, "The header is not a member.");
        _slots[slot].EntryIndex = entryIndex;
    }

    /// <summary>
    /// Removes a member by clearing its slot, and replaces the array by a smaller one when at most a quarter of its
    /// member slots still hold members.
    /// </summary>
    /// <param name="slot">
    /// The member's slot.
    /// </param>
    /// <param name="connections">
    /// The router's table of connections, for <see cref="Rebuild"/>.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when no member is left, so the caller takes the route out of the router's table.
    /// </returns>
    public bool RemoveAt(int slot, ConcurrentDictionary<MqttWireConnection, ConnectionRoutes> connections)
    {
        Debug.Assert(slot != Header && _slots[slot].Target is not null, "The slot holds a member.");
        if (_slots[slot].Target is MqttWireConnection)
        {
            Volatile.Write(ref _subscribers, _subscribers - 1);
        }

        Volatile.Write(ref _slots[slot].Target, value: null);
        int live = _live - 1;
        Volatile.Write(ref _live, live);
        if (live == 0)
        {
            return true;
        }

        int capacity = _slots.Length - 1;
        if (capacity >= SmallestCapacityToShrink && live * 4 <= capacity)
        {
            Rebuild(connections);
        }

        return false;
    }

    /// <summary>
    /// Moves the members to a new array with room for twice their number, without the tombstones, and makes it the
    /// route's array. Each member's connection is told the member's new slot, and each group its own.
    /// </summary>
    /// <param name="connections">
    /// The router's table of connections: every member's connection is in it.
    /// </param>
    public void Rebuild(ConcurrentDictionary<MqttWireConnection, ConnectionRoutes> connections)
    {
        RouteMember[] current = _slots;
        RouteMember[] fresh = new RouteMember[Header + 1 + Math.Max(1, _live * 2)];
        int used = current[Header].EntryIndex;
        int next = Header;
        for (int i = Header + 1; i <= used; i++)
        {
            object? target = current[i].Target;
            if (target is null)
            {
                continue;
            }

            next++;
            fresh[next] = current[i];
            if (target is ShareGroup group)
            {
                group.ParentSlot = next;
                continue;
            }

            bool found = connections.TryGetValue((MqttWireConnection)target, out ConnectionRoutes? routes);
            Debug.Assert(found, "A member's connection is in the router's table.");
            routes?.SetSlot(current[i].EntryIndex, next);
        }

        Debug.Assert(next == _live, "The members that were moved are the live ones.");
        fresh[Header].EntryIndex = next;

        // The new array is complete, its count included, before a reader can find it.
        Volatile.Write(ref _slots, fresh);
    }
}
