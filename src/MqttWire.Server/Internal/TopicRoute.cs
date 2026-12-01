using System.Collections.Concurrent;
using System.Diagnostics;

namespace MqttWire.Server.Internal;

/// <summary>
/// The subscribers of one topic in a <see cref="MqttTopicRouter"/>: the topic, encoded once, and an array of
/// <see cref="RouteMember"/> that a publish walks with no lock held. A route exists while its topic has a
/// subscriber.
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
internal sealed class TopicRoute(MqttTopic topic)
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
    /// The number of members.
    /// </summary>
    private int _live;

    /// <summary>
    /// Gets the topic, encoded once for the life of the route.
    /// </summary>
    public MqttTopic Topic { get; } = topic;

    /// <summary>
    /// Gets the member slots filled so far, for a reader with no lock: every slot of the span may be read, and a
    /// slot whose <see cref="RouteMember.Connection"/> is <see langword="null"/> holds no member. The span never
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
    /// Gets the number of members; it may be read with no lock, and may change right after.
    /// </summary>
    public int Live => Volatile.Read(ref _live);

    /// <summary>
    /// Gets a value indicating whether every member slot was used, so that <see cref="Rebuild"/> must run before
    /// <see cref="Add"/>.
    /// </summary>
    public bool IsFull => _slots[Header].EntryIndex == _slots.Length - 1;

    /// <summary>
    /// Adds a member in the next unused slot. The caller has made room (<see cref="IsFull"/>) and knows that the
    /// connection is not a member already.
    /// </summary>
    /// <param name="connection">
    /// The subscribing connection.
    /// </param>
    /// <param name="entryIndex">
    /// Where the connection's <see cref="ConnectionRoutes"/> will keep its entry for this route.
    /// </param>
    /// <param name="options">
    /// What the subscription keeps of its options: the QoS granted, No Local and Retain As Published
    /// (<see cref="MqttSubscribeOptions.SubscriptionBits"/>).
    /// </param>
    /// <returns>
    /// The slot the member took: its index in the array, which is at least 1.
    /// </returns>
    public int Add(MqttWireConnection connection, int entryIndex, byte options)
    {
        Debug.Assert(!IsFull, "The caller makes room before it adds a member.");
        RouteMember[] slots = _slots;
        int slot = slots[Header].EntryIndex + 1;
        ref RouteMember member = ref slots[slot];
        member.EntryIndex = entryIndex;
        member.Options = options;
        member.Connection = connection;

        // Last, and volatile: a publish that counts the slot finds it whole, and one that read the count before
        // does not walk it.
        Volatile.Write(ref slots[Header].EntryIndex, slot);
        Volatile.Write(ref _live, _live + 1);
        return slot;
    }

    /// <summary>
    /// Replaces the options of a member in place: one byte, so a publish that reads it meanwhile sees the old
    /// options or the new ones.
    /// </summary>
    /// <param name="slot">
    /// The member's slot.
    /// </param>
    /// <param name="options">
    /// What the subscription keeps of its options now.
    /// </param>
    public void SetOptions(int slot, byte options) => _slots[slot].Options = options;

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
        Debug.Assert(slot != Header && _slots[slot].Connection is not null, "The slot holds a member.");
        Volatile.Write(ref _slots[slot].Connection, value: null);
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
    /// route's array. Each member's connection is told the member's new slot.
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
            MqttWireConnection? connection = current[i].Connection;
            if (connection is null)
            {
                continue;
            }

            next++;
            fresh[next] = current[i];
            bool found = connections.TryGetValue(connection, out ConnectionRoutes? routes);
            Debug.Assert(found, "A member's connection is in the router's table.");
            routes?.SetSlot(current[i].EntryIndex, next);
        }

        Debug.Assert(next == _live, "The members that were moved are the live ones.");
        fresh[Header].EntryIndex = next;

        // The new array is complete, its count included, before a reader can find it.
        Volatile.Write(ref _slots, fresh);
    }
}
