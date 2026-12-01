using System.Collections.Concurrent;
using System.Diagnostics;

namespace MqttWire.Server.Internal;

/// <summary>
/// The subscribers of one topic in a <see cref="MqttTopicRouter"/>: the topic, encoded once, and an array of
/// <see cref="RouteMember"/> that a publish walks with no lock held. A route exists while its topic has a
/// subscriber.
/// </summary>
/// <remarks>
/// Every method that changes the route is called under the router's lock; <see cref="Members"/> and
/// <see cref="Live"/> may be read from any thread. The array is only ever appended to and tombstoned in place: a new
/// member takes the next unused slot, and a member that leaves has its slot cleared. When the array is full, or when
/// three quarters of it are tombstones and unused slots, the members that are left move to a new array
/// (<see cref="Rebuild"/>), which then replaces the old one. So adding and removing a member cost a constant amount
/// of work and memory when averaged over many, whatever the number of subscribers, and a publish that is walking
/// the old array goes on over what it holds.
/// </remarks>
/// <param name="topic">
/// The topic, which every delivery of the route is sent with.
/// </param>
internal sealed class TopicRoute(MqttTopic topic)
{
    /// <summary>
    /// The smallest array that is ever replaced by a smaller one: below it there is nothing worth giving back.
    /// </summary>
    private const int SmallestArrayToShrink = 8;

    /// <summary>
    /// The members and the slots of those that left. Replaced as a whole by <see cref="Rebuild"/>, with a volatile
    /// write; a slot is written in place.
    /// </summary>
    private RouteMember[] _members = new RouteMember[1];

    /// <summary>
    /// The number of slots that were ever filled in <see cref="_members"/>, tombstones included: the next member
    /// takes the slot at this index.
    /// </summary>
    private int _used;

    /// <summary>
    /// The number of members.
    /// </summary>
    private int _live;

    /// <summary>
    /// Gets the topic, encoded once for the life of the route.
    /// </summary>
    public MqttTopic Topic { get; } = topic;

    /// <summary>
    /// Gets the array as it is now, for a reader with no lock: every slot of it may be read, and a slot whose
    /// <see cref="RouteMember.Connection"/> is <see langword="null"/> holds no member. The array may be replaced
    /// right after it is read; what the reader holds stays valid and is then no longer changed, except that a
    /// member that leaves is still cleared from the newest array only.
    /// </summary>
    public RouteMember[] Members => Volatile.Read(ref _members);

    /// <summary>
    /// Gets the number of members; it may be read with no lock, and may change right after.
    /// </summary>
    public int Live => Volatile.Read(ref _live);

    /// <summary>
    /// Gets a value indicating whether every slot was used, so that <see cref="Rebuild"/> must run before
    /// <see cref="Add"/>.
    /// </summary>
    public bool IsFull => _used == _members.Length;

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
    /// <param name="qos">
    /// The QoS granted.
    /// </param>
    /// <returns>
    /// The slot the member took.
    /// </returns>
    public int Add(MqttWireConnection connection, int entryIndex, MqttQoS qos)
    {
        Debug.Assert(!IsFull, "The caller makes room before it adds a member.");
        int slot = _used;
        ref RouteMember member = ref _members[slot];
        member.EntryIndex = entryIndex;
        member.QoS = qos;
        // Last, and volatile: a publish that finds the connection finds its QoS.
        Volatile.Write(ref member.Connection, connection);
        _used = slot + 1;
        Volatile.Write(ref _live, _live + 1);
        return slot;
    }

    /// <summary>
    /// Replaces the QoS of a member in place.
    /// </summary>
    /// <param name="slot">
    /// The member's slot.
    /// </param>
    /// <param name="qos">
    /// The QoS granted now.
    /// </param>
    public void SetQoS(int slot, MqttQoS qos) => _members[slot].QoS = qos;

    /// <summary>
    /// Notes that a member's connection now keeps its entry for this route at another index.
    /// </summary>
    /// <param name="slot">
    /// The member's slot.
    /// </param>
    /// <param name="entryIndex">
    /// The new index of the entry.
    /// </param>
    public void SetEntryIndex(int slot, int entryIndex) => _members[slot].EntryIndex = entryIndex;

    /// <summary>
    /// Removes a member by clearing its slot, and replaces the array by a smaller one when at most a quarter of it
    /// still holds members.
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
        Debug.Assert(_members[slot].Connection is not null, "The slot holds a member.");
        Volatile.Write(ref _members[slot].Connection, value: null);
        int live = _live - 1;
        Volatile.Write(ref _live, live);
        if (live == 0)
        {
            return true;
        }

        if (_members.Length >= SmallestArrayToShrink && live * 4 <= _members.Length)
        {
            Rebuild(connections);
        }

        return false;
    }

    /// <summary>
    /// Moves the members to a new array of twice their number, without the tombstones, and makes it the route's
    /// array. Each member's connection is told the member's new slot.
    /// </summary>
    /// <param name="connections">
    /// The router's table of connections: every member's connection is in it.
    /// </param>
    public void Rebuild(ConcurrentDictionary<MqttWireConnection, ConnectionRoutes> connections)
    {
        RouteMember[] current = _members;
        RouteMember[] fresh = new RouteMember[Math.Max(1, _live * 2)];
        int next = 0;
        for (int i = 0; i < _used; i++)
        {
            MqttWireConnection? connection = current[i].Connection;
            if (connection is null)
            {
                continue;
            }

            fresh[next] = current[i];
            bool found = connections.TryGetValue(connection, out ConnectionRoutes? routes);
            Debug.Assert(found, "A member's connection is in the router's table.");
            routes?.SetSlot(current[i].EntryIndex, next);
            next++;
        }

        Debug.Assert(next == _live, "The members that were moved are the live ones.");
        _used = next;
        // The new array is complete before a reader can find it.
        Volatile.Write(ref _members, fresh);
    }
}
