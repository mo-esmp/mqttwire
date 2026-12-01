using System.Diagnostics;

namespace MqttWire.Server.Internal;

/// <summary>
/// The subscriptions of one connection in a <see cref="MqttTopicRouter"/>: for each, the topic's route and the
/// connection's slot in it. It exists while the connection has a subscription, so a connection that subscribed to
/// nothing costs the router nothing.
/// </summary>
/// <remarks>
/// Every method that changes it is called under the router's lock; <see cref="Entries"/> may be read from any
/// thread. The array is kept as <see cref="TopicRoute"/> keeps its own: appended to, tombstoned in place, and
/// replaced by a new one when it is full or mostly empty (<see cref="Rebuild"/>).
/// </remarks>
internal sealed class ConnectionRoutes
{
    /// <summary>
    /// The smallest array that is ever replaced by a smaller one.
    /// </summary>
    private const int SmallestArrayToShrink = 8;

    /// <summary>
    /// The entries and the tombstones of those removed. Replaced as a whole by <see cref="Rebuild"/>, with a
    /// volatile write; an entry is written in place.
    /// </summary>
    private RouteEntry[] _entries = new RouteEntry[1];

    /// <summary>
    /// The number of subscriptions: the entries of <see cref="_entries"/> that are not tombstones.
    /// </summary>
    private int _live;

    /// <summary>
    /// Gets the array as it is now, for a reader with no lock: every entry of it may be read, and one whose
    /// <see cref="RouteEntry.Route"/> is <see langword="null"/> holds no subscription.
    /// </summary>
    public RouteEntry[] Entries => Volatile.Read(ref _entries);

    /// <summary>
    /// Gets the number of entries that were ever filled, tombstones included: the next subscription takes the entry
    /// at this index, and a walk under the lock ends here.
    /// </summary>
    public int Used { get; private set; }

    /// <summary>
    /// Gets a value indicating whether every entry was used, so that <see cref="Rebuild"/> must run before
    /// <see cref="Add"/>.
    /// </summary>
    public bool IsFull => Used == _entries.Length;

    /// <summary>
    /// Finds the connection's entry for a route.
    /// </summary>
    /// <param name="route">
    /// The route.
    /// </param>
    /// <returns>
    /// The index of the entry, or -1 when the connection is not subscribed to the route's topic. The search is
    /// linear in the entries the connection filled since its last <see cref="Rebuild"/>: its subscriptions and the
    /// tombstones among them, which a rebuild removes before they are three quarters of the array.
    /// </returns>
    public int IndexOf(TopicRoute route)
    {
        RouteEntry[] entries = _entries;
        for (int i = 0; i < Used; i++)
        {
            if (ReferenceEquals(entries[i].Route, route))
            {
                return i;
            }
        }

        return -1;
    }

    /// <summary>
    /// Gets the route of an entry.
    /// </summary>
    /// <param name="index">
    /// The index of the entry, below <see cref="Used"/>.
    /// </param>
    /// <returns>
    /// The route, or <see langword="null"/> for a tombstone.
    /// </returns>
    public TopicRoute? RouteAt(int index) => _entries[index].Route;

    /// <summary>
    /// Gets the connection's slot in the route of an entry.
    /// </summary>
    /// <param name="index">
    /// The index of an entry that holds a subscription.
    /// </param>
    /// <returns>
    /// The slot.
    /// </returns>
    public int SlotAt(int index) => _entries[index].Slot;

    /// <summary>
    /// Adds an entry at index <see cref="Used"/>. The caller has made room (<see cref="IsFull"/>).
    /// </summary>
    /// <param name="route">
    /// The route of the subscribed topic.
    /// </param>
    /// <param name="slot">
    /// The connection's slot in the route.
    /// </param>
    public void Add(TopicRoute route, int slot)
    {
        Debug.Assert(!IsFull, "The caller makes room before it adds an entry.");
        ref RouteEntry entry = ref _entries[Used];
        entry.Slot = slot;
        // Last, and volatile: a reader that finds the route finds a whole entry.
        Volatile.Write(ref entry.Route, route);
        Used++;
        _live++;
    }

    /// <summary>
    /// Notes that the connection's member moved to another slot of an entry's route.
    /// </summary>
    /// <param name="index">
    /// The index of the entry.
    /// </param>
    /// <param name="slot">
    /// The new slot.
    /// </param>
    public void SetSlot(int index, int slot) => _entries[index].Slot = slot;

    /// <summary>
    /// Removes an entry by clearing it, and replaces the array by a smaller one when at most a quarter of it still
    /// holds subscriptions.
    /// </summary>
    /// <param name="index">
    /// The index of an entry that holds a subscription.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when no subscription is left, so the caller takes the connection out of the router's
    /// table.
    /// </returns>
    public bool RemoveAt(int index)
    {
        Debug.Assert(_entries[index].Route is not null, "The entry holds a subscription.");
        Volatile.Write(ref _entries[index].Route, value: null);
        _live--;
        if (_live == 0)
        {
            return true;
        }

        if (_entries.Length >= SmallestArrayToShrink && _live * 4 <= _entries.Length)
        {
            Rebuild();
        }

        return false;
    }

    /// <summary>
    /// Moves the entries to a new array of twice their number, without the tombstones, and makes it the
    /// connection's array. Each entry's route is told the entry's new index.
    /// </summary>
    public void Rebuild()
    {
        RouteEntry[] current = _entries;
        RouteEntry[] fresh = new RouteEntry[Math.Max(1, _live * 2)];
        int next = 0;
        for (int i = 0; i < Used; i++)
        {
            TopicRoute? route = current[i].Route;
            if (route is null)
            {
                continue;
            }

            fresh[next] = current[i];
            route.SetEntryIndex(current[i].Slot, next);
            next++;
        }

        Debug.Assert(next == _live, "The entries that were moved are the live ones.");
        Used = next;
        // The new array is complete before a reader can find it.
        Volatile.Write(ref _entries, fresh);
    }
}
