using System.Buffers;
using System.Runtime.InteropServices;

namespace MqttWire.Server.Internal;

/// <summary>
/// The evictions that the reliefs of the server's total for one message or answer began under their lock and have
/// not finished (the design of the eviction outside the relief lock): each connection has moved to Closing, which
/// made the room, and still has its end to log, its buffers to give back and its link to abort or to write its
/// DISCONNECT to (<see cref="PendingClose"/>). A relief fills it under its lock (<see cref="TryBegin"/>); the thread
/// that asked for room finishes it outside every lock (<see cref="Finish"/>), in the order the connections were
/// evicted, once what it asked room for is decided on. A thread that has to ask again, because the total was short
/// again when it decided, hands the same one in again, with what the relief before began still in it.
/// </summary>
/// <remarks>
/// A mutable struct on the stack of the thread that asks for room, handed on by reference and never copied: the
/// usual relief, which evicts one connection, keeps that one in the struct itself and rents nothing; only when more
/// are evicted is an array rented from the shared pool for the others, as long as the relief expects to need
/// (<see cref="Reserve"/>) and longer if it turns out to need more, which <see cref="Finish"/> returns. Not thread-safe, and it needs no lock: one thread fills and finishes it. Whoever
/// holds one that is not empty owes its connections <see cref="Finish"/>, whatever is thrown in between.
/// </remarks>
[StructLayout(LayoutKind.Auto)]
internal struct PendingEvictions
{
    /// <summary>
    /// The first eviction kept; the default value while there is none.
    /// </summary>
    private PendingClose _first;

    /// <summary>
    /// The evictions that followed the first, in an array rented from the shared pool; <see langword="null"/> while
    /// no more than one has been begun or reserved for.
    /// </summary>
    private PendingClose[]? _more;

    /// <summary>
    /// How many entries of <see cref="_more"/> are written, counted as each is.
    /// </summary>
    private int _moreCount;

    /// <summary>
    /// Makes room for the evictions a relief expects to begin behind those kept, in one rent, before it evicts more
    /// than one connection. A relief that then begins more does not fail: <see cref="TryBegin"/> rents a longer
    /// array.
    /// </summary>
    /// <param name="count">
    /// How many evictions the relief expects to follow, at least 1.
    /// </param>
    /// <exception cref="Exception">
    /// The shared pool had no array; nothing changed.
    /// </exception>
    public void Reserve(int count) => _ = EnsureRoom(count);

    /// <summary>
    /// Begins the eviction of a connection for the server's total, its first half only
    /// (<see cref="MqttWireConnection.TryBeginEvictionForServerTotal"/>), and keeps what is left of it to do. The
    /// caller holds the relief's lock.
    /// </summary>
    /// <param name="connection">
    /// The connection to evict.
    /// </param>
    /// <param name="onlyWithQueuedBytes">
    /// Whether to evict it only if something still waits for it when its lock is held.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the connection moved to Closing; <see langword="false"/> when it was left as it
    /// was, and nothing is kept.
    /// </returns>
    /// <exception cref="Exception">
    /// The shared pool had no array, and the connection was left as it was; or the clock threw as the move was
    /// stamped, which leaves that connection as a clock that throws leaves any close: moved to Closing, with nothing
    /// begun for it. Nothing is kept for that connection either way, and what was kept before stays.
    /// </exception>
    public bool TryBegin(MqttWireConnection connection, bool onlyWithQueuedBytes)
    {
        if (_first.Connection is null)
        {
            return connection.TryBeginEvictionForServerTotal(onlyWithQueuedBytes, out _first);
        }

        // A relief that evicts many has reserved for those it expected. This rents for the one connection a relief
        // begins with when the relief before it, for the same message, left its own here, and for a relief that
        // has to evict more than it expected, because a queue was written out or emptied since its walk.
        PendingClose[] more = EnsureRoom(1);
        if (!connection.TryBeginEvictionForServerTotal(onlyWithQueuedBytes, out more[_moreCount]))
        {
            return false;
        }

        _moreCount++;
        return true;
    }

    /// <summary>
    /// Finishes every eviction kept, in two passes, returns the array to the shared pool and leaves this empty.
    /// The first pass gives back what every evicted connection had detached, its queue and its control packets
    /// (<see cref="MqttWireConnection.ReleaseDetachedForServerTotal"/>): none of it is needed any more, its bytes
    /// are out of the server's total, and it is not to stay alive for as long as the links take. The second pass
    /// logs each end and aborts each link or writes its DISCONNECT, in the order the connections were evicted
    /// (<see cref="MqttWireConnection.FinishEvictionForServerTotal"/>), and clears each entry as it is done. Called
    /// outside every lock. With nothing kept it does nothing. It never throws, since no eviction's second half does.
    /// </summary>
    public void Finish()
    {
        MqttWireConnection? first = _first.Connection;
        PendingClose[]? more = _more;
        Span<PendingClose> rest = more.AsSpan(start: 0, _moreCount);
        _more = null;
        _moreCount = 0;
        if (first is not null)
        {
            _first = first.ReleaseDetachedForServerTotal(in _first);
        }

        foreach (ref PendingClose eviction in rest)
        {
            // Not null: an entry is written only for a connection that moved to Closing.
            eviction = eviction.Connection!.ReleaseDetachedForServerTotal(in eviction);
        }

        if (first is not null)
        {
            first.FinishEvictionForServerTotal(in _first);
            _first = default;
        }

        foreach (ref PendingClose eviction in rest)
        {
            // Not null, as above. Cleared at once: the array holds no connection or link through the links after it.
            eviction.Connection!.FinishEvictionForServerTotal(in eviction);
            eviction = default;
        }

        if (more is not null)
        {
            ArrayPool<PendingClose>.Shared.Return(more);
        }
    }

    /// <summary>
    /// Makes sure the array holds as many more evictions as asked for behind those written: rents it, or rents a
    /// longer one and moves the entries written over to it, which a relief for a message that already has evictions
    /// here may have to do.
    /// </summary>
    /// <param name="count">
    /// How many more evictions the array is to hold, at least 1.
    /// </param>
    /// <returns>
    /// The array, with room for <paramref name="count"/> entries from <see cref="_moreCount"/> on.
    /// </returns>
    /// <exception cref="Exception">
    /// The shared pool had no array; nothing changed.
    /// </exception>
    private PendingClose[] EnsureRoom(int count)
    {
        PendingClose[]? held = _more;
        int needed = _moreCount + count;
        if (held is not null && held.Length >= needed)
        {
            return held;
        }

        PendingClose[] longer = ArrayPool<PendingClose>.Shared.Rent(needed);
        if (held is not null)
        {
            // Only what was written, as when the array goes back at the end.
            Array.Copy(held, longer, _moreCount);
            Array.Clear(held, index: 0, _moreCount);
            ArrayPool<PendingClose>.Shared.Return(held);
        }

        _more = longer;
        return longer;
    }
}
