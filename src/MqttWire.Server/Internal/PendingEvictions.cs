using System.Buffers;
using System.Diagnostics;
using System.Runtime.InteropServices;

namespace MqttWire.Server.Internal;

/// <summary>
/// The evictions one relief of the server's total began under its lock and has not finished (the design of the
/// eviction outside the relief lock): each connection has moved to Closing, which made the room, and still has its
/// end to log, its buffers to give back and its link to abort or to write its DISCONNECT to
/// (<see cref="PendingClose"/>). The relief fills it under its lock (<see cref="TryBegin"/>); the thread that asked
/// for room finishes it outside every lock (<see cref="Finish"/>), in the order the connections were evicted, once
/// it has decided again on what it asked room for.
/// </summary>
/// <remarks>
/// A mutable struct on the stack of the thread that asks for room, handed on by reference and never copied: the
/// usual relief, which evicts one connection, keeps that one in the struct itself and rents nothing; only a relief
/// that evicts more rents an array from the shared pool for the others (<see cref="Reserve"/>), which
/// <see cref="Finish"/> returns. Not thread-safe, and it needs no lock: one thread fills and finishes it. Whoever
/// holds one that is not empty owes its connections <see cref="Finish"/>, whatever is thrown in between.
/// </remarks>
[StructLayout(LayoutKind.Auto)]
internal struct PendingEvictions
{
    /// <summary>
    /// The first eviction of the relief; the default value while there is none.
    /// </summary>
    private PendingClose _first;

    /// <summary>
    /// The evictions that followed the first, in an array rented from the shared pool; <see langword="null"/> for a
    /// relief that has not had to evict more than one.
    /// </summary>
    private PendingClose[]? _more;

    /// <summary>
    /// How many entries of <see cref="_more"/> are written, counted as each is.
    /// </summary>
    private int _moreCount;

    /// <summary>
    /// Rents the array for the evictions that may follow the first, before the relief evicts more than one.
    /// </summary>
    /// <param name="count">
    /// The most evictions that may follow, at least 1.
    /// </param>
    /// <exception cref="Exception">
    /// The shared pool had no array; nothing changed.
    /// </exception>
    public void Reserve(int count)
    {
        Debug.Assert(_more is null, "One relief reserves once.");
        _more = ArrayPool<PendingClose>.Shared.Rent(count);
    }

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
    /// The clock threw as the move was stamped; nothing is kept for that connection, and what was kept before stays.
    /// </exception>
    public bool TryBegin(MqttWireConnection connection, bool onlyWithQueuedBytes)
    {
        if (_first.Connection is null)
        {
            return connection.TryBeginEvictionForServerTotal(onlyWithQueuedBytes, out _first);
        }

        // Not null: a relief reserves before it evicts a second connection, for as many as it may evict.
        PendingClose[] more = _more!;
        if (!connection.TryBeginEvictionForServerTotal(onlyWithQueuedBytes, out more[_moreCount]))
        {
            return false;
        }

        _moreCount++;
        return true;
    }

    /// <summary>
    /// Finishes every eviction kept, in the order they were begun
    /// (<see cref="MqttWireConnection.FinishEvictionForServerTotal"/>), returns the array to the shared pool with
    /// only the entries written cleared, and leaves this empty, ready for another relief. Called outside every lock.
    /// With nothing kept it does nothing. It never throws, since no eviction's second half does.
    /// </summary>
    public void Finish()
    {
        if (_first.Connection is { } first)
        {
            first.FinishEvictionForServerTotal(in _first);
            _first = default;
        }

        PendingClose[]? more = _more;
        if (more is null)
        {
            return;
        }

        int count = _moreCount;
        _more = null;
        _moreCount = 0;
        for (int i = 0; i < count; i++)
        {
            ref readonly PendingClose eviction = ref more[i];

            // Not null: an entry is written only for a connection that moved to Closing.
            eviction.Connection!.FinishEvictionForServerTotal(in eviction);
        }

        // Only what was written: the pool may have handed out an array far longer than was asked for.
        Array.Clear(more, index: 0, count);
        ArrayPool<PendingClose>.Shared.Return(more);
    }
}
