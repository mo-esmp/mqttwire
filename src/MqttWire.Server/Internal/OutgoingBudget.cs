using System.Runtime.InteropServices;

namespace MqttWire.Server.Internal;

/// <summary>
/// The bytes waiting to be sent for all open connections together, against
/// <see cref="MqttWireServerOptions.MaxTotalOutgoingBytes"/> (the design of the limits across connections, 5.1 and
/// 5.2). The server holds one only when the option is set. Every connection that is not closing adds here what it
/// queues, a delivery or a control packet, and takes it away when it leaves the queue (to be written, or dropped),
/// in the same hold of its lock in which its own count changes, and takes away what still waits when it begins to
/// close; so the total is the sum, over the connections that are not closing, of their counts less the delivery
/// each is writing. A message written at once never comes here.
/// </summary>
/// <remarks>
/// The total sits alone on its cache line, 128 bytes from the start of the fields and 128 from their end, so that its
/// writes, made by every core that queues, never invalidate the line of another object's fields: what is shared is
/// the total alone.
/// </remarks>
[StructLayout(LayoutKind.Explicit, Size = 256)]
internal sealed class OutgoingBudget
{
    /// <summary>
    /// The most bytes the total may reach: <see cref="MqttWireServerOptions.MaxTotalOutgoingBytes"/>.
    /// </summary>
    [FieldOffset(0)]
    private readonly long _limit;

    /// <summary>
    /// The bytes counted now, never more than <see cref="_limit"/>; changed only with atomic operations.
    /// </summary>
    [FieldOffset(128)]
    private long _total;

    /// <summary>
    /// Creates an empty budget.
    /// </summary>
    /// <param name="limit">
    /// The most bytes the total may reach, already validated: at least
    /// <see cref="MqttWireServerOptions.MaxOutgoingBytes"/>.
    /// </param>
    public OutgoingBudget(long limit) => _limit = limit;

    /// <summary>
    /// Gets the bytes counted now; a moment late when a charge is being made or taken back on another thread.
    /// </summary>
    public long Total => Volatile.Read(ref _total);

    /// <summary>
    /// Gets the most bytes the total may reach.
    /// </summary>
    public long Limit => _limit;

    /// <summary>
    /// Counts bytes, unless they would take the total past the limit. The check and the add are one compare-exchange:
    /// bytes that do not fit are never counted, not even for a moment, so another thread never sees the total past the
    /// limit and never evicts for room it already has. Two threads that charge at once retry; only a message that
    /// waits is charged, so a message written at once never comes here.
    /// </summary>
    /// <param name="bytes">
    /// The bytes, at least 0 and at most <see cref="MqttWireServerOptions.MaxOutgoingBytes"/>.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the bytes are counted; <see langword="false"/> when they would have passed the limit,
    /// and nothing is counted.
    /// </returns>
    public bool TryCharge(int bytes)
    {
        long total = Volatile.Read(ref _total);
        while (true)
        {
            // The total never passes the limit, so the room is never negative and this never overflows, whatever the
            // limit, long.MaxValue included.
            if (bytes > _limit - total)
            {
                return false;
            }

            long seen = Interlocked.CompareExchange(ref _total, total + bytes, total);
            if (seen == total)
            {
                return true;
            }

            total = seen;
        }
    }

    /// <summary>
    /// Counts bytes without a check: what a session parked while its client was away, which enters the total when a
    /// new link takes it over (the design of sessions, 4.5). The total may pass the limit by that much, at most
    /// <see cref="MqttWireServerOptions.MaxOutgoingBytes"/>; until it is back under, every <see cref="TryCharge"/>
    /// fails and the server's relief makes room as usual.
    /// </summary>
    /// <param name="bytes">
    /// The bytes, at least 0.
    /// </param>
    public void ChargeOver(int bytes)
    {
        if (bytes != 0)
        {
            Interlocked.Add(ref _total, bytes);
        }
    }

    /// <summary>
    /// Takes counted bytes away; 0 costs nothing.
    /// </summary>
    /// <param name="bytes">
    /// The bytes, at least 0, which an earlier <see cref="TryCharge"/> counted.
    /// </param>
    public void Release(int bytes)
    {
        if (bytes != 0)
        {
            Interlocked.Add(ref _total, -bytes);
        }
    }

    /// <summary>
    /// Tells whether bytes would fit now, without counting them.
    /// </summary>
    /// <param name="bytes">
    /// The bytes.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the total and the bytes are together at most the limit. Computed as the room left,
    /// which never overflows.
    /// </returns>
    public bool HasRoom(int bytes) => bytes <= _limit - Volatile.Read(ref _total);

    /// <summary>
    /// Tells how many bytes are missing now for bytes to fit, without counting them: what a relief has still to
    /// take out of the total.
    /// </summary>
    /// <param name="bytes">
    /// The bytes.
    /// </param>
    /// <returns>
    /// By how much the total and the bytes together pass the limit; zero or less when they fit
    /// (<see cref="HasRoom"/>). Computed from the room left, which never overflows.
    /// </returns>
    public long GetShortfall(int bytes) => bytes - (_limit - Volatile.Read(ref _total));
}
