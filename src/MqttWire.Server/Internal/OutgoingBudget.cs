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
    /// The bytes counted now; changed only with atomic adds.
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
    /// Counts bytes, unless they would take the total past the limit. One atomic add when they fit; a second, which
    /// takes the first back, when they do not, so another thread may for that moment see the total too high and look
    /// for room it already has (<see cref="HasRoom"/> then finds it).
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
        if (Interlocked.Add(ref _total, bytes) <= _limit)
        {
            return true;
        }

        Interlocked.Add(ref _total, -bytes);
        return false;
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
    /// <see langword="true"/> when the total and the bytes are together at most the limit.
    /// </returns>
    public bool HasRoom(int bytes) => Volatile.Read(ref _total) + bytes <= _limit;
}
