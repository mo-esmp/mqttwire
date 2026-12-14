﻿using System.Runtime.InteropServices;

namespace MqttWire.Server.Internal;

/// <summary>
/// The bytes counted for all open connections together against
/// <see cref="MqttWireServerOptions.MaxTotalOutgoingBytes"/> (the design of the limits across connections, 5.1 and
/// 5.2, as amended by the design of credit in chunks). The server holds one only when the option is set. A connection
/// that is not closing counts here what waits for it, a delivery or a control packet, and credit it has taken for
/// what it queues next: far from the limit it takes that credit a chunk at a time (<see cref="ChunkBytes"/>), so that
/// the cores that queue at the same moment write this one counter once for many messages; within an eighth of the
/// limit it counts every message alone, as it did before there was credit. So the total is the sum, over the
/// connections that are not closing, of what waits for each, less the delivery it is writing, and of its unused
/// credit: never less than what waits, and never more than the limit, but for what a resumed session brings
/// (<see cref="ChargeOver"/>). A connection gives its credit back when nothing waits for it any more, when it begins
/// to close, and when the server's relief asks for it, before it evicts anyone. A message written at once never comes
/// here.
/// </summary>
/// <remarks>
/// The total sits alone on its cache line, 128 bytes after the last of the other fields and 128 from the end of the
/// object, so that its writes never invalidate the line of another object's fields, nor that of this object's other
/// fields, which every connection that queues reads and which change only when the total comes near the limit or
/// leaves it again. 128 bytes, because that is the line of the processors that have the longest one.
/// </remarks>
[StructLayout(LayoutKind.Explicit, Size = 272)]
internal sealed class OutgoingBudget
{
    /// <summary>
    /// The credit a connection takes at a time while the total is far from the limit: 16 KiB, which is 188 messages
    /// of 64 bytes to a topic of 23, or a quarter of the least <see cref="MqttWireServerOptions.MaxOutgoingBytes"/>.
    /// </summary>
    public const int ChunkBytes = 16_384;

    /// <summary>
    /// The most bytes the total may reach: <see cref="MqttWireServerOptions.MaxTotalOutgoingBytes"/>.
    /// </summary>
    [FieldOffset(0)]
    private readonly long _limit;

    /// <summary>
    /// The room that credit leaves free, an eighth of the limit: a chunk is counted only while as much room is left
    /// after it, and with less room left than this the total is scarce (<see cref="IsScarce"/>).
    /// </summary>
    [FieldOffset(8)]
    private readonly long _reserve;

    /// <summary>
    /// Whether the total leaves less room than <see cref="_reserve"/>. Written only when it changes, by a thread
    /// that changed the total, which then reads the total again (<see cref="NoteRoom"/>): while changes are being
    /// made on other threads it may be a change behind, and once they have ended it is right.
    /// </summary>
    [FieldOffset(16)]
    private volatile bool _scarce;

    /// <summary>
    /// The bytes counted now; changed only with atomic operations.
    /// </summary>
    [FieldOffset(144)]
    private long _total;

    /// <summary>
    /// Creates an empty budget.
    /// </summary>
    /// <param name="limit">
    /// The most bytes the total may reach, already validated: at least
    /// <see cref="MqttWireServerOptions.MaxOutgoingBytes"/>.
    /// </param>
    public OutgoingBudget(long limit)
    {
        _limit = limit;
        _reserve = limit >> 3;
    }

    /// <summary>
    /// Gets the bytes counted now; a moment late when a charge is being made or taken back on another thread.
    /// </summary>
    public long Total => Volatile.Read(ref _total);

    /// <summary>
    /// Gets the most bytes the total may reach.
    /// </summary>
    public long Limit => _limit;

    /// <summary>
    /// Gets a value indicating whether the total is within an eighth of the limit; a change behind at most while
    /// the total is being changed on other threads, and right once those changes have ended. No chunk is counted
    /// then, and a connection keeps no credit for what has left its queue
    /// (<see cref="GetCreditToReturn"/>), so that the total is what waits and no more, as it has to be where the
    /// limit decides. Read by every connection that takes a message off its queue, from a line that is written only
    /// when the value changes.
    /// </summary>
    public bool IsScarce => _scarce;

    /// <summary>
    /// Counts bytes, unless they would take the total past the limit, and with them, while the total is far from the
    /// limit, credit for what the connection queues next: a whole chunk in place of bytes that are less than one,
    /// when the chunk leaves an eighth of the limit free. The check and the add are one compare-exchange: bytes that
    /// do not fit are never counted, not even for a moment, so another thread never sees the total past the limit
    /// and never evicts for room it already has. Two threads that charge at once retry; only a message that waits is
    /// charged, and only when its connection's credit does not cover it.
    /// </summary>
    /// <param name="bytes">
    /// The bytes the connection is short of, more than 0 and at most
    /// <see cref="MqttWireServerOptions.MaxOutgoingBytes"/>.
    /// </param>
    /// <returns>
    /// The bytes counted: <see cref="ChunkBytes"/> or <paramref name="bytes"/>, whichever is more, far from the
    /// limit; <paramref name="bytes"/> near it; 0 when they would have passed the limit, and nothing is counted.
    /// </returns>
    public int TryCharge(int bytes)
    {
        long total = Volatile.Read(ref _total);
        while (true)
        {
            // The total passes the limit only by what a resumed session brought, and then every charge is refused
            // here; otherwise the room is not negative, and nothing overflows, whatever the limit, long.MaxValue
            // included.
            long room = _limit - total;
            if (bytes > room)
            {
                return 0;
            }

            int counted = bytes < ChunkBytes && room - ChunkBytes >= _reserve ? ChunkBytes : bytes;
            long seen = Interlocked.CompareExchange(ref _total, total + counted, total);
            if (seen == total)
            {
                NoteRoom(room - counted);
                return counted;
            }

            total = seen;
        }
    }

    /// <summary>
    /// Counts bytes without a check and without credit: what a session parked while its client was away, which
    /// enters the total when a new link takes it over (the design of sessions, 4.5). The total may pass the limit by
    /// that much, at most <see cref="MqttWireServerOptions.MaxOutgoingBytes"/>; until it is back under, every
    /// <see cref="TryCharge"/> fails and the server's relief makes room as usual.
    /// </summary>
    /// <param name="bytes">
    /// The bytes, at least 0.
    /// </param>
    public void ChargeOver(int bytes)
    {
        if (bytes != 0)
        {
            NoteRoom(_limit - Interlocked.Add(ref _total, bytes));
        }
    }

    /// <summary>
    /// Takes counted bytes away; 0 costs nothing.
    /// </summary>
    /// <param name="bytes">
    /// The bytes, at least 0, which earlier calls of <see cref="TryCharge"/> or <see cref="ChargeOver"/> counted:
    /// a 64-bit figure, since what waits for a connection and the credit it holds can together be more than an
    /// <see cref="int"/> holds when <see cref="MqttWireServerOptions.MaxOutgoingBytes"/> is near its most.
    /// </param>
    public void Release(long bytes)
    {
        if (bytes != 0)
        {
            NoteRoom(_limit - Interlocked.Add(ref _total, -bytes));
        }
    }

    /// <summary>
    /// Tells how much of its unused credit a connection gives back when bytes have left its queue: all of it when
    /// nothing waits for the connection any more, or when the total is scarce; otherwise nothing until two chunks
    /// are unused, and then all but one, so that a long queue that is written out writes the total once for each
    /// chunk and not once for each message.
    /// </summary>
    /// <param name="credit">
    /// The connection's unused credit, with the bytes that just left its queue: a 64-bit figure, since the two can
    /// together be more than an <see cref="int"/> holds.
    /// </param>
    /// <param name="nothingWaits">
    /// Whether nothing waits for the connection any more.
    /// </param>
    /// <returns>
    /// The bytes to give back (<see cref="Release"/>), at most <paramref name="credit"/>; what the connection keeps
    /// is then less than two chunks.
    /// </returns>
    public long GetCreditToReturn(long credit, bool nothingWaits)
    {
        if (nothingWaits || _scarce)
        {
            return credit;
        }

        return credit >= 2 * ChunkBytes ? credit - ChunkBytes : 0;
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

    /// <summary>
    /// Records whether a change of the total left it scarce, writing only when that differs from what is recorded,
    /// so that the line every connection reads stays unwritten while the total keeps away from the limit. A thread
    /// that writes reads the total again afterwards, behind a full barrier, and writes again should the total have
    /// crossed back meanwhile: another thread that changed the total in between either saw this write, and records
    /// its own change, or made its change before the second read here, which then records it. So a write that comes
    /// late never stays: once the changes have ended, what is recorded is what the total is. The usual call, which
    /// finds nothing to write, costs the one comparison.
    /// </summary>
    /// <param name="room">
    /// The room the change left: the limit less the total it made.
    /// </param>
    private void NoteRoom(long room)
    {
        bool scarce = room < _reserve;
        while (_scarce != scarce)
        {
            _scarce = scarce;
            Interlocked.MemoryBarrier();
            scarce = _limit - Volatile.Read(ref _total) < _reserve;
        }
    }
}
