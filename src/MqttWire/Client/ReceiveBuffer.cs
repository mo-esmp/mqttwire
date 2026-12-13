using System.Buffers;
using MqttWire.Codec;

namespace MqttWire.Client;

/// <summary>
/// The read loop's buffer: rented from the pool when bytes arrive, grown to hold one whole packet, and returned
/// whenever it holds no bytes, so an idle connection holds no array. Used by the read loop only; not thread-safe.
/// </summary>
/// <param name="pool">
/// The pool the arrays are rented from and returned to.
/// </param>
/// <param name="maxPacketBytes">
/// The largest packet accepted, fixed header included.
/// </param>
internal sealed class ReceiveBuffer(ArrayPool<byte> pool, int maxPacketBytes)
{
    /// <summary>
    /// The rented array, or <see langword="null"/> when none is held; it is returned whenever no bytes are buffered.
    /// </summary>
    private byte[]? _array;

    /// <summary>
    /// Where the buffered bytes not yet consumed start in <see cref="_array"/>.
    /// </summary>
    private int _start;

    /// <summary>
    /// Where the buffered bytes end in <see cref="_array"/>; the free space starts here.
    /// </summary>
    private int _end;

    /// <summary>
    /// How much of what leaves the buffer is cleared first; see <see cref="ClearWhatLeaves"/>.
    /// </summary>
    private Clearing _clearing;

    /// <summary>
    /// How much of what leaves the buffer is cleared first.
    /// </summary>
    private enum Clearing : byte
    {
        /// <summary>
        /// Nothing: the state of every buffer but one that reads an authentication exchange.
        /// </summary>
        Nothing,

        /// <summary>
        /// Every packet consumed, what a move of the bytes leaves behind, and every array returned.
        /// </summary>
        Everything,

        /// <summary>
        /// As <see cref="Everything"/>, until the next packet is consumed; then <see cref="Nothing"/>.
        /// </summary>
        UntilConsumed,
    }

    /// <summary>
    /// Gets the number of bytes buffered and not yet consumed.
    /// </summary>
    public int Count => _end - _start;

    /// <summary>
    /// Gets the free space after the buffered bytes, renting the first array if none is held.
    /// </summary>
    /// <returns>
    /// The memory the next read fills; never empty. It belongs to that read until the read has ended (6.8).
    /// </returns>
    public Memory<byte> GetReadMemory()
    {
        _array ??= pool.Rent(minimumLength: ClientLimits.FirstReadBufferBytes);
        return _array.AsMemory(start: _end);
    }

    /// <summary>
    /// Counts bytes a read placed in the memory from <see cref="GetReadMemory"/>.
    /// </summary>
    /// <param name="count">
    /// The number of bytes read.
    /// </param>
    public void Advance(int count) => _end += count;

    /// <summary>
    /// Looks for a whole packet at the start of the buffered bytes. When the fixed header is whole but the packet
    /// is not, the array grows to the packet's size (a new one is rented, the bytes copied, the old one returned),
    /// so the next read has room for the rest.
    /// </summary>
    /// <param name="header">
    /// The packet's fixed header when the result is <see cref="FrameStatus.Done"/>; otherwise unspecified.
    /// </param>
    /// <returns>
    /// <see cref="FrameStatus.Done"/> when a whole packet is buffered; <see cref="FrameStatus.NeedMoreData"/> when
    /// it is not; <see cref="FrameStatus.Malformed"/> for a malformed fixed header;
    /// <see cref="FrameStatus.PacketTooLarge"/> when the header announces more than the maximum, decided before
    /// anything is rented for the packet. Only growing changes the buffer.
    /// </returns>
    public FrameStatus TryFrame(out PacketHeader header)
    {
        ReadOnlySpan<byte> data = _array.AsSpan(start: _start, length: Count);
        OperationStatus status = PacketHeader.TryRead(buffer: data, header: out header);
        if (status == OperationStatus.InvalidData)
        {
            return FrameStatus.Malformed;
        }

        if (status != OperationStatus.Done)
        {
            return FrameStatus.NeedMoreData;
        }

        if (header.TotalLength > maxPacketBytes)
        {
            return FrameStatus.PacketTooLarge;
        }

        if (data.Length >= header.TotalLength)
        {
            return FrameStatus.Done;
        }

        // A whole header means bytes are buffered, so an array is held.
        if (header.TotalLength > _array!.Length)
        {
            Grow(packetLength: header.TotalLength);
        }

        return FrameStatus.NeedMoreData;
    }

    /// <summary>
    /// Gets the whole packet <see cref="TryFrame"/> found.
    /// </summary>
    /// <param name="header">
    /// The header <see cref="TryFrame"/> returned with <see cref="FrameStatus.Done"/>.
    /// </param>
    /// <returns>
    /// The packet, fixed header included: a view valid until the next call that changes the buffer.
    /// </returns>
    public ReadOnlySpan<byte> GetPacket(in PacketHeader header) =>
        _array.AsSpan(start: _start, length: header.TotalLength);

    /// <summary>
    /// Drops a handled packet from the start of the buffered bytes, cleared first when the buffer clears what
    /// leaves it.
    /// </summary>
    /// <param name="length">
    /// The packet's total length.
    /// </param>
    public void Consume(int length)
    {
        if (_clearing != Clearing.Nothing)
        {
            _array.AsSpan(start: _start, length: length).Clear();
            if (_clearing == Clearing.UntilConsumed)
            {
                _clearing = Clearing.Nothing;
            }
        }

        _start += length;
    }

    /// <summary>
    /// Makes the buffer clear what leaves it, from now on: every packet consumed, what a move of the bytes leaves
    /// behind, and every array before it goes back to the pool, which hands an array to its next renter as it is.
    /// For the packets of an authentication exchange, which carry authentication data (design 6.8, rule 7).
    /// </summary>
    public void ClearWhatLeaves() => _clearing = Clearing.Everything;

    /// <summary>
    /// Ends what <see cref="ClearWhatLeaves"/> began once the packet being handled, the last of the exchange, has
    /// been consumed: that packet is still cleared, and nothing after it. It does nothing for a buffer that clears
    /// nothing.
    /// </summary>
    public void StopClearingAfterThisPacket()
    {
        if (_clearing == Clearing.Everything)
        {
            _clearing = Clearing.UntilConsumed;
        }
    }

    /// <summary>
    /// Moves what is left of an incomplete packet to the start of the array, or returns the array when nothing is
    /// left. Called after the packets of a read have been handled.
    /// </summary>
    public void Compact()
    {
        if (Count == 0)
        {
            Clear();
            return;
        }

        if (_start <= 0)
        {
            return;
        }

        int count = Count;
        _array.AsSpan(start: _start, length: count).CopyTo(destination: _array);
        if (_clearing != Clearing.Nothing)
        {
            // What the move left behind the bytes: the end of a packet that is not whole yet.
            _array.AsSpan(start: count, length: _end - count).Clear();
        }

        _end = count;
        _start = 0;
    }

    /// <summary>
    /// Drops every buffered byte and returns the array, if one is held. The caller must not have a read in
    /// progress into it.
    /// </summary>
    public void Clear()
    {
        byte[]? array = _array;
        int end = _end;
        _array = null;
        _start = 0;
        _end = 0;
        if (array is not null)
        {
            Return(array: array, written: end);
        }
    }

    /// <summary>
    /// Returns an array to the pool, cleared first when the buffer clears what leaves it. It is cleared here and
    /// not by the pool, which need not clear what it is asked to.
    /// </summary>
    /// <param name="array">
    /// The array.
    /// </param>
    /// <param name="written">
    /// How many bytes of it, from its start, were written to.
    /// </param>
    private void Return(byte[] array, int written)
    {
        if (_clearing != Clearing.Nothing)
        {
            array.AsSpan(start: 0, length: written).Clear();
        }

        pool.Return(array: array);
    }

    /// <summary>
    /// Replaces the array with one that holds a whole packet, keeping the buffered bytes.
    /// </summary>
    /// <param name="packetLength">
    /// The packet's total length.
    /// </param>
    private void Grow(int packetLength)
    {
        byte[] bigger = pool.Rent(minimumLength: packetLength);
        int count = Count;
        _array.AsSpan(start: _start, length: count).CopyTo(destination: bigger);

        // Only TryFrame grows, and only with bytes buffered, so an array is held.
        byte[] old = _array!;
        int end = _end;
        _array = bigger;
        _start = 0;
        _end = count;
        Return(array: old, written: end);
    }
}
