using System.Numerics;

namespace MqttWire.Server.Internal;

/// <summary>
/// The counts of the server's messages and bytes, in and out, kept in one cell for each processor (the design of
/// metrics, 7.2), so that the cores that count at once almost never share a cache line. A cell is four
/// <see cref="long"/>s, one for each <see cref="TrafficKind"/>, followed by 128 bytes of padding, the longest cache
/// line there is; the padding is whole because the runtime aligns an array to 8 bytes only. One cell in front is left
/// unused, so that the first does not share a line with the array's header. An add takes the cell of the processor it
/// runs on and adds with <see cref="Interlocked"/>, since the thread may move between the two; a sum reads every cell
/// with <see cref="Volatile"/>, so a sum is never less than the one before it. Two processors may share a cell, above
/// 64 or where their numbers have gaps: they then wait for each other, and the counts stay right.
/// </summary>
internal sealed class TrafficCells
{
    /// <summary>
    /// The most cells there are, whatever the number of processors.
    /// </summary>
    public const int MaxCells = 64;

    /// <summary>
    /// The number of counts in a cell: one for each <see cref="TrafficKind"/>.
    /// </summary>
    private const int CountsPerCell = 4;

    /// <summary>
    /// The number of <see cref="long"/>s of padding behind the counts of a cell: 128 bytes.
    /// </summary>
    private const int PaddingPerCell = 128 / sizeof(long);

    /// <summary>
    /// The number of <see cref="long"/>s a cell takes, its padding included.
    /// </summary>
    private const int LongsPerCell = CountsPerCell + PaddingPerCell;

    /// <summary>
    /// The cells, the unused one in front included, one after the other.
    /// </summary>
    private readonly long[] _cells;

    /// <summary>
    /// The number of cells in use less one, which masks a processor's number to its cell.
    /// </summary>
    private readonly int _mask;

    /// <summary>
    /// Creates the cells, all at 0.
    /// </summary>
    /// <param name="cells">
    /// The number of cells, the unused one left out: a power of two from 1 to <see cref="MaxCells"/>.
    /// </param>
    /// <exception cref="ArgumentOutOfRangeException">
    /// <paramref name="cells"/> is not a power of two, or is over <see cref="MaxCells"/>.
    /// </exception>
    public TrafficCells(int cells)
    {
        ArgumentOutOfRangeException.ThrowIfGreaterThan(cells, MaxCells);
        if (!BitOperations.IsPow2(cells))
        {
            throw new ArgumentOutOfRangeException(nameof(cells), cells,
                "The number of cells must be a power of two from 1 to 64.");
        }

        _cells = new long[(cells + 1) * LongsPerCell];
        _mask = cells - 1;
    }

    /// <summary>
    /// Gets the number of cells in use, the unused one left out.
    /// </summary>
    public int Count => _mask + 1;

    /// <summary>
    /// Creates the cells for this machine: one for each processor, rounded up to a power of two and at most
    /// <see cref="MaxCells"/>.
    /// </summary>
    /// <returns>
    /// The cells, all at 0.
    /// </returns>
    public static TrafficCells Create() =>
        new((int)Math.Min(BitOperations.RoundUpToPowerOf2((uint)Math.Max(Environment.ProcessorCount, 1)), MaxCells));

    /// <summary>
    /// Adds to a count, in the cell of the processor this thread runs on. It allocates nothing and takes no lock.
    /// </summary>
    /// <param name="kind">
    /// The count.
    /// </param>
    /// <param name="amount">
    /// What to add.
    /// </param>
    public void Add(TrafficKind kind, int amount)
    {
        int cell = 1 + (Thread.GetCurrentProcessorId() & _mask);
        Interlocked.Add(ref _cells[(cell * LongsPerCell) + (int)kind], amount);
    }

    /// <summary>
    /// Sums a count over the cells, with a volatile read of each. Adds that run meanwhile may or may not be in it,
    /// but a sum is never less than one taken before it.
    /// </summary>
    /// <param name="kind">
    /// The count.
    /// </param>
    /// <returns>
    /// The sum.
    /// </returns>
    public long Sum(TrafficKind kind)
    {
        long sum = 0;
        for (int index = LongsPerCell + (int)kind; index < _cells.Length; index += LongsPerCell)
        {
            sum += Volatile.Read(ref _cells[index]);
        }

        return sum;
    }
}
