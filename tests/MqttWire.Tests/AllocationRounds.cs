namespace MqttWire.Tests;

/// <summary>
/// Measures what work allocates on the current thread in several rounds, for the tests that prove a hot path allocates
/// nothing, or no more than it says.
/// </summary>
internal static class AllocationRounds
{
    /// <summary>
    /// The number of rounds the measured work is split into, each read on its own.
    /// </summary>
    public const int MeasuredRounds = 5;

    /// <summary>
    /// Measures work in <see cref="MeasuredRounds"/> rounds, each the difference of two readings of the allocated bytes
    /// of the current thread, and gives the smallest reading for every round together.
    /// </summary>
    /// <remarks>
    /// A reading can count bytes that no code of the library or of the test allocated: the thread's allocation context
    /// can be retired in the middle of the work, outside a collection, and its unused remainder, up to 8 KiB, is then
    /// counted as allocated. In the server's <c>Receive_PublishReadingEveryProperty_AllocatesNothing</c> the jump came
    /// once in a run of 1,000 deliveries and was the context's remainder to the byte: 8,184 bytes on a fresh context,
    /// 64 to 80 on one filled up to its end. A cost for each call is in every round and is still seen, multiplied by the
    /// rounds; an allocation made in only some of the rounds, such as one made once, is not. The growth of a list or a
    /// table falls in one round and is not seen here either; the heap test of <c>ServerBufferTests</c> is what catches
    /// accumulation.
    /// </remarks>
    /// <param name="round">
    /// The work of one round, given the round's number from 0; the same work in every round.
    /// </param>
    /// <returns>
    /// The smallest reading of a round, times <see cref="MeasuredRounds"/>: what all rounds allocate.
    /// </returns>
    public static long LeastAllocated(Action<int> round)
    {
        long least = long.MaxValue;
        for (int i = 0; i < MeasuredRounds; i++)
        {
            long before = GC.GetAllocatedBytesForCurrentThread();
            round(i);
            least = Math.Min(least, GC.GetAllocatedBytesForCurrentThread() - before);
        }

        return least * MeasuredRounds;
    }
}
