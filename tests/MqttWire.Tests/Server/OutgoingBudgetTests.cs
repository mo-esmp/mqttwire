using System.Reflection;
using System.Runtime.InteropServices;
using MqttWire.Server.Internal;

namespace MqttWire.Tests.Server;

/// <summary>
/// Tests of <see cref="OutgoingBudget"/>, the server's count of the bytes waiting for all connections (the design of
/// the limits across connections, 5.2, and the design of credit in chunks): a charge that does not fit is never
/// counted, not even for a moment, no limit, <see cref="long.MaxValue"/> included, makes its arithmetic overflow, and
/// credit is handed out by the chunk only while the total is far from the limit.
/// </summary>
public sealed class OutgoingBudgetTests
{
    /// <summary>
    /// Proves that a charge that fits is counted, one that would pass the limit is refused and counts nothing, and a
    /// release takes the bytes away.
    /// </summary>
    [Fact]
    public void TryCharge_WouldPassTheLimit_CountsNothing()
    {
        // Arrange
        OutgoingBudget budget = new(limit: 100);

        // Act
        int fits = budget.TryCharge(60, withCredit: true);
        int passes = budget.TryCharge(41, withCredit: true);
        long afterRefusal = budget.Total;
        int fitsExactly = budget.TryCharge(40, withCredit: true);
        budget.Release(30);

        // Assert
        fits.ShouldBe(60);
        passes.ShouldBe(0);
        afterRefusal.ShouldBe(60);
        fitsExactly.ShouldBe(40);
        budget.Total.ShouldBe(70);
    }

    /// <summary>
    /// Proves that far from the limit a charge of less than a chunk counts a whole chunk, the credit its connection
    /// queues against next, and that a charge of a chunk or more counts its own bytes and no more.
    /// </summary>
    [Fact]
    public void TryCharge_FarFromTheLimit_CountsAChunkForLessThanOne()
    {
        // Arrange
        OutgoingBudget budget = new(limit: 1L << 30);

        // Act
        int small = budget.TryCharge(100, withCredit: true);
        long afterSmall = budget.Total;
        int large = budget.TryCharge(OutgoingBudget.ChunkBytes + 1, withCredit: true);

        // Assert
        small.ShouldBe(OutgoingBudget.ChunkBytes);
        afterSmall.ShouldBe(OutgoingBudget.ChunkBytes);
        large.ShouldBe(OutgoingBudget.ChunkBytes + 1);
        budget.Total.ShouldBe((2L * OutgoingBudget.ChunkBytes) + 1);
        budget.IsScarce.ShouldBeFalse();
    }

    /// <summary>
    /// Proves that the counter says whether a chunk would be counted exactly where a charge decides it, and not
    /// only where the total is scarce: with room for a chunk and an eighth of the limit beside it, it says so and a
    /// charge counts a chunk; with one byte less, it says no, while the total is not yet scarce, and a charge
    /// counts its bytes alone. So a connection that asks first pays the barrier of a chunk only where it gets one.
    /// </summary>
    [Fact]
    public void CountsChunks_RoomForAChunkBesideAnEighthOfTheLimitOrOneByteLess_SaysWhatAChargeCounts()
    {
        // Arrange: of 80 KiB, 10 KiB stay free of credit, so a chunk is counted while 26,624 bytes of room are left.
        const long Limit = 81_920;
        const int LastRoomForAChunk = (int)(Limit / 8) + OutgoingBudget.ChunkBytes;
        OutgoingBudget budget = new(Limit);
        budget.TryCharge((int)Limit - LastRoomForAChunk, withCredit: false).ShouldNotBe(0);

        // Act
        bool withRoom = budget.CountsChunks;
        budget.TryCharge(1, withCredit: false).ShouldBe(1);
        bool oneByteLess = budget.CountsChunks;
        bool scarceOneByteLess = budget.IsScarce;
        int alone = budget.TryCharge(100, withCredit: true);
        budget.Release(101);
        bool withRoomAgain = budget.CountsChunks;
        int chunk = budget.TryCharge(100, withCredit: true);

        // Assert
        withRoom.ShouldBeTrue();
        oneByteLess.ShouldBeFalse();
        scarceOneByteLess.ShouldBeFalse();
        alone.ShouldBe(100);
        withRoomAgain.ShouldBeTrue();
        chunk.ShouldBe(OutgoingBudget.ChunkBytes);
        budget.CountsChunks.ShouldBeFalse();
        budget.IsScarce.ShouldBeFalse();
    }

    /// <summary>
    /// Proves that a chunk is counted only while it leaves an eighth of the limit free: the last charge that does
    /// counts a chunk, and the next counts its own bytes, so that credit never takes the room near the limit.
    /// </summary>
    [Fact]
    public void TryCharge_ChunkWouldLeaveLessThanAnEighthOfTheLimit_CountsTheBytesAlone()
    {
        // Arrange: of 80 KiB, 10 KiB stay free of credit, so chunks are counted while 26 KiB of room are left.
        const long Limit = 81_920;
        OutgoingBudget budget = new(Limit);
        budget.TryCharge((int)(Limit - (Limit / 8)) - OutgoingBudget.ChunkBytes, withCredit: true).ShouldNotBe(0);

        // Act
        int lastChunk = budget.TryCharge(100, withCredit: true);
        bool scarceAfterTheChunk = budget.IsScarce;
        int alone = budget.TryCharge(100, withCredit: true);

        // Assert
        lastChunk.ShouldBe(OutgoingBudget.ChunkBytes);
        scarceAfterTheChunk.ShouldBeFalse();
        alone.ShouldBe(100);
        budget.Total.ShouldBe(Limit - (Limit / 8) + 100);
        budget.IsScarce.ShouldBeTrue();
    }

    /// <summary>
    /// Proves that a charge that is told to take no credit counts its own bytes and no more, however far the total
    /// is from the limit: what a connection asks for the first bytes it holds.
    /// </summary>
    [Fact]
    public void TryCharge_WithoutCredit_CountsTheBytesAlone()
    {
        // Arrange
        OutgoingBudget budget = new(limit: 1L << 30);

        // Act
        int counted = budget.TryCharge(100, withCredit: false);

        // Assert
        counted.ShouldBe(100);
        budget.Total.ShouldBe(100);
    }

    /// <summary>
    /// Proves that no chunk is counted while the server's relief is at work, so that no credit comes into being
    /// behind its walk, and that chunks are counted again once it has ended.
    /// </summary>
    [Fact]
    public void TryCharge_ReliefAtWork_CountsNoChunkUntilItHasEnded()
    {
        // Arrange
        OutgoingBudget budget = new(limit: 1L << 30);

        // Act
        budget.BeginRelief();
        int during = budget.TryCharge(100, withCredit: true);
        budget.EndRelief();
        int after = budget.TryCharge(100, withCredit: true);

        // Assert
        during.ShouldBe(100);
        after.ShouldBe(OutgoingBudget.ChunkBytes);
        budget.Total.ShouldBe(100 + OutgoingBudget.ChunkBytes);
    }

    /// <summary>
    /// Proves that a connection keeps no credit for what leaves its queue while the server's relief is at work,
    /// and keeps it again once the relief has ended.
    /// </summary>
    [Fact]
    public void GetCreditToReturn_ReliefAtWork_GivesEverythingBackUntilItHasEnded()
    {
        // Arrange
        OutgoingBudget budget = new(limit: 1L << 30);

        // Act
        budget.BeginRelief();
        long during = budget.GetCreditToReturn(500, nothingWaits: false);
        budget.EndRelief();
        long after = budget.GetCreditToReturn(500, nothingWaits: false);

        // Assert
        during.ShouldBe(500);
        after.ShouldBe(0);
    }

    /// <summary>
    /// Proves that the total is known to be past its limit exactly while it is: not at the limit itself, from the
    /// moment a resumed session takes it past, and no more once enough has been released.
    /// </summary>
    [Fact]
    public void IsOverLimit_ResumedSessionTakesTheTotalPastTheLimit_FollowsTheTotalThereAndBack()
    {
        // Arrange
        OutgoingBudget budget = new(limit: 800);
        budget.TryCharge(800, withCredit: true).ShouldBe(800);

        // Act
        bool atTheLimit = budget.IsOverLimit;
        budget.ChargeOver(1);
        bool pastTheLimit = budget.IsOverLimit;
        budget.Release(1);
        bool backAtTheLimit = budget.IsOverLimit;

        // Assert
        atTheLimit.ShouldBeFalse();
        pastTheLimit.ShouldBeTrue();
        backAtTheLimit.ShouldBeFalse();
        budget.IsScarce.ShouldBeTrue();
    }

    /// <summary>
    /// Proves that the total is scarce exactly while less than an eighth of the limit is free, whichever change of
    /// the total took it there or back: a charge, a release, or what a resumed session brings.
    /// </summary>
    [Fact]
    public void IsScarce_TotalWithinAnEighthOfTheLimit_FollowsEveryChangeOfTheTotal()
    {
        // Arrange
        OutgoingBudget budget = new(limit: 800);

        // Act
        budget.TryCharge(700, withCredit: true).ShouldBe(700);
        bool atTheEdge = budget.IsScarce;
        budget.TryCharge(1, withCredit: true).ShouldBe(1);
        bool pastTheEdge = budget.IsScarce;
        budget.Release(1);
        bool backAtTheEdge = budget.IsScarce;
        budget.ChargeOver(200);
        bool overTheLimit = budget.IsScarce;
        budget.Release(900);

        // Assert
        atTheEdge.ShouldBeFalse();
        pastTheEdge.ShouldBeTrue();
        backAtTheEdge.ShouldBeFalse();
        overTheLimit.ShouldBeTrue();
        budget.IsScarce.ShouldBeFalse();
        budget.Total.ShouldBe(0);
    }

    /// <summary>
    /// Proves what a connection gives back of its unused credit when bytes have left its queue: everything when
    /// nothing waits for it any more or the total is scarce; otherwise nothing below two chunks, and from two chunks
    /// on all but one, also when the credit and the bytes that left the queue are together more than an
    /// <see cref="int"/> holds.
    /// </summary>
    [Fact]
    public void GetCreditToReturn_BytesLeftTheQueue_KeepsACreditOnlyWhileSomethingWaitsFarFromTheLimit()
    {
        // Arrange
        const int Chunk = OutgoingBudget.ChunkBytes;
        OutgoingBudget plenty = new(limit: 1L << 30);
        OutgoingBudget scarce = new(limit: 800);
        scarce.TryCharge(701, withCredit: true).ShouldBe(701);

        // Act
        long nothingWaits = plenty.GetCreditToReturn(500, nothingWaits: true);
        long belowTwoChunks = plenty.GetCreditToReturn((2 * Chunk) - 1, nothingWaits: false);
        long twoChunks = plenty.GetCreditToReturn(2 * Chunk, nothingWaits: false);
        long more = plenty.GetCreditToReturn((3 * Chunk) + 7, nothingWaits: false);
        long moreThanAnInt = plenty.GetCreditToReturn(int.MaxValue + 100L, nothingWaits: false);
        long nearTheLimit = scarce.GetCreditToReturn(500, nothingWaits: false);

        // Assert
        nothingWaits.ShouldBe(500);
        belowTwoChunks.ShouldBe(0);
        twoChunks.ShouldBe(Chunk);
        more.ShouldBe((2 * Chunk) + 7);
        moreThanAnInt.ShouldBe(int.MaxValue + 100L - Chunk);
        nearTheLimit.ShouldBe(500);
    }

    /// <summary>
    /// Proves that a release of more bytes than an <see cref="int"/> holds takes them away: what waits for a
    /// connection and the credit it holds can together be that much, and a figure that wrapped round to a negative
    /// number would add to the total what it should take out.
    /// </summary>
    [Fact]
    public void Release_MoreBytesThanAnIntHolds_TakesThemAway()
    {
        // Arrange
        const long Counted = int.MaxValue + 20_000L;
        OutgoingBudget budget = new(limit: long.MaxValue);
        budget.ChargeOver(int.MaxValue);
        budget.ChargeOver(20_000);

        // Act
        long before = budget.Total;
        budget.Release(Counted);

        // Assert
        before.ShouldBe(Counted);
        budget.Total.ShouldBe(0);
    }

    /// <summary>
    /// Proves that the scarce flag says what the total is once two changes that met at its boundary have ended,
    /// whichever thread came to record its change last: round after round one thread takes the total across the
    /// boundary while another brings it back. A flag that each thread set from its own change alone is left wrong
    /// by the thread that changed the total first and recorded that last, and stays wrong until the total changes
    /// again, which near the limit can be a long time for connections that queue out of the credit they kept.
    /// </summary>
    /// <param name="endsScarce">
    /// Whether the total is scarce between the rounds: <see langword="true"/> for a release that leaves the last
    /// eighth of the limit while a charge enters it again, <see langword="false"/> for a charge that enters it
    /// while a release leaves it again.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task IsScarce_TwoChangesMeetAtTheBoundary_IsRightOnceBothHaveEnded(bool endsScarce)
    {
        // Arrange
        const int Rounds = 200_000;
        const int Bytes = OutgoingBudget.ChunkBytes;
        const long Limit = 1L << 20;
        const int NotScarce = (int)(Limit - (Limit >> 3));
        OutgoingBudget budget = new(Limit);
        budget.ChargeOver(endsScarce ? NotScarce + Bytes : NotScarce);
        bool startsRight = budget.IsScarce == endsScarce;
        int go = 0;
        int done = 0;
        int wrong = 0;
        using CancellationTokenSource stop = new();
        Task other = Task.Run(() =>
        {
            for (int round = 1; round <= Rounds; round++)
            {
                SpinWait wait = default;
                while (Volatile.Read(ref go) != round)
                {
                    if (stop.IsCancellationRequested)
                    {
                        return;
                    }

                    wait.SpinOnce(sleep1Threshold: -1);
                }

                if (endsScarce)
                {
                    budget.TryCharge(Bytes, withCredit: true).ShouldBe(Bytes);
                }
                else
                {
                    budget.Release(Bytes);
                }

                Volatile.Write(ref done, round);
            }
        });

        // Act
        try
        {
            for (int round = 1; round <= Rounds && !other.IsCompleted; round++)
            {
                Volatile.Write(ref go, round);

                // A few spins, different from round to round, so that the two changes meet in every order.
                Thread.SpinWait(round & 15);
                if (endsScarce)
                {
                    budget.Release(Bytes);
                }
                else
                {
                    budget.TryCharge(Bytes, withCredit: true).ShouldBe(Bytes);
                }

                SpinWait wait = default;
                while (Volatile.Read(ref done) != round && !other.IsCompleted)
                {
                    wait.SpinOnce(sleep1Threshold: -1);
                }

                wrong += budget.IsScarce == endsScarce ? 0 : 1;
            }
        }
        finally
        {
            await stop.CancelAsync();
        }

        await other.Within("The other thread");

        // Assert
        startsRight.ShouldBeTrue();
        wrong.ShouldBe(0);
        budget.Total.ShouldBe(endsScarce ? NotScarce + Bytes : NotScarce);
    }

    /// <summary>
    /// Proves that with the limit at <see cref="long.MaxValue"/> and the total near it, a charge that would pass it is
    /// refused rather than wrapping the total round to a negative number that passes for room, and that
    /// <see cref="OutgoingBudget.HasRoom"/> does not wrap either.
    /// </summary>
    [Fact]
    public void TryCharge_TotalNearLongMaxValue_RefusesWithoutWrapping()
    {
        // Arrange
        OutgoingBudget budget = new(long.MaxValue);
        SetTotal(budget, long.MaxValue - 10);

        // Act
        bool hasRoom = budget.HasRoom(100);
        int passes = budget.TryCharge(100, withCredit: true);
        long afterRefusal = budget.Total;
        int fitsExactly = budget.TryCharge(10, withCredit: true);

        // Assert
        hasRoom.ShouldBeFalse();
        passes.ShouldBe(0);
        afterRefusal.ShouldBe(long.MaxValue - 10);
        fitsExactly.ShouldBe(10);
        budget.Total.ShouldBe(long.MaxValue);
    }

    /// <summary>
    /// Proves that the shortfall is by how much a charge would pass the limit, zero when it fits exactly and
    /// negative when room would be left, counts nothing, and does not wrap with the limit at
    /// <see cref="long.MaxValue"/>.
    /// </summary>
    [Fact]
    public void GetShortfall_ChargeWouldPassTheLimit_TellsTheBytesMissing()
    {
        // Arrange
        OutgoingBudget budget = new(100);
        budget.TryCharge(60, withCredit: true).ShouldBe(60);
        OutgoingBudget unbounded = new(long.MaxValue);
        SetTotal(unbounded, long.MaxValue - 10);

        // Act
        long passes = budget.GetShortfall(50);
        long fitsExactly = budget.GetShortfall(40);
        long fits = budget.GetShortfall(30);
        long nearTheEnd = unbounded.GetShortfall(100);
        long farFromTheEnd = new OutgoingBudget(long.MaxValue).GetShortfall(int.MaxValue);

        // Assert
        passes.ShouldBe(10);
        fitsExactly.ShouldBe(0);
        fits.ShouldBe(-10);
        nearTheEnd.ShouldBe(90);
        farFromTheEnd.ShouldBe(int.MaxValue - long.MaxValue);
        budget.Total.ShouldBe(60);
    }

    /// <summary>
    /// Proves, with four threads that charge and release at the limit while a fifth reads the total, that the total is
    /// never seen past the limit, though only one of the charges fits at a time and the others are refused: a refused charge is never counted, so another thread never looks for room that is
    /// there. Ends with the total at 0.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task TryCharge_ManyThreadsAtTheLimit_TotalIsNeverSeenPastIt()
    {
        // Arrange
        const long Limit = 1_000;
        const int Chargers = 4;
        const int Rounds = 1_000_000;
        OutgoingBudget budget = new(Limit);
        using CancellationTokenSource done = new();
        long highest = 0;

        // Act
        Task reader = Task.Run(() =>
        {
            while (!done.IsCancellationRequested)
            {
                highest = Math.Max(highest, budget.Total);
            }
        });
        Task[] chargers = new Task[Chargers];
        for (int c = 0; c < Chargers; c++)
        {
            chargers[c] = Task.Run(() =>
            {
                for (int round = 0; round < Rounds; round++)
                {
                    if (budget.TryCharge(600, withCredit: true) != 0)
                    {
                        budget.Release(600);
                    }
                }
            });
        }

        await Task.WhenAll(chargers).Within("The chargers");
        await done.CancelAsync();
        await reader.Within("The reader");

        // Assert
        highest.ShouldBeLessThanOrEqualTo(Limit);
        budget.Total.ShouldBe(0);
    }

    /// <summary>
    /// Proves that the total shares its cache line with nothing, whatever the address of the object and with lines
    /// of up to 128 bytes: every other field begins at least 128 bytes before it, counted from the 8 bytes the
    /// field lies in, and the object ends at least 128 bytes after it begins.
    /// </summary>
    [Fact]
    public void Total_AnyOtherField_NeverSharesItsCacheLine()
    {
        // Arrange
        const int Line = 128;
        const BindingFlags Fields = BindingFlags.Instance | BindingFlags.NonPublic | BindingFlags.Public;
        int size = typeof(OutgoingBudget).StructLayoutAttribute.ShouldNotBeNull().Size;
        int total = OffsetOf(typeof(OutgoingBudget).GetField("_total", Fields).ShouldNotBeNull());

        // Act
        List<int> others = [];
        foreach (FieldInfo field in typeof(OutgoingBudget).GetFields(Fields))
        {
            if (!string.Equals(field.Name, "_total", StringComparison.Ordinal))
            {
                others.Add(OffsetOf(field) & ~7);
            }
        }

        // Assert
        others.ShouldNotBeEmpty();
        others.ShouldAllBe(offset => total - offset >= Line);
        (size - total).ShouldBeGreaterThanOrEqualTo(Line);
    }

    /// <summary>
    /// Reads where a field of a type with an explicit layout lies.
    /// </summary>
    /// <param name="field">
    /// The field.
    /// </param>
    /// <returns>
    /// The field's offset from the first field, in bytes.
    /// </returns>
    private static int OffsetOf(FieldInfo field) => field.GetCustomAttribute<FieldOffsetAttribute>().ShouldNotBeNull().Value;

    /// <summary>
    /// Sets a budget's total directly, to a figure no test could reach by charging bytes an int at a time.
    /// </summary>
    /// <param name="budget">
    /// The budget.
    /// </param>
    /// <param name="total">
    /// The total.
    /// </param>
    private static void SetTotal(OutgoingBudget budget, long total) =>
        typeof(OutgoingBudget).GetField("_total", BindingFlags.Instance | BindingFlags.NonPublic).ShouldNotBeNull()
            .SetValue(budget, total);
}
