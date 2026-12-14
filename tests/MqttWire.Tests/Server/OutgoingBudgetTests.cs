using System.Reflection;
using MqttWire.Server.Internal;

namespace MqttWire.Tests.Server;

/// <summary>
/// Tests of <see cref="OutgoingBudget"/>, the server's count of the bytes waiting for all connections (the design of
/// the limits across connections, 5.2): a charge that does not fit is never counted, not even for a moment, and no
/// limit, <see cref="long.MaxValue"/> included, makes its arithmetic overflow.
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
        bool fits = budget.TryCharge(60);
        bool passes = budget.TryCharge(41);
        long afterRefusal = budget.Total;
        bool fitsExactly = budget.TryCharge(40);
        budget.Release(30);

        // Assert
        fits.ShouldBeTrue();
        passes.ShouldBeFalse();
        afterRefusal.ShouldBe(60);
        fitsExactly.ShouldBeTrue();
        budget.Total.ShouldBe(70);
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
        bool passes = budget.TryCharge(100);
        long afterRefusal = budget.Total;
        bool fitsExactly = budget.TryCharge(10);

        // Assert
        hasRoom.ShouldBeFalse();
        passes.ShouldBeFalse();
        afterRefusal.ShouldBe(long.MaxValue - 10);
        fitsExactly.ShouldBeTrue();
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
        budget.TryCharge(60).ShouldBeTrue();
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
                    if (budget.TryCharge(600))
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
