using MqttWire.Server.Internal;

namespace MqttWire.Tests.Server;

/// <summary>
/// Tests of the cells that count the server's messages and bytes (the design of metrics, 7.2): one cell for each
/// processor, added to without a lock and summed with volatile reads.
/// </summary>
public sealed class TrafficCellsTests
{
    /// <summary>
    /// How many threads add at once in the test of the threads.
    /// </summary>
    private const int Adders = 8;

    /// <summary>
    /// How many times each thread adds.
    /// </summary>
    private const int AddsPerThread = 100_000;

    /// <summary>
    /// The amount each add of bytes adds.
    /// </summary>
    private const int BytesPerAdd = 87;

    /// <summary>
    /// Proves that each of the four kinds keeps its own sum.
    /// </summary>
    [Fact]
    public void Sum_AfterAddsOfEveryKind_KeepsThemApart()
    {
        // Arrange
        TrafficCells cells = new(cells: 4);

        // Act
        cells.Add(TrafficKind.ReceivedMessages, 1);
        cells.Add(TrafficKind.ReceivedBytes, 20);
        cells.Add(TrafficKind.ReceivedBytes, 3);
        cells.Add(TrafficKind.SentMessages, 5);
        cells.Add(TrafficKind.SentBytes, 300);

        // Assert
        cells.Sum(TrafficKind.ReceivedMessages).ShouldBe(1);
        cells.Sum(TrafficKind.ReceivedBytes).ShouldBe(23);
        cells.Sum(TrafficKind.SentMessages).ShouldBe(5);
        cells.Sum(TrafficKind.SentBytes).ShouldBe(300);
    }

    /// <summary>
    /// Proves that adds from many threads lose nothing, and that a sum taken while they add is never less than the
    /// one before it.
    /// </summary>
    /// <param name="count">
    /// The number of cells.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    [InlineData(64)]
    public async Task Add_FromManyThreadsWhileAnotherSums_NeverGoesBackAndEndsExact(int count)
    {
        // Arrange
        TrafficCells cells = new(count);
        using CancellationTokenSource stop = new();
        using Barrier start = new(Adders + 1);
        Task<bool> summing = Task.Factory.StartNew(() => SumsNeverGoBack(cells, start, stop.Token),
            CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);

        // Act
        Task[] adding = new Task[Adders];
        for (int thread = 0; thread < Adders; thread++)
        {
            adding[thread] = Task.Factory.StartNew(() => AddMany(cells, start), CancellationToken.None,
                TaskCreationOptions.LongRunning, TaskScheduler.Default);
        }

        await Task.WhenAll(adding).Within("The threads that add");
        await stop.CancelAsync();
        bool neverWentBack = await summing.WaitAsync(BoundedWaits.Limit);

        // Assert
        neverWentBack.ShouldBeTrue();
        cells.Sum(TrafficKind.ReceivedMessages).ShouldBe(800_000);
        cells.Sum(TrafficKind.ReceivedBytes).ShouldBe(69_600_000);
        cells.Sum(TrafficKind.SentMessages).ShouldBe(0);
        cells.Sum(TrafficKind.SentBytes).ShouldBe(0);
    }

    /// <summary>
    /// Proves that the cells made for this machine are a power of two, from 1 to 64: <c>Create</c> does not throw,
    /// and it takes the adds of every kind.
    /// </summary>
    [Fact]
    public void Create_ForThisMachine_IsAPowerOfTwoUpTo64()
    {
        // Arrange
        int expected = (int)Math.Min(64, System.Numerics.BitOperations.RoundUpToPowerOf2((uint)Environment.ProcessorCount));

        // Act
        TrafficCells cells = TrafficCells.Create();
        cells.Add(TrafficKind.SentBytes, 7);

        // Assert
        cells.Count.ShouldBe(expected);
        System.Numerics.BitOperations.IsPow2(cells.Count).ShouldBeTrue();
        cells.Count.ShouldBeInRange(1, 64);
        cells.Sum(TrafficKind.SentBytes).ShouldBe(7);
    }

    /// <summary>
    /// Proves that a number of cells that is not a power of two, or is over 64, is refused.
    /// </summary>
    /// <param name="count">
    /// The number of cells.
    /// </param>
    [Theory]
    [InlineData(3)]
    [InlineData(0)]
    [InlineData(128)]
    public void Constructor_NotAPowerOfTwoOrOver64_Throws(int count)
    {
        // Arrange
        Func<TrafficCells> create = () => new TrafficCells(count);

        // Act
        ArgumentOutOfRangeException thrown = Should.Throw<ArgumentOutOfRangeException>(create);

        // Assert
        thrown.ParamName.ShouldBe("cells");
    }

    /// <summary>
    /// Adds 1 message and <see cref="BytesPerAdd"/> bytes received, <see cref="AddsPerThread"/> times, once every
    /// thread is ready.
    /// </summary>
    /// <param name="cells">
    /// The cells.
    /// </param>
    /// <param name="start">
    /// The barrier every thread meets at first.
    /// </param>
    private static void AddMany(TrafficCells cells, Barrier start)
    {
        start.SignalAndWait(BoundedWaits.Limit);
        for (int add = 0; add < AddsPerThread; add++)
        {
            cells.Add(TrafficKind.ReceivedMessages, 1);
            cells.Add(TrafficKind.ReceivedBytes, BytesPerAdd);
        }
    }

    /// <summary>
    /// Sums the messages and the bytes received over and over, until it is stopped, and tells whether a sum was ever
    /// less than the one before it.
    /// </summary>
    /// <param name="cells">
    /// The cells.
    /// </param>
    /// <param name="start">
    /// The barrier every thread meets at first.
    /// </param>
    /// <param name="stop">
    /// Fires when the threads that add have ended.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when no sum went back; <see langword="false"/> at the first that did.
    /// </returns>
    private static bool SumsNeverGoBack(TrafficCells cells, Barrier start, CancellationToken stop)
    {
        start.SignalAndWait(BoundedWaits.Limit);
        long messages = 0;
        long bytes = 0;
        while (!stop.IsCancellationRequested)
        {
            long nextMessages = cells.Sum(TrafficKind.ReceivedMessages);
            long nextBytes = cells.Sum(TrafficKind.ReceivedBytes);
            if (nextMessages < messages || nextBytes < bytes)
            {
                return false;
            }

            messages = nextMessages;
            bytes = nextBytes;
        }

        return true;
    }
}
