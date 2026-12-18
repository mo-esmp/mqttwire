using System.Runtime.CompilerServices;
using Microsoft.AspNetCore.Http;
using MqttWire.Server;
using MqttWire.Server.Internal;
using MqttWire.Tests.Link;

namespace MqttWire.Tests.Server;

/// <summary>
/// Measures what an idle, connected connection costs over the in-memory link (plan decision 18): at most 768 bytes,
/// which leaves 256 of the 1 KB target for the <c>WebSocketLink</c> and its parked wait. The cost is the difference
/// between two readings of the managed heap: one with 2,000 sets of the test's own scaffolding alone (a
/// <see cref="MemoryLink"/>, the HTTP context and its cancellation source, the <see cref="TestConnection"/>), and one
/// with 2,000 more sets that carry a connected, idle connection each.
/// </summary>
/// <remarks>
/// The heap is the process's, so anything else that allocates between two readings is charged to the connections.
/// Two things keep that out. First, the class is in a collection whose definition disables parallelization: xUnit 2.9
/// runs every parallel collection of the assembly first, and only when they have all finished runs the collections
/// that disable it, one at a time, so no other test of <c>MqttWire.Tests</c> runs while this one measures. Work a
/// finished test left behind (a continuation, a finalizer) can still allocate, so, second, each reading follows full
/// blocking, compacting collections and <see cref="GC.WaitForPendingFinalizers"/>, and the whole measurement is
/// taken up to <see cref="MaxAttempts"/> times, the smallest figure counting. Noise mostly adds bytes (something
/// else allocated between two readings), so the smallest figure is the closest to the true cost. It can also take
/// bytes away, when something transient was alive at the baseline reading and gone at the last one; spread over
/// 2,000 connections that is a few bytes per connection at most, far less than the room between the figure
/// measured and the bound, so the bound is not loosened by it.
/// </remarks>
[Collection(nameof(IdleCostTests))]
[CollectionDefinition(nameof(IdleCostTests), DisableParallelization = true)]
public sealed class IdleCostTests
{
    /// <summary>
    /// The number of connections measured, and of scaffolding sets in the baseline.
    /// </summary>
    private const int Count = 2_000;

    /// <summary>
    /// The most an idle, connected connection may cost, in bytes.
    /// </summary>
    private const int MaxBytesPerConnection = 768;

    /// <summary>
    /// The most the connection object itself may take, in bytes: the 248 it takes on a 64-bit runtime, and took
    /// before it kept its credit in the server's total (the design of credit in chunks, 5.7).
    /// </summary>
    private const int MaxConnectionObjectBytes = 248;

    /// <summary>
    /// The most times the measurement is taken; it stops at the first figure within the bound.
    /// </summary>
    private const int MaxAttempts = 3;

    /// <summary>
    /// The number of connections that hold a burst at once in the test of what the pools keep: four times what a
    /// pool retains, so that an amount that grew with connections would be four times an amount that is fixed.
    /// </summary>
    private const int PoolTestCount = 4 * ServerLimits.MaxPooledObjects;

    /// <summary>
    /// The most the server's pools may keep after a burst, in bytes: 1 MiB. The pools retain at most
    /// <see cref="ServerLimits.MaxPooledObjects"/> objects of each kind, and a retained set of exchange records
    /// is about 600 bytes.
    /// </summary>
    private const int MaxPoolBytes = 1_048_576;

    /// <summary>
    /// The payload of the burst's messages, shared by all of them: 256 bytes, as in the benchmark.
    /// </summary>
    private static readonly byte[] s_burstPayload = new byte[256];

    /// <summary>
    /// Proves that 2,000 connected, idle connections whose host keeps no state cost at most 768 bytes each beyond the
    /// test's own scaffolding, also on a server with a meter factory whose instruments a listener listens to (the
    /// design of metrics, 9.1 item 9).
    /// </summary>
    /// <param name="metered">
    /// Whether the server has a meter factory, and a listener listens to its instruments.
    /// </param>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Connect_TwoThousandIdleConnections_KeepAtMost768BytesEach(bool metered)
    {
        // Arrange
        List<long> figures = [];
        long smallest = long.MaxValue;

        // Act
        for (int attempt = 0; attempt < MaxAttempts && smallest > MaxBytesPerConnection; attempt++)
        {
            long perConnection = await MeasureBytesPerConnectionAsync(afterActivity: false, metered);
            figures.Add(perConnection);
            smallest = Math.Min(smallest, perConnection);
        }

        // Assert
        smallest.ShouldBeLessThanOrEqualTo(MaxBytesPerConnection,
            $"An idle connection cost {smallest} bytes (the smallest of {figures.Count} measurements: "
            + $"{string.Join(", ", figures)} bytes per connection); the bound is {MaxBytesPerConnection}.");
    }

    /// <summary>
    /// Proves that the connection object itself is no larger than it was before it kept its credit in the server's
    /// total, 248 bytes on a 64-bit runtime: a host that does not set
    /// <see cref="MqttWireServerOptions.MaxTotalOutgoingBytes"/> pays no memory for a field it never uses.
    /// </summary>
    [Fact]
    public void Connection_ObjectItself_TakesNoMoreThanItDidBeforeItHeldCredit()
    {
        // Arrange: the first object of a type made this way costs the runtime allocations of its own.
        _ = RuntimeHelpers.GetUninitializedObject(typeof(MqttWireConnection));

        // Act
        long before = GC.GetAllocatedBytesForCurrentThread();
        object connection = RuntimeHelpers.GetUninitializedObject(typeof(MqttWireConnection));
        long bytes = GC.GetAllocatedBytesForCurrentThread() - before;
        GC.KeepAlive(connection);

        // Assert
        bytes.ShouldBeGreaterThan(0);
        bytes.ShouldBeLessThanOrEqualTo(MaxConnectionObjectBytes);
    }

    /// <summary>
    /// Proves that a connection costs MqttWire no more after activity than the bound for one that has done nothing
    /// (design goal 2, "before and after activity alike"): 2,000 connections each publish at QoS 0 and at QoS 2,
    /// all hold a burst of ten unacknowledged messages at QoS 1 at the same moment, acknowledge it, and then keep
    /// at most 768 bytes each. The server's pools are at their cap before the first reading, so that what they
    /// keep, which is fixed, is not counted as the connections'; the next test bounds it.
    /// </summary>
    [Fact]
    public async Task Activity_TwoThousandConnectionsHoldABurstAtOnceThenQuiet_KeepAtMost768BytesEach()
    {
        // Arrange
        List<long> figures = [];
        long smallest = long.MaxValue;

        // Act
        for (int attempt = 0; attempt < MaxAttempts && smallest > MaxBytesPerConnection; attempt++)
        {
            long perConnection = await MeasureBytesPerConnectionAsync(afterActivity: true);
            figures.Add(perConnection);
            smallest = Math.Min(smallest, perConnection);
        }

        // Assert
        smallest.ShouldBeLessThanOrEqualTo(MaxBytesPerConnection,
            $"A connection that is quiet after activity cost {smallest} bytes (the smallest of {figures.Count} "
            + $"measurements: {string.Join(", ", figures)} bytes per connection); the bound is {MaxBytesPerConnection}.");
    }

    /// <summary>
    /// Proves that what the server's pools keep after a burst is a fixed amount and not one per connection: after
    /// 4,096 connections, four times what a pool retains, held a burst of ten unacknowledged messages at the same
    /// moment and acknowledged it, the heap is at most 1 MiB larger than before the burst. An amount of 300 bytes
    /// per connection, which is what the pools' share comes to at 2,000 connections, would be over that.
    /// </summary>
    [Fact]
    public void Activity_FourThousandConnectionsHoldABurstAtOnce_ThePoolsKeepAtMostOneMebibyte()
    {
        // Arrange
        List<long> figures = [];
        long smallest = long.MaxValue;

        // Act
        for (int attempt = 0; attempt < MaxAttempts && smallest > MaxPoolBytes; attempt++)
        {
            long kept = MeasureBytesKeptAfterBurst();
            figures.Add(kept);
            smallest = Math.Min(smallest, kept);
        }

        // Assert
        smallest.ShouldBeLessThanOrEqualTo(MaxPoolBytes,
            $"After a burst that {PoolTestCount} connections held at once the heap was {smallest} bytes larger (the "
            + $"smallest of {figures.Count} measurements: {string.Join(", ", figures)}); the bound is {MaxPoolBytes}.");
    }

    /// <summary>
    /// Measures once, on a server of its own, how much larger the heap is after a burst that every connection held
    /// at the same moment than it was with the same connections idle.
    /// </summary>
    /// <returns>
    /// The bytes the burst left behind: what the server's pools keep, and anything a connection kept.
    /// </returns>
    private static long MeasureBytesKeptAfterBurst()
    {
        ServerHarness harness = ServerHarness.Create();
        harness.Handler.Connect = static (_, _) => ValueTask.FromResult(MqttConnectResult.Accept(state: null));

        // One connection goes through the activity first, so that what is created once is in both readings.
        TestConnection warmUp = harness.Connect("warm-up");
        RunActivity(harness, warmUp, "warm-up");
        TestConnection[] connected = new TestConnection[PoolTestCount];
        for (int i = 0; i < PoolTestCount; i++)
        {
            connected[i] = harness.Connect($"c{i}");
        }

        ForgetCalls(harness);
        long idle = ReadHeap();
        HoldBurstAtOnce(harness, connected, "c");
        ForgetCalls(harness);
        long afterBurst = ReadHeap();
        harness.Server.ConnectionCount.ShouldBe(PoolTestCount + 1);
        GC.KeepAlive(warmUp);
        GC.KeepAlive(connected);
        return afterBurst - idle;
    }

    /// <summary>
    /// Takes the measurement once, on a server of its own: a warm-up connection, then the heap with nothing more,
    /// with 2,000 sets of scaffolding, and with 2,000 connected, idle connections besides.
    /// </summary>
    /// <param name="afterActivity">
    /// Whether the figure is that of a connection that is quiet after activity. Then the warm-up connection goes
    /// through <see cref="RunActivity"/>, as many connections as a pool retains hold a burst at once and stay
    /// connected, so that the server's pools are at their cap in every reading, and the 2,000 connections hold a
    /// burst at once before the last reading.
    /// </param>
    /// <param name="metered">
    /// Whether the server has a meter factory, whose instruments a <see cref="MeterCapture"/> listens to from before
    /// the first reading to after the last; the factory and the capture are made before the server, and so are in
    /// every reading.
    /// </param>
    /// <returns>
    /// The bytes per connection beyond the scaffolding; at least the true cost, more when something else allocated
    /// between the readings.
    /// </returns>
    private static async Task<long> MeasureBytesPerConnectionAsync(bool afterActivity, bool metered = false)
    {
        using TestMeterFactory? meters = metered ? new TestMeterFactory() : null;
        using MeterCapture? capture = meters is null ? null : new MeterCapture(meters);
        ServerHarness harness = ServerHarness.Create(meters: meters);
        harness.Handler.Connect = static (_, _) => ValueTask.FromResult(MqttConnectResult.Accept(state: null));

        // One connection first, so that what is created once (the JIT's work, the pool's buffers, the statics) is in
        // every reading.
        TestConnection warmUp = harness.Connect("warm-up");
        TestConnection[] poolFillers = [];
        if (afterActivity)
        {
            RunActivity(harness, warmUp, "warm-up");

            // What the pools keep is fixed, at most this many objects of each kind, and is here from now on.
            poolFillers = new TestConnection[ServerLimits.MaxPooledObjects];
            for (int i = 0; i < poolFillers.Length; i++)
            {
                poolFillers[i] = harness.Connect($"w{i}");
            }

            HoldBurstAtOnce(harness, poolFillers, "w");
        }

        ForgetCalls(harness);
        long empty = ReadHeap();
        TestConnection[] baseline = new TestConnection[Count];
        for (int i = 0; i < Count; i++)
        {
            baseline[i] = CreateScaffolding(harness);
        }

        long scaffoldingAlone = ReadHeap();
        TestConnection[] connected = new TestConnection[Count];
        for (int i = 0; i < Count; i++)
        {
            connected[i] = harness.Connect($"c{i}");
        }

        if (afterActivity)
        {
            HoldBurstAtOnce(harness, connected, "c");
        }

        ForgetCalls(harness);
        long withConnected = ReadHeap();
        harness.Server.ConnectionCount.ShouldBe(Count + 1 + poolFillers.Length);
        GC.KeepAlive(warmUp);
        GC.KeepAlive(poolFillers);
        GC.KeepAlive(baseline);
        GC.KeepAlive(connected);
        // The scaffolding is subtracted once, not twice: the 2,000 connections do not use the 2,000 sets created
        // above, each brings a set of its own (harness.Connect creates the link, the context and the test
        // connection). So the last step added 2,000 sets and 2,000 connections, and the first measured 2,000 sets.
        long scaffoldingBytes = scaffoldingAlone - empty;
        await harness.StopAsync();
        return (withConnected - scaffoldingAlone - scaffoldingBytes) / Count;
    }

    /// <summary>
    /// The activity of the benchmark (design 6.14 item 3) on one connection: it publishes one message at QoS 0 and
    /// one at QoS 2, with the full exchange, and receives ten messages of 256 bytes at QoS 1, which it acknowledges.
    /// The link is emptied after every step, so the test's own link never grows, and the connection is asserted to
    /// hold nothing at the end.
    /// </summary>
    /// <param name="harness">
    /// The harness.
    /// </param>
    /// <param name="connection">
    /// The connected test connection.
    /// </param>
    /// <param name="clientId">
    /// Its client id, by which the server finds it: the handler's own records may have been forgotten.
    /// </param>
    private static void RunActivity(ServerHarness harness, TestConnection connection, string clientId)
    {
        ReceiveBurst(harness, connection, clientId);
        AcknowledgeBurst(harness, connection, clientId);
        harness.AssertBounds();
    }

    /// <summary>
    /// The activity on many connections, as the benchmark runs it: every connection holds its burst
    /// unacknowledged at the same moment, so each needs exchange records of its own, and only then do they
    /// acknowledge. One connection after the other would be served by a single pooled object.
    /// </summary>
    /// <param name="harness">
    /// The harness.
    /// </param>
    /// <param name="connections">
    /// The connected test connections, whose client ids are <paramref name="clientIdPrefix"/> followed by their
    /// index.
    /// </param>
    /// <param name="clientIdPrefix">
    /// What the client ids start with.
    /// </param>
    private static void HoldBurstAtOnce(ServerHarness harness, TestConnection[] connections, string clientIdPrefix)
    {
        for (int i = 0; i < connections.Length; i++)
        {
            ReceiveBurst(harness, connections[i], $"{clientIdPrefix}{i}");
        }

        // The bounds are looked at once for each half, not after every packet: the harness walks every connection
        // each time, which over thousands of connections and tens of packets each would take minutes.
        harness.AssertBounds();
        for (int i = 0; i < connections.Length; i++)
        {
            AcknowledgeBurst(harness, connections[i], $"{clientIdPrefix}{i}");
        }

        harness.AssertBounds();
    }

    /// <summary>
    /// The first half of the activity on one connection: it publishes one message at QoS 0 and one at QoS 2, with
    /// the full exchange, and is sent ten messages of 256 bytes at QoS 1, which it leaves unacknowledged. The
    /// connection then holds exchange records for the ten deliveries.
    /// </summary>
    /// <param name="harness">
    /// The harness.
    /// </param>
    /// <param name="connection">
    /// The connected test connection.
    /// </param>
    /// <param name="clientId">
    /// Its client id, by which the server finds it: the handler's own records may have been forgotten.
    /// </param>
    private static void ReceiveBurst(ServerHarness harness, TestConnection connection, string clientId)
    {
        harness.Server.TryGetConnection(clientId, out MqttWireConnection? found).ShouldBeTrue();
        MqttWireConnection server = found.ShouldNotBeNull();
        connection.Link.Deliver(ServerPackets.BuildPublish(MqttQoS.AtMostOnce, "a/b"u8, packetIdentifier: 0, properties: [], "hi"u8));
        connection.Link.Deliver(ServerPackets.BuildPublish(MqttQoS.ExactlyOnce, "a/b"u8, packetIdentifier: 1, properties: [], "hi"u8));
        connection.TakeWritten().ShouldBe(ServerPackets.PubRec(1));
        connection.Link.Deliver(ServerPackets.PubRel(1));
        connection.TakeWritten().ShouldBe(ServerPackets.PubComp(1));
        for (int message = 0; message < 10; message++)
        {
            server.TrySend(ServerHarness.Topic, s_burstPayload, MqttQoS.AtLeastOnce).ShouldBe(MqttSendResult.Taken);
        }

        connection.TakeWritten().Length.ShouldBeGreaterThan(10 * s_burstPayload.Length);
        server.GetCounts().DeliveryRecords.ShouldBe(10);
    }

    /// <summary>
    /// The second half of the activity on one connection: it acknowledges the ten messages of
    /// <see cref="ReceiveBurst"/>, after which the connection is asserted to hold nothing.
    /// </summary>
    /// <param name="harness">
    /// The harness.
    /// </param>
    /// <param name="connection">
    /// The connected test connection.
    /// </param>
    /// <param name="clientId">
    /// Its client id, by which the server finds it.
    /// </param>
    private static void AcknowledgeBurst(ServerHarness harness, TestConnection connection, string clientId)
    {
        harness.Server.TryGetConnection(clientId, out MqttWireConnection? found).ShouldBeTrue();
        MqttWireConnection server = found.ShouldNotBeNull();
        for (ushort identifier = 1; identifier <= 10; identifier++)
        {
            connection.Link.Deliver(ServerPackets.PubAck(identifier));
        }

        connection.TakeWritten().ShouldBeEmpty();
        server.GetCounts().ShouldBe(ServerHarness.Idle);
    }

    /// <summary>
    /// Reads the size of the managed heap after full, blocking, compacting collections with the pending finalizers
    /// run in between, so that neither garbage nor objects waiting for their finalizer are counted.
    /// </summary>
    /// <returns>
    /// The bytes the heap holds.
    /// </returns>
    private static long ReadHeap()
    {
        GC.Collect(GC.MaxGeneration, GCCollectionMode.Forced, blocking: true, compacting: true);
        GC.WaitForPendingFinalizers();
        GC.Collect(GC.MaxGeneration, GCCollectionMode.Forced, blocking: true, compacting: true);
        return GC.GetTotalMemory(forceFullCollection: true);
    }

    /// <summary>
    /// Creates what the harness creates around a connection, without the connection: a link, an HTTP context with
    /// its cancellation source, with the members the connect phase reads already created, and a test connection.
    /// </summary>
    /// <param name="harness">
    /// The harness the test connection belongs to.
    /// </param>
    /// <returns>
    /// The test connection, whose run has completed and which no server knows.
    /// </returns>
    private static TestConnection CreateScaffolding(ServerHarness harness)
    {
        MemoryLink link = new();
        CancellationTokenSource requestAborted = new();
        DefaultHttpContext httpContext = new() { RequestAborted = requestAborted.Token };
        _ = httpContext.Connection.RemoteIpAddress;
        _ = httpContext.Connection.RemotePort;
        _ = httpContext.Request.IsHttps;
        return new TestConnection(harness, link, Task.CompletedTask, requestAborted, httpContext);
    }

    /// <summary>
    /// Empties the handler's records, the test's own, so that they are not counted as the connections' cost.
    /// </summary>
    /// <param name="harness">
    /// The harness.
    /// </param>
    private static void ForgetCalls(ServerHarness harness) => harness.Handler.Forget();
}
