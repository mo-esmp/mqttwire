using System.Buffers;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Reflection;
using MqttWire.Server;
using MqttWire.Server.Internal;
using MqttWire.Tests.Client;
using MqttWire.Tests.Codec;
using MqttWire.Tests.Link;

namespace MqttWire.Tests.Server;

/// <summary>
/// Proves the server's hot paths allocate nothing in steady state (AGENTS "Hot Paths", design 6.6): the read loop
/// receiving PINGREQ and PUBLISH at QoS 0, 1 and 2 with their answers, <c>TrySend</c> at QoS 0, a QoS 1 exchange, a
/// large payload written in pieces, deliveries and answers that wait behind a held write, a delivery that waits for
/// the client's window, the same sends over a link that leaves every write pending, the sweep over a thousand
/// connections, and a router's publishes, retained messages and subscribes. The paths that count a metric are measured
/// also on a server with a meter factory, with and without a listener (the design of metrics, 9.1 item 8), as are the
/// recording of an end and of a refusal, and a collection. Each test runs its work
/// <see cref="Iterations"/> times as a warm-up, so that every buffer, pool and queue has reached its size and the JIT
/// has done its work, then measures <see cref="Iterations"/> more in <see cref="MeasuredRounds"/> rounds, each the
/// difference of two readings of the allocated bytes of the current thread, and takes the smallest round for all of
/// them (<see cref="LeastAllocated"/>).
/// </summary>
/// <remarks>
/// All measured work runs on the test thread and completes synchronously: the in-memory link runs the read loop
/// inline and its writes complete at once, and a held write is released with the test runner's synchronization
/// context taken off the thread (<see cref="TestConnection.CompleteHeldWrites"/>), so that what follows it runs here.
/// A write that does not complete at once allocates nothing in the server, which awaits it with a pooled object; the
/// tests of that use a link whose pending writes share one source (<see cref="MemoryLink.PendWrites"/>) and complete
/// each write on this thread. A write held with <see cref="MemoryLink.HoldWrites"/> has a task of its own, which the
/// link allocates, so the tests that hold a write that way start it outside the measurement and measure only what is
/// added behind it. The server rents from
/// <see cref="ArrayPool{T}.Shared"/>, the handler records no calls, and the delivered packets, the expected bytes and
/// the link are all taken before the first reading. The tests run alone, not in parallel with others. In a Debug
/// build, which compiles every async state machine as a class, they check only what was sent and handled.
/// </remarks>
[Collection(nameof(ServerAllocationTests))]
[CollectionDefinition(nameof(ServerAllocationTests), DisableParallelization = true)]
public sealed class ServerAllocationTests
{
    /// <summary>
    /// The number of measured iterations, and of warm-up iterations before them.
    /// </summary>
    private const int Iterations = 1_000;

    /// <summary>
    /// The number of rounds the measured iterations are split into, each read on its own.
    /// </summary>
    private const int MeasuredRounds = 5;

    /// <summary>
    /// The iterations of one measured round.
    /// </summary>
    private const int RoundIterations = Iterations / MeasuredRounds;

    /// <summary>
    /// How many deliveries wait behind one held write: at most the queue capacity the server's pool keeps, so that
    /// the queue goes back to the pool and is reused.
    /// </summary>
    private const int DeliveriesPerHold = 50;

    /// <summary>
    /// How many answers wait behind one held write: fewer than the receive maximum the server announced, which the
    /// waiting PUBACKs count against.
    /// </summary>
    private const int AnswersPerHold = 200;

    /// <summary>
    /// The number of connections the sweep walks.
    /// </summary>
    private const int Connections = 1_000;

    /// <summary>
    /// The most rounds in which <see cref="Collect_OneConnectionOrAThousand_AllocatesTheSame"/> measures the
    /// collections of its two servers.
    /// </summary>
    private const int MaxCollectRounds = 5;

    /// <summary>
    /// The number of measurements one collection of every instrument of the server gives: one each for the open
    /// connections, the away sessions and the two of the queues, and two each, received and sent, for the messages
    /// and the bytes.
    /// </summary>
    private const int MeasurementsPerCollection = 8;

    /// <summary>
    /// The payload of the large delivery, written in pieces from the host's memory.
    /// </summary>
    private const int LargePayloadLength = 200_000;

    /// <summary>
    /// The writes of one large delivery: its header, then its payload in pieces of at most 64 KiB.
    /// </summary>
    private const int LargeDeliveryWrites = 5;

    /// <summary>
    /// What an array of the two bytes of "hi" takes on the heap of a 64-bit runtime: 24 bytes for the object's header,
    /// its type and its length, and the two bytes rounded up to eight.
    /// </summary>
    private const long PayloadCopyBytes = 32;

    /// <summary>
    /// The payload of the messages the tests send, "hi".
    /// </summary>
    private static readonly byte[] s_hi = "hi"u8.ToArray();

    /// <summary>
    /// Whether the server's assembly was built with optimizations, as it ships. A Debug build compiles every async
    /// method's state machine as a class, which the read loop then allocates, so there these tests check only what
    /// was sent and handled; CI runs them in Release.
    /// </summary>
    private static readonly bool s_serverIsOptimized =
        typeof(MqttWireServer).Assembly.GetCustomAttribute<DebuggableAttribute>()?.IsJITOptimizerDisabled != true;

    /// <summary>
    /// Proves receiving a PINGREQ and writing its PINGRESP allocates nothing in an optimized build: the read buffer is
    /// rented and returned, and the answer goes over the idle send path from a pooled buffer.
    /// </summary>
    [Fact]
    public void Receive_PingReq_AllocatesNothing()
    {
        // Arrange
        (_, TestConnection connection, _) = Connect(connect: null);
        MemoryLink link = connection.Link;
        DeliverEach(link, ClientPackets.PingReq);
        link.TakeWritten();
        byte[] expected = Repeat(ClientPackets.PingResp, Iterations);

        // Act
        long allocated = LeastAllocated(_ => DeliverEach(link, ClientPackets.PingReq, RoundIterations));

        // Assert
        AssertNothingAllocated(allocated);
        link.TakeWritten().ShouldBe(expected);
        connection.Run.IsCompleted.ShouldBeFalse();
    }

    /// <summary>
    /// Proves receiving a QoS 0 PUBLISH and handing it to the host's <c>OnPublish</c> allocates nothing in an
    /// optimized build: the packet is decoded in place in the pooled read buffer, and nothing is written back; nor
    /// does counting it and its bytes, with or without a listener.
    /// </summary>
    /// <param name="metered">
    /// Whether the server has a meter factory, and so its instruments.
    /// </param>
    /// <param name="listening">
    /// Whether a listener whose callbacks do nothing listens to every instrument of the server's meter; the test then
    /// checks, through a collection, that the server counted.
    /// </param>
    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task Receive_PublishQoS0ToTheHost_AllocatesNothing(bool metered, bool listening)
    {
        // Arrange
        using MetricsSetup metrics = new(metered, listening);
        (ServerHarness harness, TestConnection connection, _) = Connect(connect: null, meters: metrics.Factory);
        int messages = 0;
        harness.Handler.Publish = (_, in _) =>
        {
            messages++;
            return MqttPublishResult.Accepted;
        };
        MemoryLink link = connection.Link;
        DeliverEach(link, ClientPackets.PublishQoS0);

        // Act
        long allocated = LeastAllocated(_ => DeliverEach(link, ClientPackets.PublishQoS0, RoundIterations));

        // Assert
        AssertNothingAllocated(allocated);
        messages.ShouldBe(2 * Iterations);
        link.TakeWritten().ShouldBeEmpty();
        if (listening)
        {
            CountedMessages(metrics, "receive").ShouldBe(2 * Iterations);
        }

        await harness.StopAsync();
    }

    /// <summary>
    /// Proves receiving a QoS 1 PUBLISH, handing it on and writing its PUBACK allocates nothing in an optimized build,
    /// over the idle send path.
    /// </summary>
    [Fact]
    public void Receive_PublishQoS1AndPubAck_AllocatesNothing()
    {
        // Arrange
        (ServerHarness harness, TestConnection connection, _) = Connect(connect: null);
        int messages = 0;
        harness.Handler.Publish = (_, in _) =>
        {
            messages++;
            return MqttPublishResult.Accepted;
        };
        MemoryLink link = connection.Link;
        DeliverEach(link, ClientPackets.PublishQoS1);
        link.TakeWritten();
        byte[] expected = Repeat(ClientPackets.PubAck1, Iterations);

        // Act
        long allocated = LeastAllocated(_ => DeliverEach(link, ClientPackets.PublishQoS1, RoundIterations));

        // Assert
        AssertNothingAllocated(allocated);
        messages.ShouldBe(2 * Iterations);
        link.TakeWritten().ShouldBe(expected);
    }

    /// <summary>
    /// Proves the whole QoS 2 exchange from the client, PUBLISH answered with PUBREC and PUBREL answered with PUBCOMP,
    /// allocates nothing in an optimized build: the records object comes from the server's pool with the PUBLISH and
    /// goes back to it with the PUBREL, and both answers go over the idle send path.
    /// </summary>
    [Fact]
    public void Receive_PublishQoS2Exchange_AllocatesNothing()
    {
        // Arrange
        (ServerHarness harness, TestConnection connection, MqttWireConnection server) = Connect(connect: null);
        int messages = 0;
        harness.Handler.Publish = (_, in _) =>
        {
            messages++;
            return MqttPublishResult.Accepted;
        };
        MemoryLink link = connection.Link;
        ExchangeQoS2(link);
        link.TakeWritten();
        byte[] expected = Repeat([.. ClientPackets.PubRec7, .. ClientPackets.PubComp7], Iterations);

        // Act
        long allocated = LeastAllocated(_ => ExchangeQoS2(link, RoundIterations));

        // Assert
        AssertNothingAllocated(allocated);
        messages.ShouldBe(2 * Iterations);
        link.TakeWritten().ShouldBe(expected);
        server.GetCounts().HoldsRecords.ShouldBeFalse();
    }

    /// <summary>
    /// Proves a QoS 0 <c>TrySend</c> on a socket that takes every write at once allocates nothing in an optimized
    /// build: the caller encodes the PUBLISH into a pooled buffer, writes it, and returns the buffer before it returns;
    /// nor does counting it and its bytes, with or without a listener.
    /// </summary>
    /// <param name="metered">
    /// Whether the server has a meter factory, and so its instruments.
    /// </param>
    /// <param name="listening">
    /// Whether a listener whose callbacks do nothing listens to every instrument of the server's meter; the test then
    /// checks, through a collection, that the server counted.
    /// </param>
    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task TrySend_QoS0OnAnOpenSocket_AllocatesNothing(bool metered, bool listening)
    {
        // Arrange
        using MetricsSetup metrics = new(metered, listening);
        (ServerHarness harness, TestConnection connection, MqttWireConnection server) =
            Connect(connect: null, meters: metrics.Factory);
        MemoryLink link = connection.Link;
        SendEach(server, s_hi, MqttQoS.AtMostOnce);
        link.TakeWritten();
        byte[] expected = Repeat(ClientPackets.PublishQoS0, Iterations);

        // Act
        long allocated = LeastAllocated(_ => SendEach(server, s_hi, MqttQoS.AtMostOnce, RoundIterations));

        // Assert
        AssertNothingAllocated(allocated);
        link.TakeWritten().ShouldBe(expected);
        if (listening)
        {
            CountedMessages(metrics, "transmit").ShouldBe(2 * Iterations);
        }

        await harness.StopAsync();
    }

    /// <summary>
    /// Proves a QoS 1 exchange of a delivery, <c>TrySend</c> and the client's PUBACK, allocates nothing in an optimized
    /// build: the records object comes from the server's pool with the delivery and goes back with its PUBACK.
    /// </summary>
    [Fact]
    public void TrySend_QoS1Exchange_AllocatesNothing()
    {
        // Arrange
        (_, TestConnection connection, MqttWireConnection server) = Connect(connect: null);
        MemoryLink link = connection.Link;
        byte[][] pubAcks = BuildPubAcks(2 * Iterations);
        ExchangeQoS1(server, link, pubAcks, first: 0);
        link.TakeWritten();
        byte[] expected = [.. Enumerable.Range(Iterations + 1, Iterations)
            .SelectMany(static identifier => ServerPackets.Delivery(MqttQoS.AtLeastOnce, (ushort)identifier, "hi"u8))];

        // Act
        long allocated = LeastAllocated(round =>
            ExchangeQoS1(server, link, pubAcks, first: Iterations + (round * RoundIterations), RoundIterations));

        // Assert
        AssertNothingAllocated(allocated);
        link.TakeWritten().ShouldBe(expected);
        server.GetCounts().HoldsRecords.ShouldBeFalse();
    }

    /// <summary>
    /// Proves a delivery of 200,000 bytes, written as a header and then in pieces of at most 64 KiB straight from the
    /// host's memory, with every write completing at once, allocates nothing in an optimized build: the header's
    /// buffer is pooled and no copy of the payload is made. The first delivery's bytes are checked whole; the link
    /// then only counts the writes, five for each delivery. Counting the message once and the bytes of each piece
    /// allocates nothing either, with or without a listener.
    /// </summary>
    /// <param name="metered">
    /// Whether the server has a meter factory, and so its instruments.
    /// </param>
    /// <param name="listening">
    /// Whether a listener whose callbacks do nothing listens to every instrument of the server's meter; the test then
    /// checks, through a collection, that the server counted.
    /// </param>
    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task TrySend_LargePayloadInPieces_AllocatesNothing(bool metered, bool listening)
    {
        // Arrange
        using MetricsSetup metrics = new(metered, listening);
        (ServerHarness harness, TestConnection connection, MqttWireConnection server) =
            Connect(connect: null, meters: metrics.Factory);
        MemoryLink link = connection.Link;
        byte[] payload = ServerPackets.Letters('x', LargePayloadLength);
        server.TrySend(ServerHarness.Topic, payload, MqttQoS.AtMostOnce).ShouldBe(MqttSendResult.Taken);
        link.TakeWritten().ShouldBe(ServerPackets.Delivery(payload));
        link.DiscardsWritten = true;
        SendEach(server, payload, MqttQoS.AtMostOnce);
        int writesBefore = link.WriteCount;

        // Act
        long allocated = LeastAllocated(_ => SendEach(server, payload, MqttQoS.AtMostOnce, RoundIterations));

        // Assert
        AssertNothingAllocated(allocated);
        (link.WriteCount - writesBefore).ShouldBe(LargeDeliveryWrites * Iterations);
        server.GetCounts().IsWriting.ShouldBeFalse();
        if (listening)
        {
            CountedMessages(metrics, "transmit").ShouldBe(1 + (2 * Iterations));
        }

        await harness.StopAsync();
    }

    /// <summary>
    /// Proves a <c>TrySend</c> that waits behind a held write allocates nothing in an optimized build once the queue
    /// exists: the queue of waiting deliveries comes from the server's pool and goes back to it when it has been
    /// drained, so adding to it allocates nothing. Each hold of 50 deliveries is started and released outside the
    /// measurement, since the link gives the write it holds a task of its own; the 1,000 measured sends are the sum
    /// of the measurements of each hold. With a meter factory, with or without a listener, it is the same.
    /// </summary>
    /// <param name="metered">
    /// Whether the server has a meter factory, and so its instruments.
    /// </param>
    /// <param name="listening">
    /// Whether a listener whose callbacks do nothing listens to every instrument of the server's meter; the test then
    /// checks, through a collection, that the server counted.
    /// </param>
    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task TrySend_BehindAHeldWrite_AllocatesNothingOnceTheQueueExists(bool metered, bool listening)
    {
        // Arrange
        using MetricsSetup metrics = new(metered, listening);
        (ServerHarness harness, TestConnection connection, MqttWireConnection server) =
            Connect(connect: null, meters: metrics.Factory);
        MemoryLink link = connection.Link;
        byte[] expected = Repeat(ClientPackets.PublishQoS0, (DeliveriesPerHold + 1) * (Iterations / DeliveriesPerHold));
        SendBehindHeldWrites(connection, server);
        link.TakeWritten();

        // Act
        long allocated = LeastMeasured(_ => SendBehindHeldWrites(connection, server, count: RoundIterations));

        // Assert
        AssertNothingAllocated(allocated);
        link.TakeWritten().ShouldBe(expected);
        server.GetCounts().WaitingDeliveries.ShouldBe(0);
        if (listening)
        {
            CountedMessages(metrics, "transmit")
                .ShouldBe(2 * (DeliveriesPerHold + 1) * (Iterations / DeliveriesPerHold));
        }

        await harness.StopAsync();
    }

    /// <summary>
    /// Proves that a QoS 0 <c>TrySend</c> on a socket that takes every write at once allocates nothing in an optimized
    /// build with <see cref="MqttWireServerOptions.MaxTotalOutgoingBytes"/> set either: the server's total is one
    /// counter, changed in place, and is back to 0 when the writes have ended.
    /// </summary>
    [Fact]
    public void TrySend_QoS0WithTheServersTotalLimit_AllocatesNothing()
    {
        // Arrange
        (ServerHarness harness, TestConnection connection, MqttWireConnection server) =
            Connect(connect: null, static options => options.MaxTotalOutgoingBytes = 4 << 20);
        MemoryLink link = connection.Link;
        SendEach(server, s_hi, MqttQoS.AtMostOnce);
        link.TakeWritten();
        byte[] expected = Repeat(ClientPackets.PublishQoS0, Iterations);

        // Act
        long allocated = LeastAllocated(_ => SendEach(server, s_hi, MqttQoS.AtMostOnce, RoundIterations));

        // Assert
        AssertNothingAllocated(allocated);
        link.TakeWritten().ShouldBe(expected);
        harness.Server.OutgoingBudget.ShouldNotBeNull().Total.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a <c>TrySend</c> that waits behind a held write allocates nothing in an optimized build with
    /// <see cref="MqttWireServerOptions.MaxTotalOutgoingBytes"/> set either, once the queue exists: every waiting
    /// delivery is counted in the server's total in place, and taken out of it when written.
    /// </summary>
    [Fact]
    public void TrySend_BehindAHeldWriteWithTheServersTotalLimit_AllocatesNothing()
    {
        // Arrange
        (ServerHarness harness, TestConnection connection, MqttWireConnection server) =
            Connect(connect: null, static options => options.MaxTotalOutgoingBytes = 4 << 20);
        MemoryLink link = connection.Link;
        byte[] expected = Repeat(ClientPackets.PublishQoS0, (DeliveriesPerHold + 1) * (Iterations / DeliveriesPerHold));
        SendBehindHeldWrites(connection, server);
        link.TakeWritten();

        // Act
        long allocated = LeastMeasured(_ => SendBehindHeldWrites(connection, server, count: RoundIterations));

        // Assert
        AssertNothingAllocated(allocated);
        link.TakeWritten().ShouldBe(expected);
        harness.Server.OutgoingBudget.ShouldNotBeNull().Total.ShouldBe(0);
    }

    /// <summary>
    /// Proves that an answer that waits behind a held write allocates nothing in an optimized build once the control
    /// buffer has been rented: a QoS 1 PUBLISH is read, handed to the host, and its PUBACK appended behind the PUBACKs
    /// that wait. Each hold of 200 publishes is started and released outside the measurement, since the link gives the
    /// write it holds a task of its own; the 1,000 measured publishes are the sum of the measurements of each hold.
    /// </summary>
    [Fact]
    public void Answer_BehindAHeldWrite_AllocatesNothingOnceTheControlBufferIsRented()
    {
        // Arrange
        (ServerHarness harness, TestConnection connection, MqttWireConnection server) = Connect(connect: null);
        int messages = 0;
        harness.Handler.Publish = (_, in _) =>
        {
            messages++;
            return MqttPublishResult.Accepted;
        };
        MemoryLink link = connection.Link;
        byte[] expected = Repeat(
            [.. ClientPackets.PublishQoS0, .. Repeat(ClientPackets.PubAck1, AnswersPerHold)], Iterations / AnswersPerHold);
        AnswerBehindHeldWrites(connection, server);
        link.TakeWritten();

        // Act
        long allocated = LeastMeasured(_ => AnswerBehindHeldWrites(connection, server, RoundIterations));

        // Assert
        AssertNothingAllocated(allocated);
        messages.ShouldBe(2 * Iterations);
        link.TakeWritten().ShouldBe(expected);
        server.GetCounts().WaitingControlPackets.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a QoS 1 delivery that waits for room in the client's window, and is released by the PUBACK of the
    /// delivery before it, allocates nothing in an optimized build: with the client's Receive Maximum 1, A is written,
    /// B waits in a queue from the server's pool, A's PUBACK frees the place and the reading thread writes B, and B's
    /// PUBACK ends its exchange.
    /// </summary>
    [Fact]
    public void TrySend_QoS1WaitingForTheWindow_AllocatesNothingWhenAnAcknowledgementReleasesIt()
    {
        // Arrange
        (_, TestConnection connection, MqttWireConnection server) =
            Connect(connect: ServerPackets.ConnectReceiveMaximum1);
        MemoryLink link = connection.Link;
        byte[][] pubAcks = BuildPubAcks(4 * Iterations);
        ReleaseByTheWindowEach(server, link, pubAcks, first: 0);
        link.TakeWritten();
        byte[] expected = [.. Enumerable.Range((2 * Iterations) + 1, 2 * Iterations)
            .SelectMany(static identifier => ServerPackets.Delivery(MqttQoS.AtLeastOnce, (ushort)identifier, "hi"u8))];

        // Act
        long allocated = LeastAllocated(round => ReleaseByTheWindowEach(
            server, link, pubAcks, first: (2 * Iterations) + (2 * round * RoundIterations), RoundIterations));

        // Assert
        AssertNothingAllocated(allocated);
        link.TakeWritten().ShouldBe(expected);
        server.GetCounts().HoldsRecords.ShouldBeFalse();
    }

    /// <summary>
    /// Proves that a write that does not complete at once allocates nothing in an optimized build, in steady state:
    /// a QoS 0 delivery whose write the link leaves pending is awaited by a completion object from the server's pool,
    /// with no task and no state machine of its own, and the delivery that waited behind it is written by that
    /// completion, pending in its turn, on the same object. Every round is two sends and the two completions of their
    /// writes, on this thread.
    /// </summary>
    [Fact]
    public void TrySend_QoS0WithEveryWritePending_AllocatesNothing()
    {
        // Arrange
        (_, TestConnection connection, MqttWireConnection server) = Connect(connect: null);
        MemoryLink link = connection.Link;
        link.PendWrites();
        SendPendingEach(server, link);
        link.TakeWritten();
        byte[] expected = Repeat(ClientPackets.PublishQoS0, 2 * Iterations);

        // Act
        long allocated = LeastAllocated(_ => SendPendingEach(server, link, RoundIterations));

        // Assert
        AssertNothingAllocated(allocated);
        link.TakeWritten().ShouldBe(expected);
        link.IsWritePending.ShouldBeFalse();
        server.GetCounts().ShouldBe(ServerHarness.Idle);
    }

    /// <summary>
    /// Proves that a QoS 1 exchange of a delivery whose write does not complete at once allocates nothing in an
    /// optimized build: <c>TrySend</c> with its record, the pending write awaited by a pooled completion object, the
    /// completion of the write, and the client's PUBACK.
    /// </summary>
    [Fact]
    public void TrySend_QoS1ExchangeWithEveryWritePending_AllocatesNothing()
    {
        // Arrange
        (_, TestConnection connection, MqttWireConnection server) = Connect(connect: null);
        MemoryLink link = connection.Link;
        byte[][] pubAcks = BuildPubAcks(2 * Iterations);
        link.PendWrites();
        ExchangeQoS1Pending(server, link, pubAcks, first: 0);
        link.TakeWritten();
        byte[] expected = [.. Enumerable.Range(Iterations + 1, Iterations)
            .SelectMany(static identifier => ServerPackets.Delivery(MqttQoS.AtLeastOnce, (ushort)identifier, "hi"u8))];

        // Act
        long allocated = LeastAllocated(round =>
            ExchangeQoS1Pending(server, link, pubAcks, first: Iterations + (round * RoundIterations), RoundIterations));

        // Assert
        AssertNothingAllocated(allocated);
        link.TakeWritten().ShouldBe(expected);
        server.GetCounts().ShouldBe(ServerHarness.Idle);
    }

    /// <summary>
    /// Proves that a delivery of 200,000 bytes whose every piece is left pending by the link, the header and each of
    /// the four pieces of the payload, allocates nothing in an optimized build: each pending piece is awaited by the
    /// one pooled completion object, which is back in the pool before the next piece is written. The first delivery's
    /// bytes are checked whole; the link then only counts the writes, five for each delivery.
    /// </summary>
    [Fact]
    public void TrySend_LargePayloadWithEveryPiecePending_AllocatesNothing()
    {
        // Arrange
        (_, TestConnection connection, MqttWireConnection server) = Connect(connect: null);
        MemoryLink link = connection.Link;
        byte[] payload = ServerPackets.Letters('x', LargePayloadLength);
        link.PendWrites();
        server.TrySend(ServerHarness.Topic, payload, MqttQoS.AtMostOnce).ShouldBe(MqttSendResult.Taken);
        CompleteEveryPendingWrite(link).ShouldBe(LargeDeliveryWrites);
        link.TakeWritten().ShouldBe(ServerPackets.Delivery(payload));
        link.DiscardsWritten = true;
        SendLargePendingEach(server, link, payload);
        int writesBefore = link.WriteCount;

        // Act
        long allocated = LeastAllocated(_ => SendLargePendingEach(server, link, payload, RoundIterations));

        // Assert
        AssertNothingAllocated(allocated);
        (link.WriteCount - writesBefore).ShouldBe(LargeDeliveryWrites * Iterations);
        server.GetCounts().ShouldBe(ServerHarness.Idle);
    }

    /// <summary>
    /// Proves that the sweep over a thousand idle connections allocates nothing in an optimized build: it walks the
    /// slots without a lock and finds no deadline passed. With a listener it also sums what waits in the queues and
    /// publishes the sums, which allocates nothing either.
    /// </summary>
    /// <param name="metered">
    /// Whether the server has a meter factory, and so its instruments.
    /// </param>
    /// <param name="listening">
    /// Whether a listener whose callbacks do nothing listens to every instrument of the server's meter; the test then
    /// checks, through a collection, that the server counted.
    /// </param>
    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task Sweep_ThousandIdleConnections_AllocatesNothing(bool metered, bool listening)
    {
        // Arrange
        using MetricsSetup metrics = new(metered, listening);
        ServerHarness harness = ConnectMany(holdRecords: false, metrics.Factory);
        SweepEach(harness);

        // Act
        long allocated = LeastAllocated(_ => SweepEach(harness, RoundIterations));

        // Assert
        AssertNothingAllocated(allocated);
        harness.Server.ConnectionCount.ShouldBe(Connections);
        if (listening)
        {
            List<Measured> collected = metrics.Collect();
            collected.ShouldContain(static measured => measured.Instrument == "mqttwire.server.queue.length"
                && measured.Value == 0);
            collected.ShouldContain(static measured => measured.Instrument == "mqttwire.server.queue.size"
                && measured.Value == 0);
        }

        await harness.StopAsync();
    }

    /// <summary>
    /// Proves that the sweep over a thousand connections that each hold an exchange record, a QoS 1 delivery whose
    /// PUBACK has not come, allocates nothing in an optimized build: it reads the oldest record of each under the
    /// connection's lock and finds no deadline passed.
    /// </summary>
    [Fact]
    public void Sweep_ThousandConnectionsHoldingExchangeRecords_AllocatesNothing()
    {
        // Arrange
        ServerHarness harness = ConnectMany(holdRecords: true);
        SweepEach(harness);

        // Act
        long allocated = LeastAllocated(_ => SweepEach(harness, RoundIterations));

        // Assert
        AssertNothingAllocated(allocated);
        harness.Server.ConnectionCount.ShouldBe(Connections);
        harness.Handler.Admitted.ShouldAllBe(static connection => connection.GetCounts().DeliveryRecords == 1);
    }

    /// <summary>
    /// Proves that recording the end of a connection with a listener allocates nothing in an optimized build, for
    /// every cause in turn: its one tag is a string that exists, passed alone and not in an array. The listener is
    /// given every value.
    /// </summary>
    [Fact]
    public async Task RecordEnd_WithAListener_AllocatesNothing()
    {
        // Arrange
        using MetricsSetup metrics = new(metered: true, listening: true);
        ServerHarness harness = ServerHarness.Create(meters: metrics.Factory);
        ServerMetrics recorder = harness.Server.Metrics.ShouldNotBeNull();
        CloseCause[] causes = Enum.GetValues<CloseCause>();
        RecordEndEach(recorder, causes);
        long measuredBefore = metrics.Measurements;

        // Act
        long allocated = LeastAllocated(_ => RecordEndEach(recorder, causes, RoundIterations));

        // Assert
        AssertNothingAllocated(allocated);
        (metrics.Measurements - measuredBefore).ShouldBe(Iterations);
        await harness.StopAsync();
    }

    /// <summary>
    /// Proves that counting a refusal with a listener allocates nothing in an optimized build, for every cause in
    /// turn: with a code MQTT defines, which adds its tag; with a code below <c>0x80</c>, which leaves the tag out;
    /// and with <c>0xF0</c>, which MQTT does not define and is tagged <c>_OTHER</c>. The two tags are passed one by
    /// one, not in an array. The listener is given every count.
    /// </summary>
    /// <param name="code">
    /// The reason code of the refusals.
    /// </param>
    [Theory]
    [InlineData((byte)MqttReasonCode.BadUserNameOrPassword)]
    [InlineData((byte)MqttReasonCode.Success)]
    [InlineData((byte)0xF0)]
    public async Task RecordRefusal_WithAListener_AllocatesNothing(byte code)
    {
        // Arrange
        using MetricsSetup metrics = new(metered: true, listening: true);
        ServerHarness harness = ServerHarness.Create(meters: metrics.Factory);
        ServerMetrics recorder = harness.Server.Metrics.ShouldNotBeNull();
        CloseCause[] causes = Enum.GetValues<CloseCause>();
        RecordRefusalEach(recorder, causes, (MqttReasonCode)code);
        long measuredBefore = metrics.Measurements;

        // Act
        long allocated = LeastAllocated(_ =>
            RecordRefusalEach(recorder, causes, (MqttReasonCode)code, RoundIterations));

        // Assert
        AssertNothingAllocated(allocated);
        (metrics.Measurements - measuredBefore).ShouldBe(Iterations);
        await harness.StopAsync();
    }

    /// <summary>
    /// Proves that a collection of every instrument allocates as much with a thousand connections as with one: each
    /// callback reads numbers the server keeps, and none walks the connections. A collection does allocate, the
    /// measurements the callbacks give, and that is the same whatever the number of connections. Two servers, one with
    /// a connection and one with a thousand, each with a listener of its own, are measured in turn, so that both run
    /// the same code: a round in which the JIT replaces the instruments' code between the two measurements is measured
    /// again, up to <see cref="MaxCollectRounds"/> rounds, while an amount that grew with the connections would differ
    /// in every round. Each collection gives eight measurements, the queues' included, which a sweep has measured. The
    /// number of rounds decides only how many replacements by the JIT the test bears, never whether a cost for each
    /// connection passes.
    /// </summary>
    [Fact]
    public async Task Collect_OneConnectionOrAThousand_AllocatesTheSame()
    {
        // Arrange
        using MetricsSetup oneMetrics = new(metered: true, listening: true);
        using MetricsSetup manyMetrics = new(metered: true, listening: true);
        ServerHarness one = ServerHarness.Create(pool: ArrayPool<byte>.Shared, meters: oneMetrics.Factory);
        one.Handler.RecordsCalls = false;
        one.Connect("c0");
        one.Server.Sweep();
        ServerHarness many = ConnectMany(holdRecords: false, manyMetrics.Factory);
        many.Server.Sweep();
        oneMetrics.CollectEach();
        manyMetrics.CollectEach();
        List<(long One, long Many)> rounds = [];

        // Act
        for (int round = 0; round < MaxCollectRounds && (rounds.Count == 0 || rounds[^1].One != rounds[^1].Many);
            round++)
        {
            rounds.Add((MeasureCollections(oneMetrics), MeasureCollections(manyMetrics)));
        }

        // Assert
        rounds[^1].Many.ShouldBe(rounds[^1].One,
            $"Bytes of {Iterations} collections with one connection and with a thousand, by round: "
            + string.Join(", ", rounds));
        one.Server.ConnectionCount.ShouldBe(1);
        many.Server.ConnectionCount.ShouldBe(Connections);
        await one.StopAsync();
        await many.StopAsync();
    }

    /// <summary>
    /// Proves that a host that routes through an <see cref="MqttTopicRouter"/> allocates one thing for a client's
    /// publish in an optimized build: the copy of the payload that its recipients share. Checking that the publisher
    /// is subscribed, finding the topic's subscribers by the topic's bytes and sending to them allocate nothing: no
    /// string for the topic, no encoded topic and no snapshot of the subscribers.
    /// </summary>
    [Fact]
    public void RouterPublish_ClientMessageToItsSubscribers_AllocatesOnlyThePayloadCopy()
    {
        // Arrange
        (ServerHarness harness, TestConnection connection, MqttWireConnection server) = Connect(connect: null);
        MqttTopicRouter router = new();
        TestConnection second = harness.Connect("c2");
        router.Subscribe(server, "a/b", MqttQoS.AtMostOnce).ShouldBeTrue();
        router.Subscribe(second.Connection.ShouldNotBeNull(), "a/b", MqttQoS.AtMostOnce).ShouldBeTrue();
        int taken = 0;
        harness.Handler.Publish = (publisher, in publish) =>
        {
            if (!router.IsSubscribed(publisher, publish.Topic))
            {
                return MqttPublishResult.Refuse(MqttReasonCode.NotAuthorized);
            }

            taken += router.Publish(publish);
            return MqttPublishResult.Accepted;
        };
        MemoryLink link = connection.Link;
        DeliverEach(link, ClientPackets.PublishQoS0);
        link.TakeWritten();
        second.Link.TakeWritten();
        byte[] expected = Repeat(ClientPackets.PublishQoS0, Iterations);

        // Act
        long allocated = LeastAllocated(_ => DeliverEach(link, ClientPackets.PublishQoS0, RoundIterations));

        // Assert
        if (s_serverIsOptimized)
        {
            allocated.ShouldBe(Iterations * PayloadCopyBytes);
        }

        taken.ShouldBe(2 * 2 * Iterations);
        link.TakeWritten().ShouldBe(expected);
        second.Link.TakeWritten().ShouldBe(expected);
    }

    /// <summary>
    /// Proves that a client's publish to a topic nobody is subscribed to allocates nothing in an optimized build when
    /// the host hands it to an <see cref="MqttTopicRouter"/>: the payload is copied only when there is a subscriber
    /// to send it to.
    /// </summary>
    [Fact]
    public void RouterPublish_ClientMessageNobodyIsSubscribedTo_AllocatesNothing()
    {
        // Arrange
        (ServerHarness harness, TestConnection connection, MqttWireConnection server) = Connect(connect: null);
        MqttTopicRouter router = new();
        router.Subscribe(server, "a/c", MqttQoS.AtMostOnce).ShouldBeTrue();
        int taken = 0;
        harness.Handler.Publish = (_, in publish) =>
        {
            taken += router.Publish(publish);
            return MqttPublishResult.Accepted;
        };
        MemoryLink link = connection.Link;
        DeliverEach(link, ClientPackets.PublishQoS0);

        // Act
        long allocated = LeastAllocated(_ => DeliverEach(link, ClientPackets.PublishQoS0, RoundIterations));

        // Assert
        AssertNothingAllocated(allocated);
        taken.ShouldBe(0);
        link.TakeWritten().ShouldBeEmpty();
    }

    /// <summary>
    /// Proves that a message of the host's own, sent through an <see cref="MqttTopicRouter"/> to three subscribers,
    /// allocates nothing in an optimized build: the payload is the host's memory, and the topic is the one the
    /// router encoded when the topic got its first subscriber.
    /// </summary>
    [Fact]
    public void RouterPublish_HostMessageToThreeSubscribers_AllocatesNothing()
    {
        // Arrange
        (ServerHarness harness, TestConnection first, MqttWireConnection server) = Connect(connect: null);
        MqttTopicRouter router = new();
        TestConnection[] subscribers = [first, harness.Connect("c2"), harness.Connect("c3")];
        foreach (TestConnection subscriber in subscribers)
        {
            router.Subscribe(subscriber.Connection.ShouldNotBeNull(), "a/b", MqttQoS.AtMostOnce).ShouldBeTrue();
        }

        int taken = 0;
        for (int i = 0; i < Iterations; i++)
        {
            taken += router.Publish(ServerHarness.Topic, s_hi, MqttQoS.AtMostOnce);
        }

        foreach (TestConnection subscriber in subscribers)
        {
            subscriber.Link.TakeWritten();
        }

        byte[] expected = Repeat(ClientPackets.PublishQoS0, Iterations);

        // Act
        long allocated = LeastAllocated(_ =>
        {
            for (int i = 0; i < RoundIterations; i++)
            {
                taken += router.Publish(ServerHarness.Topic, s_hi, MqttQoS.AtMostOnce);
            }
        });

        // Assert
        AssertNothingAllocated(allocated);
        taken.ShouldBe(2 * subscribers.Length * Iterations);
        foreach (TestConnection subscriber in subscribers)
        {
            subscriber.Link.TakeWritten().ShouldBe(expected);
        }

        router.IsSubscribed(server, "a/b"u8).ShouldBeTrue();
    }

    /// <summary>
    /// Proves that a message of the host's own, sent through an <see cref="MqttTopicRouter"/> to three subscribers
    /// whose subscriptions have Subscription Identifiers, allocates nothing in an optimized build, as it allocates
    /// nothing to subscribers without: the identifier is read from the member's own word and written into the
    /// rented buffer.
    /// </summary>
    [Fact]
    public void RouterPublish_HostMessageToSubscribersWithIdentifiers_AllocatesNothing()
    {
        // Arrange
        (ServerHarness harness, TestConnection first, MqttWireConnection server) = Connect(connect: null);
        MqttTopicRouter router = new();
        TestConnection[] subscribers = [first, harness.Connect("c2"), harness.Connect("c3")];
        foreach (TestConnection subscriber in subscribers)
        {
            router.Subscribe(subscriber.Connection.ShouldNotBeNull(), "a/b",
                new MqttSubscribeOptions(MqttQoS.AtMostOnce, subscriptionIdentifier: 16_384)).ShouldBeTrue();
        }

        int taken = 0;
        for (int i = 0; i < Iterations; i++)
        {
            taken += router.Publish(ServerHarness.Topic, s_hi, MqttQoS.AtMostOnce);
        }

        foreach (TestConnection subscriber in subscribers)
        {
            subscriber.Link.TakeWritten();
        }

        byte[] expected = Repeat(
            ServerPackets.BuildPublish(MqttQoS.AtMostOnce, "a/b"u8, 0, [0x0B, 0x80, 0x80, 0x01], s_hi), Iterations);

        // Act
        long allocated = LeastAllocated(_ =>
        {
            for (int i = 0; i < RoundIterations; i++)
            {
                taken += router.Publish(ServerHarness.Topic, s_hi, MqttQoS.AtMostOnce);
            }
        });

        // Assert
        AssertNothingAllocated(allocated);
        taken.ShouldBe(2 * subscribers.Length * Iterations);
        foreach (TestConnection subscriber in subscribers)
        {
            subscriber.Link.TakeWritten().ShouldBe(expected);
        }

        router.IsSubscribed(server, "a/b"u8).ShouldBeTrue();
    }

    /// <summary>
    /// Proves that a client's publish to a topic whose one subscription is a group, whose one member is the publisher
    /// left out, allocates nothing: the group has nobody to send to, so the payload is not copied.
    /// </summary>
    [Fact]
    public void RouterPublish_ClientMessageToAGroupOfThePublisherOnly_AllocatesNothing()
    {
        // Arrange
        (ServerHarness harness, TestConnection connection, MqttWireConnection server) = Connect(connect: null);
        MqttTopicRouter router = new(new MqttTopicRouterOptions { SharedSubscriptions = true });
        router.Subscribe(server, "$share/g/a/b", MqttQoS.AtMostOnce).ShouldBeTrue();
        int taken = 0;
        harness.Handler.Publish = (publisher, in publish) =>
        {
            taken += router.Publish(publish, except: publisher);
            return MqttPublishResult.Accepted;
        };
        MemoryLink link = connection.Link;
        DeliverEach(link, ClientPackets.PublishQoS0);
        link.TakeWritten();

        // Act
        long allocated = LeastAllocated(_ => DeliverEach(link, ClientPackets.PublishQoS0, RoundIterations));

        // Assert
        if (s_serverIsOptimized)
        {
            allocated.ShouldBe(0);
        }

        taken.ShouldBe(0);
        link.TakeWritten().ShouldBeEmpty();
        router.SharedMessagesDropped.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a client's publish to a topic with a plain subscriber and a group of shared subscribers allocates
    /// one thing in an optimized build, as it does without the group: the copy of the payload, which the plain
    /// subscriber and the group's member share. Picking the member allocates nothing.
    /// </summary>
    [Fact]
    public void RouterPublish_ClientMessageToASubscriberAndAGroup_AllocatesOnlyThePayloadCopy()
    {
        // Arrange
        (ServerHarness harness, TestConnection connection, MqttWireConnection server) = Connect(connect: null);
        MqttTopicRouter router = new(new MqttTopicRouterOptions { SharedSubscriptions = true });
        TestConnection[] members = [harness.Connect("c2"), harness.Connect("c3")];
        router.Subscribe(server, "a/b", MqttQoS.AtMostOnce).ShouldBeTrue();
        foreach (TestConnection member in members)
        {
            router.Subscribe(member.Connection.ShouldNotBeNull(), "$share/g/a/b", MqttQoS.AtMostOnce).ShouldBeTrue();
        }

        int taken = 0;
        harness.Handler.Publish = (_, in publish) =>
        {
            taken += router.Publish(publish);
            return MqttPublishResult.Accepted;
        };
        MemoryLink link = connection.Link;
        DeliverEach(link, ClientPackets.PublishQoS0);
        link.TakeWritten();
        foreach (TestConnection member in members)
        {
            member.Link.TakeWritten();
        }

        // Act
        long allocated = LeastAllocated(_ => DeliverEach(link, ClientPackets.PublishQoS0, RoundIterations));

        // Assert: the members take turns, so each is written half of the messages.
        if (s_serverIsOptimized)
        {
            allocated.ShouldBe(Iterations * PayloadCopyBytes);
        }

        taken.ShouldBe(2 * 2 * Iterations);
        link.TakeWritten().ShouldBe(Repeat(ClientPackets.PublishQoS0, Iterations));
        foreach (TestConnection member in members)
        {
            member.Link.TakeWritten().ShouldBe(Repeat(ClientPackets.PublishQoS0, Iterations / 2));
        }

        router.SharedMessagesDropped.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a message of the host's own, sent through an <see cref="MqttTopicRouter"/> to a group of three
    /// shared subscribers, allocates nothing in an optimized build, whichever policy picks the member.
    /// </summary>
    /// <param name="policy">
    /// The policy.
    /// </param>
    [Theory]
    [InlineData(MqttSharedSubscriptionPolicy.RoundRobin)]
    [InlineData(MqttSharedSubscriptionPolicy.LeastQueued)]
    [InlineData(MqttSharedSubscriptionPolicy.Random)]
    public void RouterPublish_HostMessageToAGroup_AllocatesNothing(MqttSharedSubscriptionPolicy policy)
    {
        // Arrange
        (ServerHarness harness, TestConnection first, _) = Connect(connect: null);
        MqttTopicRouter router = new(new MqttTopicRouterOptions
        {
            SharedSubscriptions = true,
            SharedSubscriptionPolicy = policy,
        });
        TestConnection[] members = [first, harness.Connect("c2"), harness.Connect("c3")];
        foreach (TestConnection member in members)
        {
            router.Subscribe(member.Connection.ShouldNotBeNull(), "$share/g/a/b", MqttQoS.AtMostOnce).ShouldBeTrue();
        }

        int taken = 0;
        for (int i = 0; i < Iterations; i++)
        {
            taken += router.Publish(ServerHarness.Topic, s_hi, MqttQoS.AtMostOnce);
        }

        foreach (TestConnection member in members)
        {
            member.Link.TakeWritten();
        }

        // Act
        long allocated = LeastAllocated(_ =>
        {
            for (int i = 0; i < RoundIterations; i++)
            {
                taken += router.Publish(ServerHarness.Topic, s_hi, MqttQoS.AtMostOnce);
            }
        });

        // Assert
        AssertNothingAllocated(allocated);
        taken.ShouldBe(2 * Iterations);
        members.Sum(static member => member.Link.TakeWritten().Length).ShouldBe(Iterations * ClientPackets.PublishQoS0.Length);
        router.SharedMessagesDropped.ShouldBe(0);
    }

    /// <summary>
    /// Proves that <see cref="MqttTopicRouter.PublishFrom"/> allocates what
    /// <see cref="MqttTopicRouter.Publish(in MqttPublish, MqttWireConnection?)"/> does for a client's publish in an
    /// optimized build: the one copy of the payload. Looking at each subscriber's No Local and Retain As Published
    /// allocates nothing.
    /// </summary>
    [Fact]
    public void RouterPublishFrom_ClientMessageToItsSubscribers_AllocatesOnlyThePayloadCopy()
    {
        // Arrange
        (ServerHarness harness, TestConnection connection, MqttWireConnection server) = Connect(connect: null);
        MqttTopicRouter router = new();
        TestConnection second = harness.Connect("c2");
        router.Subscribe(server, "a/b", new MqttSubscribeOptions(MqttQoS.AtMostOnce, noLocal: true)).ShouldBeTrue();
        router.Subscribe(second.Connection.ShouldNotBeNull(), "a/b",
            new MqttSubscribeOptions(MqttQoS.AtMostOnce, retainAsPublished: true)).ShouldBeTrue();
        int taken = 0;
        harness.Handler.Publish = (publisher, in publish) =>
        {
            taken += router.PublishFrom(publisher, publish);
            return MqttPublishResult.Accepted;
        };
        MemoryLink link = connection.Link;
        DeliverEach(link, ClientPackets.PublishQoS0);
        second.Link.TakeWritten();

        // Act
        long allocated = LeastAllocated(_ => DeliverEach(link, ClientPackets.PublishQoS0, RoundIterations));

        // Assert: the publisher asked for No Local, so only the second subscriber is sent each message.
        if (s_serverIsOptimized)
        {
            allocated.ShouldBe(Iterations * PayloadCopyBytes);
        }

        taken.ShouldBe(2 * Iterations);
        link.TakeWritten().ShouldBeEmpty();
        second.Link.TakeWritten().ShouldBe(Repeat(ClientPackets.PublishQoS0, Iterations));
    }

    /// <summary>
    /// Proves that a retained publish that repeats what the router keeps allocates nothing in an optimized build and
    /// changes nothing: the state a device sends again and again costs a lookup and a comparison, with no copy made.
    /// </summary>
    [Fact]
    public void RouterRetain_PublishThatRepeatsWhatIsKept_AllocatesNothing()
    {
        // Arrange
        (ServerHarness harness, TestConnection connection, _) = Connect(connect: null);
        MqttTopicRouter router = new();
        int unchanged = 0;
        harness.Handler.Publish = (_, in publish) =>
        {
            unchanged += router.Retain(publish) == MqttRetainResult.Unchanged ? 1 : 0;
            return MqttPublishResult.Accepted;
        };
        MemoryLink link = connection.Link;
        byte[] retained = Retained(ClientPackets.PublishQoS0);
        DeliverEach(link, retained);

        // Act
        long allocated = LeastAllocated(_ => DeliverEach(link, retained, RoundIterations));

        // Assert: every publish but the first, which stored the message, found it unchanged.
        AssertNothingAllocated(allocated);
        unchanged.ShouldBe((2 * Iterations) - 1);
        router.RetainedCount.ShouldBe(1);
    }

    /// <summary>
    /// Proves that a retained publish that changes the topic's message allocates, in an optimized build, the copy of
    /// its payload and the object that holds the message, and nothing else: no string or array for the topic, and
    /// nothing for the table, whose entry is written in place.
    /// </summary>
    [Fact]
    public void RouterRetain_PublishThatChangesTheMessage_AllocatesTheCopyAndTheMessage()
    {
        // Arrange
        (ServerHarness harness, TestConnection connection, _) = Connect(connect: null);
        MqttTopicRouter router = new();
        int stored = 0;
        harness.Handler.Publish = (_, in publish) =>
        {
            stored += router.Retain(publish) == MqttRetainResult.Stored ? 1 : 0;
            return MqttPublishResult.Accepted;
        };
        MemoryLink link = connection.Link;
        byte[] hi = Retained(ClientPackets.PublishQoS0);
        byte[] yo = Retained(Hex.Parse("30 08 00 03 61 2F 62 00 79 6F"));
        DeliverAlternately(link, hi, yo);

        // What one message's object takes on the heap, measured rather than assumed.
        long beforeOne = GC.GetAllocatedBytesForCurrentThread();
        RetainedMessage one = new(ServerHarness.Topic, s_hi, MqttQoS.AtMostOnce, lifetime: null,
            expiresAt: RetainedMessage.Never, properties: default);
        long messageBytes = GC.GetAllocatedBytesForCurrentThread() - beforeOne;

        // Act
        long allocated = LeastAllocated(_ => DeliverAlternately(link, hi, yo, RoundIterations));

        // Assert
        if (s_serverIsOptimized)
        {
            allocated.ShouldBe(Iterations * (PayloadCopyBytes + messageBytes));
        }

        stored.ShouldBe(2 * Iterations);
        one.Charge.ShouldBe(3 + 2);
        router.RetainedCount.ShouldBe(1);
        router.RetainedBytes.ShouldBe(3 + 2);
    }

    /// <summary>
    /// Proves that calling <see cref="MqttTopicRouter.Retain(in MqttPublish)"/> for a publish without the retain flag
    /// allocates nothing in an optimized build, so that a host may call it for every publish.
    /// </summary>
    [Fact]
    public void RouterRetain_PublishWithoutTheFlag_AllocatesNothing()
    {
        // Arrange
        (ServerHarness harness, TestConnection connection, _) = Connect(connect: null);
        MqttTopicRouter router = new();
        int notRetained = 0;
        harness.Handler.Publish = (_, in publish) =>
        {
            notRetained += router.Retain(publish) == MqttRetainResult.NotRetained ? 1 : 0;
            return MqttPublishResult.Accepted;
        };
        MemoryLink link = connection.Link;
        DeliverEach(link, ClientPackets.PublishQoS0);

        // Act
        long allocated = LeastAllocated(_ => DeliverEach(link, ClientPackets.PublishQoS0, RoundIterations));

        // Assert
        AssertNothingAllocated(allocated);
        notRetained.ShouldBe(2 * Iterations);
        router.RetainedCount.ShouldBe(0);
    }

    /// <summary>
    /// Proves that with a store, a retained publish that repeats what the router keeps allocates nothing in an
    /// optimized build either: an unchanged message is no change for the store, and marks nothing.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task RouterRetain_WithAStore_PublishThatRepeatsWhatIsKept_AllocatesNothing()
    {
        // Arrange
        (ServerHarness harness, TestConnection connection, _) = Connect(connect: null);
        MqttTopicRouter router = new(new MqttTopicRouterOptions { RetainedMessageStore = new InstantStore() });
        await router.LoadRetainedAsync().Within("the load");
        int unchanged = 0;
        harness.Handler.Publish = (_, in publish) =>
        {
            unchanged += router.Retain(publish) == MqttRetainResult.Unchanged ? 1 : 0;
            return MqttPublishResult.Accepted;
        };
        MemoryLink link = connection.Link;
        byte[] retained = Retained(ClientPackets.PublishQoS0);
        DeliverEach(link, retained);

        // Act
        long allocated = LeastAllocated(_ => DeliverEach(link, retained, RoundIterations));

        // Assert: every publish but the first, which stored the message, found it unchanged.
        AssertNothingAllocated(allocated);
        unchanged.ShouldBe((2 * Iterations) - 1);
        router.RetainedCount.ShouldBe(1);
    }

    /// <summary>
    /// Proves that with a store that completes at once, a retained publish that changes the topic's message
    /// allocates, in an optimized build, what it does without one: the two routers are measured alike in one test.
    /// Marking the topic unsaved writes a slot of a table that exists after the warm-up, and asking for the writer
    /// queues the router's own work item; the writer's work is on another thread.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task RouterRetain_WithAStore_PublishThatChangesTheMessage_AllocatesWhatItDoesWithoutOne()
    {
        // Arrange
        MqttTopicRouter withStore = new(new MqttTopicRouterOptions { RetainedMessageStore = new InstantStore() });
        await withStore.LoadRetainedAsync().Within("the load");
        (MemoryLink storeLink, Func<int> storeStored) = ConnectRetaining(withStore);
        (MemoryLink plainLink, Func<int> plainStored) = ConnectRetaining(new MqttTopicRouter());
        byte[] hi = Retained(ClientPackets.PublishQoS0);
        byte[] yo = Retained(Hex.Parse("30 08 00 03 61 2F 62 00 79 6F"));
        DeliverAlternately(storeLink, hi, yo);
        DeliverAlternately(plainLink, hi, yo);

        // Act
        long withOne = LeastAllocated(_ => DeliverAlternately(storeLink, hi, yo, RoundIterations));
        long withoutOne = LeastAllocated(_ => DeliverAlternately(plainLink, hi, yo, RoundIterations));

        // Assert
        if (s_serverIsOptimized)
        {
            withOne.ShouldBe(withoutOne);
        }

        withOne.ShouldBeGreaterThan(0);
        storeStored().ShouldBe(2 * Iterations);
        plainStored().ShouldBe(2 * Iterations);
        (await withStore.StopRetainedAsync().Within("the stop")).ShouldBe(0);
    }

    /// <summary>
    /// Proves that a subscribe that is sent the topic's retained message allocates nothing in an optimized build, as
    /// one that is sent none: finding the message and handing it to the connection make neither a string nor an
    /// array.
    /// </summary>
    /// <param name="withRetainedMessage">
    /// Whether the topic has a retained message.
    /// </param>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void RouterSubscribe_SubscriptionThatIsThere_AllocatesNothingWithOrWithoutARetainedMessage(
        bool withRetainedMessage)
    {
        // Arrange
        (_, TestConnection connection, MqttWireConnection server) = Connect(connect: null);
        MqttTopicRouter router = new();
        if (withRetainedMessage)
        {
            router.Retain(ServerHarness.Topic, s_hi, MqttQoS.AtMostOnce).ShouldBe(MqttRetainResult.Stored);
        }

        MqttSubscribeOptions options = new(MqttQoS.AtMostOnce);
        MemoryLink link = connection.Link;
        SubscribeEach(router, server, options);
        link.TakeWritten();

        // Act
        long allocated = LeastAllocated(_ => SubscribeEach(router, server, options, count: RoundIterations));

        // Assert
        AssertNothingAllocated(allocated);
        link.TakeWritten().ShouldBe(
            withRetainedMessage ? Repeat(Retained(ClientPackets.PublishQoS0), Iterations) : []);
        router.CountSubscribers("a/b"u8).ShouldBe(1);
    }

    /// <summary>
    /// Proves that a message sent with the retain flag allocates nothing in an optimized build, as one sent without:
    /// the flag lies in the waiting message beside its QoS.
    /// </summary>
    [Fact]
    public void TrySend_WithRetainOnAnOpenSocket_AllocatesNothing()
    {
        // Arrange
        (_, TestConnection connection, MqttWireConnection server) = Connect(connect: null);
        MemoryLink link = connection.Link;
        for (int i = 0; i < Iterations; i++)
        {
            server.TrySend(ServerHarness.Topic, s_hi, MqttQoS.AtMostOnce, retain: true);
        }

        link.TakeWritten();
        byte[] expected = Repeat(Retained(ClientPackets.PublishQoS0), Iterations);

        // Act
        long allocated = LeastAllocated(_ =>
        {
            for (int i = 0; i < RoundIterations; i++)
            {
                server.TrySend(ServerHarness.Topic, s_hi, MqttQoS.AtMostOnce, retain: true);
            }
        });

        // Assert
        AssertNothingAllocated(allocated);
        link.TakeWritten().ShouldBe(expected);
    }

    /// <summary>
    /// Proves that a message sent with a lifetime allocates nothing in an optimized build, written at once or after
    /// it waited: the end of its lifetime lies in the waiting message beside its QoS, and what is left of it is
    /// written as the packet's one property.
    /// </summary>
    [Fact]
    public void TrySend_WithALifetime_AllocatesNothing()
    {
        // Arrange
        (_, TestConnection connection, MqttWireConnection server) = Connect(connect: null);
        MemoryLink link = connection.Link;
        TimeSpan lifetime = TimeSpan.FromSeconds(60);
        for (int i = 0; i < Iterations; i++)
        {
            server.TrySend(ServerHarness.Topic, s_hi, MqttQoS.AtMostOnce, retain: true, lifetime);
        }

        link.TakeWritten();
        byte[] expected = Repeat(Hex.Parse("31 0D 00 03 61 2F 62 05 02 00 00 00 3C 68 69"), Iterations);

        // Act
        long allocated = LeastAllocated(_ =>
        {
            for (int i = 0; i < RoundIterations; i++)
            {
                server.TrySend(ServerHarness.Topic, s_hi, MqttQoS.AtMostOnce, retain: true, lifetime);
            }
        });

        // Assert
        AssertNothingAllocated(allocated);
        link.TakeWritten().ShouldBe(expected);
    }

    /// <summary>
    /// Proves that receiving a PUBLISH with a Message Expiry Interval and reading the interval in the host's
    /// <c>OnPublish</c> allocates nothing in an optimized build: the interval is read from the packet's bytes when it
    /// is asked for.
    /// </summary>
    [Fact]
    public void Receive_PublishWithAMessageExpiryInterval_AllocatesNothing()
    {
        // Arrange
        (ServerHarness harness, TestConnection connection, _) = Connect(connect: null);
        double seconds = 0;
        harness.Handler.Publish = (_, in publish) =>
        {
            seconds += publish.MessageExpiryInterval?.TotalSeconds ?? 0;
            return MqttPublishResult.Accepted;
        };
        MemoryLink link = connection.Link;

        // Topic "a/b", the Message Expiry Interval of 5 seconds, payload "hi".
        byte[] packet = Hex.Parse("30 0D 00 03 61 2F 62 05 02 00 00 00 05 68 69");
        DeliverEach(link, packet);

        // Act
        long allocated = LeastAllocated(_ => DeliverEach(link, packet, RoundIterations));

        // Assert
        AssertNothingAllocated(allocated);
        seconds.ShouldBe(2 * Iterations * 5);
    }

    /// <summary>
    /// Proves that a message sent with a lifetime and properties allocates nothing in an optimized build when it is
    /// written at once: the properties are the host's own bytes, copied behind the lifetime into the rented buffer.
    /// </summary>
    [Fact]
    public void TrySend_WithLifetimeAndProperties_AllocatesNothing()
    {
        // Arrange
        (_, TestConnection connection, MqttWireConnection server) = Connect(connect: null);
        MemoryLink link = connection.Link;
        TimeSpan lifetime = TimeSpan.FromSeconds(60);
        MqttMessageProperties properties = ServerPackets.EveryProperty;
        for (int i = 0; i < Iterations; i++)
        {
            server.TrySend(ServerHarness.Topic, s_hi, MqttQoS.AtMostOnce, retain: false, lifetime, properties);
        }

        link.TakeWritten();
        byte[] expected = Repeat(
            [.. Hex.Parse("30 28 00 03 61 2F 62 20 02 00 00 00 3C"), .. ServerPackets.EveryPropertyBytes, 0x68, 0x69],
            Iterations);

        // Act
        long allocated = LeastAllocated(_ =>
        {
            for (int i = 0; i < RoundIterations; i++)
            {
                server.TrySend(ServerHarness.Topic, s_hi, MqttQoS.AtMostOnce, retain: false, lifetime, properties);
            }
        });

        // Assert
        AssertNothingAllocated(allocated);
        link.TakeWritten().ShouldBe(expected);
    }

    /// <summary>
    /// Proves that a message sent with properties that waits behind a held write allocates nothing in an optimized
    /// build once the queue exists: the properties lie in the waiting slot as the payload does. Each hold of 50
    /// deliveries is started and released outside the measurement.
    /// </summary>
    [Fact]
    public void TrySend_WithPropertiesBehindAHeldWrite_AllocatesNothingOnceTheQueueExists()
    {
        // Arrange
        (_, TestConnection connection, MqttWireConnection server) = Connect(connect: null);
        MemoryLink link = connection.Link;
        MqttMessageProperties properties = ServerPackets.EveryProperty;
        byte[] withProperties =
            ServerPackets.BuildPublish(MqttQoS.AtMostOnce, "a/b"u8, 0, ServerPackets.EveryPropertyBytes, "hi"u8);
        byte[] hold = [.. ClientPackets.PublishQoS0, .. Repeat(withProperties, DeliveriesPerHold)];
        byte[] expected = Repeat(hold, Iterations / DeliveriesPerHold);
        SendBehindHeldWrites(connection, server, properties);
        link.TakeWritten();

        // Act
        long allocated = LeastMeasured(_ =>
            SendBehindHeldWrites(connection, server, properties, count: RoundIterations));

        // Assert
        AssertNothingAllocated(allocated);
        link.TakeWritten().ShouldBe(expected);
        server.GetCounts().WaitingDeliveries.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a message sent with a Subscription Identifier, a lifetime and properties allocates nothing in an
    /// optimized build when it is written at once: the identifier lies in the delivery's own word and is written
    /// into the rented buffer.
    /// </summary>
    [Fact]
    public void TrySend_WithASubscriptionIdentifier_AllocatesNothing()
    {
        // Arrange
        (_, TestConnection connection, MqttWireConnection server) = Connect(connect: null);
        MemoryLink link = connection.Link;
        TimeSpan lifetime = TimeSpan.FromSeconds(60);
        MqttMessageProperties properties = ServerPackets.EveryProperty;
        for (int i = 0; i < Iterations; i++)
        {
            server.TrySend(ServerHarness.Topic, s_hi, MqttQoS.AtMostOnce, retain: false, lifetime, properties, 16_384);
        }

        link.TakeWritten();
        byte[] expected = Repeat(
        [
            .. Hex.Parse("30 2C 00 03 61 2F 62 24 02 00 00 00 3C 0B 80 80 01"),
            .. ServerPackets.EveryPropertyBytes,
            0x68,
            0x69,
        ], Iterations);

        // Act
        long allocated = LeastAllocated(_ =>
        {
            for (int i = 0; i < RoundIterations; i++)
            {
                server.TrySend(
                    ServerHarness.Topic, s_hi, MqttQoS.AtMostOnce, retain: false, lifetime, properties, 16_384);
            }
        });

        // Assert
        AssertNothingAllocated(allocated);
        link.TakeWritten().ShouldBe(expected);
    }

    /// <summary>
    /// Proves that a message sent with a Subscription Identifier that waits behind a held write allocates nothing in
    /// an optimized build once the queue exists: the identifier lies in the waiting slot, which is no larger for it.
    /// Each hold of 50 deliveries is started and released outside the measurement.
    /// </summary>
    [Fact]
    public void TrySend_WithASubscriptionIdentifierBehindAHeldWrite_AllocatesNothingOnceTheQueueExists()
    {
        // Arrange
        (_, TestConnection connection, MqttWireConnection server) = Connect(connect: null);
        MemoryLink link = connection.Link;
        MqttMessageProperties properties = ServerPackets.EveryProperty;
        byte[] withIdentifier = ServerPackets.BuildPublish(MqttQoS.AtMostOnce, "a/b"u8, 0,
            [0x0B, 0x07, .. ServerPackets.EveryPropertyBytes], "hi"u8);
        byte[] hold = [.. ClientPackets.PublishQoS0, .. Repeat(withIdentifier, DeliveriesPerHold)];
        byte[] expected = Repeat(hold, Iterations / DeliveriesPerHold);
        SendBehindHeldWrites(connection, server, properties, subscriptionIdentifier: 7);
        link.TakeWritten();

        // Act
        long allocated = LeastMeasured(_ =>
            SendBehindHeldWrites(connection, server, properties, subscriptionIdentifier: 7, RoundIterations));

        // Assert
        AssertNothingAllocated(allocated);
        link.TakeWritten().ShouldBe(expected);
        server.GetCounts().WaitingDeliveries.ShouldBe(0);
    }

    /// <summary>
    /// Proves a delivery of 200,000 bytes with a Subscription Identifier, written as a header and then in pieces
    /// straight from the host's memory, allocates nothing in an optimized build. The first delivery's bytes are
    /// checked whole; the link then only counts the writes, five for each delivery.
    /// </summary>
    [Fact]
    public void TrySend_LargePayloadWithASubscriptionIdentifier_AllocatesNothing()
    {
        // Arrange
        (_, TestConnection connection, MqttWireConnection server) = Connect(connect: null);
        MemoryLink link = connection.Link;
        byte[] payload = ServerPackets.Letters('x', LargePayloadLength);
        SendIdentified(server, payload, times: 1);
        link.TakeWritten().ShouldBe(
            ServerPackets.BuildPublish(MqttQoS.AtMostOnce, "a/b"u8, 0, [0x0B, 0x07], payload));
        link.DiscardsWritten = true;
        SendIdentified(server, payload, Iterations);
        int writesBefore = link.WriteCount;

        // Act
        long allocated = LeastAllocated(_ => SendIdentified(server, payload, RoundIterations));

        // Assert
        AssertNothingAllocated(allocated);
        (link.WriteCount - writesBefore).ShouldBe(LargeDeliveryWrites * Iterations);
        server.GetCounts().IsWriting.ShouldBeFalse();

        static void SendIdentified(MqttWireConnection server, byte[] payload, int times)
        {
            for (int i = 0; i < times; i++)
            {
                server.TrySend(ServerHarness.Topic, payload, MqttQoS.AtMostOnce, retain: false, expiresIn: null,
                    properties: default, subscriptionIdentifier: 7);
            }
        }
    }

    /// <summary>
    /// Proves that receiving a PUBLISH with every property a host can read, and reading each in the host's
    /// <c>OnPublish</c>, allocates nothing in an optimized build: every reader is a view of the packet's bytes.
    /// </summary>
    [Fact]
    public void Receive_PublishReadingEveryProperty_AllocatesNothing()
    {
        // Arrange
        (ServerHarness harness, TestConnection connection, _) = Connect(connect: null);
        long read = 0;
        harness.Handler.Publish = (_, in publish) =>
        {
            read += (int)publish.PayloadFormat + publish.ContentType.Length + publish.ResponseTopic.Length
                + publish.CorrelationData.Length + (long)(publish.MessageExpiryInterval?.TotalSeconds ?? 0);
            foreach (MqttUtf8UserProperty property in publish.UserProperties)
            {
                read += property.Name.Length + property.Value.Length;
            }

            return MqttPublishResult.Accepted;
        };
        MemoryLink link = connection.Link;
        byte[] packet = ServerPackets.BuildPublish(MqttQoS.AtMostOnce, "a/b"u8, 0,
            [0x02, 0x00, 0x00, 0x00, 0x05, .. ServerPackets.EveryPropertyBytes], "hi"u8);
        DeliverEach(link, packet);

        // Act
        long allocated = LeastAllocated(_ => DeliverEach(link, packet, RoundIterations));

        // Assert: 1, 4, 3, 2, 5 and 1 + 1 for each publish.
        AssertNothingAllocated(allocated);
        read.ShouldBe(2 * Iterations * (1 + 4 + 3 + 2 + 5 + 2));
    }

    /// <summary>
    /// Proves that <see cref="MqttTopicRouter.PublishFrom"/> of a client's publish with properties allocates, in an
    /// optimized build, the one copy of the payload and the one copy of the properties that its two subscribers
    /// share, and no more.
    /// </summary>
    [Fact]
    public void RouterPublishFrom_ClientMessageWithProperties_AllocatesOnlyThePayloadAndPropertiesCopies()
    {
        // Arrange
        (ServerHarness harness, TestConnection connection, MqttWireConnection server) = Connect(connect: null);
        MqttTopicRouter router = new();
        TestConnection second = harness.Connect("c2");
        TestConnection third = harness.Connect("c3");
        router.Subscribe(server, "a/b", new MqttSubscribeOptions(MqttQoS.AtMostOnce, noLocal: true)).ShouldBeTrue();
        router.Subscribe(second.Connection.ShouldNotBeNull(), "a/b", new MqttSubscribeOptions(MqttQoS.AtMostOnce))
            .ShouldBeTrue();
        router.Subscribe(third.Connection.ShouldNotBeNull(), "a/b", new MqttSubscribeOptions(MqttQoS.AtMostOnce))
            .ShouldBeTrue();
        int taken = 0;
        harness.Handler.Publish = (publisher, in publish) =>
        {
            taken += router.PublishFrom(publisher, publish);
            return MqttPublishResult.Accepted;
        };
        MemoryLink link = connection.Link;
        byte[] packet =
            ServerPackets.BuildPublish(MqttQoS.AtMostOnce, "a/b"u8, 0, ServerPackets.EveryPropertyBytes, "hi"u8);
        DeliverEach(link, packet);
        second.Link.TakeWritten();
        third.Link.TakeWritten();
        byte[] expected = Repeat(packet, Iterations);

        // What the copy of the 27 bytes of the properties takes on the heap, measured rather than assumed.
        long beforeOne = GC.GetAllocatedBytesForCurrentThread();
        byte[] one = new byte[ServerPackets.EveryPropertyBytes.Length];
        long propertiesCopyBytes = GC.GetAllocatedBytesForCurrentThread() - beforeOne;

        // Act
        long allocated = LeastAllocated(_ => DeliverEach(link, packet, RoundIterations));

        // Assert
        if (s_serverIsOptimized)
        {
            allocated.ShouldBe(Iterations * (PayloadCopyBytes + propertiesCopyBytes));
        }

        one.Length.ShouldBe(27);
        taken.ShouldBe(2 * 2 * Iterations);
        link.TakeWritten().ShouldBeEmpty();
        second.Link.TakeWritten().ShouldBe(expected);
        third.Link.TakeWritten().ShouldBe(expected);
    }

    /// <summary>
    /// Proves that a retained publish with properties that repeats what the router keeps, the same properties
    /// included, allocates nothing in an optimized build and changes nothing.
    /// </summary>
    [Fact]
    public void RouterRetain_PublishWithPropertiesThatRepeatsWhatIsKept_AllocatesNothing()
    {
        // Arrange
        (ServerHarness harness, TestConnection connection, _) = Connect(connect: null);
        MqttTopicRouter router = new();
        int unchanged = 0;
        harness.Handler.Publish = (_, in publish) =>
        {
            unchanged += router.Retain(publish) == MqttRetainResult.Unchanged ? 1 : 0;
            return MqttPublishResult.Accepted;
        };
        MemoryLink link = connection.Link;
        byte[] retained = Retained(
            ServerPackets.BuildPublish(MqttQoS.AtMostOnce, "a/b"u8, 0, ServerPackets.EveryPropertyBytes, "hi"u8));
        DeliverEach(link, retained);

        // Act
        long allocated = LeastAllocated(_ => DeliverEach(link, retained, RoundIterations));

        // Assert: every publish but the first, which stored the message, found it unchanged.
        AssertNothingAllocated(allocated);
        unchanged.ShouldBe((2 * Iterations) - 1);
        router.RetainedCount.ShouldBe(1);
        router.RetainedBytes.ShouldBe(3 + 2 + 27);
    }

    /// <summary>
    /// Copies a PUBLISH and sets its retain flag.
    /// </summary>
    /// <param name="packet">
    /// The packet, which is not changed.
    /// </param>
    /// <returns>
    /// The copy, with bit 0 of its first byte set.
    /// </returns>
    private static byte[] Retained(byte[] packet)
    {
        byte[] retained = [.. packet];
        retained[0] |= 0x01;
        return retained;
    }

    /// <summary>
    /// Delivers two packets in turn, <see cref="Iterations"/> packets in all, each in a read of its own.
    /// </summary>
    /// <param name="link">
    /// The connection's link, taken from the harness beforehand.
    /// </param>
    /// <param name="first">
    /// The packet of every even turn.
    /// </param>
    /// <param name="second">
    /// The packet of every odd turn.
    /// </param>
    /// <param name="count">
    /// How many packets; <see cref="Iterations"/> unless a measurement splits them into rounds.
    /// </param>
    private static void DeliverAlternately(MemoryLink link, byte[] first, byte[] second, int count = Iterations)
    {
        for (int i = 0; i < count; i++)
        {
            link.Deliver(i % 2 == 0 ? first : second);
        }
    }

    /// <summary>
    /// Subscribes a connection to "a/b" <see cref="Iterations"/> times.
    /// </summary>
    /// <param name="router">
    /// The router.
    /// </param>
    /// <param name="server">
    /// The connection.
    /// </param>
    /// <param name="options">
    /// The options of the subscription.
    /// </param>
    /// <param name="count">
    /// How many subscribes; <see cref="Iterations"/> unless a measurement splits them into rounds.
    /// </param>
    private static void SubscribeEach(
        MqttTopicRouter router, MqttWireConnection server, MqttSubscribeOptions options, int count = Iterations)
    {
        for (int i = 0; i < count; i++)
        {
            router.Subscribe(server, "a/b", options);
        }
    }

    /// <summary>
    /// Connects a client to a server that rents from the shared pool and whose handler records no calls, and drops
    /// the CONNACK from the written bytes.
    /// </summary>
    /// <param name="connect">
    /// The CONNECT, or <see langword="null"/> for the harness's own.
    /// </param>
    /// <param name="configure">
    /// Changes the default options, or <see langword="null"/> to keep them.
    /// </param>
    /// <param name="meters">
    /// The factory of the server's meter, or <see langword="null"/> for a server without metrics.
    /// </param>
    /// <returns>
    /// The harness, the connection, and the server's side of it.
    /// </returns>
    private static (ServerHarness Harness, TestConnection Connection, MqttWireConnection Server) Connect(byte[]? connect,
        Action<MqttWireServerOptions>? configure = null, IMeterFactory? meters = null)
    {
        ServerHarness harness = ServerHarness.Create(configure, pool: ArrayPool<byte>.Shared, meters: meters);
        harness.Handler.RecordsCalls = false;
        TestConnection connection = harness.Connect(connect: connect);
        return (harness, connection, connection.Connection.ShouldNotBeNull());
    }

    /// <summary>
    /// Connects <see cref="Connections"/> clients to one server, each with a client id of its own and, when asked,
    /// a QoS 1 delivery whose PUBACK never comes.
    /// </summary>
    /// <param name="holdRecords">
    /// Whether each connection is left holding an exchange record.
    /// </param>
    /// <param name="meters">
    /// The factory of the server's meter, or <see langword="null"/> for a server without metrics.
    /// </param>
    /// <returns>
    /// The harness.
    /// </returns>
    private static ServerHarness ConnectMany(bool holdRecords, IMeterFactory? meters = null)
    {
        ServerHarness harness = ServerHarness.Create(pool: ArrayPool<byte>.Shared, meters: meters);
        harness.Handler.RecordsCalls = false;
        for (int i = 0; i < Connections; i++)
        {
            TestConnection connection = harness.Connect($"c{i}");
            if (holdRecords)
            {
                connection.Connection.ShouldNotBeNull().TrySend(ServerHarness.Topic, s_hi, MqttQoS.AtLeastOnce)
                    .ShouldBe(MqttSendResult.Taken);
            }
        }

        return harness;
    }

    /// <summary>
    /// Delivers a packet <see cref="Iterations"/> times, each in a read of its own.
    /// </summary>
    /// <param name="link">
    /// The connection's link, taken from the harness beforehand.
    /// </param>
    /// <param name="packet">
    /// The packet.
    /// </param>
    /// <param name="count">
    /// How many deliveries; <see cref="Iterations"/> unless a measurement splits them into rounds.
    /// </param>
    private static void DeliverEach(MemoryLink link, byte[] packet, int count = Iterations)
    {
        for (int i = 0; i < count; i++)
        {
            link.Deliver(packet);
        }
    }

    /// <summary>
    /// Runs <see cref="Iterations"/> QoS 2 exchanges from the client with identifier 7: PUBLISH, then PUBREL.
    /// </summary>
    /// <param name="link">
    /// The connection's link, taken from the harness beforehand.
    /// </param>
    /// <param name="count">
    /// How many exchanges; <see cref="Iterations"/> unless a measurement splits them into rounds.
    /// </param>
    private static void ExchangeQoS2(MemoryLink link, int count = Iterations)
    {
        for (int i = 0; i < count; i++)
        {
            link.Deliver(ClientPackets.PublishQoS2Id7);
            link.Deliver(ClientPackets.PubRel7);
        }
    }

    /// <summary>
    /// Sends a payload to "a/b" <see cref="Iterations"/> times.
    /// </summary>
    /// <param name="server">
    /// The connection.
    /// </param>
    /// <param name="payload">
    /// The payload.
    /// </param>
    /// <param name="qos">
    /// The QoS.
    /// </param>
    /// <param name="count">
    /// How many sends; <see cref="Iterations"/> unless a measurement splits them into rounds.
    /// </param>
    private static void SendEach(MqttWireConnection server, byte[] payload, MqttQoS qos, int count = Iterations)
    {
        for (int i = 0; i < count; i++)
        {
            server.TrySend(ServerHarness.Topic, payload, qos);
        }
    }

    /// <summary>
    /// Runs <see cref="Iterations"/> QoS 1 exchanges of a delivery: <c>TrySend</c>, then the client's PUBACK.
    /// </summary>
    /// <param name="server">
    /// The connection.
    /// </param>
    /// <param name="link">
    /// The connection's link, taken from the harness beforehand.
    /// </param>
    /// <param name="pubAcks">
    /// The PUBACK of each identifier, built beforehand; identifier <c>n</c> at index <c>n - 1</c>.
    /// </param>
    /// <param name="first">
    /// The index of the PUBACK of the first exchange.
    /// </param>
    /// <param name="count">
    /// How many exchanges; <see cref="Iterations"/> unless a measurement splits them into rounds.
    /// </param>
    private static void ExchangeQoS1(
        MqttWireConnection server, MemoryLink link, byte[][] pubAcks, int first, int count = Iterations)
    {
        for (int i = 0; i < count; i++)
        {
            server.TrySend(ServerHarness.Topic, s_hi, MqttQoS.AtLeastOnce);
            link.Deliver(pubAcks[first + i]);
        }
    }

    /// <summary>
    /// Runs <see cref="Iterations"/> rounds of two QoS 0 deliveries over a link that leaves every write pending: the
    /// first is handed to the link and pends, the second waits behind it, the completion of the first write writes
    /// the second, which pends in its turn, and the completion of that leaves the send path idle.
    /// </summary>
    /// <param name="server">
    /// The connection.
    /// </param>
    /// <param name="link">
    /// The connection's link, in the mode of <see cref="MemoryLink.PendWrites"/>.
    /// </param>
    /// <param name="count">
    /// How many rounds; <see cref="Iterations"/> unless a measurement splits them into rounds.
    /// </param>
    private static void SendPendingEach(MqttWireConnection server, MemoryLink link, int count = Iterations)
    {
        for (int i = 0; i < count; i++)
        {
            server.TrySend(ServerHarness.Topic, s_hi, MqttQoS.AtMostOnce);
            server.TrySend(ServerHarness.Topic, s_hi, MqttQoS.AtMostOnce);
            link.CompletePendingWrite();
            link.CompletePendingWrite();
        }
    }

    /// <summary>
    /// Runs <see cref="Iterations"/> QoS 1 exchanges of a delivery over a link that leaves every write pending:
    /// <c>TrySend</c>, the completion of its write, then the client's PUBACK.
    /// </summary>
    /// <param name="server">
    /// The connection.
    /// </param>
    /// <param name="link">
    /// The connection's link, in the mode of <see cref="MemoryLink.PendWrites"/>.
    /// </param>
    /// <param name="pubAcks">
    /// The PUBACK of each identifier, built beforehand; identifier <c>n</c> at index <c>n - 1</c>.
    /// </param>
    /// <param name="first">
    /// The index of the PUBACK of the first exchange.
    /// </param>
    /// <param name="count">
    /// How many exchanges; <see cref="Iterations"/> unless a measurement splits them into rounds.
    /// </param>
    private static void ExchangeQoS1Pending(
        MqttWireConnection server, MemoryLink link, byte[][] pubAcks, int first, int count = Iterations)
    {
        for (int i = 0; i < count; i++)
        {
            server.TrySend(ServerHarness.Topic, s_hi, MqttQoS.AtLeastOnce);
            link.CompletePendingWrite();
            link.Deliver(pubAcks[first + i]);
        }
    }

    /// <summary>
    /// Sends a large payload <see cref="Iterations"/> times over a link that leaves every write pending, completing
    /// each piece of each delivery in turn.
    /// </summary>
    /// <param name="server">
    /// The connection.
    /// </param>
    /// <param name="link">
    /// The connection's link, in the mode of <see cref="MemoryLink.PendWrites"/>.
    /// </param>
    /// <param name="payload">
    /// The payload, written in pieces from this memory.
    /// </param>
    /// <param name="count">
    /// How many sends; <see cref="Iterations"/> unless a measurement splits them into rounds.
    /// </param>
    private static void SendLargePendingEach(
        MqttWireConnection server, MemoryLink link, byte[] payload, int count = Iterations)
    {
        for (int i = 0; i < count; i++)
        {
            server.TrySend(ServerHarness.Topic, payload, MqttQoS.AtMostOnce);
            CompleteEveryPendingWrite(link);
        }
    }

    /// <summary>
    /// Completes the pending write of a link, and each write its completion leaves pending in its turn, until none
    /// is pending.
    /// </summary>
    /// <param name="link">
    /// The link, in the mode of <see cref="MemoryLink.PendWrites"/>.
    /// </param>
    /// <returns>
    /// How many writes were completed.
    /// </returns>
    private static int CompleteEveryPendingWrite(MemoryLink link)
    {
        int completed = 0;
        while (link.CompletePendingWrite())
        {
            completed++;
        }

        return completed;
    }

    /// <summary>
    /// Runs <see cref="Iterations"/> rounds of two QoS 1 deliveries against a window of 1: A is written, B waits, A's
    /// PUBACK lets B out, and B's PUBACK ends its exchange.
    /// </summary>
    /// <param name="server">
    /// The connection, whose client announced Receive Maximum 1.
    /// </param>
    /// <param name="link">
    /// The connection's link, taken from the harness beforehand.
    /// </param>
    /// <param name="pubAcks">
    /// The PUBACK of each identifier, built beforehand; identifier <c>n</c> at index <c>n - 1</c>.
    /// </param>
    /// <param name="first">
    /// The index of the PUBACK of the first delivery.
    /// </param>
    /// <param name="count">
    /// How many rounds; <see cref="Iterations"/> unless a measurement splits them into rounds.
    /// </param>
    private static void ReleaseByTheWindowEach(
        MqttWireConnection server, MemoryLink link, byte[][] pubAcks, int first, int count = Iterations)
    {
        for (int i = 0; i < count; i++)
        {
            server.TrySend(ServerHarness.Topic, s_hi, MqttQoS.AtLeastOnce);
            server.TrySend(ServerHarness.Topic, s_hi, MqttQoS.AtLeastOnce);
            link.Deliver(pubAcks[first + (2 * i)]);
            link.Deliver(pubAcks[first + (2 * i) + 1]);
        }
    }

    /// <summary>
    /// Sends <see cref="Iterations"/> QoS 0 deliveries behind held writes, <see cref="DeliveriesPerHold"/> behind
    /// each, and measures only the sends that wait: each hold's write is started, and released, outside the
    /// measurement.
    /// </summary>
    /// <param name="connection">
    /// The connection.
    /// </param>
    /// <param name="server">
    /// The server's side of it.
    /// </param>
    /// <param name="properties">
    /// The properties the measured sends carry; the default value for none.
    /// </param>
    /// <param name="subscriptionIdentifier">
    /// The Subscription Identifier the measured sends carry; 0, the default, for none, and the sends then go through
    /// the overload that takes none.
    /// </param>
    /// <param name="count">
    /// How many sends, a multiple of <see cref="DeliveriesPerHold"/>; <see cref="Iterations"/> unless a measurement
    /// splits them into rounds.
    /// </param>
    /// <returns>
    /// The bytes the measured sends allocated, together.
    /// </returns>
    private static long SendBehindHeldWrites(TestConnection connection, MqttWireConnection server,
        MqttMessageProperties properties = default, uint subscriptionIdentifier = 0, int count = Iterations)
    {
        long allocated = 0;
        for (int hold = 0; hold < count / DeliveriesPerHold; hold++)
        {
            connection.Link.HoldWrites();
            server.TrySend(ServerHarness.Topic, s_hi, MqttQoS.AtMostOnce);
            long before = GC.GetAllocatedBytesForCurrentThread();
            for (int i = 0; i < DeliveriesPerHold; i++)
            {
                _ = subscriptionIdentifier == 0
                    ? server.TrySend(ServerHarness.Topic, s_hi, MqttQoS.AtMostOnce, retain: false, expiresIn: null,
                        properties)
                    : server.TrySend(ServerHarness.Topic, s_hi, MqttQoS.AtMostOnce, retain: false, expiresIn: null,
                        properties, subscriptionIdentifier);
            }

            allocated += GC.GetAllocatedBytesForCurrentThread() - before;
            connection.CompleteHeldWrites();
        }

        return allocated;
    }

    /// <summary>
    /// Delivers <see cref="Iterations"/> QoS 1 publishes behind held writes, <see cref="AnswersPerHold"/> behind each,
    /// and measures only the publishes, whose PUBACKs wait: each hold's write is started, and released, outside the
    /// measurement.
    /// </summary>
    /// <param name="connection">
    /// The connection.
    /// </param>
    /// <param name="server">
    /// The server's side of it.
    /// </param>
    /// <param name="count">
    /// How many publishes, a multiple of <see cref="AnswersPerHold"/>; <see cref="Iterations"/> unless a measurement
    /// splits them into rounds.
    /// </param>
    /// <returns>
    /// The bytes the measured publishes allocated, together.
    /// </returns>
    private static long AnswerBehindHeldWrites(
        TestConnection connection, MqttWireConnection server, int count = Iterations)
    {
        MemoryLink link = connection.Link;
        long allocated = 0;
        for (int hold = 0; hold < count / AnswersPerHold; hold++)
        {
            link.HoldWrites();
            server.TrySend(ServerHarness.Topic, s_hi, MqttQoS.AtMostOnce);
            long before = GC.GetAllocatedBytesForCurrentThread();
            for (int i = 0; i < AnswersPerHold; i++)
            {
                link.Deliver(ClientPackets.PublishQoS1);
            }

            allocated += GC.GetAllocatedBytesForCurrentThread() - before;
            connection.CompleteHeldWrites();
        }

        return allocated;
    }

    /// <summary>
    /// Runs the sweep <see cref="Iterations"/> times, with the clock where it is, so that no deadline has passed.
    /// </summary>
    /// <param name="harness">
    /// The harness whose server sweeps.
    /// </param>
    /// <param name="count">
    /// How many sweeps; <see cref="Iterations"/> unless a measurement splits them into rounds.
    /// </param>
    private static void SweepEach(ServerHarness harness, int count = Iterations)
    {
        MqttWireServer server = harness.Server;
        for (int i = 0; i < count; i++)
        {
            server.Sweep();
        }
    }

    /// <summary>
    /// Records <see cref="Iterations"/> ends, each with the next cause of a list and a duration of its own.
    /// </summary>
    /// <param name="recorder">
    /// The server's metrics.
    /// </param>
    /// <param name="causes">
    /// The causes, taken in turn.
    /// </param>
    /// <param name="count">
    /// How many ends; <see cref="Iterations"/> unless a measurement splits them into rounds.
    /// </param>
    private static void RecordEndEach(ServerMetrics recorder, CloseCause[] causes, int count = Iterations)
    {
        for (int i = 0; i < count; i++)
        {
            recorder.RecordEnd(causes[i % causes.Length], TimeSpan.FromMilliseconds(i));
        }
    }

    /// <summary>
    /// Counts <see cref="Iterations"/> refusals, each with the next cause of a list.
    /// </summary>
    /// <param name="recorder">
    /// The server's metrics.
    /// </param>
    /// <param name="causes">
    /// The causes, taken in turn.
    /// </param>
    /// <param name="code">
    /// The reason code of every refusal.
    /// </param>
    /// <param name="count">
    /// How many refusals; <see cref="Iterations"/> unless a measurement splits them into rounds.
    /// </param>
    private static void RecordRefusalEach(
        ServerMetrics recorder, CloseCause[] causes, MqttReasonCode code, int count = Iterations)
    {
        for (int i = 0; i < count; i++)
        {
            recorder.RecordRefusal(causes[i % causes.Length], code);
        }
    }

    /// <summary>
    /// Measures <see cref="Iterations"/> collections of every instrument a listener listens to, and asserts that each
    /// gave every measurement.
    /// </summary>
    /// <param name="metrics">
    /// The metrics of one server, with a listener.
    /// </param>
    /// <returns>
    /// The bytes the collections allocated, together.
    /// </returns>
    private static long MeasureCollections(MetricsSetup metrics)
    {
        long measured = metrics.Measurements;
        long allocated = LeastAllocated(_ => metrics.CollectEach(RoundIterations));
        (metrics.Measurements - measured).ShouldBe(MeasurementsPerCollection * Iterations);
        return allocated;
    }

    /// <summary>
    /// Collects the server's count of messages in one direction, through a listener of its own.
    /// </summary>
    /// <param name="metrics">
    /// The metrics of the server, with the listener whose listening made the server count.
    /// </param>
    /// <param name="direction">
    /// The direction: <c>receive</c> or <c>transmit</c>.
    /// </param>
    /// <returns>
    /// The count the collection gave for the direction.
    /// </returns>
    private static double CountedMessages(MetricsSetup metrics, string direction) =>
        metrics.Collect().Where(measured => measured.Instrument == "mqttwire.server.messages"
            && (string?)measured.Tags["network.io.direction"] == direction).ShouldHaveSingleItem().Value;

    /// <summary>
    /// Builds the PUBACK with success of every identifier from 1 on.
    /// </summary>
    /// <param name="count">
    /// How many identifiers.
    /// </param>
    /// <returns>
    /// The PUBACK of identifier <c>n</c> at index <c>n - 1</c>.
    /// </returns>
    private static byte[][] BuildPubAcks(int count) =>
        [.. Enumerable.Range(1, count).Select(static identifier => ServerPackets.PubAck((ushort)identifier))];

    /// <summary>
    /// Measures work in <see cref="MeasuredRounds"/> rounds, each the difference of two readings of the allocated bytes
    /// of the current thread, and gives the smallest reading for every round together.
    /// </summary>
    /// <remarks>
    /// A reading can count bytes that no code of the server or of the test allocated: the thread's allocation context
    /// can be retired in the middle of the work, outside a collection, and its unused remainder, up to 8 KiB, is then
    /// counted as allocated. In <see cref="Receive_PublishReadingEveryProperty_AllocatesNothing"/> the jump came once
    /// in a run of 1,000 deliveries and was the context's remainder to the byte: 8,184 bytes on a fresh context, 64 to
    /// 80 on one filled up to its end. A cost for each call is in every round and is still seen, multiplied by the
    /// rounds; an allocation made in only some of the rounds, such as one made once, is not. The growth of a list or a
    /// table falls in one round and is not seen here either; the heap test of <c>ServerBufferTests</c> is what catches
    /// accumulation.
    /// </remarks>
    /// <param name="round">
    /// The work of one round, given the round's number from 0; <see cref="RoundIterations"/> iterations.
    /// </param>
    /// <returns>
    /// The smallest reading of a round, times <see cref="MeasuredRounds"/>: what <see cref="Iterations"/> iterations
    /// allocate.
    /// </returns>
    private static long LeastAllocated(Action<int> round)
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

    /// <summary>
    /// Runs work that measures itself in <see cref="MeasuredRounds"/> rounds, and gives the smallest of its readings
    /// for every round together, as <see cref="LeastAllocated"/> does.
    /// </summary>
    /// <param name="round">
    /// The work of one round, given the round's number from 0, which returns the bytes it allocated in what it
    /// measured; <see cref="RoundIterations"/> iterations.
    /// </param>
    /// <returns>
    /// The smallest reading of a round, times <see cref="MeasuredRounds"/>.
    /// </returns>
    private static long LeastMeasured(Func<int, long> round)
    {
        long least = long.MaxValue;
        for (int i = 0; i < MeasuredRounds; i++)
        {
            least = Math.Min(least, round(i));
        }

        return least * MeasuredRounds;
    }

    /// <summary>
    /// Asserts a measurement found no allocation, in an optimized build of the server.
    /// </summary>
    /// <param name="allocated">
    /// The bytes the measured work allocated.
    /// </param>
    private static void AssertNothingAllocated(long allocated)
    {
        if (s_serverIsOptimized)
        {
            allocated.ShouldBe(0);
        }
    }

    /// <summary>
    /// Repeats a packet.
    /// </summary>
    /// <param name="packet">
    /// The packet.
    /// </param>
    /// <param name="count">
    /// How many times.
    /// </param>
    /// <returns>
    /// The packet <paramref name="count"/> times over.
    /// </returns>
    private static byte[] Repeat(byte[] packet, int count)
    {
        byte[] bytes = new byte[packet.Length * count];
        for (int i = 0; i < count; i++)
        {
            packet.CopyTo(bytes, i * packet.Length);
        }

        return bytes;
    }

    /// <summary>
    /// The metrics of a server under test: a meter factory or none, and a started listener of every instrument of
    /// that factory's meters or none, whose callbacks only count the measurements, on the thread that measures. A
    /// <see cref="MeterCapture"/> would keep each measurement, which allocates. Disposing it stops the listener and
    /// disposes the factory's meters.
    /// </summary>
    private sealed class MetricsSetup : IDisposable
    {
        /// <summary>
        /// The factory, or <see langword="null"/> for a server without metrics.
        /// </summary>
        private readonly TestMeterFactory? _factory;

        /// <summary>
        /// The listener, or <see langword="null"/> for none.
        /// </summary>
        private readonly MeterListener? _listener;

        /// <summary>
        /// The measurements the listener was given so far; changed only with <see cref="Interlocked"/>.
        /// </summary>
        private long _measurements;

        /// <summary>
        /// Creates the factory and starts the listener, as asked.
        /// </summary>
        /// <param name="metered">
        /// Whether there is a factory.
        /// </param>
        /// <param name="listening">
        /// Whether a listener listens to the factory's meters; only with a factory.
        /// </param>
        /// <exception cref="ArgumentException">
        /// A listener is asked for without a factory.
        /// </exception>
        public MetricsSetup(bool metered, bool listening)
        {
            if (listening && !metered)
            {
                throw new ArgumentException("A listener needs a meter factory.", nameof(listening));
            }

            if (!metered)
            {
                return;
            }

            TestMeterFactory factory = new();
            _factory = factory;
            if (!listening)
            {
                return;
            }

            _listener = new MeterListener
            {
                InstrumentPublished = (instrument, listener) =>
                {
                    if (ReferenceEquals(instrument.Meter.Scope, factory))
                    {
                        listener.EnableMeasurementEvents(instrument);
                    }
                },
            };
            _listener.SetMeasurementEventCallback<int>((_, _, _, _) => Interlocked.Increment(ref _measurements));
            _listener.SetMeasurementEventCallback<long>((_, _, _, _) => Interlocked.Increment(ref _measurements));
            _listener.SetMeasurementEventCallback<double>((_, _, _, _) => Interlocked.Increment(ref _measurements));
            _listener.Start();
        }

        /// <summary>
        /// Gets the factory to give the server, or <see langword="null"/> for none.
        /// </summary>
        public IMeterFactory? Factory => _factory;

        /// <summary>
        /// Gets the number of measurements the listener was given so far; 0 without a listener.
        /// </summary>
        public long Measurements => Interlocked.Read(ref _measurements);

        /// <summary>
        /// Asks every observable instrument listened to for its values, on this thread.
        /// </summary>
        /// <param name="count">
        /// How many times; <see cref="Iterations"/> unless a measurement splits them into rounds.
        /// </param>
        /// <exception cref="InvalidOperationException">
        /// There is no listener.
        /// </exception>
        public void CollectEach(int count = Iterations)
        {
            MeterListener listener = _listener ?? throw new InvalidOperationException("Nothing listens.");
            for (int i = 0; i < count; i++)
            {
                listener.RecordObservableInstruments();
            }
        }

        /// <summary>
        /// Collects every observable instrument of the factory's meters once, through a listener of its own that keeps
        /// each measurement with its value and its tags. It is not for a measurement: keeping them allocates.
        /// </summary>
        /// <returns>
        /// What the collection gave.
        /// </returns>
        /// <exception cref="InvalidOperationException">
        /// There is no meter factory.
        /// </exception>
        public List<Measured> Collect()
        {
            using MeterCapture capture =
                new(_factory ?? throw new InvalidOperationException("There is no meter factory."));
            return capture.Collect();
        }

        /// <summary>
        /// Stops the listener and disposes the factory's meters.
        /// </summary>
        public void Dispose()
        {
            _listener?.Dispose();
            _factory?.Dispose();
        }
    }

    /// <summary>
    /// Connects a client to a server of its own whose host retains every publish in a router.
    /// </summary>
    /// <param name="router">
    /// The router.
    /// </param>
    /// <returns>
    /// The client's link, and what gives the number of publishes the router stored.
    /// </returns>
    private static (MemoryLink Link, Func<int> Stored) ConnectRetaining(MqttTopicRouter router)
    {
        (ServerHarness harness, TestConnection connection, _) = Connect(connect: null);
        int stored = 0;
        harness.Handler.Publish = (_, in publish) =>
        {
            stored += router.Retain(publish) == MqttRetainResult.Stored ? 1 : 0;
            return MqttPublishResult.Accepted;
        };
        return (connection.Link, () => stored);
    }

    /// <summary>
    /// A store that holds nothing and completes every save at once, so that what a retain allocates with a store is
    /// the router's alone.
    /// </summary>
    private sealed class InstantStore : IMqttRetainedMessageStore
    {
        /// <summary>
        /// Gives no record.
        /// </summary>
        /// <param name="cancellationToken">
        /// Not looked at.
        /// </param>
        /// <returns>
        /// An empty sequence.
        /// </returns>
        public IAsyncEnumerable<MqttRetainedRecord> LoadAsync(CancellationToken cancellationToken) =>
            AsyncEnumerable.Empty<MqttRetainedRecord>();

        /// <summary>
        /// Saves nothing, at once.
        /// </summary>
        /// <param name="changes">
        /// The changes, not kept.
        /// </param>
        /// <param name="cancellationToken">
        /// Not looked at.
        /// </param>
        /// <returns>
        /// A completed task.
        /// </returns>
        public Task SaveAsync(IReadOnlyList<MqttRetainedChange> changes, CancellationToken cancellationToken) =>
            Task.CompletedTask;
    }
}
