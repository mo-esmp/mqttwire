using System.Buffers.Binary;
using System.Diagnostics;
using System.Reflection;
using MqttWire.Tests.Codec;
using MqttWire.Tests.Link;
using static MqttWire.Tests.AllocationRounds;

namespace MqttWire.Tests.Client;

/// <summary>
/// Proves the client's hot paths allocate nothing in steady state (AGENTS "Hot Paths"): the read loop receiving at
/// QoS 0, 1 and 2 and sending its acknowledgements, a QoS 0 publish, a QoS 1 and a QoS 2 publish whose result nobody
/// reads (<c>TryPublish</c>) with their acknowledgements, and the keep-alive's PINGREQ and PINGRESP.
/// Each test runs its work once as a warm-up, so that every buffer and pool has reached its size, then measures
/// <see cref="Iterations"/> more in <see cref="AllocationRounds.MeasuredRounds"/> rounds, each the difference of two
/// readings of the allocated bytes of the current thread, and takes the smallest round for all of them
/// (<see cref="AllocationRounds.LeastAllocated"/>).
/// All measured work runs on the test thread: the in-memory link runs the read loop inline, and no request
/// completion is awaited. There is no send lock: a send that finds another write in progress waits in the send
/// path's queue, which is covered here too, with writes that the link keeps pending until the test ends them
/// (<see cref="MemoryLink.PendWrites"/>); such a write, which does not complete at once, allocates nothing once the
/// client's <c>SendPathContinuation</c> exists, which the warm-up creates. Everything the measured work touches is
/// taken before the first reading, the link too (<see cref="ClientHarness.Link"/> copies the connector's list on
/// every call). The tests run alone, not in parallel with others. A read loop that waits and wakes over a real
/// WebSocket is measured by <c>WebSocketClientBenchmarks</c> in the microbenchmarks.
/// </summary>
[Collection(nameof(ClientAllocationTests))]
[CollectionDefinition(nameof(ClientAllocationTests), DisableParallelization = true)]
public sealed class ClientAllocationTests
{
    /// <summary>
    /// The number of measured iterations, and of warm-up iterations before them.
    /// </summary>
    private const int Iterations = 1_000;

    /// <summary>
    /// The iterations of one measured round.
    /// </summary>
    private const int RoundIterations = Iterations / MeasuredRounds;

    /// <summary>
    /// The payload of the publishes these tests send, "hi".
    /// </summary>
    private static readonly byte[] s_hi = "hi"u8.ToArray();

    /// <summary>
    /// The Correlation Data of the publishes with properties, 01 02.
    /// </summary>
    private static readonly byte[] s_correlationData = [1, 2];

    /// <summary>
    /// The user property of the publishes with properties, k=v.
    /// </summary>
    private static readonly MqttWireUserProperty[] s_userProperties = [new("k", "v")];

    /// <summary>
    /// The lifetime of the publishes with properties, 60 seconds.
    /// </summary>
    private static readonly TimeSpan? s_lifetime = TimeSpan.FromSeconds(60);

    /// <summary>
    /// A PUBLISH of "hi" to "a/b" at QoS 0 with the Message Expiry Interval 60, Payload Format Indicator 1, Content
    /// Type "text", Response Topic "r/1", Correlation Data 01 02 and the user property k=v, in the order the client
    /// writes them.
    /// </summary>
    private static readonly byte[] s_publishWithProperties = Hex.Parse(
        "30 28 00 03 61 2F 62 20 02 00 00 00 3C 01 01 03 00 04 74 65 78 74 08 00 03 72 2F 31 09 00 02 01 02 "
        + "26 00 01 6B 00 01 76 68 69");

    /// <summary>
    /// Whether the client's assembly was built with optimizations, as it ships. A Debug build compiles every async
    /// method's state machine as a class, which the read loop and the send path then allocate, so there these tests
    /// check only what was sent and handled; CI runs them in Release.
    /// </summary>
    private static readonly bool s_clientIsOptimized =
        typeof(MqttWireClient).Assembly.GetCustomAttribute<DebuggableAttribute>()?.IsJITOptimizerDisabled != true;

    /// <summary>
    /// Proves receiving a QoS 0 PUBLISH and handing it to <c>OnMessage</c> allocates nothing in an optimized build:
    /// the read buffer is rented and returned, the packet decoded in place.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Receive_PublishQoS0_AllocatesNothing()
    {
        // Arrange
        int messages = 0;
        ClientHarness harness = await ConnectAsync((in _) => messages++);
        MemoryLink link = harness.Link;
        DeliverEach(link, ClientPackets.PublishQoS0);

        // Act
        long allocated = LeastAllocated(_ => DeliverEach(link, ClientPackets.PublishQoS0, RoundIterations));

        // Assert
        AssertNothingAllocated(allocated);
        messages.ShouldBe(2 * Iterations);
        link.TakeWritten().ShouldBeEmpty();
        harness.Client.IsConnected.ShouldBeTrue();
    }

    /// <summary>
    /// Proves receiving a PUBLISH with a Message Expiry Interval and reading the interval in <c>OnMessage</c>
    /// allocates nothing in an optimized build: the interval is read from the packet's bytes when it is asked for.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Receive_PublishWithAMessageExpiryInterval_AllocatesNothing()
    {
        // Arrange
        double seconds = 0;
        ClientHarness harness = await ConnectAsync((in message) =>
            seconds += message.MessageExpiryInterval?.TotalSeconds ?? 0);
        MemoryLink link = harness.Link;

        // Topic "a/b", the Message Expiry Interval of 5 seconds, payload "hi".
        byte[] packet = [0x30, 0x0D, 0x00, 0x03, 0x61, 0x2F, 0x62, 0x05, 0x02, 0x00, 0x00, 0x00, 0x05, 0x68, 0x69];
        DeliverEach(link, packet);

        // Act
        long allocated = LeastAllocated(_ => DeliverEach(link, packet, RoundIterations));

        // Assert
        AssertNothingAllocated(allocated);
        seconds.ShouldBe(2 * Iterations * 5);
        harness.Client.IsConnected.ShouldBeTrue();
    }

    /// <summary>
    /// Proves that receiving a PUBLISH with two subscription identifiers and walking them in <c>OnMessage</c>
    /// allocates nothing in an optimized build: each is read from the packet's bytes as the walk reaches it.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Receive_PublishReadingItsSubscriptionIdentifiers_AllocatesNothing()
    {
        // Arrange
        long read = 0;
        ClientHarness harness = await ConnectAsync((in message) =>
        {
            foreach (uint identifier in message.SubscriptionIdentifiers)
            {
                read += identifier;
            }
        });
        MemoryLink link = harness.Link;

        // Topic "a/b", the subscription identifiers 7 and 16,384, a user property k=v between them; payload "hi".
        byte[] packet = Hex.Parse("30 15 00 03 61 2F 62 0D 0B 07 26 00 01 6B 00 01 76 0B 80 80 01 68 69");
        DeliverEach(link, packet);

        // Act
        long allocated = LeastAllocated(_ => DeliverEach(link, packet, RoundIterations));

        // Assert
        AssertNothingAllocated(allocated);
        read.ShouldBe(2 * Iterations * 16_391);
        harness.Client.IsConnected.ShouldBeTrue();
    }

    /// <summary>
    /// Proves that receiving a PUBLISH with every property a publisher sends and reading each of them in
    /// <c>OnMessage</c>, the user properties through their enumerator, allocates nothing in an optimized build: every
    /// property is read from the packet's bytes when it is asked for.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Receive_PublishReadingEveryProperty_AllocatesNothing()
    {
        // Arrange
        long read = 0;
        ClientHarness harness = await ConnectAsync((in message) =>
        {
            read += (int)message.PayloadFormat + message.ContentType.Length + message.ResponseTopic.Length
                + message.CorrelationData.Length;
            foreach (MqttUtf8UserProperty property in message.UserProperties)
            {
                read += property.Name.Length + property.Value.Length;
            }
        });
        MemoryLink link = harness.Link;

        // Topic "a/b"; Payload Format Indicator 1, Content Type "text", Response Topic "r/1", Correlation Data 01 02,
        // user properties k=v and k=w; payload "hi". Each message reads 1 + 4 + 3 + 2 + 4 = 14 bytes.
        byte[] packet = Hex.Parse(
            "30 2A 00 03 61 2F 62 22 01 01 03 00 04 74 65 78 74 08 00 03 72 2F 31 09 00 02 01 02 "
            + "26 00 01 6B 00 01 76 26 00 01 6B 00 01 77 68 69");
        DeliverEach(link, packet);

        // Act
        long allocated = LeastAllocated(_ => DeliverEach(link, packet, RoundIterations));

        // Assert
        AssertNothingAllocated(allocated);
        read.ShouldBe(2 * Iterations * 14);
        harness.Client.IsConnected.ShouldBeTrue();
    }

    /// <summary>
    /// Proves receiving a QoS 1 PUBLISH, handing it on and writing its PUBACK allocates nothing in an optimized
    /// build, over the uncontended send path.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Receive_PublishQoS1AndSendPubAck_AllocatesNothing()
    {
        // Arrange
        int messages = 0;
        ClientHarness harness = await ConnectAsync((in _) => messages++);
        MemoryLink link = harness.Link;
        DeliverEach(link, ClientPackets.PublishQoS1);
        link.TakeWritten();

        // Act
        long allocated = LeastAllocated(_ => DeliverEach(link, ClientPackets.PublishQoS1, RoundIterations));

        // Assert
        AssertNothingAllocated(allocated);
        messages.ShouldBe(2 * Iterations);
        link.TakeWritten().ShouldBe(Repeat(ClientPackets.PubAck1, Iterations));
        harness.Client.IsConnected.ShouldBeTrue();
    }

    /// <summary>
    /// Proves receiving seventeen QoS 1 PUBLISHes in one read, handing each on and writing their PUBACKs in two
    /// writes, sixteen and then one, allocates nothing in an optimized build: the answers wait in a pooled buffer.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Receive_BurstOfSeventeenQoS1_AllocatesNothing()
    {
        // Arrange
        byte[] burst = new byte[17 * ClientPackets.PublishQoS1.Length];
        for (int id = 1; id <= 17; id++)
        {
            int start = (id - 1) * ClientPackets.PublishQoS1.Length;
            ClientPackets.PublishQoS1.CopyTo(burst, start);
            burst[start + 8] = (byte)id;
        }

        int messages = 0;
        ClientHarness harness = await ConnectAsync((in _) => messages++);
        MemoryLink link = harness.Link;
        link.DiscardsWritten = true;
        link.Deliver(burst);
        int writesBefore = link.WriteCount;

        // Act
        long allocated = LeastAllocated(_ => DeliverEach(link, burst, RoundIterations));

        // Assert
        AssertNothingAllocated(allocated);
        messages.ShouldBe(17 * (Iterations + 1));
        link.WriteCount.ShouldBe(writesBefore + (2 * Iterations));
        harness.Client.IsConnected.ShouldBeTrue();
    }

    /// <summary>
    /// Proves the whole QoS 2 exchange from the server, PUBLISH answered with PUBREC and PUBREL answered with
    /// PUBCOMP, allocates nothing in an optimized build: the identifier is remembered and forgotten in a table
    /// sized once, and both answers go over the uncontended send path.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Receive_PublishQoS2Exchange_AllocatesNothing()
    {
        // Arrange
        int messages = 0;
        ClientHarness harness = await ConnectAsync((in _) => messages++);
        MemoryLink link = harness.Link;
        ExchangeQoS2(link);
        link.TakeWritten();

        // Act
        long allocated = LeastAllocated(_ => ExchangeQoS2(link, RoundIterations));

        // Assert
        AssertNothingAllocated(allocated);
        messages.ShouldBe(2 * Iterations);
        link.TakeWritten().ShouldBe(Repeat([.. ClientPackets.PubRec7, .. ClientPackets.PubComp7], Iterations));
        harness.Client.IsConnected.ShouldBeTrue();
    }

    /// <summary>
    /// Proves that the reconnecting client resumes a session with nothing to confirm, the usual reconnect, without
    /// allocating in an optimized build: the outcome is at hand, and no task is made to carry it.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task ResumeSubscriptions_NothingToConfirm_AllocatesNothing()
    {
        // Arrange
        ReconnectHarness harness = ReconnectHarness.Create(sessionExpiryInterval: TimeSpan.FromMinutes(5));
        MqttWireClient connection = new(ReconnectHarness.DefaultOptions());
        int completed = ResumeEach(harness.Client, connection);

        // Act
        long allocated = LeastAllocated(_ =>
            completed += ResumeEach(harness.Client, connection, RoundIterations));

        // Assert
        AssertNothingAllocated(allocated);
        completed.ShouldBe(2 * Iterations);
        await connection.DisposeAsync();
        await harness.Client.DisposeAsync();
    }

    /// <summary>
    /// Proves a QoS 0 publish allocates nothing in an optimized build: the topic is encoded on the stack, the packet
    /// into a pooled buffer, and the uncontended send path writes it and returns the buffer before the call returns.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task PublishAsync_QoS0_AllocatesNothing()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync(null);
        MemoryLink link = harness.Link;
        PublishEach(harness.Client);
        link.TakeWritten();

        // Act
        long allocated = LeastAllocated(_ => PublishEach(harness.Client, RoundIterations));

        // Assert
        AssertNothingAllocated(allocated);
        link.TakeWritten().ShouldBe(Repeat(ClientPackets.PublishQoS0, Iterations));
        harness.Client.IsConnected.ShouldBeTrue();
    }

    /// <summary>
    /// Proves that a QoS 0 <c>PublishAsync</c> with a lifetime and every property a client sends allocates nothing in
    /// an optimized build: the properties are checked, measured and encoded into a scratch buffer on the stack.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task PublishAsync_QoS0WithLifetimeAndProperties_AllocatesNothing()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync(null);
        MemoryLink link = harness.Link;
        PublishEachWithProperties(harness.Client);
        link.TakeWritten();

        // Act
        long allocated = LeastAllocated(_ => PublishEachWithProperties(harness.Client, RoundIterations));

        // Assert
        AssertNothingAllocated(allocated);
        link.TakeWritten().ShouldBe(Repeat(s_publishWithProperties, Iterations));
        harness.Client.IsConnected.ShouldBeTrue();
    }

    /// <summary>
    /// Proves that a QoS 1 <c>TryPublish</c> with a lifetime and every property a client sends, and its PUBACK,
    /// allocate nothing in an optimized build.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task TryPublish_QoS1WithLifetimeAndPropertiesAndPubAck_AllocatesNothing()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync(null);
        MqttWireClient client = harness.Client;
        MemoryLink link = harness.Link;
        link.DiscardsWritten = true;
        byte[] pubAck = [0x40, 0x02, 0x00, 0x00];
        int taken = PublishAndAcknowledgeEach(client, link, pubAck, null, MqttQoS.AtLeastOnce, 1, withProperties: true);
        int writesBefore = link.WriteCount;

        // Act
        long allocated = LeastAllocated(round => taken += PublishAndAcknowledgeEach(client, link, pubAck, null,
            MqttQoS.AtLeastOnce, FirstIdentifierOf(round), RoundIterations, withProperties: true));

        // Assert
        AssertNothingAllocated(allocated);
        taken.ShouldBe(2 * Iterations);
        link.WriteCount.ShouldBe(writesBefore + Iterations);
        client.RequestsInFlight.ShouldBe(0);
        client.IsConnected.ShouldBeTrue();
    }

    /// <summary>
    /// Proves a QoS 0 publish allocates nothing in an optimized build when the write ahead of it is pending, and when
    /// its own write pends: one publish takes the free path and its write pends, a second waits in the queue behind
    /// it, and the two writes then end one after the other, each carried on by the kept continuation.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task PublishAsync_QoS0WhileWritePending_AllocatesNothing()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync(null);
        MqttWireClient client = harness.Client;
        MemoryLink link = harness.Link;
        link.DiscardsWritten = true;
        link.PendWrites();
        PublishWhilePending(client, link, 1);
        int writesBefore = link.WriteCount;

        // Act
        long allocated = LeastAllocated(_ => PublishWhilePending(client, link, RoundIterations));

        // Assert
        AssertNothingAllocated(allocated);
        link.WriteCount.ShouldBe(writesBefore + (2 * Iterations));
        link.IsWritePending.ShouldBeFalse();
        link.OverlappingWrites.ShouldBe(0);
        harness.Client.IsConnected.ShouldBeTrue();
    }

    /// <summary>
    /// Proves a QoS 1 <c>TryPublish</c> and its PUBACK allocate nothing in an optimized build: the record comes from
    /// the table's pool and goes back on the PUBACK, and no completion is kept for a result nobody reads. Each
    /// publish takes the next packet identifier, as in a long-lived connection.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task TryPublish_QoS1AndPubAck_AllocatesNothing()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync(null);
        MqttWireClient client = harness.Client;
        MemoryLink link = harness.Link;
        link.DiscardsWritten = true;
        byte[] pubAck = [0x40, 0x02, 0x00, 0x00];
        int taken = PublishAndAcknowledgeEach(client, link, pubAck, null, MqttQoS.AtLeastOnce, 1);
        int writesBefore = link.WriteCount;

        // Act
        long allocated = LeastAllocated(round => taken += PublishAndAcknowledgeEach(client, link, pubAck, null,
            MqttQoS.AtLeastOnce, FirstIdentifierOf(round), RoundIterations));

        // Assert
        AssertNothingAllocated(allocated);
        taken.ShouldBe(2 * Iterations);
        link.WriteCount.ShouldBe(writesBefore + Iterations);
        client.RequestsInFlight.ShouldBe(0);
        client.IsConnected.ShouldBeTrue();
    }

    /// <summary>
    /// Proves a QoS 2 <c>TryPublish</c> and its exchange allocate nothing in an optimized build: the PUBREC moves the
    /// pooled record on and is answered with PUBREL from the answer buffer, and the PUBCOMP puts the record back,
    /// with no completion kept for a result nobody reads.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task TryPublish_QoS2Exchange_AllocatesNothing()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync(null);
        MqttWireClient client = harness.Client;
        MemoryLink link = harness.Link;
        link.DiscardsWritten = true;
        byte[] pubRec = [0x50, 0x02, 0x00, 0x00];
        byte[] pubComp = [0x70, 0x02, 0x00, 0x00];
        int taken = PublishAndAcknowledgeEach(client, link, pubRec, pubComp, MqttQoS.ExactlyOnce, 1);
        int writesBefore = link.WriteCount;

        // Act
        long allocated = LeastAllocated(round => taken += PublishAndAcknowledgeEach(client, link, pubRec, pubComp,
            MqttQoS.ExactlyOnce, FirstIdentifierOf(round), RoundIterations));

        // Assert
        AssertNothingAllocated(allocated);
        taken.ShouldBe(2 * Iterations);
        link.WriteCount.ShouldBe(writesBefore + (2 * Iterations));
        client.RequestsInFlight.ShouldBe(0);
        client.IsConnected.ShouldBeTrue();
    }

    /// <summary>
    /// Proves receiving a QoS 1 PUBLISH while a caller's write is pending allocates nothing in an optimized build: the
    /// read loop hands its PUBACK to the send path, where it waits behind the caller's write and is counted against
    /// the cap of waiting answers, and the two writes then end one after the other, each carried on by the kept
    /// continuation.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Receive_PublishQoS1WhileCallerWritePending_AllocatesNothing()
    {
        // Arrange
        int messages = 0;
        ClientHarness harness = await ConnectAsync((in _) => messages++);
        MqttWireClient client = harness.Client;
        MemoryLink link = harness.Link;
        link.DiscardsWritten = true;
        link.PendWrites();
        ReceiveWhilePending(client, link);
        int writesBefore = link.WriteCount;

        // Act
        long allocated = LeastAllocated(_ => ReceiveWhilePending(client, link, RoundIterations));

        // Assert
        AssertNothingAllocated(allocated);
        messages.ShouldBe(2 * Iterations);
        link.WriteCount.ShouldBe(writesBefore + (2 * Iterations));
        link.IsWritePending.ShouldBeFalse();
        link.OverlappingWrites.ShouldBe(0);
        harness.Client.IsConnected.ShouldBeTrue();
    }

    /// <summary>
    /// Proves keeping an idle connection alive allocates nothing in an optimized build: each tick of the fake clock
    /// sends PINGREQ from a pooled buffer over the uncontended send path, and each PINGRESP is read and noted.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task KeepAlive_PingReqAndPingResp_AllocatesNothing()
    {
        // Arrange
        ClientHarness harness = await ConnectAsync(null);
        MemoryLink link = harness.Link;
        PingEach(harness, link);
        link.TakeWritten();

        // Act
        long allocated = LeastAllocated(_ => PingEach(harness, link, RoundIterations));

        // Assert
        AssertNothingAllocated(allocated);
        link.TakeWritten().ShouldBe(Repeat(ClientPackets.PingReq, Iterations));
        harness.Client.IsConnected.ShouldBeTrue();
    }

    /// <summary>
    /// Connects a client over the shared pool and drops its CONNECT from the written bytes.
    /// </summary>
    /// <param name="onMessage">
    /// The message handler, or <see langword="null"/>.
    /// </param>
    /// <returns>
    /// The connected client's harness.
    /// </returns>
    private static async Task<ClientHarness> ConnectAsync(MqttMessageHandler? onMessage)
    {
        ClientHarness harness = ClientHarness.Create(onMessage: onMessage);
        await harness.ConnectAsync(ClientPackets.ConnAckAccepted);
        harness.Link.TakeWritten();
        return harness;
    }

    /// <summary>
    /// Delivers a packet a number of times, each in a read of its own.
    /// </summary>
    /// <param name="link">
    /// The connected client's link, taken from the harness beforehand: <see cref="ClientHarness.Link"/> copies the
    /// connector's list on every call.
    /// </param>
    /// <param name="packet">
    /// The packet.
    /// </param>
    /// <param name="count">
    /// How many times.
    /// </param>
    private static void DeliverEach(MemoryLink link, byte[] packet, int count = Iterations)
    {
        for (int i = 0; i < count; i++)
        {
            link.Deliver(packet);
        }
    }

    /// <summary>
    /// Runs <see cref="Iterations"/> QoS 2 exchanges with identifier 7: PUBLISH, then PUBREL.
    /// </summary>
    /// <param name="link">
    /// The connected client's link, taken from the harness beforehand.
    /// </param>
    /// <param name="count">
    /// How many times.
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
    /// Publishes "hi" to "a/b" at QoS 0 a number of times.
    /// </summary>
    /// <param name="client">
    /// The connected client.
    /// </param>
    /// <param name="count">
    /// How many times.
    /// </param>
    private static void PublishEach(MqttWireClient client, int count = Iterations)
    {
        for (int i = 0; i < count; i++)
        {
            _ = client.PublishAsync("a/b", s_hi, MqttQoS.AtMostOnce);
        }
    }

    /// <summary>
    /// Publishes "hi" to "a/b" at QoS 0 with <c>PublishAsync</c> a number of times, each with a
    /// lifetime of 60 seconds and every property a client sends.
    /// </summary>
    /// <param name="client">
    /// The connected client.
    /// </param>
    /// <param name="count">
    /// How many times.
    /// </param>
    private static void PublishEachWithProperties(MqttWireClient client, int count = Iterations)
    {
        for (int i = 0; i < count; i++)
        {
            _ = client.PublishAsync("a/b", s_hi, MqttQoS.AtMostOnce, s_lifetime, new MqttPublishProperties
            {
                PayloadFormat = MqttPayloadFormat.Utf8,
                ContentType = "text",
                ResponseTopic = "r/1",
                CorrelationData = s_correlationData,
                UserProperties = s_userProperties,
            });
        }
    }

    /// <summary>
    /// Publishes "hi" to "a/b" with <c>TryPublish</c>, a lifetime of 60 seconds and every property a client sends.
    /// </summary>
    /// <param name="client">
    /// The connected client.
    /// </param>
    /// <param name="qos">
    /// The QoS.
    /// </param>
    /// <returns>
    /// Whether the client took the publish.
    /// </returns>
    private static bool TryPublishWithProperties(MqttWireClient client, MqttQoS qos) =>
        client.TryPublish("a/b", s_hi, qos, s_lifetime, new MqttPublishProperties
        {
            PayloadFormat = MqttPayloadFormat.Utf8,
            ContentType = "text",
            ResponseTopic = "r/1",
            CorrelationData = s_correlationData,
            UserProperties = s_userProperties,
        }, out _);

    /// <summary>
    /// Gives the packet identifier the first publish of a measured round gets: the warm-up and the rounds before it
    /// took the lower ones.
    /// </summary>
    /// <param name="round">
    /// The round's number from 0.
    /// </param>
    /// <returns>
    /// The packet identifier.
    /// </returns>
    private static int FirstIdentifierOf(int round) => 1 + Iterations + (round * RoundIterations);

    /// <summary>
    /// Resumes the subscriptions of a client that has none to confirm, a number of times.
    /// </summary>
    /// <param name="client">
    /// The reconnecting client.
    /// </param>
    /// <param name="connection">
    /// The connection it resumes them on.
    /// </param>
    /// <param name="count">
    /// How many times.
    /// </param>
    /// <returns>
    /// How many of them completed at once with nothing left to confirm.
    /// </returns>
    private static int ResumeEach(MqttWireReconnectingClient client, MqttWireClient connection, int count = Iterations)
    {
        int completed = 0;
        for (int i = 0; i < count; i++)
        {
            ValueTask<(bool Completed, List<string>? Granted)> resumed =
                client.ResumeSubscriptionsAsync(connection, CancellationToken.None);
            if (resumed.IsCompletedSuccessfully && resumed.Result.Completed)
            {
                completed++;
            }
        }

        return completed;
    }

    /// <summary>
    /// Publishes "hi" to "a/b" with <c>TryPublish</c> a number of times, each followed by the server's
    /// acknowledgements for its packet identifier: a PUBACK at QoS 1, a PUBREC and then a PUBCOMP at QoS 2.
    /// </summary>
    /// <param name="client">
    /// The connected client, with no other request in flight, so the identifiers are given in order.
    /// </param>
    /// <param name="link">
    /// The connected client's link, taken from the harness beforehand.
    /// </param>
    /// <param name="firstAck">
    /// A PUBACK or PUBREC of four bytes; its packet identifier is overwritten for each publish.
    /// </param>
    /// <param name="secondAck">
    /// A PUBCOMP of four bytes, overwritten likewise, or <see langword="null"/> at QoS 1.
    /// </param>
    /// <param name="qos">
    /// The QoS of the publishes, 1 or 2.
    /// </param>
    /// <param name="firstIdentifier">
    /// The packet identifier the first publish will get.
    /// </param>
    /// <param name="count">
    /// How many publishes.
    /// </param>
    /// <param name="withProperties">
    /// Whether each publish carries a lifetime and every property a client sends, as
    /// <see cref="TryPublishWithProperties"/> writes them.
    /// </param>
    /// <returns>
    /// How many publishes the client took.
    /// </returns>
    private static int PublishAndAcknowledgeEach(
        MqttWireClient client,
        MemoryLink link,
        byte[] firstAck,
        byte[]? secondAck,
        MqttQoS qos,
        int firstIdentifier,
        int count = Iterations,
        bool withProperties = false)
    {
        int taken = 0;
        for (int i = 0; i < count; i++)
        {
            if (withProperties ? TryPublishWithProperties(client, qos) : client.TryPublish("a/b", s_hi, qos, out _))
            {
                taken++;
            }

            ushort identifier = (ushort)(firstIdentifier + i);
            BinaryPrimitives.WriteUInt16BigEndian(firstAck.AsSpan(2), identifier);
            link.Deliver(firstAck);
            if (secondAck is not null)
            {
                BinaryPrimitives.WriteUInt16BigEndian(secondAck.AsSpan(2), identifier);
                link.Deliver(secondAck);
            }
        }

        return taken;
    }

    /// <summary>
    /// Publishes "hi" to "a/b" at QoS 0 twice per iteration while the link keeps each write pending: the first
    /// publish takes the path and its write pends, the second waits behind it; then both writes are ended in turn.
    /// </summary>
    /// <param name="client">
    /// The connected client.
    /// </param>
    /// <param name="link">
    /// The connected client's link, in the mode of <see cref="MemoryLink.PendWrites"/>.
    /// </param>
    /// <param name="iterations">
    /// How many times.
    /// </param>
    private static void PublishWhilePending(MqttWireClient client, MemoryLink link, int iterations)
    {
        for (int i = 0; i < iterations; i++)
        {
            _ = client.PublishAsync("a/b", s_hi, MqttQoS.AtMostOnce);
            _ = client.PublishAsync("a/b", s_hi, MqttQoS.AtMostOnce);
            link.CompletePendingWrite();
            link.CompletePendingWrite();
        }
    }

    /// <summary>
    /// Receives a QoS 1 PUBLISH behind a pending caller's write a number of times: a QoS 0 publish takes
    /// the path and its write pends, the server's QoS 1 PUBLISH is handled and its PUBACK waits in the queue behind
    /// that write; then both writes are ended in turn.
    /// </summary>
    /// <param name="client">
    /// The connected client.
    /// </param>
    /// <param name="link">
    /// The connected client's link, in the mode of <see cref="MemoryLink.PendWrites"/>.
    /// </param>
    /// <param name="count">
    /// How many times.
    /// </param>
    private static void ReceiveWhilePending(MqttWireClient client, MemoryLink link, int count = Iterations)
    {
        for (int i = 0; i < count; i++)
        {
            _ = client.PublishAsync("a/b", s_hi, MqttQoS.AtMostOnce);
            link.Deliver(ClientPackets.PublishQoS1);
            link.CompletePendingWrite();
            link.CompletePendingWrite();
        }
    }

    /// <summary>
    /// Advances the clock by half the 15-second keep-alive, which sends PINGREQ, and answers with PINGRESP,
    /// a number of times.
    /// </summary>
    /// <param name="harness">
    /// The connected client's harness, whose fake clock is advanced.
    /// </param>
    /// <param name="link">
    /// The connected client's link, taken from the harness beforehand.
    /// </param>
    /// <param name="count">
    /// How many times.
    /// </param>
    private static void PingEach(ClientHarness harness, MemoryLink link, int count = Iterations)
    {
        for (int i = 0; i < count; i++)
        {
            harness.Time.Advance(TimeSpan.FromSeconds(7.5));
            link.Deliver(ClientPackets.PingResp);
        }
    }

    /// <summary>
    /// Asserts a measurement found no allocation, in an optimized build of the client.
    /// </summary>
    /// <param name="allocated">
    /// The bytes the measured work allocated.
    /// </param>
    private static void AssertNothingAllocated(long allocated)
    {
        if (s_clientIsOptimized)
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
}
