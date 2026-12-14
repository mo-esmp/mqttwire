using System.Reflection;
using MqttWire.Server;
using MqttWire.Server.Internal;

namespace MqttWire.Tests.Server;

/// <summary>
/// Tests of <see cref="MqttWireServerOptions.MaxTotalOutgoingBytes"/> (the design of the limits across connections,
/// section 5): the server's total follows the count of every open connection, a connection leaves it when it begins
/// to close, and a message or an answer that would pass it evicts the connections that hold the most, largest first.
/// </summary>
public sealed class TotalOutgoingLimitTests
{
    /// <summary>
    /// The event id of the log entry for a connection evicted for the server's total.
    /// </summary>
    private const int ServerOutgoingLimitPassedEvent = 24;

    /// <summary>
    /// The limit of the tests that reach it, for one connection and for all together: 64 KiB.
    /// </summary>
    private const int Limit = 65_536;

    /// <summary>
    /// What a message to <see cref="ServerHarness.Topic"/> counts besides its payload: the three bytes of "a/b".
    /// </summary>
    private const int TopicBytes = 3;

    /// <summary>
    /// The event id of <c>SendPathFaulted</c>, which a pool that throws is logged with.
    /// </summary>
    private const int SendPathFaultedEvent = 20;

    /// <summary>
    /// Proves that with no limit set the server keeps no total at all.
    /// </summary>
    [Fact]
    public void OutgoingBudget_NoLimit_IsNotKept()
    {
        // Arrange
        // Act
        ServerHarness harness = ServerHarness.Create();

        // Assert
        harness.Server.Options.MaxTotalOutgoingBytes.ShouldBeNull();
        harness.Server.OutgoingBudget.ShouldBeNull();
    }

    /// <summary>
    /// Proves that the server's total is the sum of what waits on the open connections and of the credit each of
    /// them took for it and has not used, less than a chunk each, through waiting deliveries, a waiting answer and a
    /// waiting delivery dropped because its lifetime ended, and leaves out the delivery each connection is writing;
    /// and that the total and the credit are back to 0 when every write has ended.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task OutgoingBudget_Total_FollowsWhatWaitsOnEveryConnection()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create(static options => options.MaxTotalOutgoingBytes = 4 << 20);
        OutgoingBudget budget = harness.Server.OutgoingBudget.ShouldNotBeNull();
        TestConnection first = harness.Connect("c1");
        TestConnection second = harness.Connect("c2");
        MqttWireConnection one = first.Connection.ShouldNotBeNull();
        MqttWireConnection two = second.Connection.ShouldNotBeNull();
        first.Link.HoldWrites();
        second.Link.HoldWrites();

        // Act
        one.TrySend(ServerHarness.Topic, new byte[1_000], MqttQoS.AtMostOnce).ShouldBe(MqttSendResult.Taken);
        one.TrySend(ServerHarness.Topic, new byte[2_000], MqttQoS.AtMostOnce).ShouldBe(MqttSendResult.Taken);
        one.TrySend(ServerHarness.Topic, new byte[3_000], MqttQoS.AtMostOnce, retain: false,
            TimeSpan.FromSeconds(1)).ShouldBe(MqttSendResult.Taken);
        two.TrySend(ServerHarness.Topic, new byte[500], MqttQoS.AtMostOnce).ShouldBe(MqttSendResult.Taken);
        second.Deliver(ServerPackets.Subscribe);
        long whileHeld = budget.Total;
        long queued = one.QueuedBytesNow + two.QueuedBytesNow;
        int creditOfOne = one.CreditBytesNow;
        int creditOfTwo = two.CreditBytesNow;
        long counted = one.GetCounts().OutgoingBytes + two.GetCounts().OutgoingBytes;
        int waitingAnswers = two.GetCounts().WaitingControlPackets;
        harness.Advance(TimeSpan.FromSeconds(2));
        first.CompleteHeldWrites();
        second.CompleteHeldWrites();
        await first.WhenSendPathIdleAsync().Within("The first connection's writes");
        await second.WhenSendPathIdleAsync().Within("The second connection's writes");
        long afterWrites = budget.Total;
        byte[] writtenToFirst = first.TakeWritten();

        // Assert
        waitingAnswers.ShouldBe(1);
        queued.ShouldBe(2_000 + 3_000 + (2 * TopicBytes) + ServerPackets.SubAckGrantedQoS1.Length);
        creditOfOne.ShouldBe(OutgoingBudget.ChunkBytes - 2_000 - 3_000 - (2 * TopicBytes));
        creditOfTwo.ShouldBe(OutgoingBudget.ChunkBytes - ServerPackets.SubAckGrantedQoS1.Length);
        whileHeld.ShouldBe(queued + creditOfOne + creditOfTwo);
        counted.ShouldBe(queued + 1_000 + 500 + (2 * TopicBytes));
        afterWrites.ShouldBe(0);
        writtenToFirst.ShouldBe(
            [.. ServerPackets.Delivery(new byte[1_000]), .. ServerPackets.Delivery(new byte[2_000])]);
        one.GetCounts().ShouldBe(ServerHarness.Idle);
        two.GetCounts().ShouldBe(ServerHarness.Idle);
    }

    /// <summary>
    /// Proves that the bytes of a waiting delivery's Subscription Identifier count with its topic, payload and
    /// properties in what waits for the server's total, out of the connection's credit there, and that the total
    /// takes out what it put in: after a waiting delivery was written and one was dropped because its lifetime
    /// ended, the total is 0 again.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task OutgoingBudget_Total_CountsASubscriptionIdentifierForAsLongAsItsDeliveryWaits()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create(static options => options.MaxTotalOutgoingBytes = 4 << 20);
        OutgoingBudget budget = harness.Server.OutgoingBudget.ShouldNotBeNull();
        TestConnection connection = harness.Connect("c1");
        MqttWireConnection server = connection.Connection.ShouldNotBeNull();
        connection.Link.HoldWrites();

        // Act: the identifier 16,384 takes 4 bytes with its property byte, and 7 takes 2.
        server.TrySend(ServerHarness.Topic, new byte[1_000], MqttQoS.AtMostOnce).ShouldBe(MqttSendResult.Taken);
        server.TrySend(ServerHarness.Topic, new byte[2_000], MqttQoS.AtMostOnce, retain: false, expiresIn: null,
            properties: default, subscriptionIdentifier: 16_384).ShouldBe(MqttSendResult.Taken);
        server.TrySend(ServerHarness.Topic, new byte[3_000], MqttQoS.AtMostOnce, retain: false,
            TimeSpan.FromSeconds(1), ServerPackets.EveryProperty, subscriptionIdentifier: 7)
            .ShouldBe(MqttSendResult.Taken);
        long whileHeld = budget.Total;
        long queued = server.QueuedBytesNow;
        int credit = server.CreditBytesNow;
        long counted = server.GetCounts().OutgoingBytes;
        harness.Advance(TimeSpan.FromSeconds(2));
        connection.CompleteHeldWrites();
        await connection.WhenSendPathIdleAsync().Within("The connection's writes");

        // Assert: the two that wait took one chunk, and what of it they do not use is the connection's credit.
        queued.ShouldBe((2_000 + 4) + (3_000 + 27 + 2) + (2 * TopicBytes));
        whileHeld.ShouldBe(OutgoingBudget.ChunkBytes);
        credit.ShouldBe(OutgoingBudget.ChunkBytes - (int)queued);
        counted.ShouldBe(queued + 1_000 + TopicBytes);
        budget.Total.ShouldBe(0);
        connection.TakeWritten().ShouldBe(
        [
            .. ServerPackets.Delivery(new byte[1_000]),
            .. ServerPackets.BuildPublish(MqttQoS.AtMostOnce, "a/b"u8, 0, [0x0B, 0x80, 0x80, 0x01], new byte[2_000]),
        ]);
        server.GetCounts().ShouldBe(ServerHarness.Idle);
    }

    /// <summary>
    /// Proves that a message written at once is not counted in the server's total, and so is taken and written with
    /// the total at its limit, evicting nobody.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task TrySend_WrittenAtOnceWithTheTotalAtItsLimit_EvictsNobody()
    {
        // Arrange
        ServerHarness harness = CreateAtTheLimit();
        OutgoingBudget budget = harness.Server.OutgoingBudget.ShouldNotBeNull();
        TestConnection first = harness.Connect("c1");
        TestConnection second = harness.Connect("c2");
        TestConnection sender = harness.Connect("c3");
        Plug(first);
        Plug(second);
        Send(first, 30_000).ShouldBe(MqttSendResult.Taken);
        Send(second, Limit - 30_000 - (2 * TopicBytes)).ShouldBe(MqttSendResult.Taken);
        long before = budget.Total;

        // Act
        MqttSendResult result = Send(sender, 10_000);
        long after = budget.Total;
        first.CompleteHeldWrites();
        second.CompleteHeldWrites();
        await first.WhenSendPathIdleAsync().Within("The first holder's writes");
        await second.WhenSendPathIdleAsync().Within("The second holder's writes");

        // Assert
        before.ShouldBe(Limit);
        result.ShouldBe(MqttSendResult.Taken);
        after.ShouldBe(Limit);
        sender.TakeWritten().ShouldBe(ServerPackets.Delivery(new byte[10_000]));
        harness.ClosedCalls().ShouldBeEmpty();
        budget.Total.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a message that would wait and take the server's total past its limit evicts the connection that
    /// has the most waiting, with event 24 and <see cref="MqttCloseReason.OutgoingLimitPassed"/>, and is then taken;
    /// neither the sender, which has nothing waiting, nor the connection that has less is touched, and the total is
    /// back to 0 once every write has ended.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task TrySend_TotalWouldPassTheLimit_EvictsTheConnectionThatHoldsTheMost()
    {
        // Arrange
        ServerHarness harness = CreateAtTheLimit();
        OutgoingBudget budget = harness.Server.OutgoingBudget.ShouldNotBeNull();
        TestConnection largest = harness.Connect("c1");
        TestConnection smaller = harness.Connect("c2");
        TestConnection sender = harness.Connect("c3");
        Plug(largest);
        Plug(smaller);
        Plug(sender);
        Send(largest, 40_000).ShouldBe(MqttSendResult.Taken);
        Send(smaller, 20_000).ShouldBe(MqttSendResult.Taken);
        long before = budget.Total;

        // Act
        MqttSendResult result = Send(sender, 10_000);
        long after = budget.Total;
        int sendersCredit = sender.Connection.ShouldNotBeNull().CreditBytesNow;
        bool largestAborted = largest.Link.IsAborted;
        largest.CompleteHeldWrites(new IOException("The socket was aborted."));
        await largest.RunEnded();
        smaller.CompleteHeldWrites();
        sender.CompleteHeldWrites();
        await smaller.WhenSendPathIdleAsync().Within("The smaller connection's writes");
        await sender.WhenSendPathIdleAsync().Within("The sender's writes");

        // Assert
        before.ShouldBe(40_000 + 20_000 + (2 * TopicBytes));
        result.ShouldBe(MqttSendResult.Taken);

        // The eviction left the total far from its limit, so the sender's message was counted as a chunk.
        sendersCredit.ShouldBe(OutgoingBudget.ChunkBytes - 10_000 - TopicBytes);
        after.ShouldBe(20_000 + 10_000 + (2 * TopicBytes) + sendersCredit);
        largestAborted.ShouldBeTrue();
        sender.TakeWritten().ShouldBe([.. PlugDelivery, .. ServerPackets.Delivery(new byte[10_000])]);
        smaller.TakeWritten().ShouldBe([.. PlugDelivery, .. ServerPackets.Delivery(new byte[20_000])]);
        smaller.Connection.ShouldNotBeNull().StateNow.ShouldBe(ConnectionState.Active);
        sender.Connection.ShouldNotBeNull().StateNow.ShouldBe(ConnectionState.Active);
        harness.ClosedCalls().ShouldBe(["OnClosed c1 OutgoingLimitPassed"]);
        harness.Log.EntriesNow().Where(static entry => entry.Id.Id == ServerOutgoingLimitPassedEvent)
            .ShouldHaveSingleItem().Message.ShouldContain("c1");
        budget.Total.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a sender that has the most waiting is evicted itself, with no room made at another's cost: its
    /// <c>TrySend</c> answers <see cref="MqttSendResult.Evicted"/>, and the connection that has less is untouched.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task TrySend_SenderHoldsTheMost_EvictsTheSender()
    {
        // Arrange
        ServerHarness harness = CreateAtTheLimit();
        OutgoingBudget budget = harness.Server.OutgoingBudget.ShouldNotBeNull();
        TestConnection sender = harness.Connect("c1");
        TestConnection other = harness.Connect("c2");
        Plug(sender);
        Plug(other);
        Send(sender, 40_000).ShouldBe(MqttSendResult.Taken);
        Send(other, 20_000).ShouldBe(MqttSendResult.Taken);

        // Act
        MqttSendResult result = Send(sender, 10_000);
        long after = budget.Total;
        bool senderAborted = sender.Link.IsAborted;
        sender.CompleteHeldWrites(new IOException("The socket was aborted."));
        await sender.RunEnded();

        // Assert
        result.ShouldBe(MqttSendResult.Evicted);
        after.ShouldBe(20_000 + TopicBytes);
        senderAborted.ShouldBeTrue();
        other.Link.IsAborted.ShouldBeFalse();
        other.Connection.ShouldNotBeNull().StateNow.ShouldBe(ConnectionState.Active);
        harness.ClosedCalls().ShouldBe(["OnClosed c1 OutgoingLimitPassed"]);
    }

    /// <summary>
    /// Proves that when the connection that has the most waiting does not free enough, the next largest is evicted
    /// too, and so on, largest first, until the message fits; and no connection more.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task TrySend_LargestFreesTooLittle_EvictsTheNextLargestUntilItFits()
    {
        // Arrange
        ServerHarness harness = CreateAtTheLimit();
        OutgoingBudget budget = harness.Server.OutgoingBudget.ShouldNotBeNull();
        TestConnection middle = harness.Connect("c1");
        TestConnection largest = harness.Connect("c2");
        TestConnection smallest = harness.Connect("c3");
        TestConnection kept = harness.Connect("c4");
        TestConnection sender = harness.Connect("c5");
        foreach (TestConnection connection in (TestConnection[])[middle, largest, smallest, kept, sender])
        {
            Plug(connection);
        }

        Send(middle, 20_000).ShouldBe(MqttSendResult.Taken);
        Send(largest, 30_000).ShouldBe(MqttSendResult.Taken);
        Send(smallest, 10_000).ShouldBe(MqttSendResult.Taken);
        Send(kept, 1_000).ShouldBe(MqttSendResult.Taken);

        // Act
        // 61,012 bytes wait; 55,003 more fit only once 50,479 of them have gone, more than the two largest (50,006)
        // free.
        MqttSendResult result = Send(sender, 55_000);
        long after = budget.Total;
        foreach (TestConnection evicted in (TestConnection[])[middle, largest, smallest])
        {
            evicted.CompleteHeldWrites(new IOException("The socket was aborted."));
        }

        await Task.WhenAll(middle.Run, largest.Run, smallest.Run).Within("The evicted connections' runs");
        kept.CompleteHeldWrites();
        sender.CompleteHeldWrites();

        // Assert
        result.ShouldBe(MqttSendResult.Taken);
        after.ShouldBe(1_000 + 55_000 + (2 * TopicBytes));
        harness.Log.EntriesNow().Where(static entry => entry.Id.Id == ServerOutgoingLimitPassedEvent)
            .Select(static entry => entry.Message[(entry.Message.IndexOf("client ", StringComparison.Ordinal) + 7)..]
                [..2])
            .ShouldBe(["c2", "c1", "c3"]);
        kept.Connection.ShouldNotBeNull().StateNow.ShouldBe(ConnectionState.Active);
        harness.ClosedCalls().ShouldBe(
            ["OnClosed c1 OutgoingLimitPassed", "OnClosed c2 OutgoingLimitPassed", "OnClosed c3 OutgoingLimitPassed"],
            ignoreOrder: true);
    }

    /// <summary>
    /// Proves that one relief evicts many small queues, largest first, until the message fits: twelve connections
    /// with about 5 KB waiting each, of which the five largest have to go for 30 KB more, and no other.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task TrySend_ManySmallQueuesToEvict_EvictsThemLargestFirstInOneRelief()
    {
        // Arrange
        const int Queues = 12;
        ServerHarness harness = CreateAtTheLimit();
        OutgoingBudget budget = harness.Server.OutgoingBudget.ShouldNotBeNull();
        TestConnection[] queues = new TestConnection[Queues];
        for (int i = 0; i < Queues; i++)
        {
            queues[i] = harness.Connect($"q{i:D2}");
            Plug(queues[i]);
            Send(queues[i], 5_000 + (10 * i)).ShouldBe(MqttSendResult.Taken);
        }

        TestConnection sender = harness.Connect("snd");
        Plug(sender);
        long before = budget.Total;

        // Act
        // 60,696 bytes wait; 30,003 more fit once 25,163 have gone: the five largest free 25,465, the four 20,392.
        MqttSendResult result = Send(sender, 30_000);
        long after = budget.Total;
        string[] evicted = [.. harness.Log.EntriesNow().Where(static entry => entry.Id.Id == ServerOutgoingLimitPassedEvent)
            .Select(static entry => entry.Message[(entry.Message.IndexOf("client ", StringComparison.Ordinal) + 7)..]
                [..3])];
        foreach (TestConnection connection in queues[7..])
        {
            connection.CompleteHeldWrites(new IOException("The socket was aborted."));
        }

        await Task.WhenAll(queues[7..].Select(static connection => connection.Run)).Within("The evicted runs");

        // Assert
        before.ShouldBe(60_696);
        result.ShouldBe(MqttSendResult.Taken);
        evicted.ShouldBe(["q11", "q10", "q09", "q08", "q07"]);
        after.ShouldBe(before - 25_465 + 30_003);
        foreach (TestConnection kept in queues[..7])
        {
            kept.Connection.ShouldNotBeNull().StateNow.ShouldBe(ConnectionState.Active);
        }
    }

    /// <summary>
    /// Proves that the relief asks the sender again before each eviction whether its message would still wait: a
    /// sender whose write ends while the first connection is being moved to Closing stops the relief, the next
    /// largest is left open though the total is still short, and the message is written at once, uncounted.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task TrySend_SendersWriteEndsDuringTheRelief_StopsEvicting()
    {
        // Arrange
        ServerHarness harness = CreateAtTheLimit();
        OutgoingBudget budget = harness.Server.OutgoingBudget.ShouldNotBeNull();
        TestConnection largest = harness.Connect("c1");
        TestConnection next = harness.Connect("c2");
        TestConnection sender = harness.Connect("c3");
        Plug(largest);
        Plug(next);
        Plug(sender);
        Send(largest, 40_000).ShouldBe(MqttSendResult.Taken);
        Send(next, 20_000).ShouldBe(MqttSendResult.Taken);
        (ConnectionState Largest, ConnectionState Next)? between = null;

        // The next read of the clock is the stamp of c1's move to Closing, in the hold that evicts it: the one moment
        // between two evictions that a test can reach, now that no link is touched until the relief is over.
        harness.Timers.ReadingTimestamp = () =>
        {
            harness.Timers.ReadingTimestamp = null;
            between = (largest.Connection.ShouldNotBeNull().StateNow, next.Connection.ShouldNotBeNull().StateNow);
            sender.CompleteHeldWrites();
        };

        // Act
        // Evicting c1 alone leaves 20,003 + 55,003 past the limit: without the second question c2 would go too.
        MqttSendResult result = Send(sender, 55_000);
        long after = budget.Total;
        largest.CompleteHeldWrites(new IOException("The socket was aborted."));
        await largest.RunEnded();
        await sender.WhenSendPathIdleAsync().Within("The sender's writes");

        // Assert
        between.ShouldBe((ConnectionState.Closing, ConnectionState.Active));
        result.ShouldBe(MqttSendResult.Taken);
        after.ShouldBe(20_000 + TopicBytes);
        sender.TakeWritten().ShouldBe([.. PlugDelivery, .. ServerPackets.Delivery(new byte[55_000])]);
        next.Link.IsAborted.ShouldBeFalse();
        next.Connection.ShouldNotBeNull().StateNow.ShouldBe(ConnectionState.Active);
        harness.ClosedCalls().ShouldBe(["OnClosed c1 OutgoingLimitPassed"]);
    }

    /// <summary>
    /// Proves that a sender that closes while the relief evicts for it stops the relief: no other connection is
    /// evicted, and <c>TrySend</c> answers <see cref="MqttSendResult.NotOpen"/>.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task TrySend_SenderClosedDuringTheRelief_StopsEvictingAndAnswersNotOpen()
    {
        // Arrange
        ServerHarness harness = CreateAtTheLimit();
        TestConnection largest = harness.Connect("c1");
        TestConnection next = harness.Connect("c2");
        TestConnection sender = harness.Connect("c3");
        Plug(largest);
        Plug(next);
        Plug(sender);
        Send(largest, 40_000).ShouldBe(MqttSendResult.Taken);
        Send(next, 20_000).ShouldBe(MqttSendResult.Taken);
        (ConnectionState Largest, ConnectionState Next)? between = null;

        // The next read of the clock is the stamp of c1's move to Closing, in the hold that evicts it: the sender is
        // closed there, between two evictions.
        harness.Timers.ReadingTimestamp = () =>
        {
            harness.Timers.ReadingTimestamp = null;
            between = (largest.Connection.ShouldNotBeNull().StateNow, next.Connection.ShouldNotBeNull().StateNow);
            sender.Connection.ShouldNotBeNull().Close(MqttReasonCode.AdministrativeAction);
        };

        // Act
        MqttSendResult result = Send(sender, 55_000);
        largest.CompleteHeldWrites(new IOException("The socket was aborted."));
        sender.CompleteHeldWrites(new IOException("The socket was aborted."));
        await Task.WhenAll(largest.Run, sender.Run).Within("The closed connections' runs");

        // Assert
        between.ShouldBe((ConnectionState.Closing, ConnectionState.Active));
        result.ShouldBe(MqttSendResult.NotOpen);
        next.Link.IsAborted.ShouldBeFalse();
        next.Connection.ShouldNotBeNull().StateNow.ShouldBe(ConnectionState.Active);
        harness.ClosedCalls().ShouldBe(["OnClosed c1 OutgoingLimitPassed", "OnClosed c3 ClosedByHost"],
            ignoreOrder: true);
    }

    /// <summary>
    /// Proves that the link of a connection evicted for the server's total is aborted once the relief has released
    /// its lock and the sender has taken the room, so that no other sender waits for a link or takes that room
    /// meanwhile: when the abort is issued the lock is not held, the connection is Closing, and the total counts the
    /// sender's message, as the chunk it took for it, in place of what waited for the evicted connection.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task TrySend_EvictsTheLargest_AbortsItsLinkOutsideTheReliefLock()
    {
        // Arrange
        ServerHarness harness = CreateAtTheLimit();
        OutgoingBudget budget = harness.Server.OutgoingBudget.ShouldNotBeNull();
        Lock reliefGate = ReliefGate(harness);
        TestConnection largest = harness.Connect("c1");
        TestConnection sender = harness.Connect("c2");
        Plug(largest);
        Plug(sender);
        Send(largest, 60_000).ShouldBe(MqttSendResult.Taken);
        (bool Held, ConnectionState State, long Total)? whenAborted = null;

        // The eviction's abort is the first; the link is aborted again when its held write fails.
        largest.Link.Aborting = () =>
        {
            largest.Link.Aborting = null;
            whenAborted = (reliefGate.IsHeldByCurrentThread, largest.Connection.ShouldNotBeNull().StateNow,
                budget.Total);
        };

        // Act
        MqttSendResult result = Send(sender, 10_000);
        largest.CompleteHeldWrites(new IOException("The socket was aborted."));
        await largest.RunEnded();

        // Assert
        result.ShouldBe(MqttSendResult.Taken);
        whenAborted.ShouldBe((false, ConnectionState.Closing, (long)OutgoingBudget.ChunkBytes));
        harness.ClosedCalls().ShouldBe(["OnClosed c1 OutgoingLimitPassed"]);
    }

    /// <summary>
    /// Proves that a relief that evicts many connections moves every one of them to Closing before it aborts the
    /// first link, and aborts none under its lock: the twelve queues of which five have to go.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task TrySend_ManySmallQueuesToEvict_AbortsEveryLinkAfterTheLastMoveToClosing()
    {
        // Arrange
        const int Queues = 12;
        const int Evicted = 5;
        ServerHarness harness = CreateAtTheLimit();
        Lock reliefGate = ReliefGate(harness);
        TestConnection[] queues = new TestConnection[Queues];
        List<(string ClientId, bool Held, int Closing)> aborts = [];
        for (int i = 0; i < Queues; i++)
        {
            TestConnection queue = harness.Connect($"q{i:D2}");
            queues[i] = queue;
            Plug(queue);
            Send(queue, 5_000 + (10 * i)).ShouldBe(MqttSendResult.Taken);

            // The eviction's abort is the first; the link is aborted again when its held write fails.
            queue.Link.Aborting = () =>
            {
                queue.Link.Aborting = null;
                aborts.Add((queue.Connection.ShouldNotBeNull().ClientId, reliefGate.IsHeldByCurrentThread,
                    queues.Count(static other =>
                        other.Connection.ShouldNotBeNull().StateNow == ConnectionState.Closing)));
            };
        }

        TestConnection sender = harness.Connect("snd");
        Plug(sender);

        // Act
        // 60,696 bytes wait; 30,003 more fit once the five largest have gone.
        MqttSendResult result = Send(sender, 30_000);
        foreach (TestConnection connection in queues[^Evicted..])
        {
            connection.CompleteHeldWrites(new IOException("The socket was aborted."));
        }

        await Task.WhenAll(queues[^Evicted..].Select(static connection => connection.Run)).Within("The evicted runs");

        // Assert
        result.ShouldBe(MqttSendResult.Taken);
        aborts.ShouldBe(
        [
            ("q11", false, Evicted), ("q10", false, Evicted), ("q09", false, Evicted), ("q08", false, Evicted),
            ("q07", false, Evicted),
        ]);
    }

    /// <summary>
    /// Proves that a connection evicted for the server's total while its send path is free, its deliveries waiting
    /// for room in the client's window, gets its DISCONNECT <c>0x97</c> once the relief has released its lock: the
    /// write to the link is not made under it.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task TrySend_EvictsAConnectionWhoseSendPathIsFree_WritesItsDisconnectOutsideTheReliefLock()
    {
        // Arrange
        ServerHarness harness = CreateAtTheLimit();
        Lock reliefGate = ReliefGate(harness);
        TestConnection waiting = harness.Connect(connect: ServerPackets.ConnectReceiveMaximum1);
        TestConnection sender = harness.Connect("c2");
        MqttWireConnection server = waiting.Connection.ShouldNotBeNull();
        Plug(sender);

        // The first fills the client's window of one and is written; the second waits for its PUBACK, with no write
        // in progress.
        server.TrySend(ServerHarness.Topic, new byte[10], MqttQoS.AtLeastOnce).ShouldBe(MqttSendResult.Taken);
        server.TrySend(ServerHarness.Topic, new byte[40_000], MqttQoS.AtLeastOnce).ShouldBe(MqttSendResult.Taken);
        bool pathWasFree = !server.GetCounts().IsWriting;
        _ = waiting.TakeWritten();
        List<bool> heldWhenWritten = [];
        waiting.Link.Writing = _ => heldWhenWritten.Add(reliefGate.IsHeldByCurrentThread);

        // Act
        MqttSendResult result = Send(sender, 40_000);
        byte[] written = waiting.TakeWritten();
        waiting.Link.EndFromPeer();
        await waiting.RunEnded();

        // Assert
        pathWasFree.ShouldBeTrue();
        result.ShouldBe(MqttSendResult.Taken);
        written.ShouldBe(ServerPackets.Disconnect(MqttReasonCode.QuotaExceeded));
        heldWhenWritten.ShouldBe([false]);
        waiting.Link.IsAborted.ShouldBeFalse();
        harness.ClosedCalls().ShouldBe(["OnClosed c1 OutgoingLimitPassed"]);
    }

    /// <summary>
    /// Proves that an eviction begun under the relief's lock is finished whatever is thrown there afterwards: when
    /// the clock throws as the second connection is moved to Closing, the first, whose abort was registered by its
    /// own move, still has its link aborted and its end logged, and its run ends.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task TrySend_TheClockThrowsAsTheSecondConnectionIsEvicted_StillFinishesTheFirstEviction()
    {
        // Arrange
        ServerHarness harness = CreateAtTheLimit();
        TestConnection largest = harness.Connect("c1");
        TestConnection next = harness.Connect("c2");
        TestConnection sender = harness.Connect("c3");
        Plug(largest);
        Plug(next);
        Plug(sender);
        Send(largest, 30_000).ShouldBe(MqttSendResult.Taken);
        Send(next, 20_000).ShouldBe(MqttSendResult.Taken);

        // The next read of the clock is the stamp of c1's move to Closing, and the one after it that of c2's.
        harness.Timers.ThrowOnTimestamp(2);

        // Act
        // 50,006 bytes wait; 55,003 more fit only once both queues have gone.
        Exception? thrown = Record.Exception(() => Send(sender, 55_000));
        bool aborted = largest.Link.IsAborted;
        largest.CompleteHeldWrites(new IOException("The socket was aborted."));
        if (aborted)
        {
            await largest.RunEnded();
        }

        // Assert
        thrown.ShouldBeOfType<InvalidOperationException>();
        aborted.ShouldBeTrue();
        harness.Log.EntriesNow().Where(static entry => entry.Id.Id == ServerOutgoingLimitPassedEvent)
            .ShouldHaveSingleItem().Message.ShouldContain("c1");
        harness.ClosedCalls().ShouldBe(["OnClosed c1 OutgoingLimitPassed"]);
    }

    /// <summary>
    /// Proves that the sender a relief evicts because nothing waits anywhere, all of the total being in charges made
    /// at that moment, has its link aborted once the relief has released its lock, and that its <c>TrySend</c>
    /// answers <see cref="MqttSendResult.Evicted"/> with the close begun.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task TrySend_NothingWaitsAnywhere_EvictsTheSenderOutsideTheReliefLock()
    {
        // Arrange
        ServerHarness harness = CreateAtTheLimit();
        OutgoingBudget budget = harness.Server.OutgoingBudget.ShouldNotBeNull();
        Lock reliefGate = ReliefGate(harness);
        TestConnection sender = harness.Connect("c1");
        Plug(sender);

        // As a charge being made on another thread looks to the relief: counted, and waiting on no connection yet.
        budget.TryCharge(Limit, withCredit: true).ShouldBe(Limit);
        bool? heldWhenAborted = null;

        // The eviction's abort is the first; the link is aborted again when its held write fails.
        sender.Link.Aborting = () =>
        {
            sender.Link.Aborting = null;
            heldWhenAborted = reliefGate.IsHeldByCurrentThread;
        };

        // Act
        MqttSendResult result = Send(sender, 10_000);
        bool aborted = sender.Link.IsAborted;
        sender.CompleteHeldWrites(new IOException("The socket was aborted."));
        await sender.RunEnded();

        // Assert
        result.ShouldBe(MqttSendResult.Evicted);
        aborted.ShouldBeTrue();
        heldWhenAborted.ShouldBe(false);
        harness.ClosedCalls().ShouldBe(["OnClosed c1 OutgoingLimitPassed"]);
    }

    /// <summary>
    /// Proves that a sender that finds the total short again when it decides, after a relief that evicted a
    /// connection, asks for room again before it does that connection's link work, so that the time an abort takes
    /// is never time in which other senders take the room the relief made: the one queue there is frees too little,
    /// the second relief finds nothing waiting anywhere and evicts the sender, and only then is the first
    /// connection's link aborted, and the sender's after it.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task TrySend_TotalShortAgainAfterTheRelief_AsksAgainBeforeItAbortsAnyLink()
    {
        // Arrange
        const int Charging = 50_000;
        ServerHarness harness = CreateAtTheLimit();
        OutgoingBudget budget = harness.Server.OutgoingBudget.ShouldNotBeNull();
        Lock reliefGate = ReliefGate(harness);
        TestConnection only = harness.Connect("c1");
        TestConnection sender = harness.Connect("c2");
        Plug(only);
        Plug(sender);

        // As a charge being made on another thread looks to the relief: counted, and waiting on no connection yet.
        // With it the sender's message has no room even when the one queue is gone. It is made first, so that the
        // total is near its limit when the queue is filled, and the queue is counted alone, without credit.
        budget.TryCharge(Charging, withCredit: true).ShouldBe(Charging);
        Send(only, 10_000).ShouldBe(MqttSendResult.Taken);
        List<string> aborts = [];
        (bool Held, ConnectionState Sender)? whenFirstAborted = null;

        // Each eviction's abort is the link's first; a link is aborted again when its held write fails.
        only.Link.Aborting = () =>
        {
            only.Link.Aborting = null;
            aborts.Add("c1");
            whenFirstAborted = (reliefGate.IsHeldByCurrentThread, sender.Connection.ShouldNotBeNull().StateNow);
        };
        sender.Link.Aborting = () =>
        {
            sender.Link.Aborting = null;
            aborts.Add("c2");
        };

        // Act
        MqttSendResult result = Send(sender, 20_000);
        only.CompleteHeldWrites(new IOException("The socket was aborted."));
        sender.CompleteHeldWrites(new IOException("The socket was aborted."));
        await only.RunEnded();
        await sender.RunEnded();

        // Assert
        result.ShouldBe(MqttSendResult.Evicted);
        whenFirstAborted.ShouldBe((false, ConnectionState.Closing));
        aborts.ShouldBe(["c1", "c2"]);
        budget.Total.ShouldBe(Charging);
        harness.ClosedCalls().ShouldBe(["OnClosed c1 OutgoingLimitPassed", "OnClosed c2 OutgoingLimitPassed"],
            ignoreOrder: true);
    }

    /// <summary>
    /// Proves that a relief whose walk reads a connection's counts in the middle of that connection's own change of
    /// them, where what waits for it looks like nothing, does not take the walk's word that nothing waits anywhere and
    /// evict the sender: it looks again under each connection's lock, and evicts the connection that holds the total.
    /// The test holds that connection's lock with its counts as they are between the two statements that end a
    /// write's count, and lets go once the sender's thread waits for the lock or has ended.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task TrySend_WalkReadsCountsMidChange_EvictsTheHolderNotTheSender()
    {
        // Arrange
        const int Writing = 30_000 + TopicBytes;
        ServerHarness harness = CreateAtTheLimit();
        TestConnection holder = harness.Connect("c1");
        TestConnection sender = harness.Connect("c2");
        MqttWireConnection holding = holder.Connection.ShouldNotBeNull();
        MqttWireConnection sending = sender.Connection.ShouldNotBeNull();
        holder.Link.HoldWrites();
        Send(holder, 30_000).ShouldBe(MqttSendResult.Taken);
        Send(holder, 30_000).ShouldBe(MqttSendResult.Taken);
        Plug(sender);
        FieldInfo outgoingBytes = PrivateField("_outgoingBytes");
        Lock sendLock = (Lock)PrivateField("_sendLock").GetValue(holding).ShouldNotBeNull();
        MqttSendResult result = MqttSendResult.NotOpen;
        Thread thread = new(() => result = sending.TrySend(ServerHarness.Topic, new byte[40_000], MqttQoS.AtMostOnce));

        // Act
        bool reached;
        sendLock.Enter();
        try
        {
            // As after "_outgoingBytes -= _writingBytes" and before "_writingBytes = 0": the two read together say
            // that nothing waits for the holder, which has 30,003 bytes waiting.
            outgoingBytes.SetValue(holding, (int)outgoingBytes.GetValue(holding).ShouldNotBeNull() - Writing);
            int seenWithoutTheLock = holding.QueuedBytesNow;
            thread.Start();
            reached = SpinWait.SpinUntil(
                () => !thread.IsAlive || (thread.ThreadState & ThreadState.WaitSleepJoin) != 0, BoundedWaits.Limit);
            outgoingBytes.SetValue(holding, (int)outgoingBytes.GetValue(holding).ShouldNotBeNull() + Writing);
            seenWithoutTheLock.ShouldBe(0);
        }
        finally
        {
            sendLock.Exit();
        }

        thread.JoinWithin("The sender's thread");
        holder.CompleteHeldWrites(new IOException("The socket was aborted."));
        sender.CompleteHeldWrites();

        // Assert
        reached.ShouldBeTrue();
        result.ShouldBe(MqttSendResult.Taken);
        sending.StateNow.ShouldBe(ConnectionState.Active);
        await holder.RunEnded();
        await sender.WhenSendPathIdleAsync().Within("The sender's writes");
        harness.ClosedCalls().ShouldBe(["OnClosed c1 OutgoingLimitPassed"]);
    }

    /// <summary>
    /// Proves that an answer of the read path that has to wait, and would take the server's total past its limit,
    /// makes room the same way: the connection that has the most waiting is evicted, and the answer waits, counted.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task SendAnswer_TotalWouldPassTheLimit_EvictsTheConnectionThatHoldsTheMost()
    {
        // Arrange
        int answer = ServerPackets.SubAckGrantedQoS1.Length;
        int fitsExactly = Limit - 60_000 - (2 * TopicBytes);
        ServerHarness harness = CreateAtTheLimit();
        OutgoingBudget budget = harness.Server.OutgoingBudget.ShouldNotBeNull();
        TestConnection largest = harness.Connect("c1");
        TestConnection reader = harness.Connect("c2");
        MqttWireConnection server = reader.Connection.ShouldNotBeNull();
        Plug(largest);
        Plug(reader);
        Send(largest, 60_000).ShouldBe(MqttSendResult.Taken);
        Send(reader, fitsExactly - answer + 1).ShouldBe(MqttSendResult.Taken);
        long before = budget.Total;

        // Act
        reader.Deliver(ServerPackets.Subscribe);
        long after = budget.Total;
        int waitingAnswers = server.GetCounts().WaitingControlPackets;
        int queued = server.QueuedBytesNow;
        int credit = server.CreditBytesNow;
        largest.CompleteHeldWrites(new IOException("The socket was aborted."));
        await largest.RunEnded();

        // Assert: the eviction left the total far from its limit, so the answer was counted as a chunk.
        (before + answer).ShouldBe(Limit + 1);
        waitingAnswers.ShouldBe(1);
        queued.ShouldBe((int)before - (60_000 + TopicBytes) + answer);
        credit.ShouldBe(OutgoingBudget.ChunkBytes - answer);
        after.ShouldBe(queued + credit);
        harness.ClosedCalls().ShouldBe(["OnClosed c1 OutgoingLimitPassed"]);
    }

    /// <summary>
    /// Proves that an answer of the read path that makes room has the evicted connection's link aborted once the
    /// relief has released its lock and the answer waits, counted: when the abort is issued the lock is not held and
    /// the total counts the answer, as the chunk taken for it, in place of what waited for the evicted connection.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task SendAnswer_TotalWouldPassTheLimit_AbortsTheEvictedLinkOnceTheAnswerWaits()
    {
        // Arrange
        int answer = ServerPackets.SubAckGrantedQoS1.Length;
        int readersQueue = Limit - 60_000 - (2 * TopicBytes) - answer + 1;
        ServerHarness harness = CreateAtTheLimit();
        OutgoingBudget budget = harness.Server.OutgoingBudget.ShouldNotBeNull();
        Lock reliefGate = ReliefGate(harness);
        TestConnection largest = harness.Connect("c1");
        TestConnection reader = harness.Connect("c2");
        Plug(largest);
        Plug(reader);
        Send(largest, 60_000).ShouldBe(MqttSendResult.Taken);
        Send(reader, readersQueue).ShouldBe(MqttSendResult.Taken);
        (bool Held, long Total)? whenAborted = null;

        // The eviction's abort is the first; the link is aborted again when its held write fails.
        largest.Link.Aborting = () =>
        {
            largest.Link.Aborting = null;
            whenAborted = (reliefGate.IsHeldByCurrentThread, budget.Total);
        };

        // Act
        reader.Deliver(ServerPackets.Subscribe);
        largest.CompleteHeldWrites(new IOException("The socket was aborted."));
        await largest.RunEnded();

        // Assert
        whenAborted.ShouldBe((false, (long)readersQueue + TopicBytes + OutgoingBudget.ChunkBytes));
        harness.ClosedCalls().ShouldBe(["OnClosed c1 OutgoingLimitPassed"]);
    }

    /// <summary>
    /// Proves that an eviction begun for an answer of the read path is finished whatever the relief throws
    /// afterwards: when the clock throws as the second connection is moved to Closing, the first still has its link
    /// aborted, outside the relief's lock, and its end logged and reported, and the connection that was answering
    /// ends as a fault.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task SendAnswer_TheClockThrowsAsTheSecondConnectionIsEvicted_StillFinishesTheFirstEviction()
    {
        // Arrange
        int answer = ServerPackets.SubAckGrantedQoS1.Length;
        ServerHarness harness = CreateAtTheLimit();
        OutgoingBudget budget = harness.Server.OutgoingBudget.ShouldNotBeNull();
        Lock reliefGate = ReliefGate(harness);
        TestConnection largest = harness.Connect("c1");
        TestConnection next = harness.Connect("c2");
        TestConnection reader = harness.Connect("c3");
        Plug(largest);
        Plug(next);
        Plug(reader);

        // As a charge being made on another thread looks to the relief. With it the answer is one byte short of
        // room when the four bytes that wait for c1 have gone, so that c2 has to go too. It is made first, so that
        // the total is near its limit when the two queues are filled, and each is counted alone, without credit.
        int waiting = (1 + TopicBytes) + TopicBytes;
        int charging = Limit - waiting - (answer - 1 - (1 + TopicBytes));
        budget.TryCharge(charging, withCredit: true).ShouldBe(charging);
        Send(largest, 1).ShouldBe(MqttSendResult.Taken);
        Send(next, 0).ShouldBe(MqttSendResult.Taken);
        InvalidOperationException clockFailed = new("The clock failed.");
        MqttWireConnection second = next.Connection.ShouldNotBeNull();

        // The stamp of a move to Closing is read once the connection has moved: this is the stamp of c2's.
        harness.Timers.ReadingTimestamp = () =>
        {
            if (second.StateNow == ConnectionState.Closing)
            {
                harness.Timers.ReadingTimestamp = null;
                throw clockFailed;
            }
        };
        bool? heldWhenAborted = null;

        // The eviction's abort is the first; the link is aborted again when its held write fails.
        largest.Link.Aborting = () =>
        {
            largest.Link.Aborting = null;
            heldWhenAborted = reliefGate.IsHeldByCurrentThread;
        };

        // Act
        reader.Deliver(ServerPackets.Subscribe);
        bool aborted = largest.Link.IsAborted;
        largest.CompleteHeldWrites(new IOException("The socket was aborted."));
        reader.CompleteHeldWrites(new IOException("The socket was aborted."));
        if (aborted)
        {
            await largest.RunEnded();
        }

        await reader.RunEnded();

        // Assert
        aborted.ShouldBeTrue();
        heldWhenAborted.ShouldBe(false);
        harness.Log.EntriesNow().Where(static entry => entry.Id.Id == ServerOutgoingLimitPassedEvent)
            .ShouldHaveSingleItem().Message.ShouldContain("c1");
        harness.Log.EntriesNow().ShouldContain(entry => ReferenceEquals(entry.Exception, clockFailed));
        harness.ClosedCalls().ShouldBe(["OnClosed c1 OutgoingLimitPassed", "OnClosed c3 ConnectionLost"],
            ignoreOrder: true);
    }

    /// <summary>
    /// Proves that the eviction for the server's total looks again under the connection's lock and leaves open a
    /// connection with nothing waiting, its write in progress apart: such a connection would free no room.
    /// </summary>
    [Fact]
    public void TryBeginEvictionForServerTotal_NothingWaits_LeavesTheConnectionOpen()
    {
        // Arrange
        ServerHarness harness = CreateAtTheLimit();
        TestConnection connection = harness.Connect("c1");
        MqttWireConnection server = connection.Connection.ShouldNotBeNull();
        Plug(connection);

        // Act
        bool evicted = server.TryBeginEvictionForServerTotal(onlyWithQueuedBytes: true, out PendingClose eviction);

        // Assert
        evicted.ShouldBeFalse();
        eviction.Connection.ShouldBeNull();
        server.StateNow.ShouldBe(ConnectionState.Active);
        connection.Link.IsAborted.ShouldBeFalse();
        harness.ClosedCalls().ShouldBeEmpty();
    }

    /// <summary>
    /// Proves the two halves of an eviction for the server's total: the first moves a connection with something
    /// waiting to Closing and takes what waited out of the total, without logging the end or touching the link, and a
    /// second call, finding it closing, changes nothing; the second half logs the end and aborts the link.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task TryBeginEvictionForServerTotal_SomethingWaits_MakesTheRoomAndLeavesTheLinkToTheFinish()
    {
        // Arrange
        ServerHarness harness = CreateAtTheLimit();
        OutgoingBudget budget = harness.Server.OutgoingBudget.ShouldNotBeNull();
        TestConnection connection = harness.Connect("c1");
        MqttWireConnection server = connection.Connection.ShouldNotBeNull();
        Plug(connection);
        Send(connection, 1_000).ShouldBe(MqttSendResult.Taken);

        // Act
        bool evicted = server.TryBeginEvictionForServerTotal(onlyWithQueuedBytes: true, out PendingClose eviction);
        bool again = server.TryBeginEvictionForServerTotal(onlyWithQueuedBytes: true, out PendingClose second);
        long afterTheMove = budget.Total;
        ConnectionState stateAfterTheMove = server.StateNow;
        bool abortedByTheMove = connection.Link.IsAborted;
        int loggedByTheMove = harness.Log.EntriesNow()
            .Count(static entry => entry.Id.Id == ServerOutgoingLimitPassedEvent);
        server.FinishEvictionForServerTotal(in eviction);
        bool abortedByTheFinish = connection.Link.IsAborted;
        connection.CompleteHeldWrites(new IOException("The socket was aborted."));
        await connection.RunEnded();

        // Assert
        evicted.ShouldBeTrue();
        eviction.Connection.ShouldBeSameAs(server);
        again.ShouldBeFalse();
        second.Connection.ShouldBeNull();
        afterTheMove.ShouldBe(0);
        stateAfterTheMove.ShouldBe(ConnectionState.Closing);
        abortedByTheMove.ShouldBeFalse();
        loggedByTheMove.ShouldBe(0);
        abortedByTheFinish.ShouldBeTrue();
        harness.Log.EntriesNow().Where(static entry => entry.Id.Id == ServerOutgoingLimitPassedEvent)
            .ShouldHaveSingleItem().Message.ShouldContain("c1");
        harness.ClosedCalls().ShouldBe(["OnClosed c1 OutgoingLimitPassed"]);
    }

    /// <summary>
    /// Proves that the evictions kept for one message hold more than was reserved for: forty begun one by one, as by
    /// reliefs that each begin one behind those the relief before left, are all kept across the longer arrays rented
    /// on the way, no link is touched before the finish, and the finish aborts every link in the order the evictions
    /// were begun.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task PendingEvictions_MoreBegunThanReservedFor_KeepsThemAllAndFinishesThemInOrder()
    {
        // Arrange
        const int Connections = 40;
        ServerHarness harness = CreateAtTheLimit();
        TestConnection[] connections = new TestConnection[Connections];
        string[] clientIds = new string[Connections];
        List<string> aborts = [];
        for (int i = 0; i < Connections; i++)
        {
            string clientId = $"c{i}";
            TestConnection connection = harness.Connect(clientId);
            Plug(connection);

            // Each eviction's abort is the link's first; a link is aborted again when its held write fails.
            connection.Link.Aborting = () =>
            {
                connection.Link.Aborting = null;
                aborts.Add(clientId);
            };
            connections[i] = connection;
            clientIds[i] = clientId;
        }

        PendingEvictions evictions = default;

        // Act
        int begun = 0;
        foreach (TestConnection connection in connections)
        {
            begun += evictions.TryBegin(connection.Connection.ShouldNotBeNull(), onlyWithQueuedBytes: false) ? 1 : 0;
        }

        int abortedBeforeTheFinish = aborts.Count;
        evictions.Finish();
        string[] abortedByTheFinish = [.. aborts];
        foreach (TestConnection connection in connections)
        {
            connection.CompleteHeldWrites(new IOException("The socket was aborted."));
            await connection.RunEnded();
        }

        // Assert
        begun.ShouldBe(Connections);
        abortedBeforeTheFinish.ShouldBe(0);
        abortedByTheFinish.ShouldBe(clientIds);
        harness.ClosedCalls().Count.ShouldBe(Connections);
        harness.Pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a relief that evicts many connections gives every evicted queue back to the pool before it aborts
    /// the first link: at each of the five aborts the pool has all five back, so no queue, and no payload in it,
    /// stays alive for as long as the links evicted before it take, and none is given back twice.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task TrySend_ManySmallQueuesToEvict_ReturnsEveryQueueBeforeItAbortsAnyLink()
    {
        // Arrange
        const int Queues = 12;
        const int Evicted = 5;
        ServerPools defaults = new();
        CountingObjectPool<WaitingDeliveries> waiting = new(defaults.Waiting);
        ServerHarness harness = ServerHarness.Create(
            static options =>
            {
                options.MaxOutgoingBytes = Limit;
                options.MaxTotalOutgoingBytes = Limit;
            },
            pools: new ServerPools(waiting, defaults.Records));
        TestConnection[] queues = new TestConnection[Queues];
        List<int> heldAtEachAbort = [];
        for (int i = 0; i < Queues; i++)
        {
            TestConnection queue = harness.Connect($"q{i:D2}");
            queues[i] = queue;
            Plug(queue);
            Send(queue, 5_000 + (10 * i)).ShouldBe(MqttSendResult.Taken);

            // The eviction's abort is the first; the link is aborted again when its held write fails.
            queue.Link.Aborting = () =>
            {
                queue.Link.Aborting = null;
                heldAtEachAbort.Add(waiting.Outstanding);
            };
        }

        TestConnection sender = harness.Connect("snd");
        Plug(sender);
        int heldBefore = waiting.Outstanding;

        // Act
        // 60,696 bytes wait; 30,003 more fit once the five largest have gone.
        MqttSendResult result = Send(sender, 30_000);
        foreach (TestConnection connection in queues[^Evicted..])
        {
            connection.CompleteHeldWrites(new IOException("The socket was aborted."));
        }

        await Task.WhenAll(queues[^Evicted..].Select(static connection => connection.Run)).Within("The evicted runs");

        // Assert
        // The seven queues that stay, and the sender's own, which it took at its decision, before the finish.
        const int Kept = Queues - Evicted + 1;
        result.ShouldBe(MqttSendResult.Taken);
        heldBefore.ShouldBe(Queues);
        heldAtEachAbort.ShouldBe([Kept, Kept, Kept, Kept, Kept]);
        waiting.Outstanding.ShouldBe(Kept);
        harness.Log.EntriesNow().ShouldNotContain(static entry => entry.Id.Id == SendPathFaultedEvent);
    }

    /// <summary>
    /// Proves that a relief that has to evict three of forty queues rents room for the two that follow the first,
    /// not for every queue its walk found: the array of unfinished evictions is shorter than the thirty-nine
    /// candidates, where one sized for them all would be allocated, under the relief's lock, on a pool miss.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task TryMakeRoom_ThreeOfManyQueuesToEvict_RentsForThoseItEvictsNotForEveryQueue()
    {
        // Arrange
        const int Queues = 40;
        const int Evicted = 3;
        ServerHarness harness = CreateAtTheLimit();
        TestConnection[] queues = new TestConnection[Queues];
        for (int i = 0; i < Queues; i++)
        {
            queues[i] = harness.Connect($"q{i:D2}");
            Plug(queues[i]);
            Send(queues[i], 1_500).ShouldBe(MqttSendResult.Taken);
        }

        TestConnection sender = harness.Connect("snd");
        Plug(sender);
        PendingEvictions evictions = default;

        // Act
        // 60,120 bytes wait, so 5,416 fit: 9,500 need 4,084 more, which three queues of 1,503 cover and two do not.
        bool roomMade = harness.Server.TryMakeRoom(sender.Connection.ShouldNotBeNull(), 9_500, MqttQoS.AtMostOnce,
            ref evictions);
        PendingClose[] rented = (PendingClose[])typeof(PendingEvictions)
            .GetField("_more", BindingFlags.Instance | BindingFlags.NonPublic).ShouldNotBeNull()
            .GetValue(evictions).ShouldNotBeNull();
        int rentedFor = rented.Length;
        evictions.Finish();
        TestConnection[] evicted =
            [.. queues.Where(static queue => queue.Connection.ShouldNotBeNull().StateNow != ConnectionState.Active)];
        foreach (TestConnection connection in evicted)
        {
            connection.CompleteHeldWrites(new IOException("The socket was aborted."));
        }

        await Task.WhenAll(evicted.Select(static connection => connection.Run)).Within("The evicted runs");

        // Assert
        roomMade.ShouldBeTrue();
        evicted.Length.ShouldBe(Evicted);
        rentedFor.ShouldBeGreaterThanOrEqualTo(Evicted - 1);
        rentedFor.ShouldBeLessThan(Queues - 1);
        harness.ClosedCalls().Count.ShouldBe(Evicted);
    }

    /// <summary>
    /// Proves that the relief counts, from the largest queue down, as many as cover the bytes that are missing: one
    /// when the largest covers them, all when together they do not, none when nothing is missing, and without
    /// wrapping when the queues add up to more than an <see cref="int"/> holds.
    /// </summary>
    /// <param name="ascending">
    /// The bytes waiting for each candidate, in ascending order.
    /// </param>
    /// <param name="shortfall">
    /// The bytes that are missing.
    /// </param>
    /// <param name="expected">
    /// How many of the largest the relief is to make room for.
    /// </param>
    [Theory]
    [InlineData(new[] { 16, 16, 16, 16 }, 1L, 1)]
    [InlineData(new[] { 10, 20, 30 }, 30L, 1)]
    [InlineData(new[] { 10, 20, 30 }, 31L, 2)]
    [InlineData(new[] { 10, 20, 30 }, 60L, 3)]
    [InlineData(new[] { 10, 20, 30 }, 61L, 3)]
    [InlineData(new[] { 10, 20, 30 }, 0L, 0)]
    [InlineData(new int[0], 5L, 0)]
    [InlineData(new[] { int.MaxValue, int.MaxValue }, 2_147_483_648L, 2)]
    public void CountToCover_LargestTakenFirst_CountsThoseThatCoverTheShortfall(int[] ascending, long shortfall,
        int expected)
    {
        // Arrange
        ReadOnlySpan<int> queued = ascending;

        // Act
        int count = MqttWireServer.CountToCover(queued, shortfall);

        // Assert
        count.ShouldBe(expected);
    }

    /// <summary>
    /// Proves that a connection takes what waits for it, and the credit it holds unused, out of the server's total
    /// the moment it begins to close, with its write still held, and that nothing comes back to the total when the
    /// write ends.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Close_ConnectionHoldsBytes_LeavesTheTotalAtOnce()
    {
        // Arrange
        ServerHarness harness = CreateAtTheLimit();
        OutgoingBudget budget = harness.Server.OutgoingBudget.ShouldNotBeNull();
        TestConnection connection = harness.Connect("c1");
        MqttWireConnection server = connection.Connection.ShouldNotBeNull();
        Plug(connection);
        Send(connection, 40_000).ShouldBe(MqttSendResult.Taken);
        Send(connection, 10_000).ShouldBe(MqttSendResult.Taken);
        long before = budget.Total;
        int credit = server.CreditBytesNow;

        // Act
        server.Close(MqttReasonCode.AdministrativeAction);
        long closing = budget.Total;
        bool stillWriting = server.GetCounts().IsWriting;
        connection.CompleteHeldWrites(new IOException("The socket was aborted."));
        await connection.RunEnded();

        // Assert
        credit.ShouldBe(OutgoingBudget.ChunkBytes - 10_000 - TopicBytes);
        before.ShouldBe(50_000 + (2 * TopicBytes) + credit);
        closing.ShouldBe(0);
        stillWriting.ShouldBeTrue();
        budget.Total.ShouldBe(0);
        server.GetCounts().ShouldBe(ServerHarness.Idle);
        harness.Pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a connection that begins to close takes what waits for it and the credit it holds unused out of
    /// the server's total as one 64-bit figure: with <see cref="MqttWireServerOptions.MaxOutgoingBytes"/> at its most
    /// the two can together be more than an <see cref="int"/> holds, and a sum that wrapped round to a negative
    /// number would add to the total what it should take out. The bytes are put into the connection's count and
    /// into the total by hand, since no test queues two gibibytes, and taken out of the count again before the
    /// write ends.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Close_WaitingBytesAndCreditAreTogetherMoreThanAnInt_LeavesTheTotalEmpty()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create(static options =>
        {
            options.MaxOutgoingBytes = int.MaxValue;
            options.MaxTotalOutgoingBytes = long.MaxValue;
        });
        OutgoingBudget budget = harness.Server.OutgoingBudget.ShouldNotBeNull();
        TestConnection connection = harness.Connect("c1");
        MqttWireConnection server = connection.Connection.ShouldNotBeNull();
        Plug(connection);
        Send(connection, 10_000).ShouldBe(MqttSendResult.Taken);
        FieldInfo outgoing = PrivateField("_outgoingBytes");
        int added = int.MaxValue - (int)server.GetCounts().OutgoingBytes;
        outgoing.SetValue(server, int.MaxValue);
        budget.ChargeOver(added);
        int credit = server.CreditBytesNow;
        long before = budget.Total;

        // Act
        server.Close(MqttReasonCode.AdministrativeAction);
        long closing = budget.Total;
        outgoing.SetValue(server, (int)server.GetCounts().OutgoingBytes - added);
        connection.CompleteHeldWrites(new IOException("The socket was aborted."));
        await connection.RunEnded();

        // Assert
        credit.ShouldBe(OutgoingBudget.ChunkBytes - 10_000 - TopicBytes);
        before.ShouldBeGreaterThan(int.MaxValue);
        closing.ShouldBe(0);
        budget.Total.ShouldBe(0);
        server.GetCounts().ShouldBe(ServerHarness.Idle);
        harness.Pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves that many small messages behind one held write change the server's total once: the first takes a chunk
    /// of credit, the rest are counted out of it under the connection's own lock, and the credit goes back with the
    /// queue when the writes have ended.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task TrySend_ManySmallMessagesBehindAHeldWrite_ChangesTheTotalOnce()
    {
        // Arrange
        const int Messages = 100;
        const int Payload = 61;
        ServerHarness harness = ServerHarness.Create(static options => options.MaxTotalOutgoingBytes = 4 << 20);
        OutgoingBudget budget = harness.Server.OutgoingBudget.ShouldNotBeNull();
        TestConnection connection = harness.Connect("c1");
        MqttWireConnection server = connection.Connection.ShouldNotBeNull();
        Plug(connection);

        // Act
        Send(connection, Payload).ShouldBe(MqttSendResult.Taken);
        long afterTheFirst = budget.Total;
        for (int i = 1; i < Messages; i++)
        {
            Send(connection, Payload).ShouldBe(MqttSendResult.Taken);
        }

        long afterAll = budget.Total;
        int queued = server.QueuedBytesNow;
        int credit = server.CreditBytesNow;
        connection.CompleteHeldWrites();
        await connection.WhenSendPathIdleAsync().Within("The connection's writes");

        // Assert
        afterTheFirst.ShouldBe(OutgoingBudget.ChunkBytes);
        afterAll.ShouldBe(OutgoingBudget.ChunkBytes);
        queued.ShouldBe(Messages * (Payload + TopicBytes));
        credit.ShouldBe(OutgoingBudget.ChunkBytes - queued);
        budget.Total.ShouldBe(0);
        server.GetCounts().ShouldBe(ServerHarness.Idle);
    }

    /// <summary>
    /// Proves that a long queue that is written out, one write at a time, never holds two chunks of credit unused,
    /// that the server's total is what waits and that credit after every write, and that the credit goes back with
    /// the last delivery taken off the queue, while that delivery is still being written.
    /// </summary>
    [Fact]
    public void TrySend_LongQueueWrittenOut_NeverHoldsTwoChunksUnusedAndNoneOnceItHasDrained()
    {
        // Arrange
        const int Messages = 24;
        ServerHarness harness = ServerHarness.Create(static options => options.MaxTotalOutgoingBytes = 4 << 20);
        OutgoingBudget budget = harness.Server.OutgoingBudget.ShouldNotBeNull();
        TestConnection connection = harness.Connect("c1");
        MqttWireConnection server = connection.Connection.ShouldNotBeNull();
        connection.Link.PendWrites();
        Send(connection, 0).ShouldBe(MqttSendResult.Taken);
        for (int i = 0; i < Messages; i++)
        {
            Send(connection, 5_000).ShouldBe(MqttSendResult.Taken);
        }

        int queuedAtFirst = server.QueuedBytesNow;
        long totalAtFirst = budget.Total;
        int creditAtFirst = server.CreditBytesNow;
        int mostCredit = 0;
        bool totalIsQueueAndCredit = true;
        (long Total, int Credit, bool IsWriting)? whenDrained = null;

        // Act
        while (connection.Link.CompletePendingWrite())
        {
            int queued = server.QueuedBytesNow;
            int credit = server.CreditBytesNow;
            mostCredit = Math.Max(mostCredit, credit);
            totalIsQueueAndCredit &= budget.Total == queued + credit;
            if (queued == 0)
            {
                whenDrained ??= (budget.Total, credit, server.GetCounts().IsWriting);
            }
        }

        // Assert
        queuedAtFirst.ShouldBe(Messages * (5_000 + TopicBytes));
        totalAtFirst.ShouldBe(queuedAtFirst + creditAtFirst);
        creditAtFirst.ShouldBeLessThan(OutgoingBudget.ChunkBytes);
        totalIsQueueAndCredit.ShouldBeTrue();
        mostCredit.ShouldBeGreaterThanOrEqualTo(OutgoingBudget.ChunkBytes);
        mostCredit.ShouldBeLessThan(2 * OutgoingBudget.ChunkBytes);
        whenDrained.ShouldBe((0L, 0, true));
        budget.Total.ShouldBe(0);
        server.GetCounts().ShouldBe(ServerHarness.Idle);
    }

    /// <summary>
    /// Proves that within an eighth of its limit the server's total is what waits and no more: a message that waits
    /// there is counted alone, with no chunk, and one that leaves a queue there leaves the total at once, kept as no
    /// credit.
    /// </summary>
    [Fact]
    public void TrySend_TotalWithinAnEighthOfItsLimit_CountsEachMessageAloneAndKeepsNoCredit()
    {
        // Arrange: 58,003 of 65,536 bytes wait for the first connection, so less than an eighth, 8,192, is free.
        ServerHarness harness = CreateAtTheLimit();
        OutgoingBudget budget = harness.Server.OutgoingBudget.ShouldNotBeNull();
        TestConnection holder = harness.Connect("c1");
        TestConnection other = harness.Connect("c2");
        MqttWireConnection server = other.Connection.ShouldNotBeNull();
        Plug(holder);
        Send(holder, 58_000).ShouldBe(MqttSendResult.Taken);
        other.Link.PendWrites();
        Send(other, 0).ShouldBe(MqttSendResult.Taken);

        // Act
        Send(other, 1_000).ShouldBe(MqttSendResult.Taken);
        Send(other, 1_000).ShouldBe(MqttSendResult.Taken);
        Send(other, 1_000).ShouldBe(MqttSendResult.Taken);
        bool scarce = budget.IsScarce;
        long whileThreeWait = budget.Total;
        int creditWhileThreeWait = server.CreditBytesNow;

        // The write of the empty message ends, and the first of the three is taken off the queue to be written.
        other.Link.CompletePendingWrite().ShouldBeTrue();
        int queued = server.QueuedBytesNow;
        long whileTwoWait = budget.Total;
        int creditWhileTwoWait = server.CreditBytesNow;

        // Assert
        scarce.ShouldBeTrue();
        whileThreeWait.ShouldBe(58_000 + (3 * 1_000) + (4 * TopicBytes));
        creditWhileThreeWait.ShouldBe(0);
        queued.ShouldBe(2 * (1_000 + TopicBytes));
        whileTwoWait.ShouldBe(58_000 + (2 * 1_000) + (3 * TopicBytes));
        creditWhileTwoWait.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a relief takes back the credit connections hold and do not use before it evicts anyone: with the
    /// total full of the chunks three small queues took, a message that has no room makes the relief give their
    /// unused credit back, and is then taken with every connection still open.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task TrySend_TotalShortOnlyByUnusedCredit_TakesTheCreditBackAndEvictsNobody()
    {
        // Arrange
        ServerHarness harness = CreateAtTheLimit();
        OutgoingBudget budget = harness.Server.OutgoingBudget.ShouldNotBeNull();
        TestConnection[] holders = [harness.Connect("c1"), harness.Connect("c2"), harness.Connect("c3")];
        TestConnection sender = harness.Connect("c4");
        TestConnection[] all = [.. holders, sender];
        foreach (TestConnection holder in holders)
        {
            Plug(holder);
            Send(holder, 5_000).ShouldBe(MqttSendResult.Taken);
        }

        Plug(sender);
        long before = budget.Total;
        int creditBefore = holders.Sum(static holder => holder.Connection.ShouldNotBeNull().CreditBytesNow);

        // Act
        // 15,009 bytes wait, counted as three chunks: 30,003 more have no room in the 16,384 that are left, and have
        // it once the 34,143 of credit are back.
        MqttSendResult result = Send(sender, 30_000);
        long after = budget.Total;
        int creditAfter = all.Sum(static connection => connection.Connection.ShouldNotBeNull().CreditBytesNow);
        ConnectionState[] states = [.. all.Select(static connection => connection.Connection.ShouldNotBeNull().StateNow)];
        foreach (TestConnection connection in all)
        {
            connection.CompleteHeldWrites();
            await connection.WhenSendPathIdleAsync().Within("A connection's writes");
        }

        // Assert
        before.ShouldBe(3L * OutgoingBudget.ChunkBytes);
        creditBefore.ShouldBe(3 * (OutgoingBudget.ChunkBytes - 5_000 - TopicBytes));
        result.ShouldBe(MqttSendResult.Taken);
        creditAfter.ShouldBe(0);
        after.ShouldBe((3 * 5_000) + 30_000 + (4 * TopicBytes));
        states.ShouldAllBe(static state => state == ConnectionState.Active);
        harness.ClosedCalls().ShouldBeEmpty();
        harness.Log.EntriesNow().ShouldNotContain(static entry => entry.Id.Id == ServerOutgoingLimitPassedEvent);
        budget.Total.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a connection takes no chunk while a relief is at work: one that queues again once the relief's
    /// walk has passed it, and taken its credit back, counts the new bytes alone, so nobody is evicted for credit
    /// made behind the walk.
    /// </summary>
    [Fact]
    public void TrySend_QueuesAgainBehindTheReclaimWalk_CountsOnlyTheNewBytes()
    {
        // Arrange
        ServerHarness harness = CreateAtTheLimit();
        TestConnection first = harness.Connect("a");
        TestConnection second = harness.Connect("b");
        TestConnection largest = harness.Connect("c");
        TestConnection sender = harness.Connect("d");
        Plug(first);
        Plug(second);
        Plug(largest);
        Plug(sender);
        Send(first, 5_000).ShouldBe(MqttSendResult.Taken);
        Send(second, 5_000).ShouldBe(MqttSendResult.Taken);
        Send(largest, 7_000).ShouldBe(MqttSendResult.Taken);
        MqttWireConnection passed = first.Connection.ShouldNotBeNull();
        passed.CreditBytesNow.ShouldBeGreaterThan(0);
        Lock next = (Lock)PrivateField("_sendLock").GetValue(second.Connection).ShouldNotBeNull();
        MqttSendResult result = MqttSendResult.NotOpen;
        Thread thread = new(() => result = Send(sender, 45_000));

        // Act: hold the walk on b while a adds three bytes. All four queues together need only 62,015 bytes.
        bool reached;
        MqttSendResult added;
        lock (next)
        {
            thread.Start();
            reached = SpinWait.SpinUntil(() => passed.CreditBytesNow == 0, BoundedWaits.Limit);
            added = Send(first, 0);
        }

        thread.JoinWithin("The sender asking for room");

        // Assert
        reached.ShouldBeTrue();
        added.ShouldBe(MqttSendResult.Taken);
        result.ShouldBe(MqttSendResult.Taken);
        passed.StateNow.ShouldBe(ConnectionState.Active);
        second.Connection.ShouldNotBeNull().StateNow.ShouldBe(ConnectionState.Active);
        largest.Connection.ShouldNotBeNull().StateNow.ShouldBe(ConnectionState.Active);
        harness.Server.OutgoingBudget.ShouldNotBeNull().Total.ShouldBe(62_015);
    }

    /// <summary>
    /// Proves that the relief's walk takes the lock of a connection that holds bytes and shows no credit, and so
    /// waits for credit that connection is taking at that moment: a chunk that arrives on it while the walk waits
    /// for its lock is taken back, and nobody is evicted for it.
    /// </summary>
    [Fact]
    public void TrySend_ConnectionTakesCreditAsTheWalkReachesIt_GivesItBackBeforeAnyoneIsEvicted()
    {
        // Arrange
        ServerHarness harness = CreateAtTheLimit();
        OutgoingBudget budget = harness.Server.OutgoingBudget.ShouldNotBeNull();
        TestConnection first = harness.Connect("a");
        TestConnection second = harness.Connect("b");
        TestConnection sender = harness.Connect("c");
        Plug(first);
        Plug(second);
        Plug(sender);
        Send(first, 5_000).ShouldBe(MqttSendResult.Taken);
        MqttWireConnection passed = first.Connection.ShouldNotBeNull();
        MqttWireConnection taking = second.Connection.ShouldNotBeNull();
        Lock held = (Lock)PrivateField("_sendLock").GetValue(taking).ShouldNotBeNull();
        MqttSendResult result = MqttSendResult.NotOpen;
        Thread thread = new(() => result = Send(sender, 50_000));

        // Act: b holds its plug and no credit when the walk reaches it. In the hold of b's lock the test does what a
        // send that began before the relief would be doing there: it counts a chunk and makes it b's credit.
        bool reached;
        lock (held)
        {
            thread.Start();
            reached = SpinWait.SpinUntil(() => passed.CreditBytesNow == 0, BoundedWaits.Limit);
            budget.ChargeOver(OutgoingBudget.ChunkBytes);
            PrivateField("_creditBytes").SetValue(taking, OutgoingBudget.ChunkBytes);
        }

        thread.JoinWithin("The sender asking for room");

        // Assert: with the chunk left on b, 50,003 bytes more would not have fitted beside a's 5,003.
        reached.ShouldBeTrue();
        result.ShouldBe(MqttSendResult.Taken);
        taking.CreditBytesNow.ShouldBe(0);
        passed.StateNow.ShouldBe(ConnectionState.Active);
        taking.StateNow.ShouldBe(ConnectionState.Active);
        budget.Total.ShouldBe(5_000 + 50_000 + (2 * TopicBytes));
    }

    /// <summary>
    /// Proves that the first bytes a connection holds are counted without credit: a message that waits behind an
    /// answer being written, which is not counted, takes its own bytes from the total, and the next one a chunk. The
    /// relief passes a connection that holds nothing without its lock, so such a connection must not be taking
    /// credit.
    /// </summary>
    [Fact]
    public void TrySend_FirstBytesTheConnectionHolds_AreCountedWithoutCredit()
    {
        // Arrange
        ServerHarness harness = CreateAtTheLimit();
        OutgoingBudget budget = harness.Server.OutgoingBudget.ShouldNotBeNull();
        TestConnection connection = harness.Connect("a");
        MqttWireConnection server = connection.Connection.ShouldNotBeNull();
        connection.Link.HoldWrites();
        connection.Deliver(ServerPackets.Subscribe);
        long heldBefore = server.GetCounts().OutgoingBytes;

        // Act
        MqttSendResult first = Send(connection, 100);
        long totalAfterTheFirst = budget.Total;
        int creditAfterTheFirst = server.CreditBytesNow;
        MqttSendResult second = Send(connection, 100);

        // Assert
        heldBefore.ShouldBe(0);
        first.ShouldBe(MqttSendResult.Taken);
        totalAfterTheFirst.ShouldBe(100 + TopicBytes);
        creditAfterTheFirst.ShouldBe(0);
        second.ShouldBe(MqttSendResult.Taken);
        server.CreditBytesNow.ShouldBe(OutgoingBudget.ChunkBytes - 100 - TopicBytes);
        budget.Total.ShouldBe(100 + TopicBytes + OutgoingBudget.ChunkBytes);
    }

    /// <summary>
    /// Proves that the relief chooses whom to evict by the bytes that wait, never by credit: of two connections that
    /// took a chunk each, the one with the smaller queue holds nearly all of its chunk as credit, and it is the one
    /// with the larger queue that is evicted when the total is still short once the credit is back.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task TrySend_ConnectionWithTheMostCreditHasTheSmallerQueue_EvictsTheLargerQueue()
    {
        // Arrange
        ServerHarness harness = CreateAtTheLimit();
        OutgoingBudget budget = harness.Server.OutgoingBudget.ShouldNotBeNull();
        TestConnection smaller = harness.Connect("c1");
        TestConnection larger = harness.Connect("c2");
        TestConnection sender = harness.Connect("c3");
        MqttWireConnection kept = smaller.Connection.ShouldNotBeNull();
        Plug(smaller);
        Plug(larger);
        Plug(sender);
        Send(smaller, 1_000).ShouldBe(MqttSendResult.Taken);
        Send(larger, 16_000).ShouldBe(MqttSendResult.Taken);
        int creditOfTheSmaller = kept.CreditBytesNow;
        int creditOfTheLarger = larger.Connection.ShouldNotBeNull().CreditBytesNow;

        // Act
        // With the credit back 17,006 bytes wait, and 55,003 more fit only once the larger queue has gone.
        MqttSendResult result = Send(sender, 55_000);
        long after = budget.Total;
        larger.CompleteHeldWrites(new IOException("The socket was aborted."));
        await larger.RunEnded();

        // Assert
        creditOfTheSmaller.ShouldBe(OutgoingBudget.ChunkBytes - 1_000 - TopicBytes);
        creditOfTheLarger.ShouldBe(OutgoingBudget.ChunkBytes - 16_000 - TopicBytes);
        result.ShouldBe(MqttSendResult.Taken);
        after.ShouldBe(1_000 + 55_000 + (2 * TopicBytes));
        kept.StateNow.ShouldBe(ConnectionState.Active);
        kept.CreditBytesNow.ShouldBe(0);
        harness.ClosedCalls().ShouldBe(["OnClosed c2 OutgoingLimitPassed"]);
    }

    /// <summary>
    /// Proves, with eight threads sending to sixteen connections, half of them with a write held, so that the limit is
    /// passed again and again, that the server's total is exactly the sum of what waits on the open connections and
    /// of the credit they hold unused once the senders have finished, never more than the limit then, and 0 when
    /// every connection has ended; and that every connection admitted gets one <c>OnClosed</c> and every buffer is
    /// back.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task TrySend_ManyThreadsPastTheLimit_KeepsTheTotalExact()
    {
        // Arrange
        const int Connections = 16;
        const int Senders = 8;
        const int MessagesPerSender = 400;
        ServerHarness harness = ServerHarness.Create(static options =>
        {
            options.MaxOutgoingBytes = Limit;
            options.MaxTotalOutgoingBytes = 2 * Limit;
        });
        OutgoingBudget budget = harness.Server.OutgoingBudget.ShouldNotBeNull();
        TestConnection[] connections = new TestConnection[Connections];
        MqttWireConnection[] servers = new MqttWireConnection[Connections];
        for (int i = 0; i < Connections; i++)
        {
            connections[i] = harness.Connect($"c{i}");
            servers[i] = connections[i].Connection.ShouldNotBeNull();
            connections[i].Link.DiscardsWritten = true;
            if (i % 2 == 0)
            {
                connections[i].Link.HoldWrites();
            }
        }

        byte[] payload = new byte[3_000];

        // Act
        Task[] senders = new Task[Senders];
        for (int s = 0; s < Senders; s++)
        {
            int sender = s;
            senders[s] = Task.Run(() =>
            {
                for (int m = 0; m < MessagesPerSender; m++)
                {
                    _ = servers[(sender + m) % Connections].TrySend(ServerHarness.Topic, payload, MqttQoS.AtMostOnce);
                }
            });
        }

        await Task.WhenAll(senders).Within("The senders");
        for (int i = 1; i < Connections; i += 2)
        {
            await connections[i].WhenSendPathIdleAsync().Within("An unheld connection's writes");
        }

        long settled = budget.Total;
        long queued = servers.Where(static server => server.StateNow == ConnectionState.Active)
            .Sum(static server => server.QueuedBytesNow);
        long credit = servers.Sum(static server => server.CreditBytesNow);
        foreach (TestConnection connection in connections)
        {
            connection.CompleteHeldWrites(new IOException("The socket was aborted."));
            connection.Link.EndFromPeer();
        }

        await Task.WhenAll(connections.Select(static connection => connection.Run)).Within("Every run");

        // Assert
        settled.ShouldBe(queued + credit);
        settled.ShouldBeLessThanOrEqualTo(2 * Limit);
        harness.ClosedCalls().Count(static call => call.EndsWith("OutgoingLimitPassed", StringComparison.Ordinal))
            .ShouldBeGreaterThan(0);
        harness.ClosedCalls().Count.ShouldBe(Connections);
        budget.Total.ShouldBe(0);
        harness.Pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Gets the bytes of the plug's delivery as the client receives them: an empty payload to
    /// <see cref="ServerHarness.Topic"/>.
    /// </summary>
    private static byte[] PlugDelivery => ServerPackets.Delivery([]);

    /// <summary>
    /// Creates a started server whose limit for one connection and for all together is <see cref="Limit"/>.
    /// </summary>
    /// <returns>
    /// The harness.
    /// </returns>
    private static ServerHarness CreateAtTheLimit() => ServerHarness.Create(static options =>
    {
        options.MaxOutgoingBytes = Limit;
        options.MaxTotalOutgoingBytes = Limit;
    });

    /// <summary>
    /// Gets the lock under which a server's relief chooses whom to evict, for the tests that prove what is not done
    /// under it.
    /// </summary>
    /// <param name="harness">
    /// The harness of the server.
    /// </param>
    /// <returns>
    /// The lock.
    /// </returns>
    private static Lock ReliefGate(ServerHarness harness) =>
        (Lock)typeof(MqttWireServer).GetField("_reliefGate", BindingFlags.Instance | BindingFlags.NonPublic)
            .ShouldNotBeNull().GetValue(harness.Server).ShouldNotBeNull();

    /// <summary>
    /// Gets a private field of <see cref="MqttWireConnection"/>, for the test that sets up a state only two threads
    /// at one moment make.
    /// </summary>
    /// <param name="name">
    /// The field's name.
    /// </param>
    /// <returns>
    /// The field.
    /// </returns>
    private static FieldInfo PrivateField(string name) =>
        typeof(MqttWireConnection).GetField(name, BindingFlags.Instance | BindingFlags.NonPublic).ShouldNotBeNull();

    /// <summary>
    /// Holds a connection's writes and sends it a message with an empty payload, which becomes the write held, so
    /// that what is sent to it next waits, and counts in the server's total; the plug itself, being written, does not.
    /// </summary>
    /// <param name="connection">
    /// The connection.
    /// </param>
    private static void Plug(TestConnection connection)
    {
        connection.Link.HoldWrites();
        Send(connection, 0).ShouldBe(MqttSendResult.Taken);
    }

    /// <summary>
    /// Sends a message of zeros to <see cref="ServerHarness.Topic"/> at QoS 0.
    /// </summary>
    /// <param name="connection">
    /// The connection to send to.
    /// </param>
    /// <param name="payloadLength">
    /// The payload's length.
    /// </param>
    /// <returns>
    /// What <c>TrySend</c> answered.
    /// </returns>
    private static MqttSendResult Send(TestConnection connection, int payloadLength) =>
        connection.Connection.ShouldNotBeNull().TrySend(ServerHarness.Topic, new byte[payloadLength],
            MqttQoS.AtMostOnce);
}
