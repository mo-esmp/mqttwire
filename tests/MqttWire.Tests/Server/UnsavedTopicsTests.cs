using System.Runtime.CompilerServices;
using System.Text;
using Microsoft.Extensions.Time.Testing;
using MqttWire.Server;
using MqttWire.Server.Internal;

namespace MqttWire.Tests.Server;

/// <summary>
/// Tests of <see cref="UnsavedTopics"/>, the table of the topics that differ from the storage (design 5.3 and 5.4),
/// over the table alone: messages made by hand, rounds taken and completed by the test, one thread.
/// </summary>
public sealed class UnsavedTopicsTests
{
    /// <summary>
    /// The clock of the tests, at 2026-12-21T10:00:00Z.
    /// </summary>
    private readonly FakeTimeProvider _time = new(new DateTimeOffset(2026, 12, 21, 10, 0, 0, TimeSpan.Zero));

    /// <summary>
    /// The table.
    /// </summary>
    private readonly UnsavedTopics _table = new();

    /// <summary>
    /// The changes of the last round.
    /// </summary>
    private readonly List<MqttRetainedChange> _changes = [];

    /// <summary>
    /// The messages the last round found expired.
    /// </summary>
    private readonly List<RetainedMessage> _expired = [];

    /// <summary>
    /// Proves that a slot takes 32 bytes: the topic, the message, two links, the state and the count of failures.
    /// </summary>
    [Fact]
    public void UnsavedTopic_Is32Bytes()
    {
        // Arrange
        int expected = 32;

        // Act
        int size = Unsafe.SizeOf<UnsavedTopic>();

        // Assert
        size.ShouldBe(expected);
    }

    /// <summary>
    /// Proves that the number of the message's slot sits in the padding of the message: it allocates 72 bytes, as
    /// it did without it.
    /// </summary>
    [Fact]
    public void RetainedMessage_WithTheSlotNumber_IsStill72Bytes()
    {
        // Arrange
        MqttTopic topic = MqttTopic.Create("a");
        byte[] payload = [1];
        _ = new RetainedMessage(topic, payload, MqttQoS.AtMostOnce, null, RetainedMessage.Never, default);
        long before = GC.GetAllocatedBytesForCurrentThread();

        // Act
        RetainedMessage message = new(topic, payload, MqttQoS.AtMostOnce, null, RetainedMessage.Never, default);
        long allocated = GC.GetAllocatedBytesForCurrentThread() - before;

        // Assert
        message.UnsavedSlot.ShouldBe(0);
        allocated.ShouldBe(72);
    }

    /// <summary>
    /// Proves that a topic changed many times while it waits is one slot, written once with its last message.
    /// </summary>
    [Fact]
    public void MarkStored_TopicChangedManyTimes_IsOneSlotWithTheLastMessage()
    {
        // Arrange
        RetainedMessage? last = null;

        // Act
        for (int i = 1; i <= 5; i++)
        {
            RetainedMessage next = Message("a", (byte)i);
            _table.MarkStored(last, next);
            last = next;
        }

        TakeRound();

        // Assert
        _table.Count.ShouldBe(1);
        Describe().ShouldBe("a=5");
    }

    /// <summary>
    /// Proves that a message no round took leaves nothing behind when it is cleared: the storage never had it.
    /// </summary>
    [Fact]
    public void MarkTakenOut_MessageNoRoundHad_LeavesNothing()
    {
        // Arrange
        RetainedMessage message = Message("a", 1);
        _table.MarkStored(null, message);

        // Act
        _table.MarkTakenOut(message);

        // Assert
        _table.Count.ShouldBe(0);
        message.UnsavedSlot.ShouldBe(0);
        TakeRound();
        _changes.ShouldBeEmpty();
    }

    /// <summary>
    /// Proves that a message that left the table saved waits as a removal when it is cleared.
    /// </summary>
    [Fact]
    public void MarkTakenOut_MessageThatWasSaved_WaitsAsARemoval()
    {
        // Arrange
        RetainedMessage message = Save(Message("a", 1));

        // Act
        _table.MarkTakenOut(message);
        TakeRound();

        // Assert
        Describe().ShouldBe("a=-");
    }

    /// <summary>
    /// Proves that a round takes the removals first and fills up with messages, 256 together.
    /// </summary>
    [Fact]
    public void TakeRound_RemovalsAndMessages_TakesRemovalsFirstUpTo256()
    {
        // Arrange
        List<RetainedMessage> saved = SaveMany("r", 100);
        for (int i = 0; i < 200; i++)
        {
            _table.MarkStored(null, Message($"m{i}", 1));
        }

        saved.ForEach(_table.MarkTakenOut);

        // Act
        TakeRound();

        // Assert
        _changes.Count.ShouldBe(256);
        _changes.Take(100).ShouldAllBe(static change => change.Record == null);
        _changes.Skip(100).ShouldAllBe(static change => change.Record != null);
        Topic(_changes[100]).ShouldBe("m0");
    }

    /// <summary>
    /// Proves that no message is written while 256 topics wait to be removed, those held back included, and that a
    /// round then has nothing it can take.
    /// </summary>
    [Fact]
    public void TakeRound_256RemovalsWaitOrAreHeldBack_TakesNoMessage()
    {
        // Arrange: 255 removals that wait, and one held back.
        _table.MarkTakenOut(Save(Message("held", 1)));
        TakeRound();
        _table.CompleteRound(succeeded: false).ShouldBeTrue();
        SaveMany("r", 255).ForEach(_table.MarkTakenOut);
        _table.MarkStored(null, Message("m", 1));

        // Act
        bool canTake = _table.HasWaiting;
        TakeRound();
        int firstCount = _changes.Count;
        int firstMessages = _changes.Count(static change => change.Record != null);
        _table.CompleteRound(succeeded: true);
        bool canTakeAfter = _table.HasWaiting;
        TakeRound();

        // Assert
        canTake.ShouldBeTrue();
        firstCount.ShouldBe(255);
        firstMessages.ShouldBe(0);
        _changes.ShouldHaveSingleItem();
        Topic(_changes[0]).ShouldBe("m");
        canTakeAfter.ShouldBeTrue();
    }

    /// <summary>
    /// Proves that the round is empty and the table has nothing to take while the only messages are kept back by
    /// 256 removals held back, so that a writer does not spin.
    /// </summary>
    [Fact]
    public void HasWaiting_OnlyMessagesBehind256HeldBackRemovals_IsFalse()
    {
        // Arrange
        for (int i = 0; i < 256; i++)
        {
            _table.MarkTakenOut(Save(Message($"r{i}", 1)));
            TakeRound();
            _table.CompleteRound(succeeded: false);
        }

        _table.MarkStored(null, Message("m", 1));

        // Act
        bool canTake = _table.HasWaiting;
        TakeRound();

        // Assert
        canTake.ShouldBeFalse();
        _changes.ShouldBeEmpty();
        _table.HasHeldBack.ShouldBeTrue();
    }

    /// <summary>
    /// Proves that a topic that changes again while it waits keeps its place in the line.
    /// </summary>
    [Fact]
    public void TakeRound_TopicChangedWhileItWaits_KeepsItsPlace()
    {
        // Arrange
        RetainedMessage a = Message("a", 1);
        _table.MarkStored(null, a);
        _table.MarkStored(null, Message("b", 1));

        // Act
        _table.MarkStored(a, Message("a", 2));
        TakeRound();

        // Assert
        Describe().ShouldBe("a=2,b=1");
    }

    /// <summary>
    /// Proves that a topic that changed during its own round goes to the end of the line, behind those that waited.
    /// </summary>
    [Fact]
    public void CompleteRound_TopicChangedInItsRound_GoesToTheEnd()
    {
        // Arrange
        RetainedMessage a = Message("a", 1);
        _table.MarkStored(null, a);
        TakeRound();
        _table.MarkStored(null, Message("b", 1));
        _table.MarkStored(a, Message("a", 2));

        // Act
        _table.CompleteRound(succeeded: true);
        TakeRound();

        // Assert
        Describe().ShouldBe("b=1,a=2");
    }

    /// <summary>
    /// Proves that the topics of a round that failed go to the end of the line.
    /// </summary>
    [Fact]
    public void CompleteRound_Failed_GoesToTheEnd()
    {
        // Arrange
        _table.MarkStored(null, Message("a", 1));
        _table.MarkStored(null, Message("b", 1));
        TakeRound();
        _table.MarkStored(null, Message("c", 1));

        // Act
        _table.CompleteRound(succeeded: false).ShouldBeFalse();
        TakeRound();

        // Assert
        Describe().ShouldBe("c=1,a=1,b=1");
    }

    /// <summary>
    /// Proves that a message cleared during a round that failed is written as a removal later: the round may have
    /// written it in part.
    /// </summary>
    [Fact]
    public void CompleteRound_MessageClearedDuringAFailedRound_IsWrittenAsARemoval()
    {
        // Arrange
        RetainedMessage a = Message("a", 1);
        _table.MarkStored(null, a);
        _table.MarkStored(null, Message("b", 1));
        TakeRound();
        _table.MarkTakenOut(a);

        // Act
        _table.CompleteRound(succeeded: false);
        TakeRound();

        // Assert
        Describe().ShouldBe("a=-,b=1");
    }

    /// <summary>
    /// Proves that a removal whose topic is set and cleared again during its round leaves the table when the round
    /// succeeds: the storage holds none, as the memory does.
    /// </summary>
    [Fact]
    public void CompleteRound_RemovalSetAndClearedDuringItsRound_LeavesTheTable()
    {
        // Arrange
        _table.MarkTakenOut(Save(Message("a", 1)));
        TakeRound();
        RetainedMessage again = Message("a", 2);
        _table.MarkStored(null, again);
        _table.MarkTakenOut(again);

        // Act
        _table.CompleteRound(succeeded: true);

        // Assert
        _table.Count.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a removal whose topic is retained again during its round waits with the message, which the
    /// storage does not hold yet.
    /// </summary>
    [Fact]
    public void CompleteRound_RemovalRetainedAgainDuringItsRound_WaitsWithTheMessage()
    {
        // Arrange
        _table.MarkTakenOut(Save(Message("a", 1)));
        TakeRound();
        _table.MarkStored(null, Message("a", 2));

        // Act
        _table.CompleteRound(succeeded: true);
        TakeRound();

        // Assert
        Describe().ShouldBe("a=2");
    }

    /// <summary>
    /// Proves that the rounds that hold a topic halve with each failure until it is alone, and that the ninth
    /// failure holds it back.
    /// </summary>
    [Fact]
    public void TakeRound_AfterFailures_HoldsHalfAsManyEachTime()
    {
        // Arrange
        for (int i = 0; i < 256; i++)
        {
            _table.MarkStored(null, Message($"t{i:D3}", 1));
        }

        List<int> sizes = [];
        bool heldBack = false;

        // Act: fail every round that holds the first topic, and let every other succeed.
        while (!heldBack)
        {
            TakeRound();
            bool first = _changes.Exists(static change => Topic(change) == "t000");
            if (first)
            {
                sizes.Add(_changes.Count);
            }

            heldBack = _table.CompleteRound(succeeded: !first);
        }

        // Assert
        sizes.ShouldBe([256, 128, 64, 32, 16, 8, 4, 2, 1]);
        _table.HasHeldBack.ShouldBeTrue();
    }

    /// <summary>
    /// Proves that a round stops before a topic that would make it larger than the failures of a topic in it allow.
    /// </summary>
    [Fact]
    public void TakeRound_TopicsWithAndWithoutFailures_StopsBeforeTheOneThatWouldBreakTheSize()
    {
        // Arrange: two topics that failed twice together (a round of at most 64), behind 100 that never failed.
        _table.MarkStored(null, Message("f0", 1));
        _table.MarkStored(null, Message("f1", 1));
        TakeRound();
        _table.CompleteRound(succeeded: false);
        TakeRound();
        _table.CompleteRound(succeeded: false);
        for (int i = 0; i < 100; i++)
        {
            _table.MarkStored(null, Message($"n{i}", 1));
        }

        // Act
        TakeRound();

        // Assert
        _changes.Count.ShouldBe(64);
        Topic(_changes[0]).ShouldBe("f0");
    }

    /// <summary>
    /// Proves that a topic whose round fails with nothing else in it is held back and leaves the two lines.
    /// </summary>
    [Fact]
    public void CompleteRound_OnlyTopicFails_IsHeldBackAndLeavesTheLines()
    {
        // Arrange
        _table.MarkStored(null, Message("a", 1));
        TakeRound();

        // Act
        bool heldBack = _table.CompleteRound(succeeded: false);

        // Assert
        heldBack.ShouldBeTrue();
        _table.HasHeldBack.ShouldBeTrue();
        _table.HasWaiting.ShouldBeFalse();
        _table.Count.ShouldBe(1);
        TakeRound();
        _changes.ShouldBeEmpty();
    }

    /// <summary>
    /// Proves that a topic held back is tried alone, and leaves the table when the try succeeds.
    /// </summary>
    [Fact]
    public void TakeHeldBack_Succeeds_LeavesTheTableWithNoFailures()
    {
        // Arrange
        _table.MarkStored(null, Message("a", 1));
        TakeRound();
        _table.CompleteRound(succeeded: false);

        // Act
        TakeHeldBack();
        string tried = Describe();
        bool heldAgain = _table.CompleteRound(succeeded: true);

        // Assert
        tried.ShouldBe("a=1");
        heldAgain.ShouldBeFalse();
        _table.Count.ShouldBe(0);
        _table.HasHeldBack.ShouldBeFalse();
    }

    /// <summary>
    /// Proves that a topic held back stays held back when it changes, and is tried with the message the memory
    /// holds then; a try that fails leaves it held back and reports no new one.
    /// </summary>
    [Fact]
    public void MarkStored_TopicHeldBack_StaysHeldBackWithTheNewMessage()
    {
        // Arrange
        RetainedMessage first = Message("a", 1);
        _table.MarkStored(null, first);
        TakeRound();
        _table.CompleteRound(succeeded: false);

        // Act
        _table.MarkStored(first, Message("a", 2));
        bool waiting = _table.HasWaiting;
        TakeHeldBack();
        string tried = Describe();
        bool newlyHeld = _table.CompleteRound(succeeded: false);

        // Assert
        waiting.ShouldBeFalse();
        tried.ShouldBe("a=2");
        newlyHeld.ShouldBeFalse();
        _table.HasHeldBack.ShouldBeTrue();
    }

    /// <summary>
    /// Proves that a message held back is not tried while 256 removals are outstanding: the try takes a removal held
    /// back after it, and the message once the removals are fewer.
    /// </summary>
    [Fact]
    public void TakeHeldBack_MessageWhile256RemovalsWait_TakesTheRemovalHeldBackAfterIt()
    {
        // Arrange: a message held back, then a removal held back, then 255 removals that wait.
        _table.MarkStored(null, Message("m", 1));
        TakeRound();
        _table.CompleteRound(succeeded: false);
        _table.MarkTakenOut(Save(Message("r", 1)));
        TakeRound();
        _table.CompleteRound(succeeded: false);
        SaveMany("w", 255).ForEach(_table.MarkTakenOut);

        // Act
        TakeHeldBack();
        string first = Describe();
        _table.CompleteRound(succeeded: true);
        TakeHeldBack();
        string second = Describe();

        // Assert
        first.ShouldBe("r=-");
        second.ShouldBe("m=1");
    }

    /// <summary>
    /// Proves that a removal held back is tried before the messages held back, however many there are ahead of it,
    /// and that the messages keep their order.
    /// </summary>
    [Fact]
    public void TakeHeldBack_RemovalHeldBehindMoreThan256Messages_IsTakenFirst()
    {
        // Arrange: 300 messages held back, then a removal held back behind them.
        for (int i = 0; i < 300; i++)
        {
            HoldBack(Message($"m{i}", 1));
        }

        _table.MarkTakenOut(Save(Message("r", 1)));
        TakeRound();
        _table.CompleteRound(succeeded: false);

        // Act
        TakeHeldBack();
        string first = Describe();
        _table.CompleteRound(succeeded: true);
        TakeHeldBack();
        string second = Describe();

        // Assert
        first.ShouldBe("r=-");
        second.ShouldBe("m0=1");
    }

    /// <summary>
    /// Proves that a message held back that is taken out of the memory is tried as a removal, before the messages
    /// held back ahead of it.
    /// </summary>
    [Fact]
    public void MarkTakenOut_MessageHeldBack_IsTriedAsARemovalFirst()
    {
        // Arrange
        HoldBack(Message("m1", 1));
        RetainedMessage second = HoldBack(Message("m2", 2));

        // Act
        _table.MarkTakenOut(second);
        TakeHeldBack();

        // Assert
        Describe().ShouldBe("m2=-");
    }

    /// <summary>
    /// Proves that a removal held back that is set again is a message held back from then on: while 256 removals are
    /// outstanding it is not tried.
    /// </summary>
    [Fact]
    public void MarkStored_RemovalHeldBack_IsAMessageThatWaitsFor256Removals()
    {
        // Arrange: a removal held back, and 256 removals that wait.
        _table.MarkTakenOut(Save(Message("r", 1)));
        TakeRound();
        _table.CompleteRound(succeeded: false);
        SaveMany("w", 256).ForEach(_table.MarkTakenOut);

        // Act
        _table.MarkStored(null, Message("r", 2));
        bool canTake = _table.CanTakeHeldBack;
        TakeHeldBack();

        // Assert
        canTake.ShouldBeFalse();
        _changes.ShouldBeEmpty();
        _table.HasHeldBack.ShouldBeTrue();
    }

    /// <summary>
    /// Proves that a message past its lifetime is written as a removal when the storage may hold it, and leaves no
    /// trace when it never had it; both are handed back to be taken out of the memory.
    /// </summary>
    [Fact]
    public void TakeRound_MessagePastItsLifetime_IsARemovalWhenItWasSavedAndNothingWhenNot()
    {
        // Arrange
        RetainedMessage saved = Save(Message("saved", 1));
        RetainedMessage savedAgain = Message("saved", 2, TimeSpan.FromSeconds(10));
        _table.MarkStored(saved, savedAgain);
        RetainedMessage unsaved = Message("unsaved", 1, TimeSpan.FromSeconds(10));
        _table.MarkStored(null, unsaved);
        _time.Advance(TimeSpan.FromSeconds(10));

        // Act
        TakeRound();

        // Assert
        Describe().ShouldBe("saved=-");
        _expired.ShouldBe([savedAgain, unsaved]);
        savedAgain.UnsavedSlot.ShouldBe(0);
        unsaved.UnsavedSlot.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a round looks at no more than 256 topics, those it has nothing to write for included: 512
    /// messages that expired unsaved and one that did not are two empty rounds and a third with the last.
    /// </summary>
    [Fact]
    public void TakeRound_512ExpiredUnsavedMessagesThenOne_LooksAt256EachTimeAndTakesTheLastInTheThird()
    {
        // Arrange
        for (int i = 0; i < 512; i++)
        {
            _table.MarkStored(null, Message($"e{i}", 1, TimeSpan.FromSeconds(1)));
        }

        _table.MarkStored(null, Message("last", 1));
        _time.Advance(TimeSpan.FromSeconds(1));

        // Act
        TakeRound();
        int firstChanges = _changes.Count;
        int firstExpired = _expired.Count;
        TakeRound();
        int secondChanges = _changes.Count;
        int secondExpired = _expired.Count;
        TakeRound();

        // Assert
        firstChanges.ShouldBe(0);
        firstExpired.ShouldBe(256);
        secondChanges.ShouldBe(0);
        secondExpired.ShouldBe(256);
        Describe().ShouldBe("last=1");
    }

    /// <summary>
    /// Proves that a message with a lifetime is written with the wall clock's moment it ends.
    /// </summary>
    [Fact]
    public void TakeRound_MessageWithALifetime_HasTheWallClockEndOfIt()
    {
        // Arrange
        _table.MarkStored(null, Message("a", 1, TimeSpan.FromSeconds(90)));
        _time.Advance(TimeSpan.FromSeconds(30));

        // Act
        TakeRound();

        // Assert
        _changes[0].Record!.Value.ExpiresAt.ShouldBe(new DateTimeOffset(2026, 12, 21, 10, 1, 30, TimeSpan.Zero));
    }

    /// <summary>
    /// Proves that the table gives its slots up when it is released, and the messages their slot numbers.
    /// </summary>
    [Fact]
    public void Release_AfterManyTopics_FreesTheArray()
    {
        // Arrange
        List<RetainedMessage> messages = [];
        for (int i = 0; i < 2_000; i++)
        {
            RetainedMessage message = Message($"t{i}", 1);
            messages.Add(message);
            _table.MarkStored(null, message);
        }

        // Act
        _table.Release();

        // Assert
        _table.Count.ShouldBe(0);
        _table.Capacity.ShouldBe(0);
        messages.ShouldAllBe(static message => message.UnsavedSlot == 0);
    }

    /// <summary>
    /// Proves that the array is let go once the table has emptied past 1,024 slots, and kept below that.
    /// </summary>
    [Fact]
    public void CompleteRound_LastSlotFreedPast1024_LetsTheArrayGo()
    {
        // Arrange
        for (int i = 0; i < 1_100; i++)
        {
            _table.MarkStored(null, Message($"t{i}", 1));
        }

        int capacity = _table.Capacity;

        // Act
        while (_table.HasWaiting)
        {
            TakeRound();
            _table.CompleteRound(succeeded: true);
        }

        // Assert
        capacity.ShouldBeGreaterThan(1_024);
        _table.Count.ShouldBe(0);
        _table.Capacity.ShouldBe(0);
    }

    /// <summary>
    /// Makes a message as the router keeps it.
    /// </summary>
    /// <param name="topic">
    /// The topic.
    /// </param>
    /// <param name="payload">
    /// The one byte of the payload.
    /// </param>
    /// <param name="lifetime">
    /// The lifetime, counted from the clock's now; <see langword="null"/> for none.
    /// </param>
    /// <returns>
    /// The message.
    /// </returns>
    private RetainedMessage Message(string topic, byte payload, TimeSpan? lifetime = null)
    {
        long expiresAt = lifetime is { } span
            ? _time.GetTimestamp() + (long)(span.TotalSeconds * _time.TimestampFrequency)
            : RetainedMessage.Never;
        return new RetainedMessage(MqttTopic.Create(topic), [payload], MqttQoS.AtMostOnce, lifetime, expiresAt,
            default);
    }

    /// <summary>
    /// Marks a message and saves it in a round of its own, so that it leaves the table saved.
    /// </summary>
    /// <param name="message">
    /// The message, which no other topic of the table waits beside.
    /// </param>
    /// <returns>
    /// The message.
    /// </returns>
    private RetainedMessage Save(RetainedMessage message)
    {
        _table.MarkStored(null, message);
        TakeRound();
        _table.CompleteRound(succeeded: true);
        message.UnsavedSlot.ShouldBe(0);
        return message;
    }

    /// <summary>
    /// Marks messages for topics with a prefix and saves them all in rounds of their own, so that they left the
    /// table saved.
    /// </summary>
    /// <param name="prefix">
    /// The prefix of the topics, followed by a number.
    /// </param>
    /// <param name="count">
    /// How many.
    /// </param>
    /// <returns>
    /// The messages.
    /// </returns>
    private List<RetainedMessage> SaveMany(string prefix, int count)
    {
        List<RetainedMessage> messages = [];
        for (int i = 0; i < count; i++)
        {
            messages.Add(Save(Message($"{prefix}{i}", 1)));
        }

        return messages;
    }

    /// <summary>
    /// Marks a message and fails a round of it alone, so that it is held back.
    /// </summary>
    /// <param name="message">
    /// The message, which no other topic of the table waits beside.
    /// </param>
    /// <returns>
    /// The message.
    /// </returns>
    private RetainedMessage HoldBack(RetainedMessage message)
    {
        _table.MarkStored(null, message);
        TakeRound();
        _table.CompleteRound(succeeded: false).ShouldBeTrue();
        return message;
    }

    /// <summary>
    /// Takes a round into the lists, cleared first.
    /// </summary>
    private void TakeRound()
    {
        _changes.Clear();
        _expired.Clear();
        _table.TakeRound(_changes, _time, _expired);
    }

    /// <summary>
    /// Takes the try of a topic held back into the lists, cleared first.
    /// </summary>
    private void TakeHeldBack()
    {
        _changes.Clear();
        _expired.Clear();
        _table.TakeHeldBack(_changes, _time, _expired);
    }

    /// <summary>
    /// Gets the topic of a change.
    /// </summary>
    /// <param name="change">
    /// The change.
    /// </param>
    /// <returns>
    /// The topic as a string.
    /// </returns>
    private static string Topic(MqttRetainedChange change) => Encoding.UTF8.GetString(change.Topic.Utf8);

    /// <summary>
    /// Describes the changes of the last round in their order: the topic and the payload's byte, or "-" for a
    /// removal.
    /// </summary>
    /// <returns>
    /// The description, such as "a=1,b=-".
    /// </returns>
    private string Describe() => string.Join(',', _changes.Select(static change =>
        $"{Topic(change)}={(change.Record is { } record ? record.Payload.Span[0].ToString(System.Globalization.CultureInfo.InvariantCulture) : "-")}"));
}
