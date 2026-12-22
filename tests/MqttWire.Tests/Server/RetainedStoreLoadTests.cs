using Microsoft.Extensions.Time.Testing;
using MqttWire.Codec;
using MqttWire.Server;
using MqttWire.Server.Internal;
using MqttWire.Tests.Codec;

namespace MqttWire.Tests.Server;

/// <summary>
/// Tests of loading a router's retained messages from its store (the design of the store, 5.2 and 5.5): what a load
/// keeps, what it refuses, what it leaves behind when it fails, the limits it is held to, and that a retain before it
/// throws.
/// </summary>
public sealed class RetainedStoreLoadTests
{
    /// <summary>
    /// The moment the clock of the tests starts at.
    /// </summary>
    private static readonly DateTimeOffset s_start = new(2026, 12, 21, 10, 0, 0, TimeSpan.Zero);

    /// <summary>
    /// The clock of the router.
    /// </summary>
    private readonly FakeTimeProvider _clock = new(s_start);

    /// <summary>
    /// The store.
    /// </summary>
    private readonly RecordingStore _store = new();

    /// <summary>
    /// The ways a load can fail in the middle, for
    /// <see cref="LoadRetainedAsync_ExpiredRecordThenAFaultOrACancellation_LeavesNothingAndASecondLoadSucceeds"/>.
    /// </summary>
    public static TheoryData<string> Failures => ["fault", "cancellation", "dispose"];

    /// <summary>
    /// The records a router could not have written.
    /// </summary>
    public static TheoryData<string> Unwritable => ["default record", "topic twice", "$share/g/a"];

    /// <summary>
    /// Proves that a loaded message is sent to a subscriber as it was stored: its payload, its properties, and what
    /// is left of its lifetime on the router's clock, 20 of 60 seconds after 40 have gone by; and that it keeps its
    /// QoS.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task LoadRetainedAsync_StoreWithRecords_SendsASubscriberEachAsItWasStored()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        TestConnection link = harness.Connect("c1");
        MqttMessageProperties properties = MqttMessageProperties.Create(new MqttPublishProperties
        {
            ContentType = "text",
        });
        _store.Put(new MqttRetainedRecord(MqttTopic.Create("a/b"), "hi"u8.ToArray(), MqttQoS.AtLeastOnce,
            s_start.AddSeconds(60), properties));
        MqttTopicRouter router = Router();

        // Act
        int kept = await router.LoadRetainedAsync().Within("the load");
        _clock.Advance(TimeSpan.FromSeconds(40));
        router.Subscribe(link.Connection.ShouldNotBeNull(), "a/b", new MqttSubscribeOptions(MqttQoS.AtMostOnce));

        // Assert
        kept.ShouldBe(1);
        link.TakeWritten().ShouldBe(Hex.Parse(
            "31 14 00 03 61 2F 62 0C 02 00 00 00 14 03 00 04 74 65 78 74 68 69"));
        router.SnapshotRetained().ShouldHaveSingleItem().QoS.ShouldBe(MqttQoS.AtLeastOnce);
    }

    /// <summary>
    /// Proves that a load that fails or is canceled after it read an expired record leaves nothing behind: no
    /// message, no removal waiting, no save; and that a second load succeeds.
    /// </summary>
    /// <param name="failure">
    /// How the load fails: its enumerator throws, its token is canceled, or its enumerator throws when it is
    /// disposed.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [MemberData(nameof(Failures))]
    public async Task LoadRetainedAsync_ExpiredRecordThenAFaultOrACancellation_LeavesNothingAndASecondLoadSucceeds(
        string failure)
    {
        // Arrange
        _store.LoadOverride = [Make("old", 1, s_start.AddSeconds(-1)), Make("live", 2)];
        MqttTopicRouter router = Router();
        using CancellationTokenSource cancel = new();
        if (failure == "fault")
        {
            _store.LoadFault = new IOException("The storage could not be read.");
        }
        else if (failure == "cancellation")
        {
            _store.LoadPause = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        }
        else
        {
            _store.ThrowOnDispose = true;
        }

        // Act
        Task<int> load = router.LoadRetainedAsync(cancel.Token);
        await cancel.CancelAsync();
        Exception? exception = await Record.ExceptionAsync(() => load.Within("the failed load"));
        int callsOfTheFailedLoad = _store.SaveCalls;
        int unsavedAfterIt = router.UnsavedRetainedChanges;
        _store.LoadFault = null;
        _store.LoadPause = null;
        _store.ThrowOnDispose = false;
        using IDisposable hold = _store.Hold();
        int kept = await router.LoadRetainedAsync().Within("the second load");

        // Assert
        exception.ShouldNotBeNull();
        if (failure == "cancellation")
        {
            exception.ShouldBeAssignableTo<OperationCanceledException>();
        }

        callsOfTheFailedLoad.ShouldBe(0);
        unsavedAfterIt.ShouldBe(0);
        kept.ShouldBe(1);
        router.RetainedCount.ShouldBe(1);
        router.UnsavedRetainedChanges.ShouldBe(1);
    }

    /// <summary>
    /// Proves that a record whose lifetime has passed is not kept, and waits to be removed from the storage.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task LoadRetainedAsync_ExpiredRecord_IsNotKeptAndWaitsToBeRemoved()
    {
        // Arrange
        _store.Put(Make("old", 1, s_start));
        MqttTopicRouter router = Router();
        using IDisposable hold = _store.Hold();

        // Act
        int kept = await router.LoadRetainedAsync().Within("the load");

        // Assert
        kept.ShouldBe(0);
        router.RetainedCount.ShouldBe(0);
        router.UnsavedRetainedChanges.ShouldBe(1);
    }

    /// <summary>
    /// Proves that a load reads up to 256 records past <see cref="MqttTopicRouterOptions.MaxRetainedMessages"/>,
    /// expired ones included, and fails at one more with a message that names the limit, its value and the number
    /// read; that it then saves nothing and leaves the store as it was (the saves are held, so that a removal of a
    /// load that succeeded does not change it either); and that a router with a raised limit loads the same store.
    /// </summary>
    /// <param name="records">
    /// The records in the store.
    /// </param>
    /// <param name="expired">
    /// Whether every record has expired.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [InlineData(259, false)]
    [InlineData(260, false)]
    [InlineData(261, false)]
    [InlineData(260, true)]
    [InlineData(261, true)]
    public async Task LoadRetainedAsync_AtAndPastTheAllowance_LoadsOrFailsAndNamesTheLimit(int records, bool expired)
    {
        // Arrange
        for (int i = 0; i < records; i++)
        {
            _store.Put(Make($"t{i}", 1, expired ? s_start : null));
        }

        MqttTopicRouter router = Router(new MqttTopicRouterOptions { MaxRetainedMessages = 4 });
        using IDisposable hold = _store.Hold();

        // Act
        Exception? exception = await Record.ExceptionAsync(() => router.LoadRetainedAsync().Within("the load"));
        int callsOfTheFirst = _store.SaveCalls;
        int recordsAfterTheFirst = _store.Records.Count;
        MqttTopicRouter raised = Router(new MqttTopicRouterOptions { MaxRetainedMessages = 10 });
        int keptByRaised = await raised.LoadRetainedAsync().Within("the load with a raised limit");

        // Assert
        if (records <= 260)
        {
            exception.ShouldBeNull();
            router.RetainedCount.ShouldBe(expired ? 0 : records);
        }
        else
        {
            exception.ShouldBeOfType<InvalidOperationException>().Message
                .ShouldContain("MaxRetainedMessages", Case.Sensitive);
            exception.Message.ShouldContain(" 4", Case.Sensitive);
            exception.Message.ShouldContain("261", Case.Sensitive);
            router.RetainedCount.ShouldBe(0);
            router.UnsavedRetainedChanges.ShouldBe(0);
            callsOfTheFirst.ShouldBe(0);
        }

        recordsAfterTheFirst.ShouldBe(records);
        keptByRaised.ShouldBe(expired ? 0 : records);
    }

    /// <summary>
    /// Proves that a load reads up to twice <see cref="MqttTopicRouterOptions.MaxRetainedBytes"/>, and fails at one
    /// byte more with a message that names the limit, its value and the bytes read.
    /// </summary>
    /// <param name="oneMore">
    /// Whether the last record has one byte more than the allowance takes.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task LoadRetainedAsync_AtAndPastTheBytes_LoadsOrFailsAndNamesTheLimit(bool oneMore)
    {
        // Arrange: 20 records of 3 bytes of topic and 7 of payload, 200 bytes, with a limit of 100.
        for (int i = 0; i < 20; i++)
        {
            int length = i == 19 && oneMore ? 8 : 7;
            _store.Put(new MqttRetainedRecord(MqttTopic.Create($"t{i:D2}"), new byte[length], MqttQoS.AtMostOnce));
        }

        MqttTopicRouter router = Router(new MqttTopicRouterOptions { MaxRetainedBytes = 100 });

        // Act
        Exception? exception = await Record.ExceptionAsync(() => router.LoadRetainedAsync().Within("the load"));

        // Assert
        if (!oneMore)
        {
            exception.ShouldBeNull();
            router.RetainedBytes.ShouldBe(200);
            return;
        }

        exception.ShouldBeOfType<InvalidOperationException>().Message
            .ShouldContain("MaxRetainedBytes", Case.Sensitive);
        exception.Message.ShouldContain("100", Case.Sensitive);
        exception.Message.ShouldContain("201", Case.Sensitive);
        router.RetainedCount.ShouldBe(0);
        _store.SaveCalls.ShouldBe(0);
    }

    /// <summary>
    /// Proves that the largest limits an option holds cannot make the sums of a load overflow.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task LoadRetainedAsync_LimitsAtTheLargestValues_DoNotOverflow()
    {
        // Arrange
        for (int i = 0; i < 3; i++)
        {
            _store.Put(Make($"t{i}", 1));
        }

        MqttTopicRouter router = Router(new MqttTopicRouterOptions
        {
            MaxRetainedMessages = int.MaxValue,
            MaxRetainedBytes = long.MaxValue,
        });

        // Act
        int kept = await router.LoadRetainedAsync().Within("the load");

        // Assert
        kept.ShouldBe(3);
    }

    /// <summary>
    /// Proves that a router that keeps no message loads none: a record that has not expired fails the load, names
    /// the limit and its value, and leaves the store as it is.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task LoadRetainedAsync_LimitOfZero_FailsForALiveRecord()
    {
        // Arrange
        _store.Put(Make("live", 1));
        MqttTopicRouter router = Router(new MqttTopicRouterOptions { MaxRetainedMessages = 0 });

        // Act
        Exception? exception = await Record.ExceptionAsync(() => router.LoadRetainedAsync().Within("the load"));

        // Assert
        exception.ShouldBeOfType<InvalidOperationException>().Message
            .ShouldContain("MaxRetainedMessages", Case.Sensitive);
        exception.Message.ShouldContain(" 0", Case.Sensitive);
        router.RetainedCount.ShouldBe(0);
        _store.Records.Count.ShouldBe(1);
        _store.SaveCalls.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a router that keeps no message still loads a store of expired records, and removes them.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task LoadRetainedAsync_LimitOfZero_RemovesAnExpiredRecord()
    {
        // Arrange
        _store.Put(Make("old", 1, s_start));
        MqttTopicRouter router = Router(new MqttTopicRouterOptions { MaxRetainedMessages = 0 });
        using IDisposable hold = _store.Hold();

        // Act
        int kept = await router.LoadRetainedAsync().Within("the load");

        // Assert
        kept.ShouldBe(0);
        router.UnsavedRetainedChanges.ShouldBe(1);
    }

    /// <summary>
    /// Proves that a router that loaded more messages than its limit takes no new topic, and takes a replacement,
    /// a larger one too, while the bytes allow it.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task LoadRetainedAsync_MoreThanTheNumber_IsFullForANewTopicAndTakesALargerReplacement()
    {
        // Arrange
        for (int i = 0; i < 3; i++)
        {
            _store.Put(Make($"t{i}", 1));
        }

        MqttTopicRouter router = Router(new MqttTopicRouterOptions { MaxRetainedMessages = 2 });
        await router.LoadRetainedAsync().Within("the load");

        // Act
        MqttRetainResult newTopic = router.Retain(new MqttPublish("new"u8, [1], MqttQoS.AtMostOnce, retain: true));
        MqttRetainResult larger = router.Retain(new MqttPublish("t0"u8, [1, 2, 3], MqttQoS.AtMostOnce, retain: true));

        // Assert
        newTopic.ShouldBe(MqttRetainResult.Full);
        larger.ShouldBe(MqttRetainResult.Stored);
        router.RetainedCount.ShouldBe(3);
    }

    /// <summary>
    /// Proves that a router that loaded more bytes than its limit takes a replacement that is no larger than the
    /// message it replaces, and nothing that adds bytes.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task LoadRetainedAsync_MoreThanTheBytes_TakesOnlyAReplacementThatIsNoLarger()
    {
        // Arrange: two records of 8 bytes, 16 with a limit of 10.
        _store.Put(new MqttRetainedRecord(MqttTopic.Create("t0"), new byte[6], MqttQoS.AtMostOnce));
        _store.Put(new MqttRetainedRecord(MqttTopic.Create("t1"), new byte[6], MqttQoS.AtMostOnce));
        MqttTopicRouter router = Router(new MqttTopicRouterOptions { MaxRetainedBytes = 10 });
        await router.LoadRetainedAsync().Within("the load");

        // Act
        MqttRetainResult larger = router.Retain(new MqttPublish("t0"u8, new byte[7], MqttQoS.AtMostOnce, retain: true));
        MqttRetainResult same = router.Retain(new MqttPublish("t0"u8, [1, 1, 1, 1, 1, 1], MqttQoS.AtMostOnce,
            retain: true));
        MqttRetainResult smaller = router.Retain(new MqttPublish("t1"u8, [1], MqttQoS.AtMostOnce, retain: true));
        MqttRetainResult newTopic = router.Retain(new MqttPublish("n"u8, [1], MqttQoS.AtMostOnce, retain: true));

        // Assert
        larger.ShouldBe(MqttRetainResult.Full);
        same.ShouldBe(MqttRetainResult.Stored);
        smaller.ShouldBe(MqttRetainResult.Stored);
        newTopic.ShouldBe(MqttRetainResult.Full);
        router.RetainedBytes.ShouldBe(8 + 3);
    }

    /// <summary>
    /// Proves that a record the router could not have written fails the load with an exception that names it: the
    /// default record, a topic given twice, and a shared subscription's topic.
    /// </summary>
    /// <param name="record">
    /// The record, named.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [MemberData(nameof(Unwritable))]
    public async Task LoadRetainedAsync_RecordTheRouterCouldNotHaveWritten_FailsAndNamesTheTopic(string record)
    {
        // Arrange
        _store.LoadOverride = record switch
        {
            "default record" => [Make("a", 1), default],
            "topic twice" => [Make("a", 1), Make("b", 1), Make("a", 2)],
            _ => [Make("a", 1), Make(record, 1)],
        };
        MqttTopicRouter router = Router();

        // Act
        Exception? exception = await Record.ExceptionAsync(() => router.LoadRetainedAsync().Within("the load"));

        // Assert
        exception.ShouldBeOfType<InvalidDataException>();
        if (record != "default record")
        {
            exception.Message.ShouldContain(record == "topic twice" ? "'a'" : $"'{record}'", Case.Sensitive);
        }

        router.RetainedCount.ShouldBe(0);
    }

    /// <summary>
    /// Proves that the edges of a moment cannot overflow: the largest is kept with the longest lifetime a message
    /// has, the smallest has expired, and a moment with an offset is compared as the moment it is.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task LoadRetainedAsync_ExpiresAtAtTheEdges_NeverOverflows()
    {
        // Arrange
        _store.LoadOverride =
        [
            Make("max", 1, DateTimeOffset.MaxValue),
            Make("min", 1, DateTimeOffset.MinValue),
            Make("offset", 1, new DateTimeOffset(2026, 12, 21, 12, 1, 0, TimeSpan.FromHours(2))),
        ];
        MqttTopicRouter router = Router();
        using IDisposable hold = _store.Hold();

        // Act
        int kept = await router.LoadRetainedAsync().Within("the load");

        // Assert
        kept.ShouldBe(2);
        RetainedMessage[] messages = router.SnapshotRetained();
        Array.Find(messages, static message => message.Topic.Utf8.SequenceEqual("max"u8))!.Lifetime
            .ShouldBe(Lifetimes.Longest);
        Array.Find(messages, static message => message.Topic.Utf8.SequenceEqual("offset"u8))!.Lifetime
            .ShouldBe(TimeSpan.FromMinutes(1));
        router.UnsavedRetainedChanges.ShouldBe(1);
    }

    /// <summary>
    /// Proves that a load copies the payloads it keeps: a store that reuses its buffer for each record changes none
    /// of them.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task LoadRetainedAsync_PayloadTheStoreReuses_IsCopied()
    {
        // Arrange
        _store.LoadOverride = [Make("a", 1), Make("b", 2)];
        _store.LoadReusesBuffer = true;
        MqttTopicRouter router = Router();

        // Act
        await router.LoadRetainedAsync().Within("the load");

        // Assert
        RetainedMessage[] messages = router.SnapshotRetained();
        Array.Find(messages, static message => message.Topic.Utf8.SequenceEqual("a"u8))!.Payload.ShouldBe([1]);
        Array.Find(messages, static message => message.Topic.Utf8.SequenceEqual("b"u8))!.Payload.ShouldBe([2]);
    }

    /// <summary>
    /// Proves that a load throws, before it returns a task, without a store, while another load runs, and after one
    /// has succeeded.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task LoadRetainedAsync_WrongState_Throws()
    {
        // Arrange
        MqttTopicRouter withoutStore = new(new MqttTopicRouterOptions(), _clock);
        _store.LoadOverride = [Make("a", 1), Make("b", 1)];
        _store.LoadPause = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        MqttTopicRouter router = Router();
        Task<int> first = router.LoadRetainedAsync();

        // Act
        Exception? noStore = Record.Exception(() => { _ = withoutStore.LoadRetainedAsync(); });
        Exception? whileLoading = Record.Exception(() => { _ = router.LoadRetainedAsync(); });
        _store.LoadPause.TrySetResult();
        await first.Within("the first load");
        Exception? afterSuccess = Record.Exception(() => { _ = router.LoadRetainedAsync(); });

        // Assert
        noStore.ShouldBeOfType<InvalidOperationException>();
        whileLoading.ShouldBeOfType<InvalidOperationException>();
        afterSuccess.ShouldBeOfType<InvalidOperationException>();
    }

    /// <summary>
    /// Proves that a router with a store throws for a retain before its load has succeeded, also for one that would
    /// be refused and for the removal of a message that is not there, and changes nothing; before the load and while
    /// it runs.
    /// </summary>
    /// <param name="retain">
    /// The retain, named.
    /// </param>
    /// <param name="whileLoading">
    /// Whether a load is paused in the middle.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [InlineData("message", false)]
    [InlineData("removal", false)]
    [InlineData("too large", false)]
    [InlineData("host's message", false)]
    [InlineData("message", true)]
    [InlineData("removal", true)]
    [InlineData("too large", true)]
    public async Task Retain_BeforeTheLoadWithAStore_ThrowsAndChangesNothing(string retain, bool whileLoading)
    {
        // Arrange
        _store.LoadOverride = [Make("a", 1), Make("b", 1)];
        _store.LoadPause = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        MqttTopicRouter router = Router(new MqttTopicRouterOptions { MaxRetainedBytes = 10 });
        Task<int>? load = whileLoading ? router.LoadRetainedAsync() : null;

        // Act
        Exception? exception = Record.Exception(() =>
        {
            _ = retain switch
            {
                "message" => router.Retain(new MqttPublish("c"u8, [1], MqttQoS.AtMostOnce, retain: true)),
                "removal" => router.Retain(new MqttPublish("c"u8, [], MqttQoS.AtMostOnce, retain: true)),
                "too large" => router.Retain(new MqttPublish("c"u8, new byte[20], MqttQoS.AtMostOnce, retain: true)),
                _ => router.Retain(MqttTopic.Create("c"), [1], MqttQoS.AtMostOnce),
            };
        });
        _store.LoadPause.TrySetResult();
        if (load is not null)
        {
            await load.Within("the load");
        }

        // Assert
        exception.ShouldBeOfType<InvalidOperationException>();
        Array.Exists(router.SnapshotRetained(), static message => message.Topic.Utf8.SequenceEqual("c"u8))
            .ShouldBeFalse();
    }

    /// <summary>
    /// Proves that a publish without the retain flag needs no load: it is not retained, as before.
    /// </summary>
    [Fact]
    public void Retain_WithoutTheFlagBeforeTheLoad_IsNotRetained()
    {
        // Arrange
        MqttTopicRouter router = Router();

        // Act
        MqttRetainResult result = router.Retain(new MqttPublish("c"u8, [1], MqttQoS.AtMostOnce, retain: false));

        // Assert
        result.ShouldBe(MqttRetainResult.NotRetained);
    }

    /// <summary>
    /// Proves that a router without a store needs no load to retain, and has nothing unsaved.
    /// </summary>
    [Fact]
    public void Retain_WithoutAStore_NeedsNoLoad()
    {
        // Arrange
        MqttTopicRouter router = new(new MqttTopicRouterOptions(), _clock);

        // Act
        MqttRetainResult result = router.Retain(new MqttPublish("c"u8, [1], MqttQoS.AtMostOnce, retain: true));

        // Assert
        result.ShouldBe(MqttRetainResult.Stored);
        router.UnsavedRetainedChanges.ShouldBe(0);
    }

    /// <summary>
    /// Makes a router over the test's store and clock.
    /// </summary>
    /// <param name="options">
    /// The options; the store is set on them.
    /// </param>
    /// <returns>
    /// The router.
    /// </returns>
    private MqttTopicRouter Router(MqttTopicRouterOptions? options = null)
    {
        options ??= new MqttTopicRouterOptions();
        options.RetainedMessageStore = _store;
        MqttTopicRouter router = new(options, _clock);
        _store.Router = router;
        return router;
    }

    /// <summary>
    /// Makes a record of a QoS 0 message of one byte.
    /// </summary>
    /// <param name="topic">
    /// The topic.
    /// </param>
    /// <param name="payload">
    /// The byte.
    /// </param>
    /// <param name="expiresAt">
    /// The end of its lifetime, or <see langword="null"/>.
    /// </param>
    /// <returns>
    /// The record.
    /// </returns>
    private static MqttRetainedRecord Make(string topic, byte payload, DateTimeOffset? expiresAt = null) =>
        new(MqttTopic.Create(topic), new[] { payload }, MqttQoS.AtMostOnce, expiresAt);
}
