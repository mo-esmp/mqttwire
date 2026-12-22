using System.Diagnostics;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Time.Testing;
using MqttWire.Server;
using RetainedStore.Server;

namespace MqttWire.Interop.Tests;

/// <summary>
/// Tests of the sample's <see cref="SqliteRetainedMessageStore"/> on a file in a folder of its own: what it saves
/// and loads, through a router and directly, the tables it refuses, the rows it refuses to read, a batch that fails
/// part way, and a lock another connection holds.
/// </summary>
public sealed class SqliteRetainedMessageStoreTests : IDisposable
{
    /// <summary>
    /// The moment the fake clock starts at.
    /// </summary>
    private static readonly DateTimeOffset s_start = new(2026, 12, 21, 10, 0, 0, TimeSpan.Zero);

    /// <summary>
    /// The folder of the test's file, deleted with the test.
    /// </summary>
    private readonly string _folder = Directory.CreateTempSubdirectory("mqttwire-sqlite-").FullName;

    /// <summary>
    /// Gets the tables the store refuses, for <see cref="Open_TableThatIsNotStrict_IsRefused"/>.
    /// </summary>
    public static TheoryData<string> ForeignTables =>
    [
        "CREATE TABLE retained (topic BLOB NOT NULL PRIMARY KEY, payload BLOB NOT NULL, qos INTEGER NOT NULL, expires_at INTEGER, properties BLOB) WITHOUT ROWID;",
        "CREATE TABLE retained (topic BLOB NOT NULL PRIMARY KEY, payload BLOB NOT NULL, qos INTEGER NOT NULL, expires_at INTEGER, properties BLOB) STRICT;",
        "CREATE TABLE retained (topic BLOB NOT NULL PRIMARY KEY, payload BLOB NOT NULL, qos INTEGER NOT NULL, expires_at INTEGER, properties BLOB, note TEXT) STRICT, WITHOUT ROWID;",
        "CREATE TABLE retained (topic BLOB NOT NULL UNIQUE, payload BLOB NOT NULL PRIMARY KEY, qos INTEGER NOT NULL, expires_at INTEGER, properties BLOB) STRICT, WITHOUT ROWID;",
    ];

    /// <summary>
    /// Gets the connection string of the test's file: no pooling, so that the file is let go when a connection
    /// closes, and a lock timeout of 1 second.
    /// </summary>
    private string ConnectionString => $"Data Source={Path.Combine(_folder, "retained.db")};Pooling=False;Default Timeout=1";

    /// <summary>
    /// Proves that messages with every field a record has, saved through a router, load as they were: payload, QoS,
    /// the end of a lifetime, and the properties' bytes; and that a second router loads all of them.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task SaveAsync_RecordsWithEveryField_LoadTheSame()
    {
        // Arrange
        MqttMessageProperties properties = MqttMessageProperties.Create(new MqttPublishProperties
        {
            ContentType = "text/plain",
            UserProperties = [new MqttWireUserProperty("unit", "°C")],
        });
        await using (SqliteRetainedMessageStore store = new(ConnectionString))
        {
            MqttTopicRouter router = new(new MqttTopicRouterOptions { RetainedMessageStore = store });
            await router.LoadRetainedAsync().WaitAsync(ServerHost.FailSafe);
            router.Retain(MqttTopic.Create("a"), [1], MqttQoS.AtMostOnce).ShouldBe(MqttRetainResult.Stored);
            router.Retain(MqttTopic.Create("b"), [2, 2], MqttQoS.ExactlyOnce, TimeSpan.FromHours(1))
                .ShouldBe(MqttRetainResult.Stored);
            router.Retain(MqttTopic.Create("c/ü"), [3], MqttQoS.AtLeastOnce, null, properties)
                .ShouldBe(MqttRetainResult.Stored);
            DateTimeOffset saved = DateTimeOffset.UtcNow;

            // Act
            (await router.StopRetainedAsync(Limit()).WaitAsync(ServerHost.FailSafe)).ShouldBe(0);

            // Assert
            Dictionary<string, MqttRetainedRecord> records = await LoadAsync();
            records.Count.ShouldBe(3);
            records["a"].Payload.ToArray().ShouldBe([(byte)1]);
            records["a"].QoS.ShouldBe(MqttQoS.AtMostOnce);
            records["a"].ExpiresAt.ShouldBeNull();
            records["a"].Properties.Encoded.IsEmpty.ShouldBeTrue();
            records["b"].Payload.ToArray().ShouldBe([(byte)2, 2]);
            records["b"].QoS.ShouldBe(MqttQoS.ExactlyOnce);
            records["b"].ExpiresAt.ShouldNotBeNull().ShouldBe(saved.AddHours(1), TimeSpan.FromSeconds(10));
            records["c/ü"].QoS.ShouldBe(MqttQoS.AtLeastOnce);
            records["c/ü"].Properties.Encoded.ToArray().ShouldBe(properties.Encoded.ToArray());
            records["c/ü"].Properties.GetContentType().ShouldBe("text/plain");
        }

        await using SqliteRetainedMessageStore again = new(ConnectionString);
        MqttTopicRouter second = new(new MqttTopicRouterOptions { RetainedMessageStore = again });
        (await second.LoadRetainedAsync().WaitAsync(ServerHost.FailSafe)).ShouldBe(3);
        (await second.StopRetainedAsync(Limit()).WaitAsync(ServerHost.FailSafe)).ShouldBe(0);
    }

    /// <summary>
    /// Proves that a batch saved twice leaves what it left once: an upsert writes over its row and a delete of a row
    /// that is gone succeeds, so a batch that failed after its commit can be tried again.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task SaveAsync_SameBatchTwice_IsRepeatable()
    {
        // Arrange
        await using SqliteRetainedMessageStore store = new(ConnectionString);
        await store.SaveAsync([Message("b", 9)], CancellationToken.None);
        MqttRetainedChange[] batch = [Message("a", 1), new MqttRetainedChange(MqttTopic.Create("b")), Message("c", 3)];

        // Act
        await store.SaveAsync(batch, CancellationToken.None);
        await store.SaveAsync(batch, CancellationToken.None);

        // Assert
        Dictionary<string, MqttRetainedRecord> records = await LoadAsync(store);
        records.Keys.Order(StringComparer.Ordinal).ShouldBe(["a", "c"]);
        records["a"].Payload.ToArray().ShouldBe([(byte)1]);
    }

    /// <summary>
    /// Proves that the removal of a topic the file does not hold succeeds and changes nothing.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task SaveAsync_RemovalOfATopicItDoesNotHold_Succeeds()
    {
        // Arrange
        await using SqliteRetainedMessageStore store = new(ConnectionString);
        await store.SaveAsync([Message("a", 1)], CancellationToken.None);

        // Act
        Exception? exception = await Record.ExceptionAsync(() =>
            store.SaveAsync([new MqttRetainedChange(MqttTopic.Create("x"))], CancellationToken.None));

        // Assert
        exception.ShouldBeNull();
        (await LoadAsync(store)).Keys.ShouldBe(["a"]);
    }

    /// <summary>
    /// Proves that two topics that differ only in case are two rows: the key is the topic's bytes.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task SaveAsync_TwoTopicsThatDifferInCase_AreTwoRows()
    {
        // Arrange
        await using SqliteRetainedMessageStore store = new(ConnectionString);

        // Act
        await store.SaveAsync([Message("a/B", 1), Message("a/b", 2)], CancellationToken.None);

        // Assert
        Dictionary<string, MqttRetainedRecord> records = await LoadAsync(store);
        records.Count.ShouldBe(2);
        records["a/B"].Payload.ToArray().ShouldBe([(byte)1]);
        records["a/b"].Payload.ToArray().ShouldBe([(byte)2]);
    }

    /// <summary>
    /// Proves that a table named <c>retained</c> that is not strict, has row ids, has another column, or is keyed by
    /// another column than the topic is refused when the store opens, and is left as it was.
    /// </summary>
    /// <param name="table">
    /// The table the file has.
    /// </param>
    [Theory]
    [MemberData(nameof(ForeignTables))]
    public void Open_TableThatIsNotStrict_IsRefused(string table)
    {
        // Arrange
        Execute(table);

        // Act
        Exception? exception = Record.Exception(() => new SqliteRetainedMessageStore(ConnectionString));

        // Assert
        exception.ShouldBeOfType<InvalidDataException>();
        Scalar("SELECT sql FROM sqlite_schema WHERE name = 'retained';").ShouldBe(table.TrimEnd(';'));
    }

    /// <summary>
    /// Proves that a row whose properties do not decode, or whose time a <see cref="DateTimeOffset"/> cannot hold,
    /// fails the load with a message that names the column and the key by its length and at most 32 of its bytes,
    /// and holds no byte of the payload.
    /// </summary>
    /// <param name="column">
    /// The column that is wrong.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [InlineData("properties")]
    [InlineData("expires_at")]
    public async Task LoadAsync_PropertiesThatDoNotDecodeOrATimeOutOfRange_FailsAndNamesTheKeyBounded(string column)
    {
        // Arrange
        await using SqliteRetainedMessageStore store = new(ConnectionString);
        string topic = new('k', 100);
        Execute(column == "properties"
            ? $"INSERT INTO retained VALUES (CAST('{topic}' AS BLOB), X'ABABABABABAB', 0, NULL, X'FF');"
            : $"INSERT INTO retained VALUES (CAST('{topic}' AS BLOB), X'ABABABABABAB', 0, 9000000000000000000, NULL);");

        // Act
        Exception? exception = await Record.ExceptionAsync(() => LoadAsync(store));

        // Assert
        string message = exception.ShouldBeOfType<InvalidDataException>().Message;
        message.ShouldContain(column);
        message.ShouldContain("100 bytes");
        message.ShouldContain(string.Concat(Enumerable.Repeat("6B", 32)));
        message.ShouldNotContain(string.Concat(Enumerable.Repeat("6B", 33)));
        message.ShouldNotContain("ABAB");
        message.ShouldNotContain(topic[..33]);
    }

    /// <summary>
    /// Proves that a payload longer than the store's limit fails the load before it is read: the load allocates far
    /// less than the payload, and the message gives its length.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task LoadAsync_ValueLongerThanItsLimit_FailsBeforeItIsRead()
    {
        // Arrange
        const int payloadBytes = 8 * 1024 * 1024;
        await using SqliteRetainedMessageStore store = new(ConnectionString) { MaxPayloadBytes = 1024 * 1024 };
        Execute($"INSERT INTO retained VALUES (CAST('big' AS BLOB), zeroblob({payloadBytes}), 0, NULL, NULL);");

        // Act: the provider's asynchronous methods complete at once, so the whole load runs on this thread.
        long before = GC.GetAllocatedBytesForCurrentThread();
        Exception? exception = await Record.ExceptionAsync(() => LoadSynchronously(store));
        long allocated = GC.GetAllocatedBytesForCurrentThread() - before;

        // Assert
        exception.ShouldBeOfType<InvalidDataException>().Message.ShouldContain($"{payloadBytes} bytes");
        allocated.ShouldBeLessThan(payloadBytes / 8);
    }

    /// <summary>
    /// Proves that a change with a value longer than the store's limit is refused when it is saved, not written: the
    /// router keeps it unsaved, the stop returns it, and a store with the same limits loads what was saved.
    /// </summary>
    /// <param name="column">
    /// The value that is too long.
    /// </param>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Theory]
    [InlineData("topic")]
    [InlineData("payload")]
    [InlineData("properties")]
    public async Task SaveAsync_ValueLongerThanItsLimit_IsRefusedAndTheNextLoadSucceeds(string column)
    {
        // Arrange
        MqttMessageProperties properties = MqttMessageProperties.Create(new MqttPublishProperties
        {
            ContentType = "text/plain",
        });
        await using (SqliteRetainedMessageStore store = Limited(column))
        {
            MqttTopicRouter router = new(new MqttTopicRouterOptions { RetainedMessageStore = store });
            await router.LoadRetainedAsync().WaitAsync(ServerHost.FailSafe);
            router.Retain(MqttTopic.Create("a"), [1], MqttQoS.AtMostOnce).ShouldBe(MqttRetainResult.Stored);
            await WhenAsync(() => router.UnsavedRetainedChanges == 0, "the save of a");

            // Act
            router.Retain(MqttTopic.Create(column == "topic" ? "ab" : "b"), column == "payload" ? [1, 2] : [1],
                MqttQoS.AtMostOnce, null, column == "properties" ? properties : default).ShouldBe(MqttRetainResult.Stored);
            await WhenAsync(() => !router.IsRetainedWriterRunning, "the save of the long value");
            int left = await router.StopRetainedAsync(new CancellationToken(canceled: true)).WaitAsync(ServerHost.FailSafe);

            // Assert
            left.ShouldBe(1);
        }

        await using SqliteRetainedMessageStore again = Limited(column);
        MqttTopicRouter second = new(new MqttTopicRouterOptions { RetainedMessageStore = again });
        (await second.LoadRetainedAsync().WaitAsync(ServerHost.FailSafe)).ShouldBe(1);
    }

    /// <summary>
    /// Proves the finding the review reproduced, end to end: a batch whose second topic a trigger rejects is rolled
    /// back whole, and the router, which tries the two in smaller rounds, saves the first alone and holds the second
    /// back. The router's clock is a fake one, which the test moves on a second at a time.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task SaveAsync_SecondTopicRejectedByATrigger_RollsBackAndTheRouterSavesTheFirstAlone()
    {
        // Arrange
        await using SqliteRetainedMessageStore sqlite = new(ConnectionString);
        Execute("CREATE TRIGGER refuse_b BEFORE INSERT ON retained WHEN NEW.topic = CAST('b' AS BLOB) BEGIN SELECT RAISE(ABORT, 'b is refused'); END;");
        GatedStore store = new(sqlite);
        FakeTimeProvider clock = new(s_start);
        MqttTopicRouter router = new(new MqttTopicRouterOptions { RetainedMessageStore = store }, clock);
        await router.LoadRetainedAsync().WaitAsync(ServerHost.FailSafe);

        // X's save is held, so that A and B wait together and are taken in one round after it.
        router.Retain(MqttTopic.Create("x"), [1], MqttQoS.AtMostOnce);
        await store.FirstCallStarted.WaitAsync(ServerHost.FailSafe);
        router.Retain(MqttTopic.Create("a"), [1], MqttQoS.AtMostOnce);
        router.Retain(MqttTopic.Create("b"), [1], MqttQoS.AtMostOnce);
        store.Release();
        await WhenAsync(() => store.Failures >= 1 && !router.IsRetainedWriterRunning, "the round of A and B fails");
        long afterTheFirstFailure = (long)Scalar("SELECT count(*) FROM retained;")!;

        // Act
        for (int second = 0; second < 300 && Scalar("SELECT count(*) FROM retained WHERE topic = CAST('a' AS BLOB);") is 0L; second++)
        {
            clock.Advance(TimeSpan.FromSeconds(1));
            await WhenAsync(() => !router.IsRetainedWriterRunning, "the writer ends");
        }

        // Assert
        afterTheFirstFailure.ShouldBe(1, "X alone: the round of A and B was rolled back");
        Scalar("SELECT group_concat(CAST(topic AS TEXT), ',') FROM (SELECT topic FROM retained ORDER BY topic);")
            .ShouldBe("a,x");
        router.UnsavedRetainedChanges.ShouldBe(1);
        (await router.StopRetainedAsync(new CancellationToken(canceled: true)).WaitAsync(ServerHost.FailSafe))
            .ShouldBe(1);
    }

    /// <summary>
    /// Proves that a save while another connection holds the file's lock fails within the store's timeout of 1
    /// second, not the provider's 30, and that the message is saved once the lock is let go.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task SaveAsync_WhileAnotherConnectionHoldsTheLock_FailsWithinItsTimeoutAndIsSavedAfterwards()
    {
        // Arrange
        await using SqliteRetainedMessageStore sqlite = new(ConnectionString);
        GatedStore store = new(sqlite, holdFirst: false);
        MqttTopicRouter router = new(new MqttTopicRouterOptions { RetainedMessageStore = store });
        await router.LoadRetainedAsync().WaitAsync(ServerHost.FailSafe);
        await using SqliteConnection other = new(ConnectionString);
        await other.OpenAsync();
        await using (SqliteCommand begin = other.CreateCommand())
        {
            begin.CommandText = "BEGIN EXCLUSIVE;";
            await begin.ExecuteNonQueryAsync();
        }

        // Act
        router.Retain(MqttTopic.Create("a"), [1], MqttQoS.AtMostOnce);
        await WhenAsync(() => store.Failures >= 1, "the save fails");
        TimeSpan failedAfter = store.FirstFailureTook;
        await using (SqliteCommand rollback = other.CreateCommand())
        {
            rollback.CommandText = "ROLLBACK;";
            await rollback.ExecuteNonQueryAsync();
        }

        await WhenAsync(() => router.UnsavedRetainedChanges == 0, "the retry saves the message");

        // Assert
        failedAfter.ShouldBeLessThan(TimeSpan.FromSeconds(5));
        Scalar("SELECT count(*) FROM retained WHERE topic = CAST('a' AS BLOB);").ShouldBe(1L);
        (await router.StopRetainedAsync(Limit()).WaitAsync(ServerHost.FailSafe)).ShouldBe(0);
    }

    /// <summary>
    /// Deletes the test's folder.
    /// </summary>
    public void Dispose()
    {
        SqliteConnection.ClearAllPools();
        Directory.Delete(_folder, recursive: true);
    }

    /// <summary>
    /// Makes the change that writes a message of one byte.
    /// </summary>
    /// <param name="topic">
    /// The topic.
    /// </param>
    /// <param name="payload">
    /// The byte.
    /// </param>
    /// <returns>
    /// The change.
    /// </returns>
    private static MqttRetainedChange Message(string topic, byte payload) =>
        new(new MqttRetainedRecord(MqttTopic.Create(topic), new[] { payload }, MqttQoS.AtMostOnce));

    /// <summary>
    /// Gives a token that ends a stop after the fail-safe wait.
    /// </summary>
    /// <returns>
    /// The token.
    /// </returns>
    private static CancellationToken Limit() => new CancellationTokenSource(ServerHost.FailSafe).Token;

    /// <summary>
    /// Loads a store's records by topic.
    /// </summary>
    /// <param name="store">
    /// The store.
    /// </param>
    /// <returns>
    /// The records, by their topic as text.
    /// </returns>
    private static async Task<Dictionary<string, MqttRetainedRecord>> LoadAsync(SqliteRetainedMessageStore store)
    {
        Dictionary<string, MqttRetainedRecord> records = new(StringComparer.Ordinal);
        await foreach (MqttRetainedRecord record in store.LoadAsync(CancellationToken.None))
        {
            records.Add(System.Text.Encoding.UTF8.GetString(record.Topic.Utf8), record);
        }

        return records;
    }

    /// <summary>
    /// Loads a store's records, waiting for each step where it is, so that a load that completes at once runs on the
    /// caller's thread.
    /// </summary>
    /// <param name="store">
    /// The store.
    /// </param>
    /// <returns>
    /// A completed task, or a faulted one.
    /// </returns>
    private static Task LoadSynchronously(SqliteRetainedMessageStore store)
    {
        IAsyncEnumerator<MqttRetainedRecord> records = store.LoadAsync(CancellationToken.None).GetAsyncEnumerator();
        try
        {
            ValueTask<bool> next = records.MoveNextAsync();
            while (next.IsCompletedSuccessfully && next.Result)
            {
                next = records.MoveNextAsync();
            }

            return next.AsTask();
        }
        catch (InvalidDataException exception)
        {
            return Task.FromException(exception);
        }
    }

    /// <summary>
    /// Waits until a condition holds, within the fail-safe wait.
    /// </summary>
    /// <param name="condition">
    /// The condition.
    /// </param>
    /// <param name="what">
    /// What is waited for, for the message of a timeout.
    /// </param>
    /// <returns>
    /// A task that completes when the condition holds.
    /// </returns>
    /// <exception cref="TimeoutException">
    /// It did not hold within the fail-safe wait.
    /// </exception>
    private static async Task WhenAsync(Func<bool> condition, string what)
    {
        long started = Stopwatch.GetTimestamp();
        while (!condition())
        {
            if (Stopwatch.GetElapsedTime(started) > ServerHost.FailSafe)
            {
                throw new TimeoutException($"Not within {ServerHost.FailSafe}: {what}.");
            }

            await Task.Delay(5);
        }
    }

    /// <summary>
    /// Loads the test's file through a store of its own.
    /// </summary>
    /// <returns>
    /// The records, by their topic as text.
    /// </returns>
    private async Task<Dictionary<string, MqttRetainedRecord>> LoadAsync()
    {
        await using SqliteRetainedMessageStore store = new(ConnectionString);
        return await LoadAsync(store);
    }

    /// <summary>
    /// Opens a store on the test's file whose limit of one value is 1 byte.
    /// </summary>
    /// <param name="column">
    /// The value: <c>topic</c>, <c>payload</c> or <c>properties</c>.
    /// </param>
    /// <returns>
    /// The store.
    /// </returns>
    private SqliteRetainedMessageStore Limited(string column) => column switch
    {
        "topic" => new SqliteRetainedMessageStore(ConnectionString) { MaxTopicBytes = 1 },
        "payload" => new SqliteRetainedMessageStore(ConnectionString) { MaxPayloadBytes = 1 },
        _ => new SqliteRetainedMessageStore(ConnectionString) { MaxPropertiesBytes = 1 },
    };

    /// <summary>
    /// Runs a statement on the test's file through a connection of its own.
    /// </summary>
    /// <param name="sql">
    /// The statement.
    /// </param>
    private void Execute(string sql)
    {
        using SqliteConnection connection = new(ConnectionString);
        connection.Open();
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = sql;
        command.ExecuteNonQuery();
    }

    /// <summary>
    /// Reads one value from the test's file through a connection of its own.
    /// </summary>
    /// <param name="sql">
    /// The query.
    /// </param>
    /// <returns>
    /// The first column of the first row.
    /// </returns>
    private object? Scalar(string sql)
    {
        using SqliteConnection connection = new(ConnectionString);
        connection.Open();
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = sql;
        return command.ExecuteScalar();
    }

    /// <summary>
    /// A store that hands every call to the SQLite store, can hold the first until released, and counts the calls
    /// that failed and how long the first of them took.
    /// </summary>
    /// <param name="inner">
    /// The SQLite store.
    /// </param>
    /// <param name="holdFirst">
    /// Whether the first call waits for <see cref="Release"/>.
    /// </param>
    private sealed class GatedStore(SqliteRetainedMessageStore inner, bool holdFirst = true) : IMqttRetainedMessageStore
    {
        /// <summary>
        /// What the first call waits for.
        /// </summary>
        private readonly TaskCompletionSource _released = new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>
        /// Completed when the first call has started.
        /// </summary>
        private readonly TaskCompletionSource _firstStarted = new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>
        /// The calls made.
        /// </summary>
        private int _calls;

        /// <summary>
        /// The calls that failed.
        /// </summary>
        private int _failures;

        /// <summary>
        /// How long the first call that failed took, in timestamp ticks.
        /// </summary>
        private long _firstFailureTicks;

        /// <summary>
        /// Gets a task that completes when the first call has started.
        /// </summary>
        public Task FirstCallStarted => _firstStarted.Task;

        /// <summary>
        /// Gets the calls that failed.
        /// </summary>
        public int Failures => Volatile.Read(ref _failures);

        /// <summary>
        /// Gets how long the first call that failed took.
        /// </summary>
        public TimeSpan FirstFailureTook => Stopwatch.GetElapsedTime(0, Volatile.Read(ref _firstFailureTicks));

        /// <summary>
        /// Lets the first call go on.
        /// </summary>
        public void Release() => _released.TrySetResult();

        /// <summary>
        /// Hands the load to the SQLite store.
        /// </summary>
        /// <param name="cancellationToken">
        /// Ends the load.
        /// </param>
        /// <returns>
        /// The records.
        /// </returns>
        public IAsyncEnumerable<MqttRetainedRecord> LoadAsync(CancellationToken cancellationToken) =>
            inner.LoadAsync(cancellationToken);

        /// <summary>
        /// Waits for the release on the first call when it is to, then hands the save to the SQLite store, counting
        /// a failure.
        /// </summary>
        /// <param name="changes">
        /// The changes.
        /// </param>
        /// <param name="cancellationToken">
        /// The save's token.
        /// </param>
        /// <returns>
        /// The save.
        /// </returns>
        public async Task SaveAsync(IReadOnlyList<MqttRetainedChange> changes, CancellationToken cancellationToken)
        {
            if (Interlocked.Increment(ref _calls) == 1)
            {
                _firstStarted.TrySetResult();
                if (holdFirst)
                {
                    await _released.Task.ConfigureAwait(false);
                }
            }

            long started = Stopwatch.GetTimestamp();
            try
            {
                await inner.SaveAsync(changes, cancellationToken).ConfigureAwait(false);
            }
            catch
            {
                Interlocked.CompareExchange(ref _firstFailureTicks, Stopwatch.GetTimestamp() - started, 0);
                Interlocked.Increment(ref _failures);
                throw;
            }
        }
    }
}
