using System.Data;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Microsoft.Data.Sqlite;
using MqttWire;
using MqttWire.Server;

namespace RetainedStore.Server;

/// <summary>
/// A store of a router's retained messages in a SQLite file: one row for each topic, in a strict table without row
/// ids, so that a topic is a key of bytes and <c>'a'</c> and <c>X'61'</c> cannot be two rows. A batch is one
/// transaction, which is rolled back when any of it fails, so that the router can tell what the file holds.
/// </summary>
/// <remarks>
/// <para>
/// Microsoft.Data.Sqlite runs its asynchronous methods synchronously, so a save takes the router's writer's thread
/// until it ends, and waits for a lock that another connection holds for as long as the connection string's
/// <c>Default Timeout</c>, 30 seconds unless it says otherwise. The sample sets 5, below the 10 seconds it gives the
/// stop; the stop still waits for the call in progress.
/// </para>
/// <para>
/// One store serves one router: it keeps one connection, which the router never uses for two calls at once.
/// </para>
/// </remarks>
public sealed class SqliteRetainedMessageStore : IMqttRetainedMessageStore, IAsyncDisposable
{
    /// <summary>
    /// The longest topic the router takes.
    /// </summary>
    public const int DefaultMaxTopicBytes = 65_526;

    /// <summary>
    /// The longest payload, and the longest properties, an MQTT packet can carry.
    /// </summary>
    public const int DefaultMaxValueBytes = 268_435_455;

    /// <summary>
    /// The most bytes of a topic an error names.
    /// </summary>
    private const int KeyBytesNamed = 32;

    /// <summary>
    /// The table, as the store makes it.
    /// </summary>
    private const string CreateTable = """
        CREATE TABLE IF NOT EXISTS retained (
            topic BLOB NOT NULL PRIMARY KEY,
            payload BLOB NOT NULL CHECK (length(payload) > 0),
            qos INTEGER NOT NULL CHECK (qos BETWEEN 0 AND 2),
            expires_at INTEGER,
            properties BLOB
        ) STRICT, WITHOUT ROWID;
        """;

    /// <summary>
    /// The columns the table must have, in order, with their types and their place in the primary key: the topic
    /// alone, 1, and 0 for every other.
    /// </summary>
    private static readonly (string Name, string Type, long Key)[] s_columns =
    [
        ("topic", "BLOB", 1), ("payload", "BLOB", 0), ("qos", "INTEGER", 0), ("expires_at", "INTEGER", 0),
        ("properties", "BLOB", 0),
    ];

    /// <summary>
    /// The connection, open for the store's life.
    /// </summary>
    private readonly SqliteConnection _connection;

    /// <summary>
    /// The prepared command that writes a topic's message.
    /// </summary>
    private readonly SqliteCommand _upsert;

    /// <summary>
    /// The prepared command that removes a topic's message.
    /// </summary>
    private readonly SqliteCommand _delete;

    /// <summary>
    /// Initializes a new instance of the <see cref="SqliteRetainedMessageStore"/> class: opens the file, makes the
    /// table when there is none, and checks the one that is there.
    /// </summary>
    /// <param name="connectionString">
    /// The connection string, such as <c>Data Source=retained.db;Default Timeout=5</c>.
    /// </param>
    /// <exception cref="InvalidDataException">
    /// The file has a table named <c>retained</c> that is not strict, has row ids, has other columns, or is keyed by
    /// another column than the topic: it is not this store's, and nothing is written to it.
    /// </exception>
    /// <exception cref="SqliteException">
    /// The file cannot be opened.
    /// </exception>
    public SqliteRetainedMessageStore(string connectionString)
    {
        ArgumentNullException.ThrowIfNull(connectionString);
        _connection = new SqliteConnection(connectionString);
        try
        {
            _connection.Open();
            using (SqliteCommand create = _connection.CreateCommand())
            {
                create.CommandText = CreateTable;
                create.ExecuteNonQuery();
            }

            CheckTable();
            _upsert = Prepare("""
                INSERT INTO retained (topic, payload, qos, expires_at, properties)
                VALUES ($topic, $payload, $qos, $expires_at, $properties)
                ON CONFLICT (topic) DO UPDATE SET
                    payload = excluded.payload, qos = excluded.qos,
                    expires_at = excluded.expires_at, properties = excluded.properties;
                """,
                ("$topic", SqliteType.Blob), ("$payload", SqliteType.Blob), ("$qos", SqliteType.Integer),
                ("$expires_at", SqliteType.Integer), ("$properties", SqliteType.Blob));
            _delete = Prepare("DELETE FROM retained WHERE topic = $topic;", ("$topic", SqliteType.Blob));
        }
        catch
        {
            _connection.Dispose();
            throw;
        }
    }

    /// <summary>
    /// Gets the longest topic a save writes and a load reads: a save with a longer one fails before it writes, and a
    /// load fails before it reads one.
    /// </summary>
    public int MaxTopicBytes { get; init; } = DefaultMaxTopicBytes;

    /// <summary>
    /// Gets the longest payload a save writes and a load reads: a save with a longer one fails before it writes, and a
    /// load fails before it reads one.
    /// </summary>
    public int MaxPayloadBytes { get; init; } = DefaultMaxValueBytes;

    /// <summary>
    /// Gets the longest properties a save writes and a load reads: a save with longer ones fails before it writes, and
    /// a load fails before it reads them.
    /// </summary>
    public int MaxPropertiesBytes { get; init; } = DefaultMaxValueBytes;

    /// <summary>
    /// Gives every row as a record. Each row's types and lengths are read first, and a value is read only when it is
    /// no longer than its limit.
    /// </summary>
    /// <param name="cancellationToken">
    /// Ends the load.
    /// </param>
    /// <returns>
    /// The records, one for each topic.
    /// </returns>
    /// <exception cref="InvalidDataException">
    /// A row is not a message the router can keep: a value of another type, one longer than its limit, a QoS that is
    /// not 0, 1 or 2, a time a <see cref="DateTimeOffset"/> cannot hold, properties that do not decode, or a topic
    /// that is not one. The message names the column, and the topic only by its length and its first 32 bytes, in
    /// hex.
    /// </exception>
    public async IAsyncEnumerable<MqttRetainedRecord> LoadAsync(
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        await using SqliteCommand select = _connection.CreateCommand();
        select.CommandText = """
            SELECT typeof(topic), length(topic), substr(topic, 1, 32),
                   typeof(payload), length(payload),
                   typeof(qos), qos,
                   typeof(expires_at), expires_at,
                   typeof(properties), length(properties),
                   topic, payload, properties
            FROM retained;
            """;
        await using SqliteDataReader reader =
            await select.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            yield return ReadRow(reader);
        }
    }

    /// <summary>
    /// Writes a batch in one transaction: an upsert for each message and a delete for each removal. Every message's
    /// lengths are checked against the store's limits first, so that the file never holds a row its load refuses. The
    /// token is looked at between two commands; whatever fails, the transaction is rolled back before the task ends.
    /// </summary>
    /// <param name="changes">
    /// The changes, one for each topic.
    /// </param>
    /// <param name="cancellationToken">
    /// Ends the save, which then writes nothing.
    /// </param>
    /// <returns>
    /// A task that completes when the batch is in the file.
    /// </returns>
    /// <exception cref="InvalidDataException">
    /// A message's topic, payload or properties are longer than the store's limit; nothing of the batch was written.
    /// The router keeps the topic unsaved.
    /// </exception>
    /// <exception cref="SqliteException">
    /// The file refused the batch, or another connection held its lock longer than the timeout; nothing of the batch
    /// was written.
    /// </exception>
    /// <exception cref="OperationCanceledException">
    /// The token was canceled; nothing of the batch was written.
    /// </exception>
    public async Task SaveAsync(IReadOnlyList<MqttRetainedChange> changes, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(changes);
        for (int i = 0; i < changes.Count; i++)
        {
            CheckLengths(changes[i]);
        }

        await using SqliteTransaction transaction = (SqliteTransaction)await _connection
            .BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            _upsert.Transaction = transaction;
            _delete.Transaction = transaction;
            for (int i = 0; i < changes.Count; i++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                await WriteAsync(changes[i], cancellationToken).ConfigureAwait(false);
            }

            cancellationToken.ThrowIfCancellationRequested();
            await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            await transaction.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
            throw;
        }
        finally
        {
            _upsert.Transaction = null;
            _delete.Transaction = null;
        }
    }

    /// <summary>
    /// Closes the commands and the connection. The host calls it once the router's stop has completed.
    /// </summary>
    /// <returns>
    /// A task that completes when the file is closed.
    /// </returns>
    public async ValueTask DisposeAsync()
    {
        await _upsert.DisposeAsync().ConfigureAwait(false);
        await _delete.DisposeAsync().ConfigureAwait(false);
        await _connection.DisposeAsync().ConfigureAwait(false);
    }

    /// <summary>
    /// Describes a topic for an error by its length and its first bytes, in hex.
    /// </summary>
    /// <param name="length">
    /// The topic's length.
    /// </param>
    /// <param name="start">
    /// Its first bytes, at most 32.
    /// </param>
    /// <returns>
    /// The description.
    /// </returns>
    private static string DescribeKey(long length, ReadOnlySpan<byte> start) =>
        $"the topic of {length} bytes that starts 0x{Convert.ToHexString(start[..Math.Min(start.Length, KeyBytesNamed)])}";

    /// <summary>
    /// Gives the array a memory is all of, or a copy of it.
    /// </summary>
    /// <param name="memory">
    /// The memory.
    /// </param>
    /// <returns>
    /// The array.
    /// </returns>
    private static byte[] ArrayOf(ReadOnlyMemory<byte> memory) =>
        MemoryMarshal.TryGetArray(memory, out ArraySegment<byte> segment) && segment.Offset == 0
            && segment.Count == segment.Array!.Length
            ? segment.Array
            : memory.ToArray();

    /// <summary>
    /// Checks a message's topic, payload and properties against the store's limits, the same that a load holds them
    /// to. A removal is not checked: deleting a row the file cannot hold changes nothing.
    /// </summary>
    /// <param name="change">
    /// The change.
    /// </param>
    /// <exception cref="InvalidDataException">
    /// A value is longer than its limit.
    /// </exception>
    private void CheckLengths(MqttRetainedChange change)
    {
        if (change.Record is not { } record)
        {
            return;
        }

        ReadOnlySpan<byte> topic = change.Topic.Utf8;
        Check("topic", topic.Length, MaxTopicBytes, topic);
        Check("payload", record.Payload.Length, MaxPayloadBytes, topic);
        Check("properties", record.Properties.Encoded.Length, MaxPropertiesBytes, topic);

        static void Check(string name, int length, int limit, ReadOnlySpan<byte> topic)
        {
            if (length > limit)
            {
                throw new InvalidDataException(
                    $"The {name} of {DescribeKey(topic.Length, topic)} is {length} bytes long, over the store's limit "
                    + $"of {limit}: the batch was not written.");
            }
        }
    }

    /// <summary>
    /// Writes one change with the prepared commands.
    /// </summary>
    /// <param name="change">
    /// The change.
    /// </param>
    /// <param name="cancellationToken">
    /// Passed to the command.
    /// </param>
    /// <returns>
    /// A task that completes when the command has run.
    /// </returns>
    private async Task WriteAsync(MqttRetainedChange change, CancellationToken cancellationToken)
    {
        byte[] topic = change.Topic.Utf8.ToArray();
        if (change.Record is not { } record)
        {
            _delete.Parameters[0].Value = topic;
            await _delete.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            return;
        }

        _upsert.Parameters[0].Value = topic;
        _upsert.Parameters[1].Value = ArrayOf(record.Payload);
        _upsert.Parameters[2].Value = (long)record.QoS;
        _upsert.Parameters[3].Value = record.ExpiresAt is { } at ? at.ToUnixTimeMilliseconds() : DBNull.Value;
        _upsert.Parameters[4].Value = record.Properties.Encoded.IsEmpty
            ? DBNull.Value
            : ArrayOf(record.Properties.Encoded);
        await _upsert.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Reads the row the reader is on into a record, checking each value before it reads it.
    /// </summary>
    /// <param name="reader">
    /// The reader, on a row of the query of <see cref="LoadAsync"/>.
    /// </param>
    /// <returns>
    /// The record.
    /// </returns>
    /// <exception cref="InvalidDataException">
    /// The row is not a message the router can keep.
    /// </exception>
    private MqttRetainedRecord ReadRow(SqliteDataReader reader)
    {
        long topicLength = reader.IsDBNull(1) ? 0 : reader.GetInt64(1);
        string key = DescribeKey(topicLength, reader.IsDBNull(2) ? [] : reader.GetFieldValue<byte[]>(2));
        CheckBlob(reader, 0, 1, "topic", key, MaxTopicBytes, nullable: false);
        CheckBlob(reader, 3, 4, "payload", key, MaxPayloadBytes, nullable: false);
        CheckBlob(reader, 9, 10, "properties", key, MaxPropertiesBytes, nullable: true);
        if (reader.GetString(5) != "integer" || reader.GetInt64(6) is < 0 or > 2)
        {
            throw new InvalidDataException($"The qos of {key} is not 0, 1 or 2.");
        }

        DateTimeOffset? expiresAt = null;
        if (reader.GetString(7) != "null")
        {
            if (reader.GetString(7) != "integer" || reader.GetInt64(8) is var ms
                && (ms < DateTimeOffset.MinValue.ToUnixTimeMilliseconds()
                    || ms > DateTimeOffset.MaxValue.ToUnixTimeMilliseconds()))
            {
                throw new InvalidDataException($"The expires_at of {key} is not a time a DateTimeOffset holds.");
            }

            expiresAt = DateTimeOffset.FromUnixTimeMilliseconds(reader.GetInt64(8));
        }

        MqttMessageProperties properties = default;
        if (!reader.IsDBNull(13) && !MqttMessageProperties.TryDecode(reader.GetFieldValue<byte[]>(13), out properties))
        {
            throw new InvalidDataException($"The properties of {key} do not decode.");
        }

        MqttTopic topic;
        try
        {
            topic = MqttTopic.Create(reader.GetFieldValue<byte[]>(11));
        }
        catch (ArgumentException exception)
        {
            throw new InvalidDataException($"The topic of {key} is not a topic a message can be sent to.", exception);
        }

        return new MqttRetainedRecord(topic, reader.GetFieldValue<byte[]>(12), (MqttQoS)reader.GetInt64(6), expiresAt,
            properties);
    }

    /// <summary>
    /// Checks a BLOB's type and length without reading it.
    /// </summary>
    /// <param name="reader">
    /// The reader.
    /// </param>
    /// <param name="typeColumn">
    /// The column of its <c>typeof</c>.
    /// </param>
    /// <param name="lengthColumn">
    /// The column of its <c>length</c>.
    /// </param>
    /// <param name="name">
    /// Its name, for the error.
    /// </param>
    /// <param name="key">
    /// The description of the row's topic, for the error.
    /// </param>
    /// <param name="limit">
    /// Its longest length.
    /// </param>
    /// <param name="nullable">
    /// Whether it may be NULL.
    /// </param>
    /// <exception cref="InvalidDataException">
    /// It is of another type, NULL where it may not be, empty, or longer than its limit.
    /// </exception>
    private static void CheckBlob(SqliteDataReader reader, int typeColumn, int lengthColumn, string name, string key,
        int limit, bool nullable)
    {
        string type = reader.GetString(typeColumn);
        if (type == "null" && nullable)
        {
            return;
        }

        if (type != "blob")
        {
            throw new InvalidDataException($"The {name} of {key} is a value of type {type}, not a BLOB.");
        }

        long length = reader.GetInt64(lengthColumn);
        if (length == 0 || length > limit)
        {
            throw new InvalidDataException(
                $"The {name} of {key} is {length} bytes long, outside 1 to {limit}: it was not read.");
        }
    }

    /// <summary>
    /// Checks that the table named <c>retained</c> is this store's: strict, without row ids, and with its columns,
    /// keyed by the topic alone.
    /// </summary>
    /// <exception cref="InvalidDataException">
    /// It is not.
    /// </exception>
    private void CheckTable()
    {
        using (SqliteCommand list = _connection.CreateCommand())
        {
            list.CommandText = "SELECT type, strict, wr FROM pragma_table_list WHERE schema = 'main' AND name = 'retained';";
            using SqliteDataReader reader = list.ExecuteReader();
            if (!reader.Read() || reader.GetString(0) != "table" || reader.GetInt64(1) != 1 || reader.GetInt64(2) != 1)
            {
                throw new InvalidDataException(
                    "The table 'retained' of the file is not strict, or has row ids: it is not this store's.");
            }
        }

        using SqliteCommand info = _connection.CreateCommand();
        info.CommandText = "SELECT name, type, pk FROM pragma_table_info('retained') ORDER BY cid;";
        using SqliteDataReader columns = info.ExecuteReader();
        foreach ((string name, string type, long key) in s_columns)
        {
            if (!columns.Read() || columns.GetString(0) != name || columns.GetString(1) != type
                || columns.GetInt64(2) != key)
            {
                throw new InvalidDataException(
                    "The columns of the table 'retained' of the file, or its primary key, are not this store's.");
            }
        }

        if (columns.Read())
        {
            throw new InvalidDataException("The table 'retained' of the file has more columns than this store's.");
        }
    }

    /// <summary>
    /// Makes a command with typed parameters, and prepares it.
    /// </summary>
    /// <param name="text">
    /// The SQL.
    /// </param>
    /// <param name="parameters">
    /// The parameters' names and types.
    /// </param>
    /// <returns>
    /// The prepared command.
    /// </returns>
    private SqliteCommand Prepare(string text, params (string Name, SqliteType Type)[] parameters)
    {
        SqliteCommand command = _connection.CreateCommand();
        command.CommandText = text;
        foreach ((string name, SqliteType type) in parameters)
        {
            command.Parameters.Add(name, type);
        }

        command.Prepare();
        return command;
    }
}
