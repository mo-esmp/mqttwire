using System.Globalization;
using System.Runtime.InteropServices;
using System.Text;
using MqttWire.Codec;
using MqttWire.Server.Internal;

namespace MqttWire.Server;

/// <summary>
/// The store of the router's retained messages (the design of the store): the load that fills the memory from it at
/// start, and what is left to save.
/// </summary>
public sealed partial class MqttTopicRouter
{
    /// <summary>
    /// The records a load may read past <see cref="MqttTopicRouterOptions.MaxRetainedMessages"/>, expired ones
    /// included: the most a crash in the middle of changes can leave in the storage past what the memory held.
    /// </summary>
    private const int LoadAllowance = UnsavedTopics.RoundSize;

    /// <summary>
    /// What a router with a store keeps for it; <see langword="null"/> without a store.
    /// </summary>
    private readonly RetainedSaver? _saver;

    /// <summary>
    /// Gets the number of topics whose storage may differ from the memory: the changes that would be lost should the
    /// process end now. 0 without a store, and when the storage holds what the memory holds.
    /// </summary>
    /// <remarks>
    /// A topic in a save that has not ended is counted, once, also when it changed again since; so a save that hangs
    /// stays visible in it. After <see cref="StopRetainedAsync"/> has completed, it is the number the stop returned.
    /// For a health check or a metric.
    /// </remarks>
    public int UnsavedRetainedChanges => _saver?.UnsavedCount ?? 0;

    /// <summary>
    /// Gets a value indicating whether the calling thread holds the lock of the retained messages, for the tests'
    /// store, which notes a call made under it.
    /// </summary>
    internal bool IsRetainGateHeld => _retainGate.IsHeldByCurrentThread;

    /// <summary>
    /// Gets a value indicating whether the writer of the store runs or was asked for, for the tests, which wait for
    /// it to end. It takes the lock of the retained messages.
    /// </summary>
    internal bool IsRetainedWriterRunning => _saver?.IsWriting ?? false;

    /// <summary>
    /// Reads the store of <see cref="MqttTopicRouterOptions.RetainedMessageStore"/> into memory, once, before the
    /// host takes connections. Until it has succeeded, every <c>Retain</c> that would change a retained message
    /// throws.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Every record is checked before anything of it is copied: whether it has expired, by the wall clock, and then
    /// what it counts with, by its lengths. An expired record is not kept, and its topic waits to be removed from the
    /// storage. A record that has not expired is kept with what is left of its lifetime, cut to what a Message Expiry
    /// Interval can say; its payload is copied, so the store may reuse its buffer.
    /// </para>
    /// <para>
    /// Nothing is taken over before the store's enumeration has ended and was disposed. A load that fails or is
    /// canceled leaves the memory empty and nothing to save, has called no <c>SaveAsync</c>, and may be called
    /// again.
    /// </para>
    /// <para>
    /// A crash in the middle of changes can leave more in the storage than the memory held, so a load reads up to
    /// 256 records past <see cref="MqttTopicRouterOptions.MaxRetainedMessages"/>, expired ones included, and up to
    /// twice <see cref="MqttTopicRouterOptions.MaxRetainedBytes"/>. A router that loaded more than its limits is
    /// full: it takes no new topic past the number, and past the bytes only a message no larger than the one it
    /// replaces. With <see cref="MqttTopicRouterOptions.MaxRetainedMessages"/> at 0, a record that has not expired
    /// fails the load.
    /// </para>
    /// </remarks>
    /// <param name="cancellationToken">
    /// Cancels the load; handed to the store's enumeration.
    /// </param>
    /// <returns>
    /// The number of messages kept.
    /// </returns>
    /// <exception cref="InvalidOperationException">
    /// Thrown at once, with nothing changed: the router has no store, another load runs, a load has succeeded, or
    /// the saving was stopped. From the task: the storage holds more than the router may load, past the number or
    /// past the bytes; the message names the limit, its value and what was read, and the storage is left as it is.
    /// </exception>
    /// <exception cref="InvalidDataException">
    /// From the task: the store gave a record the router could not have written, which the message names: the
    /// default value, a topic that is there twice, or a topic the router keeps no message for (one that begins with
    /// <c>$share/</c>, or one over 65,526 bytes).
    /// </exception>
    /// <exception cref="OperationCanceledException">
    /// From the task: <paramref name="cancellationToken"/> was canceled.
    /// </exception>
    public Task<int> LoadRetainedAsync(CancellationToken cancellationToken = default)
    {
        RetainedSaver saver = _saver ?? throw new InvalidOperationException(
            "The router has no store of its retained messages: set MqttTopicRouterOptions.RetainedMessageStore to "
            + "load one.");
        lock (_retainGate)
        {
            if (saver.Phase != RetainedSaver.NotLoaded)
            {
                throw new InvalidOperationException(saver.Phase == RetainedSaver.Loading
                    ? "The router's retained messages are being loaded already."
                    : "The router's retained messages were loaded already, or their saving was stopped.");
            }

            saver.Phase = RetainedSaver.Loading;
        }

        return LoadCoreAsync(saver, cancellationToken);
    }

    /// <summary>
    /// Saves what is left of the retained messages' changes and then ends the saving for good. Once its task has
    /// completed the router never calls the store again, and the host may dispose the store; a <c>Retain</c> after it
    /// changes the memory only.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Every retry that waits, that of a topic the store refused included, is made at once, once; a failure after
    /// that waits as before, so with a storage that is down, or a record it never takes, the stop ends only by its
    /// token. A host gives it one.
    /// </para>
    /// <para>
    /// Canceling the token does not throw, whatever the store does with the token of its save: it cancels that token,
    /// waits for the save in progress to end, makes no other call, and completes. A token that is canceled already
    /// when the call is made does the same.
    /// </para>
    /// </remarks>
    /// <param name="cancellationToken">
    /// Ends the stop without what is left being saved.
    /// </param>
    /// <returns>
    /// The number of topics that were not saved: 0 when the storage holds what the memory holds. 0 at once without a
    /// store and when no load has succeeded. A second call returns the first one's task.
    /// </returns>
    /// <exception cref="InvalidOperationException">
    /// A load runs; nothing changes.
    /// </exception>
    public Task<int> StopRetainedAsync(CancellationToken cancellationToken = default) =>
        _saver?.StopAsync(cancellationToken) ?? Task.FromResult(0);

    /// <summary>
    /// Gives the retained messages as the table holds them, with no look at their lifetimes, for the tests.
    /// </summary>
    /// <returns>
    /// The messages, in no order.
    /// </returns>
    internal RetainedMessage[] SnapshotRetained() => [.. _retained.Values];

    /// <summary>
    /// Builds the exception of a record the router could not have written.
    /// </summary>
    /// <param name="what">
    /// What is wrong with it.
    /// </param>
    /// <param name="topic">
    /// Its topic, or the default value.
    /// </param>
    /// <returns>
    /// The exception.
    /// </returns>
    private static InvalidDataException Unwritable(string what, MqttTopic topic) => new(topic.IsDefault
        ? $"The store gave a record the router could not have written: {what}."
        : $"The store gave a record the router could not have written: {what}, '{Encoding.UTF8.GetString(topic.Utf8)}'.");

    /// <summary>
    /// Builds the exception of a load past a limit.
    /// </summary>
    /// <param name="limit">
    /// The option's name.
    /// </param>
    /// <param name="value">
    /// The option's value.
    /// </param>
    /// <param name="read">
    /// What was read, with the record that went past it.
    /// </param>
    /// <param name="allowance">
    /// The most a load may read.
    /// </param>
    /// <returns>
    /// The exception.
    /// </returns>
    private static InvalidOperationException PastTheLimit(string limit, long value, long read, long allowance) =>
        new(string.Create(CultureInfo.InvariantCulture,
            $"The store holds more than the router may load with {limit} at {value}: {read} read, and a load reads "
            + $"at most {allowance}. Raise {limit} and load again; the storage is left as it is."));

    /// <summary>
    /// Reads the store's records into a staging table, and takes them over once the enumeration has ended and was
    /// disposed; on any failure drops them and lets a load be made again.
    /// </summary>
    /// <param name="saver">
    /// The router's saver, in <see cref="RetainedSaver.Loading"/>.
    /// </param>
    /// <param name="cancellationToken">
    /// Cancels the load.
    /// </param>
    /// <returns>
    /// The number of messages kept.
    /// </returns>
    private async Task<int> LoadCoreAsync(RetainedSaver saver, CancellationToken cancellationToken)
    {
        bool loaded = false;
        try
        {
            Dictionary<byte[], RetainedMessage?> staged = new(Utf8TopicComparer.Instance);
            List<MqttTopic> expired = [];
            LoadTally tally = default;
            await foreach (MqttRetainedRecord record in saver.Store.LoadAsync(cancellationToken)
                .ConfigureAwait(false))
            {
                cancellationToken.ThrowIfCancellationRequested();
                Stage(record, staged, expired, ref tally);
            }

            cancellationToken.ThrowIfCancellationRequested();
            int kept = TakeOverLoaded(saver, staged, expired);
            loaded = true;
            saver.StartWriterIfAsked();
            return kept;
        }
        finally
        {
            if (!loaded)
            {
                lock (_retainGate)
                {
                    saver.Phase = RetainedSaver.NotLoaded;
                }
            }
        }
    }

    /// <summary>
    /// Checks a record and stages it (the design of the store, 5.5): first that the router could have written it,
    /// then whether it has expired, then the number and the bytes it counts with, by its lengths, then its topic
    /// against those staged; only then is its payload copied.
    /// </summary>
    /// <param name="record">
    /// The record, as the store handed it over.
    /// </param>
    /// <param name="staged">
    /// The records staged so far, by topic; <see langword="null"/> for an expired one.
    /// </param>
    /// <param name="expired">
    /// The topics of the expired records staged so far.
    /// </param>
    /// <param name="tally">
    /// What was read so far.
    /// </param>
    /// <exception cref="InvalidDataException">
    /// The router could not have written the record.
    /// </exception>
    /// <exception cref="InvalidOperationException">
    /// The record takes the load past a limit.
    /// </exception>
    private void Stage(in MqttRetainedRecord record, Dictionary<byte[], RetainedMessage?> staged,
        List<MqttTopic> expired, ref LoadTally tally)
    {
        MqttTopic topic = record.Topic;
        ThrowIfUnwritable(topic);
        ReadOnlySpan<byte> utf8Topic = topic.Utf8;
        // The wall clock decides what expired while the server was down; the router's own clock counts on from here.
        DateTimeOffset now = _time.GetUtcNow();
        bool hasExpired = record.ExpiresAt is { } end && end <= now;
        long count = tally.Records + 1;
        long mostRecords = (long)_maxRetainedMessages + LoadAllowance;
        if (count > mostRecords || (!hasExpired && _maxRetainedMessages == 0))
        {
            throw PastTheLimit(nameof(MqttTopicRouterOptions.MaxRetainedMessages), _maxRetainedMessages, count,
                _maxRetainedMessages == 0 && !hasExpired ? 0 : mostRecords);
        }

        long charge = hasExpired
            ? utf8Topic.Length
            : RetainedMessage.GetCharge(utf8Topic.Length, record.Payload.Length, record.Properties.Length);
        long mostBytes = _maxRetainedBytes > long.MaxValue / 2 ? long.MaxValue : _maxRetainedBytes * 2;
        if (charge > mostBytes - tally.Bytes)
        {
            long read = tally.Bytes > long.MaxValue - charge ? long.MaxValue : tally.Bytes + charge;
            throw PastTheLimit(nameof(MqttTopicRouterOptions.MaxRetainedBytes), _maxRetainedBytes, read, mostBytes);
        }

        // The topic's array is the router's from here: a topic holds its own bytes and never changes.
        byte[] key = topic.Array!;
        if (staged.ContainsKey(key))
        {
            throw Unwritable("a topic given twice", topic);
        }

        tally.Records = count;
        tally.Bytes += charge;
        if (hasExpired)
        {
            staged.Add(key, null);
            expired.Add(topic);
            return;
        }

        TimeSpan? lifetime = null;
        long expiresAt = RetainedMessage.Never;
        if (record.ExpiresAt is { } ends)
        {
            TimeSpan left = ends - now;
            lifetime = left > Lifetimes.Longest ? Lifetimes.Longest : left;
            expiresAt = GetEndOf(lifetime.Value);
        }

        staged.Add(key, new RetainedMessage(topic, record.Payload.ToArray(), record.QoS, lifetime, expiresAt,
            record.Properties));
    }

    /// <summary>
    /// Throws for the topic of a record the router could not have written: the default value, a shared
    /// subscription's topic, and one longer than the router keeps a message for.
    /// </summary>
    /// <param name="topic">
    /// The topic of the record.
    /// </param>
    /// <exception cref="InvalidDataException">
    /// The router could not have written it.
    /// </exception>
    private static void ThrowIfUnwritable(MqttTopic topic)
    {
        if (topic.IsDefault)
        {
            throw Unwritable("the default value", topic);
        }

        if (Topics.IsShared(topic.Utf8))
        {
            throw Unwritable("a shared subscription's topic", topic);
        }

        if (topic.Utf8.Length > ServerLimits.MaxTopicBytes)
        {
            throw Unwritable("a topic over 65,526 bytes", topic);
        }
    }

    /// <summary>
    /// Takes the staged records over in one hold of the lock: every message into the memory with its counts and its
    /// expiry, every expired topic into the table of what waits to be saved, and the phase to
    /// <see cref="RetainedSaver.Loaded"/>.
    /// </summary>
    /// <param name="saver">
    /// The router's saver.
    /// </param>
    /// <param name="staged">
    /// The staged records, by topic; <see langword="null"/> for an expired one.
    /// </param>
    /// <param name="expired">
    /// The topics of the expired records.
    /// </param>
    /// <returns>
    /// The number of messages kept.
    /// </returns>
    private int TakeOverLoaded(RetainedSaver saver, Dictionary<byte[], RetainedMessage?> staged,
        List<MqttTopic> expired)
    {
        lock (_retainGate)
        {
            // The memory is empty: every call that changes it threw until now.
            int kept = 0;
            long bytes = 0;
            foreach (KeyValuePair<byte[], RetainedMessage?> entry in staged)
            {
                if (entry.Value is not { } message)
                {
                    continue;
                }

                _retained[entry.Key] = message;
                kept++;
                bytes += message.Charge;
                NoteExpiryLocked(replaced: null, message);
            }

            foreach (MqttTopic topic in expired)
            {
                saver.Unsaved.AddLoadedRemoval(topic);
            }

            Volatile.Write(ref _retainedBytes, bytes);
            Volatile.Write(ref _retainedCount, kept);
            saver.Phase = RetainedSaver.Loaded;
            saver.AskForWriterLocked();
            return kept;
        }
    }

    /// <summary>
    /// What a load has read so far.
    /// </summary>
    [StructLayout(LayoutKind.Auto)]
    private struct LoadTally
    {
        /// <summary>
        /// The records read, expired ones included.
        /// </summary>
        public long Records;

        /// <summary>
        /// The bytes they count with: the whole of each record kept, and the topic of each expired one.
        /// </summary>
        public long Bytes;
    }
}
