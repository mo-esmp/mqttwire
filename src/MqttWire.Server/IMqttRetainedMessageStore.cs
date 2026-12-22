namespace MqttWire.Server;

/// <summary>
/// A storage for the retained messages of an <see cref="MqttTopicRouter"/>, so that they outlive the process: the
/// router loads them from it at start (<see cref="MqttTopicRouter.LoadRetainedAsync"/>) and writes their changes to it
/// in the background, off the read path of every connection. The host implements it over its own database or files,
/// and sets it with <see cref="MqttTopicRouterOptions.RetainedMessageStore"/>.
/// </summary>
/// <remarks>
/// <para>
/// The router calls the store from one writer at a time, on the thread pool, never under a lock of its own and never
/// on the thread of a call of <see cref="MqttTopicRouter.Retain(in MqttPublish)"/>. It never disposes the store: once
/// <see cref="MqttTopicRouter.StopRetainedAsync"/> has completed, it never calls it again, and the host may dispose
/// it. One store serves one router.
/// </para>
/// <para>
/// What a store reads is input, like a packet: a storage can be edited or damaged. A store checks a row before it
/// makes a record of it: the type and the length of the key, a QoS of 0, 1 or 2 before the number is narrowed, a
/// payload that is not empty, and the properties with <see cref="MqttMessageProperties.TryDecode"/>. It looks at the
/// length of a large value before it reads the value.
/// </para>
/// <para>
/// A topic is a key by its exact bytes (<see cref="MqttTopic.Utf8"/>): a column that compares without case, or that
/// trims, would make one of two topics.
/// </para>
/// </remarks>
public interface IMqttRetainedMessageStore
{
    /// <summary>
    /// Gives every record the storage holds, in any order, one for each topic. Called by
    /// <see cref="MqttTopicRouter.LoadRetainedAsync"/>, once for each attempt.
    /// </summary>
    /// <remarks>
    /// A record the store cannot read is the store's to skip or to throw for; an exception fails the load, which
    /// leaves the router as it was. The router checks each record against its limits by its lengths, before it
    /// copies anything of it, and copies what it keeps: the store may reuse its buffers. What the store itself reads
    /// into memory to hand a record over is the store's to bound.
    /// </remarks>
    /// <param name="cancellationToken">
    /// The token the load was given.
    /// </param>
    /// <returns>
    /// The records.
    /// </returns>
    IAsyncEnumerable<MqttRetainedRecord> LoadAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Makes the storage hold, for each topic in the batch, the record given, or none for a change without one.
    /// </summary>
    /// <remarks>
    /// <para>
    /// A topic is in a batch once. The router makes one call at a time and never the next before the last has ended.
    /// A call that throws is followed by others with the same topics, so <b>it must be repeatable</b>: an
    /// insert-or-replace, and a delete that may find nothing. A batch need not be atomic, since every change says
    /// what the topic holds, not what to do to it. A store may as well write it in one transaction: the topics of a
    /// batch that failed are tried again in smaller batches, down to one, so that a record the storage refuses keeps
    /// no other from it.
    /// </para>
    /// <para>
    /// <b>When the task has ended, successful, failed or canceled, nothing of that call may be written any more.</b>
    /// A store that gives up on its database after a time limit, and leaves the command running, could have an old
    /// batch overwrite a newer one.
    /// </para>
    /// <para>
    /// The token is canceled only by a stop whose own token is canceled. A callback the store registers with it is
    /// the store's code, like the call itself: the router cancels it with no lock of its own held, and what such a
    /// callback throws reaches neither the router's state nor the caller of the stop.
    /// </para>
    /// </remarks>
    /// <param name="changes">
    /// The changes, at most 256. The list is valid until the returned task has ended; the topics and payloads in it
    /// never change.
    /// </param>
    /// <param name="cancellationToken">
    /// Canceled when the host gave up on the stop.
    /// </param>
    /// <returns>
    /// A task that completes when the storage holds what the changes say. A task that fails, or a call that throws,
    /// is a save that failed: it is tried again later.
    /// </returns>
    Task SaveAsync(IReadOnlyList<MqttRetainedChange> changes, CancellationToken cancellationToken);
}
