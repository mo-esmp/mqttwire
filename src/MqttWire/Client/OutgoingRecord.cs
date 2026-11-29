namespace MqttWire.Client;

/// <summary>
/// One request sent to the server and not yet acknowledged. Instances are pooled by <see cref="OutgoingRecords"/>:
/// a record must not be used after it has been removed.
/// </summary>
internal sealed class OutgoingRecord
{
    /// <summary>
    /// Gets the packet identifier of the request.
    /// </summary>
    public ushort PacketIdentifier { get; internal set; }

    /// <summary>
    /// Gets what the request is waiting for.
    /// </summary>
    public RecordKind Kind { get; internal set; }

    /// <summary>
    /// Gets the <see cref="TimeProvider.GetTimestamp"/> value at which the current phase began.
    /// </summary>
    public long PhaseStartedAt { get; internal set; }

    /// <summary>
    /// Gets the completion the caller awaits, or <see langword="null"/> when nobody is told how the request ends: a
    /// publish made with <c>TryPublish</c>, and a record that is idle in the pool. A subscribe or unsubscribe always
    /// has one.
    /// </summary>
    public RequestCompletion? Completion { get; internal set; }
}
