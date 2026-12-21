using System.Runtime.InteropServices;

namespace MqttWire.Server;

/// <summary>
/// What one topic holds now, as a store is handed it in <see cref="IMqttRetainedMessageStore.SaveAsync"/>: a
/// message, or none. It says what the storage must hold for the topic, not what to do to it, so writing it twice is
/// writing it once.
/// </summary>
/// <remarks>
/// It holds one record: a removal is a record with the topic and no payload, which no caller can make, so a change
/// costs no more than its record.
/// </remarks>
[StructLayout(LayoutKind.Auto)]
public readonly struct MqttRetainedChange
{
    /// <summary>
    /// The record of the message; for a removal, the topic alone, with an empty payload.
    /// </summary>
    private readonly MqttRetainedRecord _record;

    /// <summary>
    /// Creates the change of a topic that has a message, such as a host makes to test its own store.
    /// </summary>
    /// <param name="record">
    /// The message the topic has.
    /// </param>
    /// <exception cref="ArgumentException">
    /// <paramref name="record"/> is the default value, which holds no message.
    /// </exception>
    public MqttRetainedChange(in MqttRetainedRecord record)
    {
        if (record.Topic.IsDefault)
        {
            throw new ArgumentException("The record is the default value, which holds no message.", nameof(record));
        }

        _record = record;
    }

    /// <summary>
    /// Creates the change of a topic that has no message any more.
    /// </summary>
    /// <param name="removed">
    /// The topic.
    /// </param>
    /// <exception cref="ArgumentException">
    /// <paramref name="removed"/> is the default value, which holds no topic.
    /// </exception>
    public MqttRetainedChange(MqttTopic removed)
    {
        if (removed.IsDefault)
        {
            throw new ArgumentException("The topic is the default value, which holds no topic.", nameof(removed));
        }

        _record = new MqttRetainedRecord(removed);
    }

    /// <summary>
    /// Gets the topic. The default value has the default topic; the router never hands a store one.
    /// </summary>
    public MqttTopic Topic => _record.Topic;

    /// <summary>
    /// Gets the message the topic has; <see langword="null"/> when it has none any more, and the storage must hold no
    /// record of it.
    /// </summary>
    public MqttRetainedRecord? Record => _record.Payload.IsEmpty ? null : _record;
}
