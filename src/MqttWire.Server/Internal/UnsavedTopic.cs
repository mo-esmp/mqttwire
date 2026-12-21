using System.Runtime.InteropServices;

namespace MqttWire.Server.Internal;

/// <summary>
/// One topic of <see cref="UnsavedTopics"/>: a topic whose storage may differ from the memory. A mutable struct of
/// 32 bytes, changed in place in the table's one array; no object for each topic.
/// </summary>
[StructLayout(LayoutKind.Auto)]
internal struct UnsavedTopic
{
    /// <summary>
    /// The topic; the router's own value, whose array is the key of its table.
    /// </summary>
    public MqttTopic Topic;

    /// <summary>
    /// The message the memory holds for the topic now, or <see langword="null"/> when it holds none. A message whose
    /// <see cref="RetainedMessage.UnsavedSlot"/> names this slot.
    /// </summary>
    public RetainedMessage? Message;

    /// <summary>
    /// The next slot in the slot's line, or -1; in the list of free slots, the next free one.
    /// </summary>
    public int Next;

    /// <summary>
    /// The slot before this one in its line, or -1.
    /// </summary>
    public int Previous;

    /// <summary>
    /// Where the slot is, what its round sent, and whether the storage may hold the topic.
    /// </summary>
    public UnsavedState State;

    /// <summary>
    /// The rounds in a row that failed with the topic in them, from 0 to <see cref="UnsavedTopics.MaxFailures"/>: a
    /// round with the topic in it holds at most <see cref="UnsavedTopics.RoundSize"/> halved as many times.
    /// </summary>
    public byte Failures;
}
