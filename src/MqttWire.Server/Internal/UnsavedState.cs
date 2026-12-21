namespace MqttWire.Server.Internal;

/// <summary>
/// What a slot of <see cref="UnsavedTopics"/> knows of its topic: where it is, what its round sent, and whether the
/// storage may hold a record of it.
/// </summary>
[Flags]
internal enum UnsavedState : byte
{
    /// <summary>
    /// A free slot.
    /// </summary>
    None = 0,

    /// <summary>
    /// The topic waits in one of the three lines: that of the removals, that of the messages, or that of the topics
    /// held back.
    /// </summary>
    Waiting = 1,

    /// <summary>
    /// The topic is in the round the store is given, or is about to be.
    /// </summary>
    InRound = 2,

    /// <summary>
    /// The round wrote the topic as a removal; otherwise as the message the slot held when the round was taken.
    /// </summary>
    SentAsRemoval = 4,

    /// <summary>
    /// The topic changed while its round was in progress: what was sent is not what the memory holds.
    /// </summary>
    Changed = 8,

    /// <summary>
    /// The storage may hold a record of the topic: it was loaded, left the table saved, or was handed to the store
    /// in a round. Cleared only when a removal of it has succeeded.
    /// </summary>
    MayBeStored = 16,

    /// <summary>
    /// The topic failed in a round of its own, and is tried alone, apart from the rounds, until a try succeeds.
    /// </summary>
    HeldBack = 32,

    /// <summary>
    /// The topic was held back and waited when the stop began, and the stop still owes it its one try at once.
    /// </summary>
    OwedByTheStop = 64,
}
