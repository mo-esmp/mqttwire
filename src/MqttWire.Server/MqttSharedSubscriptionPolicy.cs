namespace MqttWire.Server;

/// <summary>
/// How a group of shared subscribers in an <see cref="MqttTopicRouter"/> picks the member a message goes to
/// (<see cref="MqttTopicRouterOptions.SharedSubscriptionPolicy"/>). Whatever the policy, the members whose client is
/// connected are tried first, from the member the policy picks on, one after the other, and a member that cannot
/// take the message is passed over; a member whose client is away, with a session that keeps what is sent to it, is
/// tried only when no connected member took the message.
/// </summary>
public enum MqttSharedSubscriptionPolicy
{
    /// <summary>
    /// Each message begins at the member after the one that took the last: the members take turns. Two publishes at
    /// once can begin at one member, so the turns are even over many messages rather than over each one. A pick costs
    /// the same whatever the size of the group.
    /// </summary>
    RoundRobin = 0,

    /// <summary>
    /// Each message begins at the connected member that holds the fewest bytes for its client, waiting and being
    /// written, the turns of round-robin deciding among equals. It sends work to the member that keeps up best, as the
    /// server sees it; a pick reads every member, so it costs more the larger the group.
    /// </summary>
    LeastQueued = 1,

    /// <summary>
    /// Each message begins at a connected member drawn at random, each as likely as the others, also when members
    /// that left have left gaps in the group. Even over many messages, without the state round-robin shares between
    /// publishes. A pick is one draw when the slot drawn holds a connected member, and reads every member when it
    /// does not.
    /// </summary>
    Random = 2,
}
