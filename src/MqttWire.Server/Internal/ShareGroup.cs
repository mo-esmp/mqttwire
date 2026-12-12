namespace MqttWire.Server.Internal;

/// <summary>
/// The members of one shared subscription, <c>$share/{ShareName}/{topic}</c>, in a <see cref="MqttTopicRouter"/>:
/// a route whose members are the connections that subscribed to the filter, of which each message published to the
/// topic goes to one (MQTT 5, 4.8.2). The group takes one slot in the route of its topic, its parent, beside the
/// topic's plain subscribers, so a publish to the topic finds it in the walk it makes anyway. It exists while it has
/// a member.
/// </summary>
/// <remarks>
/// Its members are kept as every route keeps its members (<see cref="TopicRoute"/>), and each member's
/// <see cref="ConnectionRoutes"/> has an entry whose route is the group, so that removing a subscription, or a whole
/// connection, finds a membership as it finds a subscription. Every member of the group is a connection.
/// </remarks>
/// <param name="filter">
/// The whole filter, <c>$share/{ShareName}/{topic}</c>, encoded once: the group's key in the router's table of
/// groups.
/// </param>
/// <param name="parent">
/// The route of the group's topic.
/// </param>
internal sealed class ShareGroup(MqttTopic filter, TopicRoute parent) : TopicRoute(filter)
{
    /// <summary>
    /// Gets the route of the group's topic, which holds the group in one of its slots.
    /// </summary>
    public TopicRoute Parent { get; } = parent;

    /// <summary>
    /// Gets or sets the group's slot in <see cref="Parent"/>: set when the group is added to it, and again when the
    /// parent moves its members to a new array. Read and written only under the router's lock.
    /// </summary>
    public int ParentSlot { get; set; }

    /// <summary>
    /// Gets or sets the slot after the member that took the group's last message, where the next pick begins for
    /// round-robin, and where ties begin for least queued. Read and written by publishes with no lock and no
    /// interlocked operation: two publishes at once can read one value, which only makes the spread uneven for a
    /// moment. It may be past the members a publish reads, which the pick takes as 0.
    /// </summary>
    public int Cursor { get; set; }

    /// <summary>
    /// Tells whether the group has a member other than one connection, as a publish reads its members: with no lock,
    /// so a member that joins or leaves meanwhile may or may not be seen.
    /// </summary>
    /// <param name="connection">
    /// The connection to leave out.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when a slot holds another connection, whether or not its client is connected;
    /// <see langword="false"/> when the group has no member or only <paramref name="connection"/>.
    /// </returns>
    public bool HasMemberBesides(MqttWireConnection connection)
    {
        foreach (ref RouteMember member in Members)
        {
            object? target = Volatile.Read(ref member.Target);
            if (target is not null && !ReferenceEquals(target, connection))
            {
                return true;
            }
        }

        return false;
    }
}
