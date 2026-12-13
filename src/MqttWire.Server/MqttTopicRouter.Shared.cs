using System.Runtime.CompilerServices;
using MqttWire.Codec;
using MqttWire.Server.Internal;

namespace MqttWire.Server;

/// <summary>
/// The shared subscriptions of the router (MQTT 5, 4.8.2): the groups, their members, and the pick of the one member
/// of a group that each message goes to.
/// </summary>
public sealed partial class MqttTopicRouter
{
    /// <summary>
    /// Whether shared subscriptions are kept (<see cref="MqttTopicRouterOptions.SharedSubscriptions"/>).
    /// </summary>
    private readonly bool _sharedSubscriptions;

    /// <summary>
    /// How a group picks its member (<see cref="MqttTopicRouterOptions.SharedSubscriptionPolicy"/>).
    /// </summary>
    private readonly MqttSharedSubscriptionPolicy _policy;

    /// <summary>
    /// Where <see cref="MqttSharedSubscriptionPolicy.Random"/> draws from: <see cref="Random.Shared"/>, or a seeded
    /// generator of the tests.
    /// </summary>
    private readonly Random _random;

    /// <summary>
    /// Every group that has a member, by its whole filter's UTF-8 bytes; the key is the array the group's
    /// <see cref="MqttTopic"/> keeps. Read and changed only under <see cref="_gate"/>, by the changes of the table: a
    /// publish finds a group in its topic's route, never here. Empty when shared subscriptions are off.
    /// </summary>
    private readonly Dictionary<byte[], ShareGroup> _groups;

    /// <summary>
    /// <see cref="_groups"/>, looked up by a span of UTF-8 bytes.
    /// </summary>
    private readonly Dictionary<byte[], ShareGroup>.AlternateLookup<ReadOnlySpan<byte>> _groupsByUtf8;

    /// <summary>
    /// The number of messages a group had to send that no member of it took (<see cref="SharedMessagesDropped"/>).
    /// </summary>
    private long _sharedMessagesDropped;

    /// <summary>
    /// Gets the number of messages that a group of shared subscribers had to send and that no member of the group
    /// took: each member that was tried had ended, was closed by the attempt (it had fallen too far behind, or the
    /// message was too large for it), or refused it for a bound of its session. Such a message is not sent to the group
    /// at all, and the count a publish returns does not include it. One message to two groups that both fail counts
    /// twice. A group none of whose members was tried, because its one member was the publish's <c>except</c>, does
    /// not count. Always 0 when <see cref="MqttTopicRouterOptions.SharedSubscriptions"/> is off.
    /// </summary>
    /// <remarks>
    /// It is raised only when a message is dropped, so it costs a publish nothing otherwise, and it names neither the
    /// group nor the publish. It may be read from any thread.
    /// </remarks>
    public long SharedMessagesDropped => Volatile.Read(ref _sharedMessagesDropped);

    /// <summary>
    /// Gets the number of groups that have a member, for the tests. Read under the lock.
    /// </summary>
    internal int GroupCount
    {
        get
        {
            lock (_gate)
            {
                return _groups.Count;
            }
        }
    }

    /// <summary>
    /// Makes a connection a member of a group, as <see cref="Subscribe(MqttWireConnection, string, MqttSubscribeOptions)"/>
    /// does for a shared filter, after it checked the filter's form: no retained message is sent (MQTT 5, 3.8.4).
    /// </summary>
    /// <param name="connection">
    /// The subscribing connection.
    /// </param>
    /// <param name="utf8Filter">
    /// The whole filter as UTF-8, which <see cref="MqttTopic.TryEncode"/> accepted and which starts with
    /// <c>$share/</c>.
    /// </param>
    /// <param name="options">
    /// The options of the subscription.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the connection is a member of the group now. <see langword="false"/> when nothing
    /// changed: shared subscriptions are off; the filter does not split into a share name and a topic; the topic is
    /// itself a shared filter; No Local is asked for, which MQTT does not allow on a shared subscription
    /// (MQTT-3.8.3-4); or the connection is closing or has ended.
    /// </returns>
    private bool SubscribeShared(MqttWireConnection connection, ReadOnlySpan<byte> utf8Filter,
        MqttSubscribeOptions options)
    {
        if (!_sharedSubscriptions
            || options.NoLocal
            || !Topics.TrySplitShared(utf8Filter, out _, out ReadOnlySpan<byte> topic)
            || Topics.IsShared(topic))
        {
            return false;
        }

        return AddShared(connection, utf8Filter, topic, options.SubscriptionWord);
    }

    /// <summary>
    /// Adds a member to a group, or replaces the options of the member the connection is, under the lock. A group is
    /// made with its first member, and only then given a slot in its topic's route, so a publish that finds it finds
    /// a member.
    /// </summary>
    /// <param name="connection">
    /// The subscribing connection.
    /// </param>
    /// <param name="utf8Filter">
    /// The whole filter as UTF-8, already checked.
    /// </param>
    /// <param name="utf8Topic">
    /// The topic after the share name, a part of <paramref name="utf8Filter"/>, already checked.
    /// </param>
    /// <param name="options">
    /// What the membership keeps of its options: the QoS granted, Retain As Published and the member's own
    /// Subscription Identifier (<see cref="MqttSubscribeOptions.SubscriptionWord"/>).
    /// </param>
    /// <returns>
    /// <see langword="false"/> when the connection is closing or has ended; nothing changes then.
    /// </returns>
    private bool AddShared(MqttWireConnection connection, ReadOnlySpan<byte> utf8Filter,
        ReadOnlySpan<byte> utf8Topic, uint options)
    {
        lock (_gate)
        {
            // As for a plain subscription: whichever of this and the host's Remove takes the lock second finds the
            // other's work.
            if (connection.HasEnded)
            {
                return false;
            }

            _groupsByUtf8.TryGetValue(utf8Filter, out ShareGroup? group);
            bool isNewConnection = !_connections.TryGetValue(connection, out ConnectionRoutes? routes);
            routes ??= new ConnectionRoutes();
            if (group is not null && !isNewConnection)
            {
                int index = routes.IndexOf(group);
                if (index >= 0)
                {
                    group.SetOptions(routes.SlotAt(index), options);
                    return true;
                }
            }

            bool isNewGroup = group is null;
            group ??= new ShareGroup(MqttTopic.CopyValidated(utf8Filter),
                _routesByUtf8.TryGetValue(utf8Topic, out TopicRoute? parent)
                    ? parent
                    : new TopicRoute(MqttTopic.CopyValidated(utf8Topic)));
            if (routes.IsFull)
            {
                routes.Rebuild();
            }

            if (group.IsFull)
            {
                group.Rebuild(_connections);
            }

            routes.Add(group, group.Add(connection, entryIndex: routes.Used, options));
            if (isNewConnection)
            {
                _connections.TryAdd(connection, routes);
            }

            if (isNewGroup)
            {
                AddGroupToTopic(group);
            }

            return true;
        }
    }

    /// <summary>
    /// Puts a new group, which has its first member, into its topic's route, and the route into the table of topics
    /// when it is new too; then the group into the table of groups. The caller holds the lock.
    /// </summary>
    /// <param name="group">
    /// The group.
    /// </param>
    private void AddGroupToTopic(ShareGroup group)
    {
        TopicRoute topicRoute = group.Parent;
        if (topicRoute.IsFull)
        {
            topicRoute.Rebuild(_connections);
        }

        group.ParentSlot = topicRoute.AddGroup(group);

        // The keys are the topics' own arrays. They are not null: the topics were made from checked bytes. A route
        // that is in the table already stays as it is.
        _groups.Add(group.Topic.Array!, group);
        _routes.TryAdd(topicRoute.Topic.Array!, topicRoute);
    }

    /// <summary>
    /// Takes a member out of the group of a shared filter, under the lock.
    /// </summary>
    /// <param name="connection">
    /// The connection.
    /// </param>
    /// <param name="utf8Filter">
    /// The whole filter as UTF-8.
    /// </param>
    /// <returns>
    /// <see langword="false"/> when the connection was not a member of that group.
    /// </returns>
    private bool DropShared(MqttWireConnection connection, ReadOnlySpan<byte> utf8Filter)
    {
        lock (_gate)
        {
            return _groupsByUtf8.TryGetValue(utf8Filter, out ShareGroup? group) && DropLocked(connection, group);
        }
    }

    /// <summary>
    /// Hands one message to one member of a group, with no lock held: the member the policy picks, or when it cannot
    /// take the message the next, and so on around the group; the connected members first, then, when one was not
    /// connected, every member again, so that a session whose client is away parks it, or a member that came back
    /// meanwhile takes it. Each member is sent the message at the lower of its QoS and the QoS it was granted, with
    /// the retain flag when it asked for Retain As Published. No Local, which a shared subscription cannot have, is
    /// not looked at.
    /// </summary>
    /// <param name="group">
    /// The group.
    /// </param>
    /// <param name="topic">
    /// The topic to send with, the route's own.
    /// </param>
    /// <param name="payload">
    /// The payload, which every recipient of the publish shares and nobody changes.
    /// </param>
    /// <param name="properties">
    /// The properties, shared as the payload is.
    /// </param>
    /// <param name="qos">
    /// The QoS of the message.
    /// </param>
    /// <param name="retain">
    /// The retain flag of the publish: a member that asked for Retain As Published is sent it.
    /// </param>
    /// <param name="lifetime">
    /// The message's lifetime, started once for every recipient of the publish.
    /// </param>
    /// <param name="except">
    /// A connection that is skipped as a member, or <see langword="null"/>.
    /// </param>
    /// <returns>
    /// <see cref="MqttSendResult.Taken"/> when a member took the message; <see cref="MqttSendResult.Expired"/> when
    /// its lifetime had passed, so that no subscriber after the group is sent it either; otherwise
    /// <see cref="MqttSendResult.NotOpen"/>: no member took it.
    /// </returns>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private MqttSendResult SendToOne(ShareGroup group, MqttTopic topic, ReadOnlyMemory<byte> payload,
        MqttMessageProperties properties, MqttQoS qos, bool retain, in FanOutLifetime lifetime,
        MqttWireConnection? except)
    {
        // The members as they are now, read once, as a publish reads a topic's: a member that joins meanwhile is not
        // in it, and one that leaves has its slot cleared.
        Span<RouteMember> members = group.Members;
        int count = members.Length;
        if (count == 0)
        {
            return MqttSendResult.NotOpen;
        }

        // Once around the group from the start for the connected members; a second time for every member when one
        // was not connected, so that a session whose client is away parks the message, or a member whose client came
        // back meanwhile takes it.
        int start = PickStart(group, members, except);
        int steps = count;
        bool tried = false;
        for (int step = 0; step < steps; step++)
        {
            int index = start + step;
            while (index >= count)
            {
                index -= count;
            }

            // Every member of a group is a connection.
            ref RouteMember member = ref members[index];
            MqttWireConnection? connection = (MqttWireConnection?)Volatile.Read(ref member.Target);
            if (connection is null || ReferenceEquals(connection, except))
            {
                continue;
            }

            if (step < count && !connection.IsConnected)
            {
                steps = 2 * count;
                continue;
            }

            tried = true;
            MqttSendResult result = Deliver(connection, member.Options, topic, payload, properties, qos, retain,
                lifetime);
            if (result == MqttSendResult.Taken && _policy != MqttSharedSubscriptionPolicy.Random)
            {
                group.Cursor = index + 1;
            }

            // Any result but these two holds nothing of the message (MqttWireConnection.TakeDelivery), so the next
            // member can take it without the client of this one ever getting it.
            if (result is MqttSendResult.Taken or MqttSendResult.Expired)
            {
                return result;
            }
        }

        if (tried)
        {
            Interlocked.Increment(ref _sharedMessagesDropped);
        }

        return MqttSendResult.NotOpen;
    }

    /// <summary>
    /// Picks the member a group's message is tried on first, by the router's policy. A candidate is a connected
    /// member other than the connection left out; the walk tries the others after it.
    /// </summary>
    /// <param name="group">
    /// The group.
    /// </param>
    /// <param name="members">
    /// The group's filled slots as the publish read them; at least one.
    /// </param>
    /// <param name="except">
    /// A connection that is skipped as a member, or <see langword="null"/>.
    /// </param>
    /// <returns>
    /// The index of the slot to begin at, below the number of <paramref name="members"/>. It is a candidate's when
    /// the group has one; otherwise it may be an empty slot, and the walk goes on from there.
    /// </returns>
    private int PickStart(ShareGroup group, Span<RouteMember> members, MqttWireConnection? except)
    {
        int count = members.Length;
        if (_policy == MqttSharedSubscriptionPolicy.Random)
        {
            return PickAtRandom(members, except);
        }

        int cursor = group.Cursor;
        if ((uint)cursor >= (uint)count)
        {
            cursor = 0;
        }

        if (_policy == MqttSharedSubscriptionPolicy.RoundRobin)
        {
            return cursor;
        }

        // Least queued: the connected member with the fewest bytes held for its client, the first from the cursor
        // among equals. One that is not connected, or whose link is ending, is not a candidate here; the walk still
        // tries it after the connected ones.
        int best = cursor;
        int fewest = int.MaxValue;
        for (int step = 0; step < count; step++)
        {
            int index = cursor + step;
            if (index >= count)
            {
                index -= count;
            }

            MqttWireConnection? connection = (MqttWireConnection?)Volatile.Read(ref members[index].Target);
            if (connection is not null && !ReferenceEquals(connection, except)
                && connection.TryGetHeldBytes(out int held) && held < fewest)
            {
                fewest = held;
                best = index;
                if (held <= 0)
                {
                    break;
                }
            }
        }

        return best;
    }

    /// <summary>
    /// Draws the member a group's message is tried on first, each candidate as likely as the others: a slot is
    /// drawn, and when it holds no candidate (it is empty, it is the connection left out, or its client is away) one
    /// candidate is drawn among all of them, by reservoir sampling. Going on from the drawn slot instead would give
    /// a run of empty slots to the member after it.
    /// </summary>
    /// <param name="members">
    /// The group's filled slots as the publish read them; at least one.
    /// </param>
    /// <param name="except">
    /// A connection that is skipped as a member, or <see langword="null"/>.
    /// </param>
    /// <returns>
    /// The index of a candidate's slot; the slot drawn first when the group has no candidate, from which the walk
    /// tries the members that are away.
    /// </returns>
    private int PickAtRandom(Span<RouteMember> members, MqttWireConnection? except)
    {
        int drawn = _random.Next(members.Length);
        if (IsCandidate(ref members[drawn], except))
        {
            return drawn;
        }

        // The slot drawn is no candidate, so it is not among those counted here. Each of the candidates seen so far
        // is kept with the same chance, 1 in their number.
        int chosen = drawn;
        int seen = 0;
        for (int index = 0; index < members.Length; index++)
        {
            if (IsCandidate(ref members[index], except) && _random.Next(++seen) == 0)
            {
                chosen = index;
            }
        }

        return chosen;
    }

    /// <summary>
    /// Tells whether a slot of a group holds a member that a message is tried on in the first pass.
    /// </summary>
    /// <param name="member">
    /// The slot.
    /// </param>
    /// <param name="except">
    /// A connection that is skipped as a member, or <see langword="null"/>.
    /// </param>
    /// <returns>
    /// <see langword="true"/> for a connected member other than <paramref name="except"/>; <see langword="false"/>
    /// for an empty slot, that connection, or a member whose client is away.
    /// </returns>
    private static bool IsCandidate(ref RouteMember member, MqttWireConnection? except) =>
        Volatile.Read(ref member.Target) is MqttWireConnection connection
        && !ReferenceEquals(connection, except)
        && connection.IsConnected;
}
