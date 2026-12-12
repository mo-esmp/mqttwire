using System.Buffers;
using MqttWire.Client;
using MqttWire.Codec;
using MqttWire.Server.Internal;

namespace MqttWire.Server;

/// <summary>
/// The changes of the router's table: subscribing, unsubscribing, and removing a connection that ended.
/// </summary>
public sealed partial class MqttTopicRouter
{
    /// <summary>
    /// The most bytes of UTF-8 one UTF-16 code unit becomes.
    /// </summary>
    private const int MaxUtf8BytesPerChar = 3;

    /// <summary>
    /// Subscribes a connection to an exact topic with no option, or replaces the QoS of the subscription it has and
    /// takes its options away. For a host that subscribes a connection of its own accord, from
    /// <see cref="IMqttWireHandler.OnAdmit"/> on; inside <see cref="IMqttWireHandler.OnSubscribe"/> a host passes the
    /// options it is given to <see cref="Subscribe(MqttWireConnection, string, MqttSubscribeOptions)"/>. It is that
    /// method with the options of a plain subscription: the topic's retained message is sent
    /// (<see cref="MqttRetainHandling.SendOnSubscribe"/>), and neither Retain As Published nor No Local is kept.
    /// </summary>
    /// <remarks>
    /// The subscription stays until <see cref="Unsubscribe"/> or <see cref="Remove"/> takes it away, and the host
    /// calls <see cref="Remove"/> from <see cref="IMqttWireHandler.OnClosed"/>. A connection that
    /// <see cref="IMqttWireHandler.OnAdmit"/> does not accept gets no <see cref="IMqttWireHandler.OnClosed"/>. So a
    /// host that calls this inside <see cref="IMqttWireHandler.OnAdmit"/> calls it only after it has decided to
    /// accept, as the last thing before it returns the acceptance; and when it refuses the connection, or throws,
    /// after it has subscribed, it calls <see cref="Remove"/> on that path itself. Otherwise the router keeps the
    /// connection and its subscriptions, and goes on sending to it, for as long as the router lives.
    /// </remarks>
    /// <param name="connection">
    /// The subscribing connection.
    /// </param>
    /// <param name="topicFilter">
    /// The filter the client asked for. Only an exact topic is added, or, when
    /// <see cref="MqttTopicRouterOptions.SharedSubscriptions"/> is on, a shared subscription of one,
    /// <c>$share/{ShareName}/{topic}</c>.
    /// </param>
    /// <param name="qos">
    /// The QoS granted: a message goes to the connection at the lower of this and its own QoS. The QoS the client
    /// asked for is a correct value: the server lowers both the SUBACK and every delivery to its
    /// <see cref="MqttWireServerOptions.MaxQoS"/>.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the connection is subscribed to the topic, or a member of the shared subscription's
    /// group, now. <see langword="false"/> when nothing changed, because the filter is not one the router keeps (it
    /// holds the wildcard <c>+</c> or <c>#</c>, is empty or over 65,526 UTF-8 bytes, or holds U+0000 or an unpaired
    /// surrogate; or it is a shared subscription and <see cref="MqttTopicRouterOptions.SharedSubscriptions"/> is
    /// off, or it does not split into a share name and a topic, or its topic is itself a shared subscription), or
    /// because the connection is closing or has ended, so that a subscription that would never be removed is never
    /// added. A host answers a <see langword="false"/> with a refusal such as
    /// <see cref="MqttReasonCode.WildcardSubscriptionsNotSupported"/> or
    /// <see cref="MqttReasonCode.SharedSubscriptionsNotSupported"/>.
    /// </returns>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="connection"/> or <paramref name="topicFilter"/> is <see langword="null"/>.
    /// </exception>
    /// <exception cref="ArgumentOutOfRangeException">
    /// <paramref name="qos"/> is not 0, 1 or 2 (the caller's bug); nothing changes.
    /// </exception>
    public bool Subscribe(MqttWireConnection connection, string topicFilter, MqttQoS qos)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(topicFilter);
        if (qos > MqttQoS.ExactlyOnce)
        {
            throw new ArgumentOutOfRangeException(nameof(qos), qos, "A subscription is granted at QoS 0, 1 or 2.");
        }

        return Subscribe(connection, topicFilter, new MqttSubscribeOptions(qos));
    }

    /// <summary>
    /// Subscribes a connection to an exact topic with the options the client asked for, or replaces the options of
    /// the subscription it has, and sends the topic's retained message when the options say so. For
    /// <see cref="IMqttWireHandler.OnSubscribe"/>, after the host's own check, with the options that method is
    /// given; a host that grants less than was asked passes
    /// <see cref="MqttSubscribeOptions.WithQoS"/>.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The subscription is made as by <see cref="Subscribe(MqttWireConnection, string, MqttQoS)"/>, whose remarks on
    /// <see cref="Remove"/> and on <see cref="IMqttWireHandler.OnAdmit"/> hold here too. Retain As Published and No
    /// Local are kept with it: <see cref="PublishFrom"/> and
    /// <see cref="Publish(in MqttPublish, MqttWireConnection?)"/> follow the one, and <see cref="PublishFrom"/> the
    /// other.
    /// </para>
    /// <para>
    /// The retained message of the topic, if there is one whose lifetime has not passed, is sent by the Retain
    /// Handling of <paramref name="options"/>: <see cref="MqttRetainHandling.SendOnSubscribe"/> always, also to a
    /// subscription that was there (MQTT-3.8.4-4); <see cref="MqttRetainHandling.SendIfNew"/> only when the
    /// connection was not subscribed to the topic; <see cref="MqttRetainHandling.DoNotSend"/> never. It goes out
    /// with the retain flag 1, at the lower of the QoS it was kept with and the QoS of <paramref name="options"/>,
    /// and counts against the connection's outgoing limits like any message.
    /// </para>
    /// <para>
    /// What a client can rely on about the order. A new subscription is handed its retained message before any
    /// publish the subscription brings: the message is sent first and the subscription made afterwards. A message
    /// that is stored while this call runs is sent as well, with the retain flag 1, and can come after publishes
    /// that were sent meanwhile; at most 8 retained messages are sent by one call. A subscription that was there
    /// gets the retained message among the publishes it already gets. A message that is removed while this call runs
    /// can still be sent. Inside <see cref="IMqttWireHandler.OnSubscribe"/> all of it can reach the client before
    /// the SUBACK, which MQTT allows (3.8.4).
    /// </para>
    /// <para>
    /// A shared subscription, <c>$share/{ShareName}/{topic}</c>, makes the connection a member of the group of that
    /// filter, or replaces the options of its membership; each message published to the topic goes to one member of
    /// the group (MQTT 5, 4.8.2). No retained message is sent for it (3.8.4), whatever the Retain Handling, and No
    /// Local, which MQTT does not allow on it (MQTT-3.8.3-4), makes the call return <see langword="false"/>. The
    /// QoS and Retain As Published are kept, and a connection can be a member of several groups of one topic and
    /// subscribed to the topic itself, each of which gets the message.
    /// </para>
    /// <para>
    /// Whether the subscription is new is what the call finds when it begins. The handler calls of one connection
    /// come one at a time, so the answer is the right one there; a host that subscribes one connection to one topic
    /// from two threads at once can have <see cref="MqttRetainHandling.SendIfNew"/> answered either way. A
    /// connection that is not open yet, inside <see cref="IMqttWireHandler.OnAdmit"/>, is subscribed and is sent
    /// nothing, now or later.
    /// </para>
    /// </remarks>
    /// <param name="connection">
    /// The subscribing connection.
    /// </param>
    /// <param name="topicFilter">
    /// The filter the client asked for. Only an exact topic is added, or, when
    /// <see cref="MqttTopicRouterOptions.SharedSubscriptions"/> is on, a shared subscription of one,
    /// <c>$share/{ShareName}/{topic}</c>.
    /// </param>
    /// <param name="options">
    /// The options of the subscription. Its QoS is the QoS granted, as <c>qos</c> is for
    /// <see cref="Subscribe(MqttWireConnection, string, MqttQoS)"/>.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the connection is subscribed to the topic, or a member of the group, now, whatever
    /// became of the retained message. <see langword="false"/> when nothing changed, for the reasons
    /// <see cref="Subscribe(MqttWireConnection, string, MqttQoS)"/> gives, and for No Local on a shared subscription.
    /// No retained message is sent for a filter that is not added; one may have been sent to a connection that was
    /// closing as the call began.
    /// </returns>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="connection"/> or <paramref name="topicFilter"/> is <see langword="null"/>.
    /// </exception>
    public bool Subscribe(MqttWireConnection connection, string topicFilter, MqttSubscribeOptions options)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(topicFilter);
        if (topicFilter.Length > ServerLimits.MaxTopicBytes)
        {
            // Every character is at least one byte of UTF-8.
            return false;
        }

        byte[]? rented = RentForFilter(topicFilter);
        try
        {
            Span<byte> utf8 = rented is null ? stackalloc byte[TopicChecks.StackTopicBytes] : rented;
            if (!MqttTopic.TryEncode(topicFilter, utf8, out int length))
            {
                return false;
            }

            ReadOnlySpan<byte> filter = utf8[..length];
            return Topics.IsShared(filter)
                ? SubscribeShared(connection, filter, options)
                : AddAndSendRetained(connection, filter, options);
        }
        finally
        {
            if (rented is not null)
            {
                ArrayPool<byte>.Shared.Return(rented);
            }
        }
    }

    /// <summary>
    /// Removes a connection's subscription to a topic, or its membership of a shared subscription's group. For
    /// <see cref="IMqttWireHandler.OnUnsubscribe"/>. A group whose last member leaves is removed with it.
    /// </summary>
    /// <param name="connection">
    /// The connection that unsubscribed.
    /// </param>
    /// <param name="topicFilter">
    /// The filter the client removed: a topic, or a shared subscription, <c>$share/{ShareName}/{topic}</c>.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the subscription or the membership was there and is removed;
    /// <see langword="false"/> when the connection had neither, which changes nothing.
    /// </returns>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="connection"/> or <paramref name="topicFilter"/> is <see langword="null"/>.
    /// </exception>
    public bool Unsubscribe(MqttWireConnection connection, string topicFilter)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(topicFilter);
        if (topicFilter.Length > ServerLimits.MaxTopicBytes)
        {
            return false;
        }

        byte[]? rented = RentForFilter(topicFilter);
        try
        {
            Span<byte> utf8 = rented is null ? stackalloc byte[TopicChecks.StackTopicBytes] : rented;
            if (!MqttTopic.TryEncode(topicFilter, utf8, out int length))
            {
                return false;
            }

            ReadOnlySpan<byte> filter = utf8[..length];
            return Topics.IsShared(filter) ? DropShared(connection, filter) : Drop(connection, filter);
        }
        finally
        {
            if (rented is not null)
            {
                ArrayPool<byte>.Shared.Return(rented);
            }
        }
    }

    /// <summary>
    /// Removes every subscription of a connection, and its membership of every group. For
    /// <see cref="IMqttWireHandler.OnClosed"/>: the router keeps a subscribed connection, and sends to it, until this
    /// is called. A group whose last member was the connection is removed with it.
    /// </summary>
    /// <param name="connection">
    /// The connection that ended.
    /// </param>
    /// <returns>
    /// The number of subscriptions and memberships removed; 0 for a connection that had none.
    /// </returns>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="connection"/> is <see langword="null"/>.
    /// </exception>
    public int Remove(MqttWireConnection connection)
    {
        ArgumentNullException.ThrowIfNull(connection);
        lock (_gate)
        {
            if (!_connections.TryGetValue(connection, out ConnectionRoutes? routes))
            {
                return 0;
            }

            int removed = 0;
            for (int i = 0; i < routes.Used; i++)
            {
                TopicRoute? route = routes.RouteAt(i);
                if (route is not null)
                {
                    RemoveMember(route, routes.SlotAt(i));
                    removed++;
                }
            }

            // Last: until here a route that rebuilds its array finds every member's connection in the table.
            _connections.TryRemove(connection, out _);
            return removed;
        }
    }

    /// <summary>
    /// Rents the buffer a filter is encoded into when it may not fit the one on the stack.
    /// </summary>
    /// <param name="topicFilter">
    /// The filter, of at most <see cref="ServerLimits.MaxTopicBytes"/> characters.
    /// </param>
    /// <returns>
    /// <see langword="null"/> when three bytes for each character fit <see cref="TopicChecks.StackTopicBytes"/>.
    /// Otherwise a buffer from the shared pool, which the caller returns: of three bytes for each character, but
    /// never of more than <see cref="ServerLimits.MaxTopicBytes"/>, the longest topic that is kept. A filter that
    /// would encode to more does not fit and is refused by the encoding. So the largest buffer asked for is one
    /// of the pool's 64 KiB, not one of 256 KiB for a filter of 65,526 characters.
    /// </returns>
    private static byte[]? RentForFilter(string topicFilter)
    {
        int capacity = Math.Min(topicFilter.Length * MaxUtf8BytesPerChar, ServerLimits.MaxTopicBytes);
        return capacity > TopicChecks.StackTopicBytes ? ArrayPool<byte>.Shared.Rent(capacity) : null;
    }

    /// <summary>
    /// Adds a subscription, or replaces its options, under the lock.
    /// </summary>
    /// <param name="connection">
    /// The subscribing connection.
    /// </param>
    /// <param name="utf8Topic">
    /// The topic as UTF-8, already validated.
    /// </param>
    /// <param name="options">
    /// What the subscription keeps of its options: the QoS granted, No Local, Retain As Published and the
    /// Subscription Identifier (<see cref="MqttSubscribeOptions.SubscriptionWord"/>).
    /// </param>
    /// <param name="isNew">
    /// Whether the connection was not subscribed to the topic before; <see langword="false"/> when its subscription
    /// had its options replaced, and when nothing changed.
    /// </param>
    /// <returns>
    /// <see langword="false"/> when the connection is closing or has ended; nothing changes then.
    /// </returns>
    private bool Add(MqttWireConnection connection, ReadOnlySpan<byte> utf8Topic, uint options, out bool isNew)
    {
        isNew = false;
        lock (_gate)
        {
            // A connection moves to Closing before its OnClosed is called, and never back. So whichever of this
            // and the host's Remove takes the lock second finds the other's work: nothing is added behind a Remove.
            if (connection.HasEnded)
            {
                return false;
            }

            bool isNewRoute = !_routesByUtf8.TryGetValue(utf8Topic, out TopicRoute? route);
            route ??= new TopicRoute(MqttTopic.CopyValidated(utf8Topic));
            bool isNewConnection = !_connections.TryGetValue(connection, out ConnectionRoutes? routes);
            routes ??= new ConnectionRoutes();
            int index = isNewRoute || isNewConnection ? -1 : routes.IndexOf(route);
            if (index >= 0)
            {
                route.SetOptions(routes.SlotAt(index), options);
                return true;
            }

            isNew = true;

            if (routes.IsFull)
            {
                routes.Rebuild();
            }

            if (route.IsFull)
            {
                route.Rebuild(_connections);
            }

            routes.Add(route, route.Add(connection, entryIndex: routes.Used, options));
            if (isNewConnection)
            {
                _connections.TryAdd(connection, routes);
            }

            if (isNewRoute)
            {
                // The key is the topic's own array. It is not null: the topic was made from validated bytes.
                _routes.TryAdd(route.Topic.Array!, route);
            }

            return true;
        }
    }

    /// <summary>
    /// Removes a subscription under the lock.
    /// </summary>
    /// <param name="connection">
    /// The connection.
    /// </param>
    /// <param name="utf8Topic">
    /// The topic as UTF-8.
    /// </param>
    /// <returns>
    /// <see langword="false"/> when the connection was not subscribed to the topic.
    /// </returns>
    private bool Drop(MqttWireConnection connection, ReadOnlySpan<byte> utf8Topic)
    {
        lock (_gate)
        {
            return _routesByUtf8.TryGetValue(utf8Topic, out TopicRoute? route) && DropLocked(connection, route);
        }
    }

    /// <summary>
    /// Removes a connection from a route, a topic's or a group's, under the lock the caller holds.
    /// </summary>
    /// <param name="connection">
    /// The connection.
    /// </param>
    /// <param name="route">
    /// The route.
    /// </param>
    /// <returns>
    /// <see langword="false"/> when the connection was not a member of the route.
    /// </returns>
    private bool DropLocked(MqttWireConnection connection, TopicRoute route)
    {
        if (!_connections.TryGetValue(connection, out ConnectionRoutes? routes))
        {
            return false;
        }

        int index = routes.IndexOf(route);
        if (index < 0)
        {
            return false;
        }

        RemoveMember(route, routes.SlotAt(index));
        if (routes.RemoveAt(index))
        {
            _connections.TryRemove(connection, out _);
        }

        return true;
    }

    /// <summary>
    /// Takes a member out of a route, and the route out of the table when it was the last. A group that loses its
    /// last member leaves the table of groups and its topic's route, which leaves the table of topics in turn when
    /// the group was its last member. The caller holds the lock.
    /// </summary>
    /// <param name="route">
    /// The route: a topic's, or a group's.
    /// </param>
    /// <param name="slot">
    /// The member's slot.
    /// </param>
    private void RemoveMember(TopicRoute route, int slot)
    {
        if (!route.RemoveAt(slot, _connections))
        {
            return;
        }

        // The keys are the topics' own arrays. They are not null: the topics were made from validated bytes.
        if (route is ShareGroup group)
        {
            _groups.Remove(group.Topic.Array!);
            RemoveMember(group.Parent, group.ParentSlot);
            return;
        }

        _routes.TryRemove(route.Topic.Array!, out _);
    }
}
