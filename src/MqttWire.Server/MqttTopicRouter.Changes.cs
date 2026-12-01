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
    /// Subscribes a connection to an exact topic, or replaces the QoS of the subscription it has. For
    /// <see cref="IMqttWireHandler.OnSubscribe"/>, after the host's own check; a host may also call it of its own
    /// accord, from <see cref="IMqttWireHandler.OnAdmit"/> on.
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
    /// The filter the client asked for. Only an exact topic is added.
    /// </param>
    /// <param name="qos">
    /// The QoS granted: a message goes to the connection at the lower of this and its own QoS. The QoS the client
    /// asked for is a correct value: the server lowers both the SUBACK and every delivery to its
    /// <see cref="MqttWireServerOptions.MaxQoS"/>.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the connection is subscribed to the topic now. <see langword="false"/> when
    /// nothing changed, because the filter is not a topic a message can be sent to (it holds the wildcard <c>+</c> or
    /// <c>#</c>, is a shared subscription, is empty or over 65,526 UTF-8 bytes, or holds U+0000 or an unpaired
    /// surrogate), or because the connection is closing or has ended, so that a subscription that would never be
    /// removed is never added. A host answers a <see langword="false"/> with a refusal such as
    /// <see cref="MqttReasonCode.WildcardSubscriptionsNotSupported"/>.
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

        if (topicFilter.Length > ServerLimits.MaxTopicBytes)
        {
            // Every character is at least one byte of UTF-8.
            return false;
        }

        byte[]? rented = RentForFilter(topicFilter);
        try
        {
            Span<byte> utf8 = rented is null ? stackalloc byte[TopicChecks.StackTopicBytes] : rented;
            return TryEncodeExactTopic(topicFilter, utf8, out int length) && Add(connection, utf8[..length], qos);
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
    /// Removes a connection's subscription to a topic. For <see cref="IMqttWireHandler.OnUnsubscribe"/>.
    /// </summary>
    /// <param name="connection">
    /// The connection that unsubscribed.
    /// </param>
    /// <param name="topicFilter">
    /// The filter the client removed.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the subscription was there and is removed; <see langword="false"/> when the
    /// connection was not subscribed to the topic, which changes nothing.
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
            return TryEncodeExactTopic(topicFilter, utf8, out int length) && Drop(connection, utf8[..length]);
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
    /// Removes every subscription of a connection. For <see cref="IMqttWireHandler.OnClosed"/>: the router keeps a
    /// subscribed connection, and sends to it, until this is called.
    /// </summary>
    /// <param name="connection">
    /// The connection that ended.
    /// </param>
    /// <returns>
    /// The number of subscriptions removed; 0 for a connection that had none.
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
    /// Encodes a filter and tells whether it is an exact topic the router can keep: a topic a message can be sent
    /// to, and not a shared subscription, whose filter a publish would never match as a topic.
    /// </summary>
    /// <param name="topicFilter">
    /// The filter.
    /// </param>
    /// <param name="destination">
    /// Where the UTF-8 bytes are written: three bytes for each character of the filter, or
    /// <see cref="ServerLimits.MaxTopicBytes"/> when that is less; a filter that does not fit is not a topic the
    /// router keeps.
    /// </param>
    /// <param name="written">
    /// The number of bytes written; meaningless when the result is <see langword="false"/>.
    /// </param>
    /// <returns>
    /// <see langword="true"/> for an exact topic.
    /// </returns>
    private static bool TryEncodeExactTopic(string topicFilter, Span<byte> destination, out int written) =>
        MqttTopic.TryEncode(topicFilter, destination, out written) && !Topics.IsShared(destination[..written]);

    /// <summary>
    /// Adds a subscription, or replaces its QoS, under the lock.
    /// </summary>
    /// <param name="connection">
    /// The subscribing connection.
    /// </param>
    /// <param name="utf8Topic">
    /// The topic as UTF-8, already validated.
    /// </param>
    /// <param name="qos">
    /// The QoS granted.
    /// </param>
    /// <returns>
    /// <see langword="false"/> when the connection is closing or has ended; nothing changes then.
    /// </returns>
    private bool Add(MqttWireConnection connection, ReadOnlySpan<byte> utf8Topic, MqttQoS qos)
    {
        lock (_gate)
        {
            // A connection moves to Closing before its OnClosed is called, and never back. So whichever of this
            // and the host's Remove takes the lock second finds the other's work: nothing is added behind a Remove.
            if (connection.StateNow >= ConnectionState.Closing)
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
                route.SetQoS(routes.SlotAt(index), qos);
                return true;
            }

            if (routes.IsFull)
            {
                routes.Rebuild();
            }

            if (route.IsFull)
            {
                route.Rebuild(_connections);
            }

            routes.Add(route, route.Add(connection, entryIndex: routes.Used, qos));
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
            if (!_routesByUtf8.TryGetValue(utf8Topic, out TopicRoute? route)
                || !_connections.TryGetValue(connection, out ConnectionRoutes? routes))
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
    }

    /// <summary>
    /// Takes a member out of a route, and the route out of the table when it was the last. The caller holds the
    /// lock.
    /// </summary>
    /// <param name="route">
    /// The route.
    /// </param>
    /// <param name="slot">
    /// The member's slot.
    /// </param>
    private void RemoveMember(TopicRoute route, int slot)
    {
        if (route.RemoveAt(slot, _connections))
        {
            // The key is the topic's own array. It is not null: the topic was made from validated bytes.
            _routes.TryRemove(route.Topic.Array!, out _);
        }
    }
}
