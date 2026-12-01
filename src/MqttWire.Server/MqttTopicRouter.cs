using System.Collections.Concurrent;
using MqttWire.Server.Internal;

namespace MqttWire.Server;

/// <summary>
/// An optional table of who is subscribed to which topic, with the fan-out of a message to a topic's subscribers. A
/// host creates one, calls it from its own <see cref="IMqttWireHandler"/> after its own checks, and so keeps only
/// its authorization: <see cref="Subscribe"/> from <see cref="IMqttWireHandler.OnSubscribe"/>,
/// <see cref="Unsubscribe"/> from <see cref="IMqttWireHandler.OnUnsubscribe"/>,
/// <see cref="Publish(in MqttPublish, MqttWireConnection?)"/> from <see cref="IMqttWireHandler.OnPublish"/> and
/// <see cref="Remove"/> from <see cref="IMqttWireHandler.OnClosed"/>. The server itself knows nothing of it: a host
/// that does not use one pays nothing for it.
/// </summary>
/// <remarks>
/// <para>
/// It matches exact topics only. A filter with the wildcard <c>+</c> or <c>#</c>, and a shared subscription
/// (<c>$share/...</c>), is not added; the host refuses it in the SUBACK. It keeps no retained message and no
/// subscription of a connection that has ended.
/// </para>
/// <para>
/// Every member may be called from any thread. <see cref="Publish(in MqttPublish, MqttWireConnection?)"/>,
/// <see cref="Publish(MqttTopic, ReadOnlyMemory{byte}, MqttQoS, MqttWireConnection?)"/>, <see cref="IsSubscribed"/>
/// and <see cref="CountSubscribers"/> take no lock of the router's: finding a topic's subscribers never waits for
/// another publish or for a subscription that is changing, and <see cref="MqttWireConnection.TrySend(MqttTopic, ReadOnlyMemory{byte}, MqttQoS)"/> is never
/// called under a lock of the router's. <see cref="Subscribe"/>, <see cref="Unsubscribe"/> and
/// <see cref="Remove"/> take one lock, for a few field updates.
/// </para>
/// <para>
/// That is the table's contention, and the only one the router removes. Every
/// <see cref="MqttWireConnection.TrySend(MqttTopic, ReadOnlyMemory{byte}, MqttQoS)"/> takes the lock of its connection's own send path for a moment, so two
/// publishes that have a recipient in common still take turns at that connection, as any two sends to one
/// connection do. Publishes whose recipients differ do not meet at all.
/// </para>
/// <para>
/// A publish that runs while a subscription changes may or may not see the change: a connection can get a message
/// that was published just as it unsubscribed, and can miss one published just as it subscribed. No connection
/// gets one publish twice, also when it unsubscribes and subscribes again while that publish is being sent.
/// </para>
/// <para>
/// A connection that has no subscription costs the router nothing. The router keeps a subscribed connection alive
/// until <see cref="Remove"/> is called for it, so a host that calls <see cref="Subscribe"/> calls
/// <see cref="Remove"/> from its <see cref="IMqttWireHandler.OnClosed"/>. The server calls
/// <see cref="IMqttWireHandler.OnClosed"/> only for a connection that <see cref="IMqttWireHandler.OnAdmit"/>
/// accepted: a host that subscribes a connection inside <see cref="IMqttWireHandler.OnAdmit"/> does so only once it
/// has decided to accept, and calls <see cref="Remove"/> itself when it refuses or throws after subscribing, since
/// nothing else will remove that connection.
/// </para>
/// </remarks>
public sealed partial class MqttTopicRouter
{
    /// <summary>
    /// Guards every change of the table: <see cref="Subscribe"/>, <see cref="Unsubscribe"/> and <see cref="Remove"/>
    /// hold it, the readers do not. It is never held across a call of
    /// <see cref="MqttWireConnection.TrySend(MqttTopic, ReadOnlyMemory{byte}, MqttQoS)"/> or of the host's code.
    /// </summary>
    private readonly Lock _gate = new();

    /// <summary>
    /// The route of every topic that has a subscriber, by the topic's UTF-8 bytes; the key is the array the route's
    /// <see cref="MqttTopic"/> keeps. Changed under <see cref="_gate"/>, read with no lock.
    /// </summary>
    private readonly ConcurrentDictionary<byte[], TopicRoute> _routes;

    /// <summary>
    /// <see cref="_routes"/>, looked up by a span of UTF-8 bytes, so that finding the route of a publish makes
    /// neither a string nor an array.
    /// </summary>
    private readonly ConcurrentDictionary<byte[], TopicRoute>.AlternateLookup<ReadOnlySpan<byte>> _routesByUtf8;

    /// <summary>
    /// The subscriptions of every connection that has one. Changed under <see cref="_gate"/>, read with no lock.
    /// </summary>
    private readonly ConcurrentDictionary<MqttWireConnection, ConnectionRoutes> _connections = new();

    /// <summary>
    /// Creates a router with no subscription.
    /// </summary>
    public MqttTopicRouter()
    {
        _routes = new(Utf8TopicComparer.Instance);
        _routesByUtf8 = _routes.GetAlternateLookup<ReadOnlySpan<byte>>();
    }

    /// <summary>
    /// Gets the number of topics that have a subscriber, for the tests. It locks the whole table for a moment.
    /// </summary>
    internal int TopicCount => _routes.Count;

    /// <summary>
    /// Gets the number of connections that have a subscription, for the tests. It locks the whole table for a
    /// moment.
    /// </summary>
    internal int ConnectionCount => _connections.Count;

    /// <summary>
    /// Sends a message a client published to every connection subscribed to its topic, each at the lower of the
    /// message's QoS and the QoS its subscription was granted. For <see cref="IMqttWireHandler.OnPublish"/>.
    /// </summary>
    /// <param name="publish">
    /// The message. Its payload is copied once, when the topic has a subscriber to send to, and every recipient
    /// shares the copy; nothing is copied for a topic nobody is subscribed to. The topic is not copied: every
    /// delivery uses the topic the router encoded when the topic got its first subscriber.
    /// </param>
    /// <param name="except">
    /// A connection that does not get the message although it is subscribed, usually the publisher; or
    /// <see langword="null"/> to send to every subscriber, the publisher included when it is one.
    /// </param>
    /// <returns>
    /// The number of connections that took the message (<see cref="MqttSendResult.Taken"/>), which means accepted,
    /// not delivered; 0 when nobody is subscribed. A subscriber that could not take it is skipped and the others
    /// still get it: one that has ended is not counted, and one for which the message is too large or that has
    /// fallen too far behind is closed by <see cref="MqttWireConnection.TrySend(MqttTopic, ReadOnlyMemory{byte}, MqttQoS)"/>, as that method describes. No
    /// subscriber waits for another: the call returns without waiting for the network.
    /// </returns>
    public int Publish(in MqttPublish publish, MqttWireConnection? except = null) =>
        _routesByUtf8.TryGetValue(publish.Topic, out TopicRoute? route)
            ? Send(route, publish.Payload, payload: default, copy: true, publish.QoS, except)
            : 0;

    /// <summary>
    /// Sends a message of the host's own to every connection subscribed to a topic, each at the lower of
    /// <paramref name="qos"/> and the QoS its subscription was granted.
    /// </summary>
    /// <param name="topic">
    /// The topic.
    /// </param>
    /// <param name="payload">
    /// The payload. It is referenced, not copied, as by <see cref="MqttWireConnection.TrySend(MqttTopic, ReadOnlyMemory{byte}, MqttQoS)"/>: the caller must
    /// not change it afterwards.
    /// </param>
    /// <param name="qos">
    /// The QoS of the message.
    /// </param>
    /// <param name="except">
    /// A connection that does not get the message although it is subscribed, or <see langword="null"/>.
    /// </param>
    /// <returns>
    /// The number of connections that took the message; see
    /// <see cref="Publish(in MqttPublish, MqttWireConnection?)"/>.
    /// </returns>
    /// <exception cref="ArgumentException">
    /// <paramref name="topic"/> is the default value, which holds no topic, or <paramref name="qos"/> is not 0, 1 or
    /// 2 (the caller's bug); nothing is sent.
    /// </exception>
    public int Publish(MqttTopic topic, ReadOnlyMemory<byte> payload, MqttQoS qos, MqttWireConnection? except = null)
    {
        if (topic.IsDefault)
        {
            throw new ArgumentException("The topic is the default value, which holds no topic.", nameof(topic));
        }

        if (qos > MqttQoS.ExactlyOnce)
        {
            throw new ArgumentException("The QoS is not 0, 1 or 2.", nameof(qos));
        }

        return _routesByUtf8.TryGetValue(topic.Utf8, out TopicRoute? route)
            ? Send(route, source: default, payload, copy: false, qos, except)
            : 0;
    }

    /// <summary>
    /// Tells whether a connection is subscribed to a topic, for a host that lets only subscribers publish. It takes
    /// no lock and makes no string.
    /// </summary>
    /// <param name="connection">
    /// The connection.
    /// </param>
    /// <param name="utf8Topic">
    /// The topic as UTF-8 bytes, such as <see cref="MqttPublish.Topic"/>.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the connection is subscribed to exactly this topic. The time it takes grows with
    /// the number of subscriptions the connection holds, not with the number of subscribers of the topic.
    /// </returns>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="connection"/> is <see langword="null"/>.
    /// </exception>
    public bool IsSubscribed(MqttWireConnection connection, ReadOnlySpan<byte> utf8Topic)
    {
        ArgumentNullException.ThrowIfNull(connection);
        if (!_routesByUtf8.TryGetValue(utf8Topic, out TopicRoute? route)
            || !_connections.TryGetValue(connection, out ConnectionRoutes? routes))
        {
            return false;
        }

        // A volatile read, as the entry's route is written: an entry appended in place by another thread is seen
        // as soon as it is there, on every processor.
        foreach (ref RouteEntry entry in routes.Entries.AsSpan())
        {
            if (ReferenceEquals(Volatile.Read(ref entry.Route), route))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Counts the connections subscribed to a topic. It takes no lock.
    /// </summary>
    /// <param name="utf8Topic">
    /// The topic as UTF-8 bytes.
    /// </param>
    /// <returns>
    /// The number of subscribed connections now; 0 for a topic nobody is subscribed to. A connection that ended is
    /// counted until <see cref="Remove"/> is called for it.
    /// </returns>
    public int CountSubscribers(ReadOnlySpan<byte> utf8Topic) =>
        _routesByUtf8.TryGetValue(utf8Topic, out TopicRoute? route) ? route.Live : 0;

    /// <summary>
    /// Hands one message to every member of a route but one, with no lock held.
    /// </summary>
    /// <param name="route">
    /// The route of the message's topic.
    /// </param>
    /// <param name="source">
    /// The payload as a view that is valid only during the call, when <paramref name="copy"/> is
    /// <see langword="true"/>.
    /// </param>
    /// <param name="payload">
    /// The payload as memory the caller keeps unchanged, when <paramref name="copy"/> is <see langword="false"/>.
    /// </param>
    /// <param name="copy">
    /// Whether <paramref name="source"/> is copied, once, for the first member that is sent to.
    /// </param>
    /// <param name="qos">
    /// The QoS of the message.
    /// </param>
    /// <param name="except">
    /// The member that is skipped, or <see langword="null"/>.
    /// </param>
    /// <returns>
    /// The number of members that took the message.
    /// </returns>
    private static int Send(TopicRoute route, ReadOnlySpan<byte> source, ReadOnlyMemory<byte> payload, bool copy,
        MqttQoS qos, MqttWireConnection? except)
    {
        MqttTopic topic = route.Topic;
        int taken = 0;
        // The members as they are now. One that joins meanwhile takes a slot behind these or a slot of a newer
        // array, and is not sent this message, also when it is a connection that left a slot of these a moment
        // ago: nobody gets one publish twice. One that leaves meanwhile has its slot cleared, here or in a newer
        // array; either way every slot read here is a whole member or none.
        foreach (ref RouteMember member in route.Members)
        {
            MqttWireConnection? connection = Volatile.Read(ref member.Connection);
            if (connection is null || ReferenceEquals(connection, except))
            {
                continue;
            }

            if (copy)
            {
                // One copy, shared by every recipient: the view is valid only during the host's OnPublish, and
                // TrySend keeps what it is given.
                payload = source.ToArray();
                copy = false;
            }

            MqttQoS granted = member.QoS;
            if (connection.TrySend(topic, payload, qos < granted ? qos : granted) == MqttSendResult.Taken)
            {
                taken++;
            }
        }

        return taken;
    }
}
