using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using MqttWire.Codec;
using MqttWire.Server.Internal;

namespace MqttWire.Server;

/// <summary>
/// An optional table of who is subscribed to which topic, with the fan-out of a message to a topic's subscribers
/// and the retained message of each topic. A host creates one, calls it from its own <see cref="IMqttWireHandler"/>
/// after its own checks, and so keeps only its authorization:
/// <see cref="Subscribe(MqttWireConnection, string, MqttSubscribeOptions)"/> from
/// <see cref="IMqttWireHandler.OnSubscribe"/>, <see cref="Unsubscribe"/> from
/// <see cref="IMqttWireHandler.OnUnsubscribe"/>, <see cref="Retain(in MqttPublish)"/> and then
/// <see cref="PublishFrom"/> from <see cref="IMqttWireHandler.OnPublish"/>, and <see cref="Remove"/> from
/// <see cref="IMqttWireHandler.OnClosed"/>. The server itself knows nothing of it: a host that does not use one pays
/// nothing for it.
/// </summary>
/// <remarks>
/// <para>
/// It matches exact topics only. A filter with the wildcard <c>+</c> or <c>#</c> is not added; the host refuses it
/// in the SUBACK. It keeps no subscription of a connection that has ended.
/// </para>
/// <para>
/// It keeps shared subscriptions, <c>$share/{ShareName}/{topic}</c>, when
/// <see cref="MqttTopicRouterOptions.SharedSubscriptions"/> is on, and refuses them as it refuses a wildcard when it
/// is off, the default. The connections that subscribe to one such filter are a group, and each message published to
/// the topic goes to one member of each of its groups, picked by
/// <see cref="MqttTopicRouterOptions.SharedSubscriptionPolicy"/>, besides every plain subscriber of the topic (MQTT 5,
/// 4.8.2). A member that cannot take the message is passed over for the next; a message no member takes is counted
/// in <see cref="SharedMessagesDropped"/>. A member keeps a message it took: it is not handed to another member when
/// that member leaves.
/// </para>
/// <para>
/// It keeps one retained message for a topic, in memory, when the host calls <see cref="Retain(in MqttPublish)"/>,
/// up to the limits of its <see cref="MqttTopicRouterOptions"/>, and sends it to a connection that subscribes, as
/// the subscription's Retain Handling says. A host that never calls <see cref="Retain(in MqttPublish)"/> keeps
/// none, and nothing is sent at a subscribe. With <see cref="MqttTopicRouterOptions.RetainedMessageStore"/> set,
/// the retained messages also outlive the process: <see cref="LoadRetainedAsync"/> reads them at start, the router
/// writes their changes to the store in the background, and <see cref="StopRetainedAsync"/> ends that at a stop.
/// </para>
/// <para>
/// Every member may be called from any thread. The publishes, <see cref="IsSubscribed"/> and
/// <see cref="CountSubscribers"/> take no lock of the router's: finding a topic's subscribers never waits for
/// another publish or for a subscription that is changing, and
/// <see cref="MqttWireConnection.TrySend(MqttTopic, ReadOnlyMemory{byte}, MqttQoS)"/> is never called under a lock
/// of the router's. <see cref="Subscribe(MqttWireConnection, string, MqttSubscribeOptions)"/>,
/// <see cref="Unsubscribe"/> and <see cref="Remove"/> take one lock, for a few field updates, and a
/// <see cref="Retain(in MqttPublish)"/> that changes the store takes another, so a retained publish and a subscribe
/// do not wait for each other.
/// </para>
/// <para>
/// That is the table's contention, and the only one the router removes. Every
/// <see cref="MqttWireConnection.TrySend(MqttTopic, ReadOnlyMemory{byte}, MqttQoS)"/> takes the lock of its
/// connection's own send path for a moment, so two publishes that have a recipient in common still take turns at
/// that connection, as any two sends to one connection do. Publishes whose recipients differ do not meet at all.
/// </para>
/// <para>
/// A publish that runs while a subscription changes may or may not see the change: a connection can get a message
/// that was published just as it unsubscribed, and can miss one published just as it subscribed. No subscription
/// gets one publish twice, also when it is removed and made again while that publish is being sent. A connection
/// that holds several subscriptions the publish matches, its plain subscription of the topic and its membership of
/// one group or more of it, gets one copy for each, as MQTT has it; a router without shared subscriptions holds at
/// most one per connection and topic, so there no connection gets one publish twice. The one exception is a retained
/// message that is stored just as a connection subscribes: that connection can get it twice, once from the store,
/// with the retain flag 1, and once as the publish.
/// </para>
/// <para>
/// A connection that has no subscription costs the router nothing. The router keeps a subscribed connection alive
/// until <see cref="Remove"/> is called for it, so a host that subscribes a connection calls <see cref="Remove"/>
/// from its <see cref="IMqttWireHandler.OnClosed"/>. The server calls <see cref="IMqttWireHandler.OnClosed"/> only
/// for a connection that <see cref="IMqttWireHandler.OnAdmit"/> accepted: a host that subscribes a connection
/// inside <see cref="IMqttWireHandler.OnAdmit"/> does so only once it has decided to accept, and calls
/// <see cref="Remove"/> itself when it refuses or throws after subscribing, since nothing else will remove that
/// connection.
/// </para>
/// </remarks>
public sealed partial class MqttTopicRouter
{
    /// <summary>
    /// Guards every change of the table of subscriptions:
    /// <see cref="Subscribe(MqttWireConnection, string, MqttSubscribeOptions)"/>, <see cref="Unsubscribe"/> and
    /// <see cref="Remove"/> hold it, the readers do not. It is never held across a call of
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
    /// Creates a router with no subscription and no retained message, with the default limits of
    /// <see cref="MqttTopicRouterOptions"/>.
    /// </summary>
    public MqttTopicRouter()
        : this(new MqttTopicRouterOptions(), TimeProvider.System)
    {
    }

    /// <summary>
    /// Creates a router with no subscription and no retained message.
    /// </summary>
    /// <param name="options">
    /// The limits of the retained messages, and the shared subscriptions. They are read here, once: changing the
    /// object afterwards changes nothing.
    /// </param>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="options"/> is <see langword="null"/>.
    /// </exception>
    /// <exception cref="ArgumentOutOfRangeException">
    /// <see cref="MqttTopicRouterOptions.MaxRetainedMessages"/> or
    /// <see cref="MqttTopicRouterOptions.MaxRetainedBytes"/> is negative, or
    /// <see cref="MqttTopicRouterOptions.SharedSubscriptionPolicy"/> is not a member of its enumeration.
    /// </exception>
    public MqttTopicRouter(MqttTopicRouterOptions options)
        : this(options, TimeProvider.System)
    {
    }

    /// <summary>
    /// Creates a router whose retained messages expire by a clock of the caller's, for the tests.
    /// </summary>
    /// <param name="options">
    /// The limits of the retained messages, read here, once.
    /// </param>
    /// <param name="time">
    /// The clock a retained message's lifetime is counted on.
    /// </param>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="options"/> or <paramref name="time"/> is <see langword="null"/>.
    /// </exception>
    /// <exception cref="ArgumentOutOfRangeException">
    /// <see cref="MqttTopicRouterOptions.MaxRetainedMessages"/> or
    /// <see cref="MqttTopicRouterOptions.MaxRetainedBytes"/> is negative, or
    /// <see cref="MqttTopicRouterOptions.SharedSubscriptionPolicy"/> is not a member of its enumeration.
    /// </exception>
    internal MqttTopicRouter(MqttTopicRouterOptions options, TimeProvider time)
        : this(options, time, Random.Shared)
    {
    }

    /// <summary>
    /// Creates a router whose retained messages expire by a clock of the caller's, and whose groups of shared
    /// subscribers draw from a generator of the caller's, for the tests.
    /// </summary>
    /// <param name="options">
    /// The options, read here, once.
    /// </param>
    /// <param name="time">
    /// The clock a retained message's lifetime is counted on.
    /// </param>
    /// <param name="random">
    /// What <see cref="MqttSharedSubscriptionPolicy.Random"/> draws from. Called from every thread that publishes, so
    /// a generator other than <see cref="Random.Shared"/> is for tests that publish from one.
    /// </param>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="options"/>, <paramref name="time"/> or <paramref name="random"/> is <see langword="null"/>.
    /// </exception>
    /// <exception cref="ArgumentOutOfRangeException">
    /// <see cref="MqttTopicRouterOptions.MaxRetainedMessages"/> or
    /// <see cref="MqttTopicRouterOptions.MaxRetainedBytes"/> is negative, or
    /// <see cref="MqttTopicRouterOptions.SharedSubscriptionPolicy"/> is not a member of its enumeration.
    /// </exception>
    internal MqttTopicRouter(MqttTopicRouterOptions options, TimeProvider time, Random random)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(time);
        ArgumentNullException.ThrowIfNull(random);
        if (options.MaxRetainedMessages < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(options), options.MaxRetainedMessages,
                "The most retained messages a router keeps is 0 or more.");
        }

        if (options.MaxRetainedBytes < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(options), options.MaxRetainedBytes,
                "The most bytes a router's retained messages hold is 0 or more.");
        }

        if (options.SharedSubscriptionPolicy is not (MqttSharedSubscriptionPolicy.RoundRobin
            or MqttSharedSubscriptionPolicy.LeastQueued or MqttSharedSubscriptionPolicy.Random))
        {
            throw new ArgumentOutOfRangeException(nameof(options), options.SharedSubscriptionPolicy,
                "The policy of a router's shared subscriptions is one of MqttSharedSubscriptionPolicy's members.");
        }

        _maxRetainedMessages = options.MaxRetainedMessages;
        _maxRetainedBytes = options.MaxRetainedBytes;
        _time = time;
        if (options.RetainedMessageStore is { } store)
        {
            _saver = new RetainedSaver(this, store, _retainGate, time);
        }

        _routes = new(Utf8TopicComparer.Instance);
        _routesByUtf8 = _routes.GetAlternateLookup<ReadOnlySpan<byte>>();
        _retained = new(Utf8TopicComparer.Instance);
        _retainedByUtf8 = _retained.GetAlternateLookup<ReadOnlySpan<byte>>();
        _sharedSubscriptions = options.SharedSubscriptions;
        _policy = options.SharedSubscriptionPolicy;
        _random = random;
        _groups = new(Utf8TopicComparer.Instance);
        _groupsByUtf8 = _groups.GetAlternateLookup<ReadOnlySpan<byte>>();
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
    /// Sends a message a client published to every connection subscribed to its topic but one, each at the lower of
    /// the message's QoS and the QoS its subscription was granted. For a host that has a rule of its own on who gets
    /// a message back; a host that follows MQTT's No Local calls <see cref="PublishFrom"/> instead.
    /// </summary>
    /// <param name="publish">
    /// The message. Its payload is copied once, when the topic has a subscriber to send to, and every recipient
    /// shares the copy; nothing is copied for a topic nobody is subscribed to. Its properties are sent on unaltered,
    /// in the order they came, and copied with the payload when it has some
    /// (<see cref="MqttMessageProperties.CopyFrom(in MqttPublish)"/>); and what is left of its lifetime, its
    /// Message Expiry Interval, is sent with it and counted down while a delivery waits (MQTT-3.3.2-5,
    /// MQTT-3.3.2-6). A publish whose interval is 0 has expired already and is sent to nobody. The topic is not
    /// copied: every delivery uses the topic the router encoded when the topic got its first subscriber. A
    /// subscriber that asked for Retain As Published gets the message with the retain flag the publish has, and
    /// every other subscriber with the flag 0 (MQTT-3.3.1-12, MQTT-3.3.1-13). Nothing is stored: that is
    /// <see cref="Retain(in MqttPublish)"/>, which the host calls first.
    /// </param>
    /// <param name="except">
    /// A connection that does not get the message although it is subscribed, usually the publisher, whatever its
    /// subscription asked for: No Local is not looked at. <see langword="null"/> sends to every subscriber, the
    /// publisher included when it is one.
    /// </param>
    /// <returns>
    /// The number of deliveries that were taken (<see cref="MqttSendResult.Taken"/>), which means accepted, not
    /// delivered: one for each plain subscriber that took the message, and one for each group of shared subscribers
    /// one of whose members took it. Without shared subscriptions that is the number of connections that took it.
    /// 0 when nobody is subscribed. A subscriber that could not take it is skipped and the others still get it: one
    /// that has ended is not counted, and one for which the message is too large or that has fallen too far behind is
    /// closed by <see cref="MqttWireConnection.TrySend(MqttTopic, ReadOnlyMemory{byte}, MqttQoS)"/>, as that method
    /// describes; in a group the next member is tried instead. No subscriber waits for another: the call returns
    /// without waiting for the network.
    /// </returns>
    public int Publish(in MqttPublish publish, MqttWireConnection? except = null) =>
        Forward(publish, except, publisher: null);

    /// <summary>
    /// Sends a message of the host's own to every connection subscribed to a topic, each at the lower of
    /// <paramref name="qos"/> and the QoS its subscription was granted. Every subscriber gets it with the retain
    /// flag 0.
    /// </summary>
    /// <param name="topic">
    /// The topic.
    /// </param>
    /// <param name="payload">
    /// The payload. It is referenced, not copied, as by
    /// <see cref="MqttWireConnection.TrySend(MqttTopic, ReadOnlyMemory{byte}, MqttQoS)"/>: the caller must not change
    /// it afterwards.
    /// </param>
    /// <param name="qos">
    /// The QoS of the message.
    /// </param>
    /// <param name="except">
    /// A connection that does not get the message although it is subscribed, or <see langword="null"/>.
    /// </param>
    /// <returns>
    /// The number of deliveries that were taken; see
    /// <see cref="Publish(in MqttPublish, MqttWireConnection?)"/>.
    /// </returns>
    /// <exception cref="ArgumentException">
    /// <paramref name="topic"/> is the default value, which holds no topic, or <paramref name="qos"/> is not 0, 1 or
    /// 2 (the caller's bug); nothing is sent.
    /// </exception>
    public int Publish(MqttTopic topic, ReadOnlyMemory<byte> payload, MqttQoS qos, MqttWireConnection? except = null) =>
        Publish(topic, payload, qos, expiresIn: null, properties: default, except);

    /// <summary>
    /// Sends a message of the host's own with a lifetime and properties to every connection subscribed to a topic,
    /// each at the lower of <paramref name="qos"/> and the QoS its subscription was granted, such as a message
    /// <see cref="Retain(in MqttPublish, out MqttRetainedMessage)"/> handed out. Every subscriber gets it with the
    /// retain flag 0.
    /// </summary>
    /// <param name="topic">
    /// The topic.
    /// </param>
    /// <param name="payload">
    /// The payload. It is referenced, not copied: the caller must not change it afterwards.
    /// </param>
    /// <param name="qos">
    /// The QoS of the message.
    /// </param>
    /// <param name="expiresIn">
    /// The message's lifetime, counted from this call, as by
    /// <see cref="MqttWireConnection.TrySend(MqttTopic, ReadOnlyMemory{byte}, MqttQoS, bool, TimeSpan?)"/>;
    /// <see langword="null"/> for a message that does not expire. Zero or less has expired already: nobody is sent
    /// it.
    /// </param>
    /// <param name="properties">
    /// The properties every subscriber is sent; referenced, not copied. The default value sends none.
    /// </param>
    /// <param name="except">
    /// A connection that does not get the message although it is subscribed, or <see langword="null"/>.
    /// </param>
    /// <returns>
    /// The number of deliveries that were taken; see
    /// <see cref="Publish(in MqttPublish, MqttWireConnection?)"/>. 0 for a lifetime of zero or less.
    /// </returns>
    /// <exception cref="ArgumentException">
    /// <paramref name="topic"/> is the default value, which holds no topic, or <paramref name="qos"/> is not 0, 1 or
    /// 2 (the caller's bug); nothing is sent.
    /// </exception>
    public int Publish(MqttTopic topic, ReadOnlyMemory<byte> payload, MqttQoS qos, TimeSpan? expiresIn,
        MqttMessageProperties properties, MqttWireConnection? except = null)
    {
        if (topic.IsDefault)
        {
            throw new ArgumentException("The topic is the default value, which holds no topic.", nameof(topic));
        }

        if (qos > MqttQoS.ExactlyOnce)
        {
            throw new ArgumentException("The QoS is not 0, 1 or 2.", nameof(qos));
        }

        if (expiresIn <= TimeSpan.Zero)
        {
            return 0;
        }

        return _routesByUtf8.TryGetValue(topic.Utf8, out TopicRoute? route)
            ? Send(route, source: default, sourceProperties: default, payload, properties, copy: false, qos,
                retain: false, expiresIn, except, publisher: null)
            : 0;
    }

    /// <summary>
    /// Sends a message a client published to every connection subscribed to its topic, each at the lower of the
    /// message's QoS and the QoS its subscription was granted, and honours No Local: the publisher does not get its
    /// own message back when its subscription to the topic asked for that (MQTT-3.8.3-3). For
    /// <see cref="IMqttWireHandler.OnPublish"/>, after <see cref="Retain(in MqttPublish)"/>.
    /// </summary>
    /// <param name="publisher">
    /// The connection that published the message. It is left out only when it is subscribed to the topic with No
    /// Local; a publisher that is subscribed without it gets its message, and one that is not subscribed changes
    /// nothing. No Local goes by the client id, as MQTT has it: a subscriber with No Local that has the publisher's
    /// client id is left out too. That is the connection that has just taken the publisher's client id over, while
    /// the publisher is still handing its last publish on.
    /// </param>
    /// <param name="publish">
    /// The message, as for <see cref="Publish(in MqttPublish, MqttWireConnection?)"/>: the payload is copied once,
    /// for all recipients, and a subscriber that asked for Retain As Published gets the retain flag the publish has.
    /// </param>
    /// <returns>
    /// The number of deliveries that were taken; see
    /// <see cref="Publish(in MqttPublish, MqttWireConnection?)"/>.
    /// </returns>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="publisher"/> is <see langword="null"/>.
    /// </exception>
    public int PublishFrom(MqttWireConnection publisher, in MqttPublish publish)
    {
        ArgumentNullException.ThrowIfNull(publisher);
        return Forward(publish, except: null, publisher);
    }

    /// <summary>
    /// Sends a message a client published on to the subscribers of its topic, with its properties and what is left
    /// of its lifetime.
    /// </summary>
    /// <param name="publish">
    /// The message.
    /// </param>
    /// <param name="except">
    /// A member that is skipped whatever it asked for, or <see langword="null"/>.
    /// </param>
    /// <param name="publisher">
    /// The connection that published it, for No Local; or <see langword="null"/> when No Local is not looked at.
    /// </param>
    /// <returns>
    /// The number of deliveries that were taken; 0 for a topic without a subscriber, and for a publish
    /// whose Message Expiry Interval is 0, which has expired already.
    /// </returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private int Forward(in MqttPublish publish, MqttWireConnection? except, MqttWireConnection? publisher)
    {
        if (!_routesByUtf8.TryGetValue(publish.Topic, out TopicRoute? route))
        {
            return 0;
        }

        PropertyBlock properties = publish.Properties;
        if (properties.IsEmpty)
        {
            // No lifetime to read and nothing to copy: a publish without properties costs what it did.
            return Send(route, publish.Payload, PropertyBlock.Empty, payload: default, properties: default,
                copy: true, publish.QoS, publish.Retain, expiresIn: null, except, publisher);
        }

        // MQTTnet takes 0 as "no expiry"; to MQTT it is a message that has expired already, and the router drops it.
        TimeSpan? expiresIn = publish.MessageExpiryInterval;
        return expiresIn == TimeSpan.Zero
            ? 0
            : Send(route, publish.Payload, publish.Properties, payload: default, properties: default, copy: true,
                publish.QoS, publish.Retain, expiresIn, except, publisher);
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
    /// The number of connections subscribed to the topic itself now; 0 for a topic nobody is subscribed to. The
    /// members of its shared subscriptions are not counted: a group is not a subscriber of the topic. A connection
    /// that ended is counted until <see cref="Remove"/> is called for it.
    /// </returns>
    public int CountSubscribers(ReadOnlySpan<byte> utf8Topic) =>
        _routesByUtf8.TryGetValue(utf8Topic, out TopicRoute? route) ? route.CountSubscribers : 0;

    /// <summary>
    /// Hands one message to the members of a route, with no lock held.
    /// </summary>
    /// <param name="route">
    /// The route of the message's topic.
    /// </param>
    /// <param name="source">
    /// The payload as a view that is valid only during the call, when <paramref name="copy"/> is
    /// <see langword="true"/>.
    /// </param>
    /// <param name="sourceProperties">
    /// The properties of the publish, valid only during the call, when <paramref name="copy"/> is
    /// <see langword="true"/>; those that are sent on are copied with the payload.
    /// </param>
    /// <param name="payload">
    /// The payload as memory the caller keeps unchanged, when <paramref name="copy"/> is <see langword="false"/>.
    /// </param>
    /// <param name="properties">
    /// The properties the caller keeps, when <paramref name="copy"/> is <see langword="false"/>.
    /// </param>
    /// <param name="copy">
    /// Whether <paramref name="source"/> and <paramref name="sourceProperties"/> are copied, once, for the first
    /// member that is sent to.
    /// </param>
    /// <param name="qos">
    /// The QoS of the message.
    /// </param>
    /// <param name="retain">
    /// The retain flag the message was published with: a member that asked for Retain As Published is sent it, and
    /// every other member the flag 0.
    /// </param>
    /// <param name="expiresIn">
    /// What is left of the message's lifetime, more than zero; <see langword="null"/> for one that does not expire.
    /// It is counted from the start of this call, once for all the members (<see cref="FanOutLifetime"/>).
    /// </param>
    /// <param name="except">
    /// A member that is skipped whatever it asked for, or <see langword="null"/>.
    /// </param>
    /// <param name="publisher">
    /// The connection that published the message, which is skipped when it is a member that asked for No Local; or
    /// <see langword="null"/> when No Local is not looked at.
    /// </param>
    /// <returns>
    /// The number of deliveries that were taken: of the plain subscribers, and of the groups, one each.
    /// </returns>
    private int Send(TopicRoute route, ReadOnlySpan<byte> source, in PropertyBlock sourceProperties,
        ReadOnlyMemory<byte> payload, MqttMessageProperties properties, bool copy, MqttQoS qos, bool retain,
        TimeSpan? expiresIn, MqttWireConnection? except, MqttWireConnection? publisher)
    {
        MqttTopic topic = route.Topic;
        int taken = 0;
        FanOutLifetime lifetime = new(_time, expiresIn);

        // The members as they are now. One that joins meanwhile takes a slot behind these or a slot of a newer
        // array, and is not sent this message, also when it is a connection that left a slot of these a moment
        // ago, or a group made again after its last member left: no subscription gets one publish twice. One that
        // leaves meanwhile has its slot cleared, here or in a newer array; either way every slot read here is a
        // whole member or none.
        foreach (ref RouteMember member in route.Members)
        {
            object? target = Volatile.Read(ref member.Target);
            if (target is null)
            {
                continue;
            }

            // One word, read once: the QoS, the two options and the Subscription Identifier are those of one
            // subscribe. A group's is 0.
            uint options = member.Options;
            MqttWireConnection? connection = target as MqttWireConnection;
            if (IsLeftOut(target, connection, options, copy, except, publisher))
            {
                continue;
            }

            if (copy)
            {
                // One copy of each, shared by every recipient: the views are valid only during the host's
                // OnPublish, and TrySend keeps what it is given. A publish without properties copies none.
                payload = source.ToArray();
                if (!sourceProperties.IsEmpty)
                {
                    properties = MqttMessageProperties.CopyFrom(sourceProperties);
                }

                copy = false;
            }

            // A slot that holds no connection holds a group of the topic's shared subscribers, which a router
            // without them never has: one member of it is sent the message.
            MqttSendResult result = connection is not null
                ? Deliver(connection, options, topic, payload, properties, qos, retain, lifetime)
                : SendToOne((ShareGroup)target, topic, payload, properties, qos, retain, lifetime, except);

            if (result == MqttSendResult.Taken)
            {
                taken++;
            }
            else if (result == MqttSendResult.Expired)
            {
                // The lifetime has passed, and the clock does not go back: no member after this one is sent it.
                break;
            }
        }

        return taken;
    }

    /// <summary>
    /// Tells whether a publish leaves out a slot of its topic: a subscriber that is the connection left out, or that
    /// asked for No Local and is the publisher's client; or, while the payload is still to be copied, a group whose
    /// one member is the connection left out, which has nobody to send to and so is not worth the copy. A group that
    /// has another member is not left out here, whether or not that member can take the message.
    /// </summary>
    /// <param name="target">
    /// What the slot holds: a connection or a group.
    /// </param>
    /// <param name="connection">
    /// <paramref name="target"/> as a connection, or <see langword="null"/> for a group.
    /// </param>
    /// <param name="options">
    /// The subscription's options; 0 for a group.
    /// </param>
    /// <param name="copy">
    /// Whether the payload is still to be copied.
    /// </param>
    /// <param name="except">
    /// The connection left out, or <see langword="null"/>.
    /// </param>
    /// <param name="publisher">
    /// The connection that published, or <see langword="null"/> when No Local is not looked at.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the slot is skipped.
    /// </returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool IsLeftOut(object target, MqttWireConnection? connection, uint options, bool copy,
        MqttWireConnection? except, MqttWireConnection? publisher) =>
        connection is not null
            ? ReferenceEquals(connection, except)
                || ((options & SubscribeCodec.NoLocalFlag) != 0 && IsSameClient(connection, publisher))
            : copy && except is not null && !((ShareGroup)target).HasMemberBesides(except);

    /// <summary>
    /// Hands a message to one subscriber, at the lower of the message's QoS and the QoS the subscription was granted,
    /// with the retain flag of the publish when the subscription asked for Retain As Published and 0 otherwise, and
    /// with the subscription's Subscription Identifier when it has one.
    /// </summary>
    /// <param name="connection">
    /// The subscriber.
    /// </param>
    /// <param name="options">
    /// What the subscription keeps of its options and its identifier
    /// (<see cref="MqttSubscribeOptions.SubscriptionWord"/>), read once by the caller.
    /// </param>
    /// <param name="topic">
    /// The topic to send with, the route's own.
    /// </param>
    /// <param name="payload">
    /// The payload, which nobody changes.
    /// </param>
    /// <param name="properties">
    /// The properties, which nobody changes.
    /// </param>
    /// <param name="qos">
    /// The QoS of the message.
    /// </param>
    /// <param name="retain">
    /// The retain flag of the publish.
    /// </param>
    /// <param name="lifetime">
    /// The message's lifetime, started once for every recipient of the publish.
    /// </param>
    /// <returns>
    /// What <see cref="MqttWireConnection.SendRouted"/> answered.
    /// </returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static MqttSendResult Deliver(MqttWireConnection connection, uint options, MqttTopic topic,
        ReadOnlyMemory<byte> payload, MqttMessageProperties properties, MqttQoS qos, bool retain,
        in FanOutLifetime lifetime)
    {
        MqttQoS granted = (MqttQoS)(options & SubscribeCodec.QosMask);
        bool asPublished = retain && (options & SubscribeCodec.RetainAsPublishedFlag) != 0;
        return connection.SendRouted(topic, payload, qos < granted ? qos : granted, asPublished, lifetime, properties,
            options >> MqttSubscribeOptions.SubscriptionIdentifierShift);
    }

    /// <summary>
    /// Tells whether a subscriber is the client that published a message, which is what No Local goes by: MQTT
    /// names the client id, not the connection (MQTT-3.8.3-3). The two differ while a client id is being taken
    /// over: the connection that is replaced can still be handing a publish on when its replacement has subscribed,
    /// and that publish must not come back to the same client.
    /// </summary>
    /// <param name="subscriber">
    /// The subscribed connection.
    /// </param>
    /// <param name="publisher">
    /// The connection that published, or <see langword="null"/> when No Local is not looked at.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when both are one connection, or two with the same client id, compared by its
    /// characters. Only a subscriber that asked for No Local is asked, so the comparison costs the others nothing.
    /// </returns>
    private static bool IsSameClient(MqttWireConnection subscriber, MqttWireConnection? publisher) =>
        publisher is not null
        && (ReferenceEquals(subscriber, publisher)
            || string.Equals(subscriber.ClientId, publisher.ClientId, StringComparison.Ordinal));
}
