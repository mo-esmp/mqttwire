using System.Buffers;
using System.Collections.Immutable;
using BenchmarkDotNet.Attributes;
using MqttWire.Codec;
using MqttWire.Server;

namespace MqttWire.Microbench;

/// <summary>
/// Measures what a host does with one message a client published to a topic with subscribers: find them and hand
/// the message to each. <see cref="MqttTopicRouter"/> is measured against the two tables a host wrote by hand before
/// it existed, as the repository's own hosts did: the test host's dictionary under a lock, which copies the
/// recipients out for every publish, and the sample's table of immutable snapshots. The recipients are real
/// connections of a server whose links take every write at once, so the cost of the sends themselves is in all
/// three and the difference is the table's. The class is not sealed because BenchmarkDotNet generates a class that
/// derives from it.
/// </summary>
[MemoryDiagnoser]
public class RouterBenchmarks
{
    /// <summary>
    /// The topic the message is published to.
    /// </summary>
    private const string Topic = "groups/benchmark";

    /// <summary>
    /// The topic of the message, as the bytes of the packet.
    /// </summary>
    private static readonly byte[] s_topic = "groups/benchmark"u8.ToArray();

    /// <summary>
    /// The payload of the message.
    /// </summary>
    private readonly byte[] _payload = new byte[64];

    /// <summary>
    /// The properties of the PUBLISH <see cref="Router_PublishFromWithProperties"/> sends on, as the codec read them:
    /// a Message Expiry Interval and those of <see cref="BenchPackets.Properties"/>.
    /// </summary>
    private byte[] _properties = [];

    // Set in [GlobalSetup], before any benchmark runs, so it is never read as null.
    private ServerConnections _server = null!;

    // Set in [GlobalSetup], before any benchmark runs, so it is never read as null.
    private MqttWireConnection _publisher = null!;

    /// <summary>
    /// The test host's table as it was before the router.
    /// </summary>
    private readonly LockedTable _locked = new();

    /// <summary>
    /// The sample's table as it was before the router.
    /// </summary>
    private readonly SnapshotTable _snapshots = new();

    /// <summary>
    /// The router, on the server's clock, as a host's router and server share <see cref="TimeProvider.System"/>;
    /// made in setup.
    /// </summary>
    // Set in [GlobalSetup], before any benchmark runs, so it is never read as null.
    private MqttTopicRouter _router = null!;

    /// <summary>
    /// A router in which every connection is subscribed to the topic with a Subscription Identifier of its own; the
    /// subscriptions are made in setup.
    /// </summary>
    // Set in [GlobalSetup], before any benchmark runs, so it is never read as null.
    private MqttTopicRouter _identified = null!;

    /// <summary>
    /// Gets or sets the number of connections subscribed to the topic.
    /// </summary>
    [Params(1, 10, 100)]
    public int Subscribers { get; set; }

    /// <summary>
    /// Starts the server, connects the subscribers and puts each into the three tables.
    /// </summary>
    [GlobalSetup]
    public void Setup()
    {
        // A Message Expiry Interval of 3,600 seconds in front of the properties of a request.
        _properties = [0x02, 0x00, 0x00, 0x0E, 0x10, .. BenchPackets.EncodeProperties()];
        _server = new ServerConnections();
        _router = new MqttTopicRouter(new MqttTopicRouterOptions(), _server.Time);
        _identified = new MqttTopicRouter(new MqttTopicRouterOptions(), _server.Time);
        for (int i = 0; i < Subscribers; i++)
        {
            MqttWireConnection connection = _server.Connect($"c{i}");
            _publisher ??= connection;
            _locked.Subscribe(Topic, connection, MqttQoS.AtMostOnce);
            _snapshots.Join(Topic, connection, MqttQoS.AtMostOnce);
            if (!_router.Subscribe(connection, Topic, MqttQoS.AtMostOnce)
                || !_identified.Subscribe(connection, Topic,
                    new MqttSubscribeOptions(MqttQoS.AtMostOnce, subscriptionIdentifier: (uint)(16_384 + i))))
            {
                throw new InvalidOperationException("The router did not take the subscription.");
            }
        }

        // A table that did not reach every subscriber would pass for a fast one.
        if (LockedTable_Publish() != Subscribers || SnapshotTable_Publish() != Subscribers
            || Router_Publish() != Subscribers || SnapshotTable_CheckAndPublish() != Subscribers
            || Router_CheckAndPublish() != Subscribers || Router_PublishFrom() != Subscribers
            || Router_RetainThenPublishFrom() != Subscribers || Router_PublishFromWithProperties() != Subscribers
            || Router_PublishWithIdentifiers() != Subscribers)
        {
            throw new InvalidOperationException("A table did not send the message to every subscriber.");
        }
    }

    /// <summary>
    /// Ends the connections.
    /// </summary>
    [GlobalCleanup]
    public void Cleanup() => _server.Close();

    /// <summary>
    /// The test host's former handler: a string for the topic, the recipients copied into a rented array under the
    /// lock, the topic encoded again, the payload copied, and the sends.
    /// </summary>
    /// <returns>
    /// The number of connections that took the message.
    /// </returns>
    [Benchmark(Baseline = true)]
    public int LockedTable_Publish() =>
        _locked.Publish(new MqttPublish(s_topic, _payload, MqttQoS.AtMostOnce, retain: false));

    /// <summary>
    /// The sample's former handler: a string for the topic, the group's snapshot found under the lock, the payload
    /// copied, and the sends.
    /// </summary>
    /// <returns>
    /// The number of connections that took the message.
    /// </returns>
    [Benchmark]
    public int SnapshotTable_Publish() =>
        _snapshots.Publish(new MqttPublish(s_topic, _payload, MqttQoS.AtMostOnce, retain: false));

    /// <summary>
    /// The router: the route found by the topic's bytes with no lock, the payload copied, and the sends.
    /// </summary>
    /// <returns>
    /// The number of connections that took the message.
    /// </returns>
    [Benchmark]
    public int Router_Publish() =>
        _router.Publish(new MqttPublish(s_topic, _payload, MqttQoS.AtMostOnce, retain: false));

    /// <summary>
    /// The router when every subscription has a Subscription Identifier: as <see cref="Router_Publish"/>, and each
    /// subscriber's identifier is taken from the word that holds its options and written into its copy.
    /// </summary>
    /// <returns>
    /// The number of connections that took the message.
    /// </returns>
    [Benchmark]
    public int Router_PublishWithIdentifiers() =>
        _identified.Publish(new MqttPublish(s_topic, _payload, MqttQoS.AtMostOnce, retain: false));

    /// <summary>
    /// The sample's former handler with its check that the publisher has joined the group: one string for the
    /// topic, looked up in the publisher's own set and then in the table, as the sample's <c>OnPublish</c> did at
    /// 8d3eb56.
    /// </summary>
    /// <returns>
    /// The number of connections that took the message.
    /// </returns>
    [Benchmark]
    public int SnapshotTable_CheckAndPublish()
    {
        MqttPublish publish = new(s_topic, _payload, MqttQoS.AtMostOnce, retain: false);
        string topic = publish.GetTopic();
        return _snapshots.IsMember(_publisher, topic) ? _snapshots.Publish(topic, publish) : 0;
    }

    /// <summary>
    /// The sample's handler now: the router's check that the publisher is subscribed, by the topic's bytes, and the
    /// router's publish.
    /// </summary>
    /// <returns>
    /// The number of connections that took the message.
    /// </returns>
    [Benchmark]
    public int Router_CheckAndPublish()
    {
        MqttPublish publish = new(s_topic, _payload, MqttQoS.AtMostOnce, retain: false);
        return _router.IsSubscribed(_publisher, publish.Topic) ? _router.Publish(publish) : 0;
    }

    /// <summary>
    /// The router's publish that honours No Local: every subscriber's options are looked at, and the publisher,
    /// which did not ask for No Local, gets its message as the others do.
    /// </summary>
    /// <returns>
    /// The number of connections that took the message.
    /// </returns>
    [Benchmark]
    public int Router_PublishFrom() =>
        _router.PublishFrom(_publisher, new MqttPublish(s_topic, _payload, MqttQoS.AtMostOnce, retain: false));

    /// <summary>
    /// The router's publish that honours No Local, of a message with a Message Expiry Interval of an hour and the
    /// properties of a request, <see cref="BenchPackets.Properties"/>: as <see cref="Router_PublishFrom"/>, and the
    /// properties are copied once for every recipient to share, with the lifetime left. The block's presence mask
    /// is rebuilt in each invocation, a walk that the codec does while it reads a PUBLISH.
    /// </summary>
    /// <returns>
    /// The number of connections that took the message.
    /// </returns>
    [Benchmark]
    public int Router_PublishFromWithProperties() =>
        _router.PublishFrom(_publisher, new MqttPublish(s_topic, _payload, MqttQoS.AtMostOnce, retain: false,
            PropertyBlock.FromValidated(_properties)));

    /// <summary>
    /// What a host that keeps retained messages does for every publish, here for one without the retain flag: the
    /// router is asked to keep it, which it does not, and the publish is sent on.
    /// </summary>
    /// <returns>
    /// The number of connections that took the message.
    /// </returns>
    [Benchmark]
    public int Router_RetainThenPublishFrom()
    {
        MqttPublish publish = new(s_topic, _payload, MqttQoS.AtMostOnce, retain: false);
        _router.Retain(publish);
        return _router.PublishFrom(_publisher, publish);
    }

    /// <summary>
    /// The table of <c>tests/MqttWire.TestHost/ExactTopicHandler.cs</c> before the router: a dictionary of
    /// dictionaries under one lock, from which a publish copies the recipients into a rented array.
    /// </summary>
    internal sealed class LockedTable
    {
        /// <summary>
        /// Guards <see cref="_subscribers"/>.
        /// </summary>
        private readonly Lock _gate = new();

        /// <summary>
        /// For each topic, the connections subscribed to it and the QoS each was granted.
        /// </summary>
        private readonly Dictionary<string, Dictionary<MqttWireConnection, MqttQoS>> _subscribers =
            new(StringComparer.Ordinal);

        /// <summary>
        /// Subscribes a connection to a topic.
        /// </summary>
        /// <param name="topic">
        /// The topic.
        /// </param>
        /// <param name="connection">
        /// The connection.
        /// </param>
        /// <param name="qos">
        /// The QoS granted.
        /// </param>
        public void Subscribe(string topic, MqttWireConnection connection, MqttQoS qos)
        {
            lock (_gate)
            {
                if (!_subscribers.TryGetValue(topic, out Dictionary<MqttWireConnection, MqttQoS>? members))
                {
                    members = [];
                    _subscribers.Add(topic, members);
                }

                members[connection] = qos;
            }
        }

        /// <summary>
        /// Sends a message to the subscribers of its topic, as the test host's <c>OnPublish</c> did.
        /// </summary>
        /// <param name="publish">
        /// The message.
        /// </param>
        /// <returns>
        /// The number of connections that took the message.
        /// </returns>
        public int Publish(in MqttPublish publish)
        {
            string topicName = publish.GetTopic();
            Recipient[] recipients;
            int count = 0;
            lock (_gate)
            {
                if (!_subscribers.TryGetValue(topicName, out Dictionary<MqttWireConnection, MqttQoS>? members))
                {
                    return 0;
                }

                recipients = ArrayPool<Recipient>.Shared.Rent(members.Count);
                foreach (KeyValuePair<MqttWireConnection, MqttQoS> member in members)
                {
                    recipients[count++] = new Recipient(member.Key, member.Value);
                }
            }

            int taken = 0;
            try
            {
                byte[] payload = publish.Payload.ToArray();
                MqttTopic topic = MqttTopic.Create(publish.Topic);
                for (int i = 0; i < count; i++)
                {
                    MqttQoS qos = publish.QoS < recipients[i].QoS ? publish.QoS : recipients[i].QoS;
                    if (recipients[i].Connection.TrySend(topic, payload, qos) == MqttSendResult.Taken)
                    {
                        taken++;
                    }
                }
            }
            finally
            {
                ArrayPool<Recipient>.Shared.Return(recipients, clearArray: true);
            }

            return taken;
        }

        /// <summary>
        /// A connection a publish is sent to, copied out of the table.
        /// </summary>
        /// <param name="Connection">
        /// The connection.
        /// </param>
        /// <param name="QoS">
        /// The QoS granted to its subscription.
        /// </param>
        private readonly record struct Recipient(MqttWireConnection Connection, MqttQoS QoS);
    }

    /// <summary>
    /// The table of <c>samples/GroupChat</c> before the router: for each topic an immutable snapshot of its members
    /// with the topic encoded once, replaced by a join, and read under one lock; and for each connection the set of
    /// topics it joined, which the sample kept in the connection's state.
    /// </summary>
    internal sealed class SnapshotTable
    {
        /// <summary>
        /// Guards <see cref="_groups"/>.
        /// </summary>
        private readonly Lock _gate = new();

        /// <summary>
        /// Each topic's snapshot.
        /// </summary>
        private readonly Dictionary<string, Group> _groups = new(StringComparer.Ordinal);

        /// <summary>
        /// The topics each connection joined. The sample kept this set in the connection's state; a dictionary
        /// stands for it here, read without a lock as the sample read the state.
        /// </summary>
        private readonly Dictionary<MqttWireConnection, HashSet<string>> _joined = [];

        /// <summary>
        /// Adds a connection to a topic's members.
        /// </summary>
        /// <param name="topic">
        /// The topic.
        /// </param>
        /// <param name="connection">
        /// The connection.
        /// </param>
        /// <param name="qos">
        /// The QoS granted.
        /// </param>
        public void Join(string topic, MqttWireConnection connection, MqttQoS qos)
        {
            lock (_gate)
            {
                _groups[topic] = _groups.TryGetValue(topic, out Group? current)
                    ? new Group(current.Topic, current.Members.Add(new Member(connection, qos)))
                    : new Group(MqttTopic.Create(topic), [new Member(connection, qos)]);
                if (!_joined.TryGetValue(connection, out HashSet<string>? topics))
                {
                    topics = new HashSet<string>(StringComparer.Ordinal);
                    _joined.Add(connection, topics);
                }

                topics.Add(topic);
            }
        }

        /// <summary>
        /// Tells whether a connection joined a topic, as the sample's <c>OnPublish</c> asked its state.
        /// </summary>
        /// <param name="connection">
        /// The connection.
        /// </param>
        /// <param name="topic">
        /// The topic.
        /// </param>
        /// <returns>
        /// <see langword="true"/> when it did.
        /// </returns>
        public bool IsMember(MqttWireConnection connection, string topic) =>
            _joined.TryGetValue(connection, out HashSet<string>? topics) && topics.Contains(topic);

        /// <summary>
        /// Sends a message to the members of its topic, as the sample's <c>OnPublish</c> did: with the one string
        /// it made of the topic.
        /// </summary>
        /// <param name="publish">
        /// The message.
        /// </param>
        /// <returns>
        /// The number of connections that took the message.
        /// </returns>
        public int Publish(in MqttPublish publish) => Publish(publish.GetTopic(), publish);

        /// <summary>
        /// Sends a message to the members of its topic, which the caller has already made a string of.
        /// </summary>
        /// <param name="topic">
        /// The message's topic, as the string the sample's <c>OnPublish</c> made once and used for both of its
        /// lookups.
        /// </param>
        /// <param name="publish">
        /// The message.
        /// </param>
        /// <returns>
        /// The number of connections that took the message.
        /// </returns>
        public int Publish(string topic, in MqttPublish publish)
        {
            Group? found;
            lock (_gate)
            {
                found = _groups.GetValueOrDefault(topic);
            }

            if (found is null)
            {
                return 0;
            }

            int taken = 0;
            byte[] payload = publish.Payload.ToArray();
            foreach (Member member in found.Members)
            {
                MqttQoS qos = publish.QoS < member.QoS ? publish.QoS : member.QoS;
                if (member.Connection.TrySend(found.Topic, payload, qos) == MqttSendResult.Taken)
                {
                    taken++;
                }
            }

            return taken;
        }

        /// <summary>
        /// One member of a topic.
        /// </summary>
        /// <param name="Connection">
        /// The connection.
        /// </param>
        /// <param name="QoS">
        /// The QoS granted.
        /// </param>
        private readonly record struct Member(MqttWireConnection Connection, MqttQoS QoS);

        /// <summary>
        /// A topic's members at one moment.
        /// </summary>
        /// <param name="topic">
        /// The topic, encoded once.
        /// </param>
        /// <param name="members">
        /// The members.
        /// </param>
        private sealed class Group(MqttTopic topic, ImmutableArray<Member> members)
        {
            /// <summary>
            /// Gets the topic.
            /// </summary>
            public MqttTopic Topic { get; } = topic;

            /// <summary>
            /// Gets the members.
            /// </summary>
            public ImmutableArray<Member> Members { get; } = members;
        }
    }
}
