using System.Collections.Concurrent;
using MqttWire.Codec;
using MqttWire.Server.Internal;

namespace MqttWire.Server;

/// <summary>
/// The retained messages of the router: the one message kept for each topic, its limits and its lifetime, and what a
/// subscribe is sent of it.
/// </summary>
public sealed partial class MqttTopicRouter
{
    /// <summary>
    /// The most retained messages one subscribe sends: the first, and those that replaced it while the subscribe
    /// ran. A topic that changes without pause cannot fill a subscriber's queue.
    /// </summary>
    private const int MaxRetainedSends = 8;

    /// <summary>
    /// Guards every change of <see cref="_retained"/>, and the two counts beside it. It is another lock than
    /// <see cref="_gate"/>, so a retained publish and a subscribe do not wait for each other, and it is never held
    /// across a call of <see cref="MqttWireConnection.TrySend(MqttTopic, ReadOnlyMemory{byte}, MqttQoS)"/> or of the
    /// host's code.
    /// </summary>
    private readonly Lock _retainGate = new();

    /// <summary>
    /// The retained message of every topic that has one, by the topic's UTF-8 bytes; the key is the array the
    /// message's <see cref="MqttTopic"/> keeps. Changed under <see cref="_retainGate"/>, read with no lock.
    /// </summary>
    private readonly ConcurrentDictionary<byte[], RetainedMessage> _retained;

    /// <summary>
    /// <see cref="_retained"/>, looked up by a span of UTF-8 bytes, so that the topic of a publish or of a
    /// subscribe finds its message without a string or an array being made.
    /// </summary>
    private readonly ConcurrentDictionary<byte[], RetainedMessage>.AlternateLookup<ReadOnlySpan<byte>> _retainedByUtf8;

    /// <summary>
    /// The clock a message's lifetime is counted on.
    /// </summary>
    private readonly TimeProvider _time;

    /// <summary>
    /// The most messages that are kept (<see cref="MqttTopicRouterOptions.MaxRetainedMessages"/>).
    /// </summary>
    private readonly int _maxRetainedMessages;

    /// <summary>
    /// The most bytes the messages hold together (<see cref="MqttTopicRouterOptions.MaxRetainedBytes"/>).
    /// </summary>
    private readonly long _maxRetainedBytes;

    /// <summary>
    /// The number of messages in <see cref="_retained"/>. Written under <see cref="_retainGate"/>, with a volatile
    /// write; read with no lock by a subscribe, which looks nothing up while it is 0.
    /// </summary>
    private int _retainedCount;

    /// <summary>
    /// The bytes the messages in <see cref="_retained"/> count with (<see cref="RetainedMessage.Charge"/>). Written
    /// under <see cref="_retainGate"/>.
    /// </summary>
    private long _retainedBytes;

    /// <summary>
    /// The number of messages in <see cref="_retained"/> that have a lifetime. Written and read under
    /// <see cref="_retainGate"/>. While it is 0, nothing that is kept can have expired.
    /// </summary>
    private int _expiringCount;

    /// <summary>
    /// A timestamp of <see cref="_time"/> that is not later than the end of any lifetime of a message in
    /// <see cref="_retained"/>: the earliest of them when the store last looked through all of them, and the earlier
    /// of that and every lifetime stored since. Before it, no message can have expired. A message that leaves does
    /// not move it, so it can be too early, never too late; the next pass sets it right. Written and read under
    /// <see cref="_retainGate"/>.
    /// </summary>
    private long _earliestExpiry = RetainedMessage.Never;

    /// <summary>
    /// How often the store has looked through all its messages for those past their lifetime. Written under
    /// <see cref="_retainGate"/>.
    /// </summary>
    private int _sweeps;

    /// <summary>
    /// Gets how often the store has looked through all its messages for those past their lifetime, for the tests:
    /// it does so only for a message it would otherwise refuse, and only when a lifetime has passed.
    /// </summary>
    internal int RetainedSweeps => Volatile.Read(ref _sweeps);

    /// <summary>
    /// Gets the number of topics that have a retained message, for the tests. A message whose lifetime has passed is
    /// counted until it is taken out.
    /// </summary>
    internal int RetainedCount => Volatile.Read(ref _retainedCount);

    /// <summary>
    /// Gets the bytes the retained messages count with against the limit, for the tests.
    /// </summary>
    internal long RetainedBytes => Volatile.Read(ref _retainedBytes);

    /// <summary>
    /// Keeps a message a client published as the retained message of its topic, when the publish has the retain
    /// flag. For <see cref="IMqttWireHandler.OnPublish"/>, before the publish is sent on with
    /// <see cref="PublishFrom"/>; a host that writes retained messages to a storage of its own calls
    /// <see cref="Retain(in MqttPublish, out MqttRetainedMessage)"/> instead, which also hands out what was kept.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Call it before the publish is sent on: a message is then in the store before it reaches the subscribers, so
    /// a connection that subscribes at that moment gets it one way or the other.
    /// </para>
    /// <para>
    /// After <see cref="MqttRetainResult.Full"/>, do not send the publish on, and refuse it, with
    /// <see cref="MqttReasonCode.QuotaExceeded"/> for one. The store still holds the message it had for the topic,
    /// and that is what the next subscriber is sent: a publish that went to the subscribers and was not kept would
    /// leave them with one message and the next subscriber with another, and its publisher with an acknowledgement
    /// for a message that was not kept. The server sends the refusal in the form the QoS has, a PUBACK or a PUBREC;
    /// a QoS 0 publish has no answer and is dropped.
    /// </para>
    /// <para>
    /// A message that carries a Message Expiry Interval (<see cref="MqttPublish.MessageExpiryInterval"/>) is kept
    /// until that time has passed, counted from this call. After that no subscriber is sent it. It is taken out of
    /// the store, and out of the limits, when it is next looked at: by a subscribe or a retained publish for its
    /// topic, or by a call that would otherwise be <see cref="MqttRetainResult.Full"/>. A subscriber is sent what is
    /// left of the lifetime as the message's Message Expiry Interval.
    /// </para>
    /// <para>
    /// The message keeps its other properties, unaltered, and a later subscriber is sent them with it. They count
    /// against <see cref="MqttTopicRouterOptions.MaxRetainedBytes"/> with the topic and the payload.
    /// </para>
    /// </remarks>
    /// <param name="publish">
    /// The message. Its payload and its properties are copied when it is kept; the topic is copied once, for the
    /// first message of a topic.
    /// </param>
    /// <returns>
    /// <see cref="MqttRetainResult.NotRetained"/> for a publish without the retain flag, so that a host may call
    /// this for every publish, and for a topic the router adds no subscription for (one over 65,526 bytes, or one
    /// that begins with <c>$share/</c>). <see cref="MqttRetainResult.Stored"/> when the message is now the topic's
    /// retained message. <see cref="MqttRetainResult.Cleared"/> when an empty payload, or a lifetime of zero, removed
    /// the topic's message. <see cref="MqttRetainResult.Unchanged"/> when the store is as it was: the payload, the
    /// QoS and the properties are those of the message that is kept and neither has a lifetime, or there was no
    /// message to remove.
    /// <see cref="MqttRetainResult.Full"/> when the message would take the store past a limit: nothing changed, and
    /// the message that was kept for the topic stays. It never throws for a publish, which comes from a client, but
    /// for a router with a store whose load has not succeeded.
    /// </returns>
    /// <exception cref="InvalidOperationException">
    /// The router has a store (<see cref="MqttTopicRouterOptions.RetainedMessageStore"/>) and
    /// <see cref="LoadRetainedAsync"/> has not succeeded: the host's bug, whatever the message, also one that would
    /// be <see cref="MqttRetainResult.Full"/>; nothing changes. A publish answered
    /// <see cref="MqttRetainResult.NotRetained"/> returns as without a store.
    /// </exception>
    public MqttRetainResult Retain(in MqttPublish publish) => Retain(publish, out _);

    /// <summary>
    /// Keeps a message a client published as the retained message of its topic, as
    /// <see cref="Retain(in MqttPublish)"/> does, and hands out the message as the router keeps it. For a host that
    /// writes retained messages to a storage of its own.
    /// </summary>
    /// <remarks>
    /// <para>
    /// A host that sets <see cref="MqttTopicRouterOptions.RetainedMessageStore"/> needs none of this: the router
    /// writes the change itself, and <see cref="Retain(in MqttPublish)"/> is enough. This overload is for a host
    /// that keeps a storage of its own beside the router.
    /// </para>
    /// <para>
    /// Such a host hands <paramref name="stored"/> to its own writer for <see cref="MqttRetainResult.Stored"/>, which
    /// writes the topic (<see cref="MqttTopic.Utf8"/>), the payload, the QoS, the properties and, for a message with
    /// a lifetime, the time it ends; for <see cref="MqttRetainResult.Cleared"/> it hands over the topic, to be
    /// deleted. The other results are nothing to write. The writer does its work off the read path, since
    /// <see cref="IMqttWireHandler.OnPublish"/> must return quickly: the router neither waits for that write nor
    /// knows of it. At start, before it takes connections, the host gives each record to
    /// <see cref="Retain(MqttTopic, ReadOnlySpan{byte}, MqttQoS, TimeSpan?, MqttMessageProperties)"/>.
    /// </para>
    /// <para>
    /// Two clients that retain on one topic at the same moment can reach the host's writer in the other order than
    /// the router's store. A host that cannot have that takes a lock of its own around this call and the hand-over
    /// to its writer, and lets it go before it sends the publish on.
    /// </para>
    /// </remarks>
    /// <param name="publish">
    /// The message, as for <see cref="Retain(in MqttPublish)"/>.
    /// </param>
    /// <param name="stored">
    /// For <see cref="MqttRetainResult.Stored"/> and <see cref="MqttRetainResult.Unchanged"/>, the message the topic
    /// has after the call; for <see cref="MqttRetainResult.Cleared"/>, the topic of the message that was removed,
    /// with an empty payload; otherwise the default value, whose topic is empty, as for an
    /// <see cref="MqttRetainResult.Unchanged"/> that found no message to remove. Every part of it stays valid after
    /// the handler returns: the topic and the payload are the router's own, so the host copies neither again.
    /// </param>
    /// <returns>
    /// As <see cref="Retain(in MqttPublish)"/>.
    /// </returns>
    /// <exception cref="InvalidOperationException">
    /// As for <see cref="Retain(in MqttPublish)"/>: a store is set and its load has not succeeded.
    /// </exception>
    public MqttRetainResult Retain(in MqttPublish publish, out MqttRetainedMessage stored)
    {
        stored = default;
        return publish.Retain
            ? Keep(publish.Topic, topic: default, publish.Payload, publish.QoS, publish.MessageExpiryInterval,
                publish.Properties, ownProperties: default, out stored)
            : MqttRetainResult.NotRetained;
    }

    /// <summary>
    /// Keeps a message of the host's own as the retained message of a topic: one the host loads from a storage of
    /// its own at start, or one it sets itself. There is no retain flag to look at: a payload is kept, and an empty
    /// one removes the topic's message.
    /// </summary>
    /// <param name="topic">
    /// The topic.
    /// </param>
    /// <param name="payload">
    /// The payload. It is copied, unlike by
    /// <see cref="MqttWireConnection.TrySend(MqttTopic, ReadOnlyMemory{byte}, MqttQoS)"/>: the caller may change or
    /// reuse its buffer as soon as the call returns.
    /// </param>
    /// <param name="qos">
    /// The QoS of the message: a subscriber is sent it at the lower of this and the QoS of its subscription.
    /// </param>
    /// <param name="expiresIn">
    /// What is left of the message's lifetime, counted from this call; <see langword="null"/> for a message that
    /// does not expire. Zero or less is a message that has expired already: the topic's message is removed, as by an
    /// empty payload.
    /// </param>
    /// <param name="properties">
    /// The properties a subscriber is sent with the message, such as those
    /// <see cref="MqttRetainedMessage.Properties"/> handed out and the host made again with
    /// <see cref="MqttMessageProperties.Create"/>; kept as they are, not copied. The default value keeps none.
    /// </param>
    /// <returns>
    /// As <see cref="Retain(in MqttPublish)"/>, without the case of the retain flag:
    /// <see cref="MqttRetainResult.Stored"/>, <see cref="MqttRetainResult.Unchanged"/>,
    /// <see cref="MqttRetainResult.Cleared"/> or <see cref="MqttRetainResult.Full"/>, and
    /// <see cref="MqttRetainResult.NotRetained"/> for a topic that begins with <c>$share/</c>, which the router adds
    /// no subscription for.
    /// </returns>
    /// <exception cref="ArgumentException">
    /// <paramref name="topic"/> is the default value, which holds no topic, or <paramref name="qos"/> is not 0, 1 or
    /// 2 (the caller's bug); nothing changes.
    /// </exception>
    /// <exception cref="InvalidOperationException">
    /// As for <see cref="Retain(in MqttPublish)"/>: a store is set and its load has not succeeded.
    /// </exception>
    public MqttRetainResult Retain(MqttTopic topic, ReadOnlySpan<byte> payload, MqttQoS qos,
        TimeSpan? expiresIn = null, MqttMessageProperties properties = default)
    {
        if (topic.IsDefault)
        {
            throw new ArgumentException("The topic is the default value, which holds no topic.", nameof(topic));
        }

        if (qos > MqttQoS.ExactlyOnce)
        {
            throw new ArgumentException("The QoS is not 0, 1 or 2.", nameof(qos));
        }

        return Keep(topic.Utf8, topic, payload, qos, expiresIn, PropertyBlock.FromValidated(properties.Span),
            properties, out _);
    }

    /// <summary>
    /// Adds or replaces a subscription and sends the topic's retained message as the options say, with no lock held
    /// while it sends.
    /// </summary>
    /// <remarks>
    /// A connection that is not subscribed yet is sent the retained message before its subscription is made: no
    /// publish reaches a subscription that is not there, so none is handed to the connection before the retained
    /// message. A publisher stores a message and then sends it, and the store is read again here once the
    /// subscription is there: a message stored before that read is found by it, and one stored after it is sent by
    /// its publisher to the subscription. So no stored message is missed. After every send behind the adding the
    /// store is read once more, since the message may have been replaced while the send was on its way.
    /// </remarks>
    /// <param name="connection">
    /// The subscribing connection.
    /// </param>
    /// <param name="utf8Topic">
    /// The topic as UTF-8, already validated.
    /// </param>
    /// <param name="options">
    /// The options of the subscription.
    /// </param>
    /// <returns>
    /// <see langword="false"/> when the connection is closing or has ended, so that no subscription was added.
    /// </returns>
    private bool AddAndSendRetained(MqttWireConnection connection, ReadOnlySpan<byte> utf8Topic,
        MqttSubscribeOptions options)
    {
        MqttRetainHandling handling = options.RetainHandling;
        RetainedMessage? sent = null;
        int sends = 0;
        if (handling != MqttRetainHandling.DoNotSend && RetainedCount != 0 && !IsSubscribed(connection, utf8Topic))
        {
            sent = FindRetained(utf8Topic);
            if (sent is not null)
            {
                SendRetained(connection, sent, options);
                sends = 1;
            }
        }

        if (!Add(connection, utf8Topic, options.SubscriptionWord, out bool isNew))
        {
            return false;
        }

        if (handling == MqttRetainHandling.DoNotSend || (handling == MqttRetainHandling.SendIfNew && !isNew))
        {
            return true;
        }

        // Read after the lock of the adding was let go, which is what lets this and a publisher's store see each
        // other: whichever is second finds the other's work.
        while (sends < MaxRetainedSends && RetainedCount != 0)
        {
            RetainedMessage? current = FindRetained(utf8Topic);
            if (current is null || ReferenceEquals(current, sent))
            {
                break;
            }

            SendRetained(connection, current, options);
            sent = current;
            sends++;
        }

        return true;
    }

    /// <summary>
    /// Hands a retained message to a connection, with the retain flag 1 and, for a message that has a lifetime,
    /// with what is left of it. The connection then writes that as the packet's Message Expiry Interval, and drops
    /// the message instead of writing it should it still wait when the lifetime ends: behind another write, or for
    /// the client's window (MQTT 5, 3.3.2.3.3). The message carries the Subscription Identifier of the subscribe
    /// that asked for it, when that has one (MQTT-3.3.4-3).
    /// </summary>
    /// <param name="connection">
    /// The subscriber.
    /// </param>
    /// <param name="message">
    /// The message, which the caller found not to have expired.
    /// </param>
    /// <param name="options">
    /// The options of the subscribe: the message goes out at the lower of their QoS and its own, with their
    /// Subscription Identifier.
    /// </param>
    private void SendRetained(MqttWireConnection connection, RetainedMessage message, MqttSubscribeOptions options)
    {
        MqttQoS granted = options.QoS;
        MqttQoS qos = message.QoS < granted ? message.QoS : granted;
        uint subscriptionIdentifier = options.SubscriptionIdentifier;
        if (message.ExpiresAt == RetainedMessage.Never)
        {
            connection.TrySend(message.Topic, message.Payload, qos, retain: true, expiresIn: null, message.Properties,
                subscriptionIdentifier);
            return;
        }

        // What is left on the router's clock; the connection counts it on from here on the server's. A message
        // whose time passed since the caller looked is not sent: the connection answers "expired" for it.
        TimeSpan left = _time.GetElapsedTime(_time.GetTimestamp(), message.ExpiresAt);
        connection.TrySend(message.Topic, message.Payload, qos, retain: true, left, message.Properties,
            subscriptionIdentifier);
    }

    /// <summary>
    /// Finds the retained message of a topic, with no lock, and takes it out when its lifetime has passed.
    /// </summary>
    /// <param name="utf8Topic">
    /// The topic as UTF-8.
    /// </param>
    /// <returns>
    /// The message, or <see langword="null"/> when the topic has none or the one it had has expired.
    /// </returns>
    private RetainedMessage? FindRetained(ReadOnlySpan<byte> utf8Topic)
    {
        if (!_retainedByUtf8.TryGetValue(utf8Topic, out RetainedMessage? message))
        {
            return null;
        }

        // A message that does not expire costs no look at the clock.
        if (message.ExpiresAt == RetainedMessage.Never || !message.HasExpiredAt(_time.GetTimestamp()))
        {
            return message;
        }

        lock (_retainGate)
        {
            TakeOut(message);
        }

        _saver?.StartWriterIfAsked();
        return null;
    }

    /// <summary>
    /// Keeps, replaces or removes the retained message of a topic.
    /// </summary>
    /// <param name="utf8Topic">
    /// The topic as UTF-8.
    /// </param>
    /// <param name="topic">
    /// The same topic as a value the caller holds, which is then kept for a topic that had no message; or the
    /// default value, for a topic that is a view and is copied when it is kept.
    /// </param>
    /// <param name="payload">
    /// The payload, which is copied when it is kept.
    /// </param>
    /// <param name="qos">
    /// The QoS of the message.
    /// </param>
    /// <param name="lifetime">
    /// The lifetime of the message, or <see langword="null"/> for one that does not expire.
    /// </param>
    /// <param name="properties">
    /// The properties of the message as a block: those of a publish, which are valid only during the call, or a
    /// block over <paramref name="ownProperties"/>.
    /// </param>
    /// <param name="ownProperties">
    /// The host's properties, kept as they are; or the default value, for the properties of a publish, which are
    /// copied when the message is kept.
    /// </param>
    /// <param name="stored">
    /// What <see cref="Retain(in MqttPublish, out MqttRetainedMessage)"/> hands out.
    /// </param>
    /// <returns>
    /// What was done; never <see cref="MqttRetainResult.NotRetained"/> but for a topic the router adds no
    /// subscription for.
    /// </returns>
    private MqttRetainResult Keep(ReadOnlySpan<byte> utf8Topic, MqttTopic topic, ReadOnlySpan<byte> payload,
        MqttQoS qos, TimeSpan? lifetime, PropertyBlock properties, MqttMessageProperties ownProperties,
        out MqttRetainedMessage stored)
    {
        stored = default;
        if (utf8Topic.Length > ServerLimits.MaxTopicBytes || Topics.IsShared(utf8Topic))
        {
            // No subscription is ever added for it, so no subscriber could be sent its message.
            return MqttRetainResult.NotRetained;
        }

        if (payload.IsEmpty || lifetime <= TimeSpan.Zero)
        {
            return RemoveRetained(utf8Topic, out stored);
        }

        if (lifetime > Lifetimes.Longest)
        {
            // More than a Message Expiry Interval can say: kept as the longest it can.
            lifetime = Lifetimes.Longest;
        }

        // With no lock: a message that repeats what is kept, the unchanged state a device sends again and again,
        // costs a lookup and a comparison. One with a lifetime is never the same: it starts its lifetime again.
        _retainedByUtf8.TryGetValue(utf8Topic, out RetainedMessage? kept);
        if (lifetime is null
            && kept is { Lifetime: null }
            && kept.QoS == qos
            && payload.SequenceEqual(kept.Payload)
            && properties.ForwardedEquals(kept.Properties.Span))
        {
            stored = new MqttRetainedMessage(kept);
            return MqttRetainResult.Unchanged;
        }

        // Before the load nothing is kept, so a message can only change the memory, which then takes the load over.
        _saver?.ThrowIfNotLoaded();

        // A first look with no lock, before the copies are made: a store that stays full costs the publishes it
        // refuses no allocation. The answer that counts is the one under the lock, in Put.
        long charge = RetainedMessage.GetCharge(utf8Topic.Length, payload.Length, properties.ForwardedLength);
        if (IsFullAtTheFirstLook(utf8Topic, charge, kept))
        {
            return MqttRetainResult.Full;
        }

        // Outside the lock: the copies take as long as the payload and the properties are large.
        if (ownProperties.IsEmpty)
        {
            ownProperties = MqttMessageProperties.CopyFrom(properties);
        }

        return Put(utf8Topic, topic, payload.ToArray(), qos, lifetime, ownProperties, out stored);
    }

    /// <summary>
    /// Looks, before a message is copied, whether it would take the store past a limit; only then takes the lock to
    /// make room, which takes the expired messages out.
    /// </summary>
    /// <param name="utf8Topic">
    /// The topic as UTF-8.
    /// </param>
    /// <param name="charge">
    /// The bytes the message counts with.
    /// </param>
    /// <param name="kept">
    /// The message the topic had at the look with no lock, or <see langword="null"/>.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the message does not fit even after the expired messages were taken out.
    /// </returns>
    private bool IsFullAtTheFirstLook(ReadOnlySpan<byte> utf8Topic, long charge, RetainedMessage? kept)
    {
        if (RetainedCount + (kept is null ? 1 : 0) <= _maxRetainedMessages
            && RetainedBytes - (kept?.Charge ?? 0) + charge <= _maxRetainedBytes)
        {
            return false;
        }

        bool full;
        lock (_retainGate)
        {
            full = !MakeRoomLocked(utf8Topic, charge, out _);
        }

        if (full)
        {
            // The look for room may have taken expired messages out, and marked them.
            _saver?.StartWriterIfAsked();
        }

        return full;
    }

    /// <summary>
    /// Puts a message into the store under the lock, in place of the one its topic has, when it fits the limits.
    /// </summary>
    /// <param name="utf8Topic">
    /// The topic as UTF-8.
    /// </param>
    /// <param name="topic">
    /// The same topic as a value the caller holds, or the default value for a topic that is copied when it is kept.
    /// </param>
    /// <param name="payload">
    /// The payload, which the store keeps: the router's own copy.
    /// </param>
    /// <param name="qos">
    /// The QoS of the message.
    /// </param>
    /// <param name="lifetime">
    /// The lifetime of the message, which starts now; or <see langword="null"/> for one that does not expire.
    /// </param>
    /// <param name="properties">
    /// The properties, which the store keeps: the router's own copy, or the host's value.
    /// </param>
    /// <param name="stored">
    /// The message as it is kept; the default value when it was not.
    /// </param>
    /// <returns>
    /// <see cref="MqttRetainResult.Stored"/>, or <see cref="MqttRetainResult.Full"/> when another message took the
    /// room since the caller looked; nothing changed then.
    /// </returns>
    private MqttRetainResult Put(ReadOnlySpan<byte> utf8Topic, MqttTopic topic, byte[] payload, MqttQoS qos,
        TimeSpan? lifetime, MqttMessageProperties properties, out MqttRetainedMessage stored)
    {
        stored = default;
        long charge = RetainedMessage.GetCharge(utf8Topic.Length, payload.Length, properties.Length);
        MqttRetainResult result = MqttRetainResult.Full;
        lock (_retainGate)
        {
            if (MakeRoomLocked(utf8Topic, charge, out RetainedMessage? replaced))
            {
                PutLocked(utf8Topic, topic, payload, qos, lifetime, properties, replaced, charge, out stored);
                result = MqttRetainResult.Stored;
            }
        }

        // Also after Full: the look for room may have taken expired messages out, and marked them.
        _saver?.StartWriterIfAsked();
        return result;
    }

    /// <summary>
    /// Puts a message that fits the limits into the store, in place of the one its topic has, and marks its topic.
    /// The caller holds <see cref="_retainGate"/>.
    /// </summary>
    /// <param name="utf8Topic">
    /// The topic as UTF-8.
    /// </param>
    /// <param name="topic">
    /// The same topic as a value the caller holds, or the default value for a topic that is copied when it is kept.
    /// </param>
    /// <param name="payload">
    /// The payload, the router's own copy.
    /// </param>
    /// <param name="qos">
    /// The QoS of the message.
    /// </param>
    /// <param name="lifetime">
    /// The lifetime of the message, which starts now; or <see langword="null"/>.
    /// </param>
    /// <param name="properties">
    /// The properties, the router's own copy or the host's value.
    /// </param>
    /// <param name="replaced">
    /// The message the topic has now, or <see langword="null"/>.
    /// </param>
    /// <param name="charge">
    /// The bytes the message counts with.
    /// </param>
    /// <param name="stored">
    /// The message as it is kept.
    /// </param>
    private void PutLocked(ReadOnlySpan<byte> utf8Topic, MqttTopic topic, byte[] payload, MqttQoS qos,
        TimeSpan? lifetime, MqttMessageProperties properties, RetainedMessage? replaced, long charge,
        out MqttRetainedMessage stored)
    {
        // A message that replaces another keeps its topic, which is the key of the table.
        MqttTopic key = replaced?.Topic ?? (topic.IsDefault ? MqttTopic.CopyValidated(utf8Topic) : topic);
        long expiresAt = lifetime is { } span ? GetEndOf(span) : RetainedMessage.Never;
        RetainedMessage message = new(key, payload, qos, lifetime, expiresAt, properties);

        // The key is the topic's own array. It is not null: the topic was made from bytes, or is a value the
        // caller was refused the default of.
        _retained[key.Array!] = message;
        Volatile.Write(ref _retainedBytes, _retainedBytes - (replaced?.Charge ?? 0) + charge);
        if (replaced is null)
        {
            Volatile.Write(ref _retainedCount, _retainedCount + 1);
        }

        NoteExpiryLocked(replaced, message);
        _saver?.OnStored(replaced, message);
        stored = new MqttRetainedMessage(message);
    }

    /// <summary>
    /// Removes the retained message of a topic.
    /// </summary>
    /// <param name="utf8Topic">
    /// The topic as UTF-8.
    /// </param>
    /// <param name="stored">
    /// The topic of the message that was removed, with an empty payload; the default value when there was none.
    /// </param>
    /// <returns>
    /// <see cref="MqttRetainResult.Cleared"/> when a message was removed, also one whose lifetime had passed;
    /// <see cref="MqttRetainResult.Unchanged"/> when the topic had none.
    /// </returns>
    private MqttRetainResult RemoveRetained(ReadOnlySpan<byte> utf8Topic, out MqttRetainedMessage stored)
    {
        _saver?.ThrowIfNotLoaded();
        stored = default;
        if (RetainedCount == 0)
        {
            return MqttRetainResult.Unchanged;
        }

        MqttRetainResult result = MqttRetainResult.Unchanged;
        lock (_retainGate)
        {
            if (_retainedByUtf8.TryGetValue(utf8Topic, out RetainedMessage? message))
            {
                TakeOut(message);
                stored = new MqttRetainedMessage(message.Topic);
                result = MqttRetainResult.Cleared;
            }
        }

        _saver?.StartWriterIfAsked();
        return result;
    }

    /// <summary>
    /// Tells whether a message fits the limits in place of the one its topic has, and makes room for it when it does
    /// not: every message whose lifetime has passed is then taken out, in one pass over the whole table, before the
    /// answer is given. The pass happens only for a message that would otherwise be refused. The caller holds
    /// <see cref="_retainGate"/>.
    /// </summary>
    /// <param name="utf8Topic">
    /// The topic of the message.
    /// </param>
    /// <param name="charge">
    /// The bytes the message counts with.
    /// </param>
    /// <param name="replaced">
    /// The message the topic has now, which the new one would replace; <see langword="null"/> when it has none, or
    /// had one that has expired and was taken out.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when neither the number nor the bytes pass their limit with the message stored.
    /// </returns>
    private bool MakeRoomLocked(ReadOnlySpan<byte> utf8Topic, long charge, out RetainedMessage? replaced)
    {
        if (HasRoomLocked(utf8Topic, charge, out replaced))
        {
            return true;
        }

        // The pass is made only when it can find something: when a message that expires is kept, and the earliest
        // lifetime has passed. A store that is full of messages that do not expire, or whose lifetimes are still
        // running, refuses at the cost of a lookup, however large it is and however often it is asked.
        if (_expiringCount == 0)
        {
            return false;
        }

        long now = _time.GetTimestamp();
        if (now < _earliestExpiry)
        {
            return false;
        }

        _sweeps++;
        long earliest = RetainedMessage.Never;
        foreach (KeyValuePair<byte[], RetainedMessage> entry in _retained)
        {
            earliest = Math.Min(earliest, TakeOutOrGetExpiry(entry.Value, now));
        }

        // Exact again: the earliest lifetime of what is left, so the next pass waits for it.
        _earliestExpiry = earliest;
        return HasRoomLocked(utf8Topic, charge, out replaced);
    }

    /// <summary>
    /// Takes a message out of the store when its lifetime has passed, and says when it will pass otherwise. The
    /// caller holds <see cref="_retainGate"/>.
    /// </summary>
    /// <param name="message">
    /// The message.
    /// </param>
    /// <param name="now">
    /// A timestamp of the router's clock.
    /// </param>
    /// <returns>
    /// The timestamp at which the message's lifetime ends, for a message that stays and expires;
    /// <see cref="RetainedMessage.Never"/> for one that was taken out and for one that does not expire.
    /// </returns>
    private long TakeOutOrGetExpiry(RetainedMessage message, long now)
    {
        if (!message.HasExpiredAt(now))
        {
            return message.ExpiresAt;
        }

        TakeOut(message);
        return RetainedMessage.Never;
    }

    /// <summary>
    /// Keeps count of the messages that expire, and of the earliest moment one of them does, when a message is put
    /// into the store. The caller holds <see cref="_retainGate"/>.
    /// </summary>
    /// <param name="replaced">
    /// The message that was replaced, or <see langword="null"/>.
    /// </param>
    /// <param name="message">
    /// The message that was stored.
    /// </param>
    private void NoteExpiryLocked(RetainedMessage? replaced, RetainedMessage message)
    {
        if (replaced is not null && replaced.ExpiresAt != RetainedMessage.Never)
        {
            _expiringCount--;
        }

        if (message.ExpiresAt == RetainedMessage.Never)
        {
            return;
        }

        _expiringCount++;
        if (message.ExpiresAt < _earliestExpiry)
        {
            _earliestExpiry = message.ExpiresAt;
        }
    }

    /// <summary>
    /// Gives the timestamp of the router's clock at which a lifetime that starts now has passed.
    /// </summary>
    /// <param name="lifetime">
    /// The lifetime, more than zero and at most <see cref="Lifetimes.Longest"/>, so that the sum cannot overflow.
    /// </param>
    /// <returns>
    /// The timestamp of its end.
    /// </returns>
    private long GetEndOf(TimeSpan lifetime) =>
        _time.GetTimestamp() + Lifetimes.ToTimestampLength(lifetime, _time.TimestampFrequency);

    /// <summary>
    /// Tells whether a message fits the limits in place of the one its topic has. The caller holds
    /// <see cref="_retainGate"/>.
    /// </summary>
    /// <param name="utf8Topic">
    /// The topic of the message.
    /// </param>
    /// <param name="charge">
    /// The bytes the message counts with.
    /// </param>
    /// <param name="replaced">
    /// The message the topic has now, which the new one would replace; <see langword="null"/> when it has none.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the message fits each limit: the number, which a replacement leaves as it is; and
    /// the bytes, which it may not pass, unless they are past it already and the message is no larger than the one
    /// it replaces.
    /// </returns>
    private bool HasRoomLocked(ReadOnlySpan<byte> utf8Topic, long charge, out RetainedMessage? replaced)
    {
        _retainedByUtf8.TryGetValue(utf8Topic, out replaced);

        // Each limit by itself: a router that loaded more than its limits takes a replacement while the other limit
        // allows it, and past the bytes one that is no larger than the message it replaces.
        bool fitsCount = replaced is not null || _retainedCount < _maxRetainedMessages;
        long bytes = _retainedBytes - (replaced?.Charge ?? 0) + charge;
        bool fitsBytes = bytes <= _maxRetainedBytes || (replaced is not null && charge <= replaced.Charge);
        return fitsCount && fitsBytes;
    }

    /// <summary>
    /// Takes a message out of the store and out of the two counts, unless its topic holds another message by now.
    /// The caller holds <see cref="_retainGate"/>.
    /// </summary>
    /// <param name="message">
    /// The message.
    /// </param>
    private void TakeOut(RetainedMessage message)
    {
        if (RemoveLocked(message))
        {
            _saver?.OnTakenOut(message);
        }
    }

    /// <summary>
    /// Takes a message that a round of the store's writer found expired out of the store and out of the two counts,
    /// with no mark: the table of unsaved topics has dealt with its topic already. The caller holds
    /// <see cref="_retainGate"/>.
    /// </summary>
    /// <param name="message">
    /// The message.
    /// </param>
    internal void TakeOutExpiredLocked(RetainedMessage message) => RemoveLocked(message);

    /// <summary>
    /// Takes a message out of the store and out of the two counts, unless its topic holds another message by now.
    /// The caller holds <see cref="_retainGate"/>.
    /// </summary>
    /// <param name="message">
    /// The message.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the message was taken out.
    /// </returns>
    private bool RemoveLocked(RetainedMessage message)
    {
        // The key is the topic's own array, which is not null for a message that was stored. The pair is removed
        // only while it is this message: a newer message for the topic stays.
        if (!_retained.TryRemove(new KeyValuePair<byte[], RetainedMessage>(message.Topic.Array!, message)))
        {
            return false;
        }

        Volatile.Write(ref _retainedBytes, _retainedBytes - message.Charge);
        Volatile.Write(ref _retainedCount, _retainedCount - 1);
        if (message.ExpiresAt != RetainedMessage.Never)
        {
            _expiringCount--;
        }

        return true;
    }
}
