namespace MqttWire.Server;

/// <summary>
/// The options of an <see cref="MqttTopicRouter"/>: the limits of its retained messages, and whether it keeps shared
/// subscriptions and how it picks the member of a group. The router reads them once, when it is created.
/// </summary>
public sealed class MqttTopicRouterOptions
{
    /// <summary>
    /// Gets or sets the most topics that have a retained message at once; 10,000 by default. When that many topics
    /// have one, a message for one more topic is answered with <see cref="MqttRetainResult.Full"/>; a message that
    /// replaces the one a topic has is still taken. 0 keeps no retained message at all. A negative value makes the
    /// router's constructor throw.
    /// </summary>
    public int MaxRetainedMessages { get; set; } = 10_000;

    /// <summary>
    /// Gets or sets the most bytes the retained messages hold together; 16 MiB by default. A message counts with the
    /// bytes of its topic and of its payload, as <see cref="MqttWireServerOptions.MaxOutgoingBytes"/> counts a
    /// message. A message that would take the store past it is answered with <see cref="MqttRetainResult.Full"/>. A
    /// negative value makes the router's constructor throw.
    /// </summary>
    public long MaxRetainedBytes { get; set; } = 16 * 1024 * 1024;

    /// <summary>
    /// Gets or sets the storage the retained messages are loaded from and saved to, so that they outlive the
    /// process; <see langword="null"/> by default, which keeps them in memory only. With a store, the host calls
    /// <see cref="MqttTopicRouter.LoadRetainedAsync"/> before it takes connections and
    /// <see cref="MqttTopicRouter.StopRetainedAsync"/> when it ends; a retained message before the load throws. The
    /// router never disposes the store.
    /// </summary>
    public IMqttRetainedMessageStore? RetainedMessageStore { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether the router keeps shared subscriptions, <c>$share/{ShareName}/{topic}</c>
    /// (MQTT 5, 4.8.2); <see langword="false"/> by default. When it is <see langword="true"/>,
    /// <see cref="MqttTopicRouter.Subscribe(MqttWireConnection, string, MqttSubscribeOptions)"/> makes the connection
    /// a member of the group the share name names for the topic, and each message published to the topic goes to one
    /// member of each of its groups, picked by <see cref="SharedSubscriptionPolicy"/>, besides its plain subscribers.
    /// When it is <see langword="false"/>, a shared subscription is not added, as a filter with a wildcard is not: a
    /// host whose own check of a filter does not know <c>$share/</c> turns it on only once that check does.
    /// </summary>
    public bool SharedSubscriptions { get; set; }

    /// <summary>
    /// Gets or sets how a group of shared subscribers picks the member a message goes to;
    /// <see cref="MqttSharedSubscriptionPolicy.RoundRobin"/> by default. Whatever the policy, a member that cannot
    /// take the message is passed over for the next. A value that is not one of the enumeration's makes the router's
    /// constructor throw, also when <see cref="SharedSubscriptions"/> is <see langword="false"/>.
    /// </summary>
    public MqttSharedSubscriptionPolicy SharedSubscriptionPolicy { get; set; }
}
