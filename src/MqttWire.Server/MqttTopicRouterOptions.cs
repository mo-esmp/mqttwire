namespace MqttWire.Server;

/// <summary>
/// The limits of an <see cref="MqttTopicRouter"/>'s retained messages. The router reads them once, when it is
/// created.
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
}
