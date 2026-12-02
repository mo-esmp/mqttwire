namespace MqttWire.Server;

/// <summary>
/// What <see cref="MqttTopicRouter.Retain(in MqttPublish)"/> did with a message. Only <see cref="Full"/> is a
/// refusal: after it a host does not send the publish on (see the remarks of that method).
/// </summary>
public enum MqttRetainResult
{
    /// <summary>
    /// Nothing is kept of the message and nothing changed: the publish has no retain flag, or its topic is one the
    /// router adds no subscription for, so that no subscriber could ever be sent it.
    /// </summary>
    NotRetained = 0,

    /// <summary>
    /// The message is now the topic's retained message, in place of what was kept for the topic before.
    /// </summary>
    Stored,

    /// <summary>
    /// The store is as it was: the message is the one that is kept already, or it asked for the topic's message to
    /// be removed and the topic had none.
    /// </summary>
    Unchanged,

    /// <summary>
    /// The topic's retained message was removed, by a message with an empty payload or with a lifetime of zero.
    /// </summary>
    Cleared,

    /// <summary>
    /// The message was not kept, because it would take the store past
    /// <see cref="MqttTopicRouterOptions.MaxRetainedMessages"/> or
    /// <see cref="MqttTopicRouterOptions.MaxRetainedBytes"/>. Nothing changed: the message that was kept for the
    /// topic, if there was one, is still what a subscriber is sent.
    /// </summary>
    Full,
}
