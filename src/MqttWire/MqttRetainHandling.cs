namespace MqttWire;

/// <summary>
/// When the retained message of a topic is sent to a subscriber: the Retain Handling option of a subscription
/// (MQTT 5, 3.8.3.1).
/// </summary>
public enum MqttRetainHandling : byte
{
    /// <summary>
    /// The retained message is sent at every subscribe, also when the subscription was there already.
    /// </summary>
    SendOnSubscribe = 0,

    /// <summary>
    /// The retained message is sent at a subscribe only when the subscription was not there before.
    /// </summary>
    SendIfNew = 1,

    /// <summary>
    /// No retained message is sent at a subscribe.
    /// </summary>
    DoNotSend = 2,
}
