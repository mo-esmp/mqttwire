namespace MqttWire;

/// <summary>
/// What a message's payload is, as its publisher says in the Payload Format Indicator (MQTT 5, 3.3.2.3.2).
/// </summary>
public enum MqttPayloadFormat : byte
{
    /// <summary>
    /// The payload is bytes of no stated format; also what a message without the property reads as.
    /// </summary>
    Unspecified = 0,

    /// <summary>
    /// The payload is UTF-8 text. MqttWire does not check that it is.
    /// </summary>
    Utf8 = 1,
}
