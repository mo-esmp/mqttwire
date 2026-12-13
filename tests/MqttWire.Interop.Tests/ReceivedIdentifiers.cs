using System.Globalization;
using System.Text;
using MQTTnet;

namespace MqttWire.Interop.Tests;

/// <summary>
/// The Subscription Identifiers of a PUBLISH a client received, as one text for MqttWire's client and MQTTnet's, so
/// that a test compares them whole and in order.
/// </summary>
internal static class ReceivedIdentifiers
{
    /// <summary>
    /// Reads the identifiers of a message MqttWire's client received.
    /// </summary>
    /// <param name="message">
    /// The message, inside the client's message callback.
    /// </param>
    /// <returns>
    /// The identifiers in the order they arrived, joined by <c>,</c>; empty when the message has none.
    /// </returns>
    public static string From(in MqttPublish message)
    {
        StringBuilder text = new();
        foreach (uint identifier in message.SubscriptionIdentifiers)
        {
            if (text.Length > 0)
            {
                text.Append(',');
            }

            text.Append(identifier.ToString(CultureInfo.InvariantCulture));
        }

        return text.ToString();
    }

    /// <summary>
    /// Reads the identifiers of a message an MQTTnet client received.
    /// </summary>
    /// <param name="message">
    /// The message.
    /// </param>
    /// <returns>
    /// The identifiers in the order MQTTnet lists them, joined by <c>,</c>; empty when the message has none.
    /// </returns>
    public static string From(MqttApplicationMessage message) =>
        message.SubscriptionIdentifiers is null
            ? string.Empty
            : string.Join(',', message.SubscriptionIdentifiers.Select(
                static identifier => identifier.ToString(CultureInfo.InvariantCulture)));
}
