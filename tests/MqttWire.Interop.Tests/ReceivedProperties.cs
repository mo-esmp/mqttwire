using System.Text;
using MQTTnet;
using MQTTnet.Packets;
using MQTTnet.Protocol;

namespace MqttWire.Interop.Tests;

/// <summary>
/// The properties of a PUBLISH a client received, copied out of whatever buffer they arrived in, in one form for
/// MqttWire's client and MQTTnet's, so that a test compares them whole.
/// </summary>
/// <param name="Utf8">
/// Whether the Payload Format Indicator said UTF-8.
/// </param>
/// <param name="ContentType">
/// The Content Type, or <see langword="null"/> when there is none.
/// </param>
/// <param name="ResponseTopic">
/// The Response Topic, or <see langword="null"/> when there is none.
/// </param>
/// <param name="CorrelationData">
/// The Correlation Data as text; empty when there is none.
/// </param>
/// <param name="UserProperties">
/// The user properties in the order they arrived, each as <c>name=value</c>, joined by <c>;</c>.
/// </param>
internal readonly record struct ReceivedProperties(
    bool Utf8,
    string? ContentType,
    string? ResponseTopic,
    string CorrelationData,
    string UserProperties)
{
    /// <summary>
    /// The properties every test that sends them sends: a repeated user property name included, so that the order
    /// is checked.
    /// </summary>
    public static readonly ReceivedProperties Sent = new(
        Utf8: true,
        ContentType: "text/plain",
        ResponseTopic: "answers/1",
        CorrelationData: "req-7",
        UserProperties: "a=1;b=2;a=3");

    /// <summary>
    /// The user properties of <see cref="Sent"/>, for MqttWire's client to send.
    /// </summary>
    public static readonly MqttWireUserProperty[] SentUserProperties = [new("a", "1"), new("b", "2"), new("a", "3")];

    /// <summary>
    /// Builds <see cref="Sent"/> as MqttWire's client sends it.
    /// </summary>
    /// <returns>
    /// The properties; the correlation data and the user properties refer to static arrays.
    /// </returns>
    public static MqttPublishProperties SentByMqttWire() => new()
    {
        PayloadFormat = MqttPayloadFormat.Utf8,
        ContentType = Sent.ContentType,
        ResponseTopic = Sent.ResponseTopic,
        CorrelationData = "req-7"u8,
        UserProperties = SentUserProperties,
    };

    /// <summary>
    /// Adds <see cref="Sent"/> to a message MQTTnet's client is to send.
    /// </summary>
    /// <param name="builder">
    /// The builder of the message.
    /// </param>
    /// <returns>
    /// The same builder.
    /// </returns>
    public static MqttApplicationMessageBuilder WithSent(MqttApplicationMessageBuilder builder) => builder
        .WithPayloadFormatIndicator(MqttPayloadFormatIndicator.CharacterData)
        .WithContentType(Sent.ContentType)
        .WithResponseTopic(Sent.ResponseTopic)
        .WithCorrelationData(Encoding.UTF8.GetBytes(Sent.CorrelationData))
        .WithUserProperty("a", "1"u8.ToArray())
        .WithUserProperty("b", "2"u8.ToArray())
        .WithUserProperty("a", "3"u8.ToArray());

    /// <summary>
    /// Copies the properties of a message MqttWire's client received.
    /// </summary>
    /// <param name="message">
    /// The message, valid only during the client's callback.
    /// </param>
    /// <returns>
    /// The copy.
    /// </returns>
    public static ReceivedProperties From(in MqttPublish message)
    {
        StringBuilder userProperties = new();
        foreach (MqttUtf8UserProperty property in message.UserProperties)
        {
            Append(userProperties, property.GetName(), property.GetValue());
        }

        return new ReceivedProperties(
            message.PayloadFormat == MqttPayloadFormat.Utf8,
            message.GetContentType(),
            message.GetResponseTopic(),
            Encoding.UTF8.GetString(message.CorrelationData),
            userProperties.ToString());
    }

    /// <summary>
    /// Copies the properties of a message MQTTnet's client received.
    /// </summary>
    /// <param name="message">
    /// The message.
    /// </param>
    /// <returns>
    /// The copy.
    /// </returns>
    public static ReceivedProperties From(MqttApplicationMessage message)
    {
        StringBuilder userProperties = new();
        foreach (MqttUserProperty property in message.UserProperties ?? [])
        {
            Append(userProperties, property.Name, property.ReadValueAsString());
        }

        return new ReceivedProperties(
            message.PayloadFormatIndicator == MqttPayloadFormatIndicator.CharacterData,
            message.ContentType,
            message.ResponseTopic,
            Encoding.UTF8.GetString(message.CorrelationData ?? []),
            userProperties.ToString());
    }

    /// <summary>
    /// Appends one user property as <c>name=value</c>, behind a <c>;</c> when it is not the first.
    /// </summary>
    /// <param name="builder">
    /// The text so far.
    /// </param>
    /// <param name="name">
    /// The property's name.
    /// </param>
    /// <param name="value">
    /// The property's value.
    /// </param>
    private static void Append(StringBuilder builder, string name, string value)
    {
        if (builder.Length > 0)
        {
            builder.Append(';');
        }

        builder.Append(name).Append('=').Append(value);
    }
}
