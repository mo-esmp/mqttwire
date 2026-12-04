namespace MqttWire.Codec;

/// <summary>
/// Measures, checks and writes the properties a publisher gives a message, <see cref="MqttPublishProperties"/>, in
/// the order Payload Format Indicator, Content Type, Response Topic, Correlation Data, User Properties. Each check
/// throws an <see cref="ArgumentException"/> for the caller's <c>properties</c> argument, and is made once, by
/// <see cref="Measure"/>.
/// </summary>
internal static class PublishPropertiesWriter
{
    /// <summary>
    /// Checks the properties and gets the size of their wire bytes, without the length in front of them.
    /// </summary>
    /// <param name="properties">
    /// The properties to measure.
    /// </param>
    /// <returns>
    /// The size in bytes; 0 when none is set. Summed in a <see cref="long"/>, since many user properties can pass
    /// <see cref="int.MaxValue"/>.
    /// </returns>
    /// <exception cref="ArgumentOutOfRangeException">
    /// The Payload Format Indicator is neither of the two MQTT names.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// A string MQTT cannot carry; a Response Topic that is empty or holds a wildcard; Correlation Data over 65,535
    /// bytes.
    /// </exception>
    public static long Measure(in MqttPublishProperties properties)
    {
        long size = 0;
        if (properties.PayloadFormat != MqttPayloadFormat.Unspecified)
        {
            if (properties.PayloadFormat != MqttPayloadFormat.Utf8)
            {
                throw new ArgumentOutOfRangeException(
                    nameof(properties),
                    properties.PayloadFormat,
                    "The PayloadFormat is neither Unspecified nor Utf8.");
            }

            size += PropertyWriter.ByteSize;
        }

        if (properties.ContentType is not null)
        {
            size += 1 + FieldSize.Utf8String(properties.ContentType, nameof(properties));
        }

        if (properties.ResponseTopic is not null)
        {
            size += MeasureResponseTopic(properties.ResponseTopic, nameof(properties));
        }

        if (!properties.CorrelationData.IsEmpty)
        {
            if (properties.CorrelationData.Length > FieldSize.MaxDataLength)
            {
                throw new ArgumentException(
                    "The CorrelationData is longer than 65,535 bytes.",
                    nameof(properties));
            }

            size += PropertyWriter.BinarySize(properties.CorrelationData.Length);
        }

        foreach (ref readonly MqttWireUserProperty property in properties.UserProperties)
        {
            size += 1
                + FieldSize.Utf8String(property.Name, nameof(properties))
                + FieldSize.Utf8String(property.Value, nameof(properties));
        }

        return size;
    }

    /// <summary>
    /// Writes the properties that <see cref="Measure"/> has checked, without the length in front of them.
    /// </summary>
    /// <param name="destination">
    /// Where to write; at least the size <see cref="Measure"/> gave.
    /// </param>
    /// <param name="properties">
    /// The properties, unchanged since they were measured.
    /// </param>
    /// <returns>
    /// The number of bytes written, the size <see cref="Measure"/> gave.
    /// </returns>
    /// <exception cref="ArgumentException">
    /// The destination is too small; a destination sized by <see cref="Measure"/> rules it out.
    /// </exception>
    public static int Write(Span<byte> destination, in MqttPublishProperties properties)
    {
        MqttWriter writer = new(destination);
        if (properties.PayloadFormat != MqttPayloadFormat.Unspecified)
        {
            PropertyWriter.WriteByte(ref writer, PropertyId.PayloadFormatIndicator, (byte)properties.PayloadFormat);
        }

        if (properties.ContentType is not null)
        {
            writer.WriteByte((byte)PropertyId.ContentType);
            writer.WriteMeasuredUtf8String(properties.ContentType);
        }

        if (properties.ResponseTopic is not null)
        {
            writer.WriteByte((byte)PropertyId.ResponseTopic);
            writer.WriteMeasuredUtf8String(properties.ResponseTopic);
        }

        if (!properties.CorrelationData.IsEmpty)
        {
            PropertyWriter.WriteBinary(ref writer, PropertyId.CorrelationData, properties.CorrelationData);
        }

        foreach (ref readonly MqttWireUserProperty property in properties.UserProperties)
        {
            writer.WriteByte((byte)PropertyId.UserProperty);
            writer.WriteMeasuredUtf8String(property.Name);
            writer.WriteMeasuredUtf8String(property.Value);
        }

        return writer.Written;
    }

    /// <summary>
    /// Checks a Response Topic and gets the size of its property.
    /// </summary>
    /// <param name="topic">
    /// The Response Topic.
    /// </param>
    /// <param name="paramName">
    /// The caller's argument that holds it, named by the exception.
    /// </param>
    /// <returns>
    /// The size in bytes: the identifier, the length prefix and the UTF-8 bytes.
    /// </returns>
    /// <exception cref="ArgumentException">
    /// The topic is empty, holds <c>+</c> or <c>#</c>, or is a string MQTT cannot carry.
    /// </exception>
    private static int MeasureResponseTopic(string topic, string paramName)
    {
        if (topic.Length == 0)
        {
            throw new ArgumentException("The ResponseTopic is empty.", paramName);
        }

        if (topic.AsSpan().ContainsAny('+', '#'))
        {
            throw new ArgumentException(
                "The ResponseTopic holds a wildcard, + or #, which a topic name cannot.",
                paramName);
        }

        return 1 + FieldSize.Utf8String(topic, paramName);
    }
}
