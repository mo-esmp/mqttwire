namespace MqttWire.Codec;

/// <summary>
/// Sizes and writes the two properties of enhanced authentication (MQTT 5, 4.12), which CONNECT, CONNACK and AUTH
/// share: the Authentication Method, then the Authentication Data when there is any.
/// </summary>
internal static class AuthenticationProperties
{
    /// <summary>
    /// Gets the size of the two properties, checking them. No method means no property at all.
    /// </summary>
    /// <param name="method">
    /// The Authentication Method as UTF-8 bytes; empty for none.
    /// </param>
    /// <param name="data">
    /// The Authentication Data; empty writes no such property.
    /// </param>
    /// <returns>
    /// The size in bytes, the identifiers included; 0 with no method and no data.
    /// </returns>
    /// <exception cref="ArgumentException">
    /// The method is longer than 65,535 bytes, not well-formed UTF-8 or contains U+0000; the data is longer than
    /// 65,535 bytes; or there is data with no method, which the standard forbids (MQTT 5, 3.1.2.11.10).
    /// </exception>
    public static int GetSize(ReadOnlySpan<byte> method, ReadOnlySpan<byte> data)
    {
        if (method.IsEmpty)
        {
            if (!data.IsEmpty)
            {
                CodecThrow.Invalid("Authentication data needs an authentication method.", nameof(data));
            }

            return 0;
        }

        int size = 1 + FieldSize.CheckedUtf8String(method, nameof(method));
        return data.IsEmpty ? size : size + 1 + FieldSize.Binary(data.Length);
    }

    /// <summary>
    /// Writes the two properties <see cref="GetSize"/> measured: nothing with no method, otherwise the method and,
    /// when it is not empty, the data.
    /// </summary>
    /// <param name="writer">
    /// The writer to append to; it must have room for the size <see cref="GetSize"/> returned.
    /// </param>
    /// <param name="method">
    /// The Authentication Method as UTF-8 bytes, already checked by <see cref="GetSize"/>; empty for none.
    /// </param>
    /// <param name="data">
    /// The Authentication Data; empty writes no such property.
    /// </param>
    /// <exception cref="ArgumentException">
    /// The writer has too little room.
    /// </exception>
    public static void Write(ref MqttWriter writer, ReadOnlySpan<byte> method, ReadOnlySpan<byte> data)
    {
        if (method.IsEmpty)
        {
            return;
        }

        writer.WriteByte((byte)PropertyId.AuthenticationMethod);
        writer.WriteUtf8String(method);
        if (!data.IsEmpty)
        {
            PropertyWriter.WriteBinary(ref writer, PropertyId.AuthenticationData, data);
        }
    }
}
