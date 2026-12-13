namespace MqttWire.Codec;

/// <summary>
/// Decodes and encodes the MQTT 5 AUTH packet (MQTT 5, 3.15).
/// </summary>
internal static class AuthCodec
{
    /// <summary>
    /// Decodes one AUTH packet. Nothing allocates; the method and the data are views of the input.
    /// </summary>
    /// <param name="packet">
    /// Exactly one framed AUTH packet, fixed header included.
    /// </param>
    /// <param name="auth">
    /// The decoded packet when the result is success; otherwise the default value.
    /// </param>
    /// <returns>
    /// <see cref="MqttReasonCode.Success"/>, also for a remaining length of 0, which is success with no method
    /// (MQTT 5, 3.15.2.1); <see cref="MqttReasonCode.ProtocolError"/> for a packet with a reason code and no
    /// Authentication Method; <see cref="MqttReasonCode.MalformedPacket"/> for any other fault in the body,
    /// including a reason code with no property length, a property more than once and bytes left over after the
    /// properties.
    /// </returns>
    /// <exception cref="ArgumentException">
    /// The buffer is not exactly one framed AUTH packet (a caller bug, see
    /// <see cref="PacketHeader.ReadExact(ReadOnlySpan{byte}, PacketType)"/>).
    /// </exception>
    public static MqttReasonCode TryDecode(ReadOnlySpan<byte> packet, out AuthPacket auth)
    {
        auth = default;
        PacketHeader header = PacketHeader.ReadExact(packet, PacketType.Auth);
        MqttReader reader = new(packet[header.HeaderLength..]);
        if (reader.Remaining == 0)
        {
            return MqttReasonCode.Success;
        }

        reader.TryReadByte(out byte reasonCode);
        MqttReasonCode result = PropertyBlock.TryRead(ref reader, PropertyContext.Auth, out PropertyBlock properties);
        if (result != MqttReasonCode.Success)
        {
            return result;
        }

        if (reader.Remaining != 0)
        {
            return MqttReasonCode.MalformedPacket;
        }

        if (!properties.TryGetBytes(PropertyId.AuthenticationMethod, out ReadOnlySpan<byte> method))
        {
            return MqttReasonCode.ProtocolError;
        }

        auth = new AuthPacket
        {
            ReasonCode = (MqttReasonCode)reasonCode,
            Method = method,
            Data = properties.GetBytes(PropertyId.AuthenticationData),
        };
        return MqttReasonCode.Success;
    }

    /// <summary>
    /// Gets the size of the whole AUTH packet, fixed header included.
    /// </summary>
    /// <param name="method">
    /// The Authentication Method as UTF-8 bytes.
    /// </param>
    /// <param name="data">
    /// The Authentication Data; empty writes no such property.
    /// </param>
    /// <returns>
    /// The size in bytes.
    /// </returns>
    /// <exception cref="ArgumentException">
    /// The method is empty, longer than 65,535 bytes, not well-formed UTF-8 or contains U+0000; or the data is longer
    /// than 65,535 bytes.
    /// </exception>
    public static int GetSize(ReadOnlySpan<byte> method, ReadOnlySpan<byte> data)
    {
        int remainingLength = GetRemainingLength(method, data, out _);
        return PacketHeader.GetLength(remainingLength) + remainingLength;
    }

    /// <summary>
    /// Writes an AUTH packet in its full form: the reason code, the Authentication Method and, when there is any,
    /// the Authentication Data.
    /// </summary>
    /// <param name="destination">
    /// Where to write; it must hold at least <see cref="GetSize"/> bytes.
    /// </param>
    /// <param name="reasonCode">
    /// The reason code; it is written as given.
    /// </param>
    /// <param name="method">
    /// The Authentication Method as UTF-8 bytes.
    /// </param>
    /// <param name="data">
    /// The Authentication Data; empty writes no such property.
    /// </param>
    /// <returns>
    /// The number of bytes written, equal to <see cref="GetSize"/>.
    /// </returns>
    /// <exception cref="ArgumentException">
    /// The method or the data cannot be carried, or the destination is too small. Everything is checked before the
    /// first byte is written, so nothing is written.
    /// </exception>
    public static int Write(Span<byte> destination, MqttReasonCode reasonCode, ReadOnlySpan<byte> method, ReadOnlySpan<byte> data)
    {
        int remainingLength = GetRemainingLength(method, data, out int propertiesLength);
        int size = PacketHeader.GetLength(remainingLength) + remainingLength;
        if (destination.Length < size)
        {
            CodecThrow.DestinationTooSmall(nameof(destination));
        }

        int headerLength = PacketHeader.Write(destination, PacketType.Auth, 0, remainingLength);
        MqttWriter writer = new(destination[headerLength..]);

        writer.WriteByte((byte)reasonCode);
        writer.WriteVariableByteInteger(propertiesLength);
        AuthenticationProperties.Write(ref writer, method, data);

        return headerLength + writer.Written;
    }

    /// <summary>
    /// Gets the remaining length of the packet, checking the method and the data.
    /// </summary>
    /// <param name="method">
    /// The Authentication Method as UTF-8 bytes.
    /// </param>
    /// <param name="data">
    /// The Authentication Data.
    /// </param>
    /// <param name="propertiesLength">
    /// The length of the properties, not counting their own length field.
    /// </param>
    /// <returns>
    /// The number of bytes after the fixed header.
    /// </returns>
    /// <exception cref="ArgumentException">
    /// The method is empty or cannot be carried, or the data is longer than 65,535 bytes.
    /// </exception>
    private static int GetRemainingLength(ReadOnlySpan<byte> method, ReadOnlySpan<byte> data, out int propertiesLength)
    {
        if (method.IsEmpty)
        {
            CodecThrow.Invalid("An AUTH packet needs an authentication method.", nameof(method));
        }

        propertiesLength = AuthenticationProperties.GetSize(method, data);
        return 1 + VariableByteInteger.GetLength(propertiesLength) + propertiesLength;
    }
}
