namespace MqttWire.Codec;

/// <summary>
/// Sizes and writes MQTT 5 properties; every size and write includes the identifier byte. A string MQTT cannot
/// carry or a destination that is too small throws <see cref="ArgumentException"/> (caller bugs); user properties
/// are checked when they are measured, not again when they are written.
/// </summary>
internal static class PropertyWriter
{
    /// <summary>
    /// The size of a byte property: the identifier and one byte.
    /// </summary>
    public const int ByteSize = 2;

    /// <summary>
    /// The size of a two-byte integer property: the identifier and two bytes.
    /// </summary>
    public const int UInt16Size = 3;

    /// <summary>
    /// The size of a four-byte integer property: the identifier and four bytes.
    /// </summary>
    public const int UInt32Size = 5;

    /// <summary>
    /// Gets the size of a variable byte integer property: the identifier and the one to four bytes of the value.
    /// </summary>
    /// <param name="value">
    /// The value, from 0 to <see cref="VariableByteInteger.MaxValue"/>; the caller has checked it.
    /// </param>
    /// <returns>
    /// The size in bytes, from 2 to 5.
    /// </returns>
    public static int VariableByteIntegerSize(int value) => 1 + VariableByteInteger.GetLength(value);

    /// <summary>
    /// Gets the size of a string property: the identifier, the length prefix and the UTF-8 bytes.
    /// </summary>
    /// <param name="value">
    /// The string value.
    /// </param>
    /// <returns>
    /// The size in bytes.
    /// </returns>
    /// <exception cref="ArgumentException">
    /// The string cannot be carried: too long or containing U+0000.
    /// </exception>
    public static int StringSize(string value) => 1 + FieldSize.Utf8String(value);

    /// <summary>
    /// Gets the size of a binary property: the identifier, the length prefix and the data.
    /// </summary>
    /// <param name="length">
    /// The number of data bytes, at most 65,535; the caller has checked it.
    /// </param>
    /// <returns>
    /// The size in bytes.
    /// </returns>
    public static int BinarySize(int length) => 1 + FieldSize.LengthPrefix + length;

    /// <summary>
    /// Gets the combined size of user properties: per property the identifier, the name field and the value field.
    /// </summary>
    /// <param name="properties">
    /// The user properties.
    /// </param>
    /// <returns>
    /// The size in bytes; 0 for none. Summed in a <see cref="long"/>, since many properties can pass
    /// <see cref="int.MaxValue"/>.
    /// </returns>
    /// <exception cref="ArgumentException">
    /// A name or value cannot be carried.
    /// </exception>
    public static long UserPropertiesSize(ReadOnlySpan<MqttWireUserProperty> properties)
    {
        long size = 0;
        foreach (ref readonly MqttWireUserProperty property in properties)
        {
            size += 1 + FieldSize.Utf8String(property.Name) + FieldSize.Utf8String(property.Value);
        }

        return size;
    }

    /// <summary>
    /// Writes a byte property.
    /// </summary>
    /// <param name="writer">
    /// The writer to append to.
    /// </param>
    /// <param name="id">
    /// The property identifier.
    /// </param>
    /// <param name="value">
    /// The value; the limits the standard puts on it are not checked.
    /// </param>
    /// <exception cref="ArgumentException">
    /// The destination is too small.
    /// </exception>
    public static void WriteByte(ref MqttWriter writer, PropertyId id, byte value)
    {
        writer.WriteByte((byte)id);
        writer.WriteByte(value);
    }

    /// <summary>
    /// Writes a two-byte integer property.
    /// </summary>
    /// <param name="writer">
    /// The writer to append to.
    /// </param>
    /// <param name="id">
    /// The property identifier.
    /// </param>
    /// <param name="value">
    /// The value; the limits the standard puts on it are not checked.
    /// </param>
    /// <exception cref="ArgumentException">
    /// The destination is too small.
    /// </exception>
    public static void WriteUInt16(ref MqttWriter writer, PropertyId id, ushort value)
    {
        writer.WriteByte((byte)id);
        writer.WriteUInt16(value);
    }

    /// <summary>
    /// Writes a four-byte integer property.
    /// </summary>
    /// <param name="writer">
    /// The writer to append to.
    /// </param>
    /// <param name="id">
    /// The property identifier.
    /// </param>
    /// <param name="value">
    /// The value; the limits the standard puts on it are not checked.
    /// </param>
    /// <exception cref="ArgumentException">
    /// The destination is too small.
    /// </exception>
    public static void WriteUInt32(ref MqttWriter writer, PropertyId id, uint value)
    {
        writer.WriteByte((byte)id);
        writer.WriteUInt32(value);
    }

    /// <summary>
    /// Writes a variable byte integer property, the value in its shortest form.
    /// </summary>
    /// <param name="writer">
    /// The writer to append to.
    /// </param>
    /// <param name="id">
    /// The property identifier.
    /// </param>
    /// <param name="value">
    /// The value, from 0 to <see cref="VariableByteInteger.MaxValue"/>; the limits the standard puts on it are
    /// not checked.
    /// </param>
    /// <exception cref="ArgumentException">
    /// The value is out of range, or the destination is too small; the identifier may then have been written.
    /// </exception>
    public static void WriteVariableByteInteger(ref MqttWriter writer, PropertyId id, int value)
    {
        writer.WriteByte((byte)id);
        writer.WriteVariableByteInteger(value);
    }

    /// <summary>
    /// Writes a string property.
    /// </summary>
    /// <param name="writer">
    /// The writer to append to.
    /// </param>
    /// <param name="id">
    /// The property identifier.
    /// </param>
    /// <param name="value">
    /// The string value.
    /// </param>
    /// <exception cref="ArgumentException">
    /// The string cannot be carried, or the destination is too small.
    /// </exception>
    public static void WriteString(ref MqttWriter writer, PropertyId id, string value)
    {
        writer.WriteByte((byte)id);
        writer.WriteUtf8String(value);
    }

    /// <summary>
    /// Writes a binary property.
    /// </summary>
    /// <param name="writer">
    /// The writer to append to.
    /// </param>
    /// <param name="id">
    /// The property identifier.
    /// </param>
    /// <param name="data">
    /// The data.
    /// </param>
    /// <exception cref="ArgumentException">
    /// The data is over 65,535 bytes, or the destination is too small.
    /// </exception>
    public static void WriteBinary(ref MqttWriter writer, PropertyId id, ReadOnlySpan<byte> data)
    {
        writer.WriteByte((byte)id);
        writer.WriteBinary(data);
    }

    /// <summary>
    /// Writes user properties in order. The caller must have measured them with <see cref="UserPropertiesSize"/>,
    /// which checks every name and value, and sized the destination from that: the strings are not scanned again
    /// here, each is encoded once, straight into the destination.
    /// </summary>
    /// <param name="writer">
    /// The writer to append to.
    /// </param>
    /// <param name="properties">
    /// The user properties, already measured; none writes nothing.
    /// </param>
    /// <exception cref="ArgumentException">
    /// The destination is too small, which a destination sized from <see cref="UserPropertiesSize"/> rules out; part
    /// of the properties may then have been written.
    /// </exception>
    public static void WriteUserProperties(ref MqttWriter writer, ReadOnlySpan<MqttWireUserProperty> properties)
    {
        foreach (ref readonly MqttWireUserProperty property in properties)
        {
            writer.WriteByte((byte)PropertyId.UserProperty);
            writer.WriteMeasuredUtf8String(property.Name);
            writer.WriteMeasuredUtf8String(property.Value);
        }
    }
}
