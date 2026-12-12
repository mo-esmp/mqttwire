using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Text.Unicode;

namespace MqttWire.Codec;

/// <summary>
/// Decodes and encodes the MQTT 5 PUBLISH packet (MQTT 5, 3.3).
/// </summary>
internal static class PublishCodec
{
    /// <summary>
    /// The DUP bit of the flags.
    /// </summary>
    private const int DupFlag = 0b1000;

    /// <summary>
    /// The position of the QoS bits in the flags.
    /// </summary>
    private const int QosShift = 1;

    /// <summary>
    /// Selects the QoS bits once shifted down.
    /// </summary>
    private const int QosMask = 0b11;

    /// <summary>
    /// The retain bit of the flags.
    /// </summary>
    private const int RetainFlag = 0b0001;

    /// <summary>
    /// The size of the packet identifier.
    /// </summary>
    private const int IdentifierSize = sizeof(ushort);

    /// <summary>
    /// The size of the Message Expiry Interval as a property: its identifier and a four-byte integer.
    /// </summary>
    private const int MessageExpirySize = sizeof(byte) + sizeof(uint);

    /// <summary>
    /// The size of the property length of a PUBLISH whose properties take fewer than 128 bytes.
    /// </summary>
    private const int NoPropertiesSize = 1;

    /// <summary>
    /// Decodes one PUBLISH packet. Nothing allocates; the topic, properties and payload are views of the input.
    /// </summary>
    /// <param name="packet">
    /// Exactly one framed PUBLISH packet, fixed header included.
    /// </param>
    /// <param name="source">
    /// Who sent it; a Subscription Identifier is only allowed from a server.
    /// </param>
    /// <param name="publish">
    /// The decoded packet when the result is success; otherwise the default value.
    /// </param>
    /// <returns>
    /// <see cref="MqttReasonCode.Success"/>; <see cref="MqttReasonCode.ProtocolError"/> for a packet identifier of 0
    /// at QoS 1 or 2, a forbidden property value, a Subscription Identifier from a client, or an empty topic without
    /// a Topic Alias; <see cref="MqttReasonCode.TopicNameInvalid"/> for a topic with <c>+</c> or <c>#</c>;
    /// <see cref="MqttReasonCode.MalformedPacket"/> for any other fault in the body.
    /// </returns>
    /// <exception cref="ArgumentException">
    /// The buffer is not exactly one framed PUBLISH packet (a caller bug, see <see cref="PacketHeader.ReadExact(ReadOnlySpan{byte}, PacketType)"/>).
    /// </exception>
    public static MqttReasonCode TryDecode(ReadOnlySpan<byte> packet, PacketSource source, out PublishPacket publish)
    {
        publish = default;
        PacketHeader header = PacketHeader.ReadExact(packet, PacketType.Publish);
        MqttReader reader = new(packet[header.HeaderLength..]);
        MqttQoS qos = (MqttQoS)((header.Flags >> QosShift) & QosMask);

        MqttReasonCode result = TryReadTopicAndIdentifier(ref reader, qos, out ReadOnlySpan<byte> topic, out int found, out ushort identifier);
        if (result != MqttReasonCode.Success)
        {
            return result;
        }

        result = PropertyBlock.TryRead(ref reader, PropertyContext.Publish, out PropertyBlock properties);
        if (result != MqttReasonCode.Success)
        {
            return result;
        }

        if (source == PacketSource.Client && properties.Contains(PropertyId.SubscriptionIdentifier))
        {
            return MqttReasonCode.ProtocolError;
        }

        bool hasTopicAlias = properties.Contains(PropertyId.TopicAlias);
        if (topic.IsEmpty)
        {
            if (!hasTopicAlias)
            {
                return MqttReasonCode.ProtocolError;
            }
        }
        else if (found >= 0)
        {
            return MqttReasonCode.TopicNameInvalid;
        }

        publish = new PublishPacket
        {
            QoS = qos,
            Dup = (header.Flags & DupFlag) != 0,
            Retain = (header.Flags & RetainFlag) != 0,
            Topic = topic,
            PacketIdentifier = identifier,
            Properties = properties,
            Payload = reader.ReadToEnd(),
            HasTopicAlias = hasTopicAlias,
        };
        return MqttReasonCode.Success;
    }

    /// <summary>
    /// Reads the part of the variable header ahead of the properties: the topic name, checked to be well-formed
    /// UTF-8 without U+0000, and the packet identifier at QoS 1 and 2. A wildcard is not a fault here: its position
    /// is handed back so the caller reports it only after its later checks.
    /// </summary>
    /// <param name="reader">
    /// The reader, positioned at the topic; it moves past the topic and the identifier. After a failure its
    /// position is unspecified.
    /// </param>
    /// <param name="qos">
    /// The QoS from the fixed header, which decides whether a packet identifier follows the topic.
    /// </param>
    /// <param name="topic">
    /// The topic name as UTF-8, a view of the input; unspecified after a failure.
    /// </param>
    /// <param name="found">
    /// The index of the first wildcard in the topic, or -1 when it has none; unspecified after a failure.
    /// </param>
    /// <param name="identifier">
    /// The packet identifier; 0 at QoS 0 and after a failure.
    /// </param>
    /// <returns>
    /// <see cref="MqttReasonCode.Success"/>; <see cref="MqttReasonCode.MalformedPacket"/> for a topic that is cut
    /// short, not well-formed UTF-8 or holds U+0000, or a missing packet identifier;
    /// <see cref="MqttReasonCode.ProtocolError"/> for a packet identifier of 0 at QoS 1 or 2.
    /// </returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static MqttReasonCode TryReadTopicAndIdentifier(
        scoped ref MqttReader reader, MqttQoS qos, out ReadOnlySpan<byte> topic, out int found, out ushort identifier)
    {
        found = -1;
        identifier = 0;

        // The topic is read as binary and checked here, so it is scanned twice rather than three times: once for
        // well-formed UTF-8, once for U+0000 and the wildcards together.
        if (!reader.TryReadBinary(out topic) || !Utf8.IsValid(topic))
        {
            return MqttReasonCode.MalformedPacket;
        }

        // U+0000 anywhere makes the packet malformed at once; a wildcard is reported only after the later checks.
        found = Topics.IndexOfWildcardOrNull(topic);
        if (found >= 0 && topic[found..].Contains((byte)0))
        {
            return MqttReasonCode.MalformedPacket;
        }

        if (qos != MqttQoS.AtMostOnce)
        {
            if (!reader.TryReadUInt16(out identifier))
            {
                return MqttReasonCode.MalformedPacket;
            }

            if (identifier == 0)
            {
                return MqttReasonCode.ProtocolError;
            }
        }

        return MqttReasonCode.Success;
    }

    /// <summary>
    /// Measures the Remaining Length of the PUBLISH the encoder writes, from the lengths alone: the topic with its
    /// two-byte length, the packet identifier at QoS 1 and 2, the property length (one to four bytes), the five
    /// bytes of the Message Expiry Interval when the packet carries one, the other properties, and the payload.
    /// It reads no byte and checks nothing, and it adds in 64 bits, so a caller can judge a packet that may be too
    /// large to exist (over <see cref="VariableByteInteger.MaxValue"/>) before it asks for a size, which would
    /// throw.
    /// </summary>
    /// <param name="topicLength">
    /// The topic's length in UTF-8 bytes.
    /// </param>
    /// <param name="qos">
    /// The QoS, which decides whether a packet identifier is carried.
    /// </param>
    /// <param name="payloadLength">
    /// The payload size.
    /// </param>
    /// <param name="hasMessageExpiry">
    /// Whether the packet carries a Message Expiry Interval (<see cref="PublishFields.MessageExpiryInterval"/>).
    /// </param>
    /// <param name="propertiesLength">
    /// The length of the other properties (<see cref="PublishFields.Properties"/>); 0 for none. A
    /// <see cref="long"/>, so that a caller can measure values that have not been encoded and may not fit.
    /// </param>
    /// <returns>
    /// The Remaining Length, which may be more than a packet can carry.
    /// </returns>
    public static long MeasureRemainingLength(int topicLength, MqttQoS qos, int payloadLength,
        bool hasMessageExpiry = false, long propertiesLength = 0) =>
        FieldSize.LengthPrefix + (long)topicLength + (qos == MqttQoS.AtMostOnce ? 0 : IdentifierSize)
        + MeasurePropertySection(hasMessageExpiry, propertiesLength) + payloadLength;

    /// <summary>
    /// Measures the properties of a PUBLISH with their length: the Message Expiry Interval when there is one, the
    /// other properties, and the variable byte integer ahead of them. A packet without other properties, the
    /// common case, is measured without a look at the size of that integer.
    /// </summary>
    /// <param name="hasMessageExpiry">
    /// Whether the packet carries a Message Expiry Interval.
    /// </param>
    /// <param name="propertiesLength">
    /// The length of the other properties; 0 for none.
    /// </param>
    /// <returns>
    /// The size in bytes, which may be more than a packet can carry; the length of a property section that a
    /// variable byte integer cannot hold is counted with the integer's largest size.
    /// </returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static long MeasurePropertySection(bool hasMessageExpiry, long propertiesLength)
    {
        long propertyLength = (hasMessageExpiry ? MessageExpirySize : 0) + propertiesLength;
        if (propertiesLength == 0)
        {
            // Five bytes at most, so one byte of length.
            return NoPropertiesSize + propertyLength;
        }

        return propertyLength + (propertyLength > VariableByteInteger.MaxValue
            ? VariableByteInteger.MaxLength
            : VariableByteInteger.GetLength((int)propertyLength));
    }

    /// <summary>
    /// Gets the size of everything before the payload: the fixed header, the topic, the packet identifier at QoS 1
    /// and 2, and the properties with their length. The topic must be well-formed UTF-8, which is not checked (see
    /// <see cref="PublishFields.Topic"/>).
    /// </summary>
    /// <param name="fields">
    /// The fields to encode.
    /// </param>
    /// <param name="payloadLength">
    /// The payload size, which sets the remaining length in the fixed header.
    /// </param>
    /// <returns>
    /// The size in bytes.
    /// </returns>
    /// <exception cref="ArgumentException">
    /// The fields or the payload length cannot be encoded: see <see cref="WriteHeader"/>.
    /// </exception>
    public static int GetHeaderSize(in PublishFields fields, int payloadLength)
    {
        int remainingLength = GetRemainingLength(fields, fields.Properties.Length, payloadLength,
            out int variableHeaderLength);
        return PacketHeader.GetLength(remainingLength) + variableHeaderLength;
    }

    /// <summary>
    /// Gets the size of the whole PUBLISH packet: <see cref="GetHeaderSize"/> plus the payload. The topic must be
    /// well-formed UTF-8, which is not checked (see <see cref="PublishFields.Topic"/>).
    /// </summary>
    /// <param name="fields">
    /// The fields to encode.
    /// </param>
    /// <param name="payloadLength">
    /// The payload size.
    /// </param>
    /// <returns>
    /// The size in bytes.
    /// </returns>
    /// <exception cref="ArgumentException">
    /// The fields or the payload length cannot be encoded: see <see cref="WriteHeader"/>.
    /// </exception>
    public static int GetSize(in PublishFields fields, int payloadLength)
    {
        int remainingLength = GetRemainingLength(fields, fields.Properties.Length, payloadLength, out _);
        return PacketHeader.GetLength(remainingLength) + remainingLength;
    }

    /// <summary>
    /// Writes everything before the payload, for a server that writes a large payload from the host memory
    /// itself. The remaining length counts <paramref name="payloadLength"/> bytes that this call does not write.
    /// The topic must be well-formed UTF-8, which is not checked (see <see cref="PublishFields.Topic"/>).
    /// </summary>
    /// <param name="destination">
    /// Where to write; it must hold at least <see cref="GetHeaderSize"/> bytes.
    /// </param>
    /// <param name="fields">
    /// The fields to encode.
    /// </param>
    /// <param name="payloadLength">
    /// The size of the payload the caller will write after the header.
    /// </param>
    /// <returns>
    /// The number of bytes written, equal to <see cref="GetHeaderSize"/>.
    /// </returns>
    /// <exception cref="ArgumentException">
    /// A caller bug, checked before the first byte is written so nothing is written: the destination is too small,
    /// the QoS is not 0, 1 or 2, the identifier is not 0 at QoS 0 and from 1 to 65,535 at QoS 1 and 2, DUP is set at
    /// QoS 0, the topic is empty, holds <c>+</c>, <c>#</c> or U+0000 or is over 65,535 bytes, the payload length is
    /// negative, or the remaining length would pass <see cref="VariableByteInteger.MaxValue"/>. A topic the caller
    /// vouches for (<see cref="PublishFields.IsTopicValidated"/>) is not scanned for <c>+</c>, <c>#</c> and U+0000;
    /// everything else is checked all the same.
    /// </exception>
    public static int WriteHeader(Span<byte> destination, in PublishFields fields, int payloadLength)
    {
        int remainingLength = GetRemainingLength(fields, fields.Properties.Length, payloadLength,
            out int variableHeaderLength);
        if (destination.Length < PacketHeader.GetLength(remainingLength) + variableHeaderLength)
        {
            CodecThrow.DestinationTooSmall(nameof(destination));
        }

        return WriteHeaderCore(destination, fields, remainingLength, fields.Properties.Length);
    }

    /// <summary>
    /// Writes a whole PUBLISH packet: the header and a copy of the payload. The properties written are the Message
    /// Expiry Interval, when the fields carry one, and then <see cref="PublishFields.Properties"/>. The topic
    /// must be well-formed UTF-8, which is not checked (see <see cref="PublishFields.Topic"/>).
    /// </summary>
    /// <param name="destination">
    /// Where to write; it must hold at least <see cref="GetSize"/> bytes.
    /// </param>
    /// <param name="fields">
    /// The fields to encode.
    /// </param>
    /// <param name="payload">
    /// The application message.
    /// </param>
    /// <returns>
    /// The number of bytes written, equal to <see cref="GetSize"/>.
    /// </returns>
    /// <exception cref="ArgumentException">
    /// A caller bug, as for <see cref="WriteHeader"/>; nothing is written.
    /// </exception>
    public static int Write(Span<byte> destination, in PublishFields fields, ReadOnlySpan<byte> payload)
    {
        int remainingLength = GetRemainingLength(fields, fields.Properties.Length, payload.Length, out _);
        if (destination.Length < PacketHeader.GetLength(remainingLength) + remainingLength)
        {
            CodecThrow.DestinationTooSmall(nameof(destination));
        }

        int headerLength = WriteHeaderCore(destination, fields, remainingLength, fields.Properties.Length);
        payload.CopyTo(destination[headerLength..]);
        return headerLength + payload.Length;
    }

    /// <summary>
    /// Writes a whole PUBLISH packet but its other properties, which the caller writes itself into the room this
    /// leaves for them, so that they are encoded once, in place, instead of into a buffer of their own and copied.
    /// The property length counts them, after the Message Expiry Interval when the fields carry one. The topic must
    /// be well-formed UTF-8, which is not checked (see <see cref="PublishFields.Topic"/>).
    /// </summary>
    /// <param name="destination">
    /// Where to write; it must hold the whole packet, the properties included.
    /// </param>
    /// <param name="fields">
    /// The fields to encode; their <see cref="PublishFields.Properties"/> must be empty.
    /// </param>
    /// <param name="propertiesLength">
    /// The size of the properties the caller will write, 0 or more.
    /// </param>
    /// <param name="payload">
    /// The application message, copied behind the room.
    /// </param>
    /// <param name="propertiesOffset">
    /// Where in <paramref name="destination"/> the room begins; the caller writes exactly
    /// <paramref name="propertiesLength"/> bytes there.
    /// </param>
    /// <returns>
    /// The number of bytes of the whole packet, the room included.
    /// </returns>
    /// <exception cref="ArgumentException">
    /// A caller bug, as for <see cref="WriteHeader"/>, or a negative <paramref name="propertiesLength"/>; nothing is
    /// written.
    /// </exception>
    public static int WriteLeavingPropertyRoom(Span<byte> destination, in PublishFields fields, int propertiesLength,
        ReadOnlySpan<byte> payload, out int propertiesOffset)
    {
        Debug.Assert(fields.Properties.IsEmpty, "The fields carry properties as well as room for them.");
        if (propertiesLength < 0)
        {
            CodecThrow.Invalid("The length of the properties is negative.", nameof(propertiesLength));
        }

        int remainingLength = GetRemainingLength(fields, propertiesLength, payload.Length, out _);
        int length = PacketHeader.GetLength(remainingLength) + remainingLength;
        if (destination.Length < length)
        {
            CodecThrow.DestinationTooSmall(nameof(destination));
        }

        propertiesOffset = WriteHeaderCore(destination, fields, remainingLength, propertiesLength);
        payload.CopyTo(destination[(propertiesOffset + propertiesLength)..]);
        return length;
    }

    /// <summary>
    /// Gets the size of a whole PUBLISH packet that carries a Subscription Identifier
    /// (<see cref="WriteWithSubscriptionIdentifier"/>). The topic must be well-formed UTF-8, which is not checked
    /// (see <see cref="PublishFields.Topic"/>).
    /// </summary>
    /// <param name="fields">
    /// The fields to encode; their <see cref="PublishFields.Properties"/> must be empty.
    /// </param>
    /// <param name="subscriptionIdentifier">
    /// The Subscription Identifier, from 1 to 268,435,455.
    /// </param>
    /// <param name="properties">
    /// The wire bytes of the other properties, as <see cref="PublishFields.Properties"/> describes them; empty for
    /// none.
    /// </param>
    /// <param name="payloadLength">
    /// The payload size.
    /// </param>
    /// <returns>
    /// The size in bytes. The size of everything before the payload is this less
    /// <paramref name="payloadLength"/>.
    /// </returns>
    /// <exception cref="ArgumentException">
    /// The fields, the subscription identifier or the lengths cannot be encoded: see
    /// <see cref="WriteWithSubscriptionIdentifier"/>.
    /// </exception>
    public static int GetSizeWithSubscriptionIdentifier(in PublishFields fields, uint subscriptionIdentifier,
        ReadOnlySpan<byte> properties, int payloadLength)
    {
        int propertiesLength = MeasureIdentifierAndProperties(fields, subscriptionIdentifier, properties);
        int remainingLength = GetRemainingLength(fields, propertiesLength, payloadLength, out _);
        return PacketHeader.GetLength(remainingLength) + remainingLength;
    }

    /// <summary>
    /// Writes a whole PUBLISH packet that carries a Subscription Identifier (MQTT 5, 3.3.2.3.8), for a server's
    /// delivery to the subscription the identifier belongs to. The properties written are the Message Expiry
    /// Interval, when the fields carry one, then the Subscription Identifier, then
    /// <paramref name="properties"/>. The identifier is one recipient's where the other properties are the
    /// message's, which is why it is not among them. The topic must be well-formed UTF-8, which is not checked (see
    /// <see cref="PublishFields.Topic"/>).
    /// </summary>
    /// <param name="destination">
    /// Where to write; it must hold at least <see cref="GetSizeWithSubscriptionIdentifier"/> bytes.
    /// </param>
    /// <param name="fields">
    /// The fields to encode; their <see cref="PublishFields.Properties"/> must be empty.
    /// </param>
    /// <param name="subscriptionIdentifier">
    /// The Subscription Identifier, from 1 to 268,435,455.
    /// </param>
    /// <param name="properties">
    /// The wire bytes of the other properties, as <see cref="PublishFields.Properties"/> describes them; empty for
    /// none.
    /// </param>
    /// <param name="payload">
    /// The application message.
    /// </param>
    /// <returns>
    /// The number of bytes written, equal to <see cref="GetSizeWithSubscriptionIdentifier"/>.
    /// </returns>
    /// <exception cref="ArgumentException">
    /// A caller bug, as for <see cref="WriteHeader"/>, or a subscription identifier of 0 or above 268,435,455;
    /// nothing is written.
    /// </exception>
    public static int WriteWithSubscriptionIdentifier(Span<byte> destination, in PublishFields fields,
        uint subscriptionIdentifier, ReadOnlySpan<byte> properties, ReadOnlySpan<byte> payload)
    {
        int propertiesLength = MeasureIdentifierAndProperties(fields, subscriptionIdentifier, properties);
        int remainingLength = GetRemainingLength(fields, propertiesLength, payload.Length, out _);
        int length = PacketHeader.GetLength(remainingLength) + remainingLength;
        if (destination.Length < length)
        {
            CodecThrow.DestinationTooSmall(nameof(destination));
        }

        int offset = WriteHeaderCore(destination, fields, remainingLength, propertiesLength);
        offset += WriteIdentifierAndProperties(destination[offset..], subscriptionIdentifier, properties);
        payload.CopyTo(destination[offset..]);
        return length;
    }

    /// <summary>
    /// Writes everything before the payload of a PUBLISH that carries a Subscription Identifier, as
    /// <see cref="WriteHeader"/> does for one without: the remaining length counts
    /// <paramref name="payloadLength"/> bytes that this call does not write. The properties are those of
    /// <see cref="WriteWithSubscriptionIdentifier"/>, in the same order.
    /// </summary>
    /// <param name="destination">
    /// Where to write; it must hold at least <see cref="GetSizeWithSubscriptionIdentifier"/> less
    /// <paramref name="payloadLength"/> bytes.
    /// </param>
    /// <param name="fields">
    /// The fields to encode; their <see cref="PublishFields.Properties"/> must be empty.
    /// </param>
    /// <param name="subscriptionIdentifier">
    /// The Subscription Identifier, from 1 to 268,435,455.
    /// </param>
    /// <param name="properties">
    /// The wire bytes of the other properties, as <see cref="PublishFields.Properties"/> describes them; empty for
    /// none.
    /// </param>
    /// <param name="payloadLength">
    /// The size of the payload the caller will write after the header.
    /// </param>
    /// <returns>
    /// The number of bytes written.
    /// </returns>
    /// <exception cref="ArgumentException">
    /// A caller bug, as for <see cref="WriteHeader"/>, or a subscription identifier of 0 or above 268,435,455;
    /// nothing is written.
    /// </exception>
    public static int WriteHeaderWithSubscriptionIdentifier(Span<byte> destination, in PublishFields fields,
        uint subscriptionIdentifier, ReadOnlySpan<byte> properties, int payloadLength)
    {
        int propertiesLength = MeasureIdentifierAndProperties(fields, subscriptionIdentifier, properties);
        int remainingLength = GetRemainingLength(fields, propertiesLength, payloadLength,
            out int variableHeaderLength);
        if (destination.Length < PacketHeader.GetLength(remainingLength) + variableHeaderLength)
        {
            CodecThrow.DestinationTooSmall(nameof(destination));
        }

        int offset = WriteHeaderCore(destination, fields, remainingLength, propertiesLength);
        return offset + WriteIdentifierAndProperties(destination[offset..], subscriptionIdentifier, properties);
    }

    /// <summary>
    /// Checks a Subscription Identifier and measures it with the properties that follow it: what a PUBLISH with an
    /// identifier counts as its properties after the Message Expiry Interval.
    /// </summary>
    /// <param name="fields">
    /// The fields of the packet, whose own properties must be empty: the header is written with room for the
    /// identifier and <paramref name="properties"/>, which <see cref="WriteIdentifierAndProperties"/> fills.
    /// </param>
    /// <param name="subscriptionIdentifier">
    /// The Subscription Identifier, from 1 to 268,435,455.
    /// </param>
    /// <param name="properties">
    /// The wire bytes of the other properties; empty for none.
    /// </param>
    /// <returns>
    /// The size in bytes: two to five for the identifier, and the properties.
    /// </returns>
    /// <exception cref="ArgumentException">
    /// The subscription identifier is 0 or above 268,435,455, or the properties alone are longer than a packet.
    /// </exception>
    private static int MeasureIdentifierAndProperties(in PublishFields fields, uint subscriptionIdentifier,
        ReadOnlySpan<byte> properties)
    {
        Debug.Assert(fields.Properties.IsEmpty, "The fields carry properties as well as the ones given beside them.");
        Debug.Assert(
            !PropertyBlock.FromValidated(properties).HoldsNotForwarded,
            "The properties hold a Message Expiry Interval, a Subscription Identifier or a Topic Alias.");
        if (subscriptionIdentifier is 0 or > VariableByteInteger.MaxValue)
        {
            CodecThrow.Invalid("The subscription identifier is not from 1 to 268,435,455.", nameof(subscriptionIdentifier));
        }

        // Kept under the largest remaining length, so that the sum below cannot pass an int.
        if (properties.Length > VariableByteInteger.MaxValue)
        {
            CodecThrow.Invalid("The packet is longer than the largest remaining length.", nameof(properties));
        }

        return PropertyWriter.VariableByteIntegerSize((int)subscriptionIdentifier) + properties.Length;
    }

    /// <summary>
    /// Writes a Subscription Identifier and the properties that follow it into the room the header left for them.
    /// </summary>
    /// <param name="destination">
    /// The room, which begins where <see cref="WriteHeaderCore"/> stopped and is already known to be large enough.
    /// </param>
    /// <param name="subscriptionIdentifier">
    /// The Subscription Identifier, which <see cref="MeasureIdentifierAndProperties"/> checked.
    /// </param>
    /// <param name="properties">
    /// The wire bytes of the other properties; empty for none.
    /// </param>
    /// <returns>
    /// The number of bytes written, as <see cref="MeasureIdentifierAndProperties"/> measured them.
    /// </returns>
    private static int WriteIdentifierAndProperties(Span<byte> destination, uint subscriptionIdentifier,
        ReadOnlySpan<byte> properties)
    {
        MqttWriter writer = new(destination);
        PropertyWriter.WriteVariableByteInteger(ref writer, PropertyId.SubscriptionIdentifier, (int)subscriptionIdentifier);
        if (!properties.IsEmpty)
        {
            writer.WriteBytes(properties);
        }

        return writer.Written;
    }

    /// <summary>
    /// Writes the header of already validated fields into a destination already known to be large enough.
    /// </summary>
    /// <param name="destination">
    /// Where to write.
    /// </param>
    /// <param name="fields">
    /// The validated fields.
    /// </param>
    /// <param name="remainingLength">
    /// The remaining length from <see cref="GetRemainingLength"/>.
    /// </param>
    /// <param name="propertiesLength">
    /// The size of the properties after the Message Expiry Interval: those of <paramref name="fields"/>, which are
    /// written, or the room a caller writes them into.
    /// </param>
    /// <returns>
    /// The number of bytes written.
    /// </returns>
    private static int WriteHeaderCore(Span<byte> destination, in PublishFields fields, int remainingLength,
        int propertiesLength)
    {
        int flags = ((int)fields.QoS << QosShift) | (fields.Dup ? DupFlag : 0) | (fields.Retain ? RetainFlag : 0);
        int fixedHeaderLength = PacketHeader.Write(destination, PacketType.Publish, (byte)flags, remainingLength);
        MqttWriter writer = new(destination[fixedHeaderLength..]);

        writer.WriteUtf8String(fields.Topic);
        if (fields.QoS != MqttQoS.AtMostOnce)
        {
            writer.WriteUInt16(fields.PacketIdentifier);
        }

        // A PUBLISH without other properties, the common case, writes its property length from a constant, which the
        // JIT folds into one byte.
        ReadOnlySpan<byte> properties = fields.Properties;
        if (fields.MessageExpiryInterval is { } seconds)
        {
            if (propertiesLength == 0)
            {
                writer.WriteVariableByteInteger(MessageExpirySize);
            }
            else
            {
                writer.WriteVariableByteInteger(MessageExpirySize + propertiesLength);
            }

            writer.WriteByte((byte)PropertyId.MessageExpiryInterval);
            writer.WriteUInt32(seconds);
        }
        else if (propertiesLength == 0)
        {
            writer.WriteVariableByteInteger(0);
        }
        else
        {
            writer.WriteVariableByteInteger(propertiesLength);
        }

        if (!properties.IsEmpty)
        {
            writer.WriteBytes(properties);
        }

        return fixedHeaderLength + writer.Written;
    }

    /// <summary>
    /// Checks the fields and measures the packet once, for the sizes and the writers to share. Every check but one
    /// costs the same whatever the topic: the scan for a wildcard and U+0000 reads every byte of it, and is left
    /// out for a topic the caller vouches for (<see cref="PublishFields.IsTopicValidated"/>), which a server that
    /// sizes and writes the same validated topic for every recipient would otherwise pay for on every call.
    /// </summary>
    /// <param name="fields">
    /// The fields to check.
    /// </param>
    /// <param name="propertiesLength">
    /// The size of the properties after the Message Expiry Interval: those of <paramref name="fields"/>, or the room
    /// a caller writes them into.
    /// </param>
    /// <param name="payloadLength">
    /// The payload size.
    /// </param>
    /// <param name="variableHeaderLength">
    /// The size of the variable header: topic, identifier, property length, the Message Expiry Interval when the
    /// fields carry one, and the other properties.
    /// </param>
    /// <returns>
    /// The remaining length: the variable header plus the payload.
    /// </returns>
    /// <exception cref="ArgumentException">
    /// See <see cref="WriteHeader"/>.
    /// </exception>
    private static int GetRemainingLength(in PublishFields fields, int propertiesLength, int payloadLength,
        out int variableHeaderLength)
    {
        if (fields.QoS > MqttQoS.ExactlyOnce)
        {
            CodecThrow.Invalid("The QoS is not 0, 1 or 2.", "QoS");
        }

        bool hasIdentifier = fields.QoS != MqttQoS.AtMostOnce;
        if (hasIdentifier == (fields.PacketIdentifier == 0))
        {
            CodecThrow.Invalid("The packet identifier must be 0 at QoS 0 and from 1 to 65,535 at QoS 1 and 2.", "PacketIdentifier");
        }

        // A sender must clear DUP at QoS 0 (MQTT-3.3.1-2); the decoder accepts it on input, the encoder does not send it.
        if (fields.Dup && !hasIdentifier)
        {
            CodecThrow.Invalid("DUP cannot be set at QoS 0.", "Dup");
        }

        if (payloadLength < 0)
        {
            CodecThrow.Invalid("The payload length is negative.", nameof(payloadLength));
        }

        // Throws when the topic is over 65,535 bytes. Summed in a long: the properties may be as large as the payload.
        long length = FieldSize.Utf8String(fields.Topic)
            + MeasurePropertySection(fields.MessageExpiryInterval.HasValue, propertiesLength);
        if (hasIdentifier)
        {
            length += IdentifierSize;
        }

        // One scan for the wildcards and U+0000, unless the caller vouches for the topic; an empty one is refused
        // either way. Well-formed UTF-8 is the caller's duty, asserted in debug builds, as is what it vouched for.
        if (fields.Topic.IsEmpty || (!fields.IsTopicValidated && !Topics.IsValidName(fields.Topic)))
        {
            CodecThrow.Invalid("The topic is empty or holds a wildcard or U+0000.", "Topic");
        }

        Debug.Assert(Topics.IsValidName(fields.Topic), "The topic the caller vouched for holds a wildcard or U+0000.");
        Debug.Assert(Utf8.IsValid(fields.Topic), "The topic is not well-formed UTF-8.");
        Debug.Assert(
            !PropertyBlock.FromValidated(fields.Properties).HoldsNotForwarded,
            "The properties hold a Message Expiry Interval, a Subscription Identifier or a Topic Alias.");

        if (length + payloadLength > VariableByteInteger.MaxValue)
        {
            CodecThrow.Invalid("The packet is longer than the largest remaining length.", nameof(payloadLength));
        }

        variableHeaderLength = (int)length;
        return (int)length + payloadLength;
    }
}
