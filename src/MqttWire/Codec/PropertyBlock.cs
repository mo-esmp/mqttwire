using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace MqttWire.Codec;

/// <summary>
/// A validated MQTT 5 property block: the properties without their length prefix. The accessors walk the
/// already validated bytes again, so they have no error paths and allocate nothing.
/// </summary>
[StructLayout(LayoutKind.Auto)]
internal readonly ref struct PropertyBlock
{
    /// <summary>
    /// The number of table slots: one per identifier up to the highest one.
    /// </summary>
    private const int TableLength = (int)PropertyId.SharedSubscriptionAvailable + 1;

    /// <summary>
    /// Every context flag; the user property is allowed and repeatable in all of them.
    /// </summary>
    private const PropertyContext EveryContext = (PropertyContext)2047;

    /// <summary>
    /// The value rule: any value of the type is allowed.
    /// </summary>
    private const byte NoRule = 0;

    /// <summary>
    /// The value rule: 0 is a protocol error.
    /// </summary>
    private const byte NonZero = 1;

    /// <summary>
    /// The value rule: anything other than 0 or 1 is a protocol error.
    /// </summary>
    private const byte ZeroOrOne = 2;

    /// <summary>
    /// The value rule: a string that is not a topic name, empty or holding a wildcard, is a protocol error.
    /// </summary>
    private const byte TopicName = 3;

    /// <summary>
    /// The presence bits of the properties a PUBLISH that is sent on leaves out: the Message Expiry Interval, which
    /// is counted down and written anew, and the Subscription Identifier and Topic Alias, which belong to one
    /// connection.
    /// </summary>
    private const ulong NotForwarded = (1UL << (int)PropertyId.MessageExpiryInterval)
        | (1UL << (int)PropertyId.SubscriptionIdentifier)
        | (1UL << (int)PropertyId.TopicAlias);

    /// <summary>
    /// The presence bit of the Message Expiry Interval: of the three a PUBLISH that is sent on leaves out, the only
    /// one a client's publish brings to the server's host. A Topic Alias closes the connection before the host sees
    /// the publish, and a Subscription Identifier from a client is a protocol error.
    /// </summary>
    private const ulong ExpiryOnly = 1UL << (int)PropertyId.MessageExpiryInterval;

    /// <summary>
    /// The bytes a Message Expiry Interval takes: its identifier and a four-byte integer. It is not repeatable.
    /// </summary>
    private const int ExpirySize = 1 + sizeof(uint);

    /// <summary>
    /// The property table (MQTT 5, 2.2.2.2) indexed by identifier; an unlisted identifier has no allowed context, so it is unknown.
    /// </summary>
    private static readonly Entry[] s_entries = BuildTable();

    /// <summary>
    /// The validated properties, without the length prefix.
    /// </summary>
    private readonly ReadOnlySpan<byte> _properties;

    /// <summary>
    /// One bit per identifier (bit n for identifier n) set for every property the block holds, repeatable ones
    /// included; it makes <see cref="Contains"/> a bit test.
    /// </summary>
    private readonly ulong _present;

    /// <summary>
    /// Wraps an already validated span.
    /// </summary>
    /// <param name="properties">
    /// The validated properties, without the length prefix.
    /// </param>
    /// <param name="present">
    /// The presence mask of the identifiers in <paramref name="properties"/>.
    /// </param>
    private PropertyBlock(ReadOnlySpan<byte> properties, ulong present)
    {
        _properties = properties;
        _present = present;
    }

    /// <summary>
    /// A block with no properties; the same as <c>default</c>.
    /// </summary>
    public static PropertyBlock Empty => default;

    /// <summary>
    /// Whether the block holds no property at all. A test of the presence mask, which a block that holds any
    /// property has a bit set in.
    /// </summary>
    public bool IsEmpty => _present == 0;

    /// <summary>
    /// The user properties in wire order; enumerating a block without one yields nothing and, as the presence mask
    /// tells, does not walk the block.
    /// </summary>
    public UserPropertyEnumerator UserProperties => Contains(PropertyId.UserProperty) ? new(_properties) : default;

    /// <summary>
    /// The subscription identifiers in wire order, a repeated value as often as it came; enumerating a block
    /// without one yields nothing and, as the presence mask tells, does not walk the block.
    /// </summary>
    public SubscriptionIdentifierEnumerator SubscriptionIdentifiers =>
        Contains(PropertyId.SubscriptionIdentifier) ? new(_properties) : default;

    /// <summary>
    /// The Payload Format Indicator, or <see cref="MqttPayloadFormat.Unspecified"/> when the block holds none; the
    /// decoder refused any value above 1.
    /// </summary>
    public MqttPayloadFormat PayloadFormat =>
        TryGetInteger(PropertyId.PayloadFormatIndicator, out uint value) ? (MqttPayloadFormat)value : default;

    /// <summary>
    /// Whether the block holds a property that a PUBLISH that is sent on leaves out: a Message Expiry Interval, a
    /// Subscription Identifier or a Topic Alias. A bit test.
    /// </summary>
    public bool HoldsNotForwarded => (_present & NotForwarded) != 0;

    /// <summary>
    /// The number of bytes of the properties that a PUBLISH that is sent on carries: the block, less a Message
    /// Expiry Interval, a Subscription Identifier and a Topic Alias. A block that holds none of the three, or only
    /// the Message Expiry Interval, as a client's publish to the server does, is not walked.
    /// </summary>
    public int ForwardedLength
    {
        get
        {
            if (!HoldsNotForwarded)
            {
                return _properties.Length;
            }

            if ((_present & NotForwarded) == ExpiryOnly)
            {
                return _properties.Length - ExpirySize;
            }

            int length = 0;
            MqttReader reader = new(_properties);
            while (NextForwarded(ref reader, out ReadOnlySpan<byte> property))
            {
                length += property.Length;
            }

            return length;
        }
    }

    /// <summary>
    /// Wraps the bytes of properties that were validated before, such as those a host or the router keeps, and
    /// walks them once to rebuild the presence mask, so that the readers work as on a block just read.
    /// </summary>
    /// <param name="properties">
    /// Properties that passed <see cref="TryRead"/> or were written by MqttWire, without the length prefix. They are
    /// not checked again: bytes of any other kind give unspecified results.
    /// </param>
    /// <returns>
    /// The block; empty for no bytes, which costs no walk.
    /// </returns>
    public static PropertyBlock FromValidated(ReadOnlySpan<byte> properties)
    {
        ulong present = 0;
        MqttReader reader = new(properties);
        while (reader.Remaining > 0)
        {
            reader.TryReadByte(out byte id);
            present |= 1UL << id;
            ReadValidated(ref reader, s_entries[id].Type, out _, out _);
        }

        return new PropertyBlock(properties, present);
    }

    /// <summary>
    /// Copies the properties that a PUBLISH that is sent on carries, in the order they came
    /// (<see cref="ForwardedLength"/>). A block that holds none of the three that are left out is one copy; one that
    /// holds only the Message Expiry Interval is two, around it, after a walk that stops at it.
    /// </summary>
    /// <param name="destination">
    /// Where to copy; at least <see cref="ForwardedLength"/> bytes.
    /// </param>
    /// <returns>
    /// The number of bytes copied, which is <see cref="ForwardedLength"/>.
    /// </returns>
    /// <exception cref="ArgumentException">
    /// The destination is too small; part of the properties may have been copied.
    /// </exception>
    public int CopyForwardedTo(Span<byte> destination)
    {
        if (!HoldsNotForwarded)
        {
            _properties.CopyTo(destination);
            return _properties.Length;
        }

        if ((_present & NotForwarded) == ExpiryOnly)
        {
            int at = OffsetOf(PropertyId.MessageExpiryInterval);
            ReadOnlySpan<byte> after = _properties[(at + ExpirySize)..];
            _properties[..at].CopyTo(destination);
            after.CopyTo(destination[at..]);
            return at + after.Length;
        }

        int written = 0;
        MqttReader reader = new(_properties);
        while (NextForwarded(ref reader, out ReadOnlySpan<byte> property))
        {
            property.CopyTo(destination[written..]);
            written += property.Length;
        }

        return written;
    }

    /// <summary>
    /// Tells whether the properties that a PUBLISH that is sent on carries are, byte for byte, those of another
    /// block of forwarded properties, such as one the router keeps. Allocates nothing, and walks the block as
    /// <see cref="CopyForwardedTo"/> does.
    /// </summary>
    /// <param name="forwarded">
    /// The bytes to compare with, which hold no property that is left out.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when <see cref="CopyForwardedTo"/> would write exactly these bytes.
    /// </returns>
    public bool ForwardedEquals(ReadOnlySpan<byte> forwarded)
    {
        if (!HoldsNotForwarded)
        {
            return _properties.SequenceEqual(forwarded);
        }

        if ((_present & NotForwarded) == ExpiryOnly)
        {
            if (forwarded.Length != _properties.Length - ExpirySize)
            {
                return false;
            }

            int at = OffsetOf(PropertyId.MessageExpiryInterval);
            return _properties[..at].SequenceEqual(forwarded[..at])
                && _properties[(at + ExpirySize)..].SequenceEqual(forwarded[at..]);
        }

        int offset = 0;
        MqttReader reader = new(_properties);
        while (NextForwarded(ref reader, out ReadOnlySpan<byte> property))
        {
            if (forwarded.Length - offset < property.Length
                || !property.SequenceEqual(forwarded.Slice(offset, property.Length)))
            {
                return false;
            }

            offset += property.Length;
        }

        return offset == forwarded.Length;
    }

    /// <summary>
    /// Reads the length and the whole block, validates it in one pass and moves the reader past it.
    /// </summary>
    /// <param name="reader">
    /// The reader, positioned at the property length; after a failure its position is unspecified.
    /// </param>
    /// <param name="context">
    /// The packet the block belongs to; a single flag.
    /// </param>
    /// <param name="block">
    /// The validated block; <see cref="Empty"/> unless the result is success.
    /// </param>
    /// <returns>
    /// <see cref="MqttReasonCode.Success"/>; <see cref="MqttReasonCode.MalformedPacket"/> for a block or value running
    /// past its end, an unknown property, one not allowed in the context, invalid UTF-8 or a repeated once-only property;
    /// <see cref="MqttReasonCode.ProtocolError"/> for a value the standard forbids: a number outside its range, or a
    /// Response Topic that is empty or holds a wildcard; and for a second Subscription Identifier where it may come
    /// once, in a SUBSCRIBE. The first fault in byte order decides.
    /// </returns>
    public static MqttReasonCode TryRead(scoped ref MqttReader reader, PropertyContext context, out PropertyBlock block)
    {
        block = default;
        if (!reader.TryReadVariableByteInteger(out int length) || !reader.TryReadBytes(length, out ReadOnlySpan<byte> span))
        {
            return MqttReasonCode.MalformedPacket;
        }

        MqttReader properties = new(span);
        ulong present = 0;
        while (properties.Remaining > 0)
        {
            properties.TryReadByte(out byte id);
            if (id >= TableLength)
            {
                return MqttReasonCode.MalformedPacket;
            }

            ref readonly Entry entry = ref s_entries[id];
            if ((entry.Allowed & context) == PropertyContext.None
                || !TryReadValue(ref properties, entry.Type, out uint number, out ReadOnlySpan<byte> bytes))
            {
                return MqttReasonCode.MalformedPacket;
            }

            ulong bit = 1UL << id;
            if ((entry.Repeatable & context) == PropertyContext.None && (present & bit) != 0)
            {
                return GetRepeatFault(id);
            }

            present |= bit;

            if ((entry.Rule == NonZero && number == 0)
                || (entry.Rule == ZeroOrOne && number > 1)
                || (entry.Rule == TopicName && !Topics.IsValidName(bytes)))
            {
                return MqttReasonCode.ProtocolError;
            }
        }

        block = new PropertyBlock(span, present);
        return MqttReasonCode.Success;
    }

    /// <summary>
    /// Validates properties that come without their length, such as those a server's store kept of a message, by
    /// the rules <see cref="TryRead"/> applies to a packet. Not on the read path of a packet: the loop is a copy of
    /// that of <see cref="TryRead"/>, not shared with it, which a test holds the same (see
    /// <see cref="GetRepeatFault"/> for what a change to that loop costs).
    /// </summary>
    /// <param name="properties">
    /// The properties, without the length prefix. The block refers to them.
    /// </param>
    /// <param name="context">
    /// The packet the properties belong to; a single flag.
    /// </param>
    /// <param name="block">
    /// The validated block; <see cref="Empty"/> unless the result is <see langword="true"/>.
    /// </param>
    /// <returns>
    /// <see langword="true"/> exactly where <see cref="TryRead"/> answers <see cref="MqttReasonCode.Success"/> for the
    /// same bytes behind their length; <see langword="false"/> for any fault it finds.
    /// </returns>
    public static bool TryReadWithoutLength(ReadOnlySpan<byte> properties, PropertyContext context,
        out PropertyBlock block)
    {
        block = default;
        MqttReader reader = new(properties);
        ulong present = 0;
        while (reader.Remaining > 0)
        {
            reader.TryReadByte(out byte id);
            if (id >= TableLength)
            {
                return false;
            }

            ref readonly Entry entry = ref s_entries[id];
            if ((entry.Allowed & context) == PropertyContext.None
                || !TryReadValue(ref reader, entry.Type, out uint number, out ReadOnlySpan<byte> bytes))
            {
                return false;
            }

            ulong bit = 1UL << id;
            if ((entry.Repeatable & context) == PropertyContext.None && (present & bit) != 0)
            {
                return false;
            }

            present |= bit;

            if ((entry.Rule == NonZero && number == 0)
                || (entry.Rule == ZeroOrOne && number > 1)
                || (entry.Rule == TopicName && !Topics.IsValidName(bytes)))
            {
                return false;
            }
        }

        block = new PropertyBlock(properties, present);
        return true;
    }

    /// <summary>
    /// The fault of a property that came a second time where it may come once. One repeat is a protocol error, as
    /// the standard's own section names it and so that a host can tell it apart: a second Subscription Identifier,
    /// which only a SUBSCRIBE takes once (MQTT 5, 3.8.2.1.2). It is a method of its own and never compiled into
    /// <see cref="TryRead"/>: with the choice inside the loop, a PUBLISH with properties took about 5 ns more to
    /// decode on .NET 10 (<c>docs/bench/2026-12-subscription-identifiers.md</c>, section 7).
    /// </summary>
    /// <param name="id">
    /// The property that came twice.
    /// </param>
    /// <returns>
    /// <see cref="MqttReasonCode.ProtocolError"/> for a Subscription Identifier, and
    /// <see cref="MqttReasonCode.MalformedPacket"/> for any other property.
    /// </returns>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static MqttReasonCode GetRepeatFault(byte id) =>
        id == (byte)PropertyId.SubscriptionIdentifier ? MqttReasonCode.ProtocolError : MqttReasonCode.MalformedPacket;

    /// <summary>
    /// Tells whether the block holds the property, repeatable ones included. It is a bit test on the mask built
    /// while the block was validated: it does not walk the block.
    /// </summary>
    /// <param name="id">
    /// The property to look for.
    /// </param>
    /// <returns>
    /// <see langword="true"/> if the property is present.
    /// </returns>
    public bool Contains(PropertyId id) => (uint)id < TableLength && (_present & (1UL << (int)id)) != 0;

    /// <summary>
    /// Gets the first occurrence of a byte, two-byte, four-byte or variable byte integer property.
    /// </summary>
    /// <param name="id">
    /// The property to look for.
    /// </param>
    /// <param name="value">
    /// The value, or 0 when the result is <see langword="false"/>.
    /// </param>
    /// <returns>
    /// <see langword="false"/> if the property is absent or is not an integer property.
    /// </returns>
    public bool TryGetInteger(PropertyId id, out uint value)
    {
        if (Contains(id) && IsInteger(id) && TryFind(_properties, id, out value, out _))
        {
            return true;
        }

        value = 0;
        return false;
    }

    /// <summary>
    /// Gets the first occurrence of a byte, two-byte, four-byte or variable byte integer property in validated bytes
    /// that have no presence mask, such as those a host keeps: one walk that stops at the first match, instead of
    /// <see cref="FromValidated"/>'s walk over every property and then the search.
    /// </summary>
    /// <param name="properties">
    /// Properties that passed <see cref="TryRead"/> or were written by MqttWire, without the length prefix. They are
    /// not checked again: bytes of any other kind give unspecified results.
    /// </param>
    /// <param name="id">
    /// The property to look for.
    /// </param>
    /// <param name="value">
    /// The value, or 0 when the result is <see langword="false"/>.
    /// </param>
    /// <returns>
    /// <see langword="false"/> if the property is absent or is not an integer property.
    /// </returns>
    public static bool TryGetValidatedInteger(ReadOnlySpan<byte> properties, PropertyId id, out uint value)
    {
        if ((uint)id < TableLength && IsInteger(id) && TryFind(properties, id, out value, out _))
        {
            return true;
        }

        value = 0;
        return false;
    }

    /// <summary>
    /// Gets the first occurrence of a string or binary property in validated bytes that have no presence mask, with
    /// one walk that stops at the first match, as <see cref="TryGetValidatedInteger"/> does.
    /// </summary>
    /// <param name="properties">
    /// Properties that passed <see cref="TryRead"/> or were written by MqttWire, without the length prefix.
    /// </param>
    /// <param name="id">
    /// The property to look for.
    /// </param>
    /// <param name="value">
    /// The bytes without their length prefix, or empty when the result is <see langword="false"/>.
    /// </param>
    /// <returns>
    /// <see langword="false"/> if the property is absent or is not a string or binary property.
    /// </returns>
    public static bool TryGetValidatedBytes(ReadOnlySpan<byte> properties, PropertyId id, out ReadOnlySpan<byte> value)
    {
        if ((uint)id < TableLength && IsBytes(id) && TryFind(properties, id, out _, out value))
        {
            return true;
        }

        value = default;
        return false;
    }

    /// <summary>
    /// Gets the first occurrence of a string or binary property, without its length prefix.
    /// </summary>
    /// <param name="id">
    /// The property to look for.
    /// </param>
    /// <param name="value">
    /// The bytes, or empty when the result is <see langword="false"/>.
    /// </param>
    /// <returns>
    /// <see langword="false"/> if the property is absent or is not a string or binary property.
    /// </returns>
    public bool TryGetBytes(PropertyId id, out ReadOnlySpan<byte> value)
    {
        if (Contains(id) && IsBytes(id) && TryFind(_properties, id, out _, out value))
        {
            return true;
        }

        value = default;
        return false;
    }

    /// <summary>
    /// Gets the first occurrence of a string or binary property, or an empty span when the block holds none.
    /// </summary>
    /// <param name="id">
    /// The property to look for.
    /// </param>
    /// <returns>
    /// The bytes, without their length prefix.
    /// </returns>
    public ReadOnlySpan<byte> GetBytes(PropertyId id)
    {
        TryGetBytes(id, out ReadOnlySpan<byte> value);
        return value;
    }

    /// <summary>
    /// Gets the first occurrence of a string property as a string. Allocates.
    /// </summary>
    /// <param name="id">
    /// The property to look for.
    /// </param>
    /// <returns>
    /// The string; <see langword="null"/> when the block holds none, and an empty string for one of zero bytes.
    /// </returns>
    public string? GetString(PropertyId id) =>
        TryGetBytes(id, out ReadOnlySpan<byte> value) ? System.Text.Encoding.UTF8.GetString(value) : null;

    /// <summary>
    /// Reads and validates one value of the given type; used only while a block is being validated.
    /// </summary>
    /// <param name="reader">
    /// The reader, positioned at the value; a failed read of a string pair may already have consumed its name.
    /// </param>
    /// <param name="type">
    /// The wire type of the value.
    /// </param>
    /// <param name="number">
    /// The value of an integer type, otherwise 0.
    /// </param>
    /// <param name="bytes">
    /// The data of a string or binary type, the value of a pair; otherwise empty.
    /// </param>
    /// <returns>
    /// <see langword="false"/> if the value is cut short or invalid UTF-8.
    /// </returns>
    internal static bool TryReadValue(scoped ref MqttReader reader, PropertyType type, out uint number, out ReadOnlySpan<byte> bytes)
    {
        number = 0;
        bytes = default;
        switch (type)
        {
            case PropertyType.Byte:
                bool readByte = reader.TryReadByte(out byte single);
                number = single;
                return readByte;
            case PropertyType.UInt16:
                bool readShort = reader.TryReadUInt16(out ushort twoBytes);
                number = twoBytes;
                return readShort;
            case PropertyType.UInt32:
                return reader.TryReadUInt32(out number);
            case PropertyType.VariableByteInteger:
                bool readVariable = reader.TryReadVariableByteInteger(out int variable);
                number = (uint)variable;
                return readVariable;
            case PropertyType.String:
                return reader.TryReadUtf8String(out bytes);
            case PropertyType.Binary:
                return reader.TryReadBinary(out bytes);
            default:
                return reader.TryReadUtf8String(out _) && reader.TryReadUtf8String(out bytes);
        }
    }

    /// <summary>
    /// Reads one value of an already validated block without validating it again; it never fails and
    /// allocates nothing. The reader must be positioned at a value of the given type inside a validated block.
    /// </summary>
    /// <param name="reader">
    /// The reader, positioned at the value; it moves past it.
    /// </param>
    /// <param name="type">
    /// The wire type of the value.
    /// </param>
    /// <param name="number">
    /// The value of an integer type, otherwise 0.
    /// </param>
    /// <param name="bytes">
    /// The data of a string or binary type, the value of a pair; otherwise empty.
    /// </param>
    internal static void ReadValidated(scoped ref MqttReader reader, PropertyType type, out uint number, out ReadOnlySpan<byte> bytes)
    {
        number = 0;
        bytes = default;
        switch (type)
        {
            case PropertyType.Byte:
                reader.TryReadByte(out byte single);
                number = single;
                break;
            case PropertyType.UInt16:
                reader.TryReadUInt16(out ushort twoBytes);
                number = twoBytes;
                break;
            case PropertyType.UInt32:
                reader.TryReadUInt32(out number);
                break;
            case PropertyType.VariableByteInteger:
                reader.TryReadVariableByteInteger(out int variable);
                number = (uint)variable;
                break;
            case PropertyType.String:
            case PropertyType.Binary:
                reader.TryReadBinary(out bytes);
                break;
            default:
                reader.TryReadBinary(out _);
                reader.TryReadBinary(out bytes);
                break;
        }
    }

    /// <summary>
    /// Gets the wire type of a property that has already been validated.
    /// </summary>
    /// <param name="id">
    /// The identifier byte of a property in a validated block.
    /// </param>
    /// <returns>
    /// The wire type of the property.
    /// </returns>
    internal static PropertyType TypeOf(byte id) => s_entries[id].Type;

    /// <summary>
    /// Tells whether a property is of an integer type: a byte, a two-byte, a four-byte or a variable byte integer.
    /// </summary>
    /// <param name="id">
    /// The property, inside the table.
    /// </param>
    /// <returns>
    /// <see langword="true"/> for an integer property.
    /// </returns>
    private static bool IsInteger(PropertyId id) =>
        s_entries[(int)id].Type is not (PropertyType.String or PropertyType.Binary or PropertyType.StringPair);

    /// <summary>
    /// Tells whether a property is a string or binary data.
    /// </summary>
    /// <param name="id">
    /// The property, inside the table.
    /// </param>
    /// <returns>
    /// <see langword="true"/> for a string or binary property; a user property, a pair, is neither.
    /// </returns>
    private static bool IsBytes(PropertyId id) => s_entries[(int)id].Type is (PropertyType.String or PropertyType.Binary);

    /// <summary>
    /// Walks validated properties for the first occurrence of a property, and stops there.
    /// </summary>
    /// <param name="properties">
    /// The validated properties, without the length prefix.
    /// </param>
    /// <param name="id">
    /// The property to look for.
    /// </param>
    /// <param name="number">
    /// The value if it is an integer property, otherwise 0.
    /// </param>
    /// <param name="bytes">
    /// The data if it is a string or binary property, otherwise empty.
    /// </param>
    /// <returns>
    /// <see langword="false"/> if the property is absent; no properties return at once.
    /// </returns>
    private static bool TryFind(ReadOnlySpan<byte> properties, PropertyId id, out uint number,
        out ReadOnlySpan<byte> bytes)
    {
        number = 0;
        bytes = default;
        if (properties.IsEmpty)
        {
            return false;
        }

        MqttReader reader = new(properties);
        while (reader.Remaining > 0)
        {
            reader.TryReadByte(out byte current);
            ReadValidated(ref reader, s_entries[current].Type, out number, out bytes);
            if (current == (byte)id)
            {
                return true;
            }
        }

        number = 0;
        bytes = default;
        return false;
    }

    /// <summary>
    /// Walks the validated block to the first occurrence of a property it holds, and stops there.
    /// </summary>
    /// <param name="id">
    /// The property, which <see cref="Contains"/> says the block holds.
    /// </param>
    /// <returns>
    /// The offset of its identifier in the block.
    /// </returns>
    private int OffsetOf(PropertyId id)
    {
        MqttReader reader = new(_properties);
        while (true)
        {
            int start = _properties.Length - reader.Remaining;
            reader.TryReadByte(out byte current);
            if (current == (byte)id)
            {
                return start;
            }

            ReadValidated(ref reader, s_entries[current].Type, out _, out _);
        }
    }

    /// <summary>
    /// Walks the validated block to the next property that a PUBLISH that is sent on carries, skipping a Message
    /// Expiry Interval, a Subscription Identifier and a Topic Alias.
    /// </summary>
    /// <param name="reader">
    /// A reader over <see cref="_properties"/>, positioned at a property; it moves past the property found.
    /// </param>
    /// <param name="property">
    /// The whole property found, its identifier included; empty when the result is <see langword="false"/>.
    /// </param>
    /// <returns>
    /// <see langword="false"/> when no such property is left.
    /// </returns>
    private bool NextForwarded(scoped ref MqttReader reader, out ReadOnlySpan<byte> property)
    {
        while (reader.Remaining > 0)
        {
            int start = _properties.Length - reader.Remaining;
            reader.TryReadByte(out byte id);
            ReadValidated(ref reader, s_entries[id].Type, out _, out _);
            if ((NotForwarded & (1UL << id)) == 0)
            {
                property = _properties[start..(_properties.Length - reader.Remaining)];
                return true;
            }
        }

        property = default;
        return false;
    }

    /// <summary>
    /// Builds the property table.
    /// </summary>
    /// <returns>
    /// The table indexed by identifier.
    /// </returns>
    private static Entry[] BuildTable()
    {
        Entry[] table = new Entry[TableLength];
        const PropertyContext PublishOrWill = PropertyContext.Publish | PropertyContext.Will;
        const PropertyContext ConnectOrConnAck = PropertyContext.Connect | PropertyContext.ConnAck;
        Set(table, PropertyId.PayloadFormatIndicator, PropertyType.Byte, ZeroOrOne, PublishOrWill);
        Set(table, PropertyId.MessageExpiryInterval, PropertyType.UInt32, NoRule, PublishOrWill);
        Set(table, PropertyId.ContentType, PropertyType.String, NoRule, PublishOrWill);
        Set(table, PropertyId.ResponseTopic, PropertyType.String, TopicName, PublishOrWill);
        Set(table, PropertyId.CorrelationData, PropertyType.Binary, NoRule, PublishOrWill);
        Set(table, PropertyId.SubscriptionIdentifier, PropertyType.VariableByteInteger, NonZero, PropertyContext.Publish | PropertyContext.Subscribe, PropertyContext.Publish);
        Set(table, PropertyId.SessionExpiryInterval, PropertyType.UInt32, NoRule, ConnectOrConnAck | PropertyContext.Disconnect);
        Set(table, PropertyId.AssignedClientIdentifier, PropertyType.String, NoRule, PropertyContext.ConnAck);
        Set(table, PropertyId.ServerKeepAlive, PropertyType.UInt16, NoRule, PropertyContext.ConnAck);
        Set(table, PropertyId.AuthenticationMethod, PropertyType.String, NoRule, ConnectOrConnAck | PropertyContext.Auth);
        Set(table, PropertyId.AuthenticationData, PropertyType.Binary, NoRule, ConnectOrConnAck | PropertyContext.Auth);
        Set(table, PropertyId.RequestProblemInformation, PropertyType.Byte, ZeroOrOne, PropertyContext.Connect);
        Set(table, PropertyId.WillDelayInterval, PropertyType.UInt32, NoRule, PropertyContext.Will);
        Set(table, PropertyId.RequestResponseInformation, PropertyType.Byte, ZeroOrOne, PropertyContext.Connect);
        Set(table, PropertyId.ResponseInformation, PropertyType.String, NoRule, PropertyContext.ConnAck);
        Set(table, PropertyId.ServerReference, PropertyType.String, NoRule, PropertyContext.ConnAck | PropertyContext.Disconnect);
        Set(
            table,
            PropertyId.ReasonString,
            PropertyType.String,
            NoRule,
            PropertyContext.ConnAck | PropertyContext.Ack | PropertyContext.SubAck | PropertyContext.UnsubAck | PropertyContext.Disconnect | PropertyContext.Auth);
        Set(table, PropertyId.ReceiveMaximum, PropertyType.UInt16, NonZero, ConnectOrConnAck);
        Set(table, PropertyId.TopicAliasMaximum, PropertyType.UInt16, NoRule, ConnectOrConnAck);
        Set(table, PropertyId.TopicAlias, PropertyType.UInt16, NonZero, PropertyContext.Publish);
        Set(table, PropertyId.MaximumQoS, PropertyType.Byte, ZeroOrOne, PropertyContext.ConnAck);
        Set(table, PropertyId.RetainAvailable, PropertyType.Byte, ZeroOrOne, PropertyContext.ConnAck);
        Set(table, PropertyId.UserProperty, PropertyType.StringPair, NoRule, EveryContext, EveryContext);
        Set(table, PropertyId.MaximumPacketSize, PropertyType.UInt32, NonZero, ConnectOrConnAck);
        Set(table, PropertyId.WildcardSubscriptionAvailable, PropertyType.Byte, ZeroOrOne, PropertyContext.ConnAck);
        Set(table, PropertyId.SubscriptionIdentifierAvailable, PropertyType.Byte, ZeroOrOne, PropertyContext.ConnAck);
        Set(table, PropertyId.SharedSubscriptionAvailable, PropertyType.Byte, ZeroOrOne, PropertyContext.ConnAck);
        return table;
    }

    /// <summary>
    /// Fills one table slot.
    /// </summary>
    /// <param name="table">
    /// The table to fill.
    /// </param>
    /// <param name="id">
    /// The property identifier, which is the slot.
    /// </param>
    /// <param name="type">
    /// The wire type of the value.
    /// </param>
    /// <param name="rule">
    /// The rule the value must obey.
    /// </param>
    /// <param name="allowed">
    /// The contexts the property is allowed in.
    /// </param>
    /// <param name="repeatable">
    /// The contexts the property may repeat in; none means once only.
    /// </param>
    private static void Set(Entry[] table, PropertyId id, PropertyType type, byte rule, PropertyContext allowed, PropertyContext repeatable = PropertyContext.None)
        => table[(int)id] = new Entry(type, rule, allowed, repeatable);

    /// <summary>
    /// One row of the property table.
    /// </summary>
    /// <param name="Type">
    /// The wire type of the value.
    /// </param>
    /// <param name="Rule">
    /// The rule the value must obey.
    /// </param>
    /// <param name="Allowed">
    /// The contexts the property is allowed in.
    /// </param>
    /// <param name="Repeatable">
    /// The contexts the property may repeat in.
    /// </param>
    [StructLayout(LayoutKind.Auto)]
    private readonly record struct Entry(PropertyType Type, byte Rule, PropertyContext Allowed, PropertyContext Repeatable);
}
