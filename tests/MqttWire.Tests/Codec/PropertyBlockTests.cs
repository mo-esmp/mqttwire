using System.Text;
using MqttWire.Codec;

namespace MqttWire.Tests.Codec;

/// <summary>
/// Tests validating, reading and writing MQTT 5 properties.
/// </summary>
public sealed class PropertyBlockTests
{
    /// <summary>
    /// A valid one-byte value, accepted by every byte property.
    /// </summary>
    private const string ByteValue = "01";

    /// <summary>
    /// A valid two-byte value, accepted by every two-byte property.
    /// </summary>
    private const string TwoByteValue = "00 01";

    /// <summary>
    /// A valid four-byte value, accepted by every four-byte property.
    /// </summary>
    private const string FourByteValue = "00 00 00 01";

    /// <summary>
    /// A valid variable byte integer value.
    /// </summary>
    private const string VariableValue = "01";

    /// <summary>
    /// A valid UTF-8 string value.
    /// </summary>
    private const string StringValue = "00 01 61";

    /// <summary>
    /// A valid binary value.
    /// </summary>
    private const string BinaryValue = "00 01 61";

    /// <summary>
    /// A valid user property: a name and a value.
    /// </summary>
    private const string PairValue = "00 01 61 00 01 62";

    /// <summary>
    /// Every context flag at once, where the user property is allowed.
    /// </summary>
    private const PropertyContext Every = PropertyContext.Connect | PropertyContext.Will | PropertyContext.ConnAck
        | PropertyContext.Publish | PropertyContext.Ack | PropertyContext.Subscribe | PropertyContext.SubAck
        | PropertyContext.Unsubscribe | PropertyContext.UnsubAck | PropertyContext.Disconnect | PropertyContext.Auth;

    /// <summary>
    /// The test's own copy of MQTT 5 section 2.2.2.2: id, a valid value of its type, the contexts that allow it.
    /// </summary>
    private static readonly (byte Id, string Value, PropertyContext Contexts)[] s_table =
    [
        (0x01, ByteValue, PropertyContext.Publish | PropertyContext.Will),
        (0x02, FourByteValue, PropertyContext.Publish | PropertyContext.Will),
        (0x03, StringValue, PropertyContext.Publish | PropertyContext.Will),
        (0x08, StringValue, PropertyContext.Publish | PropertyContext.Will),
        (0x09, BinaryValue, PropertyContext.Publish | PropertyContext.Will),
        (0x0B, VariableValue, PropertyContext.Publish | PropertyContext.Subscribe),
        (0x11, FourByteValue, PropertyContext.Connect | PropertyContext.ConnAck | PropertyContext.Disconnect),
        (0x12, StringValue, PropertyContext.ConnAck),
        (0x13, TwoByteValue, PropertyContext.ConnAck),
        (0x15, StringValue, PropertyContext.Connect | PropertyContext.ConnAck | PropertyContext.Auth),
        (0x16, BinaryValue, PropertyContext.Connect | PropertyContext.ConnAck | PropertyContext.Auth),
        (0x17, ByteValue, PropertyContext.Connect),
        (0x18, FourByteValue, PropertyContext.Will),
        (0x19, ByteValue, PropertyContext.Connect),
        (0x1A, StringValue, PropertyContext.ConnAck),
        (0x1C, StringValue, PropertyContext.ConnAck | PropertyContext.Disconnect),
        (0x1F, StringValue, PropertyContext.ConnAck | PropertyContext.Ack | PropertyContext.SubAck | PropertyContext.UnsubAck
            | PropertyContext.Disconnect | PropertyContext.Auth),
        (0x21, TwoByteValue, PropertyContext.Connect | PropertyContext.ConnAck),
        (0x22, TwoByteValue, PropertyContext.Connect | PropertyContext.ConnAck),
        (0x23, TwoByteValue, PropertyContext.Publish),
        (0x24, ByteValue, PropertyContext.ConnAck),
        (0x25, ByteValue, PropertyContext.ConnAck),
        (0x26, PairValue, Every),
        (0x27, FourByteValue, PropertyContext.Connect | PropertyContext.ConnAck),
        (0x28, ByteValue, PropertyContext.ConnAck),
        (0x29, ByteValue, PropertyContext.ConnAck),
        (0x2A, ByteValue, PropertyContext.ConnAck),
    ];

    /// <summary>
    /// The test's own list of the values the standard forbids (the property sections of MQTT 5, chapter 3): 0 for the
    /// properties that must not be 0, values above 1 for those that must be 0 or 1, and for the Response Topic,
    /// which must be a topic name, the empty string and strings holding a wildcard. Each row is an id of
    /// <see cref="s_table"/> and one forbidden value.
    /// </summary>
    private static readonly (byte Id, string Value)[] s_forbidden =
    [
        (0x01, "02"),
        (0x01, "FF"),
        (0x08, "00 00"),
        (0x08, "00 01 2B"),
        (0x08, "00 01 23"),
        (0x08, "00 07 72 65 70 6C 79 2F 2B"),
        (0x08, "00 07 72 65 70 6C 79 2F 23"),
        (0x0B, "00"),
        (0x17, "02"),
        (0x17, "FF"),
        (0x19, "02"),
        (0x19, "FF"),
        (0x21, "00 00"),
        (0x23, "00 00"),
        (0x24, "02"),
        (0x24, "FF"),
        (0x25, "02"),
        (0x25, "FF"),
        (0x27, "00 00 00 00"),
        (0x28, "02"),
        (0x28, "FF"),
        (0x29, "02"),
        (0x29, "FF"),
        (0x2A, "02"),
        (0x2A, "FF"),
    ];

    /// <summary>
    /// Every context a property can be read in.
    /// </summary>
    private static readonly PropertyContext[] s_contexts =
    [
        PropertyContext.Connect,
        PropertyContext.Will,
        PropertyContext.ConnAck,
        PropertyContext.Publish,
        PropertyContext.Ack,
        PropertyContext.Subscribe,
        PropertyContext.SubAck,
        PropertyContext.Unsubscribe,
        PropertyContext.UnsubAck,
        PropertyContext.Disconnect,
        PropertyContext.Auth,
    ];

    /// <summary>
    /// Yields every property in every context with whether the standard allows it there.
    /// </summary>
    /// <returns>
    /// Rows of id, value, context as its underlying type, and whether it is allowed.
    /// </returns>
    public static IEnumerable<object[]> EveryPropertyInEveryContext()
    {
        foreach ((byte id, string value, PropertyContext allowedIn) in s_table)
        {
            foreach (PropertyContext context in s_contexts)
            {
                yield return [id, value, (ushort)context, (allowedIn & context) != 0];
            }
        }
    }

    /// <summary>
    /// Yields every once-only property in every context that allows it. The user property may repeat everywhere and
    /// the Subscription Identifier may repeat in a PUBLISH (MQTT 5, 3.3.2.3.8), so those pairs are left out.
    /// </summary>
    /// <returns>
    /// Rows of id, value and context as its underlying type.
    /// </returns>
    public static IEnumerable<object[]> EveryOnceOnlyPropertyWhereAllowed()
    {
        foreach ((byte id, string value, PropertyContext allowedIn) in s_table)
        {
            foreach (PropertyContext context in s_contexts)
            {
                // The Subscription Identifier repeats in a PUBLISH, and its repeat in a SUBSCRIBE is a protocol error
                // with a test of its own.
                bool repeatable = id is (byte)PropertyId.UserProperty or (byte)PropertyId.SubscriptionIdentifier;
                if ((allowedIn & context) != 0 && !repeatable)
                {
                    yield return [id, value, (ushort)context];
                }
            }
        }
    }

    /// <summary>
    /// Yields every forbidden value of <see cref="s_forbidden"/> in every context of <see cref="s_table"/> that
    /// allows its property.
    /// </summary>
    /// <returns>
    /// Rows of id, forbidden value and context as its underlying type.
    /// </returns>
    public static IEnumerable<object[]> EveryForbiddenValueWhereAllowed()
    {
        foreach ((byte id, string value) in s_forbidden)
        {
            PropertyContext allowedIn = Array.Find(s_table, row => row.Id == id).Contexts;
            foreach (PropertyContext context in s_contexts)
            {
                if ((allowedIn & context) != 0)
                {
                    yield return [id, value, (ushort)context];
                }
            }
        }
    }

    /// <summary>
    /// A property is accepted exactly in the contexts the standard allows it in, and malformed elsewhere.
    /// </summary>
    /// <param name="id">
    /// The property identifier.
    /// </param>
    /// <param name="value">
    /// A valid value of its type, as hex.
    /// </param>
    /// <param name="context">
    /// The context, as the underlying type of <see cref="PropertyContext"/>.
    /// </param>
    /// <param name="allowed">
    /// Whether the standard allows the property in the context.
    /// </param>
    [Theory]
    [MemberData(nameof(EveryPropertyInEveryContext))]
    public void TryRead_PropertyInContext_IsAcceptedExactlyWhereTheStandardAllowsIt(byte id, string value, ushort context, bool allowed)
    {
        // Arrange
        byte[] valueBytes = Hex.Parse(value);
        byte[] source = [(byte)(1 + valueBytes.Length), id, .. valueBytes];
        MqttReader reader = new(source);

        // Act
        MqttReasonCode result = PropertyBlock.TryRead(ref reader, (PropertyContext)context, out _);

        // Assert
        result.ShouldBe(allowed ? MqttReasonCode.Success : MqttReasonCode.MalformedPacket);
    }

    /// <summary>
    /// An empty block succeeds and leaves the reader just after the length.
    /// </summary>
    [Fact]
    public void TryRead_EmptyBlock_SucceedsAndMovesPastTheLength()
    {
        // Arrange
        MqttReader reader = new(Hex.Parse("00 AA"));

        // Act
        MqttReasonCode result = PropertyBlock.TryRead(ref reader, PropertyContext.Connect, out PropertyBlock block);

        // Assert
        result.ShouldBe(MqttReasonCode.Success);
        block.Contains(PropertyId.UserProperty).ShouldBeFalse();
        reader.Remaining.ShouldBe(1);
    }

    /// <summary>
    /// An unknown property identifier is malformed.
    /// </summary>
    [Theory]
    [InlineData("02 05 00")]
    [InlineData("02 7F 00")]
    public void TryRead_UnknownProperty_IsMalformed(string block)
    {
        // Arrange
        MqttReader reader = new(Hex.Parse(block));

        // Act
        MqttReasonCode result = PropertyBlock.TryRead(ref reader, PropertyContext.Connect, out _);

        // Assert
        result.ShouldBe(MqttReasonCode.MalformedPacket);
    }

    /// <summary>
    /// A block past the input, a cut two-byte value and a string past its block are malformed.
    /// </summary>
    [Theory]
    [InlineData("05 21 00")]
    [InlineData("02 21 00")]
    [InlineData("04 15 00 05 61")]
    public void TryRead_BlockOrValueRunningPastItsEnd_IsMalformed(string block)
    {
        // Arrange
        MqttReader reader = new(Hex.Parse(block));

        // Act
        MqttReasonCode result = PropertyBlock.TryRead(ref reader, PropertyContext.Connect, out _);

        // Assert
        result.ShouldBe(MqttReasonCode.MalformedPacket);
    }

    /// <summary>
    /// A once-only property seen twice is malformed.
    /// </summary>
    [Fact]
    public void TryRead_OnceOnlyPropertyTwice_IsMalformed()
    {
        // Arrange
        MqttReader reader = new(Hex.Parse("06 21 00 0A 21 00 0A"));

        // Act
        MqttReasonCode result = PropertyBlock.TryRead(ref reader, PropertyContext.Connect, out _);

        // Assert
        result.ShouldBe(MqttReasonCode.MalformedPacket);
    }

    /// <summary>
    /// Every once-only property of the test's table, given twice in each context that allows it, is malformed.
    /// </summary>
    /// <param name="id">
    /// The property identifier.
    /// </param>
    /// <param name="value">
    /// A valid value of its type, as hex.
    /// </param>
    /// <param name="context">
    /// The context, as the underlying type of <see cref="PropertyContext"/>.
    /// </param>
    [Theory]
    [MemberData(nameof(EveryOnceOnlyPropertyWhereAllowed))]
    public void TryRead_EveryOnceOnlyPropertyTwice_IsMalformed(byte id, string value, ushort context)
    {
        // Arrange
        byte[] valueBytes = Hex.Parse(value);
        byte[] source = [(byte)(2 * (1 + valueBytes.Length)), id, .. valueBytes, id, .. valueBytes];
        MqttReader reader = new(source);

        // Act
        MqttReasonCode result = PropertyBlock.TryRead(ref reader, (PropertyContext)context, out _);

        // Assert
        result.ShouldBe(MqttReasonCode.MalformedPacket);
    }

    /// <summary>
    /// Every forbidden value of the test's list, in each context that allows its property, is a protocol error.
    /// </summary>
    /// <param name="id">
    /// The property identifier.
    /// </param>
    /// <param name="value">
    /// The forbidden value, as hex.
    /// </param>
    /// <param name="context">
    /// The context, as the underlying type of <see cref="PropertyContext"/>.
    /// </param>
    [Theory]
    [MemberData(nameof(EveryForbiddenValueWhereAllowed))]
    public void TryRead_EveryForbiddenValue_IsProtocolError(byte id, string value, ushort context)
    {
        // Arrange
        byte[] valueBytes = Hex.Parse(value);
        byte[] source = [(byte)(1 + valueBytes.Length), id, .. valueBytes];
        MqttReader reader = new(source);

        // Act
        MqttReasonCode result = PropertyBlock.TryRead(ref reader, (PropertyContext)context, out _);

        // Assert
        result.ShouldBe(MqttReasonCode.ProtocolError);
    }

    /// <summary>
    /// User properties may repeat and are enumerated in wire order.
    /// </summary>
    [Fact]
    public void TryRead_UserPropertiesRepeated_KeepsTheirOrder()
    {
        // Arrange
        MqttReader reader = new(Hex.Parse("0B 26 00 01 61 00 00 26 00 00 00 00"));

        // Act
        MqttReasonCode result = PropertyBlock.TryRead(ref reader, PropertyContext.Connect, out PropertyBlock block);
        List<(string, string)> pairs = [];
        foreach (Utf8Pair pair in block.UserProperties)
        {
            pairs.Add((Encoding.UTF8.GetString(pair.Name), Encoding.UTF8.GetString(pair.Value)));
        }

        // Assert
        result.ShouldBe(MqttReasonCode.Success);
        pairs.ShouldBe([("a", string.Empty), (string.Empty, string.Empty)]);
    }

    /// <summary>
    /// Proves that a subscription identifier may repeat in a publish, and that a second one in a subscribe is a
    /// protocol error, as MQTT 5, 3.8.2.1.2 names it, where every other property sent twice is malformed.
    /// </summary>
    /// <param name="context">
    /// The context, as the underlying type of <see cref="PropertyContext"/>.
    /// </param>
    /// <param name="expected">
    /// The result the block is read with.
    /// </param>
    [Theory]
    [InlineData((ushort)PropertyContext.Publish, MqttReasonCode.Success)]
    [InlineData((ushort)PropertyContext.Subscribe, MqttReasonCode.ProtocolError)]
    public void TryRead_SubscriptionIdentifierTwice_RepeatsInPublishAndIsAProtocolErrorInSubscribe(ushort context, MqttReasonCode expected)
    {
        // Arrange
        MqttReader reader = new(Hex.Parse("04 0B 01 0B 02"));

        // Act
        MqttReasonCode result = PropertyBlock.TryRead(ref reader, (PropertyContext)context, out _);

        // Assert
        result.ShouldBe(expected);
    }

    /// <summary>
    /// Proves that a subscription identifier whose variable byte integer is cut short, or runs to a fifth byte, is
    /// malformed in a subscribe, not a protocol error.
    /// </summary>
    /// <param name="block">
    /// The property block, its length first, as hex.
    /// </param>
    [Theory]
    [InlineData("02 0B 80")]
    [InlineData("06 0B 80 80 80 80 01")]
    public void TryRead_SubscriptionIdentifierCutShortOrTooLong_IsMalformed(string block)
    {
        // Arrange
        MqttReader reader = new(Hex.Parse(block));

        // Act
        MqttReasonCode result = PropertyBlock.TryRead(ref reader, PropertyContext.Subscribe, out _);

        // Assert
        result.ShouldBe(MqttReasonCode.MalformedPacket);
    }

    /// <summary>
    /// Proves that a subscription identifier is read at each length of its variable byte integer.
    /// </summary>
    /// <param name="block">
    /// The property block, its length first, as hex.
    /// </param>
    /// <param name="expected">
    /// The identifier.
    /// </param>
    [Theory]
    [InlineData("02 0B 01", 1u)]
    [InlineData("02 0B 7F", 127u)]
    [InlineData("03 0B 80 01", 128u)]
    [InlineData("03 0B FF 7F", 16_383u)]
    [InlineData("04 0B 80 80 01", 16_384u)]
    [InlineData("04 0B FF FF 7F", 2_097_151u)]
    [InlineData("05 0B 80 80 80 01", 2_097_152u)]
    [InlineData("05 0B FF FF FF 7F", 268_435_455u)]
    public void SubscriptionIdentifiers_EachLengthOfTheInteger_YieldsTheValue(string block, uint expected)
    {
        // Arrange
        MqttReader reader = new(Hex.Parse(block));

        // Act
        MqttReasonCode result = PropertyBlock.TryRead(ref reader, PropertyContext.Publish, out PropertyBlock properties);
        List<uint> identifiers = [];
        foreach (uint identifier in properties.SubscriptionIdentifiers)
        {
            identifiers.Add(identifier);
        }

        // Assert
        result.ShouldBe(MqttReasonCode.Success);
        identifiers.ShouldBe([expected]);
    }

    /// <summary>
    /// Proves that several subscription identifiers of one publish are yielded in the order they came, a repeated
    /// value as often as it came, and that the properties between them are skipped.
    /// </summary>
    /// <param name="block">
    /// The property block, its length first, as hex.
    /// </param>
    /// <param name="expected">
    /// The identifiers, in order.
    /// </param>
    [Theory]
    [InlineData("04 0B 07 0B 0C", new uint[] { 7, 12 })]
    [InlineData("04 0B 07 0B 07", new uint[] { 7, 7 })]
    [InlineData("13 26 00 01 6B 00 01 76 0B 80 01 02 00 00 00 05 0B 07 01 01", new uint[] { 128, 7 })]
    public void SubscriptionIdentifiers_SeveralInOneBlock_YieldsEachInOrder(string block, uint[] expected)
    {
        // Arrange
        MqttReader reader = new(Hex.Parse(block));

        // Act
        MqttReasonCode result = PropertyBlock.TryRead(ref reader, PropertyContext.Publish, out PropertyBlock properties);
        List<uint> identifiers = [];
        foreach (uint identifier in properties.SubscriptionIdentifiers)
        {
            identifiers.Add(identifier);
        }

        // Assert
        result.ShouldBe(MqttReasonCode.Success);
        identifiers.ShouldBe(expected);
    }

    /// <summary>
    /// Proves that a block without a subscription identifier, and the empty block, yield none.
    /// </summary>
    [Fact]
    public void SubscriptionIdentifiers_BlockWithoutOne_YieldsNothing()
    {
        // Arrange
        MqttReader reader = new(Hex.Parse("0C 26 00 01 6B 00 01 76 02 00 00 00 05"));
        MqttReasonCode result = PropertyBlock.TryRead(ref reader, PropertyContext.Publish, out PropertyBlock properties);

        // Act
        int found = 0;
        foreach (uint _ in properties.SubscriptionIdentifiers)
        {
            found++;
        }

        foreach (uint _ in PropertyBlock.Empty.SubscriptionIdentifiers)
        {
            found++;
        }

        // Assert
        result.ShouldBe(MqttReasonCode.Success);
        found.ShouldBe(0);
    }

    /// <summary>
    /// A value the standard forbids is a protocol error.
    /// </summary>
    [Theory]
    [InlineData("03 21 00 00", (ushort)PropertyContext.Connect)]
    [InlineData("05 27 00 00 00 00", (ushort)PropertyContext.Connect)]
    [InlineData("02 0B 00", (ushort)PropertyContext.Publish)]
    [InlineData("03 23 00 00", (ushort)PropertyContext.Publish)]
    [InlineData("02 17 02", (ushort)PropertyContext.Connect)]
    [InlineData("02 24 02", (ushort)PropertyContext.ConnAck)]
    [InlineData("02 01 02", (ushort)PropertyContext.Publish)]
    public void TryRead_ValueTheStandardForbids_IsProtocolError(string block, ushort context)
    {
        // Arrange
        MqttReader reader = new(Hex.Parse(block));

        // Act
        MqttReasonCode result = PropertyBlock.TryRead(ref reader, (PropertyContext)context, out _);

        // Assert
        result.ShouldBe(MqttReasonCode.ProtocolError);
    }

    /// <summary>
    /// Proves a Response Topic that is a topic name is accepted in both contexts that allow it and read back
    /// unchanged, levels and a leading separator included.
    /// </summary>
    /// <param name="context">
    /// The context, as the underlying type of <see cref="PropertyContext"/>.
    /// </param>
    [Theory]
    [InlineData((ushort)PropertyContext.Publish)]
    [InlineData((ushort)PropertyContext.Will)]
    public void TryRead_ResponseTopicThatIsATopicName_IsAccepted(ushort context)
    {
        // Arrange: the Response Topic "/reply/x".
        MqttReader reader = new(Hex.Parse("0B 08 00 08 2F 72 65 70 6C 79 2F 78"));

        // Act
        MqttReasonCode result = PropertyBlock.TryRead(ref reader, (PropertyContext)context, out PropertyBlock block);
        bool found = block.TryGetBytes(PropertyId.ResponseTopic, out ReadOnlySpan<byte> topic);

        // Assert
        result.ShouldBe(MqttReasonCode.Success);
        found.ShouldBeTrue();
        Encoding.UTF8.GetString(topic).ShouldBe("/reply/x");
    }

    /// <summary>
    /// When a forbidden value comes first in byte order the result is a protocol error.
    /// </summary>
    [Fact]
    public void TryRead_ForbiddenValueBeforeAnUnknownProperty_IsProtocolError()
    {
        // Arrange
        MqttReader reader = new(Hex.Parse("05 21 00 00 05 00"));

        // Act
        MqttReasonCode result = PropertyBlock.TryRead(ref reader, PropertyContext.Connect, out _);

        // Assert
        result.ShouldBe(MqttReasonCode.ProtocolError);
    }

    /// <summary>
    /// When an unknown property comes first in byte order the result is malformed.
    /// </summary>
    [Fact]
    public void TryRead_UnknownPropertyBeforeAForbiddenValue_IsMalformed()
    {
        // Arrange
        MqttReader reader = new(Hex.Parse("05 05 00 21 00 00"));

        // Act
        MqttReasonCode result = PropertyBlock.TryRead(ref reader, PropertyContext.Connect, out _);

        // Assert
        result.ShouldBe(MqttReasonCode.MalformedPacket);
    }

    /// <summary>
    /// Invalid UTF-8 in a user property name is malformed.
    /// </summary>
    [Fact]
    public void TryRead_InvalidUtf8InUserPropertyName_IsMalformed()
    {
        // Arrange
        MqttReader reader = new(Hex.Parse("06 26 00 01 FF 00 00"));

        // Act
        MqttReasonCode result = PropertyBlock.TryRead(ref reader, PropertyContext.Connect, out _);

        // Assert
        result.ShouldBe(MqttReasonCode.MalformedPacket);
    }

    /// <summary>
    /// The accessors read integers and bytes by identifier and refuse the wrong value type.
    /// </summary>
    [Fact]
    public void Accessors_BlockWithValues_ReadByIdentifier()
    {
        // Arrange
        MqttReader reader = new(Hex.Parse("07 21 04 00 1F 00 01 78"));
        PropertyBlock.TryRead(ref reader, PropertyContext.ConnAck, out PropertyBlock block);

        // Act
        bool hasReceiveMaximum = block.TryGetInteger(PropertyId.ReceiveMaximum, out uint receiveMaximum);
        bool hasReason = block.TryGetBytes(PropertyId.ReasonString, out ReadOnlySpan<byte> reason);

        // Assert
        hasReceiveMaximum.ShouldBeTrue();
        receiveMaximum.ShouldBe(1024u);
        hasReason.ShouldBeTrue();
        reason.ToArray().ShouldBe(Hex.Parse("78"));
        block.Contains(PropertyId.AuthenticationMethod).ShouldBeFalse();
        block.Contains(PropertyId.ReasonString).ShouldBeTrue();
        block.TryGetInteger(PropertyId.ReasonString, out _).ShouldBeFalse();
        block.TryGetBytes(PropertyId.ReceiveMaximum, out _).ShouldBeFalse();
    }

    /// <summary>
    /// The accessors on an empty block find nothing.
    /// </summary>
    [Fact]
    public void Accessors_EmptyBlock_FindNothing()
    {
        // Arrange
        PropertyBlock block = PropertyBlock.Empty;

        // Act & Assert
        block.Contains(PropertyId.UserProperty).ShouldBeFalse();
        block.TryGetInteger(PropertyId.ReceiveMaximum, out uint number).ShouldBeFalse();
        number.ShouldBe(0u);
        block.TryGetBytes(PropertyId.ReasonString, out ReadOnlySpan<byte> bytes).ShouldBeFalse();
        bytes.IsEmpty.ShouldBeTrue();
        block.UserProperties.MoveNext().ShouldBeFalse();
    }

    /// <summary>
    /// What every property writer method writes, TryRead reads back, and the sizes add up.
    /// </summary>
    [Fact]
    public void PropertyWriter_EveryMethod_IsReadBackByTryRead()
    {
        // Arrange
        MqttWireUserProperty[] userProperties = [new("k", "v"), new("ü", string.Empty)];
        int size = PropertyWriter.ByteSize + PropertyWriter.UInt16Size + PropertyWriter.UInt32Size
            + PropertyWriter.StringSize("why") + (int)PropertyWriter.UserPropertiesSize(userProperties);
        byte[] buffer = new byte[1 + size];
        MqttWriter writer = new(buffer);
        writer.WriteVariableByteInteger(size);

        // Act
        PropertyWriter.WriteByte(ref writer, PropertyId.MaximumQoS, 1);
        PropertyWriter.WriteUInt16(ref writer, PropertyId.ServerKeepAlive, 30);
        PropertyWriter.WriteUInt32(ref writer, PropertyId.MaximumPacketSize, 4096);
        PropertyWriter.WriteString(ref writer, PropertyId.ReasonString, "why");
        PropertyWriter.WriteUserProperties(ref writer, userProperties);
        MqttReader reader = new(buffer);
        MqttReasonCode result = PropertyBlock.TryRead(ref reader, PropertyContext.ConnAck, out PropertyBlock block);

        // Assert
        writer.Written.ShouldBe(buffer.Length);
        result.ShouldBe(MqttReasonCode.Success);
        reader.Remaining.ShouldBe(0);
        block.TryGetInteger(PropertyId.MaximumQoS, out uint maximumQoS).ShouldBeTrue();
        maximumQoS.ShouldBe(1u);
        block.TryGetInteger(PropertyId.ServerKeepAlive, out uint keepAlive).ShouldBeTrue();
        keepAlive.ShouldBe(30u);
        block.TryGetInteger(PropertyId.MaximumPacketSize, out uint maximumPacketSize).ShouldBeTrue();
        maximumPacketSize.ShouldBe(4096u);
        block.TryGetBytes(PropertyId.ReasonString, out ReadOnlySpan<byte> reason).ShouldBeTrue();
        Encoding.UTF8.GetString(reason).ShouldBe("why");
        int count = 0;
        foreach (Utf8Pair pair in block.UserProperties)
        {
            Encoding.UTF8.GetString(pair.Name).ShouldBe(userProperties[count].Name);
            Encoding.UTF8.GetString(pair.Value).ShouldBe(userProperties[count].Value);
            count++;
        }

        count.ShouldBe(2);
    }

    /// <summary>
    /// Proves Contains is true for repeatable properties, however often they repeat, and false for absent ones.
    /// </summary>
    [Fact]
    public void Contains_RepeatableProperties_IsTrueForThemAndFalseForOthers()
    {
        // Arrange
        byte[] bytes = Hex.Parse("0B 0B 01 0B 02 26 00 01 6B 00 01 76");
        MqttReader reader = new(bytes);

        // Act
        MqttReasonCode result = PropertyBlock.TryRead(ref reader, PropertyContext.Publish, out PropertyBlock block);

        // Assert
        result.ShouldBe(MqttReasonCode.Success);
        block.Contains(PropertyId.SubscriptionIdentifier).ShouldBeTrue();
        block.Contains(PropertyId.UserProperty).ShouldBeTrue();
        block.Contains(PropertyId.TopicAlias).ShouldBeFalse();
        block.TryGetInteger(PropertyId.TopicAlias, out _).ShouldBeFalse();
        block.TryGetBytes(PropertyId.ContentType, out _).ShouldBeFalse();
        PropertyBlock.Empty.Contains(PropertyId.UserProperty).ShouldBeFalse();
    }

    /// <summary>
    /// Proves that the properties a PUBLISH that is sent on carries leave out the Message Expiry Interval, the
    /// Subscription Identifier, each one of several, and the Topic Alias wherever they lie, keep the rest in the
    /// order they came, and are measured, copied and compared alike.
    /// </summary>
    /// <param name="block">
    /// The PUBLISH's property block, its length first.
    /// </param>
    /// <param name="expected">
    /// The properties that are sent on, without a length.
    /// </param>
    /// <param name="holdsNotForwarded">
    /// Whether the block holds one of the three that are left out.
    /// </param>
    [Theory]
    [InlineData("0E 02 00 00 00 3C 01 01 26 00 01 6B 00 01 76", "01 01 26 00 01 6B 00 01 76", true)]
    [InlineData("0E 01 01 0B 05 26 00 01 6B 00 01 76 23 00 07", "01 01 26 00 01 6B 00 01 76", true)]
    [InlineData(
        "1A 26 00 01 61 00 00 02 00 00 00 01 0B 01 26 00 01 62 00 00 23 00 01 03 00 01 74",
        "26 00 01 61 00 00 26 00 01 62 00 00 03 00 01 74",
        true)]
    [InlineData("0B 0B 81 01 02 00 00 00 3C 23 00 01", "", true)]
    [InlineData("12 0B 07 02 00 00 00 3C 26 00 01 6B 00 01 76 0B 0C 0B 07", "26 00 01 6B 00 01 76", true)]
    [InlineData("0E 01 01 26 00 01 6B 00 01 76 02 00 00 00 3C", "01 01 26 00 01 6B 00 01 76", true)]
    [InlineData("0E 01 01 02 00 00 00 3C 26 00 01 6B 00 01 76", "01 01 26 00 01 6B 00 01 76", true)]
    [InlineData("05 02 00 00 00 3C", "", true)]
    [InlineData("0B 01 01 03 00 01 74 09 00 02 01 02", "01 01 03 00 01 74 09 00 02 01 02", false)]
    [InlineData("00", "", false)]
    public void CopyForwardedTo_PublishProperties_LeavesOutThoseNotSentOnAndKeepsTheOrder(string block,
        string expected, bool holdsNotForwarded)
    {
        // Arrange
        MqttReader reader = new(Hex.Parse(block));
        PropertyBlock.TryRead(ref reader, PropertyContext.Publish, out PropertyBlock properties);
        byte[] forwarded = Hex.Parse(expected);
        byte[] copy = new byte[forwarded.Length + 4];
        byte[] longer = [.. forwarded, 0x01, 0x01];
        byte[] changed = [.. forwarded];
        if (changed.Length > 0)
        {
            changed[^1] ^= 0xFF;
        }

        // Act
        int length = properties.ForwardedLength;
        int copied = properties.CopyForwardedTo(copy);

        // Assert
        properties.HoldsNotForwarded.ShouldBe(holdsNotForwarded);
        length.ShouldBe(forwarded.Length);
        copied.ShouldBe(forwarded.Length);
        copy[..copied].ShouldBe(forwarded);
        copy[copied..].ShouldAllBe(b => b == 0);
        properties.ForwardedEquals(forwarded).ShouldBeTrue();
        properties.ForwardedEquals(longer).ShouldBeFalse();
        properties.ForwardedEquals(changed).ShouldBe(changed.Length == 0);
        properties.ForwardedEquals(forwarded.AsSpan(0, Math.Max(0, forwarded.Length - 1))).ShouldBe(forwarded.Length == 0);
    }

    /// <summary>
    /// Proves that a block rebuilt from the bytes of a block that was read, as a kept copy is, reads the same as the
    /// one it came from: every property, the Payload Format Indicator, the strings and the user properties in order.
    /// </summary>
    [Fact]
    public void FromValidated_BytesOfABlockThatWasRead_ReadsTheSame()
    {
        // Arrange: Payload Format Indicator 1, Message Expiry Interval 60, Content Type "t", Response Topic "r",
        // Correlation Data 01 02, the user properties a=b and a="", and Subscription Identifier 5.
        byte[] bytes = Hex.Parse(
            "23 01 01 02 00 00 00 3C 03 00 01 74 08 00 01 72 09 00 02 01 02 26 00 01 61 00 01 62 26 00 01 61 00 00 0B 05");
        MqttReader reader = new(bytes);
        PropertyBlock.TryRead(ref reader, PropertyContext.Publish, out PropertyBlock read);

        // Act
        PropertyBlock rebuilt = PropertyBlock.FromValidated(bytes.AsSpan(1));

        // Assert
        foreach (PropertyId id in Enum.GetValues<PropertyId>())
        {
            rebuilt.Contains(id).ShouldBe(read.Contains(id), id.ToString());
            rebuilt.TryGetInteger(id, out uint rebuiltNumber).ShouldBe(read.TryGetInteger(id, out uint readNumber));
            rebuiltNumber.ShouldBe(readNumber);
            rebuilt.GetBytes(id).ToArray().ShouldBe(read.GetBytes(id).ToArray());
            rebuilt.GetString(id).ShouldBe(read.GetString(id));
        }

        rebuilt.PayloadFormat.ShouldBe(MqttPayloadFormat.Utf8);
        rebuilt.HoldsNotForwarded.ShouldBeTrue();
        rebuilt.ForwardedLength.ShouldBe(read.ForwardedLength);
        List<(string, string)> pairs = [];
        foreach (Utf8Pair pair in rebuilt.UserProperties)
        {
            pairs.Add((Encoding.UTF8.GetString(pair.Name), Encoding.UTF8.GetString(pair.Value)));
        }

        pairs.ShouldBe([("a", "b"), ("a", string.Empty)]);
    }

    /// <summary>
    /// Proves that the lookups over validated bytes without a presence mask, which a kept copy is read with, find
    /// what a block that was read finds for every property, the first of a repeated one included, and nothing in no
    /// bytes, and that each looks only at a property of its own kind.
    /// </summary>
    [Fact]
    public void TryGetValidated_BytesOfABlockThatWasRead_FindTheSame()
    {
        // Arrange: Payload Format Indicator 1, Content Type "t", Response Topic "r", Correlation Data 01 02, the
        // user property a=b, and Subscription Identifiers 5 and 6.
        byte[] bytes = Hex.Parse("1A 01 01 03 00 01 74 08 00 01 72 09 00 02 01 02 26 00 01 61 00 01 62 0B 05 0B 06");
        MqttReader reader = new(bytes);
        PropertyBlock.TryRead(ref reader, PropertyContext.Publish, out PropertyBlock read).ShouldBe(MqttReasonCode.Success);
        ReadOnlySpan<byte> validated = bytes.AsSpan(1);

        // Act and Assert
        foreach (PropertyId id in Enum.GetValues<PropertyId>())
        {
            bool foundInteger = PropertyBlock.TryGetValidatedInteger(validated, id, out uint number);
            foundInteger.ShouldBe(read.TryGetInteger(id, out uint readNumber), id.ToString());
            number.ShouldBe(readNumber);
            bool foundBytes = PropertyBlock.TryGetValidatedBytes(validated, id, out ReadOnlySpan<byte> value);
            foundBytes.ShouldBe(read.TryGetBytes(id, out ReadOnlySpan<byte> readValue), id.ToString());
            value.ToArray().ShouldBe(readValue.ToArray());
            PropertyBlock.TryGetValidatedInteger([], id, out _).ShouldBeFalse();
            PropertyBlock.TryGetValidatedBytes([], id, out _).ShouldBeFalse();
        }

        PropertyBlock.TryGetValidatedInteger(validated, PropertyId.SubscriptionIdentifier, out uint first).ShouldBeTrue();
        first.ShouldBe(5u);
        PropertyBlock.TryGetValidatedBytes(validated, PropertyId.UserProperty, out _).ShouldBeFalse();
    }

    /// <summary>
    /// Proves that no bytes rebuild an empty block, which finds nothing.
    /// </summary>
    [Fact]
    public void FromValidated_NoBytes_IsEmpty()
    {
        // Arrange
        ReadOnlySpan<byte> none = [];

        // Act
        PropertyBlock block = PropertyBlock.FromValidated(none);

        // Assert
        block.Contains(PropertyId.UserProperty).ShouldBeFalse();
        block.PayloadFormat.ShouldBe(MqttPayloadFormat.Unspecified);
        block.GetString(PropertyId.ContentType).ShouldBeNull();
        block.GetBytes(PropertyId.CorrelationData).IsEmpty.ShouldBeTrue();
        block.HoldsNotForwarded.ShouldBeFalse();
        block.ForwardedLength.ShouldBe(0);
        block.UserProperties.MoveNext().ShouldBeFalse();
    }

    /// <summary>
    /// Yields the blocks the theories of <see cref="PropertyBlock.TryRead"/> read, without their length, in the two
    /// contexts of a message: every property of the table with a valid value, every forbidden value, and the faults
    /// of the other theories.
    /// </summary>
    /// <returns>
    /// Rows of the block as hex and the context as its underlying type.
    /// </returns>
    public static IEnumerable<object[]> EveryBlockOfTryRead()
    {
        string[] others =
        [
            "",
            "05 00",
            "7F 00",
            "21 00",
            "15 00 05 61",
            "21 00 0A 21 00 0A",
            "01 01 01 01",
            "03 00 01 61 03 00 01 62",
            "0B 07 0B 0C",
            "0B 80",
            "0B 80 80 80 80 01",
            "0B 00",
            "23 00 00",
            "01 02",
            "08 00 01 2B",
            "26 00 01 FF 00 00",
            "26 00 01 6B 00 01 76 26 00 01 6B 00 01 77",
            "02 00 00 00 3C 01 01 26 00 01 6B 00 01 76",
            "18 00 00 00 01",
        ];
        IEnumerable<string> blocks = s_table.Select(row => $"{row.Id:X2} {row.Value}")
            .Concat(s_forbidden.Select(row => $"{row.Id:X2} {row.Value}"))
            .Concat(others);
        foreach (string block in blocks)
        {
            yield return [block, (ushort)PropertyContext.Publish];
            yield return [block, (ushort)PropertyContext.Will];
        }
    }

    /// <summary>
    /// Proves that reading properties without their length accepts exactly the blocks that
    /// <see cref="PropertyBlock.TryRead"/> answers with success when the length is in front of them, and reads the
    /// same block: the two loops are copies, and this holds them together.
    /// </summary>
    /// <param name="block">
    /// The properties as hex, without the length.
    /// </param>
    /// <param name="context">
    /// The context, as the underlying type of <see cref="PropertyContext"/>.
    /// </param>
    [Theory]
    [MemberData(nameof(EveryBlockOfTryRead))]
    public void TryReadWithoutLength_EveryCaseOfTryRead_AgreesWithIt(string block, ushort context)
    {
        // Arrange
        byte[] properties = Hex.Parse(block);
        byte[] withLength = [(byte)properties.Length, .. properties];
        MqttReader reader = new(withLength);
        MqttReasonCode expected = PropertyBlock.TryRead(ref reader, (PropertyContext)context, out PropertyBlock read);
        bool expectedHolds = read.HoldsNotForwarded;
        int expectedForwarded = read.ForwardedLength;

        // Act
        bool result = PropertyBlock.TryReadWithoutLength(properties, (PropertyContext)context,
            out PropertyBlock readAlone);

        // Assert
        result.ShouldBe(expected == MqttReasonCode.Success);
        readAlone.HoldsNotForwarded.ShouldBe(expectedHolds);
        readAlone.ForwardedLength.ShouldBe(expectedForwarded);
        readAlone.IsEmpty.ShouldBe(read.IsEmpty);
    }
}
