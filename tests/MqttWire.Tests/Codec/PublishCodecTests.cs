using System.Buffers;
using System.Text;
using MQTTnet.Packets;
using MQTTnet.Protocol;
using MqttWire.Codec;

namespace MqttWire.Tests.Codec;

/// <summary>
/// Tests decoding and encoding the PUBLISH packet, including a cross-check against MQTTnet.
/// </summary>
public sealed class PublishCodecTests
{
    /// <summary>
    /// The known PUBLISH packets and the values they carry.
    /// </summary>
    public static TheoryData<byte[], MqttQoS, bool, bool, string, ushort, string> KnownPublishes => new()
    {
        { KnownPackets.PublishQoS0, MqttQoS.AtMostOnce, false, false, "t", 0, string.Empty },
        { KnownPackets.PublishQoS1, MqttQoS.AtLeastOnce, false, false, "a/b", 10, "hi" },
        { KnownPackets.PublishQoS2, MqttQoS.ExactlyOnce, true, true, "t", 1, "x" },
    };

    /// <summary>
    /// Proves each known PUBLISH decodes to its values and is the bytes the encoder writes for them.
    /// </summary>
    /// <param name="packet">
    /// The known packet.
    /// </param>
    /// <param name="qos">
    /// The expected QoS.
    /// </param>
    /// <param name="dup">
    /// The expected DUP flag.
    /// </param>
    /// <param name="retain">
    /// The expected retain flag.
    /// </param>
    /// <param name="topic">
    /// The expected topic.
    /// </param>
    /// <param name="id">
    /// The expected packet identifier.
    /// </param>
    /// <param name="payload">
    /// The expected payload.
    /// </param>
    [Theory]
    [MemberData(nameof(KnownPublishes))]
    public void TryDecode_KnownPublish_DecodesAndIsWhatTheEncoderWrites(
        byte[] packet, MqttQoS qos, bool dup, bool retain, string topic, ushort id, string payload)
    {
        // Arrange
        byte[] topicBytes = Encoding.UTF8.GetBytes(topic);
        byte[] payloadBytes = Encoding.UTF8.GetBytes(payload);
        byte[] destination = new byte[packet.Length];

        // Act
        MqttReasonCode result = PublishCodec.TryDecode(packet, PacketSource.Client, out PublishPacket publish);
        PublishFields fields = new() { Topic = topicBytes, QoS = qos, Dup = dup, Retain = retain, PacketIdentifier = id };
        int size = PublishCodec.GetSize(fields, payloadBytes.Length);
        int written = PublishCodec.Write(destination, fields, payloadBytes);

        // Assert
        result.ShouldBe(MqttReasonCode.Success);
        publish.QoS.ShouldBe(qos);
        publish.Dup.ShouldBe(dup);
        publish.Retain.ShouldBe(retain);
        Encoding.UTF8.GetString(publish.Topic).ShouldBe(topic);
        publish.PacketIdentifier.ShouldBe(id);
        Encoding.UTF8.GetString(publish.Payload).ShouldBe(payload);
        publish.HasTopicAlias.ShouldBeFalse();
        size.ShouldBe(packet.Length);
        written.ShouldBe(packet.Length);
        destination.ShouldBe(packet);
    }

    /// <summary>
    /// Proves a header written apart followed by the payload equals the packet written whole.
    /// </summary>
    /// <param name="payloadLength">
    /// The payload size.
    /// </param>
    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(70_000)]
    public void WriteHeader_HeaderThenPayload_EqualsWrite(int payloadLength)
    {
        // Arrange
        byte[] payload = new byte[payloadLength];
        new Random(7).NextBytes(payload);
        byte[] topic = "a/b"u8.ToArray();
        PublishFields fields = new() { Topic = topic, QoS = MqttQoS.AtLeastOnce, PacketIdentifier = 9 };
        byte[] whole = new byte[PublishCodec.GetSize(fields, payloadLength)];
        byte[] header = new byte[PublishCodec.GetHeaderSize(fields, payloadLength)];

        // Act
        int wholeWritten = PublishCodec.Write(whole, fields, payload);
        int headerWritten = PublishCodec.WriteHeader(header, fields, payloadLength);

        // Assert
        wholeWritten.ShouldBe(whole.Length);
        headerWritten.ShouldBe(header.Length);
        header.Concat(payload).ToArray().ShouldBe(whole);
    }

    /// <summary>
    /// Proves that a topic the caller vouches for (<see cref="PublishFields.IsTopicValidated"/>), which the encoder
    /// then does not scan, is sized and written exactly as the same topic checked on every call.
    /// </summary>
    /// <param name="qos">
    /// The QoS of the packet.
    /// </param>
    /// <param name="topicLength">
    /// The topic's length in bytes.
    /// </param>
    /// <param name="payloadLength">
    /// The payload size.
    /// </param>
    [Theory]
    [InlineData(MqttQoS.AtMostOnce, 1, 0)]
    [InlineData(MqttQoS.AtMostOnce, 20, 64)]
    [InlineData(MqttQoS.AtLeastOnce, 20, 64)]
    [InlineData(MqttQoS.ExactlyOnce, 3, 121)]
    [InlineData(MqttQoS.AtLeastOnce, 60_000, 64)]
    [InlineData(MqttQoS.ExactlyOnce, 65_535, 70_000)]
    public void Write_TopicTheCallerVouchesFor_GivesTheSameSizesAndBytesAsTheCheckedTopic(MqttQoS qos,
        int topicLength, int payloadLength)
    {
        // Arrange
        byte[] topic = TopicOf(topicLength);
        byte[] payload = new byte[payloadLength];
        new Random(11).NextBytes(payload);
        ushort identifier = qos == MqttQoS.AtMostOnce ? (ushort)0 : (ushort)9;
        PublishFields scanned = new() { Topic = topic, QoS = qos, PacketIdentifier = identifier };
        PublishFields vouched = new()
        {
            Topic = topic, QoS = qos, PacketIdentifier = identifier, IsTopicValidated = true,
        };
        byte[] wholeScanned = new byte[PublishCodec.GetSize(scanned, payloadLength)];
        byte[] headerScanned = new byte[PublishCodec.GetHeaderSize(scanned, payloadLength)];
        PublishCodec.Write(wholeScanned, scanned, payload);
        PublishCodec.WriteHeader(headerScanned, scanned, payloadLength);

        // Act
        int size = PublishCodec.GetSize(vouched, payloadLength);
        int headerSize = PublishCodec.GetHeaderSize(vouched, payloadLength);
        byte[] whole = new byte[size];
        byte[] header = new byte[headerSize];
        int wholeWritten = PublishCodec.Write(whole, vouched, payload);
        int headerWritten = PublishCodec.WriteHeader(header, vouched, payloadLength);

        // Assert
        size.ShouldBe(wholeScanned.Length);
        headerSize.ShouldBe(headerScanned.Length);
        wholeWritten.ShouldBe(size);
        headerWritten.ShouldBe(headerSize);
        whole.AsSpan().SequenceEqual(wholeScanned).ShouldBeTrue();
        header.AsSpan().SequenceEqual(headerScanned).ShouldBeTrue();
    }

    /// <summary>
    /// Proves that vouching for the topic leaves out the scan of the topic and nothing else: every fault that is
    /// found without reading the topic's bytes still throws from every sizing and writing method, and nothing is
    /// written.
    /// </summary>
    /// <param name="fault">
    /// The fault: <c>"qos"</c>, <c>"identifier at QoS 0"</c>, <c>"no identifier"</c>, <c>"dup"</c>,
    /// <c>"empty topic"</c>, <c>"long topic"</c>, <c>"negative payload"</c> or <c>"remaining length"</c>.
    /// </param>
    [Theory]
    [InlineData("qos")]
    [InlineData("identifier at QoS 0")]
    [InlineData("no identifier")]
    [InlineData("dup")]
    [InlineData("empty topic")]
    [InlineData("long topic")]
    [InlineData("negative payload")]
    [InlineData("remaining length")]
    public void Write_TopicTheCallerVouchesForWithAnotherFault_StillThrowsWithoutWriting(string fault)
    {
        // Arrange
        byte[] topic = fault switch
        {
            "empty topic" => [],
            "long topic" => TopicOf(65_536),
            _ => "t"u8.ToArray(),
        };
        MqttQoS qos = fault switch
        {
            "qos" => (MqttQoS)3,
            "no identifier" => MqttQoS.AtLeastOnce,
            _ => MqttQoS.AtMostOnce,
        };
        ushort identifier = fault is "identifier at QoS 0" or "qos" ? (ushort)7 : (ushort)0;
        bool dup = fault == "dup";
        int payloadLength = fault switch
        {
            "negative payload" => -1,
            "remaining length" => 268_435_452,
            _ => 0,
        };
        byte[] destination = new byte[70_000];

        // Act & Assert
        Should.Throw<ArgumentException>(() => PublishCodec.GetSize(Vouched(), payloadLength));
        Should.Throw<ArgumentException>(() => PublishCodec.GetHeaderSize(Vouched(), payloadLength));
        Should.Throw<ArgumentException>(() => PublishCodec.WriteHeader(destination, Vouched(), payloadLength));
        if (payloadLength == 0)
        {
            Should.Throw<ArgumentException>(() => PublishCodec.Write(destination, Vouched(), []));
        }

        destination.AsSpan().IndexOfAnyExcept((byte)0).ShouldBe(-1);

        PublishFields Vouched() => new()
        {
            Topic = topic, QoS = qos, PacketIdentifier = identifier, Dup = dup, IsTopicValidated = true,
        };
    }

    /// <summary>
    /// Proves that a destination too small for a vouched-for topic still throws and nothing is written.
    /// </summary>
    [Fact]
    public void Write_TopicTheCallerVouchesForIntoADestinationTooSmall_ThrowsWithoutWriting()
    {
        // Arrange
        byte[] topic = "t"u8.ToArray();
        byte[] whole = new byte[5];
        byte[] header = new byte[4];

        // Act & Assert
        Should.Throw<ArgumentException>(() =>
            PublishCodec.Write(whole, new PublishFields { Topic = topic, IsTopicValidated = true }, "x"u8));
        Should.Throw<ArgumentException>(() =>
            PublishCodec.WriteHeader(header, new PublishFields { Topic = topic, IsTopicValidated = true }, 1));
        whole.ShouldAllBe(b => b == 0);
        header.ShouldAllBe(b => b == 0);
    }

    /// <summary>
    /// Proves that the Remaining Length measured from the lengths alone is the one the sizes are built on, for a
    /// packet that can exist, and that it is computed in 64 bits, so that lengths no packet can have do not wrap.
    /// </summary>
    /// <param name="qos">
    /// The QoS of the packet.
    /// </param>
    /// <param name="topicLength">
    /// The topic's length in bytes.
    /// </param>
    /// <param name="payloadLength">
    /// The payload size.
    /// </param>
    /// <param name="expected">
    /// The Remaining Length: two bytes of length and the topic, two of identifier at QoS 1 and 2, one of property
    /// length, and the payload.
    /// </param>
    [Theory]
    [InlineData(MqttQoS.AtMostOnce, 1, 0, 4L)]
    [InlineData(MqttQoS.AtLeastOnce, 3, 121, 129L)]
    [InlineData(MqttQoS.ExactlyOnce, 65_526, 10, 65_541L)]
    [InlineData(MqttQoS.AtMostOnce, 1, 268_435_451, 268_435_455L)]
    [InlineData(MqttQoS.AtMostOnce, 1, 268_435_452, 268_435_456L)]
    [InlineData(MqttQoS.ExactlyOnce, 65_535, int.MaxValue, 2_147_549_187L)]
    public void MeasureRemainingLength_FromTheLengthsAlone_IsWhatTheSizesAreBuiltOn(MqttQoS qos, int topicLength,
        int payloadLength, long expected)
    {
        // Arrange
        byte[] topic = TopicOf(topicLength);
        ushort identifier = qos == MqttQoS.AtMostOnce ? (ushort)0 : (ushort)9;

        // Act
        long measured = PublishCodec.MeasureRemainingLength(topicLength, qos, payloadLength);

        // Assert
        measured.ShouldBe(expected);
        if (measured <= VariableByteInteger.MaxValue)
        {
            PublishFields fields = new() { Topic = topic, QoS = qos, PacketIdentifier = identifier };
            PublishCodec.GetSize(fields, payloadLength)
                .ShouldBe(PacketHeader.GetLength((int)measured) + (int)measured);
        }
    }

    /// <summary>
    /// Proves the fixed header grows from two to three bytes as the remaining length passes 127, and decoding
    /// still returns the payload.
    /// </summary>
    /// <param name="payloadLength">
    /// The payload size; with "a/b" at QoS 1 the remaining length is the payload plus 8.
    /// </param>
    [Theory]
    [InlineData(119)]
    [InlineData(120)]
    [InlineData(121)]
    public void GetHeaderSize_RemainingLengthAcrossTheBoundary_MatchesTheFixedHeaderLength(int payloadLength)
    {
        // Arrange
        byte[] payload = new byte[payloadLength];
        payload.AsSpan().Fill(0x5A);
        byte[] topic = "a/b"u8.ToArray();
        PublishFields fields = new() { Topic = topic, QoS = MqttQoS.AtLeastOnce, PacketIdentifier = 1 };
        int remainingLength = payloadLength + 8;
        byte[] packet = new byte[PublishCodec.GetSize(fields, payloadLength)];

        // Act
        int headerSize = PublishCodec.GetHeaderSize(fields, payloadLength);
        PublishCodec.Write(packet, fields, payload);
        MqttReasonCode result = PublishCodec.TryDecode(packet, PacketSource.Client, out PublishPacket publish);

        // Assert
        headerSize.ShouldBe(PacketHeader.GetLength(remainingLength) + 8);
        packet.Length.ShouldBe(PacketHeader.GetLength(remainingLength) + remainingLength);
        result.ShouldBe(MqttReasonCode.Success);
        publish.Payload.ToArray().ShouldBe(payload);
    }

    /// <summary>
    /// Proves that a PUBLISH whose fields carry a Message Expiry Interval is written with it as its one property,
    /// identifier 0x02 and four bytes, by the writer of the whole packet and by the writer of the header alike; that
    /// the sizes count its five bytes; that it decodes to the same number; and that fields without it are written
    /// with no property, as before.
    /// </summary>
    /// <param name="seconds">
    /// The Message Expiry Interval.
    /// </param>
    /// <param name="expected">
    /// The whole packet, for the topic "a/b" and the payload "hi" at QoS 0.
    /// </param>
    [Theory]
    [InlineData(60u, "30 0D 00 03 61 2F 62 05 02 00 00 00 3C 68 69")]
    [InlineData(0u, "30 0D 00 03 61 2F 62 05 02 00 00 00 00 68 69")]
    [InlineData(uint.MaxValue, "30 0D 00 03 61 2F 62 05 02 FF FF FF FF 68 69")]
    public void Write_WithAMessageExpiryInterval_WritesItAsTheOneProperty(uint seconds, string expected)
    {
        // Arrange
        byte[] topic = "a/b"u8.ToArray();
        byte[] payload = "hi"u8.ToArray();
        PublishFields fields = new() { Topic = topic, MessageExpiryInterval = seconds };
        PublishFields plain = new() { Topic = topic };
        byte[] whole = new byte[PublishCodec.GetSize(fields, payload.Length)];
        byte[] header = new byte[PublishCodec.GetHeaderSize(fields, payload.Length)];
        byte[] withoutIt = new byte[PublishCodec.GetSize(plain, payload.Length)];

        // Act
        int written = PublishCodec.Write(whole, fields, payload);
        int headerWritten = PublishCodec.WriteHeader(header, fields, payload.Length);
        PublishCodec.Write(withoutIt, plain, payload);
        MqttReasonCode result = PublishCodec.TryDecode(whole, PacketSource.Server, out PublishPacket decoded);
        bool found = decoded.Properties.TryGetInteger(PropertyId.MessageExpiryInterval, out uint read);

        // Assert
        whole.ShouldBe(Hex.Parse(expected));
        written.ShouldBe(15);
        headerWritten.ShouldBe(13);
        header.ShouldBe(whole[..13]);
        PublishCodec.MeasureRemainingLength(topic.Length, MqttQoS.AtMostOnce, payload.Length, hasMessageExpiry: true)
            .ShouldBe(13);
        PublishCodec.MeasureRemainingLength(topic.Length, MqttQoS.AtMostOnce, payload.Length).ShouldBe(8);
        result.ShouldBe(MqttReasonCode.Success);
        found.ShouldBeTrue();
        read.ShouldBe(seconds);
        withoutIt.ShouldBe(Hex.Parse("30 08 00 03 61 2F 62 00 68 69"));
    }

    /// <summary>
    /// Proves that each property a PUBLISH can carry, alone and all together, is written as it is behind the Message
    /// Expiry Interval and without one, by the writer of the whole packet and by the writer of the header alike; that
    /// what is measured is what is written; and that the packet decodes to the same properties.
    /// </summary>
    /// <param name="properties">
    /// The properties' wire bytes, without their length.
    /// </param>
    /// <param name="withLifetime">
    /// Whether the packet carries a Message Expiry Interval of 60 seconds as well.
    /// </param>
    /// <param name="expected">
    /// The whole packet, for the topic "a/b" and the payload "hi" at QoS 0, from MQTT 5, 3.3.2.3.
    /// </param>
    [Theory]
    [InlineData("01 01", false, "30 0A 00 03 61 2F 62 02 01 01 68 69")]
    [InlineData("01 01", true, "30 0F 00 03 61 2F 62 07 02 00 00 00 3C 01 01 68 69")]
    [InlineData("03 00 04 74 65 78 74", false, "30 0F 00 03 61 2F 62 07 03 00 04 74 65 78 74 68 69")]
    [InlineData("03 00 04 74 65 78 74", true, "30 14 00 03 61 2F 62 0C 02 00 00 00 3C 03 00 04 74 65 78 74 68 69")]
    [InlineData("08 00 03 72 2F 31", false, "30 0E 00 03 61 2F 62 06 08 00 03 72 2F 31 68 69")]
    [InlineData("08 00 03 72 2F 31", true, "30 13 00 03 61 2F 62 0B 02 00 00 00 3C 08 00 03 72 2F 31 68 69")]
    [InlineData("09 00 02 01 02", false, "30 0D 00 03 61 2F 62 05 09 00 02 01 02 68 69")]
    [InlineData("09 00 02 01 02", true, "30 12 00 03 61 2F 62 0A 02 00 00 00 3C 09 00 02 01 02 68 69")]
    [InlineData("26 00 01 6B 00 01 76", false, "30 0F 00 03 61 2F 62 07 26 00 01 6B 00 01 76 68 69")]
    [InlineData("26 00 01 6B 00 01 76", true, "30 14 00 03 61 2F 62 0C 02 00 00 00 3C 26 00 01 6B 00 01 76 68 69")]
    [InlineData(
        "01 01 03 00 04 74 65 78 74 08 00 03 72 2F 31 09 00 02 01 02 26 00 01 6B 00 01 76",
        false,
        "30 23 00 03 61 2F 62 1B 01 01 03 00 04 74 65 78 74 08 00 03 72 2F 31 09 00 02 01 02 26 00 01 6B 00 01 76 68 69")]
    [InlineData(
        "01 01 03 00 04 74 65 78 74 08 00 03 72 2F 31 09 00 02 01 02 26 00 01 6B 00 01 76",
        true,
        "30 28 00 03 61 2F 62 20 02 00 00 00 3C 01 01 03 00 04 74 65 78 74 08 00 03 72 2F 31 09 00 02 01 02 26 00 01 6B 00 01 76 68 69")]
    public void Write_WithProperties_WritesThemBehindTheLifetimeAndWithout(string properties, bool withLifetime,
        string expected)
    {
        // Arrange
        byte[] topic = "a/b"u8.ToArray();
        byte[] payload = "hi"u8.ToArray();
        byte[] propertyBytes = Hex.Parse(properties);
        PublishFields fields = new()
        {
            Topic = topic,
            MessageExpiryInterval = withLifetime ? 60u : null,
            Properties = propertyBytes,
        };
        byte[] whole = new byte[PublishCodec.GetSize(fields, payload.Length)];
        byte[] header = new byte[PublishCodec.GetHeaderSize(fields, payload.Length)];
        byte[] forwarded = new byte[propertyBytes.Length];

        // Act
        int written = PublishCodec.Write(whole, fields, payload);
        int headerWritten = PublishCodec.WriteHeader(header, fields, payload.Length);
        long measured = PublishCodec.MeasureRemainingLength(topic.Length, MqttQoS.AtMostOnce, payload.Length,
            withLifetime, propertyBytes.Length);
        MqttReasonCode result = PublishCodec.TryDecode(whole, PacketSource.Server, out PublishPacket decoded);
        int copied = decoded.Properties.CopyForwardedTo(forwarded);
        bool hasLifetime = decoded.Properties.TryGetInteger(PropertyId.MessageExpiryInterval, out uint seconds);

        // Assert
        whole.ShouldBe(Hex.Parse(expected));
        written.ShouldBe(whole.Length);
        headerWritten.ShouldBe(whole.Length - payload.Length);
        header.ShouldBe(whole[..^payload.Length]);
        measured.ShouldBe(whole.Length - 2);
        result.ShouldBe(MqttReasonCode.Success);
        copied.ShouldBe(propertyBytes.Length);
        forwarded.ShouldBe(propertyBytes);
        hasLifetime.ShouldBe(withLifetime);
        seconds.ShouldBe(withLifetime ? 60u : 0u);
        decoded.Payload.ToArray().ShouldBe(payload);
    }

    /// <summary>
    /// Proves that the property length is written as a variable byte integer of one, two or three bytes as it
    /// crosses 127 and 16,383, with and without a Message Expiry Interval counted in it; that every size counts it;
    /// and that the packet decodes to the same properties.
    /// </summary>
    /// <param name="propertiesLength">
    /// The length of the properties other than the Message Expiry Interval: one Correlation Data of that size.
    /// </param>
    /// <param name="withLifetime">
    /// Whether the packet carries a Message Expiry Interval, five bytes more of property length.
    /// </param>
    /// <param name="propertyLength">
    /// The expected property length, as the variable byte integer of MQTT 5, 1.5.5.
    /// </param>
    [Theory]
    [InlineData(122, true, "7F")]
    [InlineData(123, true, "80 01")]
    [InlineData(127, false, "7F")]
    [InlineData(128, false, "80 01")]
    [InlineData(16_383, false, "FF 7F")]
    [InlineData(16_384, false, "80 80 01")]
    public void Write_PropertyLengthAcrossTheBoundaries_IsAVariableByteIntegerOfItsSize(int propertiesLength,
        bool withLifetime, string propertyLength)
    {
        // Arrange
        byte[] topic = "a/b"u8.ToArray();
        byte[] payload = "hi"u8.ToArray();
        int dataLength = propertiesLength - 3;
        byte[] propertyBytes = new byte[propertiesLength];
        propertyBytes[0] = 0x09;
        propertyBytes[1] = (byte)(dataLength >> 8);
        propertyBytes[2] = (byte)dataLength;
        propertyBytes.AsSpan(3).Fill(0x5A);
        byte[] lengthBytes = Hex.Parse(propertyLength);
        PublishFields fields = new()
        {
            Topic = topic,
            MessageExpiryInterval = withLifetime ? 1u : null,
            Properties = propertyBytes,
        };
        int remainingLength = 5 + lengthBytes.Length + (withLifetime ? 5 : 0) + propertiesLength + payload.Length;
        int fixedHeader = PacketHeader.GetLength(remainingLength);
        byte[] packet = new byte[PublishCodec.GetSize(fields, payload.Length)];

        // Act
        int written = PublishCodec.Write(packet, fields, payload);
        int headerSize = PublishCodec.GetHeaderSize(fields, payload.Length);
        long measured = PublishCodec.MeasureRemainingLength(topic.Length, MqttQoS.AtMostOnce, payload.Length,
            withLifetime, propertiesLength);
        MqttReasonCode result = PublishCodec.TryDecode(packet, PacketSource.Server, out PublishPacket decoded);
        bool found = decoded.Properties.TryGetBytes(PropertyId.CorrelationData, out ReadOnlySpan<byte> data);

        // Assert
        measured.ShouldBe(remainingLength);
        packet.Length.ShouldBe(fixedHeader + remainingLength);
        written.ShouldBe(packet.Length);
        headerSize.ShouldBe(packet.Length - payload.Length);
        packet.AsSpan(fixedHeader + 5, lengthBytes.Length).ToArray().ShouldBe(lengthBytes);
        packet.AsSpan(packet.Length - payload.Length - propertiesLength, propertiesLength).ToArray()
            .ShouldBe(propertyBytes);
        result.ShouldBe(MqttReasonCode.Success);
        found.ShouldBeTrue();
        data.ToArray().ShouldBe(propertyBytes[3..]);
        decoded.Payload.ToArray().ShouldBe(payload);
    }

    /// <summary>
    /// Proves that a PUBLISH written with a Subscription Identifier carries it as a variable byte integer of one to
    /// four bytes behind the identifier 0x0B; that the size is what is written and the header is the packet less
    /// its payload; that the decoder reads the value back from a server and refuses the packet from a client; and
    /// that MQTTnet reads the same value.
    /// </summary>
    /// <param name="identifier">
    /// The Subscription Identifier, at each edge of the integer's four lengths.
    /// </param>
    /// <param name="expected">
    /// The whole packet, for the topic "a/b" and the payload "hi" at QoS 0, from MQTT 5, 3.3.2.3.8.
    /// </param>
    [Theory]
    [InlineData(1u, "30 0A 00 03 61 2F 62 02 0B 01 68 69")]
    [InlineData(127u, "30 0A 00 03 61 2F 62 02 0B 7F 68 69")]
    [InlineData(128u, "30 0B 00 03 61 2F 62 03 0B 80 01 68 69")]
    [InlineData(16_383u, "30 0B 00 03 61 2F 62 03 0B FF 7F 68 69")]
    [InlineData(16_384u, "30 0C 00 03 61 2F 62 04 0B 80 80 01 68 69")]
    [InlineData(2_097_151u, "30 0C 00 03 61 2F 62 04 0B FF FF 7F 68 69")]
    [InlineData(2_097_152u, "30 0D 00 03 61 2F 62 05 0B 80 80 80 01 68 69")]
    [InlineData(268_435_455u, "30 0D 00 03 61 2F 62 05 0B FF FF FF 7F 68 69")]
    public void WriteWithSubscriptionIdentifier_EachLengthOfTheInteger_WritesItAsTheOneProperty(uint identifier,
        string expected)
    {
        // Arrange
        byte[] topic = "a/b"u8.ToArray();
        byte[] payload = "hi"u8.ToArray();
        PublishFields fields = new() { Topic = topic };
        byte[] whole = new byte[PublishCodec.GetSizeWithSubscriptionIdentifier(fields, identifier, default, payload.Length)];
        byte[] header = new byte[whole.Length - payload.Length];
        List<uint> read = [];

        // Act
        int written = PublishCodec.WriteWithSubscriptionIdentifier(whole, fields, identifier, default, payload);
        int headerWritten = PublishCodec.WriteHeaderWithSubscriptionIdentifier(header, fields, identifier, default,
            payload.Length);
        MqttReasonCode fromServer = PublishCodec.TryDecode(whole, PacketSource.Server, out PublishPacket decoded);
        foreach (uint value in decoded.Properties.SubscriptionIdentifiers)
        {
            read.Add(value);
        }

        MqttReasonCode fromClient = PublishCodec.TryDecode(whole, PacketSource.Client, out _);
        MqttPublishPacket mqttNet = (MqttPublishPacket)MqttNetFormatter.Decode(whole);

        // Assert
        whole.ShouldBe(Hex.Parse(expected));
        written.ShouldBe(whole.Length);
        headerWritten.ShouldBe(header.Length);
        header.ShouldBe(whole[..^payload.Length]);
        fromServer.ShouldBe(MqttReasonCode.Success);
        read.ShouldBe([identifier]);
        decoded.Payload.ToArray().ShouldBe(payload);
        fromClient.ShouldBe(MqttReasonCode.ProtocolError);
        mqttNet.SubscriptionIdentifiers.ShouldBe([identifier]);
        mqttNet.Payload.ToArray().ShouldBe(payload);
    }

    /// <summary>
    /// Proves that the Subscription Identifier of a PUBLISH lies behind the Message Expiry Interval and before the
    /// other properties, with and without each; that the remaining length a server measures, with the identifier's
    /// bytes counted among the properties, is the one written; and that the decoder hands the other properties on
    /// without the identifier.
    /// </summary>
    /// <param name="properties">
    /// The wire bytes of the other properties; empty for none.
    /// </param>
    /// <param name="withLifetime">
    /// Whether the packet carries a Message Expiry Interval of 60 seconds.
    /// </param>
    /// <param name="expected">
    /// The whole packet, for the topic "a/b", the payload "hi" and the Subscription Identifier 7 at QoS 0.
    /// </param>
    [Theory]
    [InlineData("", true, "30 0F 00 03 61 2F 62 07 02 00 00 00 3C 0B 07 68 69")]
    [InlineData("01 01", false, "30 0C 00 03 61 2F 62 04 0B 07 01 01 68 69")]
    [InlineData("01 01", true, "30 11 00 03 61 2F 62 09 02 00 00 00 3C 0B 07 01 01 68 69")]
    [InlineData("26 00 01 6B 00 01 76", false, "30 11 00 03 61 2F 62 09 0B 07 26 00 01 6B 00 01 76 68 69")]
    [InlineData(
        "01 01 03 00 04 74 65 78 74 08 00 03 72 2F 31 09 00 02 01 02 26 00 01 6B 00 01 76",
        true,
        "30 2A 00 03 61 2F 62 22 02 00 00 00 3C 0B 07 01 01 03 00 04 74 65 78 74 08 00 03 72 2F 31 09 00 02 01 02 26 00 01 6B 00 01 76 68 69")]
    public void WriteWithSubscriptionIdentifier_WithALifetimeAndProperties_WritesItBetweenThem(string properties,
        bool withLifetime, string expected)
    {
        // Arrange
        const uint Identifier = 7;
        const int IdentifierSize = 2;
        byte[] topic = "a/b"u8.ToArray();
        byte[] payload = "hi"u8.ToArray();
        byte[] propertyBytes = Hex.Parse(properties);
        PublishFields fields = new() { Topic = topic, MessageExpiryInterval = withLifetime ? 60u : null };
        byte[] whole = new byte[PublishCodec.GetSizeWithSubscriptionIdentifier(fields, Identifier, propertyBytes, payload.Length)];
        byte[] header = new byte[whole.Length - payload.Length];
        byte[] forwarded = new byte[propertyBytes.Length];
        List<uint> read = [];

        // Act
        int written = PublishCodec.WriteWithSubscriptionIdentifier(whole, fields, Identifier, propertyBytes, payload);
        int headerWritten = PublishCodec.WriteHeaderWithSubscriptionIdentifier(header, fields, Identifier,
            propertyBytes, payload.Length);
        long measured = PublishCodec.MeasureRemainingLength(topic.Length, MqttQoS.AtMostOnce, payload.Length,
            withLifetime, IdentifierSize + propertyBytes.Length);
        MqttReasonCode result = PublishCodec.TryDecode(whole, PacketSource.Server, out PublishPacket decoded);
        int copied = decoded.Properties.CopyForwardedTo(forwarded);
        bool hasLifetime = decoded.Properties.TryGetInteger(PropertyId.MessageExpiryInterval, out uint seconds);
        foreach (uint value in decoded.Properties.SubscriptionIdentifiers)
        {
            read.Add(value);
        }

        // Assert
        whole.ShouldBe(Hex.Parse(expected));
        written.ShouldBe(whole.Length);
        headerWritten.ShouldBe(header.Length);
        header.ShouldBe(whole[..^payload.Length]);
        measured.ShouldBe(whole.Length - 2);
        result.ShouldBe(MqttReasonCode.Success);
        copied.ShouldBe(propertyBytes.Length);
        forwarded.ShouldBe(propertyBytes);
        hasLifetime.ShouldBe(withLifetime);
        seconds.ShouldBe(withLifetime ? 60u : 0u);
        read.ShouldBe([Identifier]);
        decoded.Payload.ToArray().ShouldBe(payload);
    }

    /// <summary>
    /// Proves that the property length of a PUBLISH counts its Subscription Identifier, two to five bytes, as it
    /// crosses 127 and 16,383, with and without a Message Expiry Interval; that the size counts it; and that the
    /// packet decodes to the same identifier and properties.
    /// </summary>
    /// <param name="identifier">
    /// The Subscription Identifier: 1 takes two bytes as a property, 268,435,455 takes five.
    /// </param>
    /// <param name="propertiesLength">
    /// The length of the other properties: one Correlation Data of that size.
    /// </param>
    /// <param name="withLifetime">
    /// Whether the packet carries a Message Expiry Interval, five bytes more of property length.
    /// </param>
    /// <param name="propertyLength">
    /// The expected property length, as the variable byte integer of MQTT 5, 1.5.5.
    /// </param>
    [Theory]
    [InlineData(1u, 125, false, "7F")]
    [InlineData(1u, 126, false, "80 01")]
    [InlineData(1u, 120, true, "7F")]
    [InlineData(1u, 121, true, "80 01")]
    [InlineData(268_435_455u, 122, false, "7F")]
    [InlineData(268_435_455u, 123, false, "80 01")]
    [InlineData(1u, 16_381, false, "FF 7F")]
    [InlineData(1u, 16_382, false, "80 80 01")]
    [InlineData(268_435_455u, 16_373, true, "FF 7F")]
    [InlineData(268_435_455u, 16_374, true, "80 80 01")]
    public void WriteWithSubscriptionIdentifier_PropertyLengthAcrossTheBoundaries_CountsTheIdentifier(
        uint identifier, int propertiesLength, bool withLifetime, string propertyLength)
    {
        // Arrange
        byte[] topic = "a/b"u8.ToArray();
        byte[] payload = "hi"u8.ToArray();
        int dataLength = propertiesLength - 3;
        byte[] propertyBytes = new byte[propertiesLength];
        propertyBytes[0] = 0x09;
        propertyBytes[1] = (byte)(dataLength >> 8);
        propertyBytes[2] = (byte)dataLength;
        propertyBytes.AsSpan(3).Fill(0x5A);
        byte[] lengthBytes = Hex.Parse(propertyLength);
        int identifierSize = identifier == 1 ? 2 : 5;
        PublishFields fields = new() { Topic = topic, MessageExpiryInterval = withLifetime ? 1u : null };
        int remainingLength = 5 + lengthBytes.Length + (withLifetime ? 5 : 0) + identifierSize + propertiesLength
            + payload.Length;
        int fixedHeader = PacketHeader.GetLength(remainingLength);
        byte[] packet = new byte[PublishCodec.GetSizeWithSubscriptionIdentifier(fields, identifier, propertyBytes, payload.Length)];
        byte[] header = new byte[packet.Length - payload.Length];
        List<uint> read = [];

        // Act
        int written = PublishCodec.WriteWithSubscriptionIdentifier(packet, fields, identifier, propertyBytes, payload);
        int headerWritten = PublishCodec.WriteHeaderWithSubscriptionIdentifier(header, fields, identifier,
            propertyBytes, payload.Length);
        long measured = PublishCodec.MeasureRemainingLength(topic.Length, MqttQoS.AtMostOnce, payload.Length,
            withLifetime, identifierSize + propertiesLength);
        MqttReasonCode result = PublishCodec.TryDecode(packet, PacketSource.Server, out PublishPacket decoded);
        bool found = decoded.Properties.TryGetBytes(PropertyId.CorrelationData, out ReadOnlySpan<byte> data);
        foreach (uint value in decoded.Properties.SubscriptionIdentifiers)
        {
            read.Add(value);
        }

        // Assert
        measured.ShouldBe(remainingLength);
        packet.Length.ShouldBe(fixedHeader + remainingLength);
        written.ShouldBe(packet.Length);
        headerWritten.ShouldBe(header.Length);
        header.ShouldBe(packet[..^payload.Length]);
        packet.AsSpan(fixedHeader + 5, lengthBytes.Length).ToArray().ShouldBe(lengthBytes);
        packet.AsSpan(packet.Length - payload.Length - propertiesLength, propertiesLength).ToArray()
            .ShouldBe(propertyBytes);
        result.ShouldBe(MqttReasonCode.Success);
        found.ShouldBeTrue();
        data.ToArray().ShouldBe(propertyBytes[3..]);
        read.ShouldBe([identifier]);
        decoded.Payload.ToArray().ShouldBe(payload);
    }

    /// <summary>
    /// Proves that the fixed header of a PUBLISH with a Subscription Identifier grows from two to three bytes as
    /// its remaining length passes 127 and from three to four as it passes 16,383, with the identifier counted,
    /// and that the packet still decodes to its payload.
    /// </summary>
    /// <param name="payloadLength">
    /// The payload size; with "a/b" at QoS 0 and the identifier 1 the remaining length is the payload plus 8.
    /// </param>
    /// <param name="remainingLength">
    /// The expected remaining length, as the variable byte integer of MQTT 5, 1.5.5.
    /// </param>
    [Theory]
    [InlineData(119, "7F")]
    [InlineData(120, "80 01")]
    [InlineData(16_375, "FF 7F")]
    [InlineData(16_376, "80 80 01")]
    public void WriteWithSubscriptionIdentifier_RemainingLengthAcrossTheBoundaries_CountsTheIdentifier(
        int payloadLength, string remainingLength)
    {
        // Arrange
        byte[] topic = "a/b"u8.ToArray();
        byte[] payload = new byte[payloadLength];
        payload.AsSpan().Fill(0x5A);
        byte[] lengthBytes = Hex.Parse(remainingLength);
        PublishFields fields = new() { Topic = topic };
        byte[] packet = new byte[PublishCodec.GetSizeWithSubscriptionIdentifier(fields, 1, default, payloadLength)];
        byte[] header = new byte[packet.Length - payloadLength];

        // Act
        int written = PublishCodec.WriteWithSubscriptionIdentifier(packet, fields, 1, default, payload);
        int headerWritten = PublishCodec.WriteHeaderWithSubscriptionIdentifier(header, fields, 1, default,
            payloadLength);
        MqttReasonCode result = PublishCodec.TryDecode(packet, PacketSource.Server, out PublishPacket decoded);

        // Assert
        packet.Length.ShouldBe(1 + lengthBytes.Length + 8 + payloadLength);
        written.ShouldBe(packet.Length);
        headerWritten.ShouldBe(header.Length);
        packet.AsSpan(1, lengthBytes.Length).ToArray().ShouldBe(lengthBytes);
        header.ShouldBe(packet[..^payloadLength]);
        result.ShouldBe(MqttReasonCode.Success);
        decoded.Payload.ToArray().ShouldBe(payload);
    }

    /// <summary>
    /// Proves that a Subscription Identifier of 0 or above 268,435,455 throws from the size and from both writers
    /// of a PUBLISH with an identifier, and that a destination one byte short throws too; nothing is written.
    /// </summary>
    /// <param name="identifier">
    /// The Subscription Identifier.
    /// </param>
    /// <param name="shortBy">
    /// How many bytes the destinations lack.
    /// </param>
    [Theory]
    [InlineData(0u, 0)]
    [InlineData(268_435_456u, 0)]
    [InlineData(uint.MaxValue, 0)]
    [InlineData(128u, 1)]
    public void WriteWithSubscriptionIdentifier_IdentifierOutOfRangeOrDestinationTooSmall_ThrowsWithoutWriting(
        uint identifier, int shortBy)
    {
        // Arrange: "a/b", the identifier 128 and "hi" take 13 bytes, 11 of them before the payload.
        byte[] topic = "a/b"u8.ToArray();
        byte[] whole = new byte[13 - shortBy];
        byte[] header = new byte[11 - shortBy];

        // Act & Assert
        if (shortBy == 0)
        {
            Should.Throw<ArgumentException>(() => PublishCodec.GetSizeWithSubscriptionIdentifier(
                new PublishFields { Topic = topic }, identifier, default, 2));
        }

        Should.Throw<ArgumentException>(() => PublishCodec.WriteWithSubscriptionIdentifier(
            whole, new PublishFields { Topic = topic }, identifier, default, "hi"u8));
        Should.Throw<ArgumentException>(() => PublishCodec.WriteHeaderWithSubscriptionIdentifier(
            header, new PublishFields { Topic = topic }, identifier, default, 2));
        whole.ShouldAllBe(b => b == 0);
        header.ShouldAllBe(b => b == 0);
    }

    /// <summary>
    /// Proves the smallest and largest packet identifiers survive an encode and decode.
    /// </summary>
    /// <param name="id">
    /// The packet identifier.
    /// </param>
    [Theory]
    [InlineData((ushort)1)]
    [InlineData((ushort)65535)]
    public void Write_IdentifierAtTheEdge_RoundTrips(ushort id)
    {
        // Arrange
        byte[] topic = "t"u8.ToArray();
        PublishFields fields = new() { Topic = topic, QoS = MqttQoS.ExactlyOnce, PacketIdentifier = id };
        byte[] destination = new byte[PublishCodec.GetSize(fields, 0)];

        // Act
        PublishCodec.Write(destination, fields, []);
        MqttReasonCode result = PublishCodec.TryDecode(destination, PacketSource.Server, out PublishPacket publish);

        // Assert
        result.ShouldBe(MqttReasonCode.Success);
        publish.PacketIdentifier.ShouldBe(id);
    }

    /// <summary>
    /// Proves a packet identifier of zero at QoS 1 is a protocol error and leaves the output at its default.
    /// </summary>
    [Fact]
    public void TryDecode_IdentifierZeroAtQoS1_IsProtocolError()
    {
        // Arrange
        byte[] packet = Hex.Parse("32 06 00 01 74 00 00 00");

        // Act
        MqttReasonCode result = PublishCodec.TryDecode(packet, PacketSource.Client, out PublishPacket publish);

        // Assert
        result.ShouldBe(MqttReasonCode.ProtocolError);
        publish.Topic.IsEmpty.ShouldBeTrue();
    }

    /// <summary>
    /// Proves a Subscription Identifier is refused from a client and read from a server.
    /// </summary>
    [Fact]
    public void TryDecode_SubscriptionIdentifier_RefusedFromClientReadFromServer()
    {
        // Arrange
        byte[] packet = Hex.Parse("30 07 00 01 74 02 0B 05 78");

        // Act
        MqttReasonCode fromClient = PublishCodec.TryDecode(packet, PacketSource.Client, out _);
        MqttReasonCode fromServer = PublishCodec.TryDecode(packet, PacketSource.Server, out PublishPacket publish);

        // Assert
        fromClient.ShouldBe(MqttReasonCode.ProtocolError);
        fromServer.ShouldBe(MqttReasonCode.Success);
        publish.Properties.TryGetInteger(PropertyId.SubscriptionIdentifier, out uint identifier).ShouldBeTrue();
        identifier.ShouldBe(5u);
        publish.Payload.ToArray().ShouldBe("x"u8.ToArray());
    }

    /// <summary>
    /// Proves a Topic Alias is reported, not refused, and that an empty topic is then allowed.
    /// </summary>
    [Fact]
    public void TryDecode_TopicAlias_IsReportedNotRefused()
    {
        // Arrange
        byte[] withTopic = Hex.Parse("30 07 00 01 74 03 23 00 02");
        byte[] withoutTopic = Hex.Parse("30 06 00 00 03 23 00 02");

        // Act
        MqttReasonCode first = PublishCodec.TryDecode(withTopic, PacketSource.Client, out PublishPacket named);
        MqttReasonCode second = PublishCodec.TryDecode(withoutTopic, PacketSource.Client, out PublishPacket aliased);

        // Assert
        first.ShouldBe(MqttReasonCode.Success);
        named.HasTopicAlias.ShouldBeTrue();
        second.ShouldBe(MqttReasonCode.Success);
        aliased.HasTopicAlias.ShouldBeTrue();
        aliased.Topic.IsEmpty.ShouldBeTrue();
    }

    /// <summary>
    /// Proves an empty topic without a Topic Alias is a protocol error.
    /// </summary>
    [Fact]
    public void TryDecode_EmptyTopicWithoutAlias_IsProtocolError()
    {
        // Arrange
        byte[] packet = Hex.Parse("30 03 00 00 00");

        // Act
        MqttReasonCode result = PublishCodec.TryDecode(packet, PacketSource.Client, out _);

        // Assert
        result.ShouldBe(MqttReasonCode.ProtocolError);
    }

    /// <summary>
    /// Proves a topic name with a wildcard is invalid.
    /// </summary>
    /// <param name="topic">
    /// The topic name.
    /// </param>
    [Theory]
    [InlineData("a/#")]
    [InlineData("+")]
    [InlineData("a+b")]
    public void TryDecode_TopicWithWildcard_IsTopicNameInvalid(string topic)
    {
        // Arrange
        byte[] name = Encoding.UTF8.GetBytes(topic);
        byte[] packet = [0x30, (byte)(name.Length + 3), 0, (byte)name.Length, .. name, 0];

        // Act
        MqttReasonCode result = PublishCodec.TryDecode(packet, PacketSource.Client, out PublishPacket publish);

        // Assert
        result.ShouldBe(MqttReasonCode.TopicNameInvalid);
        publish.Topic.IsEmpty.ShouldBeTrue();
    }

    /// <summary>
    /// Proves a topic running past the end of the packet is malformed.
    /// </summary>
    [Fact]
    public void TryDecode_TopicPastThePacket_IsMalformed()
    {
        // Arrange
        byte[] packet = Hex.Parse("30 03 00 05 74");

        // Act
        MqttReasonCode result = PublishCodec.TryDecode(packet, PacketSource.Client, out _);

        // Assert
        result.ShouldBe(MqttReasonCode.MalformedPacket);
    }

    /// <summary>
    /// Proves a body cut short is malformed.
    /// </summary>
    /// <param name="hex">
    /// The broken packet.
    /// </param>
    [Theory]
    [InlineData("30 03 00 01 74")] // no property length
    [InlineData("32 03 00 01 74")] // no identifier
    [InlineData("30 05 00 01 74 02 0B")] // property block runs past the end
    public void TryDecode_BodyCutShort_IsMalformed(string hex)
    {
        // Arrange
        byte[] packet = Hex.Parse(hex);

        // Act
        MqttReasonCode result = PublishCodec.TryDecode(packet, PacketSource.Server, out _);

        // Assert
        result.ShouldBe(MqttReasonCode.MalformedPacket);
    }

    /// <summary>
    /// Proves a packet of another type is a caller bug.
    /// </summary>
    [Fact]
    public void TryDecode_NotAPublish_Throws()
    {
        // Arrange
        byte[] packet = Hex.Parse("20 03 00 00 00");

        // Act & Assert
        Should.Throw<ArgumentException>(() => PublishCodec.TryDecode(packet, PacketSource.Client, out _));
    }

    /// <summary>
    /// Proves a multi-byte topic round-trips byte for byte.
    /// </summary>
    /// <param name="topic">
    /// The topic.
    /// </param>
    [Theory]
    [InlineData("ü/x")]
    [InlineData("😀")]
    public void Write_MultiByteTopic_RoundTrips(string topic)
    {
        // Arrange
        byte[] name = Encoding.UTF8.GetBytes(topic);
        PublishFields fields = new() { Topic = name };
        byte[] destination = new byte[PublishCodec.GetSize(fields, 1)];

        // Act
        PublishCodec.Write(destination, fields, [0x41]);
        MqttReasonCode result = PublishCodec.TryDecode(destination, PacketSource.Client, out PublishPacket publish);

        // Assert
        result.ShouldBe(MqttReasonCode.Success);
        publish.Topic.ToArray().ShouldBe(name);
        Encoding.UTF8.GetString(publish.Topic).ShouldBe(topic);
    }

    /// <summary>
    /// Proves a wrong packet identifier for the QoS throws from GetSize, GetHeaderSize, WriteHeader and Write, and
    /// nothing is written.
    /// </summary>
    /// <param name="qos">
    /// The QoS.
    /// </param>
    /// <param name="id">
    /// The wrong identifier for it.
    /// </param>
    [Theory]
    [InlineData(MqttQoS.AtMostOnce, 7)]
    [InlineData(MqttQoS.AtLeastOnce, 0)]
    [InlineData(MqttQoS.ExactlyOnce, 0)]
    public void Write_WrongIdentifierForTheQoS_Throws(MqttQoS qos, ushort id)
    {
        // Arrange
        byte[] topic = "t"u8.ToArray();
        byte[] destination = new byte[32];

        // Act & Assert
        Should.Throw<ArgumentException>(() => PublishCodec.GetSize(new PublishFields { Topic = topic, QoS = qos, PacketIdentifier = id }, 0));
        Should.Throw<ArgumentException>(() => PublishCodec.GetHeaderSize(new PublishFields { Topic = topic, QoS = qos, PacketIdentifier = id }, 0));
        Should.Throw<ArgumentException>(() => PublishCodec.WriteHeader(destination, new PublishFields { Topic = topic, QoS = qos, PacketIdentifier = id }, 0));
        Should.Throw<ArgumentException>(() => PublishCodec.Write(destination, new PublishFields { Topic = topic, QoS = qos, PacketIdentifier = id }, []));
        destination.ShouldAllBe(b => b == 0);
    }

    /// <summary>
    /// Proves a topic that is empty, holds a wildcard or is over 65,535 bytes throws and nothing is written.
    /// </summary>
    /// <param name="topic">
    /// The unusable topic; "long" stands for 65,536 bytes.
    /// </param>
    [Theory]
    [InlineData("")]
    [InlineData("a/+")]
    [InlineData("#")]
    [InlineData("long")]
    public void Write_InvalidTopic_Throws(string topic)
    {
        // Arrange
        byte[] name = topic == "long" ? new byte[65_536].Select(_ => (byte)'a').ToArray() : Encoding.UTF8.GetBytes(topic);
        byte[] destination = new byte[70_000];

        // Act & Assert
        Should.Throw<ArgumentException>(() => PublishCodec.GetSize(new PublishFields { Topic = name }, 0));
        Should.Throw<ArgumentException>(() => PublishCodec.Write(destination, new PublishFields { Topic = name }, []));
        destination.ShouldAllBe(b => b == 0);
    }

    /// <summary>
    /// Proves a topic holding U+0000, which the decoder answers with a malformed packet, throws from every sizing
    /// and writing method and writes nothing.
    /// </summary>
    [Fact]
    public void Write_TopicWithNullCharacter_ThrowsWithoutWriting()
    {
        // Arrange
        byte[] topic = Hex.Parse("61 00");
        byte[] destination = new byte[16];

        // Act & Assert
        Should.Throw<ArgumentException>(() => PublishCodec.GetSize(new PublishFields { Topic = topic }, 0));
        Should.Throw<ArgumentException>(() => PublishCodec.GetHeaderSize(new PublishFields { Topic = topic }, 0));
        Should.Throw<ArgumentException>(() => PublishCodec.WriteHeader(destination, new PublishFields { Topic = topic }, 0));
        Should.Throw<ArgumentException>(() => PublishCodec.Write(destination, new PublishFields { Topic = topic }, []));
        destination.ShouldAllBe(b => b == 0);
    }

    /// <summary>
    /// Proves a packet one byte over the largest remaining length, and a negative payload length, throw from
    /// every sizing and writing method and write nothing.
    /// </summary>
    /// <param name="payloadLength">
    /// The unusable payload length.
    /// </param>
    [Theory]
    [InlineData(268_435_452)]
    [InlineData(-1)]
    public void Write_PayloadLengthOutOfRange_ThrowsWithoutWriting(int payloadLength)
    {
        // Arrange
        byte[] topic = "t"u8.ToArray();
        byte[] destination = new byte[16];

        // Act & Assert
        Should.Throw<ArgumentException>(() => PublishCodec.GetSize(new PublishFields { Topic = topic }, payloadLength));
        Should.Throw<ArgumentException>(() => PublishCodec.GetHeaderSize(new PublishFields { Topic = topic }, payloadLength));
        Should.Throw<ArgumentException>(() => PublishCodec.WriteHeader(destination, new PublishFields { Topic = topic }, payloadLength));
        destination.ShouldAllBe(b => b == 0);
    }

    /// <summary>
    /// Proves a PUBLISH whose Response Topic is not a topic name, empty or holding a wildcard, is a protocol error
    /// and leaves the output at its default.
    /// </summary>
    /// <param name="hex">
    /// The PUBLISH with the topic "t" and the invalid Response Topic.
    /// </param>
    [Theory]
    [InlineData("30 0E 00 01 74 0A 08 00 07 72 65 70 6C 79 2F 2B")] // "reply/+"
    [InlineData("30 0E 00 01 74 0A 08 00 07 72 65 70 6C 79 2F 23")] // "reply/#"
    [InlineData("30 07 00 01 74 03 08 00 00")] // empty
    public void TryDecode_ResponseTopicNotATopicName_IsProtocolError(string hex)
    {
        // Arrange
        byte[] packet = Hex.Parse(hex);

        // Act
        MqttReasonCode result = PublishCodec.TryDecode(packet, PacketSource.Client, out PublishPacket publish);

        // Assert
        result.ShouldBe(MqttReasonCode.ProtocolError);
        publish.Topic.IsEmpty.ShouldBeTrue();
    }

    /// <summary>
    /// Proves a PUBLISH whose Response Topic is a topic name decodes and reports the property.
    /// </summary>
    [Fact]
    public void TryDecode_ResponseTopicThatIsATopicName_Succeeds()
    {
        // Arrange: topic "t", Response Topic "reply/x".
        byte[] packet = Hex.Parse("30 0E 00 01 74 0A 08 00 07 72 65 70 6C 79 2F 78");

        // Act
        MqttReasonCode result = PublishCodec.TryDecode(packet, PacketSource.Client, out PublishPacket publish);
        bool found = publish.Properties.TryGetBytes(PropertyId.ResponseTopic, out ReadOnlySpan<byte> responseTopic);

        // Assert
        result.ShouldBe(MqttReasonCode.Success);
        found.ShouldBeTrue();
        Encoding.UTF8.GetString(responseTopic).ShouldBe("reply/x");
    }

    /// <summary>
    /// Proves DUP at QoS 0, which a sender must clear (MQTT-3.3.1-2), throws from every sizing and writing method,
    /// with and without retain, and writes nothing.
    /// </summary>
    /// <param name="retain">
    /// Whether the retain flag is set as well.
    /// </param>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Write_DupAtQoS0_ThrowsWithoutWriting(bool retain)
    {
        // Arrange
        byte[] topic = "t"u8.ToArray();
        byte[] destination = new byte[16];

        // Act & Assert
        Should.Throw<ArgumentException>(() => PublishCodec.GetSize(new PublishFields { Topic = topic, Dup = true, Retain = retain }, 0))
            .ParamName.ShouldBe("Dup");
        Should.Throw<ArgumentException>(() => PublishCodec.GetHeaderSize(new PublishFields { Topic = topic, Dup = true, Retain = retain }, 0));
        Should.Throw<ArgumentException>(() => PublishCodec.WriteHeader(destination, new PublishFields { Topic = topic, Dup = true, Retain = retain }, 0));
        Should.Throw<ArgumentException>(() => PublishCodec.Write(destination, new PublishFields { Topic = topic, Dup = true, Retain = retain }, []));
        destination.ShouldAllBe(b => b == 0);
    }

    /// <summary>
    /// Proves DUP is still written at QoS 1 and 2, where a sender may set it.
    /// </summary>
    /// <param name="qos">
    /// The QoS of the packet.
    /// </param>
    /// <param name="firstByte">
    /// The expected first byte: PUBLISH with DUP and the QoS.
    /// </param>
    [Theory]
    [InlineData(MqttQoS.AtLeastOnce, 0x3A)]
    [InlineData(MqttQoS.ExactlyOnce, 0x3C)]
    public void Write_DupAtQoS1And2_WritesTheFlag(MqttQoS qos, byte firstByte)
    {
        // Arrange
        byte[] topic = "t"u8.ToArray();
        PublishFields fields = new() { Topic = topic, QoS = qos, Dup = true, PacketIdentifier = 1 };
        byte[] destination = new byte[PublishCodec.GetSize(fields, 0)];

        // Act
        int written = PublishCodec.Write(destination, fields, []);

        // Assert
        written.ShouldBe(destination.Length);
        destination[0].ShouldBe(firstByte);
    }

    /// <summary>
    /// Proves a QoS above 2 throws from every sizing and writing method and writes nothing.
    /// </summary>
    [Fact]
    public void Write_QoSThree_ThrowsWithoutWriting()
    {
        // Arrange
        byte[] topic = "t"u8.ToArray();
        byte[] destination = new byte[16];

        // Act & Assert
        Should.Throw<ArgumentException>(() => PublishCodec.GetSize(new PublishFields { Topic = topic, QoS = (MqttQoS)3, PacketIdentifier = 1 }, 0));
        Should.Throw<ArgumentException>(() => PublishCodec.GetHeaderSize(new PublishFields { Topic = topic, QoS = (MqttQoS)3, PacketIdentifier = 1 }, 0));
        Should.Throw<ArgumentException>(() => PublishCodec.WriteHeader(destination, new PublishFields { Topic = topic, QoS = (MqttQoS)3, PacketIdentifier = 1 }, 0));
        Should.Throw<ArgumentException>(() => PublishCodec.Write(destination, new PublishFields { Topic = topic, QoS = (MqttQoS)3, PacketIdentifier = 1 }, []));
        destination.ShouldAllBe(b => b == 0);
    }

    /// <summary>
    /// Proves the DUP flag at QoS 0 is decoded as it is set (plan decision 6).
    /// </summary>
    [Fact]
    public void TryDecode_DupAtQoS0_SucceedsAndReportsDup()
    {
        // Arrange
        byte[] packet = Hex.Parse("38 04 00 01 74 00");

        // Act
        MqttReasonCode result = PublishCodec.TryDecode(packet, PacketSource.Client, out PublishPacket publish);

        // Assert
        result.ShouldBe(MqttReasonCode.Success);
        publish.Dup.ShouldBeTrue();
        publish.QoS.ShouldBe(MqttQoS.AtMostOnce);
    }

    /// <summary>
    /// Proves a packet over the largest remaining length, and a negative payload length, cannot be sized.
    /// </summary>
    [Fact]
    public void GetSize_PayloadTooLarge_Throws()
    {
        // Arrange
        byte[] topic = "t"u8.ToArray();

        // Act & Assert
        Should.Throw<ArgumentException>(() => PublishCodec.GetSize(new PublishFields { Topic = topic }, 268_435_455));
        Should.Throw<ArgumentException>(() => PublishCodec.GetHeaderSize(new PublishFields { Topic = topic }, int.MaxValue));
        Should.Throw<ArgumentException>(() => PublishCodec.GetSize(new PublishFields { Topic = topic }, -1));
    }

    /// <summary>
    /// Proves the largest payload that fits the largest packet is accepted.
    /// </summary>
    [Fact]
    public void GetHeaderSize_LargestPayload_FillsTheLargestPacket()
    {
        // Arrange
        byte[] topic = "t"u8.ToArray();
        int payloadLength = 268_435_455 - 4;

        // Act
        int headerSize = PublishCodec.GetHeaderSize(new PublishFields { Topic = topic }, payloadLength);

        // Assert
        headerSize.ShouldBe(1 + 4 + 3 + 1);
    }

    /// <summary>
    /// Proves a destination that is too small throws and nothing is written.
    /// </summary>
    [Fact]
    public void Write_DestinationTooSmall_ThrowsWithoutWriting()
    {
        // Arrange
        byte[] topic = "t"u8.ToArray();
        byte[] whole = new byte[5];
        byte[] header = new byte[4];

        // Act & Assert
        Should.Throw<ArgumentException>(() => PublishCodec.Write(whole, new PublishFields { Topic = topic }, "x"u8));
        Should.Throw<ArgumentException>(() => PublishCodec.WriteHeader(header, new PublishFields { Topic = topic }, 1));
        whole.ShouldAllBe(b => b == 0);
        header.ShouldAllBe(b => b == 0);
    }

    /// <summary>
    /// Proves a PUBLISH that MQTTnet encodes, with properties, decodes here to the same values.
    /// </summary>
    [Fact]
    public void TryDecode_PublishMqttNetEncodes_DecodesToTheSameValues()
    {
        // Arrange
        MqttPublishPacket source = new()
        {
            Topic = "a/b",
            QualityOfServiceLevel = MqttQualityOfServiceLevel.AtLeastOnce,
            PacketIdentifier = 10,
            Retain = true,
            Payload = new ReadOnlySequence<byte>("hi"u8.ToArray()),
            ContentType = "text/plain",
            ResponseTopic = "r",
            CorrelationData = [1, 2],
            MessageExpiryInterval = 30,
            PayloadFormatIndicator = MqttPayloadFormatIndicator.CharacterData,
            UserProperties = [new MqttUserProperty("k", "v"u8.ToArray())],
        };
        byte[] packet = MqttNetFormatter.Encode(source);

        // Act
        MqttReasonCode result = PublishCodec.TryDecode(packet, PacketSource.Client, out PublishPacket publish);

        // Assert
        result.ShouldBe(MqttReasonCode.Success);
        publish.QoS.ShouldBe(MqttQoS.AtLeastOnce);
        publish.Retain.ShouldBeTrue();
        publish.Dup.ShouldBeFalse();
        Encoding.UTF8.GetString(publish.Topic).ShouldBe("a/b");
        publish.PacketIdentifier.ShouldBe((ushort)10);
        Encoding.UTF8.GetString(publish.Payload).ShouldBe("hi");
        publish.Properties.TryGetBytes(PropertyId.ContentType, out ReadOnlySpan<byte> contentType).ShouldBeTrue();
        Encoding.UTF8.GetString(contentType).ShouldBe("text/plain");
        publish.Properties.TryGetInteger(PropertyId.MessageExpiryInterval, out uint expiry).ShouldBeTrue();
        expiry.ShouldBe(30u);
        publish.Properties.Contains(PropertyId.ResponseTopic).ShouldBeTrue();
        publish.Properties.Contains(PropertyId.CorrelationData).ShouldBeTrue();
        publish.Properties.Contains(PropertyId.PayloadFormatIndicator).ShouldBeTrue();
        publish.Properties.Contains(PropertyId.UserProperty).ShouldBeTrue();
    }

    /// <summary>
    /// Proves a PUBLISH this codec encodes decodes in MQTTnet to the same values.
    /// </summary>
    [Fact]
    public void Write_Qos2WithDupAndRetain_MqttNetDecodesTheSameValues()
    {
        // Arrange
        byte[] topic = "t"u8.ToArray();
        PublishFields fields = new() { Topic = topic, QoS = MqttQoS.ExactlyOnce, Dup = true, Retain = true, PacketIdentifier = 1 };
        byte[] destination = new byte[PublishCodec.GetSize(fields, 1)];
        PublishCodec.Write(destination, fields, "x"u8);

        // Act
        MqttPublishPacket decoded = (MqttPublishPacket)MqttNetFormatter.Decode(destination);

        // Assert
        decoded.Topic.ShouldBe("t");
        decoded.QualityOfServiceLevel.ShouldBe(MqttQualityOfServiceLevel.ExactlyOnce);
        decoded.Dup.ShouldBeTrue();
        decoded.Retain.ShouldBeTrue();
        decoded.PacketIdentifier.ShouldBe((ushort)1);
        decoded.Payload.ToArray().ShouldBe("x"u8.ToArray());
    }

    /// <summary>
    /// Proves that a PUBLISH this codec encodes with a Message Expiry Interval and every other property, user
    /// properties with a repeated name included, decodes in MQTTnet to the same values, in the same order.
    /// </summary>
    [Fact]
    public void Write_WithEveryProperty_MqttNetDecodesTheSameValues()
    {
        // Arrange: Payload Format Indicator 1, Content Type "text", Response Topic "r/1", Correlation Data 01 02,
        // and the user properties k=v, k=w and n="".
        byte[] topic = "a/b"u8.ToArray();
        byte[] properties = Hex.Parse(
            "01 01 03 00 04 74 65 78 74 08 00 03 72 2F 31 09 00 02 01 02 "
            + "26 00 01 6B 00 01 76 26 00 01 6B 00 01 77 26 00 01 6E 00 00");
        PublishFields fields = new()
        {
            Topic = topic,
            QoS = MqttQoS.AtLeastOnce,
            PacketIdentifier = 3,
            MessageExpiryInterval = 90,
            Properties = properties,
        };
        byte[] destination = new byte[PublishCodec.GetSize(fields, 2)];
        PublishCodec.Write(destination, fields, "hi"u8);

        // Act
        MqttPublishPacket decoded = (MqttPublishPacket)MqttNetFormatter.Decode(destination);

        // Assert
        decoded.Topic.ShouldBe("a/b");
        decoded.PacketIdentifier.ShouldBe((ushort)3);
        decoded.MessageExpiryInterval.ShouldBe(90u);
        decoded.PayloadFormatIndicator.ShouldBe(MqttPayloadFormatIndicator.CharacterData);
        decoded.ContentType.ShouldBe("text");
        decoded.ResponseTopic.ShouldBe("r/1");
        decoded.CorrelationData.ShouldBe(new byte[] { 1, 2 });
        decoded.UserProperties.Select(property => (property.Name, property.ReadValueAsString()))
            .ShouldBe([("k", "v"), ("k", "w"), ("n", string.Empty)]);
        decoded.Payload.ToArray().ShouldBe("hi"u8.ToArray());
    }

    /// <summary>
    /// Proves that a PUBLISH this codec encodes at QoS 1 with a Message Expiry Interval, the largest Subscription
    /// Identifier and every other property decodes in MQTTnet to the same values, the identifier among them.
    /// </summary>
    [Fact]
    public void WriteWithSubscriptionIdentifier_WithEveryProperty_MqttNetDecodesTheSameValues()
    {
        // Arrange: Payload Format Indicator 1, Content Type "text", Response Topic "r/1", Correlation Data 01 02,
        // and the user properties k=v and k=w.
        byte[] topic = "a/b"u8.ToArray();
        byte[] properties = Hex.Parse(
            "01 01 03 00 04 74 65 78 74 08 00 03 72 2F 31 09 00 02 01 02 26 00 01 6B 00 01 76 26 00 01 6B 00 01 77");
        PublishFields fields = new()
        {
            Topic = topic,
            QoS = MqttQoS.AtLeastOnce,
            Retain = true,
            PacketIdentifier = 3,
            MessageExpiryInterval = 90,
        };
        byte[] destination = new byte[PublishCodec.GetSizeWithSubscriptionIdentifier(fields, 268_435_455, properties, 2)];
        PublishCodec.WriteWithSubscriptionIdentifier(destination, fields, 268_435_455, properties, "hi"u8);

        // Act
        MqttPublishPacket decoded = (MqttPublishPacket)MqttNetFormatter.Decode(destination);

        // Assert
        decoded.Topic.ShouldBe("a/b");
        decoded.QualityOfServiceLevel.ShouldBe(MqttQualityOfServiceLevel.AtLeastOnce);
        decoded.Retain.ShouldBeTrue();
        decoded.PacketIdentifier.ShouldBe((ushort)3);
        decoded.MessageExpiryInterval.ShouldBe(90u);
        decoded.SubscriptionIdentifiers.ShouldBe([268_435_455u]);
        decoded.PayloadFormatIndicator.ShouldBe(MqttPayloadFormatIndicator.CharacterData);
        decoded.ContentType.ShouldBe("text");
        decoded.ResponseTopic.ShouldBe("r/1");
        decoded.CorrelationData.ShouldBe(new byte[] { 1, 2 });
        decoded.UserProperties.Select(property => (property.Name, property.ReadValueAsString()))
            .ShouldBe([("k", "v"), ("k", "w")]);
        decoded.Payload.ToArray().ShouldBe("hi"u8.ToArray());
    }

    /// <summary>
    /// Builds a valid topic name of a length: levels of seven letters.
    /// </summary>
    /// <param name="length">
    /// The topic's length in bytes, at least 1.
    /// </param>
    /// <returns>
    /// The topic as UTF-8.
    /// </returns>
    private static byte[] TopicOf(int length)
    {
        byte[] topic = new byte[length];
        for (int i = 0; i < topic.Length; i++)
        {
            topic[i] = i % 8 == 7 && i != topic.Length - 1 ? (byte)'/' : (byte)('a' + (i % 8));
        }

        return topic;
    }
}
