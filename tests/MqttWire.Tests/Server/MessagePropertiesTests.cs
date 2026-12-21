using System.Text;
using MqttWire.Codec;
using MqttWire.Server;
using MqttWire.Tests.Codec;

namespace MqttWire.Tests.Server;

/// <summary>
/// Tests of <see cref="MqttMessageProperties"/>, the properties a host sends on (design 5): what <c>Create</c> and
/// <c>CopyFrom</c> hold reads back, the value for none is the default one, and a value is shared unchanged.
/// </summary>
public sealed class MessagePropertiesTests
{
    /// <summary>
    /// The user properties the tests create, a repeated name included.
    /// </summary>
    private static readonly MqttWireUserProperty[] s_userProperties = [new("k", "v"), new("k", "w")];

    /// <summary>
    /// The values that cannot be created, one per row, named for <see cref="CreateFault"/>.
    /// </summary>
    public static TheoryData<string> Faults =>
    [
        "PayloadFormat 2",
        "ContentType with U+0000",
        "ResponseTopic with +",
        "ResponseTopic empty",
        "CorrelationData over 65,535 bytes",
        "user property value with an unpaired surrogate",
    ];

    /// <summary>
    /// Proves that the properties <c>Create</c> is given read back from the value, in the order they were given,
    /// a repeated user property name included, and that their bytes are those MQTT 5 lays out.
    /// </summary>
    [Fact]
    public void Create_EveryProperty_ReadsBack()
    {
        // Arrange
        MqttPublishProperties properties = new()
        {
            PayloadFormat = MqttPayloadFormat.Utf8,
            ContentType = "text",
            ResponseTopic = "r/1",
            CorrelationData = [1, 2],
            UserProperties = s_userProperties,
        };

        // Act
        MqttMessageProperties created = MqttMessageProperties.Create(properties);

        // Assert
        created.IsEmpty.ShouldBeFalse();
        created.Length.ShouldBe(27 + 7);
        created.Span.ToArray().ShouldBe([.. ServerPackets.EveryPropertyBytes, .. Hex.Parse("26 00 01 6B 00 01 77")]);
        Describe(created).ShouldBe("Utf8|text|text|r/1|r/1|0102|k=v,k=w");
    }

    /// <summary>
    /// Proves that <c>CopyFrom</c> copies the properties of a publish a client sent, in their order, and leaves out
    /// those that are never sent on: the Message Expiry Interval, the Subscription Identifier and the Topic Alias.
    /// The copy does not depend on the packet it was read from.
    /// </summary>
    [Fact]
    public void CopyFrom_PublishWithEveryProperty_ReadsBackWithoutThoseNotSentOn()
    {
        // Arrange: the five properties sent on, with the three that are not between them.
        byte[] properties =
        [
            0x02, 0x00, 0x00, 0x00, 0x3C, 0x01, 0x01, 0x03, 0x00, 0x04, 0x74, 0x65, 0x78, 0x74, 0x0B, 0x05,
            0x08, 0x00, 0x03, 0x72, 0x2F, 0x31, 0x23, 0x00, 0x01, 0x09, 0x00, 0x02, 0x01, 0x02,
            0x26, 0x00, 0x01, 0x6B, 0x00, 0x01, 0x76,
        ];
        byte[] packet = ServerPackets.BuildPublish(MqttQoS.AtMostOnce, "a/b"u8, packetIdentifier: 0, properties,
            "hi"u8);

        // Act
        MqttMessageProperties copied = CopyFrom(packet);
        Array.Clear(packet);

        // Assert
        copied.Span.ToArray().ShouldBe(ServerPackets.EveryPropertyBytes);
        Describe(copied).ShouldBe("Utf8|text|text|r/1|r/1|0102|k=v");
    }

    /// <summary>
    /// Proves that nothing set, and a publish without properties or with only those that are not sent on, give the
    /// default value: empty, of length 0, reading nothing.
    /// </summary>
    [Fact]
    public void CreateAndCopyFrom_NoPropertiesToSendOn_GiveTheDefaultValue()
    {
        // Arrange
        byte[] plain = ServerPackets.BuildPublish(MqttQoS.AtMostOnce, "a/b"u8, 0, properties: [], "hi"u8);
        byte[] notSentOn = ServerPackets.BuildPublish(MqttQoS.AtMostOnce, "a/b"u8, 0,
            properties: [0x02, 0x00, 0x00, 0x00, 0x3C, 0x0B, 0x05, 0x23, 0x00, 0x01], "hi"u8);

        // Act
        MqttMessageProperties[] values =
        [
            MqttMessageProperties.Create(default),
            MqttMessageProperties.Create(new MqttPublishProperties { UserProperties = [], CorrelationData = [] }),
            CopyFrom(plain),
            CopyFrom(notSentOn),
            default,
        ];

        // Assert
        for (int i = 0; i < values.Length; i++)
        {
            values[i].IsEmpty.ShouldBeTrue($"value {i}");
            values[i].Length.ShouldBe(0, $"value {i}");
            values[i].Span.IsEmpty.ShouldBeTrue($"value {i}");
            Describe(values[i]).ShouldBe("Unspecified||null||null||", $"value {i}");
        }
    }

    /// <summary>
    /// Proves that a value MQTT cannot carry is refused by <c>Create</c> with an exception that names the
    /// properties.
    /// </summary>
    /// <param name="fault">
    /// The fault, named for <see cref="CreateFault"/>.
    /// </param>
    [Theory]
    [MemberData(nameof(Faults))]
    public void Create_ValueMqttCannotCarry_ThrowsNamingTheProperties(string fault)
    {
        // Arrange
        Action create = () => CreateFault(fault);

        // Act
        Exception? exception = Record.Exception(create);

        // Assert
        exception.ShouldBeAssignableTo<ArgumentException>()!.ParamName.ShouldBe("properties");
    }

    /// <summary>
    /// Proves that one value read by several threads at once reads the same in every one of them, and the same as
    /// before: nothing in it changes when it is read.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Properties_ReadByManyThreads_ReadTheSameUnchanged()
    {
        // Arrange
        MqttMessageProperties shared = MqttMessageProperties.Create(new MqttPublishProperties
        {
            PayloadFormat = MqttPayloadFormat.Utf8,
            ContentType = "text",
            ResponseTopic = "r/1",
            CorrelationData = [1, 2],
            UserProperties = s_userProperties,
        });
        string expected = Describe(shared);
        byte[] bytes = shared.Span.ToArray();
        Task<bool>[] readers = new Task<bool>[8];

        // Act
        for (int i = 0; i < readers.Length; i++)
        {
            readers[i] = Task.Run(() =>
            {
                bool same = true;
                for (int j = 0; j < 1_000; j++)
                {
                    same &= string.Equals(Describe(shared), expected, StringComparison.Ordinal);
                }

                return same;
            });
        }

        bool[] results = await Task.WhenAll(readers).Within("the readers");

        // Assert
        results.ShouldAllBe(static same => same);
        shared.Span.ToArray().ShouldBe(bytes);
        Describe(shared).ShouldBe(expected);
    }

    /// <summary>
    /// Proves that the bytes of a value made by <c>Create</c> are its own, and that they decode to a value that
    /// holds the same bytes and reads the same: what a store writes is what a router gets back.
    /// </summary>
    [Fact]
    public void Encoded_ValueFromCreate_IsItsBytesAndDecodesToTheSame()
    {
        // Arrange
        MqttMessageProperties created = MqttMessageProperties.Create(new MqttPublishProperties
        {
            PayloadFormat = MqttPayloadFormat.Utf8,
            ContentType = "text",
            ResponseTopic = "r/1",
            CorrelationData = [1, 2],
            UserProperties = s_userProperties,
        });

        // Act
        ReadOnlyMemory<byte> encoded = created.Encoded;
        bool decodedOk = MqttMessageProperties.TryDecode(encoded.Span, out MqttMessageProperties decoded);

        // Assert
        encoded.ToArray().ShouldBe(created.Span.ToArray());
        decodedOk.ShouldBeTrue();
        decoded.Encoded.ToArray().ShouldBe(encoded.ToArray());
        Describe(decoded).ShouldBe("Utf8|text|text|r/1|r/1|0102|k=v,k=w");
    }

    /// <summary>
    /// Proves that the default value encodes to no bytes, and that no bytes decode to the default value.
    /// </summary>
    [Fact]
    public void Encoded_DefaultValue_IsEmptyAndDecodesToTheDefault()
    {
        // Arrange
        MqttMessageProperties none = default;

        // Act
        bool decodedOk = MqttMessageProperties.TryDecode(none.Encoded.Span, out MqttMessageProperties decoded);

        // Assert
        none.Encoded.IsEmpty.ShouldBeTrue();
        decodedOk.ShouldBeTrue();
        decoded.IsEmpty.ShouldBeTrue();
    }

    /// <summary>
    /// Proves that bytes a message's properties cannot be are refused, and leave the default value: a value cut
    /// short, an unknown property, a once-only property twice, each property that is never kept with a message, a
    /// property of a will, and a Response Topic with a wildcard.
    /// </summary>
    /// <param name="hex">
    /// The bytes as hex.
    /// </param>
    [Theory]
    [InlineData("03 00 04 74")]
    [InlineData("7F 00")]
    [InlineData("03 00 01 61 03 00 01 62")]
    [InlineData("02 00 00 00 3C")]
    [InlineData("0B 05")]
    [InlineData("23 00 01")]
    [InlineData("18 00 00 00 01")]
    [InlineData("08 00 03 61 2F 2B")]
    public void TryDecode_BytesItRefuses_IsFalse(string hex)
    {
        // Arrange
        byte[] bytes = Hex.Parse(hex);

        // Act
        bool decodedOk = MqttMessageProperties.TryDecode(bytes, out MqttMessageProperties properties);

        // Assert
        decodedOk.ShouldBeFalse();
        properties.IsEmpty.ShouldBeTrue();
    }

    /// <summary>
    /// Proves that a decoded value keeps the bytes it read: a store that reuses its buffer does not change it.
    /// </summary>
    [Fact]
    public void TryDecode_BufferChangedAfterwards_KeepsWhatItRead()
    {
        // Arrange
        byte[] buffer = Hex.Parse("03 00 04 74 65 78 74");
        MqttMessageProperties.TryDecode(buffer, out MqttMessageProperties decoded).ShouldBeTrue();

        // Act
        buffer.AsSpan(3).Fill((byte)'x');

        // Assert
        decoded.GetContentType().ShouldBe("text");
    }

    /// <summary>
    /// Copies the properties of a PUBLISH, decoded as the server hands it to a host.
    /// </summary>
    /// <param name="packet">
    /// The whole packet.
    /// </param>
    /// <returns>
    /// The copy.
    /// </returns>
    private static MqttMessageProperties CopyFrom(byte[] packet)
    {
        PublishCodec.TryDecode(packet, PacketSource.Server, out PublishPacket decoded).ShouldBe(MqttReasonCode.Success);
        MqttPublish publish = new(decoded.Topic, decoded.Payload, decoded.QoS, decoded.Retain, decoded.Properties);
        return MqttMessageProperties.CopyFrom(publish);
    }

    /// <summary>
    /// Reads every property of a value through its public readers into one line: the payload format, the content
    /// type as bytes and as a string, the response topic as bytes and as a string, the correlation data in hex and
    /// the user properties in order.
    /// </summary>
    /// <param name="properties">
    /// The value.
    /// </param>
    /// <returns>
    /// The line, with "null" for a string reader that returned <see langword="null"/>.
    /// </returns>
    private static string Describe(MqttMessageProperties properties)
    {
        StringBuilder text = new();
        text.Append(properties.PayloadFormat.ToString()).Append('|')
            .Append(Encoding.UTF8.GetString(properties.ContentType)).Append('|')
            .Append(properties.GetContentType() ?? "null").Append('|')
            .Append(Encoding.UTF8.GetString(properties.ResponseTopic)).Append('|')
            .Append(properties.GetResponseTopic() ?? "null").Append('|')
            .Append(Convert.ToHexString(properties.CorrelationData)).Append('|');
        string separator = string.Empty;
        foreach (MqttUtf8UserProperty property in properties.UserProperties)
        {
            text.Append(separator).Append(property.GetName()).Append('=').Append(property.GetValue());
            separator = ",";
        }

        return text.ToString();
    }

    /// <summary>
    /// Creates a value with one fault.
    /// </summary>
    /// <param name="fault">
    /// The fault.
    /// </param>
    /// <returns>
    /// The value, which is never returned: <c>Create</c> throws.
    /// </returns>
    private static MqttMessageProperties CreateFault(string fault) => fault switch
    {
        "PayloadFormat 2" => MqttMessageProperties.Create(new MqttPublishProperties { PayloadFormat = (MqttPayloadFormat)2 }),
        "ContentType with U+0000" => MqttMessageProperties.Create(new MqttPublishProperties { ContentType = "a\0b" }),
        "ResponseTopic with +" => MqttMessageProperties.Create(new MqttPublishProperties { ResponseTopic = "a/+" }),
        "ResponseTopic empty" => MqttMessageProperties.Create(new MqttPublishProperties { ResponseTopic = string.Empty }),
        "CorrelationData over 65,535 bytes" => MqttMessageProperties.Create(new MqttPublishProperties { CorrelationData = new byte[65_536] }),
        "user property value with an unpaired surrogate" => MqttMessageProperties.Create(new MqttPublishProperties { UserProperties = new MqttWireUserProperty[] { new("k", "\uDC00") } }),
        _ => throw new ArgumentOutOfRangeException(nameof(fault), fault, "No such fault."),
    };
}
