using MqttWire.Codec;

namespace MqttWire.Tests.Codec;

/// <summary>
/// Tests <see cref="PublishPropertiesWriter"/>, which checks, measures and writes the properties a client publishes
/// with: the bytes of each property, from MQTT 5, 3.3.2.3, and each check.
/// </summary>
public sealed class PublishPropertiesWriterTests
{
    /// <summary>
    /// The user properties the tests write, a repeated name included.
    /// </summary>
    private static readonly MqttWireUserProperty[] s_userProperties = [new("k", "v"), new("k", "w")];

    /// <summary>
    /// The faults the writer refuses, each named for <see cref="MeasureFault"/>.
    /// </summary>
    public static TheoryData<string> Faults =>
    [
        "PayloadFormat 2",
        "ContentType with U+0000",
        "ContentType with an unpaired surrogate",
        "ContentType over 65,535 bytes",
        "ContentType over 65,535 bytes in UTF-8",
        "ResponseTopic empty",
        "ResponseTopic with +",
        "ResponseTopic with #",
        "ResponseTopic with U+0000",
        "CorrelationData over 65,535 bytes",
        "user property name with U+0000",
        "user property value with an unpaired surrogate",
    ];

    /// <summary>
    /// Proves that each property is written as MQTT 5 lays it out, alone, and that what is measured is what is
    /// written.
    /// </summary>
    /// <param name="property">
    /// The property to set, named for <see cref="Build"/>.
    /// </param>
    /// <param name="expected">
    /// Its bytes: the identifier, then the value.
    /// </param>
    [Theory]
    [InlineData("PayloadFormat", "01 01")]
    [InlineData("ContentType", "03 00 04 74 65 78 74")]
    [InlineData("ContentType empty", "03 00 00")]
    [InlineData("ResponseTopic", "08 00 03 72 2F 31")]
    [InlineData("CorrelationData", "09 00 02 01 02")]
    [InlineData("UserProperties", "26 00 01 6B 00 01 76 26 00 01 6B 00 01 77")]
    [InlineData("none", "")]
    public void Write_EachProperty_WritesItsBytes(string property, string expected)
    {
        // Arrange
        byte[] destination = new byte[64];

        // Act
        long measured = PublishPropertiesWriter.Measure(Build(property));
        int written = PublishPropertiesWriter.Write(destination, Build(property));

        // Assert
        destination[..written].ShouldBe(Hex.Parse(expected));
        measured.ShouldBe(written);
    }

    /// <summary>
    /// Proves that every property set at once is written in the order Payload Format Indicator, Content Type,
    /// Response Topic, Correlation Data, user properties, and that a Content Type of <see langword="null"/> is not
    /// written while one of "" is.
    /// </summary>
    [Fact]
    public void Write_EveryProperty_WritesThemInOrder()
    {
        // Arrange
        byte[] destination = new byte[64];
        byte[] withoutContentType = new byte[64];

        // Act
        int written = PublishPropertiesWriter.Write(destination, new MqttPublishProperties
        {
            UserProperties = s_userProperties,
            CorrelationData = [1, 2],
            ResponseTopic = "r/1",
            ContentType = string.Empty,
            PayloadFormat = MqttPayloadFormat.Utf8,
        });
        int writtenWithout = PublishPropertiesWriter.Write(withoutContentType, new MqttPublishProperties
        {
            UserProperties = s_userProperties,
            CorrelationData = [1, 2],
            ResponseTopic = "r/1",
            ContentType = null,
            PayloadFormat = MqttPayloadFormat.Utf8,
        });

        // Assert
        destination[..written].ShouldBe(Hex.Parse(
            "01 01 03 00 00 08 00 03 72 2F 31 09 00 02 01 02 26 00 01 6B 00 01 76 26 00 01 6B 00 01 77"));
        withoutContentType[..writtenWithout].ShouldBe(Hex.Parse(
            "01 01 08 00 03 72 2F 31 09 00 02 01 02 26 00 01 6B 00 01 76 26 00 01 6B 00 01 77"));
    }

    /// <summary>
    /// Proves that values at the largest MQTT allows, a Correlation Data and a Content Type of 65,535 bytes, are
    /// measured and written.
    /// </summary>
    [Fact]
    public void Write_ValuesAtTheLargest_AreWritten()
    {
        // Arrange
        byte[] data = new byte[65_535];
        data.AsSpan().Fill(0x5A);
        string contentType = new('c', 65_535);
        byte[] destination = new byte[2 * (3 + 65_535)];

        // Act
        long measured = PublishPropertiesWriter.Measure(new MqttPublishProperties
        {
            CorrelationData = data,
            ContentType = contentType,
        });
        int written = PublishPropertiesWriter.Write(destination, new MqttPublishProperties
        {
            CorrelationData = data,
            ContentType = contentType,
        });

        // Assert
        measured.ShouldBe(destination.Length);
        written.ShouldBe(destination.Length);
        destination[..3].ShouldBe(Hex.Parse("03 FF FF"));
        destination[65_538..65_541].ShouldBe(Hex.Parse("09 FF FF"));
    }

    /// <summary>
    /// Proves that each value MQTT cannot carry throws an <see cref="ArgumentException"/> that names the properties,
    /// from the measure that comes before anything is written.
    /// </summary>
    /// <param name="fault">
    /// The fault, named for <see cref="MeasureFault"/>.
    /// </param>
    [Theory]
    [MemberData(nameof(Faults))]
    public void Measure_ValueMqttCannotCarry_ThrowsNamingTheProperties(string fault)
    {
        // Arrange
        Action measure = () => MeasureFault(fault);

        // Act
        ArgumentException exception = Should.Throw<ArgumentException>(measure);

        // Assert
        exception.ParamName.ShouldBe("properties");
        if (fault == "PayloadFormat 2")
        {
            exception.ShouldBeOfType<ArgumentOutOfRangeException>();
        }
    }

    /// <summary>
    /// Builds properties with one property set.
    /// </summary>
    /// <param name="property">
    /// The property to set; "none" for none.
    /// </param>
    /// <returns>
    /// The properties.
    /// </returns>
    private static MqttPublishProperties Build(string property) => property switch
    {
        "PayloadFormat" => new MqttPublishProperties { PayloadFormat = MqttPayloadFormat.Utf8 },
        "ContentType" => new MqttPublishProperties { ContentType = "text" },
        "ContentType empty" => new MqttPublishProperties { ContentType = string.Empty },
        "ResponseTopic" => new MqttPublishProperties { ResponseTopic = "r/1" },
        "CorrelationData" => new MqttPublishProperties { CorrelationData = [1, 2] },
        "UserProperties" => new MqttPublishProperties { UserProperties = s_userProperties },
        _ => default,
    };

    /// <summary>
    /// Measures properties with one fault.
    /// </summary>
    /// <param name="fault">
    /// The fault.
    /// </param>
    /// <returns>
    /// The size, which is never returned: the measure throws.
    /// </returns>
    private static long MeasureFault(string fault) => fault switch
    {
        "PayloadFormat 2" => PublishPropertiesWriter.Measure(new MqttPublishProperties { PayloadFormat = (MqttPayloadFormat)2 }),
        "ContentType with U+0000" => PublishPropertiesWriter.Measure(new MqttPublishProperties { ContentType = "a\0b" }),
        "ContentType with an unpaired surrogate" => PublishPropertiesWriter.Measure(new MqttPublishProperties { ContentType = "a\uD800" }),
        "ContentType over 65,535 bytes" => PublishPropertiesWriter.Measure(new MqttPublishProperties { ContentType = new string('c', 65_536) }),
        "ContentType over 65,535 bytes in UTF-8" => PublishPropertiesWriter.Measure(new MqttPublishProperties { ContentType = new string('é', 32_768) }),
        "ResponseTopic empty" => PublishPropertiesWriter.Measure(new MqttPublishProperties { ResponseTopic = string.Empty }),
        "ResponseTopic with +" => PublishPropertiesWriter.Measure(new MqttPublishProperties { ResponseTopic = "a/+" }),
        "ResponseTopic with #" => PublishPropertiesWriter.Measure(new MqttPublishProperties { ResponseTopic = "a/#" }),
        "ResponseTopic with U+0000" => PublishPropertiesWriter.Measure(new MqttPublishProperties { ResponseTopic = "a\0" }),
        "CorrelationData over 65,535 bytes" => PublishPropertiesWriter.Measure(new MqttPublishProperties { CorrelationData = new byte[65_536] }),
        "user property name with U+0000" => PublishPropertiesWriter.Measure(new MqttPublishProperties { UserProperties = new MqttWireUserProperty[] { new("a\0", "v") } }),
        "user property value with an unpaired surrogate" => PublishPropertiesWriter.Measure(new MqttPublishProperties { UserProperties = new MqttWireUserProperty[] { new("k", "\uDC00") } }),
        _ => throw new ArgumentOutOfRangeException(nameof(fault), fault, "No such fault."),
    };
}
