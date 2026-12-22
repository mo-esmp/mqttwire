using System.Runtime.CompilerServices;
using MqttWire.Server;

namespace MqttWire.Tests.Server;

/// <summary>
/// Tests of what a store for retained messages is handed and hands back (design 5.1): <see cref="MqttRetainedRecord"/>,
/// <see cref="MqttRetainedChange"/>, and the option that sets a store.
/// </summary>
public sealed class RetainedRecordTests
{
    /// <summary>
    /// The topic of the tests.
    /// </summary>
    private static readonly MqttTopic s_topic = MqttTopic.Create("state/1");

    /// <summary>
    /// The records that cannot be made, one per row, named for <see cref="MakeFault"/>.
    /// </summary>
    public static TheoryData<string, string> Faults => new()
    {
        { "default topic", "topic" },
        { "QoS 3", "qos" },
        { "empty payload", "payload" },
    };

    /// <summary>
    /// Proves that a record without a topic, with a QoS that is not 0, 1 or 2, or with no payload, which is the
    /// removal of a message and not a message, is refused with an exception that names the argument.
    /// </summary>
    /// <param name="fault">
    /// The fault, named for <see cref="MakeFault"/>.
    /// </param>
    /// <param name="parameter">
    /// The name of the argument the exception names.
    /// </param>
    [Theory]
    [MemberData(nameof(Faults))]
    public void Constructor_DefaultTopicBadQoSOrEmptyPayload_Throws(string fault, string parameter)
    {
        // Arrange
        Action make = () => MakeFault(fault);

        // Act
        Exception? exception = Record.Exception(make);

        // Assert
        exception.ShouldBeAssignableTo<ArgumentException>()!.ParamName.ShouldBe(parameter);
    }

    /// <summary>
    /// Proves that a record keeps every part it was made with, and the moment its lifetime ends as UTC, whatever
    /// offset it was given with.
    /// </summary>
    [Fact]
    public void Constructor_ExpiresAtWithAnOffset_KeepsTheMoment()
    {
        // Arrange
        DateTimeOffset expiresAt = new(2026, 12, 21, 12, 0, 0, TimeSpan.FromHours(2));
        MqttMessageProperties properties = MqttMessageProperties.Create(new MqttPublishProperties { ContentType = "t" });
        byte[] payload = [1, 2, 3];

        // Act
        MqttRetainedRecord record = new(s_topic, payload, MqttQoS.ExactlyOnce, expiresAt, properties);

        // Assert
        record.Topic.ShouldBe(s_topic);
        record.Payload.ToArray().ShouldBe(payload);
        record.QoS.ShouldBe(MqttQoS.ExactlyOnce);
        record.Properties.GetContentType().ShouldBe("t");
        record.ExpiresAt.ShouldBe(expiresAt);
        record.ExpiresAt!.Value.Offset.ShouldBe(TimeSpan.Zero);
        record.ExpiresAt.Value.UtcDateTime.ShouldBe(new DateTime(2026, 12, 21, 10, 0, 0, DateTimeKind.Utc));
    }

    /// <summary>
    /// Proves that a record that does not expire has no end of its lifetime.
    /// </summary>
    [Fact]
    public void Constructor_NoExpiresAt_HasNone()
    {
        // Arrange
        byte[] payload = [1];

        // Act
        MqttRetainedRecord record = new(s_topic, payload, MqttQoS.AtMostOnce);

        // Assert
        record.ExpiresAt.ShouldBeNull();
        record.Properties.IsEmpty.ShouldBeTrue();
    }

    /// <summary>
    /// Proves that the change of a message names its topic and holds the record.
    /// </summary>
    [Fact]
    public void Change_OfARecord_HasItsTopicAndTheRecord()
    {
        // Arrange
        MqttRetainedRecord record = new(s_topic, new byte[] { 7 }, MqttQoS.AtLeastOnce);

        // Act
        MqttRetainedChange change = new(record);

        // Assert
        change.Topic.ShouldBe(s_topic);
        change.Record.ShouldNotBeNull();
        change.Record.Value.Payload.ToArray().ShouldBe([7]);
        change.Record.Value.QoS.ShouldBe(MqttQoS.AtLeastOnce);
    }

    /// <summary>
    /// Proves that the change of a removal names the topic and holds no record.
    /// </summary>
    [Fact]
    public void Change_OfARemoval_HasTheTopicAndNoRecord()
    {
        // Arrange
        MqttTopic topic = s_topic;

        // Act
        MqttRetainedChange change = new(topic);

        // Assert
        change.Topic.ShouldBe(s_topic);
        change.Record.ShouldBeNull();
    }

    /// <summary>
    /// Proves that a change cannot be made for no topic, as the removal of the default topic or with the default
    /// record.
    /// </summary>
    [Fact]
    public void Change_RemovalOfTheDefaultTopic_Throws()
    {
        // Arrange
        Action removal = () => _ = new MqttRetainedChange(default(MqttTopic));
        Action record = () => _ = new MqttRetainedChange(default(MqttRetainedRecord));

        // Act
        Exception? removalException = Record.Exception(removal);
        Exception? recordException = Record.Exception(record);

        // Assert
        removalException.ShouldBeAssignableTo<ArgumentException>()!.ParamName.ShouldBe("removed");
        recordException.ShouldBeAssignableTo<ArgumentException>()!.ParamName.ShouldBe("record");
    }

    /// <summary>
    /// Proves that a router has no store unless one is set.
    /// </summary>
    [Fact]
    public void Options_RetainedMessageStore_IsNullByDefault()
    {
        // Arrange
        MqttTopicRouterOptions options = new();

        // Act
        IMqttRetainedMessageStore? store = options.RetainedMessageStore;

        // Assert
        store.ShouldBeNull();
    }

    /// <summary>
    /// Proves that a change takes 64 bytes, as the plan counts a round of 256 of them: one record, and no second
    /// topic beside it.
    /// </summary>
    [Fact]
    public void MqttRetainedChange_Is64Bytes()
    {
        // Arrange
        int expected = 64;

        // Act
        int size = Unsafe.SizeOf<MqttRetainedChange>();

        // Assert
        size.ShouldBe(expected);
    }

    /// <summary>
    /// Makes a record with one fault.
    /// </summary>
    /// <param name="fault">
    /// The fault.
    /// </param>
    /// <returns>
    /// The record, which is never returned: the constructor throws.
    /// </returns>
    private static MqttRetainedRecord MakeFault(string fault) => fault switch
    {
        "default topic" => new MqttRetainedRecord(default, new byte[] { 1 }, MqttQoS.AtMostOnce),
        "QoS 3" => new MqttRetainedRecord(s_topic, new byte[] { 1 }, (MqttQoS)3),
        "empty payload" => new MqttRetainedRecord(s_topic, ReadOnlyMemory<byte>.Empty, MqttQoS.AtMostOnce),
        _ => throw new ArgumentOutOfRangeException(nameof(fault), fault, "No such fault."),
    };
}
