using Microsoft.Extensions.Options;
using MqttWire.Server;
using MqttWire.Server.Internal;

namespace MqttWire.Tests.Server;

/// <summary>
/// Tests of <see cref="MqttWireServerOptionsValidator"/>, of the default options and of the fixed limits of
/// <see cref="ServerLimits"/>.
/// </summary>
public sealed class OptionsTests
{
    /// <summary>
    /// Proves that the default options are valid.
    /// </summary>
    [Fact]
    public void Validate_Defaults_Succeeds()
    {
        // Arrange
        MqttWireServerOptions options = new();

        // Act
        ValidateOptionsResult result = Validate(options);

        // Assert
        result.Succeeded.ShouldBeTrue();
        options.MaxQoS.ShouldBe(MqttQoS.ExactlyOnce);
        options.MaxPublishPayloadBytes.ShouldBe(65_536);
        options.MaxOutgoingMessages.ShouldBe(1_000);
        options.MaxOutgoingBytes.ShouldBe(1_048_576);
        options.MaxConnections.ShouldBeNull();
        options.MaxTotalOutgoingBytes.ShouldBeNull();
        options.SubscriptionIdentifiers.ShouldBeFalse();
    }

    /// <summary>
    /// Proves that the options are valid with subscription identifiers turned on: the option has no bound to break.
    /// </summary>
    [Fact]
    public void Validate_SubscriptionIdentifiersOn_Succeeds()
    {
        // Arrange
        MqttWireServerOptions options = new() { SubscriptionIdentifiers = true };

        // Act
        ValidateOptionsResult result = Validate(options);

        // Assert
        result.Succeeded.ShouldBeTrue();
        options.SubscriptionIdentifiers.ShouldBeTrue();
    }

    /// <summary>
    /// Proves that every fixed limit and deadline of <see cref="ServerLimits"/> has the value design 6.6 gives it.
    /// </summary>
    [Fact]
    public void Limits_EachConstant_HasTheValueOfTheDesign()
    {
        // Arrange
        // Act
        TimeSpan[] deadlines =
        [
            ServerLimits.SweepInterval, ServerLimits.ConnectDeadline, ServerLimits.AuthenticationDeadline,
            ServerLimits.PartialPacketDeadline, ServerLimits.WriteDeadline, ServerLimits.AcknowledgementDeadline,
            ServerLimits.CloseDeadline,
        ];
        int[] limits =
        [
            ServerLimits.MaxKeepAliveSeconds, ServerLimits.ReceiveMaximum, ServerLimits.MaxWaitingControlPackets,
            ServerLimits.MaxControlPacketBytes, ServerLimits.MaxEncodingBufferBytes, ServerLimits.CopyThresholdBytes,
            ServerLimits.FirstReadBufferBytes, ServerLimits.PublishOverheadBytes, ServerLimits.SkipFactor,
            ServerLimits.MinClientMaximumPacketSize, ServerLimits.MaxReasonStringBytes,
            ServerLimits.MaxConnAckUserPropertyBytes, ServerLimits.MaxClientIdBytes, ServerLimits.MaxTopicBytes,
            ServerLimits.MaxPooledObjects, ServerLimits.MaxPooledQueueCapacity,
        ];

        // Assert
        deadlines.ShouldBe(
        [
            TimeSpan.FromSeconds(2), TimeSpan.FromSeconds(10), TimeSpan.FromSeconds(10), TimeSpan.FromSeconds(10),
            TimeSpan.FromSeconds(15), TimeSpan.FromSeconds(30), TimeSpan.FromSeconds(2),
        ]);
        limits.ShouldBe([60, 256, 1_024, 16_384, 65_536, 16_384, 4_096, 5_120, 16, 4_096, 256, 1_024, 256, 65_526, 1_024, 64]);
        (ServerLimits.KeepAliveFactorNumerator, ServerLimits.KeepAliveFactorDenominator).ShouldBe((3, 2));
    }

    /// <summary>
    /// Proves that a maximum quality of service of at most once is refused, and the message names the option.
    /// </summary>
    [Fact]
    public void Validate_MaxQoSAtMostOnce_Fails()
    {
        // Arrange
        MqttWireServerOptions options = new() { MaxQoS = MqttQoS.AtMostOnce };

        // Act
        ValidateOptionsResult result = Validate(options);

        // Assert
        result.Failed.ShouldBeTrue();
        result.Failures.ShouldHaveSingleItem().ShouldContain("MaxQoS");
    }

    /// <summary>
    /// Proves that a maximum quality of service outside the enumeration is refused.
    /// </summary>
    [Fact]
    public void Validate_MaxQoSOutOfRange_Fails()
    {
        // Arrange
        MqttWireServerOptions options = new() { MaxQoS = (MqttQoS)3 };

        // Act
        ValidateOptionsResult result = Validate(options);

        // Assert
        result.Failed.ShouldBeTrue();
        result.Failures.ShouldHaveSingleItem().ShouldContain("MaxQoS");
    }

    /// <summary>
    /// Proves that a payload limit below 1 or above 16 MiB is refused.
    /// </summary>
    /// <param name="value">The payload limit to check.</param>
    [Theory]
    [InlineData(0)]
    [InlineData(16_777_217)]
    public void Validate_MaxPublishPayloadBytesOutOfRange_Fails(int value)
    {
        // Arrange
        MqttWireServerOptions options = new() { MaxPublishPayloadBytes = value };

        // Act
        ValidateOptionsResult result = Validate(options);

        // Assert
        result.Failed.ShouldBeTrue();
        result.Failures.ShouldHaveSingleItem().ShouldContain("MaxPublishPayloadBytes");
    }

    /// <summary>
    /// Proves that a session cap that is negative, not whole seconds, or over 4,294,967,295 seconds is refused.
    /// </summary>
    /// <param name="ticks">
    /// The cap, in ticks.
    /// </param>
    [Theory]
    [InlineData(-10_000_000L)]
    [InlineData(15_000_000L)]
    [InlineData((uint.MaxValue + 1L) * 10_000_000L)]
    public void Validate_MaxSessionExpiryIntervalOutOfRange_Fails(long ticks)
    {
        // Arrange
        MqttWireServerOptions options = new() { MaxSessionExpiryInterval = TimeSpan.FromTicks(ticks) };

        // Act
        ValidateOptionsResult result = Validate(options);

        // Assert
        result.Failed.ShouldBeTrue();
        result.Failures.ShouldHaveSingleItem().ShouldContain("MaxSessionExpiryInterval");
    }

    /// <summary>
    /// Proves that a session cap of whole seconds up to 4,294,967,295 seconds is accepted.
    /// </summary>
    [Fact]
    public void Validate_MaxSessionExpiryIntervalLargest_Succeeds()
    {
        // Arrange
        MqttWireServerOptions options = new() { MaxSessionExpiryInterval = TimeSpan.FromSeconds(uint.MaxValue) };

        // Act
        ValidateOptionsResult result = Validate(options);

        // Assert
        result.Succeeded.ShouldBeTrue();
    }

    /// <summary>
    /// Proves that a queue limit of zero messages is refused.
    /// </summary>
    [Fact]
    public void Validate_MaxOutgoingMessagesZero_Fails()
    {
        // Arrange
        MqttWireServerOptions options = new() { MaxOutgoingMessages = 0 };

        // Act
        ValidateOptionsResult result = Validate(options);

        // Assert
        result.Failed.ShouldBeTrue();
        result.Failures.ShouldHaveSingleItem().ShouldContain("MaxOutgoingMessages");
    }

    /// <summary>
    /// Proves that a queue byte limit below 64 KiB is refused, and 64 KiB itself is accepted.
    /// </summary>
    [Fact]
    public void Validate_MaxOutgoingBytesBelow64KiB_Fails()
    {
        // Arrange
        MqttWireServerOptions tooSmall = new() { MaxOutgoingBytes = 65_535 };
        MqttWireServerOptions smallest = new() { MaxOutgoingBytes = 65_536 };

        // Act
        ValidateOptionsResult failed = Validate(tooSmall);
        ValidateOptionsResult succeeded = Validate(smallest);

        // Assert
        failed.Failed.ShouldBeTrue();
        failed.Failures.ShouldHaveSingleItem().ShouldContain("MaxOutgoingBytes");
        succeeded.Succeeded.ShouldBeTrue();
    }

    /// <summary>
    /// Proves that a connection limit below 1 is refused, and 1 itself is accepted.
    /// </summary>
    [Fact]
    public void Validate_MaxConnectionsZero_Fails()
    {
        // Arrange
        MqttWireServerOptions zero = new() { MaxConnections = 0 };
        MqttWireServerOptions one = new() { MaxConnections = 1 };

        // Act
        ValidateOptionsResult failed = Validate(zero);
        ValidateOptionsResult succeeded = Validate(one);

        // Assert
        failed.Failed.ShouldBeTrue();
        failed.Failures.ShouldHaveSingleItem().ShouldContain("MaxConnections");
        succeeded.Succeeded.ShouldBeTrue();
    }

    /// <summary>
    /// Proves that a limit on the bytes of all connections below the limit of one connection is refused, so that a
    /// message one connection may hold always fits the total, and the limit of one connection itself is accepted.
    /// </summary>
    [Fact]
    public void Validate_MaxTotalOutgoingBytesBelowMaxOutgoingBytes_Fails()
    {
        // Arrange
        MqttWireServerOptions below = new() { MaxOutgoingBytes = 65_536, MaxTotalOutgoingBytes = 65_535 };
        MqttWireServerOptions equal = new() { MaxOutgoingBytes = 65_536, MaxTotalOutgoingBytes = 65_536 };

        // Act
        ValidateOptionsResult failed = Validate(below);
        ValidateOptionsResult succeeded = Validate(equal);

        // Assert
        failed.Failed.ShouldBeTrue();
        failed.Failures.ShouldHaveSingleItem().ShouldContain("MaxTotalOutgoingBytes");
        succeeded.Succeeded.ShouldBeTrue();
    }

    /// <summary>
    /// Proves that two invalid values are both reported in one result.
    /// </summary>
    [Fact]
    public void Validate_TwoInvalidValues_ReportsBoth()
    {
        // Arrange
        MqttWireServerOptions options = new() { MaxOutgoingMessages = 0, MaxPublishPayloadBytes = 0 };

        // Act
        ValidateOptionsResult result = Validate(options);

        // Assert
        result.Failed.ShouldBeTrue();
        result.Failures.Count().ShouldBe(2);
    }

    /// <summary>
    /// Runs the validator on the options.
    /// </summary>
    /// <param name="options">The options to check.</param>
    /// <returns>The result of the validation.</returns>
    private static ValidateOptionsResult Validate(MqttWireServerOptions options) =>
        new MqttWireServerOptionsValidator().Validate(null, options);
}
