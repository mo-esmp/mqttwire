using System.Runtime.CompilerServices;
using MqttWire.Server.Internal;

namespace MqttWire.Tests.Server;

/// <summary>
/// Tests of <see cref="PendingDelivery"/>, a message the server keeps until it has been written: the QoS, the retain
/// flag and the Subscription Identifier share one word and are read back as they were given, and the identifier
/// counts in the bytes the message is sized and charged with.
/// </summary>
public sealed class PendingDeliveryTests
{
    /// <summary>
    /// Proves that every combination of QoS and retain flag is read back beside a Subscription Identifier at each
    /// length of its integer, that none of them changes another, and that the identifier counts with its property
    /// byte in <see cref="PendingDelivery.PropertyBytes"/> and <see cref="PendingDelivery.Charge"/>.
    /// </summary>
    /// <param name="qos">
    /// The QoS.
    /// </param>
    /// <param name="retain">
    /// The retain flag.
    /// </param>
    /// <param name="identifier">
    /// The Subscription Identifier; 0 for none.
    /// </param>
    /// <param name="identifierBytes">
    /// The bytes the identifier takes in a PUBLISH, its property byte included; 0 for none.
    /// </param>
    [Theory]
    [InlineData(MqttQoS.AtMostOnce, false, 0u, 0)]
    [InlineData(MqttQoS.ExactlyOnce, true, 0u, 0)]
    [InlineData(MqttQoS.AtLeastOnce, true, 1u, 2)]
    [InlineData(MqttQoS.ExactlyOnce, false, 127u, 2)]
    [InlineData(MqttQoS.ExactlyOnce, true, 128u, 3)]
    [InlineData(MqttQoS.AtMostOnce, true, 16_383u, 3)]
    [InlineData(MqttQoS.AtLeastOnce, false, 16_384u, 4)]
    [InlineData(MqttQoS.AtMostOnce, false, 2_097_151u, 4)]
    [InlineData(MqttQoS.AtLeastOnce, true, 2_097_152u, 5)]
    [InlineData(MqttQoS.AtMostOnce, false, 268_435_455u, 5)]
    [InlineData(MqttQoS.ExactlyOnce, true, 268_435_455u, 5)]
    public void Constructor_QoSRetainAndSubscriptionIdentifier_AreReadBackAndTheIdentifierIsCounted(MqttQoS qos,
        bool retain, uint identifier, int identifierBytes)
    {
        // Arrange
        byte[] payload = new byte[10];

        // Act
        PendingDelivery delivery = new(ServerHarness.Topic, payload, qos, retain, expiresAtSecond: uint.MaxValue,
            ServerPackets.EveryProperty, identifier);

        // Assert: the topic is 3 bytes and the properties 27.
        delivery.QoS.ShouldBe(qos);
        delivery.Retain.ShouldBe(retain);
        delivery.SubscriptionIdentifier.ShouldBe(identifier);
        delivery.ExpiresAtSecond.ShouldBe(uint.MaxValue);
        delivery.PropertyBytes.ShouldBe(27 + identifierBytes);
        delivery.Charge.ShouldBe(3 + 10 + 27 + identifierBytes);
    }

    /// <summary>
    /// Proves that a message is no larger for its Subscription Identifier: a waiting message is 40 bytes.
    /// </summary>
    [Fact]
    public void Size_WithTheSubscriptionIdentifier_Is40Bytes()
    {
        // Arrange
        int size;

        // Act
        size = Unsafe.SizeOf<PendingDelivery>();

        // Assert
        size.ShouldBe(40);
    }
}
