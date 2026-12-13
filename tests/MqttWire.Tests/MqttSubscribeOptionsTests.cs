using System.Runtime.CompilerServices;

namespace MqttWire.Tests;

/// <summary>
/// Tests of <see cref="MqttSubscribeOptions"/>, what a client asked for one filter of a SUBSCRIBE.
/// </summary>
public sealed class MqttSubscribeOptionsTests
{
    /// <summary>
    /// Proves that every combination of a QoS, No Local, Retain As Published and a Retain Handling reads back as it
    /// was given.
    /// </summary>
    [Fact]
    public void Constructor_EveryCombination_ReadsBack()
    {
        // Arrange
        MqttQoS[] levels = [MqttQoS.AtMostOnce, MqttQoS.AtLeastOnce, MqttQoS.ExactlyOnce];
        MqttRetainHandling[] handlings =
            [MqttRetainHandling.SendOnSubscribe, MqttRetainHandling.SendIfNew, MqttRetainHandling.DoNotSend];
        bool[] flags = [false, true];

        foreach (MqttQoS qos in levels)
        {
            foreach (bool noLocal in flags)
            {
                foreach (bool retainAsPublished in flags)
                {
                    foreach (MqttRetainHandling retainHandling in handlings)
                    {
                        // Act
                        MqttSubscribeOptions options = new(qos, noLocal, retainAsPublished, retainHandling);

                        // Assert
                        options.QoS.ShouldBe(qos);
                        options.NoLocal.ShouldBe(noLocal);
                        options.RetainAsPublished.ShouldBe(retainAsPublished);
                        options.RetainHandling.ShouldBe(retainHandling);
                    }
                }
            }
        }
    }

    /// <summary>
    /// Proves that the default value is a plain subscription: QoS 0, no option, and retained messages sent at the
    /// subscribe.
    /// </summary>
    [Fact]
    public void Default_Value_IsQoS0WithNoOption()
    {
        // Arrange
        MqttSubscribeOptions options = default;

        // Act
        MqttSubscribeOptions plain = new(MqttQoS.AtMostOnce);

        // Assert
        options.QoS.ShouldBe(MqttQoS.AtMostOnce);
        options.NoLocal.ShouldBeFalse();
        options.RetainAsPublished.ShouldBeFalse();
        options.RetainHandling.ShouldBe(MqttRetainHandling.SendOnSubscribe);
        plain.QoS.ShouldBe(options.QoS);
        plain.NoLocal.ShouldBe(options.NoLocal);
        plain.RetainAsPublished.ShouldBe(options.RetainAsPublished);
        plain.RetainHandling.ShouldBe(options.RetainHandling);
    }

    /// <summary>
    /// Proves that <see cref="MqttSubscribeOptions.WithQoS"/> changes the QoS and keeps every other option.
    /// </summary>
    [Fact]
    public void WithQoS_AnotherQoS_KeepsTheOptions()
    {
        // Arrange
        MqttSubscribeOptions asked = new(MqttQoS.ExactlyOnce, noLocal: true, retainAsPublished: true,
            MqttRetainHandling.DoNotSend, subscriptionIdentifier: 268_435_455);

        // Act
        MqttSubscribeOptions granted = asked.WithQoS(MqttQoS.AtMostOnce);

        // Assert
        granted.QoS.ShouldBe(MqttQoS.AtMostOnce);
        granted.NoLocal.ShouldBeTrue();
        granted.RetainAsPublished.ShouldBeTrue();
        granted.RetainHandling.ShouldBe(MqttRetainHandling.DoNotSend);
        granted.SubscriptionIdentifier.ShouldBe(268_435_455u);
        asked.QoS.ShouldBe(MqttQoS.ExactlyOnce);
    }

    /// <summary>
    /// Proves that a Subscription Identifier reads back as it was given beside every other option, that 0 and a
    /// subscription made without one both mean none, and that the largest identifier MQTT can carry is taken.
    /// </summary>
    /// <param name="identifier">
    /// The Subscription Identifier.
    /// </param>
    [Theory]
    [InlineData(0u)]
    [InlineData(1u)]
    [InlineData(127u)]
    [InlineData(128u)]
    [InlineData(268_435_455u)]
    public void Constructor_SubscriptionIdentifier_ReadsBackBesideTheOptions(uint identifier)
    {
        // Arrange
        MqttSubscribeOptions without = new(MqttQoS.AtLeastOnce);

        // Act
        MqttSubscribeOptions options = new(MqttQoS.AtLeastOnce, noLocal: true, retainAsPublished: false,
            MqttRetainHandling.SendIfNew, identifier);

        // Assert
        options.SubscriptionIdentifier.ShouldBe(identifier);
        options.QoS.ShouldBe(MqttQoS.AtLeastOnce);
        options.NoLocal.ShouldBeTrue();
        options.RetainAsPublished.ShouldBeFalse();
        options.RetainHandling.ShouldBe(MqttRetainHandling.SendIfNew);
        without.SubscriptionIdentifier.ShouldBe(0u);
        default(MqttSubscribeOptions).SubscriptionIdentifier.ShouldBe(0u);
    }

    /// <summary>
    /// Proves that a Subscription Identifier above 268,435,455, which a variable byte integer cannot hold, is the
    /// caller's bug and throws.
    /// </summary>
    /// <param name="identifier">
    /// The Subscription Identifier.
    /// </param>
    [Theory]
    [InlineData(268_435_456u)]
    [InlineData(uint.MaxValue)]
    public void Constructor_SubscriptionIdentifierAboveTheLargest_Throws(uint identifier)
    {
        // Arrange
        Action create = () => _ = new MqttSubscribeOptions(MqttQoS.AtMostOnce, subscriptionIdentifier: identifier);

        // Act & Assert
        create.ShouldThrow<ArgumentOutOfRangeException>().ParamName.ShouldBe("subscriptionIdentifier");
    }

    /// <summary>
    /// Proves that the word a subscription keeps holds the QoS, No Local and Retain As Published in its bits 0 to 3
    /// and the Subscription Identifier in its bits 4 to 31, which the largest identifier fills, and that the Retain
    /// Handling is not in it.
    /// </summary>
    /// <param name="qos">
    /// The QoS.
    /// </param>
    /// <param name="noLocal">
    /// The No Local option.
    /// </param>
    /// <param name="retainAsPublished">
    /// The Retain As Published option.
    /// </param>
    /// <param name="identifier">
    /// The Subscription Identifier.
    /// </param>
    /// <param name="expected">
    /// The word.
    /// </param>
    [Theory]
    [InlineData(MqttQoS.AtMostOnce, false, false, 0u, 0x0000_0000u)]
    [InlineData(MqttQoS.ExactlyOnce, true, true, 0u, 0x0000_000Eu)]
    [InlineData(MqttQoS.AtLeastOnce, false, false, 1u, 0x0000_0011u)]
    [InlineData(MqttQoS.AtMostOnce, false, true, 7u, 0x0000_0078u)]
    [InlineData(MqttQoS.AtMostOnce, false, false, 268_435_455u, 0xFFFF_FFF0u)]
    [InlineData(MqttQoS.ExactlyOnce, true, true, 268_435_455u, 0xFFFF_FFFEu)]
    public void SubscriptionWord_OptionsAndIdentifier_PacksThemIntoOneWord(MqttQoS qos, bool noLocal,
        bool retainAsPublished, uint identifier, uint expected)
    {
        // Arrange
        MqttSubscribeOptions options = new(qos, noLocal, retainAsPublished, MqttRetainHandling.DoNotSend, identifier);

        // Act
        uint word = options.SubscriptionWord;

        // Assert
        word.ShouldBe(expected);
        (word & MqttSubscribeOptions.SubscriptionOptionsMask).ShouldBe(
            (uint)qos | (noLocal ? 0b0100u : 0u) | (retainAsPublished ? 0b1000u : 0u));
        (word >> MqttSubscribeOptions.SubscriptionIdentifierShift).ShouldBe(identifier);
    }

    /// <summary>
    /// Proves that the options of a filter, which are passed by value, are 8 bytes with their identifier.
    /// </summary>
    [Fact]
    public void Size_WithItsIdentifier_IsEightBytes()
    {
        // Arrange & Act
        int size = Unsafe.SizeOf<MqttSubscribeOptions>();

        // Assert
        size.ShouldBe(8);
    }

    /// <summary>
    /// Proves that a QoS of 3 and a Retain Handling of 3, which MQTT does not have, are the caller's bug and throw.
    /// </summary>
    [Fact]
    public void Constructor_ValueMqttDoesNotHave_Throws()
    {
        // Arrange
        MqttSubscribeOptions options = new(MqttQoS.AtLeastOnce);

        // Act
        Action qos = static () => _ = new MqttSubscribeOptions((MqttQoS)3);
        Action retainHandling = static () => _ = new MqttSubscribeOptions(MqttQoS.AtMostOnce,
            retainHandling: (MqttRetainHandling)3);
        Action withQoS = () => options.WithQoS((MqttQoS)3);

        // Assert
        qos.ShouldThrow<ArgumentOutOfRangeException>().ParamName.ShouldBe("qos");
        retainHandling.ShouldThrow<ArgumentOutOfRangeException>().ParamName.ShouldBe("retainHandling");
        withQoS.ShouldThrow<ArgumentOutOfRangeException>().ParamName.ShouldBe("qos");
    }
}
