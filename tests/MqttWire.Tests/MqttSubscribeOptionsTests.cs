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
            MqttRetainHandling.DoNotSend);

        // Act
        MqttSubscribeOptions granted = asked.WithQoS(MqttQoS.AtMostOnce);

        // Assert
        granted.QoS.ShouldBe(MqttQoS.AtMostOnce);
        granted.NoLocal.ShouldBeTrue();
        granted.RetainAsPublished.ShouldBeTrue();
        granted.RetainHandling.ShouldBe(MqttRetainHandling.DoNotSend);
        asked.QoS.ShouldBe(MqttQoS.ExactlyOnce);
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
