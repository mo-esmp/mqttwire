using MqttWire.Codec;
using MqttWire.Server;

namespace MqttWire.Tests.Server;

/// <summary>
/// Tests of <see cref="MqttMessageProperties.TryDecode"/> with a buffer of 256 MiB. They run in the collection of
/// <see cref="ServerAllocationTests"/>, which runs alone, so that their memory does not disturb other tests.
/// </summary>
[Collection(nameof(ServerAllocationTests))]
public sealed class MessagePropertiesLargeTests
{
    /// <summary>
    /// Proves that properties longer than one MQTT packet can hold are refused, though every property in them is
    /// valid: no message the router keeps could have them.
    /// </summary>
    [Fact]
    public void TryDecode_LongerThanAPacketHolds_IsFalse()
    {
        // Arrange: user properties "k" with values of 65,535 bytes, to the first length past the most a packet holds.
        const int valueLength = ushort.MaxValue;
        const int propertyLength = 1 + 2 + 1 + 2 + valueLength;
        int count = (VariableByteInteger.MaxValue / propertyLength) + 1;
        byte[] bytes = new byte[count * propertyLength];
        for (int i = 0; i < count; i++)
        {
            Span<byte> property = bytes.AsSpan(i * propertyLength, propertyLength);
            property[0] = (byte)PropertyId.UserProperty;
            property[1] = 0;
            property[2] = 1;
            property[3] = (byte)'k';
            property[4] = 0xFF;
            property[5] = 0xFF;
            property[6..].Fill((byte)'v');
        }

        // Act
        bool decodedOk = MqttMessageProperties.TryDecode(bytes, out MqttMessageProperties properties);

        // Assert
        bytes.Length.ShouldBeGreaterThan(VariableByteInteger.MaxValue);
        decodedOk.ShouldBeFalse();
        properties.IsEmpty.ShouldBeTrue();
    }
}
