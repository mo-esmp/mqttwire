using System.Text;
using MQTTnet.Packets;
using MQTTnet.Protocol;
using MqttWire.Codec;

namespace MqttWire.Tests.Codec;

/// <summary>
/// Tests decoding and encoding the AUTH packet, including a cross-check against MQTTnet.
/// </summary>
public sealed class AuthCodecTests
{
    /// <summary>
    /// The known AUTH packets in their full form and the values they carry: the reason code, the method and the data.
    /// </summary>
    public static TheoryData<byte[], MqttReasonCode, string, byte[]> KnownAuths => new()
    {
        { KnownPackets.AuthContinue, MqttReasonCode.ContinueAuthentication, "m", [1, 2] },
        { KnownPackets.AuthContinueWithoutData, MqttReasonCode.ContinueAuthentication, "m", [] },
        { KnownPackets.AuthReAuthenticate, MqttReasonCode.ReAuthenticate, "m", [] },
        { KnownPackets.AuthSuccess, MqttReasonCode.Success, "m", [] },
    };

    /// <summary>
    /// Proves each known AUTH decodes to its values and is the bytes the encoder writes for them.
    /// </summary>
    /// <param name="packet">
    /// The known packet.
    /// </param>
    /// <param name="code">
    /// The expected reason code.
    /// </param>
    /// <param name="method">
    /// The expected Authentication Method.
    /// </param>
    /// <param name="data">
    /// The expected Authentication Data; empty for none.
    /// </param>
    [Theory]
    [MemberData(nameof(KnownAuths))]
    public void TryDecode_KnownAuth_DecodesAndIsWhatTheEncoderWrites(byte[] packet, MqttReasonCode code, string method, byte[] data)
    {
        // Arrange
        byte[] destination = new byte[packet.Length];
        byte[] methodBytes = Encoding.UTF8.GetBytes(method);

        // Act
        MqttReasonCode result = AuthCodec.TryDecode(packet, out AuthPacket auth);
        int size = AuthCodec.GetSize(methodBytes, data);
        int written = AuthCodec.Write(destination, code, methodBytes, data);

        // Assert
        result.ShouldBe(MqttReasonCode.Success);
        auth.ReasonCode.ShouldBe(code);
        Encoding.UTF8.GetString(auth.Method).ShouldBe(method);
        auth.Data.ToArray().ShouldBe(data);
        size.ShouldBe(packet.Length);
        written.ShouldBe(packet.Length);
        destination.ShouldBe(packet);
    }

    /// <summary>
    /// Proves an AUTH with a remaining length of 0 is success with no method and no data.
    /// </summary>
    [Fact]
    public void TryDecode_RemainingLengthZero_IsSuccessWithoutMethod()
    {
        // Arrange
        byte[] packet = KnownPackets.Auth;

        // Act
        MqttReasonCode result = AuthCodec.TryDecode(packet, out AuthPacket auth);

        // Assert
        result.ShouldBe(MqttReasonCode.Success);
        auth.ReasonCode.ShouldBe(MqttReasonCode.Success);
        auth.Method.IsEmpty.ShouldBeTrue();
        auth.Data.IsEmpty.ShouldBeTrue();
    }

    /// <summary>
    /// Proves a Reason String and a user property, which AUTH allows, do not keep the method and the data from
    /// being read.
    /// </summary>
    [Fact]
    public void TryDecode_ReasonStringAndUserProperty_AreAllowed()
    {
        // Arrange
        byte[] packet = Hex.Parse("F0 17 18 15 1F 00 02 6E 6F 15 00 01 6D 26 00 01 6B 00 01 76 16 00 02 01 02");

        // Act
        MqttReasonCode result = AuthCodec.TryDecode(packet, out AuthPacket auth);

        // Assert
        result.ShouldBe(MqttReasonCode.Success);
        auth.ReasonCode.ShouldBe(MqttReasonCode.ContinueAuthentication);
        Encoding.UTF8.GetString(auth.Method).ShouldBe("m");
        auth.Data.ToArray().ShouldBe(new byte[] { 1, 2 });
    }

    /// <summary>
    /// Proves a reason code the standard does not give AUTH is handed on as sent: who may send what is for the reader
    /// of the packet to decide.
    /// </summary>
    [Fact]
    public void TryDecode_ReasonCodeAuthDoesNotHave_IsReportedAsSent()
    {
        // Arrange
        byte[] packet = Hex.Parse("F0 06 87 04 15 00 01 6D");

        // Act
        MqttReasonCode result = AuthCodec.TryDecode(packet, out AuthPacket auth);

        // Assert
        result.ShouldBe(MqttReasonCode.Success);
        auth.ReasonCode.ShouldBe(MqttReasonCode.NotAuthorized);
    }

    /// <summary>
    /// Proves a reason code with no property length, a block past the packet, a left-over byte, a property AUTH does
    /// not allow, a method that is not UTF-8 and a property more than once are malformed, and the output stays at
    /// its default.
    /// </summary>
    /// <param name="hex">
    /// The broken packet.
    /// </param>
    [Theory]
    [InlineData("F0 01 18")] // no property length
    [InlineData("F0 02 18 04")] // a block past the packet
    [InlineData("F0 07 18 04 15 00 01 6D 00")] // a left-over byte
    [InlineData("F0 0B 18 09 15 00 01 6D 11 00 00 00 1E")] // a Session Expiry Interval
    [InlineData("F0 06 18 04 15 00 01 C3")] // a method that is not UTF-8
    [InlineData("F0 06 18 04 15 00 02 6D")] // a method past its block
    [InlineData("F0 0A 18 08 15 00 01 6D 15 00 01 6D")] // the method twice
    [InlineData("F0 0E 18 0C 15 00 01 6D 16 00 01 01 16 00 01 02")] // the data twice
    public void TryDecode_BrokenAuth_IsMalformed(string hex)
    {
        // Arrange
        byte[] packet = Hex.Parse(hex);

        // Act
        MqttReasonCode result = AuthCodec.TryDecode(packet, out AuthPacket auth);

        // Assert
        result.ShouldBe(MqttReasonCode.MalformedPacket);
        auth.ReasonCode.ShouldBe(MqttReasonCode.Success);
        auth.Method.IsEmpty.ShouldBeTrue();
    }

    /// <summary>
    /// Proves an AUTH with a reason code and no Authentication Method, with or without data, is a protocol error
    /// (MQTT 5, 3.15.2.2.2).
    /// </summary>
    /// <param name="hex">
    /// The packet.
    /// </param>
    [Theory]
    [InlineData("F0 02 18 00")] // no property at all
    [InlineData("F0 07 18 05 16 00 02 01 02")] // data without a method
    public void TryDecode_MethodMissing_IsProtocolError(string hex)
    {
        // Arrange
        byte[] packet = Hex.Parse(hex);

        // Act
        MqttReasonCode result = AuthCodec.TryDecode(packet, out AuthPacket auth);

        // Assert
        result.ShouldBe(MqttReasonCode.ProtocolError);
        auth.Method.IsEmpty.ShouldBeTrue();
    }

    /// <summary>
    /// Proves a buffer that is not exactly one framed AUTH, or one with a flag set, is a caller bug.
    /// </summary>
    /// <param name="hex">
    /// The unusable buffer.
    /// </param>
    [Theory]
    [InlineData("E0 00")]
    [InlineData("F0")]
    [InlineData("F0 00 00")]
    [InlineData("F1 00")]
    public void TryDecode_NotExactlyOneAuth_Throws(string hex)
    {
        // Arrange
        byte[] packet = Hex.Parse(hex);

        // Act & Assert
        Should.Throw<ArgumentException>(() => AuthCodec.TryDecode(packet, out _));
    }

    /// <summary>
    /// Proves an AUTH that MQTTnet encodes decodes here to the same values.
    /// </summary>
    [Fact]
    public void TryDecode_AuthMqttNetEncodes_DecodesToTheSameValues()
    {
        // Arrange
        MqttAuthPacket source = new()
        {
            ReasonCode = MqttAuthenticateReasonCode.ContinueAuthentication,
            AuthenticationMethod = "SCRAM-SHA-1",
            AuthenticationData = [1, 2, 3],
            ReasonString = "r",
            UserProperties = [new MqttUserProperty("k", "v"u8.ToArray())],
        };
        byte[] packet = MqttNetFormatter.Encode(source);

        // Act
        MqttReasonCode result = AuthCodec.TryDecode(packet, out AuthPacket auth);

        // Assert
        result.ShouldBe(MqttReasonCode.Success);
        auth.ReasonCode.ShouldBe(MqttReasonCode.ContinueAuthentication);
        Encoding.UTF8.GetString(auth.Method).ShouldBe("SCRAM-SHA-1");
        auth.Data.ToArray().ShouldBe(new byte[] { 1, 2, 3 });
    }

    /// <summary>
    /// Proves an AUTH this codec encodes decodes in MQTTnet to the same values.
    /// </summary>
    [Fact]
    public void Write_MethodAndData_MqttNetDecodesTheSameValues()
    {
        // Arrange
        byte[] method = "SCRAM-SHA-1"u8.ToArray();
        byte[] data = [1, 2, 3];
        byte[] destination = new byte[AuthCodec.GetSize(method, data)];
        AuthCodec.Write(destination, MqttReasonCode.ContinueAuthentication, method, data);

        // Act
        MqttAuthPacket decoded = (MqttAuthPacket)MqttNetFormatter.Decode(destination);

        // Assert
        decoded.ReasonCode.ShouldBe(MqttAuthenticateReasonCode.ContinueAuthentication);
        decoded.AuthenticationMethod.ShouldBe("SCRAM-SHA-1");
        decoded.AuthenticationData.ShouldBe(new byte[] { 1, 2, 3 });
    }

    /// <summary>
    /// Proves the largest data a property can carry, 65,535 bytes, is written with a property length of three bytes
    /// and read back.
    /// </summary>
    [Fact]
    public void Write_LargestData_RoundTrips()
    {
        // Arrange
        byte[] method = "m"u8.ToArray();
        byte[] data = new byte[ushort.MaxValue];
        Random.Shared.NextBytes(data);
        byte[] destination = new byte[AuthCodec.GetSize(method, data)];

        // Act
        int written = AuthCodec.Write(destination, MqttReasonCode.ContinueAuthentication, method, data);
        MqttReasonCode result = AuthCodec.TryDecode(destination, out AuthPacket auth);

        // Assert
        written.ShouldBe(destination.Length);
        result.ShouldBe(MqttReasonCode.Success);
        auth.Data.ToArray().ShouldBe(data);
    }

    /// <summary>
    /// Proves a method that is empty, holds U+0000 or is not well-formed UTF-8, and data past 65,535 bytes, throw
    /// from GetSize and from Write before anything is written.
    /// </summary>
    /// <param name="methodHex">
    /// The method's bytes.
    /// </param>
    /// <param name="dataLength">
    /// The number of data bytes.
    /// </param>
    [Theory]
    [InlineData("", 0)]
    [InlineData("6D 00", 0)]
    [InlineData("C3", 0)]
    [InlineData("6D", 65536)]
    public void Write_MethodOrDataMqttCannotCarry_ThrowsWithoutWriting(string methodHex, int dataLength)
    {
        // Arrange
        byte[] method = Hex.Parse(methodHex);
        byte[] data = new byte[dataLength];
        byte[] destination = new byte[dataLength + 64];

        // Act & Assert
        Should.Throw<ArgumentException>(() => AuthCodec.GetSize(method, data));
        Should.Throw<ArgumentException>(() => AuthCodec.Write(destination, MqttReasonCode.ContinueAuthentication, method, data));
        destination.ShouldAllBe(b => b == 0);
    }

    /// <summary>
    /// Proves a destination one byte too small throws before anything is written.
    /// </summary>
    [Fact]
    public void Write_DestinationTooSmall_ThrowsWithoutWriting()
    {
        // Arrange
        byte[] method = "m"u8.ToArray();
        byte[] data = [1, 2];
        byte[] destination = new byte[AuthCodec.GetSize(method, data) - 1];

        // Act & Assert
        Should.Throw<ArgumentException>(() => AuthCodec.Write(destination, MqttReasonCode.ContinueAuthentication, method, data));
        destination.ShouldAllBe(b => b == 0);
    }
}
