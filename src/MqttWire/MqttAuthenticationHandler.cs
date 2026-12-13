namespace MqttWire;

/// <summary>
/// Answers a challenge of the server's during an enhanced authentication exchange (MQTT 5, 4.12): the server sent an
/// AUTH packet with reason code 0x18 before its CONNACK, and what the handler returns is sent back as the
/// Authentication Data of the client's own AUTH. It is called once for each challenge, in order, on the client's
/// read loop; what it needs from one challenge to the next it keeps itself.
/// </summary>
/// <param name="challenge">
/// The challenge's Authentication Data, valid only until the handler returns; empty when the server sent none.
/// </param>
/// <returns>
/// The answer's Authentication Data, at most 65,535 bytes; empty sends none. The client copies it before the handler
/// is called again.
/// </returns>
/// <remarks>
/// A handler that throws, or returns more than 65,535 bytes, ends the connect with
/// <see cref="MqttClientCloseReason.AuthenticationFailed"/>.
/// </remarks>
public delegate ReadOnlyMemory<byte> MqttAuthenticationHandler(ReadOnlySpan<byte> challenge);
