namespace MqttWire;

/// <summary>
/// Checks the server's last word of an enhanced authentication exchange (MQTT 5, 4.12): the Authentication Data of
/// the CONNACK that accepts the connection, with which a mechanism such as SCRAM has the server prove itself. It is
/// called once, on the client's read loop, before the client is connected: before a session is resumed, before
/// anything the session kept is sent again, and before <see cref="MqttWireClient.ConnectAsync"/> completes.
/// </summary>
/// <param name="authenticationData">
/// The CONNACK's Authentication Data, valid only until the handler returns; empty when the server sent none.
/// </param>
/// <returns>
/// <see langword="true"/> when the server is the one the application authenticated with, and the connection is to
/// be used; <see langword="false"/> to end the connect with
/// <see cref="MqttClientCloseReason.AuthenticationFailed"/>, with nothing sent to the server but a DISCONNECT.
/// </returns>
/// <remarks>
/// A handler that throws ends the connect in the same way, with the exception in
/// <see cref="MqttConnectAck.Exception"/>.
/// </remarks>
public delegate bool MqttAuthenticatedHandler(ReadOnlySpan<byte> authenticationData);
