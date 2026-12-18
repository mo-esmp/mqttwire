namespace MqttWire.Server.Internal;

/// <summary>
/// Why a connection ended, as the server records it for its log (design 6.12): every member of
/// <see cref="MqttCloseReason"/> with the same value, and nine ends the public enum does not name. Five of them end
/// a connection that was never admitted, so no <see cref="IMqttWireHandler.OnClosed"/> reports them; a fault of the
/// send path or of the run is reported as <see cref="MqttCloseReason.ConnectionLost"/>, and an eviction for the
/// server's total as <see cref="MqttCloseReason.OutgoingLimitPassed"/>. It is narrowed to <see cref="MqttCloseReason"/> only where
/// <see cref="IMqttWireHandler.OnClosed"/> is called.
/// </summary>
internal enum CloseCause : byte
{
    /// <summary>
    /// The client sent DISCONNECT.
    /// </summary>
    ClientDisconnected = (byte)MqttCloseReason.ClientDisconnected,

    /// <summary>
    /// The link ended without a DISCONNECT.
    /// </summary>
    ConnectionLost = (byte)MqttCloseReason.ConnectionLost,

    /// <summary>
    /// The client sent a malformed packet.
    /// </summary>
    MalformedPacket = (byte)MqttCloseReason.MalformedPacket,

    /// <summary>
    /// The client broke the protocol.
    /// </summary>
    ProtocolError = (byte)MqttCloseReason.ProtocolError,

    /// <summary>
    /// The client sent nothing within one and a half times its keep-alive interval.
    /// </summary>
    KeepAliveTimedOut = (byte)MqttCloseReason.KeepAliveTimedOut,

    /// <summary>
    /// A packet stayed incomplete for too long.
    /// </summary>
    PartialPacketTimedOut = (byte)MqttCloseReason.PartialPacketTimedOut,

    /// <summary>
    /// A write to the client took too long.
    /// </summary>
    WriteTimedOut = (byte)MqttCloseReason.WriteTimedOut,

    /// <summary>
    /// The client did not acknowledge a packet in time.
    /// </summary>
    AcknowledgementTimedOut = (byte)MqttCloseReason.AcknowledgementTimedOut,

    /// <summary>
    /// More messages or bytes waited for the client than the options allow.
    /// </summary>
    OutgoingLimitPassed = (byte)MqttCloseReason.OutgoingLimitPassed,

    /// <summary>
    /// The client sent more unacknowledged QoS 1 and 2 publishes than the receive maximum allows.
    /// </summary>
    ReceiveMaximumPassed = (byte)MqttCloseReason.ReceiveMaximumPassed,

    /// <summary>
    /// A message was larger than the client accepts.
    /// </summary>
    MessageTooLargeToSend = (byte)MqttCloseReason.MessageTooLargeToSend,

    /// <summary>
    /// A new connection with the same client id took the place of this one.
    /// </summary>
    TakenOver = (byte)MqttCloseReason.TakenOver,

    /// <summary>
    /// The host closed the connection with <see cref="MqttWireConnection.Close"/>.
    /// </summary>
    ClosedByHost = (byte)MqttCloseReason.ClosedByHost,

    /// <summary>
    /// A method of the handler threw.
    /// </summary>
    HandlerThrew = (byte)MqttCloseReason.HandlerThrew,

    /// <summary>
    /// The server is stopping.
    /// </summary>
    ServerStopping = (byte)MqttCloseReason.ServerStopping,

    /// <summary>
    /// The link resumed a session: the end of the link's own connection as the host knows it.
    /// </summary>
    SessionResumed = (byte)MqttCloseReason.SessionResumed,

    /// <summary>
    /// An away session's interval passed.
    /// </summary>
    SessionExpired = (byte)MqttCloseReason.SessionExpired,

    /// <summary>
    /// The host refused the CONNECT, in <see cref="IMqttWireHandler.OnConnectAsync"/> or in
    /// <see cref="IMqttWireHandler.OnAdmit"/>; the connection was never admitted.
    /// </summary>
    RefusedByHost,

    /// <summary>
    /// The host's <see cref="IMqttWireHandler.OnConnectAsync"/> did not answer within the authentication deadline;
    /// the connection was never admitted.
    /// </summary>
    AuthenticationTimedOut,

    /// <summary>
    /// The client did not answer a challenge of its enhanced authentication, or did not take one, within the
    /// authentication deadline; the connection was never admitted.
    /// </summary>
    AuthenticationExchangeTimedOut,

    /// <summary>
    /// No complete CONNECT came within the connect deadline; the connection was never admitted and has no client id.
    /// </summary>
    ConnectTimedOut,

    /// <summary>
    /// Something threw inside MqttWire while it sent to the client; reported to the host as
    /// <see cref="MqttCloseReason.ConnectionLost"/>.
    /// </summary>
    SendPathFaulted,

    /// <summary>
    /// The server held <see cref="MqttWireServerOptions.MaxConnections"/> connections and the CONNECT would have
    /// replaced none; the connection was never admitted.
    /// </summary>
    ConnectionLimitReached,

    /// <summary>
    /// The bytes held on the way out for all connections reached
    /// <see cref="MqttWireServerOptions.MaxTotalOutgoingBytes"/> and this connection held the most; reported to the
    /// host as <see cref="MqttCloseReason.OutgoingLimitPassed"/>.
    /// </summary>
    ServerOutgoingLimitPassed,

    /// <summary>
    /// A new link of the same client resumed the session this link ran, before the server saw this one's socket end:
    /// the link ends with DISCONNECT <c>0x8E</c> and keeps the session for the new one. Never reported: the session
    /// lives on under the same connection.
    /// </summary>
    SessionMoved,

    /// <summary>
    /// The run ended with an exception that is not a failure of its link: a bug, of MqttWire or of what it runs on;
    /// reported to the host as <see cref="MqttCloseReason.ConnectionLost"/>, and written to the log and sent to the
    /// peer as a lost connection is (the exception has its own line).
    /// </summary>
    RunFaulted,
}
