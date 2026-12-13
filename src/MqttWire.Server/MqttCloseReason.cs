namespace MqttWire.Server;

/// <summary>
/// Why a connection ended, as <see cref="IMqttWireHandler.OnClosed"/> reports it.
/// </summary>
public enum MqttCloseReason
{
    /// <summary>
    /// The client sent DISCONNECT.
    /// </summary>
    ClientDisconnected,

    /// <summary>
    /// The link ended without a DISCONNECT: the client went away, a write failed, a text message arrived, or a fault
    /// inside the server ended the connection (which the server logs as an error).
    /// </summary>
    ConnectionLost,

    /// <summary>
    /// The client sent a malformed packet.
    /// </summary>
    MalformedPacket,

    /// <summary>
    /// The client broke the protocol, or sent what the server does not take: a packet too large, a topic alias, a
    /// QoS above <see cref="MqttWireServerOptions.MaxQoS"/>, a subscription identifier in a PUBLISH, or one in a
    /// SUBSCRIBE while <see cref="MqttWireServerOptions.SubscriptionIdentifiers"/> is off.
    /// </summary>
    ProtocolError,

    /// <summary>
    /// The client sent nothing within one and a half times its keep-alive interval.
    /// </summary>
    KeepAliveTimedOut,

    /// <summary>
    /// A packet stayed incomplete for too long, or data the client announced did not arrive.
    /// </summary>
    PartialPacketTimedOut,

    /// <summary>
    /// A write to the client took too long.
    /// </summary>
    WriteTimedOut,

    /// <summary>
    /// The client did not acknowledge a packet in time.
    /// </summary>
    AcknowledgementTimedOut,

    /// <summary>
    /// More messages or bytes waited for the client than the options allow, or more answers to its own packets than
    /// the server holds; or the bytes waiting for all clients reached
    /// <see cref="MqttWireServerOptions.MaxTotalOutgoingBytes"/> and this client held the most.
    /// </summary>
    OutgoingLimitPassed,

    /// <summary>
    /// The client sent more unacknowledged QoS 1 and 2 publishes than the receive maximum allows.
    /// </summary>
    ReceiveMaximumPassed,

    /// <summary>
    /// A message handed to <see cref="MqttWireConnection.TrySend(MqttTopic, ReadOnlyMemory{byte}, MqttQoS)"/> was larger than the client accepts, or than
    /// <see cref="MqttWireServerOptions.MaxOutgoingBytes"/>.
    /// </summary>
    MessageTooLargeToSend,

    /// <summary>
    /// A new connection with the same client id took the place of this one.
    /// </summary>
    TakenOver,

    /// <summary>
    /// The host closed the connection with <see cref="MqttWireConnection.Close"/>.
    /// </summary>
    ClosedByHost,

    /// <summary>
    /// A method of the handler threw.
    /// </summary>
    HandlerThrew,

    /// <summary>
    /// The server is stopping.
    /// </summary>
    ServerStopping,

    /// <summary>
    /// This connection resumed the session of the connection it replaces, which the host keeps: the session's new
    /// link runs under that connection from now on, and this one is no longer the host's to use. Reported once the
    /// new link has taken the session over, so that every connection <see cref="IMqttWireHandler.OnAdmit"/> accepted
    /// gets one <see cref="IMqttWireHandler.OnClosed"/>.
    /// </summary>
    SessionResumed,

    /// <summary>
    /// The client did not come back within the session's Session Expiry Interval, and the session it left was
    /// removed.
    /// </summary>
    SessionExpired,
}
