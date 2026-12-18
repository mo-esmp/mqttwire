namespace MqttWire.Server.Internal;

/// <summary>
/// The keys and the values of the tags of the server's metrics (the design of metrics, 5.3). Every value is a string
/// literal from a fixed list, made once by the compiler: nothing here allocates, boxes or concatenates, and no value
/// is ever built from a client id, a topic, a user name, an address or a reason string.
/// </summary>
internal static class MetricTags
{
    /// <summary>
    /// The key of the tag of <c>mqttwire.server.connection.duration</c>: why an admitted connection ended.
    /// </summary>
    public const string CloseReasonKey = "mqttwire.close.reason";

    /// <summary>
    /// The key of the tag of <c>mqttwire.server.connection.refusals</c> that says who refused, and why.
    /// </summary>
    public const string RefusalReasonKey = "mqttwire.refusal.reason";

    /// <summary>
    /// The key of the tag of <c>mqttwire.server.connection.refusals</c> that names the reason code the CONNACK
    /// carried, or would have carried.
    /// </summary>
    public const string ReasonCodeKey = "mqttwire.reason_code";

    /// <summary>
    /// The key of the tag of <c>mqttwire.server.messages</c> and <c>mqttwire.server.network.io</c>: which way the
    /// messages or the bytes went.
    /// </summary>
    public const string DirectionKey = "network.io.direction";

    /// <summary>
    /// The value of <c>network.io.direction</c> for what came from clients.
    /// </summary>
    public const string Receive = "receive";

    /// <summary>
    /// The value of <c>network.io.direction</c> for what went to clients.
    /// </summary>
    public const string Transmit = "transmit";

    /// <summary>
    /// Gives the value of <c>mqttwire.close.reason</c> for a reason the host is told: the name of the reason in snake
    /// case. A value <see cref="MqttCloseReason"/> does not define, which no caller passes, is
    /// <c>connection_lost</c>, what a fault inside MqttWire is told as, so that a recording on the close path never
    /// throws.
    /// </summary>
    /// <param name="reason">
    /// The reason, as <see cref="MqttWireConnection.TryNarrow"/> made it of the connection's cause.
    /// </param>
    /// <returns>
    /// The value, a literal.
    /// </returns>
    public static string GetCloseReason(MqttCloseReason reason) => reason switch
    {
        MqttCloseReason.ClientDisconnected => "client_disconnected",
        MqttCloseReason.ConnectionLost => "connection_lost",
        MqttCloseReason.MalformedPacket => "malformed_packet",
        MqttCloseReason.ProtocolError => "protocol_error",
        MqttCloseReason.KeepAliveTimedOut => "keep_alive_timed_out",
        MqttCloseReason.PartialPacketTimedOut => "partial_packet_timed_out",
        MqttCloseReason.WriteTimedOut => "write_timed_out",
        MqttCloseReason.AcknowledgementTimedOut => "acknowledgement_timed_out",
        MqttCloseReason.OutgoingLimitPassed => "outgoing_limit_passed",
        MqttCloseReason.ReceiveMaximumPassed => "receive_maximum_passed",
        MqttCloseReason.MessageTooLargeToSend => "message_too_large_to_send",
        MqttCloseReason.TakenOver => "taken_over",
        MqttCloseReason.ClosedByHost => "closed_by_host",
        MqttCloseReason.HandlerThrew => "handler_threw",
        MqttCloseReason.ServerStopping => "server_stopping",
        // Never recorded: no link ends with this cause. It is mapped only so that the switch covers the enum.
        MqttCloseReason.SessionResumed => "session_resumed",
        MqttCloseReason.SessionExpired => "session_expired",
        _ => "connection_lost",
    };

    /// <summary>
    /// Gives the value of <c>mqttwire.refusal.reason</c> for the cause of an end before the admission, as the table of
    /// 5.3 gives it; a fault of the send path or of the run is <c>server_fault</c>. Every other cause cannot end a
    /// connection before its admission, so meeting one there would be a fault inside MqttWire: it is
    /// <c>server_fault</c> too, which keeps the value in the list and the close path free of a throw. A client that
    /// went (<see cref="CloseCause.ConnectionLost"/>, <see cref="CloseCause.ClientDisconnected"/>) is no refusal, and
    /// the caller does not ask.
    /// </summary>
    /// <param name="cause">
    /// The cause of the end.
    /// </param>
    /// <returns>
    /// The value, a literal.
    /// </returns>
    public static string GetRefusalReason(CloseCause cause) => cause switch
    {
        CloseCause.RefusedByHost => "refused_by_host",
        CloseCause.ConnectionLimitReached => "connection_limit_reached",
        CloseCause.AuthenticationTimedOut => "authentication_timed_out",
        CloseCause.AuthenticationExchangeTimedOut => "authentication_exchange_timed_out",
        CloseCause.ConnectTimedOut => "connect_timed_out",
        CloseCause.HandlerThrew => "handler_threw",
        CloseCause.MalformedPacket => "malformed_packet",
        CloseCause.ProtocolError => "protocol_error",
        CloseCause.ClosedByHost => "closed_by_host",
        CloseCause.ServerStopping => "server_stopping",
        _ => "server_fault",
    };

    /// <summary>
    /// Gives the value of <c>mqttwire.reason_code</c> for a reason code: the name of the code in snake case
    /// (<c>QoS</c> is one word: <c>qos_not_supported</c>), <c>_OTHER</c> for a number MQTT does not define, which a
    /// host may pass.
    /// </summary>
    /// <param name="code">
    /// The code the CONNACK carried, or would have carried.
    /// </param>
    /// <returns>
    /// The value, a literal; <see langword="null"/> for a code below <c>0x80</c>, which is no failure: the tag is then
    /// left out.
    /// </returns>
    public static string? GetReasonCode(MqttReasonCode code) => code switch
    {
        _ when (byte)code < 0x80 => null,
        MqttReasonCode.UnspecifiedError => "unspecified_error",
        MqttReasonCode.MalformedPacket => "malformed_packet",
        MqttReasonCode.ProtocolError => "protocol_error",
        MqttReasonCode.ImplementationSpecificError => "implementation_specific_error",
        MqttReasonCode.UnsupportedProtocolVersion => "unsupported_protocol_version",
        MqttReasonCode.ClientIdentifierNotValid => "client_identifier_not_valid",
        MqttReasonCode.BadUserNameOrPassword => "bad_user_name_or_password",
        MqttReasonCode.NotAuthorized => "not_authorized",
        MqttReasonCode.ServerUnavailable => "server_unavailable",
        MqttReasonCode.ServerBusy => "server_busy",
        MqttReasonCode.Banned => "banned",
        MqttReasonCode.ServerShuttingDown => "server_shutting_down",
        MqttReasonCode.BadAuthenticationMethod => "bad_authentication_method",
        MqttReasonCode.KeepAliveTimeout => "keep_alive_timeout",
        MqttReasonCode.SessionTakenOver => "session_taken_over",
        MqttReasonCode.TopicFilterInvalid => "topic_filter_invalid",
        MqttReasonCode.TopicNameInvalid => "topic_name_invalid",
        MqttReasonCode.PacketIdentifierInUse => "packet_identifier_in_use",
        MqttReasonCode.PacketIdentifierNotFound => "packet_identifier_not_found",
        MqttReasonCode.ReceiveMaximumExceeded => "receive_maximum_exceeded",
        MqttReasonCode.TopicAliasInvalid => "topic_alias_invalid",
        MqttReasonCode.PacketTooLarge => "packet_too_large",
        MqttReasonCode.MessageRateTooHigh => "message_rate_too_high",
        MqttReasonCode.QuotaExceeded => "quota_exceeded",
        MqttReasonCode.AdministrativeAction => "administrative_action",
        MqttReasonCode.PayloadFormatInvalid => "payload_format_invalid",
        MqttReasonCode.RetainNotSupported => "retain_not_supported",
        MqttReasonCode.QoSNotSupported => "qos_not_supported",
        MqttReasonCode.UseAnotherServer => "use_another_server",
        MqttReasonCode.ServerMoved => "server_moved",
        MqttReasonCode.SharedSubscriptionsNotSupported => "shared_subscriptions_not_supported",
        MqttReasonCode.ConnectionRateExceeded => "connection_rate_exceeded",
        MqttReasonCode.MaximumConnectTime => "maximum_connect_time",
        MqttReasonCode.SubscriptionIdentifiersNotSupported => "subscription_identifiers_not_supported",
        MqttReasonCode.WildcardSubscriptionsNotSupported => "wildcard_subscriptions_not_supported",
        _ => "_OTHER",
    };
}
