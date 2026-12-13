namespace MqttWire;

/// <summary>
/// What <c>ConnectAsync</c> reports: connected, or why not.
/// </summary>
public sealed class MqttConnectAck
{
    /// <summary>
    /// Creates a report.
    /// </summary>
    /// <param name="failure">
    /// Why the connection failed, or <see langword="null"/> when it is connected.
    /// </param>
    /// <param name="reasonCode">
    /// The CONNACK's reason code, or <see cref="MqttReasonCode.UnspecifiedError"/> when none arrived.
    /// </param>
    /// <param name="reasonString">
    /// The CONNACK's reason string, or <see langword="null"/>.
    /// </param>
    /// <param name="userProperties">
    /// The CONNACK's user properties, or <see langword="null"/> for none.
    /// </param>
    /// <param name="exception">
    /// The network error behind <see cref="MqttClientCloseReason.Unreachable"/>, or what kept the client from
    /// answering a challenge behind <see cref="MqttClientCloseReason.AuthenticationFailed"/>, or
    /// <see langword="null"/>.
    /// </param>
    internal MqttConnectAck(
        MqttClientCloseReason? failure,
        MqttReasonCode reasonCode,
        string? reasonString,
        IReadOnlyList<MqttWireUserProperty>? userProperties,
        Exception? exception)
    {
        Failure = failure;
        ReasonCode = reasonCode;
        ReasonString = reasonString;
        UserProperties = userProperties ?? [];
        Exception = exception;
    }

    /// <summary>
    /// Gets a value indicating whether the server kept the session the client asked to resume (Session Present):
    /// the subscriptions it had are in force, and what was in flight has been sent again. Always
    /// <see langword="false"/> for a client without a session, for its session's first connection, and for a
    /// connection that failed.
    /// </summary>
    public bool SessionPresent { get; internal init; }

    /// <summary>
    /// Gets the Authentication Method the CONNACK names, or <see langword="null"/> when it names none or no CONNACK
    /// arrived. For a client that connected with an <see cref="MqttWireClientOptions.AuthenticationMethod"/> it is
    /// that method: a CONNACK that accepts the connection and names another, or none, fails the connect with
    /// <see cref="MqttClientCloseReason.ProtocolError"/>.
    /// </summary>
    public string? AuthenticationMethod { get; internal init; }

    /// <summary>
    /// Gets the Authentication Data of the CONNACK, the server's last word in an enhanced authentication exchange,
    /// whether it accepts the connection or refuses it: a copy; empty when the CONNACK carries none or no CONNACK
    /// arrived. The client does not look into it.
    /// </summary>
    public ReadOnlyMemory<byte> AuthenticationData { get; internal init; }

    /// <summary>
    /// Gets a value indicating whether the client is connected.
    /// </summary>
    public bool IsConnected => Failure is null;

    /// <summary>
    /// Gets why the connection failed: <see cref="MqttClientCloseReason.ConnectRefused"/>,
    /// <see cref="MqttClientCloseReason.Unreachable"/>, <see cref="MqttClientCloseReason.ConnectTimedOut"/>,
    /// <see cref="MqttClientCloseReason.ProtocolError"/> or
    /// <see cref="MqttClientCloseReason.AuthenticationFailed"/>; <see langword="null"/> when connected.
    /// </summary>
    public MqttClientCloseReason? Failure { get; }

    /// <summary>
    /// Gets the CONNACK's reason code, or <see cref="MqttReasonCode.UnspecifiedError"/> when no valid CONNACK arrived.
    /// </summary>
    public MqttReasonCode ReasonCode { get; }

    /// <summary>
    /// Gets the CONNACK's reason string, or <see langword="null"/>.
    /// </summary>
    public string? ReasonString { get; }

    /// <summary>
    /// Gets the CONNACK's user properties; empty when there are none.
    /// </summary>
    public IReadOnlyList<MqttWireUserProperty> UserProperties { get; }

    /// <summary>
    /// Gets the network error behind <see cref="MqttClientCloseReason.Unreachable"/>, if any, or what is behind
    /// <see cref="MqttClientCloseReason.AuthenticationFailed"/>: the exception
    /// <see cref="MqttWireClientOptions.OnAuthenticate"/> or <see cref="MqttWireClientOptions.OnAuthenticated"/>
    /// threw, or one that says what kept the client from answering a challenge; <see langword="null"/> when
    /// <see cref="MqttWireClientOptions.OnAuthenticated"/> returned <see langword="false"/>.
    /// </summary>
    public Exception? Exception { get; }
}
