using System.Runtime.InteropServices;
using MqttWire.Codec;
using MqttWire.Server.Internal;

namespace MqttWire.Server;

/// <summary>
/// The answer to <see cref="IMqttWireHandler.OnConnectAsync"/>: accept, with the state object of the host for the
/// connection and optional user properties for CONNACK; refuse, with a reason code and a reason string; or, for a
/// client that named an Authentication Method, continue its authentication with a challenge
/// (<see cref="Continue"/>). Only <see cref="Accept(object?, MqttWireUserProperty[])"/> and its overload accept: the
/// default value is a refusal with 0x87 (not authorized) and no reason string, so a handler that returns
/// <c>default</c> authenticates nobody.
/// </summary>
[StructLayout(LayoutKind.Auto)]
public readonly struct MqttConnectResult
{
    /// <summary>
    /// Whether a factory member created the value. The default value, which no factory created, fails closed: it
    /// is a refusal with 0x87 (not authorized).
    /// </summary>
    private readonly bool _created;

    /// <summary>
    /// The reason code a factory member gave; meaningless in the default value.
    /// </summary>
    private readonly MqttReasonCode _reasonCode;

    /// <summary>
    /// Creates a result.
    /// </summary>
    /// <param name="reasonCode">
    /// The reason code: below 0x80 accepts.
    /// </param>
    /// <param name="reasonString">
    /// The reason string of a refusal, already cut.
    /// </param>
    /// <param name="state">
    /// The state object of an acceptance.
    /// </param>
    /// <param name="userProperties">
    /// The user properties of an acceptance.
    /// </param>
    /// <param name="authenticationData">
    /// The Authentication Data of a challenge or of an acceptance, already checked against the limit.
    /// </param>
    private MqttConnectResult(MqttReasonCode reasonCode, string? reasonString, object? state,
        MqttWireUserProperty[]? userProperties, ReadOnlyMemory<byte> authenticationData = default)
    {
        _created = true;
        _reasonCode = reasonCode;
        ReasonString = reasonString;
        State = state;
        UserProperties = userProperties;
        AuthenticationData = authenticationData;
    }

    /// <summary>
    /// Gets a value indicating whether the client is accepted.
    /// </summary>
    internal bool IsAccepted => ReasonCode == MqttReasonCode.Success;

    /// <summary>
    /// Gets a value indicating whether the host continues the client's authentication with a challenge
    /// (<see cref="Continue"/>): neither an acceptance nor a refusal.
    /// </summary>
    internal bool IsContinue => ReasonCode == MqttReasonCode.ContinueAuthentication;

    /// <summary>
    /// Gets the reason code: 0x00 for an acceptance, 0x18 for a challenge, 0x80 or above for a refusal; 0x87 for the
    /// default value.
    /// </summary>
    internal MqttReasonCode ReasonCode => _created ? _reasonCode : MqttReasonCode.NotAuthorized;

    /// <summary>
    /// Gets the Authentication Data of a challenge or of an acceptance, at most
    /// <see cref="ServerLimits.MaxAuthenticationDataBytes"/> bytes; empty for none.
    /// </summary>
    internal ReadOnlyMemory<byte> AuthenticationData { get; }

    /// <summary>
    /// Gets the reason string of a refusal, at most <see cref="ServerLimits.MaxReasonStringBytes"/> bytes, or
    /// <see langword="null"/>.
    /// </summary>
    internal string? ReasonString { get; }

    /// <summary>
    /// Gets the state object of an acceptance, or the object a challenge hands to the host's next call, or
    /// <see langword="null"/>.
    /// </summary>
    internal object? State { get; }

    /// <summary>
    /// Gets the user properties of an acceptance for CONNACK, or <see langword="null"/>.
    /// </summary>
    internal MqttWireUserProperty[]? UserProperties { get; }

    /// <summary>
    /// Accepts the client.
    /// </summary>
    /// <param name="state">
    /// The object the host keeps for the connection; it comes back as <see cref="MqttWireConnection.State"/>.
    /// The server never looks at it.
    /// </param>
    /// <param name="userProperties">
    /// User properties to send in CONNACK, or <see langword="null"/> for none. The server keeps this array until
    /// it has written CONNACK, so the caller must not change it.
    /// </param>
    /// <returns>
    /// An acceptance.
    /// </returns>
    /// <exception cref="ArgumentException">
    /// The user properties are over 1,024 bytes encoded, or a name or value cannot be carried (U+0000, an unpaired
    /// surrogate or over 65,535 bytes).
    /// </exception>
    public static MqttConnectResult Accept(object? state = null, MqttWireUserProperty[]? userProperties = null)
    {
        if (userProperties is { Length: > 0 }
            && PropertyWriter.UserPropertiesSize(properties: userProperties) > ServerLimits.MaxConnAckUserPropertyBytes)
        {
            throw new ArgumentException(
                message: $"The user properties are over {ServerLimits.MaxConnAckUserPropertyBytes} bytes encoded.",
                paramName: nameof(userProperties));
        }

        return new MqttConnectResult(reasonCode: MqttReasonCode.Success, reasonString: null, state: state,
            userProperties: userProperties);
    }

    /// <summary>
    /// Accepts a client that named an Authentication Method, with the data that ends its authentication: the CONNACK
    /// carries the method and, when it is not empty, the data (the server's signature in SCRAM, for example).
    /// </summary>
    /// <param name="state">
    /// The object the host keeps for the connection; it comes back as <see cref="MqttWireConnection.State"/>.
    /// The server never looks at it.
    /// </param>
    /// <param name="userProperties">
    /// User properties to send in CONNACK, or <see langword="null"/> for none. The server keeps this array until
    /// it has written CONNACK, so the caller must not change it.
    /// </param>
    /// <param name="authenticationData">
    /// The Authentication Data of the CONNACK, at most 2,048 bytes; empty sends none. The server keeps this memory
    /// until it has written CONNACK, so the caller must not change it. Data for a client whose CONNECT named no
    /// method (<see cref="MqttConnectRequest.AuthenticationMethod"/> is <see langword="null"/>) is the host's
    /// mistake, which MQTT cannot carry: the client is refused with CONNACK 0x83 and the mistake is logged as an
    /// error.
    /// </param>
    /// <returns>
    /// An acceptance.
    /// </returns>
    /// <exception cref="ArgumentException">
    /// The authentication data is over 2,048 bytes; or the user properties are over 1,024 bytes encoded, or a name
    /// or value cannot be carried (U+0000, an unpaired surrogate or over 65,535 bytes).
    /// </exception>
    public static MqttConnectResult Accept(object? state, MqttWireUserProperty[]? userProperties,
        ReadOnlyMemory<byte> authenticationData)
    {
        ThrowIfTooLong(authenticationData.Length, nameof(authenticationData));
        MqttConnectResult accepted = Accept(state, userProperties);
        return new MqttConnectResult(reasonCode: MqttReasonCode.Success, reasonString: null, state: accepted.State,
            userProperties: accepted.UserProperties, authenticationData: authenticationData);
    }

    /// <summary>
    /// Continues the authentication of a client that named an Authentication Method
    /// (<see cref="MqttConnectRequest.AuthenticationMethod"/>): the server sends the client an AUTH packet with the
    /// method and this data, the challenge, waits for the client's AUTH, and calls
    /// <see cref="IMqttWireHandler.OnConnectAsync"/> again with the same request, whose
    /// <see cref="MqttConnectRequest.AuthenticationData"/> is then the client's answer.
    /// </summary>
    /// <remarks>
    /// The whole exchange, every call of the host and every answer of the client, has the authentication deadline
    /// of one call, 10 seconds, and the cancellation token of each call fires at its end. A host may send one
    /// connection at most 8 challenges. One more, or a challenge for a client whose CONNECT named no method, is the
    /// host's mistake: the client is refused with CONNACK 0x83 and the mistake is logged as an error.
    /// </remarks>
    /// <param name="authenticationData">
    /// The Authentication Data of the challenge, at most 2,048 bytes; empty sends none. The server copies it before
    /// this call's <see cref="IMqttWireHandler.OnConnectAsync"/> has been answered, so the caller may reuse the
    /// memory once the handler is called again.
    /// </param>
    /// <param name="state">
    /// An object of the host's for this exchange, or <see langword="null"/>; it comes back as
    /// <see cref="MqttConnectRequest.AuthenticationState"/> in the next call, and nowhere else. The server never
    /// looks at it.
    /// </param>
    /// <returns>
    /// A challenge: neither an acceptance nor a refusal.
    /// </returns>
    /// <exception cref="ArgumentException">
    /// The authentication data is over 2,048 bytes.
    /// </exception>
    public static MqttConnectResult Continue(ReadOnlyMemory<byte> authenticationData, object? state = null)
    {
        ThrowIfTooLong(authenticationData.Length, nameof(authenticationData));
        return new MqttConnectResult(reasonCode: MqttReasonCode.ContinueAuthentication, reasonString: null,
            state: state, userProperties: null, authenticationData: authenticationData);
    }

    /// <summary>
    /// Throws when the host's Authentication Data is longer than the server sends.
    /// </summary>
    /// <param name="length">
    /// The number of bytes of the data.
    /// </param>
    /// <param name="paramName">
    /// The caller's argument that holds the data, named by the exception.
    /// </param>
    /// <exception cref="ArgumentException">
    /// The data is over <see cref="ServerLimits.MaxAuthenticationDataBytes"/> bytes.
    /// </exception>
    private static void ThrowIfTooLong(int length, string paramName)
    {
        if (length > ServerLimits.MaxAuthenticationDataBytes)
        {
            throw new ArgumentException(
                message: $"The authentication data is over {ServerLimits.MaxAuthenticationDataBytes} bytes.",
                paramName: paramName);
        }
    }

    /// <summary>
    /// Refuses the client; the server sends CONNACK with the reason code and closes the connection.
    /// </summary>
    /// <param name="reasonCode">
    /// The reason code, 0x80 or above.
    /// </param>
    /// <param name="reasonString">
    /// A human-readable reason, or <see langword="null"/>; it is cut to 256 UTF-8 bytes.
    /// </param>
    /// <returns>
    /// A refusal.
    /// </returns>
    /// <exception cref="ArgumentOutOfRangeException">
    /// The reason code is below 0x80.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// The reason string holds U+0000 or an unpaired surrogate, which no packet can carry.
    /// </exception>
    public static MqttConnectResult Refuse(MqttReasonCode reasonCode, string? reasonString = null)
    {
        if ((byte)reasonCode < 0x80)
        {
            throw new ArgumentOutOfRangeException(paramName: nameof(reasonCode), actualValue: reasonCode,
                message: "A refusal needs a reason code of 0x80 or above.");
        }

        ReasonStrings.ThrowIfNotEncodable(reasonString: reasonString, paramName: nameof(reasonString));

        return new MqttConnectResult(reasonCode: reasonCode, reasonString: ReasonStrings.Cut(reasonString: reasonString),
            state: null, userProperties: null);
    }
}
