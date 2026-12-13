using System.Net;
using Microsoft.AspNetCore.Http;

namespace MqttWire.Server;

/// <summary>
/// The CONNECT of a client as the host needs it: client id, user name, password, the user properties the client
/// sent, the remote end point, whether the connection is secure, and the HTTP context of the WebSocket request.
/// It owns copies of what the CONNECT held, so it may be used across awaits inside
/// <see cref="IMqttWireHandler.OnConnectAsync"/>; the HTTP context is the request's own.
/// </summary>
/// <remarks>
/// A client that authenticates with a method (<see cref="MqttWireServerOptions.EnhancedAuthentication"/>) is one
/// request for its whole exchange: the same object comes to every call of
/// <see cref="IMqttWireHandler.OnConnectAsync"/>, with <see cref="AuthenticationData"/> and
/// <see cref="AuthenticationState"/> replaced before each call after the first, once the call before it has
/// returned.
/// </remarks>
public sealed class MqttConnectRequest
{
    /// <summary>
    /// The Authentication Data of the current step, an array of the request's own; empty for none.
    /// </summary>
    private byte[] _authenticationData = [];

    /// <summary>
    /// Creates a request.
    /// </summary>
    /// <param name="clientId">
    /// The client identifier.
    /// </param>
    /// <param name="userName">
    /// The user name, or <see langword="null"/> when the client sent none.
    /// </param>
    /// <param name="password">
    /// The password, or <see langword="null"/> when the client sent none; the request keeps this array.
    /// </param>
    /// <param name="userProperties">
    /// The user properties the client sent; the request keeps this list.
    /// </param>
    /// <param name="remoteEndPoint">
    /// The remote end point, or <see langword="null"/> when it is not known.
    /// </param>
    /// <param name="isSecure">
    /// Whether the connection is secure.
    /// </param>
    /// <param name="httpContext">
    /// The context of the WebSocket request.
    /// </param>
    internal MqttConnectRequest(string clientId, string? userName, byte[]? password,
        IReadOnlyList<MqttWireUserProperty> userProperties, IPEndPoint? remoteEndPoint, bool isSecure,
        HttpContext httpContext)
    {
        ClientId = clientId;
        UserName = userName;
        HasPassword = password is not null;
        Password = password;
        UserProperties = userProperties;
        RemoteEndPoint = remoteEndPoint;
        IsSecure = isSecure;
        HttpContext = httpContext;
    }

    /// <summary>
    /// Gets the client identifier the client sent: never empty, at most 256 UTF-8 bytes, and without control
    /// characters (U+0001 to U+001F, U+007F to U+009F) or line and paragraph separators (U+2028, U+2029), so it can
    /// be written into a line of text as it is. The server assigns none: a CONNECT with an empty client identifier,
    /// or with one that breaks these rules, is refused with 0x85 before the host is asked.
    /// </summary>
    public string ClientId { get; }

    /// <summary>
    /// Gets the user name, or <see langword="null"/> when the client sent none.
    /// </summary>
    public string? UserName { get; }

    /// <summary>
    /// Gets a value indicating whether the client sent a password; an empty password is a password.
    /// </summary>
    public bool HasPassword { get; }

    /// <summary>
    /// Gets the password bytes; empty when the client sent none or an empty one (see <see cref="HasPassword"/>).
    /// </summary>
    public ReadOnlyMemory<byte> Password { get; }

    /// <summary>
    /// Gets the user properties the client sent, in order.
    /// </summary>
    public IReadOnlyList<MqttWireUserProperty> UserProperties { get; }

    /// <summary>
    /// Gets the remote end point, or <see langword="null"/> when it is not known.
    /// </summary>
    public IPEndPoint? RemoteEndPoint { get; }

    /// <summary>
    /// Gets a value indicating whether the CONNECT asked for a clean start: <see langword="false"/> when it asked to
    /// resume the session the server keeps for the client id. Whether a session is resumed is decided in the
    /// admission step, and <see cref="MqttWireConnection.SessionPresent"/> tells the host in
    /// <see cref="IMqttWireHandler.OnAdmit"/>.
    /// </summary>
    public bool CleanStart { get; internal init; } = true;

    /// <summary>
    /// Gets the Session Expiry Interval the CONNECT asked for, before the server caps it to
    /// <see cref="MqttWireServerOptions.MaxSessionExpiryInterval"/>; <see cref="TimeSpan.Zero"/> when it asked for
    /// none, and 4,294,967,295 seconds for a session that never expires.
    /// </summary>
    public TimeSpan SessionExpiryInterval { get; internal init; }

    /// <summary>
    /// Gets the Authentication Method the CONNECT named, from 1 to 256 bytes of UTF-8, or <see langword="null"/>
    /// when it named none: the client then authenticates with its user name and password, or with what the HTTP
    /// request carries. It is never set unless <see cref="MqttWireServerOptions.EnhancedAuthentication"/> is on. A
    /// host that does not know the method refuses it with
    /// <see cref="MqttReasonCode.BadAuthenticationMethod"/>.
    /// </summary>
    public string? AuthenticationMethod { get; internal init; }

    /// <summary>
    /// Gets the Authentication Data of the step the host is asked about: the CONNECT's in the first call of
    /// <see cref="IMqttWireHandler.OnConnectAsync"/>, then that of the client's answer to the last challenge
    /// (<see cref="MqttConnectResult.Continue"/>). It is empty when that packet carried none. The request owns the
    /// bytes, so they stay valid across awaits; the next step has an array of its own, so a host that needs one
    /// step's data in a later one keeps it, in <see cref="AuthenticationState"/> for example.
    /// </summary>
    public ReadOnlyMemory<byte> AuthenticationData => _authenticationData;

    /// <summary>
    /// Gets what the host handed to <see cref="MqttConnectResult.Continue"/> in its answer to the step before this
    /// one: <see langword="null"/> in the first call of <see cref="IMqttWireHandler.OnConnectAsync"/>, and when the
    /// host handed nothing. The server never looks at it.
    /// </summary>
    public object? AuthenticationState { get; private set; }

    /// <summary>
    /// Sets the Authentication Data of the step the host is asked about next, and the state the host handed over in
    /// its answer to the step before. Called by the connection between two calls of
    /// <see cref="IMqttWireHandler.OnConnectAsync"/>, never during one.
    /// </summary>
    /// <param name="authenticationData">
    /// The data of the CONNECT or of the client's AUTH, a copy the request keeps; empty for none.
    /// </param>
    /// <param name="state">
    /// What the host gave <see cref="MqttConnectResult.Continue"/>, or <see langword="null"/>.
    /// </param>
    internal void SetAuthenticationStep(ReadOnlySpan<byte> authenticationData, object? state)
    {
        _authenticationData = authenticationData.IsEmpty ? [] : authenticationData.ToArray();
        AuthenticationState = state;
    }

    /// <summary>
    /// Gets a value indicating whether the WebSocket request came over HTTPS, as the request itself says
    /// (<see cref="HttpRequest.IsHttps"/>).
    /// </summary>
    public bool IsSecure { get; }

    /// <summary>
    /// Gets the context of the WebSocket request: headers, cookies and the authenticated user. It is the request's
    /// own object, not a copy: it is valid only while the connection lives, so a host that needs something from it
    /// later takes it out during <see cref="IMqttWireHandler.OnConnectAsync"/>.
    /// </summary>
    public HttpContext HttpContext { get; }
}
