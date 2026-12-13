using System.Net.WebSockets;

namespace MqttWire;

/// <summary>
/// The options of an <see cref="MqttWireClient"/>. They are checked when the client is created.
/// </summary>
public sealed class MqttWireClientOptions
{
    /// <summary>
    /// Gets the address of the server: an absolute <c>ws</c> or <c>wss</c> URI.
    /// </summary>
    public required Uri Uri { get; init; }

    /// <summary>
    /// Gets the client identifier: not empty, at most 65,535 bytes in UTF-8, and free of U+0000.
    /// </summary>
    public required string ClientId { get; init; }

    /// <summary>
    /// Gets the user name sent in CONNECT, or <see langword="null"/> for none.
    /// </summary>
    public string? UserName { get; init; }

    /// <summary>
    /// Gets the password sent in CONNECT, as UTF-8, or <see langword="null"/> for none.
    /// </summary>
    public string? Password { get; init; }

    /// <summary>
    /// Gets the Authentication Method the CONNECT names, which asks the server for enhanced authentication (MQTT 5,
    /// 4.12), or <see langword="null"/>, the default, for none: not empty, at most 65,535 bytes in UTF-8, and free
    /// of U+0000. With a method, the server may send challenges before its CONNACK, each answered by
    /// <see cref="OnAuthenticate"/>, and the CONNACK that accepts the connection must name the same method.
    /// </summary>
    public string? AuthenticationMethod { get; init; }

    /// <summary>
    /// Gets the Authentication Data the CONNECT carries, at most 65,535 bytes; empty, the default, for none. It
    /// needs an <see cref="AuthenticationMethod"/>. The client reads it when it connects, so the bytes must stay
    /// unchanged until then.
    /// </summary>
    public ReadOnlyMemory<byte> AuthenticationData { get; init; }

    /// <summary>
    /// Gets the callback that answers each challenge of the server's during enhanced authentication, or
    /// <see langword="null"/>, the default, for a method whose server sends none. It needs an
    /// <see cref="AuthenticationMethod"/>. A challenge that comes when there is no callback ends the connect with
    /// <see cref="MqttClientCloseReason.AuthenticationFailed"/>.
    /// </summary>
    /// <remarks>
    /// It runs on the read loop, within the connect's deadline of 10 seconds, which covers the link, every
    /// challenge and the CONNACK together. It must compute its answer and return, as a message handler must: the
    /// deadline cannot interrupt it, and <see cref="MqttWireClient.ConnectAsync"/> and the client's disposal wait
    /// for a callback that does not return. A client answers at most 16 challenges in one connect; one more ends
    /// the connect with <see cref="MqttClientCloseReason.AuthenticationFailed"/>. What the server sends last, with
    /// its CONNACK, goes to <see cref="OnAuthenticated"/> and is in <see cref="MqttConnectAck.AuthenticationData"/>.
    /// </remarks>
    public MqttAuthenticationHandler? OnAuthenticate { get; init; }

    /// <summary>
    /// Gets the callback that checks the server's last word of an enhanced authentication, the Authentication Data
    /// of the CONNACK that accepts the connection, or <see langword="null"/>, the default, for a method in which
    /// the server proves nothing. It needs an <see cref="AuthenticationMethod"/>. When it returns
    /// <see langword="false"/> or throws, the connect ends with
    /// <see cref="MqttClientCloseReason.AuthenticationFailed"/> and the client sends the server nothing but a
    /// DISCONNECT.
    /// </summary>
    /// <remarks>
    /// It runs on the read loop, as <see cref="OnAuthenticate"/> does, before the client is connected: before a
    /// <see cref="Session"/> is resumed and what it kept is sent again, and before
    /// <see cref="MqttWireClient.ConnectAsync"/> completes. A mechanism in which the server proves itself (the
    /// server's signature of SCRAM) is checked here, and not after the connect: a server that has not proved
    /// itself must not be sent the messages a session kept.
    /// </remarks>
    public MqttAuthenticatedHandler? OnAuthenticated { get; init; }

    /// <summary>
    /// Gets the keep-alive interval, from 1 to 65,535 seconds. A fraction is rounded up to whole seconds.
    /// </summary>
    public TimeSpan KeepAlive { get; init; } = TimeSpan.FromSeconds(15);

    /// <summary>
    /// Gets the largest packet the client accepts, from 4,096 to 268,435,460 bytes. Announced to the server.
    /// </summary>
    public int MaxIncomingPacketBytes { get; init; } = 1_048_576;

    /// <summary>
    /// Gets a callback that configures the WebSocket before it connects, or <see langword="null"/> for none.
    /// </summary>
    public Action<ClientWebSocketOptions>? ConfigureWebSocket { get; init; }

    /// <summary>
    /// Gets the handler for received messages, or <see langword="null"/> to ignore them.
    /// </summary>
    /// <remarks>
    /// It runs on the read loop, so it must not wait synchronously for a request to this client, such as
    /// <c>PublishAsync(…).GetAwaiter().GetResult()</c> at QoS 1 or 2: no acknowledgement is read while it runs, so
    /// the wait stalls until the acknowledgement deadline ends the connection. Starting a request without waiting
    /// for it is fine.
    /// </remarks>
    public MqttMessageHandler? OnMessage { get; init; }

    /// <summary>
    /// Gets the callback for the end of a connection that was reported as connected, or <see langword="null"/>.
    /// </summary>
    /// <remarks>
    /// It must not wait synchronously for <see cref="MqttWireClient.DisposeAsync"/>, such as
    /// <c>DisposeAsync().AsTask().Wait()</c>: the dispose completes only after <c>OnClosed</c> has returned, so the
    /// wait deadlocks. Starting the dispose without waiting for it is fine.
    /// </remarks>
    public Action<MqttClientCloseInfo>? OnClosed { get; init; }

    /// <summary>
    /// Gets the session the client connects with, kept across connections, or <see langword="null"/>, the default,
    /// for none: the client then asks for a clean start and keeps nothing, as a client without a session always has.
    /// One client at a time uses a session: <see cref="MqttWireClient.ConnectAsync"/> of a client whose session
    /// another client holds throws <see cref="InvalidOperationException"/>. A client holds it from its
    /// <see cref="MqttWireClient.ConnectAsync"/> until its connection has ended, before
    /// <see cref="OnClosed"/> is called.
    /// </summary>
    public MqttClientSession? Session { get; init; }
}
