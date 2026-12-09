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
