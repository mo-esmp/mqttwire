using System.Runtime.CompilerServices;
using MqttWire.Tests.Codec;
using MqttWire.Tests.Link;

namespace MqttWire.Tests.Client;

/// <summary>
/// Tests of enhanced authentication in the reconnecting client: the exchange runs on every connection, with the
/// options of that attempt, and an exchange the application cannot answer is reported and tried again.
/// </summary>
public sealed class ReconnectAuthenticationTests
{
    /// <summary>
    /// The first back-off: half of the default initial delay of 1 s doubled by a jitter of 0.5.
    /// </summary>
    private static readonly TimeSpan s_initial = TimeSpan.FromMilliseconds(500);

    /// <summary>
    /// The CONNECT of the harness's default options with the Authentication Method "m".
    /// </summary>
    private static readonly byte[] s_connect = Hex.Parse(
        "10 21 00 04 4D 51 54 54 05 C2 00 0F 0C 21 04 00 27 00 10 00 00 15 00 01 6D 00 02 63 31 00 01 75 00 01 70");

    /// <summary>
    /// The server's challenge: AUTH 0x18 with method "m" and data <c>A1</c>.
    /// </summary>
    private static readonly byte[] s_challenge = Hex.Parse("F0 0A 18 08 15 00 01 6D 16 00 01 A1");

    /// <summary>
    /// A CONNACK that accepts the connection, names the method "m" and carries the data <c>09 08</c>.
    /// </summary>
    private static readonly byte[] s_connAck = Hex.Parse("20 0C 00 00 09 15 00 01 6D 16 00 02 09 08");

    /// <summary>
    /// Proves the reconnecting client runs the exchange on its first connection and again on the next one, each
    /// with the callback of that attempt's options, and hands the server's last word to <c>StartAsync</c>.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Reconnect_OptionsNameAMethod_RunsTheExchangeOnEveryConnection()
    {
        // Arrange
        List<int> answeredBy = [];
        ReconnectHarness harness = ReconnectHarness.Create((call, _) => ValueTask.FromResult(
            WithMethod(_ =>
            {
                lock (answeredBy)
                {
                    answeredBy.Add(call);
                }

                return new byte[] { 0x01, 0x02 };
            })));
        Task<MqttConnectAck> start = harness.Client.StartAsync();
        MemoryLink first = await harness.LinkAsync(1);
        first.Deliver([.. s_challenge, .. s_connAck]);
        MqttConnectAck ack = await start.WaitAsync(ReconnectHarness.Timeout);

        // Act
        first.EndFromPeer();
        await harness.AdvanceAsync(s_initial);
        MemoryLink second = await harness.LinkAsync(2);
        second.Deliver([.. s_challenge, .. s_connAck]);
        await harness.Log.WhenAsync("connected again");

        // Assert
        ack.IsConnected.ShouldBeTrue();
        ack.AuthenticationMethod.ShouldBe("m");
        ack.AuthenticationData.ToArray().ShouldBe([0x09, 0x08]);
        ReconnectHarness.Packets(first.TakeWritten())[..2].ShouldBe([s_connect, KnownPackets.AuthContinue]);
        ReconnectHarness.Packets(second.TakeWritten()).ShouldBe([s_connect, KnownPackets.AuthContinue]);
        lock (answeredBy)
        {
            answeredBy.ShouldBe([1, 2]);
        }

        await harness.StopAsync();
    }

    /// <summary>
    /// Proves an exchange the application's callback cannot answer is a failed attempt and not the end: the
    /// exception goes to <c>OnCallbackError</c>, and the next attempt follows after the back-off and connects.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Reconnect_CallbackThrowsInAnExchange_ReportsItAndTriesAgain()
    {
        // Arrange
        ReconnectHarness harness = ReconnectHarness.Create((call, _) => ValueTask.FromResult(
            WithMethod(_ => call == 1
                ? throw new InvalidOperationException("The application cannot answer.")
                : new byte[] { 0x01, 0x02 })));
        Task<MqttConnectAck> start = harness.Client.StartAsync();
        MemoryLink first = await harness.LinkAsync(1);

        // Act
        first.Deliver(s_challenge);
        first.EndFromPeer();
        await harness.AdvanceAsync(s_initial);
        MemoryLink second = await harness.LinkAsync(2);
        second.Deliver([.. s_challenge, .. s_connAck]);
        MqttConnectAck ack = await start.WaitAsync(ReconnectHarness.Timeout);

        // Assert
        ack.IsConnected.ShouldBeTrue();
        harness.Log.Events.ShouldBe(["error InvalidOperationException", "connected first"]);
        harness.AttemptTimes().ShouldBe([TimeSpan.Zero, s_initial]);
        ReconnectHarness.Packets(first.TakeWritten()).ShouldBe([s_connect, Hex.Parse("E0 01 83")]);
        await harness.StopAsync();
    }

    /// <summary>
    /// Proves a server that does not know the method (CONNACK 0x8C) stops the reconnecting client on its first
    /// attempt, as the same CONNECT would be refused again, and that the refusal is what <c>StartAsync</c> returns.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task StartAsync_BadAuthenticationMethod_ReturnsTheRefusalAndStops()
    {
        // Arrange
        ReconnectHarness harness = ReconnectHarness.Create(static (_, _) => ValueTask.FromResult(WithMethod(onAuthenticate: null)));
        Task<MqttConnectAck> start = harness.Client.StartAsync();
        MemoryLink link = await harness.LinkAsync(1);

        // Act
        link.Deliver(ReconnectHarness.ConnAck(0x8C));
        link.EndFromPeer();
        MqttConnectAck ack = await start.WaitAsync(ReconnectHarness.Timeout);
        await harness.Client.Running.WaitAsync(ReconnectHarness.Timeout);
        harness.Time.Advance(TimeSpan.FromHours(1));

        // Assert
        ack.Failure.ShouldBe(MqttClientCloseReason.ConnectRefused);
        ack.ReasonCode.ShouldBe(MqttReasonCode.BadAuthenticationMethod);
        harness.Log.Events.ShouldBe(["stopped BadAuthenticationMethod"]);
        harness.Connector.Attempts.Count.ShouldBe(1);
        await harness.StopAsync();
    }

    /// <summary>
    /// Proves a reconnecting client does not keep the result of its start: once the caller has dropped it, the
    /// first connection's CONNACK, with its copy of the server's Authentication Data, can be collected while that
    /// connection is still up.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task StartAsync_ResultDroppedByTheCaller_IsNotKeptByTheReconnectingClient()
    {
        // Arrange
        ReconnectHarness harness = ReconnectHarness.Create((_, _) => ValueTask.FromResult(
            WithMethod(static _ => new byte[] { 0x01, 0x02 })));

        // Act
        WeakReference<MqttConnectAck> result = await StartAndDropAsync(harness);

        // Assert: the client's run may still be on its way out of the method that held the CONNACK, so collect
        // until it is.
        (await result.IsCollectedWithinLimit()).ShouldBeTrue();
        harness.Log.Events.ShouldBe(["connected first"]);
        await harness.StopAsync();
    }

    /// <summary>
    /// Starts the harness's client, completes its first connection with a CONNACK that carries Authentication Data,
    /// and keeps nothing of the result but a weak reference; in a method of its own, so that no local of the test
    /// holds the result.
    /// </summary>
    /// <param name="harness">
    /// The harness, not yet started.
    /// </param>
    /// <returns>
    /// A weak reference to the result of the start.
    /// </returns>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static async Task<WeakReference<MqttConnectAck>> StartAndDropAsync(ReconnectHarness harness)
    {
        Task<MqttConnectAck> start = harness.Client.StartAsync();
        MemoryLink link = await harness.LinkAsync(1);
        link.Deliver([.. s_challenge, .. s_connAck]);
        MqttConnectAck ack = await start.WaitAsync(ReconnectHarness.Timeout);
        ack.IsConnected.ShouldBeTrue();
        return new WeakReference<MqttConnectAck>(ack);
    }

    /// <summary>
    /// The harness's default options with the Authentication Method "m" and a callback.
    /// </summary>
    /// <param name="onAuthenticate">
    /// The callback that answers the server's challenges, or <see langword="null"/> for none.
    /// </param>
    /// <returns>
    /// The options of one attempt.
    /// </returns>
    private static MqttWireClientOptions WithMethod(MqttAuthenticationHandler? onAuthenticate) => new()
    {
        Uri = new Uri("ws://test/mqtt"),
        ClientId = "c1",
        UserName = "u",
        Password = "p",
        KeepAlive = TimeSpan.FromSeconds(15),
        AuthenticationMethod = "m",
        OnAuthenticate = onAuthenticate,
    };
}
