using System.Net.WebSockets;
using MqttWire.Server;
using MqttWire.Server.Internal;

namespace MqttWire.Tests.Server;

/// <summary>
/// Tests of <see cref="MqttWireServerOptions.MaxConnections"/> (the design of the limits across connections, section
/// 4): a client past the limit is refused with CONNACK 0x97 before its host is asked, a takeover is never refused for
/// it, and the admission step settles two clients that both found a place.
/// </summary>
public sealed class ConnectionLimitTests
{
    /// <summary>
    /// The event id of the log entry for a client refused for the connection limit.
    /// </summary>
    private const int ConnectionLimitReachedEvent = 23;

    /// <summary>
    /// Proves that a client that connects while the server holds its limit of connections is refused with CONNACK 0x97
    /// and the limit's reason string, without <c>OnConnectAsync</c> or <c>OnAdmit</c> being called, gets no
    /// <c>OnClosed</c>, and is logged with event 23; the connection already admitted is untouched.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Connect_ServerFull_RefusesWith0x97BeforeTheHostIsAsked()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create(static options => options.MaxConnections = 1);
        TestConnection first = harness.Connect("c1");
        TestConnection second = harness.Accept();

        // Act
        second.Deliver(ServerPackets.ConnectFor("c2"));
        await second.RunEnded();

        // Assert
        second.TakeWritten().ShouldBe(
            ServerPackets.ConnAckRefused(MqttReasonCode.QuotaExceeded, MqttWireConnection.ConnectionLimitReason));
        second.Link.ClosedWith.ShouldBe(WebSocketCloseStatus.NormalClosure);
        harness.Handler.Calls.ShouldBe(["OnConnectAsync c1", "OnAdmit c1 replaces=-"]);
        harness.Log.EntriesNow().Where(static entry => entry.Id.Id == ConnectionLimitReachedEvent)
            .ShouldHaveSingleItem().Message.ShouldContain("c2");
        first.Connection.ShouldNotBeNull().StateNow.ShouldBe(ConnectionState.Active);
        first.TakeWritten().ShouldBeEmpty();
        harness.Server.ConnectionCount.ShouldBe(1);
        harness.Pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a client whose client id belongs to a connection the full server holds is admitted all the same:
    /// it takes that connection's place, which is sent DISCONNECT 0x8E, and the count stays at the limit.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Connect_ServerFullTakeover_IsAdmitted()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create(static options => options.MaxConnections = 1);
        TestConnection first = harness.Connect("c1");

        // Act
        TestConnection second = harness.Connect("c1");
        byte[] writtenToFirst = first.TakeWritten();
        first.Link.EndFromPeer();
        await first.RunEnded();

        // Assert
        writtenToFirst.ShouldBe(ServerPackets.Disconnect(MqttReasonCode.SessionTakenOver));
        harness.Handler.Calls.Where(static call => call.StartsWith("OnAdmit", StringComparison.Ordinal))
            .ShouldBe(["OnAdmit c1 replaces=-", "OnAdmit c1 replaces=c1"]);
        harness.Server.TryGetConnection("c1", out MqttWireConnection? found).ShouldBeTrue();
        found.ShouldBeSameAs(second.Connection);
        harness.Server.ConnectionCount.ShouldBe(1);
    }

    /// <summary>
    /// Proves that the place a closed connection frees is taken by the next client.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Connect_PlaceFreedByAClose_IsTakenByTheNextClient()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create(static options => options.MaxConnections = 1);
        TestConnection first = harness.Connect("c1");
        first.Link.EndFromPeer();
        await first.RunEnded();

        // Act
        TestConnection second = harness.Connect("c2");

        // Assert
        second.Connection.ShouldNotBeNull().StateNow.ShouldBe(ConnectionState.Active);
        harness.Server.ConnectionCount.ShouldBe(1);
        harness.ClosedCalls().ShouldBe(["OnClosed c1 ConnectionLost"]);
    }

    /// <summary>
    /// Proves that two clients that both find a place before their hosts answer, with one place left, are settled by
    /// the admission step: one is admitted, the other is refused there with CONNACK 0x97, without <c>OnAdmit</c>
    /// being called for it, and gets no <c>OnClosed</c>.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Admit_LastPlaceTakenWhileTheHostDecided_RefusesInTheAdmissionStep()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create(static options => options.MaxConnections = 1);
        TaskCompletionSource<MqttConnectResult> release = new(TaskCreationOptions.RunContinuationsAsynchronously);
        harness.Handler.Connect = (_, _) => new ValueTask<MqttConnectResult>(release.Task);
        TestConnection first = harness.Accept();
        TestConnection second = harness.Accept();
        first.Deliver(ServerPackets.ConnectFor("c1"));
        second.Deliver(ServerPackets.ConnectFor("c2"));

        // Act
        release.SetResult(MqttConnectResult.Accept());
        Task refusedRun = await Task.WhenAny(first.Run, second.Run).Within("The refused connection's run");
        TestConnection refused = ReferenceEquals(refusedRun, first.Run) ? first : second;
        TestConnection admitted = ReferenceEquals(refused, first) ? second : first;
        await admitted.WhenSendPathIdleAsync().Within("The admitted connection's CONNACK");
        admitted.Link.EndFromPeer();
        await admitted.RunEnded();

        // Assert
        refused.TakeWritten().ShouldBe(
            ServerPackets.ConnAckRefused(MqttReasonCode.QuotaExceeded, MqttWireConnection.ConnectionLimitReason));
        admitted.TakeWritten().ShouldBe(ServerPackets.ConnAck);
        harness.Handler.Calls.Count(static call => call.StartsWith("OnConnectAsync", StringComparison.Ordinal))
            .ShouldBe(2);
        harness.Handler.Calls.Count(static call => call.StartsWith("OnAdmit", StringComparison.Ordinal)).ShouldBe(1);
        harness.ClosedCalls().ShouldHaveSingleItem();
        harness.Log.EntriesNow().Count(static entry => entry.Id.Id == ConnectionLimitReachedEvent).ShouldBe(1);
        harness.Server.ConnectionCount.ShouldBe(0);
        harness.Pool.Outstanding.ShouldBe(0);
    }

    /// <summary>
    /// Proves that with no limit the server reads nothing of the table before asking the host, and admits any number
    /// of connections.
    /// </summary>
    [Fact]
    public void Connect_NoLimit_AdmitsEveryClient()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();

        // Act
        for (int i = 0; i < 20; i++)
        {
            harness.Connect($"c{i}");
        }

        // Assert
        harness.Server.Options.MaxConnections.ShouldBeNull();
        harness.Server.HasPlaceFor("c99").ShouldBeTrue();
        harness.Server.ConnectionCount.ShouldBe(20);
    }
}
