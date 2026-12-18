using MqttWire.Server;
using MqttWire.Server.Internal;
using MqttWire.Tests.Client;
using MqttWire.Tests.Codec;

namespace MqttWire.Tests.Server;

/// <summary>
/// The scenarios that end a connection each way the log names (design 6.12, events 1 to 18), keyed by the event id of
/// the end: one for each reason, shared by the tests of the log and of the metrics.
/// </summary>
internal static class EndScenarios
{
    /// <summary>
    /// Gives the options the harness of a scenario needs.
    /// </summary>
    /// <param name="eventId">
    /// The event id of the end.
    /// </param>
    /// <returns>
    /// For event 10, at most 3 waiting messages; <see langword="null"/>, the default options, for every other.
    /// </returns>
    public static Action<MqttWireServerOptions>? Configure(int eventId) =>
        eventId == 10 ? static options => options.MaxOutgoingMessages = 3 : null;

    /// <summary>
    /// Drives one connection to the end whose event id is given, through the scenario of the earlier tests that ends
    /// it that way, and waits until its run has completed.
    /// </summary>
    /// <param name="harness">
    /// The harness, made with the options of <see cref="Configure"/> for the same event id.
    /// </param>
    /// <param name="eventId">
    /// The event id of the end.
    /// </param>
    /// <returns>
    /// A task that completes when the connection is Closed.
    /// </returns>
    public static async Task EndAsync(ServerHarness harness, int eventId)
    {
        TestConnection connection;
        switch (eventId)
        {
            case 1:
                connection = harness.Connect();
                connection.Deliver(Hex.Parse("FF FF FF FF FF"));
                break;

            case 2:
                connection = harness.Connect();
                connection.Deliver(Hex.Parse("82 81 80 01 00 01 00"));
                break;

            case 3:
                harness.Handler.Connect = static (_, _) =>
                    ValueTask.FromResult(MqttConnectResult.Refuse(MqttReasonCode.BadUserNameOrPassword, "no"));
                connection = harness.Accept();
                connection.Deliver(ServerPackets.Connect);
                break;

            case 4:
                TaskCompletionSource<MqttConnectResult> never = new();
                harness.Handler.Connect = (_, _) => new ValueTask<MqttConnectResult>(never.Task);
                connection = harness.Accept();
                connection.Deliver(ServerPackets.Connect);
                harness.Advance(ServerLimits.AuthenticationDeadline);
                break;

            case 5:
                connection = harness.Accept();
                connection.Deliver(ServerPackets.Connect.AsSpan(0, 8));
                harness.Advance(ServerLimits.ConnectDeadline);
                break;

            case 6:
                connection = harness.Connect();
                harness.Advance(TimeSpan.FromSeconds(46));
                connection.Link.EndFromPeer();
                break;

            case 7:
                connection = harness.Connect();
                connection.Deliver(Hex.Parse("32 0A 00"));
                harness.Advance(ServerLimits.PartialPacketDeadline);
                connection.Link.EndFromPeer();
                break;

            case 8:
                connection = harness.Connect();
                connection.Link.HoldWrites();
                connection.Connection.ShouldNotBeNull().TrySend(ServerHarness.Topic, "m1"u8.ToArray(), MqttQoS.AtMostOnce);
                harness.Advance(TimeSpan.FromSeconds(16));
                connection.CompleteHeldWrites(new IOException("The socket was aborted."));
                break;

            case 9:
                connection = harness.Connect();
                connection.Connection.ShouldNotBeNull().TrySend(ServerHarness.Topic, "hi"u8.ToArray(), MqttQoS.AtLeastOnce);
                harness.Advance(ServerLimits.AcknowledgementDeadline);
                connection.Link.EndFromPeer();
                break;

            case 10:
                connection = harness.Connect();
                connection.Link.HoldWrites();
                for (int i = 1; i <= 5; i++)
                {
                    connection.Connection.ShouldNotBeNull().TrySend(ServerHarness.Topic, "hi"u8.ToArray(), MqttQoS.AtMostOnce);
                }

                connection.CompleteHeldWrites(new IOException("The socket was aborted."));
                break;

            case 11:
                connection = harness.Connect();
                for (int identifier = 1; identifier <= 257; identifier++)
                {
                    connection.Deliver(ServerPackets.BuildPublish(MqttQoS.ExactlyOnce, "a/b"u8, (ushort)identifier,
                        properties: [], "hi"u8));
                }

                break;

            case 12:
                connection = harness.Connect();
                connection.Connection.ShouldNotBeNull().TrySend(ServerHarness.Topic, new byte[1_048_577], MqttQoS.AtMostOnce);
                connection.Link.EndFromPeer();
                break;

            case 13:
                connection = harness.Connect();
                harness.Connect();
                connection.Link.EndFromPeer();
                break;

            case 14:
                connection = harness.Connect();
                connection.Connection.ShouldNotBeNull().Close(MqttReasonCode.AdministrativeAction);
                connection.Link.EndFromPeer();
                break;

            case 15:
                harness.Handler.Publish = static (_, in _) => throw new InvalidOperationException("The host's bug.");
                connection = harness.Connect();
                connection.Deliver(ClientPackets.PublishQoS1);
                break;

            case 16:
                connection = harness.Connect();
                Task stop = harness.Server.StopAsync();
                connection.Link.EndFromPeer();
                await stop.Within("The server's stop");
                break;

            case 17:
                connection = harness.Connect();
                connection.Deliver(ClientPackets.Disconnect);
                break;

            default:
                connection = harness.Connect();
                connection.Link.EndFromPeer();
                break;
        }

        await connection.RunEnded();
    }
}
