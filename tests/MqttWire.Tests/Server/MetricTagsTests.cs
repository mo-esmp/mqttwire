using System.Text;
using MqttWire.Server;
using MqttWire.Server.Internal;

namespace MqttWire.Tests.Server;

/// <summary>
/// Tests of the values of the tags of the server's metrics (the design of metrics, 5.3): each is a name from a fixed
/// list, in snake case, and never anything a client or a host wrote.
/// </summary>
public sealed class MetricTagsTests
{
    /// <summary>
    /// Proves that every reason a host can be told an admitted connection ended with is tagged with its name in snake
    /// case.
    /// </summary>
    [Fact]
    public void GetCloseReason_EveryReason_IsItsNameInSnakeCase()
    {
        // Arrange
        MqttCloseReason[] reasons = Enum.GetValues<MqttCloseReason>();

        // Act
        Dictionary<MqttCloseReason, string> tags =
            reasons.ToDictionary(static reason => reason, MetricTags.GetCloseReason);

        // Assert
        foreach (MqttCloseReason reason in reasons)
        {
            tags[reason].ShouldBe(ToSnakeCase(reason.ToString()), reason.ToString());
        }
    }

    /// <summary>
    /// Proves that every byte a reason code can hold is tagged from the list: no tag below <c>0x80</c>, the name in
    /// snake case of a code MQTT defines, and <c>_OTHER</c> for any other.
    /// </summary>
    [Fact]
    public void GetReasonCode_EveryByte_IsFromTheList()
    {
        // Arrange
        int defined = 0;

        for (int value = 0; value <= byte.MaxValue; value++)
        {
            MqttReasonCode code = (MqttReasonCode)value;

            // Act
            string? tag = MetricTags.GetReasonCode(code);

            // Assert
            if (value < 0x80)
            {
                tag.ShouldBeNull($"0x{value:X2}");
            }
            else if (Enum.IsDefined(code))
            {
                defined++;
                tag.ShouldBe(ToSnakeCase(code.ToString()), $"0x{value:X2}");
            }
            else
            {
                tag.ShouldBe("_OTHER", $"0x{value:X2}");
            }
        }

        defined.ShouldBe(35);
        MetricTags.GetReasonCode(MqttReasonCode.QoSNotSupported).ShouldBe("qos_not_supported");
        MetricTags.GetReasonCode(MqttReasonCode.BadUserNameOrPassword).ShouldBe("bad_user_name_or_password");
    }

    /// <summary>
    /// Proves that every cause that can end a connection before its admission is tagged with the value the table of
    /// 5.3 gives it, a fault of the send path and of the run both as <c>server_fault</c>, so the eleven values of the
    /// table are all there; and that a cause which cannot end a connection before its admission, or that is no cause
    /// at all, is <c>server_fault</c> too, so the value is always from the list.
    /// </summary>
    [Fact]
    public void GetRefusalReason_EveryCauseBeforeAdmission_IsTheTablesValue()
    {
        // Arrange
        (CloseCause Cause, string Expected)[] table =
        [
            (CloseCause.RefusedByHost, "refused_by_host"),
            (CloseCause.ConnectionLimitReached, "connection_limit_reached"),
            (CloseCause.AuthenticationTimedOut, "authentication_timed_out"),
            (CloseCause.AuthenticationExchangeTimedOut, "authentication_exchange_timed_out"),
            (CloseCause.ConnectTimedOut, "connect_timed_out"),
            (CloseCause.HandlerThrew, "handler_threw"),
            (CloseCause.MalformedPacket, "malformed_packet"),
            (CloseCause.ProtocolError, "protocol_error"),
            (CloseCause.ClosedByHost, "closed_by_host"),
            (CloseCause.ServerStopping, "server_stopping"),
            (CloseCause.SendPathFaulted, "server_fault"),
            (CloseCause.RunFaulted, "server_fault"),
            (CloseCause.KeepAliveTimedOut, "server_fault"),
            (CloseCause.SessionMoved, "server_fault"),
            ((CloseCause)200, "server_fault"),
        ];

        // Act
        List<string> tags = [.. table.Select(static row => MetricTags.GetRefusalReason(row.Cause))];

        // Assert
        tags.ShouldBe([.. table.Select(static row => row.Expected)]);
        tags.Distinct(StringComparer.Ordinal).Count().ShouldBe(11);
    }

    /// <summary>
    /// Turns the name of an enum value into snake case, as the design spells the tags: a word begins at each capital,
    /// and <c>QoS</c> is one word.
    /// </summary>
    /// <param name="name">
    /// The name, in Pascal case.
    /// </param>
    /// <returns>
    /// The name in snake case.
    /// </returns>
    private static string ToSnakeCase(string name)
    {
        string words = name.Replace("QoS", "Qos", StringComparison.Ordinal);
        StringBuilder snake = new(words.Length + 8);
        for (int i = 0; i < words.Length; i++)
        {
            char c = words[i];
            if (char.IsUpper(c))
            {
                if (i > 0)
                {
                    snake.Append('_');
                }

                snake.Append(char.ToLowerInvariant(c));
            }
            else
            {
                snake.Append(c);
            }
        }

        return snake.ToString();
    }
}
