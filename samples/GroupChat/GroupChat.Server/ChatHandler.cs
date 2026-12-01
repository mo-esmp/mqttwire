using MqttWire;
using MqttWire.Server;

namespace GroupChat.Server;

/// <summary>
/// The chat's host code, all of it: a group is a topic of the form <c>groups/&lt;name&gt;</c>, joining a group is
/// subscribing to its topic, and a message published to a group goes to every member, the sender included.
/// MqttWire handles the connections and the protocol; who may connect, what may be subscribed to and who may
/// publish is decided here, and an <see cref="MqttTopicRouter"/> keeps who is in which group and sends each message
/// to its members (design 6.10).
/// </summary>
/// <param name="logger">
/// Where joining and leaving is logged.
/// </param>
internal sealed class ChatHandler(ILogger<ChatHandler> logger) : IMqttWireHandler
{
    /// <summary>
    /// What every group's topic starts with.
    /// </summary>
    private const string GroupPrefix = "groups/";

    /// <summary>
    /// The longest group name, in characters. Without a bound a client could make the table hold topics of up to
    /// 64 KB each.
    /// </summary>
    private const int MaxGroupNameLength = 64;

    /// <summary>
    /// Who is in which group. The handler keeps nothing else about a subscription, and takes no lock of its own.
    /// </summary>
    private readonly MqttTopicRouter _groups = new();

    /// <summary>
    /// Accepts every client that gives a name as its user name; a real host would check a password or a token
    /// here, and may take its time doing so. The connection's state is the member's name.
    /// </summary>
    /// <param name="request">
    /// The CONNECT.
    /// </param>
    /// <param name="cancellationToken">
    /// Not used: the answer is immediate.
    /// </param>
    /// <returns>
    /// The acceptance with the name as the connection's state, or a refusal with
    /// <see cref="MqttReasonCode.BadUserNameOrPassword"/> when the name is missing or blank.
    /// </returns>
    public ValueTask<MqttConnectResult> OnConnectAsync(MqttConnectRequest request, CancellationToken cancellationToken) =>
        ValueTask.FromResult(string.IsNullOrWhiteSpace(request.UserName)
            ? MqttConnectResult.Refuse(MqttReasonCode.BadUserNameOrPassword, "A name is required.")
            : MqttConnectResult.Accept(state: request.UserName));

    /// <summary>
    /// Lets every connection in; a new connection with a client id that is in use takes the old one over.
    /// </summary>
    /// <param name="connection">
    /// The new connection.
    /// </param>
    /// <param name="replaces">
    /// The connection that has the client id now, or <see langword="null"/>.
    /// </param>
    /// <returns>
    /// <see cref="MqttAdmitResult.Accepted"/>, always.
    /// </returns>
    public MqttAdmitResult OnAdmit(MqttWireConnection connection, MqttWireConnection? replaces) =>
        MqttAdmitResult.Accepted;

    /// <summary>
    /// Joins a group: the host's check first, then the router. Every filter that is not a group's topic, a wildcard
    /// included, is refused and changes nothing.
    /// </summary>
    /// <param name="connection">
    /// The subscribing connection.
    /// </param>
    /// <param name="topicFilter">
    /// The filter the client asked for.
    /// </param>
    /// <param name="options">
    /// What the client asked for the filter, which is passed on to the router as it is. The server lowers a grant
    /// above its own highest QoS, and lowers the QoS of every delivery the same way, so the router can remember the
    /// QoS that was asked. The router also keeps the subscription's No Local, for <see cref="OnPublish"/>.
    /// </param>
    /// <returns>
    /// The grant, or <see cref="MqttSubscribeResult.NotAuthorized"/> for a filter that is not a group's topic.
    /// </returns>
    public MqttSubscribeResult OnSubscribe(MqttWireConnection connection, string topicFilter,
        MqttSubscribeOptions options)
    {
        if (!IsGroupTopic(topicFilter) || !_groups.Subscribe(connection, topicFilter, options))
        {
            return MqttSubscribeResult.NotAuthorized;
        }

        logger.LogInformation("{Name} joined {Group}.", GetName(connection), topicFilter);
        return MqttSubscribeResult.Granted(options.QoS);
    }

    /// <summary>
    /// Leaves a group; a filter the connection had not joined changes nothing.
    /// </summary>
    /// <param name="connection">
    /// The connection that unsubscribed.
    /// </param>
    /// <param name="topicFilter">
    /// The filter it unsubscribed from.
    /// </param>
    public void OnUnsubscribe(MqttWireConnection connection, string topicFilter)
    {
        if (_groups.Unsubscribe(connection, topicFilter))
        {
            logger.LogInformation("{Name} left {Group}.", GetName(connection), topicFilter);
        }
    }

    /// <summary>
    /// Sends a message to every member of the group it was published to, the sender included unless its
    /// subscription asked for No Local. The host's part is the check; the router does what a host most easily gets
    /// wrong: it copies the payload once, because it is valid only during this call, sends each member the message
    /// at no higher QoS than its subscription asked for, and holds no lock while it sends, so a slow member delays
    /// nobody. The chat keeps no retained message: it never calls the router's <c>Retain</c>.
    /// </summary>
    /// <param name="connection">
    /// The publishing connection.
    /// </param>
    /// <param name="publish">
    /// The message, valid only during this call.
    /// </param>
    /// <returns>
    /// <see cref="MqttPublishResult.Accepted"/>, or a refusal with <see cref="MqttReasonCode.NotAuthorized"/> when
    /// the sender has not joined the group; nothing is sent then.
    /// </returns>
    public MqttPublishResult OnPublish(MqttWireConnection connection, in MqttPublish publish)
    {
        // Only a group's topic can be subscribed to, so a sender that is subscribed to the topic is a member of
        // the group. The topic is looked up by its bytes: no string is made for a publish.
        if (!_groups.IsSubscribed(connection, publish.Topic))
        {
            return MqttPublishResult.Refuse(MqttReasonCode.NotAuthorized, "Join the group before you send to it.");
        }

        _groups.PublishFrom(connection, publish);
        return MqttPublishResult.Accepted;
    }

    /// <summary>
    /// Takes the connection that ended out of every group it had joined. A host that uses a router calls this for
    /// every connection: the router keeps a member, and sends to it, until it is removed.
    /// </summary>
    /// <param name="connection">
    /// The connection that ended.
    /// </param>
    /// <param name="reason">
    /// Why it ended.
    /// </param>
    public void OnClosed(MqttWireConnection connection, MqttCloseReason reason)
    {
        _groups.Remove(connection);
        logger.LogInformation("{Name} disconnected: {Reason}.", GetName(connection), reason);
    }

    /// <summary>
    /// Tells whether a topic filter is a group's topic: <c>groups/</c> followed by a name of 1 to
    /// <see cref="MaxGroupNameLength"/> characters that holds no further level and no wildcard.
    /// </summary>
    /// <param name="topicFilter">
    /// The filter, which the server has already checked to be a valid MQTT topic filter.
    /// </param>
    /// <returns>
    /// <see langword="true"/> for a group's topic.
    /// </returns>
    private static bool IsGroupTopic(string topicFilter) =>
        topicFilter.StartsWith(GroupPrefix, StringComparison.Ordinal)
        && topicFilter.Length > GroupPrefix.Length
        && topicFilter.Length <= GroupPrefix.Length + MaxGroupNameLength
        && topicFilter.AsSpan(GroupPrefix.Length).IndexOfAny('/', '+', '#') < 0;

    /// <summary>
    /// Gets the name of the member a connection stands for, which <see cref="OnConnectAsync"/> made its state.
    /// </summary>
    /// <param name="connection">
    /// A connection this handler accepted.
    /// </param>
    /// <returns>
    /// The name.
    /// </returns>
    private static string GetName(MqttWireConnection connection) =>
        (string)connection.State!; // OnConnectAsync accepts only with this state, and only an accepted connection reaches the other calls.
}
