using System.Text;
using MqttWire.Server;

namespace MqttWire.TestHost;

/// <summary>
/// A small host for the tests: every client may connect except the user name <c>refuse-me</c>, a subscription is to
/// an exact topic, and a message published to a topic goes to every connection subscribed to it, at the lower of the
/// publish's QoS and the QoS granted to the subscription (design 6.10). The sender gets its own message too, unless
/// its subscription asked for No Local. A shared subscription, <c>$share/{ShareName}/{topic}</c> of an exact topic,
/// makes the connection a member of a group, and each message to the topic goes to one member of each group, in
/// turn. A message published with the retain flag is kept as its topic's retained message and sent to a connection
/// that subscribes afterwards, as the subscription's options say; a member of a group is not sent it. When the
/// server's option for enhanced authentication is on, a CONNECT that names the method
/// <see cref="ChallengeMethod"/> is taken through one challenge and response, and any other method is refused.
/// </summary>
/// <remarks>
/// The table of subscriptions, the retained messages and the fan-out are an <see cref="MqttTopicRouter"/>'s, so the
/// handler holds no lock of
/// its own and keeps no state for a connection: the server calls <see cref="OnSubscribe"/>,
/// <see cref="OnUnsubscribe"/> and <see cref="OnPublish"/> for different connections at the same time, and the
/// router is safe for that.
/// </remarks>
public sealed class ExactTopicHandler : IMqttWireHandler
{
    /// <summary>
    /// The user name that is refused with <see cref="MqttReasonCode.BadUserNameOrPassword"/>.
    /// </summary>
    public const string RefusedUserName = "refuse-me";

    /// <summary>
    /// The Authentication Method the host knows: the challenge is <c>c:</c> followed by the CONNECT's
    /// Authentication Data, the answer it accepts is <c>r:</c> followed by the challenge, and its last word, with
    /// the CONNACK, is <c>ok</c>. A made-up method for the tests, with nothing secret about it.
    /// </summary>
    public const string ChallengeMethod = "MQTTWIRE-TEST";

    /// <summary>
    /// Who is subscribed to which topic.
    /// </summary>
    private readonly MqttTopicRouter _router = new(new MqttTopicRouterOptions { SharedSubscriptions = true });

    /// <summary>
    /// Accepts every client except one with the user name <see cref="RefusedUserName"/>, which is refused with
    /// <see cref="MqttReasonCode.BadUserNameOrPassword"/>. An accepted connection has no state. A client that names
    /// an Authentication Method is taken through the exchange of <see cref="ChallengeMethod"/>
    /// (<see cref="Authenticate"/>).
    /// </summary>
    /// <param name="request">
    /// The CONNECT.
    /// </param>
    /// <param name="cancellationToken">
    /// Not used: the answer is immediate.
    /// </param>
    /// <returns>
    /// The answer, completed.
    /// </returns>
    public ValueTask<MqttConnectResult> OnConnectAsync(MqttConnectRequest request, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(request);
        if (string.Equals(request.UserName, RefusedUserName, StringComparison.Ordinal))
        {
            return ValueTask.FromResult(MqttConnectResult.Refuse(MqttReasonCode.BadUserNameOrPassword));
        }

        return ValueTask.FromResult(request.AuthenticationMethod is null
            ? MqttConnectResult.Accept()
            : Authenticate(request));
    }

    /// <summary>
    /// One step of the exchange of <see cref="ChallengeMethod"/>. The first call sends the challenge and hands it
    /// over as the state of the exchange; the second, which the request's state tells apart, compares the client's
    /// answer with what the challenge calls for.
    /// </summary>
    /// <param name="request">
    /// The CONNECT, with the client's Authentication Data of this step.
    /// </param>
    /// <returns>
    /// A challenge, an acceptance with the data <c>ok</c>, or a refusal: bad authentication method for another
    /// method, not authorized for a wrong answer.
    /// </returns>
    private static MqttConnectResult Authenticate(MqttConnectRequest request)
    {
        if (!string.Equals(request.AuthenticationMethod, ChallengeMethod, StringComparison.Ordinal))
        {
            return MqttConnectResult.Refuse(MqttReasonCode.BadAuthenticationMethod);
        }

        if (request.AuthenticationState is not byte[] challenge)
        {
            challenge = [.. "c:"u8, .. request.AuthenticationData.Span];
            return MqttConnectResult.Continue(challenge, state: challenge);
        }

        ReadOnlySpan<byte> answer = request.AuthenticationData.Span;
        return answer.StartsWith("r:"u8) && answer[2..].SequenceEqual(challenge)
            ? MqttConnectResult.Accept(state: null, userProperties: null, authenticationData: "ok"u8.ToArray())
            : MqttConnectResult.Refuse(MqttReasonCode.NotAuthorized, "The answer to the challenge is wrong.");
    }

    /// <summary>
    /// Lets every connection in; one that replaces another takes over its client id.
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
    /// Grants a subscription to an exact topic at the QoS asked for, which the server lowers to its highest, and with
    /// the options asked for: the router sends the topic's retained message as the Retain Handling says, and keeps
    /// Retain As Published and No Local with the subscription. Subscribing again to the same topic replaces them. A
    /// shared subscription of an exact topic is granted the same way and makes the connection a member of its group;
    /// no retained message is sent for it. A filter the router does not keep, one with a wildcard, is refused with
    /// <see cref="MqttReasonCode.WildcardSubscriptionsNotSupported"/> and changes nothing.
    /// </summary>
    /// <param name="connection">
    /// The subscribing connection.
    /// </param>
    /// <param name="topicFilter">
    /// The filter, which must be an exact topic or a shared subscription of one.
    /// </param>
    /// <param name="options">
    /// What the client asked for the filter.
    /// </param>
    /// <returns>
    /// The grant at the QoS asked for, or the refusal.
    /// </returns>
    public MqttSubscribeResult OnSubscribe(MqttWireConnection connection, string topicFilter,
        MqttSubscribeOptions options) =>
        _router.Subscribe(connection, topicFilter, options)
            ? MqttSubscribeResult.Granted(options.QoS)
            : MqttSubscribeResult.Refuse(MqttReasonCode.WildcardSubscriptionsNotSupported,
                "Only exact topics, and shared subscriptions of them, can be subscribed to.");

    /// <summary>
    /// Forgets the connection's subscription to the topic, or its membership of the group of a shared filter; a filter
    /// it was not subscribed to changes nothing.
    /// </summary>
    /// <param name="connection">
    /// The connection that unsubscribed.
    /// </param>
    /// <param name="topicFilter">
    /// The topic.
    /// </param>
    public void OnUnsubscribe(MqttWireConnection connection, string topicFilter) =>
        _router.Unsubscribe(connection, topicFilter);

    /// <summary>
    /// Keeps a message with the retain flag as its topic's retained message, and sends the message to every
    /// connection subscribed to its topic and to one member of each of its groups, at the lower of the publish's QoS
    /// and the granted QoS; the sender gets it too, unless its subscription asked for No Local. The message keeps its properties, unaltered, and what is left
    /// of its lifetime, live and retained; one whose lifetime is 0 is sent to nobody. The router copies the payload
    /// and sends with no lock held; a
    /// recipient that closed meanwhile is skipped, and one that cannot take the message (too large, evicted) is
    /// closed by the server while the others still get it.
    /// </summary>
    /// <param name="connection">
    /// The publishing connection.
    /// </param>
    /// <param name="publish">
    /// The message, valid only during this call.
    /// </param>
    /// <returns>
    /// <see cref="MqttPublishResult.Accepted"/>; or a refusal with <see cref="MqttReasonCode.QuotaExceeded"/> for a
    /// retained message the router has no room for, which is then sent to nobody: the message that was kept for the
    /// topic stays what a later subscriber is sent.
    /// </returns>
    public MqttPublishResult OnPublish(MqttWireConnection connection, in MqttPublish publish)
    {
        // Stored before it is sent on, so a connection that subscribes at this moment gets it one way or the other.
        if (_router.Retain(publish) == MqttRetainResult.Full)
        {
            return MqttPublishResult.Refuse(MqttReasonCode.QuotaExceeded, "The retained messages are full.");
        }

        _router.PublishFrom(connection, publish);
        return MqttPublishResult.Accepted;
    }

    /// <summary>
    /// Forgets every subscription of the connection that ended.
    /// </summary>
    /// <param name="connection">
    /// The connection that ended.
    /// </param>
    /// <param name="reason">
    /// Why it ended; not used.
    /// </param>
    public void OnClosed(MqttWireConnection connection, MqttCloseReason reason) => _router.Remove(connection);

    /// <summary>
    /// Counts the connections subscribed to a topic, for a test that asserts on the table itself: a connection that
    /// ended is no longer counted once its <see cref="OnClosed"/> has run.
    /// </summary>
    /// <param name="topic">
    /// The exact topic.
    /// </param>
    /// <returns>
    /// The number of subscribed connections; 0 for a topic nobody is subscribed to.
    /// </returns>
    public int CountSubscribers(string topic) => _router.CountSubscribers(Encoding.UTF8.GetBytes(topic));
}
