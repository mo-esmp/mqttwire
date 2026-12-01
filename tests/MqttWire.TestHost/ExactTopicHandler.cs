using System.Text;
using MqttWire.Server;

namespace MqttWire.TestHost;

/// <summary>
/// A small host for the tests: every client may connect except the user name <c>refuse-me</c>, a subscription is to
/// an exact topic, and a message published to a topic goes to every connection subscribed to it, the sender
/// included, at the lower of the publish's QoS and the QoS granted to the subscription (design 6.10).
/// </summary>
/// <remarks>
/// The table of subscriptions and the fan-out are an <see cref="MqttTopicRouter"/>'s, so the handler holds no lock of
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
    /// Who is subscribed to which topic.
    /// </summary>
    private readonly MqttTopicRouter _router = new();

    /// <summary>
    /// Accepts every client except one with the user name <see cref="RefusedUserName"/>, which is refused with
    /// <see cref="MqttReasonCode.BadUserNameOrPassword"/>. An accepted connection has no state.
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
    public ValueTask<MqttConnectResult> OnConnectAsync(MqttConnectRequest request, CancellationToken cancellationToken) =>
        ValueTask.FromResult(string.Equals(request.UserName, RefusedUserName, StringComparison.Ordinal)
            ? MqttConnectResult.Refuse(MqttReasonCode.BadUserNameOrPassword)
            : MqttConnectResult.Accept());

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
    /// Grants a subscription to an exact topic at the QoS asked for, which the server lowers to its highest;
    /// subscribing again to the same topic replaces the QoS. A filter the router does not keep, one with a wildcard
    /// or a shared subscription, is refused with <see cref="MqttReasonCode.WildcardSubscriptionsNotSupported"/> and
    /// changes nothing.
    /// </summary>
    /// <param name="connection">
    /// The subscribing connection.
    /// </param>
    /// <param name="topicFilter">
    /// The filter, which must be an exact topic.
    /// </param>
    /// <param name="options">
    /// What the client asked for the filter.
    /// </param>
    /// <returns>
    /// The grant at the QoS asked for, or the refusal.
    /// </returns>
    public MqttSubscribeResult OnSubscribe(MqttWireConnection connection, string topicFilter,
        MqttSubscribeOptions options) =>
        _router.Subscribe(connection, topicFilter, options.QoS)
            ? MqttSubscribeResult.Granted(options.QoS)
            : MqttSubscribeResult.Refuse(MqttReasonCode.WildcardSubscriptionsNotSupported,
                "Only exact topics can be subscribed to.");

    /// <summary>
    /// Forgets the connection's subscription to the topic; a topic it was not subscribed to changes nothing.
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
    /// Sends the message to every connection subscribed to its topic, the sender included, at the lower of the
    /// publish's QoS and the granted QoS. The router copies the payload once and sends with no lock held; a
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
    /// <see cref="MqttPublishResult.Accepted"/>, always.
    /// </returns>
    public MqttPublishResult OnPublish(MqttWireConnection connection, in MqttPublish publish)
    {
        _router.Publish(publish);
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
