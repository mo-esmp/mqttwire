using MqttWire;
using MqttWire.Server;

namespace RetainedStore.Server;

/// <summary>
/// The sample's host code: devices publish their state to topics of their own with the retain flag, and a client
/// that subscribes to a topic is sent its last state at once, also after the server restarted, since the router
/// keeps the retained messages in a SQLite file. Every client is accepted, and every exact topic can be subscribed
/// to and published to; a real host checks both.
/// </summary>
/// <param name="router">
/// The router, which the host loads before it takes connections and stops after it took the last.
/// </param>
public sealed class StateHandler(MqttTopicRouter router) : IMqttWireHandler
{
    /// <summary>
    /// Accepts every client; a real host checks a password or a token here.
    /// </summary>
    /// <param name="request">
    /// The CONNECT.
    /// </param>
    /// <param name="cancellationToken">
    /// Not used: the answer is immediate.
    /// </param>
    /// <returns>
    /// The acceptance.
    /// </returns>
    public ValueTask<MqttConnectResult> OnConnectAsync(MqttConnectRequest request, CancellationToken cancellationToken) =>
        ValueTask.FromResult(MqttConnectResult.Accept());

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
    /// Subscribes to an exact topic, which sends its retained message as the options say.
    /// </summary>
    /// <param name="connection">
    /// The subscribing connection.
    /// </param>
    /// <param name="topicFilter">
    /// The filter.
    /// </param>
    /// <param name="options">
    /// What the client asked for it.
    /// </param>
    /// <returns>
    /// The grant, or a refusal of a wildcard.
    /// </returns>
    public MqttSubscribeResult OnSubscribe(MqttWireConnection connection, string topicFilter,
        MqttSubscribeOptions options) =>
        router.Subscribe(connection, topicFilter, options)
            ? MqttSubscribeResult.Granted(options.QoS)
            : MqttSubscribeResult.Refuse(MqttReasonCode.WildcardSubscriptionsNotSupported,
                "Only exact topics can be subscribed to.");

    /// <summary>
    /// Removes a subscription.
    /// </summary>
    /// <param name="connection">
    /// The connection.
    /// </param>
    /// <param name="topicFilter">
    /// The filter.
    /// </param>
    public void OnUnsubscribe(MqttWireConnection connection, string topicFilter) =>
        router.Unsubscribe(connection, topicFilter);

    /// <summary>
    /// Keeps a retained publish, which the router then saves, and sends the publish on.
    /// </summary>
    /// <param name="connection">
    /// The publishing connection.
    /// </param>
    /// <param name="publish">
    /// The publish.
    /// </param>
    /// <returns>
    /// Accepted, or a refusal when the retained messages are full, in which case it is not sent on.
    /// </returns>
    public MqttPublishResult OnPublish(MqttWireConnection connection, in MqttPublish publish)
    {
        if (router.Retain(publish) == MqttRetainResult.Full)
        {
            return MqttPublishResult.Refuse(MqttReasonCode.QuotaExceeded, "The retained messages are full.");
        }

        router.PublishFrom(connection, publish);
        return MqttPublishResult.Accepted;
    }

    /// <summary>
    /// Removes every subscription of a connection that ended.
    /// </summary>
    /// <param name="connection">
    /// The connection.
    /// </param>
    /// <param name="reason">
    /// Why it ended.
    /// </param>
    public void OnClosed(MqttWireConnection connection, MqttCloseReason reason) => router.Remove(connection);
}
