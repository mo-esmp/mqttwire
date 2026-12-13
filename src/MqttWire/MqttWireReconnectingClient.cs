using System.Buffers;
using System.Diagnostics;
using MqttWire.Client;
using MqttWire.Codec;
using MqttWire.Link;

namespace MqttWire;

/// <summary>
/// An opt-in wrapper around <see cref="MqttWireClient"/> that keeps a connection up: every attempt is a new client
/// with fresh options, failed attempts are retried after a growing delay, and what the application subscribed to is
/// subscribed again on every new connection. It does not bring back what was missed while it was away, does not
/// queue while disconnected, and sends nothing a second time.
/// </summary>
/// <remarks>
/// <para>
/// One connection cycle, a single asynchronous loop started by <see cref="StartAsync"/>, makes the attempts, waits
/// out the back-off and is the only caller of <c>OnConnected</c>, <c>OnDisconnected</c>,
/// <c>OnSubscriptionRefused</c>, <c>OnStopped</c> and <c>OnCallbackError</c>. <c>OnMessage</c> comes from the
/// current connection's read loop. Every callback runs under one callback lock, so no two ever run at the same
/// time; the lock is never held across an await, and since every callback is synchronous, a read loop waits for it
/// only while another callback runs. In a single-threaded runtime such as Blazor WebAssembly it never waits.
/// </para>
/// <para>
/// The first attempt is made at once. After a failed attempt the cycle waits <c>InitialDelay</c>, doubling with each
/// further failure up to <c>MaxDelay</c>, each with a random part of ±20 %. After a connection that was reported
/// with <c>OnConnected</c> ends, the first retry waits <c>InitialDelay</c> again only if the connection stayed up
/// for at least <c>MaxDelay</c>; one that ended sooner counts as a failure, so a server that drops every
/// connection at once is not retried every <c>InitialDelay</c>.
/// </para>
/// </remarks>
public sealed class MqttWireReconnectingClient : IAsyncDisposable
{
    /// <summary>
    /// The longest delay a timer supports, 4,294,967,294 milliseconds.
    /// </summary>
    private static readonly TimeSpan s_maxSupportedDelay = TimeSpan.FromMilliseconds(uint.MaxValue - 1);

    /// <summary>
    /// Stops the connection cycle when the start's token is cancelled before the start completed. The state is
    /// always the client that registered it.
    /// </summary>
    private static readonly Action<object?> s_startCanceled = static state => ((MqttWireReconnectingClient)state!).OnStartCanceled();

    /// <summary>
    /// The options, checked when the client was created.
    /// </summary>
    private readonly MqttWireReconnectOptions _options;

    /// <summary>
    /// Opens each connection's link.
    /// </summary>
    private readonly IMqttLinkConnector _connector;

    /// <summary>
    /// The clock of the back-off and of every connection.
    /// </summary>
    private readonly TimeProvider _time;

    /// <summary>
    /// Gives the random part of each delay, a number from 0 to 1.
    /// </summary>
    private readonly Func<double> _random;

    /// <summary>
    /// The handler each connection is given: <see cref="ForwardMessage"/> when the application has a message
    /// handler, otherwise <see langword="null"/>. Created once, so a message allocates nothing here.
    /// </summary>
    private readonly MqttMessageHandler? _forwardMessage;

    /// <summary>
    /// Guards the start, the remembered subscriptions and the dispose flag; never held across an await or around a
    /// callback.
    /// </summary>
    private readonly Lock _gate = new();

    /// <summary>
    /// Held around every callback, so that no two run at the same time; never held across an await.
    /// </summary>
    private readonly Lock _callbackGate = new();

    /// <summary>
    /// Cancelled when the connection cycle must stop: by <see cref="DisposeAsync"/>, or by the start's token
    /// before the start completed. It holds no timer, so it needs no disposing.
    /// </summary>
#pragma warning disable S2930 // Holds no timer, and the start's token may still cancel it after the dispose.
    private readonly CancellationTokenSource _stop = new();
#pragma warning restore S2930

    /// <summary>
    /// The outcome of <see cref="StartAsync"/> until it is decided; <see langword="null"/> from then on, so that
    /// the client does not keep the first connection's CONNACK, with its copy of the server's Authentication Data,
    /// across the connections that follow. Whoever decides the start takes it (<see cref="CompleteStart"/>,
    /// <see cref="FinishStart"/>).
    /// </summary>
    private TaskCompletionSource<MqttConnectAck>? _started = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>
    /// Completes when the connection cycle has ended and every client it created is disposed.
    /// </summary>
    private readonly TaskCompletionSource _ended = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>
    /// The subscriptions to make again on each new connection, in the order they were first granted, with the QoS
    /// and the Subscription Identifier last asked for; under <see cref="_gate"/>.
    /// </summary>
    private readonly OrderedDictionary<string, RememberedSubscription> _subscriptions = new(StringComparer.Ordinal);

    /// <summary>
    /// For each filter with a subscribe in flight, how many are in flight and how often the filter was unsubscribed
    /// meanwhile; under <see cref="_gate"/>. An entry is removed when the last subscribe to its filter ends, so the
    /// table holds only filters with a subscribe in flight.
    /// </summary>
    private readonly Dictionary<string, SubscribesInFlight> _subscribesInFlight = new(StringComparer.Ordinal);

    /// <summary>
    /// The session every attempt connects with, or <see langword="null"/> when
    /// <see cref="MqttWireReconnectOptions.SessionExpiryInterval"/> is zero.
    /// </summary>
    private readonly MqttClientSession? _session;

    /// <summary>
    /// The filters the server may keep with the session: those remembered when the last connection with a session
    /// ended, with those whose unsubscribe was not acknowledged, and those a re-subscribe that did not complete was
    /// granted; <see langword="null"/> for none, and without a session. Under <see cref="_gate"/>.
    /// </summary>
    private List<string>? _sessionFilters;

    /// <summary>
    /// Whether the server's session holds every remembered filter: set when a connection whose re-subscribe completed
    /// ends, cleared when a server starts a new session. A resumed session that does not is subscribed again. Under
    /// <see cref="_gate"/>.
    /// </summary>
    private bool _sessionHoldsSubscriptions;

    /// <summary>
    /// For each filter with a SUBSCRIBE or an UNSUBSCRIBE of the application's on the current connection with a
    /// session, how many of them the server has not answered: should the connection end first, the server may keep
    /// such a filter with the session, a subscription it made without its SUBACK arriving or one it did not end.
    /// The unsubscribes a resumed connection makes itself, of what the application dropped while away, count too.
    /// <see langword="null"/> until the first. Under <see cref="_gate"/>.
    /// </summary>
    private Dictionary<string, int>? _unanswered;

    /// <summary>
    /// The remembered filters whose subscription in the server's session may not be the one remembered: a SUBSCRIBE
    /// that would have replaced it, with another QoS or Subscription Identifier, had no answer when its connection
    /// ended, so the server may hold either. A resumed session subscribes to each again as it is remembered, before
    /// <c>OnConnected</c>; a new session and a session that is rebuilt subscribe to every remembered filter anyway.
    /// <see langword="null"/> for none, and without a session. Under <see cref="_gate"/>.
    /// </summary>
    private List<string>? _unconfirmed;

    /// <summary>
    /// How many connections with a session have ended, under <see cref="_gate"/>: a subscribe or an unsubscribe is
    /// counted for the connection it was made on, and its answer counts nothing down once that connection has ended.
    /// </summary>
    private int _sessionConnectionsEnded;

    /// <summary>
    /// How many connections with a session had ended when a connection last began to settle the server's session,
    /// by resuming it or by subscribing again (<see cref="_sessionConnectionsEnded"/> at that moment); under
    /// <see cref="_gate"/>. A grant counted for an earlier connection than that comes too late to be remembered: the
    /// connection that settled the session has subscribed to its filter as it was remembered then, or has
    /// unsubscribed it.
    /// </summary>
    private int _sessionSettledAfter;

    /// <summary>
    /// The connection the application's requests go to, from just before <c>OnConnected</c> until the cycle sees
    /// the connection end; otherwise <see langword="null"/>.
    /// </summary>
    private volatile MqttWireClient? _current;

    /// <summary>
    /// Whether <see cref="StartAsync"/> was called; under <see cref="_gate"/>.
    /// </summary>
    private bool _startCalled;

    /// <summary>
    /// Whether the start's outcome is decided, so its token no longer matters; under <see cref="_gate"/>.
    /// </summary>
    private bool _startDecided;

    /// <summary>
    /// Whether the start's token stopped the cycle before the start was decided; under <see cref="_gate"/>.
    /// </summary>
    private bool _startCanceled;

    /// <summary>
    /// Whether <see cref="DisposeAsync"/> was called; under <see cref="_gate"/>.
    /// </summary>
    private bool _disposed;

    /// <summary>
    /// The registration of <see cref="s_startCanceled"/> on the start's token; set once, before the cycle starts.
    /// </summary>
    private CancellationTokenRegistration _startRegistration;

    /// <summary>
    /// Creates a reconnecting client. Nothing is connected until <see cref="StartAsync"/> is called.
    /// </summary>
    /// <param name="options">
    /// The options.
    /// </param>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="options"/> or its <see cref="MqttWireReconnectOptions.ClientOptions"/> is
    /// <see langword="null"/>.
    /// </exception>
    /// <exception cref="ArgumentOutOfRangeException">
    /// <see cref="MqttWireReconnectOptions.InitialDelay"/> is less than one millisecond, or
    /// <see cref="MqttWireReconnectOptions.MaxDelay"/> is less than it or more than 4,294,967,294 milliseconds.
    /// </exception>
    public MqttWireReconnectingClient(MqttWireReconnectOptions options)
        : this(options, ClientWebSocketConnector.Instance, TimeProvider.System, Random.Shared.NextDouble)
    {
    }

    /// <summary>
    /// Creates a reconnecting client with its collaborators given, for tests.
    /// </summary>
    /// <param name="options">
    /// The options.
    /// </param>
    /// <param name="connector">
    /// Opens each connection's link.
    /// </param>
    /// <param name="timeProvider">
    /// The clock of the back-off and of every connection.
    /// </param>
    /// <param name="random">
    /// Gives the random part of each delay, a number from 0 to 1.
    /// </param>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="options"/>, its <see cref="MqttWireReconnectOptions.ClientOptions"/>, or a collaborator is
    /// <see langword="null"/>.
    /// </exception>
    /// <exception cref="ArgumentOutOfRangeException">
    /// A delay is out of range; see the public constructor.
    /// </exception>
    internal MqttWireReconnectingClient(
        MqttWireReconnectOptions options,
        IMqttLinkConnector connector,
        TimeProvider timeProvider,
        Func<double> random)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(connector);
        ArgumentNullException.ThrowIfNull(timeProvider);
        ArgumentNullException.ThrowIfNull(random);

        // A required member can still be null when the caller suppresses the compiler's warning.
        if (options.ClientOptions is null)
        {
            throw new ArgumentNullException(nameof(options), "The ClientOptions callback is required.");
        }

        if (options.InitialDelay < TimeSpan.FromMilliseconds(1))
        {
            throw new ArgumentOutOfRangeException(nameof(options), options.InitialDelay, "The initial delay must be at least one millisecond.");
        }

        if (options.MaxDelay < options.InitialDelay || options.MaxDelay > s_maxSupportedDelay)
        {
            throw new ArgumentOutOfRangeException(nameof(options), options.MaxDelay, "The maximum delay must be at least the initial delay and at most 4,294,967,294 milliseconds.");
        }

        _session = CreateSession(options.SessionExpiryInterval);
        _options = options;
        _connector = connector;
        _time = timeProvider;
        _random = random;
        _forwardMessage = options.OnMessage is null ? null : ForwardMessage;
    }

    /// <summary>
    /// How an attempt ended.
    /// </summary>
    private enum AttemptEnd
    {
        /// <summary>
        /// No connection was reported: the options, the client or the connect failed, the server refused in a way
        /// that may pass, or the connection ended before <c>OnConnected</c>. The back-off grows.
        /// </summary>
        Failed,

        /// <summary>
        /// A connection was reported with <c>OnConnected</c>, stayed up for at least <c>MaxDelay</c>, and has ended,
        /// with <c>OnDisconnected</c> called. The back-off starts again.
        /// </summary>
        Disconnected,

        /// <summary>
        /// A connection was reported with <c>OnConnected</c> and ended, with <c>OnDisconnected</c> called, before it
        /// had stayed up for <c>MaxDelay</c>. The back-off grows, as after a failure.
        /// </summary>
        DisconnectedEarly,

        /// <summary>
        /// The server refused in a way the same CONNECT would meet again. The cycle stops for good.
        /// </summary>
        Stopped,
    }

    /// <summary>
    /// Gets a task that completes when the connection cycle has ended, because it stopped, its start was
    /// cancelled or the client was disposed, and every client it created is disposed. It fails only through a bug
    /// in the cycle.
    /// </summary>
    internal Task Running => _ended.Task;

    /// <summary>
    /// Gets a value indicating whether the calling thread holds the client's lock, for the tests that prove no
    /// connection is called under it.
    /// </summary>
    internal bool HoldsGate => _gate.IsHeldByCurrentThread;

    /// <summary>
    /// Gets or sets a callback that runs on the connection cycle when a connection's end has been seen, just before
    /// the client forgets the connection and notes what its session may keep, for the tests of what an application
    /// does at that moment; or <see langword="null"/>.
    /// </summary>
    internal Action? EndingConnection { get; set; }

    /// <summary>
    /// Gets or sets a callback that runs when the outcome of a subscribe has arrived, just before the client notes
    /// it, for the tests of a grant that is noted only after its connection has ended; or <see langword="null"/>.
    /// </summary>
    internal Action? SubscribeAnswered { get; set; }

    /// <summary>
    /// Starts the connection cycle: the first attempt is made at once, and failures are retried after the
    /// back-off.
    /// </summary>
    /// <param name="cancellationToken">
    /// Stops the reconnecting client when it is cancelled before the start has completed: no further attempt is
    /// made, and the client can only be disposed. Once the start has completed the token is not used.
    /// </param>
    /// <returns>
    /// The CONNACK of the first connection, once the remembered subscriptions were made and <c>OnConnected</c> has
    /// returned; or the refusal that stopped the client before any connection (bad user name or password and the
    /// like, see <see cref="MqttWireReconnectOptions.OnStopped"/>), once <c>OnStopped</c> has returned. Every other
    /// failure is retried, so the task waits until a connection is made. It fails with
    /// <see cref="OperationCanceledException"/> when <paramref name="cancellationToken"/> stopped the client, and
    /// with <see cref="ObjectDisposedException"/> when the client was disposed before either outcome.
    /// </returns>
    /// <exception cref="ObjectDisposedException">
    /// The client was disposed.
    /// </exception>
    /// <exception cref="InvalidOperationException">
    /// <see cref="StartAsync"/> was already called.
    /// </exception>
    public Task<MqttConnectAck> StartAsync(CancellationToken cancellationToken = default)
    {
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_startCalled)
            {
                throw new InvalidOperationException("StartAsync can be called once.");
            }

            _startCalled = true;
        }

        // Read before the cycle starts, which lets go of the source once it has decided the start. Not null: only
        // the cycle decides the start, and this call, the only one there can be, has not started it yet.
        Task<MqttConnectAck> started = _started!.Task;

        // A token already cancelled runs the callback now, so the cycle stops before its first attempt.
        _startRegistration = cancellationToken.UnsafeRegister(s_startCanceled, this);
        _ = RunAsync(cancellationToken);
        return started;
    }

    /// <summary>
    /// Subscribes to one topic filter on the current connection, and remembers it when the server grants it, so
    /// that every later connection subscribes to it again.
    /// </summary>
    /// <param name="topicFilter">
    /// The topic filter, which may hold wildcards.
    /// </param>
    /// <param name="qos">
    /// The highest QoS asked for, now and on every later connection.
    /// </param>
    /// <param name="cancellationToken">
    /// Ends the wait for the SUBACK; see
    /// <see cref="MqttWireClient.SubscribeAsync(string, MqttQoS, CancellationToken)"/>.
    /// </param>
    /// <returns>
    /// The outcome, as <see cref="MqttWireClient.SubscribeAsync(string, MqttQoS, CancellationToken)"/> reports it.
    /// When there is no connection it
    /// fails at once with <see cref="MqttRequestStatus.NotConnected"/>, nothing is sent and nothing is remembered:
    /// there is no queue. Only a granted subscription (<see cref="MqttRequestResult.IsSuccess"/>) is remembered; a
    /// refused one leaves what was remembered as it was. A grant is not remembered when
    /// <see cref="UnsubscribeAsync"/> was called for the same filter after this call began: the server processes the
    /// UNSUBSCRIBE after this SUBSCRIBE, so the filter ends unsubscribed. With a session
    /// (<see cref="MqttWireReconnectOptions.SessionExpiryInterval"/>), a subscribe that ends with
    /// <see cref="MqttRequestStatus.ConnectionLost"/>, or whose wait is cancelled, may have reached the server, which
    /// then keeps the filter with the session: since it is not remembered, the next connection that resumes the
    /// session unsubscribes it, unless another subscribe to it was granted meanwhile. When the filter was
    /// remembered already, such a subscribe may have replaced its QoS or removed its Subscription Identifier in the
    /// server's session: the next connection that resumes the session subscribes to it again as it is remembered.
    /// A grant the client notes only after a later connection has resumed the session, or has subscribed again on
    /// it, ends with <see cref="MqttRequestStatus.ConnectionLost"/> as well and is not remembered: that connection
    /// has settled the filter already. A subscribe whose token was cancelled before the call sends nothing and
    /// changes nothing.
    /// A granted subscribe made with this method removes the Subscription Identifier remembered for the filter.
    /// </returns>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="topicFilter"/> is <see langword="null"/>.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// <paramref name="topicFilter"/> is not a valid topic filter, or cannot be encoded: it is empty, misplaces a
    /// wildcard, holds U+0000, has an unpaired surrogate, or is over 65,535 UTF-8 bytes. Thrown whether connected
    /// or not; nothing is sent.
    /// </exception>
    /// <exception cref="ArgumentOutOfRangeException">
    /// <paramref name="qos"/> is above 2.
    /// </exception>
    /// <exception cref="OperationCanceledException">
    /// <paramref name="cancellationToken"/> was cancelled before the call (when connected, the task returned
    /// fails with it), or while the SUBACK was awaited; the subscription is then not remembered.
    /// </exception>
    public ValueTask<MqttRequestResult> SubscribeAsync(string topicFilter, MqttQoS qos, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(topicFilter);
        if (qos > MqttQoS.ExactlyOnce)
        {
            // Not ThrowIfGreaterThan: an enum is not IComparable<T>, and a cast would name "(byte)qos".
            throw new ArgumentOutOfRangeException(nameof(qos), qos, "The QoS must be 0, 1 or 2.");
        }

        return SubscribeCoreAsync(topicFilter, new RememberedSubscription(qos), cancellationToken);
    }

    /// <summary>
    /// Subscribes to one topic filter with a Subscription Identifier (MQTT 5, 3.8.2.1.2) on the current
    /// connection, and remembers the filter with it when the server grants it, so that every later connection
    /// subscribes to it again with the same identifier. <see cref="MqttPublish.SubscriptionIdentifiers"/> reads the
    /// identifier from each message the server sends for the subscription.
    /// </summary>
    /// <param name="topicFilter">
    /// The topic filter, which may hold wildcards.
    /// </param>
    /// <param name="qos">
    /// The highest QoS asked for, now and on every later connection.
    /// </param>
    /// <param name="subscriptionIdentifier">
    /// The identifier of the subscription, from 1 to 268,435,455, now and on every later connection.
    /// </param>
    /// <param name="cancellationToken">
    /// Ends the wait for the SUBACK; see
    /// <see cref="MqttWireClient.SubscribeAsync(string, MqttQoS, CancellationToken)"/>.
    /// </param>
    /// <returns>
    /// The outcome, as <see cref="SubscribeAsync(string, MqttQoS, CancellationToken)"/> reports and remembers it. On
    /// a connection whose server announced that it does not support subscription identifiers it fails at once with
    /// <see cref="MqttRequestStatus.SubscriptionIdentifiersNotSupported"/>, and nothing is sent or remembered. A
    /// later connection to such a server does not send the remembered subscription either: when it subscribes
    /// again, the filter is reported with <c>OnSubscriptionRefused</c> and forgotten, as for any refusal; a session
    /// the server resumed whole is not subscribed again, so nothing is refused there.
    /// </returns>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="topicFilter"/> is <see langword="null"/>.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// <paramref name="topicFilter"/> is not a valid topic filter, or cannot be encoded. Thrown whether connected
    /// or not; nothing is sent.
    /// </exception>
    /// <exception cref="ArgumentOutOfRangeException">
    /// <paramref name="qos"/> is above 2, or <paramref name="subscriptionIdentifier"/> is 0 or above 268,435,455.
    /// Thrown whether connected or not; nothing is sent.
    /// </exception>
    /// <exception cref="OperationCanceledException">
    /// <paramref name="cancellationToken"/> was cancelled before the call (when connected, the task returned
    /// fails with it), or while the SUBACK was awaited; the subscription is then not remembered.
    /// </exception>
    public ValueTask<MqttRequestResult> SubscribeAsync(string topicFilter, MqttQoS qos, uint subscriptionIdentifier,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(topicFilter);
        if (qos > MqttQoS.ExactlyOnce)
        {
            // Not ThrowIfGreaterThan: an enum is not IComparable<T>, and a cast would name "(byte)qos".
            throw new ArgumentOutOfRangeException(nameof(qos), qos, "The QoS must be 0, 1 or 2.");
        }

        ArgumentOutOfRangeException.ThrowIfZero(subscriptionIdentifier);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(subscriptionIdentifier, (uint)VariableByteInteger.MaxValue);
        return SubscribeCoreAsync(topicFilter, new RememberedSubscription(qos, subscriptionIdentifier), cancellationToken);
    }

    /// <summary>
    /// Subscribes on the current connection and remembers the filter when the server grants it; the two
    /// <c>SubscribeAsync</c> come here once they have checked the QoS and the Subscription Identifier.
    /// </summary>
    /// <param name="topicFilter">
    /// The topic filter; not <see langword="null"/>.
    /// </param>
    /// <param name="asked">
    /// The QoS and the Subscription Identifier asked for, the latter 0 for none.
    /// </param>
    /// <param name="cancellationToken">
    /// Ends the wait for the SUBACK.
    /// </param>
    /// <returns>
    /// The outcome; <see cref="MqttRequestStatus.NotConnected"/> at once when there is no connection.
    /// </returns>
    /// <exception cref="ArgumentException">
    /// The filter is not a valid topic filter, or cannot be encoded.
    /// </exception>
    /// <exception cref="OperationCanceledException">
    /// <paramref name="cancellationToken"/> was cancelled before the call and there is no connection.
    /// </exception>
    private ValueTask<MqttRequestResult> SubscribeCoreAsync(string topicFilter, RememberedSubscription asked,
        CancellationToken cancellationToken)
    {
        if (_current is not MqttWireClient client)
        {
            // Checked here too, so that a caller's bug does not depend on the network.
            TopicChecks.ThrowIfInvalidTopicFilter(topicFilter, ArrayPool<byte>.Shared);
            cancellationToken.ThrowIfCancellationRequested();
            return NotConnected();
        }

        if (cancellationToken.IsCancellationRequested)
        {
            // Cancelled before the call: nothing is sent, as the connection has it, so the subscribe is not counted
            // among those the server may hold without an answer. Counted, it would have the resumed session
            // subscribed again to a filter nothing has touched, or unsubscribed from it.
            TopicChecks.ThrowIfInvalidTopicFilter(topicFilter, ArrayPool<byte>.Shared);
            return ValueTask.FromCanceled<MqttRequestResult>(cancellationToken);
        }

        int unsubscribes = BeginSubscribe(topicFilter, out int? counted);
        ValueTask<MqttRequestResult> request;
        bool sent;
        try
        {
            request = client.SendSubscribeAsync(topicFilter, asked.QoS, asked.SubscriptionIdentifier, out sent,
                cancellationToken);
        }
        catch
        {
            // Thrown at the call: nothing was sent.
            _ = EndSubscribe(topicFilter, asked, unsubscribes, granted: false, counted, answered: true);
            throw;
        }

        if (!sent)
        {
            // Nothing went to the connection: the subscribe failed at once, or its token was cancelled between
            // the check above and the connection's own. The connection says so, since a cancelled task does not
            // tell it from a wait cancelled after the send, which leaves the SUBSCRIBE with the server and counted.
            _ = EndSubscribe(topicFilter, asked, unsubscribes, granted: false, counted, answered: true);
            return request;
        }

        return RememberWhenGrantedAsync(request, topicFilter, asked, unsubscribes, counted);
    }

    /// <summary>
    /// Subscribes on a connection as a subscription was asked for: with its Subscription Identifier when it has one.
    /// </summary>
    /// <param name="client">
    /// The connection's client.
    /// </param>
    /// <param name="topicFilter">
    /// The topic filter.
    /// </param>
    /// <param name="asked">
    /// The QoS and the Subscription Identifier, the latter 0 for none.
    /// </param>
    /// <param name="cancellationToken">
    /// Ends the wait for the SUBACK.
    /// </param>
    /// <returns>
    /// The subscribe on that connection.
    /// </returns>
    private static ValueTask<MqttRequestResult> Subscribe(MqttWireClient client, string topicFilter,
        RememberedSubscription asked, CancellationToken cancellationToken) =>
        asked.SubscriptionIdentifier == 0
            ? client.SubscribeAsync(topicFilter, asked.QoS, cancellationToken)
            : client.SubscribeAsync(topicFilter, asked.QoS, asked.SubscriptionIdentifier, cancellationToken);

    /// <summary>
    /// Forgets a topic filter, so that no later connection subscribes to it again, and unsubscribes from it on the
    /// current connection.
    /// </summary>
    /// <param name="topicFilter">
    /// The topic filter, exactly as it was subscribed.
    /// </param>
    /// <param name="cancellationToken">
    /// Ends the wait for the UNSUBACK; see <see cref="MqttWireClient.UnsubscribeAsync"/>.
    /// </param>
    /// <returns>
    /// The outcome, as <see cref="MqttWireClient.UnsubscribeAsync"/> reports it. When there is no connection it
    /// fails at once with <see cref="MqttRequestStatus.NotConnected"/> and nothing is sent. The filter is forgotten
    /// whatever the outcome, and a subscribe to it already in flight is not remembered when granted. A connection
    /// that is subscribing again to the filter at that moment unsubscribes from it before <c>OnConnected</c>.
    /// </returns>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="topicFilter"/> is <see langword="null"/>.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// <paramref name="topicFilter"/> is not a valid topic filter, or cannot be encoded, as
    /// <see cref="SubscribeAsync(string, MqttQoS, CancellationToken)"/> checks it. Thrown whether connected or not;
    /// nothing is sent and nothing is forgotten.
    /// </exception>
    /// <exception cref="OperationCanceledException">
    /// <paramref name="cancellationToken"/> was cancelled before the call (nothing is forgotten), or while the
    /// UNSUBACK was awaited.
    /// </exception>
    public ValueTask<MqttRequestResult> UnsubscribeAsync(string topicFilter, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(topicFilter);
        TopicChecks.ThrowIfInvalidTopicFilter(topicFilter, ArrayPool<byte>.Shared);
        cancellationToken.ThrowIfCancellationRequested();
        MqttWireClient? client;
        int? counted = null;
        lock (_gate)
        {
            _subscriptions.Remove(topicFilter);
            if (_subscribesInFlight.TryGetValue(topicFilter, out SubscribesInFlight? inFlight))
            {
                // A subscribe already in flight must not remember the filter when its SUBACK comes.
                inFlight.Unsubscribes++;
            }

            // Read under the lock: a new connection is published under it only once every filter forgotten during
            // its re-subscribe was unsubscribed there, so either that connection sees this filter forgotten, or this
            // call sees the connection.
            client = _current;
            if (client is not null && _session is not null)
            {
                // Until the UNSUBACK comes, the server may still keep the filter with the session.
                counted = CountUnansweredLocked(topicFilter);
            }
        }

        if (client is null)
        {
            return NotConnected();
        }

        // Outside the lock, with or without a session: the connection may write the UNSUBSCRIBE on this thread.
        ValueTask<MqttRequestResult> unsubscribe = client.UnsubscribeAsync(topicFilter, cancellationToken);
        return counted is int connection ? TrackUnsubscribeAsync(unsubscribe, topicFilter, connection) : unsubscribe;
    }

    /// <summary>
    /// Counts a SUBSCRIBE or an UNSUBSCRIBE about to be sent on the current connection with a session among those
    /// not answered (<see cref="_unanswered"/>); the caller holds <see cref="_gate"/>.
    /// </summary>
    /// <param name="topicFilter">
    /// The topic filter.
    /// </param>
    /// <returns>
    /// The connection it is counted for, as <see cref="_sessionConnectionsEnded"/> names it, for
    /// <see cref="CountDownUnansweredLocked"/>.
    /// </returns>
    private int CountUnansweredLocked(string topicFilter)
    {
        Dictionary<string, int> unanswered = _unanswered ??= new Dictionary<string, int>(StringComparer.Ordinal);
        unanswered[topicFilter] = unanswered.GetValueOrDefault(topicFilter) + 1;
        return _sessionConnectionsEnded;
    }

    /// <summary>
    /// Counts down a SUBSCRIBE or an UNSUBSCRIBE that the server answered, or that was not sent, among those not
    /// answered (<see cref="_unanswered"/>); the caller holds <see cref="_gate"/>. Once its connection has ended
    /// nothing changes: the end took what was counted for it, and what is counted now is another connection's.
    /// </summary>
    /// <param name="topicFilter">
    /// The topic filter.
    /// </param>
    /// <param name="connection">
    /// The connection it was counted for, from <see cref="CountUnansweredLocked"/>.
    /// </param>
    private void CountDownUnansweredLocked(string topicFilter, int connection)
    {
        if (_sessionConnectionsEnded != connection
            || _unanswered is not { } unanswered
            || !unanswered.TryGetValue(topicFilter, out int count))
        {
            return;
        }

        if (count > 1)
        {
            unanswered[topicFilter] = count - 1;
        }
        else
        {
            _ = unanswered.Remove(topicFilter);
        }
    }

    /// <summary>
    /// Waits for an unsubscribe made on a connection with a session, and counts it down among those not answered
    /// once the server has answered it; an unsubscribe that ended otherwise stays counted, so that the resumed
    /// session is unsubscribed from its filter.
    /// </summary>
    /// <param name="unsubscribe">
    /// The connection's unsubscribe.
    /// </param>
    /// <param name="topicFilter">
    /// The topic filter.
    /// </param>
    /// <param name="connection">
    /// The connection it was counted for, from <see cref="CountUnansweredLocked"/>.
    /// </param>
    /// <returns>
    /// The unsubscribe's outcome, unchanged.
    /// </returns>
    /// <exception cref="OperationCanceledException">
    /// The wait for the UNSUBACK was cancelled; the filter stays among those the server may keep.
    /// </exception>
    private async ValueTask<MqttRequestResult> TrackUnsubscribeAsync(ValueTask<MqttRequestResult> unsubscribe,
        string topicFilter, int connection)
    {
        MqttRequestResult result = await unsubscribe.ConfigureAwait(false);
        if (result.Status != MqttRequestStatus.Completed)
        {
            return result;
        }

        lock (_gate)
        {
            CountDownUnansweredLocked(topicFilter, connection);
        }

        return result;
    }

    /// <summary>
    /// Publishes a message on the current connection.
    /// </summary>
    /// <param name="topic">
    /// The topic name.
    /// </param>
    /// <param name="payload">
    /// The payload; copied before this returns.
    /// </param>
    /// <param name="qos">
    /// The quality of service.
    /// </param>
    /// <returns>
    /// The outcome, as <see cref="MqttWireClient.PublishAsync(string, ReadOnlyMemory{byte}, MqttQoS)"/> reports it. When there is no connection it fails
    /// at once with <see cref="MqttRequestStatus.NotConnected"/> and nothing is sent: there is no queue. A publish
    /// in flight when the connection is lost completes with <see cref="MqttRequestStatus.ConnectionLost"/>: the
    /// server may or may not have it, and it is not sent again.
    /// </returns>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="topic"/> is <see langword="null"/>.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// <paramref name="topic"/> is empty, holds <c>+</c>, <c>#</c> or U+0000, has an unpaired surrogate, or is over
    /// 65,535 UTF-8 bytes. Thrown whether connected or not; nothing is sent.
    /// </exception>
    /// <exception cref="ArgumentOutOfRangeException">
    /// <paramref name="qos"/> is above 2.
    /// </exception>
    public ValueTask<MqttRequestResult> PublishAsync(string topic, ReadOnlyMemory<byte> payload, MqttQoS qos)
    {
        // The client's own overload without properties: the most common publish measures none.
        if (_current is MqttWireClient client)
        {
            return client.PublishAsync(topic, payload, qos);
        }

        // Checked here too, so that a caller's bug does not depend on the network.
        CheckPublish(topic, qos);
        return NotConnected();
    }

    /// <summary>
    /// Publishes a message with a lifetime and properties on the current connection, as
    /// <see cref="MqttWireClient.PublishAsync(string, ReadOnlyMemory{byte}, MqttQoS, TimeSpan?, in MqttPublishProperties)"/>
    /// does.
    /// </summary>
    /// <param name="topic">
    /// The topic name.
    /// </param>
    /// <param name="payload">
    /// The payload; copied before this returns.
    /// </param>
    /// <param name="qos">
    /// The quality of service.
    /// </param>
    /// <param name="expiresIn">
    /// The message's lifetime; <see langword="null"/> for a message that does not expire.
    /// </param>
    /// <param name="properties">
    /// The properties; the default value sends none.
    /// </param>
    /// <returns>
    /// The outcome, as for <see cref="PublishAsync(string, ReadOnlyMemory{byte}, MqttQoS)"/>: without a
    /// connection it fails at once with <see cref="MqttRequestStatus.NotConnected"/>.
    /// </returns>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="topic"/> is <see langword="null"/>.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// <paramref name="topic"/> or <paramref name="properties"/> cannot be sent. Thrown whether connected or not;
    /// nothing is sent.
    /// </exception>
    /// <exception cref="ArgumentOutOfRangeException">
    /// <paramref name="qos"/> is above 2, <paramref name="expiresIn"/> is zero or less, or the Payload Format
    /// Indicator is not one MQTT names. Thrown whether connected or not; nothing is sent.
    /// </exception>
    public ValueTask<MqttRequestResult> PublishAsync(string topic, ReadOnlyMemory<byte> payload, MqttQoS qos,
        TimeSpan? expiresIn, in MqttPublishProperties properties)
    {
        if (_current is MqttWireClient client)
        {
            return client.PublishAsync(topic, payload, qos, expiresIn, properties);
        }

        // Checked here too, so that a caller's bug does not depend on the network.
        CheckPublish(topic, qos, expiresIn, properties);
        return NotConnected();
    }

    /// <summary>
    /// Publishes a message on the current connection and reports only whether it was taken; nothing is kept for the
    /// caller, as with <see cref="MqttWireClient.TryPublish(string, ReadOnlySpan{byte}, MqttQoS, out MqttRequestStatus)"/>.
    /// </summary>
    /// <param name="topic">
    /// The topic name.
    /// </param>
    /// <param name="payload">
    /// The payload; copied before this returns.
    /// </param>
    /// <param name="qos">
    /// The quality of service.
    /// </param>
    /// <param name="failure">
    /// Why nothing was sent, when the result is <see langword="false"/>, as
    /// <see cref="MqttWireClient.TryPublish(string, ReadOnlySpan{byte}, MqttQoS, out MqttRequestStatus)"/> reports it; <see cref="MqttRequestStatus.NotConnected"/> when there
    /// is no connection, or the connection ends while the call runs: there is no queue.
    /// <see cref="MqttRequestStatus.Completed"/> when the result is <see langword="true"/>.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the message was taken and handed to the connection's send path;
    /// <see langword="false"/> when nothing was sent. A QoS 1 or 2 message in flight when the connection is lost is
    /// not sent again, and nobody is told: the server may or may not have it.
    /// </returns>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="topic"/> is <see langword="null"/>.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// <paramref name="topic"/> is empty, holds <c>+</c>, <c>#</c> or U+0000, has an unpaired surrogate, or is over
    /// 65,535 UTF-8 bytes. Thrown whether connected or not; nothing is sent.
    /// </exception>
    /// <exception cref="ArgumentOutOfRangeException">
    /// <paramref name="qos"/> is above 2.
    /// </exception>
    public bool TryPublish(string topic, ReadOnlySpan<byte> payload, MqttQoS qos, out MqttRequestStatus failure)
    {
        // The client's own overload without properties: the most common publish measures none.
        if (_current is MqttWireClient client)
        {
            return client.TryPublish(topic, payload, qos, out failure);
        }

        // Checked here too, so that a caller's bug does not depend on the network.
        CheckPublish(topic, qos);
        failure = MqttRequestStatus.NotConnected;
        return false;
    }

    /// <summary>
    /// Publishes a message with a lifetime and properties on the current connection and reports only whether it was
    /// taken, as
    /// <see cref="MqttWireClient.TryPublish(string, ReadOnlySpan{byte}, MqttQoS, TimeSpan?, in MqttPublishProperties, out MqttRequestStatus)"/>
    /// does.
    /// </summary>
    /// <param name="topic">
    /// The topic name.
    /// </param>
    /// <param name="payload">
    /// The payload; copied before this returns.
    /// </param>
    /// <param name="qos">
    /// The quality of service.
    /// </param>
    /// <param name="expiresIn">
    /// The message's lifetime; <see langword="null"/> for a message that does not expire.
    /// </param>
    /// <param name="properties">
    /// The properties; the default value sends none.
    /// </param>
    /// <param name="failure">
    /// Why nothing was sent, when the result is <see langword="false"/>, as for
    /// <see cref="TryPublish(string, ReadOnlySpan{byte}, MqttQoS, out MqttRequestStatus)"/>;
    /// <see cref="MqttRequestStatus.Completed"/> when the result is <see langword="true"/>.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the message was taken and handed to the connection's send path;
    /// <see langword="false"/> when nothing was sent.
    /// </returns>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="topic"/> is <see langword="null"/>.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// <paramref name="topic"/> or <paramref name="properties"/> cannot be sent. Thrown whether connected or not;
    /// nothing is sent.
    /// </exception>
    /// <exception cref="ArgumentOutOfRangeException">
    /// <paramref name="qos"/> is above 2, <paramref name="expiresIn"/> is zero or less, or the Payload Format
    /// Indicator is not one MQTT names. Thrown whether connected or not; nothing is sent.
    /// </exception>
    public bool TryPublish(string topic, ReadOnlySpan<byte> payload, MqttQoS qos, TimeSpan? expiresIn,
        in MqttPublishProperties properties, out MqttRequestStatus failure)
    {
        if (_current is MqttWireClient client)
        {
            return client.TryPublish(topic, payload, qos, expiresIn, properties, out failure);
        }

        // Checked here too, so that a caller's bug does not depend on the network.
        CheckPublish(topic, qos, expiresIn, properties);
        failure = MqttRequestStatus.NotConnected;
        return false;
    }

    /// <summary>
    /// Checks the arguments of a publish as <see cref="MqttWireClient"/> does, for a call made without a
    /// connection, so that a caller's bug does not depend on the network. Allocates nothing.
    /// </summary>
    /// <param name="topic">
    /// The topic name.
    /// </param>
    /// <param name="qos">
    /// The quality of service.
    /// </param>
    /// <param name="expiresIn">
    /// The message's lifetime.
    /// </param>
    /// <param name="properties">
    /// The properties.
    /// </param>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="topic"/> is <see langword="null"/>.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// <paramref name="topic"/> or <paramref name="properties"/> cannot be sent.
    /// </exception>
    /// <exception cref="ArgumentOutOfRangeException">
    /// <paramref name="qos"/> is above 2, <paramref name="expiresIn"/> is zero or less, or the Payload Format
    /// Indicator is not one MQTT names.
    /// </exception>
    private static void CheckPublish(string topic, MqttQoS qos, TimeSpan? expiresIn,
        in MqttPublishProperties properties)
    {
        ThrowIfNoTopicOrNoQoS(topic, qos);

        // In the client's order: the lifetime, the properties, then the topic.
        _ = Lifetimes.ToMessageExpiry(expiresIn);
        _ = PublishPropertiesWriter.Measure(properties);
        TopicChecks.ThrowIfInvalidTopicName(topic, ArrayPool<byte>.Shared);
    }

    /// <summary>
    /// Checks the arguments of a publish without properties as <see cref="MqttWireClient"/> does, for a call made
    /// without a connection. Allocates nothing.
    /// </summary>
    /// <param name="topic">
    /// The topic name.
    /// </param>
    /// <param name="qos">
    /// The quality of service.
    /// </param>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="topic"/> is <see langword="null"/>.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// <paramref name="topic"/> cannot be a topic name.
    /// </exception>
    /// <exception cref="ArgumentOutOfRangeException">
    /// <paramref name="qos"/> is above 2.
    /// </exception>
    private static void CheckPublish(string topic, MqttQoS qos)
    {
        ThrowIfNoTopicOrNoQoS(topic, qos);
        TopicChecks.ThrowIfInvalidTopicName(topic, ArrayPool<byte>.Shared);
    }

    /// <summary>
    /// Checks the two arguments every publish checks first, in the client's order.
    /// </summary>
    /// <param name="topic">
    /// The topic name.
    /// </param>
    /// <param name="qos">
    /// The quality of service.
    /// </param>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="topic"/> is <see langword="null"/>.
    /// </exception>
    /// <exception cref="ArgumentOutOfRangeException">
    /// <paramref name="qos"/> is above 2.
    /// </exception>
    private static void ThrowIfNoTopicOrNoQoS(string topic, MqttQoS qos)
    {
        ArgumentNullException.ThrowIfNull(topic);
        if (qos > MqttQoS.ExactlyOnce)
        {
            // Not ThrowIfGreaterThan: an enum is not IComparable<T>, and a cast would name "(byte)qos".
            throw new ArgumentOutOfRangeException(nameof(qos), qos, "The QoS must be 0, 1 or 2.");
        }
    }

    /// <summary>
    /// Stops everything at once, whether the client is waiting out a back-off, making an attempt or connected, and
    /// waits until it has stopped. A connection is ended as <see cref="MqttWireClient.DisposeAsync"/> ends it, and
    /// <c>OnDisconnected</c> reports it if <c>OnConnected</c> did. Calling it again only waits for that end.
    /// </summary>
    /// <returns>
    /// A task that completes when the connection cycle has ended and every client it created is disposed. No
    /// callback is called after it has completed. Do not wait for it inside a callback: the cycle cannot end until
    /// the callback returns. It does not throw, unless the cycle failed through a bug.
    /// </returns>
    public async ValueTask DisposeAsync()
    {
        bool started;
        lock (_gate)
        {
            _disposed = true;
            started = _startCalled;
        }

        await _stop.CancelAsync().ConfigureAwait(false);
        if (started)
        {
            await _ended.Task.ConfigureAwait(false);
        }
        else
        {
            _ended.TrySetResult();
        }
    }

    /// <summary>
    /// Judges a connect that did not connect: a refusal the same CONNECT would meet again stops the cycle, and
    /// anything else is a failed attempt, which is tried again. An enhanced authentication exchange the client
    /// could not answer (<see cref="MqttClientCloseReason.AuthenticationFailed"/>) is tried again too, with its
    /// exception, the one the application's <c>OnAuthenticate</c> threw among them, reported to
    /// <c>OnCallbackError</c>.
    /// </summary>
    /// <param name="ack">
    /// What the connect reported; not connected.
    /// </param>
    /// <returns>
    /// How the attempt ended, with the refusal when it is <see cref="AttemptEnd.Stopped"/>.
    /// </returns>
    private (AttemptEnd End, MqttConnectAck? Refusal) EndFailedConnect(MqttConnectAck ack)
    {
        if (ack is { Failure: MqttClientCloseReason.AuthenticationFailed, Exception: { } unanswered })
        {
            ReportError(unanswered);
        }

        return ack.Failure == MqttClientCloseReason.ConnectRefused && IsPermanentRefusal(ack.ReasonCode)
            ? (AttemptEnd.Stopped, ack)
            : (AttemptEnd.Failed, null);
    }

    /// <summary>
    /// Tells whether a CONNACK refusal is one the same CONNECT would meet again, so that retrying cannot help.
    /// </summary>
    /// <param name="reasonCode">
    /// The CONNACK's reason code.
    /// </param>
    /// <returns>
    /// <see langword="true"/> for unsupported protocol version, client identifier not valid, bad user name or
    /// password, not authorized, banned and bad authentication method.
    /// </returns>
    private static bool IsPermanentRefusal(MqttReasonCode reasonCode) => reasonCode
        is MqttReasonCode.UnsupportedProtocolVersion
        or MqttReasonCode.ClientIdentifierNotValid
        or MqttReasonCode.BadUserNameOrPassword
        or MqttReasonCode.NotAuthorized
        or MqttReasonCode.Banned
        or MqttReasonCode.BadAuthenticationMethod;

    /// <summary>
    /// Creates the session of a reconnecting client.
    /// </summary>
    /// <param name="expiryInterval">
    /// <see cref="MqttWireReconnectOptions.SessionExpiryInterval"/>.
    /// </param>
    /// <returns>
    /// The session, or <see langword="null"/> for an interval of zero.
    /// </returns>
    /// <exception cref="ArgumentOutOfRangeException">
    /// The interval is negative, not whole seconds, or over 4,294,967,295 seconds.
    /// </exception>
    private static MqttClientSession? CreateSession(TimeSpan expiryInterval)
    {
        if (expiryInterval == TimeSpan.Zero)
        {
            return null;
        }

        if (expiryInterval < TimeSpan.Zero || expiryInterval.Ticks % TimeSpan.TicksPerSecond != 0
            || expiryInterval.Ticks / TimeSpan.TicksPerSecond > uint.MaxValue)
        {
            throw new ArgumentOutOfRangeException(nameof(expiryInterval), expiryInterval,
                "The session expiry interval must be zero, or whole seconds up to 4,294,967,295 seconds.");
        }

        return new MqttClientSession(expiryInterval);
    }

    /// <summary>
    /// Checks the options the <c>ClientOptions</c> callback returned for one connection.
    /// </summary>
    /// <param name="clientOptions">
    /// The options.
    /// </param>
    /// <returns>
    /// The same options.
    /// </returns>
    /// <exception cref="ArgumentNullException">
    /// The callback returned <see langword="null"/>.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// The options set <see cref="MqttWireClientOptions.OnMessage"/> or <see cref="MqttWireClientOptions.OnClosed"/>,
    /// which the reconnecting client must own, or <see cref="MqttWireClientOptions.Session"/> when the reconnecting
    /// client has a session of its own.
    /// </exception>
    private MqttWireClientOptions CheckClientOptions(MqttWireClientOptions? clientOptions)
    {
        ArgumentNullException.ThrowIfNull(clientOptions);
        if (clientOptions.OnMessage is not null || clientOptions.OnClosed is not null)
        {
            throw new ArgumentException(
                "The options of a reconnecting client's connection must leave OnMessage and OnClosed null; set them on MqttWireReconnectOptions.",
                nameof(clientOptions));
        }

        if (_session is not null && clientOptions.Session is not null)
        {
            throw new ArgumentException(
                "The options of a reconnecting client's connection must leave Session null when MqttWireReconnectOptions.SessionExpiryInterval is set.",
                nameof(clientOptions));
        }

        return clientOptions;
    }

    /// <summary>
    /// The outcome of a request made without a connection.
    /// </summary>
    /// <returns>
    /// A completed <see cref="MqttRequestStatus.NotConnected"/>.
    /// </returns>
    private static ValueTask<MqttRequestResult> NotConnected()
        => new(new MqttRequestResult(MqttRequestStatus.NotConnected, MqttReasonCode.UnspecifiedError));

    /// <summary>
    /// Waits for a subscribe that was sent and remembers the filter when the server granted it. With a session, a
    /// subscribe whose connection ended before its SUBACK (<see cref="MqttRequestStatus.ConnectionLost"/>), or whose
    /// wait was cancelled, stays counted among those not answered: the server may have made the subscription, so
    /// the session may keep a filter that is not remembered, and the resumed connection unsubscribes it.
    /// </summary>
    /// <param name="request">
    /// The subscribe on the current connection.
    /// </param>
    /// <param name="topicFilter">
    /// The topic filter.
    /// </param>
    /// <param name="asked">
    /// The QoS and the Subscription Identifier asked for.
    /// </param>
    /// <param name="unsubscribes">
    /// The filter's unsubscribe count when the subscribe began, from <see cref="BeginSubscribe"/>.
    /// </param>
    /// <param name="counted">
    /// The connection the SUBSCRIBE is counted for as not answered, from <see cref="BeginSubscribe"/>; or
    /// <see langword="null"/> without a session.
    /// </param>
    /// <returns>
    /// The subscribe's outcome; it throws what the subscribe throws, and then nothing is remembered. A grant is
    /// not remembered when the filter was unsubscribed since the subscribe began. With a session, a grant that is
    /// noted only after a later connection has settled the session is not remembered either, and the outcome is
    /// then <see cref="MqttRequestStatus.ConnectionLost"/>: that connection has subscribed to the filter again as it
    /// was remembered, or has unsubscribed it, as it does for a subscribe whose SUBACK never came.
    /// </returns>
    private async ValueTask<MqttRequestResult> RememberWhenGrantedAsync(
        ValueTask<MqttRequestResult> request,
        string topicFilter,
        RememberedSubscription asked,
        int unsubscribes,
        int? counted)
    {
        MqttRequestResult result;
        try
        {
            result = await request.ConfigureAwait(false);
        }
        catch
        {
            // A cancelled wait leaves the SUBSCRIBE with the server, so it stays counted.
            _ = EndSubscribe(topicFilter, asked, unsubscribes, granted: false, counted, answered: false);
            throw;
        }

        SubscribeAnswered?.Invoke();

        // ConnectionLost leaves the SUBSCRIBE with the server too; any other outcome is the server's answer, or
        // says that nothing was sent.
        bool remembered = EndSubscribe(topicFilter, asked, unsubscribes, result.IsSuccess, counted,
            answered: result.Status != MqttRequestStatus.ConnectionLost);
        return remembered
            ? result
            : new MqttRequestResult(MqttRequestStatus.ConnectionLost, MqttReasonCode.UnspecifiedError);
    }

    /// <summary>
    /// Counts a subscribe to a filter as in flight, so that an unsubscribe of the filter before its SUBACK keeps it
    /// from being remembered; with a session, also as not answered, since the server may keep the filter with the
    /// session should the connection end before the SUBACK.
    /// </summary>
    /// <param name="topicFilter">
    /// The topic filter.
    /// </param>
    /// <param name="counted">
    /// The connection the SUBSCRIBE is counted for as not answered, for <see cref="EndSubscribe"/>; or
    /// <see langword="null"/> without a session.
    /// </param>
    /// <returns>
    /// The filter's unsubscribe count now, for <see cref="EndSubscribe"/> to compare.
    /// </returns>
    private int BeginSubscribe(string topicFilter, out int? counted)
    {
        lock (_gate)
        {
            if (!_subscribesInFlight.TryGetValue(topicFilter, out SubscribesInFlight? inFlight))
            {
                inFlight = new SubscribesInFlight();
                _subscribesInFlight.Add(topicFilter, inFlight);
            }

            counted = _session is not null ? CountUnansweredLocked(topicFilter) : null;
            inFlight.Count++;
            return inFlight.Unsubscribes;
        }
    }

    /// <summary>
    /// Ends a subscribe counted by <see cref="BeginSubscribe"/>: remembers the filter when the server granted it
    /// and it was not unsubscribed since, drops the filter's entry when no other subscribe to it is in flight, and
    /// counts the SUBSCRIBE down among those not answered when it was answered or not sent. A grant comes too late
    /// when a later connection has settled the session since the SUBSCRIBE's own ended
    /// (<see cref="_sessionSettledAfter"/>): the filter was still counted as not answered when that connection
    /// ended, so the later one has subscribed to it again as it was remembered then, or has unsubscribed it, and
    /// remembering the grant now would leave the client with a subscription the server's session no longer holds.
    /// </summary>
    /// <param name="topicFilter">
    /// The topic filter.
    /// </param>
    /// <param name="asked">
    /// The QoS and the Subscription Identifier asked for, which replace what was remembered for the filter: a
    /// subscribe without an identifier removes the one remembered, as it does in the server (MQTT 5, 3.8.4).
    /// </param>
    /// <param name="unsubscribes">
    /// The filter's unsubscribe count when the subscribe began.
    /// </param>
    /// <param name="granted">
    /// Whether the server granted the subscription.
    /// </param>
    /// <param name="counted">
    /// The connection the SUBSCRIBE was counted for as not answered, from <see cref="BeginSubscribe"/>; or
    /// <see langword="null"/> without a session.
    /// </param>
    /// <param name="answered">
    /// Whether the server answered the SUBSCRIBE or it was not sent, so that it is counted down;
    /// <see langword="false"/> leaves it counted.
    /// </param>
    /// <returns>
    /// <see langword="false"/> when the server granted the subscription too late for it to be remembered;
    /// otherwise <see langword="true"/>, also for a grant that is not remembered because the filter was
    /// unsubscribed meanwhile.
    /// </returns>
    private bool EndSubscribe(string topicFilter, RememberedSubscription asked, int unsubscribes, bool granted,
        int? counted, bool answered)
    {
        lock (_gate)
        {
            bool tooLate = false;
            if (counted is int connection)
            {
                if (answered)
                {
                    CountDownUnansweredLocked(topicFilter, connection);
                }

                tooLate = granted && _sessionSettledAfter > connection;
            }

            SubscribesInFlight inFlight = _subscribesInFlight[topicFilter];
            if (granted && !tooLate && inFlight.Unsubscribes == unsubscribes)
            {
                _subscriptions[topicFilter] = asked;
            }

            inFlight.Count--;
            if (inFlight.Count == 0)
            {
                _subscribesInFlight.Remove(topicFilter);
            }

            return !tooLate;
        }
    }

    /// <summary>
    /// Stops the connection cycle because the start's token was cancelled, unless the start is already decided.
    /// </summary>
    private void OnStartCanceled()
    {
        lock (_gate)
        {
            if (_startDecided)
            {
                return;
            }

            _startCanceled = true;
        }

        _stop.Cancel();
    }

    /// <summary>
    /// Completes the start with an outcome, unless it is already decided or its token stopped the cycle.
    /// </summary>
    /// <param name="ack">
    /// The first connection's CONNACK, or the refusal that stopped the client.
    /// </param>
    private void CompleteStart(MqttConnectAck ack)
    {
        lock (_gate)
        {
            if (_startDecided || _startCanceled)
            {
                return;
            }

            _startDecided = true;
        }

        _startRegistration.Unregister();
        Interlocked.Exchange(ref _started, null)?.TrySetResult(ack);
    }

    /// <summary>
    /// Fails a start that the cycle ended without deciding: cancelled when its token stopped the cycle, otherwise
    /// disposed, or the bug that ended the cycle.
    /// </summary>
    /// <param name="startToken">
    /// The start's token.
    /// </param>
    /// <param name="failure">
    /// The bug that ended the cycle, or <see langword="null"/>.
    /// </param>
    private void FinishStart(CancellationToken startToken, Exception? failure)
    {
        bool canceled;
        lock (_gate)
        {
            if (_startDecided)
            {
                return;
            }

            _startDecided = true;
            canceled = _startCanceled;
        }

        _startRegistration.Unregister();
        TaskCompletionSource<MqttConnectAck>? started = Interlocked.Exchange(ref _started, null);
        if (failure is not null)
        {
            started?.TrySetException(failure);
        }
        else if (canceled)
        {
            started?.TrySetCanceled(startToken);
        }
        else
        {
            started?.TrySetException(new ObjectDisposedException(GetType().FullName));
        }
    }

    /// <summary>
    /// The connection cycle: makes attempts until one is refused for good or the cycle is stopped, waiting out the
    /// back-off between them. It is the only caller of the callbacks other than <c>OnMessage</c>.
    /// </summary>
    /// <param name="startToken">
    /// The start's token, for the cancellation the start fails with.
    /// </param>
    /// <returns>
    /// A task that completes when the cycle has ended; it never fails. <see cref="Running"/> reports the end.
    /// </returns>
    private async Task RunAsync(CancellationToken startToken)
    {
        CancellationToken stop = _stop.Token;
        Exception? failure = null;
        try
        {
            int retry = 0;
            bool connectedBefore = false;
            while (true)
            {
                stop.ThrowIfCancellationRequested();
                if (retry > 0)
                {
                    TimeSpan delay = ReconnectBackoff.GetDelay(retry, _options.InitialDelay, _options.MaxDelay, _random());
                    await Task.Delay(delay, _time, stop).ConfigureAwait(false);
                }

                (AttemptEnd end, MqttConnectAck? refusal) = await AttemptAsync(connectedBefore, stop).ConfigureAwait(false);
                if (end == AttemptEnd.Stopped)
                {
                    // AttemptAsync returns the refusal with Stopped.
                    Invoke(_options.OnStopped, refusal!);
                    CompleteStart(refusal!);
                    return;
                }

                connectedBefore |= end is AttemptEnd.Disconnected or AttemptEnd.DisconnectedEarly;
                if (end == AttemptEnd.Disconnected)
                {
                    retry = 1;
                }
                else if (retry < int.MaxValue)
                {
                    retry++;
                }
            }
        }
        catch (OperationCanceledException) when (stop.IsCancellationRequested)
        {
            // Disposed, or the start's token stopped the cycle.
        }
        catch (Exception exception)
        {
            // A bug in the cycle: it ends, and the start and the dispose report it.
            failure = exception;
        }
        finally
        {
            FinishStart(startToken, failure);
            if (failure is null)
            {
                _ended.TrySetResult();
            }
            else
            {
                _ended.TrySetException(failure);
            }
        }
    }

    /// <summary>
    /// Connects the client of an attempt and, when it connects, subscribes again to what is remembered, reports the
    /// connection and completes the start. The CONNACK is this method's alone: it is handed to
    /// <c>OnConnected</c> and to the start, and nothing of the client's keeps it once this method has returned.
    /// </summary>
    /// <param name="client">
    /// The attempt's client, not yet connected.
    /// </param>
    /// <param name="isReconnect">
    /// Whether a connection was reported before.
    /// </param>
    /// <param name="stop">
    /// Stops the attempt.
    /// </param>
    /// <returns>
    /// <c>Failed</c> is <see langword="null"/> when the connection was reported, with the time it was made at in
    /// <c>ConnectedAt</c>; otherwise how the attempt ended, with the refusal when it is
    /// <see cref="AttemptEnd.Stopped"/>.
    /// </returns>
    /// <exception cref="OperationCanceledException">
    /// <paramref name="stop"/> was cancelled.
    /// </exception>
    private async Task<(AttemptEnd? Failed, MqttConnectAck? Refusal, long ConnectedAt)> OpenConnectionAsync(
        MqttWireClient client, bool isReconnect, CancellationToken stop)
    {
        MqttConnectAck ack;
        try
        {
            ack = await client.ConnectAsync(stop).ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            // Stopped, or ConfigureWebSocket threw.
            stop.ThrowIfCancellationRequested();
            ReportError(exception);
            return (AttemptEnd.Failed, null, 0);
        }

        if (!ack.IsConnected)
        {
            (AttemptEnd end, MqttConnectAck? refusal) = EndFailedConnect(ack);
            return (end, refusal, 0);
        }

        // With Session Present 1 the server kept the subscriptions: none is made again but those a SUBSCRIBE
        // without an answer may have replaced, unless the session was being rebuilt when its last connection
        // ended.
        (bool resubscribed, List<string>? granted) = ack.SessionPresent && SessionHoldsSubscriptions()
            ? await ResumeSubscriptionsAsync(client, stop).ConfigureAwait(false)
            : await ResubscribeAsync(client, ack.SessionPresent, stop).ConfigureAwait(false);
        if (!resubscribed)
        {
            return (AttemptEnd.Failed, null, 0);
        }

        PublishConnection(client, granted);
        long connectedAt = _time.GetTimestamp();
        Invoke(_options.OnConnected, new MqttConnectedInfo(isReconnect, ack));
        CompleteStart(ack);
        return (null, null, connectedAt);
    }

    /// <summary>
    /// Makes one attempt: asks for options, creates a new client and connects it; when it connects, subscribes again
    /// to what is remembered, reports the connection (<see cref="OpenConnectionAsync"/>), and waits for it to end.
    /// Every client it creates is disposed before it returns or throws.
    /// </summary>
    /// <param name="isReconnect">
    /// Whether a connection was reported before.
    /// </param>
    /// <param name="stop">
    /// Stops the attempt.
    /// </param>
    /// <returns>
    /// How the attempt ended, with the refusal when it is <see cref="AttemptEnd.Stopped"/>. A reported connection
    /// ends as <see cref="AttemptEnd.Disconnected"/> when it stayed up for at least <c>MaxDelay</c>, and as
    /// <see cref="AttemptEnd.DisconnectedEarly"/> otherwise.
    /// </returns>
    /// <exception cref="OperationCanceledException">
    /// <paramref name="stop"/> was cancelled. A connection that was reported is first reported as ended.
    /// </exception>
    private async Task<(AttemptEnd End, MqttConnectAck? Refusal)> AttemptAsync(bool isReconnect, CancellationToken stop)
    {
        TaskCompletionSource<MqttClientCloseInfo> closed = new(TaskCreationOptions.RunContinuationsAsynchronously);
        MqttWireClient? client = await CreateClientAsync(closed, stop).ConfigureAwait(false);
        if (client is null)
        {
            return (AttemptEnd.Failed, null);
        }

        try
        {
            // In a method of its own, so that the CONNACK, with its copy of the server's Authentication Data, is
            // not kept for as long as the connection lasts.
            (AttemptEnd? failed, MqttConnectAck? refusal, long connectedAt) =
                await OpenConnectionAsync(client, isReconnect, stop).ConfigureAwait(false);
            if (failed is { } end)
            {
                return (end, refusal);
            }

            await EndConnectionAsync(client, closed, stop).ConfigureAwait(false);

            // A connection that ends at once, such as one a second client with the same identifier takes over, must
            // not reset the back-off, or two such clients would reconnect every InitialDelay for ever.
            return _time.GetElapsedTime(connectedAt) >= _options.MaxDelay
                ? (AttemptEnd.Disconnected, null)
                : (AttemptEnd.DisconnectedEarly, null);
        }
        finally
        {
            // Waits until the client has finished, so no OnMessage comes after it; a second call only waits.
            await client.DisposeAsync().ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Creates the client of one attempt, with the options the <c>ClientOptions</c> callback returns and the
    /// reconnecting client's session.
    /// </summary>
    /// <param name="closed">
    /// Completes with the client's <c>OnClosed</c>.
    /// </param>
    /// <param name="stop">
    /// Stops the attempt.
    /// </param>
    /// <returns>
    /// The client, or <see langword="null"/> when the callback or the options failed, which was reported with
    /// <c>OnCallbackError</c>.
    /// </returns>
    /// <exception cref="OperationCanceledException">
    /// <paramref name="stop"/> was cancelled.
    /// </exception>
    private async Task<MqttWireClient?> CreateClientAsync(TaskCompletionSource<MqttClientCloseInfo> closed, CancellationToken stop)
    {
        try
        {
            MqttWireClientOptions clientOptions = CheckClientOptions(await _options.ClientOptions(stop).ConfigureAwait(false));
            return new MqttWireClient(clientOptions, _forwardMessage, info => closed.TrySetResult(info), _connector, _time, ArrayPool<byte>.Shared)
            {
                Session = _session,
            };
        }
        catch (Exception exception)
        {
            stop.ThrowIfCancellationRequested();
            ReportError(exception);
            return null;
        }
    }

    /// <summary>
    /// Waits for a reported connection to end, or for the cycle to stop, then disposes its client and reports the
    /// end with <c>OnDisconnected</c>.
    /// </summary>
    /// <param name="client">
    /// The connection's client.
    /// </param>
    /// <param name="closed">
    /// Completes with the client's <c>OnClosed</c>.
    /// </param>
    /// <param name="stop">
    /// Stops the wait; the connection is then ended by disposing its client.
    /// </param>
    /// <returns>
    /// A task that completes once <c>OnDisconnected</c> has returned.
    /// </returns>
    /// <exception cref="OperationCanceledException">
    /// <paramref name="stop"/> was cancelled; the end was reported first.
    /// </exception>
    private async Task EndConnectionAsync(MqttWireClient client, TaskCompletionSource<MqttClientCloseInfo> closed, CancellationToken stop)
    {
        bool stopping = false;
        try
        {
            await closed.Task.WaitAsync(stop).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stop.IsCancellationRequested)
        {
            stopping = true;
        }

        EndingConnection?.Invoke();
        lock (_gate)
        {
            // Forgotten in the hold that notes what the session may keep: an unsubscribe before it finds the
            // connection and is counted for it, and one after it finds its filter noted.
            _current = null;
            if (_session is not null)
            {
                // Every connection takes the list or drops it before it is published, so none is left to add to.
                Debug.Assert(_unconfirmed is null, "A published connection left unconfirmed filters behind.");
                _unconfirmed = UnconfirmedFilters(_subscriptions, _unanswered);
                _sessionFilters = SessionSnapshot(_subscriptions, _unanswered);
                _unanswered?.Clear();
                _sessionConnectionsEnded++;
                _sessionHoldsSubscriptions = true;
            }
        }

        await client.DisposeAsync().ConfigureAwait(false);

        // The client calls OnClosed for a connection that connected before its dispose completes; this only keeps
        // the wait from hanging should it not.
        closed.TrySetResult(new MqttClientCloseInfo(MqttClientCloseReason.Disposed, MqttReasonCode.Success, null, null));
        Invoke(_options.OnDisconnected, await closed.Task.ConfigureAwait(false));
        if (stopping)
        {
            throw new OperationCanceledException(stop);
        }
    }

    /// <summary>
    /// Notes, when a connection with a session ends, the remembered filters with a SUBSCRIBE or an UNSUBSCRIBE the
    /// server did not answer (<see cref="_unconfirmed"/>): the server's session may hold another QoS or
    /// Subscription Identifier for them than is remembered. The caller holds <see cref="_gate"/>, so each filter
    /// costs one lookup: the table holds each filter once, and the list is a new one, so nothing is searched for a
    /// filter it holds already.
    /// </summary>
    /// <param name="subscriptions">
    /// The remembered subscriptions.
    /// </param>
    /// <param name="unanswered">
    /// The filters with a subscribe or an unsubscribe that had no answer, each with their number; or
    /// <see langword="null"/>. It is left as it is.
    /// </param>
    /// <returns>
    /// The filters, each once; or <see langword="null"/> for none, the usual connection, which allocates nothing.
    /// </returns>
    internal static List<string>? UnconfirmedFilters(OrderedDictionary<string, RememberedSubscription> subscriptions,
        Dictionary<string, int>? unanswered)
    {
        if (unanswered is not { Count: > 0 })
        {
            return null;
        }

        List<string>? unconfirmed = null;
        foreach (string filter in unanswered.Keys)
        {
            // Not remembered: the resumed connection unsubscribes it, since it is among what the session may keep.
            if (!subscriptions.ContainsKey(filter))
            {
                continue;
            }

            (unconfirmed ??= []).Add(filter);
        }

        return unconfirmed;
    }

    /// <summary>
    /// Notes the filters the server may keep with the session when a connection ends: every remembered filter, in
    /// the order of the subscriptions, then those with a subscribe or an unsubscribe the server did not answer
    /// that are not remembered. The caller holds <see cref="_gate"/>, so the list is made in one piece, sized for both.
    /// </summary>
    /// <param name="subscriptions">
    /// The remembered subscriptions.
    /// </param>
    /// <param name="unanswered">
    /// The filters with a subscribe or an unsubscribe that had no answer, each with their number; or
    /// <see langword="null"/>. It is left as it is.
    /// </param>
    /// <returns>
    /// The filters, each once.
    /// </returns>
    internal static List<string> SessionSnapshot(OrderedDictionary<string, RememberedSubscription> subscriptions,
        Dictionary<string, int>? unanswered)
    {
        List<string> filters = new(subscriptions.Count + (unanswered?.Count ?? 0));
        filters.AddRange(subscriptions.Keys);
        if (unanswered is null)
        {
            return filters;
        }

        // Both tables hold each filter once, so one that is not remembered is not in the list yet.
        foreach (string filter in unanswered.Keys)
        {
            if (subscriptions.ContainsKey(filter))
            {
                continue;
            }

            filters.Add(filter);
        }

        return filters;
    }

    /// <summary>
    /// Whether a resumed session holds every remembered filter, so that none is made again.
    /// </summary>
    /// <returns>
    /// <see langword="false"/> when the server started a new session after the last connection whose re-subscribe
    /// completed, and the re-subscribe on it did not complete.
    /// </returns>
    private bool SessionHoldsSubscriptions()
    {
        lock (_gate)
        {
            return _sessionHoldsSubscriptions;
        }
    }

    /// <summary>
    /// Adds to a list of filters those of a set it does not hold yet.
    /// </summary>
    /// <param name="filters">
    /// The list, which grows.
    /// </param>
    /// <param name="more">
    /// The filters to add.
    /// </param>
    private static void AddMissing(List<string> filters, IEnumerable<string> more) =>
        filters.AddRange(more.Except(filters, StringComparer.Ordinal).ToList());

    /// <summary>
    /// Resumes a session that holds every remembered filter: takes the filters the server kept with it, for
    /// <see cref="PublishConnection"/>, which unsubscribes on the new connection those the application unsubscribed
    /// while it was away, and subscribes again to those whose subscription there may not be the one remembered
    /// (<see cref="_unconfirmed"/>). A session without any, the usual one, sends no SUBSCRIBE, waits for nothing
    /// and allocates nothing: the outcome is returned as it is, with no task to carry it.
    /// </summary>
    /// <param name="client">
    /// The new connection's client.
    /// </param>
    /// <param name="stop">
    /// Stops the wait for a SUBACK.
    /// </param>
    /// <returns>
    /// As <see cref="ResubscribeAsync"/>: whether the session is as remembered (<see langword="false"/> when the
    /// connection ended first), and the filters the server kept, or <see langword="null"/> for none.
    /// </returns>
    /// <exception cref="OperationCanceledException">
    /// <paramref name="stop"/> was cancelled.
    /// </exception>
    internal ValueTask<(bool Completed, List<string>? Granted)> ResumeSubscriptionsAsync(MqttWireClient client,
        CancellationToken stop)
    {
        List<string>? kept;
        List<string>? unconfirmed;
        lock (_gate)
        {
            kept = TakeSessionFiltersLocked();
            unconfirmed = _unconfirmed;
            _unconfirmed = null;

            // From here on a grant of an earlier connection comes too late (EndSubscribe).
            _sessionSettledAfter = _sessionConnectionsEnded;
        }

        return unconfirmed is null
            ? new ValueTask<(bool Completed, List<string>? Granted)>((true, kept))
            : new ValueTask<(bool Completed, List<string>? Granted)>(
                ConfirmSubscriptionsAsync(client, kept, unconfirmed, stop));
    }

    /// <summary>
    /// Subscribes a connection that resumed a session to each filter whose subscription there may not be the one
    /// remembered, with the QoS and the Subscription Identifier remembered, one after the other. A filter the server
    /// refuses, or one with an identifier on a server that announced it supports none, is forgotten and reported
    /// with <c>OnSubscriptionRefused</c>; <see cref="PublishConnection"/> then unsubscribes it, since the session
    /// may still keep it. A filter the application unsubscribed while away is left to
    /// <see cref="PublishConnection"/> as well.
    /// </summary>
    /// <param name="client">
    /// The new connection's client.
    /// </param>
    /// <param name="kept">
    /// The filters the server kept with the session, or <see langword="null"/>.
    /// </param>
    /// <param name="unconfirmed">
    /// The filters to subscribe to again, taken from <see cref="_unconfirmed"/>.
    /// </param>
    /// <param name="stop">
    /// Stops the wait for a SUBACK.
    /// </param>
    /// <returns>
    /// Whether every filter was answered, and then the filters the server kept. When the connection ended first,
    /// the filters not answered are put back for the next connection that resumes the session, with what the
    /// server kept.
    /// </returns>
    /// <exception cref="OperationCanceledException">
    /// <paramref name="stop"/> was cancelled.
    /// </exception>
    private async Task<(bool Completed, List<string>? Granted)> ConfirmSubscriptionsAsync(MqttWireClient client,
        List<string>? kept, List<string> unconfirmed, CancellationToken stop)
    {
        for (int i = 0; i < unconfirmed.Count; i++)
        {
            string filter = unconfirmed[i];
            RememberedSubscription remembered;
            lock (_gate)
            {
                // The application may have unsubscribed while away.
                if (!_subscriptions.TryGetValue(filter, out remembered))
                {
                    continue;
                }
            }

            MqttRequestResult result = await Subscribe(client, filter, remembered, stop).ConfigureAwait(false);
            if (result.IsSuccess)
            {
                continue;
            }

            if (result.Status is MqttRequestStatus.NotConnected or MqttRequestStatus.ConnectionLost)
            {
                // Sent or not, the server may still hold either subscription: this filter and the ones after it
                // are for the next connection. Nothing else notes any before a connection is published.
                unconfirmed.RemoveRange(0, i);
                lock (_gate)
                {
                    _unconfirmed = unconfirmed;
                }

                KeepSessionFilters(kept);
                return (false, null);
            }

            lock (_gate)
            {
                _subscriptions.Remove(filter);
            }

            Invoke(_options.OnSubscriptionRefused, filter, result);
        }

        return (true, kept);
    }

    /// <summary>
    /// Begins a re-subscribe: with a session, records that the server's session no longer holds every remembered
    /// filter, and forgets what the server kept when it started a new session.
    /// </summary>
    /// <param name="sessionPresent">
    /// Whether the server resumed the session.
    /// </param>
    /// <param name="remembered">
    /// The filters to subscribe to, with their QoS and Subscription Identifier, in the order they were first
    /// granted; empty for none.
    /// </param>
    /// <returns>
    /// The filters a resumed session may keep, which the re-subscribe adds to what it is granted, so that those the
    /// application forgot are unsubscribed once it completes; <see langword="null"/> for none.
    /// </returns>
    private List<string>? BeginResubscribe(bool sessionPresent,
        out KeyValuePair<string, RememberedSubscription>[] remembered)
    {
        lock (_gate)
        {
            if (_session is not null)
            {
                // Every remembered filter is subscribed again as it is remembered, the unconfirmed ones with them;
                // from here on a grant of an earlier connection comes too late (EndSubscribe).
                _unconfirmed = null;
                _sessionSettledAfter = _sessionConnectionsEnded;
                _sessionHoldsSubscriptions = false;
                if (!sessionPresent)
                {
                    _sessionFilters = null;
                }
            }

            remembered = [.. _subscriptions];
            return sessionPresent ? TakeSessionFiltersLocked() : null;
        }
    }

    /// <summary>
    /// Takes the filters the server may keep with the session; the caller holds <see cref="_gate"/>.
    /// </summary>
    /// <returns>
    /// The filters, or <see langword="null"/> for none.
    /// </returns>
    private List<string>? TakeSessionFiltersLocked()
    {
        List<string>? filters = _sessionFilters;
        _sessionFilters = null;
        return filters;
    }

    /// <summary>
    /// Adds what a re-subscribe that did not complete was granted to the filters the server may keep with the
    /// session, so that the next resumed connection unsubscribes those the application forgets meanwhile. Without a
    /// session it does nothing.
    /// </summary>
    /// <param name="granted">
    /// The filters granted, with those the resumed session was taken with, or <see langword="null"/>.
    /// </param>
    private void KeepSessionFilters(List<string>? granted)
    {
        if (_session is null || granted is null)
        {
            return;
        }

        lock (_gate)
        {
            if (_sessionFilters is null)
            {
                _sessionFilters = granted;
            }
            else
            {
                AddMissing(_sessionFilters, granted);
            }
        }
    }

    /// <summary>
    /// Subscribes a new connection to every remembered filter, one after the other in the order they were first
    /// granted. A filter the server refuses is forgotten and reported with <c>OnSubscriptionRefused</c>. With a
    /// session, a new one forgets what the server kept, and a resumed one that was being rebuilt adds what the server
    /// may keep to what is granted, so that what the application unsubscribed is unsubscribed there; a re-subscribe
    /// that does not complete adds what it was granted to what the server may keep, and is made again on the next
    /// connection.
    /// </summary>
    /// <param name="client">
    /// The new connection's client.
    /// </param>
    /// <param name="sessionPresent">
    /// Whether the server resumed the session.
    /// </param>
    /// <param name="stop">
    /// Stops the wait for a SUBACK.
    /// </param>
    /// <returns>
    /// Whether every filter was granted or refused (<see langword="false"/> when the connection ended first), and
    /// the filters the server granted, or <see langword="null"/> when there were none. What is remembered is changed
    /// only by refusals; a granted filter the application unsubscribed meanwhile is left to
    /// <see cref="PublishConnection"/>.
    /// </returns>
    /// <exception cref="OperationCanceledException">
    /// <paramref name="stop"/> was cancelled.
    /// </exception>
    private async Task<(bool Completed, List<string>? Granted)> ResubscribeAsync(MqttWireClient client,
        bool sessionPresent, CancellationToken stop)
    {
        List<string>? granted = BeginResubscribe(sessionPresent,
            out KeyValuePair<string, RememberedSubscription>[] remembered);

        // What a resumed session may keep is among the granted already; the remembered filters are each their own.
        HashSet<string>? kept = granted is null ? null : new HashSet<string>(granted, StringComparer.Ordinal);
        foreach ((string filter, RememberedSubscription asked) in remembered)
        {
            lock (_gate)
            {
                // The application may have unsubscribed meanwhile.
                if (!_subscriptions.ContainsKey(filter))
                {
                    continue;
                }
            }

            MqttRequestResult result = await Subscribe(client, filter, asked, stop).ConfigureAwait(false);
            if (result.IsSuccess)
            {
                if (kept?.Contains(filter) != true)
                {
                    (granted ??= []).Add(filter);
                }

                continue;
            }

            if (result.Status is MqttRequestStatus.NotConnected or MqttRequestStatus.ConnectionLost)
            {
                // A SUBSCRIBE that was sent may have reached the server, which then keeps the filter with the
                // session whether its SUBACK came or not; with NotConnected nothing was sent.
                if (result.Status == MqttRequestStatus.ConnectionLost && kept?.Contains(filter) != true)
                {
                    (granted ??= []).Add(filter);
                }

                KeepSessionFilters(granted);
                return (false, null);
            }

            lock (_gate)
            {
                _subscriptions.Remove(filter);
            }

            Invoke(_options.OnSubscriptionRefused, filter, result);
        }

        return (true, granted);
    }

    /// <summary>
    /// Makes a connection whose re-subscribe completed the one the application's requests go to. First, every
    /// granted filter the application unsubscribed during the re-subscribe is unsubscribed on the connection,
    /// without waiting for the UNSUBACK; the connection is published under <see cref="_gate"/> only once no such
    /// filter is left, so an <see cref="UnsubscribeAsync"/> either came before and is handled here, or sees the
    /// connection and unsubscribes there itself, and the application's own requests always follow these
    /// UNSUBSCRIBEs.
    /// </summary>
    /// <param name="client">
    /// The new connection's client.
    /// </param>
    /// <param name="granted">
    /// The filters the re-subscribe was granted, or <see langword="null"/>; the ones unsubscribed here are removed.
    /// </param>
    private void PublishConnection(MqttWireClient client, List<string>? granted)
    {
        while (true)
        {
            List<string>? forgotten = null;
            int? counted = null;
            lock (_gate)
            {
                if (granted is not null)
                {
                    int kept = 0;
                    for (int i = 0; i < granted.Count; i++)
                    {
                        string filter = granted[i];
                        if (_subscriptions.ContainsKey(filter))
                        {
                            granted[kept++] = filter;
                        }
                        else
                        {
                            (forgotten ??= []).Add(filter);
                        }
                    }

                    granted.RemoveRange(kept, granted.Count - kept);
                }

                if (forgotten is null)
                {
                    _current = client;
                    return;
                }

                if (_session is not null)
                {
                    // Until their UNSUBACKs come, the server may still keep these with the session.
                    foreach (string filter in forgotten)
                    {
                        counted = CountUnansweredLocked(filter);
                    }
                }
            }

            foreach (string filter in forgotten)
            {
                // Not awaited: OnConnected need not wait for the UNSUBACK, and a request that is never awaited is
                // left to the garbage collector. A connection that has ended meanwhile sends nothing.
                ValueTask<MqttRequestResult> unsubscribe = client.UnsubscribeAsync(filter, CancellationToken.None);
                _ = counted is int connection ? TrackUnsubscribeAsync(unsubscribe, filter, connection) : unsubscribe;
            }
        }
    }

    /// <summary>
    /// Calls the application's message handler under the callback lock; set as each connection's handler. An
    /// exception the handler throws passes to the connection, which ends with
    /// <see cref="MqttClientCloseReason.MessageHandlerThrew"/>.
    /// </summary>
    /// <param name="message">
    /// The message, valid only during the call.
    /// </param>
    private void ForwardMessage(in MqttPublish message)
    {
        lock (_callbackGate)
        {
            // Only set as a connection's handler when the application has one.
            _options.OnMessage!(in message);
        }
    }

    /// <summary>
    /// Calls a callback under the callback lock and reports what it throws.
    /// </summary>
    /// <typeparam name="T">
    /// The callback's argument.
    /// </typeparam>
    /// <param name="callback">
    /// The callback, or <see langword="null"/> to do nothing.
    /// </param>
    /// <param name="argument">
    /// Its argument.
    /// </param>
    private void Invoke<T>(Action<T>? callback, T argument)
    {
        if (callback is null)
        {
            return;
        }

        lock (_callbackGate)
        {
            try
            {
                callback(argument);
            }
            catch (Exception exception)
            {
                ReportErrorLocked(exception);
            }
        }
    }

    /// <summary>
    /// Calls a two-argument callback under the callback lock and reports what it throws.
    /// </summary>
    /// <param name="callback">
    /// The callback, or <see langword="null"/> to do nothing.
    /// </param>
    /// <param name="filter">
    /// The topic filter.
    /// </param>
    /// <param name="result">
    /// The outcome.
    /// </param>
    private void Invoke(Action<string, MqttRequestResult>? callback, string filter, MqttRequestResult result)
    {
        if (callback is null)
        {
            return;
        }

        lock (_callbackGate)
        {
            try
            {
                callback(filter, result);
            }
            catch (Exception exception)
            {
                ReportErrorLocked(exception);
            }
        }
    }

    /// <summary>
    /// Reports an exception to <c>OnCallbackError</c> under the callback lock.
    /// </summary>
    /// <param name="exception">
    /// The exception.
    /// </param>
    private void ReportError(Exception exception)
    {
        lock (_callbackGate)
        {
            ReportErrorLocked(exception);
        }
    }

    /// <summary>
    /// Reports an exception to <c>OnCallbackError</c>; the caller holds the callback lock. An exception that
    /// callback throws is ignored: there is nowhere left to report it.
    /// </summary>
    /// <param name="exception">
    /// The exception.
    /// </param>
    private void ReportErrorLocked(Exception exception)
    {
        if (_options.OnCallbackError is not Action<Exception> onError)
        {
            return;
        }

        try
        {
            onError(exception);
        }
#pragma warning disable RCS1075 // An empty catch of Exception is the point here.
        catch (Exception)
        {
            // OnCallbackError itself failed; there is nowhere left to report it, and the cycle carries on.
        }
#pragma warning restore RCS1075
    }

    /// <summary>
    /// The subscribes in flight to one filter, and how often the filter was unsubscribed while any was; under
    /// <see cref="_gate"/>.
    /// </summary>
    private sealed class SubscribesInFlight
    {
        /// <summary>
        /// Gets or sets the number of subscribes to the filter in flight.
        /// </summary>
        public int Count { get; set; }

        /// <summary>
        /// Gets or sets the number of unsubscribes of the filter since the entry was made; a subscribe remembers
        /// the filter only when this is what it was when the subscribe began.
        /// </summary>
        public int Unsubscribes { get; set; }
    }
}
