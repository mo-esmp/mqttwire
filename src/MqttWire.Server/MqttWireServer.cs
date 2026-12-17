using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using System.Diagnostics.Metrics;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using MqttWire.Link;
using MqttWire.Server.Internal;

namespace MqttWire.Server;

/// <summary>
/// The running server: lets the host look up the connections it has admitted. It has no public constructor; the
/// host gets it from dependency injection, and its handler may take it in its constructor.
/// </summary>
public sealed class MqttWireServer
{
    /// <summary>
    /// The services the handler is resolved from when the server starts, or <see langword="null"/> for a server
    /// that was given its handler.
    /// </summary>
    private readonly IServiceProvider? _services;

    /// <summary>
    /// The host's handler; <see langword="null"/> until it is resolved from <see cref="_services"/>, by
    /// <see cref="Start"/> or by whoever needs it first.
    /// </summary>
    private IMqttWireHandler? _handler;

    /// <summary>
    /// The one timer that runs <see cref="Sweep"/>, or <see langword="null"/> before <see cref="Start"/>; written
    /// and read under <see cref="ConnectionRegistry.Gate"/>.
    /// </summary>
    private ITimer? _sweepTimer;

    /// <summary>
    /// Completes when the stop has ended, or <see langword="null"/> before the first call of
    /// <see cref="StopAsync"/>; set once, under <see cref="ConnectionRegistry.Gate"/>.
    /// </summary>
    private TaskCompletionSource? _stopped;

    /// <summary>
    /// How long the last <see cref="Sweep"/> took, in timestamp units of <see cref="Time"/>; 0 before the first.
    /// Written by the sweep and read by whoever measures it, on different threads.
    /// </summary>
    private long _lastSweepTicks;

    /// <summary>
    /// The lock under which <see cref="TryMakeRoom"/> chooses whom to evict and moves each to Closing, so that two
    /// threads short of room for the same bytes never evict a connection each. Nothing is logged, returned to a pool
    /// or handed to a link under it: the evictions are finished by the thread that asked, once it has released the
    /// lock and decided again on what it asked room for.
    /// </summary>
    private readonly Lock _reliefGate = new();

    /// <summary>
    /// Creates the server; it enforces no deadline until <see cref="Start"/>.
    /// </summary>
    /// <param name="handler">
    /// The host's handler, called for every connection.
    /// </param>
    /// <param name="options">
    /// The options, already validated.
    /// </param>
    /// <param name="logger">
    /// The logger.
    /// </param>
    /// <param name="time">
    /// The clock every deadline is measured on, and that runs the sweep's timer.
    /// </param>
    /// <param name="pool">
    /// The pool every buffer is rented from.
    /// </param>
    /// <param name="pools">
    /// The pools of the queues and exchange records, or <see langword="null"/> for the server's own; given only by
    /// the tests of a pool that fails.
    /// </param>
    /// <param name="meterFactory">
    /// The factory the server's meter comes from, or <see langword="null"/> for a server without metrics.
    /// </param>
    internal MqttWireServer(IMqttWireHandler handler, MqttWireServerOptions options, ILogger<MqttWireServer> logger,
        TimeProvider time, ArrayPool<byte> pool, ServerPools? pools = null, IMeterFactory? meterFactory = null)
        : this(options, logger, time, pool, pools, meterFactory) =>
        _handler = handler;

    /// <summary>
    /// Creates the server the registration builds: without its handler, which is resolved from
    /// <paramref name="services"/> when the server starts. So the handler may itself take the server in its
    /// constructor, to look connections up, without the two waiting for each other.
    /// </summary>
    /// <param name="services">
    /// The services that hold the one <see cref="IMqttWireHandler"/>.
    /// </param>
    /// <param name="options">
    /// The options, already validated.
    /// </param>
    /// <param name="logger">
    /// The logger.
    /// </param>
    /// <param name="time">
    /// The clock every deadline is measured on, and that runs the sweep's timer.
    /// </param>
    /// <param name="pool">
    /// The pool every buffer is rented from.
    /// </param>
    /// <param name="meterFactory">
    /// The factory the server's meter comes from, or <see langword="null"/> for a server without metrics.
    /// </param>
    internal MqttWireServer(IServiceProvider services, MqttWireServerOptions options, ILogger<MqttWireServer> logger,
        TimeProvider time, ArrayPool<byte> pool, IMeterFactory? meterFactory = null)
        : this(options, logger, time, pool, pools: null, meterFactory) =>
        _services = services;

    /// <summary>
    /// Creates the server but for its handler.
    /// </summary>
    /// <param name="options">
    /// The options, already validated.
    /// </param>
    /// <param name="logger">
    /// The logger.
    /// </param>
    /// <param name="time">
    /// The clock every deadline is measured on, and that runs the sweep's timer.
    /// </param>
    /// <param name="pool">
    /// The pool every buffer is rented from.
    /// </param>
    /// <param name="pools">
    /// The pools of the queues and exchange records, or <see langword="null"/> for the server's own.
    /// </param>
    /// <param name="meterFactory">
    /// The factory the server's meter comes from, or <see langword="null"/> for a server without metrics.
    /// </param>
    /// <exception cref="Exception">
    /// A listener threw when one of the server's instruments was published; no server is made.
    /// </exception>
    private MqttWireServer(MqttWireServerOptions options, ILogger<MqttWireServer> logger, TimeProvider time,
        ArrayPool<byte> pool, ServerPools? pools, IMeterFactory? meterFactory)
    {
        Options = options;
        Logger = logger;
        Time = time;
        StartedAt = time.GetTimestamp();
        Pool = pool;
        Pools = pools ?? new ServerPools();
        OutgoingBudget = options.MaxTotalOutgoingBytes is long limit ? new OutgoingBudget(limit) : null;
        SessionExpiryCap = (uint)Math.Clamp(options.MaxSessionExpiryInterval.Ticks / TimeSpan.TicksPerSecond, 0,
            uint.MaxValue);
        ConnectDeadlineLength = ToTimestampLength(ServerLimits.ConnectDeadline, time);
        AuthenticationDeadlineLength = ToTimestampLength(ServerLimits.AuthenticationDeadline, time);
        CloseDeadlineLength = ToTimestampLength(ServerLimits.CloseDeadline, time);
        PartialPacketDeadlineLength = ToTimestampLength(ServerLimits.PartialPacketDeadline, time);
        WriteDeadlineLength = ToTimestampLength(ServerLimits.WriteDeadline, time);
        AcknowledgementDeadlineLength = ToTimestampLength(ServerLimits.AcknowledgementDeadline, time);
        Metrics = meterFactory is null ? null : new ServerMetrics(meterFactory, Registry);
    }

    /// <summary>
    /// Gets the number of connections that have a client identifier's place: every connection from its admission
    /// until it has closed, one that is closing included, counted until just before its
    /// <see cref="IMqttWireHandler.OnClosed"/>.
    /// </summary>
    /// <remarks>
    /// It takes, for a moment, the server's lock that <see cref="IMqttWireHandler.OnAdmit"/> runs under. So a host
    /// must never call it while it holds a lock of its own that its <see cref="IMqttWireHandler.OnAdmit"/> also
    /// takes: the two threads would take the two locks in opposite orders and wait for each other for ever.
    /// </remarks>
    public int ConnectionCount => Registry.ActiveCount;

    /// <summary>
    /// Gets the host's handler. <see cref="Start"/> resolves it, and so does the first connection of a server that
    /// was not started, so every later read is that of a field.
    /// </summary>
    /// <exception cref="Exception">
    /// The handler was not resolved yet and could not be: its constructor threw, or it is not registered.
    /// </exception>
    internal IMqttWireHandler Handler => _handler ?? ResolveHandler();

    /// <summary>
    /// Gets the options.
    /// </summary>
    internal MqttWireServerOptions Options { get; }

    /// <summary>
    /// Gets the logger.
    /// </summary>
    internal ILogger<MqttWireServer> Logger { get; }

    /// <summary>
    /// Gets the clock every deadline is measured on.
    /// </summary>
    internal TimeProvider Time { get; }

    /// <summary>
    /// Gets the timestamp of <see cref="Time"/> at which the server was created. The end of a waiting delivery's
    /// lifetime is kept as a whole second counted from it, which so fits four bytes for 136 years.
    /// </summary>
    internal long StartedAt { get; }

    /// <summary>
    /// Gets how long the last <see cref="Sweep"/> took, in timestamp units of <see cref="Time"/>
    /// (<see cref="TimeProvider.TimestampFrequency"/> of them are a second); 0 before the first sweep. The
    /// benchmark reports it (design 6.14).
    /// </summary>
    internal long LastSweepTicks => Volatile.Read(ref _lastSweepTicks);

    /// <summary>
    /// Gets the pool every buffer is rented from.
    /// </summary>
    internal ArrayPool<byte> Pool { get; }

    /// <summary>
    /// Gets the connections: the slots the sweep walks and the client-id table.
    /// </summary>
    internal ConnectionRegistry Registry { get; } = new();

    /// <summary>
    /// Gets the server's meter and its instruments, or <see langword="null"/> for a server made without a meter
    /// factory, which only the tests and the benchmarks make.
    /// </summary>
    internal ServerMetrics? Metrics { get; }

    /// <summary>
    /// Gets the pools of the objects a busy connection needs; an idle connection holds none of them.
    /// </summary>
    internal ServerPools Pools { get; }

    /// <summary>
    /// Gets the bytes counted for all open connections together, what waits to be sent and the credit the
    /// connections have taken for what they queue next, or <see langword="null"/> when
    /// <see cref="MqttWireServerOptions.MaxTotalOutgoingBytes"/> is not set: then nothing is counted across
    /// connections, and a connection's send path does no more than read this property.
    /// </summary>
    internal OutgoingBudget? OutgoingBudget { get; }

    /// <summary>
    /// Gets the longest Session Expiry Interval the server grants, in seconds, from
    /// <see cref="MqttWireServerOptions.MaxSessionExpiryInterval"/>; 0 when it keeps no session.
    /// </summary>
    internal uint SessionExpiryCap { get; }

    /// <summary>
    /// Gets a value indicating whether the server is stopping: from the first call of <see cref="StopAsync"/> on, the
    /// admission step lets no connection in, the connect phase refuses a CONNECT with <c>0x8B</c> before asking the
    /// host, a connection that takes its slot is aborted at once, and the endpoint answers a new request with HTTP
    /// 503. It is set under <see cref="ConnectionRegistry.Gate"/>, so an admission and the taking of a slot, which run
    /// under the same lock, either precede it or see it; read without the lock, it may be a moment late.
    /// </summary>
    internal bool IsStopping => Registry.IsStopping;

    /// <summary>
    /// Gets <see cref="ServerLimits.ConnectDeadline"/> in units of <see cref="Time"/>'s timestamps.
    /// </summary>
    internal long ConnectDeadlineLength { get; }

    /// <summary>
    /// Gets <see cref="ServerLimits.AuthenticationDeadline"/> in units of <see cref="Time"/>'s timestamps.
    /// </summary>
    internal long AuthenticationDeadlineLength { get; }

    /// <summary>
    /// Gets <see cref="ServerLimits.CloseDeadline"/> in units of <see cref="Time"/>'s timestamps.
    /// </summary>
    internal long CloseDeadlineLength { get; }

    /// <summary>
    /// Gets <see cref="ServerLimits.PartialPacketDeadline"/> in units of <see cref="Time"/>'s timestamps.
    /// </summary>
    internal long PartialPacketDeadlineLength { get; }

    /// <summary>
    /// Gets <see cref="ServerLimits.WriteDeadline"/> in units of <see cref="Time"/>'s timestamps.
    /// </summary>
    internal long WriteDeadlineLength { get; }

    /// <summary>
    /// Gets <see cref="ServerLimits.AcknowledgementDeadline"/> in units of <see cref="Time"/>'s timestamps.
    /// </summary>
    internal long AcknowledgementDeadlineLength { get; }

    /// <summary>
    /// Looks up the connection that has a client identifier: the one admitted last for it, from its admission until
    /// it has closed. So it may be closing already, in which case its <see cref="MqttWireConnection.TrySend(MqttTopic, ReadOnlyMemory{byte}, MqttQoS)"/>
    /// answers <see cref="MqttSendResult.NotOpen"/>; it is found until just before its
    /// <see cref="IMqttWireHandler.OnClosed"/>.
    /// </summary>
    /// <param name="clientId">
    /// The client identifier.
    /// </param>
    /// <param name="connection">
    /// The connection when found; otherwise <see langword="null"/>.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when a connection has this client identifier; <see langword="false"/> otherwise.
    /// </returns>
    /// <remarks>
    /// It takes, for a moment, the server's lock that <see cref="IMqttWireHandler.OnAdmit"/> runs under. So a host
    /// must never call it while it holds a lock of its own that its <see cref="IMqttWireHandler.OnAdmit"/> also
    /// takes: the two threads would take the two locks in opposite orders and wait for each other for ever.
    /// </remarks>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="clientId"/> is <see langword="null"/>.
    /// </exception>
    public bool TryGetConnection(string clientId, [NotNullWhen(true)] out MqttWireConnection? connection)
    {
        ArgumentNullException.ThrowIfNull(clientId);
        return Registry.TryGet(clientId, out connection);
    }

    /// <summary>
    /// Resolves the host's handler, when the server was not given it, and creates the one timer that runs the sweep
    /// every <see cref="ServerLimits.SweepInterval"/>, from <see cref="Time"/>. The host calls it before the web
    /// server accepts a connection, so the handler exists before the first connection needs it.
    /// </summary>
    /// <exception cref="InvalidOperationException">
    /// The server was already started, or has been stopped; nothing changes.
    /// </exception>
    /// <exception cref="Exception">
    /// The handler could not be resolved: its constructor threw, or it is not registered. The server is not started.
    /// </exception>
    internal void Start()
    {
        // Outside the lock: the handler's constructor is the host's code and may call the server.
        _ = Handler;
        lock (Registry.Gate)
        {
            if (_sweepTimer is not null)
            {
                throw new InvalidOperationException("The server was already started.");
            }

            if (Registry.IsStopping)
            {
                throw new InvalidOperationException("The server was stopped.");
            }

            // The state is always this server, passed just below.
            _sweepTimer = Time.CreateTimer(static state => ((MqttWireServer)state!).Sweep(), this,
                ServerLimits.SweepInterval, ServerLimits.SweepInterval);
        }
    }

    /// <summary>
    /// Stops the server (design 6.6, "When the host stops"). It sets <see cref="IsStopping"/> under
    /// <see cref="ConnectionRegistry.Gate"/>, so that no admission can follow; then ends every connection that has a
    /// slot, each as its state calls for (see <see cref="MqttWireConnection.BeginStop"/>): an Active one is closed
    /// with <c>0x8B</c>, an Accepted one is aborted, an Authenticating one has its host's token cancelled and is
    /// answered with CONNACK <c>0x8B</c>, and a Closing one is left to its own close. A connection that takes its
    /// slot after the flag was set learns it in the same hold of the lock (<see cref="ConnectionRegistry.Add"/>) and
    /// is aborted at once by its own run, so every connection is either found by the walk or aborts itself, and none
    /// needs the sweep to end; this holds also for one that takes its slot after the stop has completed. The stop
    /// then waits until no slot is taken, which is after every
    /// <see cref="IMqttWireHandler.OnClosed"/> has returned and every buffer is back; the sweep keeps running
    /// meanwhile and aborts every link still open at its close deadline, so the wait is bounded and never on a peer.
    /// The one exception is a connection whose host has not returned from
    /// <see cref="IMqttWireHandler.OnConnectAsync"/> one close deadline after its token was cancelled: the stop logs
    /// it and no longer waits for it (<see cref="ConnectionRegistry.TryAbandon"/>), and that connection keeps its
    /// slot, and a read buffer if it kept one behind its CONNECT, until the host's call returns.
    /// Last, it disposes the sweep's timer: a sweep already running finishes harmlessly, and none starts afterwards.
    /// It never blocks a thread: the walk runs on the calling thread, and the rest is a continuation of the wait.
    /// </summary>
    /// <returns>
    /// A task that completes when the server has stopped; it does not fail. Every call returns the same task. A call
    /// before <see cref="Start"/> completes at once, with <see cref="IsStopping"/> set.
    /// </returns>
    internal Task StopAsync()
    {
        TaskCompletionSource stopped;
        ITimer? sweepTimer;
        lock (Registry.Gate)
        {
            if (_stopped is not null)
            {
                return _stopped.Task;
            }

            Registry.MarkStopping();

            // No session is parked after this: a link that ends now finds the server stopping.
            while (Registry.AwayCountLocked > 0)
            {
                _ = EndAwaySession(Registry.AwayAtLocked(Registry.AwayCountLocked - 1), CloseCause.ServerStopping);
            }

            _stopped = stopped = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            sweepTimer = _sweepTimer;
        }

        if (sweepTimer is null)
        {
            Metrics?.StopQueues();
            stopped.SetResult();
            return stopped.Task;
        }

        MqttWireConnection?[] slots = Registry.Slots;
        for (int i = 0; i < slots.Length; i++)
        {
            Volatile.Read(ref slots[i])?.BeginStop();
        }

        _ = CompleteStopAsync(sweepTimer, stopped);
        return stopped.Task;
    }

    /// <summary>
    /// The end of the stop: waits until no connection holds a slot, then disposes the sweep's timer, sets the queues'
    /// instruments to 0 for good (a sweep still running may finish after the dispose, and publishes nothing then), and
    /// completes the stop's task.
    /// </summary>
    /// <param name="sweepTimer">
    /// The sweep's timer.
    /// </param>
    /// <param name="stopped">
    /// The stop's completion.
    /// </param>
    /// <returns>
    /// A task that completes with the stop; it does not fail.
    /// </returns>
    private async Task CompleteStopAsync(ITimer sweepTimer, TaskCompletionSource stopped)
    {
        await Registry.WhenEmptyAsync().ConfigureAwait(false);
        sweepTimer.Dispose();
        Metrics?.StopQueues();
        stopped.SetResult();
    }

    /// <summary>
    /// Runs one connection from its accept until it is Closed.
    /// </summary>
    /// <param name="httpContext">
    /// The context of the WebSocket request.
    /// </param>
    /// <param name="link">
    /// The link to run over, or <see langword="null"/> to accept the WebSocket of <paramref name="httpContext"/>.
    /// </param>
    /// <returns>
    /// A task that completes when the connection is Closed. It does not fail for anything the client does; it
    /// fails only when the WebSocket cannot be accepted.
    /// </returns>
    /// <exception cref="Exception">
    /// The server was not started and its handler could not be resolved; no connection is created.
    /// </exception>
    internal Task RunConnectionAsync(HttpContext httpContext, IMqttLink? link)
    {
        // A server that was not started resolves its handler here, before the connection can reach any lock.
        _ = Handler;
        MqttWireConnection connection = new(this, httpContext);
        return connection.RunAsync(link);
    }

    /// <summary>
    /// Resolves the host's handler from the services the registration gave the server. The container creates the
    /// singleton once, whatever the number of threads that ask, so every caller gets the same handler and no lock is
    /// needed here.
    /// </summary>
    /// <returns>
    /// The handler.
    /// </returns>
    /// <exception cref="Exception">
    /// The handler's constructor threw, or no handler is registered; nothing is kept, and a later call tries again.
    /// </exception>
    private IMqttWireHandler ResolveHandler()
    {
        // A server without a handler was given the services to resolve it from: the two constructors set one or the other.
        IMqttWireHandler handler = _services!.GetRequiredService<IMqttWireHandler>();
        Volatile.Write(ref _handler, handler);
        return handler;
    }

    /// <summary>
    /// The admission step (design 6.6, "Admission and takeover"), one atomic step under
    /// <see cref="ConnectionRegistry.Gate"/>: finds the connection that has the client id now, asks the host's
    /// <see cref="IMqttWireHandler.OnAdmit"/>, and on acceptance makes the new connection the one in the table,
    /// admitted and Active, with its send path reserved for its CONNACK. Two connections for one client id go through
    /// it one after the other, and the second sees the first as the one it replaces. The caller closes the replaced
    /// connection once the lock is released.
    /// </summary>
    /// <remarks>
    /// With sessions (the design of sessions, 4.2): a CONNECT with Clean Start 0 whose client id has a session that
    /// has not ended resumes it. The new connection's <see cref="MqttWireConnection.SessionPresent"/> is set before
    /// the host is asked; on acceptance the session's handle stays in the table, and the new connection becomes the
    /// session's link: now, when the client is away, or once the session's link that is still connected has parked
    /// it (<paramref name="away"/>). Any other CONNECT ends the session it finds, as a takeover, and gets a session
    /// of its own when it asks for one and the server grants it.
    /// </remarks>
    /// <param name="connection">
    /// The new connection, which the host's <see cref="IMqttWireHandler.OnConnectAsync"/> accepted.
    /// </param>
    /// <param name="replaced">
    /// The connection the new one took the client id from when the result accepts and there was one; otherwise
    /// <see langword="null"/>. It may be closing already.
    /// </param>
    /// <param name="full">
    /// <see langword="true"/> when the connection was refused because the server holds
    /// <see cref="MqttWireServerOptions.MaxConnections"/> connections and this one would replace none; otherwise
    /// <see langword="false"/>.
    /// </param>
    /// <param name="away">
    /// For a resumption whose session's link is still connected: what to wait on before the new connection is
    /// attached, <paramref name="replaced"/> being that link, to close with <see cref="CloseCause.SessionMoved"/>.
    /// Otherwise <see langword="null"/>.
    /// </param>
    /// <returns>
    /// The host's answer. A refusal with <see cref="MqttReasonCode.ServerShuttingDown"/>, without asking the host,
    /// when the server is stopping or the connection is no longer Authenticating (it has begun to close); a refusal
    /// with <see cref="MqttReasonCode.QuotaExceeded"/>, without asking the host either, when the server is full
    /// (<paramref name="full"/>). A refusal changes nothing.
    /// </returns>
    /// <exception cref="Exception">
    /// <see cref="IMqttWireHandler.OnAdmit"/> threw (the host's bug), or the clock or the table did; the lock is
    /// released, the send path is no longer reserved, and the connection was not admitted.
    /// </exception>
    internal MqttAdmitResult Admit(MqttWireConnection connection, out MqttWireConnection? replaced, out bool full,
        out Task? away)
    {
        replaced = null;
        full = false;
        away = null;
        lock (Registry.Gate)
        {
            // Entering the step reserves the connection's send path for its CONNACK; a refusal gives it up again.
            if (IsStopping || !connection.TryEnterAdmission())
            {
                return MqttAdmitResult.Refuse(MqttReasonCode.ServerShuttingDown);
            }

            bool accepted = false;
            try
            {
                MqttWireConnection? existing = FindForAdmission(connection.ClientId);
                ServerSession? session = existing?.Session;
                connection.MarkResuming(session is not null && !connection.AsksCleanStart && CanResume(session));
                if (existing is null && Options.MaxConnections is int maxConnections
                    && !Registry.HasPlaceForNew(maxConnections))
                {
                    // A takeover replaces a connection and so always has a place; a new one is refused before OnAdmit
                    // is called.
                    full = true;
                    return MqttAdmitResult.Refuse(MqttReasonCode.QuotaExceeded, MqttWireConnection.ConnectionLimitReason);
                }

                MqttAdmitResult result = Handler.OnAdmit(connection, existing);
                if (!result.IsAccepted)
                {
                    return result;
                }

                // The clock is read before anything changes, and the reservation is kept only once everything
                // has: whatever throws here (the clock, the table) leaves the connection refused, its send path
                // given up by the finally below.
                long now = Time.GetTimestamp();
                replaced = TakeClientId(connection, existing, session, now, out away);
                connection.MarkAdmitted(now);
                accepted = true;
                return result;
            }
            finally
            {
                if (!accepted)
                {
                    connection.LeaveRefusedAdmission();
                }
            }
        }
    }

    /// <summary>
    /// Finds the connection a client id is taken by, for an admission; an away session whose interval has passed
    /// and that the sweep has not reached yet is ended now, with <see cref="CloseCause.SessionExpired"/>, so that
    /// it is never resumed (only reclaiming the memory of one nobody asks for waits for the sweep). The caller holds
    /// the registry's lock.
    /// </summary>
    /// <param name="clientId">
    /// The client id.
    /// </param>
    /// <returns>
    /// The connection, or <see langword="null"/> when the id is free, an expired session's included.
    /// </returns>
    /// <exception cref="Exception">
    /// The clock threw; nothing changed.
    /// </exception>
    private MqttWireConnection? FindForAdmission(string clientId)
    {
        MqttWireConnection? existing = Registry.Find(clientId);
        if (existing?.Session is not { } session)
        {
            return existing;
        }

        long now = Time.GetTimestamp();
        bool expired;
        lock (session.Gate)
        {
            expired = session.HasExpired(now, Time.TimestampFrequency);
        }

        if (!expired)
        {
            return existing;
        }

        _ = EndAwaySession(session, CloseCause.SessionExpired);
        return Registry.Find(clientId);
    }

    /// <summary>
    /// Makes room in <see cref="OutgoingBudget"/> for bytes a connection could not count (the design of the limits
    /// across connections, 5.3). It walks the slots for the open connection that has the most bytes waiting, and on
    /// that walk takes back the credit the open connections hold in the total and do not use (the design of credit
    /// in chunks), which is room the server has: when that is enough, nobody is evicted. From before that walk
    /// until the relief ends no connection takes or keeps credit (<see cref="OutgoingBudget.BeginRelief"/>), and
    /// the walk takes the lock of every connection that shows credit, held or about to be, so that none is made
    /// behind it.
    /// Otherwise it evicts the connection it found with <c>0x97</c>: in the usual case, one connection that holds most of the total,
    /// that is all, and nothing is rented or sorted. Only when the bytes still do not fit, and more connections have
    /// bytes waiting, does it walk again, into arrays from the shared pool as long as the connections the first walk
    /// counted, and evict those largest first (<see cref="EvictLargestFirst"/>), until the bytes fit, or until the
    /// requester no longer needs to queue them: each eviction takes the waiting bytes out of the total in the hold
    /// that moves the evicted connection to Closing, and before each the requester is asked again, under its lock,
    /// whether its message or answer would still wait (<see cref="MqttWireConnection.StillNeedsRoom"/>). The requester
    /// is one of the candidates, with what waits for it, not with the bytes it asks room for. A candidate whose queue
    /// has been written out since the walk is left open
    /// (<see cref="MqttWireConnection.TryBeginEvictionForServerTotal"/>). A walk reads the two counts of a
    /// connection that shows no credit without its lock, and so may catch one between its two changes of them, where
    /// what waits for it looks like nothing; so a walk that finds nothing waiting anywhere is not believed: the slots
    /// are walked again with every connection's lock taken (<see cref="MqttWireConnection.TakeBackCredit"/>), which
    /// waits for such a change to end.
    /// Only when that walk finds nothing either, with the total still short and the requester still in need, is the
    /// requester evicted, a connection with nothing waiting: the total is then in charges being made at that moment.
    /// One relief runs at a time, so two threads short of room for the same bytes never evict a connection each: the
    /// second finds the room the first made. Called outside every connection's lock and the registry's; an eviction
    /// takes the evicted connection's lock and calls no code of the host's.
    /// </summary>
    /// <remarks>
    /// An eviction is made here by half (the design of the eviction outside the relief lock): the move to Closing,
    /// which is what makes the room. The other half of each, its log line, the buffers that go back to their pools
    /// and the abort of its link or its DISCONNECT, is left in <paramref name="evictions"/> for the caller, so that
    /// the threads that wait for the relief's lock meanwhile wait for no link. The caller finishes them
    /// (<see cref="PendingEvictions.Finish"/>) outside every lock, once it has decided again on what it asked room
    /// for, so that the room is taken by the message it was made for before this thread spends time on links; a
    /// caller that finds the total short again at that decision asks again first, with what this call began still
    /// in <paramref name="evictions"/>. It finishes them whatever is thrown here or there, since a connection moved
    /// to Closing does not end before its abort has been issued.
    /// </remarks>
    /// <param name="requester">
    /// The connection that asks for room.
    /// </param>
    /// <param name="bytes">
    /// The bytes it could not count, at most <see cref="MqttWireServerOptions.MaxOutgoingBytes"/>, so at most the
    /// limit.
    /// </param>
    /// <param name="deliveryQoS">
    /// The QoS of the delivery that asks, or <see langword="null"/> for an answer of the read path.
    /// </param>
    /// <param name="evictions">
    /// Where the evictions begun here are kept for the caller to finish, behind those an earlier call for the same
    /// message or answer left in it. The requester's own is among them when the result is <see langword="false"/>.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the requester is to decide again: there may be room now, or it may not need it any
    /// more; <see langword="false"/> when the requester itself was evicted.
    /// </returns>
    /// <exception cref="Exception">
    /// The clock threw as a connection was moved to Closing, or the shared pool had no array. The evictions begun
    /// before that are in <paramref name="evictions"/>, for the caller to finish all the same.
    /// </exception>
    internal bool TryMakeRoom(MqttWireConnection requester, int bytes, MqttQoS? deliveryQoS,
        ref PendingEvictions evictions)
    {
        // Only a connection of a server with the limit set is ever refused a charge, and so asks.
        OutgoingBudget budget = OutgoingBudget!;
        lock (_reliefGate)
        {
            if (budget.HasRoom(bytes))
            {
                return true;
            }

            // From here to the end of the relief no connection takes or keeps credit, so what the walk takes back is
            // all there is, and nobody is evicted for room a connection holds unused.
            budget.BeginRelief();
            try
            {
                return TryMakeRoomInRelief(budget, requester, bytes, deliveryQoS, ref evictions);
            }
            finally
            {
                budget.EndRelief();
            }
        }
    }

    /// <summary>
    /// The relief of <see cref="TryMakeRoom"/>, in the hold of its lock and between
    /// <see cref="OutgoingBudget.BeginRelief"/> and <see cref="OutgoingBudget.EndRelief"/>: takes back the unused
    /// credit, and evicts when that is not room enough.
    /// </summary>
    /// <param name="budget">
    /// The server's total.
    /// </param>
    /// <param name="requester">
    /// The connection that asks for room.
    /// </param>
    /// <param name="bytes">
    /// The bytes it could not count.
    /// </param>
    /// <param name="deliveryQoS">
    /// The QoS of the delivery that asks, or <see langword="null"/> for an answer of the read path.
    /// </param>
    /// <param name="evictions">
    /// Where the evictions begun here are kept for the caller to finish.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the requester is to decide again; <see langword="false"/> when it was evicted.
    /// </returns>
    /// <exception cref="Exception">
    /// The clock threw as a connection was moved to Closing, or the shared pool had no array; the evictions begun
    /// before that are in <paramref name="evictions"/>.
    /// </exception>
    private bool TryMakeRoomInRelief(OutgoingBudget budget, MqttWireConnection requester, int bytes,
        MqttQoS? deliveryQoS, ref PendingEvictions evictions)
    {
        // The walk takes back the credit the connections hold and do not use, the requester's too, before anyone is
        // evicted: when that is the room, the check that follows finds it, and nobody is.
        MqttWireConnection?[] slots = Registry.Slots;
        int count = FindLargestQueue(budget, slots, everyLock: false, out MqttWireConnection? largest);
        if (count == 0 && !budget.HasRoom(bytes))
        {
            // The total is short still, so something waits somewhere: a walk that saw nothing caught the connections
            // that hold it in the middle of a change. Under their locks the counts are whole.
            count = FindLargestQueue(budget, slots, everyLock: true, out largest);
        }

        if (budget.HasRoom(bytes) || !requester.StillNeedsRoom(deliveryQoS))
        {
            return true;
        }

        if (largest is null)
        {
            // Nothing waits anywhere, under the locks either: the total is in charges being made now.
            _ = evictions.TryBegin(requester, onlyWithQueuedBytes: false);
            return false;
        }

        if (evictions.TryBegin(largest, onlyWithQueuedBytes: true) && ReferenceEquals(largest, requester))
        {
            return false;
        }

        // With one queue found, or the room made, or the need gone, the requester decides again, and asks again if
        // it is still short; the arrays are rented only for a relief that has to evict more than one.
        return count == 1 || budget.HasRoom(bytes) || !requester.StillNeedsRoom(deliveryQoS)
            || EvictLargestFirst(budget, requester, bytes, deliveryQoS, slots, count - 1, ref evictions);
    }

    /// <summary>
    /// Finds the open connection that has the most bytes waiting now, and counts those that have any, walking the
    /// slots without the registry's lock, as the sweep does, and renting nothing. On its way it takes back the credit
    /// each open connection holds in the server's total and does not use (the design of credit in chunks, 5.4): it
    /// reads the one field without the connection's lock (<see cref="MqttWireConnection.CreditBytesNow"/>) and takes
    /// the lock only of a connection that shows some (<see cref="MqttWireConnection.TakeBackCredit"/>), which waits
    /// for a chunk that connection is taking at that moment. A connection that shows none holds none, and comes to
    /// hold none until the relief ends; so once the walk has passed a connection, the total counts for it what waits
    /// for it and no more. A walk past connections that hold no credit, which is every walk near the limit but the
    /// first, costs one read more for each than it did before credit. A connection is chosen by the bytes that wait
    /// for it, never by its credit. Called by the relief once it has begun
    /// (<see cref="OutgoingBudget.BeginRelief"/>).
    /// </summary>
    /// <param name="budget">
    /// The server's total, which the credit goes back to.
    /// </param>
    /// <param name="slots">
    /// The registry's slots.
    /// </param>
    /// <param name="everyLock">
    /// <see langword="false"/> to read the counts of a connection that shows no credit without its lock
    /// (<see cref="MqttWireConnection.QueuedBytesNow"/>): a figure may then be a moment late, or mix two moments and
    /// be too low or too high, which the eviction checks again under the lock. <see langword="true"/> to take every
    /// open connection's lock for its figure, for the walk that follows one that found nothing.
    /// </param>
    /// <param name="largest">
    /// The connection that has the most waiting, the first of them when several have as much; <see langword="null"/>
    /// when none has any.
    /// </param>
    /// <returns>
    /// How many open connections have bytes waiting.
    /// </returns>
    private static int FindLargestQueue(OutgoingBudget budget, MqttWireConnection?[] slots, bool everyLock,
        out MqttWireConnection? largest)
    {
        largest = null;
        int most = 0;
        int count = 0;
        for (int i = 0; i < slots.Length; i++)
        {
            MqttWireConnection? connection = Volatile.Read(ref slots[i]);
            if (connection is null || connection.StateNow != ConnectionState.Active)
            {
                continue;
            }

            int bytes = everyLock || connection.CreditBytesNow != 0
                ? connection.TakeBackCredit(budget)
                : connection.QueuedBytesNow;
            if (bytes <= 0)
            {
                continue;
            }

            count++;
            if (bytes > most)
            {
                most = bytes;
                largest = connection;
            }
        }

        return count;
    }

    /// <summary>
    /// Evicts more connections for a relief whose largest queue did not free enough: walks the slots again into two
    /// arrays from the shared pool, sorts the connections found by the bytes each has waiting, and evicts them largest
    /// first until the bytes fit or the requester no longer needs to queue them. Called in the hold of the relief's
    /// lock by <see cref="TryMakeRoom"/>. The arrays are rented for the connections the first walk counted, not for
    /// the slots, and only the entries written are cleared before the connections' array goes back. Should more
    /// connections have bytes waiting by now than the arrays hold, the walk stops when they are full, and the
    /// connections it did not reach are left for the next relief: the requester asks again if it is still short. An
    /// eviction here is its first half only, as in <see cref="TryMakeRoom"/>; for those it begins,
    /// <paramref name="evictions"/> rents a third array, which outlives the lock, with room for as many of the
    /// largest queues as cover what is still missing once they are sorted (<see cref="CountToCover"/>), not for
    /// every connection the walk found.
    /// </summary>
    /// <param name="budget">
    /// The server's total.
    /// </param>
    /// <param name="requester">
    /// The connection that asks for room.
    /// </param>
    /// <param name="bytes">
    /// The bytes it could not count.
    /// </param>
    /// <param name="deliveryQoS">
    /// The QoS of the delivery that asks, or <see langword="null"/> for an answer.
    /// </param>
    /// <param name="slots">
    /// The registry's slots.
    /// </param>
    /// <param name="expected">
    /// How many connections the first walk left with bytes waiting, at least 1: the least the arrays hold.
    /// </param>
    /// <param name="evictions">
    /// Where the evictions begun here are kept, behind the one the relief began with and those before it.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the requester is to decide again; <see langword="false"/> when it was evicted.
    /// </returns>
    /// <exception cref="Exception">
    /// The clock threw as a connection was moved to Closing, or the shared pool had no array; the evictions begun
    /// before that stay in <paramref name="evictions"/>.
    /// </exception>
    private static bool EvictLargestFirst(OutgoingBudget budget, MqttWireConnection requester, int bytes,
        MqttQoS? deliveryQoS, MqttWireConnection?[] slots, int expected, ref PendingEvictions evictions)
    {
        MqttWireConnection[] candidates = ArrayPool<MqttWireConnection>.Shared.Rent(expected);
        int[] queued = ArrayPool<int>.Shared.Rent(expected);
        int count = 0;
        try
        {
            CollectQueues(slots, candidates, queued, ref count);

            if (count == 0)
            {
                // Every queue the first walk counted has been written out since: nothing to evict, or to rent for.
                return true;
            }

            // Ascending, so the largest is last; the sort allocates nothing for arrays of value keys.
            Array.Sort(queued, candidates, index: 0, count);

            // Room for as many of the largest as cover what is missing now, not for every candidate: a relief that
            // evicts two of thousands is not to rent, or to allocate under this lock, an array for them all. The
            // figures are those of the walk; should a queue have emptied since, the next is begun all the same.
            long shortfall = budget.GetShortfall(bytes);
            if (shortfall <= 0)
            {
                return true;
            }

            evictions.Reserve(CountToCover(queued.AsSpan(start: 0, count), shortfall));
            for (int i = count - 1; i >= 0; i--)
            {
                if (budget.HasRoom(bytes) || !requester.StillNeedsRoom(deliveryQoS))
                {
                    return true;
                }

                MqttWireConnection candidate = candidates[i];
                if (evictions.TryBegin(candidate, onlyWithQueuedBytes: true) && ReferenceEquals(candidate, requester))
                {
                    return false;
                }
            }

            // Every candidate was evicted or had emptied its queue: the requester decides again, and asks again if it
            // is still short.
            return true;
        }
        finally
        {
            // Only what was written: the pool may have handed out arrays far longer than was asked for.
            Array.Clear(candidates, index: 0, count);
            ArrayPool<MqttWireConnection>.Shared.Return(candidates);
            ArrayPool<int>.Shared.Return(queued);
        }
    }

    /// <summary>
    /// Counts how many of the largest queues a relief has to evict for the bytes that are missing, by the figures
    /// of its walk: what its array of unfinished evictions is rented for.
    /// </summary>
    /// <param name="ascending">
    /// The bytes waiting for each candidate, in ascending order.
    /// </param>
    /// <param name="shortfall">
    /// The bytes that are missing.
    /// </param>
    /// <returns>
    /// How many values, taken from the largest down, add up to <paramref name="shortfall"/> at least; all of them
    /// when together they do not; 0 when nothing is missing.
    /// </returns>
    internal static int CountToCover(ReadOnlySpan<int> ascending, long shortfall)
    {
        long covered = 0;
        int count = 0;
        for (int i = ascending.Length - 1; i >= 0 && covered < shortfall; i--)
        {
            covered += ascending[i];
            count++;
        }

        return count;
    }

    /// <summary>
    /// Collects the open connections that have bytes waiting now (<see cref="MqttWireConnection.QueuedBytesNow"/>)
    /// into the arrays of <see cref="EvictLargestFirst"/>, walking the slots without the lock, until the slots end or
    /// the arrays are full.
    /// </summary>
    /// <param name="slots">
    /// The registry's slots.
    /// </param>
    /// <param name="candidates">
    /// Where the connections go.
    /// </param>
    /// <param name="queued">
    /// Where the bytes each has waiting go, at the same index.
    /// </param>
    /// <param name="count">
    /// How many connections have been written, counted as each is, so that the caller clears exactly those.
    /// </param>
    private static void CollectQueues(MqttWireConnection?[] slots, MqttWireConnection[] candidates, int[] queued,
        ref int count)
    {
        int capacity = Math.Min(candidates.Length, queued.Length);
        for (int i = 0; i < slots.Length && count < capacity; i++)
        {
            MqttWireConnection? connection = Volatile.Read(ref slots[i]);
            if (connection is null || connection.StateNow != ConnectionState.Active)
            {
                continue;
            }

            int bytes = connection.QueuedBytesNow;
            if (bytes > 0)
            {
                candidates[count] = connection;
                queued[count] = bytes;
                count++;
            }
        }
    }

    /// <summary>
    /// The sweep: lets every connection act on the deadlines that have passed. It walks the slots without the lock
    /// and allocates nothing. It runs on the timer's thread, where an exception would end the process, so nothing a
    /// connection's check throws leaves it: a check does not throw, and should one all the same (a fault inside
    /// MqttWire), that connection is ended as a fault, logged with event 20, and the sweep goes on to the next. When
    /// it has walked every slot it records how long it took, in <see cref="LastSweepTicks"/>.
    /// With metrics, it also measures the outgoing queues (the design of metrics, 6.4): it takes its number at its
    /// start, asks once whether somebody listens, and if so adds up, without the connections' locks, what waits on
    /// each connection that is still Active after its check (<see cref="MqttWireConnection.WaitingMessagesNow"/> and
    /// <see cref="MqttWireConnection.QueuedBytesNow"/>, a figure below 0 counting as 0); a connection whose check threw
    /// is not in the sums. At the end it publishes the sums, or that nobody listened, which
    /// <see cref="ServerMetrics"/> keeps only if no later sweep has published already. Without a listener it reads
    /// nothing more from a connection than without metrics.
    /// </summary>
    internal void Sweep()
    {
        ServerMetrics? metrics = Metrics;
        long sweep = metrics?.BeginSweep() ?? 0;
        long now = Time.GetTimestamp();
        bool measuring = metrics is not null && metrics.MeasuresQueues;
        long messages = 0;
        long bytes = 0;
        ExpireAwaySessions(now);
        MqttWireConnection?[] slots = Registry.Slots;
        for (int i = 0; i < slots.Length; i++)
        {
            MqttWireConnection? connection = Volatile.Read(ref slots[i]);
            if (connection is null)
            {
                continue;
            }

            try
            {
                connection.CheckDeadlines(now);
                if (measuring && connection.StateNow == ConnectionState.Active)
                {
                    messages += connection.WaitingMessagesNow;
                    bytes += Math.Max(0, connection.QueuedBytesNow);
                }
            }
            catch (Exception exception)
            {
                connection.EndFaulted(exception);
            }
        }

        Volatile.Write(ref _lastSweepTicks, Time.GetTimestamp() - now);
        if (metrics is null)
        {
            return;
        }

        if (measuring)
        {
            metrics.PublishQueues(sweep, messages, bytes);
        }
        else
        {
            metrics.ForgetQueues(sweep);
        }
    }

    /// <summary>
    /// Gives an accepted connection the client id's place, in the admission step under the registry's lock: it
    /// resumes the session it found, whose handle stays in the table, or takes the table's entry and gets a session
    /// of its own when it asks for one.
    /// </summary>
    /// <param name="connection">
    /// The accepted connection.
    /// </param>
    /// <param name="existing">
    /// The connection the table had for the client id, or <see langword="null"/>.
    /// </param>
    /// <param name="session">
    /// That connection's session, or <see langword="null"/>.
    /// </param>
    /// <param name="now">
    /// The time, a timestamp of the server's clock.
    /// </param>
    /// <param name="away">
    /// What a resumption waits on before it attaches; <see langword="null"/> otherwise.
    /// </param>
    /// <returns>
    /// The connection to close: with <see cref="CloseCause.SessionMoved"/> when <paramref name="away"/> is not
    /// <see langword="null"/>, otherwise with <see cref="CloseCause.TakenOver"/>; <see langword="null"/> for none.
    /// </returns>
    private MqttWireConnection? TakeClientId(MqttWireConnection connection, MqttWireConnection? existing,
        ServerSession? session, long now, out Task? away)
    {
        away = null;
        MqttWireConnection? replaced;
        if (session is not null && connection.SessionPresent && CanResume(session))
        {
            // The handle stays in the table: the host keeps the connection it had for the client.
            connection.BeginResume(session, now, out replaced, out away);
            return replaced;
        }

        Registry.SetCurrent(connection);
        replaced = session is null ? existing : EndForCleanStart(session);
        connection.StartSession();
        return replaced;
    }

    /// <summary>
    /// Tells whether a session can be resumed: it has not ended, and nothing has asked it to end with its link. The
    /// caller holds the registry's lock.
    /// </summary>
    /// <param name="session">
    /// The session.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when a CONNECT with Clean Start 0 resumes it.
    /// </returns>
    private static bool CanResume(ServerSession session)
    {
        lock (session.Gate)
        {
            return !session.Ended && session.PendingEnd is null;
        }
    }

    /// <summary>
    /// Ends the session of a client id that a clean start takes over (the design of sessions, 4.2): an away session
    /// ends now, with <see cref="IMqttWireHandler.OnClosed"/> queued; a connected one ends with its link, which the
    /// caller closes. The caller holds the registry's lock, and the new connection is in the table already.
    /// </summary>
    /// <param name="session">
    /// The session.
    /// </param>
    /// <returns>
    /// The session's link, to close with <see cref="CloseCause.TakenOver"/>; <see langword="null"/> when the client
    /// was away or the session had ended.
    /// </returns>
    private MqttWireConnection? EndForCleanStart(ServerSession session)
    {
        MqttWireConnection? link;
        lock (session.Gate)
        {
            link = session.Current;
            if (link is not null)
            {
                session.PendingEnd ??= CloseCause.TakenOver;
                return link;
            }
        }

        _ = EndAwaySession(session, CloseCause.TakenOver);
        return null;
    }

    /// <summary>
    /// Ends a session whose client is away (the design of sessions, 4.4): it leaves the away list and the client-id
    /// table, what it parked goes back to the pools, and <see cref="IMqttWireHandler.OnClosed"/> is queued to the
    /// thread pool, since this may run on the sweep's thread, under the registry's lock, or inside a host's call. The
    /// stop waits for that report as it waits for a connection's.
    /// </summary>
    /// <param name="session">
    /// The session.
    /// </param>
    /// <param name="cause">
    /// Why it ends.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when this call ended it, or it had ended; <see langword="false"/> when its client is
    /// connected again (a link took it over meanwhile), and nothing changed.
    /// </returns>
    internal bool EndAwaySession(ServerSession session, CloseCause cause)
    {
        WaitingDeliveries? waiting;
        ExchangeRecords? records;
        lock (Registry.Gate)
        {
            lock (session.Gate)
            {
                if (session.Ended)
                {
                    return true;
                }

                if (session.Current is not null)
                {
                    return false;
                }

                session.TakeParked(out waiting, out _, out records);
                session.TryEnd(cause);
                Registry.RemoveAwayLocked(session);
                Registry.RemoveFromTableLocked(session.Handle);
                Registry.AddReportLocked();
            }
        }

        MqttWireConnection handle = session.Handle;
        handle.ReleaseHeld(waiting, records);
        _ = MqttWireConnection.TryNarrow(cause, out MqttCloseReason reason);
        if (cause == CloseCause.SessionExpired)
        {
            ServerLog.SessionExpired(Logger, handle.ClientId);
        }
        else
        {
            ServerLog.AwaySessionEnded(Logger, handle.ClientId, reason);
        }

        ThreadPool.UnsafeQueueUserWorkItem(static ended => ended.Handle.ReportAwaySessionEnd(), session,
            preferLocal: false);
        return true;
    }

    /// <summary>
    /// Ends the away sessions whose Session Expiry Interval has passed; called by the sweep, under the registry's
    /// lock. The list is walked from its end, so that the removal of one, which moves the last into its place, skips
    /// none.
    /// </summary>
    /// <param name="now">
    /// The time, a timestamp of the server's clock.
    /// </param>
    private void ExpireAwaySessions(long now)
    {
        long frequency = Time.TimestampFrequency;
        lock (Registry.Gate)
        {
            for (int i = Registry.AwayCountLocked - 1; i >= 0; i--)
            {
                // Ending one removes it only; the ones before it stay where they are.
                ServerSession session = Registry.AwayAtLocked(Math.Min(i, Registry.AwayCountLocked - 1));
                bool expired;
                lock (session.Gate)
                {
                    expired = session.HasExpired(now, frequency);
                }

                if (expired)
                {
                    _ = EndAwaySession(session, CloseCause.SessionExpired);
                }
            }
        }
    }

    /// <summary>
    /// Converts a deadline's length to units of a clock's timestamps.
    /// </summary>
    /// <param name="length">
    /// The length.
    /// </param>
    /// <param name="time">
    /// The clock.
    /// </param>
    /// <returns>
    /// The length in timestamp units.
    /// </returns>
    private static long ToTimestampLength(TimeSpan length, TimeProvider time) =>
        (long)(length.Ticks * ((double)time.TimestampFrequency / TimeSpan.TicksPerSecond));
}
