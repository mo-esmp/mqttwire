using System.Diagnostics;

namespace MqttWire.Server.Internal;

/// <summary>
/// The server's part of an MQTT 5 session (the design of sessions, 4.1): the host's handle, the link that runs the
/// session now, and what is parked while the client is away. Made in the admission step for a client that asks for a
/// session on a server that grants one, and never for any other client. Its fields are guarded by <see cref="Gate"/>;
/// the lock order is the registry's lock, then this one, then a link's send-path lock.
/// </summary>
internal sealed class ServerSession
{
    /// <summary>
    /// Completes when the current link has ended and parked, or ended, the session; created by a link that waits to
    /// take the session over, and <see langword="null"/> while none waits.
    /// </summary>
    private TaskCompletionSource? _whenAway;

    /// <summary>
    /// The session's Session Expiry Interval in seconds, as the server granted it; read without the lock by the read
    /// path of the current link, which alone writes it outside the admission step.
    /// </summary>
    private volatile uint _expiryInterval;

    /// <summary>
    /// Creates the session of a new connection, which is its handle and its first link.
    /// </summary>
    /// <param name="handle">
    /// The connection the host was given in <see cref="IMqttWireHandler.OnAdmit"/>.
    /// </param>
    /// <param name="expiryInterval">
    /// The Session Expiry Interval the server granted, in seconds, more than 0.
    /// </param>
    public ServerSession(MqttWireConnection handle, uint expiryInterval)
    {
        Handle = handle;
        Current = handle;
        _expiryInterval = expiryInterval;
    }

    /// <summary>
    /// Gets the lock that guards the session.
    /// </summary>
    public Lock Gate { get; } = new();

    /// <summary>
    /// Gets the connection the host holds for the session: the first link's object, for as long as the session lives.
    /// </summary>
    public MqttWireConnection Handle { get; }

    /// <summary>
    /// Gets or sets the link that runs the session now; <see langword="null"/> while the client is away and once the
    /// session has ended. Changed under <see cref="Gate"/> and the link's send-path lock, so that either lock read
    /// alone tells a link whether it is the current one.
    /// </summary>
    public MqttWireConnection? Current { get; set; }

    /// <summary>
    /// Gets or sets the session's Session Expiry Interval in seconds: 0 ends the session with its link.
    /// </summary>
    public uint ExpiryInterval
    {
        get => _expiryInterval;
        set => _expiryInterval = value;
    }

    /// <summary>
    /// The value of <see cref="Ended"/>, read without the lock by the router and the host's calls.
    /// </summary>
    private volatile bool _ended;

    /// <summary>
    /// Gets a value indicating whether the session has ended; once set, never cleared. Read without the lock; set
    /// under it.
    /// </summary>
    public bool Ended => _ended;

    /// <summary>
    /// Gets or sets why the session is to end with its current link, whatever that link ends for: the host closed it,
    /// a clean start took the client id over, or a bound was passed while the link was ending.
    /// <see langword="null"/> while nothing has; the first reason stays.
    /// </summary>
    public CloseCause? PendingEnd { get; set; }

    /// <summary>
    /// Gets why the session ended; meaningless before it has.
    /// </summary>
    public CloseCause EndCause { get; private set; }

    /// <summary>
    /// Gets or sets when the client went away, a timestamp of the server's clock; meaningful only while it is away.
    /// </summary>
    public long AwaySince { get; set; }

    /// <summary>
    /// Gets or sets the session's place in the registry's list of away sessions, or -1 when it is not in it; changed
    /// only by the registry, under its lock, so that removing a session from the list is one swap.
    /// </summary>
    public int AwayIndex { get; set; } = -1;

    /// <summary>
    /// Gets or sets the deliveries parked while the client is away, in the order they were sent; <see langword="null"/>
    /// while none is.
    /// </summary>
    public WaitingDeliveries? Waiting { get; set; }

    /// <summary>
    /// Gets or sets the bytes of <see cref="Waiting"/> (<see cref="PendingDelivery.Charge"/> of each).
    /// </summary>
    public int WaitingBytes { get; set; }

    /// <summary>
    /// Gets or sets the exchange records parked with the messages of the deliveries in flight; <see langword="null"/>
    /// while none is.
    /// </summary>
    public ExchangeRecords? Records { get; set; }

    /// <summary>
    /// Gets or sets the last packet identifier a delivery of the session was given.
    /// </summary>
    public ushort LastDeliveryIdentifier { get; set; }

    /// <summary>
    /// Gets or sets the Maximum Packet Size the client announced on its last link, for what is parked.
    /// </summary>
    public int ClientMaxPacketSize { get; set; } = int.MaxValue;

    /// <summary>
    /// Gets the bytes the session holds against <see cref="MqttWireServerOptions.MaxOutgoingBytes"/> while away: the
    /// parked deliveries and the messages kept for the deliveries in flight.
    /// </summary>
    public long ParkedBytes => WaitingBytes + (Records?.HeldBytes ?? 0);

    /// <summary>
    /// Gets a value indicating whether the client is away: the session lives and no link runs it.
    /// </summary>
    public bool IsAway => Current is null && !Ended;

    /// <summary>
    /// Tells whether an away session's interval has passed at a moment. The caller holds <see cref="Gate"/>.
    /// </summary>
    /// <param name="now">
    /// A timestamp of the server's clock.
    /// </param>
    /// <param name="frequency">
    /// The clock's timestamps per second.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the session is away and its interval has passed; never for 4,294,967,295 seconds,
    /// which MQTT means as "never expires".
    /// </returns>
    public bool HasExpired(long now, long frequency)
    {
        uint interval = _expiryInterval;
        return IsAway && interval != uint.MaxValue && now - AwaySince >= interval * frequency;
    }

    /// <summary>
    /// Marks the session ended with a cause and wakes a link that waits to take it over. The caller holds
    /// <see cref="Gate"/>. A session ended once stays as it was.
    /// </summary>
    /// <param name="cause">
    /// Why the session ended.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when this call ended it; <see langword="false"/> when it had ended already.
    /// </returns>
    public bool TryEnd(CloseCause cause)
    {
        Debug.Assert(Gate.IsHeldByCurrentThread, "The caller holds the session's lock.");
        if (_ended)
        {
            return false;
        }

        _ended = true;
        EndCause = cause;
        Current = null;
        WakeWaiter();
        return true;
    }

    /// <summary>
    /// Takes what is parked out of the session, to go into a new link or back to the pools. The caller holds
    /// <see cref="Gate"/>.
    /// </summary>
    /// <param name="waiting">
    /// The parked deliveries, or <see langword="null"/>.
    /// </param>
    /// <param name="waitingBytes">
    /// Their bytes.
    /// </param>
    /// <param name="records">
    /// The parked records, or <see langword="null"/>.
    /// </param>
    public void TakeParked(out WaitingDeliveries? waiting, out int waitingBytes, out ExchangeRecords? records)
    {
        Debug.Assert(Gate.IsHeldByCurrentThread, "The caller holds the session's lock.");
        waiting = Waiting;
        waitingBytes = WaitingBytes;
        records = Records;
        Waiting = null;
        WaitingBytes = 0;
        Records = null;
    }

    /// <summary>
    /// Gives a link that waits for the current one to end something to wait on. The caller holds <see cref="Gate"/>.
    /// </summary>
    /// <returns>
    /// A task that completes, never inline, when the current link has parked or ended the session.
    /// </returns>
    public Task WhenAwayAsync()
    {
        Debug.Assert(Gate.IsHeldByCurrentThread, "The caller holds the session's lock.");
        _whenAway ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        return _whenAway.Task;
    }

    /// <summary>
    /// Wakes the link that waits to take the session over, if one does. The caller holds <see cref="Gate"/>; the
    /// continuation runs on the thread pool, never inside it.
    /// </summary>
    public void WakeWaiter()
    {
        Debug.Assert(Gate.IsHeldByCurrentThread, "The caller holds the session's lock.");
        _whenAway?.TrySetResult();
        _whenAway = null;
    }
}
