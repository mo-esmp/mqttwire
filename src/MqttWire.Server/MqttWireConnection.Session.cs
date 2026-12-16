using System.Diagnostics;
using MqttWire.Server.Internal;

namespace MqttWire.Server;

/// <content>
/// Sessions across a reconnect (the design of sessions): a connection with a session sends through the session's
/// current link, or parks while its client is away; a link that ends for a reason of the client's or the network's
/// parks what it holds in the session, and a later link of the same client takes it over and sends again what was in
/// flight. A connection without a session reads one null field more than before, and nothing else.
/// </content>
public sealed partial class MqttWireConnection
{
    /// <summary>
    /// The session this connection is the handle or a link of; <see langword="null"/> for a connection without one.
    /// Set in the admission step, before the connection is Active, and never changed after.
    /// </summary>
    private ServerSession? _session;

    /// <summary>
    /// The Session Expiry Interval the CONNECT asked for, in seconds; 0 when it asked for none.
    /// </summary>
    private uint _askedSessionExpiry;

    /// <summary>
    /// Whether the CONNECT asked for a clean start; <see langword="false"/> when it asked to resume a session.
    /// </summary>
    private bool _cleanStart = true;

    /// <summary>
    /// Gets a value indicating whether this connection's CONNACK says Session Present 1: true on the new connection
    /// of a resumption, from before <see cref="IMqttWireHandler.OnAdmit"/> on, and false otherwise. A host that sees
    /// it true in <see cref="IMqttWireHandler.OnAdmit"/> keeps the connection it was given for the session before,
    /// which stays the session's from then on: that connection's subscriptions stay in force, and
    /// <see cref="TrySend(MqttTopic, ReadOnlyMemory{byte}, MqttQoS)"/> on it reaches the client on its new link.
    /// </summary>
    public bool SessionPresent { get; private set; }

    /// <summary>
    /// Gets a value indicating whether the connection has a link to its client now: <see langword="false"/> for a
    /// session whose client is away, and for a connection that has ended. A host need not look before it sends:
    /// <see cref="TrySend(MqttTopic, ReadOnlyMemory{byte}, MqttQoS)"/> parks a message for a session whose client is
    /// away.
    /// </summary>
    public bool IsConnected
    {
        get
        {
            if (_session is not { } session)
            {
                return _state == ConnectionState.Active;
            }

            MqttWireConnection? current = session.Current;
            return current is not null && current._state == ConnectionState.Active;
        }
    }

    /// <summary>
    /// Gets the session this connection is the handle or a link of; <see langword="null"/> for a connection without
    /// one.
    /// </summary>
    internal ServerSession? Session => _session;

    /// <summary>
    /// Gets a value indicating whether the connection is the host's no more: one without a session from the moment it
    /// begins to close; one with a session once the session has ended, whatever its links do.
    /// </summary>
    internal bool HasEnded => _session is { } session ? session.Ended : _state >= ConnectionState.Closing;

    /// <summary>
    /// Gets a value indicating whether the CONNECT asked for a clean start.
    /// </summary>
    internal bool AsksCleanStart => _cleanStart;

    /// <summary>
    /// Gets the connection the host is given in the handler's calls for what this link reads: the session's handle,
    /// or this connection when it has no session.
    /// </summary>
    private MqttWireConnection HostConnection => _session?.Handle ?? this;

    /// <summary>
    /// Gets the Session Expiry Interval the server grants this connection's CONNECT, in seconds: what it asked for,
    /// capped to <see cref="MqttWireServerOptions.MaxSessionExpiryInterval"/>.
    /// </summary>
    private uint GrantedSessionExpiry => Math.Min(_askedSessionExpiry, _server.SessionExpiryCap);

    /// <summary>
    /// Tells whether a link's end keeps its session (the design of sessions, 4.3): the ends that are the client's or
    /// the network's do, the others end the session with the link.
    /// </summary>
    /// <param name="cause">
    /// Why the link ended.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the cause keeps the session, given an interval over 0 and a server that is not
    /// stopping.
    /// </returns>
    internal static bool KeepsSession(CloseCause cause) => cause is CloseCause.ConnectionLost
        or CloseCause.RunFaulted or CloseCause.ClientDisconnected or CloseCause.SessionMoved or CloseCause.KeepAliveTimedOut
        or CloseCause.PartialPacketTimedOut or CloseCause.WriteTimedOut or CloseCause.AcknowledgementTimedOut
        or CloseCause.MalformedPacket or CloseCause.ProtocolError or CloseCause.ReceiveMaximumPassed
        or CloseCause.SendPathFaulted;

    /// <summary>
    /// Records what the CONNECT asked of a session, when it is decoded.
    /// </summary>
    /// <param name="cleanStart">
    /// Whether it asked for a clean start.
    /// </param>
    /// <param name="sessionExpiry">
    /// The Session Expiry Interval it asked for, in seconds; 0 when none.
    /// </param>
    private void SetSessionRequest(bool cleanStart, uint sessionExpiry)
    {
        _cleanStart = cleanStart;
        _askedSessionExpiry = sessionExpiry;
    }

    /// <summary>
    /// Gives the CONNACK's Session Expiry Interval: the one the server uses, when it differs from what the client
    /// asked (MQTT 5, 3.2.2.3.2); <see langword="null"/> when it is the same.
    /// </summary>
    /// <returns>
    /// The interval to send, or <see langword="null"/> for none.
    /// </returns>
    private uint? GetConnAckSessionExpiry()
    {
        uint granted = GrantedSessionExpiry;
        return granted == _askedSessionExpiry ? null : granted;
    }

    /// <summary>
    /// Makes this connection's own session, in the admission step of a connection that starts clean or finds no
    /// session to resume, when the server grants it an interval over 0. The caller holds the registry's lock, and the
    /// connection is not Active yet, so nothing has been sent to it.
    /// </summary>
    internal void StartSession()
    {
        SessionPresent = false;
        uint granted = GrantedSessionExpiry;
        if (granted != 0)
        {
            _session = new ServerSession(this, granted) { ClientMaxPacketSize = _clientMaxPacketSize };
        }
    }

    /// <summary>
    /// Marks this connection, in the admission step, as the one that resumes a session, before the host is asked;
    /// <see cref="SessionPresent"/> tells the host so in <see cref="IMqttWireHandler.OnAdmit"/>.
    /// </summary>
    /// <param name="resumes">
    /// Whether it resumes.
    /// </param>
    internal void MarkResuming(bool resumes) => SessionPresent = resumes;

    /// <summary>
    /// Takes a session over in the admission step, once the host accepted the resumption: when the client is away the
    /// link is attached now; when the session's link is still connected, the link to close is given, and what to
    /// wait on before attaching. The caller holds the registry's lock.
    /// </summary>
    /// <param name="session">
    /// The session, which has not ended.
    /// </param>
    /// <param name="now">
    /// The time, a timestamp of the server's clock.
    /// </param>
    /// <param name="moved">
    /// The session's link to close with <see cref="CloseCause.SessionMoved"/>, or <see langword="null"/>.
    /// </param>
    /// <param name="away">
    /// <see langword="null"/> when the link is attached; otherwise a task that completes when the session's link has
    /// parked or ended it, after which <see cref="TryAttachAfterWaitAsync"/> attaches.
    /// </param>
    internal void BeginResume(ServerSession session, long now, out MqttWireConnection? moved, out Task? away)
    {
        Debug.Assert(_server.Registry.Gate.IsHeldByCurrentThread, "The caller holds the registry's lock.");
        moved = null;
        away = null;
        lock (session.Gate)
        {
            // From here a send to this connection goes to the session, and the records it takes keep their messages.
            _session = session;
            if (session.Current is null)
            {
                AttachLocked(session, now);
                return;
            }

            moved = session.Current;
            away = session.WhenAwayAsync();
        }
    }

    /// <summary>
    /// Attaches this link to an away session: under the session's lock and this link's send-path lock, the parked
    /// queue and records move into the link, the deliveries in flight are marked to be sent again, and the link
    /// becomes the session's current one. The caller holds the registry's lock and the session's; the link's send
    /// path is reserved for its CONNACK, so nothing is written before it.
    /// </summary>
    /// <param name="session">
    /// The session, away.
    /// </param>
    /// <param name="now">
    /// The time, a timestamp of the server's clock: the deadlines of the records start again.
    /// </param>
    private void AttachLocked(ServerSession session, long now)
    {
        Debug.Assert(session.Gate.IsHeldByCurrentThread && session.IsAway, "The caller holds an away session's lock.");
        _server.Registry.RemoveAwayLocked(session);
        session.TakeParked(out WaitingDeliveries? waiting, out int waitingBytes, out ExchangeRecords? records);
        if (_clientMaxPacketSize < session.ClientMaxPacketSize)
        {
            waitingBytes -= DropTooLargeForLink(ref waiting, ref records);
        }

        lock (_sendLock)
        {
            _waiting = waiting;
            _outgoingBytes += waitingBytes;
            records?.MarkForResend(now);
            Volatile.Write(ref _records, records);
            _lastDeliveryIdentifier = session.LastDeliveryIdentifier;
            session.Current = this;
            session.ExpiryInterval = GrantedSessionExpiry;
            session.ClientMaxPacketSize = _clientMaxPacketSize;
        }

        // What was parked waited outside the server's total; it waits on a link again, and counts in it, without a
        // check, since it is no more than it was (the design of sessions, 4.5).
        _server.OutgoingBudget?.ChargeOver(waitingBytes);
        ServerLog.SessionResumed(_server.Logger, ClientId, records?.ResendCount ?? 0);
    }

    /// <summary>
    /// Drops what a session parked that is too large for this link, whose client asked for a smaller Maximum Packet
    /// Size than the link before it: a waiting delivery, or a delivery in flight that still has its message. MQTT
    /// has the server discard such a packet without sending it, as if it had been sent (MQTT 5, 3.1.2.25), so the
    /// host is not told; a delivery in flight is forgotten, and its packet identifier is free again. A queue or
    /// records left empty go back to the server's pools. Called by <see cref="AttachLocked"/> before the link takes
    /// them.
    /// </summary>
    /// <param name="waiting">
    /// The waiting deliveries, or <see langword="null"/>; <see langword="null"/> when none is left.
    /// </param>
    /// <param name="records">
    /// The records, or <see langword="null"/>; <see langword="null"/> when none is left.
    /// </param>
    /// <returns>
    /// The bytes of the waiting deliveries dropped.
    /// </returns>
    private int DropTooLargeForLink(ref WaitingDeliveries? waiting, ref ExchangeRecords? records)
    {
        int dropped = 0;
        if (waiting is not null)
        {
            // Each delivery is taken off the front and put back behind the others, unless it is dropped: the order
            // stays the host's.
            for (int left = waiting.Count; left > 0; left--)
            {
                PendingDelivery delivery = waiting.Peek();
                waiting.Dequeue();
                if (IsTooLargeForLink(delivery))
                {
                    dropped += delivery.Charge;
                }
                else
                {
                    waiting.Enqueue(delivery);
                }
            }
        }

        if (records is not null)
        {
            for (int i = records.DeliveryCount - 1; i >= 0; i--)
            {
                ref readonly PendingDelivery message = ref records.MessageAt(i);
                if (!message.Topic.IsDefault && IsTooLargeForLink(message))
                {
                    records.RemoveDeliveryAt(i);
                }
            }
        }

        WaitingDeliveries? emptiedWaiting = waiting is { Count: 0 } ? waiting : null;
        ExchangeRecords? emptiedRecords = records is { IsEmpty: true } ? records : null;
        if (emptiedWaiting is not null)
        {
            waiting = null;
        }

        if (emptiedRecords is not null)
        {
            records = null;
        }

        ReleaseHeld(emptiedWaiting, emptiedRecords);
        return dropped;
    }

    /// <summary>
    /// Tells whether a parked message is too large for this link's client (<see cref="IsTooLargeToSend"/>).
    /// </summary>
    /// <param name="delivery">
    /// The message.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when it is too large to send on this link.
    /// </returns>
    private bool IsTooLargeForLink(in PendingDelivery delivery) => IsTooLargeToSend(delivery.Topic.Utf8.Length,
        delivery.Payload.Length, delivery.QoS, _server.Options.MaxOutgoingBytes, _clientMaxPacketSize,
        hasMessageExpiry: delivery.ExpiresAtSecond != 0, delivery.PropertyBytes);

    /// <summary>
    /// Waits, in the connect phase of a resumption, until the session's previous link has parked the session, and
    /// attaches this link then; a link that comes back meanwhile from a third connection of the client is closed in
    /// turn and waited for. Each wait is bounded by the previous link's close deadline.
    /// </summary>
    /// <param name="away">
    /// What <see cref="BeginResume"/> gave to wait on.
    /// </param>
    /// <param name="moved">
    /// The link <see cref="BeginResume"/> gave to close, already closed.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when this link is attached; <see langword="false"/> when the session ended meanwhile,
    /// or this link began to close, and this link's close has begun with the session's reason.
    /// </returns>
    private async ValueTask<bool> TryAttachAfterWaitAsync(Task away, MqttWireConnection? moved)
    {
        ServerSession session = _session!; // Set by BeginResume.
        ConnectionRegistry registry = _server.Registry;
        moved?.BeginClose(CloseCause.SessionMoved, MqttReasonCode.SessionTakenOver, reasonString: null);
        Task? next = away;
        while (next is not null)
        {
            await next.ConfigureAwait(false);
            next = null;
            CloseCause ended = CloseCause.ClosedByHost;
            bool attached = false;
            long now = _server.Time.GetTimestamp();
            lock (registry.Gate)
            {
                lock (session.Gate)
                {
                    if (session.Ended || _state != ConnectionState.Active)
                    {
                        ended = session.Ended ? session.EndCause : CloseCause;
                    }
                    else if (session.Current is null)
                    {
                        AttachLocked(session, now);
                        attached = true;
                    }
                    else
                    {
                        moved = session.Current;
                        next = session.WhenAwayAsync();
                    }
                }
            }

            if (attached)
            {
                return true;
            }

            if (next is null)
            {
                // The send path is reserved for the CONNACK, so the close aborts the link; no CONNACK is written.
                BeginClose(ended, MqttReasonCode.SessionTakenOver, reasonString: null);
                return false;
            }

            moved?.BeginClose(CloseCause.SessionMoved, MqttReasonCode.SessionTakenOver, reasonString: null);
        }

        return false;
    }

    /// <summary>
    /// Reports the end of this connection to the host once it has taken a session over and its CONNACK is with the
    /// link: <see cref="IMqttWireHandler.OnClosed"/> with <see cref="MqttCloseReason.SessionResumed"/>, so that every
    /// connection <see cref="IMqttWireHandler.OnAdmit"/> accepted gets one. From here the session's handle stands for
    /// this link in every call to the host.
    /// </summary>
    private void ReportResumed()
    {
        _admitted = false;
        try
        {
            _server.Handler.OnClosed(this, MqttCloseReason.SessionResumed);
        }
        catch (Exception exception)
        {
            LogEnd(CloseCause.HandlerThrew, MqttReasonCode.Success, payloadLength: 0,
                nameof(IMqttWireHandler.OnClosed), exception);
        }
    }

    /// <summary>
    /// Takes a message for a session's client or refuses it (the design of sessions, 4.5): through the current link
    /// when it is Active, as a connection without a session does; parked in the session while the client is away, or
    /// while its link ends for a reason that keeps the session; refused while the link ends for one that does not.
    /// A message that would pass a bound of what is parked ends the session, as it would evict a connection.
    /// </summary>
    /// <param name="session">
    /// The session.
    /// </param>
    /// <param name="delivery">
    /// The message.
    /// </param>
    /// <returns>
    /// As for <see cref="TakeDelivery"/>.
    /// </returns>
    private MqttSendResult TakeSessionDelivery(ServerSession session, in PendingDelivery delivery)
    {
        while (true)
        {
            MqttWireConnection? link;
            MqttSendResult result;
            CloseCause bound;
            lock (session.Gate)
            {
                if (session.Ended)
                {
                    return MqttSendResult.NotOpen;
                }

                link = session.Current;
                if (link is not null && link._state == ConnectionState.Active)
                {
                    result = MqttSendResult.Taken;
                    bound = default;
                }
                else if (link is not null && !link.KeepsSessionAtEnd(session))
                {
                    return MqttSendResult.NotOpen;
                }
                else
                {
                    result = ParkLocked(session, link, delivery, out bound);
                    if (result == MqttSendResult.Taken)
                    {
                        return result;
                    }

                    if (link is not null)
                    {
                        // The link that ends ends the session with it, with this reason.
                        session.PendingEnd ??= bound;
                        return result;
                    }
                }
            }

            if (link is not null && result == MqttSendResult.Taken)
            {
                result = link.TakeLinkDelivery(delivery);
                if (result != Redirected)
                {
                    return result;
                }

                continue;
            }

            // Away and past a bound: the session ends, unless its client came back meanwhile, when the message is
            // asked for again on the new link.
            if (_server.EndAwaySession(session, bound))
            {
                return result;
            }
        }
    }

    /// <summary>
    /// Parks a message in a session whose client is away, or whose link ends and keeps it, within the bounds of a
    /// connection (the design of sessions, 4.5). The caller holds the session's lock.
    /// </summary>
    /// <param name="session">
    /// The session.
    /// </param>
    /// <param name="link">
    /// The session's link while it ends, whose waiting deliveries and records the session takes when its run ends
    /// and which count in the bounds with what is parked; <see langword="null"/> while the client is away.
    /// </param>
    /// <param name="delivery">
    /// The message.
    /// </param>
    /// <param name="bound">
    /// Why the session is to end when the result is not <see cref="MqttSendResult.Taken"/>.
    /// </param>
    /// <returns>
    /// <see cref="MqttSendResult.Taken"/> when it is parked; <see cref="MqttSendResult.TooLarge"/> for a message too
    /// large for the client's last Maximum Packet Size or for <see cref="MqttWireServerOptions.MaxOutgoingBytes"/>;
    /// <see cref="MqttSendResult.Evicted"/> when one more would pass
    /// <see cref="MqttWireServerOptions.MaxOutgoingMessages"/> or <see cref="MqttWireServerOptions.MaxOutgoingBytes"/>,
    /// or the pool threw; nothing changed then.
    /// </returns>
    private static MqttSendResult ParkLocked(ServerSession session, MqttWireConnection? link,
        in PendingDelivery delivery, out CloseCause bound)
    {
        Debug.Assert(session.Gate.IsHeldByCurrentThread, "The caller holds the session's lock.");
        MqttWireConnection handle = session.Handle;
        MqttWireServerOptions options = handle._server.Options;
        if (IsTooLargeToSend(delivery.Topic.Utf8.Length, delivery.Payload.Length, delivery.QoS,
                options.MaxOutgoingBytes, session.ClientMaxPacketSize, hasMessageExpiry: delivery.ExpiresAtSecond != 0,
                delivery.PropertyBytes))
        {
            bound = CloseCause.MessageTooLargeToSend;
            return MqttSendResult.TooLarge;
        }

        bound = CloseCause.OutgoingLimitPassed;
        int charge = delivery.Charge;
        int count = session.Waiting?.Count ?? 0;
        long bytes = session.ParkedBytes + charge;
        link?.CountHeld(ref count, ref bytes);
        if (count >= options.MaxOutgoingMessages || bytes > options.MaxOutgoingBytes)
        {
            return MqttSendResult.Evicted;
        }

        if (session.Waiting is null)
        {
            try
            {
                session.Waiting = handle._server.Pools.Waiting.Get();
            }
            catch (Exception exception)
            {
                // A fault inside MqttWire: the session ends as a connection would, reported as a lost connection.
                bound = CloseCause.SendPathFaulted;
                ServerLog.SendPathFaulted(handle._server.Logger, handle.ClientId, exception);
                return MqttSendResult.Evicted;
            }
        }

        session.Waiting.Enqueue(delivery);
        session.WaitingBytes += charge;
        return MqttSendResult.Taken;
    }

    /// <summary>
    /// Adds what this link, which ends and keeps its session, still holds and will park in the session when its run
    /// ends: the deliveries waiting on it, and the messages of its deliveries in flight. Called under the session's
    /// lock; takes the send path's lock.
    /// </summary>
    /// <param name="count">
    /// The count of waiting deliveries, to which this link's are added.
    /// </param>
    /// <param name="bytes">
    /// The bytes, to which this link's waiting deliveries and kept messages are added.
    /// </param>
    private void CountHeld(ref int count, ref long bytes)
    {
        lock (_sendLock)
        {
            if (_waiting is { } waiting)
            {
                count += waiting.Count;
                bytes += SumCharges(waiting);
            }

            bytes += _records?.HeldBytes ?? 0;
        }
    }

    /// <summary>
    /// Tells whether this link, which is no longer Active, will park its session when its run ends: its session has
    /// an interval over 0 and is not to end, the server is not stopping, and the link ends for a reason that keeps a
    /// session. The caller holds the session's lock.
    /// </summary>
    /// <param name="session">
    /// The session, of which this link is the current one.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when it will park the session, as far as can be told now.
    /// </returns>
    private bool KeepsSessionAtEnd(ServerSession session)
    {
        Debug.Assert(session.Gate.IsHeldByCurrentThread, "The caller holds the session's lock.");
        CloseCause cause;
        lock (_sendLock)
        {
            cause = CloseCause;
        }

        return session.PendingEnd is null && session.ExpiryInterval != 0 && !_server.IsStopping
               && KeepsSession(cause);
    }

    /// <summary>
    /// Ends a session at the host's <see cref="Close"/>: its current link closes with
    /// <see cref="CloseCause.ClosedByHost"/>, and the session ends with it; a session whose client is away ends now,
    /// with <see cref="IMqttWireHandler.OnClosed"/> queued to the thread pool.
    /// </summary>
    /// <param name="session">
    /// The session.
    /// </param>
    /// <param name="code">
    /// The reason code of the DISCONNECT, when one is sent.
    /// </param>
    /// <param name="reasonString">
    /// The reason string, already cut.
    /// </param>
    private void CloseSession(ServerSession session, MqttReasonCode code, string? reasonString)
    {
        while (true)
        {
            MqttWireConnection? link;
            lock (session.Gate)
            {
                if (session.Ended)
                {
                    return;
                }

                link = session.Current;
                if (link is not null)
                {
                    // Should the link be ending for a reason that keeps the session, the session ends all the same.
                    session.PendingEnd ??= CloseCause.ClosedByHost;
                }
            }

            if (link is not null)
            {
                link.BeginClose(CloseCause.ClosedByHost, code, reasonString);
                return;
            }

            if (_server.EndAwaySession(session, CloseCause.ClosedByHost))
            {
                return;
            }

            // The client came back meanwhile: its new link is closed instead.
        }
    }

    /// <summary>
    /// Applies the Session Expiry Interval of the client's DISCONNECT (MQTT 5, 3.14.2.2.2): it replaces the session's,
    /// capped as in the CONNECT, so that 0 ends the session with the link. A client whose CONNECT asked for 0 may not
    /// ask for more (MQTT-3.14.2-2).
    /// </summary>
    /// <param name="sessionExpiry">
    /// The interval the DISCONNECT carries, in seconds.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when it is applied, or changes nothing; <see langword="false"/> for the protocol error.
    /// </returns>
    private bool ApplyDisconnectSessionExpiry(uint sessionExpiry)
    {
        if (_askedSessionExpiry == 0 && sessionExpiry != 0)
        {
            return false;
        }

        if (_session is { } session)
        {
            lock (session.Gate)
            {
                if (ReferenceEquals(session.Current, this))
                {
                    session.ExpiryInterval = Math.Min(sessionExpiry, _server.SessionExpiryCap);
                }
            }
        }

        return true;
    }

    /// <summary>
    /// Ends the run of a session's link (the design of sessions, 4.3), in place of the plain end: in one hold of the
    /// registry's lock, the session's and the send path's, the link either parks what it holds in the session, which
    /// waits for its client, or ends the session with it. A link that is not the session's current one (a resumption
    /// that never attached) ends as a connection without a session. Then the host is told, and the slot is freed.
    /// </summary>
    /// <param name="session">
    /// The link's session.
    /// </param>
    private void EndSessionRun(ServerSession session)
    {
        ConnectionRegistry registry = _server.Registry;
        long now = _server.Time.GetTimestamp();
        WaitingDeliveries? waiting;
        ExchangeRecords? records;
        WaitingDeliveries? parkedWaiting = null;
        ExchangeRecords? parkedRecords = null;
        bool kept = false;
        bool ended = false;
        CloseCause cause;
        lock (registry.Gate)
        {
            lock (session.Gate)
            {
                lock (_sendLock)
                {
                    cause = session.PendingEnd ?? CloseCause;
                    waiting = _waiting;
                    _waiting = null;
                    records = _records;
                    Volatile.Write(ref _records, value: null);
                    _state = ConnectionState.Closed;
                }

                if (ReferenceEquals(session.Current, this))
                {
                    kept = KeepsSessionAtRunEnd(session, waiting, records, ref cause);
                    if (kept)
                    {
                        ParkSessionLocked(session, ref waiting, ref records, now, out parkedWaiting);
                    }
                    else
                    {
                        session.TakeParked(out parkedWaiting, out _, out parkedRecords);
                        session.TryEnd(cause);
                        registry.RemoveFromTableLocked(session.Handle);
                        ended = true;
                    }
                }
            }
        }

        ReleaseHeld(waiting, records);
        ReleaseHeld(parkedWaiting, parkedRecords);
        if (kept)
        {
            ServerLog.SessionKept(_server.Logger, ClientId, session.ExpiryInterval);
        }
        else if (ended)
        {
            session.Handle.ReportSessionEnd(cause);
        }
        else if (_admitted)
        {
            ReportClosed();
        }

        registry.Release(this);
    }

    /// <summary>
    /// Decides, at the end of this link's run, whether its session is parked: it has an interval over 0 and is not to
    /// end, the server is not stopping, the link ends for a reason that keeps a session, and what would be parked is
    /// within the bounds of a connection (<see cref="FitsSessionBounds"/>). Called under the registry's lock and the
    /// session's.
    /// </summary>
    /// <param name="session">
    /// The session, of which this link is the current one.
    /// </param>
    /// <param name="waiting">
    /// The link's waiting deliveries, or <see langword="null"/>.
    /// </param>
    /// <param name="records">
    /// The link's records, or <see langword="null"/>.
    /// </param>
    /// <param name="cause">
    /// Why the session ends when it is not parked; set to <see cref="CloseCause.OutgoingLimitPassed"/> when what would
    /// be parked passes a bound, as a send past one would end the session (the design of sessions, 4.5).
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the session is parked; <see langword="false"/> when it ends with
    /// <paramref name="cause"/>.
    /// </returns>
    private bool KeepsSessionAtRunEnd(ServerSession session, WaitingDeliveries? waiting, ExchangeRecords? records,
        ref CloseCause cause)
    {
        if (session.PendingEnd is not null || session.ExpiryInterval == 0 || _server.Registry.IsStopping
            || !KeepsSession(CloseCause))
        {
            return false;
        }

        if (FitsSessionBounds(session, waiting, records))
        {
            return true;
        }

        cause = CloseCause.OutgoingLimitPassed;
        return false;
    }

    /// <summary>
    /// Tells whether what an ending link would park in its session is within the bounds of a connection: the
    /// deliveries waiting on the link and those the host sent while it ended, no more than
    /// <see cref="MqttWireServerOptions.MaxOutgoingMessages"/>; their bytes with the messages of the deliveries in
    /// flight, no more than <see cref="MqttWireServerOptions.MaxOutgoingBytes"/>. On a connected link the client's
    /// window bounds the messages in flight instead, so they can pass the bound only once the link ends.
    /// </summary>
    /// <param name="session">
    /// The session, of which this link is the current one.
    /// </param>
    /// <param name="waiting">
    /// The link's waiting deliveries, or <see langword="null"/>.
    /// </param>
    /// <param name="records">
    /// The link's records, or <see langword="null"/>.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the session can be parked; <see langword="false"/> when it is to end with
    /// <see cref="CloseCause.OutgoingLimitPassed"/>.
    /// </returns>
    private bool FitsSessionBounds(ServerSession session, WaitingDeliveries? waiting, ExchangeRecords? records)
    {
        MqttWireServerOptions options = _server.Options;
        int count = (waiting?.Count ?? 0) + (session.Waiting?.Count ?? 0);
        long bytes = (long)SumCharges(waiting) + session.WaitingBytes + (records?.HeldBytes ?? 0);
        return count <= options.MaxOutgoingMessages && bytes <= options.MaxOutgoingBytes;
    }

    /// <summary>
    /// Parks what an ending link holds in its session, which waits for its client from now on; called by
    /// <see cref="EndSessionRun"/> under the registry's lock and the session's.
    /// </summary>
    /// <param name="session">
    /// The session, of which this link is the current one.
    /// </param>
    /// <param name="waiting">
    /// The link's waiting deliveries; <see langword="null"/> once they are the session's.
    /// </param>
    /// <param name="records">
    /// The link's records; <see langword="null"/> once they are the session's.
    /// </param>
    /// <param name="now">
    /// The time, a timestamp of the server's clock: when the client went away.
    /// </param>
    /// <param name="emptied">
    /// The queue of what was parked while the link ended, when its deliveries went behind the link's, to go back to
    /// the pool; otherwise <see langword="null"/>.
    /// </param>
    private void ParkSessionLocked(ServerSession session, ref WaitingDeliveries? waiting, ref ExchangeRecords? records,
        long now, out WaitingDeliveries? emptied)
    {
        Debug.Assert(session.Gate.IsHeldByCurrentThread, "The caller holds the session's lock.");

        // What the link queued comes first, then what was parked while it ended, in the host's order.
        session.Waiting = Append(waiting, session.Waiting, out emptied);
        session.WaitingBytes = SumCharges(session.Waiting);
        session.Records = records;
        session.LastDeliveryIdentifier = _lastDeliveryIdentifier;
        session.ClientMaxPacketSize = _clientMaxPacketSize;
        session.AwaySince = now;
        session.Current = null;
        _server.Registry.AddAwayLocked(session);
        session.WakeWaiter();
        waiting = null;
        records = null;
    }

    /// <summary>
    /// Puts the deliveries of a second queue behind those of the first, in their order.
    /// </summary>
    /// <param name="first">
    /// The first queue, or <see langword="null"/>.
    /// </param>
    /// <param name="second">
    /// The second queue, or <see langword="null"/>.
    /// </param>
    /// <param name="emptied">
    /// The second queue when its deliveries went into the first, to go back to the pool; otherwise
    /// <see langword="null"/>.
    /// </param>
    /// <returns>
    /// The queue that holds them all, or <see langword="null"/> when neither held any.
    /// </returns>
    private static WaitingDeliveries? Append(WaitingDeliveries? first, WaitingDeliveries? second,
        out WaitingDeliveries? emptied)
    {
        emptied = null;
        if (first is null || second is null)
        {
            return first ?? second;
        }

        while (second.Count > 0)
        {
            first.Enqueue(second.Peek());
            second.Dequeue();
        }

        emptied = second;
        return first;
    }

    /// <summary>
    /// Adds up what the deliveries of a queue are charged (<see cref="PendingDelivery.Charge"/>); done once, when a
    /// link parks its session.
    /// </summary>
    /// <param name="waiting">
    /// The queue, or <see langword="null"/>.
    /// </param>
    /// <returns>
    /// The bytes; 0 for no queue.
    /// </returns>
    private static int SumCharges(WaitingDeliveries? waiting)
    {
        if (waiting is null)
        {
            return 0;
        }

        int bytes = 0;
        for (int i = 0; i < waiting.Count; i++)
        {
            bytes += waiting.PeekAt(i).Charge;
        }

        return bytes;
    }

    /// <summary>
    /// Gives a queue and records back to the server's pools, whose policies clear them; a pool that throws ends
    /// nothing, since the connection has ended already, and leaves them to the garbage collector.
    /// </summary>
    /// <param name="waiting">
    /// The queue, or <see langword="null"/>.
    /// </param>
    /// <param name="records">
    /// The records, or <see langword="null"/>.
    /// </param>
    internal void ReleaseHeld(WaitingDeliveries? waiting, ExchangeRecords? records)
    {
        try
        {
            if (waiting is not null)
            {
                _server.Pools.Waiting.Return(waiting);
            }

            if (records is not null)
            {
                _server.Pools.Records.Return(records);
            }
        }
        catch (Exception exception)
        {
            ServerLog.SendPathFaulted(_server.Logger, ClientId, exception);
        }
    }

    /// <summary>
    /// Tells the host, on the thread pool, that the away session this connection is the handle of has ended, and the
    /// stop that the report has returned.
    /// </summary>
    internal void ReportAwaySessionEnd()
    {
        try
        {
            ReportSessionEnd(_session!.EndCause); // Called only for the handle of a session that has ended.
        }
        finally
        {
            _server.Registry.ReportDone();
        }
    }

    /// <summary>
    /// Tells the host that the session this connection is the handle of has ended:
    /// <see cref="IMqttWireHandler.OnClosed"/> with the reason, once. A handler that throws is logged.
    /// </summary>
    /// <param name="cause">
    /// Why the session ended.
    /// </param>
    internal void ReportSessionEnd(CloseCause cause)
    {
        _ = TryNarrow(cause, out MqttCloseReason reason);
        try
        {
            _server.Handler.OnClosed(this, reason);
        }
        catch (Exception exception)
        {
            LogEnd(CloseCause.HandlerThrew, MqttReasonCode.Success, payloadLength: 0,
                nameof(IMqttWireHandler.OnClosed), exception);
        }
    }
}
