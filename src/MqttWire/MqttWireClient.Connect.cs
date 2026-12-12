using MqttWire.Client;
using MqttWire.Codec;
using MqttWire.Link;

namespace MqttWire;

/// <content>
/// Connecting: opening the link, the CONNECT and CONNACK handshake, and the outcome of the connect.
/// </content>
public sealed partial class MqttWireClient
{
    /// <summary>
    /// Ends a connect that is still waiting when its deadline or the caller's token fires. The state is always the
    /// client that registered it.
    /// </summary>
    private static readonly Action<object?> s_connectCanceled =
        static state => ((MqttWireClient)state!).OnConnectCanceled();

    /// <summary>
    /// Takes the link for this connection, unless the client was disposed while it opened.
    /// </summary>
    /// <param name="link">
    /// The open link.
    /// </param>
    /// <param name="result">
    /// Completes with the outcome of the connect.
    /// </param>
    /// <returns>
    /// <see langword="false"/> when the client was disposed meanwhile; it is then finished and the caller aborts
    /// the link.
    /// </returns>
    private bool TryStart(IMqttLink link, TaskCompletionSource<MqttConnectAck> result)
    {
        lock (_gate)
        {
            if (_phase != Phase.Connecting)
            {
                _phase = Phase.Closed;
                Session?.Release(this);
                return false;
            }

            _connectResult = result;
            _ended = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _link = link;
            return true;
        }
    }

    /// <summary>
    /// Opens the link and runs the handshake over it, within the connect deadline.
    /// </summary>
    /// <param name="disposing">
    /// Cancelled when the client is disposed during the connect.
    /// </param>
    /// <param name="cancellationToken">
    /// The caller's token.
    /// </param>
    /// <returns>
    /// The outcome of the connect, as <see cref="ConnectAsync"/> reports it.
    /// </returns>
    /// <exception cref="ObjectDisposedException">
    /// The client was disposed during the connect, whatever the link did meanwhile.
    /// </exception>
    /// <exception cref="OperationCanceledException">
    /// The caller's token was cancelled before the connect was decided.
    /// </exception>
    private async Task<MqttConnectAck> ConnectCoreAsync(CancellationToken disposing,
        CancellationToken cancellationToken)
    {
        using CancellationTokenSource deadline = new(ClientLimits.ConnectTimeout, _time);
        using CancellationTokenSource linked =
            CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, deadline.Token, disposing);
        LinkConnectResult opened;
        try
        {
            opened = await _connector.ConnectAsync(Options, linked.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (linked.IsCancellationRequested)
        {
            SetClosed();
            ThrowIfDisposed();
            cancellationToken.ThrowIfCancellationRequested();
            return new MqttConnectAck(MqttClientCloseReason.ConnectTimedOut, MqttReasonCode.UnspecifiedError, null,
                null, null);
        }
        catch
        {
            SetClosed();
            throw;
        }

        if (opened.Link is not { } link)
        {
            SetClosed();
            ThrowIfDisposed();
            return new MqttConnectAck(MqttClientCloseReason.Unreachable, MqttReasonCode.UnspecifiedError, null, null,
                opened.Error);
        }

        MqttConnectAck ack = await HandshakeAsync(link, linked.Token).ConfigureAwait(false);
        if (ack.Failure == MqttClientCloseReason.ConnectTimedOut)
        {
            cancellationToken.ThrowIfCancellationRequested();
        }

        return ack;
    }

    /// <summary>
    /// Starts the read loop over the open link, sends CONNECT and waits for the read loop to decide the connect.
    /// </summary>
    /// <param name="link">
    /// The open link.
    /// </param>
    /// <param name="cancellationToken">
    /// The connect deadline and the caller's token together; when it fires before the connect is decided, the
    /// link is aborted and the connect times out.
    /// </param>
    /// <returns>
    /// The outcome of the connect.
    /// </returns>
    /// <exception cref="ObjectDisposedException">
    /// The client was disposed while the link opened or while it waited for CONNACK.
    /// </exception>
    private async Task<MqttConnectAck> HandshakeAsync(IMqttLink link, CancellationToken cancellationToken)
    {
        TaskCompletionSource<MqttConnectAck> result = new(TaskCreationOptions.RunContinuationsAsynchronously);
        if (!TryStart(link, result))
        {
            link.Abort();
            throw new ObjectDisposedException(GetType().FullName);
        }

        CancellationTokenRegistration registration = cancellationToken.UnsafeRegister(s_connectCanceled, this);
        try
        {
            _ = ReadLoopAsync(link);
            byte[] connect = RentConnect(out int length);

            // Not awaited: a failed write ends the connection, and the read loop then fails the connect.
            Send(connect, length, SendKind.Connect);
            return await result.Task.ConfigureAwait(false);
        }
        finally
        {
            // Unregister rather than Dispose: it does not wait for a callback running on another thread.
            registration.Unregister();
        }
    }

    /// <summary>
    /// Throws when <see cref="DisposeAsync"/> has been called.
    /// </summary>
    /// <exception cref="ObjectDisposedException">
    /// The client was disposed.
    /// </exception>
    private void ThrowIfDisposed()
    {
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
        }
    }

    /// <summary>
    /// Marks a connect that never opened a link as finished.
    /// </summary>
    private void SetClosed()
    {
        lock (_gate)
        {
            _phase = Phase.Closed;
        }

        Session?.Release(this);
    }

    /// <summary>
    /// Encodes the CONNECT into a rented buffer.
    /// </summary>
    /// <param name="length">
    /// The packet's length.
    /// </param>
    /// <returns>
    /// The rented buffer, which the caller hands to <see cref="Send"/>.
    /// </returns>
    private byte[] RentConnect(out int length)
    {
        // The first connection of a session starts clean; every later one asks to resume (the design of sessions, 5.1).
        _resuming = Session?.HasConnected == true;
        ConnectFields fields = new()
        {
            ClientId = Options.ClientId,
            UserName = Options.UserName,
            Password = _password,
            KeepAliveSeconds = (ushort)KeepAlive.TotalSeconds,
            ReceiveMaximum = ClientLimits.ReceiveMaximum,
            MaximumPacketSize = (uint)Options.MaxIncomingPacketBytes,
            ResumeSession = _resuming,
            SessionExpiryInterval = Session?.ExpirySeconds,
        };
        byte[] buffer = _pool.Rent(ConnectCodec.GetSize(fields));
        length = ConnectCodec.Write(buffer, fields);
        return buffer;
    }

    /// <summary>
    /// Ends a connect that is still waiting, because its deadline or the caller's token fired: records
    /// <see cref="MqttClientCloseReason.ConnectTimedOut"/> and aborts the link. Does nothing once the connect is
    /// decided.
    /// </summary>
    private void OnConnectCanceled()
    {
        IMqttLink? link;
        lock (_gate)
        {
            if (_phase != Phase.Connecting
                || !TryRecordEndLocked(
                    new MqttClientCloseInfo(MqttClientCloseReason.ConnectTimedOut, MqttReasonCode.Success, null, null),
                    EndMode.Abort))
            {
                return;
            }

            link = _link;
        }

        try
        {
            link?.Abort();
        }
        finally
        {
            // No answer is owed before the CONNACK, so the read loop cannot wait at the cap; released all the same, as
            // by every recorder of the end.
            ReleaseAnswerRoom();
        }
    }

    /// <summary>
    /// Handles the first packet of the connection, which must be a CONNACK that accepts it or refuses it.
    /// </summary>
    /// <param name="header">
    /// The packet's fixed header.
    /// </param>
    /// <param name="packet">
    /// The whole packet.
    /// </param>
    /// <param name="disconnect">
    /// The DISCONNECT's reason code when the result is <see cref="EndStep.DisconnectAndClose"/>.
    /// </param>
    /// <returns>
    /// <see cref="EndStep.None"/> when the connection is accepted (the connect completes now), or when another
    /// reason ended it first; <see cref="EndStep.Close"/> for a refusal this call recorded;
    /// <see cref="EndStep.DisconnectAndClose"/> for a packet that is not CONNACK, a malformed CONNACK, or one with
    /// Session Present or a reason code that is neither success nor a refusal.
    /// </returns>
    private EndStep HandleConnAck(in PacketHeader header, ReadOnlySpan<byte> packet, out MqttReasonCode disconnect)
    {
        disconnect = MqttReasonCode.ProtocolError;
        if (header.Type != PacketType.ConnAck)
        {
            return EndStep.DisconnectAndClose;
        }

        MqttReasonCode result = ConnAckCodec.TryDecode(packet, out ConnAckPacket connAck);
        if (result != MqttReasonCode.Success)
        {
            disconnect = result;
            return EndStep.DisconnectAndClose;
        }

        // A client that asked for a clean start cannot be told the server has a session (MQTT 5, 3.2.2.1.1), and a
        // refusal must not claim one either (MQTT-3.2.2-6): either way the CONNACK is malformed, not a refusal to retry.
        if (connAck.SessionPresent && (!_resuming || connAck.ReasonCode >= MqttReasonCode.UnspecifiedError))
        {
            return EndStep.DisconnectAndClose;
        }

        if (connAck.ReasonCode >= MqttReasonCode.UnspecifiedError)
        {
            return HandleConnAckRefusal(connAck);
        }

        if (connAck.ReasonCode != MqttReasonCode.Success)
        {
            return EndStep.DisconnectAndClose;
        }

        OutgoingRecords records =
            ReadServerLimits(connAck.Properties, out MqttQoS maximumQoS, out uint maximumPacketSize);
        TimeSpan keepAlive = ReadKeepAliveInterval(connAck.Properties);
        MqttConnectAck ack = CreateAcceptance(connAck);
        if (!ResumeSession(connAck, records, maximumPacketSize))
        {
            return EndStep.None;
        }

        lock (_gate)
        {
            if (_phase != Phase.Connecting)
            {
                return EndStep.None;
            }

            _serverMaximumQoS = maximumQoS;
            _serverMaximumPacketSize = maximumPacketSize;
            _phase = Phase.Connected;

            // Created by the read loop, before it can finish the connection, which disposes it.
            StartKeepAliveLocked(keepAlive);
        }

        // Set before the read loop started, and the read loop is the caller.
        _connectResult!.TrySetResult(ack);
        return EndStep.None;
    }

    /// <summary>
    /// Creates what <see cref="ConnectAsync"/> returns for an accepting CONNACK.
    /// </summary>
    /// <param name="connAck">
    /// The CONNACK.
    /// </param>
    /// <returns>
    /// The acceptance, with the CONNACK's reason string, user properties and Session Present.
    /// </returns>
    private static MqttConnectAck CreateAcceptance(in ConnAckPacket connAck) =>
        new(failure: null, MqttReasonCode.Success, ReadReasonString(connAck.Properties),
            ReadUserProperties(connAck.Properties), exception: null)
        {
            SessionPresent = connAck.SessionPresent,
        };

    /// <summary>
    /// Puts the records of an accepted connection in place and, for a client with a session, records what the
    /// CONNACK says of it; when the server kept the session, puts the kept identifiers back in use, sends the
    /// PUBRELs of the released publishes and the kept publishes again, with DUP set (the design of sessions, 5.2),
    /// and remembers again the QoS 2 messages received. Called by the read loop, so no acknowledgement is read
    /// meanwhile, and before the connection counts as connected, so that nothing a caller publishes goes first.
    /// </summary>
    /// <param name="connAck">
    /// The accepting CONNACK.
    /// </param>
    /// <param name="records">
    /// The connection's records.
    /// </param>
    /// <param name="maximumPacketSize">
    /// The CONNACK's Maximum Packet Size, <see cref="uint.MaxValue"/> for none.
    /// </param>
    /// <returns>
    /// <see langword="true"/> to carry on; <see langword="false"/> when the connection is no longer connecting, and
    /// nothing was sent.
    /// </returns>
    private bool ResumeSession(in ConnAckPacket connAck, OutgoingRecords records, uint maximumPacketSize)
    {
        ushort[] released = [];
        KeptPublish[] publishes = [];
        if (Session is { } session)
        {
            session.Connected(connAck.SessionPresent,
                connAck.Properties.TryGetInteger(PropertyId.SessionExpiryInterval, out uint granted) ? granted : null);
            if (connAck.SessionPresent)
            {
                session.Snapshot(out released, out publishes, out ushort[] incoming, _pool);
                foreach (ushort identifier in incoming)
                {
                    _ = _incomingQoS2.TryAdd(identifier);
                }
            }
        }

        long now = _time.GetTimestamp();
        lock (_gate)
        {
            if (_phase != Phase.Connecting)
            {
                ReturnCopies(publishes, from: 0);
                return false;
            }

            // In place before the connection counts as connected, so a publish that sees it connected finds them.
            _records = records;
            publishes = PutKeptInUse(records, released, publishes, maximumPacketSize, now);
        }

        SendResumed(released, publishes);
        return true;
    }

    /// <summary>
    /// Puts the identifiers of a resumed session's publishes back in use, in the new connection's records, with the
    /// phase each had; called under the client's lock. A publish larger than the server's new Maximum Packet Size
    /// cannot be sent (MQTT 5, 3.2.2.3.6): it is dropped from the session. Those past the server's new Receive
    /// Maximum are not sent past it: they wait in <see cref="_heldResends"/>, counted as in flight, for
    /// acknowledgements to free places.
    /// </summary>
    /// <param name="records">
    /// The new connection's records, empty.
    /// </param>
    /// <param name="released">
    /// The identifiers of the released publishes.
    /// </param>
    /// <param name="publishes">
    /// The copies of the kept publishes.
    /// </param>
    /// <param name="maximumPacketSize">
    /// The server's new Maximum Packet Size.
    /// </param>
    /// <param name="now">
    /// The time, a timestamp of the client's clock.
    /// </param>
    /// <returns>
    /// The publishes to send now: those that fit, as many as the Receive Maximum has room for.
    /// </returns>
    private KeptPublish[] PutKeptInUse(OutgoingRecords records, ushort[] released, KeptPublish[] publishes,
        uint maximumPacketSize, long now)
    {
        foreach (ushort identifier in released)
        {
            records.AddKept(identifier, RecordKind.PublishQoS2AwaitingPubComp, now);
        }

        int sent = 0;
        for (int i = 0; i < publishes.Length; i++)
        {
            KeptPublish publish = publishes[i];
            if ((uint)publish.Length > maximumPacketSize)
            {
                Session!.Forget(this, publish.PacketIdentifier); // Kept publishes come only from a session.
                _pool.Return(publish.Packet);
                continue;
            }

            RecordKind kind = publish.QoS == MqttQoS.AtLeastOnce
                ? RecordKind.PublishQoS1
                : RecordKind.PublishQoS2AwaitingPubRec;
            if (records.PublishesInFlight >= records.PublishLimit)
            {
                // Not sent yet, so its acknowledgement deadline has not begun: it begins when it is sent.
                records.AddKept(publish.PacketIdentifier, kind, long.MaxValue);
                (_heldResends ??= new Queue<KeptPublish>()).Enqueue(publish);
                continue;
            }

            records.AddKept(publish.PacketIdentifier, kind, now);
            publishes[sent++] = publish;
        }

        return sent == publishes.Length ? publishes : publishes[..sent];
    }

    /// <summary>
    /// Takes the next held publish of a resumed session when an acknowledgement has freed a place in the server's
    /// Receive Maximum, and starts its acknowledgement deadline; called under the client's lock.
    /// </summary>
    /// <param name="records">
    /// The connection's records.
    /// </param>
    /// <param name="publish">
    /// The publish to send, with DUP set, when the call succeeds; the caller hands it to the send path.
    /// </param>
    /// <returns>
    /// <see langword="false"/> when none is held, or the window is still full.
    /// </returns>
    private bool TryTakeHeldResendLocked(OutgoingRecords records, out KeptPublish publish)
    {
        if (_heldResends is not { Count: > 0 } held || records.PublishesInFlight - held.Count >= records.PublishLimit)
        {
            publish = default;
            return false;
        }

        publish = held.Dequeue();
        if (records.TryGet(publish.PacketIdentifier, out OutgoingRecord? record))
        {
            OutgoingRecords.Advance(record, record.Kind, _time.GetTimestamp());
        }

        return true;
    }

    /// <summary>
    /// Gives back the copies of the held publishes of a resumed session when the connection ends; the session still
    /// keeps them, for the next connection.
    /// </summary>
    private void ReturnHeldResends()
    {
        Queue<KeptPublish>? held;
        lock (_gate)
        {
            held = _heldResends;
            _heldResends = null;
        }

        while (held?.TryDequeue(out KeptPublish publish) == true)
        {
            _pool.Return(publish.Packet);
        }
    }

    /// <summary>
    /// Sends the PUBRELs, then the publishes, of a resumed session, through the send path in that order; the send
    /// path gives each buffer back.
    /// </summary>
    /// <param name="released">
    /// The identifiers of the released publishes, in the order of their PUBRECs.
    /// </param>
    /// <param name="publishes">
    /// The copies of the publishes, with DUP set, in the order they were first written.
    /// </param>
    private void SendResumed(ushort[] released, KeptPublish[] publishes)
    {
        int pubRelSize = AckCodec.GetSize(MqttReasonCode.Success, reasonString: null);
        foreach (ushort identifier in released)
        {
            byte[] buffer = _pool.Rent(pubRelSize);
            int length = AckCodec.Write(buffer, PacketType.PubRel, identifier, MqttReasonCode.Success,
                reasonString: null);
            _ = Send(buffer, length, SendKind.Other);
        }

        foreach (KeptPublish publish in publishes)
        {
            _ = Send(publish.Packet, publish.Length, SendKind.Other);
        }
    }

    /// <summary>
    /// Gives the copies of kept publishes back to the client's pool, from an index on.
    /// </summary>
    /// <param name="publishes">
    /// The copies.
    /// </param>
    /// <param name="from">
    /// The first index to give back.
    /// </param>
    private void ReturnCopies(KeptPublish[] publishes, int from)
    {
        for (int i = from; i < publishes.Length; i++)
        {
            _pool.Return(publishes[i].Packet);
        }
    }

    /// <summary>
    /// Records a CONNACK that refuses the connection and begins closing the client, unless another reason ended
    /// the connection first. The refusal is stored in either case.
    /// </summary>
    /// <param name="connAck">
    /// The decoded CONNACK, whose reason code is a refusal (0x80 or above).
    /// </param>
    /// <returns>
    /// <see cref="EndStep.Close"/> when this call recorded the end; <see cref="EndStep.None"/> when another reason
    /// ended the connection first.
    /// </returns>
    private EndStep HandleConnAckRefusal(in ConnAckPacket connAck)
    {
        string? reasonString = ReadReasonString(connAck.Properties);
        _refusal = new MqttConnectAck(
            MqttClientCloseReason.ConnectRefused,
            connAck.ReasonCode,
            reasonString,
            ReadUserProperties(connAck.Properties),
            exception: null);
        return TryBeginEnd(
            new MqttClientCloseInfo(MqttClientCloseReason.ConnectRefused, connAck.ReasonCode, reasonString, null),
            EndMode.Close)
            ? EndStep.Close
            : EndStep.None;
    }

    /// <summary>
    /// Reads the server's limits on what the client sends from an accepting CONNACK (MQTT 5, 3.2.2.3.2, 3.2.2.3.4
    /// and 3.2.2.3.6). Absent, they are a Receive Maximum of 65,535, QoS 2 and no packet size limit.
    /// </summary>
    /// <param name="properties">
    /// The CONNACK's validated properties.
    /// </param>
    /// <param name="maximumQoS">
    /// The highest QoS the server accepts.
    /// </param>
    /// <param name="maximumPacketSize">
    /// The largest packet the server accepts, or <see cref="uint.MaxValue"/> when it sets none.
    /// </param>
    /// <returns>
    /// The connection's outgoing records, limited to the server's Receive Maximum and never more than 1,024
    /// publishes in flight.
    /// </returns>
    private static OutgoingRecords ReadServerLimits(in PropertyBlock properties, out MqttQoS maximumQoS,
        out uint maximumPacketSize)
    {
        int publishLimit = properties.TryGetInteger(PropertyId.ReceiveMaximum, out uint receiveMaximum)
            ? (int)Math.Min(receiveMaximum, ClientLimits.MaxPublishesInFlight)
            : ClientLimits.MaxPublishesInFlight;
        maximumQoS = properties.TryGetInteger(PropertyId.MaximumQoS, out uint qos) ? (MqttQoS)qos : MqttQoS.ExactlyOnce;
        maximumPacketSize =
            properties.TryGetInteger(PropertyId.MaximumPacketSize, out uint size) ? size : uint.MaxValue;
        return new OutgoingRecords(publishLimit);
    }

    /// <summary>
    /// Completes the connect with its failure, once the end of a connection that never connected is recorded.
    /// Does nothing for a connection that connected, or a connect already completed.
    /// </summary>
    private void CompleteFailedConnect()
    {
        MqttClientCloseInfo info;
        lock (_gate)
        {
            if (_phase < Phase.Closing || _wasConnected)
            {
                return;
            }

            info = _closeInfo;
        }

        TaskCompletionSource<MqttConnectAck>? result = _connectResult;
        if (result?.Task.IsCompleted != false)
        {
            return;
        }

        switch (info.Reason)
        {
            case MqttClientCloseReason.Disposed:
                result.TrySetException(new ObjectDisposedException(GetType().FullName));
                break;
            case MqttClientCloseReason.ConnectRefused:
                // The read loop builds the refusal before it records ConnectRefused.
                result.TrySetResult(_refusal!);
                break;
            case MqttClientCloseReason.ConnectTimedOut or MqttClientCloseReason.ProtocolError:
                result.TrySetResult(new MqttConnectAck(info.Reason, MqttReasonCode.UnspecifiedError, null, null, null));
                break;
            default:
                // The link ended, or a read or the CONNECT's write failed, before any CONNACK.
                result.TrySetResult(new MqttConnectAck(MqttClientCloseReason.Unreachable,
                    MqttReasonCode.UnspecifiedError, null, null, info.Exception));
                break;
        }
    }
}
