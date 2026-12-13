using System.Diagnostics.CodeAnalysis;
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
            // Decided before the read loop starts, since the CONNACK it reads is checked against it: a CONNACK the
            // link holds already is read before the CONNECT is encoded. The first connection of a session starts
            // clean; every later one asks to resume (the design of sessions, 5.1).
            _resuming = Session?.HasConnected == true;
            if (_authenticationMethod is not null)
            {
                // The server's challenges and its CONNACK carry authentication data: no array that held one goes
                // back to the pool with it (design 6.8, rule 7). Set before the read loop, which alone uses the
                // buffer, starts.
                _receive.ClearWhatLeaves();
            }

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
            AuthenticationMethod = _authenticationMethod,
            AuthenticationData = _authenticationMethod is null ? default : Options.AuthenticationData.Span,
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
    /// Handles a packet that comes before the connection is accepted: a CONNACK that accepts it or refuses it, or,
    /// for a client that named an Authentication Method, a challenge of the server's before it
    /// (<see cref="HandleChallenge"/>).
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
    /// <see cref="EndStep.DisconnectAndClose"/> for a packet that is not CONNACK, a malformed CONNACK, one with
    /// Session Present or a reason code that is neither success nor a refusal, or one that accepts a client that
    /// named an Authentication Method without naming the same; <see cref="EndStep.DisconnectRecorded"/> when the
    /// application's <see cref="MqttWireClientOptions.OnAuthenticated"/> did not accept the server's last word and
    /// this call recorded the end; for a challenge, what <see cref="HandleChallenge"/> returns.
    /// </returns>
    private EndStep HandleConnAck(in PacketHeader header, ReadOnlySpan<byte> packet, out MqttReasonCode disconnect)
    {
        disconnect = MqttReasonCode.ProtocolError;
        if (header.Type != PacketType.ConnAck)
        {
            // A challenge, for a client that named a method; anything else is a protocol error.
            return header.Type == PacketType.Auth && _authenticationMethod is { } method
                ? HandleChallenge(packet, method, out disconnect)
                : EndStep.DisconnectAndClose;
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

        if (connAck.ReasonCode != MqttReasonCode.Success || !NamesTheMethod(connAck.Properties))
        {
            return EndStep.DisconnectAndClose;
        }

        // The server's last word is checked before anything is done with its acceptance: a server that has not
        // proved itself is sent nothing that a session kept.
        return TryVerifyServer(connAck.Properties, out Exception? failure)
            ? AcceptConnAck(connAck)
            : FailAuthentication(failure, out disconnect);
    }

    /// <summary>
    /// Makes the client connected on a CONNACK that accepts the connection and has passed every check: takes the
    /// server's limits, resumes or clears the session, hands a resumed session's first publishes to the send path
    /// and completes the connect.
    /// </summary>
    /// <param name="connAck">
    /// The decoded CONNACK, with reason code 0.
    /// </param>
    /// <returns>
    /// <see cref="EndStep.None"/>: the connection is accepted and the connect completes now, or another reason
    /// ended it first.
    /// </returns>
    private EndStep AcceptConnAck(in ConnAckPacket connAck)
    {
        // The last packet of an authentication exchange: cleared when it leaves the buffer, and nothing after it.
        _receive.StopClearingAfterThisPacket();
        OutgoingRecords records = ReadServerLimits(connAck.Properties, out MqttQoS maximumQoS,
            out uint maximumPacketSize, out bool refusesSubscriptionIdentifiers);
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

            BecomeConnectedLocked(maximumQoS, maximumPacketSize, refusesSubscriptionIdentifiers, keepAlive);
        }

        ScheduleResends(); // A resumed session's publishes go first, within the room there is.

        // Set before the read loop started, and the read loop is the caller.
        _connectResult!.TrySetResult(ack);
        return EndStep.None;
    }

    /// <summary>
    /// Records what an accepting CONNACK says the server takes and makes the connection connected; called under
    /// <see cref="_gate"/> by the read loop, while the connection is still connecting.
    /// </summary>
    /// <param name="maximumQoS">
    /// The highest QoS the server accepts.
    /// </param>
    /// <param name="maximumPacketSize">
    /// The largest packet the server accepts.
    /// </param>
    /// <param name="refusesSubscriptionIdentifiers">
    /// Whether the server announced that it does not support subscription identifiers.
    /// </param>
    /// <param name="keepAlive">
    /// The keep-alive interval of the connection.
    /// </param>
    private void BecomeConnectedLocked(MqttQoS maximumQoS, uint maximumPacketSize,
        bool refusesSubscriptionIdentifiers, TimeSpan keepAlive)
    {
        _serverMaximumQoS = maximumQoS;
        _serverMaximumPacketSize = maximumPacketSize;
        _serverRefusesSubscriptionIdentifiers = refusesSubscriptionIdentifiers;
        _phase = Phase.Connected;

        // Created by the read loop, before it can finish the connection, which disposes it.
        StartKeepAliveLocked(keepAlive);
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
            AuthenticationMethod = connAck.Properties.GetString(PropertyId.AuthenticationMethod),
            AuthenticationData = connAck.Properties.GetBytes(PropertyId.AuthenticationData).ToArray(),
        };

    /// <summary>
    /// Tells whether a CONNACK that accepts the connection names the Authentication Method the CONNECT named, as it
    /// must (MQTT-4.12.0-5). A client that named none asks nothing of the CONNACK here, as before.
    /// </summary>
    /// <param name="properties">
    /// The CONNACK's validated properties.
    /// </param>
    /// <returns>
    /// <see langword="false"/> when the client named a method and the CONNACK names another, or none.
    /// </returns>
    private bool NamesTheMethod(in PropertyBlock properties) =>
        _authenticationMethod is not { } method
        || (properties.TryGetBytes(PropertyId.AuthenticationMethod, out ReadOnlySpan<byte> named)
            && named.SequenceEqual(method));

    /// <summary>
    /// Handles an AUTH that came before the CONNACK to a client that named an Authentication Method: the server's
    /// challenge, which must have reason code 0x18 and name the same method (MQTT-4.12.0-2, MQTT-4.12.0-5). The
    /// application's <see cref="MqttWireClientOptions.OnAuthenticate"/> is called with its data, and what it returns
    /// is sent as the data of an AUTH with reason code 0x18, in a pooled buffer that is cleared when its write has
    /// ended. When the client cannot answer, because the callback threw, returned more than 65,535 bytes, or there
    /// is none, or because the server has sent more challenges than
    /// <see cref="ClientLimits.MaxAuthenticationChallenges"/>, the connect ends with
    /// <see cref="MqttClientCloseReason.AuthenticationFailed"/> and DISCONNECT 0x83.
    /// </summary>
    /// <param name="packet">
    /// The whole packet, a view of the receive buffer.
    /// </param>
    /// <param name="method">
    /// The client's Authentication Method as UTF-8.
    /// </param>
    /// <param name="disconnect">
    /// The DISCONNECT's reason code when the result is <see cref="EndStep.DisconnectAndClose"/> or
    /// <see cref="EndStep.DisconnectRecorded"/>.
    /// </param>
    /// <returns>
    /// <see cref="EndStep.None"/> when the answer is on its way, or when another reason ended the connection first;
    /// <see cref="EndStep.DisconnectAndClose"/> for a malformed AUTH, another reason code or another method;
    /// <see cref="EndStep.DisconnectRecorded"/> when the client could not answer and this call recorded the end.
    /// </returns>
    private EndStep HandleChallenge(ReadOnlySpan<byte> packet, byte[] method, out MqttReasonCode disconnect)
    {
        disconnect = AuthCodec.TryDecode(packet, out AuthPacket auth);
        if (disconnect != MqttReasonCode.Success)
        {
            return EndStep.DisconnectAndClose;
        }

        if (auth.ReasonCode != MqttReasonCode.ContinueAuthentication || !auth.Method.SequenceEqual(method))
        {
            disconnect = MqttReasonCode.ProtocolError;
            return EndStep.DisconnectAndClose;
        }

        if (!TryAnswerChallenge(auth.Data, out ReadOnlyMemory<byte> answer, out Exception? failure))
        {
            return FailAuthentication(failure, out disconnect);
        }

        byte[] buffer = _pool.Rent(AuthCodec.GetSize(method, answer.Span));
        int length = AuthCodec.Write(buffer, MqttReasonCode.ContinueAuthentication, method, answer.Span);

        // Not awaited, as the CONNECT is not: a failed write ends the connection, and the connect with it. The kind
        // is the CONNECT's, whose buffer is cleared before it goes back to the pool.
        _ = Send(buffer, length, SendKind.Connect);
        return EndStep.None;
    }

    /// <summary>
    /// Ends a connect whose enhanced authentication failed on the client's side: a challenge it could not answer,
    /// or a last word of the server's that the application did not accept. Records
    /// <see cref="MqttClientCloseReason.AuthenticationFailed"/>, for the caller to send DISCONNECT 0x83 and close.
    /// </summary>
    /// <param name="failure">
    /// The exception behind the failure, which <see cref="MqttConnectAck.Exception"/> hands to the caller, or
    /// <see langword="null"/> when <see cref="MqttWireClientOptions.OnAuthenticated"/> returned
    /// <see langword="false"/>.
    /// </param>
    /// <param name="disconnect">
    /// The DISCONNECT's reason code, 0x83.
    /// </param>
    /// <returns>
    /// <see cref="EndStep.DisconnectRecorded"/> when this call recorded the end; <see cref="EndStep.None"/> when
    /// another reason ended the connection first.
    /// </returns>
    private EndStep FailAuthentication(Exception? failure, out MqttReasonCode disconnect)
    {
        disconnect = MqttReasonCode.ImplementationSpecificError;
        MqttClientCloseInfo info = new(MqttClientCloseReason.AuthenticationFailed,
            MqttReasonCode.ImplementationSpecificError, ReasonString: null, failure);
        return TryBeginEnd(info, EndMode.Close) ? EndStep.DisconnectRecorded : EndStep.None;
    }

    /// <summary>
    /// Asks the application's <see cref="MqttWireClientOptions.OnAuthenticated"/> whether the server's last word of
    /// an enhanced authentication, the Authentication Data of its accepting CONNACK, holds. A client without the
    /// callback, which only one that named an Authentication Method can have, accepts every server.
    /// </summary>
    /// <param name="properties">
    /// The properties of the accepting CONNACK, a view of the receive buffer, valid during the call.
    /// </param>
    /// <param name="failure">
    /// What the callback threw when the result is <see langword="false"/>; <see langword="null"/> when it returned
    /// <see langword="false"/>.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when there is no callback or it accepted the server.
    /// </returns>
    private bool TryVerifyServer(in PropertyBlock properties, out Exception? failure)
    {
        failure = null;
        if (Options.OnAuthenticated is not { } onAuthenticated)
        {
            return true;
        }

        try
        {
            return onAuthenticated(properties.GetBytes(PropertyId.AuthenticationData));
        }
        catch (Exception exception)
        {
            failure = exception;
            return false;
        }
    }

    /// <summary>
    /// Asks the application's <see cref="MqttWireClientOptions.OnAuthenticate"/> for the answer to a challenge,
    /// unless the server has sent more challenges than <see cref="ClientLimits.MaxAuthenticationChallenges"/>.
    /// </summary>
    /// <param name="challenge">
    /// The challenge's Authentication Data, a view of the receive buffer, valid during the call.
    /// </param>
    /// <param name="answer">
    /// The answer's Authentication Data when the result is <see langword="true"/>.
    /// </param>
    /// <param name="failure">
    /// Why there is no answer when the result is <see langword="false"/>: what the callback threw, or an exception
    /// that says there is no callback, that its answer is too long, or that the server sent too many challenges.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the callback gave an answer MQTT can carry.
    /// </returns>
    private bool TryAnswerChallenge(ReadOnlySpan<byte> challenge, out ReadOnlyMemory<byte> answer,
        [NotNullWhen(false)] out Exception? failure)
    {
        answer = default;
        failure = null;
        if (++_challenges > ClientLimits.MaxAuthenticationChallenges)
        {
            // Each answer waits in a pooled buffer until it is written, and a server can send challenges faster
            // than a stalled write takes the answers: the count bounds what it can make the client hold.
            failure = new InvalidOperationException(
                $"The server sent more than {ClientLimits.MaxAuthenticationChallenges} authentication challenges.");
            return false;
        }

        if (Options.OnAuthenticate is not { } onAuthenticate)
        {
            failure = new InvalidOperationException(
                "The server sent an authentication challenge, and the options have no OnAuthenticate callback.");
            return false;
        }

        try
        {
            answer = onAuthenticate(challenge);
        }
        catch (Exception exception)
        {
            failure = exception;
            return false;
        }

        if (answer.Length > ushort.MaxValue)
        {
            answer = default;
            failure = new InvalidOperationException(
                "The OnAuthenticate callback returned more than 65,535 bytes of authentication data.");
            return false;
        }

        return true;
    }

    /// <summary>
    /// Puts the records of an accepted connection in place and, for a client with a session, records what the
    /// CONNACK says of it; when the server kept the session, puts the kept identifiers back in use, sends the
    /// PUBRELs of the released publishes, queues the kept publishes to be sent again with DUP set (the design of
    /// sessions, 5.2), and remembers again the QoS 2 messages received. Called by the read loop, so no
    /// acknowledgement is read meanwhile, and before the connection counts as connected, so that nothing a caller
    /// publishes goes first; the caller hands the first publishes over with <see cref="ScheduleResends"/> once it
    /// does.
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
        KeptResend[] publishes = [];
        if (Session is { } session)
        {
            session.Connected(connAck.SessionPresent,
                connAck.Properties.TryGetInteger(PropertyId.SessionExpiryInterval, out uint granted) ? granted : null);
            if (connAck.SessionPresent)
            {
                session.Snapshot(out released, out publishes, out ushort[] incoming);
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
                return false;
            }

            // In place before the connection counts as connected, so a publish that sees it connected finds them.
            _records = records;
            PutKeptInUse(records, released, publishes, maximumPacketSize, now);
        }

        SendReleases(released);
        return true;
    }

    /// <summary>
    /// Puts the identifiers of a resumed session's publishes back in use, in the new connection's records, with the
    /// phase each had, and queues the publishes in <see cref="_resends"/>; called under the client's lock. A publish
    /// larger than the server's new Maximum Packet Size cannot be sent (MQTT 5, 3.2.2.3.6): it is dropped from the
    /// session. The others count as in flight from now on; the acknowledgement deadline of each begins when it is
    /// handed to the send path.
    /// </summary>
    /// <param name="records">
    /// The new connection's records, empty.
    /// </param>
    /// <param name="released">
    /// The identifiers of the released publishes.
    /// </param>
    /// <param name="publishes">
    /// The kept publishes.
    /// </param>
    /// <param name="maximumPacketSize">
    /// The server's new Maximum Packet Size.
    /// </param>
    /// <param name="now">
    /// The time, a timestamp of the client's clock.
    /// </param>
    private void PutKeptInUse(OutgoingRecords records, ushort[] released, KeptResend[] publishes,
        uint maximumPacketSize, long now)
    {
        foreach (ushort identifier in released)
        {
            records.AddKept(identifier, RecordKind.PublishQoS2AwaitingPubComp, now);
        }

        foreach (KeptResend publish in publishes)
        {
            if ((uint)publish.Length > maximumPacketSize)
            {
                _ = Session!.Forget(this, publish.PacketIdentifier); // Kept publishes come only from a session.
                continue;
            }

            RecordKind kind = publish.QoS == MqttQoS.AtLeastOnce
                ? RecordKind.PublishQoS1
                : RecordKind.PublishQoS2AwaitingPubRec;

            // Not sent yet, so its acknowledgement deadline has not begun.
            records.AddKept(publish.PacketIdentifier, kind, long.MaxValue);
            (_resends ??= new Queue<KeptResend>(publishes.Length)).Enqueue(publish);
        }
    }

    /// <summary>
    /// Sends the PUBRELs of a resumed session's released publishes, in the order of their PUBRECs; the send path
    /// gives each buffer back.
    /// </summary>
    /// <param name="released">
    /// The identifiers.
    /// </param>
    private void SendReleases(ushort[] released)
    {
        int pubRelSize = AckCodec.GetSize(MqttReasonCode.Success, reasonString: null);
        foreach (ushort identifier in released)
        {
            byte[] buffer = _pool.Rent(pubRelSize);
            int length = AckCodec.Write(buffer, PacketType.PubRel, identifier, MqttReasonCode.Success,
                reasonString: null);
            _ = Send(buffer, length, SendKind.Other);
        }
    }

    /// <summary>
    /// Hands the resends of a resumed session to the send path, in order, for as long as the server's Receive
    /// Maximum and the bytes waiting to be written leave room: each is copied from the session only now, and its
    /// bytes count among those waiting until its write ends, so that a resumption holds no more copies than a
    /// stalled link would. Called once the connection counts as connected, and whenever room is freed: by an
    /// acknowledgement, and by the end of a publish's write. One thread hands them over at a time; another that
    /// frees room meanwhile has it look again.
    /// </summary>
    private void ScheduleResends()
    {
        lock (_gate)
        {
            if (_schedulingResends)
            {
                _resendRoomFreed = true;
                return;
            }

            _schedulingResends = true;
        }

        while (TryTakeResend(out KeptResend next))
        {
            // The session no longer keeps one whose exchange ended meanwhile; its bytes are given back.
            if (!Session!.TryCopyForResend(this, next.PacketIdentifier, _pool, out byte[]? copy))
            {
                Interlocked.Add(ref _pendingPublishBytes, -next.Length);
                continue;
            }

            // Refused when the end began: the send path gives the copy and its bytes back.
            _ = Send(copy, next.Length, SendKind.Publish);
        }
    }

    /// <summary>
    /// Takes the next resend there is room for, reserves its bytes among those waiting to be written and starts its
    /// acknowledgement deadline; when there is none, ends the hand-over of <see cref="ScheduleResends"/>, unless
    /// room was freed meanwhile.
    /// </summary>
    /// <param name="next">
    /// The resend to hand over, when the call succeeds.
    /// </param>
    /// <returns>
    /// <see langword="false"/> when the hand-over has ended: none waits, the connection is no longer connected, or
    /// there is no room yet.
    /// </returns>
    private bool TryTakeResend(out KeptResend next)
    {
        lock (_gate)
        {
            while (true)
            {
                if (TryTakeResendLocked(out next))
                {
                    return true;
                }

                if (!_resendRoomFreed)
                {
                    _schedulingResends = false;
                    return false;
                }

                _resendRoomFreed = false;
            }
        }
    }

    /// <summary>
    /// Takes the next resend when the connection is connected and there is room for it, under the client's lock.
    /// </summary>
    /// <param name="next">
    /// The resend, when the call succeeds.
    /// </param>
    /// <returns>
    /// <see langword="false"/> when none waits, the connection is not connected, the Receive Maximum has no place,
    /// or the bytes waiting to be written leave no room.
    /// </returns>
    private bool TryTakeResendLocked(out KeptResend next)
    {
        next = default;
        if (_phase != Phase.Connected || _records is not { } records || _resends is not { } resends)
        {
            return false;
        }

        while (resends.TryPeek(out KeptResend peeked))
        {
            if (!records.TryGet(peeked.PacketIdentifier, out OutgoingRecord? record))
            {
                // Its exchange ended before it was sent again.
                _ = resends.Dequeue();
                continue;
            }

            long pending = Volatile.Read(ref _pendingPublishBytes);
            if (records.PublishesInFlight - resends.Count >= records.PublishLimit
                || (pending > 0 && pending + peeked.Length > ClientLimits.MaxPendingPublishBytes))
            {
                return false;
            }

            next = resends.Dequeue();
            OutgoingRecords.Advance(record, record.Kind, _time.GetTimestamp());
            Interlocked.Add(ref _pendingPublishBytes, next.Length);
            if (resends.Count == 0)
            {
                _resends = null;
            }

            return true;
        }

        _resends = null;
        return false;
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
            exception: null)
        {
            AuthenticationMethod = connAck.Properties.GetString(PropertyId.AuthenticationMethod),
            AuthenticationData = connAck.Properties.GetBytes(PropertyId.AuthenticationData).ToArray(),
        };
        return TryBeginEnd(
            new MqttClientCloseInfo(MqttClientCloseReason.ConnectRefused, connAck.ReasonCode, reasonString, null),
            EndMode.Close)
            ? EndStep.Close
            : EndStep.None;
    }

    /// <summary>
    /// Reads the server's limits on what the client sends from an accepting CONNACK (MQTT 5, 3.2.2.3.2, 3.2.2.3.4,
    /// 3.2.2.3.6 and 3.2.2.3.12). Absent, they are a Receive Maximum of 65,535, QoS 2, no packet size limit, and
    /// subscription identifiers supported.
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
    /// <param name="refusesSubscriptionIdentifiers">
    /// Whether the server announced Subscription Identifiers Available 0; <see langword="false"/> for 1 and for a
    /// CONNACK without the property.
    /// </param>
    /// <returns>
    /// The connection's outgoing records, limited to the server's Receive Maximum and never more than 1,024
    /// publishes in flight.
    /// </returns>
    private static OutgoingRecords ReadServerLimits(in PropertyBlock properties, out MqttQoS maximumQoS,
        out uint maximumPacketSize, out bool refusesSubscriptionIdentifiers)
    {
        int publishLimit = properties.TryGetInteger(PropertyId.ReceiveMaximum, out uint receiveMaximum)
            ? (int)Math.Min(receiveMaximum, ClientLimits.MaxPublishesInFlight)
            : ClientLimits.MaxPublishesInFlight;
        maximumQoS = properties.TryGetInteger(PropertyId.MaximumQoS, out uint qos) ? (MqttQoS)qos : MqttQoS.ExactlyOnce;
        maximumPacketSize =
            properties.TryGetInteger(PropertyId.MaximumPacketSize, out uint size) ? size : uint.MaxValue;
        refusesSubscriptionIdentifiers =
            properties.TryGetInteger(PropertyId.SubscriptionIdentifierAvailable, out uint available) && available == 0;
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
            case MqttClientCloseReason.AuthenticationFailed:
                // The client could not answer a challenge; the exception says why.
                result.TrySetResult(new MqttConnectAck(info.Reason, MqttReasonCode.UnspecifiedError, null, null,
                    info.Exception));
                break;
            default:
                // The link ended, or a read or the CONNECT's write failed, before any CONNACK.
                result.TrySetResult(new MqttConnectAck(MqttClientCloseReason.Unreachable,
                    MqttReasonCode.UnspecifiedError, null, null, info.Exception));
                break;
        }
    }
}
