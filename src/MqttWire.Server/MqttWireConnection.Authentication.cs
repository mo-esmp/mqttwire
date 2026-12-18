using System.Buffers;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Text;
using MqttWire.Codec;
using MqttWire.Link;
using MqttWire.Server.Internal;

namespace MqttWire.Server;

/// <content>
/// Enhanced authentication (MQTT 5, 4.12): one step of the challenge and response exchange a host runs from
/// <see cref="IMqttWireHandler.OnConnectAsync"/> for a CONNECT that names an Authentication Method. The connection
/// is Authenticating throughout, and holds nothing for it in a field of its own.
/// </content>
public sealed partial class MqttWireConnection
{
    /// <summary>
    /// What <see cref="FrameAuth"/> found in the read buffer.
    /// </summary>
    private enum AuthFrame
    {
        /// <summary>
        /// The client's packet is not complete yet; the buffer has room for the rest.
        /// </summary>
        NeedMoreData,

        /// <summary>
        /// The client answered the challenge; the request holds its data, and the packet has left the buffer.
        /// </summary>
        Answered,

        /// <summary>
        /// The client's packet ended the exchange and the close has begun.
        /// </summary>
        Ended,
    }

    /// <summary>
    /// One step of an authentication exchange: writes the host's challenge as an AUTH packet with reason code 0x18,
    /// waits until that write has ended, reads the client's answer, which must be an AUTH 0x18 that names the
    /// CONNECT's method, and hands its data and the host's state to the request for the host's next call. Bytes that
    /// came behind the CONNECT, or behind the answer before this one, are taken as the answer before anything is
    /// read; bytes behind this answer stay in the buffer for the next step, or for the read loop.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The exchange's token is never handed to the link, whose cancelled read would abort the WebSocket: the link is
    /// waited on and read with the request's own token, and the wait for it is given up when the exchange's token
    /// fires (the authentication deadline, the server's stop, or an aborted request). The close then begins, with
    /// CONNACK 0x82 at the deadline (<see cref="CloseCause.AuthenticationExchangeTimedOut"/>) or 0x8B at the stop,
    /// or with an abort of the link when the challenge is still being written, and a read that was given up is
    /// awaited to its end before this returns (<see cref="TryAwaitClientAsync"/>), so that the caller may return its
    /// buffer (design 6.8, rule 4).
    /// </para>
    /// <para>
    /// On every way out but <see langword="true"/>, an exception included, the cancellation source of the
    /// Authenticating state has been released.
    /// </para>
    /// </remarks>
    /// <param name="request">
    /// The request of the exchange; its <see cref="MqttConnectRequest.AuthenticationMethod"/> may be
    /// <see langword="null"/>, which is then the host's mistake.
    /// </param>
    /// <param name="challenge">
    /// The host's answer, a <see cref="MqttConnectResult.Continue"/>.
    /// </param>
    /// <param name="sent">
    /// How many challenges this connection has been sent already.
    /// </param>
    /// <param name="token">
    /// The token of the exchange, which the host's calls get too.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the client answered and the host is to be asked again; <see langword="false"/>
    /// when the exchange is over and the close has begun.
    /// </returns>
    /// <exception cref="Exception">
    /// The wait or a read failed; the run records it. No read is pending.
    /// </exception>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<bool> ChallengeAsync(MqttConnectRequest request, MqttConnectResult challenge, int sent,
        CancellationToken token)
    {
        bool answered = false;
        try
        {
            if (request.AuthenticationMethod is not { } method || sent >= ServerLimits.MaxAuthenticationChallenges)
            {
                RefuseHostFault(new InvalidOperationException(request.AuthenticationMethod is null
                    ? "MqttConnectResult.Continue was returned for a CONNECT that named no authentication method."
                    : $"MqttConnectResult.Continue was returned more than {ServerLimits.MaxAuthenticationChallenges} times for one connection."));
                return false;
            }

            // A step whose every wait completes at once would otherwise never see the deadline.
            token.ThrowIfCancellationRequested();
            if (!TryStartChallenge(method, challenge.AuthenticationData.Span, out Task written))
            {
                return false;
            }

            if (!written.IsCompleted)
            {
                await written.WaitAsync(token).ConfigureAwait(false);
            }

            // A write that failed began the close when it ended.
            answered = _state == ConnectionState.Authenticating
                && await ReadAnswerAsync(request, challenge.State, token).ConfigureAwait(false);
            return answered;
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            // The deadline, the stop or an abort, before the challenge's write had ended or before an answer that
            // needed no wait was framed: no read is pending.
            ReleaseAuthentication();
            RefuseUnanswered(CloseCause.AuthenticationExchangeTimedOut, MqttReasonCode.ProtocolError);
            return false;
        }
        finally
        {
            if (!answered)
            {
                ReleaseAuthentication();
            }
        }
    }

    /// <summary>
    /// Reads the client's answer to a challenge: one packet, framed and judged by <see cref="FrameAuth"/>. Bytes
    /// already in the read buffer are framed before anything is read; otherwise it waits for data holding no buffer,
    /// as the read loop does, then rents one. When the answer is complete and nothing lies behind it, the buffer
    /// goes back to the pool, so none is held while the host decides.
    /// </summary>
    /// <param name="request">
    /// The request of the exchange, which is given the answer's data.
    /// </param>
    /// <param name="state">
    /// What the host handed over with its challenge, for the request.
    /// </param>
    /// <param name="token">
    /// The token of the exchange.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the client answered; <see langword="false"/> when the exchange is over and the
    /// close has begun. No read is pending either way.
    /// </returns>
    /// <exception cref="OperationCanceledException">
    /// The token had fired when an answer was about to be framed. No read is pending.
    /// </exception>
    /// <exception cref="Exception">
    /// The wait or a read failed. No read is pending.
    /// </exception>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<bool> ReadAnswerAsync(MqttConnectRequest request, object? state, CancellationToken token)
    {
        IMqttLink link = RunningLink;
        bool mustRead = !_readBuffer.IsHeld;
        if (mustRead)
        {
            ValueTask wait = link.WaitForDataAsync(RunningContext.RequestAborted);
            if (wait.IsCompleted)
            {
                await wait.ConfigureAwait(false);
            }
            else if (!await TryAwaitClientAsync(wait.AsTask(), token).ConfigureAwait(false))
            {
                return false;
            }

            _readBuffer.Rent(_server.Pool, ServerLimits.FirstReadBufferBytes);
        }

        while (true)
        {
            if (mustRead)
            {
                int read = await ReadForAnswerAsync(link, token).ConfigureAwait(false);
                if (read == 0)
                {
                    return false;
                }

                _readBuffer.Advance(read);
            }

            mustRead = true;

            // An answer that was in the buffer already, or was read at once, got here without a wait that the
            // token ends: an exchange whose deadline has passed, or whose server is stopping, hands the host no
            // further answer. No read is pending here.
            token.ThrowIfCancellationRequested();
            AuthFrame frame = FrameAuth(request, state);
            if (frame == AuthFrame.NeedMoreData)
            {
                continue;
            }

            if (frame == AuthFrame.Answered && _readBuffer.Count == 0)
            {
                _readBuffer.Return(_server.Pool);
            }

            return frame == AuthFrame.Answered;
        }
    }

    /// <summary>
    /// Reads once into the free space of the read buffer, for the client's answer to a challenge, for no longer than
    /// the exchange's token allows (<see cref="TryAwaitClientAsync"/>). A read that completes at once costs no task.
    /// </summary>
    /// <param name="link">
    /// The link.
    /// </param>
    /// <param name="token">
    /// The token of the exchange.
    /// </param>
    /// <returns>
    /// The number of bytes read, which the caller counts and the server's metrics have counted; 0 when the peer ended
    /// the link or the token fired first, and the close has begun: the bytes of a read that the token overtook are
    /// thrown away uncounted. No read is pending either way.
    /// </returns>
    /// <exception cref="Exception">
    /// The read failed.
    /// </exception>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<int> ReadForAnswerAsync(IMqttLink link, CancellationToken token)
    {
        ValueTask<int> reading = link.ReadAsync(_readBuffer.GetReadMemory(), RunningContext.RequestAborted);
        int read;
        if (reading.IsCompleted)
        {
            read = await reading.ConfigureAwait(false);
        }
        else
        {
            Task<int> pending = reading.AsTask();
            if (!await TryAwaitClientAsync(pending, token).ConfigureAwait(false))
            {
                return 0;
            }

            read = await pending.ConfigureAwait(false);
        }

        if (read == 0)
        {
            BeginClose(CloseCause.ConnectionLost, MqttReasonCode.Success, reasonString: null);
            return 0;
        }

        // Counted on this way only: the bytes of a read that ended after the exchange ran out of time are thrown away
        // above, and nobody took them (the design of metrics, 6.3).
        _server.Metrics?.CountReceivedBytes(read);
        return read;
    }

    /// <summary>
    /// Waits for a wait or a read of the link that did not complete at once, for no longer than the exchange's
    /// token allows. When the token fires first, the close begins as <see cref="RefuseUnanswered"/> has it, and the
    /// wait or read that was given up is then awaited to its end, whatever that is: it still has the read buffer's
    /// memory, or the link's one place for a reader. The close brings that end within the close deadline.
    /// </summary>
    /// <param name="pending">
    /// The wait or the read, started with the request's own token.
    /// </param>
    /// <param name="token">
    /// The token of the exchange.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the wait or read completed, and its result may be taken;
    /// <see langword="false"/> when the token fired first: the close has begun, the cancellation source has been
    /// released, and nothing of the link is pending.
    /// </returns>
    /// <exception cref="Exception">
    /// The wait or the read failed before the token fired.
    /// </exception>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<bool> TryAwaitClientAsync(Task pending, CancellationToken token)
    {
        try
        {
            await pending.WaitAsync(token).ConfigureAwait(false);
            return true;
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            // Released first: the sweep takes a connection whose source stays marked as cancelled for one whose
            // host's call has not come back (EndUnanswered), and the wait below may take as long as that.
            ReleaseAuthentication();
            RefuseUnanswered(CloseCause.AuthenticationExchangeTimedOut, MqttReasonCode.ProtocolError);
            await pending.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            return false;
        }
    }

    /// <summary>
    /// Encodes a challenge and hands it to the link through the send path, which it takes for the write as a close
    /// takes it: in a hold of the send path's lock that finds the connection still Authenticating. Nothing else
    /// writes to a connection before its CONNACK, so the path is free then. The packet lies in an array of its own,
    /// not a pooled one, so that no pooled buffer ever holds the host's authentication data (design 6.8, rule 7).
    /// </summary>
    /// <param name="method">
    /// The Authentication Method of the CONNECT.
    /// </param>
    /// <param name="data">
    /// The host's Authentication Data; empty sends none.
    /// </param>
    /// <param name="written">
    /// A task that completes when the send path has been given up again, so the write has ended, well or not; a
    /// completed one when the result is <see langword="false"/>.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the challenge is with the link; <see langword="false"/> when the connection has
    /// left Authenticating: its close has begun, and nothing was written.
    /// </returns>
    private bool TryStartChallenge(string method, ReadOnlySpan<byte> data, out Task written)
    {
        byte[] packet = EncodeChallenge(method, data);
        lock (_sendLock)
        {
            if (_state != ConnectionState.Authenticating)
            {
                written = Task.CompletedTask;
                return false;
            }

            Debug.Assert(!_writing, "Nothing is written before the CONNACK but a challenge, whose write has ended.");
            _writing = true;
        }

        StartSending(packet, buffer: null, InlineWrites);
        written = WhenSendPathIdleAsync();
        return true;
    }

    /// <summary>
    /// Encodes an AUTH packet with reason code 0x18, the method and the data, into an array of exactly its size.
    /// </summary>
    /// <param name="method">
    /// The Authentication Method, at most <see cref="ServerLimits.MaxAuthenticationMethodBytes"/> bytes of UTF-8,
    /// which the CONNECT's check saw to.
    /// </param>
    /// <param name="data">
    /// The Authentication Data, at most <see cref="ServerLimits.MaxAuthenticationDataBytes"/> bytes, which
    /// <see cref="MqttConnectResult.Continue"/> saw to.
    /// </param>
    /// <returns>
    /// The packet.
    /// </returns>
    private static byte[] EncodeChallenge(string method, ReadOnlySpan<byte> data)
    {
        Span<byte> utf8 = stackalloc byte[ServerLimits.MaxAuthenticationMethodBytes];
        utf8 = utf8[..Encoding.UTF8.GetBytes(method, utf8)];
        byte[] packet = new byte[AuthCodec.GetSize(utf8, data)];
        AuthCodec.Write(packet, MqttReasonCode.ContinueAuthentication, utf8, data);
        return packet;
    }

    /// <summary>
    /// Looks at the client's packet in the read buffer during an authentication exchange, and judges it by its fixed
    /// header before the rest of it is buffered: a malformed header begins the close with CONNACK 0x81 (0x82 for the
    /// reserved type 0), a packet that is neither AUTH nor DISCONNECT with 0x82 (MQTT-3.1.2-30), and one longer than
    /// <see cref="ServerLimits.MaxControlPacketBytes"/> with 0x95. A complete packet is handed to
    /// <see cref="TakeAnswer"/> and leaves the buffer, cleared, as a CONNECT does: it may hold authentication data.
    /// For the same reason the array a growth leaves is cleared, and so is what a move of the bytes leaves behind
    /// them.
    /// </summary>
    /// <param name="request">
    /// The request of the exchange, which is given the answer's data.
    /// </param>
    /// <param name="state">
    /// What the host handed over with its challenge, for the request.
    /// </param>
    /// <returns>
    /// What was found.
    /// </returns>
    private AuthFrame FrameAuth(MqttConnectRequest request, object? state)
    {
        ReadOnlySpan<byte> data = _readBuffer.GetData();
        OperationStatus status = PacketHeader.TryRead(data, out PacketHeader header);
        if (status == OperationStatus.NeedMoreData)
        {
            MakeRoomCleared(data.Length + 1);
            return AuthFrame.NeedMoreData;
        }

        if (status != OperationStatus.Done)
        {
            RefuseHeader(status, data[0]);
            return AuthFrame.Ended;
        }

        if (header.Type is not (PacketType.Auth or PacketType.Disconnect))
        {
            BeginClose(CloseCause.ProtocolError, MqttReasonCode.ProtocolError, reasonString: null);
            return AuthFrame.Ended;
        }

        if (header.TotalLength > ServerLimits.MaxControlPacketBytes)
        {
            // Answered from the fixed header alone, before the buffer grows.
            BeginClose(CloseCause.ProtocolError, MqttReasonCode.PacketTooLarge, reasonString: null);
            return AuthFrame.Ended;
        }

        if (data.Length < header.TotalLength)
        {
            MakeRoomCleared(header.TotalLength);
            return AuthFrame.NeedMoreData;
        }

        bool answered = TakeAnswer(header.Type, data[..header.TotalLength], request, state);
        _readBuffer.ConsumeCleared(header.TotalLength);
        return answered ? AuthFrame.Answered : AuthFrame.Ended;
    }

    /// <summary>
    /// Handles the client's complete AUTH or DISCONNECT during an authentication exchange. An AUTH with reason code
    /// 0x18 that names the CONNECT's method is the answer: its data is copied into the request, with the host's
    /// state. An AUTH with another reason code or another method begins the close with CONNACK 0x82
    /// (MQTT-4.12.0-3, MQTT-4.12.0-5), a malformed packet with the decoder's code. A DISCONNECT ends the connection
    /// as one the client disconnected: nothing is written back, and its reason code is logged.
    /// </summary>
    /// <param name="type">
    /// AUTH or DISCONNECT.
    /// </param>
    /// <param name="packet">
    /// The whole packet, a view of the read buffer, valid only during the call.
    /// </param>
    /// <param name="request">
    /// The request of the exchange.
    /// </param>
    /// <param name="state">
    /// What the host handed over with its challenge.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the request holds the client's answer; <see langword="false"/> when the close
    /// has begun.
    /// </returns>
    private bool TakeAnswer(PacketType type, ReadOnlySpan<byte> packet, MqttConnectRequest request, object? state)
    {
        MqttReasonCode code;
        if (type == PacketType.Disconnect)
        {
            code = DisconnectCodec.TryDecode(packet, out DisconnectPacket disconnect);
            if (code != MqttReasonCode.Success)
            {
                CloseUndecodable(code);
                return false;
            }

            // The client's code is for the log only: nothing is written back.
            BeginClose(CloseCause.ClientDisconnected, disconnect.ReasonCode, reasonString: null);
            return false;
        }

        code = AuthCodec.TryDecode(packet, out AuthPacket auth);
        if (code != MqttReasonCode.Success)
        {
            CloseUndecodable(code);
            return false;
        }

        if (auth.ReasonCode != MqttReasonCode.ContinueAuthentication || !IsMethod(auth.Method, request.AuthenticationMethod))
        {
            BeginClose(CloseCause.ProtocolError, MqttReasonCode.ProtocolError, reasonString: null);
            return false;
        }

        request.SetAuthenticationStep(auth.Data, state);
        return true;
    }

    /// <summary>
    /// Tells whether the method an AUTH names is the CONNECT's, byte for byte. It allocates nothing.
    /// </summary>
    /// <param name="utf8">
    /// The method of the AUTH, as well-formed UTF-8, which the codec has checked.
    /// </param>
    /// <param name="method">
    /// The method of the CONNECT, at most <see cref="ServerLimits.MaxAuthenticationMethodBytes"/> bytes of UTF-8;
    /// <see langword="null"/> is no method, which nothing equals.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when they are the same.
    /// </returns>
    private static bool IsMethod(ReadOnlySpan<byte> utf8, string? method)
    {
        if (method is null)
        {
            return false;
        }

        Span<byte> expected = stackalloc byte[ServerLimits.MaxAuthenticationMethodBytes];
        return utf8.SequenceEqual(expected[..Encoding.UTF8.GetBytes(method, expected)]);
    }

    /// <summary>
    /// Makes room in the read buffer for an incomplete packet of the connect phase, as <see cref="MakeRoom"/> does
    /// for the read loop, leaving no copy of the packet's bytes behind: the array a growth gives back is cleared,
    /// and so is what a move leaves.
    /// </summary>
    /// <param name="size">
    /// The bytes the packet needs in all, those already read included.
    /// </param>
    private void MakeRoomCleared(int size)
    {
        if (size > _readBuffer.Capacity)
        {
            _readBuffer.Grow(_server.Pool, size, clear: true);
        }
        else if (_readBuffer.Count + _readBuffer.GetReadMemory().Length < size)
        {
            _readBuffer.CompactCleared();
        }
    }
}
