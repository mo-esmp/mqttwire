using System.Buffers;
using System.Diagnostics;
using System.Net.WebSockets;
using System.Runtime.CompilerServices;
using MqttWire.Codec;
using MqttWire.Link;
using MqttWire.Server.Internal;

namespace MqttWire.Server;

/// <content>
/// Sending (design 6.6, "Sending: taken at once, written when the socket allows"): the one send path every write
/// to the link goes through. A link takes one write at a time, so one flag, <see cref="_writing"/>, says who may
/// write: whoever sets it holds the send path, starts the write, and, when the write has ended, either takes the
/// next thing to write or clears the flag, in one hold of <see cref="_sendLock"/>. Everyone else adds to what
/// waits and returns. The lock is never held across a write, a close, an abort or a handler call. Whatever throws
/// while the send path is held (an encoding, the pool) is caught where the holder runs and ends the connection
/// (<see cref="FaultSendPath"/>), so the path is never left taken.
/// </content>
public sealed partial class MqttWireConnection
{
    /// <summary>
    /// How many packets a caller writes on its own thread, while the writes complete at once, before it hands the
    /// send path to the thread pool, so that a host's <see cref="TrySend(MqttTopic, ReadOnlyMemory{byte}, MqttQoS)"/>, or the read loop, never writes for ever
    /// for the callers that keep adding behind it. The pieces of one PUBLISH count as one packet.
    /// </summary>
    private const int InlineWrites = 16;

    /// <summary>
    /// The answer of a session's link that is no longer Active to <see cref="TakeLinkDelivery"/>: no member of
    /// <see cref="MqttSendResult"/>, and never given to the host, it tells <see cref="TakeSessionDelivery"/> that
    /// nothing changed and that the session decides instead. An answer rather than an out parameter, so that the
    /// send path of a connection without a session carries nothing for it.
    /// </summary>
    private const MqttSendResult Redirected = (MqttSendResult)(-1);

    /// <summary>
    /// What <see cref="_creditBytes"/> shows from before a connection that holds no credit asks the server's total
    /// for a chunk until it is known what was counted: not an amount, only not 0, so that the server's relief, which
    /// reads the field without the lock, takes the lock and waits for the answer (<see cref="TryUseCredit"/>).
    /// </summary>
    private const int AnnouncedCredit = 1;

    /// <summary>
    /// What the holder of the send path does next, decided in one hold of the lock by <see cref="TakeNextStep"/>.
    /// </summary>
    private enum SendStep : byte
    {
        /// <summary>
        /// Nothing is left to do: the send path was given up in the same hold.
        /// </summary>
        Idle,

        /// <summary>
        /// A piece is ready to be written: the waiting control packets, or the next piece of a large payload.
        /// </summary>
        Write,

        /// <summary>
        /// A waiting delivery was taken and is to be encoded and written.
        /// </summary>
        Deliver,

        /// <summary>
        /// A delivery of a resumed session is to be written again, with DUP 1 and its first packet identifier.
        /// </summary>
        Resend,

        /// <summary>
        /// The PUBREL of a resumed session's delivery that had its PUBREC is to be written again.
        /// </summary>
        Release,

        /// <summary>
        /// The WebSocket close of a connection that is Closing is to be handed to the link.
        /// </summary>
        Close,

        /// <summary>
        /// Something is left to write, but the caller has made its writes: the send path, still taken, is to be
        /// handed to the thread pool, which takes the next thing itself.
        /// </summary>
        HandOver,
    }

    /// <summary>
    /// Takes a message for the client or refuses it, and returns at once (design 6.6): a connection that is not
    /// Active refuses it; a message too large for the client, for <see cref="MqttWireServerOptions.MaxOutgoingBytes"/>
    /// or for MQTT itself (<see cref="IsTooLargeToSend"/>) is refused and closes the connection with 0x95; with
    /// nothing in progress, nothing waiting and, at QoS 1 or 2, room in the client's window, the message is written
    /// now, by this caller, a QoS 1 or 2 one with its packet identifier and exchange record taken in the same hold;
    /// otherwise it waits behind the write in progress or for the window, unless one more would pass
    /// <see cref="MqttWireServerOptions.MaxOutgoingMessages"/> or
    /// <see cref="MqttWireServerOptions.MaxOutgoingBytes"/>, which evicts the connection with 0x97. A message that
    /// would take the server's total past <see cref="MqttWireServerOptions.MaxTotalOutgoingBytes"/> waits, outside the
    /// lock, for the server to make room by evicting the connections that have the most waiting
    /// (<see cref="MqttWireServer.TryMakeRoom"/>), and is then decided on again; when this connection was the one
    /// evicted, it is not taken. Allocates nothing
    /// in the steady state, also when a write does not complete at once: such a write is awaited by an object from
    /// the server's pool (<see cref="CompleteWrite"/>). What allocates is the first use of each pooled object and
    /// the growth of a queue, and the fall-back for a pool that throws.
    /// </summary>
    /// <param name="topic">
    /// The topic, not the default value.
    /// </param>
    /// <param name="payload">
    /// The payload; referenced until it has been written, never copied into a pool and never changed.
    /// </param>
    /// <param name="qos">
    /// The QoS to deliver with, already lowered to <see cref="MqttWireServerOptions.MaxQoS"/>.
    /// </param>
    /// <param name="retain">
    /// The retain flag the PUBLISH is written with.
    /// </param>
    /// <param name="expiresAtSecond">
    /// The second at which the message's lifetime ends (<see cref="PendingDelivery.ExpiresAtSecond"/>), or 0 for a
    /// message that does not expire.
    /// </param>
    /// <param name="properties">
    /// The properties the PUBLISH carries; referenced until it has been written, as the payload is.
    /// </param>
    /// <param name="subscriptionIdentifier">
    /// The Subscription Identifier the PUBLISH carries, from 1 to 268,435,455, which the caller has checked; 0 for
    /// none.
    /// </param>
    /// <returns>
    /// <see cref="MqttSendResult.Taken"/> when the message was written or waits; otherwise why it was not taken. A
    /// message that was not taken is held nowhere. A fault inside MqttWire while the message is decided on or encoded
    /// (an object pool or the buffer pool throws, <see cref="FaultSendPath"/>) is not thrown: it ends the connection,
    /// and the result is <see cref="MqttSendResult.NotOpen"/>.
    /// </returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private MqttSendResult TakeDelivery(MqttTopic topic, ReadOnlyMemory<byte> payload, MqttQoS qos, bool retain,
        uint expiresAtSecond, MqttMessageProperties properties, uint subscriptionIdentifier)
    {
        // A connection with a session sends through the session's current link, or parks while its client is away;
        // one without pays this one null check.
        if (_session is { } session)
        {
            return TakeSessionDelivery(session,
                new PendingDelivery(topic, payload, qos, retain, expiresAtSecond, properties, subscriptionIdentifier));
        }

        return TakeLinkDelivery(
            new PendingDelivery(topic, payload, qos, retain, expiresAtSecond, properties, subscriptionIdentifier));
    }

    /// <summary>
    /// Takes a message for the client of this link or refuses it, as <see cref="TakeDelivery"/> says; the link of a
    /// session is asked by <see cref="TakeSessionDelivery"/>, and answers <see cref="Redirected"/> when it is no
    /// longer Active.
    /// </summary>
    /// <param name="delivery">
    /// The message.
    /// </param>
    /// <returns>
    /// As for <see cref="TakeDelivery"/>; or, on a session's link that is no longer Active, <see cref="Redirected"/>:
    /// nothing changed, and the caller asks the session again, which parks the message or refuses it.
    /// </returns>
    private MqttSendResult TakeLinkDelivery(in PendingDelivery delivery)
    {
        MqttWireServerOptions options = _server.Options;
        bool tooLarge = IsTooLargeToSend(delivery.Topic.Utf8.Length, delivery.Payload.Length, delivery.QoS,
            options.MaxOutgoingBytes, _clientMaxPacketSize, hasMessageExpiry: delivery.ExpiresAtSecond != 0,
            delivery.PropertyBytes);
        long now = delivery.QoS == MqttQoS.AtMostOnce ? 0 : _server.Time.GetTimestamp();
        MqttSendResult result;
        bool write;
        ushort packetIdentifier;
        bool full;
        try
        {
            result = DecideDelivery(delivery, tooLarge, now, out write, out packetIdentifier, out full);
        }
        catch (Exception exception)
        {
            // An object pool threw in the hold (the queue's or the records'). What the hold had counted is taken
            // back before it throws, so the send path was not taken and nothing changed: the fault ends the
            // connection without touching it.
            EndFaulted(exception);
            return MqttSendResult.NotOpen;
        }

        // Only past the server's total, and out of line, so that the path of every other message is the one it was.
        if (full && !TryDecideWithRoomMade(delivery, tooLarge, now, out result, out write, out packetIdentifier))
        {
            return result;
        }

        return ActOnDecision(result, write, delivery, packetIdentifier);
    }

    /// <summary>
    /// Decides on a message the server's total had no room for (<see cref="DecideDelivery"/> said so), outside the
    /// lock: asks the server to make room (<see cref="MqttWireServer.TryMakeRoom"/>), decides again in a new hold, as
    /// if the message had just come, and only then finishes the evictions that made the room
    /// (<see cref="PendingEvictions.Finish"/>): their log lines, their buffers, and the aborts of their links or their
    /// DISCONNECTs. In that order the room is taken by the message it was made for, or found unneeded, before this
    /// thread spends time on other connections' links, during which the senders that waited for the relief would
    /// take it. Should the total be short again by the time of the decision, it asks again at once, with the
    /// evictions begun so far still unfinished, for the same reason, and finishes them all when the message is
    /// decided on. They are finished whatever is thrown in between: each evicted connection waits for it to end.
    /// </summary>
    /// <param name="delivery">
    /// The message.
    /// </param>
    /// <param name="tooLarge">
    /// Whether the message is too large to send, as the caller found.
    /// </param>
    /// <param name="now">
    /// The caller's timestamp of the server's clock; 0 at QoS 0.
    /// </param>
    /// <param name="result">
    /// The decision, when the result is <see langword="true"/>. Otherwise what <c>TrySend</c> answers:
    /// <see cref="MqttSendResult.Evicted"/> when the relief evicted this connection, whose close has begun, as for
    /// this connection's own limits, or <see cref="MqttSendResult.NotOpen"/> when an object pool threw in the hold of
    /// the decision, which ended the connection as a fault.
    /// </param>
    /// <param name="write">
    /// Whether the caller holds the send path for the message.
    /// </param>
    /// <param name="packetIdentifier">
    /// The packet identifier the message's record took, at QoS 1 and 2; otherwise 0.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the message was decided on and the caller is to act on the decision;
    /// <see langword="false"/> when it was not taken and nothing is left to do.
    /// </returns>
    /// <exception cref="Exception">
    /// The relief threw (the clock, as a connection was moved to Closing, or the shared pool): the message was not
    /// taken, and the evictions begun before that are finished.
    /// </exception>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private bool TryDecideWithRoomMade(in PendingDelivery delivery, bool tooLarge, long now,
        out MqttSendResult result, out bool write, out ushort packetIdentifier)
    {
        PendingEvictions evictions = default;
        try
        {
            bool full;
            do
            {
                // Outside the lock: the relief takes the lock of the connection it evicts, which may be this one.
                // What the relief throws is not caught here: it is the caller's, as it was.
                if (!_server.TryMakeRoom(this, GetCharge(delivery), delivery.QoS, ref evictions))
                {
                    result = MqttSendResult.Evicted;
                    write = false;
                    packetIdentifier = 0;
                    return false;
                }

                try
                {
                    result = DecideDelivery(delivery, tooLarge, now, out write, out packetIdentifier, out full);
                }
                catch (Exception exception)
                {
                    // An object pool threw in the hold, as in the first decision: nothing changed, and the fault
                    // ends the connection.
                    EndFaulted(exception);
                    result = MqttSendResult.NotOpen;
                    write = false;
                    packetIdentifier = 0;
                    return false;
                }
            }
            while (full);

            return true;
        }
        finally
        {
            // Outside every lock, the message decided on, and whatever was thrown.
            evictions.Finish();
        }
    }

    /// <summary>
    /// Acts, outside the lock, on what <see cref="DecideDelivery"/> decided: a refusal for size or for a limit
    /// begins the close, and a delivery this caller is to write is written.
    /// </summary>
    /// <param name="result">
    /// The decision.
    /// </param>
    /// <param name="write">
    /// Whether this caller holds the send path for the delivery.
    /// </param>
    /// <param name="delivery">
    /// The delivery.
    /// </param>
    /// <param name="packetIdentifier">
    /// The packet identifier its record took, at QoS 1 and 2; otherwise 0.
    /// </param>
    /// <returns>
    /// The result for the host.
    /// </returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private MqttSendResult ActOnDecision(MqttSendResult result, bool write, in PendingDelivery delivery,
        ushort packetIdentifier)
    {
        switch (result)
        {
            // Outside the lock: a close writes or aborts, and a write may take as long as the link does.
            case MqttSendResult.TooLarge:
                _ = BeginCloseWithStatus(CloseCause.MessageTooLargeToSend, MqttReasonCode.PacketTooLarge,
                    reasonString: null, WebSocketCloseStatus.NormalClosure, delivery.Payload.Length);
                return result;
            case MqttSendResult.Evicted:
                BeginClose(CloseCause.OutgoingLimitPassed, MqttReasonCode.QuotaExceeded, reasonString: null);
                return result;
            default:
                return write ? WriteTakenDelivery(delivery, packetIdentifier) : result;
        }
    }

    /// <summary>
    /// The one hold of the lock in which <see cref="TakeDelivery"/> decides what becomes of a message: refused, to
    /// be written now by this caller (the send path taken, the message counted and its exchange record taken), or
    /// added to what waits. A message that is taken is counted in the same hold, with the bytes of its topic, of its
    /// payload and of its properties (<see cref="GetCharge"/>), whether it is written now or waits; one more that would take the count
    /// past <see cref="MqttWireServerOptions.MaxOutgoingBytes"/> evicts. Whatever can throw in it, the pool of the
    /// records or of the queues, is asked before anything changes.
    /// </summary>
    /// <param name="delivery">
    /// The message.
    /// </param>
    /// <param name="tooLarge">
    /// Whether the message is too large for the client, for the options or for MQTT (<see cref="IsTooLargeToSend"/>).
    /// </param>
    /// <param name="now">
    /// The time, a timestamp of the server's clock, for the record of a QoS 1 or 2 delivery; 0 at QoS 0.
    /// </param>
    /// <param name="write">
    /// <see langword="true"/> when the caller now holds the send path and is to write the message.
    /// </param>
    /// <param name="packetIdentifier">
    /// The packet identifier the delivery's record took when <paramref name="write"/> is <see langword="true"/> and its
    /// QoS is 1 or 2; otherwise 0.
    /// </param>
    /// <param name="full">
    /// <see langword="true"/> when the message passed every limit of the connection but the server's total had no
    /// room for it (<see cref="MqttWireServerOptions.MaxTotalOutgoingBytes"/>): nothing changed, and the caller is to
    /// make room outside the lock and ask again. The result is then <see cref="MqttSendResult.Evicted"/>, which the
    /// caller does not act on.
    /// </param>
    /// <returns>
    /// <see cref="MqttSendResult.Taken"/> when the message is written now or waits; otherwise why it was refused. A
    /// session's link that is no longer Active answers <see cref="Redirected"/>, and nothing changed: the session
    /// decides instead.
    /// </returns>
    /// <exception cref="Exception">
    /// An object pool threw; nothing changed, what was counted was taken back, and the send path was not taken.
    /// </exception>
    private MqttSendResult DecideDelivery(in PendingDelivery delivery, bool tooLarge, long now, out bool write,
        out ushort packetIdentifier, out bool full)
    {
        MqttWireServerOptions options = _server.Options;
        write = false;
        packetIdentifier = 0;
        full = false;
        lock (_sendLock)
        {
            if (_state != ConnectionState.Active)
            {
                return _session is null ? MqttSendResult.NotOpen : Redirected;
            }

            if (tooLarge)
            {
                return MqttSendResult.TooLarge;
            }

            // The topic, the payload and the properties: the same number is taken away when the delivery's write
            // has ended.
            int charge = GetCharge(delivery);
            if (!_writing && _waiting is null && HasWindowRoom(delivery.QoS) && !HasResendPending)
            {
                // This caller writes the message; its record is in place before its packet is handed to the link,
                // and is taken first, so that a pool that throws leaves the path free. A message written at once
                // does not wait, so the server's total does not count it, and this path touches nothing shared.
                packetIdentifier = TakeDeliveryRecord(delivery, now);
                _writing = true;
                _writingBytes = charge;
                _outgoingBytes += charge;
                write = true;
                return MqttSendResult.Taken;
            }

            if ((_waiting?.Count ?? 0) >= options.MaxOutgoingMessages
                || (long)_outgoingBytes + charge > options.MaxOutgoingBytes)
            {
                return MqttSendResult.Evicted;
            }

            // A message that waits counts in the server's total too, when the server has one, out of the credit this
            // connection holds there; without a total the budget is null, and the path is the one it was without it.
            OutgoingBudget? budget = _server.OutgoingBudget;
            if (budget is not null && !TryUseCredit(budget, charge))
            {
                full = true;
                return MqttSendResult.Evicted;
            }

            _waiting ??= budget is null ? _server.Pools.Waiting.Get() : RentWaitingOrRefund(budget, charge);
            _waiting.Enqueue(delivery);
            _outgoingBytes += charge;
            return MqttSendResult.Taken;
        }
    }

    /// <summary>
    /// Counts bytes that are about to wait in the server's total, out of the credit this connection holds there
    /// (<see cref="_creditBytes"/>), and takes more from the total only when the credit does not cover them
    /// (<see cref="OutgoingBudget.TryCharge"/>): a chunk while the total is far from its limit, so that the messages
    /// that follow are counted here, under this connection's own lock, and the counter every core shares is written
    /// once for many of them; the missing bytes alone near the limit. Called in the hold of the send path's lock of
    /// a connection that is Active, on a server that has the total.
    /// </summary>
    /// <remarks>
    /// Two rules keep the server's relief exact (the design of credit in chunks, 5.4 and 5.6). A connection that
    /// holds no credit and may be about to take a chunk shows that first, in the field the relief's walk reads
    /// without this lock, and only then, behind a full barrier, lets the counter look whether a relief is at work
    /// (<see cref="OutgoingBudget.IsRelieving"/>): so either the counter sees the relief and counts no chunk, or
    /// the walk sees the field, takes this lock and takes the chunk back. And while the total is past its limit,
    /// which what a resumed session brought can make it, bytes the credit covers are refused as bytes the total has
    /// no room for are: the relief then takes every connection's credit back and makes the room, so that what waits
    /// on all connections together grows no further past the limit.
    /// </remarks>
    /// <param name="budget">
    /// The server's total.
    /// </param>
    /// <param name="bytes">
    /// The bytes about to wait, more than 0.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the bytes are counted; <see langword="false"/> when the total has no room for
    /// what the credit does not cover, or is past its limit, and nothing changed: the caller asks the server for
    /// room, outside the lock.
    /// </returns>
    private bool TryUseCredit(OutgoingBudget budget, int bytes)
    {
        Debug.Assert(_sendLock.IsHeldByCurrentThread, "The caller holds the send path's lock.");
        int held = _creditBytes;
        int credit = held - bytes;
        if (credit < 0)
        {
            // A chunk is asked for only where one would be counted: with less room left, the bytes the credit does
            // not cover are counted alone, and pay for no barrier.
            bool withCredit = -credit < OutgoingBudget.ChunkBytes && budget.CountsChunks;
            if (withCredit && held == 0)
            {
                _creditBytes = AnnouncedCredit;
                Interlocked.MemoryBarrier();
            }

            int counted = budget.TryCharge(-credit, withCredit);
            if (counted == 0)
            {
                _creditBytes = held;
                return false;
            }

            credit += counted;
        }
        else if (budget.IsOverLimit)
        {
            return false;
        }

        _creditBytes = credit;
        return true;
    }

    /// <summary>
    /// Counts bytes that wait no more: they become credit again, and what of the credit this connection no longer
    /// needs goes back to the server's total (<see cref="OutgoingBudget.GetCreditToReturn"/>): all of it when
    /// nothing waits any more, the total is near its limit or the server's relief is at work, otherwise only what
    /// is beyond two chunks. Called in the hold of the send path's lock of a connection that is not Closing, on a
    /// server that has the total, before the connection's own counts show the bytes gone
    /// (<see cref="CountAsWriting"/>, <see cref="UncountOutgoing"/>).
    /// </summary>
    /// <remarks>
    /// The server's relief reads this connection's counts without this lock, so three things are in a fixed order
    /// here (the design of credit in chunks, 5.4). Credit leaves the total before the field is lowered, so the
    /// relief never reads as none credit that the total still counts. Credit that is kept where none was held is
    /// shown in the field first, and only then, behind a full barrier, is the relief looked for
    /// (<see cref="OutgoingBudget.IsRelieving"/>): either it is at work, and the credit goes back after all, or its
    /// walk finds the field, takes this lock and takes the credit back. And the caller lowers the connection's own
    /// counts only after this, so that bytes on their way out of the total still show as waiting.
    /// </remarks>
    /// <param name="budget">
    /// The server's total.
    /// </param>
    /// <param name="bytes">
    /// The bytes that waited and do so no more: taken off the queue to be written, dropped, or never added.
    /// </param>
    /// <param name="nothingWaits">
    /// Whether nothing waits for the connection once these bytes do not.
    /// </param>
    private void ReturnCredit(OutgoingBudget budget, int bytes, bool nothingWaits)
    {
        Debug.Assert(_sendLock.IsHeldByCurrentThread, "The caller holds the send path's lock.");
        int held = _creditBytes;
        long credit = (long)held + bytes;
        long returned = budget.GetCreditToReturn(credit, nothingWaits);
        if (held == 0 && returned != credit)
        {
            _creditBytes = (int)(credit - returned);
            Interlocked.MemoryBarrier();
            if (budget.IsRelieving)
            {
                returned = credit;
            }
        }

        budget.Release(returned);

        // What is kept is less than two chunks, whatever the two were together.
        _creditBytes = (int)(credit - returned);
    }

    /// <summary>
    /// Rents the queue of waiting deliveries for a delivery whose bytes were counted out of this connection's credit,
    /// and counts them no more should the pool throw (<see cref="ReturnCredit"/>); called in the hold of
    /// <see cref="DecideDelivery"/>, which rents only when no delivery waits.
    /// </summary>
    /// <param name="budget">
    /// The server's total.
    /// </param>
    /// <param name="charge">
    /// The delivery's bytes.
    /// </param>
    /// <returns>
    /// The queue, empty.
    /// </returns>
    /// <exception cref="Exception">
    /// The pool threw; nothing waits that did not, and the bytes are credit again, or out of the server's total when
    /// nothing else waits.
    /// </exception>
    private WaitingDeliveries RentWaitingOrRefund(OutgoingBudget budget, int charge)
    {
        try
        {
            return _server.Pools.Waiting.Get();
        }
        catch
        {
            ReturnCredit(budget, charge, nothingWaits: _outgoingBytes == _writingBytes);
            throw;
        }
    }

    /// <summary>
    /// Encodes and writes a delivery that <see cref="TakeDelivery"/> decided to write at once; called by the caller
    /// that took the send path for it, outside the lock.
    /// </summary>
    /// <param name="delivery">
    /// The delivery.
    /// </param>
    /// <param name="packetIdentifier">
    /// The packet identifier its exchange record took, at QoS 1 and 2; 0 at QoS 0.
    /// </param>
    /// <returns>
    /// <see cref="MqttSendResult.Taken"/> when the message was handed to the link, whatever followed;
    /// <see cref="MqttSendResult.NotOpen"/> when its encoding threw inside MqttWire, which ended the connection.
    /// </returns>
    private MqttSendResult WriteTakenDelivery(in PendingDelivery delivery, ushort packetIdentifier)
    {
        ReadOnlyMemory<byte> piece;
        byte[] buffer;
        try
        {
            piece = EncodeDelivery(delivery, packetIdentifier, dup: false, out buffer);
        }
        catch (Exception exception)
        {
            // A fault inside MqttWire, not the host's bug: the message was handed nowhere, and the encoding gave back
            // what it had rented. The host is told the connection is not open, which is now true; and so that "not
            // taken" means held nowhere, the delivery's record goes first: a session that the fault keeps would
            // otherwise park it and send the message again when its client comes back.
            if (packetIdentifier != 0)
            {
                DropUnsentRecord(packetIdentifier);
            }

            FaultSendPath(exception, unsent: null);
            return MqttSendResult.NotOpen;
        }

        // From here the message is with the link: a fault after it ends the connection, and the message was taken.
        _server.Metrics?.CountSentMessage();
        StartSending(piece, buffer, InlineWrites);
        return MqttSendResult.Taken;
    }

    /// <summary>
    /// Takes back the exchange record of a delivery whose PUBLISH was never handed to the link, by the holder of the
    /// send path that took it, before the fault ends the connection. Nothing was sent with the identifier, so no
    /// acknowledgement can come for it, and while the path is held nothing sends it again; once the record is gone,
    /// the session the fault keeps has nothing of the message to park. The records are still the connection's here:
    /// the end of a run moves them to the session only once the send path is idle (<see cref="TryEndRun"/> waits
    /// for it), and the holder gives the path up after this, in <see cref="FaultSendPath"/>.
    /// </summary>
    /// <param name="packetIdentifier">
    /// The identifier the record took, not 0.
    /// </param>
    private void DropUnsentRecord(ushort packetIdentifier)
    {
        lock (_sendLock)
        {
            if (_records is { } records && records.TryFindDelivery(packetIdentifier, out int index))
            {
                records.RemoveDeliveryAt(index);
            }
        }
    }

    /// <summary>
    /// Tells whether a message is too large to send to a client, from its lengths alone and from the packet it
    /// would really be: a topic, a payload and properties that are together over
    /// <see cref="MqttWireServerOptions.MaxOutgoingBytes"/>, which is what the message is charged while it is held
    /// (<see cref="GetCharge"/>), so it could never be taken; or a PUBLISH whose
    /// Remaining Length, measured from the real length of its topic, its packet identifier at QoS 1 and 2, its
    /// property length, its Message Expiry Interval when it has a lifetime and its other properties
    /// (<see cref="PublishCodec.MeasureRemainingLength"/>), is over the 268,435,455 that MQTT can
    /// carry; or whose whole packet, fixed header included, is over the Maximum Packet Size the client announced.
    /// Nothing is assumed about the topic: a short one leaves the payload all the room MQTT has. It reads no byte of
    /// the topic or the payload, costs the same whatever their lengths, and cannot overflow: the lengths are added
    /// in 64 bits and compared before anything is narrowed.
    /// </summary>
    /// <param name="topicLength">
    /// The topic's length in UTF-8 bytes.
    /// </param>
    /// <param name="payloadLength">
    /// The payload's length.
    /// </param>
    /// <param name="qos">
    /// The QoS to deliver with, 0, 1 or 2.
    /// </param>
    /// <param name="maxOutgoingBytes">
    /// The server's <see cref="MqttWireServerOptions.MaxOutgoingBytes"/>.
    /// </param>
    /// <param name="clientMaxPacketSize">
    /// The Maximum Packet Size the client announced; <see cref="int.MaxValue"/> when it announced none.
    /// </param>
    /// <param name="hasMessageExpiry">
    /// Whether the message has a lifetime, so that its PUBLISH carries the five bytes of a Message Expiry Interval.
    /// </param>
    /// <param name="propertiesLength">
    /// The length of the other properties its PUBLISH carries: the host's (<see cref="MqttMessageProperties.Length"/>)
    /// and, for a message that has one, its Subscription Identifier (<see cref="PendingDelivery.PropertyBytes"/>).
    /// They count against <paramref name="maxOutgoingBytes"/> with the topic and the payload.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the message can never be sent to this client; <see langword="false"/> when its
    /// PUBLISH can be encoded and the client accepts it.
    /// </returns>
    internal static bool IsTooLargeToSend(int topicLength, int payloadLength, MqttQoS qos, int maxOutgoingBytes,
        int clientMaxPacketSize, bool hasMessageExpiry = false, int propertiesLength = 0)
    {
        if ((long)topicLength + payloadLength + propertiesLength > maxOutgoingBytes)
        {
            return true;
        }

        long remainingLength = PublishCodec.MeasureRemainingLength(topicLength, qos, payloadLength,
            hasMessageExpiry, propertiesLength);
        if (remainingLength > VariableByteInteger.MaxValue)
        {
            return true;
        }

        // Within what MQTT carries, so it fits an int: the fixed header is the first byte and the length's own.
        return PacketHeader.GetLength((int)remainingLength) + remainingLength > clientMaxPacketSize;
    }

    /// <summary>
    /// Gets what a delivery is charged against <see cref="MqttWireServerOptions.MaxOutgoingBytes"/> for as long as
    /// the connection holds it: the UTF-8 bytes of its topic, the bytes of its payload and those of its properties,
    /// all of which a waiting delivery keeps alive, and the two to five bytes of its Subscription Identifier when it
    /// has one. A topic shared by several deliveries is charged for each of them. The one number is
    /// added when the delivery is taken, to be written now or to wait, and taken away when its write has ended
    /// (its last piece, for a large payload); a delivery dropped by the end of the connection goes with the count,
    /// which the Closing step clears. Called only for a delivery that is not too large to send
    /// (<see cref="IsTooLargeToSend"/>), so the sum is at most the limit and fits an <see cref="int"/>.
    /// </summary>
    /// <param name="delivery">
    /// The delivery.
    /// </param>
    /// <returns>
    /// The bytes charged.
    /// </returns>
    private static int GetCharge(in PendingDelivery delivery) => delivery.Charge;

    /// <summary>
    /// Counts a delivery taken off the queue as the one being written: it stays in this connection's count until its
    /// last piece has been written, and waits no more for the server's <see cref="MqttWireServer.OutgoingBudget"/>,
    /// which counts only what waits: its bytes become credit, or leave the total (<see cref="ReturnCredit"/>), before
    /// this connection's counts show them as no longer waiting, so that the server's relief, which reads those
    /// counts without the lock, never finds bytes gone from the queue that the total still counts. Called in the hold
    /// of the send path's lock that dequeues it, with no delivery counted as being written.
    /// </summary>
    /// <param name="delivery">
    /// The delivery.
    /// </param>
    private void CountAsWriting(in PendingDelivery delivery)
    {
        Debug.Assert(_sendLock.IsHeldByCurrentThread, "The caller holds the send path's lock.");
        Debug.Assert(_writingBytes == 0, "The write before this one has been counted out.");
        int charge = GetCharge(delivery);
        if (_server.OutgoingBudget is { } budget)
        {
            ReturnCredit(budget, charge, nothingWaits: _outgoingBytes == charge);
        }

        _writingBytes = charge;
    }

    /// <summary>
    /// Takes counted bytes away again, from this connection's count and, when the server has an
    /// <see cref="MqttWireServer.OutgoingBudget"/>, from what waits for it there (<see cref="ReturnCredit"/>). Called
    /// in the hold of the send path's lock of a connection that is not Closing: a Closing one left the server's total
    /// whole when it began to close. The bytes leave the server's total before they leave this connection's count:
    /// the server's relief reads the count without the lock, and must not find the bytes gone while the total still
    /// counts them.
    /// </summary>
    /// <param name="bytes">
    /// The bytes, at least 0.
    /// </param>
    private void UncountOutgoing(int bytes)
    {
        Debug.Assert(_sendLock.IsHeldByCurrentThread, "The caller holds the send path's lock.");
        int outgoing = _outgoingBytes - bytes;
        if (_server.OutgoingBudget is { } budget)
        {
            ReturnCredit(budget, bytes, nothingWaits: outgoing == _writingBytes);
        }

        _outgoingBytes = outgoing;
    }

    /// <summary>
    /// Copies an answer behind the control packets that wait and counts it, its bytes already counted in the
    /// server's total when the server has one; called in the hold of the send path's lock by
    /// <see cref="TryTakeOrAddAnswer"/>.
    /// </summary>
    /// <param name="buffer">
    /// The buffer the answer is encoded in.
    /// </param>
    /// <param name="size">
    /// The answer's size in bytes.
    /// </param>
    /// <param name="isPingResp">
    /// Whether the answer is a PINGRESP.
    /// </param>
    /// <param name="endsIncomingPublish">
    /// Whether the answer is the last one to a QoS 1 or 2 publish of the client.
    /// </param>
    /// <exception cref="Exception">
    /// The pool threw when the control buffer was rented or grown; nothing waits that did not, and the bytes are
    /// credit again.
    /// </exception>
    private void AddAnswer(byte[] buffer, int size, bool isPingResp, bool endsIncomingPublish)
    {
        Span<byte> room = _server.OutgoingBudget is { } budget
            ? ReserveOrRefund(budget, size)
            : _control.Reserve(_server.Pool, size);
        buffer.AsSpan(start: 0, size).CopyTo(room);
        _control.Commit(size, isPingResp, endsIncomingPublish);
        _outgoingBytes += size;
    }

    /// <summary>
    /// Reserves room for an answer in the control buffer, its bytes counted out of this connection's credit, and
    /// counts them no more should the pool throw (<see cref="ReturnCredit"/>); called in the hold of the send path's
    /// lock.
    /// </summary>
    /// <param name="budget">
    /// The server's total.
    /// </param>
    /// <param name="size">
    /// The answer's size in bytes.
    /// </param>
    /// <returns>
    /// The room, of <paramref name="size"/> bytes.
    /// </returns>
    /// <exception cref="Exception">
    /// The pool threw when the control buffer was rented or grown; nothing waits that did not, and the bytes are
    /// credit again, or out of the server's total when nothing else waits.
    /// </exception>
    private Span<byte> ReserveOrRefund(OutgoingBudget budget, int size)
    {
        try
        {
            return _control.Reserve(_server.Pool, size);
        }
        catch
        {
            ReturnCredit(budget, size, nothingWaits: _outgoingBytes == _writingBytes);
            throw;
        }
    }

    /// <summary>
    /// Gives the whole second, counted from the server's start, in which a timestamp of the server's clock lies:
    /// the unit a waiting delivery's lifetime is kept in (<see cref="PendingDelivery.ExpiresAtSecond"/>).
    /// </summary>
    /// <param name="timestamp">
    /// A timestamp of the server's clock, not earlier than the server's start.
    /// </param>
    /// <returns>
    /// The second, rounded down; the most a <see cref="uint"/> holds for a moment later than that.
    /// </returns>
    private uint GetSecond(long timestamp)
    {
        long second = (timestamp - _server.StartedAt) / _server.Time.TimestampFrequency;
        return second >= uint.MaxValue ? uint.MaxValue : (uint)second;
    }

    /// <summary>
    /// Gives the second in which a lifetime that starts now ends (<see cref="PendingDelivery.ExpiresAtSecond"/>).
    /// </summary>
    /// <param name="lifetime">
    /// The lifetime, more than zero; more than <see cref="Lifetimes.Longest"/> is taken as that.
    /// </param>
    /// <returns>
    /// The second, rounded down, and at least 1: 0 stands for a message that does not expire.
    /// </returns>
    private uint GetEndSecond(TimeSpan lifetime) => GetEndSecond(lifetime, _server.Time.GetTimestamp());

    /// <summary>
    /// Gives the second in which a lifetime that starts at a moment ends, for a caller that has read the clock
    /// already.
    /// </summary>
    /// <param name="lifetime">
    /// The lifetime, more than zero; more than <see cref="Lifetimes.Longest"/> is taken as that.
    /// </param>
    /// <param name="now">
    /// A timestamp of the server's clock, read now.
    /// </param>
    /// <returns>
    /// The second, rounded down, and at least 1: 0 stands for a message that does not expire.
    /// </returns>
    private uint GetEndSecond(TimeSpan lifetime, long now)
    {
        TimeSpan bounded = lifetime > Lifetimes.Longest ? Lifetimes.Longest : lifetime;
        long end = now + Lifetimes.ToTimestampLength(bounded, _server.Time.TimestampFrequency);
        return Math.Max(1u, GetSecond(end));
    }

    /// <summary>
    /// Tells whether a delivery's lifetime has ended at a moment, so that it is dropped instead of written. A
    /// delivery that does not expire costs no arithmetic.
    /// </summary>
    /// <param name="delivery">
    /// The delivery.
    /// </param>
    /// <param name="now">
    /// A timestamp of the server's clock.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the delivery has a lifetime and <paramref name="now"/> lies in the second it
    /// ends in, or later.
    /// </returns>
    private bool HasExpired(in PendingDelivery delivery, long now) =>
        delivery.ExpiresAtSecond != 0 && GetSecond(now) >= delivery.ExpiresAtSecond;

    /// <summary>
    /// Drops the waiting deliveries at the head of the queue whose lifetime has ended (MQTT-3.3.2-5), whether or not
    /// the client's window has room: such a delivery is not written, takes no packet identifier, and is counted no
    /// more. Called in the hold of the send path's lock. One further back is dropped when it has become the head.
    /// </summary>
    /// <param name="now">
    /// A timestamp of the server's clock.
    /// </param>
    /// <param name="emptied">
    /// The queue, when its last delivery was dropped, to go back to the pool once the lock is released; otherwise
    /// what it was.
    /// </param>
    /// <returns>
    /// The queue of the deliveries that still wait, whose first has not expired; <see langword="null"/> when none
    /// waits.
    /// </returns>
    private WaitingDeliveries? DropExpiredDeliveries(long now, ref WaitingDeliveries? emptied)
    {
        while (_waiting is { } waiting && HasExpired(waiting.Peek(), now))
        {
            UncountOutgoing(GetCharge(waiting.Peek()));
            waiting.Dequeue();
            if (waiting.Count == 0)
            {
                emptied = waiting;
                _waiting = null;
            }
        }

        return _waiting;
    }

    /// <summary>
    /// Sends an answer of the read path and returns at once (design 6.6). The answer is encoded into a rented buffer
    /// first, so that nothing can fail once the send path's state has changed. Then, in one hold of the lock: a
    /// connection that is no longer Active drops it, so that nothing follows a DISCONNECT; with no write in progress
    /// this caller takes the send path and writes the buffer; with one in progress the answer is copied behind the
    /// control packets that wait, which are written before any waiting delivery, except that a PINGRESP is not added
    /// to one that waits, and that an answer that would pass 1,024 waiting control packets, the 64 KiB one control
    /// buffer holds, or <see cref="MqttWireServerOptions.MaxOutgoingBytes"/> evicts the connection with 0x97, and one
    /// that would take the server's total past <see cref="MqttWireServerOptions.MaxTotalOutgoingBytes"/> waits for the
    /// server to make room (<see cref="MqttWireServer.TryMakeRoom"/>) and is added then, or dropped with this
    /// connection when it was the one evicted. Anything
    /// else that throws, the pool when the answer or the control buffer is rented, or the write path once the answer
    /// is with it, ends the connection as a fault (<see cref="FaultSendPath"/>); the caller then finds it Closing.
    /// </summary>
    /// <param name="answer">
    /// The answer.
    /// </param>
    /// <exception cref="ArgumentException">
    /// A field cannot be carried (a bug of this library); the buffer is returned and nothing changes.
    /// </exception>
    private void SendAnswer(in Answer answer)
    {
        ArrayPool<byte> pool = _server.Pool;
        int size = answer.GetSize();
        bool isPingResp = answer.Type == PacketType.PingResp;
        byte[]? buffer = null;
        bool write;
        bool evict;
        try
        {
            buffer = pool.Rent(size);
            answer.Write(buffer.AsSpan(start: 0, size));
            write = TryTakeOrAddAnswer(buffer, size, isPingResp, answer.EndsIncomingPublish, out evict,
                out bool full);
            if (full)
            {
                write = TakeOrAddAnswerWithRoomMade(buffer, size, isPingResp, answer.EndsIncomingPublish, out evict);
            }
        }
        catch (Exception exception)
        {
            // Nothing of the send path changed: the hold that takes the path cannot throw once it has, and one that
            // adds throws, if at all, when the control buffer rents, before it counts anything.
            if (buffer is not null)
            {
                pool.Return(buffer);
            }

            if (exception is ArgumentException)
            {
                // A bug of this library: it ends the run, which logs it as an error (event 21).
                throw;
            }

            EndFaulted(exception);
            return;
        }

        if (write)
        {
            StartSending(buffer.AsMemory(start: 0, size), buffer, InlineWrites);
            return;
        }

        pool.Return(buffer);
        if (evict)
        {
            BeginClose(CloseCause.OutgoingLimitPassed, MqttReasonCode.QuotaExceeded, reasonString: null);
        }
    }

    /// <summary>
    /// Takes the send path for an answer the server's total had no room for (<see cref="TryTakeOrAddAnswer"/> said
    /// so), or adds it behind the control packets that wait, outside the lock: asks the server to make room
    /// (<see cref="MqttWireServer.TryMakeRoom"/>), decides again in a new hold, and only then finishes the evictions
    /// that made the room (<see cref="PendingEvictions.Finish"/>), as <see cref="TryDecideWithRoomMade"/> does for a
    /// message and for the same reason; it asks again, with those evictions still unfinished, for as long as the
    /// total is short at the decision. When the relief evicted this connection the answer goes with it.
    /// </summary>
    /// <param name="buffer">
    /// The rented buffer that holds the encoded answer.
    /// </param>
    /// <param name="size">
    /// The answer's size in bytes.
    /// </param>
    /// <param name="isPingResp">
    /// Whether the answer is a PINGRESP.
    /// </param>
    /// <param name="endsIncomingPublish">
    /// Whether the answer is the last one to a QoS 1 or 2 publish of the client.
    /// </param>
    /// <param name="evict">
    /// Whether the answer would pass a limit of the connection's own, and the caller is to evict the connection.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the caller holds the send path and is to write the buffer;
    /// <see langword="false"/> when the answer was copied behind those that wait or dropped, this connection's
    /// eviction by the relief included, and the caller returns the buffer.
    /// </returns>
    /// <exception cref="Exception">
    /// The relief threw, or the pool when the control buffer rents; nothing of the send path changed, and the
    /// evictions begun before that are finished.
    /// </exception>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private bool TakeOrAddAnswerWithRoomMade(byte[] buffer, int size, bool isPingResp, bool endsIncomingPublish,
        out bool evict)
    {
        PendingEvictions evictions = default;
        try
        {
            bool write;
            bool full;
            do
            {
                // Outside the lock: the relief takes the lock of the connection it evicts, which may be this one.
                if (!_server.TryMakeRoom(this, size, deliveryQoS: null, ref evictions))
                {
                    evict = false;
                    return false;
                }

                write = TryTakeOrAddAnswer(buffer, size, isPingResp, endsIncomingPublish, out evict, out full);
            }
            while (full);

            return write;
        }
        finally
        {
            // Outside every lock, the answer decided on, and whatever was thrown.
            evictions.Finish();
        }
    }

    /// <summary>
    /// The one hold of the lock in which an encoded answer of the read path either takes the send path or is added
    /// behind the control packets that wait, as <see cref="SendAnswer"/> says.
    /// </summary>
    /// <param name="buffer">
    /// The rented buffer the answer is encoded in; it stays the caller's.
    /// </param>
    /// <param name="size">
    /// The answer's size in bytes.
    /// </param>
    /// <param name="isPingResp">
    /// Whether the answer is a PINGRESP.
    /// </param>
    /// <param name="endsIncomingPublish">
    /// Whether the answer is the last one to a QoS 1 or 2 publish of the client.
    /// </param>
    /// <param name="evict">
    /// <see langword="true"/> when the answer would pass a limit of what waits, so the connection is to be evicted.
    /// </param>
    /// <param name="full">
    /// <see langword="true"/> when the answer passed every limit of the connection but the server's total had no room
    /// for it: nothing changed, and the caller is to make room outside the lock and ask again.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the caller now holds the send path and is to write the buffer; otherwise
    /// <see langword="false"/>: the answer was copied behind what waits, dropped, or refused.
    /// </returns>
    /// <exception cref="Exception">
    /// The pool threw when the control buffer was rented or grown; nothing changed, and what was counted was taken
    /// back.
    /// </exception>
    private bool TryTakeOrAddAnswer(byte[] buffer, int size, bool isPingResp, bool endsIncomingPublish,
        out bool evict, out bool full)
    {
        bool write = false;
        evict = false;
        full = false;
        lock (_sendLock)
        {
            if (_state != ConnectionState.Active)
            {
                // Closing: a DISCONNECT, if one is written, is the last MQTT packet.
            }
            else if (!_writing)
            {
                _writing = true;
                write = true;
            }
            else if (isPingResp && _control.HasPingResp)
            {
                // One PINGRESP waits already; it answers this PINGREQ too.
            }
            else if (_control.PacketCount >= ServerLimits.MaxWaitingControlPackets
                     || _control.ByteCount + size > ServerLimits.MaxEncodingBufferBytes
                     || (long)_outgoingBytes + size > _server.Options.MaxOutgoingBytes)
            {
                evict = true;
            }
            else if (_server.OutgoingBudget is { } budget && !TryUseCredit(budget, size))
            {
                full = true;
            }
            else
            {
                AddAnswer(buffer, size, isPingResp, endsIncomingPublish);
            }
        }

        return write;
    }

    /// <summary>
    /// Writes a piece and whatever is to be written after it, for as long as the writes complete at once; called by
    /// whoever holds the send path, outside the lock. It is a loop, not a recursion: each write that has ended
    /// returns its buffer and takes the next piece in one hold of the lock (<see cref="TryTakeNextPiece"/>). A write
    /// that does not complete at once is handed to <see cref="CompleteWrite"/>, which has it carried on when it has
    /// ended, and this returns: nobody waits for the link. It never throws: a fault while it holds the send path ends
    /// the connection (<see cref="FaultSendPath"/>).
    /// </summary>
    /// <param name="piece">
    /// The bytes to write as one WebSocket message.
    /// </param>
    /// <param name="buffer">
    /// The rented buffer the piece lies in, returned when the write has ended; <see langword="null"/> for a piece
    /// of the host's memory, which is never returned to a pool.
    /// </param>
    /// <param name="inlineWrites">
    /// How many packets whose writes complete at once this thread still writes before it hands the send path to the
    /// thread pool; the pieces of one PUBLISH count once, when its last piece has been written.
    /// </param>
    private void StartSending(ReadOnlyMemory<byte> piece, byte[]? buffer, int inlineWrites)
    {
        try
        {
            IMqttLink link = RunningLink;
            while (true)
            {
                // Every piece of every packet is handed to the link here and nowhere else (the design of metrics, 7.1).
                _server.Metrics?.CountSentBytes(piece.Length);
                ValueTask write = StartWrite(link, piece);
                if (!write.IsCompleted)
                {
                    // Stamped only for a write that stays with the link: one that completed at once needs no
                    // deadline. The stamp is cleared by whatever ends the write, all of which starts after this
                    // line. It is left set only when the write's continuation could not be registered: the
                    // connection is then Closing, where the sweep no longer reads it.
                    Volatile.Write(ref _writeStartedAt, _server.Time.GetTimestamp());
                    CompleteWrite(write, buffer, inlineWrites);
                    return;
                }

                bool failed = !HasSucceeded(write);
                if (_remainingPayload.IsEmpty)
                {
                    // A packet has been written whole: one PUBLISH counts once, whatever its pieces.
                    inlineWrites--;
                }

                if (!TryTakeNextPiece(buffer, failed, inlineWrites, out piece, out buffer))
                {
                    return;
                }
            }
        }
        catch (Exception exception)
        {
            // Every buffer of this loop is with the link or was taken back by the code that saw its write end, and
            // the encoding of a delivery gives back its own: the holder has nothing of its own left to return.
            FaultSendPath(exception, unsent: null);
        }
    }

    /// <summary>
    /// Carries the send path on after a write, or nothing, has ended: returns the buffer, takes the next piece and
    /// writes it. Called by whoever holds the send path, outside the lock: the completion of a write or of a close,
    /// the thread pool after a hand-over, a removal of a delivery record that wakes the deliveries waiting for the
    /// window, and a holder that has nothing of its own to write (a close without a packet, a CONNACK that is not to
    /// be written). It never throws: a fault while it holds the send path ends the connection
    /// (<see cref="FaultSendPath"/>), so that nothing is left in a task that nobody observes.
    /// </summary>
    /// <param name="returned">
    /// The rented buffer of the write that has ended, or <see langword="null"/>.
    /// </param>
    /// <param name="failed">
    /// Whether that write failed.
    /// </param>
    /// <param name="inlineWrites">
    /// How many packets whose writes complete at once this thread writes before it hands the send path to the thread
    /// pool.
    /// </param>
    private void ContinueSending(byte[]? returned, bool failed, int inlineWrites)
    {
        try
        {
            if (TryTakeNextPiece(returned, failed, inlineWrites, out ReadOnlyMemory<byte> piece, out byte[]? buffer))
            {
                StartSending(piece, buffer, inlineWrites);
            }
        }
        catch (Exception exception)
        {
            // As in StartSending: the buffer of the write that ended was taken back first, and nothing else is held.
            FaultSendPath(exception, unsent: null);
        }
    }

    /// <summary>
    /// Ends a write and finds the next piece; called by whoever holds the send path, outside the lock. In order: the
    /// buffer of the write that has ended goes back to the pool, here and nowhere else (design 6.8 rule 4); a failed
    /// write begins the close with <see cref="MqttCloseReason.ConnectionLost"/> and aborts the link; then
    /// <see cref="TakeNextStep"/> decides, in one hold of the lock, what is next, and a caller that has used up its
    /// writes and finds something left hands the send path to the thread pool. A delivery is encoded here; the
    /// WebSocket close of a Closing connection is handed to the link here, and awaited elsewhere when it does not
    /// complete at once.
    /// </summary>
    /// <param name="returned">
    /// The rented buffer of the write that has ended, or <see langword="null"/>.
    /// </param>
    /// <param name="failed">
    /// Whether that write failed.
    /// </param>
    /// <param name="inlineWrites">
    /// How many packets this thread still writes; at 0 or below, the send path is handed to the thread pool when
    /// something is left to write, and given up when nothing is.
    /// </param>
    /// <param name="piece">
    /// The next piece to write when the result is <see langword="true"/>.
    /// </param>
    /// <param name="buffer">
    /// The rented buffer the piece lies in, or <see langword="null"/> for a piece of the host's memory.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the caller still holds the send path and is to write <paramref name="piece"/>;
    /// <see langword="false"/> when it no longer does: the path is idle, or its next step is another's (the thread
    /// pool's, or the completion of a pending close).
    /// </returns>
    private bool TryTakeNextPiece(byte[]? returned, bool failed, int inlineWrites, out ReadOnlyMemory<byte> piece,
        out byte[]? buffer)
    {
        IMqttLink link = RunningLink;
        if (returned is not null)
        {
            _server.Pool.Return(returned);
        }

        if (failed)
        {
            // The close finds the send path taken, by this caller, and aborts; when the connection was closing
            // already, nothing has aborted the link yet, so that a failed link ends now and not at the close deadline.
            BeginClose(CloseCause.ConnectionLost, MqttReasonCode.Success, reasonString: null);
            AbortLink();
        }

        while (true)
        {
            SendStep step = TakeNextStep(failed, handOver: inlineWrites <= 0, out PendingDelivery delivery,
                out ushort packetIdentifier, out piece, out buffer, out WebSocketCloseStatus closeStatus);
            switch (step)
            {
                case SendStep.Idle:
                    return false;

                case SendStep.Write:
                    return true;

                case SendStep.Deliver:
                case SendStep.Resend:
                    piece = EncodeDelivery(delivery, packetIdentifier, dup: step == SendStep.Resend,
                        out byte[] encoded);
                    buffer = encoded;

                    // Its first piece is handed to the link next, by the caller; its other pieces count no more.
                    _server.Metrics?.CountSentMessage();
                    return true;

                case SendStep.Release:
                    piece = EncodePubRel(packetIdentifier, out byte[] release);
                    buffer = release;
                    return true;

                case SendStep.HandOver:
                    // The send path stays taken across the hand-over, so nobody else writes and nothing is lost:
                    // whatever is added meanwhile waits for the thread pool's hold, which takes the next thing itself.
                    ThreadPool.UnsafeQueueUserWorkItem(
                        static connection => connection.ContinueSending(returned: null, failed: false, int.MaxValue),
                        this, preferLocal: false);
                    return false;

                default:
                    if (!TryCloseLink(link, closeStatus))
                    {
                        return false;
                    }

                    // The next hold finds the close handed over and gives the send path up.
                    break;
            }
        }
    }

    /// <summary>
    /// Hands the WebSocket close of a Closing connection to the link; called by whoever holds the send path, outside
    /// the lock. A close that does not complete at once is awaited by <see cref="CompleteCloseAsync"/>, which then
    /// gives the send path up. One that fails aborts the link, so that the connection ends now and not at the close
    /// deadline.
    /// </summary>
    /// <param name="link">
    /// The link.
    /// </param>
    /// <param name="status">
    /// The WebSocket status the peer sees.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the close has ended and the caller still holds the send path;
    /// <see langword="false"/> when the close is pending and its completion holds the send path now.
    /// </returns>
    private bool TryCloseLink(IMqttLink link, WebSocketCloseStatus status)
    {
        ValueTask close = StartClose(link, status);
        if (!close.IsCompleted)
        {
            _ = CompleteCloseAsync(close);
            return false;
        }

        if (!HasSucceeded(close))
        {
            AbortLink();
        }

        return true;
    }

    /// <summary>
    /// The one hold of the lock in which whoever holds the send path either takes the next thing to do or gives the
    /// path up (design 6.6): there is no moment at which it has found nothing and <see cref="_writing"/> is still
    /// set. A connection that is Closing drops what waits, is handed its WebSocket close when it has one to send and
    /// the last write did not fail, and otherwise goes idle (<see cref="TakeClosingStep"/>). One that is not takes,
    /// in this order: the next piece of the payload being written, the waiting control packets as one piece, the
    /// first waiting delivery when it has room in the client's window; with none of them, it goes idle
    /// (<see cref="TakeOpenStep"/>), with deliveries still waiting when the first has no room. What was dropped goes
    /// back once the lock is released: the queue of deliveries to the server's pool, the control buffer to the buffer
    /// pool, the exchange records to theirs; and whoever waits for the send path to be idle is told then. This is the
    /// one place where the end of a connection drops what it holds on the way out, the exchange records included:
    /// nothing is added to a Closing connection, so what is taken here is taken once, and a call after the path was
    /// given up in Closing finds nothing and changes nothing. Should giving those back throw once the path has been
    /// given up, the fault ends the connection (<see cref="EndFaulted"/>) without touching the path again, which may
    /// be another's by then; whoever waits for it to be idle is told all the same.
    /// </summary>
    /// <param name="failed">
    /// Whether the write that has just ended failed, so that no WebSocket close is attempted.
    /// </param>
    /// <param name="handOver">
    /// Whether the caller has made its writes on its thread: a connection that is not Closing and has something left
    /// to write then takes nothing and answers <see cref="SendStep.HandOver"/>.
    /// </param>
    /// <param name="delivery">
    /// The delivery taken when the result is <see cref="SendStep.Deliver"/>.
    /// </param>
    /// <param name="packetIdentifier">
    /// The packet identifier the delivery's exchange record took when the result is <see cref="SendStep.Deliver"/>
    /// and its QoS is 1 or 2; otherwise 0.
    /// </param>
    /// <param name="piece">
    /// The piece to write when the result is <see cref="SendStep.Write"/>.
    /// </param>
    /// <param name="buffer">
    /// The rented buffer <paramref name="piece"/> lies in, which now belongs to its write; <see langword="null"/>
    /// for a piece of the host's memory.
    /// </param>
    /// <param name="closeStatus">
    /// The WebSocket status to close with when the result is <see cref="SendStep.Close"/>.
    /// </param>
    /// <returns>
    /// What the caller does next; <see cref="SendStep.Idle"/> when it no longer holds the send path.
    /// </returns>
    private SendStep TakeNextStep(bool failed, bool handOver, out PendingDelivery delivery,
        out ushort packetIdentifier, out ReadOnlyMemory<byte> piece, out byte[]? buffer,
        out WebSocketCloseStatus closeStatus)
    {
        delivery = default;
        packetIdentifier = 0;
        piece = default;
        buffer = null;
        closeStatus = default;
        ControlBuffer dropped = default;
        ExchangeRecords? records = null;
        TaskCompletionSource? idle = null;
        SendStep step;

        // Read before the hold, for the record of a delivery taken in it: the clock is not called under the lock. A
        // Closing connection takes no record and stays Closing, so it does not call the clock at all, and its step
        // (the one the fault path takes) cannot throw.
        long now = _state >= ConnectionState.Closing ? 0 : _server.Time.GetTimestamp();
        WaitingDeliveries? emptied;
        lock (_sendLock)
        {
            if (_state >= ConnectionState.Closing)
            {
                // Read under the lock, under which every move to Closing is made: nothing is added after this. A
                // session's link keeps its waiting deliveries and its records for the end of its run, which parks
                // them in the session or, when the session ends with it, drops them (EndSessionRun).
                emptied = null;
                if (_session is null)
                {
                    emptied = _waiting;
                    _waiting = null;
                    records = _records;
                    Volatile.Write(ref _records, value: null);
                }

                dropped = _control;
                _control = default;
                step = TakeClosingStep(failed, out closeStatus, out idle);
            }
            else
            {
                step = TakeOpenStep(now, handOver, out delivery, out packetIdentifier, out piece, out buffer,
                    out emptied);
                if (step == SendStep.Idle)
                {
                    // Whoever waits for the give-up is told by the hold that made it, as in Closing.
                    idle = _sendIdle;
                    _sendIdle = null;
                }
            }
        }

        ReleaseDropped(step, emptied, records, dropped, idle);
        return step;
    }

    /// <summary>
    /// The step of a Closing connection, whose waiting deliveries and control packets the caller has taken away;
    /// called in the hold of <see cref="TakeNextStep"/>. Nothing is counted any more. The call that began the close
    /// is handed its WebSocket close once, unless the last write failed; in every other case the send path is given
    /// up, for good: nothing takes it again in Closing.
    /// </summary>
    /// <param name="failed">
    /// Whether the write that has just ended failed.
    /// </param>
    /// <param name="closeStatus">
    /// The WebSocket status to close with when the result is <see cref="SendStep.Close"/>.
    /// </param>
    /// <param name="idle">
    /// What the end of the run waits on, to be completed once the lock is released, when the result is
    /// <see cref="SendStep.Idle"/> and it waits; otherwise <see langword="null"/>.
    /// </param>
    /// <returns>
    /// <see cref="SendStep.Close"/> or <see cref="SendStep.Idle"/>.
    /// </returns>
    private SendStep TakeClosingStep(bool failed, out WebSocketCloseStatus closeStatus, out TaskCompletionSource? idle)
    {
        Debug.Assert(_sendLock.IsHeldByCurrentThread, "The caller holds the send path's lock.");
        closeStatus = (WebSocketCloseStatus)_closeStatus;
        idle = null;
        _remainingPayload = default;
        _writingBytes = 0;
        _outgoingBytes = 0;
        _closeStatus = 0;
        if (closeStatus != default && !failed)
        {
            return SendStep.Close;
        }

        _writing = false;
        idle = _sendIdle;
        _sendIdle = null;
        return SendStep.Idle;
    }

    /// <summary>
    /// The step of a connection that is not Closing; called in the hold of <see cref="TakeNextStep"/>. In this
    /// order: the next piece of the large payload being written, of at most
    /// <see cref="ServerLimits.MaxEncodingBufferBytes"/>, because the pieces of one PUBLISH follow each other; then,
    /// the delivery in progress being written whole and no longer counted (its topic and its payload leave the
    /// count together, with its last piece), the waiting control packets, all of them
    /// as one piece, which so never wait behind a delivery; then the first waiting delivery when it has room in the
    /// client's window, taking its packet identifier and record in this hold, its queue going back to the pool when it
    /// was the last; and with none of them the send path is given up. A waiting delivery whose lifetime has ended is
    /// dropped before that, when it is the first (<see cref="DropExpiredDeliveries"/>). When the first waiting delivery has no room,
    /// the path is given up with the deliveries still waiting, every one of them behind it whatever its QoS: this is
    /// the one case in which deliveries wait while nothing is being written, and the removal of a delivery record by
    /// the read path, which frees a place, takes the send path again (<see cref="EndDeliveryAt"/>). A caller that has
    /// made its writes looks all the same, and takes nothing: with something to write it is told to hand the path
    /// over, still taken; with nothing, the path is given up here, so the thread pool is never woken for nothing.
    /// </summary>
    /// <param name="now">
    /// The time, a timestamp of the server's clock, for the record of a delivery taken.
    /// </param>
    /// <param name="handOver">
    /// Whether the caller has made its writes on its thread, so that it hands over instead of taking.
    /// </param>
    /// <param name="delivery">
    /// The delivery taken when the result is <see cref="SendStep.Deliver"/>.
    /// </param>
    /// <param name="packetIdentifier">
    /// The packet identifier of the delivery taken, at QoS 1 and 2; otherwise 0.
    /// </param>
    /// <param name="piece">
    /// The piece to write when the result is <see cref="SendStep.Write"/>.
    /// </param>
    /// <param name="buffer">
    /// The rented buffer <paramref name="piece"/> lies in; <see langword="null"/> for a piece of the host's memory.
    /// </param>
    /// <param name="emptied">
    /// The queue of waiting deliveries when its last delivery was taken, to go back to the pool once the lock is
    /// released; otherwise <see langword="null"/>.
    /// </param>
    /// <returns>
    /// <see cref="SendStep.Write"/>, <see cref="SendStep.Deliver"/>, <see cref="SendStep.HandOver"/> or
    /// <see cref="SendStep.Idle"/>.
    /// </returns>
    private SendStep TakeOpenStep(long now, bool handOver, out PendingDelivery delivery, out ushort packetIdentifier,
        out ReadOnlyMemory<byte> piece, out byte[]? buffer, out WaitingDeliveries? emptied)
    {
        Debug.Assert(_sendLock.IsHeldByCurrentThread, "The caller holds the send path's lock.");
        delivery = default;
        packetIdentifier = 0;
        piece = default;
        buffer = null;
        emptied = null;
        if (!_remainingPayload.IsEmpty)
        {
            return handOver ? SendStep.HandOver : TakeRemainingPiece(out piece);
        }

        // Done in a hold that hands over too: the next hold then finds nothing more to take away.
        _outgoingBytes -= _writingBytes;
        _writingBytes = 0;
        if (_control.PacketCount > 0)
        {
            if (handOver)
            {
                return SendStep.HandOver;
            }

            buffer = _control.Detach(out int length);
            UncountOutgoing(length);
            piece = buffer.AsMemory(start: 0, length);
            return SendStep.Write;
        }

        // A resumed session's deliveries in flight go again before anything that waits, PUBRELs first (the design of
        // sessions, 4.2); while one still has to go, nothing that waits is taken.
        if (HasResendPending)
        {
            return TakeResendStep(now, handOver, out delivery, out packetIdentifier);
        }

        if (DropExpiredDeliveries(now, ref emptied) is not { } waiting || !HasWindowRoom(waiting.Peek().QoS))
        {
            _writing = false;
            return SendStep.Idle;
        }

        if (handOver)
        {
            return SendStep.HandOver;
        }

        // The record first: should its pool throw, the delivery still waits, for the fault path to drop.
        delivery = waiting.Peek();
        packetIdentifier = TakeDeliveryRecord(delivery, now);
        waiting.Dequeue();
        CountAsWriting(delivery);
        if (waiting.Count == 0)
        {
            emptied = waiting;
            _waiting = null;
        }

        return SendStep.Deliver;
    }

    /// <summary>
    /// Takes the next piece of a large payload whose PUBLISH is being written in pieces; called in the hold of
    /// <see cref="TakeOpenStep"/>. With the last piece taken, the reference to the host's memory goes too (design
    /// 6.8 rule 2).
    /// </summary>
    /// <param name="piece">
    /// The piece, of the host's memory.
    /// </param>
    /// <returns>
    /// <see cref="SendStep.Write"/>, always.
    /// </returns>
    private SendStep TakeRemainingPiece(out ReadOnlyMemory<byte> piece)
    {
        Debug.Assert(_sendLock.IsHeldByCurrentThread, "The caller holds the send path's lock.");
        int length = Math.Min(_remainingPayload.Length, ServerLimits.MaxEncodingBufferBytes);
        piece = _remainingPayload[..length];
        _remainingPayload = length == _remainingPayload.Length ? default : _remainingPayload[length..];
        return SendStep.Write;
    }

    /// <summary>
    /// Has the send path carried on when a write that did not complete at once has ended: the buffer goes back, the
    /// next piece is written, and a write that failed begins the close with
    /// <see cref="MqttCloseReason.ConnectionLost"/>. Only what this sets up ends such a write and returns its buffer,
    /// once the write has ended (design 6.8). It allocates nothing in the steady state: the write is awaited by an
    /// object from the server's pool (<see cref="PendingWrite"/>), taken only now that a write is in fact pending and
    /// given back as soon as that write has ended, not by an async method, which would allocate its state and a task
    /// for every pending write, every piece of a large PUBLISH included. The send path is then carried on by
    /// <see cref="EndPendingWrite"/>, on the thread that completes the write, for as long as the writes that follow
    /// complete at once.
    /// </summary>
    /// <remarks>
    /// A write that has completed by the time this looks at it is not awaited at all and takes nothing from the pool:
    /// it is ended here, on the stack of the caller that started it, and then counts as one more of that caller's
    /// writes, so that such calls cannot nest deeper than <see cref="InlineWrites"/> before the send path is handed
    /// to the thread pool. Here every write counts, a piece of a PUBLISH too, because what is bounded is the depth of
    /// the stack. Should the pool throw, the write is already with the link and its buffer cannot be returned yet:
    /// that one write is awaited by <see cref="CompleteWriteAsync"/> instead, which allocates and returns the buffer
    /// once, after the write, all the same. Should the write refuse the registration of its continuation (a fault of
    /// the link), the exception goes to the caller, which holds the send path and ends the connection as a fault
    /// (<see cref="FaultSendPath"/>): the path is given up, so the run can end, and the write's buffer, which may
    /// still be in use, is not returned by anyone but that write's own completion, if it ever comes (design 6.8,
    /// rule 4). The pooled object then stays armed for that completion and does not go back to the pool before it.
    /// </remarks>
    /// <param name="write">
    /// The write in progress.
    /// </param>
    /// <param name="buffer">
    /// The rented buffer the write was given, or <see langword="null"/> for a piece of the host's memory.
    /// </param>
    /// <param name="inlineWrites">
    /// How many writes that complete at once the caller that started the write still makes on its thread.
    /// </param>
    /// <exception cref="Exception">
    /// The write refused the registration, or the fall-back could not be started either (out of memory); the caller,
    /// which holds the send path, ends the connection as a fault.
    /// </exception>
    private void CompleteWrite(ValueTask write, byte[]? buffer, int inlineWrites)
    {
        if (write.IsCompleted)
        {
            bool failed = !HasSucceeded(write);
            Volatile.Write(ref _writeStartedAt, value: 0);
            ContinueSending(buffer, failed, Math.Min(inlineWrites, InlineWrites) - 1);
            return;
        }

        PendingWrite completion;
        try
        {
            completion = _server.Pools.PendingWrites.Get();
        }
        catch (Exception)
        {
            _ = CompleteWriteAsync(write, buffer, inlineWrites);
            return;
        }

        completion.Await(this, write, buffer, inlineWrites);
    }

    /// <summary>
    /// Ends a write that an object of the server's pool waited for; called by that object's continuation, once, when
    /// the write has ended, with the object already cleared. In this order: the object goes back to the pool, before
    /// anything else is written, so that the next pending write of this drain reuses it; the stamp of the write
    /// deadline is cleared; and the send path is carried on (<see cref="ContinueSending"/>), which returns the
    /// write's buffer and begins the close when the write failed. It runs on the thread that completed the write and
    /// throws nothing there: a pool that refuses the object ends the connection as a fault
    /// (<see cref="EndFaulted"/>), with the send path carried on all the same, and whatever else throws is caught by
    /// <see cref="ContinueSending"/>.
    /// </summary>
    /// <param name="completion">
    /// The object that waited, cleared.
    /// </param>
    /// <param name="buffer">
    /// The rented buffer the write was given, or <see langword="null"/> for a piece of the host's memory.
    /// </param>
    /// <param name="failed">
    /// Whether the write failed.
    /// </param>
    /// <param name="insideTheRegistration">
    /// Whether the write completed while its continuation was being registered and the continuation is running
    /// inside that registration, on the stack of the caller that started the write: it then counts as one more of
    /// that caller's writes, as a write does that had completed by the time <see cref="CompleteWrite"/> looked.
    /// </param>
    /// <param name="inlineWrites">
    /// How many writes that complete at once the caller that started the write still made on its thread; used only
    /// with <paramref name="insideTheRegistration"/>.
    /// </param>
    internal void EndPendingWrite(PendingWrite completion, byte[]? buffer, bool failed, bool insideTheRegistration,
        int inlineWrites)
    {
        try
        {
            _server.Pools.PendingWrites.Return(completion);
        }
        catch (Exception exception)
        {
            // The object is left to the garbage collector. This thread holds the send path, so the close finds it
            // taken and aborts the link; the step below then gives the path up and drops what waits.
            EndFaulted(exception);
        }

        Volatile.Write(ref _writeStartedAt, value: 0);
        ContinueSending(buffer, failed,
            insideTheRegistration ? Math.Min(inlineWrites, InlineWrites) - 1 : int.MaxValue);
    }

    /// <summary>
    /// Awaits a write that did not complete at once, then carries the send path on, as <see cref="EndPendingWrite"/>
    /// does: the fall-back of <see cref="CompleteWrite"/> for the one write whose pooled object could not be had. It
    /// allocates its state and a task, which is why it is not the usual way. A fault in what follows the write is
    /// caught by <see cref="ContinueSending"/>, so the task never fails and nothing is left unobserved.
    /// </summary>
    /// <param name="write">
    /// The write in progress.
    /// </param>
    /// <param name="buffer">
    /// The rented buffer the write was given, or <see langword="null"/> for a piece of the host's memory.
    /// </param>
    /// <param name="inlineWrites">
    /// How many writes that complete at once the caller that started the write still makes on its thread.
    /// </param>
    /// <returns>
    /// A task that completes when the send path has been carried on; it never fails.
    /// </returns>
    private async Task CompleteWriteAsync(ValueTask write, byte[]? buffer, int inlineWrites)
    {
        int writesLeft = write.IsCompleted ? Math.Min(inlineWrites, InlineWrites) - 1 : int.MaxValue;
        bool failed = false;
        try
        {
            await write.ConfigureAwait(false);
        }
        catch (Exception)
        {
            failed = true;
        }

        Volatile.Write(ref _writeStartedAt, value: 0);
        ContinueSending(buffer, failed, writesLeft);
    }

    /// <summary>
    /// Awaits a WebSocket close that did not complete at once, then gives the send path up. A close that failed
    /// aborts the link, so that the connection ends now and not at the close deadline. It is an async method, which
    /// allocates its state and a task, deliberately: a connection closes once, at its end, so this is not a path that
    /// steady traffic takes, unlike a pending write (<see cref="CompleteWrite"/>).
    /// </summary>
    /// <param name="close">
    /// The close in progress.
    /// </param>
    /// <returns>
    /// A task that completes when the send path is idle; it never fails.
    /// </returns>
    private async Task CompleteCloseAsync(ValueTask close)
    {
        try
        {
            await close.ConfigureAwait(false);
        }
        catch (Exception)
        {
            AbortLink();
        }

        ContinueSending(returned: null, failed: false, int.MaxValue);
    }

    /// <summary>
    /// Hands a piece to the link. A link that throws instead of returning a failed task is treated the same way.
    /// </summary>
    /// <param name="link">
    /// The link.
    /// </param>
    /// <param name="piece">
    /// The bytes to write as one WebSocket message.
    /// </param>
    /// <returns>
    /// The write; it may have completed, with success or with an error.
    /// </returns>
    private static ValueTask StartWrite(IMqttLink link, ReadOnlyMemory<byte> piece)
    {
        try
        {
            return link.WriteAsync(piece, CancellationToken.None);
        }
        catch (Exception exception)
        {
            return ValueTask.FromException(exception);
        }
    }

    /// <summary>
    /// Hands the WebSocket close to the link. A link that throws instead of returning a failed task is treated the
    /// same way.
    /// </summary>
    /// <param name="link">
    /// The link.
    /// </param>
    /// <param name="status">
    /// The WebSocket status the peer sees.
    /// </param>
    /// <returns>
    /// The close; it may have completed, with success or with an error.
    /// </returns>
    private static ValueTask StartClose(IMqttLink link, WebSocketCloseStatus status)
    {
        try
        {
            return link.CloseAsync(status, CancellationToken.None);
        }
        catch (Exception exception)
        {
            return ValueTask.FromException(exception);
        }
    }

    /// <summary>
    /// Takes the outcome of an operation of the link that has completed, which also lets the link reuse what backs
    /// the task.
    /// </summary>
    /// <param name="completed">
    /// The operation, which has completed.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when it succeeded; <see langword="false"/> when it failed or was cancelled.
    /// </returns>
    private static bool HasSucceeded(ValueTask completed)
    {
        if (completed.IsCompletedSuccessfully)
        {
            completed.GetAwaiter().GetResult();
            return true;
        }

        // Takes the failure out of the operation, so that it is observed here and reported nowhere else.
        _ = completed.AsTask().Exception;
        return false;
    }
}
