using System.Diagnostics;
using MqttWire.Client;
using MqttWire.Codec;

namespace MqttWire;

/// <content>
/// Publishing: <see cref="PublishAsync"/> and <see cref="TryPublish"/>, and the PUBACK, PUBREC and PUBCOMP that end
/// their exchanges.
/// </content>
public sealed partial class MqttWireClient
{
    /// <summary>
    /// The size of a PUBLISH's packet identifier, present at QoS 1 and 2.
    /// </summary>
    private const int PacketIdentifierBytes = 2;

    /// <summary>
    /// The size of an empty property block: its one-byte length, 0.
    /// </summary>
    private const int NoPropertiesBytes = 1;

    /// <summary>
    /// The lowest reason code that reports a failure.
    /// </summary>
    private const byte FirstFailureCode = 0x80;

    /// <summary>
    /// Publishes a message. The topic and payload are checked and encoded before this returns, so the caller may
    /// reuse the payload at once, and the message goes out after every message of an earlier call.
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
    /// The outcome, which never throws. At QoS 0 it is <see cref="MqttRequestStatus.Completed"/> with success at
    /// once, when the message is handed to the send path. At QoS 1 it completes on the server's PUBACK, with its
    /// reason code; at QoS 2 on the PUBCOMP, or on a PUBREC with a reason code of 0x80 or more, with that code. A
    /// code of 0x80 or more means the server refused the message (<see cref="MqttRequestResult.IsSuccess"/> is
    /// <see langword="false"/>). It fails at once and nothing is sent with
    /// <see cref="MqttRequestStatus.NotConnected"/>, <see cref="MqttRequestStatus.QoSNotSupported"/> (above the
    /// server's Maximum QoS), <see cref="MqttRequestStatus.PacketTooLarge"/> (over the server's Maximum Packet
    /// Size), <see cref="MqttRequestStatus.ReceiveMaximumReached"/> (as many QoS 1 and 2 publishes in flight as the
    /// server's Receive Maximum allows, and never more than 1,024), <see cref="MqttRequestStatus.SendQueueFull"/>
    /// (1 MiB of publishes already waiting to be written, while the link is slower than the caller) or
    /// <see cref="MqttRequestStatus.NoFreePacketIdentifier"/>. A QoS 1 or 2 publish still in flight when the
    /// connection ends completes with <see cref="MqttRequestStatus.ConnectionLost"/>: the server may or may not
    /// have it, and it is not sent again. The task must be awaited at most once; a caller that does not care about
    /// the acknowledgement need not await it, and is better served by <see cref="TryPublish"/>.
    /// </returns>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="topic"/> is <see langword="null"/>.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// <paramref name="topic"/> is empty, holds <c>+</c>, <c>#</c> or U+0000, has an unpaired surrogate, or is over
    /// 65,535 UTF-8 bytes. Nothing is sent and no packet identifier is used.
    /// </exception>
    /// <exception cref="ArgumentOutOfRangeException">
    /// <paramref name="qos"/> is above 2. Nothing is sent and no packet identifier is used.
    /// </exception>
    /// <remarks>
    /// A QoS 0 publish allocates nothing in the steady state, also when it waits behind another write or its write
    /// does not complete at once (always in the browser). A QoS 1 or 2 publish takes a pooled completion, which goes
    /// back to the pool only when its result is read: a publish whose task is dropped therefore leaves its completion
    /// to the garbage collector, one object per publish. <see cref="TryPublish"/> keeps none.
    /// </remarks>
    public ValueTask<MqttRequestResult> PublishAsync(string topic, ReadOnlyMemory<byte> payload, MqttQoS qos)
    {
        MqttRequestStatus status = Publish(topic, payload.Span, qos, reportsEnd: true, out RequestCompletion? completion);
        if (completion is not null)
        {
            // Completed by the acknowledgement, or by the end of the connection.
            return completion.Task;
        }

        // QoS 0 ends when the message is handed over.
        return status == MqttRequestStatus.Completed
            ? new ValueTask<MqttRequestResult>(new MqttRequestResult(MqttRequestStatus.Completed, MqttReasonCode.Success))
            : FailPublish(status);
    }

    /// <summary>
    /// Publishes a message and reports only what is known at once: whether it was taken. Nothing is kept for the
    /// caller, so the server's acknowledgement of a QoS 1 or 2 message, or the end of the connection, ends the
    /// exchange without anyone being told. The topic and payload are checked and encoded before this returns, so the
    /// caller may reuse the payload at once, and the message goes out after every message of an earlier call, of
    /// this method or of <see cref="PublishAsync"/>.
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
    /// Why nothing was sent, when the result is <see langword="false"/>:
    /// <see cref="MqttRequestStatus.NotConnected"/>, <see cref="MqttRequestStatus.QoSNotSupported"/> (above the
    /// server's Maximum QoS), <see cref="MqttRequestStatus.PacketTooLarge"/> (over the server's Maximum Packet
    /// Size), <see cref="MqttRequestStatus.ReceiveMaximumReached"/> (as many QoS 1 and 2 publishes in flight as the
    /// server's Receive Maximum allows, and never more than 1,024), <see cref="MqttRequestStatus.SendQueueFull"/>
    /// (1 MiB of publishes already waiting to be written, while the link is slower than the caller) or
    /// <see cref="MqttRequestStatus.NoFreePacketIdentifier"/>. It is <see cref="MqttRequestStatus.NotConnected"/>
    /// too when the connection ends while the call runs, before the message reaches the send path.
    /// <see cref="MqttRequestStatus.Completed"/> when the result is <see langword="true"/>, which then says only
    /// that the message was taken.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the send path took the message, to write it now or in its turn; it does not say
    /// that the message was written, or that the server has it: a connection that ends drops what still waits to
    /// be written. <see langword="false"/> when nothing was sent, and no packet identifier is used;
    /// <paramref name="failure"/> says why.
    /// </returns>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="topic"/> is <see langword="null"/>.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// <paramref name="topic"/> is empty, holds <c>+</c>, <c>#</c> or U+0000, has an unpaired surrogate, or is over
    /// 65,535 UTF-8 bytes. Nothing is sent and no packet identifier is used.
    /// </exception>
    /// <exception cref="ArgumentOutOfRangeException">
    /// <paramref name="qos"/> is above 2. Nothing is sent and no packet identifier is used.
    /// </exception>
    /// <remarks>
    /// It allocates nothing in the steady state at every QoS, also when it waits behind another write or its write
    /// does not complete at once (always in the browser). A QoS 1 or 2 message still holds its packet identifier
    /// and its place in the server's Receive Maximum until it is acknowledged, and one left unacknowledged for
    /// twice the keep-alive still ends the connection (<see cref="MqttClientCloseReason.AcknowledgementTimedOut"/>).
    /// A server's refusal in a PUBACK or PUBREC (a reason code of 0x80 or more) is not reported: a caller that needs
    /// it uses <see cref="PublishAsync"/>.
    /// </remarks>
    public bool TryPublish(string topic, ReadOnlySpan<byte> payload, MqttQoS qos, out MqttRequestStatus failure)
    {
        failure = Publish(topic, payload, qos, reportsEnd: false, out _);
        return failure == MqttRequestStatus.Completed;
    }

    /// <summary>
    /// Measures a PUBLISH without properties.
    /// </summary>
    /// <param name="topicLength">
    /// The topic's UTF-8 bytes, without the length prefix.
    /// </param>
    /// <param name="payloadLength">
    /// The payload's length.
    /// </param>
    /// <param name="qos">
    /// The QoS, which decides whether a packet identifier is written.
    /// </param>
    /// <returns>
    /// The whole packet's size, or <see cref="long.MaxValue"/> when its remaining length is over the largest MQTT
    /// allows, so that no server can take it.
    /// </returns>
    private static long MeasurePublish(int topicLength, int payloadLength, MqttQoS qos)
    {
        long remaining = FieldSize.LengthPrefix + topicLength
                                                + (qos == MqttQoS.AtMostOnce ? 0 : PacketIdentifierBytes)
                                                + NoPropertiesBytes + (long)payloadLength;
        return remaining > VariableByteInteger.MaxValue
            ? long.MaxValue
            : PacketHeader.GetLength((int)remaining) + remaining;
    }

    /// <summary>
    /// Makes the result of a publish, subscribe or unsubscribe that fails at once, sending nothing.
    /// </summary>
    /// <param name="status">
    /// Why it failed.
    /// </param>
    /// <returns>
    /// A completed task with the failure; its reason code is meaningless.
    /// </returns>
    private static ValueTask<MqttRequestResult> FailPublish(MqttRequestStatus status)
        => new(new MqttRequestResult(status, MqttReasonCode.UnspecifiedError));

    /// <summary>
    /// Tells whether an acknowledgement is the one a record waits for.
    /// </summary>
    /// <param name="type">
    /// PUBACK, PUBREC, PUBCOMP, SUBACK or UNSUBACK.
    /// </param>
    /// <param name="kind">
    /// What the record waits for.
    /// </param>
    /// <returns>
    /// <see langword="false"/> for an acknowledgement of the wrong kind, a protocol error.
    /// </returns>
    private static bool IsAwaited(PacketType type, RecordKind kind) => (type, kind) switch
    {
        (PacketType.PubAck, RecordKind.PublishQoS1) => true,
        (PacketType.PubRec, RecordKind.PublishQoS2AwaitingPubRec) => true,
        (PacketType.PubComp, RecordKind.PublishQoS2AwaitingPubComp) => true,
        (PacketType.SubAck, RecordKind.Subscribe) => true,
        (PacketType.UnsubAck, RecordKind.Unsubscribe) => true,
        _ => false,
    };

    /// <summary>
    /// Checks a publish against the connection and the server's limits. Called under <see cref="_gate"/>, by
    /// <see cref="ReservePublish"/>; it changes nothing.
    /// </summary>
    /// <param name="size">
    /// The encoded size of the PUBLISH.
    /// </param>
    /// <param name="qos">
    /// The quality of service.
    /// </param>
    /// <returns>
    /// <see cref="MqttRequestStatus.Completed"/> when the publish may go on; otherwise why it fails at once:
    /// <see cref="MqttRequestStatus.NotConnected"/>, <see cref="MqttRequestStatus.QoSNotSupported"/>,
    /// <see cref="MqttRequestStatus.PacketTooLarge"/> or <see cref="MqttRequestStatus.SendQueueFull"/>.
    /// </returns>
    private MqttRequestStatus CheckPublishLocked(long size, MqttQoS qos)
    {
        if (_phase != Phase.Connected || _records is null)
        {
            return MqttRequestStatus.NotConnected;
        }

        if (qos > _serverMaximumQoS)
        {
            return MqttRequestStatus.QoSNotSupported;
        }

        if (size > _serverMaximumPacketSize)
        {
            return MqttRequestStatus.PacketTooLarge;
        }

        // Bounds the copies a stalled link can collect. Only publishes add to it, under the lock, so a write that
        // ends meanwhile only makes the check stricter than it need be.
        long pending = Volatile.Read(ref _pendingPublishBytes);
        return pending > 0 && pending + size > ClientLimits.MaxPendingPublishBytes
            ? MqttRequestStatus.SendQueueFull
            : MqttRequestStatus.Completed;
    }

    /// <summary>
    /// Takes a publish's place, in one hold of <see cref="_gate"/>: checks it against the connection and the
    /// server's limits (<see cref="CheckPublishLocked"/>), puts the record of a QoS 1 or 2 publish in place, and
    /// reserves its bytes among those waiting to be written. Nothing changes when it fails.
    /// </summary>
    /// <param name="size">
    /// The encoded size of the PUBLISH.
    /// </param>
    /// <param name="qos">
    /// The quality of service.
    /// </param>
    /// <param name="reportsEnd">
    /// Whether a caller waits for the end of a QoS 1 or 2 exchange: only then does the record hold a completion.
    /// </param>
    /// <param name="completion">
    /// The completion the record holds, when it has one; otherwise <see langword="null"/>.
    /// </param>
    /// <param name="record">
    /// The record of a QoS 1 or 2 publish that was taken; otherwise <see langword="null"/>. It is this publish's only
    /// while it is in the table, so it is not to be read outside the lock.
    /// </param>
    /// <param name="packetIdentifier">
    /// The record's packet identifier, or 0 when there is no record.
    /// </param>
    /// <returns>
    /// <see cref="MqttRequestStatus.Completed"/> when the publish may be encoded and handed over; otherwise why it
    /// fails at once, as <see cref="CheckPublishLocked"/> reports it, or
    /// <see cref="MqttRequestStatus.ReceiveMaximumReached"/> or
    /// <see cref="MqttRequestStatus.NoFreePacketIdentifier"/>.
    /// </returns>
    private MqttRequestStatus ReservePublish(
        long size,
        MqttQoS qos,
        bool reportsEnd,
        out RequestCompletion? completion,
        out OutgoingRecord? record,
        out ushort packetIdentifier)
    {
        completion = null;
        record = null;
        packetIdentifier = 0;
        lock (_gate)
        {
            MqttRequestStatus refusal = CheckPublishLocked(size, qos);
            if (refusal != MqttRequestStatus.Completed)
            {
                return refusal;
            }

            if (qos != MqttQoS.AtMostOnce)
            {
                // Not null: CheckPublishLocked found the client connected, and the lock is still held.
                OutgoingRecords records = _records!;

                // The record is in place, under the lock and while connected, before the packet reaches the send
                // path (6.9): an acknowledgement finds it, and the end of the connection completes it. It holds a
                // completion only when a caller will read the result.
                RequestCompletion? rented = reportsEnd ? records.RentCompletion() : null;
                RecordKind kind = qos == MqttQoS.AtLeastOnce
                    ? RecordKind.PublishQoS1
                    : RecordKind.PublishQoS2AwaitingPubRec;
                if (!records.TryAdd(kind, _time.GetTimestamp(), rented, out record, out MqttRequestStatus failure))
                {
                    if (rented is not null)
                    {
                        // Never handed out, so it goes straight back for the next publish.
                        records.ReturnCompletion(rented);
                    }

                    return failure;
                }

                completion = rented;
                packetIdentifier = record.PacketIdentifier;
            }

            // Given back by the send path when the write ends, whatever the outcome.
            Interlocked.Add(ref _pendingPublishBytes, size);
        }

        return MqttRequestStatus.Completed;
    }

    /// <summary>
    /// Checks the arguments of a publish, encodes its topic and publishes it: what <see cref="PublishAsync"/> and
    /// <see cref="TryPublish"/> share.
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
    /// <param name="reportsEnd">
    /// Whether a caller waits for the end of a QoS 1 or 2 exchange; see the other overload.
    /// </param>
    /// <param name="completion">
    /// The completion the end of the exchange completes: for a QoS 1 or 2 publish that was taken, when
    /// <paramref name="reportsEnd"/> is <see langword="true"/>; otherwise <see langword="null"/>.
    /// </param>
    /// <returns>
    /// <see cref="MqttRequestStatus.Completed"/> when the message was taken; otherwise why nothing was sent, as the
    /// other overload reports it.
    /// </returns>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="topic"/> is <see langword="null"/>.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// <paramref name="topic"/> cannot be a topic name. Nothing is sent and no packet identifier is used.
    /// </exception>
    /// <exception cref="ArgumentOutOfRangeException">
    /// <paramref name="qos"/> is above 2. Nothing is sent and no packet identifier is used.
    /// </exception>
    private MqttRequestStatus Publish(
        string topic,
        ReadOnlySpan<byte> payload,
        MqttQoS qos,
        bool reportsEnd,
        out RequestCompletion? completion)
    {
        ArgumentNullException.ThrowIfNull(topic);
        if (qos > MqttQoS.ExactlyOnce)
        {
            // Not ThrowIfGreaterThan: an enum is not IComparable<T>, and a cast would name "(byte)qos".
            throw new ArgumentOutOfRangeException(nameof(qos), qos, "The QoS must be 0, 1 or 2.");
        }

        int topicLength = TopicChecks.MeasureTopicName(topic);
        byte[]? rentedTopic = topicLength <= TopicChecks.StackTopicBytes ? null : _pool.Rent(topicLength);
        Span<byte> utf8Topic = rentedTopic ?? stackalloc byte[TopicChecks.StackTopicBytes];

        try
        {
            utf8Topic = utf8Topic[..FieldSize.StrictUtf8.GetBytes(topic, utf8Topic)];
            TopicChecks.CheckTopicName(utf8Topic);

            return Publish(utf8Topic, payload, qos, reportsEnd, out completion);
        }
        finally
        {
            if (rentedTopic is not null)
            {
                _pool.Return(rentedTopic);
            }
        }
    }

    /// <summary>
    /// Checks a publish against the connection, puts its record in place, encodes it and hands it to the send
    /// path, in one call so that its place in the send order is the order of the calls.
    /// </summary>
    /// <param name="topic">
    /// The topic as UTF-8, already checked.
    /// </param>
    /// <param name="payload">
    /// The payload.
    /// </param>
    /// <param name="qos">
    /// The quality of service.
    /// </param>
    /// <param name="reportsEnd">
    /// Whether a caller waits for the end of a QoS 1 or 2 exchange. When not, the record holds no completion: the
    /// acknowledgement, or the end of the connection, only frees it. It also decides what a hand-over that the send
    /// path refuses means, the end having begun after the check against the connection. With
    /// <see langword="true"/> the outcome is <see cref="PublishAsync"/>'s: the publish counts as handed over, and
    /// at QoS 1 and 2 the end of the connection completes it with <see cref="MqttRequestStatus.ConnectionLost"/>.
    /// With <see langword="false"/> nobody would be told, so the record is removed again and the outcome is
    /// <see cref="MqttRequestStatus.NotConnected"/>.
    /// </param>
    /// <param name="completion">
    /// The completion the end of the exchange completes: for a QoS 1 or 2 publish that was taken, when
    /// <paramref name="reportsEnd"/> is <see langword="true"/>; otherwise <see langword="null"/>.
    /// </param>
    /// <returns>
    /// <see cref="MqttRequestStatus.Completed"/> when the message was taken and handed to the send path; otherwise
    /// why nothing was sent, and no packet identifier is in use for it.
    /// </returns>
    private MqttRequestStatus Publish(
        ReadOnlySpan<byte> topic,
        ReadOnlySpan<byte> payload,
        MqttQoS qos,
        bool reportsEnd,
        out RequestCompletion? completion)
    {
        long size = MeasurePublish(topic.Length, payload.Length, qos);
        MqttRequestStatus refusal = ReservePublish(size, qos, reportsEnd, out completion, out OutgoingRecord? added,
            out ushort packetIdentifier);
        if (refusal != MqttRequestStatus.Completed)
        {
            return refusal;
        }

        // Within the largest packet the server takes, which is never above the largest MQTT allows.
        byte[] packet = _pool.Rent((int)size);
        PublishFields fields = new() { Topic = topic, QoS = qos, PacketIdentifier = packetIdentifier };
        int length = PublishCodec.Write(packet, fields, payload);
        Debug.Assert(length == size, "The publish was measured differently from how it was written.");

        // The send path writes it now or queues it, in call order, and returns the buffer once the write has ended.
        // A failed write ends the connection, which completes the record with ConnectionLost.
        if (Send(packet, length, SendKind.Publish) || reportsEnd)
        {
            // Taken; or refused for a caller of PublishAsync, whose outcome a refusal does not change: QoS 0 ends
            // when it is handed over, and at QoS 1 and 2 the end of the connection completes the record.
            return MqttRequestStatus.Completed;
        }

        // The end began after the check above, so the send path refused the packet and gave its buffer back. Nobody
        // will be told how this publish ends, so it must not pass for taken.
        if (added is not null)
        {
            ForgetRefusedPublish(added, packetIdentifier);
        }

        return MqttRequestStatus.NotConnected;
    }

    /// <summary>
    /// Removes the record of a publish that the send path refused, so that a <see cref="TryPublish"/> that reports
    /// nothing sent holds no packet identifier and no place in the Receive Maximum. Its packet was never written, so
    /// no acknowledgement is due.
    /// </summary>
    /// <param name="record">
    /// The record added for the publish. It may have left the table since: the end of the connection drains it.
    /// </param>
    /// <param name="packetIdentifier">
    /// The identifier the record was added under, read while it was certainly this publish's.
    /// </param>
    private void ForgetRefusedPublish(OutgoingRecord record, ushort packetIdentifier)
    {
        lock (_gate)
        {
            // Found by the identifier it was added under, not by the one the record holds now: a record that has
            // left the table is in the pool, and may serve another request under another identifier.
            if (_records is { } records
                && records.TryGet(packetIdentifier, out OutgoingRecord? current)
                && ReferenceEquals(current, record))
            {
                records.Remove(current);
            }
        }
    }

    /// <summary>
    /// Handles a PUBACK, PUBREC or PUBCOMP from the server. The acknowledgement a publish waits for frees its record
    /// and completes it with the server's reason code, when a caller waits for it (<see cref="PublishAsync"/>, not
    /// <see cref="TryPublish"/>); a PUBREC under 0x80 is answered with PUBREL and the publish waits for
    /// PUBCOMP. For an identifier not in use, a PUBACK, a PUBCOMP and a PUBREC of 0x80 or more are ignored, and a
    /// PUBREC under 0x80 is answered with PUBREL 0x92.
    /// </summary>
    /// <param name="packet">
    /// The whole packet.
    /// </param>
    /// <param name="disconnect">
    /// The DISCONNECT's reason code when the result is <see cref="EndStep.DisconnectAndClose"/>.
    /// </param>
    /// <returns>
    /// <see cref="EndStep.None"/> to carry on; <see cref="EndStep.RecordAnswer"/> for a PUBREL to send;
    /// <see cref="EndStep.DisconnectAndClose"/> for a malformed acknowledgement, or one of the wrong kind for its
    /// identifier (0x82), which leaves the record for the end of the connection to complete.
    /// </returns>
    private EndStep HandlePublishAck(ReadOnlySpan<byte> packet, out MqttReasonCode disconnect)
    {
        disconnect = AckCodec.TryDecode(packet, out AckPacket ack);
        if (disconnect != MqttReasonCode.Success)
        {
            return EndStep.DisconnectAndClose;
        }

        RequestCompletion? completion;
        lock (_gate)
        {
            // There are no records before an accepting CONNACK, so no acknowledgement can be due.
            if (_records is not { } records)
            {
                disconnect = MqttReasonCode.ProtocolError;
                return EndStep.DisconnectAndClose;
            }

            if (!records.TryGet(ack.PacketIdentifier, out OutgoingRecord? record))
            {
                // A PUBREC with a failure code ends its exchange, so no PUBREL may follow it (MQTT 5, 4.3.3).
                return ack.Type == PacketType.PubRec && (byte)ack.ReasonCode < FirstFailureCode
                    ? RecordReply(PacketType.PubRel, ack.PacketIdentifier, MqttReasonCode.PacketIdentifierNotFound)
                    : EndStep.None;
            }

            if (!IsAwaited(ack.Type, record.Kind))
            {
                disconnect = MqttReasonCode.ProtocolError;
                return EndStep.DisconnectAndClose;
            }

            if (ack.Type == PacketType.PubRec && (byte)ack.ReasonCode < FirstFailureCode)
            {
                // Released with PUBREL; the identifier and the publish slot stay in use until PUBCOMP (MQTT 4.3.3).
                OutgoingRecords.Advance(record, RecordKind.PublishQoS2AwaitingPubComp, _time.GetTimestamp());
                return RecordReply(PacketType.PubRel, ack.PacketIdentifier, MqttReasonCode.Success);
            }

            // Read before Remove recycles the record.
            completion = record.Completion;
            records.Remove(record);
        }

        // A publish made with TryPublish has no completion: its exchange ends here, with nobody to tell. Otherwise the
        // continuation runs asynchronously (decision 6), so no caller code runs on the read loop.
        completion?.Complete(new MqttRequestResult(MqttRequestStatus.Completed, ack.ReasonCode));
        return EndStep.None;
    }
}
