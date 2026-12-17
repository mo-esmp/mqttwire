using System.Runtime.InteropServices;
using System.Text;
using MqttWire.Codec;
using MqttWire.Server.Internal;

namespace MqttWire.Server;

/// <content>
/// What each packet from a client does once the connection is Active (design 6.6, "What each packet does", and
/// 6.7): the dispatch by type, and the handling of PUBLISH, SUBSCRIBE, UNSUBSCRIBE, PINGREQ and DISCONNECT.
/// </content>
public sealed partial class MqttWireConnection
{
    /// <summary>
    /// The most SUBACK reason codes collected on the stack; a SUBSCRIBE with more filters rents a buffer for them.
    /// </summary>
    private const int MaxStackReasonCodes = 256;

    /// <summary>
    /// Handles one complete packet received after the CONNACK, by its type. PUBLISH, PUBREL, SUBSCRIBE, UNSUBSCRIBE,
    /// PINGREQ and DISCONNECT do what design 6.6 says; PUBACK, PUBREC and PUBCOMP are validated and belong to the
    /// deliveries; a second CONNECT, AUTH and the packets only a server sends (CONNACK, SUBACK, UNSUBACK, PINGRESP) end
    /// the connection with 0x82. A packet that cannot be decoded ends it with the
    /// decoder's code.
    /// </summary>
    /// <param name="header">
    /// The packet's fixed header.
    /// </param>
    /// <param name="packet">
    /// The whole packet, fixed header included; a view of the read buffer, valid only during the call.
    /// </param>
    /// <returns>
    /// <see langword="true"/> to go on with the next packet; <see langword="false"/> when the connection is ending,
    /// and the close has begun.
    /// </returns>
    private bool HandlePacket(in PacketHeader header, ReadOnlySpan<byte> packet)
    {
        switch (header.Type)
        {
            case PacketType.Publish:
                return HandlePublish(packet);

            case PacketType.Subscribe:
                return HandleSubscribe(packet);

            case PacketType.Unsubscribe:
                return HandleUnsubscribe(packet);

            case PacketType.PingReq:
                return HandlePingReq(packet);

            case PacketType.Disconnect:
                return HandleDisconnect(packet);

            case PacketType.PubRel:
                return HandlePubRel(packet);

            case PacketType.PubAck:
            case PacketType.PubRec:
            case PacketType.PubComp:
                return HandleDeliveryAck(packet);

            default:
                // A second CONNECT, AUTH, or a packet only a server sends.
                BeginClose(CloseCause.ProtocolError, MqttReasonCode.ProtocolError, reasonString: null);
                return false;
        }
    }

    /// <summary>
    /// Handles a PUBLISH read whole: decodes it, ends the connection with 0x94 for a topic alias, refuses a payload
    /// over the limit with 0x97, ends it with 0x93 for a QoS 1 or 2 publish that passes the receive maximum, answers a
    /// QoS 2 publish whose identifier is remembered with PUBREC success without the host, and hands the rest to the
    /// host's <see cref="IMqttWireHandler.OnPublish"/>, answering QoS 1 with PUBACK and QoS 2 with PUBREC: success,
    /// or the host's refusal. An accepted QoS 2 publish is remembered until its PUBREL. A packet the decoder refuses
    /// begins the close with the decoder's code. A QoS above <see cref="MqttWireServerOptions.MaxQoS"/> was refused
    /// from the fixed header.
    /// </summary>
    /// <param name="packet">
    /// The whole packet, a view of the read buffer, valid only during the call.
    /// </param>
    /// <returns>
    /// <see langword="true"/> to go on with the next packet; <see langword="false"/> when the connection is ending.
    /// </returns>
    private bool HandlePublish(ReadOnlySpan<byte> packet)
    {
        MqttReasonCode code = PublishCodec.TryDecode(packet, PacketSource.Client, out PublishPacket publish);
        if (code != MqttReasonCode.Success)
        {
            CloseUndecodable(code);
            return false;
        }

        // Decoded: a message received, also when it is refused or repeated below (the design of metrics, 6.3).
        _server.Metrics?.CountReceivedMessage();

        if (publish.HasTopicAlias)
        {
            // The server announces no Topic Alias Maximum, so any alias is invalid (design 6.7).
            BeginClose(CloseCause.ProtocolError, MqttReasonCode.TopicAliasInvalid, reasonString: null);
            return false;
        }

        if (publish.Payload.Length > _server.Options.MaxPublishPayloadBytes)
        {
            return RefuseTooLarge(publish.QoS, publish.PacketIdentifier);
        }

        bool remembered = false;
        if (publish.QoS != MqttQoS.AtMostOnce
            && !TryTakeReceivePlace(publish.QoS, publish.PacketIdentifier, out remembered))
        {
            return false;
        }

        if (remembered)
        {
            // Whatever its DUP flag says, the host has had it already (design 6.6, QoS 2 item 2).
            SendAck(PacketType.PubRec, publish.PacketIdentifier, MqttReasonCode.Success, reasonString: null);
            return _state == ConnectionState.Active;
        }

        MqttPublish message = new(publish.Topic, publish.Payload, publish.QoS, publish.Retain, publish.Properties);
        MqttPublishResult result;
        try
        {
            result = _server.Handler.OnPublish(HostConnection, message);
        }
        catch (Exception exception)
        {
            CloseHandlerThrew(nameof(IMqttWireHandler.OnPublish), exception);
            return false;
        }

        if (publish.QoS == MqttQoS.ExactlyOnce)
        {
            return AnswerPublishQoS2(publish.PacketIdentifier, result);
        }

        if (publish.QoS == MqttQoS.AtLeastOnce && _state == ConnectionState.Active)
        {
            SendAck(PacketType.PubAck, publish.PacketIdentifier, result.ReasonCode, result.ReasonString);
        }

        return _state == ConnectionState.Active;
    }

    /// <summary>
    /// Handles a SUBSCRIBE: a subscription identifier ends the connection with 0xA1 unless
    /// <see cref="MqttWireServerOptions.SubscriptionIdentifiers"/> is on, and a SUBACK that could not
    /// fit the client's Maximum Packet Size even without a reason string ends it with 0x95, both before the host is
    /// called. Otherwise each filter in order is either invalid (0x8F, without the host) or handed to the host's
    /// <see cref="IMqttWireHandler.OnSubscribe"/> with the QoS and the options the client asked for, the packet's
    /// subscription identifier among them; a granted QoS above what the
    /// client asked for that filter, or above <see cref="MqttWireServerOptions.MaxQoS"/>, is lowered to the lower of
    /// the two. One SUBACK answers, with one code per filter and the reason string of the host's first refusal. The
    /// codes are collected on the stack up to <see cref="MaxStackReasonCodes"/>, and in a rented buffer above that,
    /// which goes back on every way out.
    /// </summary>
    /// <param name="packet">
    /// The whole packet, a view of the read buffer, valid only during the call.
    /// </param>
    /// <returns>
    /// <see langword="true"/> to go on with the next packet; <see langword="false"/> when the connection is ending.
    /// </returns>
    private bool HandleSubscribe(ReadOnlySpan<byte> packet)
    {
        MqttReasonCode code = SubscribeCodec.TryDecode(packet, out SubscribePacket subscribe);
        if (code != MqttReasonCode.Success)
        {
            CloseUndecodable(code);
            return false;
        }

        uint subscriptionIdentifier = 0;
        if (subscribe.Properties.Contains(PropertyId.SubscriptionIdentifier))
        {
            if (!_server.Options.SubscriptionIdentifiers)
            {
                // CONNACK announced Subscription Identifiers Available 0 (design 6.7).
                BeginClose(CloseCause.ProtocolError, MqttReasonCode.SubscriptionIdentifiersNotSupported,
                    reasonString: null);
                return false;
            }

            // The codec refused a second one and the value 0 as it decoded the packet, so this is the one, from 1 to
            // 268,435,455. A SUBSCRIBE without one never comes here, and costs the one look above, as before.
            subscribe.Properties.TryGetInteger(PropertyId.SubscriptionIdentifier, out subscriptionIdentifier);
        }

        int count = subscribe.Count;
        if (!AnswerFits(SubAckCodec.GetSize(count, reasonString: null)))
        {
            return false;
        }

        byte[]? rented = count <= MaxStackReasonCodes ? null : _server.Pool.Rent(minimumLength: count);
        Span<MqttReasonCode> codes = rented is null
            ? stackalloc MqttReasonCode[MaxStackReasonCodes]
            : MemoryMarshal.Cast<byte, MqttReasonCode>(rented.AsSpan());
        try
        {
            codes = codes[..count];
            if (!DecideSubscriptions(subscribe, subscriptionIdentifier, codes, out string? reasonString))
            {
                return false;
            }

            if (_state == ConnectionState.Active)
            {
                SendSubAck(subscribe.PacketIdentifier, codes, reasonString);
            }

            return _state == ConnectionState.Active;
        }
        finally
        {
            if (rented is not null)
            {
                _server.Pool.Return(rented);
            }
        }
    }

    /// <summary>
    /// Decides each subscription of a SUBSCRIBE, in order, and writes its SUBACK code: 0x8F for an invalid filter,
    /// without the host; otherwise the host's answer, with a grant lowered to the lowest of what the host granted,
    /// what the client asked for that filter and <see cref="MqttWireServerOptions.MaxQoS"/>: a SUBACK never grants
    /// more than the SUBSCRIBE asked for (MQTT 5, 3.9.3), whatever the host answers. The filter is handed over as a
    /// string, which the interface asks for, and the filter's options as the client sent them: the server does
    /// nothing with No Local, Retain As Published, Retain Handling and the Subscription Identifier itself.
    /// </summary>
    /// <param name="subscribe">
    /// The decoded SUBSCRIBE, a view of the read buffer.
    /// </param>
    /// <param name="subscriptionIdentifier">
    /// The Subscription Identifier of the packet, which every filter in it is subscribed with (MQTT 5, 3.8.2.1.2),
    /// from 1 to 268,435,455; 0 when the packet has none.
    /// </param>
    /// <param name="codes">
    /// Where the codes go, one per filter.
    /// </param>
    /// <param name="reasonString">
    /// The reason string of the host's first refusal, or <see langword="null"/>.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when every filter was decided; <see langword="false"/> when the host threw, or the
    /// connection stopped being Active before every filter was decided, and the close has begun: the host is not
    /// called for the filters that are left.
    /// </returns>
    private bool DecideSubscriptions(in SubscribePacket subscribe, uint subscriptionIdentifier,
        Span<MqttReasonCode> codes, out string? reasonString)
    {
        reasonString = null;
        bool refused = false;
        MqttQoS maxQoS = _server.Options.MaxQoS;
        int index = 0;
        foreach (Subscription subscription in subscribe.GetSubscriptions())
        {
            if (_state != ConnectionState.Active)
            {
                // Closed meanwhile, by the host from inside an earlier call or from elsewhere: the host is not asked
                // about the filters that are left, and no SUBACK follows.
                return false;
            }

            if (!Topics.IsValidFilter(subscription.TopicFilter))
            {
                codes[index++] = MqttReasonCode.TopicFilterInvalid;
                continue;
            }

            // The codec refused a QoS and a Retain Handling of 3 as it decoded the packet, and an identifier is one
            // a variable byte integer carries, so this never throws.
            MqttSubscribeOptions options = new(subscription.MaximumQoS, subscription.NoLocal,
                subscription.RetainAsPublished, (MqttRetainHandling)subscription.RetainHandling,
                subscriptionIdentifier);
            MqttSubscribeResult result;
            try
            {
                result = _server.Handler.OnSubscribe(HostConnection, Encoding.UTF8.GetString(subscription.TopicFilter), options);
            }
            catch (Exception exception)
            {
                CloseHandlerThrew(nameof(IMqttWireHandler.OnSubscribe), exception);
                return false;
            }

            MqttReasonCode granted = result.ReasonCode;
            if (result.IsAccepted)
            {
                // The lowest of the three: the codes 0x00 to 0x02 of a grant are the QoS itself.
                MqttQoS ceiling = subscription.MaximumQoS < maxQoS ? subscription.MaximumQoS : maxQoS;
                if ((byte)granted > (byte)ceiling)
                {
                    granted = (MqttReasonCode)(byte)ceiling;
                }
            }
            else if (!refused)
            {
                refused = true;
                reasonString = result.ReasonString;
            }

            codes[index++] = granted;
        }

        return true;
    }

    /// <summary>
    /// Handles an UNSUBSCRIBE: an UNSUBACK that could not fit the client's Maximum Packet Size ends the connection
    /// with 0x95 before the host is called; otherwise each filter in order goes to the host's
    /// <see cref="IMqttWireHandler.OnUnsubscribe"/> as a string, and one UNSUBACK answers with success for each. The
    /// host is no longer called once the connection has stopped being Active.
    /// </summary>
    /// <param name="packet">
    /// The whole packet, a view of the read buffer, valid only during the call.
    /// </param>
    /// <returns>
    /// <see langword="true"/> to go on with the next packet; <see langword="false"/> when the connection is ending.
    /// </returns>
    private bool HandleUnsubscribe(ReadOnlySpan<byte> packet)
    {
        MqttReasonCode code = UnsubscribeCodec.TryDecode(packet, out UnsubscribePacket unsubscribe);
        if (code != MqttReasonCode.Success)
        {
            CloseUndecodable(code);
            return false;
        }

        if (!AnswerFits(UnsubAckCodec.GetSize(unsubscribe.Count, reasonString: null)))
        {
            return false;
        }

        foreach (ReadOnlySpan<byte> filter in unsubscribe.GetTopicFilters())
        {
            if (_state != ConnectionState.Active)
            {
                // Closed meanwhile: the host is not called for the filters that are left, and no UNSUBACK follows.
                return false;
            }

            try
            {
                _server.Handler.OnUnsubscribe(HostConnection, Encoding.UTF8.GetString(filter));
            }
            catch (Exception exception)
            {
                CloseHandlerThrew(nameof(IMqttWireHandler.OnUnsubscribe), exception);
                return false;
            }
        }

        if (_state == ConnectionState.Active)
        {
            SendUnsubAck(unsubscribe.PacketIdentifier, unsubscribe.Count);
        }

        return _state == ConnectionState.Active;
    }

    /// <summary>
    /// Handles a PINGREQ: one that is not exactly two bytes is malformed (0x81); otherwise it is answered with
    /// PINGRESP.
    /// </summary>
    /// <param name="packet">
    /// The whole packet, a view of the read buffer, valid only during the call.
    /// </param>
    /// <returns>
    /// <see langword="true"/> to go on with the next packet; <see langword="false"/> when the connection is ending.
    /// </returns>
    private bool HandlePingReq(ReadOnlySpan<byte> packet)
    {
        MqttReasonCode code = PingCodec.TryDecode(packet);
        if (code != MqttReasonCode.Success)
        {
            CloseUndecodable(code);
            return false;
        }

        SendPingResp();
        return _state == ConnectionState.Active;
    }

    /// <summary>
    /// Handles a DISCONNECT: a malformed one ends the connection with the decoder's code; otherwise it ends with
    /// <see cref="MqttCloseReason.ClientDisconnected"/> and nothing is written back. Its reason code is logged; it and
    /// the properties have no other effect.
    /// </summary>
    /// <param name="packet">
    /// The whole packet, a view of the read buffer, valid only during the call.
    /// </param>
    /// <returns>
    /// <see langword="false"/>: the connection is ending.
    /// </returns>
    private bool HandleDisconnect(ReadOnlySpan<byte> packet)
    {
        MqttReasonCode code = DisconnectCodec.TryDecode(packet, out DisconnectPacket disconnect);
        if (code != MqttReasonCode.Success)
        {
            CloseUndecodable(code);
            return false;
        }

        // A Session Expiry Interval replaces the session's; asking for one after a CONNECT that had none is a
        // protocol error (MQTT-3.14.2-2).
        if (disconnect.Properties.TryGetInteger(PropertyId.SessionExpiryInterval, out uint sessionExpiry)
            && !ApplyDisconnectSessionExpiry(sessionExpiry))
        {
            BeginClose(CloseCause.ProtocolError, MqttReasonCode.ProtocolError, reasonString: null);
            return false;
        }

        // The client's code is for the log only: nothing is written back.
        BeginClose(CloseCause.ClientDisconnected, disconnect.ReasonCode, reasonString: null);
        return false;
    }

    /// <summary>
    /// Checks that an answer fits the client's Maximum Packet Size, and begins the close with 0x95 when it cannot:
    /// a SUBACK or UNSUBACK of thousands of codes against a client that announced a small size, the one control packet
    /// that may not fit (design 6.6, "A client's maximum packet size").
    /// </summary>
    /// <param name="size">
    /// The answer's size in bytes, without a reason string.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when it fits; <see langword="false"/> when the close has begun.
    /// </returns>
    private bool AnswerFits(int size)
    {
        if (size <= _clientMaxPacketSize)
        {
            return true;
        }

        BeginClose(CloseCause.ProtocolError, MqttReasonCode.PacketTooLarge, reasonString: null);
        return false;
    }

    /// <summary>
    /// Ends the connection for a handler that threw out of a call on the read path (plan decision 17): begins the
    /// close with 0x83 and <see cref="MqttCloseReason.HandlerThrew"/>, then logs the exception as an error that names
    /// the method, whether or not this close won. The packet being handled gets no answer.
    /// </summary>
    /// <param name="method">
    /// The name of the handler method that threw.
    /// </param>
    /// <param name="exception">
    /// What it threw.
    /// </param>
    private void CloseHandlerThrew(string method, Exception exception)
    {
        BeginClose(CloseCause.HandlerThrew, MqttReasonCode.ImplementationSpecificError, reasonString: null);
        LogEnd(CloseCause.HandlerThrew, MqttReasonCode.ImplementationSpecificError, payloadLength: 0, method,
            exception);
    }
}
