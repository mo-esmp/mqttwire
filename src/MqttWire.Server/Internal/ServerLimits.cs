namespace MqttWire.Server.Internal;

/// <summary>
/// The fixed limits and deadlines of the server. They are not options: each is a protection with one value.
/// </summary>
internal static class ServerLimits
{
    /// <summary>
    /// How often the sweep looks for connections whose deadline has passed.
    /// </summary>
    public static readonly TimeSpan SweepInterval = TimeSpan.FromSeconds(2);

    /// <summary>
    /// How long a new connection has to send its CONNECT packet.
    /// </summary>
    public static readonly TimeSpan ConnectDeadline = TimeSpan.FromSeconds(10);

    /// <summary>
    /// How long the authentication callback of a connection may take.
    /// </summary>
    public static readonly TimeSpan AuthenticationDeadline = TimeSpan.FromSeconds(10);

    /// <summary>
    /// How long a read buffer may be held without a complete packet: from its rent, or, for a packet that follows
    /// another in the same read, from that read.
    /// </summary>
    public static readonly TimeSpan PartialPacketDeadline = TimeSpan.FromSeconds(10);

    /// <summary>
    /// How long one write to a client may take.
    /// </summary>
    public static readonly TimeSpan WriteDeadline = TimeSpan.FromSeconds(15);

    /// <summary>
    /// How long a client may take to acknowledge a packet the server sent.
    /// </summary>
    public static readonly TimeSpan AcknowledgementDeadline = TimeSpan.FromSeconds(30);

    /// <summary>
    /// How long the server waits for a closing handshake before it drops the link.
    /// </summary>
    public static readonly TimeSpan CloseDeadline = TimeSpan.FromSeconds(2);

    /// <summary>
    /// The longest keep-alive interval the server accepts, in seconds; a client that asks for more, or for none,
    /// is given this one.
    /// </summary>
    public const int MaxKeepAliveSeconds = 60;

    /// <summary>
    /// The numerator of the factor applied to the keep-alive interval before a silent client is dropped (3/2).
    /// </summary>
    public const int KeepAliveFactorNumerator = 3;

    /// <summary>
    /// The denominator of the factor applied to the keep-alive interval before a silent client is dropped (3/2).
    /// </summary>
    public const int KeepAliveFactorDenominator = 2;

    /// <summary>
    /// The Receive Maximum the server announces: how many unacknowledged QoS 1 and 2 packets a client may have
    /// in flight to it.
    /// </summary>
    public const int ReceiveMaximum = 256;

    /// <summary>
    /// The most control packets (acknowledgements and the like) that may wait to be written to one client.
    /// </summary>
    public const int MaxWaitingControlPackets = 1_024;

    /// <summary>
    /// The largest packet, other than PUBLISH, that the server reads, in bytes.
    /// </summary>
    public const int MaxControlPacketBytes = 16_384;

    /// <summary>
    /// The largest buffer used to encode one packet for sending, in bytes; the header of a PUBLISH with properties
    /// is the one exception, rented at its own size: at most what the delivery is charged with against
    /// <see cref="MqttWireServerOptions.MaxOutgoingBytes"/> (its topic and its properties, for a header) plus
    /// <see cref="MaxPublishFramingBytes"/>. The array the pool hands out for it is the next power of two, up to
    /// twice that.
    /// </summary>
    public const int MaxEncodingBufferBytes = 65_536;

    /// <summary>
    /// The most bytes the header of a PUBLISH the server sends takes beyond the topic and the properties it is
    /// charged with: the fixed header (5, the type and four bytes of Remaining Length), the topic's length (2), the
    /// packet identifier (2), the property length (4) and the Message Expiry Interval (5), which is written anew and
    /// not charged. A host that sets <see cref="MqttWireServerOptions.MaxOutgoingBytes"/> to 65,536 can be asked for
    /// a header of 65,554 bytes, held in an array of 131,072.
    /// </summary>
    public const int MaxPublishFramingBytes = 5 + 2 + 2 + 4 + 5;

    /// <summary>
    /// The size of a whole PUBLISH, in bytes, up to which a message's payload is copied behind its header into one
    /// encoding buffer and written at once; a larger one is written from the host's memory, in pieces, after its
    /// header.
    /// </summary>
    public const int CopyThresholdBytes = 16_384;

    /// <summary>
    /// The size of the buffer that holds the first read of a connection, in bytes.
    /// </summary>
    public const int FirstReadBufferBytes = 4_096;

    /// <summary>
    /// The room reserved for the fixed header, topic and properties of a PUBLISH packet, in bytes, on top of its
    /// payload limit.
    /// </summary>
    public const int PublishOverheadBytes = 5_120;

    /// <summary>
    /// The factor by which a packet that is to be skipped may exceed its limit before the connection is ended
    /// instead.
    /// </summary>
    public const int SkipFactor = 16;

    /// <summary>
    /// The smallest Maximum Packet Size a client may announce, in bytes; a CONNECT that announces a smaller one is
    /// refused with CONNACK 0x95, so that every control packet the server sends fits.
    /// </summary>
    public const int MinClientMaximumPacketSize = 4_096;

    /// <summary>
    /// The longest Reason String the server sends, in bytes.
    /// </summary>
    public const int MaxReasonStringBytes = 256;

    /// <summary>
    /// The most bytes of user properties the server adds to a CONNACK packet.
    /// </summary>
    public const int MaxConnAckUserPropertyBytes = 1_024;

    /// <summary>
    /// The longest client identifier the server accepts, in bytes.
    /// </summary>
    public const int MaxClientIdBytes = 256;

    /// <summary>
    /// The longest Authentication Method the server accepts in a CONNECT, in bytes of UTF-8; a longer one is refused
    /// with CONNACK 0x8C before the host is asked.
    /// </summary>
    public const int MaxAuthenticationMethodBytes = 256;

    /// <summary>
    /// The most Authentication Data a host hands the server for one AUTH or for the CONNACK, in bytes. With a method
    /// of at most <see cref="MaxAuthenticationMethodBytes"/> and <see cref="MaxConnAckUserPropertyBytes"/> of user
    /// properties, every packet of an authentication exchange the server writes fits
    /// <see cref="MinClientMaximumPacketSize"/>.
    /// </summary>
    public const int MaxAuthenticationDataBytes = 2_048;

    /// <summary>
    /// The most challenges (AUTH packets) the server sends one connection in the authentication exchange of its
    /// connect.
    /// </summary>
    public const int MaxAuthenticationChallenges = 8;

    /// <summary>
    /// The longest topic a host may send to (<see cref="MqttTopic"/>), in UTF-8 bytes: 9 fewer than MQTT allows, so
    /// that the header of a PUBLISH without properties fits one buffer of <see cref="MaxEncodingBufferBytes"/>. A
    /// header with properties is rented at its own size, which <see cref="MaxEncodingBufferBytes"/> bounds. What a
    /// client sends is bounded by the packet limits instead.
    /// </summary>
    public const int MaxTopicBytes = 65_526;

    /// <summary>
    /// The most idle objects of each kind (queues of waiting deliveries, exchange records, objects that wait for a
    /// pending write) the server's pools keep for reuse.
    /// </summary>
    public const int MaxPooledObjects = 1_024;

    /// <summary>
    /// The largest queue of waiting deliveries, in slots, that goes back to the server's pool; a larger one, grown by
    /// a burst, is left to the garbage collector, so the pool never keeps a burst's storage.
    /// </summary>
    public const int MaxPooledQueueCapacity = 64;
}
