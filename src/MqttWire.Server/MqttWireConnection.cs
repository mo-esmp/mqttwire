using System.Diagnostics;
using System.Runtime.CompilerServices;
using Microsoft.AspNetCore.Http;
using MqttWire.Codec;
using MqttWire.Link;
using MqttWire.Server.Internal;

namespace MqttWire.Server;

/// <summary>
/// One client connected to the server, as the host sees it. Methods may be called from any thread.
/// </summary>
public sealed partial class MqttWireConnection
{
    /// <summary>
    /// The server the connection belongs to: its handler, options, clock, pool and registry.
    /// </summary>
    private readonly MqttWireServer _server;

    /// <summary>
    /// The mark left in <see cref="_authentication"/> when the sweep or the stop has taken a connection's
    /// cancellation source to cancel it: while it is there, the host's
    /// <see cref="IMqttWireHandler.OnConnectAsync"/> was cancelled and the connect phase has not come back from it.
    /// It is shared by every connection and is never cancelled or disposed, so it costs a connection no field.
    /// </summary>
    private static readonly CancellationTokenSource s_hostCallCancelled = new();

    /// <summary>
    /// The lock of the send path: it guards <see cref="_writing"/>, <see cref="_aborting"/>, <see cref="_waiting"/>,
    /// <see cref="_control"/>, <see cref="_outgoingBytes"/>, <see cref="_writingBytes"/>, <see cref="_closeStatus"/>,
    /// <see cref="_sendIdle"/>, <see cref="_records"/> and <see cref="_lastDeliveryIdentifier"/>, and the end of
    /// <see cref="_link"/>; every move to Closing is made under it. It is held for a few field updates and a copy of
    /// at most one control packet, never across a write, a close, an abort or a call of the host's handler, so a host
    /// may call <see cref="TrySend(MqttTopic, ReadOnlyMemory{byte}, MqttQoS)"/> and <see cref="Close"/> from inside its callbacks. It is taken inside the
    /// registry's lock (the admission step), never the other way round.
    /// </summary>
    private readonly Lock _sendLock = new();

    /// <summary>
    /// The link while the connection runs: <see langword="null"/> until <see cref="RunAsync"/> has it, which is
    /// before the connection takes its slot, so the sweep never sees it unset; and <see langword="null"/> again once
    /// the run has decided to end, which it does in the hold of <see cref="_sendLock"/> that found neither a write
    /// nor an abort in flight (<see cref="TryEndRun"/>). So whoever finds it <see langword="null"/> under the lock
    /// knows that the run has ended and that the link, whose request may be gone, must not be touched any more; and a
    /// connection the host keeps after its end keeps neither the link nor its socket alive.
    /// </summary>
    private IMqttLink? _link;

    /// <summary>
    /// The read buffer; held only while bytes are being read and handled. A mutable struct changed in place, so the
    /// explicit empty start tells the analyzer it is meant to be assigned through its members.
    /// </summary>
    private PacketReadBuffer _readBuffer = default;

    /// <summary>
    /// The skip of a PUBLISH too large to be read whole; active only while such a packet is being skipped, and
    /// otherwise its default value. Changed in place, like <see cref="_readBuffer"/>, by the code that reads alone.
    /// </summary>
    private PublishSkip _publishSkip;

    /// <summary>
    /// When the read buffer was rented for a packet that is not complete yet, or, for a packet that follows a
    /// complete one in the same read, when that read ended; a timestamp of the server's clock, and 0 when no buffer
    /// is held for a packet. Written by the code that reads, read by the sweep for the partial-packet deadline; it
    /// covers a packet that is being skipped, and a read that waits for bytes that never come.
    /// </summary>
    private long _partialPacketAt;

    /// <summary>
    /// When the last complete packet from the client was read (until the first, the moment the connection became
    /// Active), a timestamp of the server's clock. Written by the code that reads, read by the sweep for the keep-alive deadline; a skipped
    /// packet counts once it has been consumed whole.
    /// </summary>
    private long _lastPacketAt;

    /// <summary>
    /// When the Accepted or the Authenticating state was entered, or, once the token of the host's
    /// <see cref="IMqttWireHandler.OnConnectAsync"/> has been cancelled, when it was; a timestamp of the server's
    /// clock, and 0 before the accept. The move to Closing never writes it, so a stamp written by a move that then
    /// lost its race is harmless, and a connection ended because its host's call did not come back still tells when
    /// that call was cancelled. From the admission on it is the time the CONNECT passed MqttWire's checks, whichever
    /// came first, the host's answer or the cancellation: a cancellation that loses its exchange puts the old stamp
    /// back in the hold of the send path's lock that the admission waits for, and when one wins but the answer comes
    /// through all the same, the connect phase writes the CONNECT's time back before the admission. Nothing writes it
    /// after the admission.
    /// </summary>
    private long _stateEnteredAt;

    /// <summary>
    /// When the connection entered Closing, a timestamp of the server's clock; 0 until then. Only the winner of
    /// the move to Closing writes it, after its compare-exchange, so the close deadline is never measured from an
    /// older state's stamp.
    /// </summary>
    private long _closingAt;

    /// <summary>
    /// The cancellation source of the host's <see cref="IMqttWireHandler.OnConnectAsync"/>; it exists only in the
    /// Authenticating state. Whoever takes it out of the field disposes it: the connect phase when the host has
    /// answered, or the sweep at the authentication deadline, or the stop. The sweep and the stop leave
    /// <see cref="s_hostCallCancelled"/> in its place, which the connect phase takes out when the host's call has
    /// come back; otherwise <see langword="null"/>.
    /// </summary>
    private CancellationTokenSource? _authentication;

    /// <summary>
    /// The keep-alive interval that applies, in seconds: the client's, or 60 when it asked for none or for more;
    /// set by the connect phase.
    /// </summary>
    private ushort _keepAliveSeconds;

    /// <summary>
    /// Whether the host's <see cref="IMqttWireHandler.OnAdmit"/> accepted the connection, so that its end calls
    /// <see cref="IMqttWireHandler.OnClosed"/>. Written once, under the registry's lock, by the admission step of the
    /// connection's own run, and read by the end of that run.
    /// </summary>
    private bool _admitted;

    /// <summary>
    /// The deliveries that wait behind the write in progress, or, the first of them at QoS 1 or 2, for room in the
    /// client's window, in the order of the <see cref="TrySend(MqttTopic, ReadOnlyMemory{byte}, MqttQoS)"/> calls; taken from the server's pool with the first
    /// one and given back with the last, so <see langword="null"/> while none waits. With no write in progress, they
    /// wait only while the first has no room in the window. Guarded by <see cref="_sendLock"/>.
    /// </summary>
    private WaitingDeliveries? _waiting;

    /// <summary>
    /// The records of the QoS 1 and 2 exchanges in progress; taken from the server's pool with the first record and
    /// given back with the last, or by the end of the connection, so <see langword="null"/> while there is none.
    /// Changed under <see cref="_sendLock"/>, always with <see cref="Volatile.Write{T}(ref T, T)"/>, so that the sweep
    /// can read the reference without the lock and skip a connection that holds none.
    /// </summary>
    private ExchangeRecords? _records;

    /// <summary>
    /// The control packets that wait behind the write in progress, already encoded; it holds a rented array only
    /// while one waits. A mutable struct changed in place, so the explicit empty start tells the analyzer it is
    /// meant to be assigned through its members. Guarded by <see cref="_sendLock"/>.
    /// </summary>
    private ControlBuffer _control;

    /// <summary>
    /// What is left to write of the payload of the large delivery being written, a view of the host's memory; empty
    /// when no such delivery is in progress. Only whoever holds the send path reads and writes it.
    /// </summary>
    private ReadOnlyMemory<byte> _remainingPayload;

    /// <summary>
    /// Completes when the send path is given up, or when an abort of the link has returned while the path is not
    /// taken; it exists only while the end of the run, or a test (<see cref="WhenSendPathIdleAsync"/>), waits.
    /// Guarded by <see cref="_sendLock"/>: set by whoever waits; taken by the hold that clears <see cref="_writing"/>,
    /// whether the connection is Closing or not, and by the hold that clears <see cref="_aborting"/> when the path
    /// is not taken then.
    /// </summary>
    private TaskCompletionSource? _sendIdle;

    /// <summary>
    /// When the piece that is with the link was handed to it, a timestamp of the server's clock; 0 when no write is
    /// with the link, and for a write that completed at once. Written by whoever holds the send path, read by the
    /// sweep for the write deadline.
    /// </summary>
    private long _writeStartedAt;

    /// <summary>
    /// The bytes counted against <see cref="MqttWireServerOptions.MaxOutgoingBytes"/>: the topic and the payload of
    /// each waiting delivery and of the delivery being written, and the bytes of the waiting control packets. Guarded
    /// by <see cref="_sendLock"/>. While the connection is not closing, the server's
    /// <see cref="MqttWireServer.OutgoingBudget"/>, when it has one, counts what waits, all of it but
    /// <see cref="_writingBytes"/>, and <see cref="_creditBytes"/> with it; read without the lock by the server's
    /// relief (<see cref="QueuedBytesNow"/>).
    /// </summary>
    private int _outgoingBytes;

    /// <summary>
    /// The bytes counted for the delivery being written, its topic and its payload, which leave
    /// <see cref="_outgoingBytes"/> when its last piece has been written; 0 when no delivery is being written. Not in
    /// the server's <see cref="MqttWireServer.OutgoingBudget"/>, which counts what waits. Guarded by
    /// <see cref="_sendLock"/>; read without it by <see cref="QueuedBytesNow"/>.
    /// </summary>
    private int _writingBytes;

    /// <summary>
    /// The credit this connection has taken from the server's <see cref="MqttWireServer.OutgoingBudget"/> and not
    /// used (the design of credit in chunks): bytes the server's total counts for this connection beyond what waits
    /// for it, so that what it queues next is counted without a write to that total. Always 0 on a server without
    /// the total, on a connection that is closing, and while nothing waits for the connection; otherwise at least 0
    /// and less than two chunks (<see cref="OutgoingBudget.ChunkBytes"/>). Guarded by <see cref="_sendLock"/>; read
    /// without it by the server's relief (<see cref="CreditBytesNow"/>), which takes it back before it evicts
    /// anyone. For that reader it is never 0 while the connection holds credit or is about to: within a hold of the
    /// lock it is <see cref="AnnouncedCredit"/> from before a chunk is asked for until it is known what was counted.
    /// </summary>
    private int _creditBytes;

    /// <summary>
    /// The WebSocket status of the close that the call that began the close still has to hand to the link, after
    /// its packet; 0 when there is none. Guarded by <see cref="_sendLock"/>.
    /// </summary>
    private ushort _closeStatus;

    /// <summary>
    /// The last packet identifier a delivery at QoS 1 or 2 was given, or 0 before the first (design 6.6, "Deliveries
    /// at QoS 1 or 2", item 2): the counter is the connection's, not the pooled records', so it goes on from where it
    /// was when the records go back to the pool with the last exchange, and an identifier whose exchange has just
    /// ended is not handed out again at once. Guarded by <see cref="_sendLock"/>.
    /// </summary>
    private ushort _lastDeliveryIdentifier;

    /// <summary>
    /// Whether the send path is taken: a write or a close is with the link, or a caller is about to start one, or
    /// the path is reserved for the CONNACK of a connection in or after its admission step. Whoever sets it writes;
    /// everyone else adds to what waits. It is set only in a hold of <see cref="_sendLock"/> that found it clear,
    /// and cleared only by its holder, in the hold in which that holder found nothing more to do.
    /// </summary>
    private bool _writing;

    /// <summary>
    /// Whether an abort of the link is in flight: a thread is about to call the link's <c>Abort</c>, or is inside it.
    /// It is set only in a hold of <see cref="_sendLock"/> that found the link still there and no abort in flight
    /// (<see cref="BeginAbort"/>), and cleared by the same thread, in another hold, once the call has returned or
    /// thrown (<see cref="IssueAbort"/>). The run does not end while it is set (<see cref="TryEndRun"/>), so the link
    /// is never aborted after its request has ended, when the first abort would throw.
    /// </summary>
    private bool _aborting;

    /// <summary>
    /// How many QoS 1 and 2 deliveries may be unacknowledged at once: the client's Receive Maximum, at most 256;
    /// 256 when it sent none. Set by the connect phase. Kept in the two bytes the Receive Maximum has on the wire,
    /// so that the connection is no larger for <see cref="_creditBytes"/> than it was without it.
    /// </summary>
    private ushort _clientWindow;

    /// <summary>
    /// The client's Maximum Packet Size, in bytes; <see cref="int.MaxValue"/> when it sent none or a larger one, and
    /// until the connect phase has decoded the CONNECT. It is set from the decoded CONNECT before any of MqttWire's
    /// own checks runs, so the CONNACK of a refusal respects it; only a CONNACK that refuses a CONNECT that was not
    /// decoded (one the codec refused, or one over 16 KB judged from its fixed header) is not limited, because the
    /// limit is not known then.
    /// </summary>
    private int _clientMaxPacketSize = int.MaxValue;

    /// <summary>
    /// Whether acknowledgements may carry a reason string and user properties; <see langword="false"/> when the
    /// client sent Request Problem Information 0. Set by the connect phase.
    /// </summary>
    private bool _problemInformation;

    /// <summary>
    /// The state; it moves forward only, by <see cref="Interlocked.CompareExchange{T}(ref T, T, T)"/> where two
    /// threads may race.
    /// </summary>
    private volatile ConnectionState _state;

    /// <summary>
    /// Creates a connection in the Accepted state, before its WebSocket is accepted.
    /// </summary>
    /// <param name="server">
    /// The server the connection belongs to.
    /// </param>
    /// <param name="httpContext">
    /// The context of the WebSocket request.
    /// </param>
    internal MqttWireConnection(MqttWireServer server, HttpContext httpContext)
    {
        _server = server;
        HttpContext = httpContext;
    }

    /// <summary>
    /// Gets the client identifier; empty until the CONNECT has been read.
    /// </summary>
    public string ClientId { get; internal set; } = string.Empty;

    /// <summary>
    /// Gets the object the host returned from <see cref="IMqttWireHandler.OnConnectAsync"/>; the server never
    /// looks at it. Set before <see cref="IMqttWireHandler.OnAdmit"/> is called.
    /// </summary>
    public object? State { get; private set; }

    /// <summary>
    /// Gets the context of the WebSocket request while the connection runs; <see langword="null"/> once the run has
    /// decided to end, in the same hold of <see cref="_sendLock"/> in which it lets go of the link
    /// (<see cref="TryEndRun"/>). The context belongs to the request: once the request has ended the web server
    /// reuses it, so a connection the host keeps after its end must neither keep it alive nor reach into it.
    /// </summary>
    internal HttpContext? HttpContext { get; private set; }

    /// <summary>
    /// Gets the state now; it may change at any moment after it is read.
    /// </summary>
    internal ConnectionState StateNow => _state;

    /// <summary>
    /// Gets the bytes that wait now, the part of <see cref="_outgoingBytes"/> that the server's
    /// <see cref="MqttWireServer.OutgoingBudget"/> counts: all but the delivery being written. Read without the send
    /// path's lock, from two fields that another thread may be changing, so it is a hint: a moment late, or mixing two
    /// moments, which may count the delivery being written or make it 0 or less. For the server's relief, which looks
    /// for the connection that has the most waiting (<see cref="MqttWireServer.TryMakeRoom"/>), checks again under
    /// the lock before it evicts (<see cref="TryBeginEvictionForServerTotal"/>), and reads the figure under the lock
    /// (<see cref="TakeBackCredit"/>) when these figures say that nothing waits anywhere. Bytes that are leaving
    /// the queue leave the server's total first, so the figure never shows them gone while the total counts them.
    /// </summary>
    internal int QueuedBytesNow => Volatile.Read(ref _outgoingBytes) - Volatile.Read(ref _writingBytes);

    /// <summary>
    /// Reads, with no lock, the bytes held for this connection's client now, waiting and being written, on the link
    /// that is the client's now: this connection, or for a session's handle the session's current link, read once, as
    /// <see cref="IsConnected"/> reads it. For the least queued pick of a group of shared subscribers
    /// (<see cref="MqttSharedSubscriptionPolicy.LeastQueued"/>). The figure is a hint: a moment late, or mixing two
    /// moments; a link that ends while it is read gives a stale figure, never another link's.
    /// </summary>
    /// <param name="bytes">
    /// The bytes held; 0 when the result is <see langword="false"/>.
    /// </param>
    /// <returns>
    /// <see langword="false"/> when the client has no link that is open now: a session whose client is away, or a
    /// connection that is closing or has ended.
    /// </returns>
    internal bool TryGetHeldBytes(out int bytes)
    {
        MqttWireConnection? link = _session is { } session ? session.Current : this;
        if (link is null || link._state != ConnectionState.Active)
        {
            bytes = 0;
            return false;
        }

        bytes = Volatile.Read(ref link._outgoingBytes);
        return true;
    }

    /// <summary>
    /// Gets the credit this connection holds and does not use now (<see cref="_creditBytes"/>), read without the
    /// send path's lock: one field, so the figure is a moment late but never mixes two moments. For the walk of the
    /// server's relief (<see cref="MqttWireServer.TryMakeRoom"/>), which takes the lock only of the connections for
    /// which this is not 0 (<see cref="TakeBackCredit"/>), once the relief has begun
    /// (<see cref="OutgoingBudget.BeginRelief"/>). A 0 read then means that the connection holds no credit and
    /// comes to hold none while the relief is at work: one that is about to hold credit where it held none shows a
    /// figure here before it looks whether a relief is at work (<see cref="TryUseCredit"/>,
    /// <see cref="ReturnCredit"/>), and credit leaves the server's total before this figure is lowered. While a
    /// chunk is being asked for, the figure is <see cref="AnnouncedCredit"/>, not an amount. An ordinary read, not a
    /// volatile one, on purpose: the order it needs is that it comes after the relief's flag, which the full barrier
    /// of <see cref="OutgoingBudget.BeginRelief"/> gives every read that follows it, and a volatile read would cost
    /// the walk an acquiring load more for every connection on arm64, which a relief under overload showed (the
    /// report of credit in chunks, section 11).
    /// </summary>
    internal int CreditBytesNow => _creditBytes;

    /// <summary>
    /// Gives the credit this connection holds and does not use back to the server's total, and tells what waits for
    /// it, in one hold of the send path's lock, which waits for whatever another thread is doing to the connection's
    /// counts to end, a chunk it is taking included: what the total counts for it then is what waits for it, and no
    /// more. For the server's relief, which takes back unused credit before it evicts anyone
    /// (<see cref="MqttWireServer.TryMakeRoom"/>); called outside the lock. The credit leaves the total before the
    /// field is lowered, as in <see cref="ReturnCredit"/>.
    /// </summary>
    /// <param name="budget">
    /// The server's total.
    /// </param>
    /// <returns>
    /// The bytes waiting; 0 for a connection that is not open, which counts nothing in the server's total and holds
    /// no credit: it gave both back in the hold that moved it to Closing.
    /// </returns>
    internal int TakeBackCredit(OutgoingBudget budget)
    {
        lock (_sendLock)
        {
            if (_state != ConnectionState.Active)
            {
                return 0;
            }

            budget.Release(_creditBytes);
            _creditBytes = 0;
            return _outgoingBytes - _writingBytes;
        }
    }

    /// <summary>
    /// Tells whether a message or an answer that the server's total had no room for would still have to wait, so
    /// that the server's relief still has to make room for it (<see cref="MqttWireServer.TryMakeRoom"/>): the
    /// connection is open and its send path is taken, or, for a delivery, deliveries wait already or the window is
    /// full. Takes the send path's lock; called outside it, by the relief, before each eviction.
    /// </summary>
    /// <param name="deliveryQoS">
    /// The QoS of the delivery, or <see langword="null"/> for an answer of the read path.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when it would still wait; <see langword="false"/> when it could be written at once now,
    /// without room, or when the connection is no longer open and it would not be taken at all.
    /// </returns>
    internal bool StillNeedsRoom(MqttQoS? deliveryQoS)
    {
        lock (_sendLock)
        {
            if (_state != ConnectionState.Active)
            {
                return false;
            }

            return deliveryQoS is not { } qos ? _writing : _writing || _waiting is not null || !HasWindowRoom(qos);
        }
    }

    /// <summary>
    /// Gets a value indicating whether the token of the host's <see cref="IMqttWireHandler.OnConnectAsync"/> was
    /// cancelled, by the sweep or the stop, and the connect phase has not come back from the call.
    /// </summary>
    private bool IsHostCallCancelled => ReferenceEquals(Volatile.Read(ref _authentication), s_hostCallCancelled);

    /// <summary>
    /// Gets a value indicating whether the cancellation source of the Authenticating state is in its field now:
    /// neither taken out by the connect phase, whose host has answered, nor replaced by the mark of a cancellation
    /// (<see cref="s_hostCallCancelled"/>). It may change at any moment after it is read. Seen
    /// <see langword="false"/> while a <see cref="CancelAuthentication"/> that read the source has not made its
    /// exchange yet, it tells that the connect phase took the source out, so that exchange is sure to lose. Only the
    /// tests read it.
    /// </summary>
    internal bool HoldsAuthenticationSourceNow =>
        Volatile.Read(ref _authentication) is { } source && !ReferenceEquals(source, s_hostCallCancelled);

    /// <summary>
    /// Gets why the connection ended, recorded by the call that moved it to Closing; meaningless before. It is
    /// narrowed to <see cref="MqttCloseReason"/> only where <see cref="IMqttWireHandler.OnClosed"/> is called.
    /// </summary>
    internal CloseCause CloseCause { get; private set; }

    /// <summary>
    /// Gets or sets the index of the connection's slot in the registry; set by the registry, under its lock.
    /// </summary>
    internal int Slot { get; set; }

    /// <summary>
    /// Gets how many QoS 1 and 2 deliveries may be unacknowledged at once, for the tests of the connection's bounds:
    /// the client's Receive Maximum, at most 256; 0 until the connect phase has read the CONNECT.
    /// </summary>
    internal int ClientWindow => _clientWindow;

    /// <summary>
    /// Hands a message for this connection to the server and returns at once; it never waits for the network.
    /// Safe to call from any thread. The topic and the payload are not copied: the caller must not change them
    /// afterwards, and one payload may be handed to any number of connections.
    /// </summary>
    /// <param name="topic">
    /// The topic of the message.
    /// </param>
    /// <param name="payload">
    /// The payload; it is referenced, not copied.
    /// </param>
    /// <param name="qos">
    /// The QoS to deliver with. The server lowers it only to <see cref="MqttWireServerOptions.MaxQoS"/>. It keeps
    /// no record of subscriptions, so it does not know what the client was granted: sending at no higher QoS than
    /// the host granted is the host's.
    /// </param>
    /// <returns>
    /// <see cref="MqttSendResult.Taken"/> when the server took the message, which means accepted, not delivered: it
    /// is written when the socket allows, and is dropped if the connection ends first. Otherwise why it did not: the
    /// connection is not open, the message is too large, or the connection was just evicted. A message that was
    /// not taken is not queued. While the server holds a message, the bytes of its topic and of its payload count
    /// against <see cref="MqttWireServerOptions.MaxOutgoingBytes"/>, for each message, also when several share one
    /// topic or one payload: a message whose topic and payload are together over that limit, or whose packet is
    /// over what the client or MQTT accepts, is too large, and one that would take the count past the limit evicts
    /// the connection. "Not open" changes nothing; "too large" and "evicted" also end the connection,
    /// with <see cref="MqttCloseReason.MessageTooLargeToSend"/> and <see cref="MqttCloseReason.OutgoingLimitPassed"/>.
    /// </returns>
    /// <exception cref="ArgumentException">
    /// <paramref name="topic"/> is the default value, which holds no topic, or <paramref name="qos"/> is not 0, 1 or
    /// 2 (the caller's bug); nothing changes.
    /// </exception>
    public MqttSendResult TrySend(MqttTopic topic, ReadOnlyMemory<byte> payload, MqttQoS qos) =>
        TrySend(topic, payload, qos, retain: false);

    /// <summary>
    /// Hands a message for this connection to the server, to be written with the retain flag as given, and returns
    /// at once. Everything else is as for
    /// <see cref="TrySend(MqttTopic, ReadOnlyMemory{byte}, MqttQoS)"/>, which sends with the flag 0: the same
    /// results, the same limits, and the topic and the payload are not copied.
    /// </summary>
    /// <remarks>
    /// The server keeps no subscription and stores no message, so what the flag must be is the host's to know, as
    /// MQTT 5 has it (3.3.1.3): 1 on a message that is sent because of a new subscription, the topic's retained
    /// message; on a message that is forwarded to a subscriber, the flag of the publish when the subscription asked
    /// for Retain As Published (<see cref="MqttSubscribeOptions.RetainAsPublished"/>), and 0 otherwise. An
    /// <see cref="MqttTopicRouter"/> does both for a host that uses one.
    /// </remarks>
    /// <param name="topic">
    /// The topic of the message.
    /// </param>
    /// <param name="payload">
    /// The payload; it is referenced, not copied.
    /// </param>
    /// <param name="qos">
    /// The QoS to deliver with, which the server lowers only to <see cref="MqttWireServerOptions.MaxQoS"/>.
    /// </param>
    /// <param name="retain">
    /// The retain flag of the PUBLISH the client is written.
    /// </param>
    /// <returns>
    /// As <see cref="TrySend(MqttTopic, ReadOnlyMemory{byte}, MqttQoS)"/>: <see cref="MqttSendResult.Taken"/> when
    /// the server took the message, which means accepted, not delivered; otherwise why it did not, and the message is
    /// held nowhere.
    /// </returns>
    /// <exception cref="ArgumentException">
    /// <paramref name="topic"/> is the default value, which holds no topic, or <paramref name="qos"/> is not 0, 1 or
    /// 2 (the caller's bug); nothing changes.
    /// </exception>
    public MqttSendResult TrySend(MqttTopic topic, ReadOnlyMemory<byte> payload, MqttQoS qos, bool retain)
    {
        if (topic.IsDefault)
        {
            throw new ArgumentException("The topic is the default value, which holds no topic.", nameof(topic));
        }

        if (qos > MqttQoS.ExactlyOnce)
        {
            throw new ArgumentException("The QoS is not 0, 1 or 2.", nameof(qos));
        }

        // The most common send takes no hop through the overloads that carry a lifetime and properties.
        MqttQoS maxQoS = _server.Options.MaxQoS;
        return TakeDelivery(topic, payload, qos > maxQoS ? maxQoS : qos, retain, expiresAtSecond: 0,
            properties: default, subscriptionIdentifier: 0);
    }

    /// <summary>
    /// Hands a message that has a lifetime for this connection to the server, and returns at once. Everything else
    /// is as for <see cref="TrySend(MqttTopic, ReadOnlyMemory{byte}, MqttQoS, bool)"/>.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The message is written with what is left of its lifetime as its Message Expiry Interval, counted in whole
    /// seconds when the packet is written (MQTT 5, 3.3.2.3.3): a message that waited is written with less than it
    /// was handed over with. One that still waits when its lifetime ends, behind another write or for the client's
    /// window at QoS 1 and 2, is dropped instead of written (MQTT-3.3.2-5): it takes no packet identifier, and its
    /// bytes count no more against <see cref="MqttWireServerOptions.MaxOutgoingBytes"/>. Nothing tells the host of
    /// it, as nothing tells it of a message that is dropped because the connection ends.
    /// </para>
    /// <para>
    /// The end of the lifetime is kept in whole seconds of the server's clock and rounded down: a message is never
    /// written after its time, and one that waits can be dropped up to a second before it. A message that is written
    /// at once is written whatever its lifetime, with an interval of at least 1.
    /// </para>
    /// </remarks>
    /// <param name="topic">
    /// The topic of the message.
    /// </param>
    /// <param name="payload">
    /// The payload; it is referenced, not copied.
    /// </param>
    /// <param name="qos">
    /// The QoS to deliver with, which the server lowers only to <see cref="MqttWireServerOptions.MaxQoS"/>.
    /// </param>
    /// <param name="retain">
    /// The retain flag of the PUBLISH the client is written.
    /// </param>
    /// <param name="expiresIn">
    /// What is left of the message's lifetime, counted from this call; <see langword="null"/> for a message that
    /// does not expire, which is then sent as by the overload without a lifetime, with no property. More than
    /// 4,294,967,295 seconds, the most a Message Expiry Interval can say, is taken as that.
    /// </param>
    /// <returns>
    /// As <see cref="TrySend(MqttTopic, ReadOnlyMemory{byte}, MqttQoS)"/>; and <see cref="MqttSendResult.Expired"/>
    /// for a lifetime of zero or less: the message has expired already, is not taken, and nothing changes.
    /// </returns>
    /// <exception cref="ArgumentException">
    /// <paramref name="topic"/> is the default value, which holds no topic, or <paramref name="qos"/> is not 0, 1 or
    /// 2 (the caller's bug); nothing changes.
    /// </exception>
    public MqttSendResult TrySend(MqttTopic topic, ReadOnlyMemory<byte> payload, MqttQoS qos, bool retain,
        TimeSpan? expiresIn) =>
        expiresIn is null
            ? TrySend(topic, payload, qos, retain)
            : TrySend(topic, payload, qos, retain, expiresIn, properties: default);

    /// <summary>
    /// Hands a message with properties for this connection to the server, and returns at once. Everything else is
    /// as for <see cref="TrySend(MqttTopic, ReadOnlyMemory{byte}, MqttQoS, bool, TimeSpan?)"/>, which this is with
    /// the default <paramref name="properties"/>, and which sends no property but the lifetime.
    /// </summary>
    /// <remarks>
    /// The PUBLISH carries the properties as they were encoded, behind the Message Expiry Interval when the message
    /// has a lifetime. While the server holds the message they count against
    /// <see cref="MqttWireServerOptions.MaxOutgoingBytes"/> with its topic and its payload, and they count in the
    /// size of its packet: a message they make too large is <see cref="MqttSendResult.TooLarge"/>, and its user
    /// properties are never left out to make it fit, since MQTT does not allow that for a PUBLISH (3.1.2.11.4).
    /// </remarks>
    /// <param name="topic">
    /// The topic of the message.
    /// </param>
    /// <param name="payload">
    /// The payload; it is referenced, not copied.
    /// </param>
    /// <param name="qos">
    /// The QoS to deliver with, which the server lowers only to <see cref="MqttWireServerOptions.MaxQoS"/>.
    /// </param>
    /// <param name="retain">
    /// The retain flag of the PUBLISH the client is written.
    /// </param>
    /// <param name="expiresIn">
    /// What is left of the message's lifetime, counted from this call; <see langword="null"/> for a message that
    /// does not expire.
    /// </param>
    /// <param name="properties">
    /// The properties the PUBLISH carries; referenced, not copied, and the default value for none. One value may be
    /// handed to any number of connections.
    /// </param>
    /// <returns>
    /// As <see cref="TrySend(MqttTopic, ReadOnlyMemory{byte}, MqttQoS, bool, TimeSpan?)"/>.
    /// </returns>
    /// <exception cref="ArgumentException">
    /// <paramref name="topic"/> is the default value, which holds no topic, or <paramref name="qos"/> is not 0, 1 or
    /// 2 (the caller's bug); nothing changes.
    /// </exception>
    public MqttSendResult TrySend(MqttTopic topic, ReadOnlyMemory<byte> payload, MqttQoS qos, bool retain,
        TimeSpan? expiresIn, MqttMessageProperties properties) =>
        SendChecked(topic, payload, qos, retain, expiresIn, properties, subscriptionIdentifier: 0);

    /// <summary>
    /// Hands a message for this connection to the server with the Subscription Identifier of the subscription it is
    /// sent for, and returns at once. Everything else is as for
    /// <see cref="TrySend(MqttTopic, ReadOnlyMemory{byte}, MqttQoS, bool, TimeSpan?, MqttMessageProperties)"/>, which
    /// this is with the identifier 0.
    /// </summary>
    /// <remarks>
    /// <para>
    /// A client that subscribed with a Subscription Identifier
    /// (<see cref="MqttSubscribeOptions.SubscriptionIdentifier"/>, which a host is given only when
    /// <see cref="MqttWireServerOptions.SubscriptionIdentifiers"/> is on) is to find that identifier on every message
    /// the subscription delivers, the retained message sent at the subscribe included (MQTT 5, 3.3.4). The server
    /// keeps no subscription, so which identifier a message carries is the host's to know; an
    /// <see cref="MqttTopicRouter"/> does it for a host that uses one. A message carries one identifier: a host
    /// whose client holds several subscriptions that match a message sends one copy for each, each with the
    /// identifier and the QoS of its subscription, which MQTT allows (MQTT-3.3.4-5).
    /// </para>
    /// <para>
    /// The identifier is written as it is given, whatever the server's option says: one that the client did not ask
    /// for is the host's bug. It lies in the PUBLISH behind the Message Expiry Interval and before
    /// <paramref name="properties"/>, and its two to five bytes count against
    /// <see cref="MqttWireServerOptions.MaxOutgoingBytes"/> and in the size of the packet, as the properties do. A
    /// message of a session that is sent again on a new link is sent with the identifier it was first given
    /// (MQTT 5, 3.8.4).
    /// </para>
    /// </remarks>
    /// <param name="topic">
    /// The topic of the message.
    /// </param>
    /// <param name="payload">
    /// The payload; it is referenced, not copied.
    /// </param>
    /// <param name="qos">
    /// The QoS to deliver with, which the server lowers only to <see cref="MqttWireServerOptions.MaxQoS"/>.
    /// </param>
    /// <param name="retain">
    /// The retain flag of the PUBLISH the client is written.
    /// </param>
    /// <param name="expiresIn">
    /// What is left of the message's lifetime, counted from this call; <see langword="null"/> for a message that
    /// does not expire.
    /// </param>
    /// <param name="properties">
    /// The properties the PUBLISH carries; referenced, not copied, and the default value for none.
    /// </param>
    /// <param name="subscriptionIdentifier">
    /// The Subscription Identifier of the subscription the message is sent for, from 1 to 268,435,455; 0 for a
    /// subscription that has none, and the PUBLISH then carries none.
    /// </param>
    /// <returns>
    /// As <see cref="TrySend(MqttTopic, ReadOnlyMemory{byte}, MqttQoS, bool, TimeSpan?)"/>.
    /// </returns>
    /// <exception cref="ArgumentOutOfRangeException">
    /// <paramref name="subscriptionIdentifier"/> is above 268,435,455, the most MQTT carries (the caller's bug);
    /// nothing changes.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// <paramref name="topic"/> is the default value, which holds no topic, or <paramref name="qos"/> is not 0, 1 or
    /// 2 (the caller's bug); nothing changes.
    /// </exception>
    public MqttSendResult TrySend(MqttTopic topic, ReadOnlyMemory<byte> payload, MqttQoS qos, bool retain,
        TimeSpan? expiresIn, MqttMessageProperties properties, uint subscriptionIdentifier)
    {
        ArgumentOutOfRangeException.ThrowIfGreaterThan(subscriptionIdentifier, (uint)VariableByteInteger.MaxValue);
        return SendChecked(topic, payload, qos, retain, expiresIn, properties, subscriptionIdentifier);
    }

    /// <summary>
    /// Checks a message of the host's and hands it on (<see cref="TakeDelivery"/>): the body of the overloads of
    /// <c>TrySend</c> that carry a lifetime, properties or a Subscription Identifier. It is compiled into each of
    /// them: as a call of its own it cost an overload without an identifier up to 3 ns, and the retained message
    /// sent at a subscribe about 2 (<c>docs/bench/2026-12-subscription-identifiers.md</c>, section 5).
    /// </summary>
    /// <param name="topic">
    /// The topic of the message.
    /// </param>
    /// <param name="payload">
    /// The payload.
    /// </param>
    /// <param name="qos">
    /// The QoS to deliver with.
    /// </param>
    /// <param name="retain">
    /// The retain flag to write.
    /// </param>
    /// <param name="expiresIn">
    /// What is left of the message's lifetime; <see langword="null"/> for a message that does not expire.
    /// </param>
    /// <param name="properties">
    /// The properties the PUBLISH carries.
    /// </param>
    /// <param name="subscriptionIdentifier">
    /// The Subscription Identifier, at most 268,435,455, which the caller has checked; 0 for none.
    /// </param>
    /// <returns>
    /// As <see cref="TrySend(MqttTopic, ReadOnlyMemory{byte}, MqttQoS, bool, TimeSpan?)"/>.
    /// </returns>
    /// <exception cref="ArgumentException">
    /// <paramref name="topic"/> is the default value or <paramref name="qos"/> is not 0, 1 or 2; nothing changes.
    /// </exception>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private MqttSendResult SendChecked(MqttTopic topic, ReadOnlyMemory<byte> payload, MqttQoS qos, bool retain,
        TimeSpan? expiresIn, MqttMessageProperties properties, uint subscriptionIdentifier)
    {
        if (topic.IsDefault)
        {
            throw new ArgumentException("The topic is the default value, which holds no topic.", nameof(topic));
        }

        if (qos > MqttQoS.ExactlyOnce)
        {
            throw new ArgumentException("The QoS is not 0, 1 or 2.", nameof(qos));
        }

        uint expiresAtSecond = 0;
        if (expiresIn is { } lifetime)
        {
            if (lifetime <= TimeSpan.Zero)
            {
                return MqttSendResult.Expired;
            }

            expiresAtSecond = GetEndSecond(lifetime);
        }

        MqttQoS maxQoS = _server.Options.MaxQoS;
        return TakeDelivery(topic, payload, qos > maxQoS ? maxQoS : qos, retain, expiresAtSecond, properties,
            subscriptionIdentifier);
    }

    /// <summary>
    /// Hands a message the router sends on to the server, as
    /// <see cref="TrySend(MqttTopic, ReadOnlyMemory{byte}, MqttQoS, bool, TimeSpan?, MqttMessageProperties)"/> does,
    /// without its checks: the router's topic is never the default value, its QoS is one a subscription was granted,
    /// and a lifetime of zero or less was dropped before any recipient. A message without a lifetime costs no
    /// arithmetic.
    /// </summary>
    /// <param name="topic">
    /// The topic, the router's own.
    /// </param>
    /// <param name="payload">
    /// The payload, which the router keeps unchanged.
    /// </param>
    /// <param name="qos">
    /// The QoS, 0, 1 or 2; lowered only to <see cref="MqttWireServerOptions.MaxQoS"/>.
    /// </param>
    /// <param name="retain">
    /// The retain flag to write.
    /// </param>
    /// <param name="lifetime">
    /// The message's lifetime, started once for all the members of the route; one that does not expire costs no
    /// look at the clock, and one that does costs one.
    /// </param>
    /// <param name="properties">
    /// The properties to send, which the router keeps unchanged.
    /// </param>
    /// <param name="subscriptionIdentifier">
    /// The Subscription Identifier of the member's subscription, from 1 to 268,435,455, which
    /// <see cref="MqttSubscribeOptions"/> checked when it was made; 0 for none.
    /// </param>
    /// <returns>
    /// As for <see cref="TrySend(MqttTopic, ReadOnlyMemory{byte}, MqttQoS, bool, TimeSpan?, MqttMessageProperties)"/>;
    /// <see cref="MqttSendResult.Expired"/> when the lifetime has passed, and nothing changes.
    /// </returns>
    internal MqttSendResult SendRouted(MqttTopic topic, ReadOnlyMemory<byte> payload, MqttQoS qos, bool retain,
        in FanOutLifetime lifetime, MqttMessageProperties properties, uint subscriptionIdentifier)
    {
        Debug.Assert(!topic.IsDefault && qos <= MqttQoS.ExactlyOnce, "The router checked the topic and the QoS.");
        uint expiresAtSecond = 0;
        if (lifetime.Expires)
        {
            TimeProvider time = _server.Time;
            long now = time.GetTimestamp();
            if (!lifetime.TryGetLeft(time, now, out TimeSpan left))
            {
                return MqttSendResult.Expired;
            }

            expiresAtSecond = GetEndSecond(left, now);
        }

        MqttQoS maxQoS = _server.Options.MaxQoS;
        return TakeDelivery(topic, payload, qos > maxQoS ? maxQoS : qos, retain, expiresAtSecond, properties,
            subscriptionIdentifier);
    }

    /// <summary>
    /// Ends the connection. Safe from any thread and any number of times; a call after the first changes
    /// nothing. It never waits for the network: when nothing is being written to the client, DISCONNECT with the
    /// reason code is handed to the socket, followed by the WebSocket close; when a write is in progress, the socket
    /// is aborted instead, so a client that is not reading is never waited for. A connection that is not admitted yet
    /// (the call comes from inside <see cref="IMqttWireHandler.OnAdmit"/>) is aborted too, with no packet.
    /// <see cref="IMqttWireHandler.OnClosed"/> then reports <see cref="MqttCloseReason.ClosedByHost"/>, unless the
    /// connection was already ending for another reason, which it keeps. On a connection with a session it ends the
    /// session: its current link closes as above, or, while the client is away, the session ends at once and
    /// <see cref="IMqttWireHandler.OnClosed"/> is queued to the thread pool.
    /// </summary>
    /// <param name="reason">
    /// The reason code to send to the client in DISCONNECT, when one is sent.
    /// </param>
    /// <param name="reasonString">
    /// A human-readable reason, or <see langword="null"/>; it is cut to 256 UTF-8 bytes.
    /// </param>
    /// <exception cref="ArgumentException">
    /// The reason string holds U+0000 or an unpaired surrogate, which no packet can carry; nothing changes.
    /// </exception>
    public void Close(MqttReasonCode reason, string? reasonString = null)
    {
        ReasonStrings.ThrowIfNotEncodable(reasonString: reasonString, paramName: nameof(reasonString));
        if (_session is { } session)
        {
            CloseSession(session, reason, ReasonStrings.Cut(reasonString));
            return;
        }

        BeginClose(CloseCause.ClosedByHost, reason, ReasonStrings.Cut(reasonString));
    }

    /// <summary>
    /// Sets the packet identifier counter of the deliveries as if this identifier had been the last one handed out,
    /// for the tests of the identifiers' wrap.
    /// </summary>
    /// <param name="packetIdentifier">
    /// The identifier taken as the last one handed out, from 1 to 65,535.
    /// </param>
    /// <exception cref="ArgumentOutOfRangeException">
    /// <paramref name="packetIdentifier"/> is 0 (the test's bug); nothing changes.
    /// </exception>
    internal void SetLastDeliveryIdentifier(ushort packetIdentifier)
    {
        ArgumentOutOfRangeException.ThrowIfZero(packetIdentifier);
        lock (_sendLock)
        {
            _lastDeliveryIdentifier = packetIdentifier;
        }
    }

    /// <summary>
    /// Waits until the send path is given up: for the connect phase, which waits for the write of an authentication
    /// challenge to end before it reads the client's answer (<see cref="TryStartChallenge"/>), and for the tests that
    /// assert what is true only once the holder of the path has finished (a close that then finds the path idle and
    /// writes its DISCONNECT, counts that are idle). It uses the completion the end of the run waits on, so it adds
    /// no field and costs an idle connection nothing.
    /// </summary>
    /// <returns>
    /// A task that completes, never inline, in the hold that gives the send path up; at once when the path is not
    /// taken now. The path may be taken again by the time the caller resumes.
    /// </returns>
    internal Task WhenSendPathIdleAsync()
    {
        lock (_sendLock)
        {
            if (!_writing)
            {
                return Task.CompletedTask;
            }

            _sendIdle ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            return _sendIdle.Task;
        }
    }

    /// <summary>
    /// Tells what the connection holds now, for the tests of its bounds.
    /// </summary>
    /// <returns>
    /// The counts. Those of the send path are read in one hold of its lock, so they belong to one moment; whether a
    /// read buffer is held is read without a lock.
    /// </returns>
    internal ConnectionCounts GetCounts()
    {
        lock (_sendLock)
        {
            int incomingRecords = _records?.IncomingCount ?? 0;
            return new ConnectionCounts(IncomingRecords: incomingRecords, DeliveryRecords: _records?.DeliveryCount ?? 0,
                IncomingInFlight: incomingRecords + _control.PublishAnswerCount, HoldsRecords: _records is not null,
                WaitingDeliveries: _waiting?.Count ?? 0, WaitingControlPackets: _control.PacketCount,
                OutgoingBytes: _outgoingBytes, IsWriting: _writing, HoldsReadBuffer: _readBuffer.IsHeld,
                CreditBytes: _creditBytes);
        }
    }
}
