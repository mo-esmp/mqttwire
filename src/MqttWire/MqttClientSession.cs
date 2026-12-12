using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using MqttWire.Client;

namespace MqttWire;

/// <summary>
/// A client's side of an MQTT 5 session, kept across connections: the <see cref="MqttWireClient"/> of each connection
/// is given it in <see cref="MqttWireClientOptions.Session"/>. The first connection asks for a clean start with the
/// session's Session Expiry Interval; every later one asks the server to resume what it kept, and, when the server
/// says it did (<see cref="MqttConnectAck.SessionPresent"/>), sends again what it had not finished: the QoS 1 and 2
/// publishes the server had not acknowledged, with DUP set, and the PUBRELs of those it had. One client at a time
/// uses a session.
/// </summary>
/// <remarks>
/// While a client is connected with a session, each QoS 1 and 2 PUBLISH it writes is copied, encoded, into a buffer
/// of the shared pool and kept until its PUBACK or PUBREC; a successful PUBREC keeps only the packet identifier,
/// until PUBCOMP. When the connection ends, the session also keeps the identifiers of the QoS 2 messages the client
/// received and was not released from, so that a message the server sends again is not handed to the application
/// twice. A publish sent again has nobody waiting for it: the <see cref="MqttWireClient.PublishAsync(string, ReadOnlyMemory{byte}, MqttQoS)"/> that sent it completed
/// with <see cref="MqttRequestStatus.ConnectionLost"/> when its connection was lost.
/// </remarks>
public sealed class MqttClientSession
{
    /// <summary>
    /// The longest Session Expiry Interval MQTT can carry, 4,294,967,295 seconds, which means "never expires".
    /// </summary>
    private static readonly TimeSpan s_longest = TimeSpan.FromSeconds(uint.MaxValue);

    /// <summary>
    /// The DUP flag of a PUBLISH's first byte (MQTT 5, 3.3.1.1).
    /// </summary>
    private const byte DupFlag = 0x08;

    /// <summary>
    /// The lock that guards what the session keeps; the client's own lock, when it is held, is taken before it.
    /// </summary>
    private readonly Lock _gate = new();

    /// <summary>
    /// The publishes kept, in the order they were first written.
    /// </summary>
    private readonly List<KeptPublish> _publishes = [];

    /// <summary>
    /// The packet identifiers of the QoS 2 publishes the server has received (PUBREC), in the order the PUBRECs came,
    /// each waiting for its PUBCOMP.
    /// </summary>
    private readonly List<ushort> _released = [];

    /// <summary>
    /// The packet identifiers of the QoS 2 messages the client received and was not released from when its
    /// connection ended.
    /// </summary>
    private ushort[] _incoming = [];

    /// <summary>
    /// The client that uses the session now, or <see langword="null"/>.
    /// </summary>
    private MqttWireClient? _holder;

    /// <summary>
    /// What the last CONNACK said the server uses, or <see langword="null"/> before the first.
    /// </summary>
    private TimeSpan? _granted;

    /// <summary>
    /// Creates a session that asks for a Session Expiry Interval.
    /// </summary>
    /// <param name="expiryInterval">
    /// The interval to ask for: more than zero, whole seconds, at most 4,294,967,295 seconds, which MQTT means as
    /// "never expires". The server may grant less (<see cref="GrantedExpiryInterval"/>).
    /// </param>
    /// <exception cref="ArgumentOutOfRangeException">
    /// The interval is zero or less, has a fraction of a second, or is longer than MQTT can carry.
    /// </exception>
    public MqttClientSession(TimeSpan expiryInterval)
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(expiryInterval, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(expiryInterval, s_longest);
        if (expiryInterval.Ticks % TimeSpan.TicksPerSecond != 0)
        {
            throw new ArgumentOutOfRangeException(nameof(expiryInterval), expiryInterval,
                "The Session Expiry Interval is whole seconds.");
        }

        ExpiryInterval = expiryInterval;
        ExpirySeconds = (uint)(expiryInterval.Ticks / TimeSpan.TicksPerSecond);
    }

    /// <summary>
    /// Gets the Session Expiry Interval the session asks for.
    /// </summary>
    public TimeSpan ExpiryInterval { get; }

    /// <summary>
    /// Gets the Session Expiry Interval the server said it uses in the last CONNACK, which is the one asked for
    /// unless the server said otherwise; <see langword="null"/> before the first connection.
    /// </summary>
    public TimeSpan? GrantedExpiryInterval
    {
        get
        {
            lock (_gate)
            {
                return _granted;
            }
        }
    }

    /// <summary>
    /// Gets <see cref="ExpiryInterval"/> in seconds, as the CONNECT carries it.
    /// </summary>
    internal uint ExpirySeconds { get; }

    /// <summary>
    /// Gets a value indicating whether a connection with the session was accepted before, so that the next CONNECT
    /// asks to resume it (Clean Start 0).
    /// </summary>
    internal bool HasConnected
    {
        get
        {
            lock (_gate)
            {
                return _granted is not null;
            }
        }
    }

    /// <summary>
    /// Gets the number of publishes kept to be sent again, released ones included, for the tests.
    /// </summary>
    internal int KeptCount
    {
        get
        {
            lock (_gate)
            {
                return _publishes.Count + _released.Count;
            }
        }
    }

    /// <summary>
    /// Takes the session for a client that connects with it.
    /// </summary>
    /// <param name="client">
    /// The client.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the client holds it now; <see langword="false"/> when another client does.
    /// </returns>
    internal bool TryAcquire(MqttWireClient client)
    {
        lock (_gate)
        {
            if (_holder is not null && !ReferenceEquals(_holder, client))
            {
                return false;
            }

            _holder = client;
            return true;
        }
    }

    /// <summary>
    /// Gives the session up when its client has ended, so that the next client can take it. A client that does not
    /// hold it changes nothing.
    /// </summary>
    /// <param name="client">
    /// The client.
    /// </param>
    internal void Release(MqttWireClient client)
    {
        lock (_gate)
        {
            if (ReferenceEquals(_holder, client))
            {
                _holder = null;
            }
        }
    }

    /// <summary>
    /// Records an accepting CONNACK: what the server says it uses, and whether it kept the session. One that did not
    /// clears what the session kept, which the server has no use for.
    /// </summary>
    /// <param name="sessionPresent">
    /// The CONNACK's Session Present.
    /// </param>
    /// <param name="grantedSeconds">
    /// The Session Expiry Interval the CONNACK carries, or <see langword="null"/> when it carries none.
    /// </param>
    internal void Connected(bool sessionPresent, uint? grantedSeconds)
    {
        lock (_gate)
        {
            _granted = TimeSpan.FromSeconds(grantedSeconds ?? ExpirySeconds);
            if (!sessionPresent)
            {
                ClearLocked();
            }
        }
    }

    /// <summary>
    /// Keeps a copy of a QoS 1 or 2 PUBLISH the client writes, before it is handed to the send path, so that its
    /// acknowledgement always finds it.
    /// </summary>
    /// <param name="holder">
    /// The client that calls; nothing changes unless it still holds the session, so that a client that has ended
    /// cannot change what its successor resumes.
    /// </param>
    /// <param name="packetIdentifier">
    /// The publish's packet identifier.
    /// </param>
    /// <param name="packet">
    /// The whole encoded packet.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the copy is kept; <see langword="false"/> when the client no longer holds the
    /// session, and nothing changed.
    /// </returns>
    internal bool Keep(MqttWireClient holder, ushort packetIdentifier, ReadOnlySpan<byte> packet)
    {
        byte[] copy = ArrayPool<byte>.Shared.Rent(packet.Length);
        packet.CopyTo(copy);
        lock (_gate)
        {
            if (ReferenceEquals(_holder, holder))
            {
                _publishes.Add(new KeptPublish(packetIdentifier, copy, packet.Length));
                return true;
            }
        }

        ArrayPool<byte>.Shared.Return(copy);
        return false;
    }

    /// <summary>
    /// Records a successful PUBREC: the copy goes back to the pool, and the identifier waits for PUBCOMP, behind
    /// those released before it.
    /// </summary>
    /// <param name="holder">
    /// The client that calls; nothing changes unless it still holds the session, so that a client that has ended
    /// cannot change what its successor resumes.
    /// </param>
    /// <param name="packetIdentifier">
    /// The publish's packet identifier.
    /// </param>
    internal void MarkReleased(MqttWireClient holder, ushort packetIdentifier)
    {
        lock (_gate)
        {
            if (ReferenceEquals(_holder, holder) && RemovePublishLocked(packetIdentifier))
            {
                _released.Add(packetIdentifier);
            }
        }
    }

    /// <summary>
    /// Forgets a publish whose exchange has ended: by PUBACK, PUBCOMP or a failed PUBREC, or because it was never
    /// sent. One that is not kept changes nothing.
    /// </summary>
    /// <param name="holder">
    /// The client that calls; nothing changes unless it still holds the session, so that a client that has ended
    /// cannot change what its successor resumes.
    /// </param>
    /// <param name="packetIdentifier">
    /// The publish's packet identifier.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the client holds the session, so that the publish is not kept now, whether it
    /// was before or not; <see langword="false"/> when the client no longer holds it and nothing changed: what the
    /// client kept is its successor's to send again.
    /// </returns>
    internal bool Forget(MqttWireClient holder, ushort packetIdentifier)
    {
        lock (_gate)
        {
            if (!ReferenceEquals(_holder, holder))
            {
                return false;
            }

            if (!RemovePublishLocked(packetIdentifier))
            {
                _ = _released.Remove(packetIdentifier);
            }

            return true;
        }
    }

    /// <summary>
    /// Keeps the identifiers of the QoS 2 messages a client received and was not released from, when its connection
    /// ends.
    /// </summary>
    /// <param name="incoming">
    /// The client's received QoS 2 messages.
    /// </param>
    internal void SaveIncoming(IncomingQoS2 incoming)
    {
        ushort[] identifiers = incoming.ToArray();
        lock (_gate)
        {
            _incoming = identifiers;
        }
    }

    /// <summary>
    /// Takes what the session kept, for a client whose CONNACK says the server kept the session: it puts the
    /// identifiers back in use, sends the PUBRELs, schedules the publishes again, and remembers the received messages
    /// again. Nothing is copied: what is handed out stays kept until its acknowledgement, and each publish is copied
    /// with <see cref="TryCopyForResend"/> only when it is sent.
    /// </summary>
    /// <param name="released">
    /// The identifiers of the released publishes, in the order of their PUBRECs.
    /// </param>
    /// <param name="publishes">
    /// The kept publishes, in the order they were first written.
    /// </param>
    /// <param name="incoming">
    /// The identifiers of the received QoS 2 messages.
    /// </param>
    internal void Snapshot(out ushort[] released, out KeptResend[] publishes, out ushort[] incoming)
    {
        lock (_gate)
        {
            released = [.. _released];
            incoming = _incoming;
            publishes = new KeptResend[_publishes.Count];
            for (int i = 0; i < publishes.Length; i++)
            {
                KeptPublish kept = _publishes[i];
                publishes[i] = new KeptResend(kept.PacketIdentifier, kept.Length, kept.QoS);
            }
        }
    }

    /// <summary>
    /// Copies a kept publish, with DUP set, into a buffer of the client's pool, for the send path to write and give
    /// back; the session keeps its own.
    /// </summary>
    /// <param name="holder">
    /// The client that calls; nothing is copied unless it still holds the session.
    /// </param>
    /// <param name="packetIdentifier">
    /// The publish's packet identifier.
    /// </param>
    /// <param name="pool">
    /// The client's pool, which the copy is rented from.
    /// </param>
    /// <param name="copy">
    /// The copy, as long as the packet or longer, when the call succeeds.
    /// </param>
    /// <returns>
    /// <see langword="false"/> when the session no longer keeps the publish, or the caller no longer holds it.
    /// </returns>
    internal bool TryCopyForResend(MqttWireClient holder, ushort packetIdentifier, ArrayPool<byte> pool,
        [NotNullWhen(returnValue: true)] out byte[]? copy)
    {
        lock (_gate)
        {
            if (ReferenceEquals(_holder, holder))
            {
                foreach (KeptPublish kept in _publishes)
                {
                    if (kept.PacketIdentifier == packetIdentifier)
                    {
                        copy = pool.Rent(kept.Length);
                        kept.Packet.AsSpan(0, kept.Length).CopyTo(copy);
                        copy[0] |= DupFlag;
                        return true;
                    }
                }
            }
        }

        copy = null;
        return false;
    }

    private void ClearLocked()
    {
        foreach (KeptPublish publish in _publishes)
        {
            ArrayPool<byte>.Shared.Return(publish.Packet);
        }

        _publishes.Clear();
        _released.Clear();
        _incoming = [];
    }

    /// <summary>
    /// Removes a kept publish and gives its copy back to the pool.
    /// </summary>
    /// <param name="packetIdentifier">
    /// The publish's packet identifier.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when it was kept; <see langword="false"/> when it was not, and nothing changed.
    /// </returns>
    private bool RemovePublishLocked(ushort packetIdentifier)
    {
        for (int i = 0; i < _publishes.Count; i++)
        {
            if (_publishes[i].PacketIdentifier == packetIdentifier)
            {
                ArrayPool<byte>.Shared.Return(_publishes[i].Packet);
                _publishes.RemoveAt(i);
                return true;
            }
        }

        return false;
    }
}
