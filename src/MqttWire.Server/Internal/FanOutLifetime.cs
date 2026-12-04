using System.Diagnostics;
using MqttWire.Codec;

namespace MqttWire.Server.Internal;

/// <summary>
/// The lifetime of one message the router sends on, counted once for all the members of its route: it starts when
/// the sending starts, each member is sent what is left of it when its turn comes, and once it has passed nobody
/// further is sent the message. A write that held the router up does not give the members after it a lifetime of
/// their own (MQTT-3.3.2-6). A message that does not expire costs no look at the clock, and one that does costs one
/// when the router starts and one for each member, which the member's connection makes
/// (<see cref="TryGetLeft"/>).
/// </summary>
internal readonly struct FanOutLifetime
{
    /// <summary>
    /// The clock the lifetime is counted on; <see langword="null"/> for a message that does not expire.
    /// </summary>
    private readonly TimeProvider? _time;

    /// <summary>
    /// The lifetime, at most <see cref="Lifetimes.Longest"/>.
    /// </summary>
    private readonly TimeSpan _lifetime;

    /// <summary>
    /// The timestamp of <see cref="_time"/> at which the sending started.
    /// </summary>
    private readonly long _startedAt;

    /// <summary>
    /// The lifetime in units of <see cref="_time"/>.
    /// </summary>
    private readonly long _length;

    /// <summary>
    /// The units of <see cref="_time"/> in a second.
    /// </summary>
    private readonly long _frequency;

    /// <summary>
    /// Initializes a new instance of the <see cref="FanOutLifetime"/> struct, which starts the lifetime now.
    /// </summary>
    /// <param name="time">
    /// The router's clock.
    /// </param>
    /// <param name="expiresIn">
    /// The lifetime, more than zero, or <see langword="null"/> for a message that does not expire, which reads no
    /// clock. More than <see cref="Lifetimes.Longest"/>, the most a Message Expiry Interval can say, is taken as that.
    /// </param>
    public FanOutLifetime(TimeProvider time, TimeSpan? expiresIn)
    {
        if (expiresIn is not { } lifetime)
        {
            return;
        }

        _time = time;
        _lifetime = lifetime > Lifetimes.Longest ? Lifetimes.Longest : lifetime;
        _frequency = time.TimestampFrequency;
        _length = Lifetimes.ToTimestampLength(_lifetime, _frequency);
        _startedAt = time.GetTimestamp();
    }

    /// <summary>
    /// Gets a value indicating whether the message has a lifetime; one that has none costs no look at the clock.
    /// </summary>
    public bool Expires => _time is not null;

    /// <summary>
    /// Gives what is left of the lifetime at a moment, for the member whose turn it is. The connection reads its
    /// own clock once and hands the reading here: when it is the clock the lifetime is counted on, as a host's
    /// router and server share <see cref="TimeProvider.System"/>, the reading is used as it is, and the member
    /// costs one look at the clock, as one without a shared deadline did; another clock is read here.
    /// </summary>
    /// <remarks>
    /// What has gone by is taken off in whole seconds, the unit of a Message Expiry Interval and of a connection's
    /// waiting deliveries, so a message that is sent on at once keeps all of its interval: it is never less than
    /// what is truly left, and never a second more.
    /// </remarks>
    /// <param name="clock">
    /// The clock <paramref name="now"/> was read from.
    /// </param>
    /// <param name="now">
    /// A timestamp of <paramref name="clock"/>, read now.
    /// </param>
    /// <param name="left">
    /// What is left, more than zero; zero when the result is <see langword="false"/>.
    /// </param>
    /// <returns>
    /// <see langword="false"/> when the lifetime has passed: neither this member nor any after it is sent the
    /// message, since the clock does not go back.
    /// </returns>
    public bool TryGetLeft(TimeProvider clock, long now, out TimeSpan left)
    {
        Debug.Assert(_time is not null, "A message without a lifetime has nothing left to count.");
        long elapsed = (ReferenceEquals(clock, _time) ? now : _time.GetTimestamp()) - _startedAt;
        if (elapsed >= _length)
        {
            left = TimeSpan.Zero;
            return false;
        }

        left = _lifetime - TimeSpan.FromSeconds(elapsed / _frequency);
        return true;
    }
}
