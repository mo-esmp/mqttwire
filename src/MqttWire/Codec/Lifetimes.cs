namespace MqttWire.Codec;

/// <summary>
/// The arithmetic of a message's lifetime, its Message Expiry Interval, which the router's store, the server's send
/// path and the client's publish share.
/// </summary>
internal static class Lifetimes
{
    /// <summary>
    /// The longest lifetime a message can have: the most a Message Expiry Interval can say, 4,294,967,295 seconds.
    /// A longer one is taken as this one.
    /// </summary>
    public static readonly TimeSpan Longest = TimeSpan.FromSeconds(uint.MaxValue);

    /// <summary>
    /// Gives a lifetime as the Message Expiry Interval a PUBLISH carries: whole seconds, rounded down, at least 1,
    /// since 0 would say that the message has expired, and at most 4,294,967,295, which a longer one is taken as.
    /// </summary>
    /// <param name="lifetime">
    /// The lifetime, more than zero; the caller has checked it.
    /// </param>
    /// <returns>
    /// The interval in seconds, from 1 to <see cref="uint.MaxValue"/>.
    /// </returns>
    public static uint ToSeconds(TimeSpan lifetime)
    {
        if (lifetime >= Longest)
        {
            return uint.MaxValue;
        }

        long seconds = lifetime.Ticks / TimeSpan.TicksPerSecond;
        return seconds < 1 ? 1u : (uint)seconds;
    }

    /// <summary>
    /// Checks the lifetime a publisher gives a message and gives it as the Message Expiry Interval to send, as
    /// <see cref="ToSeconds"/> does.
    /// </summary>
    /// <param name="expiresIn">
    /// The lifetime; <see langword="null"/> for a message that does not expire.
    /// </param>
    /// <returns>
    /// The interval in seconds, from 1 to <see cref="uint.MaxValue"/>; <see langword="null"/> when
    /// <paramref name="expiresIn"/> is.
    /// </returns>
    /// <exception cref="ArgumentOutOfRangeException">
    /// <paramref name="expiresIn"/> is zero or less: a message that has already expired is not sent.
    /// </exception>
    public static uint? ToMessageExpiry(TimeSpan? expiresIn)
    {
        if (expiresIn is not { } lifetime)
        {
            return null;
        }

        if (lifetime <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(expiresIn), lifetime, "The lifetime must be more than zero.");
        }

        return ToSeconds(lifetime);
    }

    /// <summary>
    /// Gives a lifetime in the units of a clock's timestamps.
    /// </summary>
    /// <param name="lifetime">
    /// The lifetime, from zero to <see cref="Longest"/>, so that the result fits and can be added to a timestamp
    /// without overflow.
    /// </param>
    /// <param name="frequency">
    /// The clock's units for one second (<see cref="TimeProvider.TimestampFrequency"/>).
    /// </param>
    /// <returns>
    /// The length of <paramref name="lifetime"/> in those units.
    /// </returns>
    public static long ToTimestampLength(TimeSpan lifetime, long frequency)
    {
        // Whole seconds and the rest apart: the clock's units for a second are not always a TimeSpan's ticks, and
        // the product of the two could pass what a long holds.
        long seconds = lifetime.Ticks / TimeSpan.TicksPerSecond;
        long rest = lifetime.Ticks % TimeSpan.TicksPerSecond;
        return (seconds * frequency) + (rest * frequency / TimeSpan.TicksPerSecond);
    }
}
