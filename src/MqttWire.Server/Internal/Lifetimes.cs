namespace MqttWire.Server.Internal;

/// <summary>
/// The arithmetic of a message's lifetime, its Message Expiry Interval, which the router's store and the server's
/// send path share.
/// </summary>
internal static class Lifetimes
{
    /// <summary>
    /// The longest lifetime a message can have: the most a Message Expiry Interval can say, 4,294,967,295 seconds.
    /// A longer one is taken as this one.
    /// </summary>
    public static readonly TimeSpan Longest = TimeSpan.FromSeconds(uint.MaxValue);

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
