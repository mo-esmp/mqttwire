namespace MqttWire.Server.Internal;

/// <summary>
/// What a router with a store for its retained messages keeps for that store (the design of the store, 5.2 to 5.4):
/// the phase it is in, and the table of the topics whose storage may differ from its memory.
/// </summary>
/// <param name="store">
/// The host's store.
/// </param>
/// <param name="gate">
/// The router's lock of its retained messages, which guards the phase and the table.
/// </param>
/// <param name="time">
/// The router's clock.
/// </param>
internal sealed class RetainedSaver(IMqttRetainedMessageStore store, Lock gate, TimeProvider time)
{
    /// <summary>
    /// The phase before a load has succeeded: a retain throws.
    /// </summary>
    public const int NotLoaded = 0;

    /// <summary>
    /// The phase while a load runs: a retain throws, and a second load does.
    /// </summary>
    public const int Loading = 1;

    /// <summary>
    /// The phase after a load succeeded: the memory changes, and the store is told of it.
    /// </summary>
    public const int Loaded = 2;

    /// <summary>
    /// The phase after a stop was asked for, until its last save has ended.
    /// </summary>
    public const int Stopping = 3;

    /// <summary>
    /// The phase after the stop: the store is called no more.
    /// </summary>
    public const int Stopped = 4;

    /// <summary>
    /// The phase, written under the gate and read with a volatile read.
    /// </summary>
    private int _phase;

    /// <summary>
    /// Gets the host's store.
    /// </summary>
    public IMqttRetainedMessageStore Store { get; } = store;

    /// <summary>
    /// Gets the router's lock of its retained messages.
    /// </summary>
    public Lock Gate { get; } = gate;

    /// <summary>
    /// Gets the router's clock.
    /// </summary>
    public TimeProvider Time { get; } = time;

    /// <summary>
    /// Gets the topics whose storage may differ from the memory. Used under <see cref="Gate"/>.
    /// </summary>
    public UnsavedTopics Unsaved { get; } = new();

    /// <summary>
    /// Gets or sets the phase: one of <see cref="NotLoaded"/>, <see cref="Loading"/>, <see cref="Loaded"/>,
    /// <see cref="Stopping"/> and <see cref="Stopped"/>. It is set under <see cref="Gate"/>, and read with no lock.
    /// </summary>
    public int Phase
    {
        get => Volatile.Read(ref _phase);
        set => Volatile.Write(ref _phase, value);
    }

    /// <summary>
    /// Throws when the router may not change its retained messages yet, because no load has succeeded.
    /// </summary>
    /// <exception cref="InvalidOperationException">
    /// No load has succeeded: the host retained before <c>LoadRetainedAsync</c> ended, which is its bug.
    /// </exception>
    public void ThrowIfNotLoaded()
    {
        if (Phase < Loaded)
        {
            Throw();
        }

        static void Throw() => throw new InvalidOperationException(
            "The router's retained messages are not loaded: a router with a store retains only after "
            + "LoadRetainedAsync has succeeded.");
    }
}
