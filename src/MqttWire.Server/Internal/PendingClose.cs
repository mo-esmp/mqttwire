using System.Runtime.InteropServices;
using MqttWire.Link;

namespace MqttWire.Server.Internal;

/// <summary>
/// A close between its two halves: the connection has moved to Closing, in one hold of its send path's lock, and
/// what follows that hold is still to be done, outside every lock: the log line of the end, the return of what the
/// hold detached to its pools, and the abort of the link or the packet and the WebSocket close handed to it. Every
/// close makes one and finishes it at once, on its own stack. The server's relief keeps those of the connections it
/// evicts until it has released its own lock (<see cref="PendingEvictions"/>; the design of the eviction outside the
/// relief lock), which is why this is a value: the relief that evicts one connection keeps it on the stack, the one
/// that evicts more in an array from the shared pool, and no connection carries a field for it.
/// </summary>
/// <remarks>
/// Whoever holds one owes its connection the second half, whatever happens in between: the hold registered an abort
/// of the link, or took the send path for the close, and the connection's run does not end before the abort has
/// been issued or the send path given up. The default value is no close at all, with no connection.
/// </remarks>
[StructLayout(LayoutKind.Auto)]
internal readonly struct PendingClose
{
    /// <summary>
    /// Creates what the hold that moved a connection to Closing leaves to do.
    /// </summary>
    /// <param name="connection">
    /// The connection that moved to Closing.
    /// </param>
    /// <param name="left">
    /// The state it left.
    /// </param>
    /// <param name="wasWriting">
    /// Whether its send path was taken in that hold.
    /// </param>
    /// <param name="aborted">
    /// The link whose abort the hold registered, or <see langword="null"/>.
    /// </param>
    /// <param name="waiting">
    /// The queue of deliveries the hold detached, or <see langword="null"/>.
    /// </param>
    /// <param name="control">
    /// The control packets the hold detached.
    /// </param>
    public PendingClose(MqttWireConnection connection, ConnectionState left, bool wasWriting, IMqttLink? aborted,
        WaitingDeliveries? waiting, ControlBuffer control)
    {
        Connection = connection;
        Left = left;
        WasWriting = wasWriting;
        Aborted = aborted;
        Waiting = waiting;
        Control = control;
    }

    /// <summary>
    /// Gets the connection that moved to Closing; <see langword="null"/> only in the default value.
    /// </summary>
    public MqttWireConnection? Connection { get; }

    /// <summary>
    /// Gets the state the connection left for Closing, which decides the packet its close carries.
    /// </summary>
    public ConnectionState Left { get; }

    /// <summary>
    /// Gets a value indicating whether the send path was taken when the connection moved to Closing: the link is
    /// then aborted and nothing is handed to it. When it was free, the hold took it for the close, and the packet
    /// and the WebSocket close go through it.
    /// </summary>
    public bool WasWriting { get; }

    /// <summary>
    /// Gets the link whose abort the hold registered, to be issued outside the lock; <see langword="null"/> when
    /// the send path was free, or when nothing is to be aborted: the run had ended, or another abort was in flight.
    /// </summary>
    public IMqttLink? Aborted { get; }

    /// <summary>
    /// Gets the queue of waiting deliveries the hold took from the connection, which goes back to the server's
    /// pool; <see langword="null"/> when none waited, or for a session's link, which keeps its queue until its run
    /// ends.
    /// </summary>
    public WaitingDeliveries? Waiting { get; }

    /// <summary>
    /// Gets the control packets the hold took from the connection, whose array goes back to the buffer pool.
    /// </summary>
    public ControlBuffer Control { get; }
}
