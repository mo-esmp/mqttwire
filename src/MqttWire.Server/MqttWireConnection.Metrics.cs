using MqttWire.Server.Internal;

namespace MqttWire.Server;

/// <content>
/// The metrics of a connection's end (the design of metrics, 6.1 and 7.3): one value of the duration for an admitted
/// connection, one refusal for one that was not.
/// </content>
public sealed partial class MqttWireConnection
{
    /// <summary>
    /// Gets the number of deliveries that wait now (<see cref="_waiting"/>), 0 without a queue; for the sweep's sum of
    /// the queues (the design of metrics, 6.4). Read without the send path's lock, so it is a hint, as
    /// <see cref="QueuedBytesNow"/> is: a moment late, or the count of a queue another thread has just given back to
    /// the pool. The reference is read once, since another thread may set it to <see langword="null"/> meanwhile; the
    /// count is one <see cref="int"/>, read whole, which the queue only ever sets to 0 or more, so the figure is never
    /// less than 0 and reading it never throws.
    /// </summary>
    internal int WaitingMessagesNow => Volatile.Read(ref _waiting)?.Count ?? 0;

    /// <summary>
    /// Records the end of this connection in the server's metrics, once: called only by the call that won the move to
    /// Closing, after its log line and after what the close detached has gone back to its pools, and before the link
    /// is aborted or given its last packet; never under the send path's lock or the relief's (it may be under the
    /// registry's lock in one case: a host that closes a connection inside its own <c>OnAdmit</c>), and never inside
    /// <see cref="LogEnd"/>, which runs a second time for an end that has an exception to log. From Active it records
    /// how long the connection lasted (<see cref="ConnectedFor"/>); from an earlier state it counts a refusal, except
    /// when it was the client that went (<see cref="CloseCause.ConnectionLost"/>,
    /// <see cref="CloseCause.ClientDisconnected"/>), which is in no metric. Without metrics it does nothing. It never
    /// throws: a listener that throws is swallowed, and the end is not recorded again.
    /// </summary>
    /// <param name="left">
    /// The state the connection left for Closing.
    /// </param>
    /// <param name="cause">
    /// Why the connection ends, as the move recorded it.
    /// </param>
    /// <param name="code">
    /// The reason code given to <see cref="LogEnd"/>: the one the CONNACK carried, or would have carried.
    /// </param>
    private void RecordEnd(ConnectionState left, CloseCause cause, MqttReasonCode code)
    {
        if (_server.Metrics is not { } metrics)
        {
            return;
        }

        // Deliberately swallowed below, for the reason LogEnd gives: the end has been decided and its state has
        // moved, so a listener that throws has nowhere to report to, and throwing on would break the close, the sweep
        // or the admission that called this.
#pragma warning disable RCS1075 // Avoid empty catch clause that catches System.Exception: see the comment above.
        try
        {
            if (left == ConnectionState.Active)
            {
                metrics.RecordEnd(cause, ConnectedFor);
            }
            else if (cause is not (CloseCause.ConnectionLost or CloseCause.ClientDisconnected))
            {
                metrics.RecordRefusal(cause, code);
            }
        }
        catch (Exception)
        {
            // Nowhere left to report it.
        }
#pragma warning restore RCS1075
    }
}
