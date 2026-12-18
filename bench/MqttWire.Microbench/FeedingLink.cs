using System.Net.WebSockets;
using System.Threading.Tasks.Sources;
using MqttWire.Link;

namespace MqttWire.Microbench;

/// <summary>
/// A link the benchmark feeds: it hands the server one CONNECT, then the bytes of each <see cref="Feed"/>, and takes
/// every write at once without keeping it. The server's wait for data completes inline in <see cref="Feed"/>, on the
/// caller's thread, so when <see cref="Feed"/> returns the server has read and handled all the bytes, and the benchmark
/// measures the server's read path and nothing of a network or a thread pool. Feeding and reading allocate nothing.
/// One thread feeds a link at a time, and only while the server waits, which is when the previous feed has returned.
/// </summary>
/// <param name="connect">
/// The CONNECT the server reads first.
/// </param>
internal sealed class FeedingLink(byte[] connect) : IMqttLink, IValueTaskSource
{
    /// <summary>
    /// The completion of the wait for data, reused for each; its continuation runs inline in <see cref="Feed"/>.
    /// </summary>
    private ManualResetValueTaskSourceCore<bool> _wait;

    /// <summary>
    /// The CONNECT, until the server has read it.
    /// </summary>
    private byte[]? _connect = connect;

    /// <summary>
    /// The bytes fed that the server has not read yet.
    /// </summary>
    private ReadOnlyMemory<byte> _fed;

    /// <summary>
    /// Whether the server waits on <see cref="_wait"/> now.
    /// </summary>
    private bool _waiting;

    /// <summary>
    /// Whether the link was aborted while the server did not wait.
    /// </summary>
    private bool _aborted;

    /// <summary>
    /// Hands the server the bytes and returns when it has handled them all: the pending wait completes inline, the
    /// server reads what fits its buffer, and while some is left its next wait completes at once.
    /// </summary>
    /// <param name="bytes">
    /// The bytes the server reads; they must stay valid until this returns. Whole packets, or any cut of a stream
    /// of packets: the server keeps a partial packet until the rest is fed.
    /// </param>
    public void Feed(ReadOnlyMemory<byte> bytes)
    {
        _fed = bytes;
        if (_waiting)
        {
            // Cleared first: the continuation that runs inside the call may wait again.
            _waiting = false;
            _wait.SetResult(true);
        }
    }

    /// <summary>
    /// Completes at once while the CONNECT or fed bytes wait to be read; otherwise it waits for <see cref="Feed"/>.
    /// </summary>
    /// <param name="cancellationToken">
    /// Not used.
    /// </param>
    /// <returns>
    /// A completed task, a cancelled one once the link is aborted, or one that completes in the next
    /// <see cref="Feed"/>.
    /// </returns>
    public ValueTask WaitForDataAsync(CancellationToken cancellationToken)
    {
        if (_connect is not null || !_fed.IsEmpty)
        {
            return default;
        }

        if (_aborted)
        {
            return ValueTask.FromCanceled(new CancellationToken(canceled: true));
        }

        _wait.Reset();
        _waiting = true;
        return new ValueTask(this, _wait.Version);
    }

    /// <summary>
    /// Hands over the CONNECT, once, and then as much of the fed bytes as fits the buffer.
    /// </summary>
    /// <param name="buffer">
    /// Where the bytes are copied.
    /// </param>
    /// <param name="cancellationToken">
    /// Not used.
    /// </param>
    /// <returns>
    /// The number of bytes copied; 0, the end of the stream, when nothing is left to read.
    /// </returns>
    public ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken)
    {
        byte[]? bytes = _connect;
        if (bytes is not null)
        {
            _connect = null;
            bytes.CopyTo(buffer);
            return new ValueTask<int>(bytes.Length);
        }

        int count = Math.Min(buffer.Length, _fed.Length);
        _fed[..count].CopyTo(buffer);
        _fed = _fed[count..];
        return new ValueTask<int>(count);
    }

    /// <summary>
    /// Takes the packet and throws it away, at once.
    /// </summary>
    /// <param name="packet">
    /// The bytes the server writes.
    /// </param>
    /// <param name="cancellationToken">
    /// Not used.
    /// </param>
    /// <returns>
    /// A completed task.
    /// </returns>
    public ValueTask WriteAsync(ReadOnlyMemory<byte> packet, CancellationToken cancellationToken) => default;

    /// <summary>
    /// Does nothing: there is no peer to close with.
    /// </summary>
    /// <param name="status">
    /// The close status.
    /// </param>
    /// <param name="cancellationToken">
    /// Not used.
    /// </param>
    /// <returns>
    /// A completed task.
    /// </returns>
    public ValueTask CloseAsync(WebSocketCloseStatus status, CancellationToken cancellationToken) => default;

    /// <summary>
    /// Ends the wait of the server, if it waits, with a cancellation, so the server's run of the connection ends; the
    /// server's next wait ends the same way otherwise.
    /// </summary>
    public void Abort()
    {
        if (_waiting)
        {
            _waiting = false;
            _wait.SetException(new OperationCanceledException());
            return;
        }

        _aborted = true;
    }

    /// <summary>
    /// Gets the outcome of the wait.
    /// </summary>
    /// <param name="token">
    /// The version of the wait.
    /// </param>
    void IValueTaskSource.GetResult(short token) => _wait.GetResult(token);

    /// <summary>
    /// Gets the state of the wait.
    /// </summary>
    /// <param name="token">
    /// The version of the wait.
    /// </param>
    /// <returns>
    /// Pending until <see cref="Feed"/> or <see cref="Abort"/>, then succeeded or faulted.
    /// </returns>
    ValueTaskSourceStatus IValueTaskSource.GetStatus(short token) => _wait.GetStatus(token);

    /// <summary>
    /// Registers the continuation of the wait.
    /// </summary>
    /// <param name="continuation">
    /// The continuation.
    /// </param>
    /// <param name="state">
    /// Its state.
    /// </param>
    /// <param name="token">
    /// The version of the wait.
    /// </param>
    /// <param name="flags">
    /// How it is to run.
    /// </param>
    void IValueTaskSource.OnCompleted(Action<object?> continuation, object? state, short token,
        ValueTaskSourceOnCompletedFlags flags) => _wait.OnCompleted(continuation, state, token, flags);
}
