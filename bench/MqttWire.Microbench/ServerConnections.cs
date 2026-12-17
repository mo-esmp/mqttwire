using System.Buffers;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Net.WebSockets;
using System.Runtime.InteropServices;
using System.Threading.Tasks.Sources;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using MqttWire.Link;
using MqttWire.Server;

namespace MqttWire.Microbench;

/// <summary>
/// A started MqttWire server with connected connections that take every write at once and throw the bytes away, for
/// the benchmarks of what a host does with a message: sending to them costs what the server's send path costs and
/// nothing of a network. The server's clock never moves, so no deadline passes however long a run takes. The server
/// always has a meter factory, .NET's own, as a host's has, so that what its metrics cost is measured and not a check
/// for a server without them; with a listener, every instrument of that factory is enabled (the design of metrics,
/// 9.2).
/// </summary>
internal sealed class ServerConnections
{
    /// <summary>
    /// The handler of the server, which keeps every connection it admitted.
    /// </summary>
    private readonly AcceptAll _handler = new();

    /// <summary>
    /// The server.
    /// </summary>
    private readonly MqttWireServer _server;

    /// <summary>
    /// The links of the connections, kept so that <see cref="Close"/> can end them.
    /// </summary>
    private readonly List<IMqttLink> _links = [];

    /// <summary>
    /// The container that holds .NET's meter factory, which disposes the server's meter with it in
    /// <see cref="Close"/>.
    /// </summary>
    private readonly ServiceProvider _services;

    /// <summary>
    /// The listener that enables every instrument of the server's meter factory, or <see langword="null"/> when nobody
    /// listens.
    /// </summary>
    private readonly MeterListener? _listener;

    /// <summary>
    /// Creates and starts the server with the default options.
    /// </summary>
    public ServerConnections()
        : this(configure: null)
    {
    }

    /// <summary>
    /// Creates and starts the server, with .NET's meter factory, and with a listener when asked.
    /// </summary>
    /// <param name="configure">
    /// Changes the default options, or <see langword="null"/> to keep them.
    /// </param>
    /// <param name="listens">
    /// Whether a <see cref="MeterListener"/> enables every instrument of the server's meter factory, before the server
    /// starts; its callbacks do nothing with what they are given. <see langword="false"/> for a server whose
    /// instruments nobody listens to.
    /// </param>
    public ServerConnections(Action<MqttWireServerOptions>? configure, bool listens = false)
    {
        MqttWireServerOptions options = new();
        configure?.Invoke(options);
        _services = new ServiceCollection().AddMetrics().BuildServiceProvider();
        IMeterFactory factory = _services.GetRequiredService<IMeterFactory>();
        _server = new MqttWireServer(_handler, options, NullLogger<MqttWireServer>.Instance,
            new FrozenTimeProvider(), ArrayPool<byte>.Shared, pools: null, factory);
        if (listens)
        {
            _listener = Listen(factory);
        }

        _server.Start();
    }

    /// <summary>
    /// Gets the server, for the benchmarks that reach its internals.
    /// </summary>
    public MqttWireServer Server => _server;

    /// <summary>
    /// Gets the server's clock, which stands still, for a router that shares it as a host's does.
    /// </summary>
    public TimeProvider Time => _server.Time;

    /// <summary>
    /// Connects a client and returns the server's connection for it.
    /// </summary>
    /// <param name="clientId">
    /// The client id, in ASCII and unique among the connections.
    /// </param>
    /// <returns>
    /// The connection, open.
    /// </returns>
    /// <exception cref="InvalidOperationException">
    /// The server did not admit the connection before the call returned.
    /// </exception>
    public MqttWireConnection Connect(string clientId) => Connect(clientId, out DiscardingLink _);

    /// <summary>
    /// Connects a client and returns the server's connection for it, with the link it writes to, which can hold a
    /// write.
    /// </summary>
    /// <param name="clientId">
    /// The client id, in ASCII and unique among the connections.
    /// </param>
    /// <param name="link">
    /// The connection's link.
    /// </param>
    /// <returns>
    /// The connection, open.
    /// </returns>
    /// <exception cref="InvalidOperationException">
    /// The server did not admit the connection before the call returned.
    /// </exception>
    public MqttWireConnection Connect(string clientId, out DiscardingLink link)
    {
        link = new DiscardingLink(ConnectBytes(clientId));
        return Admit(clientId, link);
    }

    /// <summary>
    /// Connects a client and returns the server's connection for it, with the link that hands the server the bytes
    /// the benchmark feeds it.
    /// </summary>
    /// <param name="clientId">
    /// The client id, in ASCII and unique among the connections.
    /// </param>
    /// <param name="link">
    /// The connection's link.
    /// </param>
    /// <returns>
    /// The connection, open.
    /// </returns>
    /// <exception cref="InvalidOperationException">
    /// The server did not admit the connection before the call returned.
    /// </exception>
    public MqttWireConnection Connect(string clientId, out FeedingLink link)
    {
        link = new FeedingLink(ConnectBytes(clientId));
        return Admit(clientId, link);
    }

    /// <summary>
    /// Gets the number of PUBLISH packets the handler has been given, over every connection: the sum of the counts
    /// of the connections, each kept on an object of its own, so that connections read on different threads do not
    /// write the same cache line.
    /// </summary>
    public long PublishesReceived
    {
        get
        {
            long sum = 0;
            foreach (PublishCounter counter in _handler.Counters)
            {
                sum += Volatile.Read(ref counter.Count);
            }

            return sum;
        }
    }

    /// <summary>
    /// Ends every connection by aborting its link, then stops the listener and disposes the meter factory.
    /// </summary>
    public void Close()
    {
        foreach (IMqttLink link in _links)
        {
            link.Abort();
        }

        _listener?.Dispose();
        _services.Dispose();
    }

    /// <summary>
    /// Starts a listener that enables every instrument of a meter factory, those published already and those to come,
    /// and is given each measurement and does nothing with it.
    /// </summary>
    /// <param name="factory">
    /// The meter factory, whose meters have it as their <see cref="Meter.Scope"/>.
    /// </param>
    /// <returns>
    /// The listener, started; the caller disposes it.
    /// </returns>
    private static MeterListener Listen(IMeterFactory factory)
    {
        MeterListener listener = new()
        {
            InstrumentPublished = (instrument, published) =>
            {
                if (ReferenceEquals(instrument.Meter.Scope, factory))
                {
                    published.EnableMeasurementEvents(instrument);
                }
            },
        };
        listener.SetMeasurementEventCallback<int>(static (_, _, _, _) => { });
        listener.SetMeasurementEventCallback<long>(static (_, _, _, _) => { });
        listener.SetMeasurementEventCallback<double>(static (_, _, _, _) => { });
        listener.Start();
        return listener;
    }

    /// <summary>
    /// Builds an MQTT 5 CONNECT with a clean start, no keep-alive and no properties.
    /// </summary>
    /// <param name="clientId">
    /// The client id, in ASCII.
    /// </param>
    /// <returns>
    /// The bytes of the CONNECT.
    /// </returns>
    private static byte[] ConnectBytes(string clientId) =>
    [
        0x10, (byte)(13 + clientId.Length), 0x00, 0x04, (byte)'M', (byte)'Q', (byte)'T', (byte)'T', 0x05, 0x02,
        0x00, 0x00, 0x00, 0x00, (byte)clientId.Length, .. System.Text.Encoding.ASCII.GetBytes(clientId),
    ];

    /// <summary>
    /// Runs a connection over the link and returns the connection the handler admitted.
    /// </summary>
    /// <param name="clientId">
    /// The client id, for the message of the exception.
    /// </param>
    /// <param name="link">
    /// The link, which completes every read and write at once until its CONNECT has been read.
    /// </param>
    /// <returns>
    /// The connection, open.
    /// </returns>
    /// <exception cref="InvalidOperationException">
    /// The server did not admit the connection before the call returned.
    /// </exception>
    private MqttWireConnection Admit(string clientId, IMqttLink link)
    {
        _links.Add(link);
        int admitted = _handler.Admitted.Count;

        // The link completes every read and write at once, so the connection is admitted before this returns.
        _ = _server.RunConnectionAsync(new DefaultHttpContext(), link);
        return _handler.Admitted.Count == admitted + 1
            ? _handler.Admitted[admitted]
            : throw new InvalidOperationException($"The server did not admit the connection {clientId}.");
    }

    /// <summary>
    /// The count of the publishes one connection has received, on an object of its own and padded to cache lines of
    /// 64 bytes on both sides of the count, so that the counters of connections read on different threads never
    /// share a line and counting costs the benchmark nothing in contention.
    /// </summary>
    [StructLayout(LayoutKind.Explicit, Size = 128)]
    private sealed class PublishCounter
    {
        /// <summary>
        /// The count; written by the thread that reads the connection, read by the benchmark once that thread is
        /// done.
        /// </summary>
        [FieldOffset(64)]
        public long Count;
    }

    /// <summary>
    /// A handler that lets every client in, keeps the connections, and is never asked anything else: the benchmarks
    /// call the tables themselves. Every connection carries a counter of its own, its <see cref="PublishCounter"/>, as
    /// its state: the handler counts what a connection received there, and never on a line that two connections
    /// share.
    /// </summary>
    private sealed class AcceptAll : IMqttWireHandler
    {
        /// <summary>
        /// Gets the connections that were admitted, in order.
        /// </summary>
        public List<MqttWireConnection> Admitted { get; } = [];

        /// <summary>
        /// Gets the publish counters of the connections that were accepted, in order.
        /// </summary>
        public List<PublishCounter> Counters { get; } = [];

        /// <summary>
        /// Accepts every client, with a counter of its own as the connection's state.
        /// </summary>
        /// <param name="request">
        /// The CONNECT; not used.
        /// </param>
        /// <param name="cancellationToken">
        /// Not used: the answer is immediate.
        /// </param>
        /// <returns>
        /// The acceptance, completed.
        /// </returns>
        public ValueTask<MqttConnectResult> OnConnectAsync(MqttConnectRequest request, CancellationToken cancellationToken)
        {
            PublishCounter counter = new();
            Counters.Add(counter);
            return ValueTask.FromResult(MqttConnectResult.Accept(counter));
        }

        /// <summary>
        /// Lets the connection in and keeps it.
        /// </summary>
        /// <param name="connection">
        /// The new connection.
        /// </param>
        /// <param name="replaces">
        /// The connection that has the client id now; always <see langword="null"/> here.
        /// </param>
        /// <returns>
        /// <see cref="MqttAdmitResult.Accepted"/>.
        /// </returns>
        public MqttAdmitResult OnAdmit(MqttWireConnection connection, MqttWireConnection? replaces)
        {
            Admitted.Add(connection);
            return MqttAdmitResult.Accepted;
        }

        /// <summary>
        /// Refuses: no connection of a benchmark subscribes through the server.
        /// </summary>
        /// <param name="connection">
        /// The subscribing connection.
        /// </param>
        /// <param name="topicFilter">
        /// The filter.
        /// </param>
        /// <param name="options">
        /// What the client asked for the filter.
        /// </param>
        /// <returns>
        /// <see cref="MqttSubscribeResult.NotAuthorized"/>.
        /// </returns>
        public MqttSubscribeResult OnSubscribe(MqttWireConnection connection, string topicFilter,
            MqttSubscribeOptions options) => MqttSubscribeResult.NotAuthorized;

        /// <summary>
        /// Does nothing.
        /// </summary>
        /// <param name="connection">
        /// The connection that unsubscribed.
        /// </param>
        /// <param name="topicFilter">
        /// The filter.
        /// </param>
        public void OnUnsubscribe(MqttWireConnection connection, string topicFilter)
        {
        }

        /// <summary>
        /// Counts the message on the connection's own counter and accepts it; nothing sends it on.
        /// </summary>
        /// <param name="connection">
        /// The publishing connection.
        /// </param>
        /// <param name="publish">
        /// The message.
        /// </param>
        /// <returns>
        /// <see cref="MqttPublishResult.Accepted"/>.
        /// </returns>
        public MqttPublishResult OnPublish(MqttWireConnection connection, in MqttPublish publish)
        {
            // The state of every connection here is the counter OnConnectAsync gave it, so the cast cannot fail.
            ((PublishCounter)connection.State!).Count++;
            return MqttPublishResult.Accepted;
        }

        /// <summary>
        /// Does nothing.
        /// </summary>
        /// <param name="connection">
        /// The connection that ended.
        /// </param>
        /// <param name="reason">
        /// Why it ended.
        /// </param>
        public void OnClosed(MqttWireConnection connection, MqttCloseReason reason)
        {
        }
    }

    /// <summary>
    /// A link that hands the server one CONNECT, then has nothing more to read until it is aborted, and takes every
    /// write at once without keeping it, except one it was told to hold, which it completes when it is released.
    /// </summary>
    /// <param name="connect">
    /// The CONNECT the server reads first.
    /// </param>
    internal sealed class DiscardingLink(byte[] connect) : IMqttLink, IValueTaskSource
    {
        /// <summary>
        /// Completes, cancelled, when the link is aborted: what a read waits on once the CONNECT was read.
        /// </summary>
        private readonly TaskCompletionSource _aborted = new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>
        /// The completion of the held write, reused for each; its continuation runs in <see cref="Release"/>, on the
        /// caller's thread.
        /// </summary>
        private ManualResetValueTaskSourceCore<bool> _held;

        /// <summary>
        /// Whether the next write is held.
        /// </summary>
        private bool _holdsNext;

        /// <summary>
        /// 1 once an abort has spent <see cref="AbortTicks"/>: a socket is aborted once, and the calls that follow
        /// find it so.
        /// </summary>
        private int _abortSpent;

        /// <summary>
        /// The CONNECT, until the server has read it.
        /// </summary>
        private byte[]? _connect = connect;

        /// <summary>
        /// Gets the number of bytes the server has written, the CONNACK included.
        /// </summary>
        public long BytesWritten { get; private set; }

        /// <summary>
        /// Gets or sets how long the first <see cref="Abort"/> keeps its caller, spinning, in ticks of
        /// <see cref="Stopwatch"/>, as the system call that aborts a socket would; 0, the default, for an abort
        /// that costs nothing.
        /// </summary>
        public long AbortTicks { get; set; }

        /// <summary>
        /// Holds the next write until <see cref="Release"/>, as a network that is slow to take it would: what the
        /// server sends meanwhile waits.
        /// </summary>
        public void HoldNextWrite() => _holdsNext = true;

        /// <summary>
        /// Completes the held write. The server goes on writing what waited before this returns, since this link
        /// takes those writes at once.
        /// </summary>
        public void Release() => _held.SetResult(true);

        /// <summary>
        /// Completes at once while the CONNECT waits to be read, and after that only when the link is aborted.
        /// </summary>
        /// <param name="cancellationToken">
        /// Not used.
        /// </param>
        /// <returns>
        /// A completed task, or one that ends cancelled with the abort.
        /// </returns>
        public ValueTask WaitForDataAsync(CancellationToken cancellationToken) =>
            Volatile.Read(ref _connect) is null ? new ValueTask(_aborted.Task) : default;

        /// <summary>
        /// Hands over the CONNECT, once.
        /// </summary>
        /// <param name="buffer">
        /// Where the bytes are copied; the server's first read buffer holds a CONNECT of this size.
        /// </param>
        /// <param name="cancellationToken">
        /// Not used.
        /// </param>
        /// <returns>
        /// The length of the CONNECT; 0, the end of the stream, for a read after it.
        /// </returns>
        public ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken)
        {
            byte[]? bytes = Interlocked.Exchange(ref _connect, value: null);
            if (bytes is null)
            {
                return new ValueTask<int>(0);
            }

            bytes.CopyTo(buffer);
            return new ValueTask<int>(bytes.Length);
        }

        /// <summary>
        /// Takes the packet and throws it away: at once, or, for the write <see cref="HoldNextWrite"/> asked for, when
        /// the link is released.
        /// </summary>
        /// <param name="packet">
        /// The bytes the server writes.
        /// </param>
        /// <param name="cancellationToken">
        /// Not used.
        /// </param>
        /// <returns>
        /// A completed task, or the held one.
        /// </returns>
        public ValueTask WriteAsync(ReadOnlyMemory<byte> packet, CancellationToken cancellationToken)
        {
            BytesWritten += packet.Length;
            if (!_holdsNext)
            {
                return default;
            }

            _holdsNext = false;
            _held.Reset();
            return new ValueTask(this, _held.Version);
        }

        /// <summary>
        /// Gets the outcome of the held write.
        /// </summary>
        /// <param name="token">
        /// The version of the held write.
        /// </param>
        void IValueTaskSource.GetResult(short token) => _held.GetResult(token);

        /// <summary>
        /// Gets the state of the held write.
        /// </summary>
        /// <param name="token">
        /// The version of the held write.
        /// </param>
        /// <returns>
        /// Pending until <see cref="Release"/>, then succeeded.
        /// </returns>
        ValueTaskSourceStatus IValueTaskSource.GetStatus(short token) => _held.GetStatus(token);

        /// <summary>
        /// Registers the continuation of the held write.
        /// </summary>
        /// <param name="continuation">
        /// The continuation.
        /// </param>
        /// <param name="state">
        /// Its state.
        /// </param>
        /// <param name="token">
        /// The version of the held write.
        /// </param>
        /// <param name="flags">
        /// How it is to run.
        /// </param>
        void IValueTaskSource.OnCompleted(Action<object?> continuation, object? state, short token,
            ValueTaskSourceOnCompletedFlags flags) => _held.OnCompleted(continuation, state, token, flags);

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
        /// Ends the read that waits, so the server's run of the connection ends; the first call spends
        /// <see cref="AbortTicks"/> on the caller's thread before it does.
        /// </summary>
        public void Abort()
        {
            long ticks = AbortTicks;
            if (ticks != 0 && Interlocked.Exchange(ref _abortSpent, 1) == 0)
            {
                long until = Stopwatch.GetTimestamp() + ticks;
                while (Stopwatch.GetTimestamp() < until)
                {
                    Thread.SpinWait(1);
                }
            }

            _aborted.TrySetCanceled();
        }
    }

    /// <summary>
    /// A clock that stands still and whose timers never fire: the server's sweep never runs and no deadline passes.
    /// </summary>
    private sealed class FrozenTimeProvider : TimeProvider
    {
        /// <summary>
        /// Gets the one moment the clock shows.
        /// </summary>
        /// <returns>
        /// 1, always: not 0, which the server reads as "not set".
        /// </returns>
        public override long GetTimestamp() => 1;

        /// <summary>
        /// Creates a timer that never fires.
        /// </summary>
        /// <param name="callback">
        /// The callback, never called.
        /// </param>
        /// <param name="state">
        /// The callback's state.
        /// </param>
        /// <param name="dueTime">
        /// When the timer would first fire.
        /// </param>
        /// <param name="period">
        /// How often it would fire after that.
        /// </param>
        /// <returns>
        /// The timer.
        /// </returns>
        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period) =>
            new NeverTimer();

        /// <summary>
        /// A timer that never fires.
        /// </summary>
        private sealed class NeverTimer : ITimer
        {
            /// <summary>
            /// Changes nothing.
            /// </summary>
            /// <param name="dueTime">
            /// When the timer would first fire.
            /// </param>
            /// <param name="period">
            /// How often it would fire after that.
            /// </param>
            /// <returns>
            /// <see langword="true"/>.
            /// </returns>
            public bool Change(TimeSpan dueTime, TimeSpan period) => true;

            /// <summary>
            /// Does nothing: the timer holds nothing.
            /// </summary>
            public void Dispose()
            {
            }

            /// <summary>
            /// Does nothing: the timer holds nothing.
            /// </summary>
            /// <returns>
            /// A completed task.
            /// </returns>
            public ValueTask DisposeAsync() => default;
        }
    }
}
