using BenchmarkDotNet.Attributes;
using MqttWire.Server;
using MqttWire.Server.Internal;

namespace MqttWire.Microbench;

/// <summary>
/// Measures what the registry does under its lock when many away sessions end at once, as the sweep ends those whose
/// interval has passed and the stop ends them all: it records each as away, then removes each the way the sweep
/// walks them, from the last to the first. The sessions share one connection as their handle, since the registry
/// reads none of it. The class is not sealed because BenchmarkDotNet generates a class that derives from it.
/// </summary>
[MemoryDiagnoser]
public class AwaySessionBenchmarks
{
    /// <summary>
    /// The server whose registry is measured.
    /// </summary>
    private ServerConnections _connections = null!; // Set by Setup before any benchmark runs.

    /// <summary>
    /// The sessions recorded and removed.
    /// </summary>
    private ServerSession[] _sessions = [];

    /// <summary>
    /// Gets or sets how many sessions end at once.
    /// </summary>
    [Params(100, 1_000, 10_000)]
    public int Sessions { get; set; }

    /// <summary>
    /// Starts the server and creates the sessions.
    /// </summary>
    [GlobalSetup]
    public void Setup()
    {
        _connections = new ServerConnections();
        MqttWireConnection handle = _connections.Connect("c1");
        _sessions = new ServerSession[Sessions];
        for (int i = 0; i < _sessions.Length; i++)
        {
            _sessions[i] = new ServerSession(handle, 60);
        }
    }

    /// <summary>
    /// Closes the server's links.
    /// </summary>
    [GlobalCleanup]
    public void Cleanup() => _connections.Close();

    /// <summary>
    /// Records every session as away, then removes them all as the sweep does, in one hold of the registry's lock.
    /// </summary>
    /// <returns>
    /// The number of away sessions left, zero, so that the work is not optimized away.
    /// </returns>
    [Benchmark]
    public int Registry_EndAllAway()
    {
        ConnectionRegistry registry = _connections.Server.Registry;
        lock (registry.Gate)
        {
            foreach (ServerSession session in _sessions)
            {
                registry.AddAwayLocked(session);
            }

            for (int i = registry.AwayCountLocked - 1; i >= 0; i--)
            {
                registry.RemoveAwayLocked(registry.AwayAtLocked(i));
            }

            return registry.AwayCountLocked;
        }
    }
}
