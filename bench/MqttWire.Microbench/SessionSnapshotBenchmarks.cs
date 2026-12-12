using System.Globalization;
using BenchmarkDotNet.Attributes;
using MqttWire.Client;

namespace MqttWire.Microbench;

/// <summary>
/// Measures what the reconnecting client does under its lock when a connection with a session ends: it notes the
/// filters the server may keep with the session, every remembered one and those whose unsubscribe had no answer. The
/// class is not sealed because BenchmarkDotNet generates a class that derives from it.
/// </summary>
[MemoryDiagnoser]
public class SessionSnapshotBenchmarks
{
    /// <summary>
    /// The remembered subscriptions.
    /// </summary>
    private readonly OrderedDictionary<string, RememberedSubscription> _subscriptions = new(StringComparer.Ordinal);

    /// <summary>
    /// The filters whose unsubscribe had no answer, each with the number of its unsubscribes.
    /// </summary>
    private readonly Dictionary<string, int> _unsubscribed = new(StringComparer.Ordinal);

    /// <summary>
    /// Gets or sets how many filters are remembered.
    /// </summary>
    [Params(16, 4_095)]
    public int Remembered { get; set; }

    /// <summary>
    /// Gets or sets how many unsubscribes had no answer: of filters that are not remembered, and at 2 of one that
    /// is remembered as well, which the snapshot holds once.
    /// </summary>
    [Params(0, 1, 2)]
    public int Unanswered { get; set; }

    /// <summary>
    /// Fills the two tables.
    /// </summary>
    [GlobalSetup]
    public void Setup()
    {
        for (int i = 0; i < Remembered; i++)
        {
            _subscriptions[string.Create(CultureInfo.InvariantCulture, $"sensors/{i}/+")] =
                new RememberedSubscription(MqttQoS.AtLeastOnce);
        }

        if (Unanswered >= 1)
        {
            _unsubscribed["dropped/+"] = 1;
        }

        if (Unanswered >= 2)
        {
            _unsubscribed["sensors/0/+"] = 1;
        }
    }

    /// <summary>
    /// Notes the filters the server may keep, as the end of a connection does.
    /// </summary>
    /// <returns>
    /// The filters, so that the work is not optimized away.
    /// </returns>
    [Benchmark]
    public List<string> Reconnecting_SessionSnapshot() =>
        MqttWireReconnectingClient.SessionSnapshot(_subscriptions, _unsubscribed);
}
