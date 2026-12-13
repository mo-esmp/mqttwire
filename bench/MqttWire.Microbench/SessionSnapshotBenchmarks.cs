using System.Globalization;
using BenchmarkDotNet.Attributes;
using MqttWire.Client;

namespace MqttWire.Microbench;

/// <summary>
/// Measures what the reconnecting client does under its lock when a connection with a session ends: it notes the
/// remembered filters whose subscription the server's session may hold otherwise than it is remembered, those with a
/// request that had no answer, and the filters the server may keep with the session, every remembered one and those
/// whose unsubscribe had no answer. The class is not sealed because BenchmarkDotNet generates a class that derives
/// from it.
/// </summary>
[MemoryDiagnoser]
public class SessionSnapshotBenchmarks
{
    /// <summary>
    /// The remembered subscriptions.
    /// </summary>
    private readonly OrderedDictionary<string, RememberedSubscription> _subscriptions = new(StringComparer.Ordinal);

    /// <summary>
    /// The filters with a subscribe or an unsubscribe that had no answer, each with the number of them.
    /// </summary>
    private readonly Dictionary<string, int> _unanswered = new(StringComparer.Ordinal);

    /// <summary>
    /// Gets or sets how many filters are remembered.
    /// </summary>
    [Params(16, 4_095)]
    public int Remembered { get; set; }

    /// <summary>
    /// Gets or sets how many filters have a request that had no answer: at 1 a filter that is not remembered, and at
    /// 2 one that is remembered as well, which the snapshot holds once. At 4,095 each is a filter of its own, the
    /// remembered ones first: with 16 remembered the other 4,079 are not, and with 4,095 remembered every one is.
    /// </summary>
    [Params(0, 1, 2, 4_095)]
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

        if (Unanswered > 2)
        {
            for (int i = 0; i < Unanswered; i++)
            {
                _unanswered[string.Create(CultureInfo.InvariantCulture, $"sensors/{i}/+")] = 1;
            }

            return;
        }

        if (Unanswered >= 1)
        {
            _unanswered["dropped/+"] = 1;
        }

        if (Unanswered >= 2)
        {
            _unanswered["sensors/0/+"] = 1;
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
        MqttWireReconnectingClient.SessionSnapshot(_subscriptions, _unanswered);

    /// <summary>
    /// Notes the remembered filters with a request that had no answer, as the end of a connection does before it
    /// notes what the server may keep.
    /// </summary>
    /// <returns>
    /// The filters, or <see langword="null"/> for none, so that the work is not optimized away.
    /// </returns>
    [Benchmark]
    public List<string>? Reconnecting_UnconfirmedFilters() =>
        MqttWireReconnectingClient.UnconfirmedFilters(_subscriptions, _unanswered);
}
