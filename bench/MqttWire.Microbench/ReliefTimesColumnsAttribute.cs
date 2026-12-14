using BenchmarkDotNet.Configs;

namespace MqttWire.Microbench;

/// <summary>
/// Adds to the table of a benchmark class the columns of the times it measured inside its invocations
/// (<see cref="ReliefTimesColumn"/>): the evicting sender's send, when the waiting senders had finished, and the
/// 99th percentile and the slowest of their sends.
/// </summary>
[AttributeUsage(AttributeTargets.Class)]
internal sealed class ReliefTimesColumnsAttribute : Attribute, IConfigSource
{
    /// <summary>
    /// Gets the configuration that adds the columns.
    /// </summary>
    public IConfig Config { get; } = ManualConfig.CreateEmpty().AddColumn(
        new ReliefTimesColumn("Evicting send", ReliefTimes.EvictingSend,
            "Median time of the one TrySend that evicts, its link work included"),
        new ReliefTimesColumn("Waiters done", ReliefTimes.WaitersDone,
            "Median time from the start until the last waiting sender's last TrySend had returned"),
        new ReliefTimesColumn("Waiter P99", ReliefTimes.WaiterP99,
            "Median over the invocations of the 99th percentile of one waiting sender's TrySend"),
        new ReliefTimesColumn("Waiter max", ReliefTimes.WaiterMax,
            "Median over the invocations of the slowest TrySend of a waiting sender"));
}
