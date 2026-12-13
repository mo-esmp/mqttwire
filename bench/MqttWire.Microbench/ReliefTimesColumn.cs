using System.Diagnostics;
using System.Globalization;
using BenchmarkDotNet.Columns;
using BenchmarkDotNet.Reports;
using BenchmarkDotNet.Running;

namespace MqttWire.Microbench;

/// <summary>
/// A column of BenchmarkDotNet's table that shows one of the times <see cref="TotalLimitReliefContentionBenchmarks"/>
/// measured inside its invocations (<see cref="ReliefTimes"/>), in microseconds. It is filled in the program that
/// started the run, from the file the case's own process left; a case that left none in this run shows "?".
/// </summary>
/// <param name="name">
/// The column's heading.
/// </param>
/// <param name="index">
/// Which of the case's values the column shows: a constant of <see cref="ReliefTimes"/>.
/// </param>
/// <param name="legend">
/// What the column means, for the table's legend.
/// </param>
internal sealed class ReliefTimesColumn(string name, int index, string legend) : IColumn
{
    /// <summary>
    /// When this program started: values written before it belong to an earlier run.
    /// </summary>
    private static readonly DateTime s_started = Process.GetCurrentProcess().StartTime.ToUniversalTime();

    /// <summary>
    /// Gets the column's identifier, unique among the columns.
    /// </summary>
    public string Id => $"{nameof(ReliefTimesColumn)}.{name}";

    /// <summary>
    /// Gets the column's heading.
    /// </summary>
    public string ColumnName => name;

    /// <summary>
    /// Gets a value indicating whether the column is shown even when every value is the same: it is.
    /// </summary>
    public bool AlwaysShow => true;

    /// <summary>
    /// Gets where the column stands in the table: among the custom columns.
    /// </summary>
    public ColumnCategory Category => ColumnCategory.Custom;

    /// <summary>
    /// Gets the column's place among those of its category: in the order of <see cref="ReliefTimes"/>.
    /// </summary>
    public int PriorityInCategory => index;

    /// <summary>
    /// Gets a value indicating whether the values are numbers, for the table's alignment.
    /// </summary>
    public bool IsNumeric => true;

    /// <summary>
    /// Gets the unit BenchmarkDotNet would convert the values with: none, since they carry their own.
    /// </summary>
    public UnitType UnitType => UnitType.Dimensionless;

    /// <summary>
    /// Gets what the column means.
    /// </summary>
    public string Legend => legend;

    /// <summary>
    /// Tells whether a value is the column's default, which BenchmarkDotNet hides: none is.
    /// </summary>
    /// <param name="summary">
    /// The run's summary.
    /// </param>
    /// <param name="benchmarkCase">
    /// The case.
    /// </param>
    /// <returns>
    /// <see langword="false"/>.
    /// </returns>
    public bool IsDefault(Summary summary, BenchmarkCase benchmarkCase) => false;

    /// <summary>
    /// Tells whether the column can be shown: always.
    /// </summary>
    /// <param name="summary">
    /// The run's summary.
    /// </param>
    /// <returns>
    /// <see langword="true"/>.
    /// </returns>
    public bool IsAvailable(Summary summary) => true;

    /// <summary>
    /// Gets the case's value, in the table's style.
    /// </summary>
    /// <param name="summary">
    /// The run's summary.
    /// </param>
    /// <param name="benchmarkCase">
    /// The case.
    /// </param>
    /// <param name="style">
    /// The table's style; not used, the value carries its own unit.
    /// </param>
    /// <returns>
    /// The value in microseconds, or "?" when the case left none in this run.
    /// </returns>
    public string GetValue(Summary summary, BenchmarkCase benchmarkCase, SummaryStyle style) =>
        GetValue(summary, benchmarkCase);

    /// <summary>
    /// Gets the case's value.
    /// </summary>
    /// <param name="summary">
    /// The run's summary.
    /// </param>
    /// <param name="benchmarkCase">
    /// The case.
    /// </param>
    /// <returns>
    /// The value in microseconds, or "?" when the case left none in this run.
    /// </returns>
    public string GetValue(Summary summary, BenchmarkCase benchmarkCase)
    {
        if (benchmarkCase.Parameters[nameof(TotalLimitReliefContentionBenchmarks.Queues)] is not int queues
            || !ReliefTimes.TryRead(queues, GetRuntime(benchmarkCase), s_started, out double[] nanoseconds))
        {
            return "?";
        }

        return string.Create(CultureInfo.InvariantCulture, $"{nanoseconds[index] / 1_000:N1} us");
    }

    /// <summary>
    /// Gets the major version of the runtime a case ran on: the one its job's toolchain names (".NET 11.0"), or
    /// this program's own for a job without one.
    /// </summary>
    /// <param name="benchmarkCase">
    /// The case.
    /// </param>
    /// <returns>
    /// The major version.
    /// </returns>
    private static int GetRuntime(BenchmarkCase benchmarkCase)
    {
        string? toolchain = benchmarkCase.Job.Infrastructure.Toolchain?.Name;
        if (toolchain is null)
        {
            return Environment.Version.Major;
        }

        return toolchain.Contains("11.", StringComparison.Ordinal) ? 11 : 10;
    }
}
