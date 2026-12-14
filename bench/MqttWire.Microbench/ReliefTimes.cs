using System.Globalization;

namespace MqttWire.Microbench;

/// <summary>
/// The times <see cref="TotalLimitReliefContentionBenchmarks"/> measures inside one invocation, which
/// BenchmarkDotNet, measuring the invocation as a whole, cannot: how long the sender that evicts took, when the
/// senders that waited for it had finished, and their slowest sends. The benchmark runs in a process of its own, so
/// it leaves them in a file of the temporary folder, one for each of its cases, and the program that started the run
/// reads them from there for its table (<see cref="ReliefTimesColumn"/>).
/// </summary>
internal static class ReliefTimes
{
    /// <summary>
    /// The index, among the values of a case, of the median time of the evicting sender's one <c>TrySend</c>.
    /// </summary>
    public const int EvictingSend = 0;

    /// <summary>
    /// The index of the median time from the start until the last waiting sender's last send had returned.
    /// </summary>
    public const int WaitersDone = 1;

    /// <summary>
    /// The index of the median, over the invocations, of the 99th percentile of the waiting senders' sends.
    /// </summary>
    public const int WaiterP99 = 2;

    /// <summary>
    /// The index of the median, over the invocations, of the slowest of the waiting senders' sends.
    /// </summary>
    public const int WaiterMax = 3;

    /// <summary>
    /// How many values a case has.
    /// </summary>
    public const int Count = 4;

    /// <summary>
    /// Writes the values of one case, in nanoseconds, replacing those of an earlier run.
    /// </summary>
    /// <param name="queues">
    /// The case's number of queues.
    /// </param>
    /// <param name="runtime">
    /// The major version of the runtime the case ran on.
    /// </param>
    /// <param name="nanoseconds">
    /// The values, indexed by the constants of this class.
    /// </param>
    public static void Write(int queues, int runtime, ReadOnlySpan<double> nanoseconds)
    {
        string path = GetPath(queues, runtime);
        Directory.CreateDirectory(Path.GetDirectoryName(path) ?? Path.GetTempPath());
        string[] fields = new string[nanoseconds.Length];
        for (int i = 0; i < fields.Length; i++)
        {
            fields[i] = nanoseconds[i].ToString("R", CultureInfo.InvariantCulture);
        }

        File.WriteAllText(path, string.Join(' ', fields));
    }

    /// <summary>
    /// Reads the values of one case, unless they are left over from an earlier run.
    /// </summary>
    /// <param name="queues">
    /// The case's number of queues.
    /// </param>
    /// <param name="runtime">
    /// The major version of the runtime the case ran on.
    /// </param>
    /// <param name="notBefore">
    /// When this run began: a file written before it is another run's, and is not read.
    /// </param>
    /// <param name="nanoseconds">
    /// The values, indexed by the constants of this class; empty when the result is <see langword="false"/>.
    /// </param>
    /// <returns>
    /// <see langword="false"/> when the case left no values in this run, or the file cannot be read as them.
    /// </returns>
    public static bool TryRead(int queues, int runtime, DateTime notBefore, out double[] nanoseconds)
    {
        nanoseconds = [];
        string path = GetPath(queues, runtime);
        if (!File.Exists(path) || File.GetLastWriteTimeUtc(path) < notBefore)
        {
            return false;
        }

        string[] fields = File.ReadAllText(path).Split(' ', StringSplitOptions.RemoveEmptyEntries);
        if (fields.Length != Count)
        {
            return false;
        }

        double[] values = new double[Count];
        for (int i = 0; i < Count; i++)
        {
            if (!double.TryParse(fields[i], NumberStyles.Float, CultureInfo.InvariantCulture, out values[i]))
            {
                return false;
            }
        }

        nanoseconds = values;
        return true;
    }

    /// <summary>
    /// Gets the file of one case.
    /// </summary>
    /// <param name="queues">
    /// The case's number of queues.
    /// </param>
    /// <param name="runtime">
    /// The major version of the runtime the case ran on.
    /// </param>
    /// <returns>
    /// The path, in a folder of the benchmarks' own under the temporary folder.
    /// </returns>
    private static string GetPath(int queues, int runtime) => Path.Combine(Path.GetTempPath(), "MqttWire.Microbench",
        string.Create(CultureInfo.InvariantCulture, $"relief-times-{queues}-net{runtime}.txt"));
}
