using System.Diagnostics;
using System.Runtime.CompilerServices;

namespace MqttWire.Tests;

/// <summary>
/// Bounds the waits of the tests, so that a run that never ends fails its test with a timeout instead of hanging the
/// whole suite. The bound is generous and is reached only by a broken run: no outcome depends on it, and it never makes
/// a slow test pass.
/// </summary>
internal static class BoundedWaits
{
    /// <summary>
    /// How long a test waits for anything before it fails.
    /// </summary>
    public static readonly TimeSpan Limit = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Waits for a task, at most <see cref="Limit"/>.
    /// </summary>
    /// <param name="task">
    /// The task.
    /// </param>
    /// <param name="what">
    /// What the task is, for the message of the timeout, for example "the connection's run".
    /// </param>
    /// <returns>
    /// A task that completes as <paramref name="task"/> does.
    /// </returns>
    /// <exception cref="TimeoutException">
    /// The task did not complete within <see cref="Limit"/>; the message names what was awaited.
    /// </exception>
    public static async Task Within(this Task task, string what)
    {
        try
        {
            await task.WaitAsync(Limit);
        }
        catch (TimeoutException exception) when (!task.IsCompleted)
        {
            throw new TimeoutException($"{what} did not complete within {Limit.TotalSeconds} seconds.", exception);
        }
    }

    /// <summary>
    /// Waits for a task and its result, at most <see cref="Limit"/>.
    /// </summary>
    /// <typeparam name="T">
    /// The type of the result.
    /// </typeparam>
    /// <param name="task">
    /// The task.
    /// </param>
    /// <param name="what">
    /// What the task is, for the message of the timeout.
    /// </param>
    /// <returns>
    /// The task's result.
    /// </returns>
    /// <exception cref="TimeoutException">
    /// The task did not complete within <see cref="Limit"/>; the message names what was awaited.
    /// </exception>
    public static async Task<T> Within<T>(this Task<T> task, string what)
    {
        await ((Task)task).Within(what);
        return await task;
    }

    /// <summary>
    /// Waits for a thread to end, at most <see cref="Limit"/>.
    /// </summary>
    /// <param name="thread">
    /// The thread, started.
    /// </param>
    /// <param name="what">
    /// What the thread does, for the message of the timeout.
    /// </param>
    /// <exception cref="TimeoutException">
    /// The thread did not end within <see cref="Limit"/>.
    /// </exception>
    public static void JoinWithin(this Thread thread, string what)
    {
        if (!thread.Join(Limit))
        {
            throw new TimeoutException($"{what} did not end within {Limit.TotalSeconds} seconds.");
        }
    }

    /// <summary>
    /// Waits until an object that the caller no longer references has been collected, at most <see cref="Limit"/>.
    /// It collects more than once, with a short pause between: the thread that handed the object over may still be
    /// on its way out of the method that held it when the caller is already here.
    /// </summary>
    /// <typeparam name="T">
    /// The type of the object.
    /// </typeparam>
    /// <param name="reference">
    /// The weak reference to the object.
    /// </param>
    /// <returns>
    /// <see langword="true"/> once the object has been collected; <see langword="false"/> when something still
    /// held it after <see cref="Limit"/>.
    /// </returns>
    public static async Task<bool> IsCollectedWithinLimit<T>(this WeakReference<T> reference)
        where T : class
    {
        long started = Stopwatch.GetTimestamp();
        while (IsAliveAfterCollecting(reference))
        {
            if (Stopwatch.GetElapsedTime(started) > Limit)
            {
                return false;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(10));
        }

        return true;
    }

    /// <summary>
    /// Collects, and says whether the object is still there. In a method of its own that is not inlined, so that
    /// the reference the question itself takes is gone before the next collection.
    /// </summary>
    /// <typeparam name="T">
    /// The type of the object.
    /// </typeparam>
    /// <param name="reference">
    /// The weak reference to the object.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the object survived the collection.
    /// </returns>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static bool IsAliveAfterCollecting<T>(WeakReference<T> reference)
        where T : class
    {
        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();
        return reference.TryGetTarget(out _);
    }
}
