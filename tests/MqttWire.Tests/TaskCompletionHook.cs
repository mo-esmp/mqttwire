using System.Diagnostics.Tracing;

namespace MqttWire.Tests;

/// <summary>
/// Calls a test at the last moment before a task completes, on the thread that completes it, so that a test can
/// prove what is true at that moment without racing that thread.
/// </summary>
/// <remarks>
/// <para>
/// It listens to the runtime's own task events: the thread that completes a task with a result or with an exception
/// writes <c>TraceOperationEnd</c> with the task's identifier before it changes the task's state. A task that ends
/// cancelled writes it after the change, so this hook is of no use for one.
/// </para>
/// <para>
/// That order is the runtime's and not a documented promise, so a test asserts <see cref="Ran"/> and that the task
/// was not yet complete when it was called: on a runtime that writes the event elsewhere, or not at all, the test
/// then fails instead of proving nothing.
/// </para>
/// <para>
/// The listener is the process's while it lives: it sees the events of every task of every test running beside this
/// one, and ignores them. It is disposed with the test.
/// </para>
/// </remarks>
/// <param name="task">
/// The task, not yet complete.
/// </param>
/// <param name="beforeCompletion">
/// Called once, on the completing thread, before the task's state changes. An exception it throws is lost.
/// </param>
internal sealed class TaskCompletionHook(Task task, Action beforeCompletion) : EventListener
{
    /// <summary>
    /// The name of the runtime's event source for tasks.
    /// </summary>
    private const string TaskEventSource = "System.Threading.Tasks.TplEventSource";

    /// <summary>
    /// The keyword of the events that follow an operation from its start to its end.
    /// </summary>
    private const EventKeywords AsyncCausalityOperation = (EventKeywords)8;

    /// <summary>
    /// The identifier of <c>TraceOperationEnd</c>, whose first value is the task's identifier.
    /// </summary>
    private const int TraceOperationEnd = 15;

    /// <summary>
    /// The identifier of the task watched. Read before the base constructor runs, which already hands this
    /// listener the event sources that exist.
    /// </summary>
    private readonly int _taskId = task.Id;

    /// <summary>
    /// What to call, until it was called.
    /// </summary>
    private Action? _beforeCompletion = beforeCompletion;

    /// <summary>
    /// Whether the call was made.
    /// </summary>
    private volatile bool _ran;

    /// <summary>
    /// Gets a value indicating whether the task's end was seen and the test was called.
    /// </summary>
    public bool Ran => _ran;

    /// <summary>
    /// Turns on the task events when the runtime's task event source appears.
    /// </summary>
    /// <param name="eventSource">
    /// An event source of the process.
    /// </param>
    protected override void OnEventSourceCreated(EventSource eventSource)
    {
        if (string.Equals(eventSource.Name, TaskEventSource, StringComparison.Ordinal))
        {
            EnableEvents(eventSource, EventLevel.Informational, AsyncCausalityOperation);
        }
    }

    /// <summary>
    /// Calls the test when the event is the end of the task watched.
    /// </summary>
    /// <param name="eventData">
    /// An event of the task event source, written by the thread it is about.
    /// </param>
    protected override void OnEventWritten(EventWrittenEventArgs eventData)
    {
        if (eventData.EventId != TraceOperationEnd
            || eventData.Payload is not [int taskId, ..]
            || taskId != _taskId)
        {
            return;
        }

        Action? call = Interlocked.Exchange(ref _beforeCompletion, null);
        if (call is null)
        {
            return;
        }

        call();
        _ran = true;
    }
}
