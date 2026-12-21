using Microsoft.Extensions.Time.Testing;
using MqttWire.Server;

namespace MqttWire.Tests.Server;

/// <summary>
/// The steps the tests of the retained message store repeat: a router that has loaded its store, a message of one
/// byte set or cleared, and the clock moved on one second at a time with the writer let run at each.
/// </summary>
internal static class RetainedSteps
{
    /// <summary>
    /// Makes a router over a store and a clock, and loads the store.
    /// </summary>
    /// <param name="store">
    /// The store; it notes the router, and the clock as the moment of each save.
    /// </param>
    /// <param name="clock">
    /// The router's clock.
    /// </param>
    /// <param name="options">
    /// The options; the store is set on them.
    /// </param>
    /// <returns>
    /// The router, loaded.
    /// </returns>
    public static async Task<MqttTopicRouter> LoadedRouterAsync(this RecordingStore store, FakeTimeProvider clock,
        MqttTopicRouterOptions? options = null)
    {
        options ??= new MqttTopicRouterOptions();
        options.RetainedMessageStore = store;
        MqttTopicRouter router = new(options, clock);
        store.Router = router;
        store.Clock = clock;
        await router.LoadRetainedAsync().Within("the load");
        return router;
    }

    /// <summary>
    /// Retains a QoS 0 message of one byte.
    /// </summary>
    /// <param name="router">
    /// The router.
    /// </param>
    /// <param name="topic">
    /// The topic.
    /// </param>
    /// <param name="payload">
    /// The byte.
    /// </param>
    /// <param name="lifetime">
    /// The lifetime, or <see langword="null"/>.
    /// </param>
    /// <returns>
    /// What the router answered.
    /// </returns>
    public static MqttRetainResult Set(this MqttTopicRouter router, string topic, byte payload,
        TimeSpan? lifetime = null) =>
        router.Retain(MqttTopic.Create(topic), [payload], MqttQoS.AtMostOnce, lifetime);

    /// <summary>
    /// Clears the retained message of a topic.
    /// </summary>
    /// <param name="router">
    /// The router.
    /// </param>
    /// <param name="topic">
    /// The topic.
    /// </param>
    /// <returns>
    /// What the router answered.
    /// </returns>
    public static MqttRetainResult Clear(this MqttTopicRouter router, string topic) =>
        router.Retain(MqttTopic.Create(topic), [], MqttQoS.AtMostOnce);

    /// <summary>
    /// Gives the first byte of the payload the store holds for a topic.
    /// </summary>
    /// <param name="store">
    /// The store.
    /// </param>
    /// <param name="topic">
    /// The topic.
    /// </param>
    /// <returns>
    /// The byte, or <see langword="null"/> when the store holds no record of the topic.
    /// </returns>
    public static byte? PayloadOf(this RecordingStore store, string topic) =>
        store.Records.TryGetValue(RecordingStore.Key(topic), out MqttRetainedRecord record)
            ? record.Payload.Span[0]
            : null;

    /// <summary>
    /// Moves the clock on one second at a time, and lets the writer run to its end after each.
    /// </summary>
    /// <param name="clock">
    /// The clock.
    /// </param>
    /// <param name="store">
    /// The store, whose router's writer is waited for.
    /// </param>
    /// <param name="seconds">
    /// The seconds.
    /// </param>
    /// <returns>
    /// A task that completes when the clock has moved on and the writer has ended.
    /// </returns>
    public static async Task AdvanceAsync(this FakeTimeProvider clock, RecordingStore store, int seconds)
    {
        await store.WhenIdleAsync("before the clock moves");
        for (int i = 0; i < seconds; i++)
        {
            clock.Advance(TimeSpan.FromSeconds(1));
            await store.WhenIdleAsync("after the clock moved");
        }
    }
}
