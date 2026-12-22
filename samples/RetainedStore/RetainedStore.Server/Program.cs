using MqttWire.Server;

namespace RetainedStore.Server;

/// <summary>
/// The state server: MqttWire's connection server with <see cref="StateHandler"/> at <c>/mqtt</c>, whose router keeps
/// its retained messages in a SQLite file. It is a class rather than top-level statements so that the tests, which
/// reference the sample, see no <c>Program</c> in the global namespace.
/// </summary>
internal static class Program
{
    /// <summary>
    /// Opens the store, loads the router before the server takes connections, runs until shut down, and stops the
    /// saving in a <c>finally</c>, so that a start that fails after the load still ends it.
    /// </summary>
    /// <param name="args">
    /// The command line; <c>--ConnectionStrings:Retained "Data Source=...;Default Timeout=5"</c> names the file.
    /// </param>
    /// <returns>
    /// A task that completes when the server has stopped and the store is closed.
    /// </returns>
    public static async Task Main(string[] args)
    {
        WebApplicationBuilder builder = WebApplication.CreateBuilder(args);
        string connectionString = builder.Configuration.GetConnectionString("Retained")
            ?? "Data Source=retained.db;Default Timeout=5";
        await using SqliteRetainedMessageStore store = new(connectionString);
        MqttTopicRouter router = new(new MqttTopicRouterOptions { RetainedMessageStore = store });
        builder.Services.AddSingleton(router);
        builder.Services.AddMqttWireServer<StateHandler>();

        await using WebApplication app = builder.Build();

        // UseWebSockets must come before the MQTT endpoint.
        app.UseWebSockets();
        app.MapMqttWire("/mqtt");

        int loaded = await router.LoadRetainedAsync();
        app.Logger.LogInformation("Loaded {Count} retained messages.", loaded);
        try
        {
            await app.StartAsync();
            await app.WaitForShutdownAsync();
        }
        finally
        {
            // From here the router never calls the store again, and the store is closed after it.
            using CancellationTokenSource limit = new(TimeSpan.FromSeconds(10));
            int unsaved = await router.StopRetainedAsync(limit.Token);
            if (unsaved != 0)
            {
                app.Logger.LogWarning("{Count} retained messages were not saved.", unsaved);
            }
        }
    }
}
