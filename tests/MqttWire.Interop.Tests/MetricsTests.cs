using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Net;
using System.Net.Http;
using Microsoft.Extensions.DependencyInjection;
using MQTTnet;
using MQTTnet.Protocol;

namespace MqttWire.Interop.Tests;

/// <summary>
/// Proves the server's metrics over Kestrel on loopback (the design of metrics, 9.1 item 10): a host built with
/// <c>AddMqttWireServer</c> reports a real client's connection, its messages and its end, and a request that is no MQTT
/// WebSocket is counted nowhere. Other tests of the assembly run servers at the same time, so each test listens only
/// to the meter whose <see cref="Meter.Scope"/> is its own host's factory; and of that factory's meters, ASP.NET
/// Core's among them, only to MqttWire's.
/// </summary>
public sealed class MetricsTests
{
    /// <summary>
    /// The name of the server's meter.
    /// </summary>
    private const string MeterName = "MqttWire.Server";

    /// <summary>
    /// The name of the number of open connections.
    /// </summary>
    private const string Active = "mqttwire.server.connection.active";

    /// <summary>
    /// The name of the histogram of the ends.
    /// </summary>
    private const string Duration = "mqttwire.server.connection.duration";

    /// <summary>
    /// The name of the count of the messages.
    /// </summary>
    private const string Messages = "mqttwire.server.messages";

    /// <summary>
    /// The name of the count of the bytes.
    /// </summary>
    private const string Bytes = "mqttwire.server.network.io";

    /// <summary>
    /// The name of the messages that wait in the outgoing queues.
    /// </summary>
    private const string QueueLength = "mqttwire.server.queue.length";

    /// <summary>
    /// The fail-safe wait for something that is expected to happen; a passing test never waits this long.
    /// </summary>
    private static readonly TimeSpan s_failSafe = ServerHost.FailSafe;

    /// <summary>
    /// Proves that the host reports what an MQTTnet client does: one open connection once it is connected, one
    /// message received after a publish at QoS 1, bytes counted both ways, and after its DISCONNECT no open connection
    /// and one end with the reason <c>client_disconnected</c>.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Host_OfAddMqttWireServer_ReportsAConnectionItsMessagesAndItsEnd()
    {
        // Arrange
        await using ServerHost host = await ServerHost.StartAsync();
        using Recorder recorder = new(host.Services.GetRequiredService<IMeterFactory>());
        IMqttClient client = await host.ConnectMqttNetClientAsync("metrics-1");
        double activeWhileConnected = recorder.Collect().Single(static measured => measured.Instrument == Active).Value;

        // Act
        MqttClientPublishResult published = await client.PublishAsync(new MqttApplicationMessageBuilder()
            .WithTopic("m/1").WithPayload("hi").WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce)
            .Build()).WaitAsync(s_failSafe);
        List<Recorded> afterThePublish = recorder.Collect();
        await client.DisconnectAsync().WaitAsync(s_failSafe);
        await recorder.WaitUntilAsync(static collected =>
            collected.Single(static measured => measured.Instrument == Active).Value == 0, "No open connection");

        // Assert
        published.ReasonCode.ShouldBe(MqttClientPublishReasonCode.Success);
        activeWhileConnected.ShouldBe(1);
        ValueOf(afterThePublish, Messages, "receive").ShouldBe(1);
        ValueOf(afterThePublish, Bytes, "receive").ShouldBeGreaterThan(0);
        ValueOf(afterThePublish, Bytes, "transmit").ShouldBeGreaterThan(0);
        Recorded end = recorder.Pushed().ShouldHaveSingleItem();
        end.Instrument.ShouldBe(Duration);
        end.Tag.ShouldBe("client_disconnected");
        end.Value.ShouldBeGreaterThanOrEqualTo(0);
    }

    /// <summary>
    /// Proves that a plain GET of the endpoint, which is answered with HTTP 400, changes no instrument: nothing is
    /// recorded, and a collection gives what it gave before. The test waits for a sweep to have measured the queues
    /// first, so that their instruments report before the request as after it.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Request_ThatIsNoMqttWebSocket_CountsNowhere()
    {
        // Arrange
        await using ServerHost host = await ServerHost.StartAsync();
        using Recorder recorder = new(host.Services.GetRequiredService<IMeterFactory>());
        await recorder.WaitUntilAsync(static collected =>
            collected.Exists(static measured => measured.Instrument == QueueLength), "A sweep that measured the queues");
        List<Recorded> before = recorder.Collect();
        using HttpClient http = new();

        // Act: the 400 goes out only once the endpoint has returned, so a count the endpoint made would be there
        // before the client sees the response, and the collection after it would have it.
        using HttpResponseMessage response =
            await http.GetAsync(new Uri(host.BaseUri, "/mqtt")).WaitAsync(s_failSafe);
        List<Recorded> after = recorder.Collect();

        // Assert
        response.StatusCode.ShouldBe(HttpStatusCode.BadRequest);
        recorder.Pushed().ShouldBeEmpty();
        after.ShouldBe(before);
        before.ShouldNotContain(static measured => measured.Value != 0);
    }

    /// <summary>
    /// Finds the value of an instrument with a direction in a collection.
    /// </summary>
    /// <param name="collected">
    /// The collection.
    /// </param>
    /// <param name="instrument">
    /// The name of the instrument.
    /// </param>
    /// <param name="direction">
    /// <c>receive</c> or <c>transmit</c>.
    /// </param>
    /// <returns>
    /// The value.
    /// </returns>
    private static double ValueOf(List<Recorded> collected, string instrument, string direction) =>
        collected.Single(measured => measured.Instrument == instrument && measured.Tag == direction).Value;

    /// <summary>
    /// One measurement a <see cref="Recorder"/> kept: the instrument, the value, and the value of its one tag, the
    /// direction or the reason, or <see langword="null"/> for none. Two are equal when all three are.
    /// </summary>
    /// <param name="Instrument">
    /// The name of the instrument.
    /// </param>
    /// <param name="Value">
    /// The value, as a <see cref="double"/> whatever the instrument's type.
    /// </param>
    /// <param name="Tag">
    /// The value of the measurement's first tag, or <see langword="null"/> for none.
    /// </param>
    private readonly record struct Recorded(string Instrument, double Value, string? Tag);

    /// <summary>
    /// A started listener for the instruments of the server's meter of one factory, which keeps what they measure: what
    /// <c>Add</c> and <c>Record</c> give, from any thread, and what the observable instruments give when
    /// <see cref="Collect"/> asks them.
    /// </summary>
    private sealed class Recorder : IDisposable
    {
        /// <summary>
        /// Guards <see cref="_pushed"/> and <see cref="_collected"/>.
        /// </summary>
        private readonly Lock _gate = new();

        /// <summary>
        /// What <c>Add</c> and <c>Record</c> gave, oldest first.
        /// </summary>
        private readonly List<Recorded> _pushed = [];

        /// <summary>
        /// What the collection in progress gave.
        /// </summary>
        private readonly List<Recorded> _collected = [];

        /// <summary>
        /// The listener, started.
        /// </summary>
        private readonly MeterListener _listener;

        /// <summary>
        /// Starts listening to the instruments, those published already and those published later, whose meter is
        /// <see cref="MeterName"/> and has <paramref name="scope"/> as its <see cref="Meter.Scope"/>.
        /// </summary>
        /// <param name="scope">
        /// The factory whose meters are listened to.
        /// </param>
        public Recorder(IMeterFactory scope)
        {
            _listener = new MeterListener
            {
                InstrumentPublished = (instrument, listener) =>
                {
                    if (instrument.Meter.Name == MeterName && ReferenceEquals(instrument.Meter.Scope, scope))
                    {
                        listener.EnableMeasurementEvents(instrument);
                    }
                },
            };
            _listener.SetMeasurementEventCallback<int>((instrument, value, tags, _) => Keep(instrument, value, tags));
            _listener.SetMeasurementEventCallback<long>((instrument, value, tags, _) => Keep(instrument, value, tags));
            _listener.SetMeasurementEventCallback<double>((instrument, value, tags, _) => Keep(instrument, value, tags));
            _listener.Start();
        }

        /// <summary>
        /// Lists what <c>Add</c> and <c>Record</c> gave so far.
        /// </summary>
        /// <returns>
        /// The measurements, oldest first; a copy.
        /// </returns>
        public List<Recorded> Pushed()
        {
            lock (_gate)
            {
                return [.. _pushed];
            }
        }

        /// <summary>
        /// Asks every observable instrument listened to for its values, once. One collection at a time: the tests
        /// collect from one thread.
        /// </summary>
        /// <returns>
        /// What this collection gave, in the order the instruments gave it; a copy.
        /// </returns>
        public List<Recorded> Collect()
        {
            lock (_gate)
            {
                _collected.Clear();
            }

            _listener.RecordObservableInstruments();
            lock (_gate)
            {
                return [.. _collected];
            }
        }

        /// <summary>
        /// Collects again and again, a few milliseconds apart, until a collection satisfies a condition.
        /// </summary>
        /// <param name="condition">
        /// The condition on a collection.
        /// </param>
        /// <param name="what">
        /// What is waited for, for the message of a failure.
        /// </param>
        /// <returns>
        /// A task that completes when a collection satisfied the condition.
        /// </returns>
        /// <exception cref="TimeoutException">
        /// No collection satisfied it within <see cref="ServerHost.FailSafe"/>.
        /// </exception>
        public async Task WaitUntilAsync(Func<List<Recorded>, bool> condition, string what)
        {
            Stopwatch waited = Stopwatch.StartNew();
            while (!condition(Collect()))
            {
                if (waited.Elapsed > s_failSafe)
                {
                    throw new TimeoutException($"{what} did not come within {s_failSafe}.");
                }

                await Task.Delay(10);
            }
        }

        /// <summary>
        /// Stops listening.
        /// </summary>
        public void Dispose() => _listener.Dispose();

        /// <summary>
        /// Keeps a measurement: with the collected ones when its instrument is observable, with the pushed ones
        /// otherwise.
        /// </summary>
        /// <param name="instrument">
        /// The instrument that measured.
        /// </param>
        /// <param name="value">
        /// The value.
        /// </param>
        /// <param name="tags">
        /// The tags; the value of the first is kept.
        /// </param>
        private void Keep(Instrument instrument, double value, ReadOnlySpan<KeyValuePair<string, object?>> tags)
        {
            Recorded recorded = new(instrument.Name, value, tags.IsEmpty ? null : tags[0].Value as string);
            lock (_gate)
            {
                (instrument.IsObservable ? _collected : _pushed).Add(recorded);
            }
        }
    }
}
