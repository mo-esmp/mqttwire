using System.Globalization;
using System.Text;
using MQTTnet;
using MQTTnet.Formatter;
using MQTTnet.Protocol;

namespace MqttWire.MqttNetWorker;

/// <summary>
/// An MQTTnet client as a process of its own, for the MQTT.js interop (<c>tests/interop-js</c>), which puts MQTT.js
/// clients and MQTTnet clients in one test: it connects to <c>--url</c> over a WebSocket as <c>--client-id</c>, with
/// MQTT 5, subscribes to <c>--filter</c> at <c>--qos</c>, and prints <c>READY</c> on standard output once the SUBACK
/// granted it. Then it prints <c>MESSAGE &lt;payload&gt;</c> for each message it receives, the payload as UTF-8 on one
/// line, and disconnects and ends when it reads the line <c>STOP</c> on standard input, or when that input ends.
/// </summary>
public static class Program
{
    /// <summary>
    /// The line on standard input that ends the worker.
    /// </summary>
    private const string StopCommand = "STOP";

    /// <summary>
    /// How long the connect and the subscribe may each take.
    /// </summary>
    private static readonly TimeSpan s_failSafe = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Runs the worker.
    /// </summary>
    /// <param name="args">
    /// <c>--url &lt;ws://…&gt; --client-id &lt;id&gt; --filter &lt;filter&gt; [--qos 0|1|2]</c>.
    /// </param>
    /// <returns>
    /// 0 when it ran and ended on <c>STOP</c>; 1 when the arguments are wrong, or the connect or the subscribe was
    /// refused or failed, with the reason on standard error.
    /// </returns>
    public static async Task<int> Main(string[] args)
    {
        string? url = Argument(args, "--url");
        string? clientId = Argument(args, "--client-id");
        string? filter = Argument(args, "--filter");
        if (url is null || clientId is null || filter is null
            || !TryReadQoS(Argument(args, "--qos"), out MqttQualityOfServiceLevel qos))
        {
            await Console.Error.WriteLineAsync("Usage: --url <ws://...> --client-id <id> --filter <filter> [--qos 0|1|2]")
                .ConfigureAwait(false);
            return 1;
        }

        using IMqttClient client = new MqttClientFactory().CreateMqttClient();
        client.ApplicationMessageReceivedAsync += static received =>
        {
            Console.Out.WriteLine("MESSAGE " + Encoding.UTF8.GetString(received.ApplicationMessage.Payload));
            return Task.CompletedTask;
        };
        try
        {
            if (!await ConnectAndSubscribeAsync(client, url, clientId, filter, qos).ConfigureAwait(false))
            {
                return 1;
            }
        }
        catch (Exception exception) when (exception is MQTTnet.Exceptions.MqttCommunicationException
            or TimeoutException or OperationCanceledException)
        {
            await Console.Error.WriteLineAsync($"The worker {clientId} failed: {exception.Message}").ConfigureAwait(false);
            return 1;
        }

        Console.Out.WriteLine("READY");
        while (await Console.In.ReadLineAsync().ConfigureAwait(false) is { } line
            && !string.Equals(line, StopCommand, StringComparison.Ordinal))
        {
            // Anything else on standard input is ignored.
        }

        await client.DisconnectAsync().ConfigureAwait(false);
        return 0;
    }

    /// <summary>
    /// Reads the value of <c>--qos</c>.
    /// </summary>
    /// <param name="value">
    /// The value given, or <see langword="null"/> when the option was left out.
    /// </param>
    /// <param name="qos">
    /// The QoS read; QoS 1 when the option was left out.
    /// </param>
    /// <returns>
    /// <see langword="false"/> when the value is not 0, 1 or 2; <paramref name="qos"/> is then QoS 0 and means
    /// nothing.
    /// </returns>
    private static bool TryReadQoS(string? value, out MqttQualityOfServiceLevel qos)
    {
        if (value is null)
        {
            qos = MqttQualityOfServiceLevel.AtLeastOnce;
            return true;
        }

        if (int.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out int level) && level is >= 0 and <= 2)
        {
            qos = (MqttQualityOfServiceLevel)level;
            return true;
        }

        qos = MqttQualityOfServiceLevel.AtMostOnce;
        return false;
    }

    /// <summary>
    /// Connects the client and subscribes it, each within the fail-safe.
    /// </summary>
    /// <param name="client">
    /// The client, not connected.
    /// </param>
    /// <param name="url">
    /// The WebSocket URL of the MQTT endpoint.
    /// </param>
    /// <param name="clientId">
    /// The client id.
    /// </param>
    /// <param name="filter">
    /// The filter to subscribe to.
    /// </param>
    /// <param name="qos">
    /// The QoS to ask for.
    /// </param>
    /// <returns>
    /// <see langword="false"/> when the server refused the connect or did not grant the subscription, with the
    /// reason written to standard error.
    /// </returns>
    /// <exception cref="TimeoutException">
    /// The connect or the subscribe took longer than the fail-safe.
    /// </exception>
    private static async Task<bool> ConnectAndSubscribeAsync(IMqttClient client, string url, string clientId,
        string filter, MqttQualityOfServiceLevel qos)
    {
        MqttClientOptions options = new MqttClientOptionsBuilder()
            .WithClientId(clientId)
            .WithProtocolVersion(MqttProtocolVersion.V500)
            .WithWebSocketServer(webSocket => webSocket.WithUri(url))
            .Build();
        MqttClientConnectResult connected = await client.ConnectAsync(options).WaitAsync(s_failSafe).ConfigureAwait(false);
        if (connected.ResultCode != MqttClientConnectResultCode.Success)
        {
            await Console.Error.WriteLineAsync($"The worker {clientId} was refused: {connected.ResultCode}.")
                .ConfigureAwait(false);
            return false;
        }

        MqttClientSubscribeResult subscribed = await client
            .SubscribeAsync(new MqttTopicFilterBuilder().WithTopic(filter).WithQualityOfServiceLevel(qos).Build())
            .WaitAsync(s_failSafe)
            .ConfigureAwait(false);
        MqttClientSubscribeResultCode code = subscribed.Items.First().ResultCode;
        if ((int)code > (int)MqttClientSubscribeResultCode.GrantedQoS2)
        {
            await Console.Error.WriteLineAsync($"The worker {clientId} was not granted {filter}: {code}.")
                .ConfigureAwait(false);
            return false;
        }

        return true;
    }

    /// <summary>
    /// Finds the value that follows a name on the command line.
    /// </summary>
    /// <param name="args">
    /// The command line.
    /// </param>
    /// <param name="name">
    /// The name, such as <c>--url</c>.
    /// </param>
    /// <returns>
    /// The value, or <see langword="null"/> when the name is not there or is last.
    /// </returns>
    private static string? Argument(string[] args, string name)
    {
        int index = Array.IndexOf(args, name);
        return index >= 0 && index + 1 < args.Length ? args[index + 1] : null;
    }
}
