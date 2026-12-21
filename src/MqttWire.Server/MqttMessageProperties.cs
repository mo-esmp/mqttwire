using System.Runtime.InteropServices;
using MqttWire.Codec;

namespace MqttWire.Server;

/// <summary>
/// The properties of a message, encoded once and kept, to hand to
/// <see cref="MqttWireConnection.TrySend(MqttTopic, ReadOnlyMemory{byte}, MqttQoS, bool, TimeSpan?, MqttMessageProperties)"/>
/// any number of times, from any thread, as an <see cref="MqttTopic"/> is. It holds the wire bytes of the properties
/// and never changes. The default value holds none.
/// </summary>
/// <remarks>
/// It never holds a Message Expiry Interval, which is passed apart as a lifetime, a Subscription Identifier or a
/// Topic Alias. Each reader walks the bytes on each call, as far as the property it reads; a host that reads a
/// property often keeps what it read.
/// </remarks>
[StructLayout(LayoutKind.Auto)]
public readonly struct MqttMessageProperties
{
    /// <summary>
    /// The wire bytes of the properties, without the length in front of them; <see langword="null"/> for none,
    /// never empty.
    /// </summary>
    private readonly byte[]? _bytes;

    /// <summary>
    /// Wraps bytes that are already encoded or validated.
    /// </summary>
    /// <param name="bytes">
    /// The properties; the value keeps this array, which is never empty.
    /// </param>
    private MqttMessageProperties(byte[] bytes) => _bytes = bytes;

    /// <summary>
    /// Gets a value indicating whether the value holds no property, as the default value does.
    /// </summary>
    public bool IsEmpty => _bytes is null;

    /// <summary>
    /// Gets the number of bytes the properties take in a PUBLISH, without the length in front of them; 0 for none.
    /// They count against <see cref="MqttWireServerOptions.MaxOutgoingBytes"/> while a message waits.
    /// </summary>
    public int Length => _bytes?.Length ?? 0;

    /// <summary>
    /// Gets what the payload is, the Payload Format Indicator; <see cref="MqttPayloadFormat.Unspecified"/> when the
    /// value holds none.
    /// </summary>
    public MqttPayloadFormat PayloadFormat =>
        PropertyBlock.TryGetValidatedInteger(_bytes, PropertyId.PayloadFormatIndicator, out uint value)
            ? (MqttPayloadFormat)value
            : MqttPayloadFormat.Unspecified;

    /// <summary>
    /// Gets the Content Type as UTF-8 bytes; empty when the value holds none, and also for an empty one, which
    /// <see cref="GetContentType"/> tells apart. The bytes are the value's own and never change.
    /// </summary>
    public ReadOnlySpan<byte> ContentType => GetBytes(PropertyId.ContentType);

    /// <summary>
    /// Gets the Response Topic as UTF-8 bytes; empty when the value holds none.
    /// </summary>
    public ReadOnlySpan<byte> ResponseTopic => GetBytes(PropertyId.ResponseTopic);

    /// <summary>
    /// Gets the Correlation Data; empty when the value holds none.
    /// </summary>
    public ReadOnlySpan<byte> CorrelationData => GetBytes(PropertyId.CorrelationData);

    /// <summary>
    /// Gets the user properties in the order they are sent, repeated names included.
    /// </summary>
    public MqttUserPropertyEnumerator UserProperties => new(new UserPropertyEnumerator(_bytes));

    /// <summary>
    /// Gets the properties as bytes, to keep in a storage and give to <see cref="TryDecode"/> later: the MQTT 5
    /// encoding of the properties, without the length in front of them. Empty for none. The bytes are the value's
    /// own and never change; a store copies them or writes them before it lets them go.
    /// </summary>
    public ReadOnlyMemory<byte> Encoded => _bytes;

    /// <summary>
    /// Gets the wire bytes of the properties, without the length in front of them; empty for none.
    /// </summary>
    internal ReadOnlySpan<byte> Span => _bytes;

    /// <summary>
    /// Checks and encodes the properties of a message, once, to send with it any number of times.
    /// </summary>
    /// <param name="properties">
    /// The properties; a property left at its default is not sent. Nothing they refer to is kept.
    /// </param>
    /// <returns>
    /// The encoded properties, in one array of their exact size; the default value when none is set.
    /// </returns>
    /// <exception cref="ArgumentException">
    /// A <see cref="MqttPublishProperties.PayloadFormat"/> that is not 0 or 1; a string MQTT cannot carry (U+0000,
    /// an unpaired surrogate, over 65,535 UTF-8 bytes); a Response Topic that is empty or holds <c>+</c> or
    /// <c>#</c>; Correlation Data over 65,535 bytes; or properties that together pass what one MQTT packet can hold.
    /// </exception>
    public static MqttMessageProperties Create(in MqttPublishProperties properties)
    {
        long length = PublishPropertiesWriter.Measure(properties);
        if (length == 0)
        {
            return default;
        }

        if (length > VariableByteInteger.MaxValue)
        {
            throw new ArgumentException("The properties pass what one MQTT packet can hold.", nameof(properties));
        }

        byte[] bytes = new byte[length];
        PublishPropertiesWriter.Write(bytes, properties);
        return new MqttMessageProperties(bytes);
    }

    /// <summary>
    /// Makes properties again from the bytes <see cref="Encoded"/> gave, such as those a store read back from its
    /// storage. The bytes are checked as those of a PUBLISH are, and copied: the caller may reuse its buffer.
    /// </summary>
    /// <param name="encoded">
    /// The bytes; empty for none.
    /// </param>
    /// <param name="properties">
    /// The properties; the default value for no bytes, and when the result is <see langword="false"/>.
    /// </param>
    /// <returns>
    /// <see langword="true"/> for bytes that a message's properties can be. <see langword="false"/> for any other:
    /// properties MQTT 5 does not allow in a PUBLISH, values cut short or out of range, a once-only property twice,
    /// a Message Expiry Interval, a Subscription Identifier or a Topic Alias (which a message that is kept never
    /// holds), and more bytes than one MQTT packet can hold. Malformed input is not an exception.
    /// </returns>
    public static bool TryDecode(ReadOnlySpan<byte> encoded, out MqttMessageProperties properties)
    {
        properties = default;
        if (encoded.IsEmpty)
        {
            return true;
        }

        if (encoded.Length > VariableByteInteger.MaxValue)
        {
            return false;
        }

        // Copied first and checked in the copy, so that a buffer another thread changes cannot pass the check with
        // one content and be kept with another.
        byte[] bytes = encoded.ToArray();
        if (!PropertyBlock.TryReadWithoutLength(bytes, PropertyContext.Publish, out PropertyBlock block)
            || block.HoldsNotForwarded)
        {
            return false;
        }

        properties = new MqttMessageProperties(bytes);
        return true;
    }

    /// <summary>
    /// Copies the properties of a publish that are sent on, so that they outlive it: all but its Message Expiry
    /// Interval, which is its lifetime and is passed apart, and a Subscription Identifier or a Topic Alias. A host
    /// that keeps a publish beyond its handler copies its properties with it.
    /// </summary>
    /// <param name="publish">
    /// The publish, as a handler or the client was handed it.
    /// </param>
    /// <returns>
    /// The copy, in one array; the default value for a publish without such properties, which costs nothing.
    /// </returns>
    public static MqttMessageProperties CopyFrom(in MqttPublish publish) => CopyFrom(publish.Properties);

    /// <summary>
    /// Copies the properties of a block that are sent on.
    /// </summary>
    /// <param name="block">
    /// The properties of a publish, as the codec validated them.
    /// </param>
    /// <returns>
    /// The copy; the default value when there are none to send on.
    /// </returns>
    internal static MqttMessageProperties CopyFrom(PropertyBlock block)
    {
        int length = block.ForwardedLength;
        if (length == 0)
        {
            return default;
        }

        byte[] bytes = new byte[length];
        block.CopyForwardedTo(bytes);
        return new MqttMessageProperties(bytes);
    }

    /// <summary>
    /// Gets the Content Type as a string. Allocates; prefer <see cref="ContentType"/> on hot paths.
    /// </summary>
    /// <returns>
    /// The Content Type; <see langword="null"/> when the value holds none, and an empty string for an empty one.
    /// </returns>
    public string? GetContentType() => GetString(PropertyId.ContentType);

    /// <summary>
    /// Gets the Response Topic as a string. Allocates; prefer <see cref="ResponseTopic"/> on hot paths.
    /// </summary>
    /// <returns>
    /// The Response Topic; <see langword="null"/> when the value holds none.
    /// </returns>
    public string? GetResponseTopic() => GetString(PropertyId.ResponseTopic);

    /// <summary>
    /// Gets the first occurrence of a string or binary property, with one walk that stops at it.
    /// </summary>
    /// <param name="id">
    /// The property.
    /// </param>
    /// <returns>
    /// The bytes without their length prefix; empty when the value holds none.
    /// </returns>
    private ReadOnlySpan<byte> GetBytes(PropertyId id)
    {
        PropertyBlock.TryGetValidatedBytes(_bytes, id, out ReadOnlySpan<byte> value);
        return value;
    }

    /// <summary>
    /// Gets a string property as a string, with one walk that stops at it. Allocates.
    /// </summary>
    /// <param name="id">
    /// The property.
    /// </param>
    /// <returns>
    /// The string; <see langword="null"/> when the value holds none, and an empty string for one of zero bytes.
    /// </returns>
    private string? GetString(PropertyId id) =>
        PropertyBlock.TryGetValidatedBytes(_bytes, id, out ReadOnlySpan<byte> value)
            ? System.Text.Encoding.UTF8.GetString(value)
            : null;
}
