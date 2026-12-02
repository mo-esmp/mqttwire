using System.Buffers;
using System.Runtime.InteropServices;
using System.Text;
using MqttWire.Client;
using MqttWire.Codec;
using MqttWire.Server.Internal;

namespace MqttWire.Server;

/// <summary>
/// A topic name encoded once. A host that sends to the same topic often keeps the value; one that does not builds
/// it per call. The default value holds no topic and is not valid for sending.
/// </summary>
[StructLayout(LayoutKind.Auto)]
public readonly struct MqttTopic
{
    /// <summary>
    /// The encoded topic; <see langword="null"/> for the default value.
    /// </summary>
    private readonly byte[]? _utf8;

    /// <summary>
    /// Creates a topic from bytes that are already validated.
    /// </summary>
    /// <param name="utf8">
    /// The topic name as UTF-8; the topic keeps this array.
    /// </param>
    private MqttTopic(byte[] utf8) => _utf8 = utf8;

    /// <summary>
    /// Gets the topic as UTF-8 bytes; empty for the default value. The bytes are the topic's own and never change,
    /// so a host may read them at any time, to write the topic to a storage of its own for one.
    /// </summary>
    public ReadOnlySpan<byte> Utf8 => _utf8;

    /// <summary>
    /// Gets a value indicating whether this is the default value, which holds no topic.
    /// </summary>
    internal bool IsDefault => _utf8 is null;

    /// <summary>
    /// Gets the array the topic keeps, which is never changed; <see langword="null"/> for the default value. A
    /// <see cref="MqttTopicRouter"/> uses it as the key of its table, so that the key and the topic are one array.
    /// </summary>
    internal byte[]? Array => _utf8;

    /// <summary>
    /// Encodes a string as UTF-8 and tells whether it is a topic a message can be sent to, without throwing: what
    /// <see cref="Create(string)"/> accepts, this accepts, and what that refuses with an exception, this refuses with
    /// <see langword="false"/>. For text that comes from a client, such as the filter of a SUBSCRIBE.
    /// </summary>
    /// <param name="topic">
    /// The topic name.
    /// </param>
    /// <param name="destination">
    /// Where the UTF-8 bytes are written: three bytes for each character of <paramref name="topic"/>, or 65,526
    /// bytes when that is less.
    /// </param>
    /// <param name="written">
    /// The number of bytes written; meaningless when the result is <see langword="false"/>.
    /// </param>
    /// <returns>
    /// <see langword="false"/> when the topic is empty, holds <c>+</c>, <c>#</c> or U+0000, has an unpaired
    /// surrogate, or is over 65,526 UTF-8 bytes; also when <paramref name="destination"/> is too small.
    /// </returns>
    internal static bool TryEncode(ReadOnlySpan<char> topic, Span<byte> destination, out int written) =>
        System.Text.Unicode.Utf8.FromUtf16(source: topic, destination: destination, charsRead: out _,
            bytesWritten: out written, replaceInvalidSequences: false) == OperationStatus.Done
        && written <= ServerLimits.MaxTopicBytes
        && Topics.IsValidName(utf8: destination[..written]);

    /// <summary>
    /// Creates a topic from UTF-8 bytes that the caller has checked with <see cref="TryEncode"/>; the bytes are
    /// copied.
    /// </summary>
    /// <param name="utf8Topic">
    /// The topic name as UTF-8, already validated.
    /// </param>
    /// <returns>
    /// The topic.
    /// </returns>
    internal static MqttTopic CopyValidated(ReadOnlySpan<byte> utf8Topic) => new(utf8: utf8Topic.ToArray());

    /// <summary>
    /// Creates a topic from a string.
    /// </summary>
    /// <param name="topic">
    /// The topic name.
    /// </param>
    /// <returns>
    /// The encoded topic.
    /// </returns>
    /// <exception cref="ArgumentNullException">
    /// The topic is <see langword="null"/>.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// The topic is empty, holds <c>+</c>, <c>#</c> or U+0000, has an unpaired surrogate, or is over 65,526 UTF-8
    /// bytes (9 fewer than MQTT allows, so that the header of every PUBLISH fits one buffer).
    /// </exception>
    public static MqttTopic Create(string topic)
    {
        ArgumentNullException.ThrowIfNull(argument: topic);
        TopicChecks.ThrowIfInvalidTopicName(topic: topic, pool: ArrayPool<byte>.Shared);
        if (FieldSize.StrictUtf8.GetByteCount(topic) > ServerLimits.MaxTopicBytes)
        {
            throw new ArgumentException(
                message: $"The topic is over {ServerLimits.MaxTopicBytes} UTF-8 bytes.", paramName: nameof(topic));
        }

        return new MqttTopic(utf8: FieldSize.StrictUtf8.GetBytes(topic));
    }

    /// <summary>
    /// Creates a topic from UTF-8 bytes, which it copies: the caller may change the source afterwards.
    /// </summary>
    /// <param name="utf8Topic">
    /// The topic name as UTF-8.
    /// </param>
    /// <returns>
    /// The topic.
    /// </returns>
    /// <exception cref="ArgumentException">
    /// The bytes are not valid UTF-8, are empty, hold <c>+</c>, <c>#</c> or U+0000, or are over 65,526 bytes.
    /// </exception>
    public static MqttTopic Create(ReadOnlySpan<byte> utf8Topic)
    {
        if (utf8Topic.Length > ServerLimits.MaxTopicBytes)
        {
            throw new ArgumentException(
                message: $"The topic is over {ServerLimits.MaxTopicBytes} UTF-8 bytes.", paramName: nameof(utf8Topic));
        }

        // The copy is what is checked, not the source: the caller may change the source at any moment, and the
        // server tells the codec that the bytes it keeps need no second look (PublishFields.IsTopicValidated).
        byte[] utf8 = utf8Topic.ToArray();
        if (!System.Text.Unicode.Utf8.IsValid(value: utf8))
        {
            throw new ArgumentException(message: "The topic is not valid UTF-8.", paramName: nameof(utf8Topic));
        }

        TopicChecks.CheckTopicName(topic: utf8);

        return new MqttTopic(utf8: utf8);
    }

    /// <summary>
    /// Gives the topic as a string. Allocates; prefer <see cref="Utf8"/> on hot paths.
    /// </summary>
    /// <returns>
    /// The topic name; an empty string for the default value.
    /// </returns>
    public override string ToString() => _utf8 is null ? string.Empty : Encoding.UTF8.GetString(bytes: _utf8);
}
