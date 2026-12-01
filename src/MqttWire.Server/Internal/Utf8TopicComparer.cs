namespace MqttWire.Server.Internal;

/// <summary>
/// Compares topics by their UTF-8 bytes, for the table of a <see cref="MqttTopicRouter"/>. The table's keys are
/// arrays, and it is also looked up by a span, so that the topic of a publish, which is a view of the packet's
/// buffer, finds its route without a string or an array being made for it.
/// </summary>
/// <remarks>
/// The hash is <see cref="HashCode"/>'s, which is seeded at random for each process: topics come from clients, and a
/// client must not be able to choose topics that all fall into one bucket.
/// </remarks>
internal sealed class Utf8TopicComparer : IEqualityComparer<byte[]>, IAlternateEqualityComparer<ReadOnlySpan<byte>, byte[]>
{
    /// <summary>
    /// Creates the one comparer.
    /// </summary>
    private Utf8TopicComparer()
    {
    }

    /// <summary>
    /// Gets the one comparer; it holds no state.
    /// </summary>
    public static Utf8TopicComparer Instance { get; } = new();

    /// <summary>
    /// Tells whether two topics have the same bytes.
    /// </summary>
    /// <param name="x">
    /// A topic, or <see langword="null"/>.
    /// </param>
    /// <param name="y">
    /// Another topic, or <see langword="null"/>.
    /// </param>
    /// <returns>
    /// <see langword="true"/> for the same array, for two <see langword="null"/>s and for two arrays with the same
    /// bytes.
    /// </returns>
    public bool Equals(byte[]? x, byte[]? y) =>
        ReferenceEquals(x, y) || (x is not null && y is not null && x.AsSpan().SequenceEqual(y));

    /// <summary>
    /// Hashes a topic's bytes.
    /// </summary>
    /// <param name="obj">
    /// The topic.
    /// </param>
    /// <returns>
    /// The hash, the same as <see cref="GetHashCode(ReadOnlySpan{byte})"/> gives for the same bytes.
    /// </returns>
    public int GetHashCode(byte[] obj) => GetHashCode((ReadOnlySpan<byte>)obj);

    /// <summary>
    /// Tells whether a span and a key hold the same bytes.
    /// </summary>
    /// <param name="alternate">
    /// The topic looked up.
    /// </param>
    /// <param name="other">
    /// A key of the table.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the bytes are the same.
    /// </returns>
    public bool Equals(ReadOnlySpan<byte> alternate, byte[] other) => alternate.SequenceEqual(other);

    /// <summary>
    /// Hashes a topic's bytes.
    /// </summary>
    /// <param name="alternate">
    /// The topic.
    /// </param>
    /// <returns>
    /// The hash.
    /// </returns>
    public int GetHashCode(ReadOnlySpan<byte> alternate)
    {
        HashCode hash = default;
        hash.AddBytes(alternate);
        return hash.ToHashCode();
    }

    /// <summary>
    /// Copies a span into a key. The router adds its keys itself, so the table never calls this.
    /// </summary>
    /// <param name="alternate">
    /// The topic.
    /// </param>
    /// <returns>
    /// A new array with the topic's bytes.
    /// </returns>
    public byte[] Create(ReadOnlySpan<byte> alternate) => alternate.ToArray();
}
