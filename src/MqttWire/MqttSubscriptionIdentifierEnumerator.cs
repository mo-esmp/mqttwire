using System.Runtime.InteropServices;
using MqttWire.Codec;

namespace MqttWire;

/// <summary>
/// Walks the subscription identifiers of a message in the order they were sent (MQTT 5, 3.3.2.3.8): one for each
/// of the client's subscriptions the server sent the message for, so the same value can come more than once.
/// Allocates nothing; the default value yields nothing. Use it in <c>foreach</c>.
/// </summary>
[StructLayout(LayoutKind.Auto)]
public ref struct MqttSubscriptionIdentifierEnumerator
{
    /// <summary>
    /// The codec's enumerator over the validated properties.
    /// </summary>
    private SubscriptionIdentifierEnumerator _inner;

    /// <summary>
    /// Wraps the codec's enumerator.
    /// </summary>
    /// <param name="inner">
    /// The enumerator over a validated block, not yet moved.
    /// </param>
    internal MqttSubscriptionIdentifierEnumerator(SubscriptionIdentifierEnumerator inner) => _inner = inner;

    /// <summary>
    /// Gets the subscription identifier found by the last <see cref="MoveNext"/> that returned
    /// <see langword="true"/>, from 1 to 268,435,455; 0 before the first.
    /// </summary>
    public readonly uint Current => _inner.Current;

    /// <summary>
    /// Returns this enumerator, so that it works in <c>foreach</c>.
    /// </summary>
    /// <returns>
    /// A copy of this enumerator.
    /// </returns>
    public readonly MqttSubscriptionIdentifierEnumerator GetEnumerator() => this;

    /// <summary>
    /// Moves to the next subscription identifier.
    /// </summary>
    /// <returns>
    /// <see langword="false"/> when there are no more.
    /// </returns>
    public bool MoveNext() => _inner.MoveNext();
}
