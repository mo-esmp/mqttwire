using System.Runtime.InteropServices;
using MqttWire.Codec;

namespace MqttWire;

/// <summary>
/// Walks the user properties of a message in the order they were sent, repeated names included (MQTT-3.3.2-18).
/// Allocates nothing; the default value yields nothing. Use it in <c>foreach</c>.
/// </summary>
[StructLayout(LayoutKind.Auto)]
public ref struct MqttUserPropertyEnumerator
{
    /// <summary>
    /// The codec's enumerator over the validated properties.
    /// </summary>
    private UserPropertyEnumerator _inner;

    /// <summary>
    /// Wraps the codec's enumerator.
    /// </summary>
    /// <param name="inner">
    /// The enumerator over a validated block, not yet moved.
    /// </param>
    internal MqttUserPropertyEnumerator(UserPropertyEnumerator inner) => _inner = inner;

    /// <summary>
    /// Gets the user property found by the last <see cref="MoveNext"/> that returned <see langword="true"/>.
    /// </summary>
    public readonly MqttUtf8UserProperty Current => new(_inner.Current.Name, _inner.Current.Value);

    /// <summary>
    /// Returns this enumerator, so that it works in <c>foreach</c>.
    /// </summary>
    /// <returns>
    /// A copy of this enumerator.
    /// </returns>
    public readonly MqttUserPropertyEnumerator GetEnumerator() => this;

    /// <summary>
    /// Moves to the next user property.
    /// </summary>
    /// <returns>
    /// <see langword="false"/> when there are no more.
    /// </returns>
    public bool MoveNext() => _inner.MoveNext();
}
