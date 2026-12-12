using System.Runtime.InteropServices;

namespace MqttWire.Codec;

/// <summary>
/// Walks the subscription identifiers of a validated block in wire order, skipping the other properties. A PUBLISH
/// from a server carries one for each subscription it was sent for, so a value may come more than once.
/// </summary>
[StructLayout(LayoutKind.Auto)]
internal ref struct SubscriptionIdentifierEnumerator
{
    /// <summary>
    /// The reader over the validated block; it only moves forward.
    /// </summary>
    private MqttReader _reader;

    /// <summary>
    /// Creates an enumerator over a validated block.
    /// </summary>
    /// <param name="properties">
    /// The validated properties, without the length prefix.
    /// </param>
    public SubscriptionIdentifierEnumerator(ReadOnlySpan<byte> properties) => _reader = new MqttReader(properties);

    /// <summary>
    /// The identifier found by the last successful <see cref="MoveNext"/>, from 1 to 268,435,455; 0 before the
    /// first.
    /// </summary>
    public uint Current { get; private set; }

    /// <summary>
    /// Returns this enumerator, so the struct works in <c>foreach</c>.
    /// </summary>
    /// <returns>
    /// A copy of this enumerator.
    /// </returns>
    public readonly SubscriptionIdentifierEnumerator GetEnumerator() => this;

    /// <summary>
    /// Moves to the next subscription identifier.
    /// </summary>
    /// <returns>
    /// <see langword="false"/> when there are no more subscription identifiers.
    /// </returns>
    public bool MoveNext()
    {
        while (_reader.Remaining > 0)
        {
            _reader.TryReadByte(out byte id);
            if (id == (byte)PropertyId.SubscriptionIdentifier)
            {
                _reader.TryReadVariableByteInteger(out int value);
                Current = (uint)value;
                return true;
            }

            PropertyBlock.ReadValidated(ref _reader, PropertyBlock.TypeOf(id), out _, out _);
        }

        return false;
    }
}
