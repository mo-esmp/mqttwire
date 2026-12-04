using System.Runtime.InteropServices;
using System.Text;

namespace MqttWire;

/// <summary>
/// A user property of a message, as the UTF-8 bytes of its name and value: a view of the message, valid as long as
/// the message it was read from.
/// </summary>
[StructLayout(LayoutKind.Auto)]
public readonly ref struct MqttUtf8UserProperty
{
    /// <summary>
    /// Creates a view of a user property.
    /// </summary>
    /// <param name="name">
    /// The name, as validated UTF-8.
    /// </param>
    /// <param name="value">
    /// The value, as validated UTF-8.
    /// </param>
    internal MqttUtf8UserProperty(ReadOnlySpan<byte> name, ReadOnlySpan<byte> value)
    {
        Name = name;
        Value = value;
    }

    /// <summary>
    /// Gets the name as UTF-8 bytes; it may be empty.
    /// </summary>
    public ReadOnlySpan<byte> Name { get; }

    /// <summary>
    /// Gets the value as UTF-8 bytes; it may be empty.
    /// </summary>
    public ReadOnlySpan<byte> Value { get; }

    /// <summary>
    /// Gives the name as a string. Allocates; prefer <see cref="Name"/> on hot paths.
    /// </summary>
    /// <returns>
    /// The name.
    /// </returns>
    public string GetName() => Encoding.UTF8.GetString(bytes: Name);

    /// <summary>
    /// Gives the value as a string. Allocates; prefer <see cref="Value"/> on hot paths.
    /// </summary>
    /// <returns>
    /// The value.
    /// </returns>
    public string GetValue() => Encoding.UTF8.GetString(bytes: Value);

    /// <summary>
    /// Gives the property as one that outlives the message, to keep or to publish again. Allocates two strings.
    /// </summary>
    /// <returns>
    /// The name and value as strings.
    /// </returns>
    public MqttWireUserProperty ToUserProperty() => new(GetName(), GetValue());
}
