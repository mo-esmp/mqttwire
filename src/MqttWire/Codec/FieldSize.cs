using System.Text;
using System.Text.Unicode;

namespace MqttWire.Codec;

/// <summary>
/// Measures the length-prefixed MQTT fields and checks they fit the two-byte length prefix.
/// </summary>
internal static class FieldSize
{
    /// <summary>
    /// UTF-8 without a byte order mark that throws on an unpaired surrogate instead of replacing it.
    /// </summary>
    public static readonly UTF8Encoding StrictUtf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

    /// <summary>
    /// The most bytes a length-prefixed field can hold, 65,535.
    /// </summary>
    public const int MaxDataLength = ushort.MaxValue;

    /// <summary>
    /// The size in bytes of the length prefix.
    /// </summary>
    public const int LengthPrefix = sizeof(ushort);

    /// <summary>
    /// Gets the encoded size of a string: its length prefix plus its UTF-8 bytes.
    /// </summary>
    /// <param name="value">
    /// The text to measure.
    /// </param>
    /// <returns>
    /// The number of bytes the field takes.
    /// </returns>
    /// <exception cref="ArgumentNullException">
    /// The string is <see langword="null"/>.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// The string is longer than 65,535 bytes in UTF-8, contains U+0000 or has an unpaired surrogate.
    /// </exception>
    public static int Utf8String(string value) => Utf8String(value, nameof(value));

    /// <summary>
    /// Gets the encoded size of a string, as <see cref="Utf8String(string)"/> does, with the exception naming the
    /// caller's argument.
    /// </summary>
    /// <param name="value">
    /// The text to measure.
    /// </param>
    /// <param name="paramName">
    /// The caller's argument that holds the text, named by the exception.
    /// </param>
    /// <returns>
    /// The number of bytes the field takes.
    /// </returns>
    /// <exception cref="ArgumentNullException">
    /// The string is <see langword="null"/>.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// The string is longer than 65,535 bytes in UTF-8, contains U+0000 or has an unpaired surrogate.
    /// </exception>
    public static int Utf8String(string value, string paramName)
    {
#pragma warning disable S3236 // The caller's argument is named on purpose: the string is one of its members.
        ArgumentNullException.ThrowIfNull(value, paramName);
#pragma warning restore S3236

        // The UTF-8 length is at least the number of chars, so a string this long can never fit.
        if (value.Length > MaxDataLength)
        {
            throw new ArgumentException("The string is longer than 65,535 bytes in UTF-8.", paramName);
        }

        if (value.Contains('\0'))
        {
            throw new ArgumentException("The string contains U+0000, which MQTT does not allow.", paramName);
        }

        // Checked here rather than by Binary, so the exception names the caller's string.
        int byteCount;
        try
        {
            byteCount = StrictUtf8.GetByteCount(value);
        }
        catch (EncoderFallbackException exception)
        {
            throw new ArgumentException("The string has an unpaired surrogate.", paramName, exception);
        }

        if (byteCount > MaxDataLength)
        {
            throw new ArgumentException("The string is longer than 65,535 bytes in UTF-8.", paramName);
        }

        return LengthPrefix + byteCount;
    }

    /// <summary>
    /// Gets the encoded size of UTF-8 bytes: the length prefix plus the bytes. Only the length is checked, not
    /// that the bytes are valid UTF-8.
    /// </summary>
    /// <param name="utf8">
    /// The bytes to measure.
    /// </param>
    /// <returns>
    /// The number of bytes the field takes.
    /// </returns>
    /// <exception cref="ArgumentException">
    /// There are more than 65,535 bytes.
    /// </exception>
    public static int Utf8String(ReadOnlySpan<byte> utf8) => Binary(utf8.Length);

    /// <summary>
    /// Gets the encoded size of UTF-8 bytes after checking them as the decoder does: at most 65,535 bytes,
    /// well-formed UTF-8 and free of U+0000. For the cold paths; the bytes are scanned twice.
    /// </summary>
    /// <param name="utf8">
    /// The bytes to check and measure.
    /// </param>
    /// <param name="paramName">
    /// The caller's argument that holds the bytes, named by the exception.
    /// </param>
    /// <returns>
    /// The number of bytes the field takes.
    /// </returns>
    /// <exception cref="ArgumentException">
    /// There are more than 65,535 bytes, they are not well-formed UTF-8, or they contain U+0000.
    /// </exception>
    public static int CheckedUtf8String(ReadOnlySpan<byte> utf8, string paramName)
    {
        if (utf8.Length > MaxDataLength)
        {
            CodecThrow.Invalid("The string is longer than 65,535 bytes.", paramName);
        }

        if (!Utf8.IsValid(utf8) || utf8.Contains((byte)0))
        {
            CodecThrow.Invalid("The string is not well-formed UTF-8 or contains U+0000, which MQTT does not allow.", paramName);
        }

        return LengthPrefix + utf8.Length;
    }

    /// <summary>
    /// Gets the encoded size of binary data: the length prefix plus the data.
    /// </summary>
    /// <param name="length">
    /// The number of data bytes.
    /// </param>
    /// <returns>
    /// The number of bytes the field takes.
    /// </returns>
    /// <exception cref="ArgumentException">
    /// The length is negative or above 65,535.
    /// </exception>
    public static int Binary(int length)
    {
        if ((uint)length > MaxDataLength)
        {
            throw new ArgumentException("The data is longer than 65,535 bytes.", nameof(length));
        }

        return LengthPrefix + length;
    }
}
