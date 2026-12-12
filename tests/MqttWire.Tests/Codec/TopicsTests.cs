using System.Text;
using MqttWire.Codec;

namespace MqttWire.Tests.Codec;

/// <summary>
/// Tests the topic name and topic filter rules.
/// </summary>
public sealed class TopicsTests
{
    /// <summary>
    /// Proves a topic name is valid when it is not empty and holds no wildcard and no U+0000.
    /// </summary>
    /// <param name="name">
    /// The topic name.
    /// </param>
    /// <param name="valid">
    /// Whether the name is valid.
    /// </param>
    [Theory]
    [InlineData("a", true)]
    [InlineData("/", true)]
    [InlineData("ü", true)]
    [InlineData("", false)]
    [InlineData("a/+", false)]
    [InlineData("#", false)]
    [InlineData("a\0", false)]
    public void IsValidName_Name_IsValidWithoutWildcards(string name, bool valid)
    {
        // Arrange
        byte[] utf8 = Encoding.UTF8.GetBytes(name);

        // Act
        bool result = Topics.IsValidName(utf8);

        // Assert
        result.ShouldBe(valid);
    }

    /// <summary>
    /// Proves each topic filter rule: wildcards only as whole levels, the multi-level one last, and the shared
    /// subscription form.
    /// </summary>
    /// <param name="filter">
    /// The topic filter.
    /// </param>
    /// <param name="valid">
    /// Whether the filter is valid.
    /// </param>
    [Theory]
    [InlineData("a/b", true)]
    [InlineData("#", true)]
    [InlineData("a/#", true)]
    [InlineData("+", true)]
    [InlineData("+/a/+", true)]
    [InlineData("/+", true)]
    [InlineData("$share/g/a/+", true)]
    [InlineData("$share/g/#", true)]
    [InlineData("$SYS/#", true)]
    [InlineData("a//b", true)]
    [InlineData("/", true)]
    [InlineData("+/+", true)]
    [InlineData("a/b/c", true)]
    [InlineData("a/+/c", true)]
    [InlineData("$share", true)]
    [InlineData("$sharex/a", true)]
    [InlineData("$share/g/+/a", true)]
    [InlineData("$share/g/a/#", true)]
    [InlineData("#/a", false)]
    [InlineData("a/#/", false)]
    [InlineData("$share/", false)]
    [InlineData("", false)]
    [InlineData("a/#/b", false)]
    [InlineData("a#", false)]
    [InlineData("#a", false)]
    [InlineData("a/b#", false)]
    [InlineData("a+", false)]
    [InlineData("a+/b", false)]
    [InlineData("+a", false)]
    [InlineData("$share/g", false)]
    [InlineData("$share/g/", false)]
    [InlineData("$share//a", false)]
    [InlineData("$share/g+/a", false)]
    [InlineData("$share/g#/a", false)]
    [InlineData("$share/g/a#", false)]
    public void IsValidFilter_Filter_FollowsTheWildcardAndShareRules(string filter, bool valid)
    {
        // Arrange
        byte[] utf8 = Encoding.UTF8.GetBytes(filter);

        // Act
        bool result = Topics.IsValidFilter(utf8);

        // Assert
        result.ShouldBe(valid);
    }

    /// <summary>
    /// Proves that a shared subscription filter splits into its share name and the filter after it, and that one
    /// that is not shared, or does not split so, gives nothing (MQTT-4.8.2-1, MQTT-4.8.2-2).
    /// </summary>
    /// <param name="filter">
    /// The topic filter.
    /// </param>
    /// <param name="shareName">
    /// The share name expected, or <see langword="null"/> when the filter does not split.
    /// </param>
    /// <param name="rest">
    /// The filter expected after the share name, or <see langword="null"/> when the filter does not split.
    /// </param>
    [Theory]
    [InlineData("$share/g/a", "g", "a")]
    [InlineData("$share/g/a/b", "g", "a/b")]
    [InlineData("$share/g//finance", "g", "/finance")]
    [InlineData("$share/g/a/+", "g", "a/+")]
    [InlineData("$share/g/$share/h/t", "g", "$share/h/t")]
    [InlineData("$share/grüppe/a", "grüppe", "a")]
    [InlineData("$share/g/", null, null)]
    [InlineData("$share/g", null, null)]
    [InlineData("$share//a", null, null)]
    [InlineData("$share/", null, null)]
    [InlineData("$share/g+/a", null, null)]
    [InlineData("$share/g#/a", null, null)]
    [InlineData("$share", null, null)]
    [InlineData("$sharex/a", null, null)]
    [InlineData("a/b", null, null)]
    public void TrySplitShared_Filter_GivesTheShareNameAndTheRest(string filter, string? shareName, string? rest)
    {
        // Arrange
        byte[] utf8 = Encoding.UTF8.GetBytes(filter);

        // Act
        bool split = Topics.TrySplitShared(utf8, out ReadOnlySpan<byte> name, out ReadOnlySpan<byte> after);

        // Assert
        split.ShouldBe(shareName is not null);
        Encoding.UTF8.GetString(name).ShouldBe(shareName ?? "");
        Encoding.UTF8.GetString(after).ShouldBe(rest ?? "");
    }

    /// <summary>
    /// Proves that the longest share name and the longest rest a filter can hold split whole.
    /// </summary>
    [Fact]
    public void TrySplitShared_LongestParts_SplitsWhole()
    {
        // Arrange
        string name = new('n', 30_000);
        string after = new('t', 35_000);
        byte[] utf8 = Encoding.UTF8.GetBytes("$share/" + name + "/" + after);

        // Act
        bool split = Topics.TrySplitShared(utf8, out ReadOnlySpan<byte> shareName, out ReadOnlySpan<byte> rest);

        // Assert
        split.ShouldBeTrue();
        shareName.Length.ShouldBe(name.Length);
        rest.Length.ShouldBe(after.Length);
    }
}
