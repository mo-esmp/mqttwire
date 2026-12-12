using System.Runtime.InteropServices;

namespace MqttWire.Client;

/// <summary>
/// What the reconnecting client remembers of a subscription the server granted, beside its filter, to make it again
/// on a later connection as it was last asked for.
/// </summary>
/// <param name="QoS">
/// The highest QoS last asked for.
/// </param>
/// <param name="SubscriptionIdentifier">
/// The Subscription Identifier last asked with, from 1 to 268,435,455; 0 for none.
/// </param>
[StructLayout(LayoutKind.Auto)]
internal readonly record struct RememberedSubscription(MqttQoS QoS, uint SubscriptionIdentifier = 0);
