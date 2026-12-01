using System.Runtime.InteropServices;

namespace MqttWire.Server.Internal;

/// <summary>
/// One subscription of a connection, as <see cref="ConnectionRoutes"/> keeps it: the topic's route, and where the
/// route keeps the connection. A mutable struct changed in place, 16 bytes.
/// </summary>
/// <remarks>
/// As with <see cref="RouteMember"/>, an entry is filled once, <see cref="Slot"/> first and <see cref="Route"/> last
/// with a volatile write, emptied by clearing <see cref="Route"/> alone, and never filled again. A reader with no
/// lock reads only <see cref="Route"/>, with a volatile read.
/// </remarks>
[StructLayout(LayoutKind.Auto)]
internal struct RouteEntry
{
    /// <summary>
    /// The route of the subscribed topic; <see langword="null"/> in an entry that was never filled or whose
    /// subscription was removed. Read by <see cref="MqttTopicRouter.IsSubscribed"/> with no lock held.
    /// </summary>
    public TopicRoute? Route;

    /// <summary>
    /// The index of the connection's <see cref="RouteMember"/> in the route's array, so that removing the
    /// subscription needs no search of the topic's subscribers. Read and written only under the router's lock.
    /// </summary>
    public int Slot;
}
