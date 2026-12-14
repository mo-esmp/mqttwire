using System.Runtime.InteropServices;

namespace MqttWire.Server.Internal;

/// <summary>
/// What one connection holds at a moment, for the tests that hold it to its bounds (design 6.13 item 5).
/// </summary>
/// <param name="IncomingRecords">
/// The exchange records of QoS 1 and 2 publishes from the client.
/// </param>
/// <param name="DeliveryRecords">
/// The exchange records of QoS 1 and 2 deliveries to the client.
/// </param>
/// <param name="IncomingInFlight">
/// The client's publishes counted against the receive maximum the server announced: the QoS 2 publishes that wait
/// for their PUBREL, and the PUBACKs, PUBCOMPs and failing PUBRECs that wait in the control buffer.
/// </param>
/// <param name="HoldsRecords">
/// Whether the connection holds an exchange records object from the server's pool.
/// </param>
/// <param name="WaitingDeliveries">
/// The deliveries that wait behind the write in progress or for room in the client's window.
/// </param>
/// <param name="WaitingControlPackets">
/// The control packets that wait behind the write in progress.
/// </param>
/// <param name="OutgoingBytes">
/// The bytes counted against <see cref="MqttWireServerOptions.MaxOutgoingBytes"/>: the topic and the payload of every
/// delivery that waits or is being written, and the waiting control packets.
/// </param>
/// <param name="IsWriting">
/// Whether the send path is taken: a write is in progress, or one is about to start.
/// </param>
/// <param name="HoldsReadBuffer">
/// Whether the connection holds a rented read buffer.
/// </param>
/// <param name="CreditBytes">
/// The credit the connection has taken from the server's total and not used; 0 on a server without
/// <see cref="MqttWireServerOptions.MaxTotalOutgoingBytes"/>, and while nothing waits for the connection.
/// </param>
[StructLayout(LayoutKind.Auto)]
internal readonly record struct ConnectionCounts(
    int IncomingRecords, int DeliveryRecords, int IncomingInFlight, bool HoldsRecords, int WaitingDeliveries, int WaitingControlPackets,
    long OutgoingBytes, bool IsWriting, bool HoldsReadBuffer, int CreditBytes = 0);
