using System.Runtime.InteropServices;

namespace MqttWire.Server.Internal;

/// <summary>
/// The record of one QoS 1 or 2 exchange (design 6.6, plan decision 13): its packet identifier, its phase, its place
/// in the order of the exchanges, whether it is to be sent again, and when it entered its phase; never a payload
/// (the messages a session keeps lie beside the records, in <see cref="ExchangeRecords"/>). Laid out in field order,
/// it takes 16 bytes, as it did before the two fields of a session filled the padding. A mutable struct, changed in
/// place in the array of <see cref="ExchangeRecords"/> that holds it.
/// </summary>
[StructLayout(LayoutKind.Sequential)]
internal struct ExchangeRecord
{
    /// <summary>
    /// The packet identifier, from 1 to 65,535.
    /// </summary>
    public ushort PacketIdentifier;

    /// <summary>
    /// What the exchange waits for.
    /// </summary>
    public ExchangePhase Phase;

    /// <summary>
    /// Whether a delivery of a resumed session is still to be sent again: its PUBLISH, with DUP, or its PUBREL
    /// (the design of sessions, 4.2). Always <see langword="false"/> for a connection without a session.
    /// </summary>
    public bool Resend;

    /// <summary>
    /// The delivery's place in the order a session sends again in: given when its PUBLISH is first written, and
    /// again when its PUBREC comes, so that PUBLISHes go again in the order they were first sent and PUBRELs in the
    /// order the PUBRECs came (MQTT 5, 4.6). Unused for an incoming exchange.
    /// </summary>
    public uint Sequence;

    /// <summary>
    /// When the exchange entered <see cref="Phase"/>, a timestamp of the server's clock; the acknowledgement deadline
    /// is measured from it.
    /// </summary>
    public long EnteredAt;
}
