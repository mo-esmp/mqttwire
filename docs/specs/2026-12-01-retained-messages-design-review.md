# Retained messages design review

Reviewed the revised [retained messages design](2026-12-01-retained-messages-design.md) on 2026-12-01. Six findings remain open. The revision resolves the incoming-topic contract and leaves two follow-ups for that change.

## Open findings

### 1. P1 — Replay can leave a subscriber with an older value

Section 5.2 promises the newest message arrives last except during a clear or after eight replay attempts. A single publisher and one replay attempt suffice to break that guarantee.

1. A subscription becomes visible and reads retained value A.
2. The publisher sends a newer, non-retained B on the same topic. The subscriber receives B.
3. The subscription sends A. Its second read still finds A, so it stops. The subscriber has received B followed by A.

The new write-hook test in section 9 exercises a retained B arriving after the write of A starts. It verifies the retry path. To cover the ordering guarantee, force the interleaving above between lookup and enqueue. Either coordinate replay and live delivery at enqueue time or document the ordering that callers can actually rely on.

### 2. P1 — Expiring retained messages can be replayed indefinitely

Section 2 defers PUBLISH properties to issue #38. An incoming retained publish with a one-second Message Expiry Interval can therefore receive a success acknowledgement and be replayed the next day. Preserve expiry and the remaining interval on replay, or detect and refuse expiring retained publishes until expiry is supported. [Current property handling](../mqtt-support.md) · [MQTT 5 §§3.3.1.3 and 3.3.2.3.3](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html)

### 3. P1 — A full store can acknowledge a replacement it did not keep

Section 5.2 allows the host to accept and forward a retained publish after `Full`. If a larger B would exceed the quota when replacing A, a QoS 1 publisher can receive a successful PUBACK, live subscribers receive B, and the next subscriber receives A. Document the sample's quota refusal as the MQTT behavior for QoS 1 and 2, and specify the QoS 0 outcome separately. Test the publisher's acknowledgement and a later subscriber's replay for the same failed replacement. [MQTT 5 §3.3.1.3](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html)

### 4. P2 — The example grants No Local and echoes the publisher

The section 5.2 handler passes every authorized subscription to the router and publishes to every subscriber, including the sender. A client requesting No Local can therefore receive its own live message. If No Local remains outside the router's scope, have the example and `ExactTopicHandler` refuse that option before registering the subscription. [MQTT 5 §3.8.3.1](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html)

### 5. P2 — The host-owned payload has no observable safe reuse point

The host overload of `Retain` keeps the supplied memory by reference. A startup loader that refills one buffer for successive records can overwrite previously retained values. Even clearing an entry can leave a queued delivery referencing its bytes. Copy on this overload or require immutable, independently owned backing storage and document its lifetime across replacement, clear and queued delivery.

### 6. P2 — The persistence handoff omits topic ownership and QoS

Section 5.2 tells the host to hand the topic and stored payload to a background writer. Only the returned payload has a lifetime guarantee beyond the callback. Capture an owned topic and the publish QoS before returning, so a stored record can be restored faithfully. Test a QoS 1 round trip with receive-buffer reuse. [MqttPublish](../../src/MqttWire/MqttPublish.cs)

## Changes since the first review

- **Unroutable topics.** The incoming overload now returns `NotRetained` without consuming quota for topics over 65,526 bytes or beginning with `$share/`. Add the 65,526/65,527-byte boundary to section 9 and specify the result for a host-created `$share/` topic, since the host overload omits `NotRetained` from its listed outcomes.
- **Ordering tests.** Section 9 adds deterministic tests for the second read and the eight-send cap. Its revised stress test uses one publisher per topic and checks the final stored value after publishers stop. Finding 1 describes the remaining coverage gap.
- **Admission-time subscriptions.** Section 5.2 now explains that opening a connection does not trigger a missed replay. It identifies a later client subscription or another host call to `Subscribe` as recovery paths.
- **Release documentation.** Sections 3 and 8 identify the router as shipped in preview.5, target preview.6 for the changelog, and call for updating the published API remarks about storage and duplicate delivery.
