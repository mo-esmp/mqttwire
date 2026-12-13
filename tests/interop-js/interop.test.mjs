// MQTT.js against MqttWire's server (design 6.13 item 7): an independent MQTT 5 client checks the
// server at QoS 0, 1 and 2 in both directions, retained messages with the subscription options that
// govern them, the properties of a publish and a request with its answer, No Local, a resumed
// session, a group of shared subscribers with MQTT.js and MQTTnet members, enhanced authentication
// with a challenge and its answer, and the ends a client
// sees: a refusal, a takeover, a publish over the limit and the host stopping. The server is
// tests/MqttWire.TestHost, started as a process of its own by host.mjs, which also starts the
// MQTTnet client, tests/MqttWire.MqttNetWorker.

import assert from "node:assert/strict";
import { once } from "node:events";
import { after, before, test } from "node:test";
import mqtt from "mqtt";
import { startHost, startMqttNetWorker } from "./host.mjs";

/** How long one test may take, in milliseconds: starting a host is the slowest step. */
const timeout = 60_000;

/** Every client a test opened, so that `after` can end the ones a failed test left open. */
const clients = new Set();

/** The host most tests share, with the server's default options. */
let host;

/** Counts the clients, so that every client id and topic of a test is its own. */
let sequence = 0;

/**
 * Opens an MQTT 5 client that never reconnects, and does not wait for its CONNACK.
 *
 * @param {string} url The WebSocket URL of the MQTT endpoint.
 * @param {import("mqtt").IClientOptions} [options] Options that replace the defaults.
 * @returns {import("mqtt").MqttClient} The client, connecting.
 */
function open(url, options = {}) {
  const client = mqtt.connect(url, {
    protocolVersion: 5,
    clientId: `js-${++sequence}`,
    reconnectPeriod: 0,
    connectTimeout: 10_000,
    ...options,
  });

  // Without a listener an "error" event would end the process; `once` below still sees it.
  client.on("error", () => {});
  clients.add(client);
  return client;
}

/**
 * Opens a client and waits for its CONNACK.
 *
 * @param {string} url The WebSocket URL of the MQTT endpoint.
 * @param {import("mqtt").IClientOptions} [options] Options that replace the defaults.
 * @returns {Promise<{ client: import("mqtt").MqttClient, connack: import("mqtt").IConnackPacket }>}
 *   The connected client and the CONNACK it got. Rejects with MQTT.js's error when the server refuses.
 */
async function connect(url, options = {}) {
  const client = open(url, options);
  const [connack] = await once(client, "connect");
  return { client, connack };
}

/**
 * Collects the messages a client receives.
 *
 * @param {import("mqtt").MqttClient} client The subscribed client.
 * @param {number} count How many messages to wait for.
 * @returns {Promise<{ topic: string, payload: Buffer, packet: import("mqtt").IPublishPacket }[]>}
 *   The first `count` messages, in the order they arrived.
 */
function messages(client, count) {
  return new Promise((resolve) => {
    const received = [];
    client.on("message", (topic, payload, packet) => {
      received.push({ topic, payload, packet });
      if (received.length === count) {
        resolve(received);
      }
    });
  });
}

before(async () => {
  host = await startHost();
}, { timeout });

after(async () => {
  await Promise.all([...clients].map((client) => client.endAsync(true)));
  await host?.stop();
}, { timeout });

test("connects and reads the CONNACK properties", { timeout }, async () => {
  // Arrange, Act
  const { connack } = await connect(host.url);

  // Assert
  assert.equal(connack.reasonCode, 0);
  assert.equal(connack.properties.receiveMaximum, 256);
  assert.equal(connack.properties.subscriptionIdentifiersAvailable, false);
});

for (const qos of [0, 1, 2]) {
  test(`a publish at QoS ${qos} from MQTT.js reaches a subscriber once`, { timeout }, async () => {
    // Arrange
    const topic = `t/js/publish-${qos}`;
    const { client: subscriber } = await connect(host.url);
    const { client: publisher } = await connect(host.url);
    await subscriber.subscribeAsync(topic, { qos });
    const received = messages(subscriber, 2);

    // Act: the second message proves that nothing else came between it and the first.
    await publisher.publishAsync(topic, "hello", { qos });
    await publisher.publishAsync(topic, "end", { qos });

    // Assert
    const [first, last] = await received;
    assert.equal(first.topic, topic);
    assert.equal(first.payload.toString(), "hello");
    assert.equal(first.packet.qos, qos);
    assert.equal(last.payload.toString(), "end");
  });

  test(`MQTT.js is granted QoS ${qos} when it asks for it`, { timeout }, async () => {
    // Arrange
    const { client } = await connect(host.url);

    // Act
    const granted = await client.subscribeAsync(`t/js/granted-${qos}`, { qos });

    // Assert
    assert.equal(granted.length, 1);
    assert.equal(granted[0].qos, qos);
  });
}

test("a refused user name is reported as 0x86", { timeout }, async () => {
  // Arrange, Act
  const refused = connect(host.url, { username: "refuse-me" });

  // Assert
  await assert.rejects(refused, (error) => error.code === 0x86);
});

test("a second client with the same id takes the first one over", { timeout }, async () => {
  // Arrange
  const { client: first } = await connect(host.url, { clientId: "js-takeover" });
  const disconnected = once(first, "disconnect");

  // Act
  const { client: second } = await connect(host.url, { clientId: "js-takeover" });

  // Assert
  const [packet] = await disconnected;
  assert.equal(packet.reasonCode, 0x8e);
  assert.equal(second.connected, true);
});

test("a publish over the limit is refused with 0x97 and the connection stays open", { timeout }, async () => {
  // Arrange: the server's default limit is 65,536 bytes of payload.
  const topic = "t/js/over-the-limit";
  const { client } = await connect(host.url);
  await client.subscribeAsync(topic, { qos: 1 });
  const received = messages(client, 1);

  // Act
  const refused = client.publishAsync(topic, Buffer.alloc(70_000, 0x61), { qos: 1 });

  // Assert
  await assert.rejects(refused, (error) => error.code === 0x97);
  assert.equal(client.connected, true);
  await client.publishAsync(topic, "still here", { qos: 1 });
  const [message] = await received;
  assert.equal(message.payload.toString(), "still here");
});

for (const qos of [0, 1, 2]) {
  test(`a retained publish at QoS ${qos} is sent to a later subscriber with the retain flag`, { timeout }, async () => {
    // Arrange: the publish at QoS 1 behind it is acknowledged only once the server has handled both.
    const topic = `t/js/retained-${qos}`;
    const { client: publisher } = await connect(host.url);
    await publisher.publishAsync(topic, "state", { qos, retain: true });
    await publisher.publishAsync("t/js/sync", "done", { qos: 1 });
    const { client: subscriber } = await connect(host.url);
    const received = messages(subscriber, 2);

    // Act: the server sends the retained message from inside the subscribe, before the SUBACK (MQTT 5, 3.8.4).
    await subscriber.subscribeAsync(topic, { qos });
    await publisher.publishAsync(topic, "end", { qos });

    // Assert: the retained message first, with the flag; the publish after it without.
    const [retained, last] = await received;
    assert.equal(retained.payload.toString(), "state");
    assert.equal(retained.packet.retain, true);
    assert.equal(retained.packet.qos, qos);
    assert.equal(last.payload.toString(), "end");
    assert.equal(last.packet.retain, false);
  });
}

test("a retained message with a Message Expiry Interval is sent with what is left of it", { timeout }, async () => {
  // Arrange
  const topic = "t/js/retained-expiry";
  const { client: publisher } = await connect(host.url);
  await publisher.publishAsync(topic, "state", { qos: 1, retain: true, properties: { messageExpiryInterval: 60 } });
  const { client: subscriber } = await connect(host.url);
  const received = messages(subscriber, 1);

  // Act
  await subscriber.subscribeAsync(topic, { qos: 1 });

  // Assert: MQTT.js reads the property the server wrote, which is what is left of the 60 seconds.
  const [retained] = await received;
  assert.equal(retained.payload.toString(), "state");
  assert.equal(retained.packet.retain, true);
  const left = retained.packet.properties?.messageExpiryInterval;
  assert.ok(left >= 1 && left <= 60, `the Message Expiry Interval was ${left}`);
});

/** The properties the tests below send: a repeated user property name included, so that the order is checked. */
const sentProperties = {
  payloadFormatIndicator: true,
  contentType: "text/plain",
  responseTopic: "answers/js",
  correlationData: Buffer.from("req-7"),
  userProperties: { a: ["1", "3"], b: "2" },
};

/**
 * Asserts that a message arrived with `sentProperties`, unaltered.
 *
 * @param {import("mqtt").IPublishPacket} packet The PUBLISH as MQTT.js read it.
 */
function assertSentProperties(packet) {
  const properties = packet.properties ?? {};
  assert.equal(properties.payloadFormatIndicator, true);
  assert.equal(properties.contentType, "text/plain");
  assert.equal(properties.responseTopic, "answers/js");
  assert.equal(Buffer.from(properties.correlationData).toString(), "req-7");
  // MQTT.js makes the object without a prototype: compare its entries, in order.
  assert.deepEqual(Object.entries(properties.userProperties ?? {}), [["a", ["1", "3"]], ["b", "2"]]);
}

test("the properties of a publish reach a subscriber unaltered, with its lifetime counted down", { timeout }, async () => {
  // Arrange
  const topic = "t/js/properties";
  const { client: subscriber } = await connect(host.url);
  await subscriber.subscribeAsync(topic, { qos: 1 });
  const received = messages(subscriber, 1);
  const { client: publisher } = await connect(host.url);

  // Act
  await publisher.publishAsync(topic, "hi", { qos: 1, properties: { ...sentProperties, messageExpiryInterval: 60 } });

  // Assert
  const [message] = await received;
  assert.equal(message.payload.toString(), "hi");
  assertSentProperties(message.packet);
  const left = message.packet.properties?.messageExpiryInterval;
  assert.ok(left >= 1 && left <= 60, `the Message Expiry Interval was ${left}`);
});

test("a retained message is sent to a later subscriber with its properties", { timeout }, async () => {
  // Arrange
  const topic = "t/js/retained-properties";
  const { client: publisher } = await connect(host.url);
  await publisher.publishAsync(topic, "state", { qos: 1, retain: true, properties: sentProperties });
  const { client: subscriber } = await connect(host.url);
  const received = messages(subscriber, 1);

  // Act
  await subscriber.subscribeAsync(topic, { qos: 1 });

  // Assert
  const [retained] = await received;
  assert.equal(retained.packet.retain, true);
  assertSentProperties(retained.packet);
});

test("a request is answered on its Response Topic with its Correlation Data", { timeout }, async () => {
  // Arrange
  const requestTopic = "t/js/requests";
  const answerTopic = "t/js/answers";
  const { client: responder } = await connect(host.url);
  await responder.subscribeAsync(requestTopic, { qos: 1 });
  const requests = messages(responder, 1);
  const { client: requester } = await connect(host.url);
  await requester.subscribeAsync(answerTopic, { qos: 1 });
  const answers = messages(requester, 1);

  // Act
  await requester.publishAsync(requestTopic, "question", {
    qos: 1,
    properties: { responseTopic: answerTopic, correlationData: Buffer.from("req-7") },
  });
  const [request] = await requests;
  const { responseTopic, correlationData } = request.packet.properties ?? {};
  await responder.publishAsync(responseTopic, "answer", {
    qos: 1,
    properties: { correlationData, contentType: "text/plain" },
  });

  // Assert
  const [answer] = await answers;
  assert.equal(responseTopic, answerTopic);
  assert.equal(answer.payload.toString(), "answer");
  assert.equal(Buffer.from(answer.packet.properties?.correlationData).toString(), "req-7");
  assert.equal(answer.packet.properties?.contentType, "text/plain");
});

test("a subscription with Retain Handling 2 is sent no retained message", { timeout }, async () => {
  // Arrange
  const topic = "t/js/retain-handling-2";
  const { client: publisher } = await connect(host.url);
  await publisher.publishAsync(topic, "state", { qos: 1, retain: true });
  const { client: subscriber } = await connect(host.url);
  const received = messages(subscriber, 1);

  // Act: Retain As Published as well, so that the publish that follows keeps its flag.
  await subscriber.subscribeAsync(topic, { qos: 1, rh: 2, rap: true });
  await publisher.publishAsync(topic, "newer", { qos: 1, retain: true });

  // Assert: nothing from the store came before the publish.
  const [first] = await received;
  assert.equal(first.payload.toString(), "newer");
  assert.equal(first.packet.retain, true);
});

test("a retained publish with an empty payload removes the retained message", { timeout }, async () => {
  // Arrange
  const topic = "t/js/retained-removed";
  const { client: publisher } = await connect(host.url);
  await publisher.publishAsync(topic, "state", { qos: 1, retain: true });
  await publisher.publishAsync(topic, "", { qos: 1, retain: true });
  const { client: subscriber } = await connect(host.url);
  const received = messages(subscriber, 1);

  // Act
  await subscriber.subscribeAsync(topic, { qos: 1 });
  await publisher.publishAsync(topic, "end", { qos: 1 });

  // Assert
  const [first] = await received;
  assert.equal(first.payload.toString(), "end");
  assert.equal(first.packet.retain, false);
});

test("a client that asked for No Local does not get its own publish back", { timeout }, async () => {
  // Arrange
  const topic = "t/js/no-local";
  const { client: noLocal } = await connect(host.url);
  const { client: other } = await connect(host.url);
  await noLocal.subscribeAsync(topic, { qos: 1, nl: true });
  await other.subscribeAsync(topic, { qos: 1 });
  const ownMessages = messages(noLocal, 1);
  const othersMessages = messages(other, 2);

  // Act
  await noLocal.publishAsync(topic, "mine", { qos: 1 });
  await other.publishAsync(topic, "theirs", { qos: 1 });

  // Assert: the first client got only what the other one published; the other one got both.
  const [first] = await ownMessages;
  const [mine, theirs] = await othersMessages;
  assert.equal(first.payload.toString(), "theirs");
  assert.equal(mine.payload.toString(), "mine");
  assert.equal(theirs.payload.toString(), "theirs");
});

test("a publish of 200,000 bytes from the host arrives whole", { timeout }, async () => {
  // Arrange: a host of its own, which accepts payloads of up to 262,144 bytes.
  const largeHost = await startHost(["--max-publish-payload-bytes", "262144"]);
  try {
    const topic = "t/js/large";
    const payload = Buffer.alloc(200_000);
    for (let i = 0; i < payload.length; i++) {
      payload[i] = (i * 31) & 0xff;
    }

    const { client: subscriber } = await connect(largeHost.url);
    const { client: publisher } = await connect(largeHost.url);
    await subscriber.subscribeAsync(topic, { qos: 1 });
    const received = messages(subscriber, 1);

    // Act
    await publisher.publishAsync(topic, payload, { qos: 1 });

    // Assert
    const [message] = await received;
    assert.equal(message.payload.length, payload.length);
    assert.ok(message.payload.equals(payload));
    await Promise.all([subscriber.endAsync(), publisher.endAsync()]);
  } finally {
    await largeHost.stop();
  }
});

test("two hundred QoS 2 publishes in a row all arrive once", { timeout }, async () => {
  // Arrange
  const topic = "t/js/two-hundred";
  const count = 200;
  const { client: subscriber } = await connect(host.url);
  const { client: publisher } = await connect(host.url);
  await subscriber.subscribeAsync(topic, { qos: 2 });
  const received = messages(subscriber, count + 1);

  // Act: none is awaited before the next is sent; the last message proves that nothing came twice.
  const published = [];
  for (let i = 0; i < count; i++) {
    published.push(publisher.publishAsync(topic, `m${i}`, { qos: 2 }));
  }

  await Promise.all(published);
  await publisher.publishAsync(topic, "end", { qos: 2 });

  // Assert
  const payloads = (await received).map((message) => message.payload.toString());
  const expected = Array.from({ length: count }, (_, i) => `m${i}`);
  assert.deepEqual(payloads, [...expected, "end"]);
});

test("a group of MQTT.js and MQTTnet members shares the messages, and a plain subscriber gets them all", { timeout }, async (t) => {
  // Arrange: one member is MQTT.js, the other an MQTTnet client in a process of its own.
  const topic = "t/js/shared";
  const filter = `$share/mixed/${topic}`;
  const count = 10;
  const { client: member } = await connect(host.url);
  const granted = await member.subscribeAsync(filter, { qos: 1 });
  const worker = await startMqttNetWorker(host.url, { clientId: "net-worker-1", filter, qos: 1 });
  t.after(() => worker.stop());
  const { client: plain } = await connect(host.url);
  await plain.subscribeAsync(topic, { qos: 1 });
  const { client: publisher } = await connect(host.url);
  const toMember = [];
  member.on("message", (_, payload) => toMember.push(payload.toString()));
  const toPlain = messages(plain, count);
  const toGroup = new Promise((resolve) => {
    const check = () => {
      if (toMember.length + worker.received.length >= count) {
        resolve();
      }
    };
    member.on("message", check);
    worker.onMessage(check);
    check();
  });

  // Act: each publish is acknowledged, so the server has sent it on before the next.
  for (let i = 0; i < count; i++) {
    await publisher.publishAsync(topic, `m${i}`, { qos: 1 });
  }

  await toGroup;

  // Assert: every message once across the group, half to each member in turn, all to the plain one.
  const expected = Array.from({ length: count }, (_, i) => `m${i}`);
  assert.equal(granted[0].qos, 1);
  assert.deepEqual([...toMember, ...worker.received].sort(), [...expected].sort());
  assert.equal(toMember.length, count / 2);
  assert.equal(worker.received.length, count / 2);
  assert.deepEqual((await toPlain).map((message) => message.payload.toString()), expected);
});

test("a resumed session keeps its subscription and sends what was published while it was away", { timeout }, async (t) => {
  // Arrange: a host of its own that keeps sessions, stopped whatever happens next.
  const sessionHost = await startHost(["--max-session-expiry-seconds", "3600"]);
  t.after(() => sessionHost.stop());
  const topic = "t/js/session";
  const session = { clientId: "js-session", clean: false, properties: { sessionExpiryInterval: 60 } };
  const { client: first, connack: firstConnack } = await connect(sessionHost.url, session);
  await first.subscribeAsync(topic, { qos: 1 });
  await first.endAsync();
  const { client: publisher } = await connect(sessionHost.url);
  await publisher.publishAsync(topic, "while away", { qos: 1 });

  // Act: a new client with the same id and Clean Start 0; it does not subscribe.
  const second = open(sessionHost.url, session);
  const received = messages(second, 1);
  const [connack] = await once(second, "connect");

  // Assert
  assert.equal(firstConnack.sessionPresent, false);
  assert.equal(connack.sessionPresent, true);
  const [message] = await received;
  assert.equal(message.topic, topic);
  assert.equal(message.payload.toString(), "while away");
  assert.equal(message.packet.qos, 1);
});

test("a subscription with a Subscription Identifier gets it with the retained message and with a publish", { timeout }, async (t) => {
  // Arrange: a host of its own that supports subscription identifiers, stopped whatever happens next.
  const identifierHost = await startHost(["--subscription-identifiers", "true"]);
  t.after(() => identifierHost.stop());
  const { client: publisher } = await connect(identifierHost.url);
  await publisher.publishAsync("t/js/si-1", "state", { qos: 1, retain: true });
  const { client: subscriber, connack } = await connect(identifierHost.url);
  const received = messages(subscriber, 4);

  // Act: one byte of identifier and the largest there is, then a subscription without one.
  await subscriber.subscribeAsync("t/js/si-1", { qos: 1, properties: { subscriptionIdentifier: 7 } });
  await subscriber.subscribeAsync("t/js/si-2", { qos: 1, properties: { subscriptionIdentifier: 268435455 } });
  await subscriber.subscribeAsync("t/js/si-3", { qos: 1 });
  await publisher.publishAsync("t/js/si-1", "live", { qos: 1 });
  await publisher.publishAsync("t/js/si-2", "live", { qos: 1 });
  await publisher.publishAsync("t/js/si-3", "live", { qos: 1 });

  // Assert
  assert.equal(connack.properties.subscriptionIdentifiersAvailable, true);
  const [retained, first, second, third] = await received;
  assert.equal(retained.payload.toString(), "state");
  assert.equal(retained.packet.retain, true);
  assert.equal(retained.packet.properties?.subscriptionIdentifier, 7);
  assert.equal(first.topic, "t/js/si-1");
  assert.equal(first.packet.properties?.subscriptionIdentifier, 7);
  assert.equal(second.topic, "t/js/si-2");
  assert.equal(second.packet.properties?.subscriptionIdentifier, 268435455);
  assert.equal(third.topic, "t/js/si-3");
  assert.equal(third.packet.properties?.subscriptionIdentifier, undefined);
});

/**
 * Opens a client that names the host's Authentication Method and answers its challenge.
 *
 * @param {string} url The WebSocket URL of the MQTT endpoint.
 * @param {(challenge: Buffer) => Buffer} answer What to answer a challenge with.
 * @param {string} [method] The Authentication Method of the CONNECT.
 * @returns {{ client: import("mqtt").MqttClient, challenges: string[] }}
 *   The client, connecting, and the challenges it has received so far, as text.
 */
function openWithAuthentication(url, answer, method = "MQTTWIRE-TEST") {
  const client = open(url, {
    properties: { authenticationMethod: method, authenticationData: Buffer.from("hello") },
  });
  const challenges = [];

  // MQTT.js calls this for every AUTH packet the server sends; the packet handed back is sent.
  client.handleAuth = (packet, callback) => {
    const challenge = packet.properties.authenticationData;
    challenges.push(challenge.toString());
    callback(null, {
      cmd: "auth",
      reasonCode: 0x18,
      properties: { authenticationMethod: method, authenticationData: answer(challenge) },
    });
  };

  return { client, challenges };
}

test("enhanced authentication: a challenge answered rightly is accepted with the host's last word", { timeout }, async (t) => {
  // Arrange: a host of its own that takes part in enhanced authentication, stopped whatever happens next.
  const authenticationHost = await startHost(["--enhanced-authentication", "true"]);
  t.after(() => authenticationHost.stop());
  const { client, challenges } = openWithAuthentication(
    authenticationHost.url,
    (challenge) => Buffer.concat([Buffer.from("r:"), challenge]),
  );
  const received = messages(client, 1);

  // Act
  const [connack] = await once(client, "connect");
  await client.subscribeAsync("t/js/auth", { qos: 1 });
  await client.publishAsync("t/js/auth", "after the exchange", { qos: 1 });

  // Assert
  assert.equal(connack.reasonCode, 0);
  assert.equal(connack.properties.authenticationMethod, "MQTTWIRE-TEST");
  assert.equal(connack.properties.authenticationData.toString(), "ok");
  assert.deepEqual(challenges, ["c:hello"]);
  const [message] = await received;
  assert.equal(message.payload.toString(), "after the exchange");
});

test("enhanced authentication: a wrong answer is refused with 0x87, another method with 0x8C", { timeout }, async (t) => {
  // Arrange
  const authenticationHost = await startHost(["--enhanced-authentication", "true"]);
  t.after(() => authenticationHost.stop());

  // Act: each refusal is awaited before the next client opens, so that neither rejects unobserved.
  const wrong = openWithAuthentication(authenticationHost.url, () => Buffer.from("wrong"));
  await assert.rejects(once(wrong.client, "connect"), (error) => error.code === 0x87);
  const other = openWithAuthentication(authenticationHost.url, (challenge) => challenge, "SOMETHING-ELSE");
  await assert.rejects(once(other.client, "connect"), (error) => error.code === 0x8c);

  // Assert
  assert.deepEqual(wrong.challenges, ["c:hello"]);
  assert.deepEqual(other.challenges, []);
});

test("enhanced authentication: a host that takes no part refuses a method with 0x8C", { timeout }, async () => {
  // Arrange, Act
  const { client, challenges } = openWithAuthentication(host.url, (challenge) => challenge);
  const refused = once(client, "connect");

  // Assert
  await assert.rejects(refused, (error) => error.code === 0x8c);
  assert.deepEqual(challenges, []);
});

test("the client is told 0x8B when the host stops", { timeout }, async (t) => {
  // Arrange: a host of its own, because this test stops it. It is stopped whatever happens next:
  // a host left running would keep this process alive until the CI job's limit. `stop` runs once
  // and hands every later caller the same promise.
  const stoppingHost = await startHost();
  t.after(() => stoppingHost.stop());
  const { client } = await connect(stoppingHost.url);
  const disconnected = once(client, "disconnect");

  // Act
  await stoppingHost.stop();

  // Assert
  const [packet] = await disconnected;
  assert.equal(packet.reasonCode, 0x8b);
});
