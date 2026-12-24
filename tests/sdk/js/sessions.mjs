// Official JavaScript SDK: sessions, with a connection that breaks in the middle, over AMQP or WebSocket.
import assert from "node:assert/strict";
import net from "node:net";
import { setTimeout as sleep } from "node:timers/promises";
import { ServiceBusClient } from "@azure/service-bus";
import WebSocket from "ws";

const queue = "session-orders";
const webSocket = process.env.AZBUS_TRANSPORT === "websocket";
const port = webSocket ? process.env.AZBUS_HTTP_PORT : process.env.AZBUS_AMQP_PORT;
const client = new ServiceBusClient(
  `Endpoint=sb://localhost:${port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;`,
  webSocket ? { webSocketOptions: { webSocket: WebSocket } } : {},
);
const sender = client.createSender(queue);

async function send(sessionId, ...bodies) {
  for (const body of bodies) await sender.sendMessages({ body, sessionId });
}

async function accept(session) {
  for (let attempt = 1; ; attempt++) {
    try {
      const options = { abortSignal: AbortSignal.timeout(15000) };
      return await (session ? client.acceptSession(queue, session, options) : client.acceptNextSession(queue, options));
    } catch (error) {
      console.log(`accept ${session ?? "next"}, attempt ${attempt}: ${error.message}`);
      if (attempt === 4) throw error;
      await sleep(1000);
    }
  }
}

async function receive(receiver, ...expected) {
  const got = [];
  while (got.length < expected.length) {
    const more = await receiver.receiveMessages(expected.length - got.length, { maxWaitTimeInMs: 10000 });
    if (more.length === 0) break;
    got.push(...more);
  }
  const text = got.map((message) => message.body);
  console.log(`js ${receiver.sessionId}: ${text} (deliveries ${got.map((message) => message.deliveryCount)})`);
  assert.deepEqual(text, expected);
  return got;
}

async function close(receiver) {
  await receiver.close().catch((error) => console.log(`close after the cut: ${error.message}`));
}

function cut() {
  return new Promise((resolve, reject) => {
    net.connect(Number(process.env.AZBUS_CUT_PORT), "127.0.0.1").on("error", reject).on("close", resolve).resume();
  });
}

// The receiver doesn't renew its lock. It finds out while it waits for a message, or later.
async function loseSession(sessionId, waits) {
  const shortQueue = "short-sessions";
  const shortSender = client.createSender(shortQueue);
  await shortSender.sendMessages({ body: "only", sessionId });
  await shortSender.close();
  const loser = await client.acceptSession(shortQueue, sessionId, { maxAutoLockRenewalDurationInMs: 0 });
  await receive(loser, "only");
  if (!waits) await sleep(7000);
  const start = Date.now();
  await assert.rejects(
    async () => {
      while (Date.now() - start < 30000) await loser.receiveMessages(1, { maxWaitTimeInMs: 20000 });
    },
    (error) => {
      console.log(`js lost its session, waits=${waits}: ${error.code} after ${(Date.now() - start) / 1000} s`);
      return error.code === "SessionLockLost";
    },
  );
  await close(loser);
  const next = await client.acceptSession(shortQueue, sessionId);
  for (const message of await receive(next, "only")) await next.completeMessage(message);
  await next.close();
}

try {
  await send("a", "1", "2", "3");
  await send("b", "x");
  let a = await accept("a");
  let b = await accept("b");
  await a.setSessionState("kept");
  const first = await receive(a, "1", "2", "3");
  await receive(b, "x");
  await a.completeMessage(first[0]);

  await cut();
  console.log("connection cut");
  await close(a);
  await close(b);

  a = await accept("a");
  assert.equal(await a.getSessionState(), "kept");
  for (const message of await receive(a, "2", "3")) await a.completeMessage(message);
  b = await accept();
  assert.equal(b.sessionId, "b");
  for (const message of await receive(b, "x")) await b.completeMessage(message);
  await b.close();

  await send("a", "4", "5");
  await receive(a, "4", "5");
  await a.close();
  a = await accept("a");
  for (const message of await receive(a, "4", "5")) await a.completeMessage(message);
  await a.close();
  await loseSession("waiting", true);
  await loseSession("busy", false);
} finally {
  await client.close();
}
console.log("JS_SESSIONS_OK");
