// Official JavaScript SDK: large messages both ways, over AMQP or WebSocket.
import assert from "node:assert/strict";
import { ServiceBusClient } from "@azure/service-bus";
import WebSocket from "ws";

const webSocket = process.env.AZBUS_TRANSPORT === "websocket";
const port = webSocket ? process.env.AZBUS_HTTP_PORT : process.env.AZBUS_AMQP_PORT;
// The SDK always uses `wss://` for WebSockets, also with UseDevelopmentEmulator=true.
const client = new ServiceBusClient(
  `Endpoint=sb://localhost:${port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;`,
  webSocket ? { webSocketOptions: { webSocket: WebSocket } } : {},
);
const body = (size) => Buffer.from(Array.from({ length: size }, (_, i) => i % 251));
try {
  const sender = client.createSender("orders");
  for (const size of process.env.AZBUS_SIZES.split(",").map(Number)) {
    await sender.sendMessages({ body: body(size), messageId: `js-${size}` });
    const receiver = client.createReceiver("orders");
    const [message] = await receiver.receiveMessages(1, { maxWaitTimeInMs: 10000 });
    assert.ok(message, `${size} bytes: nothing received`);
    assert.ok(body(size).equals(Buffer.from(message.body)), `${size} bytes changed`);
    await receiver.completeMessage(message);
    await receiver.close();
    console.log(`js ${size} ok`);
  }
  await assert.rejects(
    sender.sendMessages({ body: body(256 * 1024 + 1), messageId: "js-too-large" }),
    (error) => {
      console.log("js too large:", error.code, error.message);
      return error.code === "MessageSizeExceeded";
    },
  );
} finally {
  await client.close();
}
console.log("JS_LARGE_OK");
