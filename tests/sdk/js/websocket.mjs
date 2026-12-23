import assert from "node:assert/strict";
import { ServiceBusClient } from "@azure/service-bus";
import WebSocket from "ws";

// The SDK always uses `wss://` for WebSockets, also with UseDevelopmentEmulator=true.
const client = new ServiceBusClient(
  `Endpoint=sb://localhost:${process.env.AZBUS_HTTP_PORT};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;`,
  { webSocketOptions: { webSocket: WebSocket } },
);
try {
  await client.createSender("orders").sendMessages({ body: "js-over-websocket", messageId: "js-ws-1" });
  const receiver = client.createReceiver("orders");
  const [message] = await receiver.receiveMessages(1, { maxWaitTimeInMs: 10000 });
  assert.equal(message?.body, "js-over-websocket");
  await receiver.completeMessage(message);
} finally {
  await client.close();
}
console.log("JS_WEBSOCKET_OK");
