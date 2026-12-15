import assert from "node:assert/strict";
import { ServiceBusClient } from "@azure/service-bus";

const port = process.env.AZBUS_AMQP_PORT ?? "10040";
const connectionString = `Endpoint=sb://127.0.0.1:${port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;`;

const client = new ServiceBusClient(connectionString);
try {
  const sender = client.createSender("orders");

  // 1. Single + batch send.
  await sender.sendMessages({
    body: "hello-from-js-sdk",
    messageId: "js-msg-1",
    subject: "order.created",
    contentType: "text/plain",
    applicationProperties: { region: "apac", priority: 3 },
  });

  const batch = await sender.createMessageBatch();
  assert.equal(batch.tryAddMessage({ body: "js-batch-1", messageId: "js-msg-2" }), true);
  assert.equal(batch.tryAddMessage({ body: "js-batch-2", messageId: "js-msg-3" }), true);
  await sender.sendMessages(batch);

  // 2. Peek, receive, renew lock, complete, dead-letter, defer + receive-deferred.
  const receiver = client.createReceiver("orders");
  const peeked = await receiver.peekMessages(10);
  assert.equal(peeked.length, 3, `expected 3 peeked messages, got ${peeked.length}`);
  assert.equal(String(peeked[0].body), "hello-from-js-sdk");

  const [m1] = await receiver.receiveMessages(1, { maxWaitTimeInMs: 5000 });
  assert.ok(m1, "expected m1");
  assert.equal(String(m1.body), "hello-from-js-sdk");
  assert.equal(m1.messageId, "js-msg-1");
  assert.equal(m1.applicationProperties?.region, "apac");
  await receiver.renewMessageLock(m1);
  await receiver.completeMessage(m1);

  const [m2] = await receiver.receiveMessages(1, { maxWaitTimeInMs: 5000 });
  assert.ok(m2, "expected m2");
  assert.equal(String(m2.body), "js-batch-1");
  await receiver.deadLetterMessage(m2, {
    deadLetterReason: "PoisonOrder",
    deadLetterErrorDescription: "Rejected by JS SDK probe",
  });

  const [m3] = await receiver.receiveMessages(1, { maxWaitTimeInMs: 5000 });
  assert.ok(m3, "expected m3");
  assert.equal(String(m3.body), "js-batch-2");
  await receiver.deferMessage(m3);

  const [deferred] = await receiver.receiveDeferredMessages(m3.sequenceNumber);
  assert.ok(deferred, "expected deferred message");
  assert.equal(String(deferred.body), "js-batch-2");
  await receiver.completeMessage(deferred);

  // 3. Schedule + cancel + due delivery.
  const [cancelSeq] = await sender.scheduleMessages(
    { body: "js-cancel" },
    new Date(Date.now() + 10 * 60_000),
  );
  await sender.cancelScheduledMessages(cancelSeq);

  const [dueSeq] = await sender.scheduleMessages(
    { body: "js-scheduled-due", messageId: "js-sched-1" },
    new Date(Date.now() + 1000),
  );
  const [sched] = await receiver.receiveMessages(1, { maxWaitTimeInMs: 5000 });
  assert.ok(sched, "expected scheduled message");
  assert.equal(String(sched.body), "js-scheduled-due");
  assert.equal(sched.sequenceNumber.toString(), dueSeq.toString());
  await receiver.completeMessage(sched);

  await receiver.close();
  await sender.close();

  // 4. Dead-letter queue receive.
  const dlqReceiver = client.createReceiver("orders", {
    subQueueType: "deadLetter",
    receiveMode: "receiveAndDelete",
  });
  const [dlq] = await dlqReceiver.receiveMessages(1, { maxWaitTimeInMs: 5000 });
  assert.ok(dlq, "expected DLQ message");
  assert.equal(String(dlq.body), "js-batch-1");
  assert.equal(dlq.deadLetterReason, "PoisonOrder");
  await dlqReceiver.close();

  // 5. Topic fan-out + SQL-92 filter & rule action (`events` -> `all` and `urgent`).
  const topicSender = client.createSender("events");
  await topicSender.sendMessages({
    body: "js-topic-urgent",
    messageId: "js-evt-1",
    applicationProperties: { region: "apac", priority: 5 },
  });
  await topicSender.sendMessages({
    body: "js-topic-low",
    messageId: "js-evt-2",
    applicationProperties: { region: "emea", priority: 1 },
  });
  await topicSender.close();

  const urgentSub = client.createReceiver("events", "urgent");
  const [uMsg] = await urgentSub.receiveMessages(1, { maxWaitTimeInMs: 5000 });
  assert.ok(uMsg, "expected urgent sub msg");
  assert.equal(String(uMsg.body), "js-topic-urgent");
  assert.equal(uMsg.applicationProperties?.processed_by, "urgent-sub");
  await urgentSub.completeMessage(uMsg);
  await urgentSub.close();

  const allSub = client.createReceiver("events", "all", { receiveMode: "receiveAndDelete" });
  const aMsgs = await allSub.receiveMessages(2, { maxWaitTimeInMs: 5000 });
  assert.deepEqual(
    aMsgs.map((m) => String(m.body)),
    ["js-topic-urgent", "js-topic-low"],
  );
  await allSub.close();

  console.log(
    "JS_SDK_SPIKE_OK: queue + $management + topics/subscriptions/SQL-92 filter+action passed",
  );
} finally {
  await client.close();
}
