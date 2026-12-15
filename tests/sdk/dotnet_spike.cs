#:package Azure.Messaging.ServiceBus@7.20.1
using Azure.Messaging.ServiceBus;

var port = Environment.GetEnvironmentVariable("AZBUS_AMQP_PORT") ?? "10040";
var connectionString =
    $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

await using var client = new ServiceBusClient(connectionString);
await using var sender = client.CreateSender("orders");

// 1. Send a single message with custom application properties.
var single = new ServiceBusMessage("hello-from-dotnet-sdk")
{
    MessageId = "sdk-msg-1",
    Subject = "order.created",
    ContentType = "text/plain",
};
single.ApplicationProperties["region"] = "apac";
single.ApplicationProperties["priority"] = 3;
await sender.SendMessageAsync(single);

// 2. Send a Service Bus batch (AMQP message-format 0x80013700).
using var batch = await sender.CreateMessageBatchAsync();
if (!batch.TryAddMessage(new ServiceBusMessage("batch-item-1") { MessageId = "sdk-msg-2" }))
    throw new InvalidOperationException("Failed to add batch-item-1");
if (!batch.TryAddMessage(new ServiceBusMessage("batch-item-2") { MessageId = "sdk-msg-3" }))
    throw new InvalidOperationException("Failed to add batch-item-2");
await sender.SendMessagesAsync(batch);

// 3. Peek messages without locking or incrementing DeliveryCount.
await using var receiver = client.CreateReceiver("orders");
var peeked = await receiver.PeekMessagesAsync(maxMessages: 10);
if (peeked.Count != 3 || peeked[0].Body.ToString() != "hello-from-dotnet-sdk")
    throw new InvalidOperationException($"Unexpected peek count/body: {peeked.Count}");

// 4. Receive in PeekLock mode, renew lock & complete msg 1, dead-letter msg 2, defer + receive-deferred msg 3.
var m1 = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5))
    ?? throw new InvalidOperationException("Expected message 1");
if (m1.Body.ToString() != "hello-from-dotnet-sdk" || m1.MessageId != "sdk-msg-1")
    throw new InvalidOperationException($"Unexpected m1: {m1.MessageId} / {m1.Body}");
if (!Equals(m1.ApplicationProperties["region"], "apac"))
    throw new InvalidOperationException("Missing application property `region`");
await receiver.RenewMessageLockAsync(m1);
await receiver.CompleteMessageAsync(m1);

var m2 = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5))
    ?? throw new InvalidOperationException("Expected message 2");
if (m2.Body.ToString() != "batch-item-1")
    throw new InvalidOperationException($"Unexpected m2: {m2.Body}");
await receiver.DeadLetterMessageAsync(m2, "PoisonOrder", "Rejected by SDK spike");

var m3 = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5))
    ?? throw new InvalidOperationException("Expected message 3");
if (m3.Body.ToString() != "batch-item-2")
    throw new InvalidOperationException($"Unexpected m3: {m3.Body}");
await receiver.DeferMessageAsync(m3);

var deferred = await receiver.ReceiveDeferredMessageAsync(m3.SequenceNumber);
if (deferred.Body.ToString() != "batch-item-2" || deferred.SequenceNumber != m3.SequenceNumber)
    throw new InvalidOperationException($"Unexpected deferred msg: {deferred.Body}");
await receiver.CompleteMessageAsync(deferred);

// 5. Schedule two messages: cancel the far-future one and receive the +1s one when due.
var cancelSeq = await sender.ScheduleMessageAsync(
    new ServiceBusMessage("should-be-cancelled"),
    DateTimeOffset.UtcNow.AddMinutes(10));
await sender.CancelScheduledMessageAsync(cancelSeq);

var dueSeq = await sender.ScheduleMessageAsync(
    new ServiceBusMessage("scheduled-and-due") { MessageId = "sdk-msg-sched" },
    DateTimeOffset.UtcNow.AddSeconds(1));
var schedReceived = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5))
    ?? throw new InvalidOperationException("Expected scheduled message once due");
if (schedReceived.Body.ToString() != "scheduled-and-due" || schedReceived.SequenceNumber != dueSeq)
    throw new InvalidOperationException($"Unexpected scheduled msg: {schedReceived.SequenceNumber} / {schedReceived.Body}");
await receiver.CompleteMessageAsync(schedReceived);

// 6. Receive dead-lettered message 2 from `$deadletterqueue`.
await using var dlqReceiver = client.CreateReceiver("orders", new ServiceBusReceiverOptions
{
    SubQueue = SubQueue.DeadLetter,
    ReceiveMode = ServiceBusReceiveMode.ReceiveAndDelete,
});
var dlqMsg = await dlqReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5))
    ?? throw new InvalidOperationException("Expected dead-letter message");
if (dlqMsg.Body.ToString() != "batch-item-1" || dlqMsg.DeadLetterReason != "PoisonOrder")
    throw new InvalidOperationException($"Unexpected DLQ msg: {dlqMsg.Body} / {dlqMsg.DeadLetterReason}");

Console.WriteLine("DOTNET_SDK_SPIKE_OK: single + batch + peek + renew + complete + dead-letter + defer/receive-deferred + schedule/cancel + DLQ passed");
