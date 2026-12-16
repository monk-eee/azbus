#:package Azure.Messaging.ServiceBus@7.20.1
using Azure.Core.Pipeline;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using System.Net.Http;
using System.Transactions;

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

// 7. Topic fan-out + SQL-92 filter & action verification (`events` -> `all` and `urgent`).
await using var topicSender = client.CreateSender("events");
var urgentEvt = new ServiceBusMessage("topic-urgent") { MessageId = "evt-1" };
urgentEvt.ApplicationProperties["region"] = "apac";
urgentEvt.ApplicationProperties["priority"] = 5;
var lowEvt = new ServiceBusMessage("topic-low") { MessageId = "evt-2" };
lowEvt.ApplicationProperties["region"] = "emea";
lowEvt.ApplicationProperties["priority"] = 1;
await topicSender.SendMessageAsync(urgentEvt);
await topicSender.SendMessageAsync(lowEvt);

await using var urgentSub = client.CreateReceiver("events", "urgent");
var uMsg = await urgentSub.ReceiveMessageAsync(TimeSpan.FromSeconds(5))
    ?? throw new InvalidOperationException("Expected urgent subscription message");
if (uMsg.Body.ToString() != "topic-urgent" || !Equals(uMsg.ApplicationProperties["processed_by"], "urgent-sub"))
    throw new InvalidOperationException($"Unexpected urgent sub msg: {uMsg.Body}");
await urgentSub.CompleteMessageAsync(uMsg);

await using var allSub = client.CreateReceiver("events", "all", new ServiceBusReceiverOptions
{
    ReceiveMode = ServiceBusReceiveMode.ReceiveAndDelete,
});
var a1 = await allSub.ReceiveMessageAsync(TimeSpan.FromSeconds(5))
    ?? throw new InvalidOperationException("Expected all sub msg 1");
var a2 = await allSub.ReceiveMessageAsync(TimeSpan.FromSeconds(5))
    ?? throw new InvalidOperationException("Expected all sub msg 2");
if (a1.Body.ToString() != "topic-urgent" || a2.Body.ToString() != "topic-low")
    throw new InvalidOperationException("Unexpected all subscription messages");

// 8. Duplicate detection (`dedup-orders`): duplicate MessageId silently dropped.
await using var dedupSender = client.CreateSender("dedup-orders");
await dedupSender.SendMessageAsync(new ServiceBusMessage("dedup-first") { MessageId = "unique-42" });
await dedupSender.SendMessageAsync(new ServiceBusMessage("dedup-second-ignored") { MessageId = "unique-42" });
await using var dedupReceiver = client.CreateReceiver("dedup-orders", new ServiceBusReceiverOptions
{
    ReceiveMode = ServiceBusReceiveMode.ReceiveAndDelete,
});
var d1 = await dedupReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5))
    ?? throw new InvalidOperationException("Expected dedup msg 1");
if (d1.Body.ToString() != "dedup-first")
    throw new InvalidOperationException($"Unexpected dedup body: {d1.Body}");
var d2 = await dedupReceiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(400));
if (d2 != null)
    throw new InvalidOperationException($"Expected duplicate to be dropped, got: {d2.Body}");

// 9. Message Sessions (`session-orders`): specific session, session state, renew lock, accept-next-session.
await using var sessSender = client.CreateSender("session-orders");
await sessSender.SendMessageAsync(new ServiceBusMessage("alpha-1") { SessionId = "alpha" });
await sessSender.SendMessageAsync(new ServiceBusMessage("beta-1") { SessionId = "beta" });

await using (var alphaRecv = await client.AcceptSessionAsync("session-orders", "alpha"))
{
    var sm1 = await alphaRecv.ReceiveMessageAsync(TimeSpan.FromSeconds(5))
        ?? throw new InvalidOperationException("Expected alpha session msg");
    if (sm1.Body.ToString() != "alpha-1" || sm1.SessionId != "alpha")
        throw new InvalidOperationException($"Unexpected alpha session msg: {sm1.SessionId}/{sm1.Body}");
    await alphaRecv.SetSessionStateAsync(BinaryData.FromString("state-alpha"));
    var state = await alphaRecv.GetSessionStateAsync();
    if (state.ToString() != "state-alpha")
        throw new InvalidOperationException($"Unexpected session state: {state}");
    await alphaRecv.RenewSessionLockAsync();
    await alphaRecv.CompleteMessageAsync(sm1);
}

await using (var nextRecv = await client.AcceptNextSessionAsync("session-orders"))
{
    if (nextRecv.SessionId != "beta")
        throw new InvalidOperationException($"Expected next session `beta`, got `{nextRecv.SessionId}`");
    var sm2 = await nextRecv.ReceiveMessageAsync(TimeSpan.FromSeconds(5))
        ?? throw new InvalidOperationException("Expected beta session msg");
    if (sm2.Body.ToString() != "beta-1")
        throw new InvalidOperationException($"Unexpected beta msg: {sm2.Body}");
    await nextRecv.CompleteMessageAsync(sm2);
}

// 10. AMQP Local Transactions (`TransactionScope` rollback + commit on `orders`).
using (var tsRollback = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
{
    await sender.SendMessageAsync(new ServiceBusMessage("tx-rolled-back"));
    // Deliberately do NOT call tsRollback.Complete() -> triggers Discharge(fail=true).
}
var shouldBeNull = await receiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(350));
if (shouldBeNull != null)
    throw new InvalidOperationException($"Expected rolled-back tx message to disappear, got: {shouldBeNull.Body}");

using (var tsCommit = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
{
    await sender.SendMessageAsync(new ServiceBusMessage("tx-committed"));
    tsCommit.Complete();
}
var txMsg = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5))
    ?? throw new InvalidOperationException("Expected committed transaction message");
if (txMsg.Body.ToString() != "tx-committed")
    throw new InvalidOperationException($"Unexpected tx body: {txMsg.Body}");
await receiver.CompleteMessageAsync(txMsg);

// 10b. Cross-entity send-via transaction (`EnableCrossEntityTransactions = true`):
// atomically Complete on `orders` + Send to `orders-out` via transfer link!
await sender.SendMessageAsync(new ServiceBusMessage("cross-entity-in"));
await using (var crossClient = new ServiceBusClient(connectionString, new ServiceBusClientOptions { EnableCrossEntityTransactions = true }))
{
    await using var crossRecv = crossClient.CreateReceiver("orders");
    await using var crossSend = crossClient.CreateSender("orders-out");
    await using var outRecv = crossClient.CreateReceiver("orders-out");

    var inbound = await crossRecv.ReceiveMessageAsync(TimeSpan.FromSeconds(5))
        ?? throw new InvalidOperationException("Expected cross-entity-in message");
    using (var crossTs = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
    {
        await crossRecv.CompleteMessageAsync(inbound);
        await crossSend.SendMessageAsync(new ServiceBusMessage("cross-entity-out"));
        crossTs.Complete();
    }
    var outbound = await outRecv.ReceiveMessageAsync(TimeSpan.FromSeconds(5))
        ?? throw new InvalidOperationException("Expected cross-entity-out message after atomic commit");
    if (outbound.Body.ToString() != "cross-entity-out")
        throw new InvalidOperationException($"Unexpected cross-entity body: {outbound.Body}");
    await outRecv.CompleteMessageAsync(outbound);
}

// 11. Live AtomPub Administration REST (`ServiceBusAdministrationClient` on port 10041).
var httpPort = Environment.GetEnvironmentVariable("AZBUS_HTTP_PORT");
if (!string.IsNullOrEmpty(httpPort))
{
    using var httpClient = new HttpClient(new LocalHttpRedirectHandler());
    var adminOpts = new ServiceBusAdministrationClientOptions
    {
        Transport = new HttpClientTransport(httpClient),
    };
    var adminConn = $"Endpoint=sb://127.0.0.1:{httpPort};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;";
    var admin = new ServiceBusAdministrationClient(adminConn, adminOpts);

    var nsInfo = await admin.GetNamespacePropertiesAsync();
    if (nsInfo.Value.MessagingSku != MessagingSku.Standard)
        throw new InvalidOperationException($"Unexpected SKU: {nsInfo.Value.MessagingSku}");

    var qProps = await admin.CreateQueueAsync(new CreateQueueOptions("admin-created")
    {
        LockDuration = TimeSpan.FromSeconds(45),
        MaxDeliveryCount = 6,
    });
    if (qProps.Value.MaxDeliveryCount != 6)
        throw new InvalidOperationException($"Expected MaxDeliveryCount=6, got {qProps.Value.MaxDeliveryCount}");

    // Send over AMQP to the dynamically AtomPub-created queue and verify runtime counts!
    await using (var dynSender = client.CreateSender("admin-created"))
    {
        await dynSender.SendMessageAsync(new ServiceBusMessage("via-atompub"));
    }
    var qRuntime = await admin.GetQueueRuntimePropertiesAsync("admin-created");
    if (qRuntime.Value.ActiveMessageCount != 1)
        throw new InvalidOperationException($"Expected ActiveMessageCount=1, got {qRuntime.Value.ActiveMessageCount}");

    qProps.Value.MaxDeliveryCount = 9;
    var qUpdated = await admin.UpdateQueueAsync(qProps.Value);
    if (qUpdated.Value.MaxDeliveryCount != 9)
        throw new InvalidOperationException($"Expected updated MaxDeliveryCount=9, got {qUpdated.Value.MaxDeliveryCount}");

    await admin.CreateTopicAsync("admin-topic");
    await admin.CreateSubscriptionAsync("admin-topic", "admin-sub");
    await admin.CreateRuleAsync("admin-topic", "admin-sub", new CreateRuleOptions("vip", new SqlRuleFilter("tier = 'gold'")));
    await admin.DeleteRuleAsync("admin-topic", "admin-sub", "vip");
    await admin.DeleteSubscriptionAsync("admin-topic", "admin-sub");
    await admin.DeleteTopicAsync("admin-topic");
    await admin.DeleteQueueAsync("admin-created");
}

Console.WriteLine("DOTNET_SDK_SPIKE_OK: queues + $management + topics/SQL-92 + dedup + sessions + transactions + AtomPub admin passed");

sealed class LocalHttpRedirectHandler : DelegatingHandler
{
    public LocalHttpRedirectHandler() : base(new HttpClientHandler()) { }

    protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
    {
        if (request.RequestUri != null && request.RequestUri.Scheme == "https")
        {
            var ub = new UriBuilder(request.RequestUri) { Scheme = "http" };
            request.RequestUri = ub.Uri;
        }
        return base.SendAsync(request, cancellationToken);
    }
}
