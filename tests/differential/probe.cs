#:package Azure.Messaging.ServiceBus@7.20.1
#:property PublishAot=false
using Azure.Messaging.ServiceBus;
using System.Text.Json;
using System.Transactions;

// Executes 12 observable Azure Service Bus scenarios against AZBUS_DIFF_CONN
// (either local Azbus or a disposable live Azure Service Bus Standard namespace)
// and emits a structured JSON report to stdout for sanitization & structural diffing.

var conn = Environment.GetEnvironmentVariable("AZBUS_DIFF_CONN")
    ?? throw new InvalidOperationException("AZBUS_DIFF_CONN environment variable is required");
var target = Environment.GetEnvironmentVariable("AZBUS_DIFF_TARGET") ?? "unknown";

var scenarios = new SortedDictionary<string, object?>();

await using var client = new ServiceBusClient(conn);
await using var sender = client.CreateSender("orders");
await using var receiver = client.CreateReceiver("orders");

// 1. Queue send, receive (PeekLock), and complete.
{
    var msg = new ServiceBusMessage("diff-hello")
    {
        MessageId = "diff-1",
        Subject = "order.created",
        ContentType = "text/plain",
        ApplicationProperties = { ["tier"] = "gold", ["count"] = 7L },
    };
    await sender.SendMessageAsync(msg);
    var rx = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10))
        ?? throw new InvalidOperationException("queue_send_receive_complete: missing message");
    await receiver.CompleteMessageAsync(rx);
    scenarios["queue_send_receive_complete"] = new
    {
        passed = true,
        body = rx.Body.ToString(),
        message_id = rx.MessageId,
        subject = rx.Subject,
        content_type = rx.ContentType,
        delivery_count = rx.DeliveryCount,
        tier = rx.ApplicationProperties["tier"]?.ToString(),
        count = Convert.ToInt64(rx.ApplicationProperties["count"]),
        has_lock_token = !string.IsNullOrEmpty(rx.LockToken),
        sequence_number = rx.SequenceNumber,
    };
}

// 2. Service Bus 0x80013700 batch send & FIFO ordering.
{
    using var batch = await sender.CreateMessageBatchAsync();
    batch.TryAddMessage(new ServiceBusMessage("b-1"));
    batch.TryAddMessage(new ServiceBusMessage("b-2"));
    batch.TryAddMessage(new ServiceBusMessage("b-3"));
    await sender.SendMessagesAsync(batch);
    var bodies = new List<string>();
    while (bodies.Count < 3)
    {
        var got = await receiver.ReceiveMessagesAsync(3 - bodies.Count, TimeSpan.FromSeconds(10));
        if (got.Count == 0) break;
        foreach (var m in got)
        {
            bodies.Add(m.Body.ToString());
            await receiver.CompleteMessageAsync(m);
        }
    }
    scenarios["queue_batch_0x80013700"] = new { passed = bodies.Count == 3, bodies };
}

// 3. Abandon increments DeliveryCount; DeadLetter routes to $deadletterqueue with reason/description.
{
    await sender.SendMessageAsync(new ServiceBusMessage("poison"));
    var m1 = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10))
        ?? throw new InvalidOperationException("missing poison #1");
    var firstCount = m1.DeliveryCount;
    await receiver.AbandonMessageAsync(m1);

    var m2 = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10))
        ?? throw new InvalidOperationException("missing poison #2");
    var secondCount = m2.DeliveryCount;
    await receiver.DeadLetterMessageAsync(m2, "InvalidPayload", "schema mismatch");

    await using var dlq = client.CreateReceiver("orders", new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
    var dlqMsg = await dlq.ReceiveMessageAsync(TimeSpan.FromSeconds(10))
        ?? throw new InvalidOperationException("missing DLQ message");
    await dlq.CompleteMessageAsync(dlqMsg);
    scenarios["queue_abandon_and_deadletter"] = new
    {
        passed = true,
        first_delivery_count = firstCount,
        second_delivery_count = secondCount,
        dlq_body = dlqMsg.Body.ToString(),
        dlq_reason = dlqMsg.DeadLetterReason,
        dlq_description = dlqMsg.DeadLetterErrorDescription,
    };
}

// 4. Peek + RenewMessageLock.
{
    await sender.SendMessageAsync(new ServiceBusMessage("peek-renew"));
    var peeked = await receiver.PeekMessageAsync()
        ?? throw new InvalidOperationException("missing peeked message");
    var locked = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10))
        ?? throw new InvalidOperationException("missing locked message");
    var before = locked.LockedUntil;
    await receiver.RenewMessageLockAsync(locked);
    var after = locked.LockedUntil;
    await receiver.CompleteMessageAsync(locked);
    scenarios["queue_peek_and_renew_lock"] = new
    {
        passed = true,
        peeked_body = peeked.Body.ToString(),
        lock_extended_or_equal = after >= before,
    };
}

// 5. Defer + ReceiveDeferredMessageAsync.
{
    await sender.SendMessageAsync(new ServiceBusMessage("deferred-item"));
    var m = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10))
        ?? throw new InvalidOperationException("missing defer target");
    var seq = m.SequenceNumber;
    await receiver.DeferMessageAsync(m);
    var def = await receiver.ReceiveDeferredMessageAsync(seq)
        ?? throw new InvalidOperationException("missing deferred message");
    await receiver.CompleteMessageAsync(def);
    scenarios["queue_defer_and_receive_deferred"] = new
    {
        passed = true,
        body = def.Body.ToString(),
        sequence_number = def.SequenceNumber,
    };
}

// 6. Schedule + CancelScheduledMessageAsync.
{
    var schedSeq = await sender.ScheduleMessageAsync(
        new ServiceBusMessage("never-deliver"),
        DateTimeOffset.UtcNow.AddMinutes(30));
    await sender.CancelScheduledMessageAsync(schedSeq);
    scenarios["queue_schedule_and_cancel"] = new
    {
        passed = schedSeq > 0,
        scheduled_sequence_number = schedSeq,
    };
}

// 7. Topic fan-out + SQL-92 filter & action (`priority >= 3 AND region = 'apac'` -> `SET processed_by = 'urgent-sub'`).
{
    await using var topicSender = client.CreateSender("events");
    await using var allSub = client.CreateReceiver("events", "all");
    await using var urgentSub = client.CreateReceiver("events", "urgent");

    var low = new ServiceBusMessage("low") { ApplicationProperties = { ["priority"] = 1L, ["region"] = "emea" } };
    var high = new ServiceBusMessage("high") { ApplicationProperties = { ["priority"] = 5L, ["region"] = "apac" } };
    await topicSender.SendMessageAsync(low);
    await topicSender.SendMessageAsync(high);

    var allBodies = new List<string>();
    while (allBodies.Count < 2)
    {
        var got = await allSub.ReceiveMessagesAsync(2 - allBodies.Count, TimeSpan.FromSeconds(10));
        if (got.Count == 0) break;
        foreach (var m in got) { allBodies.Add(m.Body.ToString()); await allSub.CompleteMessageAsync(m); }
    }
    var urg = await urgentSub.ReceiveMessageAsync(TimeSpan.FromSeconds(10))
        ?? throw new InvalidOperationException("missing urgent sub message");
    await urgentSub.CompleteMessageAsync(urg);
    var urgExtra = await urgentSub.ReceiveMessageAsync(TimeSpan.FromMilliseconds(400));

    scenarios["topic_sql92_filter_and_action"] = new
    {
        passed = true,
        all_count = allBodies.Count,
        urgent_body = urg.Body.ToString(),
        urgent_action_prop = urg.ApplicationProperties["processed_by"]?.ToString(),
        urgent_filtered_non_match = urgExtra == null,
    };
}

// 8. Duplicate detection silently drops duplicate MessageId.
{
    await using var dedupSender = client.CreateSender("dedup-orders");
    await using var dedupRecv = client.CreateReceiver("dedup-orders");
    var dupId = $"dup-{Guid.NewGuid():N}";
    await dedupSender.SendMessageAsync(new ServiceBusMessage("first") { MessageId = dupId });
    await dedupSender.SendMessageAsync(new ServiceBusMessage("second-dup") { MessageId = dupId });
    var first = await dedupRecv.ReceiveMessageAsync(TimeSpan.FromSeconds(10))
        ?? throw new InvalidOperationException("missing first dedup message");
    await dedupRecv.CompleteMessageAsync(first);
    var second = await dedupRecv.ReceiveMessageAsync(TimeSpan.FromMilliseconds(400));
    scenarios["dedup_silent_drop"] = new
    {
        passed = true,
        first_body = first.Body.ToString(),
        duplicate_dropped = second == null,
    };
}

// 9. Message sessions: AcceptSession, Set/GetSessionState, RenewSessionLock, contention -> SessionCannotBeLocked.
{
    await using var sessSender = client.CreateSender("session-orders");
    var sid = $"sess-{Guid.NewGuid():N}";
    await sessSender.SendMessageAsync(new ServiceBusMessage("sess-msg") { SessionId = sid });
    await using var sessRecv = await client.AcceptSessionAsync("session-orders", sid);
    await sessRecv.SetSessionStateAsync(BinaryData.FromString("checkpoint-1"));
    var state = (await sessRecv.GetSessionStateAsync()).ToString();
    var lockedBefore = sessRecv.SessionLockedUntil;
    await sessRecv.RenewSessionLockAsync();
    var lockedAfter = sessRecv.SessionLockedUntil;

    string? contentionReason = null;
    try
    {
        await using var _ = await client.AcceptSessionAsync("session-orders", sid);
    }
    catch (ServiceBusException ex)
    {
        contentionReason = ex.Reason.ToString();
    }

    var sm = await sessRecv.ReceiveMessageAsync(TimeSpan.FromSeconds(10))
        ?? throw new InvalidOperationException("missing session message");
    await sessRecv.CompleteMessageAsync(sm);
    await sessRecv.SetSessionStateAsync(null);
    scenarios["session_lock_state_and_contention"] = new
    {
        passed = true,
        body = sm.Body.ToString(),
        state,
        lock_extended_or_equal = lockedAfter >= lockedBefore,
        contention_reason = contentionReason,
    };
}

// 10. Local transaction rollback + commit.
{
    using (var tsAbort = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
    {
        await sender.SendMessageAsync(new ServiceBusMessage("tx-abort"));
    }
    var aborted = await receiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(400));

    using (var tsCommit = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
    {
        await sender.SendMessageAsync(new ServiceBusMessage("tx-commit"));
        tsCommit.Complete();
    }
    var committed = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10))
        ?? throw new InvalidOperationException("missing committed tx message");
    await receiver.CompleteMessageAsync(committed);
    scenarios["tx_rollback_and_commit"] = new
    {
        passed = true,
        rollback_invisible = aborted == null,
        committed_body = committed.Body.ToString(),
    };
}

// 11. Cross-entity send-via transaction (`EnableCrossEntityTransactions = true`).
{
    await sender.SendMessageAsync(new ServiceBusMessage("x-in"));
    await using var xClient = new ServiceBusClient(conn, new ServiceBusClientOptions { EnableCrossEntityTransactions = true });
    await using var xRecv = xClient.CreateReceiver("orders");
    await using var xSend = xClient.CreateSender("orders-out");
    await using var outRecv = xClient.CreateReceiver("orders-out");
    var incoming = await xRecv.ReceiveMessageAsync(TimeSpan.FromSeconds(10))
        ?? throw new InvalidOperationException("missing x-in");
    using (var ts = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
    {
        await xRecv.CompleteMessageAsync(incoming);
        await xSend.SendMessageAsync(new ServiceBusMessage("x-out"));
        ts.Complete();
    }
    var outgoing = await outRecv.ReceiveMessageAsync(TimeSpan.FromSeconds(10))
        ?? throw new InvalidOperationException("missing x-out");
    await outRecv.CompleteMessageAsync(outgoing);
    scenarios["tx_cross_entity_send_via"] = new
    {
        passed = true,
        out_body = outgoing.Body.ToString(),
    };
}

// 12. Missing entity error classification (`MessagingEntityNotFound`).
{
    string? reason = null;
    try
    {
        await using var missing = client.CreateSender("does-not-exist-queue-xyz");
        await missing.SendMessageAsync(new ServiceBusMessage("nope"));
    }
    catch (ServiceBusException ex)
    {
        reason = ex.Reason.ToString();
    }
    scenarios["error_entity_not_found"] = new
    {
        passed = reason == "MessagingEntityNotFound",
        reason,
    };
}

var report = new { target, scenarios };
Console.WriteLine(JsonSerializer.Serialize(report, new JsonSerializerOptions { WriteIndented = true }));
