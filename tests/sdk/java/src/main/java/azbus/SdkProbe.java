package azbus;

import com.azure.messaging.servicebus.ServiceBusClientBuilder;
import com.azure.messaging.servicebus.ServiceBusMessage;
import com.azure.messaging.servicebus.ServiceBusMessageBatch;
import com.azure.messaging.servicebus.ServiceBusReceivedMessage;
import com.azure.messaging.servicebus.ServiceBusReceiverClient;
import com.azure.messaging.servicebus.ServiceBusSenderClient;
import com.azure.messaging.servicebus.models.DeadLetterOptions;
import com.azure.messaging.servicebus.models.ServiceBusReceiveMode;
import com.azure.messaging.servicebus.models.SubQueue;

import java.time.Duration;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;

public final class SdkProbe {
    private static void require(boolean cond, String msg) {
        if (!cond) {
            throw new IllegalStateException(msg);
        }
    }

    public static void main(String[] args) {
        String port = System.getenv().getOrDefault("AZBUS_AMQP_PORT", "10040");
        String conn = "Endpoint=sb://127.0.0.1:" + port
            + ";SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

        try (ServiceBusSenderClient sender = new ServiceBusClientBuilder()
                .connectionString(conn)
                .sender()
                .queueName("orders")
                .buildClient();
             ServiceBusReceiverClient receiver = new ServiceBusClientBuilder()
                .connectionString(conn)
                .receiver()
                .queueName("orders")
                .receiveMode(ServiceBusReceiveMode.PEEK_LOCK)
                .buildClient()) {

            // 1. Single + batch send.
            ServiceBusMessage single = new ServiceBusMessage("hello-from-java-sdk")
                .setMessageId("java-msg-1")
                .setSubject("order.created")
                .setContentType("text/plain");
            single.getApplicationProperties().put("region", "apac");
            single.getApplicationProperties().put("priority", 3);
            sender.sendMessage(single);

            ServiceBusMessageBatch batch = sender.createMessageBatch();
            require(batch.tryAddMessage(new ServiceBusMessage("java-batch-1").setMessageId("java-msg-2")), "add batch 1");
            require(batch.tryAddMessage(new ServiceBusMessage("java-batch-2").setMessageId("java-msg-3")), "add batch 2");
            sender.sendMessages(batch);

            // 2. Peek, receive, renew lock, complete, dead-letter, defer + receive-deferred.
            List<ServiceBusReceivedMessage> peeked = receiver.peekMessages(10).stream().toList();
            require(peeked.size() == 3 && "hello-from-java-sdk".equals(peeked.get(0).getBody().toString()),
                "unexpected peek count=" + peeked.size());

            ServiceBusReceivedMessage m1 = receiver.receiveMessages(1, Duration.ofSeconds(5)).stream().findFirst()
                .orElseThrow(() -> new IllegalStateException("expected m1"));
            require("hello-from-java-sdk".equals(m1.getBody().toString()), "unexpected m1 body");
            require("java-msg-1".equals(m1.getMessageId()), "unexpected m1 id");
            require("apac".equals(m1.getApplicationProperties().get("region")), "missing region prop");
            receiver.renewMessageLock(m1);
            receiver.complete(m1);

            ServiceBusReceivedMessage m2 = receiver.receiveMessages(1, Duration.ofSeconds(5)).stream().findFirst()
                .orElseThrow(() -> new IllegalStateException("expected m2"));
            require("java-batch-1".equals(m2.getBody().toString()), "unexpected m2 body");
            receiver.deadLetter(m2, new DeadLetterOptions()
                .setDeadLetterReason("PoisonOrder")
                .setDeadLetterErrorDescription("Rejected by Java SDK probe"));

            ServiceBusReceivedMessage m3 = receiver.receiveMessages(1, Duration.ofSeconds(5)).stream().findFirst()
                .orElseThrow(() -> new IllegalStateException("expected m3"));
            require("java-batch-2".equals(m3.getBody().toString()), "unexpected m3 body");
            receiver.defer(m3);

            ServiceBusReceivedMessage deferred = receiver.receiveDeferredMessage(m3.getSequenceNumber());
            require(deferred != null && "java-batch-2".equals(deferred.getBody().toString()), "unexpected deferred msg");
            receiver.complete(deferred);

            // 3. Schedule + cancel + due delivery.
            OffsetDateTime now = OffsetDateTime.now(ZoneOffset.UTC);
            Long cancelSeq = sender.scheduleMessage(new ServiceBusMessage("java-cancel"), now.plusMinutes(10));
            sender.cancelScheduledMessage(cancelSeq);

            Long dueSeq = sender.scheduleMessage(
                new ServiceBusMessage("java-scheduled-due").setMessageId("java-sched-1"),
                now.plusSeconds(1));
            ServiceBusReceivedMessage sched = receiver.receiveMessages(1, Duration.ofSeconds(5)).stream().findFirst()
                .orElseThrow(() -> new IllegalStateException("expected scheduled msg"));
            require("java-scheduled-due".equals(sched.getBody().toString()) && dueSeq.equals(sched.getSequenceNumber()),
                "unexpected scheduled msg");
            receiver.complete(sched);
        }

        // 4. Dead-letter queue receive.
        try (ServiceBusReceiverClient dlqReceiver = new ServiceBusClientBuilder()
                .connectionString(conn)
                .receiver()
                .queueName("orders")
                .subQueue(SubQueue.DEAD_LETTER_QUEUE)
                .receiveMode(ServiceBusReceiveMode.RECEIVE_AND_DELETE)
                .buildClient()) {
            ServiceBusReceivedMessage dlq = dlqReceiver.receiveMessages(1, Duration.ofSeconds(5)).stream().findFirst()
                .orElseThrow(() -> new IllegalStateException("expected DLQ msg"));
            require("java-batch-1".equals(dlq.getBody().toString()) && "PoisonOrder".equals(dlq.getDeadLetterReason()),
                "unexpected DLQ msg");
        }

        // 5. Topic fan-out + SQL-92 filter & rule action (`events` -> `all` and `urgent`).
        try (ServiceBusSenderClient topicSender = new ServiceBusClientBuilder()
                .connectionString(conn)
                .sender()
                .topicName("events")
                .buildClient();
             ServiceBusReceiverClient urgentSub = new ServiceBusClientBuilder()
                .connectionString(conn)
                .receiver()
                .topicName("events")
                .subscriptionName("urgent")
                .receiveMode(ServiceBusReceiveMode.PEEK_LOCK)
                .buildClient();
             ServiceBusReceiverClient allSub = new ServiceBusClientBuilder()
                .connectionString(conn)
                .receiver()
                .topicName("events")
                .subscriptionName("all")
                .receiveMode(ServiceBusReceiveMode.RECEIVE_AND_DELETE)
                .buildClient()) {
            ServiceBusMessage u = new ServiceBusMessage("java-topic-urgent").setMessageId("java-evt-1");
            u.getApplicationProperties().put("region", "apac");
            u.getApplicationProperties().put("priority", 5);
            ServiceBusMessage l = new ServiceBusMessage("java-topic-low").setMessageId("java-evt-2");
            l.getApplicationProperties().put("region", "emea");
            l.getApplicationProperties().put("priority", 1);
            topicSender.sendMessage(u);
            topicSender.sendMessage(l);

            ServiceBusReceivedMessage uMsg = urgentSub.receiveMessages(1, Duration.ofSeconds(5)).stream().findFirst()
                .orElseThrow(() -> new IllegalStateException("expected urgent sub msg"));
            require("java-topic-urgent".equals(uMsg.getBody().toString()), "unexpected urgent body");
            require("urgent-sub".equals(uMsg.getApplicationProperties().get("processed_by")), "missing processed_by");
            urgentSub.complete(uMsg);

            List<ServiceBusReceivedMessage> aMsgs = allSub.receiveMessages(2, Duration.ofSeconds(5)).stream().toList();
            require(aMsgs.size() == 2 && "java-topic-urgent".equals(aMsgs.get(0).getBody().toString())
                && "java-topic-low".equals(aMsgs.get(1).getBody().toString()), "unexpected all sub msgs");
        }

        System.out.println(
            "JAVA_SDK_SPIKE_OK: queue + $management + topics/subscriptions/SQL-92 filter+action passed");
    }
}
