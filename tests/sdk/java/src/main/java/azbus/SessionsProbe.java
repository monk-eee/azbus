package azbus;

import com.azure.core.amqp.AmqpTransportType;
import com.azure.messaging.servicebus.ServiceBusClientBuilder;
import com.azure.messaging.servicebus.ServiceBusMessage;
import com.azure.messaging.servicebus.ServiceBusReceivedMessage;
import com.azure.messaging.servicebus.ServiceBusReceiverClient;
import com.azure.messaging.servicebus.ServiceBusSenderClient;
import com.azure.messaging.servicebus.ServiceBusSessionReceiverClient;

import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

/** Official Java SDK: sessions, with a connection that breaks in the middle, over AMQP or WebSocket. */
public final class SessionsProbe {
    private static final String QUEUE = "session-orders";
    private static final String KEY = ";SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;";

    private static ServiceBusClientBuilder builder() {
        if (!"websocket".equals(System.getenv("AZBUS_TRANSPORT"))) {
            return new ServiceBusClientBuilder().connectionString("Endpoint=sb://127.0.0.1:"
                + System.getenv("AZBUS_AMQP_PORT") + KEY + "UseDevelopmentEmulator=true;");
        }
        return new ServiceBusClientBuilder()
            .connectionString("Endpoint=sb://localhost" + KEY)
            .customEndpointAddress("https://localhost:" + System.getenv("AZBUS_HTTP_PORT"))
            .transportType(AmqpTransportType.AMQP_WEB_SOCKETS);
    }

    private static void send(ServiceBusSenderClient sender, String session, String... bodies) {
        for (String body : bodies) {
            sender.sendMessage(new ServiceBusMessage(body).setSessionId(session));
        }
    }

    private static ServiceBusReceiverClient accept(ServiceBusSessionReceiverClient sessions, String session)
        throws InterruptedException {
        for (int attempt = 1;; attempt++) {
            try {
                return session == null ? sessions.acceptNextSession() : sessions.acceptSession(session);
            } catch (RuntimeException error) {
                System.out.println("accept " + session + ", attempt " + attempt + ": " + error.getMessage());
                if (attempt == 4) {
                    throw error;
                }
                Thread.sleep(1000);
            }
        }
    }

    private static List<ServiceBusReceivedMessage> receive(ServiceBusReceiverClient receiver, String... expected) {
        List<ServiceBusReceivedMessage> got = new ArrayList<>();
        while (got.size() < expected.length) {
            List<ServiceBusReceivedMessage> more = receiver
                .receiveMessages(expected.length - got.size(), Duration.ofSeconds(10)).stream()
                .collect(Collectors.toList());
            if (more.isEmpty()) {
                break;
            }
            got.addAll(more);
        }
        List<String> text = got.stream().map(m -> m.getBody().toString()).collect(Collectors.toList());
        System.out.println("java " + receiver.getSessionId() + ": " + text + " (deliveries "
            + got.stream().map(ServiceBusReceivedMessage::getDeliveryCount).collect(Collectors.toList()) + ")");
        if (!text.equals(List.of(expected))) {
            throw new IllegalStateException("expected " + List.of(expected) + ", got " + text);
        }
        return got;
    }

    private static void close(ServiceBusReceiverClient receiver) {
        try {
            receiver.close();
        } catch (RuntimeException error) {
            System.out.println("close after the cut: " + error.getMessage());
        }
    }

    public static void main(String[] args) throws Exception {
        ServiceBusClientBuilder builder = builder();
        try (ServiceBusSenderClient sender = builder.sender().queueName(QUEUE).buildClient();
            ServiceBusSessionReceiverClient sessions = builder.sessionReceiver().queueName(QUEUE).buildClient()) {
            send(sender, "a", "1", "2", "3");
            send(sender, "b", "x");
            ServiceBusReceiverClient a = accept(sessions, "a");
            ServiceBusReceiverClient b = accept(sessions, "b");
            a.setSessionState("kept".getBytes(StandardCharsets.UTF_8));
            List<ServiceBusReceivedMessage> first = receive(a, "1", "2", "3");
            receive(b, "x");
            a.complete(first.get(0));

            try (Socket control = new Socket("127.0.0.1", Integer.parseInt(System.getenv("AZBUS_CUT_PORT")))) {
                control.getInputStream().read();
            }
            System.out.println("connection cut");
            close(a);
            close(b);

            a = accept(sessions, "a");
            String state = new String(a.getSessionState(), StandardCharsets.UTF_8);
            if (!"kept".equals(state)) {
                throw new IllegalStateException("state: " + state);
            }
            receive(a, "2", "3").forEach(a::complete);
            b = accept(sessions, null);
            if (!"b".equals(b.getSessionId())) {
                throw new IllegalStateException("next session: " + b.getSessionId());
            }
            receive(b, "x").forEach(b::complete);
            b.close();

            send(sender, "a", "4", "5");
            receive(a, "4", "5");
            a.close();
            a = accept(sessions, "a");
            receive(a, "4", "5").forEach(a::complete);
            a.close();
        }
        System.out.println("JAVA_SESSIONS_OK");
    }
}
