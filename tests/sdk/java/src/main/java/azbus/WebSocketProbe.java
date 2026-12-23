package azbus;

import com.azure.core.amqp.AmqpTransportType;
import com.azure.messaging.servicebus.ServiceBusClientBuilder;
import com.azure.messaging.servicebus.ServiceBusMessage;
import com.azure.messaging.servicebus.ServiceBusReceivedMessage;
import com.azure.messaging.servicebus.ServiceBusReceiverClient;
import com.azure.messaging.servicebus.ServiceBusSenderClient;

import java.time.Duration;

/** Official Java SDK over AMQP-over-WebSocket and TLS. */
public final class WebSocketProbe {
    private static ServiceBusClientBuilder builder() {
        return new ServiceBusClientBuilder()
            .connectionString("Endpoint=sb://localhost;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;")
            .customEndpointAddress("https://localhost:" + System.getenv("AZBUS_HTTP_PORT"))
            .transportType(AmqpTransportType.AMQP_WEB_SOCKETS);
    }

    public static void main(String[] args) {
        try (ServiceBusSenderClient sender = builder().sender().queueName("orders").buildClient();
             ServiceBusReceiverClient receiver = builder().receiver().queueName("orders").buildClient()) {
            sender.sendMessage(new ServiceBusMessage("java-over-websocket"));
            ServiceBusReceivedMessage message = receiver.receiveMessages(1, Duration.ofSeconds(10)).stream()
                .findFirst().orElseThrow(() -> new IllegalStateException("no message"));
            if (!"java-over-websocket".equals(message.getBody().toString())) {
                throw new IllegalStateException("unexpected message: " + message.getBody());
            }
            receiver.complete(message);
        }
        System.out.println("JAVA_WEBSOCKET_OK");
    }
}
