package azbus;

import com.azure.core.amqp.AmqpTransportType;
import com.azure.messaging.servicebus.ServiceBusClientBuilder;
import com.azure.messaging.servicebus.ServiceBusException;
import com.azure.messaging.servicebus.ServiceBusFailureReason;
import com.azure.messaging.servicebus.ServiceBusMessage;
import com.azure.messaging.servicebus.ServiceBusReceivedMessage;
import com.azure.messaging.servicebus.ServiceBusReceiverClient;
import com.azure.messaging.servicebus.ServiceBusSenderClient;

import java.time.Duration;
import java.util.Arrays;

/** Official Java SDK: large messages both ways, over AMQP or WebSocket. */
public final class LargeProbe {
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

    private static byte[] body(int size) {
        byte[] data = new byte[size];
        for (int i = 0; i < size; i++) {
            data[i] = (byte) (i % 251);
        }
        return data;
    }

    public static void main(String[] args) {
        try (ServiceBusSenderClient sender = builder().sender().queueName("orders").buildClient()) {
            for (String text : System.getenv("AZBUS_SIZES").split(",")) {
                byte[] body = body(Integer.parseInt(text));
                sender.sendMessage(new ServiceBusMessage(body));
                try (ServiceBusReceiverClient receiver = builder().receiver().queueName("orders").buildClient()) {
                    ServiceBusReceivedMessage message = receiver.receiveMessages(1, Duration.ofSeconds(10)).stream()
                        .findFirst().orElseThrow(() -> new IllegalStateException(text + " bytes: nothing received"));
                    if (!Arrays.equals(body, message.getBody().toBytes())) {
                        throw new IllegalStateException(text + " bytes changed");
                    }
                    receiver.complete(message);
                }
                System.out.println("java " + text + " ok");
            }
            try {
                sender.sendMessage(new ServiceBusMessage(body(256 * 1024 + 1)));
                throw new IllegalStateException("a message above the limit was accepted");
            } catch (ServiceBusException error) {
                System.out.println("java too large: " + error.getReason() + " " + error.getMessage());
                if (error.getReason() != ServiceBusFailureReason.MESSAGE_SIZE_EXCEEDED) {
                    throw error;
                }
            }
        }
        System.out.println("JAVA_LARGE_OK");
    }
}
