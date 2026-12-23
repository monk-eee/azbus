"""Official Python azure-servicebus SDK over AMQP-over-WebSocket and TLS."""

import os

from azure.servicebus import ServiceBusClient, ServiceBusMessage, TransportType

port = os.environ["AZBUS_HTTP_PORT"]
with ServiceBusClient.from_connection_string(
    f"Endpoint=sb://localhost:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;",
    transport_type=TransportType.AmqpOverWebsocket,
    custom_endpoint_address=f"https://localhost:{port}",
    connection_verify=os.environ["AZBUS_CA"],
) as client:
    with client.get_queue_sender("orders") as sender:
        sender.send_messages(ServiceBusMessage("python-over-websocket"))
    with client.get_queue_receiver("orders") as receiver:
        (message,) = receiver.receive_messages(max_message_count=1, max_wait_time=10)
        assert str(message) == "python-over-websocket", str(message)
        receiver.complete_message(message)
print("PYTHON_WEBSOCKET_OK")
