"""Official Python azure-servicebus SDK: large messages both ways, over AMQP or WebSocket."""

import os

from azure.servicebus import ServiceBusClient, ServiceBusMessage, TransportType
from azure.servicebus.exceptions import MessageSizeExceededError

KEY = "SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;"
if os.environ["AZBUS_TRANSPORT"] == "websocket":
    port = os.environ["AZBUS_HTTP_PORT"]
    client = ServiceBusClient.from_connection_string(
        f"Endpoint=sb://localhost:{port};{KEY}",
        transport_type=TransportType.AmqpOverWebsocket,
        custom_endpoint_address=f"https://localhost:{port}",
        connection_verify=os.environ["AZBUS_CA"],
    )
else:
    port = os.environ["AZBUS_AMQP_PORT"]
    client = ServiceBusClient.from_connection_string(
        f"Endpoint=sb://127.0.0.1:{port};{KEY}UseDevelopmentEmulator=true;"
    )


def body(size: int) -> bytes:
    return (bytes(range(251)) * (size // 251 + 1))[:size]


sizes = [int(size) for size in os.environ["AZBUS_SIZES"].split(",")]
with client, client.get_queue_sender("orders") as sender:
    for size in sizes:
        sender.send_messages(ServiceBusMessage(body(size)))
        with client.get_queue_receiver("orders") as receiver:
            (message,) = receiver.receive_messages(max_message_count=1, max_wait_time=10)
            assert b"".join(message.body) == body(size), f"{size} bytes changed"
            receiver.complete_message(message)
        print(f"python {size} ok")
    try:
        sender.send_messages(ServiceBusMessage(body(256 * 1024 + 1)))
    except MessageSizeExceededError as error:
        print("python too large:", str(error).splitlines()[0])
    else:
        raise AssertionError("a message above the limit was accepted")
print("PYTHON_LARGE_OK")
