"""Official Python azure-servicebus SDK: sessions, with a connection that breaks in the middle."""

import os
import socket
import time

from azure.servicebus import NEXT_AVAILABLE_SESSION, ServiceBusClient, ServiceBusMessage, TransportType

QUEUE = "session-orders"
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


def accept(session):
    for attempt in range(1, 5):
        receiver = client.get_queue_receiver(QUEUE, session_id=session)
        try:
            return receiver.__enter__()
        except Exception as error:
            print(f"accept {session}, attempt {attempt}: {str(error).splitlines()[0]}")
            if attempt == 4:
                raise
            time.sleep(1)


def receive(receiver, *expected):
    got = []
    while len(got) < len(expected):
        more = receiver.receive_messages(max_message_count=len(expected) - len(got), max_wait_time=10)
        if not more:
            break
        got += more
    text = [str(message) for message in got]
    print(f"python {receiver.session.session_id}: {text} (deliveries {[m.delivery_count for m in got]})")
    assert text == list(expected), f"expected {expected}, got {text}"
    return got


def send(sender, session, *bodies):
    for body in bodies:
        sender.send_messages(ServiceBusMessage(body, session_id=session))


def close(receiver):
    try:
        receiver.close()
    except Exception as error:
        print(f"close after the cut: {str(error).splitlines()[0]}")


with client, client.get_queue_sender(QUEUE) as sender:
    send(sender, "a", "1", "2", "3")
    send(sender, "b", "x")
    a, b = accept("a"), accept("b")
    a.session.set_state(b"kept")
    first = receive(a, "1", "2", "3")
    receive(b, "x")
    a.complete_message(first[0])

    with socket.create_connection(("127.0.0.1", int(os.environ["AZBUS_CUT_PORT"]))) as control:
        control.recv(1)
    print("connection cut")
    close(a)
    close(b)

    a = accept("a")
    assert bytes(a.session.get_state()) == b"kept"
    for message in receive(a, "2", "3"):
        a.complete_message(message)
    b = accept(NEXT_AVAILABLE_SESSION)
    assert b.session.session_id == "b", b.session.session_id
    for message in receive(b, "x"):
        b.complete_message(message)
    b.close()

    send(sender, "a", "4", "5")
    receive(a, "4", "5")
    a.close()
    a = accept("a")
    for message in receive(a, "4", "5"):
        a.complete_message(message)
    a.close()
print("PYTHON_SESSIONS_OK")
