"""Official Python azure-servicebus SDK probe against Azbus."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import os
from azure.servicebus import (
    ServiceBusClient,
    ServiceBusMessage,
    ServiceBusReceiveMode,
    ServiceBusSubQueue,
)


def main() -> None:
    port = os.environ.get("AZBUS_AMQP_PORT", "10040")
    conn = (
        f"Endpoint=sb://127.0.0.1:{port};"
        "SharedAccessKeyName=RootManageSharedAccessKey;"
        "SharedAccessKey=SAS_KEY_VALUE;"
        "UseDevelopmentEmulator=true;"
    )

    with ServiceBusClient.from_connection_string(conn) as client:
        with client.get_queue_sender("orders") as sender:
            single = ServiceBusMessage(
                "hello-from-python-sdk",
                message_id="py-msg-1",
                subject="order.created",
                content_type="text/plain",
                application_properties={"region": "apac", "priority": 3},
            )
            sender.send_messages(single)

            batch = sender.create_message_batch()
            batch.add_message(ServiceBusMessage("py-batch-1", message_id="py-msg-2"))
            batch.add_message(ServiceBusMessage("py-batch-2", message_id="py-msg-3"))
            sender.send_messages(batch)

        with client.get_queue_receiver("orders", max_wait_time=5) as receiver:
            peeked = receiver.peek_messages(max_message_count=10)
            assert len(peeked) == 3, f"expected 3 peeked messages, got {len(peeked)}"
            assert str(peeked[0]) == "hello-from-python-sdk"

            m1 = receiver.receive_messages(max_message_count=1, max_wait_time=5)[0]
            assert str(m1) == "hello-from-python-sdk"
            assert m1.message_id == "py-msg-1"
            region = m1.application_properties.get(b"region") or m1.application_properties.get("region")
            assert region in (b"apac", "apac"), f"unexpected region prop: {m1.application_properties}"
            receiver.renew_message_lock(m1)
            receiver.complete_message(m1)

            m2 = receiver.receive_messages(max_message_count=1, max_wait_time=5)[0]
            assert str(m2) == "py-batch-1"
            receiver.dead_letter_message(
                m2, reason="PoisonOrder", error_description="Rejected by Python SDK probe"
            )

            m3 = receiver.receive_messages(max_message_count=1, max_wait_time=5)[0]
            assert str(m3) == "py-batch-2"
            receiver.defer_message(m3)

            deferred = receiver.receive_deferred_messages(sequence_numbers=[m3.sequence_number])
            assert len(deferred) == 1 and str(deferred[0]) == "py-batch-2"
            receiver.complete_message(deferred[0])

        with client.get_queue_sender("orders") as sender:
            now = datetime.now(timezone.utc)
            cancel_seq = sender.schedule_messages(
                ServiceBusMessage("py-cancel"), now + timedelta(minutes=10)
            )
            sender.cancel_scheduled_messages(cancel_seq)

            due_seq = sender.schedule_messages(
                ServiceBusMessage("py-scheduled-due", message_id="py-sched-1"),
                now + timedelta(seconds=1),
            )

        with client.get_queue_receiver("orders", max_wait_time=5) as receiver:
            sched = receiver.receive_messages(max_message_count=1, max_wait_time=5)
            assert len(sched) == 1 and str(sched[0]) == "py-scheduled-due"
            assert sched[0].sequence_number == due_seq[0]
            receiver.complete_message(sched[0])

        with client.get_queue_receiver(
            "orders",
            sub_queue=ServiceBusSubQueue.DEAD_LETTER,
            receive_mode=ServiceBusReceiveMode.RECEIVE_AND_DELETE,
            max_wait_time=5,
        ) as dlq_receiver:
            dlq = dlq_receiver.receive_messages(max_message_count=1, max_wait_time=5)
            assert len(dlq) == 1 and str(dlq[0]) == "py-batch-1"
            assert dlq[0].dead_letter_reason == "PoisonOrder"

    print(
        "PYTHON_SDK_SPIKE_OK: single + batch + peek + renew + complete + "
        "dead-letter + defer/receive-deferred + schedule/cancel + DLQ passed"
    )


if __name__ == "__main__":
    main()
