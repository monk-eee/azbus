package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"
)

func must(err error, msg string) {
	if err != nil {
		fmt.Fprintf(os.Stderr, "%s: %v\n", msg, err)
		os.Exit(1)
	}
}

func strPtr(s string) *string { return &s }

func main() {
	port := os.Getenv("AZBUS_AMQP_PORT")
	if port == "" {
		port = "10040"
	}
	conn := fmt.Sprintf(
		"Endpoint=sb://127.0.0.1:%s;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
		port,
	)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	client, err := azservicebus.NewClientFromConnectionString(conn, nil)
	must(err, "NewClientFromConnectionString")
	defer client.Close(ctx)

	sender, err := client.NewSender("orders", nil)
	must(err, "NewSender")
	defer sender.Close(ctx)

	// 1. Single + batch send.
	err = sender.SendMessage(ctx, &azservicebus.Message{
		Body:                  []byte("hello-from-go-sdk"),
		MessageID:             strPtr("go-msg-1"),
		Subject:               strPtr("order.created"),
		ContentType:           strPtr("text/plain"),
		ApplicationProperties: map[string]any{"region": "apac", "priority": int64(3)},
	}, nil)
	must(err, "SendMessage")

	batch, err := sender.NewMessageBatch(ctx, nil)
	must(err, "NewMessageBatch")
	must(batch.AddMessage(&azservicebus.Message{Body: []byte("go-batch-1"), MessageID: strPtr("go-msg-2")}, nil), "AddMessage 1")
	must(batch.AddMessage(&azservicebus.Message{Body: []byte("go-batch-2"), MessageID: strPtr("go-msg-3")}, nil), "AddMessage 2")
	must(sender.SendMessageBatch(ctx, batch, nil), "SendMessageBatch")

	// 2. Peek, receive, renew lock, complete, dead-letter, defer + receive-deferred.
	receiver, err := client.NewReceiverForQueue("orders", nil)
	must(err, "NewReceiverForQueue")
	defer receiver.Close(ctx)

	peeked, err := receiver.PeekMessages(ctx, 10, nil)
	must(err, "PeekMessages")
	if len(peeked) != 3 || string(peeked[0].Body) != "hello-from-go-sdk" {
		fmt.Fprintf(os.Stderr, "unexpected peek result: count=%d\n", len(peeked))
		os.Exit(1)
	}

	msgs, err := receiver.ReceiveMessages(ctx, 1, nil)
	must(err, "ReceiveMessages m1")
	m1 := msgs[0]
	if string(m1.Body) != "hello-from-go-sdk" || m1.MessageID != "go-msg-1" || m1.ApplicationProperties["region"] != "apac" {
		fmt.Fprintf(os.Stderr, "unexpected m1: %+v\n", m1)
		os.Exit(1)
	}
	must(receiver.RenewMessageLock(ctx, m1, nil), "RenewMessageLock")
	must(receiver.CompleteMessage(ctx, m1, nil), "CompleteMessage m1")

	msgs, err = receiver.ReceiveMessages(ctx, 1, nil)
	must(err, "ReceiveMessages m2")
	m2 := msgs[0]
	if string(m2.Body) != "go-batch-1" {
		fmt.Fprintf(os.Stderr, "unexpected m2 body: %q\n", string(m2.Body))
		os.Exit(1)
	}
	must(receiver.DeadLetterMessage(ctx, m2, &azservicebus.DeadLetterOptions{
		Reason:           strPtr("PoisonOrder"),
		ErrorDescription: strPtr("Rejected by Go SDK probe"),
	}), "DeadLetterMessage")

	msgs, err = receiver.ReceiveMessages(ctx, 1, nil)
	must(err, "ReceiveMessages m3")
	m3 := msgs[0]
	if string(m3.Body) != "go-batch-2" {
		fmt.Fprintf(os.Stderr, "unexpected m3 body: %q\n", string(m3.Body))
		os.Exit(1)
	}
	must(receiver.DeferMessage(ctx, m3, nil), "DeferMessage")

	if m3.SequenceNumber == nil {
		fmt.Fprintf(os.Stderr, "expected m3 sequence number\n")
		os.Exit(1)
	}
	defMsgs, err := receiver.ReceiveDeferredMessages(ctx, []int64{*m3.SequenceNumber}, nil)
	must(err, "ReceiveDeferredMessages")
	if len(defMsgs) != 1 || string(defMsgs[0].Body) != "go-batch-2" {
		fmt.Fprintf(os.Stderr, "unexpected deferred msg\n")
		os.Exit(1)
	}
	must(receiver.CompleteMessage(ctx, defMsgs[0], nil), "CompleteMessage deferred")

	// 3. Schedule + cancel + due delivery.
	cancelSeqs, err := sender.ScheduleMessages(ctx, []*azservicebus.Message{{Body: []byte("go-cancel")}}, time.Now().UTC().Add(10*time.Minute), nil)
	must(err, "ScheduleMessages cancel")
	must(sender.CancelScheduledMessages(ctx, cancelSeqs, nil), "CancelScheduledMessages")

	dueSeqs, err := sender.ScheduleMessages(ctx, []*azservicebus.Message{{Body: []byte("go-scheduled-due"), MessageID: strPtr("go-sched-1")}}, time.Now().UTC().Add(1*time.Second), nil)
	must(err, "ScheduleMessages due")
	schedMsgs, err := receiver.ReceiveMessages(ctx, 1, nil)
	must(err, "ReceiveMessages scheduled")
	if string(schedMsgs[0].Body) != "go-scheduled-due" || schedMsgs[0].SequenceNumber == nil || *schedMsgs[0].SequenceNumber != dueSeqs[0] {
		fmt.Fprintf(os.Stderr, "unexpected scheduled msg\n")
		os.Exit(1)
	}
	must(receiver.CompleteMessage(ctx, schedMsgs[0], nil), "CompleteMessage scheduled")

	// 4. Dead-letter queue receive.
	dlqReceiver, err := client.NewReceiverForQueue("orders", &azservicebus.ReceiverOptions{
		SubQueue:    azservicebus.SubQueueDeadLetter,
		ReceiveMode: azservicebus.ReceiveModeReceiveAndDelete,
	})
	must(err, "NewReceiverForQueue DLQ")
	defer dlqReceiver.Close(ctx)

	dlqMsgs, err := dlqReceiver.ReceiveMessages(ctx, 1, nil)
	must(err, "ReceiveMessages DLQ")
	if string(dlqMsgs[0].Body) != "go-batch-1" || dlqMsgs[0].DeadLetterReason == nil || *dlqMsgs[0].DeadLetterReason != "PoisonOrder" {
		fmt.Fprintf(os.Stderr, "unexpected DLQ msg\n")
		os.Exit(1)
	}

	fmt.Println("GO_SDK_SPIKE_OK: single + batch + peek + renew + complete + dead-letter + defer/receive-deferred + schedule/cancel + DLQ passed")
}
