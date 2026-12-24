// Official Go azservicebus SDK: sessions, with a connection that breaks in the middle, over AMQP or WebSocket.
package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"
	"github.com/coder/websocket"
)

const (
	queue = "session-orders"
	key   = ";SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;"
)

func must(err error, step string) {
	if err != nil {
		fmt.Fprintf(os.Stderr, "%s: %v\n", step, err)
		os.Exit(1)
	}
}

func connect() (*azservicebus.Client, error) {
	if os.Getenv("AZBUS_TRANSPORT") != "websocket" {
		endpoint := "Endpoint=sb://127.0.0.1:" + os.Getenv("AZBUS_AMQP_PORT")
		return azservicebus.NewClientFromConnectionString(endpoint+key+"UseDevelopmentEmulator=true;", nil)
	}
	url := "wss://localhost:" + os.Getenv("AZBUS_HTTP_PORT") + "/$servicebus/websocket"
	dial := func(ctx context.Context, _ azservicebus.NewWebSocketConnArgs) (net.Conn, error) {
		conn, _, err := websocket.Dial(ctx, url, &websocket.DialOptions{Subprotocols: []string{"amqp"}})
		if err != nil {
			return nil, err
		}
		return websocket.NetConn(context.Background(), conn, websocket.MessageBinary), nil
	}
	return azservicebus.NewClientFromConnectionString(
		"Endpoint=sb://localhost"+key, &azservicebus.ClientOptions{NewWebSocketConn: dial})
}

func accept(ctx context.Context, client *azservicebus.Client, session string) *azservicebus.SessionReceiver {
	for attempt := 1; ; attempt++ {
		wait, stop := context.WithTimeout(ctx, 15*time.Second)
		var receiver *azservicebus.SessionReceiver
		var err error
		if session == "" {
			receiver, err = client.AcceptNextSessionForQueue(wait, queue, nil)
		} else {
			receiver, err = client.AcceptSessionForQueue(wait, queue, session, nil)
		}
		stop()
		if err == nil {
			return receiver
		}
		fmt.Printf("accept %q, attempt %d: %v\n", session, attempt, err)
		if attempt == 4 {
			must(err, "accept")
		}
		time.Sleep(time.Second)
	}
}

func receive(ctx context.Context, receiver *azservicebus.SessionReceiver, expected ...string) []*azservicebus.ReceivedMessage {
	var got []*azservicebus.ReceivedMessage
	var text []string
	var deliveries []uint32
	for len(got) < len(expected) {
		wait, stop := context.WithTimeout(ctx, 10*time.Second)
		more, err := receiver.ReceiveMessages(wait, len(expected)-len(got), nil)
		stop()
		if err != nil {
			fmt.Println("receive:", err)
			break
		}
		for _, message := range more {
			got = append(got, message)
			text = append(text, string(message.Body))
			deliveries = append(deliveries, message.DeliveryCount)
		}
	}
	fmt.Printf("go %s: %v (deliveries %v)\n", receiver.SessionID(), text, deliveries)
	if strings.Join(text, ",") != strings.Join(expected, ",") {
		must(fmt.Errorf("expected %v, got %v", expected, text), "receive")
	}
	return got
}

func complete(ctx context.Context, receiver *azservicebus.SessionReceiver, messages []*azservicebus.ReceivedMessage) {
	for _, message := range messages {
		must(receiver.CompleteMessage(ctx, message, nil), "complete")
	}
}

func cut() {
	control, err := net.Dial("tcp", "127.0.0.1:"+os.Getenv("AZBUS_CUT_PORT"))
	must(err, "cut")
	_, _ = control.Read(make([]byte, 1))
	control.Close()
	fmt.Println("connection cut")
}

// loseSession takes a session and doesn't renew its lock. The receiver finds out while it waits
// for a message, or after it was busy.
func loseSession(ctx context.Context, client *azservicebus.Client, session string, busy time.Duration) {
	const shortQueue = "short-sessions"
	sender, err := client.NewSender(shortQueue, nil)
	must(err, "sender")
	must(sender.SendMessage(ctx, &azservicebus.Message{Body: []byte("only"), SessionID: &session}, nil), "send")
	loser, err := client.AcceptSessionForQueue(ctx, shortQueue, session, nil)
	must(err, "accept")
	receive(ctx, loser, "only")
	time.Sleep(busy)
	start := time.Now()
	wait, stop := context.WithTimeout(ctx, 30*time.Second)
	_, err = loser.ReceiveMessages(wait, 1, nil)
	stop()
	var lost *azservicebus.Error
	if !errors.As(err, &lost) || lost.Code != azservicebus.CodeLockLost {
		must(fmt.Errorf("expected a lost lock, got %v", err), "lose session")
	}
	fmt.Printf("go lost its session, %s: told after %.1f s\n", session, time.Since(start).Seconds())
	_ = loser.Close(ctx)
	next, err := client.AcceptSessionForQueue(ctx, shortQueue, session, nil)
	must(err, "accept again")
	complete(ctx, next, receive(ctx, next, "only"))
	must(next.Close(ctx), "close")
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	client, err := connect()
	must(err, "client")
	sender, err := client.NewSender(queue, nil)
	must(err, "sender")
	send := func(session string, bodies ...string) {
		for _, body := range bodies {
			must(sender.SendMessage(ctx, &azservicebus.Message{Body: []byte(body), SessionID: &session}, nil), "send "+body)
		}
	}

	send("a", "1", "2", "3")
	send("b", "x")
	a, b := accept(ctx, client, "a"), accept(ctx, client, "b")
	must(a.SetSessionState(ctx, []byte("kept"), nil), "set state")
	first := receive(ctx, a, "1", "2", "3")
	receive(ctx, b, "x")
	complete(ctx, a, first[:1])

	cut()
	for _, receiver := range []*azservicebus.SessionReceiver{a, b} {
		if err := receiver.Close(ctx); err != nil {
			fmt.Println("close after the cut:", err)
		}
	}

	a = accept(ctx, client, "a")
	state, err := a.GetSessionState(ctx, nil)
	must(err, "get state")
	if string(state) != "kept" {
		must(fmt.Errorf("got %q", state), "state")
	}
	complete(ctx, a, receive(ctx, a, "2", "3"))
	b = accept(ctx, client, "")
	if b.SessionID() != "b" {
		must(fmt.Errorf("got %q", b.SessionID()), "next session")
	}
	complete(ctx, b, receive(ctx, b, "x"))
	must(b.Close(ctx), "close b")

	send("a", "4", "5")
	receive(ctx, a, "4", "5")
	must(a.Close(ctx), "close a")
	a = accept(ctx, client, "a")
	complete(ctx, a, receive(ctx, a, "4", "5"))
	must(a.Close(ctx), "close a")
	loseSession(ctx, client, "waiting", 0)
	loseSession(ctx, client, "busy", 7*time.Second)
	fmt.Println("GO_SESSIONS_OK")
}
