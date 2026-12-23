// Official Go azservicebus SDK: large messages both ways, over AMQP or WebSocket.
package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"
	"github.com/coder/websocket"
)

const key = ";SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;"

func must(err error, step string) {
	if err != nil {
		fmt.Fprintf(os.Stderr, "%s: %v\n", step, err)
		os.Exit(1)
	}
}

func body(size int) []byte {
	data := make([]byte, size)
	for i := range data {
		data[i] = byte(i % 251)
	}
	return data
}

func connect() (*azservicebus.Client, error) {
	if os.Getenv("AZBUS_TRANSPORT") != "websocket" {
		endpoint := "Endpoint=sb://127.0.0.1:" + os.Getenv("AZBUS_AMQP_PORT")
		return azservicebus.NewClientFromConnectionString(endpoint+key+"UseDevelopmentEmulator=true;", nil)
	}
	// The SDK leaves the dial to the application, which adds the local port here.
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

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	client, err := connect()
	must(err, "client")
	sender, err := client.NewSender("orders", nil)
	must(err, "sender")
	for _, text := range strings.Split(os.Getenv("AZBUS_SIZES"), ",") {
		size, err := strconv.Atoi(text)
		must(err, "size")
		must(sender.SendMessage(ctx, &azservicebus.Message{Body: body(size)}, nil), "send "+text)
		receiver, err := client.NewReceiverForQueue("orders", nil)
		must(err, "receiver")
		wait, stop := context.WithTimeout(ctx, 10*time.Second)
		messages, err := receiver.ReceiveMessages(wait, 1, nil)
		stop()
		must(err, "receive "+text)
		if len(messages) != 1 || !bytes.Equal(messages[0].Body, body(size)) {
			must(errors.New("missing or changed"), "receive "+text)
		}
		must(receiver.CompleteMessage(ctx, messages[0], nil), "complete "+text)
		must(receiver.Close(ctx), "close receiver")
		fmt.Println("go", size, "ok")
	}
	err = sender.SendMessage(ctx, &azservicebus.Message{Body: body(256*1024 + 1)}, nil)
	if !errors.Is(err, azservicebus.ErrMessageTooLarge) {
		must(fmt.Errorf("expected ErrMessageTooLarge, got %v", err), "too large")
	}
	fmt.Println("go too large:", err)
	fmt.Println("GO_LARGE_OK")
}
