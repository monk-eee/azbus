// Official Go azservicebus SDK over AMQP-over-WebSocket and TLS.
package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"
	"github.com/coder/websocket"
)

func must(err error, step string) {
	if err != nil {
		fmt.Fprintf(os.Stderr, "%s: %v\n", step, err)
		os.Exit(1)
	}
}

func main() {
	host := "localhost:" + os.Getenv("AZBUS_HTTP_PORT")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	client, err := azservicebus.NewClientFromConnectionString(
		"Endpoint=sb://localhost;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;",
		&azservicebus.ClientOptions{
			// The SDK leaves the dial to the application, which adds the local port here.
			NewWebSocketConn: func(ctx context.Context, _ azservicebus.NewWebSocketConnArgs) (net.Conn, error) {
				conn, _, err := websocket.Dial(ctx, "wss://"+host+"/$servicebus/websocket",
					&websocket.DialOptions{Subprotocols: []string{"amqp"}})
				if err != nil {
					return nil, err
				}
				return websocket.NetConn(context.Background(), conn, websocket.MessageBinary), nil
			},
		})
	must(err, "client")
	sender, err := client.NewSender("orders", nil)
	must(err, "sender")
	must(sender.SendMessage(ctx, &azservicebus.Message{Body: []byte("go-over-websocket")}, nil), "send")
	receiver, err := client.NewReceiverForQueue("orders", nil)
	must(err, "receiver")
	messages, err := receiver.ReceiveMessages(ctx, 1, nil)
	must(err, "receive")
	if len(messages) != 1 || string(messages[0].Body) != "go-over-websocket" {
		must(fmt.Errorf("unexpected messages: %d", len(messages)), "receive")
	}
	must(receiver.CompleteMessage(ctx, messages[0], nil), "complete")
	fmt.Println("GO_WEBSOCKET_OK")
}
