#:package Azure.Messaging.ServiceBus@7.20.1
using Azure.Messaging.ServiceBus;

var port = Environment.GetEnvironmentVariable("AZBUS_HTTP_PORT");
await using var client = new ServiceBusClient(
    $"Endpoint=sb://localhost:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;",
    new ServiceBusClientOptions
    {
        TransportType = ServiceBusTransportType.AmqpWebSockets,
        CustomEndpointAddress = new Uri($"https://localhost:{port}"),
    });
await using var sender = client.CreateSender("orders");
await sender.SendMessageAsync(new ServiceBusMessage("dotnet-over-websocket"));
await using var receiver = client.CreateReceiver("orders");
var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10));
if (message?.Body.ToString() != "dotnet-over-websocket")
    throw new InvalidOperationException($"Unexpected message: {message?.Body}");
await receiver.CompleteMessageAsync(message);
Console.WriteLine("DOTNET_WEBSOCKET_OK");
