#:package Azure.Messaging.ServiceBus@7.20.1
// Official .NET SDK: large messages both ways, over AMQP or WebSocket, then two links of one
// session at once.
using Azure.Messaging.ServiceBus;

const string Key = "SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;";
string Env(string name) => Environment.GetEnvironmentVariable(name)!;
var webSocket = Env("AZBUS_TRANSPORT") == "websocket";
var connection = webSocket
    ? $"Endpoint=sb://localhost:{Env("AZBUS_HTTP_PORT")};{Key}"
    : $"Endpoint=sb://127.0.0.1:{Env("AZBUS_AMQP_PORT")};{Key}UseDevelopmentEmulator=true;";
var options = new ServiceBusClientOptions { EnableCrossEntityTransactions = true };
if (webSocket)
{
    options.TransportType = ServiceBusTransportType.AmqpWebSockets;
    options.CustomEndpointAddress = new Uri($"https://localhost:{Env("AZBUS_HTTP_PORT")}");
}
byte[] Body(int size, int seed = 0) => Enumerable.Range(seed, size).Select(i => (byte)(i % 251)).ToArray();

await using var client = new ServiceBusClient(connection, options);
await using var sender = client.CreateSender("orders");
foreach (var size in Env("AZBUS_SIZES").Split(',').Select(int.Parse))
{
    await sender.SendMessageAsync(new ServiceBusMessage(Body(size)));
    await Receive("orders", Body(size));
    Console.WriteLine($"dotnet {size} ok");
}

// EnableCrossEntityTransactions puts all links on one session.
await using var other = client.CreateSender("orders-out");
for (var round = 0; round < 10; round++)
{
    await Task.WhenAll(
        sender.SendMessageAsync(new ServiceBusMessage(Body(200_000, round))),
        other.SendMessageAsync(new ServiceBusMessage(Body(200_000, 100 + round))));
    await Receive("orders", Body(200_000, round));
    await Receive("orders-out", Body(200_000, 100 + round));
}
Console.WriteLine("dotnet two links ok");

try
{
    await sender.SendMessageAsync(new ServiceBusMessage(Body(256 * 1024 + 1)));
    throw new InvalidOperationException("A message above the limit was accepted");
}
catch (ServiceBusException error) when (error.Reason == ServiceBusFailureReason.MessageSizeExceeded)
{
    Console.WriteLine($"dotnet too large: {error.Reason}");
}
Console.WriteLine("DOTNET_LARGE_OK");

async Task Receive(string queue, byte[] expected)
{
    await using var receiver = client.CreateReceiver(queue);
    var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10))
        ?? throw new InvalidOperationException($"{expected.Length} bytes: nothing received");
    if (!message.Body.ToMemory().Span.SequenceEqual(expected))
        throw new InvalidOperationException($"{expected.Length} bytes changed");
    await receiver.CompleteMessageAsync(message);
}
