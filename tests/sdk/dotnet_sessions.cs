#:package Azure.Messaging.ServiceBus@7.20.1
// Official .NET SDK: sessions, with a connection that breaks in the middle, over AMQP or WebSocket.
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;

const string Queue = "session-orders";
const string Key = "SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;";
string Env(string name) => Environment.GetEnvironmentVariable(name)!;
var webSocket = Env("AZBUS_TRANSPORT") == "websocket";
var connection = webSocket
    ? $"Endpoint=sb://localhost:{Env("AZBUS_HTTP_PORT")};{Key}"
    : $"Endpoint=sb://127.0.0.1:{Env("AZBUS_AMQP_PORT")};{Key}UseDevelopmentEmulator=true;";
var options = new ServiceBusClientOptions();
if (webSocket)
{
    options.TransportType = ServiceBusTransportType.AmqpWebSockets;
    options.CustomEndpointAddress = new Uri($"https://localhost:{Env("AZBUS_HTTP_PORT")}");
}
await using var client = new ServiceBusClient(connection, options);
await using var sender = client.CreateSender(Queue);

await Send("a", "1", "2", "3");
await Send("b", "x");
var a = await Accept("a");
var b = await Accept("b");
await a.SetSessionStateAsync(BinaryData.FromString("kept"));
var first = await Receive(a, "1", "2", "3");
await Receive(b, "x");
await a.CompleteMessageAsync(first[0]);

await Cut();
await Close(a);
await Close(b);

a = await Accept("a");
var state = (await a.GetSessionStateAsync()).ToString();
if (state != "kept") throw new InvalidOperationException($"state: {state}");
foreach (var message in await Receive(a, "2", "3")) await a.CompleteMessageAsync(message);
b = await Accept(null);
if (b.SessionId != "b") throw new InvalidOperationException($"next session: {b.SessionId}");
foreach (var message in await Receive(b, "x")) await b.CompleteMessageAsync(message);
await b.CloseAsync();

await Send("a", "4", "5");
await Receive(a, "4", "5");
await a.CloseAsync();
a = await Accept("a");
foreach (var message in await Receive(a, "4", "5")) await a.CompleteMessageAsync(message);
await a.CloseAsync();
foreach (var waits in new[] { true, false }) await LoseSession(waits);
Console.WriteLine("DOTNET_SESSIONS_OK");

// The receiver doesn't renew its lock. If it's waiting for a message at that moment, the SDK first
// waits a minute for an answer on the closed link.
async Task LoseSession(bool waits)
{
    const string queue = "short-sessions";
    await using var shortSender = client.CreateSender(queue);
    await shortSender.SendMessageAsync(new ServiceBusMessage("only") { SessionId = $"{waits}" });
    await using (var loser = await client.AcceptSessionAsync(queue, $"{waits}"))
    {
        await Receive(loser, "only");
        if (!waits) await Task.Delay(TimeSpan.FromSeconds(7));
        var watch = System.Diagnostics.Stopwatch.StartNew();
        try
        {
            while (watch.Elapsed < TimeSpan.FromSeconds(100)) await loser.ReceiveMessageAsync(TimeSpan.FromSeconds(20));
            throw new InvalidOperationException("The receiver was never told that it lost its session");
        }
        catch (ServiceBusException error) when (error.Reason == ServiceBusFailureReason.SessionLockLost)
        {
            Console.WriteLine($"dotnet lost its session, waits={waits}: told after {watch.Elapsed.TotalSeconds:F1} s");
        }
    }
    await using var next = await client.AcceptSessionAsync(queue, $"{waits}");
    foreach (var message in await Receive(next, "only")) await next.CompleteMessageAsync(message);
}

async Task Send(string session, params string[] bodies)
{
    foreach (var body in bodies) await sender.SendMessageAsync(new ServiceBusMessage(body) { SessionId = session });
}

async Task<ServiceBusSessionReceiver> Accept(string? session)
{
    for (var attempt = 1; ; attempt++)
    {
        try
        {
            using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(15));
            return session is null
                ? await client.AcceptNextSessionAsync(Queue, cancellationToken: limit.Token)
                : await client.AcceptSessionAsync(Queue, session, cancellationToken: limit.Token);
        }
        catch (Exception error) when (attempt < 4)
        {
            Console.WriteLine($"accept {session ?? "next"}, attempt {attempt}: {error.Message.Split('\n')[0]}");
            await Task.Delay(1000);
        }
    }
}

async Task<List<ServiceBusReceivedMessage>> Receive(ServiceBusSessionReceiver receiver, params string[] expected)
{
    var got = new List<ServiceBusReceivedMessage>();
    while (got.Count < expected.Length)
    {
        var more = await receiver.ReceiveMessagesAsync(expected.Length - got.Count, TimeSpan.FromSeconds(10));
        if (more.Count == 0) break;
        got.AddRange(more);
    }
    var text = string.Join(",", got.Select(m => m.Body.ToString()));
    Console.WriteLine($"dotnet {receiver.SessionId}: {text} (deliveries {string.Join(",", got.Select(m => m.DeliveryCount))})");
    if (text != string.Join(",", expected)) throw new InvalidOperationException($"expected {string.Join(",", expected)}, got {text}");
    return got;
}

async Task Close(ServiceBusSessionReceiver receiver)
{
    try { await receiver.CloseAsync(); }
    catch (Exception error) { Console.WriteLine($"close after the cut: {error.Message.Split('\n')[0]}"); }
}

async Task Cut()
{
    using var control = new TcpClient();
    await control.ConnectAsync("127.0.0.1", int.Parse(Env("AZBUS_CUT_PORT")));
    _ = await control.GetStream().ReadAsync(new byte[1]);
    Console.WriteLine("connection cut");
}
