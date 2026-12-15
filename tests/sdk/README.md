# Official Azure Service Bus SDK spike probes

These probes verify unmodified official Azure Service Bus SDK clients against a
running `azbus` binary using the standard `UseDevelopmentEmulator=true`
connection string on the Azuniverse `10040` port block.

## .NET (`Azure.Messaging.ServiceBus`)

Start Azbus:

```sh
cargo run --locked -p azbus --bin azbus -- serve --in-memory --queue orders
```

Run the probe with .NET 10+:

```sh
dotnet run --file tests/sdk/dotnet_spike.cs
```

The probe exercises:

1. SASL `MSSBCBS` handshake and `$cbs` `put-token` negotiation.
2. Single message send with system + custom `ApplicationProperties` and Service Bus batch send (`0x80013700`).
3. `$management` `PeekMessagesAsync`, `RenewMessageLockAsync`, `DeferMessageAsync` + `ReceiveDeferredMessageAsync`, `ScheduleMessageAsync` + `CancelScheduledMessageAsync`.
4. `PeekLock` receive, `CompleteMessageAsync`, `DeadLetterMessageAsync` (with reason + description), and `$deadletterqueue` receive.
