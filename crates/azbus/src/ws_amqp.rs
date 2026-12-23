//! AMQP 1.0 over WebSockets (`/$servicebus/websocket`, subprotocol `amqp` or `AMQPWSB10`).
//!
//! Bridges RFC 6455 binary WebSocket frames over a bounded 64 KiB `tokio::io::duplex`
//! pipe straight into [`crate::amqp_conn::serve_connection`], so every AMQP 1.0 feature
//! (SASL, `$cbs`, `$management`, queues, topics, sessions, transactions, cassettes) works
//! identically over WebSockets (`ServiceBusTransportType.AmqpWebSockets`).

use crate::amqp_conn::{BrokerState, serve_connection};
use crate::http_server::HttpState;
use axum::extract::State;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::response::IntoResponse;
use azuniverse_runtime::exec;
use futures_util::{SinkExt as _, StreamExt as _};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tracing::warn;

/// `.NET` and Go ask for `amqp`; Java, JavaScript and Python ask for `AMQPWSB10`.
const SUBPROTOCOLS: [&str; 2] = ["amqp", "AMQPWSB10"];
/// Bounded in-memory pipe between the WebSocket frame pump and the AMQP state machine.
const WS_DUPLEX_CAPACITY: usize = 64 * 1024;
/// Maximum outbound binary WebSocket frame chunk size (32 KiB).
const WS_FRAME_CHUNK: usize = 32 * 1024;

/// Axum handler for `GET /$servicebus/websocket` negotiating one of [`SUBPROTOCOLS`].
pub async fn ws_amqp_handler(
    ws: WebSocketUpgrade,
    State(state): State<HttpState>,
) -> impl IntoResponse {
    let broker = state.broker.clone();
    ws.protocols(SUBPROTOCOLS)
        .on_upgrade(move |socket| pump_ws_amqp(socket, broker))
}

/// Carries both directions independently. If one waited for the other, large messages in
/// both directions at once would block each other for good. Memory stays bounded by the pipe
/// and one message each way.
async fn pump_ws_amqp(socket: WebSocket, broker: BrokerState) {
    let (amqp_io, bridge_io) = tokio::io::duplex(WS_DUPLEX_CAPACITY);
    let amqp_task = exec::spawn_balanced(async move {
        if let Err(err) = serve_connection(amqp_io, broker).await {
            warn!(error = %err, "AMQP-over-WebSockets connection closed with error");
        }
    });
    let (mut to_client, mut from_client) = socket.split();
    let (mut from_broker, mut to_broker) = tokio::io::split(bridge_io);

    let inbound = async move {
        // Pings are answered by the WebSocket library. AMQP uses binary messages only, so
        // text ends the connection, as do a close and an error.
        while let Some(Ok(message)) = from_client.next().await {
            match message {
                Message::Binary(bytes) if to_broker.write_all(&bytes).await.is_ok() => {}
                Message::Ping(_) | Message::Pong(_) => {}
                _ => break,
            }
        }
        // The broker still handles what it has not read yet, then sees the end.
        let _ = to_broker.shutdown().await;
    };
    let outbound = async move {
        let mut chunk = vec![0u8; WS_FRAME_CHUNK];
        let mut connected = true;
        while let Ok(n @ 1..) = from_broker.read(&mut chunk).await {
            // Keep draining after the client has gone, so that the broker can finish.
            connected = connected
                && to_client
                    .send(Message::Binary(chunk[..n].to_vec().into()))
                    .await
                    .is_ok();
        }
        let _ = to_client.send(Message::Close(None)).await;
    };
    tokio::pin!(outbound);
    tokio::select! {
        () = &mut outbound => {}
        () = inbound => outbound.await,
    }
    let _ = amqp_task.await;
}
