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

async fn pump_ws_amqp(mut socket: WebSocket, broker: BrokerState) {
    let (amqp_io, bridge_io) = tokio::io::duplex(WS_DUPLEX_CAPACITY);
    let amqp_task = exec::spawn_balanced(async move {
        if let Err(err) = serve_connection(amqp_io, broker).await {
            warn!(error = %err, "AMQP-over-WebSockets connection closed with error");
        }
    });

    let (mut bridge_read, mut bridge_write) = tokio::io::split(bridge_io);
    let mut out_buf = vec![0u8; WS_FRAME_CHUNK];

    loop {
        tokio::select! {
            incoming = socket.recv() => {
                match incoming {
                    Some(Ok(Message::Binary(bytes))) => {
                        if bridge_write.write_all(&bytes).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        if socket.send(Message::Pong(payload)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(Message::Pong(_))) => {}
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Ok(Message::Text(_))) => {
                        // AMQP over WebSockets mandates binary frames; close cleanly on text.
                        let _ = socket.send(Message::Close(None)).await;
                        break;
                    }
                    Some(Err(_)) => break,
                }
            }
            outbound = bridge_read.read(&mut out_buf) => {
                match outbound {
                    Ok(0) | Err(_) => {
                        let _ = socket.send(Message::Close(None)).await;
                        break;
                    }
                    Ok(n) => {
                        let frame = out_buf[..n].to_vec();
                        if socket.send(Message::Binary(frame.into())).await.is_err() {
                            break;
                        }
                    }
                }
            }
        }
    }

    drop(bridge_write);
    drop(bridge_read);
    let _ = amqp_task.await;
}
