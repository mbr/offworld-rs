//! Serves Offworld subscriptions over Axum WebSockets.
//!
//! Apply access control to the route before exposing private data.

use std::time::Duration;

use axum::{
    extract::{
        State, WebSocketUpgrade,
        ws::{Message, WebSocket},
    },
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{MethodRouter, get},
};
use futures_util::SinkExt;
use serde::Serialize;
use tokio::time::{Instant, MissedTickBehavior, interval_at, timeout};
use tokio_util::sync::CancellationToken;
use tracing::debug;

use crate::delivery::{SharedPublisher, Subscription};

/// Bounds individual writes, including the initial snapshot.
const WRITE_TIMEOUT: Duration = Duration::from_secs(10);
/// Requests evidence that an otherwise idle connection remains responsive.
const HEARTBEAT: Duration = Duration::from_secs(20);
/// Drops clients that stop responding to heartbeats.
const IDLE_TIMEOUT: Duration = Duration::from_secs(60);

/// Creates a WebSocket endpoint for use with [`axum::Router::route`].
pub fn route<V, S>(publisher: SharedPublisher<V>) -> MethodRouter<S>
where
    V: Serialize + 'static,
    S: Clone + Send + Sync + 'static,
{
    get(upgrade::<V>).with_state(publisher)
}

/// Captures a subscription before handing the connection to the transport.
async fn upgrade<V: Serialize + 'static>(
    State(publisher): State<SharedPublisher<V>>,
    upgrade: WebSocketUpgrade,
) -> Response {
    match publisher.subscribe() {
        Ok(subscription) => upgrade
            .max_message_size(1024)
            .max_frame_size(1024)
            .on_upgrade(|socket| serve(socket, subscription))
            .into_response(),
        Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

/// Streams a fresh subscription before any of its patches have been consumed.
async fn serve(mut socket: WebSocket, subscription: Subscription) {
    let Subscription {
        snapshot,
        closed,
        mut updates,
    } = subscription;
    let initial = Message::Text(snapshot.to_string().into());
    drop(snapshot);
    if send(&mut socket, initial, &closed).await {
        let mut last_received = Instant::now();
        let mut heartbeat = interval_at(last_received + HEARTBEAT, HEARTBEAT);
        heartbeat.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            let patch = tokio::select! {
                biased;
                _ = closed.cancelled() => break,
                _ = heartbeat.tick() => {
                    if last_received.elapsed() >= IDLE_TIMEOUT
                        || !send(&mut socket, Message::Ping(Vec::new().into()), &closed).await {
                        break;
                    }
                    continue;
                }
                received = socket.recv() => {
                    last_received = Instant::now();
                    match received {
                        Some(Ok(Message::Ping(data))) => {
                            if !send(&mut socket, Message::Pong(data), &closed).await { break; }
                        }
                        Some(Ok(Message::Pong(_))) => {}
                        Some(Ok(Message::Close(_))) => {
                            // Tungstenite already queued the close reply.
                            let _ = timeout(WRITE_TIMEOUT, socket.flush()).await;
                            debug!("peer closed view websocket");
                            return;
                        }
                        _ => break,
                    }
                    // Give a queued patch a turn even if the socket stays readable.
                    let Ok(patch) = updates.try_recv() else { continue };
                    patch
                }
                patch = updates.recv() => match patch {
                    Some(patch) => patch,
                    None => break,
                },
            };
            let message = Message::Text(patch.to_string().into());
            if !send(&mut socket, message, &closed).await {
                break;
            }
        }
    }
    let _ = timeout(WRITE_TIMEOUT, socket.send(Message::Close(None))).await;
    debug!("view websocket disconnected");
}

/// Bounds network writes and interrupts stalled clients on publisher closure.
async fn send(socket: &mut WebSocket, message: Message, closed: &CancellationToken) -> bool {
    tokio::select! {
        biased;
        _ = closed.cancelled() => false,
        result = timeout(WRITE_TIMEOUT, socket.send(message)) => matches!(result, Ok(Ok(()))),
    }
}
