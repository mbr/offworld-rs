//! Serves a snapshot followed by ordered JSON Patch text frames at `/view`.
//!
//! This read-only endpoint has no authentication; bind it to a trusted interface
//! or place it behind an authenticated proxy. Reconnect after any closure to
//! obtain a fresh snapshot rather than reusing an interrupted patch stream.

use std::time::Duration;

use axum::{
    Router,
    extract::{
        State, WebSocketUpgrade,
        ws::{Message, WebSocket},
    },
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::get,
};
use serde::Serialize;
use tokio::time::{Instant, MissedTickBehavior, interval_at, timeout};
use tokio_util::sync::CancellationToken;
use tracing::debug;

use super::delivery::{Subscription, ViewPublisher};

/// Bounds individual writes, including the initial snapshot.
const WRITE_TIMEOUT: Duration = Duration::from_secs(10);
/// Requests evidence that an otherwise idle connection remains responsive.
const HEARTBEAT: Duration = Duration::from_secs(20);
/// Drops clients that stop responding to heartbeats.
const IDLE_TIMEOUT: Duration = Duration::from_secs(60);

/// Creates a mountable router backed by the supplied publisher.
pub fn router<V: Serialize + Send + Sync + 'static>(publisher: ViewPublisher<V>) -> Router {
    Router::new()
        .route("/view", get(upgrade::<V>))
        .with_state(publisher)
}

/// Captures a subscription before handing the connection to the transport.
async fn upgrade<V: Serialize + Send + Sync + 'static>(
    State(publisher): State<ViewPublisher<V>>,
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

/// Delivers ordered frames while servicing control frames and bounded liveness.
pub async fn serve(mut socket: WebSocket, mut subscription: Subscription) {
    let closed = subscription.closed.clone();
    if send(
        &mut socket,
        Message::Text(subscription.snapshot.to_string().into()),
        &closed,
    )
    .await
    {
        let mut last_received = Instant::now();
        let mut heartbeat = interval_at(last_received + HEARTBEAT, HEARTBEAT);
        heartbeat.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                biased;
                _ = closed.cancelled() => break,
                _ = heartbeat.tick() => {
                    if last_received.elapsed() >= IDLE_TIMEOUT
                        || !send(&mut socket, Message::Ping(Vec::new().into()), &closed).await {
                        break;
                    }
                }
                received = socket.recv() => {
                    last_received = Instant::now();
                    match received {
                        Some(Ok(Message::Ping(data))) => {
                            if !send(&mut socket, Message::Pong(data), &closed).await { break; }
                        }
                        Some(Ok(Message::Pong(_))) => {}
                        _ => break,
                    }
                }
                patch = subscription.recv() => {
                    let Some(patch) = patch else { break };
                    if !send(&mut socket, Message::Text(patch.to_string().into()), &closed).await {
                        break;
                    }
                }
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
