//! Serves Offworld subscriptions over Axum WebSockets.
//!
//! Apply access control to the route before exposing private data.

use std::{future::pending, time::Duration};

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
use thiserror::Error;
use tokio::time::{Instant, Interval, MissedTickBehavior, interval_at, timeout};
use tokio_util::sync::CancellationToken;
use tracing::debug;

use crate::delivery::{SharedPublisher, Subscription};

/// Sets the time limits for all connections to a WebSocket endpoint.
#[derive(Clone, Copy, Debug)]
pub struct Config {
    /// Time between server pings, if enabled.
    heartbeat_interval: Option<Duration>,
    /// Maximum silence from a peer, checked on each heartbeat.
    idle_timeout: Duration,
    /// Deadline for each outbound frame.
    write_timeout: Duration,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            heartbeat_interval: Some(Duration::from_secs(20)),
            idle_timeout: Duration::from_secs(60),
            write_timeout: Duration::from_secs(10),
        }
    }
}

impl Config {
    /// Starts with the same time limits as [`route`].
    pub fn builder() -> ConfigBuilder {
        ConfigBuilder::default()
    }

    /// Creates an endpoint using these limits without changing the publisher.
    pub fn route<V, S>(self, publisher: SharedPublisher<V>) -> MethodRouter<S>
    where
        V: Serialize + 'static,
        S: Clone + Send + Sync + 'static,
    {
        get(upgrade::<V>).with_state((publisher, self))
    }
}

/// Builds a reusable WebSocket [`Config`].
#[derive(Debug, Default)]
pub struct ConfigBuilder(Config);

impl ConfigBuilder {
    /// Enables server pings at this interval (default: 20 seconds).
    pub fn heartbeat_interval(&mut self, interval: Duration) -> &mut Self {
        self.0.heartbeat_interval = Some(interval);
        self
    }

    /// Disables server pings and idle checks. Peer pings still receive pongs.
    pub fn without_heartbeat(&mut self) -> &mut Self {
        self.0.heartbeat_interval = None;
        self
    }

    /// Drops silent peers on the first heartbeat at or after this limit.
    ///
    /// Defaults to 60 seconds. Any inbound frame resets the idle clock.
    pub fn idle_timeout(&mut self, timeout: Duration) -> &mut Self {
        self.0.idle_timeout = timeout;
        self
    }

    /// Bounds each write, including the initial snapshot (default: 10 seconds).
    pub fn write_timeout(&mut self, timeout: Duration) -> &mut Self {
        self.0.write_timeout = timeout;
        self
    }

    /// Validates the time limits before accepting any connections.
    pub fn build(&self) -> Result<Config, ConfigError> {
        if self.0.write_timeout.is_zero() {
            return Err(ConfigError::ZeroWriteTimeout);
        }
        if let Some(interval) = self.0.heartbeat_interval {
            if interval.is_zero() {
                return Err(ConfigError::ZeroHeartbeatInterval);
            }
            if self.0.idle_timeout <= interval {
                return Err(ConfigError::IdleTimeoutTooShort);
            }
        }
        Ok(self.0)
    }
}

/// Reports invalid WebSocket time limits.
#[derive(Debug, Eq, Error, PartialEq)]
#[non_exhaustive]
pub enum ConfigError {
    /// A zero interval cannot drive a periodic timer.
    #[error("heartbeat interval must be positive")]
    ZeroHeartbeatInterval,
    /// The peer must have a chance to respond to the first ping.
    #[error("idle timeout must exceed the heartbeat interval")]
    IdleTimeoutTooShort,
    /// Each frame must have time to reach the socket.
    #[error("write timeout must be positive")]
    ZeroWriteTimeout,
}

/// Creates a WebSocket endpoint with the default [`Config`].
pub fn route<V, S>(publisher: SharedPublisher<V>) -> MethodRouter<S>
where
    V: Serialize + 'static,
    S: Clone + Send + Sync + 'static,
{
    Config::default().route(publisher)
}

/// Captures a subscription before handing the connection to the transport.
async fn upgrade<V: Serialize + 'static>(
    State((publisher, config)): State<(SharedPublisher<V>, Config)>,
    upgrade: WebSocketUpgrade,
) -> Response {
    match publisher.subscribe() {
        Ok(subscription) => upgrade
            .max_message_size(1024)
            .max_frame_size(1024)
            .on_upgrade(move |socket| serve(socket, subscription, config))
            .into_response(),
        Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

/// Leaves the heartbeat branch dormant when the endpoint has no timer.
async fn tick(timer: &mut Option<Interval>) {
    match timer {
        Some(timer) => {
            timer.tick().await;
        }
        None => pending().await,
    }
}

/// Streams a fresh subscription before any of its patches have been consumed.
async fn serve(mut socket: WebSocket, subscription: Subscription, config: Config) {
    let Subscription {
        snapshot,
        closed,
        mut updates,
    } = subscription;
    let initial = Message::Text(snapshot.to_string().into());
    drop(snapshot);
    let write_timeout = config.write_timeout;
    if send(&mut socket, initial, &closed, write_timeout).await {
        let mut last_received = Instant::now();
        let mut heartbeat = config.heartbeat_interval.and_then(|interval| {
            let mut timer = interval_at(last_received.checked_add(interval)?, interval);
            timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
            Some(timer)
        });
        loop {
            let patch = tokio::select! {
                biased;
                _ = closed.cancelled() => break,
                _ = tick(&mut heartbeat) => {
                    let ping = Message::Ping(Vec::new().into());
                    if last_received.elapsed() >= config.idle_timeout
                        || !send(&mut socket, ping, &closed, write_timeout).await
                    {
                        break;
                    }
                    continue;
                }
                received = socket.recv() => {
                    last_received = Instant::now();
                    match received {
                        Some(Ok(Message::Ping(data))) => {
                            let pong = Message::Pong(data);
                            if !send(&mut socket, pong, &closed, write_timeout).await {
                                break;
                            }
                        }
                        Some(Ok(Message::Pong(_))) => {}
                        Some(Ok(Message::Close(_))) => {
                            // Tungstenite already queued the close reply.
                            let _ = timeout(write_timeout, socket.flush()).await;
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
            if !send(&mut socket, message, &closed, write_timeout).await {
                break;
            }
        }
    }
    let _ = timeout(write_timeout, socket.send(Message::Close(None))).await;
    debug!("view websocket disconnected");
}

/// Bounds network writes and interrupts stalled clients on publisher closure.
async fn send(
    socket: &mut WebSocket,
    message: Message,
    closed: &CancellationToken,
    write_timeout: Duration,
) -> bool {
    tokio::select! {
        biased;
        _ = closed.cancelled() => false,
        result = timeout(write_timeout, socket.send(message)) => matches!(result, Ok(Ok(()))),
    }
}
