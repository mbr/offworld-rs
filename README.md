# offworld

`offworld` publishes a serializable Rust view as a stream of JSON updates. Clients receive the complete view when they connect, then a patch whenever the view changes.

## The Offworld protocol

The first WebSocket text message is a JSON snapshot. Each subsequent message is a [JSON Patch](https://www.rfc-editor.org/rfc/rfc6902) relative to the preceding document. The server closes the connection if an update would be lost. Reconnecting starts a new stream with a fresh snapshot.

## Publishing a view

`Publisher` computes snapshots and patches synchronously. Send `snapshot()` to each new client, then forward the patches returned by `publish()` in order. When a single root replacement is smaller than the diff, `publish()` returns that operation instead.

```rust
use offworld::Publisher;
use serde::Serialize;

#[derive(Serialize)]
struct Departure {
    train: &'static str,
    platform: u8,
}

let mut departure = Departure { train: "ICE42", platform: 3 };
let mut publisher = Publisher::new(&departure)?;
let snapshot = publisher.snapshot();

departure.platform = 5;
let patch = publisher.publish(&departure)?;
assert_eq!(patch.as_deref(), Some(r#"[{"op":"replace","path":"/platform","value":5}]"#));
assert!(publisher.publish(&departure)?.is_none());
# Ok::<(), serde_json::Error>(())
```

## Serving WebSockets

Enable the `axum` feature to mount a stream on an Axum router. Keep a clone of the publisher to send updates from your application.

```rust
# #[cfg(feature = "axum")]
# {
use axum::Router;
use offworld::{delivery::SharedPublisher, websocket};
use serde_json::json;

let publisher = SharedPublisher::new(&json!({"ICE42": {"platform": "3"}}))?;
let app: Router = Router::new().route("/board", websocket::route(publisher.clone()));

publisher.publish(&json!({"ICE42": {"platform": "5"}}))?;
# }
# Ok::<(), Box<dyn std::error::Error>>(())
```

`SharedPublisher` captures the snapshot and registers for subsequent patches in one operation. Each subscriber has a bounded queue. If it fills, only that subscriber is disconnected. For other transports, the `tokio` feature provides `SharedPublisher` and `subscribe()` directly.

To coalesce frequent changes before constructing a view, use `cadence::Cadence` to schedule publication.
