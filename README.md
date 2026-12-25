# offworld

`offworld` keeps clients in sync with a Rust value over WebSockets. Your application keeps its existing state and chooses what to expose as a view implementing `serde::Serialize`.

Call `publish(&view)` with the complete view. Offworld computes the JSON patch once for all subscribers and sends nothing if the view is unchanged.

## The Offworld protocol

Each WebSocket connection carries one server-computed view. The first text message contains a complete JSON snapshot. Each subsequent text message contains a [JSON Patch](https://www.rfc-editor.org/rfc/rfc6902) to apply to the current document. Message order determines the meaning, so the snapshot can be any JSON value, including an array.

The server closes the connection if an update would be lost. Reconnecting starts a new stream with a fresh snapshot.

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

### Connection timeouts

`websocket::route` sends a ping every 20 seconds, checks for 60 seconds of inbound silence on each ping tick, and limits each write to 10 seconds. Customize these limits per route:

```rust
# #[cfg(feature = "axum")]
# {
use std::time::Duration;

use axum::Router;
use offworld::{delivery::SharedPublisher, websocket};

let publisher = SharedPublisher::new(&0)?;
let config = websocket::Config::builder()
    .heartbeat_interval(Duration::from_secs(30))
    .idle_timeout(Duration::from_secs(90))
    .write_timeout(Duration::from_secs(15))
    .build()?;
let app: Router = Router::new().route("/board", config.route(publisher));
# }
# Ok::<(), Box<dyn std::error::Error>>(())
```

The idle timeout must exceed the ping interval. Use `without_heartbeat()` to disable both server pings and idle checks. This leaves silent connection loss to the underlying transport. Peer pings still receive pongs, and writes still time out.

## Shared and personal views

The application decides what each view contains, who can subscribe, and how long the publisher lives. A publisher can serve everyone, a group, one user's devices, or a single connection. `SharedPublisher` computes and encodes each patch once for all subscribers to that view.

For example, a station display and a mobile app can render the same departure board differently. The app can also open a second WebSocket for the signed-in passenger's itinerary. Both views can outlive an individual connection, so opening another tab need not create a new application session.

Each stream updates and reconnects independently. If two values must change together from the client's perspective, publish them in the same view.

## Prior art and related projects

[Phoenix LiveView](https://hexdocs.pm/phoenix_live_view/Phoenix.LiveView.html) sends changes to server-rendered templates. Like [LiveState](https://github.com/launchscout/live_state) (Phoenix Channels) and [Leptos Server Signals](https://docs.rs/leptos_server_signal/latest/leptos_server_signal/) (Rust reactive signals), Offworld sends data for the client to render. The unit of replication varies: [Meteor's DDP](https://github.com/meteor/meteor/blob/devel/packages/ddp/DDP.md) synchronizes collections, [GraphQL Live Query](https://github.com/n1ru4l/graphql-live-query) tracks query results, and [Home Assistant](https://github.com/home-assistant/home-assistant-js-websocket/blob/master/lib/states.ts) tracks entity states.

Offworld streams one server-defined document per connection. [WebSocket JSON Patch](https://cetra3.github.io/blog/synchronising-with-websocket/) demonstrates a similar approach with Axum. [Steve](https://github.com/WebDevEngines/steve) (document server) and [Streamdata.io](https://blog.axway.com/product-insights/amplify-platform/streams/api-streaming) (REST proxy) deliver patches over Server-Sent Events. [lab-link](https://github.com/sansseriff/lab-link) pairs state updates with laboratory instrument commands, while [Palindrom](https://github.com/Palindrom/Palindrom) reconciles edits in both directions using operational transformation.

[go-realtime](https://github.com/jpillora/go-realtime/blob/master/object.go) chose between patches and full objects. Its successor, [Velox](https://github.com/jpillora/velox#protocol), can resume from a retained version. The Rust document store [VisiJSON](https://github.com/hubbardware/visijson) sends lagging clients a fresh snapshot on the same connection. [Ably's JSON Patch demo](https://github.com/ably/demo-json-patch) and the [SDSP proposal](https://github.com/open-sdsp/spec) for pub/sub systems describe reconstructing state from message history. Offworld starts each connection with a fresh snapshot, trading bandwidth for simpler recovery, as discussed in [RFC 8895, section 13](https://www.rfc-editor.org/rfc/rfc8895.html#section-13).
