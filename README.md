# offworld

`offworld` publishes a serializable Rust view as a stream of JSON updates. Clients receive the complete view when they connect, then a patch whenever the view changes.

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

## Shared and personal views

The application decides what each view contains, who can subscribe, and how long the publisher lives. A publisher can serve everyone, a group, one user's devices, or a single connection. `SharedPublisher` computes and encodes each patch once for all subscribers to that view.

For example, a station display and a mobile app can render the same departure board differently. The app can also open a second WebSocket for the signed-in passenger's itinerary. Both views can outlive an individual connection, so opening another tab need not create a new application session.

Each stream updates and reconnects independently. If two values must change together from the client's perspective, publish them in the same view.

## Prior art and related projects

### Where rendering happens

[Phoenix LiveView](https://hexdocs.pm/phoenix_live_view/Phoenix.LiveView.html) renders templates on the server and sends changes to the rendered output. Its [template engine](https://hexdocs.pm/phoenix_live_view/Phoenix.LiveView.Engine.html) tracks which values each expression depends on, so it can skip parts of the template when those values stay the same.

[LiveState](https://github.com/launchscout/live_state) uses [Phoenix Channels](https://hexdocs.pm/phoenix/channels.html) to send application state instead. Clients render that state locally and send events back to the server. Updates carry a JSON Patch and a version number. If the versions fall out of sequence, the [client requests fresh state](https://github.com/launchscout/phx-live-state/blob/main/src/LiveState.ts) on the same channel.

Like LiveState, Offworld sends data for the client to render. The server publishes a JSON view of its application state.

### Choosing what to replicate

[Meteor's DDP](https://github.com/meteor/meteor/blob/devel/packages/ddp/DDP.md) keeps collections of identified documents in sync. Overlapping subscriptions contribute to the same local collection through `added`, `changed`, and `removed` messages. With [GraphQL Live Query](https://github.com/n1ru4l/graphql-live-query), the client specifies a query. Its optional [patch middleware](https://github.com/n1ru4l/graphql-live-query/blob/main/packages/graphql-live-query-patch/src/createLiveQueryPatchGenerator.ts) compares successive results and numbers each update.

The Offworld publisher takes a complete view on each publication and computes the difference from the previous one. This distinction matters for batching: the server can coalesce changes before computing the view, but a client that batches updates must still apply every published patch in order.

### Streaming a document

[Steve](https://github.com/WebDevEngines/steve) streams an initial document followed by JSON patches over Server-Sent Events. [WebSocket JSON Patch](https://cetra3.github.io/blog/synchronising-with-websocket/) demonstrates a similar approach in Rust with Axum and Serde, using explicit `Full` and `Patch` messages.

[go-realtime](https://github.com/jpillora/go-realtime/blob/master/object.go) chose between sending a patch and sending the full object. Its successor, [Velox](https://github.com/jpillora/velox#protocol), can compute a patch against a version retained from an earlier connection.

Offworld starts each connection with a fresh snapshot. This costs bandwidth on reconnect but lets the server discard the patch history. [RFC 8895, section 13](https://www.rfc-editor.org/rfc/rfc8895.html#section-13) explains the same tradeoff for Application-Layer Traffic Optimization (ALTO) update streams: even a server that buffers updates needs a way to restore clients that have been offline longer than its buffer covers.
