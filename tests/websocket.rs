//! Verifies the snapshot/patch contract over a real loopback WebSocket.

use std::{sync::Arc, time::Duration};

use axum::Router;
use futures_util::{SinkExt, StreamExt};
use offworld::{delivery::SharedPublisher, websocket};
use serde_json::{Value, json};
use tokio::{net::TcpListener, time::timeout};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{
        Message,
        protocol::{CloseFrame, frame::coding::CloseCode},
    },
};

/// Replicates successive views and handles reconnects, control frames, and shutdown.
#[tokio::test]
async fn streams_snapshot_then_patches() {
    timeout(Duration::from_secs(10), async {
        let publisher = SharedPublisher::new(&json!({"count": 0})).expect("publisher");
        let initial = Arc::downgrade(&publisher.subscribe().expect("snapshot probe").snapshot);
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address");
        let router = Router::new().route("/board", websocket::route(publisher.clone()));
        let server = tokio::spawn(async move { axum::serve(listener, router).await });
        let url = format!("ws://{address}/board");
        let (mut client, _) = connect_async(&url).await.expect("connect");
        let snapshot = client
            .next()
            .await
            .expect("snapshot")
            .expect("frame")
            .into_text()
            .expect("text");
        let mut replica: Value = serde_json::from_str(&snapshot).expect("JSON");
        assert_eq!(replica, json!({"count": 0}));
        for count in 1..=3 {
            publisher
                .publish(&json!({"count": count}))
                .expect("publish");
            let patch = client
                .next()
                .await
                .expect("patch")
                .expect("frame")
                .into_text()
                .expect("text");
            json_patch::patch(
                &mut replica,
                &serde_json::from_str::<json_patch::Patch>(&patch).expect("JSON Patch"),
            )
            .expect("apply");
            assert_eq!(replica, json!({"count": count}));
        }
        assert!(
            initial.upgrade().is_none(),
            "socket retained initial snapshot"
        );
        client
            .send(Message::Ping(vec![1, 2].into()))
            .await
            .expect("ping");
        assert!(
            matches!(client.next().await, Some(Ok(Message::Pong(data))) if data.as_ref() == [1, 2])
        );
        let (mut late, _) = connect_async(&url).await.expect("reconnect");
        publisher.publish(&json!({"count": 4})).expect("publish");
        let snapshot = late
            .next()
            .await
            .expect("snapshot")
            .expect("frame")
            .into_text()
            .expect("text");
        assert_eq!(
            serde_json::from_str::<Value>(&snapshot).expect("JSON"),
            replica
        );
        let patch = client.next().await.expect("patch").expect("frame");
        assert!(matches!(patch, Message::Text(_)));
        assert_eq!(
            late.next().await.expect("first patch").expect("frame"),
            patch
        );
        let close = CloseFrame {
            code: CloseCode::Normal,
            reason: "done".into(),
        };
        late.close(Some(close.clone())).await.expect("client close");
        assert_eq!(
            late.next().await.expect("close reply").expect("frame"),
            Message::Close(Some(close))
        );
        publisher.close().expect("close publisher");
        assert!(matches!(
            client.next().await,
            Some(Ok(Message::Close(_))) | None
        ));
        assert!(connect_async(&url).await.is_err());
        server.abort();
        let _ = server.await;
    })
    .await
    .expect("test deadline");
}
