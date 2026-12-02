//! End-to-end: two `neutrino-http` homeservers, each behind its own
//! `neutrino-lb` sidecar, federate over HTTP+CBOR. Proves the CBOR transcode
//! survives real federation traffic in both directions — the `make_join` /
//! `send_join` handshake (B joins a room on A) and an outbox-driven `/send`
//! (a message on A converges to B).
//!
//! Each node is the full production stack (`neutrino_http::serve`: router +
//! outbound sender pool), driven only over its public HTTP/CSAPI surface, so
//! this needs no crate internals. Topology per node:
//!
//! ```text
//! CSAPI client ─▶ homeserver (loopback La) ─▶ egress ═CBOR═▶ peer ingress
//! peer egress ═CBOR═▶ ingress (Ia == server_name) ─▶ homeserver (loopback La)
//! ```
#![cfg(not(feature = "multi-user-shim"))]

use std::time::Duration;

use serde_json::{Value, json};

mod common;
use common::{LbNode, start_lb_node};

/// Stand up one node over the HTTP wire.
async fn start_node(localpart: &str) -> LbNode {
    start_lb_node(localpart, neutrino_lb::WireKind::Http).await
}

#[tokio::test]
async fn message_converges_through_lb_sidecars() {
    let a = start_node("alice").await;
    let b = start_node("bob").await;

    // A plain client (no ambient proxy) talking directly to each homeserver's
    // loopback CSAPI. The federation hop between the servers is what goes
    // through the sidecars; these CSAPI calls do not.
    neutrino_lb::install_crypto_provider();
    let http = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. A creates a public room (so B can join by server-name hint, no invite).
    let resp = http
        .post(format!("{}/_matrix/client/v3/createRoom", a.http_base))
        .json(&json!({ "preset": "public_chat" }))
        .send()
        .await
        .expect("createRoom request");
    assert_eq!(resp.status(), 200, "createRoom");
    let body: Value = resp.json().await.unwrap();
    let room_id = body["room_id"].as_str().expect("room_id").to_owned();

    // 2. B joins A's room over federation — the make_join/send_join handshake
    //    traverses B-egress → A-ingress and back, transcoded JSON↔CBOR.
    let join_url = format!(
        "{}/_matrix/client/v3/join/{}?server_name={}",
        b.http_base, room_id, a.server_name
    );
    let resp = http
        .post(&join_url)
        .json(&json!({}))
        .send()
        .await
        .expect("join request");
    let join_status = resp.status();
    let join_body: Value = resp.json().await.unwrap();
    assert_eq!(
        join_status, 200,
        "federated join through sidecars failed: {join_body:?}"
    );
    assert_eq!(join_body["room_id"], room_id);

    // 3. A sends a message. A now has B (on B's server_name) as a remote member,
    //    so A's sender pool delivers it via A-egress → B-ingress.
    let send_url = format!(
        "{}/_matrix/client/v3/rooms/{}/send/m.room.message/txn1",
        a.http_base, room_id
    );
    let resp = http
        .put(&send_url)
        .json(&json!({ "msgtype": "m.text", "body": "hello via cbor" }))
        .send()
        .await
        .expect("send request");
    assert_eq!(resp.status(), 200, "send message");

    // 4. Poll B's timeline until the message converges (outbox delivery is
    //    asynchronous), or time out.
    let messages_url = format!(
        "{}/_matrix/client/v3/rooms/{}/messages?dir=b&limit=50",
        b.http_base, room_id
    );
    let mut converged = false;
    for _ in 0..100 {
        let resp = http
            .get(&messages_url)
            .send()
            .await
            .expect("messages request");
        if resp.status() == 200 {
            let body: Value = resp.json().await.unwrap();
            if let Some(chunk) = body["chunk"].as_array()
                && chunk
                    .iter()
                    .any(|e| e["content"]["body"] == "hello via cbor")
            {
                converged = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        converged,
        "message sent on A did not converge to B through the neutrino-lb sidecars"
    );
}
