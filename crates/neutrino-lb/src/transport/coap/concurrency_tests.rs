use super::*;
use crate::transport::{WireClient, WireRequest};
use axum::http::Method;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

// Many overlapping `send`s through one (shared, `Arc`-cloned) client must each
// receive *their own* response, never another in-flight request's. They share
// a single pooled `UdpCoAPClient` for the dest, so correlation rests entirely
// on the unique per-request token (`next_token`); coap-rs keys its response map
// by token and the empty default token would alias. This is the regression
// guard for the per-`dest` client pool.
#[tokio::test]
async fn concurrent_requests_correlate_to_their_own_responses() {
    let probe = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let addr: SocketAddr = probe.local_addr().unwrap();
    drop(probe);

    let token = CancellationToken::new();
    let server_token = token.clone();
    let handle = tokio::spawn(async move {
        CoapWireServer::new(addr)
            .serve(Arc::new(BodyEcho), server_token)
            .await
    });
    wait_until_bound(addr).await;

    let client = Arc::new(CoapWireClient::new());
    let mut handles = Vec::new();
    for i in 0u8..16 {
        let client = client.clone();
        let dest = addr.to_string();
        handles.push(tokio::spawn(async move {
            // Each request carries a unique body keyed by `i`; the echo must
            // come back byte-for-byte.
            let body = vec![i; 48 + i as usize];
            let resp = client
                .send(WireRequest {
                    dest,
                    method: Method::PUT,
                    path: format!("/_matrix/federation/v1/send/txn{i}"),
                    headers: vec![],
                    body: body.clone(),
                    ..Default::default()
                })
                .await
                .expect("concurrent send");
            (resp, body)
        }));
    }
    for h in handles {
        let (resp, expected) = h.await.expect("task");
        assert_eq!(resp.status, 200);
        assert_eq!(
            resp.body, expected,
            "a concurrent request received the wrong response body"
        );
    }

    token.cancel();
    let _ = tokio::time::timeout(std::time::Duration::from_secs(2), handle).await;
}
