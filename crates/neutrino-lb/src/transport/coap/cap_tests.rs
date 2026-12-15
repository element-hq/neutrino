use super::*;
use crate::transport::{WireClient, WireHandler, WireRequest, WireResponse};
use axum::http::Method;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

// Echoes the request body and records whether it ran, so the ingress cap can
// assert the handler is bypassed for an over-cap body.
struct SpyEcho(Arc<AtomicBool>);

#[async_trait]
impl WireHandler for SpyEcho {
    async fn handle(&self, req: WireRequest) -> WireResponse {
        self.0.store(true, Ordering::SeqCst);
        WireResponse {
            status: 200,
            headers: vec![],
            body: req.body,
            ..Default::default()
        }
    }
}

// An over-cap inbound body must be refused with 413 before the handler runs
// — the network-exposed OOM guard, symmetric with the HTTP ingress.
#[tokio::test]
async fn server_rejects_oversized_body_with_413() {
    let probe = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let addr: SocketAddr = probe.local_addr().unwrap();
    drop(probe);

    let ran = Arc::new(AtomicBool::new(false));
    let token = CancellationToken::new();
    let server_token = token.clone();
    let handler_ran = ran.clone();
    let handle = tokio::spawn(async move {
        CoapWireServer::with_max_body_bytes(addr, 8)
            .serve(Arc::new(SpyEcho(handler_ran)), server_token)
            .await
    });
    wait_until_bound(addr).await;

    let client = CoapWireClient::new();
    let resp = client
        .send(WireRequest {
            dest: addr.to_string(),
            method: Method::PUT,
            path: "/_matrix/federation/v1/send/txn1".to_owned(),
            headers: vec![],
            body: vec![0u8; 100], // > 8-byte cap
            ..Default::default()
        })
        .await
        .expect("send");

    assert_eq!(resp.status, 413, "oversized body must be rejected");
    assert!(
        !ran.load(Ordering::SeqCst),
        "handler must not run for an over-cap body"
    );

    token.cancel();
    let joined = tokio::time::timeout(std::time::Duration::from_secs(2), handle).await;
    assert!(
        matches!(joined, Ok(Ok(Ok(())))),
        "server task did not wind down cleanly on cancel: {joined:?}"
    );
}

// A peer response over the client's cap must surface as a Transport error
// rather than being buffered + re-transcoded (the untrusted-side OOM guard).
#[tokio::test]
async fn client_rejects_oversized_response_body() {
    let probe = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let addr: SocketAddr = probe.local_addr().unwrap();
    drop(probe);

    let token = CancellationToken::new();
    let server_token = token.clone();
    let handle = tokio::spawn(async move {
        // Default 64 MiB cap: the 100-byte request passes; the handler echoes
        // it back, giving the client a 100-byte response to reject.
        CoapWireServer::new(addr)
            .serve(
                Arc::new(SpyEcho(Arc::new(AtomicBool::new(false)))),
                server_token,
            )
            .await
    });
    wait_until_bound(addr).await;

    let client = CoapWireClient::with_max_body_bytes(8); // cap below 100
    let err = client
        .send(WireRequest {
            dest: addr.to_string(),
            method: Method::PUT,
            path: "/_matrix/federation/v1/send/txn1".to_owned(),
            headers: vec![],
            body: vec![0u8; 100],
            ..Default::default()
        })
        .await
        .expect_err("oversized peer response must error, not buffer");
    assert!(matches!(err, WireError::Transport(_)), "got {err:?}");

    token.cancel();
    let joined = tokio::time::timeout(std::time::Duration::from_secs(2), handle).await;
    assert!(
        matches!(joined, Ok(Ok(Ok(())))),
        "server task did not wind down cleanly on cancel: {joined:?}"
    );
}

// A black-hole peer (a UDP socket that never answers) must surface as a
// Transport error within the client's request timeout, not hang — the CoAP
// analogue of the HTTP slow-peer timeout. The outer timeout fails the test if
// `send` ever hangs past the bound.
#[tokio::test]
async fn dead_peer_send_is_bounded_by_request_timeout() {
    // Bind a socket and never read/respond: every CON goes unanswered.
    let sink = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let addr = sink.local_addr().unwrap();

    let client = CoapWireClient::with_request_timeout(Duration::from_millis(200));
    let err = tokio::time::timeout(
        Duration::from_secs(5),
        client.send(WireRequest {
            dest: addr.to_string(),
            method: Method::GET,
            path: "/_matrix/federation/v1/event/$e".to_owned(),
            headers: vec![],
            body: vec![],
            ..Default::default()
        }),
    )
    .await
    .expect("send must return within the request timeout, not hang")
    .expect_err("a black-hole peer must surface a Transport error");
    assert!(matches!(err, WireError::Transport(_)), "got {err:?}");
    drop(sink);
}

// The documented Block1/budget mis-coordination failure: a client Block1
// payload larger than the server's total-message budget forces a server
// down-negotiation the coap-rs client cannot satisfy. The contract (see the
// `WireKind::Coap` docs) is that this must NOT silently round-trip — it must
// surface as a failure (a transport error, or a non-2xx status), bounded by
// the request timeout rather than hanging or corrupting the body.
#[tokio::test]
async fn mismatched_block1_over_budget_does_not_silently_succeed() {
    let probe = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let addr: SocketAddr = probe.local_addr().unwrap();
    drop(probe);

    let token = CancellationToken::new();
    let server_token = token.clone();
    // Tiny 64 B budget vs a 512 B client request block -> uncoordinated.
    let handle = tokio::spawn(async move {
        CoapWireServer::with_max_message_size(addr, Some(64))
            .serve(
                Arc::new(SpyEcho(Arc::new(AtomicBool::new(false)))),
                server_token,
            )
            .await
    });
    wait_until_bound(addr).await;

    // 512 B Block1 over a 64 B budget; a short timeout so a (regressed) hang
    // fails fast rather than waiting the full default.
    let client = CoapWireClient::for_test(Some(512), Duration::from_secs(3));
    let req_body: Vec<u8> = (0..2048).map(|i| (i % 251) as u8).collect();
    let result = client
        .send(WireRequest {
            dest: addr.to_string(),
            method: Method::PUT,
            path: "/_matrix/federation/v1/send/txn1".to_owned(),
            headers: vec![],
            body: req_body,
            ..Default::default()
        })
        .await;
    match result {
        Err(WireError::Transport(_)) => {} // down-negotiation surfaced as an error
        Ok(resp) => assert_ne!(
            resp.status, 200,
            "uncoordinated block1/budget must not silently succeed"
        ),
        Err(other) => panic!("unexpected error variant: {other:?}"),
    }

    token.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
}
