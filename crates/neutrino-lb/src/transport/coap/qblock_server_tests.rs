use super::*;
use crate::transport::{WireClient, WireRequest};
use axum::http::Method;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

// A Q-Block server reassembles the request and routes it to our handler, and
// the handler's response returns to the Q-Block client — the small-body path
// (single PDU each way) proving the serve wiring + dispatch reuse.
#[tokio::test]
async fn qblock_server_dispatches_and_round_trips() {
    let probe = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let addr: SocketAddr = probe.local_addr().unwrap();
    drop(probe);

    let token = CancellationToken::new();
    let server_token = token.clone();
    let server = CoapWireServer::with_qblock(addr, coap::qblock::QBlockConfig::default());
    let handle =
        tokio::spawn(async move { server.serve(Arc::new(EchoHandler), server_token).await });
    wait_until_bound(addr).await;

    let client = CoapWireClient::with_qblock(None, coap::qblock::QBlockConfig::default());
    let resp = client
        .send(WireRequest {
            dest: addr.to_string(),
            method: Method::PUT,
            path: "/_matrix/federation/v1/send/txnq".to_owned(),
            headers: vec![],
            body: vec![7, 7, 7],
            ..Default::default()
        })
        .await
        .expect("qblock send");

    assert_eq!(resp.status, 200);
    assert_eq!(resp.body, vec![7, 7, 7]);
    assert!(
        resp.headers
            .iter()
            .any(|(k, v)| k == "x-matrix-seen-path" && v == b"/_matrix/federation/v1/send/txnq"),
        "server mapped path wrong: {:?}",
        resp.headers
    );

    token.cancel();
    let joined = tokio::time::timeout(std::time::Duration::from_secs(2), handle).await;
    assert!(
        matches!(joined, Ok(Ok(Ok(())))),
        "qblock server did not wind down cleanly on cancel: {joined:?}"
    );
}

// A large body (over one block) must round-trip via the Q-Block burst:
// multi-block Q-Block1 up, multi-block Q-Block2 down. This is the load-bearing
// send_join shape, and it confirms the reassembled request still reaches our
// CoapDispatch handler with a populated response slot.
#[tokio::test]
async fn qblock_large_body_round_trips() {
    let probe = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let addr: SocketAddr = probe.local_addr().unwrap();
    drop(probe);

    let token = CancellationToken::new();
    let server_token = token.clone();
    let handle = tokio::spawn(async move {
        // Peer support assumed at the client's 128 B block size (requests
        // carry no Q-Block2 opt-in), as production configures it.
        CoapWireServer::with_qblock(
            addr,
            coap::qblock::QBlockConfig {
                assume_peer_block_size: Some(128),
                ..Default::default()
            },
        )
        .serve(Arc::new(EchoHandler), server_token)
        .await
    });
    wait_until_bound(addr).await;

    // 4 KiB body with a 128 B Q-Block block -> ~32 blocks each way.
    let req_body: Vec<u8> = (0..4096).map(|i| (i % 251) as u8).collect();
    let client = CoapWireClient::with_qblock(Some(128), coap::qblock::QBlockConfig::default());
    let resp = client
        .send(WireRequest {
            dest: addr.to_string(),
            method: Method::PUT,
            path: "/_matrix/federation/v2/send_join/!r:a/$e".to_owned(),
            headers: vec![],
            body: req_body.clone(),
            ..Default::default()
        })
        .await
        .expect("qblock large send");

    assert_eq!(resp.status, 200);
    assert_eq!(resp.body, req_body, "qblock large body corrupted");

    token.cancel();
    let joined = tokio::time::timeout(std::time::Duration::from_secs(2), handle).await;
    assert!(
        matches!(joined, Ok(Ok(Ok(())))),
        "qblock server did not wind down cleanly: {joined:?}"
    );
}
