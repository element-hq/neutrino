use super::*;
use crate::transport::{WireClient, WireHandler, WireRequest, WireResponse};
use axum::http::Method;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

// Echoes a body 64x larger than the request, exercising Block2 (large
// response) on top of Block1 (large request).
struct BigEcho;

#[async_trait]
impl WireHandler for BigEcho {
    async fn handle(&self, req: WireRequest) -> WireResponse {
        let big = req
            .body
            .iter()
            .cycle()
            .take(req.body.len() * 64)
            .copied()
            .collect();
        WireResponse {
            status: 200,
            headers: vec![],
            body: big,
            ..Default::default()
        }
    }
}

// A body well over one ~1 KiB CoAP block must round-trip intact in both
// directions — the load-bearing case (a real `send_join` serializes the whole
// room state DAG). Proves coap-rs Block1 (request) + Block2 (response)
// reassembly is wired through the transport.
#[tokio::test]
async fn large_body_round_trips_via_blockwise() {
    let probe = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let addr: SocketAddr = probe.local_addr().unwrap();
    drop(probe);

    let token = CancellationToken::new();
    let server_token = token.clone();
    let handle = tokio::spawn(async move {
        CoapWireServer::new(addr)
            .serve(Arc::new(BigEcho), server_token)
            .await
    });
    wait_until_bound(addr).await;

    // 8 KiB request -> 512 KiB response, both far over one datagram.
    let req_body = vec![0xABu8; 8 * 1024];
    let client = CoapWireClient::new();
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
        .expect("blockwise send");

    assert_eq!(resp.status, 200);
    assert_eq!(resp.body.len(), req_body.len() * 64);
    assert!(
        resp.body.iter().all(|b| *b == 0xAB),
        "blockwise payload corrupted"
    );

    token.cancel();
    let joined = tokio::time::timeout(std::time::Duration::from_secs(2), handle).await;
    assert!(
        matches!(joined, Ok(Ok(Ok(())))),
        "server task did not wind down cleanly on cancel: {joined:?}"
    );
}

// A configured small Block1 size must still round-trip a request body many
// times larger than one block — forcing ~16 Block1 chunks at 64 B and proving
// the `set_block1_size` tuning is applied and correct under tiny packets (the
// low-bandwidth-link case).
#[tokio::test]
async fn small_block1_size_chunks_request_and_round_trips() {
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

    // 1 KiB body with a 64 B Block1 cap -> ~16 request blocks.
    let req_body: Vec<u8> = (0..1024).map(|i| (i % 251) as u8).collect();
    let client = CoapWireClient::with_block1_size(Some(64));
    let resp = client
        .send(WireRequest {
            dest: addr.to_string(),
            method: Method::PUT,
            path: "/_matrix/federation/v1/send/txn1".to_owned(),
            headers: vec![],
            body: req_body.clone(),
            ..Default::default()
        })
        .await
        .expect("small-block send");

    assert_eq!(resp.status, 200);
    assert_eq!(
        resp.body, req_body,
        "small-block request round-trip corrupted"
    );

    token.cancel();
    let joined = tokio::time::timeout(std::time::Duration::from_secs(2), handle).await;
    assert!(
        matches!(joined, Ok(Ok(Ok(())))),
        "server task did not wind down cleanly on cancel: {joined:?}"
    );
}

// A small server `max_message_size` budget (forked coap-rs `*_with_config`)
// forces small Block2 *response* fragments; paired with a coordinated small
// Block1 (so inbound request blocks stay within budget — see the coupling in
// `WireKind::Coap` docs), a multi-KiB body must still round-trip intact in
// both directions. Pins that the budget is applied and the coordinated
// constrained-link config works end to end.
#[tokio::test]
async fn small_message_budget_round_trips_both_directions() {
    let probe = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let addr: SocketAddr = probe.local_addr().unwrap();
    drop(probe);

    let token = CancellationToken::new();
    let server_token = token.clone();
    // 256 B total-message budget -> Block2 response fragments well under it.
    let handle = tokio::spawn(async move {
        CoapWireServer::with_max_message_size(addr, Some(256))
            .serve(Arc::new(BodyEcho), server_token)
            .await
    });
    wait_until_bound(addr).await;

    // 2 KiB body. Block1 at 128 B payload leaves headroom under the 256 B
    // budget for CoAP option overhead, so inbound is not down-negotiated.
    let req_body: Vec<u8> = (0..2048).map(|i| (i % 251) as u8).collect();
    let client = CoapWireClient::with_block1_size(Some(128));
    let resp = client
        .send(WireRequest {
            dest: addr.to_string(),
            method: Method::PUT,
            path: "/_matrix/federation/v1/send/txn1".to_owned(),
            headers: vec![],
            body: req_body.clone(),
            ..Default::default()
        })
        .await
        .expect("budgeted send");

    assert_eq!(resp.status, 200);
    assert_eq!(
        resp.body, req_body,
        "small-budget round-trip corrupted across Block1+Block2"
    );

    token.cancel();
    let joined = tokio::time::timeout(std::time::Duration::from_secs(2), handle).await;
    assert!(
        matches!(joined, Ok(Ok(Ok(())))),
        "server task did not wind down cleanly on cancel: {joined:?}"
    );
}
