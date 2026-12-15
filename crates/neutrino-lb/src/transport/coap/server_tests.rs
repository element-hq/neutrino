use super::*;
use crate::transport::{WireClient, WireRequest};
use axum::http::Method;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn server_dispatches_to_handler_and_client_round_trips() {
    let probe = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let addr: SocketAddr = probe.local_addr().unwrap();
    drop(probe);

    let token = CancellationToken::new();
    let server_token = token.clone();
    let server = CoapWireServer::new(addr);
    let handle =
        tokio::spawn(async move { server.serve(Arc::new(EchoHandler), server_token).await });
    wait_until_bound(addr).await;

    let client = CoapWireClient::new();
    let resp = client
        .send(WireRequest {
            dest: addr.to_string(),
            method: Method::PUT,
            path: "/_matrix/federation/v1/send/txn9".to_owned(),
            headers: vec![],
            body: vec![9, 9, 9],
            ..Default::default()
        })
        .await
        .expect("send");

    assert_eq!(resp.status, 200);
    assert_eq!(resp.body, vec![9, 9, 9]);
    assert!(
        resp.headers
            .iter()
            .any(|(k, v)| k == "x-matrix-seen-path" && v == b"/_matrix/federation/v1/send/txn9"),
        "server mapped path wrong: {:?}",
        resp.headers
    );

    // Shutdown returns cleanly.
    token.cancel();
    let joined = tokio::time::timeout(std::time::Duration::from_secs(2), handle).await;
    assert!(joined.is_ok(), "server did not wind down on cancel");
}
