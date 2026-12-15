use super::*;
use crate::transport::{WireClient, WireRequest};
use axum::http::Method;
use coap::Server;
use coap_lite::{CoapOption, CoapRequest};
use std::net::SocketAddr;

// A coap-rs server that echoes the decoded request path + body back as a 200,
// so the client's request construction and response parsing are observable.
#[tokio::test]
async fn client_sends_request_and_parses_response() {
    let probe = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let addr: SocketAddr = probe.local_addr().unwrap();
    drop(probe);
    let server = Server::new_udp(addr).expect("server");

    tokio::spawn(async move {
        server
            .run(|mut request: Box<CoapRequest<SocketAddr>>| async move {
                let path_segs = request
                    .message
                    .get_option(CoapOption::UriPath)
                    .map(|l| {
                        l.iter()
                            .map(|b| String::from_utf8_lossy(b).into_owned())
                            .collect::<Vec<_>>()
                            .join("/")
                    })
                    .unwrap_or_default();
                let echo = request.message.payload.clone();
                if let Some(ref mut resp) = request.response {
                    resp.message.add_option(
                        CoapOption::Unknown(OPT_HTTP_STATUS),
                        200u16.to_be_bytes().to_vec(),
                    );
                    resp.message.payload = [path_segs.as_bytes(), b"|", &echo].concat();
                }
                request
            })
            .await
            .ok();
    });

    let client = CoapWireClient::new();
    let resp = client
        .send(WireRequest {
            dest: addr.to_string(),
            method: Method::PUT,
            path: "/_matrix/federation/v2/send_join/!r:a/$e".to_owned(),
            headers: vec![],
            body: vec![1, 2, 3],
            ..Default::default()
        })
        .await
        .expect("send");

    assert_eq!(resp.status, 200);
    // Server echoes the decoded coap path segments (code f8 + dynamic) + body.
    assert_eq!(resp.body, b"f8/!r:a/$e|\x01\x02\x03");
}

// A peer that answers without an OPT_HTTP_STATUS option must surface as a
// retryable 502 through the client (not a panic) — the transport-level twin
// of `message::tests::missing_status_option_defaults_to_bad_gateway`, on the
// path that actually feeds the federation retry loop.
#[tokio::test]
async fn missing_status_option_surfaces_502() {
    let probe = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let addr: SocketAddr = probe.local_addr().unwrap();
    drop(probe);
    let server = Server::new_udp(addr).expect("server");

    tokio::spawn(async move {
        server
            .run(|mut request: Box<CoapRequest<SocketAddr>>| async move {
                // Reply with a body but deliberately no OPT_HTTP_STATUS.
                if let Some(ref mut resp) = request.response {
                    resp.message.payload = b"no-status".to_vec();
                }
                request
            })
            .await
            .ok();
    });

    let client = CoapWireClient::new();
    let resp = client
        .send(WireRequest {
            dest: addr.to_string(),
            method: Method::GET,
            path: "/_matrix/federation/v1/event/$e".to_owned(),
            headers: vec![],
            body: vec![],
            ..Default::default()
        })
        .await
        .expect("send");
    assert_eq!(resp.status, 502, "missing status must surface as 502");
}

// A zero Block1 size is an operator misconfiguration that would panic coap-rs
// (`payload.chunks(0)`); the client must reject it as a Transport error before
// dialing, not crash the egress task. Body is non-empty so the chunking path
// (the panic site) would be reached but for the guard.
#[tokio::test]
async fn zero_block1_size_errors_instead_of_panicking() {
    let client = CoapWireClient::with_block1_size(Some(0));
    let err = client
        .send(WireRequest {
            dest: "127.0.0.1:1".to_owned(),
            method: Method::PUT,
            path: "/_matrix/federation/v1/send/txn1".to_owned(),
            headers: vec![],
            body: vec![0u8; 64],
            ..Default::default()
        })
        .await
        .expect_err("zero block1_size must error, not panic");
    assert!(matches!(err, WireError::Transport(_)), "got {err:?}");
}
