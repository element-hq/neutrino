use super::*;
use crate::transport::{WireClient, WireRequest};
use axum::http::Method;
use coap::Server;
use coap_lite::{CoapOption, CoapRequest};
use std::net::SocketAddr;

// A raw coap-rs server with Q-Block enabled, echoing the request body back as
// a 200, so the Q-Block client's send path and response parse are observable.
#[tokio::test]
async fn qblock_client_sends_and_parses_response() {
    let probe = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let addr: SocketAddr = probe.local_addr().unwrap();
    drop(probe);
    let mut server = Server::new_udp(addr).expect("server");
    server.set_qblock_config(coap::qblock::QBlockConfig::default());

    tokio::spawn(async move {
        server
            .run(|mut request: Box<CoapRequest<SocketAddr>>| async move {
                let echo = request.message.payload.clone();
                if let Some(ref mut resp) = request.response {
                    resp.message.add_option(
                        CoapOption::Unknown(OPT_HTTP_STATUS),
                        200u16.to_be_bytes().to_vec(),
                    );
                    resp.message.payload = echo;
                }
                request
            })
            .await
            .ok();
    });

    let client = CoapWireClient::with_qblock(None, coap::qblock::QBlockConfig::default());
    let resp = client
        .send(WireRequest {
            dest: addr.to_string(),
            method: Method::PUT,
            path: "/_matrix/federation/v1/send/txn1".to_owned(),
            headers: vec![],
            body: vec![1, 2, 3, 4],
            ..Default::default()
        })
        .await
        .expect("qblock send");

    assert_eq!(resp.status, 200);
    assert_eq!(resp.body, vec![1, 2, 3, 4]);
}

// A peer Q-Block2 response larger than the client's body cap must abort *in
// the framing layer* (coap-rs's reassembly), not after the whole body is
// buffered. Regression for the OOM hole where the client never set
// `max_total_message_size`, leaving coap-rs's receiver bound at `usize::MAX`.
// A 64 B block size + a 2 KiB echo forces a multi-block Q-Block2 response, so
// the abort happens mid-stream once the running offset passes the 256 B cap —
// the error therefore comes from `send_qblock` (the framing layer), provably
// distinct from the post-reassembly `send` check that fires only on a fully
// assembled body.
#[tokio::test]
async fn qblock_client_aborts_oversized_response_in_framing_layer() {
    let probe = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let addr: SocketAddr = probe.local_addr().unwrap();
    drop(probe);
    let mut server = Server::new_udp(addr).expect("server");
    // Requests carry no Q-Block2 opt-in; the assumed peer support (64 B
    // blocks, matching the client) is what streams the 2 KiB echo back.
    server.set_qblock_config(coap::qblock::QBlockConfig {
        assume_peer_block_size: Some(64),
        ..Default::default()
    });

    tokio::spawn(async move {
        server
            .run(|mut request: Box<CoapRequest<SocketAddr>>| async move {
                let echo = request.message.payload.clone();
                if let Some(ref mut resp) = request.response {
                    resp.message.add_option(
                        CoapOption::Unknown(OPT_HTTP_STATUS),
                        200u16.to_be_bytes().to_vec(),
                    );
                    resp.message.payload = echo;
                }
                request
            })
            .await
            .ok();
    });

    // 64 B blocks, 256 B cap; the server echoes a 2 KiB body, so the
    // Q-Block2 response spans ~32 blocks and the cap trips long before the
    // body is whole.
    let client = CoapWireClient::with_qblock_and_max_body_bytes(
        Some(64),
        coap::qblock::QBlockConfig::default(),
        256,
    );
    let err = client
        .send(WireRequest {
            dest: addr.to_string(),
            method: Method::PUT,
            path: "/_matrix/federation/v1/send/txn1".to_owned(),
            headers: vec![],
            body: vec![0u8; 2048],
            ..Default::default()
        })
        .await
        .expect_err("oversized Q-Block2 response must error, not OOM");
    let WireError::Transport(msg) = &err else {
        panic!("expected Transport error, got {err:?}");
    };
    assert!(
        msg.contains("send_qblock"),
        "over-cap Q-Block2 response should abort in the framing layer \
         (send_qblock), not the post-reassembly check: {msg}"
    );
}

// `with_qblock` must size `request_timeout` to cover the recovery window so a
// long tuning is not killed mid-recovery by the outer timeout. Default tuning
// (linger 24 s, 2× = 48 s) stays at the 60 s floor; a large tuning scales up.
#[test]
fn qblock_request_timeout_covers_recovery_linger() {
    use std::time::Duration;

    let default_client = CoapWireClient::with_qblock(None, coap::qblock::QBlockConfig::default());
    assert_eq!(
        default_client.request_timeout,
        crate::REQUEST_TIMEOUT,
        "default tuning's 2× linger (48 s) is below the 60 s floor"
    );

    // non_receive_timeout 30 s, non_max_retransmit 4 → linger 180 s, 2× = 360 s.
    let big = coap::qblock::QBlockConfig {
        non_receive_timeout: Duration::from_secs(30),
        ..Default::default()
    };
    let big_client = CoapWireClient::with_qblock(None, big);
    assert!(
        big_client.request_timeout >= Duration::from_secs(360),
        "request_timeout must cover 2× linger for a large tuning, got {:?}",
        big_client.request_timeout
    );
}

// A black-hole peer on the Q-Block path must surface as a Transport error
// within `request_timeout`, not hang — the Q-Block analogue of the CON
// `dead_peer_send_is_bounded_by_request_timeout`. Q-Block's post-burst linger
// is new timeout-interacting behaviour, so the outer bound must still fire.
#[tokio::test]
async fn dead_peer_qblock_send_is_bounded_by_request_timeout() {
    use std::time::Duration;

    // Bind a socket and never answer: the Q-Block burst goes unacknowledged
    // and no Q-Block2 response ever comes back.
    let sink = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let addr = sink.local_addr().unwrap();

    let client = CoapWireClient::with_qblock_and_request_timeout(
        coap::qblock::QBlockConfig::default(),
        Duration::from_millis(300),
    );
    let err = tokio::time::timeout(
        Duration::from_secs(5),
        client.send(WireRequest {
            dest: addr.to_string(),
            method: Method::PUT,
            path: "/_matrix/federation/v1/send/txn1".to_owned(),
            headers: vec![],
            body: vec![0u8; 4096], // multi-block burst with the default 1024 B block
            ..Default::default()
        }),
    )
    .await
    .expect("qblock send must return within request_timeout, not hang")
    .expect_err("a black-hole peer must surface a Transport error");
    assert!(matches!(err, WireError::Transport(_)), "got {err:?}");
    drop(sink);
}
