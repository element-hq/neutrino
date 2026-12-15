use super::*;
use crate::transport::{WireClient, WireRequest};
use axum::http::Method;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

// Overlapping send_qblock calls through one pooled client must each receive
// their own response. Q-Block adds background drive tasks + Request-Tag demux
// on top of token correlation; this is the gate deciding pool-vs-fresh-client.
// Bodies are sized (with a 64 B block) to span
// several Q-Block blocks each, so the test exercises *multi-block burst*
// correlation under concurrency — not just the single-PDU case.
#[tokio::test]
async fn concurrent_qblock_requests_correlate_to_their_own_responses() {
    let probe = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let addr: SocketAddr = probe.local_addr().unwrap();
    drop(probe);

    let token = CancellationToken::new();
    let server_token = token.clone();
    let handle = tokio::spawn(async move {
        CoapWireServer::with_qblock(addr, coap::qblock::QBlockConfig::default())
            .serve(Arc::new(BodyEcho), server_token)
            .await
    });
    wait_until_bound(addr).await;

    // 64 B blocks so the bodies below (256–496 B) are each ≥4 blocks → genuine
    // multi-block Q-Block1 up + Q-Block2 down, concurrently, through one client.
    let client = Arc::new(CoapWireClient::with_qblock(
        Some(64),
        coap::qblock::QBlockConfig::default(),
    ));
    let mut handles = Vec::new();
    for i in 0u8..16 {
        let client = client.clone();
        let dest = addr.to_string();
        handles.push(tokio::spawn(async move {
            // Distinct byte value AND distinct length per request, so a
            // cross-wired response is caught by content or by length.
            let body = vec![i; 256 + i as usize * 16];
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
                .expect("concurrent qblock send");
            (resp, body)
        }));
    }
    for h in handles {
        let (resp, expected) = h.await.expect("task");
        assert_eq!(resp.status, 200);
        assert_eq!(
            resp.body, expected,
            "a concurrent qblock request received the wrong response body"
        );
    }

    token.cancel();
    let joined = tokio::time::timeout(std::time::Duration::from_secs(2), handle).await;
    assert!(
        matches!(joined, Ok(Ok(Ok(())))),
        "qblock server did not wind down cleanly on cancel: {joined:?}"
    );
}
