use super::*;
use crate::transport::{WireClient, WireRequest};
use axum::http::Method;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::net::UdpSocket;
use tokio_util::sync::CancellationToken;

// A deterministic lossy UDP relay sitting between the client and `server`. It
// forwards datagrams both ways but silently drops the client→server datagrams
// whose 1-based arrival index is in `drop_to_server` — modelling a lossy radio
// link. A dropped CON forces coap-rs to retransmit (5 retries × 2s), so the
// transfer must still complete. Runs until `token` fires.
async fn run_lossy_relay(
    front: UdpSocket,
    server: SocketAddr,
    drop_to_server: Vec<usize>,
    dropped: Arc<AtomicUsize>,
    token: CancellationToken,
) {
    let back = UdpSocket::bind("127.0.0.1:0")
        .await
        .expect("relay back bind");
    let mut client_addr: Option<SocketAddr> = None;
    let mut to_server_seen = 0usize;
    let mut from_client = vec![0u8; u16::MAX as usize];
    let mut from_server = vec![0u8; u16::MAX as usize];
    loop {
        tokio::select! {
            _ = token.cancelled() => return,
            r = front.recv_from(&mut from_client) => {
                let Ok((n, src)) = r else { return };
                client_addr = Some(src);
                to_server_seen += 1;
                if drop_to_server.contains(&to_server_seen) {
                    // drop this datagram; the sender must retransmit/recover.
                    dropped.fetch_add(1, Ordering::SeqCst);
                    continue;
                }
                let _ = back.send_to(&from_client[..n], server).await;
            }
            r = back.recv_from(&mut from_server) => {
                let Ok((n, _)) = r else { return };
                if let Some(dst) = client_addr {
                    let _ = front.send_to(&from_server[..n], dst).await;
                }
            }
        }
    }
}

// Spawn the echo server and a lossy relay; return (relay_front_addr, tokens).
async fn spawn_server_and_relay(drop_to_server: Vec<usize>) -> (SocketAddr, CancellationToken) {
    let probe = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let server_addr: SocketAddr = probe.local_addr().unwrap();
    drop(probe);

    let token = CancellationToken::new();
    let server_token = token.clone();
    tokio::spawn(async move {
        CoapWireServer::new(server_addr)
            .serve(Arc::new(BodyEcho), server_token)
            .await
    });

    let front = UdpSocket::bind("127.0.0.1:0")
        .await
        .expect("relay front bind");
    let front_addr = front.local_addr().unwrap();
    let relay_token = token.clone();
    // CON callers don't assert drop counts; discard the counter.
    tokio::spawn(run_lossy_relay(
        front,
        server_addr,
        drop_to_server,
        Arc::new(AtomicUsize::new(0)),
        relay_token,
    ));

    wait_until_bound(server_addr).await;
    (front_addr, token)
}

// A dropped initial request datagram must be recovered by coap-rs's CON
// retransmission — the body still round-trips, just later. Pins that the
// transport survives loss on a single-datagram request (the common lossy-link
// case), not only on a lossless loopback.
#[tokio::test]
async fn dropped_request_datagram_is_retransmitted() {
    let (relay_addr, token) = spawn_server_and_relay(vec![1]).await;

    // Generous total timeout so the ~2s retransmit comfortably fits.
    let client = CoapWireClient::for_test(None, Duration::from_secs(15));
    let resp = client
        .send(WireRequest {
            dest: relay_addr.to_string(),
            method: Method::PUT,
            path: "/_matrix/federation/v1/send/txn1".to_owned(),
            headers: vec![],
            body: vec![0x5Au8; 64],
            ..Default::default()
        })
        .await
        .expect("send must recover from the dropped datagram");

    assert_eq!(resp.status, 200);
    assert_eq!(resp.body, vec![0x5Au8; 64]);
    token.cancel();
}

// A datagram dropped *mid* blockwise transfer must likewise be retransmitted
// and the multi-block body reassembled intact. With a 64 B Block1 a ~2 KiB
// body spans many datagrams; dropping the 3rd exercises retransmission of a
// single interior block rather than the opening CON.
#[tokio::test]
async fn blockwise_survives_a_dropped_mid_transfer_datagram() {
    let (relay_addr, token) = spawn_server_and_relay(vec![3]).await;

    let req_body: Vec<u8> = (0..2048).map(|i| (i % 251) as u8).collect();
    let client = CoapWireClient::for_test(Some(64), Duration::from_secs(15));
    let resp = client
        .send(WireRequest {
            dest: relay_addr.to_string(),
            method: Method::PUT,
            path: "/_matrix/federation/v1/send/txn1".to_owned(),
            headers: vec![],
            body: req_body.clone(),
            ..Default::default()
        })
        .await
        .expect("blockwise send must recover from the mid-transfer drop");

    assert_eq!(resp.status, 200);
    assert_eq!(
        resp.body, req_body,
        "blockwise body corrupted after a dropped-and-retransmitted block"
    );
    token.cancel();
}

// Spawn a *Q-Block* echo server behind the same lossy relay. The server's
// Q-Block config is passed in so its recovery timing can be aligned with the
// client's: the client's `drive_send` only lingers to service missing-block
// (4.08) requests for `non_receive_timeout * (non_max_retransmit + 2)`, so a
// server still using the 4 s default would fire its 4.08 long after the
// fast-timed client stopped listening, and the dropped block would never be
// recovered. Matching the configs keeps recovery inside that window.
async fn spawn_qblock_server_and_relay(
    drop_to_server: Vec<usize>,
    server_qcfg: coap::qblock::QBlockConfig,
) -> (SocketAddr, CancellationToken, Arc<AtomicUsize>) {
    let probe = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let server_addr: SocketAddr = probe.local_addr().unwrap();
    drop(probe);

    let token = CancellationToken::new();
    let server_token = token.clone();
    tokio::spawn(async move {
        CoapWireServer::with_qblock(server_addr, server_qcfg)
            .serve(Arc::new(BodyEcho), server_token)
            .await
    });

    let front = UdpSocket::bind("127.0.0.1:0")
        .await
        .expect("relay front bind");
    let front_addr = front.local_addr().unwrap();
    let relay_token = token.clone();
    // Returned so the test can assert the targeted datagram was actually
    // dropped — otherwise a framing change could make "recovery" a vacuous
    // lossless pass.
    let dropped = Arc::new(AtomicUsize::new(0));
    tokio::spawn(run_lossy_relay(
        front,
        server_addr,
        drop_to_server,
        dropped.clone(),
        relay_token,
    ));

    wait_until_bound(server_addr).await;
    (front_addr, token, dropped)
}

// A datagram dropped mid Q-Block burst must be recovered by the 4.08
// missing-blocks mechanism and the multi-block body reassembled intact. With
// a 64 B block a ~2 KiB body spans many blocks; dropping the 3rd exercises
// recovery of an interior burst block (not the opening datagram).
#[tokio::test]
async fn qblock_survives_a_dropped_mid_burst_datagram() {
    // Fast recovery timing so the test doesn't wait the 4 s default. The same
    // config drives both ends so the server's 4.08 fires while the client is
    // still lingering to service it (see `spawn_qblock_server_and_relay`).
    // Peer support is assumed (as production does): requests carry no
    // Q-Block2 opt-in, so the flag is what streams the echoed body back.
    let qcfg = coap::qblock::QBlockConfig {
        non_timeout: Duration::from_millis(50),
        non_receive_timeout: Duration::from_millis(100),
        assume_peer_block_size: Some(64),
        ..Default::default()
    };
    let (relay_addr, token, dropped) = spawn_qblock_server_and_relay(vec![3], qcfg.clone()).await;

    let req_body: Vec<u8> = (0..2048).map(|i| (i % 251) as u8).collect();
    let client = CoapWireClient::with_qblock(Some(64), qcfg);
    let resp = tokio::time::timeout(
        Duration::from_secs(15),
        client.send(WireRequest {
            dest: relay_addr.to_string(),
            method: Method::PUT,
            path: "/_matrix/federation/v1/send/txn1".to_owned(),
            headers: vec![],
            body: req_body.clone(),
            ..Default::default()
        }),
    )
    .await
    .expect("qblock send must complete within the bound")
    .expect("qblock send must recover from the dropped burst datagram");

    assert_eq!(resp.status, 200);
    assert_eq!(
        resp.body, req_body,
        "qblock body corrupted after a dropped-and-recovered burst block"
    );
    // The body matching is only meaningful if a datagram was actually
    // dropped: in NON mode there is no CON retransmit, so reassembling an
    // intact body *after a confirmed drop* is Q-Block's 4.08 recovery at work.
    assert!(
        dropped.load(Ordering::SeqCst) >= 1,
        "relay never dropped the targeted datagram — recovery was not exercised"
    );
    token.cancel();
}

// A request that spans many blocks takes real time to upload, and its first
// response block cannot arrive until the last request block has. Nothing may
// give up on the response while the request is still going out.
#[tokio::test]
async fn a_long_uploading_request_is_not_abandoned_before_its_response() {
    let qcfg = coap::qblock::QBlockConfig {
        non_timeout: Duration::from_millis(100),
        non_receive_timeout: Duration::from_millis(200),
        assume_peer_block_size: Some(64),
        ..Default::default()
    };
    // 256 blocks of 64 B = 26 paced bursts ≈ 2.6 s of upload, against a
    // first-block deadline of one `non_receive_timeout` = 200 ms.
    let req_body: Vec<u8> = (0..16384).map(|i| (i % 251) as u8).collect();
    let (relay_addr, token, _) = spawn_qblock_server_and_relay(vec![], qcfg.clone()).await;

    let client = CoapWireClient::with_qblock(Some(64), qcfg);
    // Bounded, so a regression fails here rather than stalling to the 60 s
    // request timeout.
    let resp = tokio::time::timeout(
        Duration::from_secs(20),
        client.send(WireRequest {
            dest: relay_addr.to_string(),
            method: Method::PUT,
            path: "/_matrix/federation/v1/send/txn1".to_owned(),
            headers: vec![],
            body: req_body.clone(),
            ..Default::default()
        }),
    )
    .await
    .expect("the exchange must finish well inside the request timeout")
    .expect("a still-uploading request must not be abandoned");

    assert_eq!(resp.status, 200);
    assert_eq!(resp.body, req_body);
    token.cancel();
}

// The single-datagram twin of the case above, and the shape of an ordinary
// `/send`. One block means no burst, so the 4.08 mechanism has no transfer to
// recover and the loss is only visible as silence. The exchange must give up
// after one `non_receive_timeout` — 500 ms here — instead of holding the caller
// to the 60 s request timeout, and the caller's retry (a fresh token) must then
// get through.
#[tokio::test]
async fn a_dropped_single_datagram_request_fails_fast_and_the_retry_succeeds() {
    let qcfg = coap::qblock::QBlockConfig {
        non_timeout: Duration::from_millis(50),
        non_receive_timeout: Duration::from_millis(500),
        assume_peer_block_size: Some(64),
        ..Default::default()
    };
    let (relay_addr, token, dropped) = spawn_qblock_server_and_relay(vec![1], qcfg.clone()).await;

    let req_body = b"{}".to_vec();
    let client = CoapWireClient::with_qblock(Some(64), qcfg);
    let request = || WireRequest {
        dest: relay_addr.to_string(),
        method: Method::PUT,
        path: "/_matrix/federation/v1/send/txn1".to_owned(),
        headers: vec![],
        body: req_body.clone(),
        ..Default::default()
    };

    let start = std::time::Instant::now();
    assert!(
        client.send(request()).await.is_err(),
        "the only request datagram was dropped, so nothing can have answered it"
    );
    // Liveness, not the formula (pinned exactly by the coap-rs unit test): far
    // from an instant failure for some other reason, and far from the 60 s
    // request timeout, with room for a loaded CI box in between.
    assert!(
        (Duration::from_millis(300)..Duration::from_secs(2)).contains(&start.elapsed()),
        "gave up after {:?}, which is not the first-block deadline",
        start.elapsed()
    );
    assert_eq!(
        dropped.load(Ordering::SeqCst),
        1,
        "relay never dropped the targeted datagram"
    );

    let resp = client
        .send(request())
        .await
        .expect("the retry must succeed");
    assert_eq!(resp.status, 200);
    assert_eq!(resp.body, req_body);
    token.cancel();
}
