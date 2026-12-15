use super::*;
use std::net::SocketAddr;

async fn serve(config: LbConfig, shutdown: CancellationToken) -> Result<(), WireError> {
    start(config)?.1.serve(axum::Router::new(), shutdown).await
}

fn cfg(wire: WireKind) -> LbConfig {
    let free = |p: &str| -> SocketAddr {
        let s = std::net::UdpSocket::bind(p).unwrap();
        let a = s.local_addr().unwrap();
        drop(s);
        a
    };
    LbConfig {
        ingress_bind: free("127.0.0.1:0"),
        wire,
        resolver: None,
        link: None,
        capture: None,
    }
}

/// Test-only [`DatagramLink`] that never yields inbound traffic and accepts
/// every send: the Hub's drain task parks on `recv`, so the serve-over-link
/// path comes up and winds down on cancel exactly like the UDP arms, without a
/// real transport. `parked` fires once the drain task is parked.
#[derive(Default)]
struct ParkedLink {
    parked: tokio::sync::Notify,
}

#[async_trait::async_trait]
impl DatagramLink for ParkedLink {
    async fn send(&self, _dst: &[u8], _datagram: &[u8]) -> std::io::Result<()> {
        Ok(())
    }
    async fn recv(&self) -> Option<(Vec<u8>, Vec<u8>)> {
        self.parked.notify_one();
        std::future::pending().await
    }
}

// The link arm must build the CoAP wire over the injected link (no UDP bind)
// and wind down on cancel — proves the link branch is wired, mirroring
// `coap_serve_binds_and_shuts_down` for the datagram path.
#[tokio::test]
async fn link_serve_comes_up_and_shuts_down() {
    let mut config = cfg(WireKind::CoapQBlock {
        block1_size: None,
        qblock: QBlockTuning::default(),
    });
    let link = Arc::new(ParkedLink::default());
    config.link = Some(link.clone());
    let token = CancellationToken::new();
    let server_token = token.clone();
    let handle = tokio::spawn(async move { serve(config, server_token).await });
    link.parked.notified().await;
    token.cancel();
    let joined = tokio::time::timeout(std::time::Duration::from_secs(2), handle).await;
    assert!(joined.is_ok(), "link serve did not wind down");
}

// A link configured with the HTTP wire is a wiring bug and must be rejected
// (the datagram path is CoAP-only).
#[tokio::test]
async fn link_with_http_wire_is_rejected() {
    let mut config = cfg(WireKind::Http);
    config.link = Some(Arc::new(ParkedLink::default()));
    let err = serve(config, CancellationToken::new()).await;
    assert!(
        matches!(err, Err(WireError::Serve(_))),
        "HTTP wire over a link must error, got {err:?}"
    );
}

#[test]
fn wirekind_defaults_to_http() {
    assert!(matches!(WireKind::default(), WireKind::Http));
}

// The Coap arm must build and bind a UDP listener, then wind down on cancel
// (proves the match arm is wired, not just that the enum exists).
#[tokio::test]
async fn coap_serve_binds_and_shuts_down() {
    let config = cfg(WireKind::Coap {
        block1_size: None,
        max_message_size: None,
    });
    let bind = config.ingress_bind;
    let token = CancellationToken::new();
    let server_token = token.clone();
    let handle = tokio::spawn(async move { serve(config, server_token).await });
    crate::transport::coap::wait_until_bound(bind).await;
    token.cancel();
    let joined = tokio::time::timeout(std::time::Duration::from_secs(2), handle).await;
    assert!(joined.is_ok(), "coap serve did not wind down");
}

// The CoapQBlock arm must build and bind a UDP listener, then wind down on
// cancel (proves the match arm is wired, not just that the enum exists).
#[tokio::test]
async fn coap_qblock_serve_binds_and_shuts_down() {
    let config = cfg(WireKind::CoapQBlock {
        block1_size: None,
        qblock: QBlockTuning::default(),
    });
    let bind = config.ingress_bind;
    let token = CancellationToken::new();
    let server_token = token.clone();
    let handle = tokio::spawn(async move { serve(config, server_token).await });
    crate::transport::coap::wait_until_bound(bind).await;
    token.cancel();
    let joined = tokio::time::timeout(std::time::Duration::from_secs(2), handle).await;
    assert!(joined.is_ok(), "coap qblock serve did not wind down");
}
