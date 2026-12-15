use super::mock::MockLink;
use super::*;
use axum::http::Method;

/// Test link addresses: short, readable, and deliberately neither 32 bytes
/// nor hex — the seam treats an address as opaque bytes of any length (it
/// is the peer's `server_name` as the resolver rendered it).
const ADDR_A: &str = "addr-a";
const ADDR_B: &str = "addr-b";

fn addr(name: &str) -> LinkAddr {
    name.as_bytes().to_vec()
}

/// Echoes the decoded path (as a forwardable header) + body, mirroring the UDP
/// `server_tests::EchoHandler`.
struct EchoHandler;

#[async_trait]
impl WireHandler for EchoHandler {
    async fn handle(&self, req: WireRequest) -> WireResponse {
        WireResponse {
            status: 200,
            headers: vec![("x-matrix-seen-path".to_owned(), req.path.into_bytes())],
            body: req.body,
            ..Default::default()
        }
    }
}

type ServeHandle = tokio::task::JoinHandle<Result<(), WireError>>;

/// Stand up B's hub+server (echo) and A's hub+client over a mock link pair,
/// returning A's client and B's shutdown token + join handle.
async fn rig(
    client_qblock: Option<coap::qblock::QBlockConfig>,
    server_qblock: Option<coap::qblock::QBlockConfig>,
    block1_size: Option<usize>,
    max_message_size: Option<usize>,
) -> (LinkCoapWireClient, CancellationToken, ServeHandle) {
    let (a_link, b_link) = MockLink::pair(addr(ADDR_A), addr(ADDR_B));
    rig_with_links(
        a_link,
        b_link,
        client_qblock,
        server_qblock,
        block1_size,
        max_message_size,
    )
    .await
}

/// [`rig`] over caller-supplied links, so a test can interpose a decorator
/// (e.g. [`WireTap`]) on A's side.
async fn rig_with_links(
    a_link: Arc<dyn DatagramLink>,
    b_link: Arc<dyn DatagramLink>,
    client_qblock: Option<coap::qblock::QBlockConfig>,
    server_qblock: Option<coap::qblock::QBlockConfig>,
    block1_size: Option<usize>,
    max_message_size: Option<usize>,
) -> (LinkCoapWireClient, CancellationToken, ServeHandle) {
    let hub_a = Hub::new(a_link);
    let hub_b = Hub::new(b_link);

    let server = match server_qblock {
        Some(cfg) => LinkCoapWireServer::with_qblock(hub_b, cfg),
        None => LinkCoapWireServer::new(hub_b, max_message_size),
    };
    let token = CancellationToken::new();
    let server_token = token.clone();
    let handle =
        tokio::spawn(async move { server.serve(Arc::new(EchoHandler), server_token).await });
    tokio::time::sleep(Duration::from_millis(50)).await;

    let client = match client_qblock {
        Some(cfg) => LinkCoapWireClient::with_qblock(hub_a, block1_size, cfg),
        None => LinkCoapWireClient::new(hub_a, block1_size),
    };
    (client, token, handle)
}

/// A Q-Block config shaped the way production
/// (`QBlockTuning::to_qblock_config`) builds it: peer support is assumed at
/// the wire's block size (both ends run this stack; requests carry no
/// per-request Q-Block2 opt-in), `None` = coap-rs's 1024 B default.
fn qblock_cfg(block1_size: Option<usize>) -> coap::qblock::QBlockConfig {
    coap::qblock::QBlockConfig {
        assume_peer_block_size: Some(block1_size.unwrap_or(1024)),
        ..Default::default()
    }
}

async fn shutdown(token: CancellationToken, handle: ServeHandle) {
    token.cancel();
    let joined = tokio::time::timeout(Duration::from_secs(2), handle).await;
    assert!(
        matches!(joined, Ok(Ok(Ok(())))),
        "server did not wind down cleanly: {joined:?}"
    );
}

// The node↔addr registry must be a lossless bijection: stable per node,
// distinct across nodes, and the exact node recoverable from any minted addr.
// This is the soundness requirement for the origin↔node binding — a lossy map
// would let a peer be resolved as a different node.
#[tokio::test]
async fn addr_registry_is_a_lossless_bijection() {
    let (link, _peer) = MockLink::pair(addr(ADDR_A), addr(ADDR_B));
    let hub = Hub::new(link);
    let addr_a = hub.addr_for(&addr(ADDR_A));
    let addr_b = hub.addr_for(&addr(ADDR_B));
    // Stable per node, distinct across nodes.
    assert_eq!(addr_a, hub.addr_for(&addr(ADDR_A)));
    assert_ne!(addr_a, addr_b);
    // The exact node is recoverable; an addr this hub never minted resolves
    // to nothing.
    assert_eq!(hub.node_for(addr_a), Some(addr(ADDR_A)));
    assert_eq!(hub.node_for(addr_b), Some(addr(ADDR_B)));
    let unminted = SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::from(u128::MAX), 9999, 0, 0));
    assert_eq!(hub.node_for(unminted), None);
}

// A small CON request/response must round-trip over the mock link: status,
// body, and a path-derived header all survive the classify→server→client path.
#[tokio::test]
async fn small_con_round_trips() {
    let (client, token, handle) = rig(None, None, None, None).await;
    let resp = client
        .send(WireRequest {
            dest: ADDR_B.to_owned(),
            method: Method::PUT,
            path: "/_matrix/federation/v1/send/txn1".to_owned(),
            headers: vec![],
            body: vec![1, 2, 3],
            ..Default::default()
        })
        .await
        .expect("send");
    assert_eq!(resp.status, 200);
    assert_eq!(resp.body, vec![1, 2, 3]);
    assert!(
        resp.headers
            .iter()
            .any(|(k, v)| k == "x-matrix-seen-path" && v == b"/_matrix/federation/v1/send/txn1"),
        "path header missing: {:?}",
        resp.headers
    );
    shutdown(token, handle).await;
}

// A body well over one CoAP block must round-trip via Block1 (request) +
// Block2 (response) blockwise — the load-bearing send_join shape.
#[tokio::test]
async fn large_body_round_trips_via_blockwise() {
    let (client, token, handle) = rig(None, None, Some(64), Some(256)).await;
    // 2 KiB body, 64 B Block1, 256 B server budget -> many blocks each way.
    let req_body: Vec<u8> = (0..2048).map(|i| (i % 251) as u8).collect();
    let resp = client
        .send(WireRequest {
            dest: ADDR_B.to_owned(),
            method: Method::PUT,
            path: "/_matrix/federation/v2/send_join/!r:a/$e".to_owned(),
            headers: vec![],
            body: req_body.clone(),
            ..Default::default()
        })
        .await
        .expect("blockwise send");
    assert_eq!(resp.status, 200);
    assert_eq!(resp.body, req_body, "blockwise body corrupted");
    shutdown(token, handle).await;
}

// A Q-Block NON-mode request must round-trip over the mock link.
#[tokio::test]
async fn qblock_round_trips() {
    let qcfg = qblock_cfg(Some(128));
    let (client, token, handle) = rig(Some(qcfg.clone()), Some(qcfg), Some(128), None).await;
    let req_body: Vec<u8> = (0..1024).map(|i| (i % 251) as u8).collect();
    let resp = client
        .send(WireRequest {
            dest: ADDR_B.to_owned(),
            method: Method::PUT,
            path: "/_matrix/federation/v1/send/txnq".to_owned(),
            headers: vec![],
            body: req_body.clone(),
            ..Default::default()
        })
        .await
        .expect("qblock send");
    assert_eq!(resp.status, 200);
    assert_eq!(resp.body, req_body, "qblock body corrupted");
    shutdown(token, handle).await;
}

// Reproduces the on-device invite stall: a long federation path + a header,
// 1141-byte body, with the DEFAULT 1024 block. Each Q-Block PDU also carries
// the request options (the long `/invite/!room.../$event...` path), and a
// 1024 payload + those options exceeds coap-lite's 1280 MAX_SIZE, so
// `build_block`'s `to_bytes()` fails on the first block and the send stalls.
// With a short request timeout this surfaces as an error rather than a 60s
// hang. This is exactly what `build_lb_config` avoids by setting block1_size
// to 512.
// The per-block CoAP PDU = the request's options (path + forwarded headers,
// repeated in EVERY block) + the block payload. coap-lite caps a serialized
// message at `Packet::MAX_SIZE` (1280 B). With the 1024 default block and a
// realistic federation request (long `/invite/!room/$event` path + a few
// hundred bytes of forwarded headers), 1024 + options exceeds 1280, so
// `build_block`'s `to_bytes()` fails on the first block. coap-rs's `drive_send`
// drops that error, so nothing is sent and the exchange hangs to its timeout —
// exactly the on-device invite stall. `INVITE_PATH`/`HEADERS` model that.
const INVITE_PATH: &str = "/_matrix/federation/v2/invite/!88A_2bLzwjMwxHxn5qqlhVZziTR6FgpPA2Id9z181ho/$XaldBICd02USS2D4qfkuKS0Zmw86YYlucgi_yB7CpkI";
fn invite_headers() -> Vec<(String, Vec<u8>)> {
    // The federation `Authorization: X-Matrix` header is the heavy, always-
    // present FORWARDABLE option (origin + destination + key + sig);
    // `content-type` etc. are dropped by the egress allowlist, but this is
    // forwarded into every block's PDU. ~280 B — enough that a 1024 block's PDU
    // exceeds coap-lite's 1280 cap, but a 512 block stays under it. The origin
    // MUST be the rig's source address (`ADDR_A`) or the ingress origin↔source
    // gate 401s the request before the handler; the sig padding keeps the
    // header's byte weight at the ~280 B the overflow test relies on.
    let auth = format!(
        "X-Matrix origin=\"{ADDR_A}\",destination=\"{}\",key=\"ed25519:1\",sig=\"{}\"",
        "b".repeat(64),
        "c".repeat(144),
    );
    vec![
        ("content-type".to_owned(), b"application/cbor".to_vec()),
        ("authorization".to_owned(), auth.into_bytes()),
    ]
}

#[tokio::test]
async fn qblock_long_federation_request_overflows_default_1024_block() {
    let qcfg = qblock_cfg(None);
    let (mut client, token, handle) = rig(Some(qcfg.clone()), Some(qcfg), None, None).await;
    client.request_timeout = Some(std::time::Duration::from_secs(3));
    let body: Vec<u8> = (0..1141).map(|i| (i % 251) as u8).collect();
    let result = client
        .send(WireRequest {
            dest: ADDR_B.to_owned(),
            method: Method::PUT,
            path: INVITE_PATH.to_owned(),
            headers: invite_headers(),
            body,
            ..Default::default()
        })
        .await;
    assert!(
        result.is_err(),
        "default 1024 block + a real federation request must overflow coap-lite's 1280 and stall, got {result:?}"
    );
    shutdown(token, handle).await;
}

// The fix: with block1_size=512 (what `build_lb_config` now sets), the same
// request round-trips — 512 payload + options stays under 1280.
#[tokio::test]
async fn qblock_long_federation_request_round_trips_with_512_block() {
    let qcfg = qblock_cfg(Some(512));
    let (client, token, handle) = rig(Some(qcfg.clone()), Some(qcfg), Some(512), None).await;
    let body: Vec<u8> = (0..1141).map(|i| (i % 251) as u8).collect();
    let resp = client
        .send(WireRequest {
            dest: ADDR_B.to_owned(),
            method: Method::PUT,
            path: INVITE_PATH.to_owned(),
            headers: invite_headers(),
            body: body.clone(),
            ..Default::default()
        })
        .await
        .expect("512-block long federation request must round-trip");
    assert_eq!(resp.status, 200);
    assert_eq!(resp.body, body, "body corrupted");
    shutdown(token, handle).await;
}

/// A link decorator that keeps a copy of every datagram crossing it, in both
/// directions, for tests that need the actual on-wire PDUs.
struct WireTap {
    inner: Arc<dyn DatagramLink>,
    seen: Arc<Mutex<Vec<Vec<u8>>>>,
}

#[async_trait]
impl DatagramLink for WireTap {
    async fn send(&self, dst: &[u8], datagram: &[u8]) -> std::io::Result<()> {
        self.seen.lock().await.push(datagram.to_vec());
        self.inner.send(dst, datagram).await
    }
    async fn recv(&self) -> Option<(LinkAddr, Vec<u8>)> {
        let (node, data) = self.inner.recv().await?;
        self.seen.lock().await.push(data.clone());
        Some((node, data))
    }
    fn profile(&self) -> LinkProfile {
        self.inner.profile()
    }
    fn codec(&self) -> Option<Arc<dyn LinkCodec>> {
        self.inner.codec()
    }
}

/// (code byte, option numbers) of a CoAP message.
fn coap_code_and_options(payload: &[u8]) -> (u8, Vec<u16>) {
    let tkl = (payload[0] & 0x0f) as usize;
    let code = payload[1];
    let mut i = 4 + tkl;
    let mut num = 0u16;
    let mut opts = Vec::new();
    while i < payload.len() && payload[i] != 0xFF {
        let mut delta = (payload[i] >> 4) as u16;
        let mut len = (payload[i] & 0x0f) as usize;
        i += 1;
        if delta == 13 {
            delta = payload[i] as u16 + 13;
            i += 1;
        } else if delta == 14 {
            delta = u16::from_be_bytes([payload[i], payload[i + 1]]) + 269;
            i += 2;
        }
        if len == 13 {
            len = payload[i] as usize + 13;
            i += 1;
        } else if len == 14 {
            len = u16::from_be_bytes([payload[i], payload[i + 1]]) as usize + 269;
            i += 2;
        }
        num += delta;
        opts.push(num);
        i += len;
    }
    (code, opts)
}

// The wire pin (Wireshark CBOR reassembly): request PDUs must NOT carry
// Q-Block2 (option 31). Wireshark keeps one block-state slot per message
// and dissects options in ascending number order, so a request-side
// Q-Block2 (31 > Q-Block1's 19) clobbered the real Q-Block1 state and left
// multi-block CBOR request bodies undecodable ("Malformed packet: CBOR").
// Asserted on the actual datagrams via a test-only link tap, over a full
// Q-Block round-trip; the response leg must still stream Q-Block2 (via
// `assume_peer_block_size`, not a per-request opt-in).
#[tokio::test]
async fn qblock_requests_carry_no_qblock2_on_the_wire() {
    const Q_BLOCK1: u16 = 19;
    const Q_BLOCK2: u16 = 31;

    let (a_link, b_link) = MockLink::pair(addr(ADDR_A), addr(ADDR_B));
    let seen = Arc::new(Mutex::new(Vec::new()));
    let a_link: Arc<dyn DatagramLink> = Arc::new(WireTap {
        inner: a_link,
        seen: seen.clone(),
    });

    let qcfg = qblock_cfg(Some(128));
    let (client, token, handle) = rig_with_links(
        a_link,
        b_link,
        Some(qcfg.clone()),
        Some(qcfg),
        Some(128),
        None,
    )
    .await;
    let req_body: Vec<u8> = (0..1024).map(|i| (i % 251) as u8).collect();
    let resp = client
        .send(WireRequest {
            dest: ADDR_B.to_owned(),
            method: Method::PUT,
            path: "/_matrix/federation/v1/send/txnw".to_owned(),
            headers: vec![],
            body: req_body.clone(),
            ..Default::default()
        })
        .await
        .expect("qblock send");
    assert_eq!(resp.body, req_body);
    shutdown(token, handle).await;

    let datagrams = seen.lock().await.clone();
    assert!(!datagrams.is_empty(), "the wire tap recorded nothing");
    let (mut q1_requests, mut q2_requests, mut q2_responses) = (0, 0, 0);
    for payload in datagrams {
        let (code, opts) = coap_code_and_options(&payload);
        match code >> 5 {
            0 if code != 0 => {
                q1_requests += usize::from(opts.contains(&Q_BLOCK1));
                q2_requests += usize::from(opts.contains(&Q_BLOCK2));
            }
            2..=5 => q2_responses += usize::from(opts.contains(&Q_BLOCK2)),
            _ => {}
        }
    }
    assert!(
        q1_requests > 1,
        "multi-block Q-Block1 request not exercised"
    );
    assert_eq!(
        q2_requests, 0,
        "a request carried Q-Block2 — this breaks Wireshark's Q-Block reassembly of CBOR request bodies"
    );
    assert!(
        q2_responses > 1,
        "response was not streamed as multi-block Q-Block2"
    );
}

// The classifier must route a response back to the originating client inbox
// and NOT onto the server's requests feed: a misrouted response would never
// reach the client's `send`, surfacing as a timeout instead of this echo. A
// successful round-trip with a short timeout proves correct routing in both
// directions (request reached the server; its response reached this client).
#[tokio::test]
async fn classifier_routes_response_to_client_not_server() {
    let (a_link, b_link) = MockLink::pair(addr(ADDR_A), addr(ADDR_B));
    let hub_a = Hub::new(a_link);
    let hub_b = Hub::new(b_link);
    let server = LinkCoapWireServer::new(hub_b, None);
    let token = CancellationToken::new();
    let server_token = token.clone();
    let handle =
        tokio::spawn(async move { server.serve(Arc::new(EchoHandler), server_token).await });
    tokio::time::sleep(Duration::from_millis(50)).await;

    let mut client = LinkCoapWireClient::new(hub_a, None);
    client.request_timeout = Some(Duration::from_secs(2));
    let resp = client
        .send(WireRequest {
            dest: ADDR_B.to_owned(),
            method: Method::GET,
            path: "/_matrix/federation/v1/event/$e".to_owned(),
            headers: vec![],
            body: vec![],
            ..Default::default()
        })
        .await
        .expect("response must reach the originating client, not the server loop");
    assert_eq!(resp.status, 200);
    shutdown(token, handle).await;
}

// A second ingress server on the same hub must be refused: the requests
// receiver is taken exactly once.
#[tokio::test]
async fn second_ingress_on_hub_is_refused() {
    let (_a, b_link) = MockLink::pair(addr(ADDR_A), addr(ADDR_B));
    let hub_b = Hub::new(b_link);
    let first = LinkCoapWireServer::new(hub_b.clone(), None);
    assert!(first.build_server().await.is_ok());
    let second = LinkCoapWireServer::new(hub_b, None);
    assert!(
        second.build_server().await.is_err(),
        "a hub must drive at most one ingress listener"
    );
}

/// Test decorator: a link that declares a [`LinkCodec`]; everything else
/// delegates to the wrapped link.
struct CodecLink {
    inner: Arc<dyn DatagramLink>,
    codec: Arc<dyn LinkCodec>,
}

#[async_trait]
impl DatagramLink for CodecLink {
    async fn send(&self, dst: &[u8], datagram: &[u8]) -> std::io::Result<()> {
        self.inner.send(dst, datagram).await
    }
    async fn recv(&self) -> Option<(LinkAddr, Vec<u8>)> {
        self.inner.recv().await
    }
    fn codec(&self) -> Option<Arc<dyn LinkCodec>> {
        Some(self.codec.clone())
    }
}

/// A reversible codec touching all four hooks, counting each firing.
/// Requests: path prefixed, body reversed, authorization value reversed
/// (so the on-wire form carries no canonical origin). Responses: a
/// trailing marker byte. Each decode is the exact inverse and errors if
/// the encoded shape is absent.
#[derive(Default)]
struct RoundTripCodec {
    enc_req: std::sync::atomic::AtomicUsize,
    dec_req: std::sync::atomic::AtomicUsize,
    enc_resp: std::sync::atomic::AtomicUsize,
    dec_resp: std::sync::atomic::AtomicUsize,
}

fn reverse_auth(headers: &mut [(String, Vec<u8>)]) {
    for (name, value) in headers {
        if name.eq_ignore_ascii_case("authorization") {
            value.reverse();
        }
    }
}

impl LinkCodec for RoundTripCodec {
    fn encode_request(&self, req: &mut WireRequest) -> Result<(), CodecError> {
        self.enc_req.fetch_add(1, Ordering::SeqCst);
        req.path = format!("/enc{}", req.path);
        req.body.reverse();
        reverse_auth(&mut req.headers);
        Ok(())
    }
    fn decode_request(&self, req: &mut WireRequest) -> Result<(), CodecError> {
        self.dec_req.fetch_add(1, Ordering::SeqCst);
        req.path = req
            .path
            .strip_prefix("/enc")
            .ok_or_else(|| CodecError("missing /enc prefix".to_owned()))?
            .to_owned();
        req.body.reverse();
        reverse_auth(&mut req.headers);
        Ok(())
    }
    fn encode_response(&self, resp: &mut WireResponse) -> Result<(), CodecError> {
        self.enc_resp.fetch_add(1, Ordering::SeqCst);
        resp.body.push(0xEE);
        Ok(())
    }
    fn decode_response(&self, resp: &mut WireResponse) -> Result<(), CodecError> {
        self.dec_resp.fetch_add(1, Ordering::SeqCst);
        if resp.body.pop() != Some(0xEE) {
            return Err(CodecError("missing response marker".to_owned()));
        }
        Ok(())
    }
}

// The full codec path: A encodes the request (path/body/auth transformed
// on the wire), B decodes it before the origin binding + handler (the echo
// sees the original path, the binding accepts the canonical origin), B
// encodes the response, A decodes it. All four hooks fire exactly once.
#[tokio::test]
async fn link_codec_round_trips_and_decodes_before_binding() {
    let codec = Arc::new(RoundTripCodec::default());
    let (a_link, b_link) = MockLink::pair(addr(ADDR_A), addr(ADDR_B));
    let a = Arc::new(CodecLink {
        inner: a_link,
        codec: codec.clone(),
    });
    let b = Arc::new(CodecLink {
        inner: b_link,
        codec: codec.clone(),
    });
    let (client, token, handle) = rig_with_links(a, b, None, None, None, None).await;

    let resp = client
        .send(WireRequest {
            dest: ADDR_B.to_owned(),
            method: Method::PUT,
            path: "/_matrix/federation/v1/send/txn1".to_owned(),
            headers: vec![xmatrix_auth(ADDR_A)],
            body: vec![1, 2, 3],
            ..Default::default()
        })
        .await
        .expect("send");
    assert_eq!(resp.status, 200, "binding must pass on the DECODED origin");
    assert_eq!(resp.body, vec![1, 2, 3]);
    assert!(
        resp.headers
            .iter()
            .any(|(k, v)| k == "x-matrix-seen-path" && v == b"/_matrix/federation/v1/send/txn1"),
        "handler must see the decoded path: {:?}",
        resp.headers
    );
    for (hook, count) in [
        ("encode_request", &codec.enc_req),
        ("decode_request", &codec.dec_req),
        ("encode_response", &codec.enc_resp),
        ("decode_response", &codec.dec_resp),
    ] {
        assert_eq!(count.load(Ordering::SeqCst), 1, "{hook} firings");
    }
    shutdown(token, handle).await;
}

/// Relabels the body's content-format on egress and restores it on ingress,
/// erroring if it did not survive.
struct FormatCodec;

const RELABELLED: u16 = 59;

impl LinkCodec for FormatCodec {
    fn encode_request(&self, req: &mut WireRequest) -> Result<(), CodecError> {
        req.content_format = RELABELLED;
        Ok(())
    }
    fn decode_request(&self, req: &mut WireRequest) -> Result<(), CodecError> {
        if req.content_format != RELABELLED {
            return Err(CodecError(format!("request format {}", req.content_format)));
        }
        req.content_format = crate::transport::CBOR_CONTENT_FORMAT;
        Ok(())
    }
    fn encode_response(&self, resp: &mut WireResponse) -> Result<(), CodecError> {
        resp.content_format = RELABELLED;
        Ok(())
    }
    fn decode_response(&self, resp: &mut WireResponse) -> Result<(), CodecError> {
        if resp.content_format != RELABELLED {
            return Err(CodecError(format!(
                "response format {}",
                resp.content_format
            )));
        }
        resp.content_format = crate::transport::CBOR_CONTENT_FORMAT;
        Ok(())
    }
}

// A codec's content-format must reach the far side on both legs. The body is
// deliberately multi-block: CoAP repeats options per block, so this also
// catches a format that survives block 0 and is lost on the rest. Both
// decode hooks error if the label did not arrive, so a dropped option shows
// up as a failed send rather than a silently mis-typed body.
#[tokio::test]
async fn link_codec_content_format_survives_both_legs() {
    let codec = Arc::new(FormatCodec);
    let (a_link, b_link) = MockLink::pair(addr(ADDR_A), addr(ADDR_B));
    let a = Arc::new(CodecLink {
        inner: a_link,
        codec: codec.clone(),
    });
    let b = Arc::new(CodecLink {
        inner: b_link,
        codec: codec.clone(),
    });
    let (client, token, handle) = rig_with_links(a, b, None, None, None, None).await;

    let resp = client
        .send(WireRequest {
            dest: ADDR_B.to_owned(),
            method: Method::PUT,
            path: "/_matrix/federation/v1/send/txn1".to_owned(),
            headers: vec![xmatrix_auth(ADDR_A)],
            body: vec![0u8; 4096], // several blocks at the default 1024 B
            ..Default::default()
        })
        .await
        .expect("the relabelled format must survive to the peer");
    assert_eq!(resp.status, 200);
    assert_eq!(
        resp.content_format,
        crate::transport::CBOR_CONTENT_FORMAT,
        "decode_response must hand the caller a restored format"
    );
    shutdown(token, handle).await;
}

/// Reverses the authorization value on encode; no other transforms.
struct AuthReverser;

impl LinkCodec for AuthReverser {
    fn encode_request(&self, req: &mut WireRequest) -> Result<(), CodecError> {
        reverse_auth(&mut req.headers);
        Ok(())
    }
}

// Counter-proof of the decode-before-binding ordering: with the codec on
// A only, the origin arrives at B still encoded and the binding gate must
// 401 it — the gate reads exactly what decode_request yields (here:
// nothing decoded), never the pre-encode original.
#[tokio::test]
async fn encoded_origin_without_decoder_is_rejected_by_binding() {
    let (a_link, b_link) = MockLink::pair(addr(ADDR_A), addr(ADDR_B));
    let a = Arc::new(CodecLink {
        inner: a_link,
        codec: Arc::new(AuthReverser),
    });
    let (client, token, handle) = rig_with_links(a, b_link, None, None, None, None).await;
    let resp = client
        .send(WireRequest {
            dest: ADDR_B.to_owned(),
            method: Method::PUT,
            path: "/_matrix/federation/v1/send/txn1".to_owned(),
            headers: vec![xmatrix_auth(ADDR_A)],
            body: vec![],
            ..Default::default()
        })
        .await
        .expect("send");
    assert_eq!(resp.status, 401, "undecoded origin must fail the binding");
    shutdown(token, handle).await;
}

/// Which hook a [`FailCodec`] errors at; every other hook is a no-op.
#[derive(PartialEq)]
enum Hook {
    EncReq,
    DecReq,
    EncResp,
    DecResp,
}

struct FailCodec(Hook);

impl FailCodec {
    fn fail_if(&self, hook: Hook) -> Result<(), CodecError> {
        if self.0 == hook {
            Err(CodecError("boom".to_owned()))
        } else {
            Ok(())
        }
    }
}

impl LinkCodec for FailCodec {
    fn encode_request(&self, _req: &mut WireRequest) -> Result<(), CodecError> {
        self.fail_if(Hook::EncReq)
    }
    fn decode_request(&self, _req: &mut WireRequest) -> Result<(), CodecError> {
        self.fail_if(Hook::DecReq)
    }
    fn encode_response(&self, _resp: &mut WireResponse) -> Result<(), CodecError> {
        self.fail_if(Hook::EncResp)
    }
    fn decode_response(&self, _resp: &mut WireResponse) -> Result<(), CodecError> {
        self.fail_if(Hook::DecResp)
    }
}

/// Rig with a [`FailCodec`] on the client (A) side, or on the server (B)
/// side, per the documented failure mapping.
async fn fail_rig(
    client_side: Option<Hook>,
    server_side: Option<Hook>,
) -> (LinkCoapWireClient, CancellationToken, ServeHandle) {
    let (a_link, b_link) = MockLink::pair(addr(ADDR_A), addr(ADDR_B));
    let a: Arc<dyn DatagramLink> = match client_side {
        Some(hook) => Arc::new(CodecLink {
            inner: a_link,
            codec: Arc::new(FailCodec(hook)),
        }),
        None => a_link,
    };
    let b: Arc<dyn DatagramLink> = match server_side {
        Some(hook) => Arc::new(CodecLink {
            inner: b_link,
            codec: Arc::new(FailCodec(hook)),
        }),
        None => b_link,
    };
    rig_with_links(a, b, None, None, None, None).await
}

fn codec_probe(dest: &str) -> WireRequest {
    WireRequest {
        dest: dest.to_owned(),
        method: Method::PUT,
        path: "/_matrix/federation/v1/send/txn1".to_owned(),
        headers: vec![],
        body: vec![7],
        ..Default::default()
    }
}

// Failure mapping, egress side: encode_request / decode_response errors
// surface as Transport errors so the federation outbox retries.
#[tokio::test]
async fn codec_egress_failures_are_transport_errors() {
    let (client, token, handle) = fail_rig(Some(Hook::EncReq), None).await;
    let err = client.send(codec_probe(ADDR_B)).await.expect_err("enc_req");
    assert!(
        matches!(&err, WireError::Transport(m) if m.contains("encode_request")),
        "got {err:?}"
    );
    shutdown(token, handle).await;

    let (client, token, handle) = fail_rig(Some(Hook::DecResp), None).await;
    let err = client
        .send(codec_probe(ADDR_B))
        .await
        .expect_err("dec_resp");
    assert!(
        matches!(&err, WireError::Transport(m) if m.contains("decode_response")),
        "got {err:?}"
    );
    shutdown(token, handle).await;
}

// Failure mapping, ingress side: a request that doesn't decode is
// malformed (400, before the handler); a response our own codec can't
// encode is a bug (500) — never a corrupt wire message.
#[tokio::test]
async fn codec_ingress_failures_map_to_400_and_500() {
    let (client, token, handle) = fail_rig(None, Some(Hook::DecReq)).await;
    let resp = client.send(codec_probe(ADDR_B)).await.expect("dec_req");
    assert_eq!(resp.status, 400, "undecodable request is malformed");
    shutdown(token, handle).await;

    let (client, token, handle) = fail_rig(None, Some(Hook::EncResp)).await;
    let resp = client.send(codec_probe(ADDR_B)).await.expect("enc_resp");
    assert_eq!(resp.status, 500, "unencodable response is a server bug");
    shutdown(token, handle).await;
}

/// An `Authorization: X-Matrix origin="<server>"` header value.
fn xmatrix_auth(origin: &str) -> (String, Vec<u8>) {
    (
        "authorization".to_owned(),
        format!("X-Matrix origin=\"{origin}\",destination=\"x\"").into_bytes(),
    )
}

// SECURITY: the rig authenticates the inbound peer as ADDR_A (B's link yields
// that source). A request whose `X-Matrix origin` is ADDR_A's own id is the
// peer asserting its own identity, so it must be accepted and echoed.
#[tokio::test]
async fn authenticated_origin_matching_source_node_is_accepted() {
    let (client, token, handle) = rig(None, None, None, None).await;
    let resp = client
        .send(WireRequest {
            dest: ADDR_B.to_owned(),
            method: Method::PUT,
            path: "/_matrix/federation/v1/send/txn1".to_owned(),
            headers: vec![xmatrix_auth(ADDR_A)],
            body: vec![1, 2, 3],
            ..Default::default()
        })
        .await
        .expect("send");
    assert_eq!(resp.status, 200, "own-origin request must be accepted");
    assert_eq!(resp.body, vec![1, 2, 3]);
    shutdown(token, handle).await;
}

// SECURITY: the authenticated peer is ADDR_A, but the request claims to
// be ADDR_B. That is impersonation over an authenticated link and MUST be
// rejected with 401 before the handler runs — the EchoHandler can only ever
// return 200, so a 401 proves the binding refused it pre-dispatch.
#[tokio::test]
async fn spoofed_origin_is_rejected_with_401() {
    let (client, token, handle) = rig(None, None, None, None).await;
    let resp = client
        .send(WireRequest {
            dest: ADDR_B.to_owned(),
            method: Method::PUT,
            path: "/_matrix/federation/v1/send/txn1".to_owned(),
            // Claims ADDR_B while the link authenticated the sender as ADDR_A.
            headers: vec![xmatrix_auth(ADDR_B)],
            body: vec![1, 2, 3],
            ..Default::default()
        })
        .await
        .expect("send");
    assert_eq!(resp.status, 401, "a foreign origin must be rejected");
    assert!(resp.body.is_empty(), "rejected request must not be echoed");
    shutdown(token, handle).await;
}

// An origin that matches no known link address (here: a DNS-ish name that is
// not the source's address bytes) cannot be bound to the source, so it is
// rejected rather than trusted. The comparison is exact bytes — there is no
// parse step to "almost" pass.
#[tokio::test]
async fn malformed_origin_is_rejected_with_401() {
    let (client, token, handle) = rig(None, None, None, None).await;
    let resp = client
        .send(WireRequest {
            dest: ADDR_B.to_owned(),
            method: Method::GET,
            path: "/_matrix/federation/v1/event/$e".to_owned(),
            headers: vec![xmatrix_auth("not-a-node-id.example")],
            body: vec![],
            ..Default::default()
        })
        .await
        .expect("send");
    assert_eq!(resp.status, 401, "an unbindable origin must be rejected");
    shutdown(token, handle).await;
}

// A request with NO authorization header asserts no server identity, so the
// transport binding must NOT reject it — the upstream homeserver's own auth
// gate decides (a protected route 401s there). Proves we don't over-reject
// unauthenticated routes like `/version`.
#[tokio::test]
async fn missing_authorization_is_passed_through() {
    let (client, token, handle) = rig(None, None, None, None).await;
    let resp = client
        .send(WireRequest {
            dest: ADDR_B.to_owned(),
            method: Method::GET,
            path: "/_matrix/federation/v1/version".to_owned(),
            headers: vec![],
            body: vec![],
            ..Default::default()
        })
        .await
        .expect("send");
    assert_eq!(resp.status, 200, "no-auth request must reach the handler");
    shutdown(token, handle).await;
}

// Regression for the concurrent first-send race: many overlapping *first*
// sends to one node hit the cold pool together and all race through
// `client_for`'s build+claim. The fix installs the inbox sender only for the
// pool winner, so every request reaches the one pooled client and gets its own
// echo. Pre-fix, a losing build could win `Hub.clients` while the pool kept a
// different transport, so responses routed to a discarded inbox and these
// requests timed out. Distinct per-task bodies also catch any cross-talk. The
// short request timeout makes a regression fail fast instead of hanging 60 s.
#[tokio::test]
async fn concurrent_first_sends_to_one_node_all_succeed() {
    let (mut client, token, handle) = rig(None, None, None, None).await;
    client.request_timeout = Some(Duration::from_secs(5));
    let client = Arc::new(client);
    let mut tasks = Vec::new();
    for i in 0u8..16 {
        let client = client.clone();
        tasks.push(tokio::spawn(async move {
            let body = vec![i; 32 + i as usize];
            let resp = client
                .send(WireRequest {
                    dest: ADDR_B.to_owned(),
                    method: Method::PUT,
                    path: format!("/_matrix/federation/v1/send/txn{i}"),
                    headers: vec![],
                    body: body.clone(),
                    ..Default::default()
                })
                .await
                .expect("concurrent first-send must not time out");
            (resp, body)
        }));
    }
    for t in tasks {
        let (resp, expected) = t.await.expect("task");
        assert_eq!(resp.status, 200);
        assert_eq!(
            resp.body, expected,
            "a concurrent first-send received the wrong echo"
        );
    }
    shutdown(token, handle).await;
}

/// Encode a CoAP datagram carrying `code` (default header otherwise), so
/// `classify` can be exercised on real wire bytes.
fn coap_bytes(code: MessageClass) -> Vec<u8> {
    let mut p = Packet::new();
    p.header.code = code;
    p.to_bytes().expect("encode coap packet")
}

// `classify` is the load-bearing demux predicate (the separation UDP got free
// from ports): a request-coded datagram routes to the ingress server, every
// other valid code to a client inbox. Test the pure fn directly rather than
// only via the round-trip rig, which never feeds it a response/empty/garbage.
#[test]
fn classify_routes_by_coap_code_class() {
    use coap_lite::{RequestType, ResponseType};
    // Request codes → the server/listener side.
    assert!(matches!(
        classify(&coap_bytes(MessageClass::Request(RequestType::Put))),
        Class::Request
    ));
    assert!(matches!(
        classify(&coap_bytes(MessageClass::Request(RequestType::Get))),
        Class::Request
    ));
    // Response codes → a client inbox.
    assert!(matches!(
        classify(&coap_bytes(MessageClass::Response(ResponseType::Content))),
        Class::Response
    ));
    assert!(matches!(
        classify(&coap_bytes(MessageClass::Response(ResponseType::NotFound))),
        Class::Response
    ));
    // A bare Empty message (e.g. an ACK/RST) is not a request → client side.
    assert!(matches!(
        classify(&coap_bytes(MessageClass::Empty)),
        Class::Response
    ));
}

// An undecodable datagram must be DROPPED — never misclassified as a request
// (which would let a peer inject garbage into the ingress server) nor as a
// response (which would feed a malformed packet to a client exchange).
#[test]
fn classify_drops_undecodable_datagrams() {
    assert!(matches!(classify(b""), Class::Drop), "empty");
    // A CoAP header is 4 bytes; anything shorter fails to parse.
    assert!(matches!(classify(&[0x40]), Class::Drop), "1-byte");
    assert!(
        matches!(classify(&[0x40, 0x01, 0x00]), Class::Drop),
        "3-byte"
    );
}
