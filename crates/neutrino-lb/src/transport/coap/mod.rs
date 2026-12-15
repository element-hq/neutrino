//! v2 CoAP/UDP wire transport. `CoapWireClient` (egress→peer) and
//! `CoapWireServer` (peer→ingress), a sibling of `transport::http`, selected in
//! `crate::serve`. The codec stays opaque: this transport carries the CBOR body
//! verbatim and never inspects it.
//!
//! OOM note: this transport enforces `MAX_WIRE_BODY_BYTES` on the *assembled*
//! body — the ingress refuses an over-cap request with 413 before it reaches the
//! handler/transcode (`CoapDispatch::handle`), and the egress rejects an over-cap
//! peer response (`CoapWireClient::send`). That matches the HTTP transport's
//! handler-facing contract and bounds the JSON↔CBOR transcode amplification + the
//! homeserver's handling of a legitimately large body (e.g. a big room's `send_join`
//! state), which is the realistic case under Neutrino's trusted-network
//! assumption. What it does *not* bound is the buffer coap-lite 0.13 accumulates
//! *during* blockwise reassembly: `max_total_message_size` caps only the
//! negotiated per-block size, not the running total across Block1 chunks (verified
//! in `coap_lite::block_handler`), so a peer streaming unbounded chunks can still
//! grow that internal buffer before our post-reassembly check fires; coap-lite
//! exposes no way to bound the accumulator from outside.

pub mod datagram;
mod group;
mod message;
mod paths;

/// Exact HTTP status, carried as 2 big-endian bytes (CoAP response codes are not
/// 1:1 with HTTP, and federation needs the precise code).
pub(crate) const OPT_HTTP_STATUS: u16 = 2048;
/// One forwarded header per occurrence: `name` + 0x00 + `value`.
pub(crate) const OPT_FWD_HEADER: u16 = 2050;
/// The X-Matrix federation credential, compacted to bare `origin,destination`
/// (`,` is not a valid server-name char). CoAP re-sends every option in every
/// block, so the static `authorization` + `X-Matrix origin="…",destination="…"`
/// framing is stripped on the wire and re-synthesised on ingress (see
/// `message`).
pub(crate) const OPT_X_MATRIX_AUTH: u16 = 2052;
pub(crate) use crate::transport::CBOR_CONTENT_FORMAT;

/// Cap on concurrent in-flight Q-Block1 (inbound request) reassemblies on the
/// public federation port. Each holds up to `max_body_bytes`, so the worst-case
/// Q-Block1 memory is `MAX_QBLOCK_INFLIGHT_TRANSFERS * MAX_WIRE_BODY_BYTES`. A
/// trusted low-bandwidth mesh has few concurrent inbound transfers; this is a
/// DoS backstop against a peer opening many partial transfers, not a throughput
/// limit.
const MAX_QBLOCK_INFLIGHT_TRANSFERS: usize = 16;

/// A per-client random starting point for the monotonic CoAP token counter.
/// coap-rs seeds the Q-Block Request-Tag from the token, so a random base means
/// an observer can't predict the tags of in-flight transfers — defence in depth
/// for the server's source-address binding (an attacker spoofing a peer's
/// address would still have to guess the tag). Monotonic-from-random keeps tokens
/// collision-free for response correlation, like a TCP initial sequence number.
/// Uses `RandomState` (OS-seeded) to avoid a dedicated RNG dependency.
fn random_token_seed() -> u32 {
    use std::hash::{BuildHasher, Hasher};
    std::collections::hash_map::RandomState::new()
        .build_hasher()
        .finish() as u32
}

use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use coap::UdpCoAPClient;
use coap::client::{ClientTransport, CoAPClient};
use tokio::sync::Mutex;

use crate::transport::{MAX_WIRE_BODY_BYTES, WireClient, WireError, WireRequest, WireResponse};

/// Egress wire client over CoAP/UDP. Pools one `UdpCoAPClient` per `dest` (see
/// `pool`); coap-rs handles CON retransmit and Block1/Block2 blockwise
/// transparently.
pub struct CoapWireClient {
    /// Max bytes per Block1 (request) chunk. `None` uses coap-rs's 1024 B
    /// default. Lower it to fit a constrained link's datagram budget. (Block2 —
    /// the response chunk size — is the responding server's choice.)
    block1_size: Option<usize>,
    /// When `Some`, `send` uses RFC 9177 Q-Block NON-mode (`send_qblock`) with
    /// this config; when `None`, the CON path (`send`). Set on the pooled client
    /// at construction (see `client_for`).
    qblock: Option<coap::qblock::QBlockConfig>,
    /// Total wall-clock ceiling on a single `send` (the whole blockwise
    /// exchange). coap-rs bounds each CON block by its own receive-timeout ×
    /// retries, but nothing bounds a multi-block transfer where a peer answers
    /// each block slowly-but-just-in-time — so without this a slow/black-hole
    /// peer pins the egress task and its buffered body indefinitely. Mirrors the
    /// HTTP transport's `REQUEST_TIMEOUT` rationale.
    request_timeout: Duration,
    /// Cap on a peer's assembled response body, mirroring the ingress request
    /// cap. The peer is the untrusted network side and its response is buffered
    /// then re-transcoded, so an unbounded body is an OOM surface even from a
    /// non-hostile peer. See the module OOM note.
    max_body_bytes: usize,
    /// Per-`dest` client pool. `UdpCoAPClient::new` resolves `dest` (a DNS lookup
    /// for a hostname) and binds a fresh UDP socket + background receive task on
    /// every call, so a burst of federation requests to one peer would otherwise
    /// pay that repeatedly; pooling reuses one client per peer. Sharing is safe
    /// because each request carries a unique token (`next_token`) and coap-rs
    /// correlates responses by token. A failed or timed-out request evicts its
    /// client (see `send`): dropping the last `Arc` closes the socket and ends
    /// the receive task (which holds only a `Weak`), so the next attempt
    /// re-resolves `dest` (handling a peer that moved) from clean coap-rs state.
    pool: Mutex<HashMap<String, Arc<UdpCoAPClient>>>,
    /// Monotonic source of unique per-request CoAP tokens. coap-rs keys its
    /// response-correlation map by token; the empty default token would alias
    /// across concurrent requests sharing a pooled client.
    token_counter: AtomicU32,
}

/// The whole-exchange timeout of a Q-Block client under `qblock`: twice its
/// recovery linger, floored at `REQUEST_TIMEOUT`.
pub(super) fn qblock_request_timeout(qblock: &coap::qblock::QBlockConfig) -> Duration {
    crate::REQUEST_TIMEOUT.max(qblock.recovery_linger().saturating_mul(2))
}

impl CoapWireClient {
    pub fn new() -> Self {
        Self {
            block1_size: None,
            qblock: None,
            request_timeout: crate::REQUEST_TIMEOUT,
            max_body_bytes: MAX_WIRE_BODY_BYTES,
            pool: Mutex::new(HashMap::new()),
            token_counter: AtomicU32::new(random_token_seed()),
        }
    }

    /// Build a client with a specific Block1 (request) chunk size. `None` keeps
    /// coap-rs's 1024 B default.
    pub fn with_block1_size(block1_size: Option<usize>) -> Self {
        Self {
            block1_size,
            ..Self::new()
        }
    }

    /// Build a Q-Block (RFC 9177) NON-mode client. `block1_size` caps the
    /// per-burst block payload (also the Q-Block block size); `None` keeps
    /// coap-rs's 1024 B default.
    ///
    /// `request_timeout` is grown to cover the Q-Block recovery window so a long
    /// tuning can't be killed mid-recovery by the outer timeout: coap-rs drives
    /// request-send recovery for `linger = non_receive_timeout *
    /// (non_max_retransmit + 2)` after the burst, and the response-receive side
    /// recovers within a comparable window, so the whole exchange's recovery is
    /// bounded by ~2× linger. We floor at `REQUEST_TIMEOUT`, so the default tuning
    /// (linger 24 s → 48 s < 60 s) is unchanged; only larger tunings scale it up.
    pub fn with_qblock(block1_size: Option<usize>, qblock: coap::qblock::QBlockConfig) -> Self {
        Self {
            block1_size,
            request_timeout: qblock_request_timeout(&qblock),
            qblock: Some(qblock),
            ..Self::new()
        }
    }

    /// The pooled client for `dest`, creating (resolving + binding) one on first
    /// use. The pool lock is never held across the `await` on construction, so
    /// concurrent first-sends to different peers don't serialise; a race on the
    /// same `dest` simply discards the loser's freshly-built client.
    async fn client_for(&self, dest: &str) -> Result<Arc<UdpCoAPClient>, WireError> {
        if let Some(client) = self.pool.lock().await.get(dest).cloned() {
            return Ok(client);
        }
        let mut client = UdpCoAPClient::new(dest)
            .await
            .map_err(|e| WireError::Transport(format!("coap dial {dest}: {e}")))?;
        if let Some(size) = self.block1_size {
            client.set_block1_size(size);
        }
        if let Some(cfg) = &self.qblock {
            client.set_qblock_config(cfg.clone());
            // Bound Q-Block2 response reassembly at the framing layer. Without
            // this coap-rs builds the receiver with `usize::MAX`, so the
            // post-reassembly cap in `send` only fires *after* the whole body is
            // buffered — an OOM surface (fatal on mobile) from a hostile peer's
            // response. Setting it makes coap-rs abort on the first block that
            // would exceed the cap, before it allocates. Safe for the request
            // side: `send_qblock` sizes Q-Block1 from the static `block1_size`,
            // not from `max_total_message_size` (only the CON `send` path derives
            // its block size from the MTU), so request blocking is unaffected.
            client.set_max_total_message_size(Some(self.max_body_bytes));
        }
        let client = Arc::new(client);
        Ok(self
            .pool
            .lock()
            .await
            .entry(dest.to_owned())
            .or_insert(client)
            .clone())
    }

    /// Drop the pooled client for `dest` so the next send rebuilds it.
    async fn evict(&self, dest: &str) {
        self.pool.lock().await.remove(dest);
    }

    /// A unique non-empty CoAP token, so concurrent requests sharing a pooled
    /// client don't alias in coap-rs's token-keyed response map.
    fn next_token(&self) -> Vec<u8> {
        self.token_counter
            .fetch_add(1, Ordering::Relaxed)
            .to_be_bytes()
            .to_vec()
    }

    #[cfg(test)]
    fn for_test(block1_size: Option<usize>, request_timeout: Duration) -> Self {
        Self {
            request_timeout,
            ..Self::with_block1_size(block1_size)
        }
    }

    #[cfg(test)]
    fn with_request_timeout(request_timeout: Duration) -> Self {
        Self {
            request_timeout,
            ..Self::new()
        }
    }

    #[cfg(test)]
    fn with_max_body_bytes(max_body_bytes: usize) -> Self {
        Self {
            max_body_bytes,
            ..Self::new()
        }
    }

    #[cfg(test)]
    fn with_qblock_and_max_body_bytes(
        block1_size: Option<usize>,
        qblock: coap::qblock::QBlockConfig,
        max_body_bytes: usize,
    ) -> Self {
        Self {
            max_body_bytes,
            ..Self::with_qblock(block1_size, qblock)
        }
    }

    // A Q-Block client with an explicit `request_timeout`, overriding the value
    // `with_qblock` derives from the tuning — so a black-hole test need not wait
    // the 60 s floor.
    #[cfg(test)]
    fn with_qblock_and_request_timeout(
        qblock: coap::qblock::QBlockConfig,
        request_timeout: Duration,
    ) -> Self {
        Self {
            request_timeout,
            ..Self::with_qblock(None, qblock)
        }
    }
}

impl Default for CoapWireClient {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl WireClient for CoapWireClient {
    async fn send(&self, req: WireRequest) -> Result<WireResponse, WireError> {
        // A zero Block1 size is a misconfiguration: coap-rs chunks the request
        // body with `payload.chunks(block1_size)`, and `chunks(0)` panics. Reject
        // it as a transport error rather than letting it crash the egress task.
        if self.block1_size == Some(0) {
            return Err(WireError::Transport(
                "coap block1_size must be non-zero".to_owned(),
            ));
        }
        let dest = req.dest.clone();
        let client = self.client_for(&dest).await?;
        let mut coap_req = message::build_request(&req);
        coap_req.message.set_token(self.next_token());
        // Drive the actual exchange through the transport-agnostic helper shared
        // with the link datagram client (see `datagram`); the only UDP-specific
        // part is `client_for` (pooling + `UdpCoAPClient::new`) above.
        let result = exchange(
            &client,
            coap_req,
            &dest,
            self.qblock.is_some(),
            None,
            self.max_body_bytes,
            self.request_timeout,
        )
        .await;
        // On any failure (incl. timeout) drop the pooled client: it closes the
        // socket, ends the receive task, frees any state an abandoned exchange
        // left in the token map, and forces the next send to re-resolve `dest`.
        if result.is_err() {
            self.evict(&dest).await;
        }
        result
    }
}

/// Transport-agnostic CoAP request/response exchange, shared by the UDP client
/// (`CoapWireClient`) and the link datagram client (`datagram::LinkCoapWireClient`).
/// The ONLY transport-specific concern either path adds is how the
/// `CoAPClient<T>` is built/pooled; the security-relevant logic — token tagging,
/// CON-vs-Q-Block send selection, the untrusted-side response body cap, the
/// whole-exchange timeout that bounds a slow/black-hole peer — lives here once.
///
/// `coap_req` is the built request, tagged with its token. `qblock` selects
/// `send_qblock` (RFC 9177 NON-mode) over `send` (CON); it mirrors
/// `CoapWireClient::qblock.is_some()`. `shared` makes it a Q-Block exchange whose
/// first transmission another sender makes. The caller is responsible for any
/// post-failure cleanup (e.g. the UDP pool eviction) since that *is* transport
/// specific.
async fn exchange<T: ClientTransport + 'static>(
    client: &CoAPClient<T>,
    coap_req: CoapRequest<SocketAddr>,
    dest: &str,
    qblock: bool,
    shared: Option<SharedExchange>,
    max_body_bytes: usize,
    request_timeout: Duration,
) -> Result<WireResponse, WireError> {
    let do_exchange = async {
        let resp = if qblock {
            let (burst, deadline_extra) = shared.map_or((None, Duration::ZERO), |s| {
                (Some(s.burst), s.deadline_extra)
            });
            client
                .send_qblock_with(coap_req, burst, deadline_extra)
                .await
                .map_err(|e| WireError::Transport(format!("coap send_qblock: {e}")))?
        } else {
            client
                .send(coap_req)
                .await
                .map_err(|e| WireError::Transport(format!("coap send: {e}")))?
        };
        // Bound the peer's (post-reassembly) response before re-transcoding it —
        // the untrusted-side OOM guard, symmetric with the ingress cap.
        if resp.message.payload.len() > max_body_bytes {
            return Err(WireError::Transport(format!(
                "peer response body exceeds {max_body_bytes}-byte cap"
            )));
        }
        Ok(message::parse_response(&resp))
    };
    // Total ceiling on the whole exchange, so a slow/black-hole peer can't pin
    // this task past `request_timeout` (the per-block coap-rs retries do not
    // bound a multi-block transfer).
    match tokio::time::timeout(request_timeout, do_exchange).await {
        Ok(inner) => inner,
        Err(_) => Err(WireError::Transport(format!(
            "coap request to {dest} exceeded {request_timeout:?}"
        ))),
    }
}

/// An [`exchange`] whose first transmission is shared with other exchanges.
struct SharedExchange {
    burst: coap::qblock::SharedFirstBurst,
    /// How long the peer may delay its response, on top of the head timeout.
    deadline_extra: Duration,
}

use std::net::SocketAddr;
use std::sync::Arc;

use coap::Server;
use coap_lite::{BlockHandlerConfig, CoapRequest};
use tokio_util::sync::CancellationToken;

use crate::transport::{WireHandler, WireServer};

/// Ingress wire server over CoAP/UDP. Binds the public federation UDP port and
/// dispatches each inbound request to the `WireHandler`. coap-rs reassembles
/// blockwise requests and segments large responses internally.
pub struct CoapWireServer {
    bind: SocketAddr,
    /// Total framed-message budget (`BlockHandlerConfig.max_total_message_size`).
    /// `None` uses coap-rs's ~1152 B default. Bounds both the largest accepted
    /// inbound request datagram and the outbound Block2 fragment size (see the
    /// `WireKind::Coap` docs for the coupling with the client's `block1_size`).
    max_message_size: Option<usize>,
    /// Cap on the assembled inbound request body handed to the handler (the
    /// network-exposed OOM guard — see the module OOM note). Distinct from
    /// `max_message_size`, which bounds per-block framing, not the running total.
    max_body_bytes: usize,
    /// When `Some`, `serve` enables RFC 9177 Q-Block NON-mode on the listener via
    /// `set_qblock_config`; when `None`, the CON path.
    qblock: Option<coap::qblock::QBlockConfig>,
}

impl CoapWireServer {
    pub fn new(bind: SocketAddr) -> Self {
        Self {
            bind,
            max_message_size: None,
            max_body_bytes: MAX_WIRE_BODY_BYTES,
            qblock: None,
        }
    }

    /// Build a server with a specific per-message size budget. `None` keeps
    /// coap-rs's ~1152 B default.
    pub fn with_max_message_size(bind: SocketAddr, max_message_size: Option<usize>) -> Self {
        Self {
            max_message_size,
            ..Self::new(bind)
        }
    }

    /// Build a Q-Block (RFC 9177) NON-mode server. Uses coap-rs's default
    /// per-message size (no `max_message_size` budget in v1; Block2 follows the
    /// szx default — see the spec's Block2 follow-up).
    pub fn with_qblock(bind: SocketAddr, qblock: coap::qblock::QBlockConfig) -> Self {
        Self {
            qblock: Some(qblock),
            ..Self::new(bind)
        }
    }

    #[cfg(test)]
    fn with_max_body_bytes(bind: SocketAddr, max_body_bytes: usize) -> Self {
        Self {
            max_body_bytes,
            ..Self::new(bind)
        }
    }
}

/// Adapter so `coap::Server` can call into our `WireHandler`.
struct CoapDispatch {
    handler: Arc<dyn WireHandler>,
    max_body_bytes: usize,
    /// Set only on the authenticated datagram ingress (the embedded build). When
    /// present, every inbound request's claimed `X-Matrix origin` is bound to the
    /// link-authenticated source node before the handler runs — a peer may assert
    /// only its own origin (see [`datagram::Hub::origin_binding_violation`]). The
    /// UDP/HTTP transports run on a trusted LAN with no peer authentication, so
    /// they leave this `None` and keep `federation::auth`'s existing behaviour.
    node_binding: Option<Arc<datagram::Hub>>,
    /// The medium's wire codec ([`datagram::LinkCodec`]), ingress half:
    /// `decode_request` after parse and BEFORE the origin binding (so the gate
    /// compares canonical names), `encode_response` before the response is
    /// written (pre-Block2). Link ingress only; `None` on the UDP transport.
    codec: Option<Arc<dyn datagram::LinkCodec>>,
}

impl CoapDispatch {
    async fn handle(
        &self,
        mut request: Box<CoapRequest<SocketAddr>>,
    ) -> Box<CoapRequest<SocketAddr>> {
        // `from_packet` populates `response` for any valid request; if it is
        // absent (malformed / non-confirmable inbound) we must NOT run the
        // handler — doing so would forward a side-effecting request upstream
        // whose reply is then discarded. Let coap-rs answer with its default.
        if request.response.is_none() {
            return request;
        }
        // Refuse an over-cap assembled body with 413 before it reaches the
        // handler/transcode — the network-exposed OOM guard, mirroring the HTTP
        // ingress. (coap-lite has already reassembled it; this still bounds the
        // downstream transcode + homeserver handler — see the module OOM note.)
        let wire_resp = if request.message.payload.len() > self.max_body_bytes {
            status_only(413)
        } else {
            self.dispatch(&request).await
        };
        // A shared request also reaches nodes outside the room, and the upstream
        // answers them 404: they stay silent.
        if wire_resp.status == 404 && coap::qblock::group_size(&request.message).is_some() {
            request.response = None;
            return request;
        }
        // Medium codec, ingress half: transform the response BEFORE it is
        // written (and Block2-segmented). A response our own codec can't
        // encode is a bug surfaced as a 500, never a corrupt wire message.
        let wire_resp = match &self.codec {
            Some(codec) => {
                let mut resp = wire_resp;
                match codec.encode_response(&mut resp) {
                    Ok(()) => resp,
                    Err(e) => {
                        tracing::warn!(error = %e, "link codec encode_response failed");
                        status_only(500)
                    }
                }
            }
            None => wire_resp,
        };
        if let Some(ref mut response) = request.response {
            message::write_response(response, &wire_resp);
        }
        request
    }

    /// Parse → decode (medium codec) → origin-binding gate → handler.
    async fn dispatch(&self, request: &CoapRequest<SocketAddr>) -> WireResponse {
        let mut wire_req = message::parse_request(request);
        // Medium codec, ingress half: undo the peer's `encode_request`. Runs
        // BEFORE the origin binding so the gate compares canonical names. A
        // request that doesn't decode is malformed — 400, upgrade-together
        // mesh, no fallback.
        if let Some(codec) = &self.codec
            && let Err(e) = codec.decode_request(&mut wire_req)
        {
            tracing::warn!(error = %e, "link codec decode_request failed");
            return status_only(400);
        }
        // Authenticated datagram ingress: a peer may assert only its own
        // origin. Reject (401) before the handler runs if the claimed
        // `X-Matrix origin` is not the link-authenticated source node.
        if self
            .node_binding
            .as_ref()
            .is_some_and(|hub| hub.origin_binding_violation(request.source, &wire_req.headers))
        {
            return status_only(401);
        }
        self.handler.handle(wire_req).await
    }
}

/// A bodyless, headerless `WireResponse` carrying only `status`.
fn status_only(status: u16) -> WireResponse {
    WireResponse {
        status,
        headers: vec![],
        body: vec![],
        ..Default::default()
    }
}

#[async_trait]
impl WireServer for CoapWireServer {
    async fn serve(
        self,
        handler: Arc<dyn WireHandler>,
        shutdown: CancellationToken,
    ) -> Result<(), WireError> {
        // TODO: bound the RFC 7959 (CON) reassembly mid-transfer; only the
        // assembled body is capped (see the module OOM note).
        let mut server = match self.max_message_size {
            Some(max_total_message_size) => Server::new_udp_with_config(
                self.bind,
                BlockHandlerConfig {
                    max_total_message_size,
                    ..Default::default()
                },
            ),
            None => Server::new_udp(self.bind),
        }
        .map_err(|e| WireError::Serve(format!("bind {}: {e}", self.bind)))?;
        if let Some(cfg) = self.qblock.clone() {
            server.set_qblock_config(cfg);
            // Bound the network-exposed Q-Block1 reassembly. Aligning the
            // per-transfer cap with our assembled-body contract makes coap-rs
            // abort reassembly at the same threshold the 413 guard enforces (the
            // ingress analogue of the egress response cap), instead of coap-rs's
            // hardcoded 16 MiB default; capping concurrent transfers stops a peer
            // opening many Request-Tags from exhausting memory.
            // TODO: validate the final (More-unset) block: it is bounded only
            // by `max_body_len`, so one forged datagram can end a reassembly
            // short; Size1/Size2 is never checked against the assembled length.
            server.set_qblock_max_body_len(self.max_body_bytes);
            server.set_qblock_max_transfers(MAX_QBLOCK_INFLIGHT_TRANSFERS);
        }
        let dispatch = Arc::new(CoapDispatch {
            handler,
            max_body_bytes: self.max_body_bytes,
            // UDP runs on a trusted LAN with no peer authentication — no binding
            // and no medium codec (both seams are link-only).
            node_binding: None,
            codec: None,
        });

        // `coap::Server::run` has no native shutdown, so race it against the
        // token: when shutdown fires the run future is dropped. Our `coap` fork
        // aborts the listener task(s) on that drop (the `AbortOnDrop` guard in
        // `Server::run`), which closes the UDP socket — so the public federation
        // port is released promptly rather than leaked until process exit.
        // (coap-rs blanket-impls RequestHandler for closures returning a
        // boxed-request future.)
        tokio::select! {
            r = server.run(move |request| {
                let dispatch = dispatch.clone();
                async move { dispatch.handle(request).await }
            }) => r.map_err(|e| WireError::Serve(format!("coap serve: {e}"))),
            _ = shutdown.cancelled() => Ok(()),
        }
    }
}

/// Waits until a server has bound the UDP `addr`, after which datagrams sent to
/// it queue rather than bounce. Probes by binding `addr` itself, so the probe
/// must not race the server's bind: callers run on the current-thread runtime,
/// where the server task cannot run between the probe's bind and drop.
#[cfg(test)]
pub(crate) async fn wait_until_bound(addr: std::net::SocketAddr) {
    debug_assert_eq!(
        tokio::runtime::Handle::current().runtime_flavor(),
        tokio::runtime::RuntimeFlavor::CurrentThread,
    );
    let bound = async {
        loop {
            match std::net::UdpSocket::bind(addr) {
                Err(e) if e.kind() == std::io::ErrorKind::AddrInUse => return,
                Err(e) => panic!("probe bind {addr}: {e}"),
                Ok(_) => {}
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(5), bound)
        .await
        .unwrap_or_else(|_| panic!("nothing bound {addr} within 5s"));
}

/// Test handler that echoes the body, and the decoded path as a forwardable
/// header.
#[cfg(test)]
struct EchoHandler;

#[cfg(test)]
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

/// Test handler that echoes the body verbatim.
#[cfg(test)]
struct BodyEcho;

#[cfg(test)]
#[async_trait]
impl WireHandler for BodyEcho {
    async fn handle(&self, req: WireRequest) -> WireResponse {
        WireResponse {
            status: 200,
            headers: vec![],
            body: req.body,
            ..Default::default()
        }
    }
}

#[cfg(test)]
mod smoke_tests;

#[cfg(test)]
mod client_tests;

#[cfg(test)]
mod server_tests;

#[cfg(test)]
mod blockwise_tests;

#[cfg(test)]
mod cap_tests;

#[cfg(test)]
mod dispatch_tests;

#[cfg(test)]
mod concurrency_tests;

#[cfg(test)]
mod loss_tests;

#[cfg(test)]
mod qblock_client_tests;

#[cfg(test)]
mod qblock_server_tests;

#[cfg(test)]
mod feature_gate_tests;

#[cfg(test)]
mod qblock_concurrency_tests;
