//! In-process datagram-backed CoAP wire path, a sibling of the UDP path in the
//! parent module. For the embedded/Android target the OS UDP socket is replaced
//! by an injected transport keyed by an opaque, medium-defined **link address**
//! (a byte string — no socket, no IP, no ports). Concrete links live out of
//! tree; this module defines the [`DatagramLink`] seam they implement.
//!
//! ## Why a Hub
//!
//! UDP gave us a free separation that we now have to recreate. With UDP, our
//! egress client and our ingress server each bind their *own* socket (own port),
//! so responses to our outbound requests and inbound requests to our server
//! arrive on physically distinct queues. A [`DatagramLink`] has a *single*
//! inbound queue per process (one link endpoint) carrying BOTH. The [`Hub`] runs
//! one drain task over `link.recv()` and classifies each datagram by its CoAP
//! header code:
//!
//! - a `Request(_)` code → an inbound request → the server side (the listener).
//! - any other valid code → a response → the per-node client inbox.
//! - a hard parse failure → dropped (see [`classify`]).
//!
//! ## Why a synthetic SocketAddr
//!
//! coap-rs is structured around `SocketAddr`: it keys per-peer blockwise / Q-Block
//! reassembly state by `Responder::address()`, and `ClientTransport::recv`
//! returns an informational `Option<SocketAddr>`. We have no real address, so the
//! [`Hub`] hands each link address a UNIQUE synthetic `SocketAddr` PURELY as that
//! in-process key ([`Hub::addr_for`]). It is never bound and never put on a wire;
//! the real routing is the link address carried alongside.
//!
//! The mapping is a lossless **bijection** (a monotonic counter), not a hash of
//! the address bytes — because the *exact* source address must be recoverable
//! from `request.source` ([`Hub::node_for`]) for the origin↔source binding below.
//! A lossy projection would let a peer grind an address whose projection collides
//! a victim's and be resolved as the victim.
//!
//! ## Why an origin↔source binding
//!
//! A peer's link address IS its federation `server_name` as the egress resolver
//! renders it (UTF-8 bytes, verbatim; the medium defines the naming). The link
//! tags each inbound datagram with its source address, so a peer may assert only
//! its own origin: [`Hub::origin_binding_violation`] rejects a request whose
//! claimed `X-Matrix origin` bytes ≠ the tagged source address (impersonation).
//! The gate runs on every link ingress; it is only as strong as the medium's
//! source tagging, which [`LinkProfile::authenticates_connections`] declares.
//! On an unauthenticated medium, origin trust rests on event signatures or the
//! app's `trusted_network` posture instead.

use std::collections::HashMap;
use std::net::{Ipv6Addr, SocketAddr, SocketAddrV6};
use std::sync::Arc;
use std::sync::PoisonError;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use coap::Server;
use coap::client::CoAPClient;
use coap::qblock::QBlockConfigSource;
use coap::server::{Listener, Responder, TransportRequestSender};
use coap_lite::{BlockHandlerConfig, CoapRequest, MessageClass, Packet};
use tokio::sync::{Mutex, mpsc};
use tokio_util::sync::CancellationToken;

use crate::transport::{
    MAX_WIRE_BODY_BYTES, WireClient, WireError, WireHandler, WireRequest, WireResponse, WireServer,
};

use super::group::Gathers;
use super::{
    CoapDispatch, MAX_QBLOCK_INFLIGHT_TRANSFERS, SharedExchange, exchange, message,
    random_token_seed,
};

/// A peer's link-layer address: its federation `server_name` as the egress
/// resolver renders it, UTF-8 bytes, verbatim. Opaque to this crate — the
/// medium defines what the bytes mean and any length is legal. Comparisons are
/// exact bytes, so a `server_name` must be canonical (lowercase hex media
/// produce lowercase).
pub type LinkAddr = Vec<u8>;

/// A datagram tagged with the link address it came from / is bound for.
type NodeDatagram = (LinkAddr, Vec<u8>);

/// Wire-level facts a medium declares about its link, consumed to derive CoAP
/// framing (fragment sizing from `max_datagram`). Deliberately facts, not
/// knob settings — the medium knows its MTU but not CoAP option budgets, so
/// the translation lives with the consumer and mediums stay decoupled from
/// the wire stack.
///
/// The medium's key-resolution capability rides the link factory's result
/// instead (`FederationLink.key_resolver` in neutrino-main): it is a trait
/// object this transport crate has no business knowing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LinkProfile {
    /// Largest datagram the link carries in one `send` (the usable MTU after
    /// link-layer overhead). Values above coap-lite's `Packet::MAX_SIZE`
    /// (1280 B in this build) buy nothing: a serialized CoAP message is
    /// capped there regardless.
    pub max_datagram: usize,
    /// "Trust the hop": whether the transport authenticates the source
    /// addresses `recv` tags datagrams with. When `true`, the ingress
    /// origin↔source binding and any origin-addressed request handling are
    /// meaningful; an unauthenticated link (e.g. a plain-UDP LAN medium or a
    /// future anonymous store-and-forward relay) declares `false` and relies
    /// on message signatures — or the app's trusted-network posture — for
    /// origin trust instead. Independent of the app's `trusted_network`
    /// config — all four combinations are valid deployments.
    pub authenticates_connections: bool,
    /// Set by a medium that meters its sends, `None` by one that transmits
    /// immediately (LAN, QUIC). See [`LinkPacing`] — the Q-Block timing is
    /// derived from it, because timers sized for an unmetered link read a
    /// metered one's deliberate waiting as loss.
    pub pacing: Option<LinkPacing>,
}

/// What a medium that meters its sends declares about the wait it imposes.
///
/// A metered link is not simply a slow one: it *withholds* datagrams that it
/// could physically send, so a peer's silence carries no information until
/// longer than this has passed. Every timer above has to be sized against
/// these two numbers or it fires on traffic that is still perfectly in
/// flight.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LinkPacing {
    /// Minimum gap between two datagrams entering the medium — its service
    /// time, and so the unit everything else here is naturally expressed in.
    pub datagram_interval: Duration,
    /// Upper bound on how long an accepted datagram waits for its turn.
    /// Past it the medium drops the datagram rather than sending it late,
    /// which is what makes this a bound rather than an average: a peer can
    /// attribute any longer silence to loss instead of to queueing.
    pub max_queueing_delay: Duration,
}

impl Default for LinkProfile {
    /// A full `Packet::MAX_SIZE` datagram budget on an authenticated,
    /// unmetered hop. Mediums that differ override [`DatagramLink::profile`].
    fn default() -> Self {
        Self {
            max_datagram: coap_lite::Packet::MAX_SIZE,
            authenticates_connections: true,
            pacing: None,
        }
    }
}

/// A [`LinkCodec`] hook failed. Decode failures are treated as malformed
/// input, never negotiated around: the whole mesh runs one stack and upgrades
/// together, so a peer whose bytes don't decode is broken, not older.
#[derive(Debug, thiserror::Error)]
#[error("link codec: {0}")]
pub struct CodecError(pub String);

/// Medium-owned wire codec: rewrite the federation request/response — the
/// path, headers (incl. the X-Matrix credential value) and the CBOR body —
/// on its way over a [`DatagramLink`]. This is how medium-specific
/// compression (e.g. server-name→index packing over the medium's discovery
/// registry, or path-id elision) lives in the medium crate instead of here.
///
/// Hooks run on the **assembled** message: `encode_request` before the CoAP
/// message is built (so transformed values feed the per-block options and the
/// pre-segmentation payload), `decode_request` after reassembly+parse and
/// **before** the origin↔source binding gate (so the gate compares canonical
/// names), and the response pair mirrors that around Block2. A datagram-level
/// hook could not do this — a block carries only a fragment of the body.
///
/// Contract: each `decode_*` must be the exact inverse of the peer's
/// `encode_*`; `WireRequest::dest` is off-limits (it feeds the egress
/// resolver, never the wire); both ends of a mesh run the same codec.
/// Failure mapping: `encode_request`/`decode_response` → transport error
/// (the federation outbox retries); `decode_request` → 400 before the
/// handler; `encode_response` → 500.
///
/// A codec that maps distinct paths onto one must not run over
/// [`WireKind::Coap`](crate::WireKind::Coap): its RFC 7959 reassembly
/// (coap-lite's `BlockHandler`) buckets by (method, path, source), so
/// concurrent same-route multi-block requests from one peer would share a
/// bucket. Q-Block reassembly keys on Request-Tag and is unaffected.
///
/// All hooks default to no-ops so a codec overrides only the directions it
/// transforms.
pub trait LinkCodec: Send + Sync {
    fn encode_request(&self, req: &mut WireRequest) -> Result<(), CodecError> {
        let _ = req;
        Ok(())
    }
    fn decode_request(&self, req: &mut WireRequest) -> Result<(), CodecError> {
        let _ = req;
        Ok(())
    }
    fn encode_response(&self, resp: &mut WireResponse) -> Result<(), CodecError> {
        let _ = resp;
        Ok(())
    }
    fn decode_response(&self, resp: &mut WireResponse) -> Result<(), CodecError> {
        let _ = resp;
        Ok(())
    }
}

/// The transport seam. The embedded composition injects an implementation
/// keyed by an opaque [`LinkAddr`]; lb never names the concrete transport or
/// interprets the address bytes. A single instance multiplexes BOTH directions
/// (see the module-level Hub note).
///
/// Implementors MUST tag each `recv` datagram with the source peer's link
/// address — exactly the bytes the egress resolver yields for that peer's
/// `server_name` — authenticated as strongly as the medium can
/// ([`LinkProfile::authenticates_connections`] declares how strongly). The
/// ingress builds its origin↔source impersonation gate on that tag (see
/// `LinkContext` in neutrino-main for the full contract).
#[async_trait]
pub trait DatagramLink: Send + Sync {
    /// Best-effort send of one datagram to the peer addressed by `dst`. A
    /// CoAP-level CON/Q-Block exchange tolerates loss, so "best effort" is the
    /// right contract: coap-rs drives retransmit/recovery on top.
    async fn send(&self, dst: &[u8], datagram: &[u8]) -> std::io::Result<()>;
    /// Next inbound `(source link address, datagram)`, or `None` once the link
    /// is closed (which ends the [`Hub`] drain task).
    async fn recv(&self) -> Option<(LinkAddr, Vec<u8>)>;
    /// The wire-level link facts CoAP framing is derived from — see
    /// [`LinkProfile`]. Defaults to [`LinkProfile::default`]. Decorators MUST
    /// delegate to the wrapped link, or they mask its declared facts.
    ///
    /// `pacing` may change while the link runs: it is re-read as each Q-Block
    /// transfer starts. The other facts are read once, at startup.
    fn profile(&self) -> LinkProfile {
        LinkProfile::default()
    }
    /// The medium's wire codec, if it declares one — see [`LinkCodec`].
    /// Defaults to `None` (no transformation) so existing implementations are
    /// unaffected. Decorators MUST delegate, or they strip the medium's codec.
    fn codec(&self) -> Option<Arc<dyn LinkCodec>> {
        None
    }
    /// The address whose one `send` also reaches `dst`, if any. The peer answers
    /// from its own address, as for a unicast request. Defaults to `None`.
    /// Decorators MUST delegate, or they hide the medium's group address.
    fn group_addr(&self, _dst: &[u8]) -> Option<LinkAddr> {
        None
    }
}

/// Mux/demux over one [`DatagramLink`]. Owns the link, runs one background drain
/// task that classifies every inbound datagram, and hands out per-peer client
/// inboxes (for [`LinkClientTransport`]) plus the single requests receiver (for
/// [`LinkCoapListener`]).
pub struct Hub {
    link: Arc<dyn DatagramLink>,
    /// Per-peer client inbox senders. A response datagram from peer `n` is pushed
    /// onto `clients[n]`; the matching `LinkClientTransport::recv` drains it.
    /// A `std::sync::Mutex` (never held across an await — every critical section
    /// is one map op), so the inbox can be installed *synchronously* while the
    /// egress pool slot is claimed, keeping the pooled client and its inbox in
    /// lockstep (see [`LinkCoapWireClient::client_for`]).
    clients: std::sync::Mutex<HashMap<LinkAddr, mpsc::UnboundedSender<Vec<u8>>>>,
    /// The server-side request feed. The drain task pushes inbound *requests*
    /// here; the listener takes the receiver exactly once via [`Hub::take_requests`].
    requests_tx: mpsc::UnboundedSender<NodeDatagram>,
    requests_rx: Mutex<Option<mpsc::UnboundedReceiver<NodeDatagram>>>,
    /// Lossless link-address ↔ synthetic-`SocketAddr` bijection (see the module
    /// note). A `std::sync::Mutex` (every critical section is one or two map ops,
    /// never held across an await).
    addrs: std::sync::Mutex<AddrRegistry>,
}

/// The link-address ↔ synthetic-`SocketAddr` bijection. A monotonic counter mints
/// a fresh address per peer, so distinct peers never alias and the exact link
/// address is recoverable from any address it minted — the soundness requirement
/// for the origin↔source binding.
#[derive(Default)]
struct AddrRegistry {
    next: u128,
    node_to_addr: HashMap<LinkAddr, SocketAddr>,
    addr_to_node: HashMap<SocketAddr, LinkAddr>,
}

impl Hub {
    /// Build a hub over `link` and spawn its single drain task. Held behind an
    /// `Arc` because the drain task, every client transport, and every responder
    /// share it.
    pub fn new(link: Arc<dyn DatagramLink>) -> Arc<Self> {
        let (requests_tx, requests_rx) = mpsc::unbounded_channel();
        let hub = Arc::new(Self {
            link,
            clients: std::sync::Mutex::new(HashMap::new()),
            requests_tx,
            requests_rx: Mutex::new(Some(requests_rx)),
            addrs: std::sync::Mutex::new(AddrRegistry::default()),
        });
        tokio::spawn(drain_loop(hub.clone()));
        hub
    }

    /// The underlying link, so client transports can `send` and responders can
    /// reply over the same endpoint.
    pub fn link(&self) -> Arc<dyn DatagramLink> {
        self.link.clone()
    }

    /// Install the inbox sender for `node`, replacing any prior one. Called by the
    /// egress pool's *winner* (under its pool lock) so the registered inbox and the
    /// pooled `CoAPClient` are always the same transport — a concurrent first-send
    /// to the same node can't leave the pool pointing at one transport while the
    /// drain task routes responses to another's (discarded) inbox.
    fn install_client(&self, node: LinkAddr, tx: mpsc::UnboundedSender<Vec<u8>>) {
        self.clients
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(node, tx);
    }

    /// Take the server-side requests receiver. Returns `None` if already taken —
    /// one hub drives at most one ingress listener.
    async fn take_requests(&self) -> Option<mpsc::UnboundedReceiver<NodeDatagram>> {
        self.requests_rx.lock().await.take()
    }

    /// Route one classified response datagram to its per-node client inbox.
    /// Drops (debug-logged) when no inbox is registered for `node` — e.g. a late
    /// response after the exchange's transport was dropped.
    fn deliver_response(&self, node: &[u8], bytes: Vec<u8>) {
        let tx = self
            .clients
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(node)
            .cloned();
        match tx {
            Some(tx) => {
                if tx.send(bytes).is_err() {
                    tracing::debug!("datagram: client inbox closed, dropping response");
                }
            }
            None => tracing::debug!("datagram: no client inbox for node, dropping response"),
        }
    }

    /// The stable synthetic `SocketAddr` for `node`, minting one on first use.
    /// Purely an in-process coap-rs key — never bound, never on a wire. Distinct
    /// nodes get distinct addresses (a monotonic counter), so the mapping is a
    /// bijection and [`Hub::node_for`] recovers the exact node.
    fn addr_for(&self, node: &[u8]) -> SocketAddr {
        let mut reg = self.addrs.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(addr) = reg.node_to_addr.get(node) {
            return *addr;
        }
        let id = reg.next;
        reg.next = reg.next.wrapping_add(1);
        let addr = SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::from(id), 0, 0, 0));
        reg.node_to_addr.insert(node.to_vec(), addr);
        reg.addr_to_node.insert(addr, node.to_vec());
        addr
    }

    /// The medium's wire codec ([`DatagramLink::codec`]), surfaced for the
    /// client/server built over this hub.
    pub(super) fn codec(&self) -> Option<Arc<dyn LinkCodec>> {
        self.link.codec()
    }

    /// Recover the exact link address a synthetic `SocketAddr` was minted for, or
    /// `None` if it was not minted by this hub.
    fn node_for(&self, addr: SocketAddr) -> Option<LinkAddr> {
        self.addrs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .addr_to_node
            .get(&addr)
            .cloned()
    }

    /// SECURITY — the trust-boundary binding `federation::auth` defers to. The
    /// link tags each datagram with its source's link address, and a peer's
    /// address IS its federation `server_name` as the resolver renders it, so a
    /// peer may assert only its OWN origin. Returns `true` if the request MUST
    /// be rejected: a forwarded `X-Matrix origin` whose bytes ≠ the source's
    /// link address (impersonation), or an unrecognised source. The comparison
    /// is exact bytes — a `server_name` is canonical (hex media produce
    /// lowercase), so no case-folding happens here. A request with no
    /// `authorization` header claims no server identity, so it is left for the
    /// upstream's own auth gate (a 401 on protected routes) rather than
    /// over-rejected here (e.g. an unauthenticated `/version`).
    pub(super) fn origin_binding_violation(
        &self,
        source: Option<SocketAddr>,
        headers: &[(String, Vec<u8>)],
    ) -> bool {
        let Some(value) = crate::headers::authorization(headers) else {
            return false; // no claimed origin — defer to the upstream auth gate
        };
        // A server identity is now being asserted; it MUST match the source's
        // link address. An unknown source or unparseable origin is a hard reject.
        let Some(node) = source.and_then(|addr| self.node_for(addr)) else {
            return true;
        };
        match std::str::from_utf8(value)
            .ok()
            .and_then(crate::headers::xmatrix_origin)
        {
            Some(origin) => origin.as_bytes() != node.as_slice(),
            None => true,
        }
    }
}

/// The single drain task: pull each inbound datagram off the link, classify it,
/// and route it. Ends when `link.recv()` returns `None` (link closed).
async fn drain_loop(hub: Arc<Hub>) {
    while let Some((node, bytes)) = hub.link.recv().await {
        match classify(&bytes) {
            Class::Request => {
                // Listener may not exist yet / may be gone; best-effort enqueue.
                if hub.requests_tx.send((node, bytes)).is_err() {
                    tracing::debug!("datagram: requests channel closed, dropping request");
                }
            }
            Class::Response => hub.deliver_response(&node, bytes),
            Class::Drop => tracing::debug!("datagram: undecodable datagram, dropping"),
        }
    }
}

/// Classification of an inbound datagram by its CoAP header code.
enum Class {
    /// A CoAP request → the server/listener side.
    Request,
    /// A response/empty/reserved code → a client inbox.
    Response,
    /// Undecodable (hard parse failure) → drop.
    Drop,
}

/// Classify a datagram by parsing only its CoAP header. A `Request(_)` code is an
/// inbound request to our server; every other valid code (`Response`, `Empty`,
/// reserved) is treated as a response to one of our outbound exchanges and routed
/// to the client side. A hard parse failure is dropped — we cannot attribute it
/// to either side, and forging a request-looking header gains nothing (the source
/// node is cryptographically authenticated by the link, and an empty/garbage body
/// fails downstream at the handler).
fn classify(bytes: &[u8]) -> Class {
    match Packet::from_bytes(bytes) {
        Ok(packet) => match packet.header.code {
            MessageClass::Request(_) => Class::Request,
            _ => Class::Response,
        },
        Err(_) => Class::Drop,
    }
}

/// coap-rs [`ClientTransport`](coap::client::ClientTransport) bound to one peer
/// node. Sends go straight to the link; receives drain this node's Hub inbox.
pub struct LinkClientTransport {
    node: LinkAddr,
    hub: Arc<Hub>,
    /// This node's response inbox (its sender is installed into the Hub by
    /// [`LinkCoapWireClient::client_for`] when it wins the pool slot). `Mutex`
    /// because coap-rs calls `recv` from its receive loop and the trait takes
    /// `&self`.
    inbox: Mutex<mpsc::UnboundedReceiver<Vec<u8>>>,
}

impl LinkClientTransport {
    /// Build a transport bound to `node`, draining `inbox` for this node's response
    /// datagrams. Construction has no shared side effect: the matching sender is
    /// installed into the Hub by the pool winner, so a discarded losing build
    /// registers nothing.
    fn new(node: LinkAddr, hub: Arc<Hub>, inbox: mpsc::UnboundedReceiver<Vec<u8>>) -> Self {
        Self {
            node,
            hub,
            inbox: Mutex::new(inbox),
        }
    }
}

#[async_trait]
impl coap::client::ClientTransport for LinkClientTransport {
    async fn send(&self, buf: &[u8]) -> std::io::Result<usize> {
        self.hub.link().send(&self.node, buf).await?;
        Ok(buf.len())
    }

    async fn recv(&self, buf: &mut [u8]) -> std::io::Result<(usize, Option<SocketAddr>)> {
        match self.inbox.lock().await.recv().await {
            Some(bytes) => {
                // Mirror std UDP recv truncation: copy what fits. coap-rs sizes
                // its buffer at `u16::MAX`, so a CoAP datagram never exceeds it in
                // practice; the clamp is defensive.
                let n = bytes.len().min(buf.len());
                buf[..n].copy_from_slice(&bytes[..n]);
                Ok((n, Some(self.hub.addr_for(&self.node))))
            }
            // Hub gone (link closed): end coap-rs's receive loop cleanly rather
            // than spinning. `BrokenPipe` is the natural "peer/link went away".
            None => Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "datagram link closed",
            )),
        }
    }
}

/// coap-rs [`Listener`] over the Hub's requests feed. `listen` spawns a task that
/// turns each classified inbound request into a `(bytes, responder)` for the
/// coap-rs server loop.
struct LinkCoapListener {
    hub: Arc<Hub>,
    requests_rx: mpsc::UnboundedReceiver<NodeDatagram>,
}

#[async_trait]
impl Listener for LinkCoapListener {
    async fn listen(
        self: Box<Self>,
        sender: TransportRequestSender,
    ) -> std::io::Result<tokio::task::JoinHandle<std::io::Result<()>>> {
        let hub = self.hub;
        let mut requests_rx = self.requests_rx;
        Ok(tokio::spawn(async move {
            while let Some((node, bytes)) = requests_rx.recv().await {
                let responder = Arc::new(LinkResponder {
                    addr: hub.addr_for(&node),
                    link: hub.link(),
                    node,
                });
                if sender.send((bytes, responder)).is_err() {
                    break; // server loop gone
                }
            }
            Ok(())
        }))
    }
}

/// coap-rs [`Responder`] that sends a response datagram back to the originating
/// node over the link. `address()` returns the same synthetic key coap-rs used to
/// track this peer's reassembly state.
struct LinkResponder {
    node: LinkAddr,
    link: Arc<dyn DatagramLink>,
    addr: SocketAddr,
}

#[async_trait]
impl Responder for LinkResponder {
    async fn respond(&self, response: Vec<u8>) {
        if let Err(e) = self.link.send(&self.node, &response).await {
            tracing::debug!("datagram: responder send failed: {e}");
        }
    }
    fn address(&self) -> SocketAddr {
        self.addr
    }
}

/// Egress wire client over a [`DatagramLink`]. The slim link twin of
/// [`super::CoapWireClient`]: it pools one `CoAPClient<LinkClientTransport>` per
/// peer node and delegates the actual exchange to the shared [`exchange`] helper,
/// so token tagging, CON/Q-Block selection, the response body cap and the
/// whole-exchange timeout are NOT duplicated. The peer's link address is
/// `WireRequest.dest`'s UTF-8 bytes, verbatim — never interpreted here.
pub struct LinkCoapWireClient {
    pub(super) hub: Arc<Hub>,
    /// The medium's wire codec (from [`DatagramLink::codec`], cached at
    /// construction): `encode_request` before the exchange, `decode_response`
    /// after. `None` = no transformation.
    pub(super) codec: Option<Arc<dyn LinkCodec>>,
    pub(super) block1_size: Option<usize>,
    pub(super) qblock: Option<QBlockConfigSource>,
    /// A fixed whole-exchange timeout. `None` derives it per request from the
    /// current Q-Block config.
    request_timeout: Option<Duration>,
    max_body_bytes: usize,
    /// Per-node client pool. Each `CoAPClient` owns one inbox registration and
    /// spawns one coap-rs receive task; pooling reuses it across requests to a
    /// peer. Sharing is safe because each request carries a unique token.
    pool: Mutex<HashMap<LinkAddr, Arc<CoAPClient<LinkClientTransport>>>>,
    token_counter: AtomicU32,
    pub(super) gathers: Gathers,
}

impl LinkCoapWireClient {
    /// CON-mode client. `block1_size` caps the per-request Block1 payload (`None`
    /// = coap-rs's 1024 B default).
    pub fn new(hub: Arc<Hub>, block1_size: Option<usize>) -> Self {
        Self {
            codec: hub.codec(),
            hub,
            block1_size,
            qblock: None,
            request_timeout: None,
            max_body_bytes: MAX_WIRE_BODY_BYTES,
            pool: Mutex::new(HashMap::new()),
            token_counter: AtomicU32::new(random_token_seed()),
            gathers: Gathers::default(),
        }
    }

    /// Q-Block (RFC 9177) NON-mode client. Grows the request timeout to cover
    /// the recovery linger exactly as [`super::CoapWireClient::with_qblock`]
    /// does, so a long tuning is not killed mid-recovery.
    pub fn with_qblock(
        hub: Arc<Hub>,
        block1_size: Option<usize>,
        qblock: impl Into<QBlockConfigSource>,
    ) -> Self {
        Self {
            qblock: Some(qblock.into()),
            ..Self::new(hub, block1_size)
        }
    }

    /// The whole-exchange timeout for a request starting now.
    fn request_timeout_now(&self) -> Duration {
        self.request_timeout.unwrap_or_else(|| {
            self.qblock.as_ref().map_or(crate::REQUEST_TIMEOUT, |q| {
                super::qblock_request_timeout(&q.get())
            })
        })
    }

    pub(super) fn next_token(&self) -> Vec<u8> {
        self.token_counter
            .fetch_add(1, Ordering::Relaxed)
            .to_be_bytes()
            .to_vec()
    }

    /// The pooled client for `node`, building one (registering its inbox +
    /// spawning its receive task) on first use. The pool lock is not held across
    /// the `await` that builds the client; a race on the same node discards the
    /// loser.
    pub(super) async fn client_for(&self, node: &[u8]) -> Arc<CoAPClient<LinkClientTransport>> {
        if let Some(client) = self.pool.lock().await.get(node).cloned() {
            return client;
        }
        // Build the (cheap, I/O-free) transport + client outside the pool lock; its
        // inbox sender (`tx`) is installed into the Hub only if we win the slot
        // below, so a losing concurrent first-send registers nothing and is just
        // dropped (its `rx` dies with it).
        let (tx, rx) = mpsc::unbounded_channel();
        let mut client = CoAPClient::from_transport(LinkClientTransport::new(
            node.to_vec(),
            self.hub.clone(),
            rx,
        ));
        if let Some(size) = self.block1_size {
            client.set_block1_size(size);
        }
        if let Some(cfg) = &self.qblock {
            client.set_qblock_config(cfg.clone());
            // Bound Q-Block2 response reassembly at the framing layer (same OOM
            // rationale as the UDP client's `client_for`).
            client.set_max_total_message_size(Some(self.max_body_bytes));
        }
        let client = Arc::new(client);
        // Claim the pool slot and install the matching inbox atomically: the
        // install is a synchronous map op done while holding the pool lock, so no
        // other builder can interleave between the slot check and the
        // registration. This guarantees the pooled client and `Hub.clients[node]`
        // are the SAME transport even under concurrent first-sends to one peer —
        // otherwise the drain task could route responses to a discarded
        // transport's inbox and every request to that peer would time out until an
        // error rebuilt the client.
        let mut pool = self.pool.lock().await;
        if let Some(existing) = pool.get(node) {
            return existing.clone();
        }
        self.hub.install_client(node.to_vec(), tx);
        pool.insert(node.to_vec(), client.clone());
        client
    }

    /// Drop the pooled client for `node` so the next send rebuilds it (re-registers
    /// the inbox, ends the stale receive task).
    async fn evict(&self, node: &[u8]) {
        self.pool.lock().await.remove(node);
    }

    pub(super) async fn send_ordinary(
        &self,
        mut req: WireRequest,
    ) -> Result<WireResponse, WireError> {
        let token = self.next_token();
        // Medium codec, egress half: transform the request BEFORE the CoAP
        // message is built, so the rewritten path/headers/body feed the
        // per-block options and the pre-segmentation payload.
        if let Some(codec) = &self.codec {
            codec
                .encode_request(&mut req)
                .map_err(|e| WireError::Transport(format!("link codec encode_request: {e}")))?;
        }
        // Per-request federation egress trace: the destination node, the request,
        // and the body size (the load-bearing field — a body over the Q-Block
        // block size must fit `block size + option overhead` within coap-lite's
        // 1280 message cap, which is why `block1_size` is kept small).
        tracing::debug!(dest = %req.dest, method = %req.method, path = %req.path, body_len = req.body.len(), qblock = self.qblock.is_some(), "datagram wire: dispatching federation request");
        let client = self.client_for(req.dest.as_bytes()).await;
        let mut coap_req = message::build_request(&req);
        coap_req.message.set_token(token);
        let result = exchange(
            &client,
            coap_req,
            &req.dest,
            self.qblock.is_some(),
            None,
            self.max_body_bytes,
            self.request_timeout_now(),
        )
        .await;
        self.finish(&req.dest, result).await
    }

    /// Runs one member's exchange of a group request, `coap_req`, to `dest`.
    pub(super) async fn send_member(
        &self,
        dest: &str,
        coap_req: CoapRequest<SocketAddr>,
        shared: SharedExchange,
    ) -> Result<WireResponse, WireError> {
        tracing::debug!(%dest, "datagram wire: dispatching federation request as a group member");
        let client = self.client_for(dest.as_bytes()).await;
        let result = exchange(
            &client,
            coap_req,
            dest,
            true,
            Some(shared),
            self.max_body_bytes,
            self.request_timeout_now(),
        )
        .await;
        self.finish(dest, result).await
    }

    /// Decodes an exchange's response and evicts `dest`'s client on failure.
    async fn finish(
        &self,
        dest: &str,
        result: Result<WireResponse, WireError>,
    ) -> Result<WireResponse, WireError> {
        // Medium codec, egress half: undo the peer's `encode_response`. A
        // response that doesn't decode is malformed — a transport error, so
        // the outbox retries and the pooled client is evicted below.
        let result = result.and_then(|mut resp| match &self.codec {
            Some(codec) => codec
                .decode_response(&mut resp)
                .map(|()| resp)
                .map_err(|e| WireError::Transport(format!("link codec decode_response: {e}"))),
            None => Ok(resp),
        });
        match &result {
            Ok(r) => {
                tracing::debug!(%dest, status = r.status, "datagram wire: federation request completed")
            }
            Err(e) => {
                tracing::warn!(%dest, error = %e, "datagram wire: federation request failed")
            }
        }
        // On failure drop the pooled client: ends the stale receive task and
        // forces a fresh inbox registration on the next send.
        if result.is_err() {
            self.evict(dest.as_bytes()).await;
        }
        result
    }
}

#[async_trait]
impl WireClient for LinkCoapWireClient {
    async fn send(&self, req: WireRequest) -> Result<WireResponse, WireError> {
        // Reject a zero Block1 size before dialing — `chunks(0)` panics in coap-rs
        // (same guard as the UDP client).
        if self.block1_size == Some(0) {
            return Err(WireError::Transport(
                "coap block1_size must be non-zero".to_owned(),
            ));
        }
        // The dest string's bytes ARE the peer's link address — opaque here, the
        // medium defines their meaning. An empty dest can address nothing.
        if req.dest.is_empty() {
            return Err(WireError::Transport("empty destination address".to_owned()));
        }
        if let Some(expected) = req.group_size
            && self.qblock.is_some()
            && let Some(group_addr) = self.hub.link().group_addr(req.dest.as_bytes())
        {
            return self.send_grouped(req, expected, group_addr).await;
        }
        self.send_ordinary(req).await
    }
}

/// Ingress wire server over a [`DatagramLink`]. The link twin of
/// [`super::CoapWireServer`]: it stands up a coap-rs `Server` from an
/// [`LinkCoapListener`] and reuses [`CoapDispatch`] for per-request handling, so
/// the 413 over-cap guard, the no-response-slot skip and the response writing are
/// NOT duplicated.
pub struct LinkCoapWireServer {
    hub: Arc<Hub>,
    max_message_size: Option<usize>,
    max_body_bytes: usize,
    qblock: Option<QBlockConfigSource>,
}

impl LinkCoapWireServer {
    pub fn new(hub: Arc<Hub>, max_message_size: Option<usize>) -> Self {
        Self {
            hub,
            max_message_size,
            max_body_bytes: MAX_WIRE_BODY_BYTES,
            qblock: None,
        }
    }

    /// Q-Block (RFC 9177) NON-mode server.
    pub fn with_qblock(hub: Arc<Hub>, qblock: impl Into<QBlockConfigSource>) -> Self {
        Self {
            qblock: Some(qblock.into()),
            ..Self::new(hub, None)
        }
    }

    /// Build the coap-rs `Server` from the Hub's requests receiver, applying the
    /// same size/Q-Block settings `CoapWireServer::serve` applies to the UDP path.
    async fn build_server(&self) -> Result<Server, WireError> {
        let requests_rx = self.hub.take_requests().await.ok_or_else(|| {
            WireError::Serve("datagram hub already has an ingress listener".to_owned())
        })?;
        let listener: Box<dyn Listener> = Box::new(LinkCoapListener {
            hub: self.hub.clone(),
            requests_rx,
        });
        let mut server = match self.max_message_size {
            Some(max_total_message_size) => Server::from_listeners_with_config(
                vec![listener],
                BlockHandlerConfig {
                    max_total_message_size,
                    ..Default::default()
                },
            ),
            None => Server::from_listeners(vec![listener]),
        };
        if let Some(cfg) = self.qblock.clone() {
            server.set_qblock_config(cfg);
            server.set_qblock_max_body_len(self.max_body_bytes);
            server.set_qblock_max_transfers(MAX_QBLOCK_INFLIGHT_TRANSFERS);
        }
        Ok(server)
    }
}

#[async_trait]
impl WireServer for LinkCoapWireServer {
    async fn serve(
        self,
        handler: Arc<dyn WireHandler>,
        shutdown: CancellationToken,
    ) -> Result<(), WireError> {
        let server = self.build_server().await?;
        let dispatch = Arc::new(CoapDispatch {
            handler,
            max_body_bytes: self.max_body_bytes,
            codec: self.hub.codec(),
            // The datagram ingress is the authenticated trust boundary: bind every
            // request's claimed origin to its source node via the hub.
            node_binding: Some(self.hub.clone()),
        });
        // Same shutdown discipline as the UDP server: race `run` against the
        // token; dropping the run future aborts the listener task (AbortOnDrop in
        // the fork's `Server::run`).
        tokio::select! {
            r = server.run(move |request| {
                let dispatch = dispatch.clone();
                async move { dispatch.handle(request).await }
            }) => r.map_err(|e| WireError::Serve(format!("coap serve: {e}"))),
            _ = shutdown.cancelled() => Ok(()),
        }
    }
}

#[cfg(test)]
mod mock;

#[cfg(test)]
mod tests;

#[cfg(test)]
mod group_tests;
