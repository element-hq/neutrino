//! In-process sidecar that transcodes Server-Server federation bodies between
//! JSON (the local homeserver) and CBOR (the wire), behind the
//! [`transport::WireClient`] / [`transport::WireServer`] seam. The [`egress`]
//! half carries `neutrino-http`'s outbound federation; the [`ingress`] half
//! hands peer requests to its federation router. The body codec
//! ([`codec`]) is integer-key, a port of Dendrite `internal/lb`.
//!
//! Wire transports ([`WireKind`]; both peers must agree):
//! - [`WireKind::Http`] — CBOR over HTTP; the type's default, debuggable with
//!   ordinary tooling.
//! - [`WireKind::Coap`] — CON CoAP with RFC 7959 blockwise transfer.
//! - [`WireKind::CoapQBlock`] — RFC 9177 NON-mode bursts with missing-block
//!   recovery; what `neutrino-main` runs.
//!
//! The CoAP wire runs over a UDP socket, or over an injected [`DatagramLink`]
//! when [`LbConfig::link`] is `Some` (see [`transport::coap::datagram`]).
//!
//! A medium declares facts ([`LinkProfile`]) and
//! [`WireKind::coap_qblock_for_profile`] derives the Q-Block config from them:
//! the block size from its MTU and, for a medium that meters its sends, the
//! timing from its [`LinkPacing`] ([`QBlockTuning::for_pacing`]), re-derived
//! as each transfer over an injected link starts. The
//! load-bearing value is `non_receive_timeout`: coap-rs fires recovery on time
//! since last activity, so a timeout at or below the sender's own inter-burst
//! pause reads that pause as loss, and the recovery traffic then competes for
//! the air time that made the link slow.
//!
//! A one-block Q-Block request has no burst for a 4.08 to reach, so its loss
//! surfaces only as silence: the exchange gives up after one
//! `non_receive_timeout` and the caller retries under a fresh token. That bound
//! is also all the time a peer gets to answer, so widening the MTU (which moves
//! heavier endpoints into one block) means re-checking it against their answer
//! time.
//!
//! DoS posture — the wire ingress is the network-exposed surface: assembled
//! bodies are capped (ingress 413, egress error). Q-Block reassembly is also
//! capped before allocation, limited in concurrent transfers, bound to its
//! source address and expired by an absolute partial-transfer TTL; the client's
//! request timeout is derived from the tuning so recovery isn't killed
//! mid-exchange.
//!
//! The pcap tap ([`capture`]) sits at the HTTP/JSON edges, so it works on every
//! transport and is blind to everything below it.

pub mod capture;
pub mod codec;
pub mod egress;
mod headers;
pub mod ingress;
pub mod transport;

pub use capture::CaptureControl;
pub use headers::GROUP_HEADER;
pub use transport::coap::datagram::{
    CodecError, DatagramLink, LinkAddr, LinkCodec, LinkPacing, LinkProfile,
};
pub use transport::{
    CBOR_CONTENT_FORMAT, DestinationResolver, DirectResolver, WireRequest, WireResponse,
};

use std::net::SocketAddr;
use std::time::Duration;

/// Connect timeout for the HTTP wire's hop to a peer. Without it, a
/// black-holing peer would leak an in-flight request on every sender retry.
pub(crate) const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Total request timeout for the HTTP wire's hop to a peer, and for the
/// homeserver's response headers to a peer's request.
pub(crate) const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);
/// How long the homeserver's response body to a peer's request may take once
/// its headers are ready.
pub(crate) const BODY_TIMEOUT: Duration = Duration::from_secs(120);

#[cfg(not(any(feature = "ring", feature = "aws-lc-rs")))]
compile_error!("neutrino-lb needs a crypto provider: enable `ring` or `aws-lc-rs`");

/// Install the rustls crypto provider selected by the `ring` / `aws-lc-rs`
/// features as the process default, once.
///
/// In this workspace reqwest carries no TLS backend, but an out-of-tree
/// composition (the iroh/BLE medium) feature-unifies reqwest onto rustls with
/// NO default crypto provider — there, any process that builds a
/// `reqwest::Client` panics at build time ("No rustls crypto provider is
/// configured") unless a provider is installed first. Every reqwest-client constructor on the
/// federation path calls this; `neutrino-ffi::start` installs the same provider.
/// Idempotent: `install_default` returns `Err` if one is already set (we ignore
/// it), and the `Once` keeps repeat calls from every construction site cheap.
pub fn install_crypto_provider() {
    static INSTALLED: std::sync::Once = std::sync::Once::new();
    INSTALLED.call_once(|| {
        #[cfg(feature = "aws-lc-rs")]
        let provider = rustls::crypto::aws_lc_rs::default_provider();
        // Deprecated for lacking post-quantum key exchange, which the
        // `aws-lc-rs` provider has.
        #[cfg(not(feature = "aws-lc-rs"))]
        #[allow(deprecated)]
        let provider = rustls::crypto::ring::default_provider();
        let _ = provider.install_default();
    });
}

/// RFC 9177 §6.2 NON-mode Q-Block timing knobs, exposed on `LbConfig` without
/// leaking coap-rs's `QBlockConfig`, whose extra CON-mode fields (`probing_rate`,
/// `nstart`, `non_probing_wait`) are unread on the NON path. Mapped to coap-rs at
/// transport construction.
///
/// RFC 9177 lets peers choose their timing independently — the 4.08 missing-block
/// exchange is self-describing on the wire. coap-rs's drive model is stricter:
/// the sender only lingers to service inbound 4.08s for a bounded window after
/// its burst, so in practice both ends of a mesh should use comparable values, or
/// a slow recovery can fall outside that window. (Follow-up: make the client
/// linger until the exchange completes rather than for a fixed window.)
///
/// That sender linger is coap-rs's `non_receive_timeout * (non_max_retransmit +
/// 2)` — an implementation quantity, *not* an RFC constant (the RFC's own
/// receiver delay grows exponentially with the per-payload retry count, so it can
/// exceed this linear figure). `CoapWireClient::with_qblock` sizes the
/// total-exchange timeout to cover this linger, so raising these knobs does not
/// risk a recovery being killed mid-exchange by `REQUEST_TIMEOUT`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QBlockTuning {
    /// Blocks sent per burst before the inter-burst congestion delay
    /// (`MAX_PAYLOADS`, default 10).
    pub max_payloads: u32,
    /// Base inter-burst delay (`NON_TIMEOUT`, default 2 s).
    pub non_timeout: Duration,
    /// Receiver wait-for-gaps base before a missing-block request
    /// (`NON_RECEIVE_TIMEOUT`, default 4 s).
    pub non_receive_timeout: Duration,
    /// Max missing-block recovery rounds (`NON_MAX_RETRANSMIT`, default 4).
    pub non_max_retransmit: u32,
    /// The time one response takes on the link, over which a receiver spreads
    /// its response to a shared request (`None`, default: no delay).
    pub response_slot: Option<Duration>,
}

impl Default for QBlockTuning {
    fn default() -> Self {
        Self {
            max_payloads: 10,
            non_timeout: Duration::from_secs(2),
            non_receive_timeout: Duration::from_secs(4),
            non_max_retransmit: 4,
            response_slot: None,
        }
    }
}

impl QBlockTuning {
    /// Size the NON-mode timing for a medium that meters its sends.
    ///
    /// Every value here is derived from the two facts the medium declares
    /// ([`LinkPacing`]), not borrowed from a timer above: the link's own
    /// service rate is the only thing the sidecar can size against that stays
    /// correct for the next caller.
    ///
    /// - `max_payloads` — a burst wider than the queue's delay bound is
    ///   self-defeating: the medium sheds the tail it cannot reach in time,
    ///   every single time. So the burst is capped at what the bound admits.
    /// - `non_timeout` — the pause between bursts must be at least as long as
    ///   the previous burst takes to drain, or a standing backlog forms and
    ///   the whole exchange ages out inside the medium.
    /// - `non_receive_timeout` — coap-rs fires recovery on *time since last
    ///   activity* (`QBlockReceiver::poll_recovery`), so this must exceed the
    ///   sender's own deliberate inter-burst pause or the pause itself reads
    ///   as loss. Sized to that pause plus a full queueing bound, which is
    ///   the longest a block can legitimately still be in flight.
    /// - `response_slot` — one datagram interval per response.
    ///
    /// Left alone: `non_max_retransmit` (recovery rounds are a loss-tolerance
    /// choice, not a timing one) and the CON-mode fields the NON path ignores.
    pub fn for_pacing(pacing: LinkPacing) -> Self {
        let interval = pacing.datagram_interval.max(Duration::from_millis(1));
        // How many datagrams can clear the queue inside its own bound — and
        // therefore the widest burst that is not partly doomed on arrival.
        let max_payloads =
            u32::try_from(pacing.max_queueing_delay.as_millis() / interval.as_millis().max(1))
                .unwrap_or(u32::MAX)
                .max(1);
        let non_timeout = interval * max_payloads;
        Self {
            max_payloads,
            non_timeout,
            non_receive_timeout: non_timeout + pacing.max_queueing_delay,
            response_slot: Some(pacing.datagram_interval),
            ..Self::default()
        }
    }

    /// Map to coap-rs's `QBlockConfig`, leaving its CON-mode fields
    /// (`probing_rate`, `nstart`, `non_probing_wait`), unread on the NON path,
    /// and `non_partial_timeout` (the absolute partial-transfer TTL) at their
    /// defaults.
    ///
    /// `block1_size` is the wire's per-block payload cap (`None` = coap-rs's
    /// 1024 B default). Both ends of the LB hop run this stack, so the config
    /// declares Q-Block support out of band (`assume_peer_block_size`) at that
    /// size: servers stream large responses as Q-Block2 without a per-request
    /// opt-in — requests carrying a blanket Q-Block2 diverged from RFC 9177 /
    /// libcoap practice and broke Wireshark's Q-Block reassembly.
    pub(crate) fn to_qblock_config(self, block1_size: Option<usize>) -> coap::qblock::QBlockConfig {
        coap::qblock::QBlockConfig {
            max_payloads: self.max_payloads,
            non_timeout: self.non_timeout,
            non_receive_timeout: self.non_receive_timeout,
            non_max_retransmit: self.non_max_retransmit,
            response_slot: self.response_slot,
            assume_peer_block_size: Some(
                block1_size.unwrap_or(coap::client::UdpCoAPClient::MAX_PAYLOAD_BLOCK),
            ),
            ..Default::default()
        }
    }
}

/// Which wire transport the sidecar pair uses. Both peers must agree on the
/// transport; the size knobs are local tunings.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum WireKind {
    /// v1 HTTP+CBOR over TCP (default; debuggable with ordinary tooling).
    #[default]
    Http,
    /// v2 CoAP+CBOR over UDP (low-bandwidth link).
    ///
    /// `block1_size` caps the per-request (Block1) datagram *payload*; `None`
    /// uses coap-rs's 1024 B default. `max_message_size` is this node's total
    /// framed-message budget (payload + CoAP options), set on the server's
    /// `BlockHandler`; `None` uses coap-rs's ~1152 B default. It bounds **both**
    /// the largest inbound request the node accepts in one datagram *and* the
    /// outbound Block2 (response) fragment size — it is not response-only.
    ///
    /// The two are coupled and must be coordinated mesh-wide:
    /// `block1_size + option_overhead ≤ max_message_size`, or a peer whose
    /// request blocks exceed our budget triggers a server down-negotiation that
    /// the coap-rs client cannot handle (it errors). Leave both `None` (current
    /// default, 1024 < 1152) unless tuning for a specific link MTU.
    Coap {
        block1_size: Option<usize>,
        max_message_size: Option<usize>,
    },
    /// v2 CoAP+CBOR over UDP using RFC 9177 Q-Block NON-mode robust transfer.
    ///
    /// Like `Coap`, but the request/response bodies travel as non-confirmable
    /// Q-Block bursts (up to `MAX_PAYLOADS` blocks unacked) with missing-block
    /// recovery, instead of CON stop-and-wait — the throughput win on lossy
    /// serial/radio links. `block1_size` caps the per-burst block payload (`None`
    /// = coap-rs's 1024 B default); `qblock` carries the RFC 9177 §6.2 timing.
    /// No `max_message_size` knob this cut (Block2 follows the szx default).
    CoapQBlock {
        block1_size: Option<usize>,
        qblock: QBlockTuning,
    },
}

impl WireKind {
    /// The Q-Block wire tuned for a link whose datagrams carry at most
    /// `max_datagram` bytes: the per-block payload is the largest SZX power of
    /// two (RFC 7959 §2.2) that fits the MTU alongside the Block1/Q-Block
    /// option framing; timing is [`QBlockTuning`]'s default. Errors when the
    /// MTU cannot frame even a 16-byte block.
    ///
    /// No further per-request option budget is reserved: what rides each
    /// block beyond the framing is the medium's business — its [`LinkCodec`]
    /// controls the per-block options — and a datagram that still overflows
    /// the link's MTU is the link's to detect and log loudly, not to size
    /// around.
    ///
    /// The MTU is clamped to coap-lite's `Packet::MAX_SIZE` first —
    /// `to_bytes()` refuses larger messages regardless of link capacity, so a
    /// roomier link buys nothing per datagram. Both ends of a mesh derive
    /// their size from their own link profile, so the mesh-wide-coordination
    /// caveat on [`WireKind::Coap`] still applies: peers must see comparable
    /// MTUs.
    pub fn coap_qblock_for_mtu(max_datagram: usize) -> Result<Self, String> {
        Self::coap_qblock_for_profile(&LinkProfile {
            max_datagram,
            ..LinkProfile::default()
        })
    }

    /// The Q-Block wire for a medium, sized from everything it declares: the
    /// block size from its MTU, and — when it meters its sends — the NON-mode
    /// timing from its pacing (see [`QBlockTuning::for_pacing`]). An unmetered
    /// medium keeps the RFC-default timing.
    pub fn coap_qblock_for_profile(profile: &LinkProfile) -> Result<Self, String> {
        let mtu = profile.max_datagram.min(coap_lite::Packet::MAX_SIZE);
        let block1_size = coap::client::block1_size_for_mtu(mtu, 0)
            .map_err(|e| format!("deriving CoAP block size from link profile: {e}"))?;
        Ok(WireKind::CoapQBlock {
            block1_size: Some(block1_size),
            qblock: profile
                .pacing
                .map_or_else(QBlockTuning::default, QBlockTuning::for_pacing),
        })
    }
}

/// Runtime configuration for the sidecar.
#[derive(Clone)]
pub struct LbConfig {
    /// Public federation port (what peers' `server_name` resolve to). The
    /// ingress reverse proxy binds here.
    pub ingress_bind: SocketAddr,
    /// Wire transport for the inter-sidecar hop. Defaults to `Http`.
    pub wire: WireKind,
    /// How a destination `server_name` is turned into the address the egress
    /// dials. `None` = direct dial (the authority verbatim), which is the
    /// desktop / direct-LAN behaviour. The embedded datagram build supplies a
    /// resolver whose output is the peer's link address (e.g. the bare 64-char
    /// hex node id on the node-id medium).
    pub resolver: Option<Arc<dyn DestinationResolver>>,
    /// In-process federation transport. When `Some`, the CoAP wire runs over this
    /// datagram link (the embedded build) instead of a UDP socket — keyed by an
    /// opaque medium-defined link address, so `ingress_bind` is unused on this
    /// path and the resolver's output bytes are the egress `dest` verbatim.
    /// `None` = UDP socket (dev / direct-LAN), the existing behaviour.
    pub link: Option<Arc<dyn DatagramLink>>,
    /// Runtime-toggleable pcap sink for both proxy halves (see [`capture`]).
    /// Declared by the embedding host, which keeps a clone to arm/disarm it.
    /// `None` = no tap at all, not even an inert one. Independent of `link`:
    /// the capture is taken at the HTTP/JSON edges, so it works on every
    /// transport.
    pub capture: Option<Arc<CaptureControl>>,
}

// Hand-written so `DestinationResolver` needn't be `Debug` just to satisfy a
// derive: a trait object can't print anything useful anyway, so the resolver
// field shows only whether one is configured.
impl std::fmt::Debug for LbConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LbConfig")
            .field("ingress_bind", &self.ingress_bind)
            .field("wire", &self.wire)
            .field("resolver", &self.resolver.as_ref().map(|_| "<configured>"))
            .field("link", &self.link.as_ref().map(|_| "<configured>"))
            .field("capture", &self.capture.as_ref().map(|_| "<configured>"))
            .finish()
    }
}

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use coap::qblock::QBlockConfigSource;
use tokio_util::sync::CancellationToken;

use crate::ingress::IngressHandler;
use crate::transport::coap::datagram::{Hub, LinkCoapWireClient, LinkCoapWireServer};
use crate::transport::coap::{CoapWireClient, CoapWireServer};
use crate::transport::http::{HttpWireClient, HttpWireServer};
use crate::transport::{WireClient, WireError, WireHandler, WireServer};

pub use egress::Egress;

/// The Q-Block immediate timing of a transfer over `link`.
/// Either link's pacing, or `qblock` on an unpaced link.
fn live_qblock(
    link: Arc<dyn DatagramLink>,
    qblock: QBlockTuning,
    block1_size: Option<usize>,
) -> QBlockConfigSource {
    QBlockConfigSource::new(move || {
        link.profile()
            .pacing
            .map_or(qblock, QBlockTuning::for_pacing)
            .to_qblock_config(block1_size)
    })
}

/// Build both halves for `config`: the [`Egress`] the homeserver sends its
/// federation through, and the [`Ingress`] that serves peers. The wire
/// transport is chosen by `config.wire`, over `config.link` when one is
/// injected and a socket otherwise.
pub fn start(config: LbConfig) -> Result<(Egress, Ingress), WireError> {
    let (client, server): (Arc<dyn WireClient>, ServeFn) = match (config.link, config.wire) {
        (None, WireKind::Http) => (
            Arc::new(HttpWireClient::new()),
            serve_fn(HttpWireServer::new(config.ingress_bind)),
        ),
        (
            None,
            WireKind::Coap {
                block1_size,
                max_message_size,
            },
        ) => (
            Arc::new(CoapWireClient::with_block1_size(block1_size)),
            serve_fn(CoapWireServer::with_max_message_size(
                config.ingress_bind,
                max_message_size,
            )),
        ),
        (
            None,
            WireKind::CoapQBlock {
                block1_size,
                qblock,
            },
        ) => {
            let cfg = qblock.to_qblock_config(block1_size);
            (
                Arc::new(CoapWireClient::with_qblock(block1_size, cfg.clone())),
                serve_fn(CoapWireServer::with_qblock(config.ingress_bind, cfg)),
            )
        }
        // One hub multiplexes both directions over the link.
        (
            Some(link),
            WireKind::Coap {
                block1_size,
                max_message_size,
            },
        ) => {
            let hub = Hub::new(link);
            (
                Arc::new(LinkCoapWireClient::new(hub.clone(), block1_size)),
                serve_fn(LinkCoapWireServer::new(hub, max_message_size)),
            )
        }
        (
            Some(link),
            WireKind::CoapQBlock {
                block1_size,
                qblock,
            },
        ) => {
            let hub = Hub::new(link.clone());
            let cfg = live_qblock(link, qblock, block1_size);
            (
                Arc::new(LinkCoapWireClient::with_qblock(
                    hub.clone(),
                    block1_size,
                    cfg.clone(),
                )),
                serve_fn(LinkCoapWireServer::with_qblock(hub, cfg)),
            )
        }
        // The link carries CoAP datagrams keyed by link address, not HTTP.
        (Some(_), WireKind::Http) => {
            return Err(WireError::Serve(
                "datagram link requires a CoAP wire kind".to_owned(),
            ));
        }
    };
    let resolver = config.resolver.unwrap_or_else(|| Arc::new(DirectResolver));
    let egress = Egress::new(client, resolver, config.capture.clone());
    let capture = config.capture;
    Ok((egress, Ingress { server, capture }))
}

type ServeFn = Box<
    dyn FnOnce(
            Arc<dyn WireHandler>,
            CancellationToken,
        ) -> Pin<Box<dyn Future<Output = Result<(), WireError>> + Send>>
        + Send,
>;

fn serve_fn<S: WireServer + 'static>(server: S) -> ServeFn {
    Box::new(move |handler, shutdown| server.serve(handler, shutdown))
}

/// The wire→local half: serves peers' requests to the homeserver.
pub struct Ingress {
    server: ServeFn,
    capture: Option<Arc<CaptureControl>>,
}

impl Ingress {
    /// Serve peers' requests with `upstream` until `shutdown` fires.
    pub async fn serve(
        self,
        upstream: axum::Router,
        shutdown: CancellationToken,
    ) -> Result<(), WireError> {
        let handler = Arc::new(IngressHandler::new(upstream, self.capture));
        (self.server)(handler, shutdown).await
    }
}

#[cfg(test)]
mod profile_tests;

#[cfg(test)]
mod serve_selection_tests;

#[cfg(test)]
mod qblock_tuning_tests;
