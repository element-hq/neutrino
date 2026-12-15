//! Outbound federation HTTP client.
//!
//! The sending half of the Server-Server API: PUTs transactions to peers and
//! fetches missing ancestry for gap-filling. Trusted-mesh stance, matching the
//! inbound handlers:
//!
//! - **Resolution** is `http://{server_name}` — raw IP:port, no TLS, no
//!   `.well-known` / SRV lookup.
//! - **X-Matrix header sent** with origin + destination (network-attested —
//!   see [`crate::federation::auth`]); `key`/`sig` are added only on a signed
//!   deployment (S2S "Request authentication").
//! - PDUs are opaque `RawValue`s on the wire, never re-parsed here.
//!
//! Consumed by the per-destination sender pool (`federation::sender`).

use std::sync::Arc;
use std::time::Duration;

use std::collections::BTreeMap;

use neutrino_event::{EventSigner, SIGNING_KEY_ID};
use neutrino_lb::GROUP_HEADER;
use reqwest::{Client, Method, Url};
use ruma::canonical_json::{CanonicalJsonObject, CanonicalJsonValue};
use ruma::events::AnyStrippedStateEvent;
use ruma::serde::Raw;
use ruma::{EventId, OwnedEventId, OwnedRoomId, RoomId, ServerName, UserId};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use serde_json::value::RawValue as RawJsonValue;
use tracing::{info, warn};

use neutrino_engine::{
    FederationTransport, ForwardExtremities, MissingEventsFetcher, MissingEventsQuery,
    TransportError,
};

use crate::federation::get_missing_events::{self, StateDagFlag};

/// Connection-establishment timeout for a federation request.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Total per-request timeout (headers + body). Bounds a slow/black-holing peer
/// so it can't stall a sender task indefinitely.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);
/// Cap on how many characters of a peer's response body we log. Bounds the line
/// length on a verbose/hostile peer while still capturing a Matrix
/// `{errcode,error}` reason, which is small.
const BODY_LOG_LIMIT: usize = 1024;

/// Errors the outbound client can surface to a caller (the sender loop,
/// which decides retry-vs-give-up from the variant).
#[derive(Debug, thiserror::Error)]
pub(crate) enum FederationClientError {
    /// Transport-level failure: connection refused, DNS, timeout, or a
    /// malformed response body. Generally retryable.
    #[error("federation transport error: {0}")]
    Transport(#[from] reqwest::Error),
    /// The peer answered with a non-2xx status. Carries the raw code so the
    /// caller can distinguish e.g. a 4xx (give up) from a 5xx (retry), and the
    /// body's Matrix `errcode` when it has one.
    #[error("peer returned HTTP {0}")]
    Status(u16, Option<String>),
    /// The target URL could not be built from the destination + room id.
    /// Unreachable for a validated `ServerName` + a base `http://` URL, but
    /// surfaced rather than panicked on.
    #[error("could not build federation URL")]
    InvalidUrl,
    /// A JSON body (ours to sign, or a peer's key response) is not canonical
    /// JSON — floats, or a peer answering with a non-object.
    #[error("non-canonical JSON: {0}")]
    Json(String),
}

/// reqwest-backed client for outbound federation requests.
pub(crate) struct FederationClient {
    http: Client,
    /// This homeserver's own name, sent as the transaction `origin`.
    origin: String,
    /// The `neutrino-lb` egress every request is sent through instead of
    /// HTTP, when federation runs over lb.
    egress: Option<neutrino_lb::Egress>,
    /// This deployment's signer; `Some` only in signed mode, where every
    /// request's `X-Matrix` header carries `key`/`sig`.
    signer: Option<Arc<EventSigner>>,
}

impl FederationClient {
    pub(crate) fn new(origin: String, proxy: Option<&str>) -> Self {
        // Trusted mesh resolves peers to raw IP:port. Without a proxy we bypass
        // any ambient HTTP proxy (which would otherwise intercept `http://{ip}`
        // traffic).
        // In a composed build reqwest can sit on a no-provider rustls backend
        // (see `neutrino_lb::install_crypto_provider`); install the provider
        // before building any client.
        neutrino_lb::install_crypto_provider();
        let mut builder = Client::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .timeout(REQUEST_TIMEOUT);
        builder = match proxy {
            Some(url) => match reqwest::Proxy::all(url) {
                Ok(p) => builder.proxy(p),
                // `federation_proxy` is validated at startup (`AppState::validate_config`
                // returns `StartupError::InvalidFederationProxy`). Reaching this
                // arm means the config was constructed past that check, which is
                // a programming bug — fail loud rather than silently go direct.
                Err(e) => unreachable!(
                    "federation_proxy {url:?} unparseable after startup validation: {e}"
                ),
            },
            None => builder.no_proxy(),
        };
        // `build()` only fails on TLS-backend init; this is a plaintext client
        // (no TLS), so it can't fail. Panic loud rather than fall back to a
        // default `Client::new()` that silently drops the timeouts and the
        // proxy/`no_proxy` config above — consistent with the `unreachable!()`
        // for a bad proxy URL just above, not a silent degrade beside it.
        #[expect(clippy::expect_used, reason = "no TLS backend, so build() cannot fail")]
        let http = builder
            .build()
            .expect("plaintext reqwest client always builds; no TLS backend to init");
        Self {
            http,
            origin,
            egress: None,
            signer: None,
        }
    }

    /// Send every request through `egress` instead of HTTP.
    pub(crate) fn with_egress(mut self, egress: Option<neutrino_lb::Egress>) -> Self {
        self.egress = egress;
        self
    }

    /// Sign outbound requests with `signer` (the deployment's event signer;
    /// `None` on a trusted network leaves the header unsigned).
    pub(crate) fn with_signer(mut self, signer: Option<Arc<EventSigner>>) -> Self {
        self.signer = signer;
        self
    }

    /// The scheme and authority of a request URL to `dest`. Through the egress
    /// the URL is only parsed, never dialled, and a non-special scheme keeps its
    /// host verbatim: `http`'s WHATWG host rules would read an all-digit server
    /// name as an IPv4 address ("0104" → "0.0.0.68") or reject it ("0189").
    fn base_url(&self, dest: &ServerName) -> String {
        let scheme = if self.egress.is_some() { "lb" } else { "http" };
        format!("{scheme}://{dest}")
    }

    /// A request to `dest` carrying `Authorization: X-Matrix …` and, when
    /// given, `body` as JSON.
    fn request<B: Serialize>(
        &self,
        method: Method,
        url: Url,
        dest: &ServerName,
        body: Option<&B>,
    ) -> Result<reqwest::RequestBuilder, FederationClientError> {
        let auth = self.x_matrix(&method, &url, dest, body)?;
        let req = self
            .http
            .request(method, url)
            .header(reqwest::header::AUTHORIZATION, auth);
        Ok(match body {
            Some(body) => req.json(body),
            None => req,
        })
    }

    /// Send `req` through the egress if there is one, else over HTTP.
    async fn send(
        &self,
        req: reqwest::RequestBuilder,
    ) -> Result<reqwest::Response, FederationClientError> {
        let Some(egress) = &self.egress else {
            return Ok(req.send().await?);
        };
        let (parts, body) = axum::http::Request::try_from(req.build()?)?.into_parts();
        let body = body.as_bytes().unwrap_or_default().to_vec();
        let req = axum::http::Request::from_parts(parts, body);
        Ok(egress.send(req).await.into())
    }

    /// The `Authorization: X-Matrix` header value for a request to `dest`:
    /// `origin` + `destination` always (a network-attested identity — see
    /// [`crate::federation::auth`]), plus `key` + `sig` on a signed
    /// deployment, covering `{method, uri, origin, destination, content}`
    /// with `content` = `body`. The body is serialised to a value here only
    /// for signing; the wire bytes are its own serialisation, which
    /// canonicalises to the same thing. Server names contain no `"`/`,`, so
    /// the values need no escaping.
    fn x_matrix<B: Serialize>(
        &self,
        method: &Method,
        url: &Url,
        dest: &ServerName,
        body: Option<&B>,
    ) -> Result<String, FederationClientError> {
        let header = format!(
            "X-Matrix origin=\"{}\",destination=\"{}\"",
            self.origin, dest
        );
        let Some(signer) = &self.signer else {
            return Ok(header);
        };
        let content = body
            .map(|b| {
                serde_json::to_value(b)
                    .map_err(|e| e.to_string())
                    .and_then(|v| CanonicalJsonValue::try_from(v).map_err(|e| e.to_string()))
            })
            .transpose()
            .map_err(FederationClientError::Json)?;
        let uri = match url.query() {
            Some(query) => format!("{}?{query}", url.path()),
            None => url.path().to_owned(),
        };
        let sig = signer.sign_request(method.as_str(), &uri, dest.as_str(), content);
        Ok(format!("{header},key=\"{SIGNING_KEY_ID}\",sig=\"{sig}\""))
    }

    /// `GET http://{dest}/_matrix/key/v2/server` — the peer's published signing
    /// keys, as the raw signed object (checked by the caller via
    /// [`neutrino_event::verify_key_response`]). Unauthenticated, per spec: no
    /// `X-Matrix` — resolving a key is a prerequisite of verifying anything.
    pub(crate) async fn server_keys(
        &self,
        dest: &ServerName,
    ) -> Result<CanonicalJsonObject, FederationClientError> {
        info!(target: "neutrino_http", %dest, "outbound GET /_matrix/key/v2/server");
        let url = format!("{}/_matrix/key/v2/server", self.base_url(dest));
        let resp = self.send(self.http.get(&url)).await?;
        if !resp.status().is_success() {
            return Err(non_2xx_error(resp, dest, "GET /key/v2/server").await);
        }
        let value = parse_2xx::<Value>(resp, dest, "GET /key/v2/server").await?;
        match CanonicalJsonValue::try_from(value) {
            Ok(CanonicalJsonValue::Object(obj)) => Ok(obj),
            Ok(_) => Err(FederationClientError::Json(
                "key response is not an object".to_owned(),
            )),
            Err(e) => Err(FederationClientError::Json(e.to_string())),
        }
    }

    /// `PUT http://{dest}/_matrix/federation/v1/send/{txn_id}` carrying `pdus`
    /// plus our `forward_extremities` advertisement (`edus` is omitted — EDUs
    /// are out of scope; `origin`/`origin_server_ts` too — see
    /// [`TransactionRequest`]). The per-PDU result map in the response
    /// is ignored (the spec marks `error` advisory, and our durable retry lives in
    /// the outbox), but the response's `forward_extremities` (the peer's heads) is
    /// returned so the sender can reconcile against them. A response that omits or
    /// malforms that field yields an empty map — a 2xx is still a successful
    /// delivery regardless of whether the peer implements reconciliation.
    pub(crate) async fn send_transaction(
        &self,
        dest: &ServerName,
        txn_id: &str,
        pdus: &[Box<RawJsonValue>],
        forward_extremities: &BTreeMap<OwnedRoomId, ForwardExtremities>,
    ) -> Result<BTreeMap<OwnedRoomId, ForwardExtremities>, FederationClientError> {
        self.put_transaction(dest, txn_id, pdus, forward_extremities, None)
            .await
    }

    /// [`Self::send_transaction`], carrying [`GROUP_HEADER`] when `group_size`
    /// is set.
    async fn put_transaction(
        &self,
        dest: &ServerName,
        txn_id: &str,
        pdus: &[Box<RawJsonValue>],
        forward_extremities: &BTreeMap<OwnedRoomId, ForwardExtremities>,
        group_size: Option<usize>,
    ) -> Result<BTreeMap<OwnedRoomId, ForwardExtremities>, FederationClientError> {
        // `txn_id` is locally generated (`{u64}-{u64}`) and `dest` is a
        // validated `ServerName`, so neither needs escaping in the path.
        let url = Url::parse(&format!(
            "{}/_matrix/federation/v1/send/{txn_id}",
            self.base_url(dest)
        ))
        .map_err(|_| FederationClientError::InvalidUrl)?;
        let body = TransactionRequest {
            pdus,
            edus: &[],
            forward_extremities,
        };
        let mut req = self.request(Method::PUT, url, dest, Some(&body))?;
        if let Some(size) = group_size {
            req = req.header(GROUP_HEADER, size);
        }
        let resp = self.send(req).await?;
        if !resp.status().is_success() {
            return Err(non_2xx_error(resp, dest, "PUT /send").await);
        }
        // Anti-entropy: read the peer's advertised heads. A parse failure (legacy
        // peer, or a body without the field) is NOT a delivery failure — the 2xx
        // already committed acceptance — so degrade to an empty advertisement.
        Ok(resp
            .json::<TransactionResponse>()
            .await
            .map(|r| r.forward_extremities)
            .unwrap_or_default())
    }

    /// `POST http://{dest}/_matrix/federation/v1/get_missing_events/{room_id}`
    /// to fetch ancestry between `earliest` (boundary already held) and
    /// `latest` (heads to walk back from), up to `limit` events. Returns the
    /// peer's `events` array (oldest-first), opaque PDU bytes.
    ///
    /// `state_dag` (MSC4242) asks the peer to walk back via `prev_state_events`
    /// rather than `prev_events`; the gap-fill fetcher sets it `true` to close
    /// a received PDU's missing *state* ancestry. `include_latest_events`
    /// (anti-entropy) asks the peer to also return the `latest` heads themselves.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn get_missing_events(
        &self,
        dest: &ServerName,
        room_id: &RoomId,
        latest: &[OwnedEventId],
        earliest: &[OwnedEventId],
        limit: u32,
        state_dag: bool,
        include_latest_events: bool,
    ) -> Result<Vec<Box<RawJsonValue>>, FederationClientError> {
        // `room_id` goes in a path segment. ruma's `RoomId` localpart is not
        // URL-validated (it may contain `/`, `?`, `#`), so push it through
        // `Url` rather than `format!` to percent-encode it. v12 room ids are
        // url-safe-base64 in practice, but don't rely on that here.
        // No trailing slash on the base: `path_segments_mut().push()` appends a
        // segment, so a trailing slash would yield an empty segment + double
        // slash (`…/get_missing_events//{room}`).
        info!(target: "neutrino_http", %dest, %room_id, limit, state_dag, include_latest_events, "outbound POST /_matrix/federation/v1/get_missing_events");
        let mut url = Url::parse(&format!(
            "{}/_matrix/federation/v1/get_missing_events",
            self.base_url(dest)
        ))
        .map_err(|_| FederationClientError::InvalidUrl)?;
        url.path_segments_mut()
            .map_err(|()| FederationClientError::InvalidUrl)?
            .push(room_id.as_str());

        let body = MissingEventsRequest {
            earliest_events: earliest,
            latest_events: latest,
            limit,
            state_dag: StateDagFlag(state_dag),
            include_latest_events,
        };
        let resp = self
            .send(self.request(Method::POST, url, dest, Some(&body))?)
            .await?;
        if !resp.status().is_success() {
            return Err(non_2xx_error(resp, dest, "POST /get_missing_events").await);
        }
        Ok(
            parse_2xx::<get_missing_events::ResponseBody>(resp, dest, "POST /get_missing_events")
                .await?
                .events,
        )
    }

    /// `GET http://{dest}/_matrix/federation/v1/backfill/{room}?v=<seed>&…&limit=N`
    /// — request older timeline PDUs from a resident peer. Mirrors
    /// [`get_missing_events`](Self::get_missing_events): X-Matrix auth, opaque
    /// `RawValue` PDUs, transaction-envelope response. Returns the envelope's
    /// `pdus` array (newest-first, as the resident walks `prev_events` back from
    /// the `v` seeds). Driven by the outbound backfill orchestrator
    /// ([`crate::federation::backfill_out`]).
    pub(crate) async fn backfill(
        &self,
        dest: &ServerName,
        room_id: &RoomId,
        seeds: &[OwnedEventId],
        limit: u32,
    ) -> Result<Vec<Box<RawJsonValue>>, FederationClientError> {
        // `room_id` goes in a path segment via `Url` (percent-safe), exactly as
        // `get_missing_events` does — ruma's `RoomId` localpart isn't
        // URL-validated. No trailing slash on the base (`push` appends a
        // segment).
        info!(target: "neutrino_http", %dest, %room_id, limit, seeds = seeds.len(), "outbound GET /_matrix/federation/v1/backfill");
        let mut url = Url::parse(&format!(
            "{}/_matrix/federation/v1/backfill",
            self.base_url(dest)
        ))
        .map_err(|_| FederationClientError::InvalidUrl)?;
        url.path_segments_mut()
            .map_err(|()| FederationClientError::InvalidUrl)?
            .push(room_id.as_str());
        {
            let mut qp = url.query_pairs_mut();
            for s in seeds {
                qp.append_pair("v", s.as_str());
            }
            qp.append_pair("limit", &limit.to_string());
        }

        let resp = self
            .send(self.request(Method::GET, url, dest, None::<&Value>)?)
            .await?;
        if !resp.status().is_success() {
            return Err(non_2xx_error(resp, dest, "GET /backfill").await);
        }
        Ok(
            parse_2xx::<crate::federation::backfill::ResponseBody>(resp, dest, "GET /backfill")
                .await?
                .pdus,
        )
    }

    /// `GET http://{dest}/_matrix/federation/v1/make_join/{room}/{user}?ver={ver}`
    /// — request a membership-event template from the resident server (the
    /// first half of the join handshake). Returns the template + the room's
    /// version. We send a single `ver` (the only version we support).
    pub(crate) async fn make_join(
        &self,
        dest: &ServerName,
        room_id: &RoomId,
        user_id: &UserId,
        vers: &[&str],
    ) -> Result<MakeJoinResponse, FederationClientError> {
        info!(target: "neutrino_http", %dest, %room_id, %user_id, "outbound GET /_matrix/federation/v1/make_join");
        let mut url = Url::parse(&format!(
            "{}/_matrix/federation/v1/make_join",
            self.base_url(dest)
        ))
        .map_err(|_| FederationClientError::InvalidUrl)?;
        url.path_segments_mut()
            .map_err(|()| FederationClientError::InvalidUrl)?
            .push(room_id.as_str())
            .push(user_id.as_str());
        // Repeated `ver` — the spec's shape. Every version we understand is
        // offered, not just the one we create rooms under: a room created
        // before a medium's cut-over is still joinable.
        for ver in vers {
            url.query_pairs_mut().append_pair("ver", ver);
        }

        let resp = self
            .send(self.request(Method::GET, url, dest, None::<&Value>)?)
            .await?;
        if !resp.status().is_success() {
            return Err(non_2xx_error(resp, dest, "GET /make_join").await);
        }
        parse_2xx::<MakeJoinResponse>(resp, dest, "GET /make_join").await
    }

    /// `PUT http://{dest}/_matrix/federation/v2/send_join/{room}/{event_id}`
    /// carrying the completed membership `event` — the second half of the join
    /// handshake. Returns the MSC4242 `{ state_dag, timeline, event }` response.
    pub(crate) async fn send_join(
        &self,
        dest: &ServerName,
        room_id: &RoomId,
        event_id: &EventId,
        event: &RawJsonValue,
    ) -> Result<SendJoinResponse, FederationClientError> {
        info!(target: "neutrino_http", %dest, %room_id, %event_id, "outbound PUT /_matrix/federation/v2/send_join");
        let mut url = Url::parse(&format!(
            "{}/_matrix/federation/v2/send_join",
            self.base_url(dest)
        ))
        .map_err(|_| FederationClientError::InvalidUrl)?;
        url.path_segments_mut()
            .map_err(|()| FederationClientError::InvalidUrl)?
            .push(room_id.as_str())
            .push(event_id.as_str());

        let resp = self
            .send(self.request(Method::PUT, url, dest, Some(&event))?)
            .await?;
        if !resp.status().is_success() {
            return Err(non_2xx_error(resp, dest, "PUT /send_join").await);
        }
        parse_2xx::<SendJoinResponse>(resp, dest, "PUT /send_join").await
    }

    /// `PUT http://{dest}/_matrix/federation/v2/invite/{room}/{event_id}`
    /// carrying the **v2 request envelope** `{ event, room_version,
    /// invite_room_state }` (the v2 endpoint wraps the PDU; v1's bare event is
    /// not used). `invite_room_state` is the stripped state for the invitee to
    /// render the room. Returns the peer's copy of the event (`{ event }`),
    /// co-signed by the invitee server in signed mode.
    pub(crate) async fn invite(
        &self,
        dest: &ServerName,
        room_id: &RoomId,
        event_id: &EventId,
        event: &RawJsonValue,
        room_version: &str,
        invite_room_state: &[Raw<AnyStrippedStateEvent>],
    ) -> Result<InviteResponse, FederationClientError> {
        info!(target: "neutrino_http", %dest, %room_id, %event_id, "outbound PUT /_matrix/federation/v2/invite");
        let mut url = Url::parse(&format!(
            "{}/_matrix/federation/v2/invite",
            self.base_url(dest)
        ))
        .map_err(|_| FederationClientError::InvalidUrl)?;
        url.path_segments_mut()
            .map_err(|()| FederationClientError::InvalidUrl)?
            .push(room_id.as_str())
            .push(event_id.as_str());

        let body = InviteRequest {
            event,
            room_version,
            invite_room_state,
        };
        let resp = self
            .send(self.request(Method::PUT, url, dest, Some(&body))?)
            .await?;
        if !resp.status().is_success() {
            return Err(non_2xx_error(resp, dest, "PUT /invite").await);
        }
        parse_2xx::<InviteResponse>(resp, dest, "PUT /invite").await
    }

    /// `GET http://{dest}/_matrix/federation/v1/make_leave/{room}/{user}` —
    /// request a leave/rejection template from the resident (the first half of
    /// the leave handshake; used by us to reject an invite). Returns the
    /// template and the room's version. Unlike `make_join` there is no `ver`
    /// query parameter: the spec defines room-version negotiation for
    /// `make_join` only, and a user must always be able to depart a room. The
    /// resident's stated version is checked by the caller instead.
    pub(crate) async fn make_leave(
        &self,
        dest: &ServerName,
        room_id: &RoomId,
        user_id: &UserId,
    ) -> Result<MakeLeaveResponse, FederationClientError> {
        info!(target: "neutrino_http", %dest, %room_id, %user_id, "outbound GET /_matrix/federation/v1/make_leave");
        let mut url = Url::parse(&format!(
            "{}/_matrix/federation/v1/make_leave",
            self.base_url(dest)
        ))
        .map_err(|_| FederationClientError::InvalidUrl)?;
        url.path_segments_mut()
            .map_err(|()| FederationClientError::InvalidUrl)?
            .push(room_id.as_str())
            .push(user_id.as_str());

        let resp = self
            .send(self.request(Method::GET, url, dest, None::<&Value>)?)
            .await?;
        if !resp.status().is_success() {
            return Err(non_2xx_error(resp, dest, "GET /make_leave").await);
        }
        parse_2xx::<MakeLeaveResponse>(resp, dest, "GET /make_leave").await
    }

    /// `PUT http://{dest}/_matrix/federation/v2/send_leave/{room}/{event_id}`
    /// carrying the completed leave `event` — the second half of the leave
    /// handshake. The v2 response is an empty object and carries no state, so it
    /// is ignored: `Ok(())` on any 2xx.
    pub(crate) async fn send_leave(
        &self,
        dest: &ServerName,
        room_id: &RoomId,
        event_id: &EventId,
        event: &RawJsonValue,
    ) -> Result<(), FederationClientError> {
        info!(target: "neutrino_http", %dest, %room_id, %event_id, "outbound PUT /_matrix/federation/v2/send_leave");
        let mut url = Url::parse(&format!(
            "{}/_matrix/federation/v2/send_leave",
            self.base_url(dest)
        ))
        .map_err(|_| FederationClientError::InvalidUrl)?;
        url.path_segments_mut()
            .map_err(|()| FederationClientError::InvalidUrl)?
            .push(room_id.as_str())
            .push(event_id.as_str());

        let resp = self
            .send(self.request(Method::PUT, url, dest, Some(&event))?)
            .await?;
        if !resp.status().is_success() {
            return Err(non_2xx_error(resp, dest, "PUT /send_leave").await);
        }
        Ok(())
    }

    /// `GET http://{dest}/_matrix/federation/v1/make_knock/{room}/{user}?ver={ver}`
    /// — request a knock template from the resident (the first half of the
    /// knock handshake). Version negotiation is as [`Self::make_join`].
    pub(crate) async fn make_knock(
        &self,
        dest: &ServerName,
        room_id: &RoomId,
        user_id: &UserId,
        vers: &[&str],
    ) -> Result<MakeKnockResponse, FederationClientError> {
        info!(target: "neutrino_http", %dest, %room_id, %user_id, "outbound GET /_matrix/federation/v1/make_knock");
        let mut url = Url::parse(&format!(
            "{}/_matrix/federation/v1/make_knock",
            self.base_url(dest)
        ))
        .map_err(|_| FederationClientError::InvalidUrl)?;
        url.path_segments_mut()
            .map_err(|()| FederationClientError::InvalidUrl)?
            .push(room_id.as_str())
            .push(user_id.as_str());
        for ver in vers {
            url.query_pairs_mut().append_pair("ver", ver);
        }

        let resp = self
            .send(self.request(Method::GET, url, dest, None::<&Value>)?)
            .await?;
        if !resp.status().is_success() {
            return Err(non_2xx_error(resp, dest, "GET /make_knock").await);
        }
        parse_2xx::<MakeKnockResponse>(resp, dest, "GET /make_knock").await
    }

    /// `PUT http://{dest}/_matrix/federation/v1/send_knock/{room}/{event_id}`
    /// carrying the completed knock `event` — the second half of the knock
    /// handshake. Returns the resident's stripped `knock_room_state`.
    pub(crate) async fn send_knock(
        &self,
        dest: &ServerName,
        room_id: &RoomId,
        event_id: &EventId,
        event: &RawJsonValue,
    ) -> Result<SendKnockResponse, FederationClientError> {
        info!(target: "neutrino_http", %dest, %room_id, %event_id, "outbound PUT /_matrix/federation/v1/send_knock");
        let mut url = Url::parse(&format!(
            "{}/_matrix/federation/v1/send_knock",
            self.base_url(dest)
        ))
        .map_err(|_| FederationClientError::InvalidUrl)?;
        url.path_segments_mut()
            .map_err(|()| FederationClientError::InvalidUrl)?
            .push(room_id.as_str())
            .push(event_id.as_str());

        let resp = self
            .send(self.request(Method::PUT, url, dest, Some(&event))?)
            .await?;
        if !resp.status().is_success() {
            return Err(non_2xx_error(resp, dest, "PUT /send_knock").await);
        }
        parse_2xx::<SendKnockResponse>(resp, dest, "PUT /send_knock").await
    }
}

/// Drain a non-2xx federation response into a [`FederationClientError::Status`],
/// logging the peer's response **body** first. Without this the peer's Matrix
/// `{errcode,error}` (the actual reason it rejected) is discarded and an
/// operator debugging the failure sees only a bare status code. `endpoint` is a
/// short label (e.g. `"PUT /send_join"`) for the log line.
async fn non_2xx_error(
    resp: reqwest::Response,
    dest: &ServerName,
    endpoint: &str,
) -> FederationClientError {
    let status = resp.status().as_u16();
    // `text()` consumes `resp`, which we are discarding anyway. A body-read
    // failure degrades to an empty body (logged as `body=""`) — the status is
    // what matters.
    let body = resp.text().await.unwrap_or_default();
    let errcode = serde_json::from_str::<MatrixErrorBody>(&body)
        .ok()
        .map(|b| b.errcode);
    let body: String = body.chars().take(BODY_LOG_LIMIT).collect();
    warn!(target: "neutrino_http", %dest, endpoint, status, %body, "federation peer returned non-2xx");
    FederationClientError::Status(status, errcode)
}

/// The `errcode` of a Matrix error response body.
#[derive(Deserialize)]
struct MatrixErrorBody {
    errcode: String,
}

/// Deserialize a 2xx federation response body, logging the parse error on
/// failure. A peer that answers `200` with a malformed/unexpected body otherwise
/// surfaces as an indistinguishable [`FederationClientError::Transport`] with no
/// record of *what* failed to parse; the `{:?}` rendering of the reqwest error
/// carries the underlying serde detail (e.g. a missing field).
async fn parse_2xx<T: DeserializeOwned>(
    resp: reqwest::Response,
    dest: &ServerName,
    endpoint: &str,
) -> Result<T, FederationClientError> {
    resp.json::<T>().await.map_err(|e| {
        warn!(target: "neutrino_http", %dest, endpoint, error = ?e, "federation peer returned an unparseable 2xx body");
        e.into()
    })
}

/// The v2 `/invite` request envelope (mirror of the inbound
/// `invite::InviteRequestBody`): the PDU plus the room version and the stripped
/// `invite_room_state` for the invitee to render the room.
#[derive(Serialize)]
struct InviteRequest<'a> {
    event: &'a RawJsonValue,
    room_version: &'a str,
    invite_room_state: &'a [Raw<AnyStrippedStateEvent>],
}

/// Deserialized `make_join` response (mirror of the inbound
/// `make_join::ResponseBody`). The `event` is the unsigned template.
#[derive(Deserialize)]
pub(crate) struct MakeJoinResponse {
    pub(crate) event: Box<RawJsonValue>,
    pub(crate) room_version: String,
}

/// Deserialized `send_join` (v2) response — MSC4242 shape (mirror of the
/// inbound `send_join::ResponseBody`). `auth_chain` / `state` are never present
/// and never read.
#[derive(Deserialize)]
pub(crate) struct SendJoinResponse {
    #[serde(default)]
    pub(crate) state_dag: Vec<Box<RawJsonValue>>,
    #[serde(default)]
    pub(crate) timeline: Vec<Box<RawJsonValue>>,
    pub(crate) event: Box<RawJsonValue>,
}

/// Deserialized `/invite` (v2) response (mirror of the inbound
/// `invite::ResponseBody`): the invitee server's copy of the event.
#[derive(Deserialize)]
pub(crate) struct InviteResponse {
    pub(crate) event: Box<RawJsonValue>,
}

/// Deserialized `make_leave` response (mirror of the inbound
/// `make_leave::ResponseBody`). The `event` is the unsigned leave template.
/// Structurally identical to [`MakeJoinResponse`], kept distinct per the
/// one-mirror-per-endpoint convention.
#[derive(Deserialize)]
pub(crate) struct MakeLeaveResponse {
    pub(crate) event: Box<RawJsonValue>,
    pub(crate) room_version: String,
}

/// Deserialized `make_knock` response (mirror of the inbound
/// `make_knock::ResponseBody`).
#[derive(Deserialize)]
pub(crate) struct MakeKnockResponse {
    pub(crate) event: Box<RawJsonValue>,
    pub(crate) room_version: String,
}

/// Deserialized `send_knock` response (mirror of the inbound
/// `send_knock::ResponseBody`).
#[derive(Deserialize)]
pub(crate) struct SendKnockResponse {
    #[serde(default)]
    pub(crate) knock_room_state: Vec<Box<RawJsonValue>>,
}

/// Map the reqwest-backed client error onto the engine's neutral
/// [`TransportError`] at the port boundary: status codes pass through (the
/// sender still distinguishes 4xx from 5xx), everything else collapses to a
/// rendered `Transient` so `reqwest::Error` never escapes into `neutrino-engine`.
impl From<FederationClientError> for TransportError {
    fn from(e: FederationClientError) -> Self {
        match e {
            FederationClientError::Status(code, _) => TransportError::Status(code),
            other => TransportError::Transient(other.to_string()),
        }
    }
}

/// Outbound-delivery port. Delegates to the inherent
/// [`FederationClient::send_transaction`] (disambiguated by the explicit path,
/// since the trait method shares its name) and maps the error.
#[async_trait::async_trait]
impl FederationTransport for FederationClient {
    async fn send_transaction(
        &self,
        dest: &ServerName,
        txn_id: &str,
        pdus: &[Box<RawJsonValue>],
        forward_extremities: &BTreeMap<OwnedRoomId, ForwardExtremities>,
    ) -> Result<BTreeMap<OwnedRoomId, ForwardExtremities>, TransportError> {
        FederationClient::send_transaction(self, dest, txn_id, pdus, forward_extremities)
            .await
            .map_err(TransportError::from)
    }

    /// Only the lb egress can share a transmission, and only unsigned: an
    /// `X-Matrix` signature covers `destination`.
    fn supports_groups(&self) -> bool {
        self.egress.is_some() && self.signer.is_none()
    }

    async fn send_group_transaction(
        &self,
        dest: &ServerName,
        txn_id: &str,
        pdus: &[Box<RawJsonValue>],
        forward_extremities: &BTreeMap<OwnedRoomId, ForwardExtremities>,
        group_size: usize,
    ) -> Result<BTreeMap<OwnedRoomId, ForwardExtremities>, TransportError> {
        self.put_transaction(dest, txn_id, pdus, forward_extremities, Some(group_size))
            .await
            .map_err(TransportError::from)
    }
}

/// [`FederationClient::get_missing_events`] with MSC4242 `state_dag: true`.
pub(crate) struct ReqwestFetcher {
    client: Arc<FederationClient>,
}

impl ReqwestFetcher {
    pub(crate) fn new(client: Arc<FederationClient>) -> Self {
        Self { client }
    }
}

#[async_trait::async_trait]
impl MissingEventsFetcher for ReqwestFetcher {
    async fn fetch(
        &self,
        q: MissingEventsQuery<'_>,
    ) -> Result<Vec<Box<RawJsonValue>>, TransportError> {
        self.client
            .get_missing_events(
                q.origin,
                q.room_id,
                q.latest,
                q.earliest,
                q.limit,
                q.state_dag,
                q.include_latest_events,
            )
            .await
            .map_err(TransportError::from)
    }
}

/// Outbound transaction body. Borrows everything — no clones on the send path.
///
/// `origin` and `origin_server_ts` are deliberately **not** sent, despite being
/// required by the v1.18 spec's `Transaction` schema. Both are vestigial: the
/// sending server is already carried (network-attested) by the `X-Matrix`
/// header, and nothing on the receiving side reads a per-transaction timestamp —
/// each PDU carries its own `origin_server_ts`. See
/// <https://github.com/matrix-org/matrix-spec/issues/374>: the fields are
/// redundant and the spec text is what needs updating, so omitting them costs
/// nothing functionally and saves bytes on a bandwidth-constrained link.
#[derive(Serialize)]
struct TransactionRequest<'a> {
    pdus: &'a [Box<RawJsonValue>],
    /// EDUs are out of scope (see the crate root), so this is always empty in
    /// practice — kept as a field so a future EDU sender has the plumbing.
    /// Omitted when empty rather than sent as a `[]` nobody reads.
    #[serde(skip_serializing_if = "<[_]>::is_empty")]
    edus: &'a [Box<RawJsonValue>],
    /// Anti-entropy: our per-room forward extremities. Omitted when empty so a
    /// transaction with nothing to advertise keeps the legacy wire shape.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    forward_extremities: &'a BTreeMap<OwnedRoomId, ForwardExtremities>,
}

/// Deserialized `/send` transaction response. The per-PDU `pdus` verdicts are
/// ignored (advisory); only the anti-entropy `forward_extremities` advertisement
/// is read. `#[serde(default)]` lets a legacy `{ "pdus": {} }` body decode with
/// no heads.
#[derive(Deserialize)]
struct TransactionResponse {
    #[serde(default)]
    forward_extremities: BTreeMap<OwnedRoomId, ForwardExtremities>,
}

/// Outbound `/get_missing_events` request body. Mirrors the inbound
/// `RequestBody` (`get_missing_events.rs`): `min_depth` is omitted (optional,
/// and the peer ignores it). `state_dag` (MSC4242) is always sent by our one
/// caller (the gap-fill fetcher) but is a field rather than hard-coded so the
/// wire shape stays explicit.
#[derive(Serialize)]
struct MissingEventsRequest<'a> {
    earliest_events: &'a [OwnedEventId],
    latest_events: &'a [OwnedEventId],
    limit: u32,
    #[serde(flatten)]
    state_dag: StateDagFlag,
    /// Anti-entropy: ask the peer to also return the `latest_events` it holds.
    include_latest_events: bool,
}

#[cfg(test)]
mod tests;
