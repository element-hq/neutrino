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
mod tests {
    use std::sync::{Arc, Mutex};

    use axum::{
        Json, Router,
        extract::Path,
        http::StatusCode,
        routing::{post, put},
    };
    use ruma::{OwnedRoomId, event_id, room_id};
    use serde_json::{Value, json};

    use super::*;
    use crate::test_support::{dead_peer, spawn_stub};
    use neutrino_engine::TxnIdGen;

    fn raw(json_str: &str) -> Box<RawJsonValue> {
        RawJsonValue::from_string(json_str.to_owned()).unwrap()
    }

    // Through the egress a numeric server name must reach lb verbatim, not as
    // `http`'s IPv4 reading of it.
    #[tokio::test]
    async fn egress_receives_numeric_server_names_verbatim() {
        use neutrino_lb::transport::{WireClient, WireError, WireRequest, WireResponse};

        #[derive(Default)]
        struct Dests(Mutex<Vec<String>>);

        #[async_trait::async_trait]
        impl WireClient for Dests {
            async fn send(&self, req: WireRequest) -> Result<WireResponse, WireError> {
                self.0.lock().unwrap().push(req.dest);
                Ok(WireResponse {
                    body: neutrino_lb::codec::json_to_cbor(b"{}").unwrap(),
                    ..Default::default()
                })
            }
        }

        let dests = Arc::new(Dests::default());
        let egress =
            neutrino_lb::Egress::new(dests.clone(), Arc::new(neutrino_lb::DirectResolver), None);
        let client = FederationClient::new("origin".to_owned(), None).with_egress(Some(egress));
        for name in ["0104", "0189", "0104:5683"] {
            let dest = <&ServerName>::try_from(name).unwrap();
            client
                .send_transaction(dest, "t", &[], &BTreeMap::new())
                .await
                .expect("send");
        }
        assert_eq!(*dests.0.lock().unwrap(), ["0104", "0189", "0104:5683"]);
    }

    #[tokio::test]
    async fn send_transaction_puts_to_correct_path_and_body() {
        let captured: Arc<Mutex<Option<(String, Value)>>> = Arc::new(Mutex::new(None));
        let cap = captured.clone();
        let app = Router::new().route(
            "/_matrix/federation/v1/send/{txn}",
            put(move |Path(txn): Path<String>, body: Json<Value>| {
                let cap = cap.clone();
                async move {
                    *cap.lock().unwrap() = Some((txn, body.0));
                    Json(json!({ "pdus": {} }))
                }
            }),
        );
        let dest = spawn_stub(app).await;

        let client = FederationClient::new("local.test".to_owned(), None);
        let pdus = [raw(r#"{"n":1}"#), raw(r#"{"n":2}"#)];
        client
            .send_transaction(&dest, "txn-1", &pdus, &BTreeMap::new())
            .await
            .unwrap();

        let (txn, body) = captured
            .lock()
            .unwrap()
            .clone()
            .expect("stub got a request");
        assert_eq!(txn, "txn-1");
        // PDU order is preserved on the wire.
        assert_eq!(body["pdus"][0]["n"], 1);
        assert_eq!(body["pdus"][1]["n"], 2);
        // The payload carries nothing but the PDUs: no `edus: []` (we never send
        // EDUs), and no `origin`/`origin_server_ts` (vestigial — see
        // `TransactionRequest`). Every byte counts on a low-bandwidth link.
        let keys: Vec<&String> = body.as_object().expect("object body").keys().collect();
        assert_eq!(keys, vec!["pdus"], "trimmed payload: {body}");
    }

    // Signed mode: the header gains `key`/`sig`, the signature being over the
    // canonical `{method, uri, origin, destination, content}` — recomputed
    // here from what the stub received. Trusted mode sends exactly the old
    // two-field header.
    #[tokio::test]
    async fn x_matrix_is_signed_only_with_a_signer() {
        let seen: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let cap = seen.clone();
        let app = Router::new().route(
            "/_matrix/federation/v1/send/{txn}",
            put(move |headers: axum::http::HeaderMap| {
                let cap = cap.clone();
                async move {
                    let auth = headers[reqwest::header::AUTHORIZATION]
                        .to_str()
                        .unwrap()
                        .to_owned();
                    cap.lock().unwrap().push(auth);
                    Json(json!({}))
                }
            }),
        );
        let dest = spawn_stub(app).await;
        let pdu = raw(r#"{"n":1}"#);

        let unsigned = FederationClient::new("local.test".to_owned(), None);
        unsigned
            .send_transaction(&dest, "t1", std::slice::from_ref(&pdu), &BTreeMap::new())
            .await
            .unwrap();
        assert_eq!(
            seen.lock().unwrap()[0],
            format!("X-Matrix origin=\"local.test\",destination=\"{dest}\"")
        );

        let signer = Arc::new(EventSigner::new(&[9u8; 32], "local.test"));
        let signed =
            FederationClient::new("local.test".to_owned(), None).with_signer(Some(signer.clone()));
        signed
            .send_transaction(&dest, "t2", std::slice::from_ref(&pdu), &BTreeMap::new())
            .await
            .unwrap();
        let header = seen.lock().unwrap()[1].clone();
        let body = serde_json::to_value(TransactionRequest {
            pdus: std::slice::from_ref(&pdu),
            edus: &[],
            forward_extremities: &BTreeMap::new(),
        })
        .unwrap();
        let expected_sig = signer.sign_request(
            "PUT",
            "/_matrix/federation/v1/send/t2",
            dest.as_str(),
            Some(CanonicalJsonValue::try_from(body).unwrap()),
        );
        assert_eq!(
            header,
            format!(
                "X-Matrix origin=\"local.test\",destination=\"{dest}\",key=\"{SIGNING_KEY_ID}\",sig=\"{expected_sig}\""
            )
        );
    }

    #[tokio::test]
    async fn only_a_group_send_carries_the_group_header() {
        let seen: Arc<Mutex<Vec<Option<String>>>> = Arc::new(Mutex::new(Vec::new()));
        let cap = seen.clone();
        let app = Router::new().route(
            "/_matrix/federation/v1/send/{txn}",
            put(move |headers: axum::http::HeaderMap| {
                let cap = cap.clone();
                async move {
                    let group = headers
                        .get(GROUP_HEADER)
                        .map(|v| v.to_str().unwrap().to_owned());
                    cap.lock().unwrap().push(group);
                    Json(json!({}))
                }
            }),
        );
        let dest = spawn_stub(app).await;
        let client = FederationClient::new("local.test".to_owned(), None);
        let pdu = raw(r#"{"n":1}"#);
        let pdus = std::slice::from_ref(&pdu);

        FederationTransport::send_transaction(&client, &dest, "t1", pdus, &BTreeMap::new())
            .await
            .unwrap();
        client
            .send_group_transaction(&dest, "t2", pdus, &BTreeMap::new(), 3)
            .await
            .unwrap();

        assert_eq!(*seen.lock().unwrap(), vec![None, Some("3".to_owned())]);
    }

    #[test]
    fn supports_groups_only_through_the_egress_and_unsigned() {
        let egress = || {
            Some(neutrino_lb::Egress::new(
                Arc::new(neutrino_lb::transport::http::HttpWireClient::new()),
                Arc::new(neutrino_lb::DirectResolver),
                None,
            ))
        };
        let signer = || Some(Arc::new(EventSigner::new(&[9u8; 32], "local.test")));
        let client =
            |egress| FederationClient::new("local.test".to_owned(), None).with_egress(egress);

        assert!(client(egress()).supports_groups());
        assert!(!client(egress()).with_signer(signer()).supports_groups());
        assert!(!client(None).supports_groups());
        assert!(!client(None).with_signer(signer()).supports_groups());
    }

    #[tokio::test]
    async fn send_transaction_surfaces_non_2xx_as_status_error() {
        let app = Router::new().route(
            "/_matrix/federation/v1/send/{txn}",
            put(|| async { (StatusCode::INTERNAL_SERVER_ERROR, "boom") }),
        );
        let dest = spawn_stub(app).await;

        let client = FederationClient::new("local.test".to_owned(), None);
        let pdu = raw("{}");
        let err = client
            .send_transaction(&dest, "t", std::slice::from_ref(&pdu), &BTreeMap::new())
            .await
            .unwrap_err();
        assert!(
            matches!(err, FederationClientError::Status(500, _)),
            "got {err:?}"
        );
    }

    #[tokio::test]
    async fn get_missing_events_posts_request_and_parses_events() {
        let captured: Arc<Mutex<Option<(String, Value)>>> = Arc::new(Mutex::new(None));
        let cap = captured.clone();
        let app = Router::new().route(
            "/_matrix/federation/v1/get_missing_events/{room}",
            post(move |Path(room): Path<String>, body: Json<Value>| {
                let cap = cap.clone();
                async move {
                    *cap.lock().unwrap() = Some((room, body.0));
                    Json(json!({ "events": [ {"a": 1}, {"b": 2} ] }))
                }
            }),
        );
        let dest = spawn_stub(app).await;

        let client = FederationClient::new("local.test".to_owned(), None);
        let room: OwnedRoomId = room_id!("!room:example.org").to_owned();
        let latest = vec![event_id!("$late:example.org").to_owned()];
        let earliest = vec![event_id!("$early:example.org").to_owned()];

        let events = client
            .get_missing_events(&dest, &room, &latest, &earliest, 5, true, false)
            .await
            .unwrap();
        // Count, content, and order (oldest-first) all preserved.
        assert_eq!(events.len(), 2);
        let parsed: Vec<Value> = events
            .iter()
            .map(|e| serde_json::from_str(e.get()).unwrap())
            .collect();
        assert_eq!(parsed[0]["a"], 1);
        assert_eq!(parsed[1]["b"], 2);

        let (room_in, body) = captured
            .lock()
            .unwrap()
            .clone()
            .expect("stub got a request");
        assert_eq!(room_in, room.as_str());
        assert_eq!(body["limit"], 5);
        assert_eq!(body["latest_events"][0], "$late:example.org");
        assert_eq!(body["earliest_events"][0], "$early:example.org");
    }

    #[tokio::test]
    async fn get_missing_events_surfaces_non_2xx_as_status_error() {
        let app = Router::new().route(
            "/_matrix/federation/v1/get_missing_events/{room}",
            post(|| async { StatusCode::NOT_FOUND }),
        );
        let dest = spawn_stub(app).await;

        let client = FederationClient::new("local.test".to_owned(), None);
        let room: OwnedRoomId = room_id!("!room:example.org").to_owned();
        let err = client
            .get_missing_events(&dest, &room, &[], &[], 10, true, false)
            .await
            .unwrap_err();
        assert!(
            matches!(err, FederationClientError::Status(404, _)),
            "got {err:?}"
        );
    }

    #[tokio::test]
    async fn backfill_builds_url_and_parses_pdus() {
        // Capture the (room path segment, raw query) the stub receives so we can
        // assert the repeated `v` seeds + `limit` made it onto the wire.
        let captured: Arc<Mutex<Option<(String, String)>>> = Arc::new(Mutex::new(None));
        let cap = captured.clone();
        let app = Router::new().route(
            "/_matrix/federation/v1/backfill/{room}",
            axum::routing::get(
                move |Path(room): Path<String>,
                      axum::extract::RawQuery(q): axum::extract::RawQuery| {
                    let cap = cap.clone();
                    async move {
                        *cap.lock().unwrap() = Some((room, q.unwrap_or_default()));
                        Json(json!({
                            "origin": "hs1",
                            "origin_server_ts": 0,
                            "pdus": [ {"type": "m.room.message", "content": {"body": "old"}} ]
                        }))
                    }
                },
            ),
        );
        let dest = spawn_stub(app).await;

        let client = FederationClient::new("local.test".to_owned(), None);
        let room: OwnedRoomId = room_id!("!room:example.org").to_owned();
        let seeds = vec![
            event_id!("$seed1:example.org").to_owned(),
            event_id!("$seed2:example.org").to_owned(),
        ];

        let pdus = client.backfill(&dest, &room, &seeds, 10).await.unwrap();
        // The envelope's `pdus` is returned, parsed and order-preserved.
        assert_eq!(pdus.len(), 1);
        let parsed: Value = serde_json::from_str(pdus[0].get()).unwrap();
        assert_eq!(parsed["content"]["body"], "old");

        let (room_in, query) = captured
            .lock()
            .unwrap()
            .clone()
            .expect("stub got a request");
        assert_eq!(room_in, room.as_str());
        // Each seed appears as its own `v` pair, plus `limit`.
        assert!(
            query.contains("v=%24seed1%3Aexample.org"),
            "missing first seed: {query}"
        );
        assert!(
            query.contains("v=%24seed2%3Aexample.org"),
            "missing second seed: {query}"
        );
        assert!(query.contains("limit=10"), "missing limit: {query}");
    }

    #[tokio::test]
    async fn backfill_surfaces_non_2xx_as_status_error() {
        let app = Router::new().route(
            "/_matrix/federation/v1/backfill/{room}",
            axum::routing::get(|| async { StatusCode::NOT_FOUND }),
        );
        let dest = spawn_stub(app).await;

        let client = FederationClient::new("local.test".to_owned(), None);
        let room: OwnedRoomId = room_id!("!room:example.org").to_owned();
        let err = client.backfill(&dest, &room, &[], 10).await.unwrap_err();
        assert!(
            matches!(err, FederationClientError::Status(404, _)),
            "got {err:?}"
        );
    }

    #[test]
    fn txn_id_gen_is_monotonic_and_prefixed() {
        let g = TxnIdGen::new(42);
        assert_eq!(g.next_id(), "42-0");
        assert_eq!(g.next_id(), "42-1");
        assert_eq!(g.next_id(), "42-2");
    }

    #[test]
    fn txn_id_gen_concurrent_ids_are_unique() {
        use std::collections::HashSet;
        // The whole point of the `AtomicU64` is concurrent senders; pin it.
        let idgen = Arc::new(TxnIdGen::new(7));
        let handles: Vec<_> = (0..8)
            .map(|_| {
                let g = idgen.clone();
                std::thread::spawn(move || (0..1000).map(|_| g.next_id()).collect::<Vec<_>>())
            })
            .collect();
        let mut all = HashSet::new();
        for h in handles {
            for id in h.join().unwrap() {
                assert!(all.insert(id), "duplicate txn id under concurrency");
            }
        }
        assert_eq!(all.len(), 8 * 1000);
    }

    #[tokio::test]
    async fn send_transaction_connection_refused_is_transport_error() {
        // A port nothing is listening on → connect fails.
        let dest = dead_peer().await;

        let client = FederationClient::new("local.test".to_owned(), None);
        let pdu = raw("{}");
        let err = client
            .send_transaction(&dest, "t", std::slice::from_ref(&pdu), &BTreeMap::new())
            .await
            .unwrap_err();
        assert!(
            matches!(err, FederationClientError::Transport(_)),
            "got {err:?}"
        );
    }

    #[tokio::test]
    async fn get_missing_events_empty_body_yields_empty_vec() {
        // A 2xx `{}` (no `events` key) decodes to an empty vec via
        // `#[serde(default)]` — "the peer gave us nothing new".
        let app = Router::new().route(
            "/_matrix/federation/v1/get_missing_events/{room}",
            post(|| async { Json(json!({})) }),
        );
        let dest = spawn_stub(app).await;

        let client = FederationClient::new("local.test".to_owned(), None);
        let room: OwnedRoomId = room_id!("!room:example.org").to_owned();
        let events = client
            .get_missing_events(&dest, &room, &[], &[], 10, true, false)
            .await
            .unwrap();
        assert!(events.is_empty());
    }

    #[tokio::test]
    async fn get_missing_events_malformed_body_is_transport_error() {
        // A 2xx with a non-JSON body fails to deserialize → `Transport`.
        let app = Router::new().route(
            "/_matrix/federation/v1/get_missing_events/{room}",
            post(|| async { "not json at all" }),
        );
        let dest = spawn_stub(app).await;

        let client = FederationClient::new("local.test".to_owned(), None);
        let room: OwnedRoomId = room_id!("!room:example.org").to_owned();
        let err = client
            .get_missing_events(&dest, &room, &[], &[], 10, true, false)
            .await
            .unwrap_err();
        assert!(
            matches!(err, FederationClientError::Transport(_)),
            "got {err:?}"
        );
    }

    /// The client's serialized request bodies must satisfy the *real* inbound
    /// parsers — the lax `Json<Value>` stubs above can't catch field-name drift
    /// between the two federation halves, but this does.
    #[test]
    fn outbound_bodies_round_trip_through_inbound_parsers() {
        use crate::federation::get_missing_events::RequestBody;
        use crate::federation::send::TransactionBody;

        let pdu = raw(r#"{"type":"m.room.message"}"#);
        let fes = BTreeMap::new();
        let txn = TransactionRequest {
            pdus: std::slice::from_ref(&pdu),
            edus: &[],
            forward_extremities: &fes,
        };
        let txn_json = serde_json::to_value(&txn).unwrap();
        let _: TransactionBody =
            serde_json::from_value(txn_json).expect("inbound /send parses the client's body");

        let latest = vec![event_id!("$l:example.org").to_owned()];
        let earliest = vec![event_id!("$e:example.org").to_owned()];
        let req = MissingEventsRequest {
            earliest_events: &earliest,
            latest_events: &latest,
            limit: 7,
            state_dag: StateDagFlag(true),
            include_latest_events: true,
        };
        let req_json = serde_json::to_value(&req).unwrap();
        let _: RequestBody = serde_json::from_value(req_json)
            .expect("inbound /get_missing_events parses the client's body");
    }

    /// The anti-entropy `forward_extremities` advertisement must round-trip
    /// across the two hand-rolled halves: the outbound `TransactionRequest`'s
    /// field has to parse on the inbound `/send` (`send::TransactionBody`), and
    /// the inbound response's `forward_extremities` has to parse back into the
    /// outbound `TransactionResponse`. Catches field-name / shape drift.
    #[test]
    fn forward_extremities_round_trip_through_both_send_halves() {
        use crate::federation::send::TransactionBody;

        let room: OwnedRoomId = room_id!("!r:example.org").to_owned();
        let mut fes = BTreeMap::new();
        fes.insert(
            room.clone(),
            ForwardExtremities {
                timeline: vec![event_id!("$t:example.org").to_owned()],
                state: vec![event_id!("$s:example.org").to_owned()],
            },
        );

        // Request half: outbound body parses on the inbound handler.
        let pdu = raw(r#"{"type":"m.room.message"}"#);
        let txn = TransactionRequest {
            pdus: std::slice::from_ref(&pdu),
            edus: &[],
            forward_extremities: &fes,
        };
        let txn_json = serde_json::to_value(&txn).unwrap();
        assert_eq!(
            txn_json["forward_extremities"][room.as_str()]["state"][0],
            "$s:example.org"
        );
        let _: TransactionBody = serde_json::from_value(txn_json)
            .expect("inbound /send parses the client's forward_extremities");

        // Response half: an inbound-shaped response parses back into the client.
        let resp_json = json!({
            "pdus": {},
            "forward_extremities": {
                room.as_str(): { "timeline": ["$t:example.org"], "state": ["$s:example.org"] }
            }
        });
        let resp: TransactionResponse = serde_json::from_value(resp_json)
            .expect("client parses the inbound /send response forward_extremities");
        assert_eq!(
            resp.forward_extremities[&room].state[0],
            event_id!("$s:example.org")
        );

        // A legacy response (no field) decodes to an empty advertisement.
        let legacy: TransactionResponse =
            serde_json::from_value(json!({ "pdus": {} })).expect("legacy body parses");
        assert!(legacy.forward_extremities.is_empty());
    }
}
