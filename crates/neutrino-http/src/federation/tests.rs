//! End-to-end tests for the federation /get_missing_events endpoint.
//! Lives in src/ rather than tests/ so the test-only helpers
//! (`router_with_store`, `AppState::from_store`) can stay pub(crate).
//!
//! Two seeding paths:
//!
//! - **CSAPI seeding** (`/createRoom`, `/send/{type}/{txn}`) — used by tests
//!   that only need the existence/absence of events at the storage edge
//!   (bad-request paths, 404, unknown-IDs). Mirrors the pattern in
//!   `tests/e2e_sliding_sync.rs`.
//! - **Direct storage seeding** via [`build_seeded_router`] — used by tests
//!   that need a *non-flat* DAG. The CSAPI `/send` path only ever links
//!   events linearly onto the current heads, so it can't produce forks or
//!   other arbitrary shapes the DAG walker needs to traverse. These tests open
//!   a fresh `SqliteStore`, build chains with explicit `prev_events`, persist
//!   them via the trait, then mount the router on top with
//!   `router_with_store`.

#![cfg(test)]

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use neutrino_ctl::Config;
use neutrino_event::ROOM_VERSION_ID;
use neutrino_event::event_builder::EventBuilder;
use neutrino_store::{
    EventStore, FederationOutbox, Membership, OobMembershipStore, RoomStore, StagingStore,
    StateStore,
};
use neutrino_store_sqlite::SqliteStore;
use ruma::{OwnedEventId, OwnedRoomId, OwnedUserId, RoomId, ServerName};
use serde_json::value::RawValue as RawJsonValue;
use serde_json::{Value, json};
use tempfile::TempDir;
use tower::ServiceExt;

use crate::test_support::fresh_store;
use crate::{router, router_with_store, router_with_store_and_fetcher};
use neutrino_engine::{MissingEventsFetcher, MissingEventsQuery, TransportError};

/// The arguments one `fetch` call was made with, recorded so a test can assert
/// the gap-fill loop targets the right frontier / boundary / limit.
#[derive(Clone, Debug)]
struct FetchCall {
    latest: Vec<OwnedEventId>,
    earliest: Vec<OwnedEventId>,
    limit: u32,
    state_dag: bool,
}

/// Deterministic gap-fill [`MissingEventsFetcher`] for the inbound `/send`
/// tests. Returns a scripted outcome and records every call's arguments, so a
/// test can drive (and inspect) the staging gap-fill loop without any network.
struct StubFetcher {
    // Interior mutability so a test can seed the router with the stub, then set
    // the response *after* learning the real room/event ids from the seed.
    outcome: std::sync::Mutex<StubOutcome>,
    calls: std::sync::Mutex<Vec<FetchCall>>,
}

enum StubOutcome {
    /// `Ok(empty)` — the peer has nothing new (an unfillable gap).
    NoProgress,
    /// `Ok(events)` — return these raw PDUs (rebuilt from JSON) on every call.
    Events(Vec<String>),
    /// `Ok(batch)` per call, popped front-first; exhausted ⇒ `Ok(empty)`. Drives
    /// a multi-round gap-fill (peer dribbles ancestry a chunk at a time).
    Sequence(std::collections::VecDeque<Vec<String>>),
    /// `Err(Status(code))` — a peer HTTP failure.
    Error(u16),
    /// `Ok(batch)` per call, popped front-first; exhausted ⇒ `Err(Status(code))`.
    /// Drives a gap-fill that stages some ancestry and then hits a peer failure.
    SequenceThenError(std::collections::VecDeque<Vec<String>>, u16),
}

impl StubFetcher {
    fn no_progress() -> std::sync::Arc<Self> {
        Self::with(StubOutcome::NoProgress)
    }

    fn erroring(code: u16) -> std::sync::Arc<Self> {
        Self::with(StubOutcome::Error(code))
    }

    fn with(outcome: StubOutcome) -> std::sync::Arc<Self> {
        std::sync::Arc::new(Self {
            outcome: std::sync::Mutex::new(outcome),
            calls: std::sync::Mutex::new(Vec::new()),
        })
    }

    fn raws_of(events: &[&neutrino_event::Event]) -> Vec<String> {
        events.iter().map(|e| e.raw.get().to_owned()).collect()
    }

    /// Make subsequent `fetch` calls return these events (their canonical raw
    /// bytes), the same batch every call. Used after seeding.
    fn set_events(&self, events: &[&neutrino_event::Event]) {
        *self.outcome.lock().unwrap() = StubOutcome::Events(Self::raws_of(events));
    }

    /// Make `fetch` return each batch in turn (one per round). Used to drive a
    /// multi-round gap-fill where the peer reveals ancestry incrementally.
    fn set_sequence(&self, batches: Vec<Vec<&neutrino_event::Event>>) {
        let q = batches.iter().map(|b| Self::raws_of(b)).collect();
        *self.outcome.lock().unwrap() = StubOutcome::Sequence(q);
    }

    /// Like [`set_sequence`](Self::set_sequence), but once the batches run out
    /// every further `fetch` fails with HTTP `code`.
    fn set_sequence_then_error(&self, batches: Vec<Vec<&neutrino_event::Event>>, code: u16) {
        let q = batches.iter().map(|b| Self::raws_of(b)).collect();
        *self.outcome.lock().unwrap() = StubOutcome::SequenceThenError(q, code);
    }

    fn calls(&self) -> Vec<FetchCall> {
        self.calls.lock().unwrap().clone()
    }

    fn call_count(&self) -> usize {
        self.calls.lock().unwrap().len()
    }
}

#[async_trait::async_trait]
impl MissingEventsFetcher for StubFetcher {
    async fn fetch(
        &self,
        q: MissingEventsQuery<'_>,
    ) -> Result<Vec<Box<RawJsonValue>>, TransportError> {
        self.calls.lock().unwrap().push(FetchCall {
            latest: q.latest.to_vec(),
            earliest: q.earliest.to_vec(),
            limit: q.limit,
            state_dag: q.state_dag,
        });
        let rebuild = |jsons: &[String]| {
            jsons
                .iter()
                .map(|s| RawJsonValue::from_string(s.clone()).expect("stub pdu is valid JSON"))
                .collect()
        };
        match &mut *self.outcome.lock().unwrap() {
            StubOutcome::NoProgress => Ok(Vec::new()),
            StubOutcome::Events(jsons) => Ok(rebuild(jsons)),
            StubOutcome::Sequence(batches) => {
                Ok(batches.pop_front().map(|b| rebuild(&b)).unwrap_or_default())
            }
            StubOutcome::Error(code) => Err(TransportError::Status(*code)),
            StubOutcome::SequenceThenError(batches, code) => match batches.pop_front() {
                Some(b) => Ok(rebuild(&b)),
                None => Err(TransportError::Status(*code)),
            },
        }
    }
}

fn config() -> Config {
    Config {
        server_name: "example.org".to_string(),
        bind_addr: "127.0.0.1:0".to_string(),
        localpart: "alice".to_string(),
        ..Default::default()
    }
}

/// Build a router over a throwaway storage directory the test owns. The
/// returned `TempDir` MUST be held for the lifetime of the router — dropping
/// it deletes the database directory. Use this instead of `router(config())`
/// so each test gets an isolated DB rather than sharing `./neutrino.db`.
async fn test_router() -> (axum::Router, tempfile::TempDir) {
    let tmp = tempfile::TempDir::new().expect("create storage tempdir");
    let mut cfg = config();
    cfg.storage_dir = tmp.path().to_path_buf();
    let store = std::sync::Arc::new(
        neutrino_store_sqlite::SqliteStore::open_in_dir(&cfg.storage_dir)
            .await
            .expect("open store"),
    );
    let app = router(cfg, store).await.expect("router");
    (app, tmp)
}

fn alice() -> OwnedUserId {
    "@alice:example.org".parse().unwrap()
}

/// The canonical remote peer for federation tests — the `X-Matrix` `origin` that
/// [`drive`] injects on every federation request that doesn't set its own header.
/// Rooms that federation *reads* target (get_missing_events / backfill) seed a
/// member from this server so the member-only scoping gate passes.
const TEST_PEER: &str = "remote.example.org";

/// A user on [`TEST_PEER`].
fn peer_user() -> OwnedUserId {
    "@peer:remote.example.org".parse().unwrap()
}

fn fed_path(room_id: &str) -> String {
    format!("/_matrix/federation/v1/get_missing_events/{room_id}")
}

/// Drive a POST against the router with a JSON body. Returns the status
/// code and parsed body (or `Value::Null` on empty responses).
async fn post_json(app: &axum::Router, path: &str, body: &Value) -> (StatusCode, Value) {
    let req = Request::builder()
        .method("POST")
        .uri(path)
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(body).unwrap()))
        .unwrap();
    drive(app, req).await
}

/// Drive a POST with a raw byte body (so tests can send malformed JSON
/// and assert the HTTP edge maps it to 400).
async fn post_raw(
    app: &axum::Router,
    path: &str,
    body: Vec<u8>,
    content_type: &str,
) -> (StatusCode, Value) {
    let req = Request::builder()
        .method("POST")
        .uri(path)
        .header("content-type", content_type)
        .body(Body::from(body))
        .unwrap();
    drive(app, req).await
}

async fn drive(app: &axum::Router, mut req: Request<Body>) -> (StatusCode, Value) {
    // Federation endpoints require an `X-Matrix` auth header. Inject a default
    // (origin = the canonical test peer [`TEST_PEER`]) for any federation request
    // that didn't set its own, so the many positive-path tests don't each have to.
    // Tests that exercise auth itself set their own Authorization header (or build
    // their request without going through `drive`) and are left untouched. The
    // `destination` is informational — the handlers don't enforce it.
    if req.uri().path().starts_with("/_matrix/federation/")
        && !req
            .headers()
            .contains_key(axum::http::header::AUTHORIZATION)
    {
        req.headers_mut().insert(
            axum::http::header::AUTHORIZATION,
            axum::http::HeaderValue::from_static(
                r#"X-Matrix origin="remote.example.org",destination="example.org""#,
            ),
        );
    }
    oneshot_json(app, req).await
}

/// Execute a request and parse the response — the shared tail of [`drive`] (which
/// also injects a default `X-Matrix` header) and the auth-gate helpers (which set
/// their own header, or none, and must bypass that injection).
async fn oneshot_json(app: &axum::Router, req: Request<Body>) -> (StatusCode, Value) {
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20)
        .await
        .unwrap();
    let value: Value = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).expect("response body parses as JSON")
    };
    (status, value)
}

/// Open a fresh sqlite store in a throwaway directory. Returns both so the
/// caller can pass the store to `router_with_store` and keep the `TempDir`
/// guard alive for the lifetime of the router — dropping it removes the
/// directory and the DB (plus its `-wal`/`-shm` sidecars), unlike a bare
/// `NamedTempFile` which would orphan the sidecars.
/// Build a seeded room with a linear chain of `n` message events whose
/// `prev_events` form a real DAG. Returns the router (mounted over the
/// seeded store), the room id, the create event id, and the IDs of the
/// `n` message events in causal (oldest-first) order.
///
/// The chain is:
///
/// ```text
///     create ← member-join ← msg[0] ← msg[1] ← … ← msg[n-1]
/// ```
async fn build_seeded_router(
    n_messages: usize,
) -> (
    axum::Router,
    OwnedRoomId,
    OwnedEventId,
    Vec<OwnedEventId>,
    TempDir,
) {
    let (store, tempfile) = fresh_store().await;
    // Seed the room's members from TEST_PEER so the `X-Matrix` origin that
    // `drive` injects on the read requests is a member (member-only scoping).
    let sender = peer_user();

    // create event
    let create = EventBuilder::new(
        sender.clone(),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .build()
    .expect("build create");
    let room_id = create.room_id.clone();
    let create_id = create.event_id.clone();

    // self-join referencing the create event
    let join = EventBuilder::new(
        sender.clone(),
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .state_key(sender.as_str().to_owned())
    .content(json!({ "membership": "join" }))
    .prev_events(vec![create_id.clone()])
    .prev_state_events(vec![create_id.clone()])
    .build()
    .expect("build join");
    let join_id = join.event_id.clone();

    store
        .create_room(&create, &[join])
        .await
        .expect("create_room");

    // Linear chain of message events.
    let mut prev = join_id;
    let mut ids = Vec::with_capacity(n_messages);
    for i in 0..n_messages {
        let ev = EventBuilder::new(
            sender.clone(),
            "m.room.message".to_owned(),
            neutrino_event::base_version().clone(),
        )
        .room_id(room_id.clone())
        .content(json!({ "msgtype": "m.text", "body": format!("msg {i}") }))
        .prev_events(vec![prev.clone()])
        .origin_server_ts(1_700_000_000_000 + i as u64)
        .build()
        .expect("build msg");
        let id = ev.event_id.clone();
        store
            .persist_historical_event(&ev)
            .await
            .expect("persist_historical_event");
        ids.push(id.clone());
        prev = id;
    }

    let router = router_with_store(config(), store);
    (router, room_id, create_id, ids, tempfile)
}

/// Create a room (create + `sender`'s self-join) directly in `store`, returning
/// the room id and the join event id (sole head of both DAGs). Lets a test seed
/// several independent rooms in one store — e.g. to prove a handler scopes a
/// by-id lookup to the requested room. `ts` distinguishes otherwise-identical
/// create events so each call yields a distinct room id (v12 derives the room id
/// from the create event's reference hash).
async fn create_joined_room_in(
    store: &SqliteStore,
    sender: &OwnedUserId,
    ts: u64,
) -> (OwnedRoomId, OwnedEventId) {
    let create = EventBuilder::new(
        sender.clone(),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .origin_server_ts(ts)
    .build()
    .expect("build create");
    let room_id = create.room_id.clone();
    let create_id = create.event_id.clone();
    let join = EventBuilder::new(
        sender.clone(),
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .state_key(sender.as_str().to_owned())
    .content(json!({ "membership": "join" }))
    .prev_events(vec![create_id.clone()])
    .prev_state_events(vec![create_id.clone()])
    .build()
    .expect("build join");
    let join_id = join.event_id.clone();
    store
        .create_room(&create, &[join])
        .await
        .expect("create_room");
    (room_id, join_id)
}

// --- bad request: empty latest_events -----------------------------------

// Gated off under `multi-user-shim`: it seeds the room via tokenless CSAPI
// `createRoom`, which the shim rejects (401). The shim's own coverage lives in
// `tests/e2e_multi_user.rs`; this bad-request case runs in the default build.
#[cfg(not(feature = "multi-user-shim"))]
#[tokio::test]
async fn bad_request_empty_latest_events_returns_400() {
    let (app, _tmp) = test_router().await;
    let (_, body) = post_json(&app, "/_matrix/client/v3/createRoom", &json!({})).await;
    let room_id = body.get("room_id").and_then(Value::as_str).unwrap();

    let (status, body) = post_json(
        &app,
        &fed_path(room_id),
        &json!({
            "earliest_events": [],
            "latest_events": [],
            "limit": 10,
        }),
    )
    .await;

    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        body.get("errcode").and_then(Value::as_str),
        Some("M_INVALID_PARAM"),
        "body = {body}"
    );
}

// --- bad request: non-JSON body -----------------------------------------

// Gated off under `multi-user-shim` — see `bad_request_empty_latest_events`.
#[cfg(not(feature = "multi-user-shim"))]
#[tokio::test]
async fn bad_request_non_json_body_returns_400() {
    let (app, _tmp) = test_router().await;
    let (_, body) = post_json(&app, "/_matrix/client/v3/createRoom", &json!({})).await;
    let room_id = body.get("room_id").and_then(Value::as_str).unwrap();

    let (status, body) = post_raw(
        &app,
        &fed_path(room_id),
        b"this is not json {{{ ".to_vec(),
        "application/json",
    )
    .await;

    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        body.get("errcode").and_then(Value::as_str),
        Some("M_INVALID_PARAM"),
        "body = {body}"
    );
}

// --- bad request: missing required field --------------------------------

// Gated off under `multi-user-shim` — see `bad_request_empty_latest_events`.
#[cfg(not(feature = "multi-user-shim"))]
#[tokio::test]
async fn bad_request_missing_required_field_returns_400() {
    let (app, _tmp) = test_router().await;
    let (_, body) = post_json(&app, "/_matrix/client/v3/createRoom", &json!({})).await;
    let room_id = body.get("room_id").and_then(Value::as_str).unwrap();

    // No `latest_events` field at all.
    let (status, body) =
        post_json(&app, &fed_path(room_id), &json!({ "earliest_events": [] })).await;

    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        body.get("errcode").and_then(Value::as_str),
        Some("M_INVALID_PARAM"),
        "body = {body}"
    );
}

// --- unknown room returns 404 -------------------------------------------

#[tokio::test]
async fn unknown_room_returns_404() {
    let (app, _tmp) = test_router().await;

    let (status, body) = post_json(
        &app,
        &fed_path("!nope:example.org"),
        &json!({
            "earliest_events": [],
            "latest_events": ["$some_event:example.org"],
        }),
    )
    .await;

    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(
        body.get("errcode").and_then(Value::as_str),
        Some("M_NOT_FOUND"),
        "body = {body}"
    );
}

// --- happy path: events between earliest and latest ---------------------

#[tokio::test]
async fn happy_path_returns_events_between_earliest_and_latest() {
    // Happy path. The 4 message events between create (earliest) and
    // msg 4 (latest) should be reachable. Assert the set of message bodies;
    // the ordering across multiple latest seeds is an
    // implementation detail per `DagStore::missing_events` (trait doc in
    // neutrino-store/src/lib.rs), so we collect into a `BTreeSet` and
    // compare set-equality only.
    let (app, room_id, create_id, msgs, _tempfile) = build_seeded_router(5).await;

    let (status, body) = post_json(
        &app,
        &fed_path(room_id.as_str()),
        &json!({
            "earliest_events": [create_id.as_str()],
            "latest_events": [msgs[4].as_str()],
            "limit": 20,
        }),
    )
    .await;

    assert_eq!(status, StatusCode::OK, "body = {body}");

    let events = body
        .get("events")
        .and_then(Value::as_array)
        .expect("events array");

    // The boundary IDs themselves never appear in the result. Expect exactly
    // msgs 0..=3 — msg 4 is `latest_events` (excluded), the create event is
    // `earliest_events` (excluded). The join event is on the path but its
    // body has no "msg N" string so it's filtered out by the prefix check.
    let msg_ids: std::collections::BTreeSet<_> = events
        .iter()
        .filter_map(|e| e.pointer("/content/body").and_then(Value::as_str))
        .filter(|s| s.starts_with("msg "))
        .collect();
    assert_eq!(
        msg_ids,
        std::collections::BTreeSet::from(["msg 0", "msg 1", "msg 2", "msg 3"]),
    );
}

// --- respects limit -----------------------------------------------------

#[tokio::test]
async fn respects_limit() {
    // A requested `limit` well above Synapse's old 20-floor but below MAX_LIMIT
    // is honoured in full: seed a 25-message chain, ask for limit=50, receive
    // all 26 ancestors of the latest (24 earlier messages + the self-join + the
    // create; the latest itself is the excluded boundary). Pins the divergence
    // from `min(limit, 20)` that lets the gap-fill caller's exponential growth
    // actually take effect.
    let (app, room_id, _create_id, msgs, _tempfile) = build_seeded_router(25).await;

    let (status, body) = post_json(
        &app,
        &fed_path(room_id.as_str()),
        &json!({
            "earliest_events": [],
            "latest_events": [msgs[24].as_str()],
            "limit": 50,
        }),
    )
    .await;

    assert_eq!(status, StatusCode::OK, "body = {body}");
    let n = body
        .get("events")
        .and_then(Value::as_array)
        .expect("events array")
        .len();
    assert_eq!(n, 26, "limit above old 20-floor must be honoured; got {n}");
}

// --- MAX_LIMIT anti-spam ceiling ----------------------------------------

#[tokio::test]
async fn limit_capped_at_max() {
    // Seed > MAX_LIMIT (1000) events and ask for more: the response saturates
    // at the 1000-event anti-spam ceiling rather than honouring the request or
    // returning the whole chain.
    let (app, room_id, _create_id, msgs, _tempfile) = build_seeded_router(1001).await;

    let (status, body) = post_json(
        &app,
        &fed_path(room_id.as_str()),
        &json!({
            "earliest_events": [],
            "latest_events": [msgs[1000].as_str()],
            "limit": 5000,
        }),
    )
    .await;

    assert_eq!(status, StatusCode::OK, "body = {body}");
    let n = body
        .get("events")
        .and_then(Value::as_array)
        .expect("events array")
        .len();
    assert_eq!(n, 1000, "MAX_LIMIT ceiling not enforced; got {n}");
}

// --- default limit is 10 ------------------------------------------------

#[tokio::test]
async fn default_limit_is_10() {
    let (app, room_id, _create_id, msgs, _tempfile) = build_seeded_router(15).await;

    let (status, body) = post_json(
        &app,
        &fed_path(room_id.as_str()),
        &json!({
            "earliest_events": [],
            "latest_events": [msgs[14].as_str()],
        }),
    )
    .await;

    assert_eq!(status, StatusCode::OK, "body = {body}");
    let n = body
        .get("events")
        .and_then(Value::as_array)
        .expect("events array")
        .len();
    assert_eq!(n, 10, "default limit is 10");
}

// --- empty earliest walks back to room root -----------------------------

#[tokio::test]
async fn empty_earliest_walks_back_to_room_root() {
    // With no `earliest_events`, the walk continues all the way back.
    // Seed 3 messages; ask for everything up to msg[2]; expect msg[1],
    // msg[0], join, create — in particular the create event must appear.
    let (app, room_id, create_id, msgs, _tempfile) = build_seeded_router(3).await;

    let (status, body) = post_json(
        &app,
        &fed_path(room_id.as_str()),
        &json!({
            "earliest_events": [],
            "latest_events": [msgs[2].as_str()],
            "limit": 20,
        }),
    )
    .await;

    assert_eq!(status, StatusCode::OK, "body = {body}");
    let events = body
        .get("events")
        .and_then(Value::as_array)
        .expect("events array");

    // `event_id` isn't on the wire; find the create by `type` == "m.room.create".
    let has_create = events
        .iter()
        .any(|e| e.get("type").and_then(Value::as_str) == Some("m.room.create"));
    assert!(
        has_create,
        "walk back to room root must include the create event (id {create_id})"
    );
}

// --- latest event not in room returns empty -----------------------------

#[tokio::test]
async fn latest_event_not_in_room_returns_empty() {
    // Room exists; the requested `latest` ID isn't in it. Per the design
    // doc, this is a no-op walk: no events reachable, no error, just
    // empty.
    let (app, room_id, _create_id, _msgs, _tempfile) = build_seeded_router(2).await;

    let (status, body) = post_json(
        &app,
        &fed_path(room_id.as_str()),
        &json!({
            "earliest_events": [],
            "latest_events": ["$fabricated:example.org"],
            "limit": 10,
        }),
    )
    .await;

    assert_eq!(status, StatusCode::OK, "body = {body}");
    let events = body
        .get("events")
        .and_then(Value::as_array)
        .expect("events array");
    assert!(events.is_empty(), "no events reachable from unknown latest");
}

// --- min_depth field ignored --------------------------------------------

#[tokio::test]
async fn min_depth_field_ignored() {
    // `min_depth: huge` must still return the same events as omitting
    // the field — Neutrino doesn't store depth, so the filter is a no-op
    // (the field is parsed only to satisfy serde when the wire shape
    // includes it). Pins the spec divergence.
    let (app, room_id, _create_id, msgs, _tempfile) = build_seeded_router(3).await;

    let (_, baseline) = post_json(
        &app,
        &fed_path(room_id.as_str()),
        &json!({
            "earliest_events": [],
            "latest_events": [msgs[2].as_str()],
            "limit": 20,
        }),
    )
    .await;
    let (_, with_min_depth) = post_json(
        &app,
        &fed_path(room_id.as_str()),
        &json!({
            "earliest_events": [],
            "latest_events": [msgs[2].as_str()],
            "limit": 20,
            "min_depth": 999_999,
        }),
    )
    .await;

    let baseline_n = baseline
        .get("events")
        .and_then(Value::as_array)
        .map(Vec::len)
        .unwrap_or_default();
    let with_min_depth_n = with_min_depth
        .get("events")
        .and_then(Value::as_array)
        .map(Vec::len)
        .unwrap_or_default();
    assert_eq!(
        baseline_n, with_min_depth_n,
        "min_depth must not change the result count"
    );
    assert!(
        baseline_n > 0,
        "should have walked back to find some events"
    );
}

// --- malformed room id returns 400 with errcode -------------------------

#[tokio::test]
async fn malformed_room_id_returns_400_with_errcode() {
    // The path extractor takes a `String` so we can parse manually and
    // surface a JSON `M_INVALID_PARAM` body rather than axum's default
    // plain-text 400. Mirrors the `members` handler precedent in
    // `lib.rs`.
    let (app, _tmp) = test_router().await;

    let (status, body) = post_json(
        &app,
        &fed_path("not-a-room-id"),
        &json!({
            "earliest_events": [],
            "latest_events": ["$some_event:example.org"],
        }),
    )
    .await;

    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        body.get("errcode").and_then(Value::as_str),
        Some("M_INVALID_PARAM"),
        "body = {body}"
    );
}

// --- wire bytes passthrough ---------------------------------------------

#[tokio::test]
async fn wire_bytes_passthrough() {
    // Federation responses ship `Event.raw` verbatim — no enrichment.
    // v12 / MSC4242 wire bytes never carry `event_id` (it's derived from
    // the reference hash), so the field must be absent from every event
    // in the response. This pins federation = raw, CSAPI = enriched.
    let (app, room_id, _create_id, msgs, _tempfile) = build_seeded_router(2).await;

    let (status, body) = post_json(
        &app,
        &fed_path(room_id.as_str()),
        &json!({
            "earliest_events": [],
            "latest_events": [msgs[1].as_str()],
            "limit": 20,
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body = {body}");

    let events = body
        .get("events")
        .and_then(Value::as_array)
        .expect("events array");
    assert!(
        !events.is_empty(),
        "expected non-empty events for assertion"
    );
    for ev in events {
        assert!(
            ev.get("event_id").is_none(),
            "federation wire bytes must not carry event_id: {ev}"
        );
    }
}

// --- result ordering ----------------------------------------------------

#[tokio::test]
async fn events_returned_oldest_first() {
    // The handler reverses `missing_events`' newest-first walk so the
    // response is in topological (oldest-first) order, matching Synapse.
    // Linear chain create ← join ← msg0 ← msg1 ← msg2 ← msg3; walk back
    // from msg3 with no earliest. The message-bodied events must appear
    // oldest-first — msg 0, msg 1, msg 2 (msg3 is the excluded boundary,
    // create/join carry no "msg N" body). Asserts a *sequence*, not a set,
    // so a regression to newest-first fails here.
    let (app, room_id, _create_id, msgs, _tempfile) = build_seeded_router(4).await;

    let (status, body) = post_json(
        &app,
        &fed_path(room_id.as_str()),
        &json!({
            "earliest_events": [],
            "latest_events": [msgs[3].as_str()],
            "limit": 20,
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body = {body}");

    let ordered: Vec<&str> = body
        .get("events")
        .and_then(Value::as_array)
        .expect("events array")
        .iter()
        .filter_map(|e| e.pointer("/content/body").and_then(Value::as_str))
        .filter(|s| s.starts_with("msg "))
        .collect();
    assert_eq!(
        ordered,
        ["msg 0", "msg 1", "msg 2"],
        "events must be returned oldest-first"
    );
}

// --- earliest boundary is excluded at the HTTP layer --------------------

#[tokio::test]
async fn earliest_message_boundary_is_excluded() {
    // The happy-path test used the create event (no body) as `earliest`, so a leak of the
    // earliest boundary would slip past its body-prefix filter. Here the
    // earliest boundary is a *message* event (detectable by body): with
    // latest=msg3, earliest=msg1, only msg2 is strictly between them.
    // msg1 (earliest) and everything below it must NOT appear.
    let (app, room_id, _create_id, msgs, _tempfile) = build_seeded_router(4).await;

    let (status, body) = post_json(
        &app,
        &fed_path(room_id.as_str()),
        &json!({
            "earliest_events": [msgs[1].as_str()],
            "latest_events": [msgs[3].as_str()],
            "limit": 20,
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body = {body}");

    let bodies: std::collections::BTreeSet<&str> = body
        .get("events")
        .and_then(Value::as_array)
        .expect("events array")
        .iter()
        .filter_map(|e| e.pointer("/content/body").and_then(Value::as_str))
        .filter(|s| s.starts_with("msg "))
        .collect();
    assert_eq!(
        bodies,
        std::collections::BTreeSet::from(["msg 2"]),
        "only msg 2 is strictly between earliest=msg1 and latest=msg3; \
         the earliest boundary must not leak into the response"
    );
}

// --- malformed min_depth still 400s via serde ---------------------------

#[tokio::test]
async fn malformed_min_depth_returns_400() {
    // `min_depth` is parsed (then ignored). A non-integer value must still
    // 400 at serde — the whole reason the field is typed rather than
    // dropped. Pins the doc claim on `RequestBody._min_depth`.
    let (app, room_id, _create_id, msgs, _tempfile) = build_seeded_router(2).await;

    let (status, body) = post_json(
        &app,
        &fed_path(room_id.as_str()),
        &json!({
            "earliest_events": [],
            "latest_events": [msgs[1].as_str()],
            "min_depth": "not-an-integer",
        }),
    )
    .await;

    assert_eq!(status, StatusCode::BAD_REQUEST, "body = {body}");
    assert_eq!(
        body.get("errcode").and_then(Value::as_str),
        Some("M_INVALID_PARAM"),
        "body = {body}"
    );
}

// --- malformed event id in latest 400s ----------------------------------

#[tokio::test]
async fn malformed_event_id_in_latest_returns_400() {
    // A `latest_events` entry that isn't a valid event ID fails
    // `OwnedEventId` deserialization → 400, before the store is touched.
    let (app, room_id, _create_id, _msgs, _tempfile) = build_seeded_router(1).await;

    let (status, body) = post_json(
        &app,
        &fed_path(room_id.as_str()),
        &json!({
            "earliest_events": [],
            "latest_events": ["not-an-event-id"],
        }),
    )
    .await;

    assert_eq!(status, StatusCode::BAD_REQUEST, "body = {body}");
    assert_eq!(
        body.get("errcode").and_then(Value::as_str),
        Some("M_INVALID_PARAM"),
        "body = {body}"
    );
}

// --- wrong content-type 400s --------------------------------------------

#[tokio::test]
async fn wrong_content_type_returns_400() {
    // A body sent with a non-JSON content-type is rejected by the `Json`
    // extractor; the handler maps that rejection to 400 M_INVALID_PARAM
    // rather than letting axum's default (415/422) through.
    let (app, room_id, _create_id, msgs, _tempfile) = build_seeded_router(2).await;

    let payload = serde_json::to_vec(&json!({
        "earliest_events": [],
        "latest_events": [msgs[1].as_str()],
    }))
    .unwrap();
    let (status, body) = post_raw(&app, &fed_path(room_id.as_str()), payload, "text/plain").await;

    assert_eq!(status, StatusCode::BAD_REQUEST, "body = {body}");
    assert_eq!(
        body.get("errcode").and_then(Value::as_str),
        Some("M_INVALID_PARAM"),
        "body = {body}"
    );
}

// --- explicit limit=0 returns empty -------------------------------------

#[tokio::test]
async fn explicit_limit_zero_returns_empty() {
    // An explicit `limit: 0` is honored as 0 (matching Synapse's
    // `min(limit, 20)`); the handler returns 200 with an empty `events`
    // array rather than substituting the default of 10.
    let (app, room_id, _create_id, msgs, _tempfile) = build_seeded_router(3).await;

    let (status, body) = post_json(
        &app,
        &fed_path(room_id.as_str()),
        &json!({
            "earliest_events": [],
            "latest_events": [msgs[2].as_str()],
            "limit": 0,
        }),
    )
    .await;

    assert_eq!(status, StatusCode::OK, "body = {body}");
    let events = body
        .get("events")
        .and_then(Value::as_array)
        .expect("events array");
    assert!(events.is_empty(), "explicit limit=0 must return no events");
}

// --- earliest_events is required per spec --------------------------------

#[tokio::test]
async fn missing_earliest_events_returns_400() {
    // `earliest_events` is Required per the spec; omitting it 400s at
    // deserialization rather than being silently treated as empty.
    let (app, room_id, _create_id, msgs, _tempfile) = build_seeded_router(2).await;

    let (status, body) = post_json(
        &app,
        &fed_path(room_id.as_str()),
        &json!({
            "latest_events": [msgs[1].as_str()],
        }),
    )
    .await;

    assert_eq!(status, StatusCode::BAD_REQUEST, "body = {body}");
    assert_eq!(
        body.get("errcode").and_then(Value::as_str),
        Some("M_INVALID_PARAM"),
        "body = {body}"
    );
}

// --- include_latest_events returns held heads, room-scoped --------------

#[tokio::test]
async fn include_latest_events_returns_held_head_scoped_to_room() {
    // Anti-entropy's pull sets `include_latest_events` so the responder serves
    // the advertised head itself (not only its ancestors). The held head must be
    // returned — but scoped to the requested room: `get_events` looks up by id
    // across all rooms, so without a room filter a caller could name a foreign
    // room's event id and exfiltrate it.
    let (store, _tempfile) = fresh_store().await;
    // Seed both rooms with a TEST_PEER member so the injected `X-Matrix` origin is
    // a member and passes the read-scoping gate.
    let peer = peer_user();
    let (room_a, head_a) = create_joined_room_in(&store, &peer, 1_700_000_000_000).await;
    let (room_b, head_b) = create_joined_room_in(&store, &peer, 1_700_000_001_000).await;
    let app = router_with_store(config(), store);

    // (a) With the flag set, the head we hold in *this* room comes back. Walking
    // back from the join (head_a) with no earliest yields its create ancestor;
    // `include_latest_events` additionally returns the join (an m.room.member)
    // itself — absent it, only the create (no state_key-less member) would show.
    let (status, body) = post_json(
        &app,
        &fed_path(room_a.as_str()),
        &json!({
            "earliest_events": [],
            "latest_events": [head_a.as_str()],
            "include_latest_events": true,
            "limit": 10,
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body = {body}");
    let head_returned = body
        .get("events")
        .and_then(Value::as_array)
        .expect("events array")
        .iter()
        .any(|e| e.get("type").and_then(Value::as_str) == Some("m.room.member"));
    assert!(
        head_returned,
        "include_latest_events must return the held head: {body}"
    );

    // (b) Naming a head from a *different* room must return nothing, even though
    // the store holds it — the regression this guards is a cross-room leak.
    let (status, body) = post_json(
        &app,
        &fed_path(room_a.as_str()),
        &json!({
            "earliest_events": [],
            "latest_events": [head_b.as_str()],
            "include_latest_events": true,
            "limit": 10,
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body = {body}");
    let events = body
        .get("events")
        .and_then(Value::as_array)
        .expect("events array");
    assert!(
        events.is_empty(),
        "a foreign-room head ({head_b} in {room_b}) must not leak into {room_a}: {body}"
    );
}

// --- X-Matrix auth gate -------------------------------------------------

/// POST a federation request with an explicit Authorization header (or none),
/// bypassing `drive`'s default `X-Matrix` injection — for exercising the auth
/// gate directly.
async fn fed_post_with_auth(
    app: &axum::Router,
    path: &str,
    body: &Value,
    auth: Option<&str>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder()
        .method("POST")
        .uri(path)
        .header("content-type", "application/json");
    if let Some(a) = auth {
        builder = builder.header("authorization", a);
    }
    let req = builder
        .body(Body::from(serde_json::to_vec(body).unwrap()))
        .unwrap();
    oneshot_json(app, req).await
}

#[tokio::test]
async fn get_missing_events_rejects_bad_x_matrix_header() {
    let (app, room_id, _create_id, msgs, _tempfile) = build_seeded_router(2).await;
    let body = json!({ "earliest_events": [], "latest_events": [msgs[1].as_str()], "limit": 10 });

    // Missing header → 401 M_UNAUTHORIZED.
    let (status, b) = fed_post_with_auth(&app, &fed_path(room_id.as_str()), &body, None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "missing header: {b}");
    assert_eq!(
        b.get("errcode").and_then(Value::as_str),
        Some("M_UNAUTHORIZED")
    );

    // Wrong scheme → 401.
    let (status, _) = fed_post_with_auth(
        &app,
        &fed_path(room_id.as_str()),
        &body,
        Some("Bearer nope"),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "wrong scheme");

    // Origin claims to be us → 401 (a peer must not impersonate this server).
    let (status, _) = fed_post_with_auth(
        &app,
        &fed_path(room_id.as_str()),
        &body,
        Some(r#"X-Matrix origin="example.org",destination="example.org""#),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "self origin");
}

#[tokio::test]
async fn get_missing_events_rejects_non_member_origin() {
    // The room is shared only with TEST_PEER. A stranger server that knows the
    // room id and an event id is still refused — member-only read scoping.
    let (app, room_id, _create_id, msgs, _tempfile) = build_seeded_router(2).await;
    let body = json!({ "earliest_events": [], "latest_events": [msgs[1].as_str()], "limit": 10 });

    let (status, b) = fed_post_with_auth(
        &app,
        &fed_path(room_id.as_str()),
        &body,
        Some(r#"X-Matrix origin="stranger.example",destination="example.org""#),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "non-member must be 403: {b}");
    assert_eq!(
        b.get("errcode").and_then(Value::as_str),
        Some("M_FORBIDDEN")
    );

    // Positive control: the room's member server IS allowed.
    let (status, _) = fed_post_with_auth(
        &app,
        &fed_path(room_id.as_str()),
        &body,
        Some(r#"X-Matrix origin="remote.example.org",destination="example.org""#),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "member origin must be allowed");
}

#[tokio::test]
async fn get_missing_events_state_dag_caps_event_id_arrays() {
    // MSC4242: `earliest_events` and `latest_events` each cap at 100 elements
    // when `state_dag` is set, and over that is a 400 — not a silent truncation,
    // which would answer a different question than the one asked.
    let (app, room_id, _create_id, msgs, _tempfile) = build_seeded_router(2).await;
    let over: Vec<String> = (0..101).map(|_| msgs[1].to_string()).collect();
    let at_cap: Vec<String> = (0..100).map(|_| msgs[1].to_string()).collect();

    for (earliest, latest, who) in [
        (json!([]), json!(over), "latest_events"),
        (json!(over), json!([msgs[1].as_str()]), "earliest_events"),
    ] {
        let (status, b) = post_json(
            &app,
            &fed_path(room_id.as_str()),
            &json!({
                "earliest_events": earliest,
                "latest_events": latest,
                "limit": 10,
                crate::federation::get_missing_events::STATE_DAG_KEY: true,
            }),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{who} over cap: {b}");
        assert_eq!(
            b.get("errcode").and_then(Value::as_str),
            Some("M_INVALID_PARAM")
        );
    }

    // Exactly at the cap is allowed, and the cap does not apply without the flag.
    for (body, who) in [
        (
            json!({
                "earliest_events": [],
                "latest_events": at_cap,
                "limit": 10,
                crate::federation::get_missing_events::STATE_DAG_KEY: true,
            }),
            "at cap with state_dag",
        ),
        (
            json!({
                "earliest_events": [],
                "latest_events": over,
                "limit": 10,
            }),
            "over cap without state_dag",
        ),
    ] {
        let (status, b) = post_json(&app, &fed_path(room_id.as_str()), &body).await;
        assert_eq!(status, StatusCode::OK, "{who} must be allowed: {b}");
    }
}

#[tokio::test]
async fn send_rejects_x_matrix_origin_mismatch() {
    // The header origin is network-attested; `body.origin` is self-asserted. They
    // must agree, or the transaction is rejected.
    let (app, _store, room_id, alice, join_id, _tempfile) = seed_joined_room().await;
    let msg = message_on(&alice, &room_id, &join_id, "hi", 1_700_000_001_000);
    let body = txn(&[&msg]); // body origin = "remote.example.org"

    let req = Request::builder()
        .method("PUT")
        .uri(send_path("txn-mismatch"))
        .header("content-type", "application/json")
        .header(
            "authorization",
            r#"X-Matrix origin="other.example",destination="example.org""#,
        )
        .body(Body::from(serde_json::to_vec(&body).unwrap()))
        .unwrap();
    let (status, b) = oneshot_json(&app, req).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "origin mismatch: {b}");
}

// === GET /_matrix/federation/v1/backfill/{roomId} ======================

/// Drive a GET against the router. Mirrors [`post_json`] for query-param
/// endpoints.
async fn get(app: &axum::Router, path: &str) -> (StatusCode, Value) {
    let req = Request::builder()
        .method("GET")
        .uri(path)
        .body(Body::empty())
        .unwrap();
    drive(app, req).await
}

/// Build a `/backfill` URL. Each `v` is percent-encoded the way ruma's
/// client serialises the query (`$` → `%24`), so the tests exercise the
/// handler's percent-decoding end-to-end. Base64url id chars (`-`, `_`,
/// alphanumerics) are unreserved and pass through untouched.
fn backfill_path(room_id: &str, v: &[&str], limit: Option<u32>) -> String {
    let mut q: Vec<String> = v
        .iter()
        .map(|id| format!("v={}", id.replace('$', "%24")))
        .collect();
    if let Some(l) = limit {
        q.push(format!("limit={l}"));
    }
    format!("/_matrix/federation/v1/backfill/{room_id}?{}", q.join("&"))
}

/// Collect the `content.body` of every PDU that carries one (i.e. the
/// message events), in response order. Lets a test pin newest-first
/// ordering without knowing the create/join event ids (their wire bytes
/// carry no `body`).
fn pdu_bodies(body: &Value) -> Vec<String> {
    body.get("pdus")
        .and_then(Value::as_array)
        .expect("pdus array")
        .iter()
        .filter_map(|p| p.pointer("/content/body").and_then(Value::as_str))
        .map(str::to_owned)
        .collect()
}

// Walk back from the chain head returns every ancestor plus the head
// itself, newest-first. create ← join ← msg0 ← msg1 ← msg2; backfill from
// msg2 yields all 5 events. The three message bodies must appear
// newest-first.
#[tokio::test]
async fn backfill_returns_chain_newest_first() {
    let (app, room_id, _create_id, msgs, _tempfile) = build_seeded_router(3).await;

    let (status, body) = get(
        &app,
        &backfill_path(room_id.as_str(), &[msgs[2].as_str()], Some(50)),
    )
    .await;

    assert_eq!(status, StatusCode::OK, "body = {body}");
    let pdus = body.get("pdus").and_then(Value::as_array).expect("pdus");
    // create + join + msg0 + msg1 + msg2 = 5 events, seed included.
    assert_eq!(pdus.len(), 5, "expected full chain incl. seed: {body}");
    assert_eq!(
        pdu_bodies(&body),
        vec!["msg 2".to_owned(), "msg 1".to_owned(), "msg 0".to_owned()],
        "messages must be newest-first"
    );
}

// Limit is a hard cap on the number of PDUs returned. Backfill from
// msg2 with limit=2 yields exactly the seed and its immediate parent.
#[tokio::test]
async fn backfill_respects_limit() {
    let (app, room_id, _create_id, msgs, _tempfile) = build_seeded_router(3).await;

    let (status, body) = get(
        &app,
        &backfill_path(room_id.as_str(), &[msgs[2].as_str()], Some(2)),
    )
    .await;

    assert_eq!(status, StatusCode::OK, "body = {body}");
    let pdus = body.get("pdus").and_then(Value::as_array).expect("pdus");
    assert_eq!(pdus.len(), 2, "limit=2 must cap the result");
    assert_eq!(
        pdu_bodies(&body),
        vec!["msg 2".to_owned(), "msg 1".to_owned()]
    );
}

// The response envelope is `pdus` and nothing else: `origin` (we are the server
// the requester dialled) and `origin_server_ts` (no per-transaction timestamp is
// ever read — each PDU carries its own) are omitted as vestigial, per
// https://github.com/matrix-org/matrix-spec/issues/374.
#[tokio::test]
async fn backfill_response_envelope_is_pdus_only() {
    let (app, room_id, _create_id, msgs, _tempfile) = build_seeded_router(1).await;

    let (status, body) = get(
        &app,
        &backfill_path(room_id.as_str(), &[msgs[0].as_str()], Some(10)),
    )
    .await;

    assert_eq!(status, StatusCode::OK, "body = {body}");
    assert!(body.get("pdus").and_then(Value::as_array).is_some());
    let keys: Vec<&String> = body.as_object().expect("object body").keys().collect();
    assert_eq!(keys, vec!["pdus"], "trimmed envelope: {body}");
}

// Wire bytes verbatim — v12 / MSC4242 PDUs never carry `event_id`
// (it's derived from the reference hash). Federation peers must receive the
// exact bytes that produced the id, so no enrichment is applied.
#[tokio::test]
async fn backfill_ships_wire_bytes_without_event_id() {
    let (app, room_id, _create_id, msgs, _tempfile) = build_seeded_router(2).await;

    let (status, body) = get(
        &app,
        &backfill_path(room_id.as_str(), &[msgs[1].as_str()], Some(50)),
    )
    .await;

    assert_eq!(status, StatusCode::OK, "body = {body}");
    let pdus = body.get("pdus").and_then(Value::as_array).expect("pdus");
    assert!(!pdus.is_empty());
    for pdu in pdus {
        assert!(
            pdu.get("event_id").is_none(),
            "federation wire bytes must not carry event_id: {pdu}"
        );
    }
}

/// Seed a router whose message chain has invisible-to-clients events in the
/// middle: `create ← join ← a ← b(rejected) ← c(soft_failed) ← d`. Returns
/// the ids of `[a, b, c, d]` oldest-first.
///
/// Federation must serve rejected and soft-failed events: rejection is local
/// policy, and a peer whose PDU references `b` in its ancestry can only
/// ground the reference (and cascade-reject, MSC4242) if we hand `b` over.
/// The client-visibility filter lives in `events_after` / `room_messages`
/// only — deliberately NOT in the DAG walks these endpoints use.
async fn build_router_with_invisible_chain()
-> (axum::Router, OwnedRoomId, Vec<OwnedEventId>, TempDir) {
    let (store, tempfile) = fresh_store().await;
    let sender = peer_user();

    let create = EventBuilder::new(
        sender.clone(),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .build()
    .expect("build create");
    let room_id = create.room_id.clone();
    let join = EventBuilder::new(
        sender.clone(),
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .state_key(sender.as_str().to_owned())
    .content(json!({ "membership": "join" }))
    .prev_events(vec![create.event_id.clone()])
    .prev_state_events(vec![create.event_id.clone()])
    .build()
    .expect("build join");
    let mut prev = join.event_id.clone();
    store
        .create_room(&create, &[join])
        .await
        .expect("create_room");

    let mut ids = Vec::with_capacity(4);
    for (i, body) in ["a", "b-rejected", "c-soft", "d"].iter().enumerate() {
        let mut ev = EventBuilder::new(
            sender.clone(),
            "m.room.message".to_owned(),
            neutrino_event::base_version().clone(),
        )
        .room_id(room_id.clone())
        .content(json!({ "msgtype": "m.text", "body": body }))
        .prev_events(vec![prev.clone()])
        .origin_server_ts(1_700_000_000_000 + i as u64)
        .build()
        .expect("build msg");
        ev.rejected = *body == "b-rejected";
        ev.soft_failed = *body == "c-soft";
        store
            .persist_historical_event(&ev)
            .await
            .expect("persist_historical_event");
        ids.push(ev.event_id.clone());
        prev = ev.event_id;
    }

    (router_with_store(config(), store), room_id, ids, tempfile)
}

// Rejected and soft-failed events ARE served over federation backfill —
// the client-visibility filter must not leak into the S-S read paths.
#[tokio::test]
async fn backfill_serves_rejected_and_soft_failed_events() {
    let (app, room_id, ids, _tempfile) = build_router_with_invisible_chain().await;

    let (status, body) = get(
        &app,
        &backfill_path(room_id.as_str(), &[ids[3].as_str()], Some(50)),
    )
    .await;

    assert_eq!(status, StatusCode::OK, "body = {body}");
    assert_eq!(
        pdu_bodies(&body),
        vec![
            "d".to_owned(),
            "c-soft".to_owned(),
            "b-rejected".to_owned(),
            "a".to_owned(),
        ],
        "backfill must serve the full chain, invisible events included"
    );
}

// Same pin for /get_missing_events: walking latest=[d] back to earliest=[a]
// must yield exactly the rejected and soft-failed events between them.
#[tokio::test]
async fn get_missing_events_serves_rejected_and_soft_failed_events() {
    let (app, room_id, ids, _tempfile) = build_router_with_invisible_chain().await;

    let (status, body) = post_json(
        &app,
        &fed_path(room_id.as_str()),
        &json!({
            "earliest_events": [ids[0].as_str()],
            "latest_events": [ids[3].as_str()],
            "limit": 10,
        }),
    )
    .await;

    assert_eq!(status, StatusCode::OK, "body = {body}");
    let bodies: Vec<&str> = body
        .get("events")
        .and_then(Value::as_array)
        .expect("events array")
        .iter()
        .filter_map(|p| p.pointer("/content/body").and_then(Value::as_str))
        .collect();
    assert_eq!(
        bodies,
        vec!["b-rejected", "c-soft"],
        "get_missing_events must serve invisible events, oldest-first"
    );
}

// MSC4242 state-DAG walk over HTTP: the response keeps the walk's nearest-hop-
// first order (no oldest-first reversal, unlike the timeline walk), includes
// soft-failed events, and hides rejected ones without walking through them.
// Chain: join(held) ← b ← c(soft-failed) ← d, all state events.
#[tokio::test]
async fn get_missing_events_state_dag_is_hop_ordered_and_hides_rejected() {
    async fn chain(
        b_rejected: bool,
    ) -> (
        axum::Router,
        OwnedRoomId,
        Vec<neutrino_event::Event>,
        TempDir,
    ) {
        let (store, tempfile) = fresh_store().await;
        let peer = peer_user();
        let create = EventBuilder::new(
            peer.clone(),
            "m.room.create".to_owned(),
            neutrino_event::base_version().clone(),
        )
        .state_key(String::new())
        .content(json!({ "room_version": ROOM_VERSION_ID }))
        .build()
        .expect("build create");
        let room_id = create.room_id.clone();
        let join = EventBuilder::new(
            peer.clone(),
            "m.room.member".to_owned(),
            neutrino_event::base_version().clone(),
        )
        .room_id(room_id.clone())
        .state_key(peer.as_str().to_owned())
        .content(json!({ "membership": "join" }))
        .prev_events(vec![create.event_id.clone()])
        .prev_state_events(vec![create.event_id.clone()])
        .build()
        .expect("build join");
        let join_id = join.event_id.clone();
        store
            .create_room(&create, &[join])
            .await
            .expect("create_room");
        let mut b = topic_on(&peer, &room_id, &join_id, "b", 1_700_000_001_000);
        b.rejected = b_rejected;
        let mut c = topic_on(&peer, &room_id, &b.event_id, "c", 1_700_000_002_000);
        c.soft_failed = true;
        let d = topic_on(&peer, &room_id, &c.event_id, "d", 1_700_000_003_000);
        for ev in [&b, &c, &d] {
            store.persist_historical_event(ev).await.unwrap();
        }
        (
            router_with_store(config(), store),
            room_id,
            vec![b, c, d],
            tempfile,
        )
    }
    async fn topics(app: &axum::Router, room_id: &RoomId, latest: &str) -> Vec<String> {
        let (status, body) = post_json(
            app,
            &fed_path(room_id.as_str()),
            &json!({
                "earliest_events": [],
                "latest_events": [latest],
                "limit": 10,
                crate::federation::get_missing_events::STATE_DAG_KEY: true,
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "body = {body}");
        body["events"]
            .as_array()
            .expect("events array")
            .iter()
            .map(|p| {
                p.pointer("/content/topic")
                    .and_then(Value::as_str)
                    .unwrap_or("<non-topic>")
                    .to_owned()
            })
            .collect()
    }

    let (app, room_id, evs, _tempfile) = chain(false).await;
    let got = topics(&app, &room_id, evs[2].event_id.as_str()).await;
    assert_eq!(
        &got[..2],
        ["c", "b"],
        "nearest hop first, soft-failed c included; then join and create"
    );
    assert_eq!(got.len(), 4, "c, b, join, create");

    let (app, room_id, evs, _tempfile) = chain(true).await;
    let got = topics(&app, &room_id, evs[2].event_id.as_str()).await;
    assert_eq!(
        got,
        ["c"],
        "rejected b is neither returned nor walked through"
    );
}

// Unknown room → 404 M_NOT_FOUND (spec-required), not a 500 or the
// bare-text fallback.
#[tokio::test]
async fn backfill_unknown_room_returns_404() {
    let (app, _room_id, _create_id, msgs, _tempfile) = build_seeded_router(1).await;
    let unknown = "!nope:example.org";

    let (status, body) = get(&app, &backfill_path(unknown, &[msgs[0].as_str()], Some(10))).await;

    assert_eq!(status, StatusCode::NOT_FOUND, "body = {body}");
    assert_eq!(
        body.get("errcode").and_then(Value::as_str),
        Some("M_NOT_FOUND"),
        "body = {body}"
    );
}

// A request with no `v` parameter is rejected — there's nothing to walk
// back from. 400 M_INVALID_PARAM, mirroring the empty-`latest_events`
// rejection on the sibling endpoint.
#[tokio::test]
async fn backfill_missing_v_returns_400() {
    let (app, room_id, _create_id, _msgs, _tempfile) = build_seeded_router(1).await;

    let (status, body) = get(&app, &backfill_path(room_id.as_str(), &[], Some(10))).await;

    assert_eq!(status, StatusCode::BAD_REQUEST, "body = {body}");
    assert_eq!(
        body.get("errcode").and_then(Value::as_str),
        Some("M_INVALID_PARAM"),
        "body = {body}"
    );
}

// A `v` event we don't hold is skipped, not 500'd. `events_before`
// would reject an unknown seed with InvalidInput; the handler pre-filters
// via `get_events` so an unknown seed yields an empty (200) backfill.
#[tokio::test]
async fn backfill_unknown_v_is_skipped_not_500() {
    let (app, room_id, _create_id, _msgs, _tempfile) = build_seeded_router(1).await;
    // Syntactically valid v12 id (43 base64url chars) that isn't in the room.
    let ghost = "$AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

    let (status, body) = get(&app, &backfill_path(room_id.as_str(), &[ghost], Some(10))).await;

    assert_eq!(status, StatusCode::OK, "body = {body}");
    let pdus = body.get("pdus").and_then(Value::as_array).expect("pdus");
    assert!(pdus.is_empty(), "unknown seed must yield no events: {body}");
}

// A raw (un-percent-encoded) `$` in the query still resolves. Proves
// the decoder is lenient about already-decoded sigils as well as `%24`.
#[tokio::test]
async fn backfill_accepts_raw_dollar_sigil_in_query() {
    let (app, room_id, _create_id, msgs, _tempfile) = build_seeded_router(1).await;
    // Build the path with the sigil left raw.
    let path = format!(
        "/_matrix/federation/v1/backfill/{}?v={}&limit=10",
        room_id.as_str(),
        msgs[0].as_str()
    );

    let (status, body) = get(&app, &path).await;

    assert_eq!(status, StatusCode::OK, "body = {body}");
    assert_eq!(
        pdu_bodies(&body),
        vec!["msg 0".to_owned()],
        "raw-sigil seed must resolve: {body}"
    );
}

// A present-but-blank `?v=` is rejected like a wholly-missing `v`.
// It must NOT slip past the empty-`v` guard as an empty-string seed and
// return a misleading 200 with no PDUs.
#[tokio::test]
async fn backfill_blank_v_returns_400() {
    let (app, room_id, _create_id, _msgs, _tempfile) = build_seeded_router(1).await;
    let path = format!(
        "/_matrix/federation/v1/backfill/{}?v=&limit=10",
        room_id.as_str()
    );

    let (status, body) = get(&app, &path).await;

    assert_eq!(status, StatusCode::BAD_REQUEST, "body = {body}");
    assert_eq!(
        body.get("errcode").and_then(Value::as_str),
        Some("M_INVALID_PARAM"),
        "body = {body}"
    );
}

// An explicit `limit=0` is rejected (400), matching Synapse's
// `if not limit: return 400` — asking for zero events is a client bug, not
// a valid empty backfill. (A *missing* limit still defaults to 10.)
#[tokio::test]
async fn backfill_limit_zero_returns_400() {
    let (app, room_id, _create_id, msgs, _tempfile) = build_seeded_router(1).await;

    let (status, body) = get(
        &app,
        &backfill_path(room_id.as_str(), &[msgs[0].as_str()], Some(0)),
    )
    .await;

    assert_eq!(status, StatusCode::BAD_REQUEST, "body = {body}");
    assert_eq!(
        body.get("errcode").and_then(Value::as_str),
        Some("M_INVALID_PARAM"),
        "body = {body}"
    );
}

// --- /send (inbound federation transactions) ---------------------------

/// Drive a PUT with a JSON body against the router.
async fn put_json(app: &axum::Router, path: &str, body: &Value) -> (StatusCode, Value) {
    let req = Request::builder()
        .method("PUT")
        .uri(path)
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(body).unwrap()))
        .unwrap();
    drive(app, req).await
}

fn send_path(txn_id: &str) -> String {
    format!("/_matrix/federation/v1/send/{txn_id}")
}

/// Wrap PDU events into a transaction envelope. `pdus` are the events' raw wire
/// bytes embedded verbatim — exactly how a peer would send them.
fn txn(pdus: &[&neutrino_event::Event]) -> Value {
    let pdus: Vec<Value> = pdus
        .iter()
        .map(|e| serde_json::from_str(e.raw.get()).expect("pdu raw is valid JSON"))
        .collect();
    json!({
        "origin": "remote.example.org",
        "origin_server_ts": 1_700_000_000_000u64,
        "pdus": pdus,
    })
}

/// Seed a room (create + alice's self-join) on a fresh store and mount the
/// router over it. forward_extremities are seeded to the join, so the actor can
/// bootstrap when a PDU for this room arrives. Returns the router, a store
/// handle for assertions, the room id, alice, and the join event id (the sole
/// head of both DAGs).
async fn seed_joined_room() -> (
    axum::Router,
    Arc<SqliteStore>,
    OwnedRoomId,
    OwnedUserId,
    OwnedEventId,
    TempDir,
) {
    // Default to a no-progress fetcher: the in-order tests never trigger
    // gap-fill, and the one that does (`send_unfillable_ancestry_is_rejected`) wants
    // exactly "the peer has nothing" — deterministic, no network.
    seed_joined_room_with_fetcher(StubFetcher::no_progress()).await
}

/// As [`seed_joined_room`] but with an injected gap-fill fetcher, for the
/// tests that exercise the staging gap-fill loop.
async fn seed_joined_room_with_fetcher(
    fetcher: Arc<dyn MissingEventsFetcher>,
) -> (
    axum::Router,
    Arc<SqliteStore>,
    OwnedRoomId,
    OwnedUserId,
    OwnedEventId,
    TempDir,
) {
    let (store, tempfile) = fresh_store().await;
    let alice = alice();
    let create = EventBuilder::new(
        alice.clone(),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .build()
    .expect("build create");
    let room_id = create.room_id.clone();
    let create_id = create.event_id.clone();
    let join = EventBuilder::new(
        alice.clone(),
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .state_key(alice.as_str().to_owned())
    .content(json!({ "membership": "join" }))
    .prev_events(vec![create_id.clone()])
    .prev_state_events(vec![create_id.clone()])
    .build()
    .expect("build join");
    let join_id = join.event_id.clone();
    store
        .create_room(&create, &[join])
        .await
        .expect("create_room");
    let router = router_with_store_and_fetcher(config(), store.clone(), fetcher);
    (router, store, room_id, alice, join_id, tempfile)
}

/// Build a message PDU sitting on `head` (both DAGs).
fn message_on(
    sender: &OwnedUserId,
    room_id: &OwnedRoomId,
    head: &OwnedEventId,
    body: &str,
    ts: u64,
) -> neutrino_event::Event {
    EventBuilder::new(
        sender.clone(),
        "m.room.message".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .content(json!({ "msgtype": "m.text", "body": body }))
    .prev_events(vec![head.clone()])
    .prev_state_events(vec![head.clone()])
    .origin_server_ts(ts)
    .build()
    .expect("build message")
}

/// Build an `m.room.topic` *state* PDU sitting on `head` (both DAGs). Used as
/// gap-fill ancestry — a state event belongs in the state DAG that a child's
/// `prev_state_events` reference, and a topic set by the creator auth-passes.
fn topic_on(
    sender: &OwnedUserId,
    room_id: &OwnedRoomId,
    head: &OwnedEventId,
    topic: &str,
    ts: u64,
) -> neutrino_event::Event {
    EventBuilder::new(
        sender.clone(),
        "m.room.topic".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .state_key(String::new())
    .content(json!({ "topic": topic }))
    .prev_events(vec![head.clone()])
    .prev_state_events(vec![head.clone()])
    .origin_server_ts(ts)
    .build()
    .expect("build topic")
}

// ── async-worker poll helpers ────────────────────────────────────────────────
//
// `/send` stages PDUs and returns 200 immediately; the background worker
// (`federation::worker`, auto-spawned by the test router) integrates them
// asynchronously. So the e2e tests assert the *immediate* response, then poll
// the store for the eventual outcome. ~5s budget at 10ms granularity — the
// success path has no backoff, so this resolves in tens of ms; the bound only
// guards against a hang.

/// Poll until `id` is committed (present in `events`), returning the row.
async fn wait_committed(store: &SqliteStore, id: &ruma::EventId) -> neutrino_event::Event {
    for _ in 0..500 {
        if let Some(e) = store.get_events(&[id]).await.unwrap().into_iter().next() {
            return e;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("event {id} not committed within timeout");
}

/// Poll until the room's timeline forward extremity set is exactly `{expected}`.
async fn wait_timeline_head(store: &SqliteStore, room_id: &RoomId, expected: &ruma::EventId) {
    let want: std::collections::BTreeSet<OwnedEventId> =
        [expected.to_owned()].into_iter().collect();
    for _ in 0..500 {
        if let Ok(Some((timeline, _state))) = store.forward_extremities(room_id).await
            && timeline == want
        {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("timeline head did not advance to {expected} within timeout");
}

/// Poll until `id` is one of the room's timeline forward extremities (a leaf).
/// Weaker than [`wait_timeline_head`] — used where the async worker may leave a
/// *transient* extra extremity (e.g. a child applied before its timeline parent
/// across two drain passes), which is valid federation behaviour and self-heals.
async fn wait_timeline_contains(store: &SqliteStore, room_id: &RoomId, id: &ruma::EventId) {
    for _ in 0..500 {
        if let Ok(Some((timeline, _state))) = store.forward_extremities(room_id).await
            && timeline.contains(id)
        {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("{id} did not become a timeline extremity within timeout");
}

/// Poll until the room has no staged rows left (the worker drained it).
async fn wait_staging_empty(store: &SqliteStore, room_id: &RoomId) {
    for _ in 0..500 {
        if store
            .staged_for_room(room_id)
            .await
            .map(|v| v.is_empty())
            .unwrap_or(false)
        {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("staging for {room_id} did not drain within timeout");
}

/// Poll until the stub fetcher has recorded at least one call — i.e. the worker
/// reached the gap-fill for a PDU with missing ancestry.
async fn wait_fetch_attempted(fetcher: &StubFetcher) {
    wait_fetch_count(fetcher, 1).await;
}

/// Poll until the stub fetcher has recorded at least `n` calls.
async fn wait_fetch_count(fetcher: &StubFetcher, n: usize) {
    for _ in 0..500 {
        if fetcher.call_count() >= n {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("fetcher was not called {n} times within timeout");
}

/// Poll until the room's staged rows are exactly `expected` (any order).
async fn wait_staged_exactly(store: &SqliteStore, room_id: &RoomId, expected: &[&ruma::EventId]) {
    let want: std::collections::BTreeSet<OwnedEventId> =
        expected.iter().map(|e| (*e).to_owned()).collect();
    for _ in 0..500 {
        if let Ok(rows) = store.staged_for_room(room_id).await {
            let got: std::collections::BTreeSet<OwnedEventId> =
                rows.into_iter().map(|p| p.event_id).collect();
            if got == want {
                return;
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("staging for {room_id} did not settle to {want:?} within timeout");
}

#[tokio::test]
async fn send_accepts_pdu_and_persists() {
    let (app, store, room_id, alice, join_id, _tempfile) = seed_joined_room().await;
    let msg = message_on(
        &alice,
        &room_id,
        &join_id,
        "hello over federation",
        1_700_000_001_000,
    );
    let msg_id = msg.event_id.clone();

    let (status, body) = put_json(&app, &send_path("txn1"), &txn(&[&msg])).await;

    assert_eq!(status, StatusCode::OK, "body = {body}");
    // The PDU was staged: an optimistic empty per-PDU result (no error).
    let result = body.get("pdus").and_then(|p| p.get(msg_id.as_str()));
    assert_eq!(result, Some(&json!({})), "body = {body}");

    // The worker integrates it asynchronously: it lands in the store (not
    // rejected) and the timeline head advances to it.
    let fetched = wait_committed(&store, msg_id.as_ref()).await;
    assert!(!fetched.rejected);
    wait_timeline_head(&store, &room_id, msg_id.as_ref()).await;
}

#[tokio::test]
async fn send_persists_rejected_pdu_as_success_result() {
    // bob — never invited — sends a join PDU into alice's invite-only room.
    // Federation policy: the reject is *persisted*, and from the transaction's
    // point of view the PDU was processed → empty (error-free) result.
    let (app, store, room_id, _alice, join_id, _tempfile) = seed_joined_room().await;
    let bob: OwnedUserId = "@bob:remote.example.org".parse().unwrap();
    let bob_join = EventBuilder::new(
        bob.clone(),
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .state_key(bob.as_str().to_owned())
    .content(json!({ "membership": "join" }))
    .prev_events(vec![join_id.clone()])
    .prev_state_events(vec![join_id.clone()])
    .build()
    .expect("build bob join");
    let bob_join_id = bob_join.event_id.clone();

    let (status, body) = put_json(&app, &send_path("txn1"), &txn(&[&bob_join])).await;

    assert_eq!(status, StatusCode::OK, "body = {body}");
    assert_eq!(
        body.get("pdus").and_then(|p| p.get(bob_join_id.as_str())),
        Some(&json!({})),
        "staging always reports an empty result; body = {body}"
    );
    // The worker persists the reject (federation policy); bob stays absent from
    // current_state.
    let fetched = wait_committed(&store, bob_join_id.as_ref()).await;
    assert!(fetched.rejected);
    assert!(
        store
            .current_state_event(&room_id, "m.room.member", bob.as_str())
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn send_unfillable_ancestry_is_rejected() {
    // A PDU referencing a parent we don't have, and the peer (a no-progress
    // fetcher) returns nothing → the gap is unfillable. `/send` still 200s
    // (staged); the worker tries the gap-fill, fails, and *rejects* the PDU
    // (MSC4242: a server that cannot supply a path to create SHOULD have its
    // `/send` rejected) — it is unstaged, never committed, and never retried.
    let fetcher = StubFetcher::no_progress();
    let (app, store, room_id, alice, join_id, _tempfile) =
        seed_joined_room_with_fetcher(fetcher.clone()).await;
    // An orphan ancestor that is never persisted nor included in the txn.
    let orphan = message_on(&alice, &room_id, &join_id, "orphan", 1_700_000_002_000);
    let child = message_on(
        &alice,
        &room_id,
        &orphan.event_id,
        "child",
        1_700_000_003_000,
    );
    let child_id = child.event_id.clone();

    let (status, body) = put_json(&app, &send_path("txn1"), &txn(&[&child])).await;
    assert_eq!(status, StatusCode::OK, "body = {body}");
    assert_eq!(
        body.get("pdus").and_then(|p| p.get(child_id.as_str())),
        Some(&json!({})),
        "staging succeeds even when the eventual gap-fill won't; body = {body}"
    );

    // The worker reaches the gap-fill (fetcher called), can't ground the
    // ancestry, and drops the child: staging drains without it committing.
    wait_fetch_attempted(&fetcher).await;
    wait_staging_empty(&store, &room_id).await;
    assert!(
        store
            .get_events(&[child_id.as_ref()])
            .await
            .unwrap()
            .is_empty(),
        "child must not be committed when its ancestry is unfillable"
    );
}

#[tokio::test]
async fn send_semantically_malformed_ancestor_terminates_via_cascade_reject() {
    // End-to-end wedge terminator. E_bad fails a state-independent rule (5.1:
    // member without `membership`). If it were DROPped, E_child's
    // PrevStateNotFound would stay retryable and the worker would loop: gapfill
    // → refetch E_bad → drop → back off → forever. Instead E_bad persists as
    // *rejected* and E_child cascade-rejects via PrevStateRejected: two
    // committed rows, drained staging, bounded fetch rounds.
    let fetcher = StubFetcher::no_progress();
    let (app, store, room_id, alice, join_id, _tempfile) =
        seed_joined_room_with_fetcher(fetcher.clone()).await;

    // E_bad can't come from EventBuilder (build refuses to produce it); hand
    // it to from_wire, which classifies it Wire::Rejected (rejected=true
    // baked in). The wrong content hash is fine: member redaction keeps
    // `membership` (absent here), so the redacted event still carries the
    // defect.
    let bad_raw = json!({
        "type": "m.room.member",
        "state_key": "@mallory:remote.example.org",
        "sender": alice.as_str(),
        "room_id": room_id.as_str(),
        "content": {},
        "prev_events": [join_id.as_str()],
        "prev_state_events": [join_id.as_str()],
        "origin_server_ts": 1_700_000_002_000u64,
        "hashes": { "sha256": "wrong" },
    });
    let bad = neutrino_event::event_builder::from_wire(
        serde_json::value::RawValue::from_string(bad_raw.to_string()).expect("valid JSON"),
        Vec::new(),
        neutrino_event::base_version(),
    )
    .expect("parseable PDU")
    .admit_on_faith()
    .into_event();
    let bad_id = bad.event_id.clone();
    let child = message_on(
        &alice,
        &room_id,
        &bad_id,
        "child of doom",
        1_700_000_003_000,
    );
    let child_id = child.event_id.clone();

    // The peer sends only the child; the fetcher serves E_bad on gap-fill.
    fetcher.set_events(&[&bad]);
    let (status, body) = put_json(&app, &send_path("txn1"), &txn(&[&child])).await;
    assert_eq!(status, StatusCode::OK, "body = {body}");

    // Termination: both events commit as rejected and staging drains.
    let bad_row = wait_committed(&store, bad_id.as_ref()).await;
    assert!(
        bad_row.rejected,
        "state-independent rule → persisted rejected"
    );
    let child_row = wait_committed(&store, child_id.as_ref()).await;
    assert!(child_row.rejected, "descendant cascade-rejects");
    wait_staging_empty(&store, &room_id).await;
    assert!(
        fetcher.call_count() <= 2,
        "gap-fill must terminate, not refetch-loop; got {} calls",
        fetcher.call_count()
    );
    // Neither event contaminated the room: mallory absent from state, heads
    // unchanged.
    assert!(
        store
            .current_state_event(&room_id, "m.room.member", "@mallory:remote.example.org")
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn send_gapfills_missing_ancestry_then_accepts() {
    // The success path: a PDU arrives referencing an `orphan` we don't hold; the
    // fetcher supplies the orphan,
    // it is staged → promoted (authed) → and the child is then accepted. Both
    // events end up committed.
    let fetcher = StubFetcher::no_progress();
    let (app, store, room_id, alice, join_id, _tempfile) =
        seed_joined_room_with_fetcher(fetcher.clone()).await;
    // The missing ancestor must be a *state* event (it lives in the state DAG
    // the child references via `prev_state_events`); a non-state parent would
    // be rejected. A topic set by the creator auth-passes.
    let orphan = topic_on(
        &alice,
        &room_id,
        &join_id,
        "set in the gap",
        1_700_000_002_000,
    );
    let child = message_on(
        &alice,
        &room_id,
        &orphan.event_id,
        "child",
        1_700_000_003_000,
    );
    let orphan_id = orphan.event_id.clone();
    let child_id = child.event_id.clone();

    // Now that the orphan exists, make the peer supply it on the next fetch.
    fetcher.set_events(&[&orphan]);

    let (status, body) = put_json(&app, &send_path("txn1"), &txn(&[&child])).await;

    assert_eq!(status, StatusCode::OK, "body = {body}");
    // Optimistic staged result (no error) — the actual accept happens async.
    assert_eq!(
        body.get("pdus").and_then(|p| p.get(child_id.as_str())),
        Some(&json!({})),
        "child should stage; body = {body}"
    );

    // The worker gap-fills the orphan and applies both. Once the child commits,
    // the worker has parked, so the fetch count is stable.
    let child_row = wait_committed(&store, child_id.as_ref()).await;
    assert!(!child_row.rejected);
    // Ancestry grounds in a single round, so exactly one fetch (a needless
    // extra round would mean wasted peer traffic).
    assert_eq!(fetcher.call_count(), 1, "exactly one gap-fill round");

    // Both the fetched orphan and the child are committed (not rejected), and
    // nothing lingers in staging.
    let committed = store
        .get_events(&[orphan_id.as_ref(), child_id.as_ref()])
        .await
        .unwrap();
    assert_eq!(committed.len(), 2, "orphan + child both committed");
    assert!(committed.iter().all(|e| !e.rejected));
    // The worker commits a PDU and unstages it in two separate steps, so the
    // child can be visible in `events` a beat before its (and the orphan's)
    // staged rows are deleted. Wait for the drain to settle before asserting
    // emptiness, rather than racing the worker's follow-up unstage.
    wait_staging_empty(&store, &room_id).await;
    assert!(
        store.staged_for_room(&room_id).await.unwrap().is_empty(),
        "promoted ancestry must be unstaged"
    );
}

#[tokio::test]
async fn send_gapfill_fetch_targets_frontier_and_state_boundary() {
    // Pin the outbound fetch arguments: `latest` is the triggering event (the
    // walk-from point), `earliest` is the room's *state-DAG* forward extremity
    // (not the timeline one), and the first round uses the initial limit. The
    // child's timeline parent is held, so no timeline round precedes the state
    // walk. A no-progress fetcher records one call; the resulting unfillable
    // error is irrelevant here.
    let fetcher = StubFetcher::no_progress();
    let (app, _store, room_id, alice, join_id, _tempfile) =
        seed_joined_room_with_fetcher(fetcher.clone()).await;
    let orphan = topic_on(&alice, &room_id, &join_id, "x", 1_700_000_002_000);
    let child = message_on_split(
        &alice,
        &room_id,
        &join_id,
        &orphan.event_id,
        "child",
        1_700_000_003_000,
    );

    let _ = put_json(&app, &send_path("txn1"), &txn(&[&child])).await;

    // The gap is unfillable (no-progress peer), so the worker rejects the PDU
    // after this one round — pin the *first* round's arguments.
    wait_fetch_attempted(&fetcher).await;
    let calls = fetcher.calls();
    assert!(
        calls[0].state_dag,
        "the gap-fill walk is over the state DAG"
    );
    assert_eq!(
        calls[0].latest,
        vec![child.event_id.clone()],
        "latest is the triggering event (nothing staged yet)"
    );
    assert_eq!(
        calls[0].earliest,
        vec![join_id.clone()],
        "earliest is the state-DAG forward extremity (the join), not the timeline head"
    );
    assert_eq!(
        calls[0].limit, 10,
        "first round uses the initial gap-fill limit"
    );
}

#[tokio::test]
async fn send_gapfills_over_multiple_rounds() {
    // The peer dribbles state ancestry one event per round: child→A→B→join(held).
    // Round 1 fetches A, round 2 fetches B; the loop must double the limit and
    // name only the frontier (A) in `latest` — not the child above it — so the
    // peer resumes below A instead of re-sending it. The child's timeline
    // parent is held, so every round is a state-DAG round.
    let fetcher = StubFetcher::no_progress();
    let (app, store, room_id, alice, join_id, _tempfile) =
        seed_joined_room_with_fetcher(fetcher.clone()).await;
    let b = topic_on(&alice, &room_id, &join_id, "b", 1_700_000_002_000);
    let a = topic_on(&alice, &room_id, &b.event_id, "a", 1_700_000_003_000);
    let child = message_on_split(
        &alice,
        &room_id,
        &join_id,
        &a.event_id,
        "child",
        1_700_000_004_000,
    );
    let child_id = child.event_id.clone();
    // Newest-first dribble: A (child's parent) then B (A's parent).
    fetcher.set_sequence(vec![vec![&a], vec![&b]]);

    let (status, body) = put_json(&app, &send_path("txn1"), &txn(&[&child])).await;

    assert_eq!(status, StatusCode::OK, "body = {body}");
    assert_eq!(
        body.get("pdus").and_then(|p| p.get(child_id.as_str())),
        Some(&json!({})),
        "child stages; body = {body}"
    );

    // The two-round gap-fill all happens inside one worker drain (fetch A, then
    // B, then ground); once the child commits the worker parks, so the recorded
    // calls are stable.
    wait_committed(&store, child_id.as_ref()).await;
    let calls = fetcher.calls();
    assert_eq!(calls.len(), 2, "two gap-fill rounds");
    assert_eq!(calls[0].limit, 10);
    assert_eq!(calls[1].limit, 20, "limit doubles each round");
    assert_eq!(
        calls[1].latest,
        vec![a.event_id.clone()],
        "round 2 names exactly the frontier (A), not the child above it"
    );

    // All of A, B, child committed and not rejected.
    let committed = store
        .get_events(&[a.event_id.as_ref(), b.event_id.as_ref(), child_id.as_ref()])
        .await
        .unwrap();
    assert_eq!(committed.len(), 3, "B + A + child all committed");
    assert!(committed.iter().all(|e| !e.rejected));
}

#[tokio::test]
async fn send_gapfill_walks_timeline_parent_before_state_dag() {
    // The child's `prev_events` and `prev_state_events` both name an event we
    // lack. One timeline-DAG round (`state_dag: false`, `latest` = the child,
    // `earliest` = the timeline head) runs first. The peer answers with the
    // parent, whose own state ancestry is grounded, so no state-DAG round
    // follows and both events commit.
    let fetcher = StubFetcher::no_progress();
    let (app, store, room_id, alice, join_id, _tempfile) =
        seed_joined_room_with_fetcher(fetcher.clone()).await;
    let orphan = topic_on(&alice, &room_id, &join_id, "x", 1_700_000_002_000);
    let child = message_on(
        &alice,
        &room_id,
        &orphan.event_id,
        "child",
        1_700_000_003_000,
    );
    fetcher.set_sequence(vec![vec![&orphan]]);

    let _ = put_json(&app, &send_path("txn1"), &txn(&[&child])).await;

    wait_committed(&store, child.event_id.as_ref()).await;
    let calls = fetcher.calls();
    assert_eq!(calls.len(), 1, "one timeline round grounded everything");
    assert!(
        !calls[0].state_dag,
        "the first round walks the timeline DAG"
    );
    assert_eq!(calls[0].latest, vec![child.event_id.clone()]);
    assert_eq!(
        calls[0].earliest,
        vec![join_id.clone()],
        "earliest is the timeline forward extremity"
    );
    assert_eq!(
        calls[0].limit, 10,
        "the timeline round is bounded at the initial limit"
    );
    let committed = store
        .get_events(&[orphan.event_id.as_ref(), child.event_id.as_ref()])
        .await
        .unwrap();
    assert_eq!(committed.len(), 2, "parent + child committed");
    assert!(committed.iter().all(|e| !e.rejected));
}

#[tokio::test]
async fn send_gapfill_timeline_round_is_best_effort() {
    // The peer has nothing for the timeline round; the state-DAG walk still
    // runs, fetches the parent, and grounds the child.
    let fetcher = StubFetcher::no_progress();
    let (app, store, room_id, alice, join_id, _tempfile) =
        seed_joined_room_with_fetcher(fetcher.clone()).await;
    let orphan = topic_on(&alice, &room_id, &join_id, "x", 1_700_000_002_000);
    let child = message_on(
        &alice,
        &room_id,
        &orphan.event_id,
        "child",
        1_700_000_003_000,
    );
    fetcher.set_sequence(vec![vec![], vec![&orphan]]);

    let _ = put_json(&app, &send_path("txn1"), &txn(&[&child])).await;

    wait_committed(&store, child.event_id.as_ref()).await;
    let calls = fetcher.calls();
    assert_eq!(
        calls.len(),
        2,
        "an empty timeline round, then one state round"
    );
    assert!(!calls[0].state_dag);
    assert!(
        calls[1].state_dag,
        "the state-DAG walk follows the empty timeline round"
    );
    assert_eq!(calls[1].latest, vec![child.event_id.clone()]);
    assert_eq!(calls[1].earliest, vec![join_id.clone()]);
}

#[tokio::test]
async fn send_resend_after_gapfill_is_idempotent() {
    // After a gap-fill commits the child, a re-send (different txn_id, same
    // event) is a clean no-op via the fast-path persisted-check — no error, and
    // no second peer fetch.
    let fetcher = StubFetcher::no_progress();
    let (app, store, room_id, alice, join_id, _tempfile) =
        seed_joined_room_with_fetcher(fetcher.clone()).await;
    let orphan = topic_on(&alice, &room_id, &join_id, "x", 1_700_000_002_000);
    let child = message_on(
        &alice,
        &room_id,
        &orphan.event_id,
        "child",
        1_700_000_003_000,
    );
    let child_id = child.event_id.clone();
    fetcher.set_events(&[&orphan]);

    let (_s1, body1) = put_json(&app, &send_path("txn1"), &txn(&[&child])).await;
    assert_eq!(
        body1.get("pdus").and_then(|p| p.get(child_id.as_str())),
        Some(&json!({})),
        "first send staged; body = {body1}"
    );
    // Let the gap-fill complete and the child commit.
    wait_committed(&store, child_id.as_ref()).await;
    let after_first = fetcher.call_count();

    // Resend under a fresh txn_id (a same txn_id would short-circuit on txn
    // dedup; we want to exercise the apply-level idempotency instead). The
    // handler re-stages the (now-committed) event; the worker applies it via
    // the persisted-check no-op and unstages it — no gap-fill, no re-fetch.
    let (status, body2) = put_json(&app, &send_path("txn2"), &txn(&[&child])).await;
    assert_eq!(status, StatusCode::OK, "body = {body2}");
    assert_eq!(
        body2.get("pdus").and_then(|p| p.get(child_id.as_str())),
        Some(&json!({})),
        "resend stages; body = {body2}"
    );
    // Wait for the worker to actually process the re-staged event (it drains
    // back to empty), then assert it took the fast-path apply — no re-fetch.
    // Deterministic: the count can never exceed `after_first`, since an
    // already-committed event hits the persisted-check, never the gap-fill.
    wait_staging_empty(&store, &room_id).await;
    assert_eq!(
        fetcher.call_count(),
        after_first,
        "resend of an already-committed event must not re-fetch"
    );
}

#[tokio::test]
async fn send_fetcher_failure_leaves_pdu_unapplied() {
    // The peer is unreachable / errors: the worker's gap-fill can't proceed, so
    // the staged PDU is never committed (it backs off and waits for a retry /
    // restart). `/send` itself still 200s — the failure is off the request path.
    let fetcher = StubFetcher::erroring(502);
    let (app, store, room_id, alice, join_id, _tempfile) =
        seed_joined_room_with_fetcher(fetcher.clone()).await;
    let orphan = message_on(&alice, &room_id, &join_id, "orphan", 1_700_000_002_000);
    let child = message_on(
        &alice,
        &room_id,
        &orphan.event_id,
        "child",
        1_700_000_003_000,
    );
    let child_id = child.event_id.clone();

    let (status, body) = put_json(&app, &send_path("txn1"), &txn(&[&child])).await;

    assert_eq!(status, StatusCode::OK, "body = {body}");
    assert_eq!(
        body.get("pdus").and_then(|p| p.get(child_id.as_str())),
        Some(&json!({})),
        "staging succeeds; the peer failure is async; body = {body}"
    );
    // The worker asked the (failing) peer, then gave up for now.
    wait_fetch_attempted(&fetcher).await;
    assert!(
        store
            .get_events(&[child_id.as_ref()])
            .await
            .unwrap()
            .is_empty(),
        "child must not be persisted on fetch failure"
    );
    // A peer failure says nothing about the DAG, so the PDU is *not* rejected:
    // it stays staged (backing off) for a later retry — unlike an unfillable
    // gap, which drops it.
    let staged: Vec<OwnedEventId> = store
        .staged_for_room(&room_id)
        .await
        .unwrap()
        .into_iter()
        .map(|p| p.event_id)
        .collect();
    assert_eq!(
        staged,
        vec![child_id],
        "child stays staged across a transient peer failure"
    );
}

#[tokio::test]
async fn send_unfillable_gapfill_drops_root_with_fetched_ancestry() {
    // The Complement GME05 shape. child → orphan → grandorphan → join, where the
    // peer supplies `orphan` in the timeline round and then nothing for the
    // state walk (grandorphan is never delivered), so the gap is unfillable.
    // `orphan` is staged as ancestry *fetched for* `child`, never a gap-fill
    // root of its own — so it must not be drained as if it had arrived via
    // `/send` and start a `latest=[orphan]` timeline round against the peer. On
    // the unfillable verdict `child` is rejected and `orphan` goes with it:
    // staging drains, nothing commits, and the peer sees exactly the two rounds
    // rooted at `child`.
    let fetcher = StubFetcher::no_progress();
    let (app, store, room_id, alice, join_id, _tempfile) =
        seed_joined_room_with_fetcher(fetcher.clone()).await;
    let grandorphan = topic_on(
        &alice,
        &room_id,
        &join_id,
        "never delivered",
        1_700_000_001_000,
    );
    let orphan = topic_on(
        &alice,
        &room_id,
        &grandorphan.event_id,
        "delivered then rolled back",
        1_700_000_002_000,
    );
    let child = message_on(
        &alice,
        &room_id,
        &orphan.event_id,
        "child",
        1_700_000_003_000,
    );
    let orphan_id = orphan.event_id.clone();
    let child_id = child.event_id.clone();
    // Round 1 (timeline, latest=[child]) yields orphan; the state walk then gets
    // nothing → unfillable.
    fetcher.set_sequence(vec![vec![&orphan]]);

    let (status, body) = put_json(&app, &send_path("txn1"), &txn(&[&child])).await;
    assert_eq!(status, StatusCode::OK, "body = {body}");

    wait_staging_empty(&store, &room_id).await;
    assert!(
        store
            .get_events(&[orphan_id.as_ref(), child_id.as_ref()])
            .await
            .unwrap()
            .is_empty(),
        "neither the child nor the rolled-back orphan may commit"
    );
    // Staging is empty and the worker has parked, so the call log is final.
    let calls = fetcher.calls();
    assert_eq!(
        calls.len(),
        2,
        "one timeline round + one state round, both rooted at child: {calls:?}"
    );
    assert!(!calls[0].state_dag);
    assert_eq!(
        calls[0].latest,
        vec![child_id.clone()],
        "timeline round walks from the received PDU"
    );
    assert!(calls[1].state_dag);
    assert_eq!(
        calls[1].latest,
        vec![orphan_id.clone()],
        "state round walks from the staged frontier"
    );
    assert!(
        !calls
            .iter()
            .any(|c| !c.state_dag && c.latest == vec![orphan_id.clone()]),
        "the fetched orphan must never become its own gap-fill root: {calls:?}"
    );
}

#[tokio::test]
async fn send_transient_gapfill_failure_keeps_fetched_ancestry_and_resumes() {
    // Same DAG as the unfillable case, but the state walk fails with a peer
    // error after the timeline round staged `orphan`. Transient ⇒ the child is
    // kept (backing off) rather than rejected, and the fetched `orphan` is kept
    // too, tagged `fetched_for = child` — so it is neither drained as an
    // independent gap-fill root nor refetched: the retry's `ancestry_gap` sees
    // it staged and resumes the state walk from the frontier below it.
    let fetcher = StubFetcher::no_progress();
    let (app, store, room_id, alice, join_id, _tempfile) =
        seed_joined_room_with_fetcher(fetcher.clone()).await;
    let grandorphan = topic_on(
        &alice,
        &room_id,
        &join_id,
        "never delivered",
        1_700_000_001_000,
    );
    let orphan = topic_on(
        &alice,
        &room_id,
        &grandorphan.event_id,
        "delivered then rolled back",
        1_700_000_002_000,
    );
    let child = message_on(
        &alice,
        &room_id,
        &orphan.event_id,
        "child",
        1_700_000_003_000,
    );
    let orphan_id = orphan.event_id.clone();
    let child_id = child.event_id.clone();
    fetcher.set_sequence_then_error(vec![vec![&orphan]], 502);

    let (status, body) = put_json(&app, &send_path("txn1"), &txn(&[&child])).await;
    assert_eq!(status, StatusCode::OK, "body = {body}");

    // After the failed state round both rows stay staged: the child (backing
    // off) and the orphan fetched for it.
    wait_fetch_count(&fetcher, 2).await;
    wait_staged_exactly(&store, &room_id, &[child_id.as_ref(), orphan_id.as_ref()]).await;
    let rows = store.staged_for_room(&room_id).await.unwrap();
    let orphan_row = rows.iter().find(|p| p.event_id == orphan_id).unwrap();
    assert_eq!(
        orphan_row.fetched_for.as_ref(),
        Some(&child_id),
        "the orphan is tagged as ancestry fetched for the child"
    );
    assert_eq!(
        rows.iter()
            .find(|p| p.event_id == child_id)
            .unwrap()
            .fetched_for,
        None,
        "the /send PDU is a root"
    );
    assert!(
        store
            .get_events(&[orphan_id.as_ref(), child_id.as_ref()])
            .await
            .unwrap()
            .is_empty(),
        "nothing commits on a transient failure"
    );

    // The child's backoff expires and it retries. Its timeline parent (orphan)
    // is now held (staged), so no timeline round; the state walk resumes from
    // the staged frontier — a *state* round with `latest=[orphan]`.
    wait_fetch_count(&fetcher, 3).await;
    let calls = fetcher.calls();
    assert!(!calls[0].state_dag);
    assert_eq!(calls[0].latest, vec![child_id.clone()]);
    assert!(calls[1].state_dag);
    assert_eq!(calls[1].latest, vec![orphan_id.clone()]);
    assert!(
        calls[2].state_dag,
        "the retry resumes the state walk, no timeline refetch: {calls:?}"
    );
    assert_eq!(calls[2].latest, vec![orphan_id.clone()]);
    assert!(
        !calls
            .iter()
            .any(|c| !c.state_dag && c.latest == vec![orphan_id.clone()]),
        "the fetched orphan must never become its own gap-fill root: {calls:?}"
    );
}

#[tokio::test]
async fn send_rate_limited_gapfill_keeps_the_pdu_and_retries() {
    // A 429 is not the peer's final word: the PDU backs off and retries rather
    // than being rejected like other 4xx answers.
    let fetcher = StubFetcher::erroring(429);
    let (app, store, room_id, alice, join_id, _tempfile) =
        seed_joined_room_with_fetcher(fetcher.clone()).await;
    let orphan = topic_on(&alice, &room_id, &join_id, "x", 1_700_000_002_000);
    let child = message_on_split(
        &alice,
        &room_id,
        &join_id,
        &orphan.event_id,
        "child",
        1_700_000_003_000,
    );

    let (status, body) = put_json(&app, &send_path("txn1"), &txn(&[&child])).await;
    assert_eq!(status, StatusCode::OK, "body = {body}");

    wait_fetch_count(&fetcher, 2).await;
    assert!(
        store
            .staged_for_room(&room_id)
            .await
            .unwrap()
            .iter()
            .any(|p| p.event_id == child.event_id),
        "a rate-limited gap-fill keeps the PDU staged"
    );
}

/// Sends a PDU whose state parent is missing, against a fetcher that always
/// answers `code`.
async fn send_with_gapfill_status(
    code: u16,
) -> (
    axum::Router,
    Arc<StubFetcher>,
    Arc<SqliteStore>,
    OwnedRoomId,
    OwnedEventId,
    TempDir,
) {
    let fetcher = StubFetcher::erroring(code);
    let (app, store, room_id, alice, join_id, tempfile) =
        seed_joined_room_with_fetcher(fetcher.clone()).await;
    let orphan = topic_on(&alice, &room_id, &join_id, "x", 1_700_000_002_000);
    let child = message_on_split(
        &alice,
        &room_id,
        &join_id,
        &orphan.event_id,
        "child",
        1_700_000_003_000,
    );
    let (status, body) = put_json(&app, &send_path("txn1"), &txn(&[&child])).await;
    assert_eq!(status, StatusCode::OK, "body = {body}");
    (app, fetcher, store, room_id, child.event_id, tempfile)
}

#[tokio::test]
async fn send_gapfill_refused_as_unauthorised_or_timed_out_retries() {
    for code in [401, 403, 408] {
        let (_app, fetcher, store, room_id, child_id, _tempfile) =
            send_with_gapfill_status(code).await;
        wait_fetch_count(&fetcher, 2).await;
        assert!(
            store
                .staged_for_room(&room_id)
                .await
                .unwrap()
                .iter()
                .any(|p| p.event_id == child_id),
            "HTTP {code} from the gap-fill peer must keep the PDU staged"
        );
    }
}

#[tokio::test]
async fn send_gapfill_bad_request_or_not_found_rejects_the_pdu() {
    for code in [400, 404] {
        let (_app, fetcher, store, room_id, child_id, _tempfile) =
            send_with_gapfill_status(code).await;
        wait_fetch_attempted(&fetcher).await;
        wait_staging_empty(&store, &room_id).await;
        assert!(
            store
                .get_events(&[child_id.as_ref()])
                .await
                .unwrap()
                .is_empty(),
            "HTTP {code} from the gap-fill peer must reject the PDU"
        );
    }
}

#[tokio::test]
async fn send_toposorts_out_of_order_batch() {
    // Two new message events arrive in the same transaction, child *before*
    // parent in the array. The handler must toposort so the parent applies
    // first; both end up accepted.
    let (app, store, room_id, alice, join_id, _tempfile) = seed_joined_room().await;
    let first = message_on(&alice, &room_id, &join_id, "first", 1_700_000_001_000);
    // `second` chains the timeline off `first` but its state head stays the
    // join (messages don't move the state DAG), so `prev_state_events` points
    // at `join_id`, not at the `first` message.
    let second = EventBuilder::new(
        alice.clone(),
        "m.room.message".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .content(json!({ "msgtype": "m.text", "body": "second" }))
    .prev_events(vec![first.event_id.clone()])
    .prev_state_events(vec![join_id.clone()])
    .origin_server_ts(1_700_000_002_000)
    .build()
    .expect("build second");
    let (first_id, second_id) = (first.event_id.clone(), second.event_id.clone());

    // child (second) listed before parent (first). The worker integrates the
    // whole batch off the request path; both must end up committed (not
    // rejected) regardless of array order. Deterministic toposort *ordering* is
    // covered by `toposort_orders_parents_before_children` below — here we only
    // assert durability + that the child lands as a timeline leaf, because the
    // async worker may drain the two across separate passes (a child applied
    // before its timeline parent is valid out-of-order federation receipt and
    // leaves a transient extra extremity that self-heals).
    let (status, body) = put_json(&app, &send_path("txn1"), &txn(&[&second, &first])).await;

    assert_eq!(status, StatusCode::OK, "body = {body}");
    assert_eq!(
        body.get("pdus").and_then(|p| p.get(first_id.as_str())),
        Some(&json!({})),
        "body = {body}"
    );
    assert_eq!(
        body.get("pdus").and_then(|p| p.get(second_id.as_str())),
        Some(&json!({})),
        "body = {body}"
    );
    // Both commit, neither rejected; the child is a timeline extremity.
    let first_row = wait_committed(&store, first_id.as_ref()).await;
    let second_row = wait_committed(&store, second_id.as_ref()).await;
    assert!(!first_row.rejected && !second_row.rejected);
    wait_timeline_contains(&store, &room_id, second_id.as_ref()).await;
}

#[tokio::test]
async fn send_handles_duplicate_pdu_in_batch() {
    // A peer repeats the same PDU bytes in one transaction, and a third event
    // references it. The duplicate must be dropped before staging, or
    // `toposort`'s indegree bookkeeping underflows (panic in debug); both
    // distinct events are accepted.
    let (store, _tempfile) = fresh_store().await;
    let alice = alice();
    let create = EventBuilder::new(
        alice.clone(),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .build()
    .expect("build create");
    let room_id = create.room_id.clone();
    let create_id = create.event_id.clone();
    store.create_room(&create, &[]).await.expect("create_room");
    let app = router_with_store(config(), store.clone());

    let join = EventBuilder::new(
        alice.clone(),
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .state_key(alice.as_str().to_owned())
    .content(json!({ "membership": "join" }))
    .prev_events(vec![create_id.clone()])
    .prev_state_events(vec![create_id.clone()])
    .build()
    .expect("build join");
    let join_id = join.event_id.clone();
    let msg = message_on(&alice, &room_id, &join_id, "after join", 1_700_000_002_000);
    let msg_id = msg.event_id.clone();

    // `join` appears twice, `msg` (which references join) once. The handler
    // dedups by event_id before staging (and staging is event_id-keyed), so the
    // worker's toposort never sees the duplicate that would otherwise underflow it.
    let (status, body) = put_json(&app, &send_path("txn1"), &txn(&[&join, &join, &msg])).await;

    assert_eq!(status, StatusCode::OK, "body = {body}");
    assert_eq!(
        body.get("pdus").and_then(|p| p.get(join_id.as_str())),
        Some(&json!({})),
        "body = {body}"
    );
    assert_eq!(
        body.get("pdus").and_then(|p| p.get(msg_id.as_str())),
        Some(&json!({})),
        "body = {body}"
    );
    // Both distinct events persisted; the message ends up the timeline head.
    wait_committed(&store, join_id.as_ref()).await;
    wait_timeline_head(&store, &room_id, msg_id.as_ref()).await;
}

#[tokio::test]
async fn send_is_idempotent_on_duplicate_txn_id() {
    let (app, store, room_id, alice, join_id, _tempfile) = seed_joined_room().await;
    let msg = message_on(&alice, &room_id, &join_id, "once", 1_700_000_001_000);
    let msg_id = msg.event_id.clone();

    let (s1, _) = put_json(&app, &send_path("dup"), &txn(&[&msg])).await;
    assert_eq!(s1, StatusCode::OK);
    // The worker integrates it.
    wait_committed(&store, msg_id.as_ref()).await;

    // Re-send the same (origin, txn_id): acknowledged without reprocessing,
    // empty results map (the cheap whole-txn dedup short-circuits before any
    // staging).
    let (s2, body2) = put_json(&app, &send_path("dup"), &txn(&[&msg])).await;
    assert_eq!(s2, StatusCode::OK);
    assert_eq!(body2, json!({ "pdus": {} }), "body = {body2}");

    // The event is present exactly once.
    let fetched = store.get_events(&[msg_id.as_ref()]).await.unwrap();
    assert_eq!(fetched.len(), 1);
}

#[tokio::test]
async fn send_accepts_trimmed_envelope_and_keys_it_off_the_header_origin() {
    // What our own sender now puts on the wire: `pdus` and nothing else — no
    // `origin`, no `origin_server_ts`, no empty `edus` (matrix-spec#374). The
    // network-attested `X-Matrix` origin supplies the identity, so the PDU is
    // staged and integrated exactly as with a full envelope.
    let (app, store, room_id, alice, join_id, _tempfile) = seed_joined_room().await;
    let msg = message_on(&alice, &room_id, &join_id, "trimmed", 1_700_000_001_000);
    let msg_id = msg.event_id.clone();
    let pdu: Value = serde_json::from_str(msg.raw.get()).expect("pdu raw is valid JSON");

    let (status, body) =
        put_json(&app, &send_path("trim1"), &json!({ "pdus": [pdu.clone()] })).await;

    assert_eq!(status, StatusCode::OK, "body = {body}");
    assert_eq!(
        body.get("pdus").and_then(|p| p.get(msg_id.as_str())),
        Some(&json!({})),
        "body = {body}"
    );
    wait_committed(&store, msg_id.as_ref()).await;
    wait_timeline_head(&store, &room_id, msg_id.as_ref()).await;

    // Txn dedup is keyed off the header origin, not the (absent) body one: the
    // resend short-circuits to an empty results map.
    let (s2, body2) = put_json(&app, &send_path("trim1"), &json!({ "pdus": [pdu] })).await;
    assert_eq!(s2, StatusCode::OK);
    assert_eq!(body2, json!({ "pdus": {} }), "body = {body2}");
}

#[tokio::test]
async fn send_ignores_edus() {
    // A transaction carrying EDUs is accepted; the EDUs are dropped and the
    // PDU is still staged + processed.
    let (app, store, room_id, alice, join_id, _tempfile) = seed_joined_room().await;
    let msg = message_on(&alice, &room_id, &join_id, "with edus", 1_700_000_001_000);
    let msg_id = msg.event_id.clone();
    let mut body = txn(&[&msg]);
    body["edus"] = json!([{ "edu_type": "m.typing", "content": {} }]);

    let (status, resp) = put_json(&app, &send_path("txn1"), &body).await;

    assert_eq!(status, StatusCode::OK, "body = {resp}");
    assert_eq!(
        resp.get("pdus").and_then(|p| p.get(msg_id.as_str())),
        Some(&json!({})),
        "body = {resp}"
    );
    // The PDU is integrated despite the EDUs in the envelope.
    wait_committed(&store, msg_id.as_ref()).await;
}

#[tokio::test]
async fn send_rejects_oversized_transaction() {
    let (app, _store, room_id, alice, join_id, _tempfile) = seed_joined_room().await;
    // 51 PDUs > the 50 spec maximum.
    let events: Vec<neutrino_event::Event> = (0..51)
        .map(|i| message_on(&alice, &room_id, &join_id, "x", 1_700_000_001_000 + i))
        .collect();
    let refs: Vec<&neutrino_event::Event> = events.iter().collect();

    let (status, body) = put_json(&app, &send_path("txn1"), &txn(&refs)).await;

    assert_eq!(status, StatusCode::BAD_REQUEST, "body = {body}");
    assert_eq!(
        body.get("errcode").and_then(Value::as_str),
        Some("M_INVALID_PARAM"),
        "body = {body}"
    );
}

#[tokio::test]
async fn send_empty_transaction_is_ok() {
    let (app, _store, _room_id, _alice, _join_id, _tempfile) = seed_joined_room().await;
    let (status, body) = put_json(
        &app,
        &send_path("txn1"),
        &json!({ "origin": "remote.example.org", "origin_server_ts": 1u64 }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body = {body}");
    assert_eq!(body, json!({ "pdus": {} }), "body = {body}");
}

/// A room this server holds but is not in: [`peer_user`] created and joined it.
/// Returns the router, the store, the room id and the join's id (the sole head).
async fn seed_room_we_are_not_in() -> (
    axum::Router,
    Arc<SqliteStore>,
    OwnedRoomId,
    OwnedEventId,
    TempDir,
) {
    let (store, tempfile) = fresh_store().await;
    let peer = peer_user();
    let create = EventBuilder::new(
        peer.clone(),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .build()
    .expect("build create");
    let room_id = create.room_id.clone();
    let join = EventBuilder::new(
        peer.clone(),
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .state_key(peer.to_string())
    .content(json!({ "membership": "join" }))
    .prev_events(vec![create.event_id.clone()])
    .prev_state_events(vec![create.event_id.clone()])
    .build()
    .expect("build join");
    let join_id = join.event_id.clone();
    store
        .create_room(&create, &[join])
        .await
        .expect("create_room");
    let router = router_with_store_and_fetcher(config(), store.clone(), StubFetcher::no_progress());
    (router, store, room_id, join_id, tempfile)
}

/// [`put_json`], marked as one copy of a group's shared transmission.
async fn put_grouped(app: &axum::Router, path: &str, body: &Value) -> (StatusCode, Value) {
    let req = Request::builder()
        .method("PUT")
        .uri(path)
        .header("content-type", "application/json")
        .header(neutrino_lb::GROUP_HEADER, "2")
        .body(Body::from(serde_json::to_vec(body).unwrap()))
        .unwrap();
    drive(app, req).await
}

#[tokio::test]
async fn grouped_send_for_a_room_we_are_not_in_is_404_and_stages_nothing() {
    let (app, store, room_id, join_id, _tempfile) = seed_room_we_are_not_in().await;
    let msg = message_on(
        &peer_user(),
        &room_id,
        &join_id,
        "not ours",
        1_700_000_001_000,
    );

    let (status, body) = put_grouped(&app, &send_path("g1"), &txn(&[&msg])).await;

    assert_eq!(status, StatusCode::NOT_FOUND, "body = {body}");
    assert_eq!(body["errcode"], "M_NOT_FOUND", "body = {body}");
    assert!(store.staged_for_room(&room_id).await.unwrap().is_empty());
    let origin = <&ServerName>::try_from(TEST_PEER).unwrap();
    assert!(
        !neutrino_store::FederationInbox::federation_txn_seen(&*store, origin, "g1")
            .await
            .unwrap(),
        "the transaction is not recorded"
    );
}

#[tokio::test]
async fn grouped_send_for_a_room_we_are_in_is_accepted() {
    let (app, store, room_id, alice, join_id, _tempfile) = seed_joined_room().await;
    let msg = message_on(&alice, &room_id, &join_id, "grouped", 1_700_000_001_000);

    let (status, body) = put_grouped(&app, &send_path("g1"), &txn(&[&msg])).await;

    assert_eq!(status, StatusCode::OK, "body = {body}");
    assert_eq!(
        body["pdus"][msg.event_id.as_str()],
        json!({}),
        "body = {body}"
    );
    wait_committed(&store, &msg.event_id).await;
}

#[tokio::test]
async fn ungrouped_send_for_a_room_we_are_not_in_is_accepted() {
    let (app, _store, room_id, join_id, _tempfile) = seed_room_we_are_not_in().await;
    let msg = message_on(
        &peer_user(),
        &room_id,
        &join_id,
        "not ours",
        1_700_000_001_000,
    );

    let (status, body) = put_json(&app, &send_path("u1"), &txn(&[&msg])).await;

    assert_eq!(status, StatusCode::OK, "body = {body}");
    assert_eq!(
        body["pdus"][msg.event_id.as_str()],
        json!({}),
        "body = {body}"
    );
}

#[tokio::test]
async fn send_malformed_body_returns_400() {
    let (app, _store, _room_id, _alice, _join_id, _tempfile) = seed_joined_room().await;
    let req = Request::builder()
        .method("PUT")
        .uri(send_path("txn1"))
        .header("content-type", "application/json")
        .body(Body::from(b"not json".to_vec()))
        .unwrap();
    let (status, body) = drive(&app, req).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body = {body}");
}

#[tokio::test]
async fn worker_drains_rows_staged_before_startup() {
    // Restart recovery: PDUs staged by a previous run (here: staged directly,
    // simulating a crash after staging but before processing) are drained when
    // the worker starts — its startup enumeration of `staged_rooms()` picks the
    // room up with no poke from the handler.
    let (store, _tempfile) = fresh_store().await;
    let alice = alice();
    let create = EventBuilder::new(
        alice.clone(),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .build()
    .expect("build create");
    let room_id = create.room_id.clone();
    let create_id = create.event_id.clone();
    let join = EventBuilder::new(
        alice.clone(),
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .state_key(alice.as_str().to_owned())
    .content(json!({ "membership": "join" }))
    .prev_events(vec![create_id.clone()])
    .prev_state_events(vec![create_id.clone()])
    .build()
    .expect("build join");
    let join_id = join.event_id.clone();
    store
        .create_room(&create, &[join])
        .await
        .expect("create_room");

    // Stage a message *before* the router (and therefore the worker) exists.
    let msg = message_on(
        &alice,
        &room_id,
        &join_id,
        "staged before boot",
        1_700_000_001_000,
    );
    let msg_id = msg.event_id.clone();
    let origin: &ServerName = "remote.example.org".try_into().unwrap();
    assert!(
        store
            .stage_pdu(origin, &room_id, &msg.event_id, &msg.raw, None)
            .await
            .unwrap()
    );

    // Mounting the router spawns the worker, which enumerates the staged room
    // on startup and drains it — no `/send` request involved.
    let _app = router_with_store_and_fetcher(config(), store.clone(), StubFetcher::no_progress());
    wait_committed(&store, msg_id.as_ref()).await;
    wait_timeline_head(&store, &room_id, msg_id.as_ref()).await;
}

#[tokio::test]
async fn worker_wedged_pdu_does_not_block_sibling() {
    // One PDU has missing ancestry and the peer keeps failing (a transient
    // error, so it backs off rather than being rejected); an independent,
    // directly-appliable PDU in the same room must still be processed. Proves a
    // backing-off event is skipped, not head-of-line blocking.
    let fetcher = StubFetcher::erroring(502);
    let (app, store, room_id, alice, join_id, _tempfile) =
        seed_joined_room_with_fetcher(fetcher.clone()).await;

    // Wedged: references an orphan we never hold and the peer never supplies.
    let orphan = message_on(&alice, &room_id, &join_id, "orphan", 1_700_000_002_000);
    let wedged = message_on(
        &alice,
        &room_id,
        &orphan.event_id,
        "wedged",
        1_700_000_003_000,
    );
    // Healthy: sits directly on the committed join, applies immediately.
    let healthy = message_on(&alice, &room_id, &join_id, "healthy", 1_700_000_004_000);
    let wedged_id = wedged.event_id.clone();
    let healthy_id = healthy.event_id.clone();

    let (status, _) = put_json(&app, &send_path("txn1"), &txn(&[&wedged, &healthy])).await;
    assert_eq!(status, StatusCode::OK);

    // `healthy` commits despite the wedged sibling, and the wedged PDU reaches
    // its (failing) gap-fill so it is now in a backoff window.
    wait_committed(&store, healthy_id.as_ref()).await;
    wait_fetch_attempted(&fetcher).await;

    // Second wave: a *fresh* event arrives after `wedged` has failed once and is
    // backing off. It must still drain — proving a permanently-failing PDU never
    // head-of-line-blocks later arrivals across drain passes (the worker re-reads
    // the backlog and makes progress on the eligible event whether `wedged` is
    // skipped in its backoff window or retried-and-fails again). The first wave
    // alone can't show this: there both PDUs were indegree-0 and processed in one
    // pass, so `healthy` would commit even if backoff were broken.
    let healthy2 = message_on(&alice, &room_id, &join_id, "healthy2", 1_700_000_005_000);
    let healthy2_id = healthy2.event_id.clone();
    let (status, _) = put_json(&app, &send_path("txn2"), &txn(&[&healthy2])).await;
    assert_eq!(status, StatusCode::OK);
    wait_committed(&store, healthy2_id.as_ref()).await;

    // The wedged PDU is still uncommitted (the peer never answered).
    assert!(
        store
            .get_events(&[wedged_id.as_ref()])
            .await
            .unwrap()
            .is_empty(),
        "the wedged PDU must not be committed"
    );
}

#[tokio::test]
async fn send_drops_pdu_for_unknown_room() {
    // A PDU for a room we never created (never joined) is dropped by the worker
    // rather than retried forever — otherwise a peer could accumulate
    // un-drainable staged rows + a permanent per-room task by naming nonexistent
    // rooms. `/send` still 200s (the drop is async, off the request path).
    let (app, store, _room_id, alice, _join_id, _tempfile) = seed_joined_room().await;

    // A standalone room id we never register, plus a message that references it.
    let other_create = EventBuilder::new(
        alice.clone(),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .build()
    .expect("build create");
    let other_room = other_create.room_id.clone();
    let msg = message_on(
        &alice,
        &other_room,
        &other_create.event_id,
        "into the void",
        1_700_000_009_000,
    );
    let msg_id = msg.event_id.clone();

    let (status, body) = put_json(&app, &send_path("txn1"), &txn(&[&msg])).await;
    assert_eq!(status, StatusCode::OK, "body = {body}");

    // The worker drains the staged row by *dropping* it (unknown room), so
    // staging empties and the event is never committed.
    wait_staging_empty(&store, &other_room).await;
    assert!(
        store
            .get_events(&[msg_id.as_ref()])
            .await
            .unwrap()
            .is_empty(),
        "a PDU for an unknown room must not be committed"
    );
}

#[tokio::test]
async fn reconcile_converges_on_advertised_head() {
    // Anti-entropy's whole point: a peer advertises a forward extremity we were
    // never sent (the divergence a point-in-time fan-out snapshot can produce),
    // and we converge — pull the head, stage it, and apply it through the normal
    // worker pipeline — with NO PDU in the transaction. This is the convergence
    // invariant the mechanism exists to guarantee.
    let fetcher = StubFetcher::no_progress();

    // Seed a room *shared with the peer*: create ← alice-join ← peer-join, so the
    // advertising peer (TEST_PEER) is a joined member — required by the reconcile
    // honour-path's membership gate. `peer-join` is the sole head of both DAGs.
    let (store, _tempfile) = fresh_store().await;
    let alice = alice();
    let peer = peer_user();
    let create = EventBuilder::new(
        alice.clone(),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .build()
    .expect("build create");
    let room_id = create.room_id.clone();
    let alice_join = EventBuilder::new(
        alice.clone(),
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .state_key(alice.to_string())
    .content(json!({ "membership": "join" }))
    .prev_events(vec![create.event_id.clone()])
    .prev_state_events(vec![create.event_id.clone()])
    .build()
    .expect("build alice join");
    let peer_join = EventBuilder::new(
        peer.clone(),
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .state_key(peer.to_string())
    .content(json!({ "membership": "join" }))
    .prev_events(vec![alice_join.event_id.clone()])
    .prev_state_events(vec![alice_join.event_id.clone()])
    .build()
    .expect("build peer join");
    let head = peer_join.event_id.clone();
    store
        .create_room(&create, &[alice_join, peer_join])
        .await
        .expect("create_room");
    let app = router_with_store_and_fetcher(config(), store.clone(), fetcher.clone());

    // The event the peer holds and we lack: a message from the peer on the head,
    // so once fetched its ancestry is already grounded (no further gap-fill).
    let missing = message_on(
        &peer,
        &room_id,
        &head,
        "only on the peer",
        1_700_000_002_000,
    );
    let missing_id = missing.event_id.clone();
    // The peer serves it from the `get_missing_events` we issue on the pull.
    fetcher.set_events(&[&missing]);

    // A transaction with NO pdus, advertising the peer's heads: its timeline head
    // is `missing` (we don't hold it), its state head is our shared join (we do).
    let body = json!({
        "origin": TEST_PEER,
        "origin_server_ts": 1_700_000_000_000u64,
        "pdus": [],
        "forward_extremities": {
            room_id.as_str(): {
                "timeline": [missing_id.as_str()],
                "state": [head.as_str()],
            }
        }
    });
    let (status, resp) = put_json(&app, &send_path("ae-txn"), &body).await;
    assert_eq!(status, StatusCode::OK, "body = {resp}");

    // We pull the advertised head and the worker applies it: it commits (auth
    // passes, not rejected) and becomes our timeline head — converged on the
    // peer's view without any event being pushed to us.
    let row = wait_committed(&store, missing_id.as_ref()).await;
    assert!(!row.rejected, "reconciled event must auth-pass and commit");
    wait_timeline_head(&store, &room_id, missing_id.as_ref()).await;

    // Exactly one pull: the unknown timeline head triggered a fetch; the
    // already-held state head (our shared join) did not. A regression that
    // re-fetches held heads, or pulls per-DAG unconditionally, fails here.
    assert_eq!(
        fetcher.call_count(),
        1,
        "only the unknown head is pulled; the held state head triggers no fetch",
    );
}

#[tokio::test]
async fn reconcile_ignores_advertisement_from_non_member_peer() {
    // Honour-side: the advertising peer (TEST_PEER) is NOT a member of the room
    // (only alice, local, is). The honour-path's membership gate must drop the
    // advertisement *without issuing any fetch* — an unauthenticated peer can't
    // induce us to pull for a room it isn't in. Unit-tests `reconcile_room`
    // directly (it's awaited, so `call_count` is checked deterministically — no
    // race against a fire-and-forget task).
    let fetcher = StubFetcher::no_progress();
    let (_app, store, room_id, _alice, join_id, _tempfile) =
        seed_joined_room_with_fetcher(fetcher.clone()).await;
    let (poke_tx, _poke_rx) = tokio::sync::mpsc::channel(8);
    let peer: &ServerName = TEST_PEER.try_into().unwrap();

    // Advertise a head we don't hold. Were the peer a member, this would trigger a
    // get_missing_events; since it isn't, reconcile returns before fetching.
    let ghost: OwnedEventId = "$AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        .try_into()
        .unwrap();
    let advertised = neutrino_engine::ForwardExtremities {
        timeline: vec![ghost],
        state: vec![join_id],
    };
    neutrino_engine::reconcile::reconcile_room(
        &*store,
        &*fetcher,
        &neutrino_event::EventPolicy::trusted_network(),
        &poke_tx,
        peer,
        &room_id,
        &advertised,
    )
    .await;

    assert_eq!(
        fetcher.call_count(),
        0,
        "an advertisement from a non-member peer must trigger no fetch",
    );
}

/// Build a message PDU whose two parent lists differ — `prev_events` on the
/// timeline head, `prev_state_events` on the state-DAG head. This is the shape of
/// every real message once a room has any timeline history (only the first message
/// after a state event has them equal, which is all [`message_on`] can express).
fn message_on_split(
    sender: &OwnedUserId,
    room_id: &OwnedRoomId,
    prev: &OwnedEventId,
    prev_state: &OwnedEventId,
    body: &str,
    ts: u64,
) -> neutrino_event::Event {
    EventBuilder::new(
        sender.clone(),
        "m.room.message".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .content(json!({ "msgtype": "m.text", "body": body }))
    .prev_events(vec![prev.clone()])
    .prev_state_events(vec![prev_state.clone()])
    .origin_server_ts(ts)
    .build()
    .expect("build message")
}

#[tokio::test]
async fn send_response_omits_extremities_the_sender_already_holds() {
    // Byte thrift, response side. Staging is asynchronous, so at response time our
    // heads are still the pre-transaction ones — which for a converged room are
    // exactly what the incoming PDU references. Advertising them back would tell
    // the sender only about events it authored or built on, so the field is
    // omitted entirely.
    // A room we share with the peer: alice's join, then zara's (zara is on
    // TEST_PEER, the origin `drive` injects). Zara's join is the head of both DAGs.
    let (app, store, room_id, join_id, _tmp) = seed_room(&[
        (
            ALICE,
            "m.room.member",
            ALICE,
            json!({ "membership": "join" }),
        ),
        (ZARA, "m.room.member", ZARA, json!({ "membership": "join" })),
    ])
    .await;
    let peer: OwnedUserId = ZARA.parse().expect("zara");

    // First transaction moves our timeline head to `first` (the state head stays
    // the join — a message never advances the state DAG).
    let first = message_on(&peer, &room_id, &join_id, "first", 1_700_000_001_000);
    let (status, _) = put_json(&app, &send_path("t1"), &txn(&[&first])).await;
    assert_eq!(status, StatusCode::OK);
    wait_timeline_head(&store, &room_id, first.event_id.as_ref()).await;

    // Second transaction: the peer's own next message, sitting on both our heads.
    let second = message_on_split(
        &peer,
        &room_id,
        &first.event_id,
        &join_id,
        "second",
        1_700_000_002_000,
    );
    let (status, resp) = put_json(&app, &send_path("t2"), &txn(&[&second])).await;
    assert_eq!(status, StatusCode::OK, "body = {resp}");
    assert!(
        resp.get("forward_extremities").is_none(),
        "both our heads are covered by the sender's own PDU, so the whole field \
         must be omitted: {resp}"
    );
}

#[tokio::test]
async fn send_response_keeps_a_timeline_head_a_relayed_pdu_may_not_hold() {
    // The `prev_events` half of the response filter is conditional on authorship:
    // a server that merely *relays* a PDU may never have fetched that PDU's
    // timeline parents (they are not needed to auth it, and a missing timeline
    // parent is never gap-filled). So for a relayed PDU our timeline head must
    // still be advertised, while the state head — which the relaying server
    // provably holds, having applied the event — is still stripped.
    // A room we share with the peer: alice's join, then zara's (zara is on
    // TEST_PEER, the origin `drive` injects). Zara's join is the head of both DAGs.
    let (app, store, room_id, join_id, _tmp) = seed_room(&[
        (
            ALICE,
            "m.room.member",
            ALICE,
            json!({ "membership": "join" }),
        ),
        (ZARA, "m.room.member", ZARA, json!({ "membership": "join" })),
    ])
    .await;
    let peer: OwnedUserId = ZARA.parse().expect("zara");

    let first = message_on(&peer, &room_id, &join_id, "first", 1_700_000_001_000);
    let (status, _) = put_json(&app, &send_path("t1"), &txn(&[&first])).await;
    assert_eq!(status, StatusCode::OK);
    wait_timeline_head(&store, &room_id, first.event_id.as_ref()).await;

    // Same shape as the test above, but authored on a third server — TEST_PEER is
    // relaying it, so its `prev_events` prove nothing about what TEST_PEER holds.
    let relayed_author: OwnedUserId = "@carol:third.example".parse().unwrap();
    let relayed = message_on_split(
        &relayed_author,
        &room_id,
        &first.event_id,
        &join_id,
        "relayed",
        1_700_000_002_000,
    );
    let (status, resp) = put_json(&app, &send_path("t2"), &txn(&[&relayed])).await;
    assert_eq!(status, StatusCode::OK, "body = {resp}");
    let advert = &resp["forward_extremities"][room_id.as_str()];
    assert_eq!(
        advert["timeline"],
        json!([first.event_id.as_str()]),
        "a relayed PDU's `prev_events` cannot strip our timeline head: {resp}"
    );
    assert_eq!(
        advert["state"],
        json!([]),
        "the state head is still stripped — the relaying server applied the PDU, \
         so it holds the state-DAG parents: {resp}"
    );
}

#[tokio::test]
async fn backfill_rejects_non_member_origin() {
    // The backfill consumer uses the same `server_in_room` gate (separate handler).
    // The room is shared only with TEST_PEER.
    let (app, room_id, _create_id, msgs, _tempfile) = build_seeded_router(2).await;
    let path = backfill_path(room_id.as_str(), &[msgs[1].as_str()], Some(10));

    // Stranger server (valid header, not self, not in the room) → 403.
    let req = Request::builder()
        .method("GET")
        .uri(&path)
        .header(
            "authorization",
            r#"X-Matrix origin="stranger.example",destination="example.org""#,
        )
        .body(Body::empty())
        .unwrap();
    let (status, b) = oneshot_json(&app, req).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "non-member backfill: {b}");
    assert_eq!(
        b.get("errcode").and_then(Value::as_str),
        Some("M_FORBIDDEN")
    );

    // Positive control: the room's member server is allowed.
    let req = Request::builder()
        .method("GET")
        .uri(&path)
        .header(
            "authorization",
            r#"X-Matrix origin="remote.example.org",destination="example.org""#,
        )
        .body(Body::empty())
        .unwrap();
    let (status, _) = oneshot_json(&app, req).await;
    assert_eq!(status, StatusCode::OK, "member origin must be allowed");
}

// ===================================================================
// Server-Server join — inbound make_join + send_join,
// where WE are the resident server. A remote user (`@zara:remote.example.org`)
// joins a room we host. `@zara`'s server matches the `X-Matrix` origin that
// `drive` injects, so the sender-on-origin checks pass.
// ===================================================================

const ALICE: &str = "@alice:example.org";
const ZARA: &str = "@zara:remote.example.org";
const YAN: &str = "@yan:other.example";

/// Seed a room created by `alice` (our user). `initial` is a chain of state
/// events linked oldest-first after the create event (each references the
/// previous as its sole `prev`/`prev_state`). Returns the router (mounted over
/// the seeded store), a store handle (for outbox/state assertions), the room
/// id, and the current state-DAG head — the event a federated membership must
/// reference.
async fn seed_room(
    initial: &[(&str, &str, &str, Value)],
) -> (
    axum::Router,
    Arc<SqliteStore>,
    OwnedRoomId,
    OwnedEventId,
    TempDir,
) {
    let (store, tempfile) = fresh_store().await;
    let creator = alice();
    let create = EventBuilder::new(
        creator,
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .build()
    .expect("build create");
    let room_id = create.room_id.clone();
    let mut head = create.event_id.clone();
    let mut events = Vec::new();
    for (sender, ty, state_key, content) in initial {
        let sender: OwnedUserId = sender.parse().expect("sender");
        let ev = EventBuilder::new(
            sender,
            (*ty).to_owned(),
            neutrino_event::base_version().clone(),
        )
        .room_id(room_id.clone())
        .state_key((*state_key).to_owned())
        .content(content.clone())
        .prev_events(vec![head.clone()])
        .prev_state_events(vec![head.clone()])
        .build()
        .expect("build initial state event");
        head = ev.event_id.clone();
        events.push(ev);
    }
    store
        .create_room(&create, &events)
        .await
        .expect("create_room");
    let router = router_with_store(config(), store.clone());
    (router, store, room_id, head, tempfile)
}

/// A public room: alice joins, then opens it to `public`.
async fn seed_public_room() -> (
    axum::Router,
    Arc<SqliteStore>,
    OwnedRoomId,
    OwnedEventId,
    TempDir,
) {
    seed_room(&[
        (
            ALICE,
            "m.room.member",
            ALICE,
            json!({ "membership": "join" }),
        ),
        (
            ALICE,
            "m.room.join_rules",
            "",
            json!({ "join_rule": "public" }),
        ),
    ])
    .await
}

/// Build a completed remote `m.room.member`/`join` event referencing `head`
/// (as the joining server would after `make_join`).
fn remote_join(room_id: &RoomId, head: &OwnedEventId, user: &str) -> neutrino_event::Event {
    let user: OwnedUserId = user.parse().expect("user");
    EventBuilder::new(
        user.clone(),
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.to_owned())
    .state_key(user.to_string())
    .content(json!({ "membership": "join" }))
    .prev_events(vec![head.clone()])
    .prev_state_events(vec![head.clone()])
    .build()
    .expect("build remote join")
}

/// A parseable `m.room.member` PDU that `from_wire` classifies as
/// `Wire::Rejected` — not `Valid`, not `Err`. `content` omits `membership`
/// (v12 rule 5.1, a REJECT-class defect) and the content hash is deliberately
/// wrong, so `from_wire` redacts to empty content and then rejects on the
/// missing membership. `EventBuilder` validates, so it can never produce such
/// an event; hand-rolling the JSON is the only way to exercise the handlers'
/// `Wire::Rejected` arm.
fn rejected_member_json(room_id: &RoomId, head: &OwnedEventId, user: &str) -> Value {
    json!({
        "type": "m.room.member",
        "sender": user,
        "state_key": user,
        "room_id": room_id.as_str(),
        "content": {},
        "prev_events": [head],
        "prev_state_events": [head],
        "origin_server_ts": 1000,
        "hashes": { "sha256": "wrong" },
    })
}

fn make_join_path(room_id: &RoomId, user: &str) -> String {
    format!("/_matrix/federation/v1/make_join/{room_id}/{user}?ver={ROOM_VERSION_ID}")
}

fn send_join_path(room_id: &RoomId, event_id: &OwnedEventId) -> String {
    format!("/_matrix/federation/v2/send_join/{room_id}/{event_id}")
}

/// PUT a raw event body (the `send_join` request shape).
async fn put_event(app: &axum::Router, path: &str, raw: &str) -> (StatusCode, Value) {
    let req = Request::builder()
        .method("PUT")
        .uri(path)
        .header("content-type", "application/json")
        .body(Body::from(raw.to_owned().into_bytes()))
        .unwrap();
    drive(app, req).await
}

// --- make_join ---------------------------------------------------------

#[tokio::test]
async fn make_join_returns_template_without_auth_events() {
    let (router, _store, room_id, head, _tempfile) = seed_public_room().await;

    let (status, body) = get(&router, &make_join_path(&room_id, ZARA)).await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    assert_eq!(body["room_version"], ROOM_VERSION_ID);

    let event = &body["event"];
    assert_eq!(event["type"], "m.room.member");
    assert_eq!(event["content"]["membership"], "join");
    assert_eq!(event["sender"], ZARA);
    assert_eq!(event["state_key"], ZARA);

    // MSC4242: prev_state_events present (points at our current state head),
    // and NO non-empty auth_events (the resident computes them at apply time).
    let prev_state = event["prev_state_events"]
        .as_array()
        .expect("prev_state_events array");
    assert_eq!(prev_state.len(), 1);
    assert_eq!(prev_state[0], head.as_str());
    match event.get("auth_events") {
        None => {}
        Some(Value::Array(a)) => assert!(a.is_empty(), "auth_events must be empty: {a:?}"),
        other => panic!("unexpected auth_events: {other:?}"),
    }
}

#[tokio::test]
async fn make_join_unknown_room_returns_404() {
    let (router, _store, _room_id, _head, _tempfile) = seed_public_room().await;
    let unknown = ruma::RoomId::parse("!nope:example.org").unwrap();
    let (status, body) = get(&router, &make_join_path(&unknown, ZARA)).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body:?}");
    assert_eq!(body["errcode"], "M_NOT_FOUND");
}

#[tokio::test]
async fn make_join_incompatible_version_returns_400() {
    let (router, _store, room_id, _head, _tempfile) = seed_public_room().await;
    // No `ver` matching ours (request an old version).
    let path = format!("/_matrix/federation/v1/make_join/{room_id}/{ZARA}?ver=1");
    let (status, body) = get(&router, &path).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body:?}");
    assert_eq!(body["errcode"], "M_INCOMPATIBLE_ROOM_VERSION");
    assert_eq!(body["room_version"], ROOM_VERSION_ID);
}

#[tokio::test]
async fn make_join_invite_only_uninvited_returns_403() {
    // Default join rule is invite-only; zara was never invited.
    let (router, _store, room_id, _head, _tempfile) = seed_room(&[(
        ALICE,
        "m.room.member",
        ALICE,
        json!({ "membership": "join" }),
    )])
    .await;
    let (status, body) = get(&router, &make_join_path(&room_id, ZARA)).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body:?}");
    assert_eq!(body["errcode"], "M_FORBIDDEN");
}

#[tokio::test]
async fn make_join_banned_user_returns_403() {
    // Public room, but zara is banned.
    let (router, _store, room_id, _head, _tempfile) = seed_room(&[
        (
            ALICE,
            "m.room.member",
            ALICE,
            json!({ "membership": "join" }),
        ),
        (
            ALICE,
            "m.room.join_rules",
            "",
            json!({ "join_rule": "public" }),
        ),
        (ALICE, "m.room.member", ZARA, json!({ "membership": "ban" })),
    ])
    .await;
    let (status, body) = get(&router, &make_join_path(&room_id, ZARA)).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body:?}");
    assert_eq!(body["errcode"], "M_FORBIDDEN");
}

// --- send_join ---------------------------------------------------------

#[tokio::test]
async fn send_join_admits_remote_user_and_returns_state_dag() {
    let (router, store, room_id, head, _tempfile) = seed_public_room().await;
    let join = remote_join(&room_id, &head, ZARA);
    let join_id = join.event_id.clone();

    let (status, body) =
        put_event(&router, &send_join_path(&room_id, &join_id), join.raw.get()).await;
    assert_eq!(status, StatusCode::OK, "{body:?}");

    // MSC4242 response shape: state_dag + timeline + event, and NONE of the
    // pre-MSC4242 fields.
    for forbidden in ["auth_chain", "state", "servers_in_room"] {
        assert!(body.get(forbidden).is_none(), "must not return {forbidden}");
    }
    assert!(body["timeline"].is_array());
    assert_eq!(body["event"]["sender"], ZARA);

    // The state_dag is EXACTLY the room's state DAG back to create: create,
    // alice's join, the join rule, and zara's just-applied join — no more, no
    // fewer, no duplicates.
    let state_dag = body["state_dag"].as_array().expect("state_dag array");
    let mut got: Vec<(String, String)> = state_dag
        .iter()
        .map(|e| {
            (
                e["type"].as_str().unwrap_or_default().to_owned(),
                e["state_key"].as_str().unwrap_or_default().to_owned(),
            )
        })
        .collect();
    got.sort();
    let mut want = vec![
        ("m.room.create".to_owned(), String::new()),
        ("m.room.member".to_owned(), ALICE.to_owned()),
        ("m.room.join_rules".to_owned(), String::new()),
        ("m.room.member".to_owned(), ZARA.to_owned()),
    ];
    want.sort();
    assert_eq!(got, want, "state_dag must be exactly the room's state DAG");

    // zara's join landed in our current state.
    let member = store
        .current_state_event(&room_id, "m.room.member", ZARA)
        .await
        .unwrap()
        .expect("zara member row");
    assert_eq!(member.event_id, join_id);
}

#[tokio::test]
async fn send_join_distributes_to_other_room_servers_not_the_joiner() {
    // Room already has a remote member on other.example. zara (remote.example)
    // joins → we must fan the join out to other.example, but NOT back to the
    // joiner's own server, nor to ourselves.
    let (router, store, room_id, head, _tempfile) = seed_room(&[
        (
            ALICE,
            "m.room.member",
            ALICE,
            json!({ "membership": "join" }),
        ),
        (
            ALICE,
            "m.room.join_rules",
            "",
            json!({ "join_rule": "public" }),
        ),
        (YAN, "m.room.member", YAN, json!({ "membership": "join" })),
    ])
    .await;

    let join = remote_join(&room_id, &head, ZARA);
    let join_id = join.event_id.clone();
    let (status, body) =
        put_event(&router, &send_join_path(&room_id, &join_id), join.raw.get()).await;
    assert_eq!(status, StatusCode::OK, "{body:?}");

    // other.example gets the join (distribution duty).
    let other = store
        .pending_pdus(ruma::server_name!("other.example"), usize::MAX)
        .await
        .unwrap();
    assert!(
        other.iter().any(|e| e.event_id == join_id),
        "other.example must receive zara's join"
    );
    // The joiner's own server already has it — never echoed back.
    assert!(
        store
            .pending_pdus(ruma::server_name!("remote.example"), usize::MAX)
            .await
            .unwrap()
            .is_empty(),
        "must not echo the join back to the joiner"
    );
    // We never federate to ourselves.
    assert!(
        store
            .pending_pdus(ruma::server_name!("example.org"), usize::MAX)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn send_join_rejected_join_returns_403() {
    // Invite-only room (with a second server present so fan-out *would* be
    // non-empty if it happened), zara not invited → apply rejects → 403, not
    // persisted, and crucially NOT fanned out (the reject path returns before
    // persist_resolved_event).
    let (router, store, room_id, head, _tempfile) = seed_room(&[
        (
            ALICE,
            "m.room.member",
            ALICE,
            json!({ "membership": "join" }),
        ),
        (YAN, "m.room.member", YAN, json!({ "membership": "join" })),
    ])
    .await;
    let join = remote_join(&room_id, &head, ZARA);
    let join_id = join.event_id.clone();
    let (status, body) =
        put_event(&router, &send_join_path(&room_id, &join_id), join.raw.get()).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body:?}");
    assert_eq!(body["errcode"], "M_FORBIDDEN");
    assert!(
        store
            .current_state_event(&room_id, "m.room.member", ZARA)
            .await
            .unwrap()
            .is_none(),
        "a refused join must not enter current state"
    );
    assert!(
        store
            .pending_pdus(ruma::server_name!("other.example"), usize::MAX)
            .await
            .unwrap()
            .is_empty(),
        "a refused join must not be fanned out"
    );
}

// A transport may compress/elide `{roomId}`/`{eventId}` and deliver
// placeholder segments: the handler must derive both from the event body
// (which is authoritative) and never read the path.
#[tokio::test]
async fn send_join_accepts_placeholder_path_segments() {
    let (router, store, room_id, head, _tempfile) = seed_public_room().await;
    let join = remote_join(&room_id, &head, ZARA);
    let join_id = join.event_id.clone();
    let path = "/_matrix/federation/v2/send_join/n/n";
    let (status, body) = put_event(&router, path, join.raw.get()).await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    // The join landed in the EVENT's room.
    let member = store
        .current_state_event(&room_id, "m.room.member", ZARA)
        .await
        .unwrap()
        .expect("zara member row");
    assert_eq!(member.event_id, join_id);
}

#[tokio::test]
async fn send_join_is_idempotent_on_resend() {
    // Use a room with a second server so the join genuinely fans out — that lets
    // us assert the *re-send* is a true no-op: no duplicate state row, and no
    // second outbox enqueue (the `effects.is_empty()` guard short-circuits).
    let (router, store, room_id, head, _tempfile) = seed_room(&[
        (
            ALICE,
            "m.room.member",
            ALICE,
            json!({ "membership": "join" }),
        ),
        (
            ALICE,
            "m.room.join_rules",
            "",
            json!({ "join_rule": "public" }),
        ),
        (YAN, "m.room.member", YAN, json!({ "membership": "join" })),
    ])
    .await;
    let join = remote_join(&room_id, &head, ZARA);
    let join_id = join.event_id.clone();
    let path = send_join_path(&room_id, &join_id);

    let (s1, _b1) = put_event(&router, &path, join.raw.get()).await;
    assert_eq!(s1, StatusCode::OK);

    let outbox_after_first = store
        .pending_pdus(ruma::server_name!("other.example"), usize::MAX)
        .await
        .unwrap();
    assert_eq!(outbox_after_first.len(), 1, "one fan-out on first apply");

    // A re-sent send_join (our response was lost) re-applies as a no-op.
    let (s2, b2) = put_event(&router, &path, join.raw.get()).await;
    assert_eq!(s2, StatusCode::OK, "{b2:?}");
    assert_eq!(b2["event"]["sender"], ZARA);

    // No duplicate state row.
    let member = store
        .current_state_event(&room_id, "m.room.member", ZARA)
        .await
        .unwrap()
        .expect("zara member row");
    assert_eq!(member.event_id, join_id);
    // No second fan-out enqueue — the re-send took the empty-effects path.
    let outbox_after_second = store
        .pending_pdus(ruma::server_name!("other.example"), usize::MAX)
        .await
        .unwrap();
    assert_eq!(
        outbox_after_second.len(),
        1,
        "re-send must not enqueue the join a second time"
    );
}

#[tokio::test]
async fn make_join_then_send_join_round_trips() {
    // Drive the full handshake: take our make_join template, complete it the
    // way a joining server would, and send_join it back.
    let (router, store, room_id, _head, _tempfile) = seed_public_room().await;

    let (status, body) = get(&router, &make_join_path(&room_id, ZARA)).await;
    assert_eq!(status, StatusCode::OK, "{body:?}");

    // Complete the template: reuse its prev_events / prev_state_events.
    let template = &body["event"];
    let prev_events = id_list(&template["prev_events"]);
    let prev_state = id_list(&template["prev_state_events"]);
    let zara: OwnedUserId = ZARA.parse().unwrap();
    let join = EventBuilder::new(
        zara.clone(),
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .state_key(zara.to_string())
    .content(json!({ "membership": "join" }))
    .prev_events(prev_events)
    .prev_state_events(prev_state)
    .build()
    .expect("complete the template");
    let join_id = join.event_id.clone();

    let (status, body) =
        put_event(&router, &send_join_path(&room_id, &join_id), join.raw.get()).await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    assert!(body["state_dag"].is_array());

    let member = store
        .current_state_event(&room_id, "m.room.member", ZARA)
        .await
        .unwrap()
        .expect("zara joined via the handshake");
    assert_eq!(member.event_id, join_id);
}

/// Parse a JSON array of event-id strings into owned ids (dropping any that
/// don't parse). Used to lift `prev_events` / `prev_state_events` out of a
/// make_join template.
fn id_list(v: &Value) -> Vec<OwnedEventId> {
    v.as_array()
        .into_iter()
        .flatten()
        .filter_map(|x| x.as_str())
        .filter_map(|s| OwnedEventId::try_from(s).ok())
        .collect()
}

// ===================================================================
// Server-Server join — OUTBOUND, where WE are the joining
// server. A local user joins a remote public room via the handshake.
// Two real servers: B (resident, served on an ephemeral port) and A (us,
// driven via oneshot; its outbound reqwest reaches B).
// ===================================================================

/// A `Config` with an explicit server name + localpart (the joining server A
/// is a distinct homeserver from the resident).
fn config_for(server_name: &str, localpart: &str) -> Config {
    Config {
        server_name: server_name.to_string(),
        bind_addr: "127.0.0.1:0".to_string(),
        localpart: localpart.to_string(),
        ..Default::default()
    }
}

/// `content.membership` of an event, if present.
fn membership_str(ev: &neutrino_event::Event) -> Option<String> {
    serde_json::from_str::<Value>(ev.content.get())
        .ok()
        .and_then(|c| {
            c.get("membership")
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
}

#[tokio::test]
async fn outbound_federated_join_ingests_remote_room() {
    // Resident B hosts a public room.
    let (b_router, _b_store, room_id, _head, _tempfile) = seed_public_room().await;
    let b_server = crate::test_support::spawn_stub(b_router).await;

    // Joining server A (a.example, user @bob:a.example) starts empty.
    let (a_store, _a_temp) = fresh_store().await;
    let a_router = router_with_store(config_for("a.example", "bob"), a_store.clone());

    let path = format!("/_matrix/client/v3/join/{room_id}?server_name={b_server}");
    let (status, body) = post_json(&a_router, &path, &json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    assert_eq!(body["room_id"], room_id.as_str());

    // @bob:a.example is now joined in A's own store...
    let member = a_store
        .current_state_event(&room_id, "m.room.member", "@bob:a.example")
        .await
        .unwrap()
        .expect("bob joined in A's store");
    assert_eq!(membership_str(&member).as_deref(), Some("join"));

    // ...and A ingested the room's state DAG (the public join rule).
    let rules = a_store
        .current_state_event(&room_id, "m.room.join_rules", "")
        .await
        .unwrap()
        .expect("join_rules ingested");
    let rule: Value = serde_json::from_str(rules.content.get()).unwrap();
    assert_eq!(rule["join_rule"], "public");
}

#[tokio::test]
async fn outbound_join_falls_back_to_next_candidate() {
    // First candidate is a dead port; the join must fall back to the live
    // resident B and still succeed.
    let (b_router, _b_store, room_id, _head, _tempfile) = seed_public_room().await;
    let b_server = crate::test_support::spawn_stub(b_router).await;
    let dead = crate::test_support::dead_peer().await;

    let (a_store, _a_temp) = fresh_store().await;
    let a_router = router_with_store(config_for("a.example", "bob"), a_store.clone());

    let path =
        format!("/_matrix/client/v3/join/{room_id}?server_name={dead}&server_name={b_server}");
    let (status, body) = post_json(&a_router, &path, &json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body:?}");

    assert!(
        a_store
            .current_state_event(&room_id, "m.room.member", "@bob:a.example")
            .await
            .unwrap()
            .is_some(),
        "join must succeed via the second candidate"
    );
}

#[tokio::test]
async fn outbound_join_all_candidates_dead_returns_502() {
    let dead1 = crate::test_support::dead_peer().await;
    let dead2 = crate::test_support::dead_peer().await;
    let (a_store, _a_temp) = fresh_store().await;
    let a_router = router_with_store(config_for("a.example", "bob"), a_store);
    // A syntactically valid room id we don't host.
    let room = "!unknown:b.example";
    let path = format!("/_matrix/client/v3/join/{room}?server_name={dead1}&server_name={dead2}");
    let (status, _body) = post_json(&a_router, &path, &json!({})).await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
}

#[tokio::test]
async fn room_scoped_join_uses_pending_invite_server() {
    // Resident B hosts a public room and is reachable on an ephemeral port.
    let (b_router, _b_store, room_id, _head, _b_temp) = seed_public_room().await;
    let b_server = crate::test_support::spawn_stub(b_router).await;

    // Joining server A (@bob:a.example) starts empty — no `server_name` hint.
    let (a_store, _a_temp) = fresh_store().await;
    let a_router = router_with_store(config_for("a.example", "bob"), a_store.clone());

    // Plant a pending OOB invite for @bob:a.example whose inviter lives on B,
    // so the inviter's server resolves to the live resident.
    let inviter: OwnedUserId = format!("@alice:{b_server}").parse().unwrap();
    let throwaway = EventBuilder::new(
        inviter.clone(),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .build()
    .expect("build throwaway create for a valid prev id");
    let invite = member_pdu(
        &inviter,
        "@bob:a.example",
        &room_id,
        "invite",
        std::slice::from_ref(&throwaway.event_id),
    );
    let bob: OwnedUserId = "@bob:a.example".parse().unwrap();
    a_store
        .put_oob_membership(
            &room_id,
            &bob,
            &invite,
            neutrino_event::ROOM_VERSION_ID,
            None,
        )
        .await
        .unwrap();

    // Room-scoped join with NO `server_name` — the SDK's invite-accept path.
    let path = format!("/_matrix/client/v3/rooms/{room_id}/join");
    let (status, body) = post_json(&a_router, &path, &json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    assert_eq!(body["room_id"], room_id.as_str());

    let member = a_store
        .current_state_event(&room_id, "m.room.member", "@bob:a.example")
        .await
        .unwrap()
        .expect("bob joined via the invite-sourced server");
    assert_eq!(membership_str(&member).as_deref(), Some("join"));
}

#[tokio::test]
async fn room_scoped_join_unknown_room_no_invite_returns_404() {
    let (a_store, _a_temp) = fresh_store().await;
    let a_router = router_with_store(config_for("a.example", "bob"), a_store.clone());

    // Syntactically valid v12-style room id we don't host, no invite planted.
    let room = "!unknown:b.example";
    let path = format!("/_matrix/client/v3/rooms/{room}/join");
    let (status, _body) = post_json(&a_router, &path, &json!({})).await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let rid = RoomId::parse(room).unwrap();
    assert!(
        a_store
            .current_state_event(&rid, "m.room.member", "@bob:a.example")
            .await
            .unwrap()
            .is_none(),
        "no join must be created when nothing could source a server"
    );
}

#[tokio::test]
async fn join_tries_hint_before_invite_fallback() {
    // Live resident B hosts the room and will satisfy the join.
    let (b_router, _b_store, room_id, _head, _b_temp) = seed_public_room().await;
    let b_server = crate::test_support::spawn_stub(b_router).await;

    // A live *decoy* hint that records each make_join hit and refuses (500), so
    // the test can prove the explicit hint is attempted *before* the invite
    // server — a plain `dead_peer` can't distinguish "tried first" from
    // "silently dropped".
    let hits = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let decoy = {
        let hits = hits.clone();
        axum::Router::new().route(
            "/_matrix/federation/v1/make_join/{room_id}/{user_id}",
            axum::routing::get(move || {
                let hits = hits.clone();
                async move {
                    hits.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    StatusCode::INTERNAL_SERVER_ERROR
                }
            }),
        )
    };
    let decoy_server = crate::test_support::spawn_stub(decoy).await;

    let (a_store, _a_temp) = fresh_store().await;
    let a_router = router_with_store(config_for("a.example", "bob"), a_store.clone());

    // Pending invite whose sender lives on the live resident B.
    let inviter: OwnedUserId = format!("@alice:{b_server}").parse().unwrap();
    let throwaway = EventBuilder::new(
        inviter.clone(),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .build()
    .expect("build throwaway create");
    let invite = member_pdu(
        &inviter,
        "@bob:a.example",
        &room_id,
        "invite",
        std::slice::from_ref(&throwaway.event_id),
    );
    let bob: OwnedUserId = "@bob:a.example".parse().unwrap();
    a_store
        .put_oob_membership(
            &room_id,
            &bob,
            &invite,
            neutrino_event::ROOM_VERSION_ID,
            None,
        )
        .await
        .unwrap();

    // `via` lists a dead hint (transport failure, skipped) then the live decoy
    // (contacted, refuses) ahead of the invite server — so the join can only
    // succeed by exhausting both hints in order and falling back to the invite.
    let dead = crate::test_support::dead_peer().await;
    let path = format!("/_matrix/client/v3/join/{room_id}?via={dead}&via={decoy_server}");
    let (status, body) = post_json(&a_router, &path, &json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body:?}");

    assert!(
        hits.load(std::sync::atomic::Ordering::SeqCst) >= 1,
        "the explicit hints must be attempted before falling back to the invite server"
    );
    let member = a_store
        .current_state_event(&room_id, "m.room.member", "@bob:a.example")
        .await
        .unwrap()
        .expect("bob joined via the invite-sourced fallback");
    assert_eq!(membership_str(&member).as_deref(), Some("join"));
}

#[tokio::test]
async fn hosted_room_with_live_local_member_and_pending_invite_does_not_federate() {
    // A hosted room with a *live local* member (@carol:a.example joined) is a
    // current copy, so a local user's join must take the local path — never
    // federate. (A hosted room with *no* joined local member is the stale-copy
    // case that re-syncs; see `rejoining_hosted_room_with_no_local_members…`.)
    let (_seed_router, store, room_id, _head, _temp) = seed_room(&[
        (
            ALICE,
            "m.room.member",
            ALICE,
            json!({ "membership": "join" }),
        ),
        (
            ALICE,
            "m.room.join_rules",
            "",
            json!({ "join_rule": "public" }),
        ),
        (
            "@carol:a.example",
            "m.room.member",
            "@carol:a.example",
            json!({ "membership": "join" }),
        ),
    ])
    .await;
    let router = router_with_store(config_for("a.example", "bob"), store.clone());

    // Plant a stale OOB invite for the local user whose inviter lives on a dead
    // server. If the gate ever regressed and this federated, the join would
    // contact that dead server and 502; because the copy is live it must take
    // the local path and join (200) without any outbound request.
    let dead = crate::test_support::dead_peer().await;
    let inviter: OwnedUserId = format!("@alice:{dead}").parse().unwrap();
    let throwaway = EventBuilder::new(
        inviter.clone(),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .build()
    .expect("build throwaway create");
    let invite = member_pdu(
        &inviter,
        "@bob:a.example",
        &room_id,
        "invite",
        std::slice::from_ref(&throwaway.event_id),
    );
    let bob: OwnedUserId = "@bob:a.example".parse().unwrap();
    store
        .put_oob_membership(
            &room_id,
            &bob,
            &invite,
            neutrino_event::ROOM_VERSION_ID,
            None,
        )
        .await
        .unwrap();

    let path = format!("/_matrix/client/v3/rooms/{room_id}/join");
    let (status, body) = post_json(&router, &path, &json!({})).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "a hosted room must join locally, never federate via the invite: {body:?}"
    );
    let member = store
        .current_state_event(&room_id, "m.room.member", "@bob:a.example")
        .await
        .unwrap()
        .expect("bob joined the resident room locally");
    assert_eq!(membership_str(&member).as_deref(), Some("join"));
}

#[tokio::test]
async fn rejoining_hosted_room_with_no_local_members_resyncs_from_resident() {
    // A previously hosted this room but has no joined local member left, so its
    // copy is stale (federation stopped delivering once its last member left). A
    // local user re-joining must take the REMOTE path and pull the resident's
    // current state — not build on the stale local heads. The resident's state
    // carries an m.room.name A never saw; after the re-join it must appear.
    let alice = alice(); // @alice:example.org — a *remote* member from A's view
    let create = EventBuilder::new(
        alice.clone(),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .build()
    .unwrap();
    let room_id = create.room_id.clone();
    let alice_join = EventBuilder::new(
        alice.clone(),
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .state_key(alice.to_string())
    .content(json!({ "membership": "join" }))
    .prev_events(vec![create.event_id.clone()])
    .prev_state_events(vec![create.event_id.clone()])
    .build()
    .unwrap();
    let rules = EventBuilder::new(
        alice.clone(),
        "m.room.join_rules".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .state_key(String::new())
    .content(json!({ "join_rule": "public" }))
    .prev_events(vec![alice_join.event_id.clone()])
    .prev_state_events(vec![alice_join.event_id.clone()])
    .build()
    .unwrap();
    // The state event A is missing while away.
    let name = EventBuilder::new(
        alice.clone(),
        "m.room.name".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .state_key(String::new())
    .content(json!({ "name": "synced-from-resident" }))
    .prev_events(vec![rules.event_id.clone()])
    .prev_state_events(vec![rules.event_id.clone()])
    .build()
    .unwrap();
    let bob: OwnedUserId = "@bob:a.example".parse().unwrap();
    let bob_join = EventBuilder::new(
        bob.clone(),
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .state_key(bob.to_string())
    .content(json!({ "membership": "join" }))
    .prev_events(vec![name.event_id.clone()])
    .prev_state_events(vec![name.event_id.clone()])
    .build()
    .unwrap();

    // Resident hands back current state including the name A never saw.
    let mj = json!({ "event": raw_to_value(&bob_join), "room_version": ROOM_VERSION_ID });
    let sj = json!({
        "state_dag": [
            raw_to_value(&create),
            raw_to_value(&alice_join),
            raw_to_value(&rules),
            raw_to_value(&name),
        ],
        "timeline": [],
    });
    let resident = crate::test_support::spawn_stub(stub_resident(mj, sj)).await;

    // A's STALE copy: hosts the room only up to join_rules (no name), and has no
    // joined local member (alice is remote).
    let (a_store, _a_temp) = fresh_store().await;
    a_store
        .create_room(&create, &[alice_join.clone(), rules.clone()])
        .await
        .unwrap();
    assert!(a_store.room_exists(&room_id).await.unwrap());
    let a_router = router_with_store(config_for("a.example", "bob"), a_store.clone());

    // Re-join, hinting the live resident.
    let path = format!("/_matrix/client/v3/join/{room_id}?server_name={resident}");
    let (status, body) = post_json(&a_router, &path, &json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body:?}");

    // bob re-joined...
    let member = a_store
        .current_state_event(&room_id, "m.room.member", bob.as_str())
        .await
        .unwrap()
        .expect("bob re-joined");
    assert_eq!(membership_str(&member).as_deref(), Some("join"));
    // ...and A pulled in the resident state it had missed (the proof of re-sync;
    // the old local-join path would leave A on its stale heads with no name).
    let name_ev = a_store
        .current_state_event(&room_id, "m.room.name", "")
        .await
        .unwrap()
        .expect("the missed m.room.name must be pulled in by the re-join");
    let got: Value = serde_json::from_str(name_ev.content.get()).unwrap();
    assert_eq!(got["name"], "synced-from-resident");
}

#[tokio::test]
async fn federated_join_remote_403_surfaces_as_forbidden() {
    // A resident that refuses make_join with 403 (invite-only / banned).
    let forbidding = axum::Router::new().route(
        "/_matrix/federation/v1/make_join/{room_id}/{user_id}",
        axum::routing::get(|| async { StatusCode::FORBIDDEN }),
    );
    let server = crate::test_support::spawn_stub(forbidding).await;

    let (a_store, _a_temp) = fresh_store().await;
    let a_router = router_with_store(config_for("a.example", "bob"), a_store.clone());

    // Non-hosted room, explicit `via` at the forbidding resident. The remote
    // 403 must surface to the client as 403 M_FORBIDDEN, not a 502 M_UNKNOWN.
    let room = "!forbidden:b.example";
    let path = format!("/_matrix/client/v3/join/{room}?via={server}");
    let (status, body) = post_json(&a_router, &path, &json!({})).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body:?}");
    assert_eq!(body["errcode"], "M_FORBIDDEN");
}

#[test]
fn parse_server_names_accepts_via_and_server_name() {
    use crate::federation::join::parse_server_names;
    // `via` is the v1.12+ name; a modern client sends only `via` to our v1.16.
    let via = parse_server_names(Some("via=127.0.0.1%3A8008&via=other.example"));
    let via: Vec<String> = via.iter().map(ToString::to_string).collect();
    assert_eq!(
        via,
        vec!["127.0.0.1:8008".to_string(), "other.example".to_string()]
    );
    // The pre-1.12 `server_name` alias is still accepted for older clients.
    let legacy = parse_server_names(Some("server_name=legacy.example"));
    assert_eq!(
        legacy.iter().map(ToString::to_string).collect::<Vec<_>>(),
        vec!["legacy.example".to_string()]
    );
}

#[test]
fn parse_server_names_handles_repeats_and_encoded_colon() {
    use crate::federation::join::parse_server_names;
    let got = parse_server_names(Some(
        "server_name=127.0.0.1%3A8008&server_name=other.example&x=y",
    ));
    let got: Vec<String> = got.iter().map(|s| s.to_string()).collect();
    assert_eq!(
        got,
        vec!["127.0.0.1:8008".to_string(), "other.example".to_string()]
    );
    assert!(parse_server_names(None).is_empty());
}

// --- additional make_join / send_join / ingest coverage ---

/// Parse an event's canonical wire bytes into a JSON `Value` (for embedding in
/// a stub resident's canned responses).
fn raw_to_value(ev: &neutrino_event::Event) -> Value {
    serde_json::from_str(ev.raw.get()).expect("event raw is valid JSON")
}

#[tokio::test]
async fn make_join_invited_user_is_allowed() {
    // Invite-only room (default rule), zara HAS a pending invite → make_join 200.
    let (router, _store, room_id, _head, _tempfile) = seed_room(&[
        (
            ALICE,
            "m.room.member",
            ALICE,
            json!({ "membership": "join" }),
        ),
        (
            ALICE,
            "m.room.member",
            ZARA,
            json!({ "membership": "invite" }),
        ),
    ])
    .await;
    let (status, body) = get(&router, &make_join_path(&room_id, ZARA)).await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    assert_eq!(body["event"]["content"]["membership"], "join");
}

#[tokio::test]
async fn make_join_is_read_only() {
    // make_join must not persist anything: heads unchanged, no member row created.
    let (router, store, room_id, head, _tempfile) = seed_public_room().await;
    let before = store.forward_extremities(&room_id).await.unwrap();

    let (status, _body) = get(&router, &make_join_path(&room_id, ZARA)).await;
    assert_eq!(status, StatusCode::OK);

    let after = store.forward_extremities(&room_id).await.unwrap();
    assert_eq!(
        before, after,
        "make_join must not advance forward extremities"
    );
    assert_eq!(
        after.unwrap().1.into_iter().next(),
        Some(head),
        "state head unchanged"
    );
    assert!(
        store
            .current_state_event(&room_id, "m.room.member", ZARA)
            .await
            .unwrap()
            .is_none(),
        "make_join must not create a member row"
    );
}

#[tokio::test]
async fn make_join_with_our_version_among_several_succeeds() {
    let (router, _store, room_id, _head, _tempfile) = seed_public_room().await;
    let path = format!(
        "/_matrix/federation/v1/make_join/{room_id}/{ZARA}?ver=1&ver={ROOM_VERSION_ID}&ver=11"
    );
    let (status, body) = get(&router, &path).await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
}

#[tokio::test]
async fn send_join_non_join_membership_returns_400() {
    let (router, _store, room_id, head, _tempfile) = seed_public_room().await;
    let zara: OwnedUserId = ZARA.parse().unwrap();
    let leave = EventBuilder::new(
        zara.clone(),
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .state_key(zara.to_string())
    .content(json!({ "membership": "leave" }))
    .prev_events(vec![head.clone()])
    .prev_state_events(vec![head])
    .build()
    .unwrap();
    let (status, body) = put_event(
        &router,
        &send_join_path(&room_id, &leave.event_id),
        leave.raw.get(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body:?}");
    assert_eq!(body["errcode"], "M_INVALID_PARAM");
}

#[tokio::test]
async fn send_join_state_key_not_sender_returns_400() {
    let (router, _store, room_id, head, _tempfile) = seed_public_room().await;
    let zara: OwnedUserId = ZARA.parse().unwrap();
    // sender = zara, but state_key = a different user.
    let bad = EventBuilder::new(
        zara,
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .state_key("@someone:other.example".to_owned())
    .content(json!({ "membership": "join" }))
    .prev_events(vec![head.clone()])
    .prev_state_events(vec![head])
    .build()
    .unwrap();
    let (status, body) = put_event(
        &router,
        &send_join_path(&room_id, &bad.event_id),
        bad.raw.get(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body:?}");
    assert_eq!(body["errcode"], "M_INVALID_PARAM");
}

#[tokio::test]
async fn send_join_wire_rejected_returns_400() {
    // A member PDU that from_wire classifies as Wire::Rejected (missing
    // content.membership) must be refused at send_join. This pins the
    // Wire::Rejected arm specifically — no EventBuilder-built fixture can reach
    // it, and the distinct error string proves the 400 came from that arm and
    // not a downstream structural check.
    let (router, _store, room_id, head, _tempfile) = seed_public_room().await;
    let raw = rejected_member_json(&room_id, &head, ZARA).to_string();
    // The path event_id is irrelevant here: the Wire::Rejected arm returns
    // before the path-vs-body id comparison, so any real id serves.
    let (status, body) = put_event(&router, &send_join_path(&room_id, &head), &raw).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body:?}");
    assert_eq!(body["errcode"], "M_INVALID_PARAM");
    assert_eq!(body["error"], "malformed join event");
}

// Path segments are ignored even when they carry real-looking ids: the event
// body wins, so a join PUT under a *different* room id in the path still
// applies to the event's own room (and nothing is created under the path id).
#[tokio::test]
async fn send_join_event_overrides_mismatched_path_ids() {
    let (router, store, room_id, head, _tempfile) = seed_public_room().await;
    let join = remote_join(&room_id, &head, ZARA);
    let join_id = join.event_id.clone();
    let other_room = ruma::RoomId::parse("!other:example.org").unwrap();
    let path = send_join_path(&other_room, &head);
    let (status, body) = put_event(&router, &path, join.raw.get()).await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    let member = store
        .current_state_event(&room_id, "m.room.member", ZARA)
        .await
        .unwrap()
        .expect("zara member row");
    assert_eq!(member.event_id, join_id);
    assert!(
        !store.room_exists(&other_room).await.unwrap(),
        "nothing may be created under the path's room id"
    );
}

#[test]
fn parse_server_names_lowercase_colon_and_drops_garbage() {
    use crate::federation::join::parse_server_names;
    let got = parse_server_names(Some(
        "server_name=127.0.0.1%3a8008&server_name=!!!bad&server_name=ok.example",
    ));
    let got: Vec<String> = got.iter().map(|s| s.to_string()).collect();
    // lowercase %3a decoded; the garbage entry dropped; the good ones kept.
    assert_eq!(
        got,
        vec!["127.0.0.1:8008".to_string(), "ok.example".to_string()]
    );
}

/// A canned-response resident server: make_join returns `make_join_body`,
/// send_join returns `send_join_body` (its `event`, when absent, is the join it
/// was sent — as a real resident does), get_missing_events returns no events.
/// Lets a test drive the outbound ingest path against deliberately broken state.
fn stub_resident(make_join_body: Value, send_join_body: Value) -> axum::Router {
    stub_resident_counting(make_join_body, send_join_body, None).0
}

/// As [`stub_resident`], also returning a counter of make_join hits so a test
/// can assert how many join handshakes actually ran, and the last join sent to
/// send_join, which (given `send_join_gate`) is held until the gate has a permit.
fn stub_resident_counting(
    make_join_body: Value,
    send_join_body: Value,
    send_join_gate: Option<Arc<tokio::sync::Semaphore>>,
) -> (
    axum::Router,
    Arc<std::sync::atomic::AtomicUsize>,
    Arc<std::sync::Mutex<Option<Value>>>,
) {
    use axum::routing::{get as rget, post as rpost, put as rput};
    let mj = Arc::new(make_join_body);
    let sj = Arc::new(send_join_body);
    let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mj_hits = hits.clone();
    let sent_join = Arc::new(std::sync::Mutex::new(None));
    let sj_sent = sent_join.clone();
    let router = axum::Router::new()
        .route(
            "/_matrix/federation/v1/make_join/{room}/{user}",
            rget(move || {
                let mj = mj.clone();
                let hits = mj_hits.clone();
                async move {
                    hits.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    axum::Json((*mj).clone())
                }
            }),
        )
        .route(
            "/_matrix/federation/v2/send_join/{room}/{event}",
            rput(move |axum::Json(join): axum::Json<Value>| {
                let sj = sj.clone();
                let sent = sj_sent.clone();
                let gate = send_join_gate.clone();
                async move {
                    if let Some(gate) = gate {
                        let _permit = gate.acquire().await.unwrap();
                    }
                    let mut sj = (*sj).clone();
                    if sj.get("event").is_none() {
                        sj["event"] = join.clone();
                    }
                    *sent.lock().unwrap() = Some(join);
                    axum::Json(sj)
                }
            }),
        )
        .route(
            "/_matrix/federation/v1/get_missing_events/{room}",
            rpost(|| async { axum::Json(json!({ "events": [] })) }),
        );
    (router, hits, sent_join)
}

#[tokio::test]
async fn federated_join_dangling_state_dag_reference_fails_without_registering() {
    // SJ02A/B: the resident hands back a join whose prev_state references a
    // "ghost" event that is neither in the response nor held by us. MSC4242
    // makes the send_join response the *entire* state DAG, so this is a
    // malformed response: 502 at ingest, nothing staged, room not registered —
    // not a 20 s wait on gap-fills the resident cannot serve.
    let alice = alice();
    let create = EventBuilder::new(
        alice.clone(),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .build()
    .unwrap();
    let room_id = create.room_id.clone();
    let ghost = EventBuilder::new(
        alice,
        "m.room.message".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .content(json!({ "body": "ghost" }))
    .prev_events(vec![create.event_id.clone()])
    .build()
    .unwrap();
    let zara: OwnedUserId = ZARA.parse().unwrap();
    let template = EventBuilder::new(
        zara.clone(),
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .state_key(zara.to_string())
    .content(json!({ "membership": "join" }))
    .prev_events(vec![create.event_id.clone()])
    .prev_state_events(vec![ghost.event_id.clone()])
    .build()
    .unwrap();
    let mj = json!({ "event": raw_to_value(&template), "room_version": ROOM_VERSION_ID });
    let sj = json!({
        "state_dag": [raw_to_value(&create), raw_to_value(&template)],
        "timeline": [],
    });
    let b = crate::test_support::spawn_stub(stub_resident(mj, sj)).await;

    let (a_store, _a_temp) = fresh_store().await;
    let a_state = crate::AppState::from_store(config_for("a.example", "bob"), a_store.clone());
    let resp = crate::federation::join::federated_join_with(
        &a_state,
        zara.clone(),
        &room_id,
        &[b],
        None,
        std::time::Duration::from_millis(800),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::BAD_GATEWAY);
    assert!(
        !a_store.room_exists(&room_id).await.unwrap(),
        "a non-closed state DAG must not register the room"
    );
    assert!(
        a_store.staged_for_room(&room_id).await.unwrap().is_empty(),
        "nothing is staged from a malformed response"
    );
}

#[tokio::test]
async fn federated_join_timeline_dangling_state_reference_does_not_fail() {
    // Only state-DAG events are subject to the connectedness rule (MSC4242:
    // "all paths from the `prev_state_events` of the join event to the
    // create"). The timeline carries message events, and a resident's timeline
    // window can legitimately hold one whose `prev_state_events` names a state
    // event `walk_state_dag` omitted (a rejected one). Checking those too would
    // let any server in the room poison joins by parking such an event in the
    // last-20 window.
    let alice = alice();
    let state_ev =
        |ty: &str, sk: &str, content: Value, prev: &OwnedEventId, room: Option<&OwnedRoomId>| {
            let mut b = EventBuilder::new(
                alice.clone(),
                ty.to_owned(),
                neutrino_event::base_version().clone(),
            )
            .state_key(sk.to_owned())
            .content(content)
            .prev_events(vec![prev.clone()])
            .prev_state_events(vec![prev.clone()]);
            if let Some(r) = room {
                b = b.room_id(r.clone());
            }
            b.build().unwrap()
        };
    let create = EventBuilder::new(
        alice.clone(),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .build()
    .unwrap();
    let room_id = create.room_id.clone();
    let a_join = state_ev(
        "m.room.member",
        alice.as_str(),
        json!({ "membership": "join" }),
        &create.event_id,
        Some(&room_id),
    );
    let rules = state_ev(
        "m.room.join_rules",
        "",
        json!({ "join_rule": "public" }),
        &a_join.event_id,
        Some(&room_id),
    );
    // A state event the resident's state-DAG walk omits (it would be rejected),
    // so it is absent from `state_dag` and unknown to us.
    let omitted = state_ev(
        "m.room.topic",
        "",
        json!({ "topic": "omitted" }),
        &rules.event_id,
        Some(&room_id),
    );
    // A timeline message standing on it — the dangling reference.
    let msg = EventBuilder::new(
        alice,
        "m.room.message".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .content(json!({ "body": "in the timeline window" }))
    .prev_events(vec![rules.event_id.clone()])
    .prev_state_events(vec![omitted.event_id.clone()])
    .build()
    .unwrap();
    let zara: OwnedUserId = ZARA.parse().unwrap();
    let template = EventBuilder::new(
        zara.clone(),
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .state_key(zara.to_string())
    .content(json!({ "membership": "join" }))
    .prev_events(vec![rules.event_id.clone()])
    .prev_state_events(vec![rules.event_id.clone()])
    .build()
    .unwrap();
    let mj = json!({ "event": raw_to_value(&template), "room_version": ROOM_VERSION_ID });
    // The state DAG itself is closed; only the timeline dangles.
    let sj = json!({
        "state_dag": [
            raw_to_value(&create),
            raw_to_value(&a_join),
            raw_to_value(&rules),
            raw_to_value(&template),
        ],
        "timeline": [raw_to_value(&msg)],
    });
    let b = crate::test_support::spawn_stub(stub_resident(mj, sj)).await;

    let (a_store, _a_temp) = fresh_store().await;
    let a_state = crate::AppState::from_store(config_for("a.example", "bob"), a_store.clone());
    let resp = crate::federation::join::federated_join_with(
        &a_state,
        zara.clone(),
        &room_id,
        &[b],
        None,
        std::time::Duration::from_secs(20),
    )
    .await;
    let status = resp.status();
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(
        status,
        StatusCode::OK,
        "a dangling reference in the timeline must not fail the handshake: {}",
        String::from_utf8_lossy(&body)
    );
    assert!(
        a_store
            .current_state_event(&room_id, "m.room.member", zara.as_str())
            .await
            .unwrap()
            .is_some(),
        "the join landed in current state"
    );
}

#[tokio::test]
async fn federated_join_rejected_by_cascade_fails_fast_with_502() {
    // SJ02C..H: the response's state DAG is closed but our join stands on an
    // event the worker rejects (here: a *message* named in prev_state_events,
    // a reference rejection), so the join is persisted rejected by cascade.
    // The dance must surface that as 502 as soon as the worker persists it,
    // not sit out the 20 s timeout waiting for a join that will never land.
    let alice = alice();
    let create = EventBuilder::new(
        alice.clone(),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .build()
    .unwrap();
    let room_id = create.room_id.clone();
    let msg = EventBuilder::new(
        alice,
        "m.room.message".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .content(json!({ "body": "not a state event" }))
    .prev_events(vec![create.event_id.clone()])
    .prev_state_events(vec![create.event_id.clone()])
    .build()
    .unwrap();
    let zara: OwnedUserId = ZARA.parse().unwrap();
    let template = EventBuilder::new(
        zara.clone(),
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .state_key(zara.to_string())
    .content(json!({ "membership": "join" }))
    .prev_events(vec![msg.event_id.clone()])
    .prev_state_events(vec![msg.event_id.clone()])
    .build()
    .unwrap();
    let mj = json!({ "event": raw_to_value(&template), "room_version": ROOM_VERSION_ID });
    let sj = json!({
        "state_dag": [raw_to_value(&create), raw_to_value(&msg), raw_to_value(&template)],
        "timeline": [],
    });
    let (router, _, sent_join) = stub_resident_counting(mj, sj, None);
    let b = crate::test_support::spawn_stub(router).await;

    let (a_store, _a_temp) = fresh_store().await;
    let a_state = crate::AppState::from_store(config_for("a.example", "bob"), a_store.clone());
    let started = std::time::Instant::now();
    let resp = crate::federation::join::federated_join_with(
        &a_state,
        zara.clone(),
        &room_id,
        &[b],
        None,
        std::time::Duration::from_secs(20),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::BAD_GATEWAY);
    assert!(
        started.elapsed() < std::time::Duration::from_secs(10),
        "a rejected join must fail fast, not wait for the timeout"
    );
    let sent_join = sent_join
        .lock()
        .unwrap()
        .take()
        .expect("send_join was called");
    let join_id = neutrino_event::event_builder::from_wire(
        serde_json::value::to_raw_value(&sent_join).unwrap(),
        Vec::new(),
        neutrino_event::base_version(),
    )
    .expect("parseable join")
    .admit_on_faith()
    .into_event()
    .event_id;
    let join = a_store
        .get_events(&[join_id.as_ref()])
        .await
        .unwrap()
        .pop()
        .expect("our join was persisted");
    assert!(join.rejected, "persisted rejected by cascade");
    assert!(
        a_store
            .current_state_event(&room_id, "m.room.member", zara.as_str())
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn federated_join_foreign_event_in_response_fails_without_registering() {
    // The resident hands back someone else's member event as `event`. Staging
    // it as our join would leave the dance watching the wrong event, so the
    // handshake fails at ingest: 502, nothing staged, room not registered.
    let alice = alice();
    let create = EventBuilder::new(
        alice.clone(),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .build()
    .unwrap();
    let room_id = create.room_id.clone();
    let alice_join = EventBuilder::new(
        alice.clone(),
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .state_key(alice.to_string())
    .content(json!({ "membership": "join" }))
    .prev_events(vec![create.event_id.clone()])
    .prev_state_events(vec![create.event_id.clone()])
    .build()
    .unwrap();
    let zara: OwnedUserId = ZARA.parse().unwrap();
    let template = EventBuilder::new(
        zara.clone(),
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .state_key(zara.to_string())
    .content(json!({ "membership": "join" }))
    .prev_events(vec![alice_join.event_id.clone()])
    .prev_state_events(vec![alice_join.event_id.clone()])
    .build()
    .unwrap();
    let mj = json!({ "event": raw_to_value(&template), "room_version": ROOM_VERSION_ID });
    let sj = json!({
        "state_dag": [raw_to_value(&create), raw_to_value(&alice_join)],
        "timeline": [],
        "event": raw_to_value(&alice_join),
    });
    let b = crate::test_support::spawn_stub(stub_resident(mj, sj)).await;

    let (a_store, _a_temp) = fresh_store().await;
    let a_state = crate::AppState::from_store(config_for("a.example", "bob"), a_store.clone());
    let resp = crate::federation::join::federated_join_with(
        &a_state,
        zara,
        &room_id,
        &[b],
        None,
        std::time::Duration::from_millis(800),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::BAD_GATEWAY);
    assert!(!a_store.room_exists(&room_id).await.unwrap());
    assert!(a_store.staged_for_room(&room_id).await.unwrap().is_empty());
}

#[tokio::test]
async fn federated_join_missing_create_in_response_fails_without_registering() {
    // send_join response omits the create event → ingest can't register the room
    // → the handshake fails (no candidate succeeds → 502) and nothing is created.
    let alice = alice();
    let create = EventBuilder::new(
        alice,
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .build()
    .unwrap();
    let room_id = create.room_id.clone();
    let zara: OwnedUserId = ZARA.parse().unwrap();
    let template = EventBuilder::new(
        zara.clone(),
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .state_key(zara.to_string())
    .content(json!({ "membership": "join" }))
    .prev_events(vec![create.event_id.clone()])
    .prev_state_events(vec![create.event_id.clone()])
    .build()
    .unwrap();
    let mj = json!({ "event": raw_to_value(&template), "room_version": ROOM_VERSION_ID });
    // No create anywhere in the response.
    let sj = json!({ "state_dag": [], "timeline": [] });
    let b = crate::test_support::spawn_stub(stub_resident(mj, sj)).await;

    let (a_store, _a_temp) = fresh_store().await;
    let a_state = crate::AppState::from_store(config_for("a.example", "bob"), a_store.clone());
    let resp = crate::federation::join::federated_join_with(
        &a_state,
        zara,
        &room_id,
        &[b],
        None,
        std::time::Duration::from_millis(500),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::BAD_GATEWAY);
    assert!(
        !a_store.room_exists(&room_id).await.unwrap(),
        "a create-less response must not register the room"
    );
}

#[tokio::test]
async fn federated_join_retry_reattaches_to_inflight_dance() {
    // A /join whose client goes away must not abort the handshake, and a retry
    // must re-attach to the running dance rather than re-running make_join +
    // send_join — over a slow link every restart discards the send_join
    // transfer's progress, so the join never converges.
    // Proven by counting make_join hits: one dance serves both
    // an aborted waiter and its retry; only a /join arriving after the dance
    // resolves starts a fresh one.
    //
    // The resident holds send_join until the retry has attached, so the retry
    // deterministically lands while the dance is still running. The response
    // is the ghost-referencing DAG, so once it arrives the dance resolves to
    // 502 at ingest.
    let alice = alice();
    let create = EventBuilder::new(
        alice.clone(),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .build()
    .unwrap();
    let room_id = create.room_id.clone();
    let ghost = EventBuilder::new(
        alice,
        "m.room.message".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .content(json!({ "body": "ghost" }))
    .prev_events(vec![create.event_id.clone()])
    .build()
    .unwrap();
    let zara: OwnedUserId = ZARA.parse().unwrap();
    let template = EventBuilder::new(
        zara.clone(),
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .state_key(zara.to_string())
    .content(json!({ "membership": "join" }))
    .prev_events(vec![create.event_id.clone()])
    .prev_state_events(vec![ghost.event_id.clone()])
    .build()
    .unwrap();
    let mj = json!({ "event": raw_to_value(&template), "room_version": ROOM_VERSION_ID });
    let sj = json!({
        "state_dag": [raw_to_value(&create), raw_to_value(&template)],
        "timeline": [],
    });
    let send_join_gate = Arc::new(tokio::sync::Semaphore::new(0));
    let (router, make_joins, _) = stub_resident_counting(mj, sj, Some(send_join_gate.clone()));
    let b = crate::test_support::spawn_stub(router).await;

    let (a_store, _a_temp) = fresh_store().await;
    let a_state = crate::AppState::from_store(config_for("a.example", "bob"), a_store.clone());

    // First /join: its client (waiter) will be aborted mid-dance.
    let waiter = tokio::spawn({
        let state = a_state.clone();
        let zara = zara.clone();
        let room_id = room_id.clone();
        let b = b.clone();
        async move {
            crate::federation::join::federated_join_with(
                &state,
                zara,
                &room_id,
                &[b],
                None,
                std::time::Duration::from_millis(1500),
            )
            .await
        }
    });
    // The dance is underway once the resident has served make_join.
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while make_joins.load(std::sync::atomic::Ordering::SeqCst) == 0 {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("resident never saw make_join");
    // The client gives up (reqwest timeout drops the request future).
    waiter.abort();

    // The retry re-attaches: it inherits the running dance's outcome (the 502
    // once the held send_join lands — the retry's own 1ms timeout is unused)
    // and the resident sees no second handshake.
    let resp = {
        let retry = crate::federation::join::federated_join_with(
            &a_state,
            zara.clone(),
            &room_id,
            std::slice::from_ref(&b),
            None,
            std::time::Duration::from_millis(1),
        );
        tokio::pin!(retry);
        // The retry attaches to the dance before its first await, so one poll
        // suffices; only then may send_join answer.
        std::future::poll_fn(|cx| {
            assert!(
                retry.as_mut().poll(cx).is_pending(),
                "the dance is held at send_join"
            );
            std::task::Poll::Ready(())
        })
        .await;
        send_join_gate.add_permits(1);
        retry.await
    };
    assert_eq!(resp.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(
        make_joins.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "a /join retry must re-attach to the in-flight dance, not restart the handshake"
    );

    // The dance resolved and deregistered itself — a later /join runs afresh.
    let resp = crate::federation::join::federated_join_with(
        &a_state,
        zara,
        &room_id,
        &[b],
        None,
        std::time::Duration::from_millis(1),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(
        make_joins.load(std::sync::atomic::Ordering::SeqCst),
        2,
        "a /join after the dance resolves must start a fresh handshake"
    );
}

// --- /invite/v2 (inbound federated invite) ------------------------------------

fn invite_path(room_id: &str, event_id: &str) -> String {
    format!("/_matrix/federation/v2/invite/{room_id}/{event_id}")
}

/// The remote inviting server.
fn inviter() -> OwnedUserId {
    "@bob:remote.example.org".parse().unwrap()
}

/// The v2 `/invite` request envelope `{ event, room_version, invite_room_state }`
/// (the v2 endpoint wraps the PDU). `invite_room_state` is the optional stripped
/// state the inviting server includes; the handler merges it into the stored
/// event's `unsigned`.
fn invite_body(event: &neutrino_event::Event, invite_room_state: Option<Value>) -> Value {
    let mut body = json!({
        "event": serde_json::from_str::<Value>(event.raw.get()).unwrap(),
        "room_version": ROOM_VERSION_ID,
    });
    if let Some(irs) = invite_room_state {
        body["invite_room_state"] = irs;
    }
    body
}

/// Build an `m.room.member` event off `prevs` (used for both DAGs) with the
/// given membership, sender and target — the shape an inviting resident emits.
fn member_pdu(
    sender: &OwnedUserId,
    target: &str,
    room_id: &OwnedRoomId,
    membership: &str,
    prevs: &[OwnedEventId],
) -> neutrino_event::Event {
    EventBuilder::new(
        sender.clone(),
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .state_key(target.to_owned())
    .content(json!({ "membership": membership }))
    .prev_events(prevs.to_vec())
    .prev_state_events(prevs.to_vec())
    .build()
    .expect("build member event")
}

/// An out-of-band invite for a room we don't host is stored as a stub
/// (bypassing `apply_pdu`, since there's no room state to auth against) and the
/// handler echoes the event back. Its `unsigned.invite_room_state` survives.
#[tokio::test]
async fn invite_oob_stores_stub_and_returns_event() {
    let (store, _tempfile) = fresh_store().await;
    let router = router_with_store(config(), store.clone());
    let bob = inviter();
    let invited = alice(); // local to example.org

    // A throwaway create only to source a valid room id + a syntactically-valid
    // prev event id; the room is NOT created in our store (out-of-band).
    let create = EventBuilder::new(
        bob.clone(),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .build()
    .expect("build create");
    let room_id = create.room_id.clone();
    let invite = member_pdu(
        &bob,
        invited.as_str(),
        &room_id,
        "invite",
        std::slice::from_ref(&create.event_id),
    );
    let invite_id = invite.event_id.clone();
    let irs = json!([
        {"type": "m.room.name", "state_key": "", "sender": bob.as_str(),
         "content": {"name": "Remote Room"}}
    ]);

    let (status, body) = put_json(
        &router,
        &invite_path(room_id.as_str(), invite_id.as_str()),
        &invite_body(&invite, Some(irs)),
    )
    .await;

    assert_eq!(status, StatusCode::OK, "body = {body}");
    // Response echoes the event with its computed id.
    assert_eq!(
        body.pointer("/event/state_key").and_then(|v| v.as_str()),
        Some(invited.as_str()),
        "body = {body}"
    );

    // Stub stored, retrievable, and `unsigned.invite_room_state` preserved.
    let stored = store
        .get_oob_membership(&room_id, &invited)
        .await
        .unwrap()
        .expect("OOB invite stub stored");
    assert_eq!(stored.event.event_id, invite_id);
    let v: Value = serde_json::from_str(stored.event.raw.get()).unwrap();
    assert_eq!(
        v.pointer("/unsigned/invite_room_state/0/content/name")
            .and_then(|n| n.as_str()),
        Some("Remote Room"),
        "invite_room_state preserved in the stored stub"
    );
    // The room itself was never registered (no apply_pdu, no create).
    assert!(!store.room_exists(&room_id).await.unwrap());
}

/// An invite for a room we DO host is not an error (the inviting server may not
/// know we're resident): it is staged and integrated through the worker via
/// `apply_pdu` (auth + state-res + persist) — landing in `current_state` — NOT
/// stored as an out-of-band stub.
#[tokio::test]
async fn invite_for_hosted_room_applies_via_worker_not_oob_stub() {
    // We host the room; alice is the joined creator (power to invite).
    let (app, store, room_id, alice, join_id, _tempfile) = seed_joined_room().await;
    let carol: OwnedUserId = "@carol:example.org".parse().unwrap();
    // The invite arrives over federation but is authored by our own joined
    // creator (so apply_pdu accepts it against our state) and sits on the head.
    let invite = member_pdu(
        &alice,
        carol.as_str(),
        &room_id,
        "invite",
        std::slice::from_ref(&join_id),
    );
    let invite_id = invite.event_id.clone();

    let (status, body) = put_json(
        &app,
        &invite_path(room_id.as_str(), invite_id.as_str()),
        &invite_body(&invite, None),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body = {body}");

    // A hosted-room invite is applied (committed + current_state),
    // not parked as an OOB stub.
    let committed = wait_committed(&store, invite_id.as_ref()).await;
    assert!(
        !committed.rejected,
        "creator's invite of a local user is authorised"
    );
    let member = store
        .current_state_event(&room_id, "m.room.member", carol.as_str())
        .await
        .unwrap()
        .expect("carol now has a member event in current state");
    assert_eq!(member.content_str("membership").as_deref(), Some("invite"));
    assert!(
        store
            .get_oob_membership(&room_id, &carol)
            .await
            .unwrap()
            .is_none(),
        "a hosted-room invite must NOT be stored as an out-of-band stub"
    );
}

/// `state_key` must be one of our local users — an invite addressed to another
/// server's user is rejected (we have no business storing it).
#[tokio::test]
async fn invite_rejects_non_local_invitee() {
    let (store, _tempfile) = fresh_store().await;
    let router = router_with_store(config(), store.clone());
    let bob = inviter();
    let create = EventBuilder::new(
        bob.clone(),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .build()
    .expect("build create");
    let room_id = create.room_id.clone();
    // Invitee on a different server.
    let invite = member_pdu(
        &bob,
        "@dave:other.example.org",
        &room_id,
        "invite",
        std::slice::from_ref(&create.event_id),
    );
    let invite_id = invite.event_id.clone();

    let (status, body) = put_json(
        &router,
        &invite_path(room_id.as_str(), invite_id.as_str()),
        &invite_body(&invite, None),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body = {body}");
    assert_eq!(
        body.get("errcode").and_then(|c| c.as_str()),
        Some("M_INVALID_PARAM")
    );
    // Nothing stored.
    assert!(
        store
            .get_oob_membership(
                &room_id,
                &"@dave:other.example.org".parse::<OwnedUserId>().unwrap()
            )
            .await
            .unwrap()
            .is_none()
    );
}

/// A non-invite membership on the invite endpoint is a 400.
#[tokio::test]
async fn invite_rejects_non_invite_membership() {
    let (store, _tempfile) = fresh_store().await;
    let router = router_with_store(config(), store);
    let bob = inviter();
    let create = EventBuilder::new(
        bob.clone(),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .build()
    .expect("build create");
    let room_id = create.room_id.clone();
    // A leave (kick-shaped: sender != target) is structurally valid but not an
    // invite.
    let leave = member_pdu(
        &bob,
        alice().as_str(),
        &room_id,
        "leave",
        std::slice::from_ref(&create.event_id),
    );
    let (status, body) = put_json(
        &router,
        &invite_path(room_id.as_str(), leave.event_id.as_str()),
        &invite_body(&leave, None),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body = {body}");
    assert_eq!(
        body.get("errcode").and_then(|c| c.as_str()),
        Some("M_INVALID_PARAM")
    );
}

#[tokio::test]
async fn invite_wire_rejected_returns_400() {
    // A member PDU that from_wire classifies as Wire::Rejected (missing
    // content.membership) must be refused at /invite. Pins the Wire::Rejected
    // arm — the OOB branch must never surface an invalid stub to sync.
    let (store, _tempfile) = fresh_store().await;
    let router = router_with_store(config(), store);
    let bob = inviter();
    let create = EventBuilder::new(
        bob.clone(),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .build()
    .expect("build create");
    let room_id = create.room_id.clone();
    let body = json!({
        "event": rejected_member_json(&room_id, &create.event_id, bob.as_str()),
        "room_version": ROOM_VERSION_ID,
    });
    // Path id irrelevant: the Wire::Rejected arm 400s before the id check.
    let (status, resp) = put_json(
        &router,
        &invite_path(room_id.as_str(), create.event_id.as_str()),
        &body,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body = {resp}");
    assert_eq!(resp["errcode"], "M_INVALID_PARAM");
    assert_eq!(resp["error"], "malformed invite event");
}

/// The `{roomId}`/`{eventId}` path segments are ignored (a transport may
/// compress them to placeholders): the event body is authoritative, so the
/// invite must succeed and store under the event's own ids.
#[tokio::test]
async fn invite_accepts_placeholder_path_segments() {
    let (store, _tempfile) = fresh_store().await;
    let router = router_with_store(config(), store);
    let bob = inviter();
    let create = EventBuilder::new(
        bob.clone(),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .build()
    .expect("build create");
    let room_id = create.room_id.clone();
    let invite = member_pdu(
        &bob,
        alice().as_str(),
        &room_id,
        "invite",
        std::slice::from_ref(&create.event_id),
    );
    let (status, body) = put_json(
        &router,
        "/_matrix/federation/v2/invite/n/n",
        &invite_body(&invite, None),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body = {body}");
    // Our copy of the event comes back, keyed by the event's own ids.
    assert_eq!(
        body["event"]["state_key"].as_str(),
        Some(alice().as_str()),
        "body = {body}"
    );
}

// --- outbound CSAPI /invite of a remote user ----------------------------------

/// Bind a real neutrino router on an ephemeral port whose `server_name` IS that
/// address, so a user `@local:{addr}` is local to it (its inbound `/invite/v2`
/// accepts the invitee). Returns the server name, the served store, and the
/// tempfile guard (held by the caller so the backing DB outlives the server).
async fn serve_invitee_server(localpart: &str) -> (String, Arc<SqliteStore>, TempDir) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let name = format!("127.0.0.1:{}", listener.local_addr().unwrap().port());
    let (store, tempfile) = fresh_store().await;
    let router = router_with_store(config_for(&name, localpart), store.clone());
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    (name, store, tempfile)
}

/// CSAPI `/invite` of a remote user federates the invite to the invitee's
/// server (storing an OOB stub there with our `invite_room_state`), then commits
/// locally (current_state membership=invite). This is also the round-trip guard
/// — our outbound body is parsed by the real inbound `/invite/v2` on the peer.
#[tokio::test]
async fn outbound_invite_federates_then_persists() {
    // A (example.org) hosts the room; alice is the joined creator.
    let (a_app, a_store, room_id, _alice, _join, _tempfile) = seed_joined_room().await;
    // B serves the invitee `@dave:{B}`.
    let (b_name, b_store, _b_tempfile) = serve_invitee_server("dave").await;
    let dave = format!("@dave:{b_name}");
    let dave_uid: OwnedUserId = dave.parse().unwrap();

    let (status, body) = post_json(
        &a_app,
        &format!("/_matrix/client/v3/rooms/{room_id}/invite"),
        &json!({ "user_id": dave }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body = {body}");

    // A persisted the invite into current state (committed via apply_resident).
    let member = a_store
        .current_state_event(&room_id, "m.room.member", dave_uid.as_str())
        .await
        .unwrap()
        .expect("dave is invited in A's current state");
    assert_eq!(membership_str(&member).as_deref(), Some("invite"));

    // B stored the OOB stub (it doesn't host the room) with our stripped
    // invite_room_state (the round-trip through B's real /invite/v2).
    let stub = b_store
        .get_oob_membership(&room_id, &dave_uid)
        .await
        .unwrap()
        .expect("B stored the OOB invite stub");
    let v: Value = serde_json::from_str(stub.event.raw.get()).unwrap();
    let types: Vec<&str> = v
        .pointer("/unsigned/invite_room_state")
        .and_then(|a| a.as_array())
        .map(|a| {
            a.iter()
                .filter_map(|e| e.pointer("/type").and_then(|t| t.as_str()))
                .collect()
        })
        .unwrap_or_default();
    assert!(
        types.contains(&"m.room.create"),
        "invite_room_state carries the create event; got {types:?}"
    );
}

/// The invitee's server can offer the invite, and its user accept it, before
/// the inviter has the `/invite` reply and commits the invite. A `make_join`
/// arriving in that window is held until the commit and then granted.
#[tokio::test]
async fn make_join_waits_for_in_flight_outbound_invite() {
    let (a_app, a_store, room_id, _alice, _join, _tempfile) = seed_joined_room().await;

    // An invitee server that withholds its /invite reply until released.
    let received = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let stub = axum::Router::new().route(
        "/_matrix/federation/v2/invite/{room_id}/{event_id}",
        axum::routing::put({
            let (received, release) = (received.clone(), release.clone());
            move |axum::Json(body): axum::Json<Value>| async move {
                received.notify_one();
                release.notified().await;
                axum::Json(json!({ "event": body["event"] }))
            }
        }),
    );
    let stub_name = crate::test_support::spawn_stub(stub).await;
    let dave = format!("@dave:{stub_name}");
    let dave_uid: OwnedUserId = dave.parse().unwrap();

    let invite = tokio::spawn({
        let (a_app, path) = (
            a_app.clone(),
            format!("/_matrix/client/v3/rooms/{room_id}/invite"),
        );
        async move { post_json(&a_app, &path, &json!({ "user_id": dave })).await }
    });
    received.notified().await;

    let make_join = tokio::spawn({
        let req = Request::builder()
            .method("GET")
            .uri(make_join_path(&room_id, dave_uid.as_str()))
            .header(
                "authorization",
                format!(r#"X-Matrix origin="{stub_name}",destination="example.org""#),
            )
            .body(Body::empty())
            .unwrap();
        let a_app = a_app.clone();
        async move { oneshot_json(&a_app, req).await }
    });
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert!(
        !make_join.is_finished(),
        "make_join must wait for the in-flight invite"
    );

    release.notify_one();
    let (status, body) = invite.await.unwrap();
    assert_eq!(status, StatusCode::OK, "invite: {body}");
    let (status, body) = make_join.await.unwrap();
    assert_eq!(status, StatusCode::OK, "make_join: {body}");
    assert!(
        a_store
            .current_state_event(&room_id, "m.room.member", dave_uid.as_str())
            .await
            .unwrap()
            .is_some()
    );
}

/// Invitee server unreachable ⇒ CSAPI errors (502) and **nothing** is persisted
/// locally (the atomicity property — federate-then-persist).
#[tokio::test]
async fn outbound_invite_peer_unreachable_persists_nothing() {
    let (a_app, a_store, room_id, _alice, _join, _tempfile) = seed_joined_room().await;
    let dead = crate::test_support::dead_peer().await;
    let dave = format!("@dave:{dead}");
    let dave_uid: OwnedUserId = dave.parse().unwrap();

    let (status, _body) = post_json(
        &a_app,
        &format!("/_matrix/client/v3/rooms/{room_id}/invite"),
        &json!({ "user_id": dave }),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert!(
        a_store
            .current_state_event(&room_id, "m.room.member", dave_uid.as_str())
            .await
            .unwrap()
            .is_none(),
        "an unreachable invitee server must leave nothing persisted"
    );
}

/// Invitee server returns 403 ⇒ CSAPI 403 and nothing persisted.
#[tokio::test]
async fn outbound_invite_peer_403_persists_nothing() {
    let (a_app, a_store, room_id, _alice, _join, _tempfile) = seed_joined_room().await;

    // A stub invitee server that 403s every /invite/v2.
    let stub = axum::Router::new().route(
        "/_matrix/federation/v2/invite/{room_id}/{event_id}",
        axum::routing::put(|| async {
            (
                StatusCode::FORBIDDEN,
                axum::Json(json!({"errcode": "M_FORBIDDEN", "error": "no"})),
            )
        }),
    );
    let stub_name = crate::test_support::spawn_stub(stub).await;
    let dave = format!("@dave:{stub_name}");
    let dave_uid: OwnedUserId = dave.parse().unwrap();

    let (status, _body) = post_json(
        &a_app,
        &format!("/_matrix/client/v3/rooms/{room_id}/invite"),
        &json!({ "user_id": dave }),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert!(
        a_store
            .current_state_event(&room_id, "m.room.member", dave_uid.as_str())
            .await
            .unwrap()
            .is_none(),
        "a peer 403 must leave nothing persisted"
    );
}

/// Inbound `/invite/v2` for a room we DO host, authored by an **unauthorised**
/// remote inviter (not in the room, no power): the hosted-room path stages it and
/// the worker integrates it through `apply_pdu`, which auth-REJECTS it. The
/// invitee must NOT end up in current_state, and must NOT fall back to an
/// out-of-band stub. (Exercises the hosted-room reject branch — the one most
/// likely to hide a bug.)
#[tokio::test]
async fn invite_for_hosted_room_unauthorised_inviter_is_rejected() {
    let (app, store, room_id, _alice, join_id, _tempfile) = seed_joined_room().await;
    // A remote user with no membership/power in our room "invites" our local
    // carol. (The invitee is local — that gate passes; auth is what refuses it.)
    let bob: OwnedUserId = "@bob:remote.example.org".parse().unwrap();
    let carol: OwnedUserId = "@carol:example.org".parse().unwrap();
    let invite = member_pdu(
        &bob,
        carol.as_str(),
        &room_id,
        "invite",
        std::slice::from_ref(&join_id),
    );
    let invite_id = invite.event_id.clone();

    let (status, body) = put_json(
        &app,
        &invite_path(room_id.as_str(), invite_id.as_str()),
        &invite_body(&invite, None),
    )
    .await;
    // The handler stages optimistically and 200s; the worker does the auth.
    assert_eq!(status, StatusCode::OK, "body = {body}");

    // Let the worker drain (it applies → auth-rejects → unstages).
    wait_staging_empty(&store, &room_id).await;

    // Rejected ⇒ carol is NOT in current state…
    assert!(
        store
            .current_state_event(&room_id, "m.room.member", carol.as_str())
            .await
            .unwrap()
            .is_none(),
        "an unauthorised invite must not land in current state"
    );
    // …and a hosted-room invite is NEVER parked as an out-of-band stub.
    assert!(
        store
            .get_oob_membership(&room_id, &carol)
            .await
            .unwrap()
            .is_none(),
        "hosted-room invite must not fall back to an OOB stub"
    );
}

/// Outbound CSAPI `/invite`: if the invitee server 200s but returns a
/// **different** event in `{ event }`, the `event_id` round-trip guard refuses
/// it (502) and nothing is persisted — a peer cannot substitute a different
/// event for `apply_resident` to commit.
#[tokio::test]
async fn outbound_invite_peer_returns_wrong_event_persists_nothing() {
    let (a_app, a_store, room_id, _alice, _join, _tempfile) = seed_joined_room().await;

    // A valid but unrelated event the stub will echo instead of our candidate.
    let other_create = EventBuilder::new(
        inviter(),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .build()
    .expect("build a different event");
    let bogus = json!({ "event": raw_to_value(&other_create) });

    let stub = axum::Router::new().route(
        "/_matrix/federation/v2/invite/{room_id}/{event_id}",
        axum::routing::put(move || {
            let body = bogus.clone();
            async move { (StatusCode::OK, axum::Json(body)) }
        }),
    );
    let stub_name = crate::test_support::spawn_stub(stub).await;
    let dave = format!("@dave:{stub_name}");
    let dave_uid: OwnedUserId = dave.parse().unwrap();

    let (status, _body) = post_json(
        &a_app,
        &format!("/_matrix/client/v3/rooms/{room_id}/invite"),
        &json!({ "user_id": dave }),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::BAD_GATEWAY,
        "a substituted event must be refused"
    );
    assert!(
        a_store
            .current_state_event(&room_id, "m.room.member", dave_uid.as_str())
            .await
            .unwrap()
            .is_none(),
        "nothing persisted when the peer returns the wrong event"
    );
}

// ===================================================================
// Server-Server leave / invite-rejection.
// INBOUND (we are the resident): make_leave / send_leave for a remote
// user departing a room we host. OUTBOUND (we are the joining server):
// CSAPI /leave of an out-of-band invite → federated reject + local removal.
// ===================================================================

/// A room created by alice with zara invited (the state a rejection acts on).
async fn seed_room_with_invited_zara() -> (
    axum::Router,
    Arc<SqliteStore>,
    OwnedRoomId,
    OwnedEventId,
    TempDir,
) {
    seed_room(&[
        (
            ALICE,
            "m.room.member",
            ALICE,
            json!({ "membership": "join" }),
        ),
        (
            ALICE,
            "m.room.member",
            ZARA,
            json!({ "membership": "invite" }),
        ),
    ])
    .await
}

/// The user's current in-room `content.membership`, or `None` when the room DAG
/// holds no member event for them.
async fn current_membership_str(
    store: &SqliteStore,
    room_id: &RoomId,
    user: &OwnedUserId,
) -> Option<String> {
    store
        .current_state_event(room_id, "m.room.member", user.as_str())
        .await
        .unwrap()
        .and_then(|e| e.content_str("membership"))
}

fn make_leave_path(room_id: &RoomId, user: &str) -> String {
    // No `?ver=`: the spec defines none for make_leave, and real requesters
    // (gomatrixserverlib, Synapse) send none.
    format!("/_matrix/federation/v1/make_leave/{room_id}/{user}")
}

fn send_leave_path(room_id: &RoomId, event_id: &OwnedEventId) -> String {
    format!("/_matrix/federation/v2/send_leave/{room_id}/{event_id}")
}

/// A completed remote `m.room.member`/`leave` (self-leave) referencing `head`.
fn remote_leave(room_id: &RoomId, head: &OwnedEventId, user: &str) -> neutrino_event::Event {
    let user: OwnedUserId = user.parse().expect("user");
    EventBuilder::new(
        user.clone(),
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.to_owned())
    .state_key(user.to_string())
    .content(json!({ "membership": "leave" }))
    .prev_events(vec![head.clone()])
    .prev_state_events(vec![head.clone()])
    .build()
    .expect("build remote leave")
}

// --- make_leave (inbound) ----------------------------------------------

#[tokio::test]
async fn make_leave_returns_leave_template() {
    let (router, _store, room_id, head, _tempfile) = seed_room_with_invited_zara().await;
    let (status, body) = get(&router, &make_leave_path(&room_id, ZARA)).await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    assert_eq!(body["room_version"], ROOM_VERSION_ID);

    let event = &body["event"];
    assert_eq!(event["type"], "m.room.member");
    assert_eq!(event["content"]["membership"], "leave");
    assert_eq!(event["sender"], ZARA);
    assert_eq!(event["state_key"], ZARA);

    let prev_state = event["prev_state_events"]
        .as_array()
        .expect("prev_state_events array");
    assert_eq!(prev_state.len(), 1);
    assert_eq!(prev_state[0], head.as_str());
    match event.get("auth_events") {
        None => {}
        Some(Value::Array(a)) => assert!(a.is_empty(), "auth_events must be empty: {a:?}"),
        other => panic!("unexpected auth_events: {other:?}"),
    }
}

#[tokio::test]
async fn make_leave_unknown_room_returns_404() {
    let (router, _store, _room_id, _head, _tempfile) = seed_room_with_invited_zara().await;
    let unknown = ruma::RoomId::parse("!nope:example.org").unwrap();
    let (status, body) = get(&router, &make_leave_path(&unknown, ZARA)).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body:?}");
    assert_eq!(body["errcode"], "M_NOT_FOUND");
}

#[tokio::test]
async fn make_leave_ignores_ver_query() {
    // The spec defines no `ver` query for make_leave (unlike make_join), and
    // real requesters (gomatrixserverlib, Synapse) send none. A missing or even
    // mismatching `ver` must not gate the template: the requester learns the
    // version from `room_version` in the response.
    let (router, _store, room_id, _head, _tempfile) = seed_room_with_invited_zara().await;

    for path in [
        format!("/_matrix/federation/v1/make_leave/{room_id}/{ZARA}"),
        format!("/_matrix/federation/v1/make_leave/{room_id}/{ZARA}?ver=1"),
    ] {
        let (status, body) = get(&router, &path).await;
        assert_eq!(status, StatusCode::OK, "{path}: {body:?}");
        assert_eq!(body["room_version"], ROOM_VERSION_ID, "{path}");
        assert_eq!(body["event"]["content"]["membership"], "leave", "{path}");
    }
}

// --- send_leave (inbound) ----------------------------------------------

#[tokio::test]
async fn send_leave_admits_leave_and_returns_empty() {
    // zara is invited; she rejects → leaves. yan (other.example) is joined so
    // the leave genuinely fans out (distribution duty).
    let (router, store, room_id, head, _tempfile) = seed_room(&[
        (
            ALICE,
            "m.room.member",
            ALICE,
            json!({ "membership": "join" }),
        ),
        (YAN, "m.room.member", YAN, json!({ "membership": "join" })),
        (
            ALICE,
            "m.room.member",
            ZARA,
            json!({ "membership": "invite" }),
        ),
    ])
    .await;
    let leave = remote_leave(&room_id, &head, ZARA);
    let leave_id = leave.event_id.clone();

    let (status, body) = put_event(
        &router,
        &send_leave_path(&room_id, &leave_id),
        leave.raw.get(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    // The v2 response is an empty object — no state_dag / auth_chain / state.
    assert_eq!(body, json!({}), "send_leave must return an empty object");

    // zara is now `leave` in our current state.
    let member = store
        .current_state_event(&room_id, "m.room.member", ZARA)
        .await
        .unwrap()
        .expect("zara member row");
    assert_eq!(member.event_id, leave_id);
    assert_eq!(membership_str(&member).as_deref(), Some("leave"));

    // Distribution duty matches send_join's: fan out to the *other* room servers,
    // but NOT back to the server that delivered the leave (zara's own
    // remote.example — `apply_resident` excludes the sender), nor to ourselves.
    let other = store
        .pending_pdus(ruma::server_name!("other.example"), usize::MAX)
        .await
        .unwrap();
    assert!(
        other.iter().any(|e| e.event_id == leave_id),
        "other.example must receive zara's leave"
    );
    assert!(
        store
            .pending_pdus(ruma::server_name!("remote.example"), usize::MAX)
            .await
            .unwrap()
            .is_empty(),
        "must not echo the leave back to the departing server"
    );
    assert!(
        store
            .pending_pdus(ruma::server_name!("example.org"), usize::MAX)
            .await
            .unwrap()
            .is_empty(),
        "must never federate to ourselves"
    );
}

#[tokio::test]
async fn send_leave_non_leave_membership_returns_400() {
    let (router, _store, room_id, head, _tempfile) = seed_room_with_invited_zara().await;
    // A join event sent to send_leave must be refused on the membership check.
    let join = remote_join(&room_id, &head, ZARA);
    let id = join.event_id.clone();
    let (status, body) = put_event(&router, &send_leave_path(&room_id, &id), join.raw.get()).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body:?}");
    assert_eq!(body["errcode"], "M_INVALID_PARAM");
}

#[tokio::test]
async fn send_leave_wire_rejected_returns_400() {
    // A member PDU that from_wire classifies as Wire::Rejected (missing
    // content.membership) must be refused at send_leave. Pins the
    // Wire::Rejected arm via the distinct error string.
    let (router, _store, room_id, head, _tempfile) = seed_room_with_invited_zara().await;
    let raw = rejected_member_json(&room_id, &head, ZARA).to_string();
    let (status, body) = put_event(&router, &send_leave_path(&room_id, &head), &raw).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body:?}");
    assert_eq!(body["errcode"], "M_INVALID_PARAM");
    assert_eq!(body["error"], "malformed leave event");
}

// The `{roomId}`/`{eventId}` path segments are ignored (a transport may
// compress them to placeholders): the event body is authoritative, so the
// leave applies to the event's own room.
#[tokio::test]
async fn send_leave_accepts_placeholder_path_segments() {
    let (router, store, room_id, head, _tempfile) = seed_room_with_invited_zara().await;
    let leave = remote_leave(&room_id, &head, ZARA);
    let leave_id = leave.event_id.clone();
    let path = "/_matrix/federation/v2/send_leave/n/n";
    let (status, body) = put_event(&router, path, leave.raw.get()).await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    let member = store
        .current_state_event(&room_id, "m.room.member", ZARA)
        .await
        .unwrap()
        .expect("zara member row");
    assert_eq!(member.event_id, leave_id);
}

#[tokio::test]
async fn send_leave_state_key_not_sender_returns_400() {
    // A leave whose state_key != sender (a kick shape). send_leave only expresses
    // a self-leave, so it must refuse this; a kick rides /send instead.
    let (router, _store, room_id, head, _tempfile) = seed_room_with_invited_zara().await;
    let zara: OwnedUserId = ZARA.parse().unwrap();
    let leave = EventBuilder::new(
        zara.clone(),
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .state_key(YAN.to_owned())
    .content(json!({ "membership": "leave" }))
    .prev_events(vec![head.clone()])
    .prev_state_events(vec![head.clone()])
    .build()
    .expect("build mismatched leave");
    let id = leave.event_id.clone();
    let (status, body) = put_event(&router, &send_leave_path(&room_id, &id), leave.raw.get()).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body:?}");
    assert_eq!(body["errcode"], "M_INVALID_PARAM");
}

#[tokio::test]
async fn send_leave_is_idempotent_on_resend() {
    let (router, store, room_id, head, _tempfile) = seed_room(&[
        (
            ALICE,
            "m.room.member",
            ALICE,
            json!({ "membership": "join" }),
        ),
        (YAN, "m.room.member", YAN, json!({ "membership": "join" })),
        (
            ALICE,
            "m.room.member",
            ZARA,
            json!({ "membership": "invite" }),
        ),
    ])
    .await;
    let leave = remote_leave(&room_id, &head, ZARA);
    let id = leave.event_id.clone();
    let path = send_leave_path(&room_id, &id);

    let (s1, _b1) = put_event(&router, &path, leave.raw.get()).await;
    assert_eq!(s1, StatusCode::OK);
    let after_first = store
        .pending_pdus(ruma::server_name!("other.example"), usize::MAX)
        .await
        .unwrap();
    assert_eq!(after_first.len(), 1, "one fan-out on first apply");

    // A re-sent send_leave re-applies as a no-op.
    let (s2, b2) = put_event(&router, &path, leave.raw.get()).await;
    assert_eq!(s2, StatusCode::OK, "{b2:?}");
    let after_second = store
        .pending_pdus(ruma::server_name!("other.example"), usize::MAX)
        .await
        .unwrap();
    assert_eq!(
        after_second.len(),
        1,
        "re-send must not enqueue the leave a second time"
    );
    let member = store
        .current_state_event(&room_id, "m.room.member", ZARA)
        .await
        .unwrap()
        .expect("zara member row");
    assert_eq!(member.event_id, id);
}

#[tokio::test]
async fn send_leave_unknown_room_returns_404() {
    // A leave for a room we don't host: `apply_resident` can't bootstrap an actor
    // (no forward extremities) → UnknownRoom → 404. Exercises the apply-error
    // mapping past the structural validators.
    let (router, _store, _room, head, _tempfile) = seed_room_with_invited_zara().await;
    let unknown = ruma::RoomId::parse("!nope:example.org").unwrap();
    let leave = remote_leave(&unknown, &head, ZARA);
    let id = leave.event_id.clone();
    let (status, body) = put_event(&router, &send_leave_path(&unknown, &id), leave.raw.get()).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body:?}");
    assert_eq!(body["errcode"], "M_NOT_FOUND");
}

#[tokio::test]
async fn send_leave_unauthorised_leave_returns_403() {
    // zara was never in this public room, so a self-leave has no valid prior
    // membership: auth rejects it → 403, nothing persisted. Exercises the
    // `apply_resident` Rejected → 403 arm (the structural 400 tests all trip a
    // guard *before* apply).
    let (router, store, room_id, head, _tempfile) = seed_public_room().await;
    let leave = remote_leave(&room_id, &head, ZARA);
    let id = leave.event_id.clone();
    let (status, body) = put_event(&router, &send_leave_path(&room_id, &id), leave.raw.get()).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body:?}");
    assert_eq!(body["errcode"], "M_FORBIDDEN");
    assert!(
        store
            .current_state_event(&room_id, "m.room.member", ZARA)
            .await
            .unwrap()
            .is_none(),
        "a refused leave must not enter current state"
    );
}

// --- outbound CSAPI /leave (invite rejection) --------------------------

/// A resident server B (served on an ephemeral port) hosting a room created by
/// `@bob:{B}` with `invitee` invited. Returns its name, store, room id, and the
/// invite event (whose `sender` domain is B — the reject handshake target).
async fn serve_resident_with_invite(
    invitee: &str,
    layer: impl FnOnce(axum::Router) -> axum::Router,
) -> (
    String,
    Arc<SqliteStore>,
    OwnedRoomId,
    neutrino_event::Event,
    TempDir,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let name = format!("127.0.0.1:{}", listener.local_addr().unwrap().port());
    let bob: OwnedUserId = format!("@bob:{name}").parse().unwrap();
    let (store, tempfile) = fresh_store().await;

    let create = EventBuilder::new(
        bob.clone(),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .build()
    .expect("build create");
    let room_id = create.room_id.clone();
    let bob_join = EventBuilder::new(
        bob.clone(),
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .state_key(bob.to_string())
    .content(json!({ "membership": "join" }))
    .prev_events(vec![create.event_id.clone()])
    .prev_state_events(vec![create.event_id.clone()])
    .build()
    .expect("build bob join");
    let invite = EventBuilder::new(
        bob.clone(),
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .state_key(invitee.to_owned())
    .content(json!({ "membership": "invite" }))
    .prev_events(vec![bob_join.event_id.clone()])
    .prev_state_events(vec![bob_join.event_id.clone()])
    .build()
    .expect("build invite");
    store
        .create_room(&create, &[bob_join, invite.clone()])
        .await
        .expect("create_room on B");
    let router = layer(router_with_store(config_for(&name, "bob"), store.clone()));
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    (name, store, room_id, invite, tempfile)
}

#[tokio::test]
async fn outbound_reject_invite_federates_leave_and_records_it() {
    // B hosts the room and invited our local alice. A holds only the OOB stub.
    let alice = alice();
    let (_b_name, b_store, room_id, invite, _b_tempfile) =
        serve_resident_with_invite(alice.as_str(), |r| r).await;

    let (a_store, _a_temp) = fresh_store().await;
    let a_router = router_with_store(config(), a_store.clone());
    a_store
        .put_oob_membership(
            &room_id,
            &alice,
            &invite,
            neutrino_event::ROOM_VERSION_ID,
            None,
        )
        .await
        .unwrap();

    let (status, body) = post_json(
        &a_router,
        &format!("/_matrix/client/v3/rooms/{room_id}/leave"),
        &json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");

    // B applied the leave: alice is now `leave` in B's current state.
    let member = b_store
        .current_state_event(&room_id, "m.room.member", alice.as_str())
        .await
        .unwrap()
        .expect("alice member on B");
    assert_eq!(
        membership_str(&member).as_deref(),
        Some("leave"),
        "B must record alice's leave via the handshake"
    );
    // A's stub is now that same leave (declined, and visible as such to sync).
    let stub = a_store
        .get_oob_membership(&room_id, &alice)
        .await
        .unwrap()
        .expect("the completed leave replaces the OOB invite stub");
    assert_eq!(stub.membership, Membership::Leave);
    assert_eq!(stub.event.event_id, member.event_id);
    assert_eq!(stub.event.sender, alice);
}

/// Declining an invite names it; a re-invite landing during the leave
/// handshake is newer and must survive the decline's local write.
#[tokio::test]
async fn outbound_reject_invite_racing_a_reinvite_keeps_the_reinvite() {
    let alice = alice();
    let (a_store, _a_temp) = fresh_store().await;
    let pending: Arc<std::sync::OnceLock<(OwnedRoomId, neutrino_event::Event)>> = Arc::default();
    let layer = {
        let (a_store, pending, alice) = (a_store.clone(), pending.clone(), alice.clone());
        move |r: axum::Router| {
            r.layer(axum::middleware::from_fn(
                move |req: axum::extract::Request, next: axum::middleware::Next| {
                    let (a_store, pending, alice) =
                        (a_store.clone(), pending.clone(), alice.clone());
                    async move {
                        if req.uri().path().contains("/make_leave/")
                            && let Some((room_id, reinvite)) = pending.get()
                        {
                            a_store
                                .put_oob_membership(
                                    room_id,
                                    &alice,
                                    reinvite,
                                    ROOM_VERSION_ID,
                                    None,
                                )
                                .await
                                .unwrap();
                        }
                        next.run(req).await
                    }
                },
            ))
        }
    };
    let (_b_name, b_store, room_id, invite, _b_tempfile) =
        serve_resident_with_invite(alice.as_str(), layer).await;
    let reinvite = member_pdu(
        &invite.sender,
        alice.as_str(),
        &room_id,
        "invite",
        std::slice::from_ref(&invite.event_id),
    );
    pending
        .set((room_id.clone(), reinvite.clone()))
        .expect("set once");

    let a_router = router_with_store(config(), a_store.clone());
    a_store
        .put_oob_membership(&room_id, &alice, &invite, ROOM_VERSION_ID, None)
        .await
        .unwrap();

    let (status, body) = post_json(
        &a_router,
        &format!("/_matrix/client/v3/rooms/{room_id}/leave"),
        &json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");

    let member = b_store
        .current_state_event(&room_id, "m.room.member", alice.as_str())
        .await
        .unwrap()
        .expect("alice member on B");
    assert_eq!(
        membership_str(&member).as_deref(),
        Some("leave"),
        "handshake ran"
    );
    let stub = a_store
        .get_oob_membership(&room_id, &alice)
        .await
        .unwrap()
        .expect("stub held");
    assert_eq!(stub.event.event_id, reinvite.event_id);
}

/// An invite for a room we hold *stale* state for — a local user joined and
/// left earlier — is out-of-band like any other: this server is not in the
/// room, so there is nothing current to auth it against. Staging it would
/// send the worker gap-filling ancestry the resident refuses to a non-member.
#[tokio::test]
async fn invite_for_room_we_left_is_stored_out_of_band() {
    let (app, store, room_id, head, _tempfile) = seed_room(&[
        (
            ALICE,
            "m.room.member",
            ALICE,
            json!({ "membership": "join" }),
        ),
        (
            ALICE,
            "m.room.member",
            ALICE,
            json!({ "membership": "leave" }),
        ),
    ])
    .await;
    let carol: OwnedUserId = "@carol:example.org".parse().unwrap();
    let invite = member_pdu(
        &inviter(),
        carol.as_str(),
        &room_id,
        "invite",
        std::slice::from_ref(&head),
    );

    let (status, body) = put_json(
        &app,
        &invite_path(room_id.as_str(), invite.event_id.as_str()),
        &invite_body(&invite, None),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body = {body}");

    let stub = store
        .get_oob_membership(&room_id, &carol)
        .await
        .unwrap()
        .expect("invite into a room we are no longer in is an out-of-band stub");
    assert_eq!(stub.membership, Membership::Invite);
    assert_eq!(stub.event.event_id, invite.event_id);
    assert_eq!(stub.room_version, ROOM_VERSION_ID);
    assert!(
        store
            .current_state_event(&room_id, "m.room.member", carol.as_str())
            .await
            .unwrap()
            .is_none(),
        "not applied to the stale room state"
    );
}

/// The inviter rescinding an out-of-band invite: its kick arrives as a PDU in a
/// `/send` transaction for a room we hold no state for. It is named under the
/// stub's room version and stored over the stub, not staged.
#[tokio::test]
async fn send_leave_for_oob_invited_user_replaces_the_stub() {
    let (store, _tempfile) = fresh_store().await;
    let app = router_with_store(config(), store.clone());
    let bob = inviter();
    let alice = alice();
    // A throwaway create only to source a valid room id + a syntactically-valid
    // prev event id; the room is NOT created in our store (out-of-band).
    let throwaway = EventBuilder::new(
        bob.clone(),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .build()
    .expect("build throwaway create");
    let room_id = throwaway.room_id.clone();
    let invite = member_pdu(
        &bob,
        alice.as_str(),
        &room_id,
        "invite",
        std::slice::from_ref(&throwaway.event_id),
    );
    store
        .put_oob_membership(&room_id, &alice, &invite, ROOM_VERSION_ID, None)
        .await
        .unwrap();
    let kick = member_pdu(
        &bob,
        alice.as_str(),
        &room_id,
        "leave",
        std::slice::from_ref(&invite.event_id),
    );

    let (status, body) = put_json(&app, &send_path("rescind-1"), &txn(&[&kick])).await;
    assert_eq!(status, StatusCode::OK, "body = {body}");
    assert_eq!(body["pdus"][kick.event_id.as_str()], json!({}));

    let stub = store
        .get_oob_membership(&room_id, &alice)
        .await
        .unwrap()
        .expect("the kick replaces the invite stub");
    assert_eq!(stub.membership, Membership::Leave);
    assert_eq!(stub.event.event_id, kick.event_id);
    assert_eq!(stub.event.sender, bob);
    assert!(
        !store.room_exists(&room_id).await.unwrap(),
        "nothing was staged or applied: we are still not in the room"
    );
}

/// Lands `reinvite` in `inner` right after the stub is read: the interleaving
/// a concurrent `/invite` produces against an in-flight rescission.
struct ReinviteAfterRead {
    inner: Arc<SqliteStore>,
    reinvite: neutrino_event::Event,
}

#[async_trait::async_trait]
impl OobMembershipStore for ReinviteAfterRead {
    async fn put_oob_membership(
        &self,
        room_id: &RoomId,
        user_id: &ruma::UserId,
        event: &neutrino_event::Event,
        room_version: &str,
        replaces: Option<&ruma::EventId>,
    ) -> Result<neutrino_store::OobWrite, neutrino_store::StorageError> {
        self.inner
            .put_oob_membership(room_id, user_id, event, room_version, replaces)
            .await
    }

    async fn get_oob_membership(
        &self,
        room_id: &RoomId,
        user_id: &ruma::UserId,
    ) -> Result<Option<neutrino_store::OobMembership>, neutrino_store::StorageError> {
        let held = self.inner.get_oob_membership(room_id, user_id).await?;
        self.inner
            .put_oob_membership(room_id, user_id, &self.reinvite, ROOM_VERSION_ID, None)
            .await?;
        Ok(held)
    }

    async fn remove_oob_membership(
        &self,
        room_id: &RoomId,
        user_id: &ruma::UserId,
        replaces: Option<&ruma::EventId>,
    ) -> Result<(), neutrino_store::StorageError> {
        self.inner
            .remove_oob_membership(room_id, user_id, replaces)
            .await
    }

    async fn resolved_member_event(
        &self,
        room_id: &RoomId,
        user_id: &ruma::UserId,
    ) -> Result<Option<neutrino_store::ResolvedMembership>, neutrino_store::StorageError> {
        self.inner.resolved_member_event(room_id, user_id).await
    }

    async fn resolved_memberships(
        &self,
        user_id: &ruma::UserId,
        memberships: &std::collections::BTreeSet<Membership>,
    ) -> Result<Vec<(OwnedRoomId, Membership, bool)>, neutrino_store::StorageError> {
        self.inner.resolved_memberships(user_id, memberships).await
    }
}

#[async_trait::async_trait]
impl StateStore for ReinviteAfterRead {
    async fn current_room_state(
        &self,
        room_id: &RoomId,
    ) -> Result<
        std::collections::HashMap<(String, String), neutrino_event::Event>,
        neutrino_store::StorageError,
    > {
        self.inner.current_room_state(room_id).await
    }

    async fn current_state_event(
        &self,
        room_id: &RoomId,
        event_type: &str,
        state_key: &str,
    ) -> Result<Option<neutrino_event::Event>, neutrino_store::StorageError> {
        self.inner
            .current_state_event(room_id, event_type, state_key)
            .await
    }

    async fn current_state_events_of_type(
        &self,
        room_id: &RoomId,
        event_type: &str,
    ) -> Result<
        std::collections::HashMap<String, neutrino_event::Event>,
        neutrino_store::StorageError,
    > {
        self.inner
            .current_state_events_of_type(room_id, event_type)
            .await
    }

    async fn joined_servers(
        &self,
        room_id: &RoomId,
    ) -> Result<Vec<ruma::OwnedServerName>, neutrino_store::StorageError> {
        self.inner.joined_servers(room_id).await
    }

    async fn joined_rooms(
        &self,
        user_id: &ruma::UserId,
    ) -> Result<Vec<OwnedRoomId>, neutrino_store::StorageError> {
        self.inner.joined_rooms(user_id).await
    }

    async fn invited_rooms(
        &self,
        user_id: &ruma::UserId,
    ) -> Result<Vec<OwnedRoomId>, neutrino_store::StorageError> {
        self.inner.invited_rooms(user_id).await
    }

    async fn joined_members(
        &self,
        room_id: &RoomId,
    ) -> Result<
        std::collections::HashMap<OwnedUserId, neutrino_event::Event>,
        neutrino_store::StorageError,
    > {
        self.inner.joined_members(room_id).await
    }
}

/// A rescission names the invite it supersedes. If a re-invite replaces that
/// invite while the rescission is being checked, the rescission is stale and
/// must be dropped, not written over the re-invite.
#[tokio::test]
async fn send_leave_racing_a_reinvite_does_not_clobber_it() {
    let (store, _tempfile) = fresh_store().await;
    let bob = inviter();
    let alice = alice();
    let throwaway = EventBuilder::new(
        bob.clone(),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .build()
    .expect("build throwaway create");
    let room_id = throwaway.room_id.clone();
    let invite = member_pdu(
        &bob,
        alice.as_str(),
        &room_id,
        "invite",
        std::slice::from_ref(&throwaway.event_id),
    );
    store
        .put_oob_membership(&room_id, &alice, &invite, ROOM_VERSION_ID, None)
        .await
        .unwrap();
    let kick = member_pdu(
        &bob,
        alice.as_str(),
        &room_id,
        "leave",
        std::slice::from_ref(&invite.event_id),
    );
    let reinvite = member_pdu(
        &bob,
        alice.as_str(),
        &room_id,
        "invite",
        std::slice::from_ref(&kick.event_id),
    );
    let racing = ReinviteAfterRead {
        inner: store.clone(),
        reinvite: reinvite.clone(),
    };

    let consumed = super::send::apply_oob_membership(
        &racing,
        &neutrino_event::EventPolicy::trusted_network(),
        bob.server_name(),
        "example.org",
        &room_id,
        &kick.raw,
    )
    .await
    .unwrap();
    assert_eq!(consumed, Some(kick.event_id), "dropped, not staged");

    let stub = store
        .get_oob_membership(&room_id, &alice)
        .await
        .unwrap()
        .expect("stub held");
    assert_eq!(stub.event.event_id, reinvite.event_id);
}

#[tokio::test]
async fn send_leave_for_local_user_in_a_room_we_hold_is_staged_not_diverted() {
    // A stub can outlive the server joining the room — nothing clears it when
    // another local user joins or this one accepts locally. Once we hold the
    // room the out-of-band path must stand down: the PDU belongs in the room
    // DAG. Diverting it would ack the kick to the sender while the room never
    // saw it.
    let (app, store, room_id, create_id, _tempfile) = seed_room(&[]).await;
    let alice = alice();
    let bob = inviter();
    // The stub is written while we are not in the room, then another local
    // user joins.
    let invite = member_pdu(
        &bob,
        alice.as_str(),
        &room_id,
        "invite",
        std::slice::from_ref(&create_id),
    );
    store
        .put_oob_membership(&room_id, &alice, &invite, ROOM_VERSION_ID, None)
        .await
        .unwrap();
    let carol: OwnedUserId = "@carol:example.org".parse().unwrap();
    let join = member_pdu(
        &carol,
        carol.as_str(),
        &room_id,
        "join",
        std::slice::from_ref(&create_id),
    );
    store.persist_event(&join, &[]).await.unwrap();
    let kick = member_pdu(
        &bob,
        alice.as_str(),
        &room_id,
        "leave",
        std::slice::from_ref(&invite.event_id),
    );

    let (status, body) = put_json(&app, &send_path("in-room-kick"), &txn(&[&kick])).await;
    assert_eq!(status, StatusCode::OK, "body = {body}");

    // It went to the room DAG, not the stub table: the stub is untouched.
    let stub = store
        .get_oob_membership(&room_id, &alice)
        .await
        .unwrap()
        .expect("the stale stub is left alone");
    assert_eq!(
        stub.event.event_id, invite.event_id,
        "the out-of-band path must not consume a PDU for a room we hold"
    );

    // And the PDU reached the room: either still staged, or already drained
    // into `events` by the worker.
    let staged = store.staged_for_room(&room_id).await.unwrap();
    let reached = staged.iter().any(|r| r.event_id == kick.event_id)
        || store
            .get_events(&[kick.event_id.as_ref()])
            .await
            .unwrap()
            .iter()
            .any(|e| e.event_id == kick.event_id);
    assert!(reached, "the kick must be staged for the room worker");
}

#[tokio::test]
async fn send_leave_for_a_room_we_hold_but_are_not_in_stays_out_of_band() {
    // We keep the `rooms` row after leaving, so "do we hold a row" is not the
    // same question as "are we in the room". `/invite` stubs a membership on
    // `!server_in_room`, and the rescission path must use that same predicate:
    // gating on the row instead diverts the rescission into a room DAG that
    // cannot apply it (its prev_state names the stub, and the peer refuses us
    // `/get_missing_events` for a room we are not in), leaving the phantom
    // invite in place.
    let (store, _tempfile) = fresh_store().await;
    let app = router_with_store(config(), store.clone());
    let bob = inviter();
    let alice = alice();
    // A room we hold state for but have no joined local member in.
    let create = EventBuilder::new(
        bob.clone(),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .build()
    .expect("build create");
    let room_id = create.room_id.clone();
    store.create_room(&create, &[]).await.expect("create_room");
    assert!(store.room_exists(&room_id).await.unwrap());
    assert!(
        !neutrino_engine::reconcile::server_in_room(
            &*store,
            &room_id,
            ruma::server_name!("example.org")
        )
        .await
        .unwrap(),
        "precondition: we hold the row but are not in the room"
    );

    let invite = member_pdu(
        &bob,
        alice.as_str(),
        &room_id,
        "invite",
        std::slice::from_ref(&create.event_id),
    );
    store
        .put_oob_membership(&room_id, &alice, &invite, ROOM_VERSION_ID, None)
        .await
        .unwrap();
    let kick = member_pdu(
        &bob,
        alice.as_str(),
        &room_id,
        "leave",
        std::slice::from_ref(&invite.event_id),
    );

    let (status, body) = put_json(&app, &send_path("rescind-held-room"), &txn(&[&kick])).await;
    assert_eq!(status, StatusCode::OK, "body = {body}");

    let stub = store
        .get_oob_membership(&room_id, &alice)
        .await
        .unwrap()
        .expect("the stub is still the place this membership lives");
    assert_eq!(
        stub.membership,
        Membership::Leave,
        "the rescission must be applied to the stub, not diverted into the room DAG"
    );
    assert_eq!(stub.event.event_id, kick.event_id);
}

#[tokio::test]
async fn send_leave_for_oob_invited_user_not_naming_the_invite_is_ignored() {
    // INV02-Inbound: a rescission whose `prev_state_events` do not name the
    // invite it supersedes is dropped — the stub stays an invite, nothing is
    // staged. The reference is the only tie to the stub (no auth events can be
    // computed out of band); without the check a stale rescission could be
    // replayed against a newer invite.
    let (store, _tempfile) = fresh_store().await;
    let app = router_with_store(config(), store.clone());
    let bob = inviter();
    let alice = alice();
    let throwaway = EventBuilder::new(
        bob.clone(),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .build()
    .expect("build throwaway create");
    let room_id = throwaway.room_id.clone();
    let invite = member_pdu(
        &bob,
        alice.as_str(),
        &room_id,
        "invite",
        std::slice::from_ref(&throwaway.event_id),
    );
    store
        .put_oob_membership(&room_id, &alice, &invite, ROOM_VERSION_ID, None)
        .await
        .unwrap();
    // Names some other state event (here the create), not the invite.
    let stale_kick = member_pdu(
        &bob,
        alice.as_str(),
        &room_id,
        "leave",
        std::slice::from_ref(&throwaway.event_id),
    );

    let (status, body) = put_json(&app, &send_path("rescind-stale"), &txn(&[&stale_kick])).await;
    assert_eq!(status, StatusCode::OK, "body = {body}");
    assert_eq!(body["pdus"][stale_kick.event_id.as_str()], json!({}));

    let stub = store
        .get_oob_membership(&room_id, &alice)
        .await
        .unwrap()
        .expect("the stub survives");
    assert_eq!(stub.membership, Membership::Invite);
    assert_eq!(stub.event.event_id, invite.event_id);
    assert!(
        store.staged_for_room(&room_id).await.unwrap().is_empty(),
        "an ignored rescission is consumed, not staged"
    );
    assert!(!store.room_exists(&room_id).await.unwrap());
}

#[tokio::test]
async fn send_oob_membership_other_than_inviter_rescinding_is_ignored() {
    // As synapse: out of band we cannot auth a kick or ban, so only the
    // inviter's own leave replaces the invite stub. A ban from the inviter and
    // a leave from another user on the same server are both dropped.
    let (store, _tempfile) = fresh_store().await;
    let app = router_with_store(config(), store.clone());
    let bob = inviter();
    let mallory: OwnedUserId = "@mallory:remote.example.org".parse().unwrap();
    let alice = alice();
    let throwaway = EventBuilder::new(
        bob.clone(),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .build()
    .expect("build throwaway create");
    let room_id = throwaway.room_id.clone();
    let invite = member_pdu(
        &bob,
        alice.as_str(),
        &room_id,
        "invite",
        std::slice::from_ref(&throwaway.event_id),
    );
    store
        .put_oob_membership(&room_id, &alice, &invite, ROOM_VERSION_ID, None)
        .await
        .unwrap();
    let prevs = std::slice::from_ref(&invite.event_id);
    let ban = member_pdu(&bob, alice.as_str(), &room_id, "ban", prevs);
    let kick = member_pdu(&mallory, alice.as_str(), &room_id, "leave", prevs);

    let (status, body) = put_json(&app, &send_path("not-inviter"), &txn(&[&ban, &kick])).await;
    assert_eq!(status, StatusCode::OK, "body = {body}");

    let stub = store
        .get_oob_membership(&room_id, &alice)
        .await
        .unwrap()
        .expect("the stub survives");
    assert_eq!(stub.event.event_id, invite.event_id);
    assert!(store.staged_for_room(&room_id).await.unwrap().is_empty());
}

#[tokio::test]
async fn outbound_reject_invite_unreachable_server_still_removes_stub() {
    // The inviting server is dead; local rejection must proceed regardless.
    let dead = crate::test_support::dead_peer().await;
    let (a_store, _a_temp) = fresh_store().await;
    let a_router = router_with_store(config(), a_store.clone());
    let alice = alice();

    let dead_bob: OwnedUserId = format!("@bob:{dead}").parse().unwrap();
    let create = EventBuilder::new(
        dead_bob.clone(),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .build()
    .expect("build create");
    let room_id = create.room_id.clone();
    let invite = member_pdu(
        &dead_bob,
        alice.as_str(),
        &room_id,
        "invite",
        std::slice::from_ref(&create.event_id),
    );
    a_store
        .put_oob_membership(
            &room_id,
            &alice,
            &invite,
            neutrino_event::ROOM_VERSION_ID,
            None,
        )
        .await
        .unwrap();

    let (status, body) = post_json(
        &a_router,
        &format!("/_matrix/client/v3/rooms/{room_id}/leave"),
        &json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    assert!(
        a_store
            .get_oob_membership(&room_id, &alice)
            .await
            .unwrap()
            .is_none(),
        "stub must be removed even when the inviting server is unreachable"
    );
}

#[tokio::test]
async fn csapi_leave_of_a_joined_room_ignores_a_stale_oob_stub() {
    // A stub written *before* the user joined is stale, and a later in-room
    // join supersedes it: `/leave` must emit a real leave rather than
    // short-circuit on the stub, which would make the endpoint a permanent
    // no-op for that room. Ordering is what makes the stub stale — see
    // `ResolvedMembership`; the stub is planted first for exactly that reason.
    let (store, _tempfile) = fresh_store().await;
    let alice = alice();
    let bob = inviter();
    let create = EventBuilder::new(
        alice.clone(),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .build()
    .expect("build create");
    let room_id = create.room_id.clone();

    let stale = member_pdu(
        &bob,
        alice.as_str(),
        &room_id,
        "leave",
        std::slice::from_ref(&create.event_id),
    );
    store
        .put_oob_membership(&room_id, &alice, &stale, ROOM_VERSION_ID, None)
        .await
        .unwrap();

    let join = EventBuilder::new(
        alice.clone(),
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .state_key(alice.as_str().to_owned())
    .content(json!({ "membership": "join" }))
    .prev_events(vec![create.event_id.clone()])
    .prev_state_events(vec![create.event_id.clone()])
    .build()
    .expect("build join");
    store
        .create_room(&create, &[join])
        .await
        .expect("create_room");
    let app = router_with_store(config(), store.clone());
    assert_eq!(
        current_membership_str(&store, &room_id, &alice)
            .await
            .as_deref(),
        Some("join"),
        "precondition: alice is joined in-room"
    );

    let (status, body) = post_json(
        &app,
        &format!("/_matrix/client/v3/rooms/{room_id}/leave"),
        &json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    assert_eq!(
        current_membership_str(&store, &room_id, &alice)
            .await
            .as_deref(),
        Some("leave"),
        "the leave must actually be emitted, not swallowed by the stale stub"
    );
}

#[tokio::test]
async fn csapi_leave_declines_oob_reinvite_to_a_room_we_left() {
    // After the last local member leaves, `server_in_room` goes false but the
    // `rooms` row and the stale in-room `leave` member event both remain, so a
    // fresh invite is stored out of band. `/leave` must still reach the decline
    // handshake: gating the out-of-band branch on the user's *in-room
    // membership* instead sees the stale `leave` and returns a lying 200,
    // stranding the invite forever (nothing clears a stub).
    let dead = crate::test_support::dead_peer().await;
    let (app, store, room_id, alice, join_id, _tempfile) = seed_joined_room().await;

    // Alice leaves in-room: current_state now holds her `leave`.
    let (status, body) = post_json(
        &app,
        &format!("/_matrix/client/v3/rooms/{room_id}/leave"),
        &json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    assert_eq!(
        current_membership_str(&store, &room_id, &alice)
            .await
            .as_deref(),
        Some("leave"),
        "precondition: a stale in-room leave survives"
    );
    assert!(
        store.room_exists(&room_id).await.unwrap(),
        "precondition: the rooms row survives the leave"
    );

    // A fresh out-of-band invite for the room we just left.
    let dead_bob: OwnedUserId = format!("@bob:{dead}").parse().unwrap();
    let invite = member_pdu(
        &dead_bob,
        alice.as_str(),
        &room_id,
        "invite",
        std::slice::from_ref(&join_id),
    );
    store
        .put_oob_membership(&room_id, &alice, &invite, ROOM_VERSION_ID, None)
        .await
        .unwrap();

    let (status, body) = post_json(
        &app,
        &format!("/_matrix/client/v3/rooms/{room_id}/leave"),
        &json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    assert!(
        store
            .get_oob_membership(&room_id, &alice)
            .await
            .unwrap()
            .is_none(),
        "the decline must run: the stub is gone (inviting server unreachable)"
    );
}

#[tokio::test]
async fn reject_then_reinvite_resurrects_stub() {
    // Inbound invite → stub; reject (inviting server dead) → stub gone; a fresh
    // inbound invite resurrects it. The declined-then-reinvited round trip.
    let dead = crate::test_support::dead_peer().await;
    let (a_store, _a_temp) = fresh_store().await;
    let a_router = router_with_store(config(), a_store.clone());
    let alice = alice();

    let dead_bob: OwnedUserId = format!("@bob:{dead}").parse().unwrap();
    let create = EventBuilder::new(
        dead_bob.clone(),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .build()
    .expect("build create");
    let room_id = create.room_id.clone();
    let invite = member_pdu(
        &dead_bob,
        alice.as_str(),
        &room_id,
        "invite",
        std::slice::from_ref(&create.event_id),
    );
    let invite_id = invite.event_id.clone();
    let path = invite_path(room_id.as_str(), invite_id.as_str());
    // The invite's sender lives on `dead`; the inbound X-Matrix origin must own
    // it (the OOB-branch origin-ownership check), so advertise that server explicitly rather than
    // relying on `drive`'s default injected origin.
    let auth = xm(dead.as_str());

    let (s, _b) = fed_req(
        &a_router,
        "PUT",
        &path,
        Some(&invite_body(&invite, None)),
        Some(&auth),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert!(
        a_store
            .get_oob_membership(&room_id, &alice)
            .await
            .unwrap()
            .is_some()
    );

    let (s, _b) = post_json(
        &a_router,
        &format!("/_matrix/client/v3/rooms/{room_id}/leave"),
        &json!({}),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert!(
        a_store
            .get_oob_membership(&room_id, &alice)
            .await
            .unwrap()
            .is_none()
    );

    // Re-invite resurrects the declined stub.
    let (s, _b) = fed_req(
        &a_router,
        "PUT",
        &path,
        Some(&invite_body(&invite, None)),
        Some(&auth),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert!(
        a_store
            .get_oob_membership(&room_id, &alice)
            .await
            .unwrap()
            .is_some(),
        "a re-invite after a decline must resurrect the stub"
    );
}

// === X-Matrix auth gate: per-endpoint coverage ==========================
//
// `drive` auto-injects a valid header on positive paths, so these build their
// requests directly (via `oneshot_json`) to exercise the missing-header (401)
// and wrong-origin (403) branches on EVERY federation endpoint — not just
// get_missing_events.

/// An `X-Matrix` Authorization header value advertising `origin`. `destination`
/// is a fixed placeholder (the handlers don't enforce it).
fn xm(origin: &str) -> String {
    format!(r#"X-Matrix origin="{origin}",destination="example.org""#)
}

/// Drive a federation request with an explicit `auth` header (or none), bypassing
/// `drive`'s default injection. `body`, when present, is sent as JSON.
async fn fed_req(
    app: &axum::Router,
    method: &str,
    path: &str,
    body: Option<&Value>,
    auth: Option<&str>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(path);
    if let Some(a) = auth {
        builder = builder.header("authorization", a);
    }
    let req = match body {
        Some(b) => builder
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(b).unwrap()))
            .unwrap(),
        None => builder.body(Body::empty()).unwrap(),
    };
    oneshot_json(app, req).await
}

#[tokio::test]
async fn federation_endpoints_require_x_matrix_header() {
    // Missing header → 401 M_UNAUTHORIZED on every inbound federation endpoint.
    // (get_missing_events is covered by get_missing_events_rejects_bad_x_matrix_header.)
    // Auth runs before apply on each, so structurally-valid but unauthenticated
    // requests are rejected — proving each handler actually calls authenticated_origin.
    let (router, _store, room_id, head, _tempfile) = seed_public_room().await;
    let join = remote_join(&room_id, &head, ZARA);
    let leave = remote_leave(&room_id, &head, ZARA);
    let zara: OwnedUserId = ZARA.parse().unwrap();
    let carol = "@carol:example.org";
    let invite = member_pdu(
        &zara,
        carol,
        &room_id,
        "invite",
        std::slice::from_ref(&head),
    );

    let cases: Vec<(&str, String, Option<Value>)> = vec![
        (
            "PUT",
            send_path("ae-missing"),
            Some(json!({ "origin": TEST_PEER, "origin_server_ts": 1u64, "pdus": [] })),
        ),
        ("GET", make_join_path(&room_id, ZARA), None),
        ("GET", make_leave_path(&room_id, ZARA), None),
        (
            "PUT",
            send_join_path(&room_id, &join.event_id),
            Some(serde_json::from_str(join.raw.get()).unwrap()),
        ),
        (
            "PUT",
            send_leave_path(&room_id, &leave.event_id),
            Some(serde_json::from_str(leave.raw.get()).unwrap()),
        ),
        (
            "PUT",
            invite_path(room_id.as_str(), invite.event_id.as_str()),
            Some(invite_body(&invite, None)),
        ),
        (
            "GET",
            backfill_path(room_id.as_str(), &[head.as_str()], Some(10)),
            None,
        ),
    ];
    for (method, path, body) in &cases {
        let (status, b) = fed_req(&router, method, path, body.as_ref(), None).await;
        assert_eq!(
            status,
            StatusCode::UNAUTHORIZED,
            "{method} {path} without header should be 401: {b}"
        );
        assert_eq!(
            b.get("errcode").and_then(Value::as_str),
            Some("M_UNAUTHORIZED"),
            "{method} {path}: {b}"
        );
    }
}

#[tokio::test]
async fn membership_handshake_rejects_wrong_origin() {
    // make_join/make_leave: the origin must own the user. send_join/send_leave:
    // the origin must own the event sender. A valid-but-foreign origin (not self,
    // != the user/sender server) → 403 M_FORBIDDEN. Pins the negative branch the
    // positive ZARA tests don't reach.
    let (router, _store, room_id, head, _tempfile) = seed_public_room().await;
    let join = remote_join(&room_id, &head, ZARA);
    let leave = remote_leave(&room_id, &head, ZARA);
    let foreign = xm("other.example"); // authenticated, but != ZARA's server

    let cases: Vec<(&str, String, Option<Value>)> = vec![
        ("GET", make_join_path(&room_id, ZARA), None),
        ("GET", make_leave_path(&room_id, ZARA), None),
        (
            "PUT",
            send_join_path(&room_id, &join.event_id),
            Some(serde_json::from_str(join.raw.get()).unwrap()),
        ),
        (
            "PUT",
            send_leave_path(&room_id, &leave.event_id),
            Some(serde_json::from_str(leave.raw.get()).unwrap()),
        ),
    ];
    for (method, path, body) in &cases {
        let (status, b) = fed_req(&router, method, path, body.as_ref(), Some(&foreign)).await;
        assert_eq!(
            status,
            StatusCode::FORBIDDEN,
            "{method} {path} with foreign origin should be 403: {b}"
        );
        assert_eq!(
            b.get("errcode").and_then(Value::as_str),
            Some("M_FORBIDDEN"),
            "{method} {path}: {b}"
        );
    }
}

#[tokio::test]
async fn invite_oob_rejects_forged_sender() {
    // An out-of-band invite (room we don't host) must have the
    // authenticated origin own the inviter, or an authenticated peer could plant a
    // stub with a forged sender that sync surfaces verbatim. The injected origin
    // is TEST_PEER (remote.example.org); the invite's sender is on bank.example.
    let (store, _tempfile) = fresh_store().await;
    let router = router_with_store(config(), store.clone());
    let forger: OwnedUserId = "@boss:bank.example".parse().unwrap();
    let invited = alice(); // local

    // Throwaway create → a valid room id we never register (out-of-band).
    let create = EventBuilder::new(
        forger.clone(),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .build()
    .expect("build create");
    let room_id = create.room_id.clone();
    let invite = member_pdu(
        &forger,
        invited.as_str(),
        &room_id,
        "invite",
        std::slice::from_ref(&create.event_id),
    );

    // `put_json` → `drive` injects origin=remote.example.org, which does NOT own
    // @boss:bank.example.
    let (status, body) = put_json(
        &router,
        &invite_path(room_id.as_str(), invite.event_id.as_str()),
        &invite_body(&invite, None),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::FORBIDDEN,
        "forged-sender OOB invite: {body}"
    );
    assert_eq!(
        body.get("errcode").and_then(Value::as_str),
        Some("M_FORBIDDEN")
    );
    // Nothing stored.
    assert!(
        store
            .get_oob_membership(&room_id, &invited)
            .await
            .unwrap()
            .is_none(),
        "a forged-sender invite must not be stored"
    );

    // Positive control: when the origin DOES own the sender, the stub is stored.
    let honest = xm("bank.example");
    let (status, _) = fed_req(
        &router,
        "PUT",
        &invite_path(room_id.as_str(), invite.event_id.as_str()),
        Some(&invite_body(&invite, None)),
        Some(&honest),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "honest-origin OOB invite must be accepted"
    );
    assert!(
        store
            .get_oob_membership(&room_id, &invited)
            .await
            .unwrap()
            .is_some(),
        "honest OOB invite stub must be stored"
    );
}

/// The low-bandwidth key table must code the MSC4242 request flag under the
/// same literal as `STATE_DAG_KEY`, or the flag goes over CoAP as a string
/// key. Flip both together when the MSC stabilises.
#[test]
fn state_dag_key_is_lb_coded() {
    let json =
        serde_json::to_vec(&serde_json::json!({ super::get_missing_events::STATE_DAG_KEY: true }))
            .unwrap();
    // CBOR: map(1), uint 139, true.
    assert_eq!(
        neutrino_lb::codec::json_to_cbor(&json).unwrap(),
        [0xA1, 0x18, 0x8B, 0xF5]
    );
}

// --- history visibility --------------------------------------------------

/// The `content.body` of each event in `events`, in order.
fn bodies(events: &Value) -> Vec<String> {
    events
        .as_array()
        .expect("event array")
        .iter()
        .filter_map(|e| e.pointer("/content/body").and_then(Value::as_str))
        .map(str::to_owned)
        .collect()
}

/// A public room in which zara (on [`TEST_PEER`]) joins after alice says
/// `before` and before she says `after`.
struct HistoryRoom {
    app: axum::Router,
    room_id: OwnedRoomId,
    zara_join: OwnedEventId,
    before: OwnedEventId,
    after: OwnedEventId,
    _tempfile: TempDir,
}

async fn seed_room_with_history(visibility: &str) -> HistoryRoom {
    let (router, store, room_id, zara_join, tempfile) = seed_room(&[
        (
            ALICE,
            "m.room.member",
            ALICE,
            json!({ "membership": "join" }),
        ),
        (
            ALICE,
            "m.room.join_rules",
            "",
            json!({ "join_rule": "public" }),
        ),
        (
            ALICE,
            "m.room.history_visibility",
            "",
            json!({ "history_visibility": visibility }),
        ),
        (ZARA, "m.room.member", ZARA, json!({ "membership": "join" })),
    ])
    .await;
    let visibility_id = store
        .current_state_event(&room_id, "m.room.history_visibility", "")
        .await
        .expect("read")
        .expect("history_visibility")
        .event_id;
    let before = message_on(
        &alice(),
        &room_id,
        &visibility_id,
        "before",
        1_700_000_001_000,
    );
    let after = EventBuilder::new(
        alice(),
        "m.room.message".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .content(json!({ "msgtype": "m.text", "body": "after" }))
    .prev_events(vec![zara_join.clone(), before.event_id.clone()])
    .prev_state_events(vec![zara_join.clone()])
    .origin_server_ts(1_700_000_002_000)
    .build()
    .expect("build after");
    store
        .persist_event(&before, &[])
        .await
        .expect("persist before");
    store
        .persist_event(&after, &[])
        .await
        .expect("persist after");
    HistoryRoom {
        app: router,
        room_id,
        zara_join,
        before: before.event_id,
        after: after.event_id,
        _tempfile: tempfile,
    }
}

/// The `m.room.message` events of `events`.
fn messages(events: &Value) -> Vec<&Value> {
    events
        .as_array()
        .expect("event array")
        .iter()
        .filter(|e| e["type"] == "m.room.message")
        .collect()
}

#[tokio::test]
async fn backfill_omits_history_hidden_from_the_requester() {
    for (visibility, want) in [
        ("joined", vec!["after"]),
        ("shared", vec!["after", "before"]),
    ] {
        let room = seed_room_with_history(visibility).await;

        let (status, body) = get(
            &room.app,
            &backfill_path(room.room_id.as_str(), &[room.after.as_str()], Some(50)),
        )
        .await;

        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(bodies(&body["pdus"]), want, "{visibility}");
        assert_eq!(
            messages(&body["pdus"]).len(),
            want.len(),
            "{visibility}: {body}"
        );
    }
}

#[tokio::test]
async fn get_missing_events_timeline_omits_hidden_history_but_state_walk_does_not() {
    let room = seed_room_with_history("joined").await;

    let (status, body) = post_json(
        &room.app,
        &fed_path(room.room_id.as_str()),
        &json!({ "earliest_events": [], "latest_events": [room.after], "limit": 50 }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(bodies(&body["events"]).is_empty(), "{body}");
    // Events before the history_visibility event fall under the `shared`
    // default; the event setting `joined`, before zara's join, does not.
    let types: Vec<&str> = body["events"]
        .as_array()
        .expect("events")
        .iter()
        .filter_map(|e| e["type"].as_str())
        .collect();
    assert_eq!(
        types,
        vec![
            "m.room.create",
            "m.room.member",
            "m.room.join_rules",
            "m.room.member"
        ],
        "{body}"
    );

    let (status, body) = post_json(
        &room.app,
        &fed_path(room.room_id.as_str()),
        &json!({
            "earliest_events": [],
            "latest_events": [room.zara_join],
            "limit": 50,
            crate::federation::get_missing_events::STATE_DAG_KEY: true,
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(
        body["events"]
            .as_array()
            .expect("events")
            .iter()
            .any(|e| e["type"] == "m.room.history_visibility"),
        "the state DAG is served whole: {body}"
    );
}

/// The caller names the `latest_events` it is served, so a hidden event it
/// names is omitted like any other, in either walk.
#[tokio::test]
async fn get_missing_events_omits_hidden_latest_events() {
    for state_dag in [false, true] {
        let room = seed_room_with_history("joined").await;

        let (status, body) = post_json(
            &room.app,
            &fed_path(room.room_id.as_str()),
            &json!({
                "earliest_events": [],
                "latest_events": [room.before],
                "include_latest_events": true,
                "limit": 50,
                crate::federation::get_missing_events::STATE_DAG_KEY: state_dag,
            }),
        )
        .await;

        assert_eq!(status, StatusCode::OK, "{body}");
        assert!(messages(&body["events"]).is_empty(), "{state_dag}: {body}");
    }
}

#[tokio::test]
async fn send_join_timeline_omits_history_hidden_from_the_joiner() {
    for (visibility, want) in [("joined", Vec::<&str>::new()), ("shared", vec!["before"])] {
        let (router, store, room_id, head, _tempfile) = seed_room(&[
            (
                ALICE,
                "m.room.member",
                ALICE,
                json!({ "membership": "join" }),
            ),
            (
                ALICE,
                "m.room.join_rules",
                "",
                json!({ "join_rule": "public" }),
            ),
            (
                ALICE,
                "m.room.history_visibility",
                "",
                json!({ "history_visibility": visibility }),
            ),
        ])
        .await;
        let before = message_on(&alice(), &room_id, &head, "before", 1_700_000_001_000);
        store
            .persist_event(&before, &[])
            .await
            .expect("persist before");
        let join = EventBuilder::new(
            ZARA.parse().expect("user"),
            "m.room.member".to_owned(),
            neutrino_event::base_version().clone(),
        )
        .room_id(room_id.clone())
        .state_key(ZARA.to_owned())
        .content(json!({ "membership": "join" }))
        .prev_events(vec![before.event_id.clone()])
        .prev_state_events(vec![head.clone()])
        .build()
        .expect("build zara join");

        let (status, body) = put_event(
            &router,
            &send_join_path(&room_id, &join.event_id),
            join.raw.get(),
        )
        .await;

        assert_eq!(status, StatusCode::OK, "{body:?}");
        assert_eq!(bodies(&body["timeline"]), want, "{visibility}");
        assert_eq!(
            messages(&body["timeline"]).len(),
            want.len(),
            "{visibility}: {body}"
        );
    }
}

// --- knock ---------------------------------------------------------------

fn make_knock_path(room_id: &RoomId, user: &str) -> String {
    format!("/_matrix/federation/v1/make_knock/{room_id}/{user}?ver={ROOM_VERSION_ID}")
}

fn send_knock_path(room_id: &RoomId, event_id: &OwnedEventId) -> String {
    format!("/_matrix/federation/v1/send_knock/{room_id}/{event_id}")
}

/// A room alice is joined to with the given join rule.
async fn seed_room_with_join_rule(
    join_rule: &str,
) -> (
    axum::Router,
    Arc<SqliteStore>,
    OwnedRoomId,
    OwnedEventId,
    TempDir,
) {
    seed_room(&[
        (
            ALICE,
            "m.room.member",
            ALICE,
            json!({ "membership": "join" }),
        ),
        (
            ALICE,
            "m.room.join_rules",
            "",
            json!({ "join_rule": join_rule }),
        ),
    ])
    .await
}

/// A completed remote `m.room.member`/`knock` referencing `head`.
fn remote_knock(room_id: &RoomId, head: &OwnedEventId, user: &str) -> neutrino_event::Event {
    let user: OwnedUserId = user.parse().expect("user");
    EventBuilder::new(
        user.clone(),
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.to_owned())
    .state_key(user.to_string())
    .content(json!({ "membership": "knock", "reason": "let me in" }))
    .prev_events(vec![head.clone()])
    .prev_state_events(vec![head.clone()])
    .build()
    .expect("build remote knock")
}

#[tokio::test]
async fn make_knock_returns_knock_template() {
    let (router, _store, room_id, head, _tempfile) = seed_room_with_join_rule("knock").await;
    let (status, body) = get(&router, &make_knock_path(&room_id, ZARA)).await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    assert_eq!(body["room_version"], ROOM_VERSION_ID);
    let event = &body["event"];
    assert_eq!(event["type"], "m.room.member");
    assert_eq!(event["content"]["membership"], "knock");
    assert_eq!(event["sender"], ZARA);
    assert_eq!(event["state_key"], ZARA);
    assert_eq!(event["prev_state_events"], json!([head.as_str()]));
}

#[tokio::test]
async fn make_knock_on_room_without_knock_join_rule_returns_403() {
    for join_rule in ["invite", "public"] {
        let (router, _store, room_id, _head, _tempfile) = seed_room_with_join_rule(join_rule).await;
        let (status, body) = get(&router, &make_knock_path(&room_id, ZARA)).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{join_rule}: {body:?}");
        assert_eq!(body["errcode"], "M_FORBIDDEN");
    }
}

#[tokio::test]
async fn make_knock_banned_user_returns_403() {
    let (router, _store, room_id, _head, _tempfile) = seed_room(&[
        (
            ALICE,
            "m.room.member",
            ALICE,
            json!({ "membership": "join" }),
        ),
        (
            ALICE,
            "m.room.join_rules",
            "",
            json!({ "join_rule": "knock" }),
        ),
        (ALICE, "m.room.member", ZARA, json!({ "membership": "ban" })),
    ])
    .await;
    let (status, body) = get(&router, &make_knock_path(&room_id, ZARA)).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body:?}");
}

#[tokio::test]
async fn make_knock_incompatible_version_returns_400() {
    let (router, _store, room_id, _head, _tempfile) = seed_room_with_join_rule("knock").await;
    let path = format!("/_matrix/federation/v1/make_knock/{room_id}/{ZARA}?ver=7");
    let (status, body) = get(&router, &path).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body:?}");
    assert_eq!(body["errcode"], "M_INCOMPATIBLE_ROOM_VERSION");
}

#[tokio::test]
async fn make_knock_for_another_servers_user_returns_403() {
    let (router, _store, room_id, _head, _tempfile) = seed_room_with_join_rule("knock").await;
    // `drive` authenticates as remote.example.org; yan is on other.example.
    let (status, body) = get(&router, &make_knock_path(&room_id, YAN)).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body:?}");
}

/// Synapse `test_knocking.py::test_room_state_returned_when_knocking`: the
/// knock is applied and `knock_room_state` is stripped room state.
#[tokio::test]
async fn send_knock_applies_knock_and_returns_stripped_state() {
    let (router, store, room_id, head, _tempfile) = seed_room_with_join_rule("knock").await;
    let knock = remote_knock(&room_id, &head, ZARA);
    let (status, body) = put_event(
        &router,
        &send_knock_path(&room_id, &knock.event_id),
        knock.raw.get(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");

    let member = store
        .current_state_event(&room_id, "m.room.member", ZARA)
        .await
        .unwrap()
        .expect("zara member row");
    assert_eq!(member.event_id, knock.event_id);

    let state = body["knock_room_state"]
        .as_array()
        .expect("knock_room_state array");
    let types: Vec<&str> = state.iter().filter_map(|e| e["type"].as_str()).collect();
    assert!(types.contains(&"m.room.create"), "{types:?}");
    assert!(types.contains(&"m.room.join_rules"), "{types:?}");
    assert!(
        !state.iter().any(|e| e["type"] == "m.room.member"),
        "no member events, the knocker's own included: {state:?}"
    );
    for e in state {
        assert!(e.get("origin_server_ts").is_none(), "not stripped: {e}");
        assert!(e.get("event_id").is_none(), "not stripped: {e}");
    }
}

#[tokio::test]
async fn send_knock_non_knock_membership_returns_400() {
    let (router, _store, room_id, head, _tempfile) = seed_room_with_join_rule("knock").await;
    let join = remote_join(&room_id, &head, ZARA);
    let (status, body) = put_event(
        &router,
        &send_knock_path(&room_id, &join.event_id),
        join.raw.get(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body:?}");
}

#[tokio::test]
async fn send_knock_on_room_without_knock_join_rule_returns_403() {
    let (router, store, room_id, head, _tempfile) = seed_room_with_join_rule("invite").await;
    let knock = remote_knock(&room_id, &head, ZARA);
    let (status, body) = put_event(
        &router,
        &send_knock_path(&room_id, &knock.event_id),
        knock.raw.get(),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body:?}");
    assert!(
        store
            .current_state_event(&room_id, "m.room.member", ZARA)
            .await
            .unwrap()
            .is_none(),
        "a refused knock is not persisted"
    );
}

/// Accepting a knock is an invite; the invited knocker may then join a room
/// whose join rule is still `knock` (auth rule 5.3.4).
#[tokio::test]
async fn make_join_knock_room_invited_user_is_allowed() {
    let (router, _store, room_id, _head, _tempfile) = seed_room(&[
        (
            ALICE,
            "m.room.member",
            ALICE,
            json!({ "membership": "join" }),
        ),
        (
            ALICE,
            "m.room.join_rules",
            "",
            json!({ "join_rule": "knock" }),
        ),
        (
            ALICE,
            "m.room.member",
            ZARA,
            json!({ "membership": "invite" }),
        ),
    ])
    .await;
    let (status, body) = get(&router, &make_join_path(&room_id, ZARA)).await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
}

#[tokio::test]
async fn make_join_knock_room_uninvited_user_returns_403() {
    let (router, _store, room_id, _head, _tempfile) = seed_room_with_join_rule("knock").await;
    let (status, body) = get(&router, &make_join_path(&room_id, ZARA)).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body:?}");
}

/// A resident B, listening on TCP, hosting a room bob created with join rule
/// `knock` and a name. Returns B's server name, store and the room id.
async fn serve_knockable_resident() -> (String, Arc<SqliteStore>, OwnedRoomId, TempDir) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let name = format!("127.0.0.1:{}", listener.local_addr().unwrap().port());
    let bob: OwnedUserId = format!("@bob:{name}").parse().unwrap();
    let (store, tempfile) = fresh_store().await;
    let version = neutrino_event::base_version();
    let create = EventBuilder::new(bob.clone(), "m.room.create".to_owned(), version.clone())
        .state_key(String::new())
        .content(json!({ "room_version": ROOM_VERSION_ID }))
        .build()
        .expect("build create");
    let room_id = create.room_id.clone();
    let mut head = create.event_id.clone();
    let mut events = Vec::new();
    for (ty, state_key, content) in [
        (
            "m.room.member",
            bob.as_str(),
            json!({ "membership": "join" }),
        ),
        ("m.room.join_rules", "", json!({ "join_rule": "knock" })),
        ("m.room.name", "", json!({ "name": "Knock Knock" })),
    ] {
        let ev = EventBuilder::new(bob.clone(), ty.to_owned(), version.clone())
            .room_id(room_id.clone())
            .state_key(state_key.to_owned())
            .content(content)
            .prev_events(vec![head.clone()])
            .prev_state_events(vec![head.clone()])
            .build()
            .expect("build state");
        head = ev.event_id.clone();
        events.push(ev);
    }
    store
        .create_room(&create, &events)
        .await
        .expect("create_room on B");
    let router = router_with_store(config_for(&name, "bob"), store.clone());
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    (name, store, room_id, tempfile)
}

/// The knocking server's side: `/knock` runs make_knock → send_knock against
/// the `via` resident, the resident records the knock with its reason, and
/// legacy sync shows the room under `rooms.knock` from `knock_room_state`.
/// `/leave` then rescinds it through the room creator's server.
#[tokio::test]
async fn outbound_knock_federates_and_renders_knock_state_then_rescinds() {
    let alice = alice();
    let (b_name, b_store, room_id, _b_tempfile) = serve_knockable_resident().await;
    let (a_store, _a_temp) = fresh_store().await;
    let a_router = router_with_store(config(), a_store.clone());

    let (status, body) = post_json(
        &a_router,
        &format!("/_matrix/client/v3/knock/{room_id}?via={b_name}"),
        &json!({ "reason": "let me in" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    assert_eq!(body["room_id"], room_id.as_str());

    let member = b_store
        .current_state_event(&room_id, "m.room.member", alice.as_str())
        .await
        .unwrap()
        .expect("alice member on B");
    let content: Value = serde_json::from_str(member.content.get()).unwrap();
    assert_eq!(content["membership"], "knock");
    assert_eq!(content["reason"], "let me in");

    let stub = a_store
        .get_oob_membership(&room_id, &alice)
        .await
        .unwrap()
        .expect("the knock is held out of band");
    assert_eq!(stub.membership, Membership::Knock);
    assert_eq!(stub.event.event_id, member.event_id);

    let (status, sync) = get(&a_router, "/_matrix/client/v3/sync").await;
    assert_eq!(status, StatusCode::OK, "{sync:?}");
    let knock_state = sync["rooms"]["knock"][room_id.as_str()]["knock_state"]["events"]
        .as_array()
        .unwrap_or_else(|| panic!("rooms.knock entry: {sync}"))
        .clone();
    assert!(
        knock_state.iter().any(|e| e["type"] == "m.room.create"),
        "{knock_state:?}"
    );
    assert!(
        knock_state
            .iter()
            .any(|e| e["type"] == "m.room.name" && e["content"]["name"] == "Knock Knock"),
        "{knock_state:?}"
    );
    assert!(
        knock_state.iter().any(|e| e["type"] == "m.room.member"
            && e["state_key"] == alice.as_str()
            && e["content"]["membership"] == "knock"),
        "{knock_state:?}"
    );
    assert!(
        knock_state
            .iter()
            .all(|e| e.get("origin_server_ts").is_none()),
        "{knock_state:?}"
    );
    assert!(sync["rooms"]["join"][room_id.as_str()].is_null(), "{sync}");

    let (status, body) = post_json(
        &a_router,
        &format!("/_matrix/client/v3/rooms/{room_id}/leave"),
        &json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    let member = b_store
        .current_state_event(&room_id, "m.room.member", alice.as_str())
        .await
        .unwrap()
        .expect("alice member on B");
    assert_eq!(membership_str(&member).as_deref(), Some("leave"));
    let stub = a_store
        .get_oob_membership(&room_id, &alice)
        .await
        .unwrap()
        .expect("the completed leave replaces the knock stub");
    assert_eq!(stub.membership, Membership::Leave);
    assert_eq!(stub.event.event_id, member.event_id);
}

/// A resident's refusal (here: the room does not accept knocks) is a 403 to
/// the client, and nothing is stored.
#[tokio::test]
async fn outbound_knock_refused_by_resident_returns_403() {
    let alice = alice();
    let (b_name, _b_store, room_id, _invite, _b_tempfile) =
        serve_resident_with_invite("@someone:else.example", |r| r).await;
    let (a_store, _a_temp) = fresh_store().await;
    let a_router = router_with_store(config(), a_store.clone());

    let (status, body) = post_json(
        &a_router,
        &format!("/_matrix/client/v3/knock/{room_id}?server_name={b_name}"),
        &json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body:?}");
    assert!(
        a_store
            .get_oob_membership(&room_id, &alice)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn knock_on_unknown_room_without_via_returns_404() {
    let (router, _tempfile) = test_router().await;
    let (status, body) = post_json(
        &router,
        "/_matrix/client/v3/knock/!nope:example.org",
        &json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body:?}");
}

/// An out-of-band knock and the throwaway create its room id comes from (the
/// room is not created in our store).
fn oob_knock(knocker: &OwnedUserId) -> (OwnedRoomId, neutrino_event::Event) {
    let create = EventBuilder::new(
        inviter(),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .build()
    .expect("build throwaway create");
    let room_id = create.room_id.clone();
    let knock = member_pdu(
        knocker,
        knocker.as_str(),
        &room_id,
        "knock",
        std::slice::from_ref(&create.event_id),
    );
    (room_id, knock)
}

/// A resident's rejection of our knock reaches us over `/send` (the kicked
/// user's server is a destination) and replaces the knock stub, so a later
/// knock is not mistaken for a repeat.
#[tokio::test]
async fn send_oob_rejection_of_a_knock_replaces_the_stub() {
    let (store, _tempfile) = fresh_store().await;
    let app = router_with_store(config(), store.clone());
    let alice = alice();
    let moderator: OwnedUserId = "@mod:remote.example.org".parse().unwrap();
    let (room_id, knock) = oob_knock(&alice);
    store
        .put_oob_membership(&room_id, &alice, &knock, ROOM_VERSION_ID, None)
        .await
        .unwrap();
    let reject = member_pdu(
        &moderator,
        alice.as_str(),
        &room_id,
        "leave",
        std::slice::from_ref(&knock.event_id),
    );

    let (status, body) = put_json(&app, &send_path("reject-knock"), &txn(&[&reject])).await;
    assert_eq!(status, StatusCode::OK, "body = {body}");

    let stub = store
        .get_oob_membership(&room_id, &alice)
        .await
        .unwrap()
        .expect("the rejection replaces the knock stub");
    assert_eq!(stub.membership, Membership::Leave);
    assert_eq!(stub.event.event_id, reject.event_id);
    assert!(!store.room_exists(&room_id).await.unwrap());
}

/// A rejection that does not name the knock in `prev_state_events` could be a
/// replay against an earlier knock, so it is dropped.
#[tokio::test]
async fn send_oob_rejection_not_naming_the_knock_is_ignored() {
    let (store, _tempfile) = fresh_store().await;
    let app = router_with_store(config(), store.clone());
    let alice = alice();
    let (room_id, knock) = oob_knock(&alice);
    store
        .put_oob_membership(&room_id, &alice, &knock, ROOM_VERSION_ID, None)
        .await
        .unwrap();
    let reject = member_pdu(
        &inviter(),
        alice.as_str(),
        &room_id,
        "leave",
        &knock.prev_state_events,
    );

    let (status, body) = put_json(&app, &send_path("stale-reject"), &txn(&[&reject])).await;
    assert_eq!(status, StatusCode::OK, "body = {body}");

    let stub = store
        .get_oob_membership(&room_id, &alice)
        .await
        .unwrap()
        .expect("the stub survives");
    assert_eq!(stub.event.event_id, knock.event_id);
}

/// Knocking again while knocked out of band repeats the handshake, so the
/// resident records the second knock and its reason.
#[tokio::test]
async fn outbound_knock_again_while_knocked_repeats_the_handshake() {
    let alice = alice();
    let (b_name, b_store, room_id, _b_tempfile) = serve_knockable_resident().await;
    let (a_store, _a_temp) = fresh_store().await;
    let a_router = router_with_store(config(), a_store.clone());
    let path = format!("/_matrix/client/v3/knock/{room_id}?via={b_name}");

    let (status, body) = post_json(&a_router, &path, &json!({ "reason": "first" })).await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    let first = a_store
        .get_oob_membership(&room_id, &alice)
        .await
        .unwrap()
        .expect("knock stub");

    let (status, body) = post_json(&a_router, &path, &json!({ "reason": "second" })).await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    let member = b_store
        .current_state_event(&room_id, "m.room.member", alice.as_str())
        .await
        .unwrap()
        .expect("alice member on B");
    assert_ne!(member.event_id, first.event.event_id);
    let content: Value = serde_json::from_str(member.content.get()).unwrap();
    assert_eq!(content["membership"], "knock");
    assert_eq!(content["reason"], "second");
    let stub = a_store
        .get_oob_membership(&room_id, &alice)
        .await
        .unwrap()
        .expect("knock stub");
    assert_eq!(stub.event.event_id, member.event_id);
}

/// A knock the resident rejected while the knocking server still holds the
/// knock stub: knocking again reaches the resident and knocks anew.
#[tokio::test]
async fn outbound_knock_after_unseen_rejection_knocks_again() {
    let alice = alice();
    let (b_name, b_store, room_id, _b_tempfile) = serve_knockable_resident().await;
    let (a_store, _a_temp) = fresh_store().await;
    let a_router = router_with_store(config(), a_store.clone());
    let path = format!("/_matrix/client/v3/knock/{room_id}?via={b_name}");

    let (status, body) = post_json(&a_router, &path, &json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    let knock = b_store
        .current_state_event(&room_id, "m.room.member", alice.as_str())
        .await
        .unwrap()
        .expect("alice member on B");

    let bob: OwnedUserId = format!("@bob:{b_name}").parse().unwrap();
    let rejection = EventBuilder::new(
        bob,
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .state_key(alice.to_string())
    .content(json!({ "membership": "leave" }))
    .prev_events(vec![knock.event_id.clone()])
    .prev_state_events(vec![knock.event_id.clone()])
    .build()
    .expect("build rejection");
    b_store.persist_event(&rejection, &[]).await.unwrap();

    let (status, body) = post_json(&a_router, &path, &json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    let member = b_store
        .current_state_event(&room_id, "m.room.member", alice.as_str())
        .await
        .unwrap()
        .expect("alice member on B");
    assert_eq!(membership_str(&member).as_deref(), Some("knock"));
    assert_ne!(member.event_id, knock.event_id);
}

/// A resident that does not know the room answers `make_knock` with a 404,
/// which reaches the client as a 404 rather than a gateway failure.
#[tokio::test]
async fn outbound_knock_unknown_to_resident_returns_404() {
    let (b_name, _b_store, _room_id, _b_tempfile) = serve_knockable_resident().await;
    let (unknown_room, _knock) = oob_knock(&alice());
    let (a_store, _a_temp) = fresh_store().await;
    let a_router = router_with_store(config(), a_store);

    let (status, body) = post_json(
        &a_router,
        &format!("/_matrix/client/v3/knock/{unknown_room}?via={b_name}"),
        &json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body:?}");
    assert_eq!(body["errcode"], "M_NOT_FOUND");
}

/// `knock_room_state` entries that are not stripped state events are dropped
/// before the knock is stored; well-formed entries are kept.
#[tokio::test]
async fn outbound_knock_drops_malformed_knock_room_state_entries() {
    use axum::routing::{get as rget, put as rput};
    // The throwaway knock's DAG pointers name the room's create event.
    let (room_id, knock) = oob_knock(&alice());
    let head = knock.prev_state_events[0].clone();
    let template = json!({
        "room_version": ROOM_VERSION_ID,
        "event": { "prev_events": [head], "prev_state_events": [head] },
    });
    let knock_room_state = json!({
        "knock_room_state": [
            42,
            { "type": 1 },
            {
                "type": "m.room.name",
                "state_key": "",
                "sender": inviter(),
                "content": { "name": "Kept" },
            },
        ],
    });
    let router = axum::Router::new()
        .route(
            "/_matrix/federation/v1/make_knock/{room}/{user}",
            rget(move || async move { axum::Json(template) }),
        )
        .route(
            "/_matrix/federation/v1/send_knock/{room}/{event}",
            rput(move || async move { axum::Json(knock_room_state) }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b_name = format!("127.0.0.1:{}", listener.local_addr().unwrap().port());
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    let (a_store, _a_temp) = fresh_store().await;
    let a_router = router_with_store(config(), a_store.clone());

    let (status, body) = post_json(
        &a_router,
        &format!("/_matrix/client/v3/knock/{room_id}?via={b_name}"),
        &json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    let stub = a_store
        .get_oob_membership(&room_id, &alice())
        .await
        .unwrap()
        .expect("the knock is held out of band");
    let raw: Value = serde_json::from_str(stub.event.raw.get()).unwrap();
    let stored = raw["unsigned"]["knock_room_state"]
        .as_array()
        .unwrap_or_else(|| panic!("knock_room_state: {raw}"));
    assert_eq!(stored.len(), 1, "{stored:?}");
    assert_eq!(stored[0]["content"]["name"], "Kept");
}

// ===================================================================
// Restricted joins — make_join / send_join where we are the resident and
// the join rule admits members of another room.
// ===================================================================

/// Distinct creation timestamps, so two rooms seeded by one creator get
/// distinct (hash-derived) room ids.
static RESTRICTED_TS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

/// Create a room in `store` as [`seed_room`] does, created by `creator`.
async fn room_in(
    store: &SqliteStore,
    creator: &str,
    initial: &[(&str, &str, &str, Value)],
) -> (OwnedRoomId, OwnedEventId) {
    let create = EventBuilder::new(
        creator.parse().expect("creator"),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .origin_server_ts(RESTRICTED_TS.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
    .build()
    .expect("build create");
    let room_id = create.room_id.clone();
    let mut head = create.event_id.clone();
    let mut events = Vec::new();
    for (sender, ty, state_key, content) in initial {
        let ev = EventBuilder::new(
            sender.parse().expect("sender"),
            (*ty).to_owned(),
            neutrino_event::base_version().clone(),
        )
        .room_id(room_id.clone())
        .state_key((*state_key).to_owned())
        .content(content.clone())
        .prev_events(vec![head.clone()])
        .prev_state_events(vec![head.clone()])
        .build()
        .expect("build initial state event");
        head = ev.event_id.clone();
        events.push(ev);
    }
    store
        .create_room(&create, &events)
        .await
        .expect("create_room");
    (room_id, head)
}

fn restricted_to(allowed: &RoomId) -> Value {
    json!({
        "join_rule": "restricted",
        "allow": [{ "type": "m.room_membership", "room_id": allowed }],
    })
}

struct RestrictedRoom {
    router: axum::Router,
    store: Arc<SqliteStore>,
    room_id: OwnedRoomId,
    head: OwnedEventId,
    _tempfile: TempDir,
}

/// A room created by `creator`, restricted to members of a public room alice
/// hosts (which zara has joined when `zara_allowed`), followed by `extra`
/// state.
async fn seed_restricted_room(
    creator: &str,
    zara_allowed: bool,
    extra: &[(&str, &str, &str, Value)],
) -> RestrictedRoom {
    let (store, tempfile) = fresh_store().await;
    let mut allowed_state = vec![
        (
            ALICE,
            "m.room.member",
            ALICE,
            json!({ "membership": "join" }),
        ),
        (
            ALICE,
            "m.room.join_rules",
            "",
            json!({ "join_rule": "public" }),
        ),
    ];
    if zara_allowed {
        allowed_state.push((ZARA, "m.room.member", ZARA, json!({ "membership": "join" })));
    }
    let (allowed, _) = room_in(&store, ALICE, &allowed_state).await;
    let mut state = vec![
        (
            creator,
            "m.room.member",
            creator,
            json!({ "membership": "join" }),
        ),
        (creator, "m.room.join_rules", "", restricted_to(&allowed)),
    ];
    state.extend(extra.iter().cloned());
    let (room_id, head) = room_in(&store, creator, &state).await;
    RestrictedRoom {
        router: router_with_store(config(), store.clone()),
        store,
        room_id,
        head,
        _tempfile: tempfile,
    }
}

/// A remote join of `user` with `content`, as the joining server would build
/// it from a template on `head`.
fn remote_join_with(
    room_id: &RoomId,
    head: &OwnedEventId,
    user: &str,
    content: Value,
) -> neutrino_event::Event {
    let user: OwnedUserId = user.parse().expect("user");
    EventBuilder::new(
        user.clone(),
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.to_owned())
    .state_key(user.to_string())
    .content(content)
    .prev_events(vec![head.clone()])
    .prev_state_events(vec![head.clone()])
    .build()
    .expect("build remote join")
}

#[tokio::test]
async fn make_join_restricted_names_local_authoriser() {
    let room = seed_restricted_room(ALICE, true, &[]).await;
    let (status, body) = get(&room.router, &make_join_path(&room.room_id, ZARA)).await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    assert_eq!(
        body["event"]["content"]["join_authorised_via_users_server"],
        ALICE
    );
}

#[tokio::test]
async fn make_join_restricted_without_allowed_membership_returns_403() {
    let room = seed_restricted_room(ALICE, false, &[]).await;
    let (status, body) = get(&room.router, &make_join_path(&room.room_id, ZARA)).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body:?}");
    assert_eq!(body["errcode"], "M_FORBIDDEN");
}

#[tokio::test]
async fn make_join_restricted_to_a_room_we_are_not_in_cannot_authorise() {
    let unknown = ruma::owned_room_id!("!unknown:example.org");
    let room = seed_restricted_room(
        ALICE,
        true,
        &[(ALICE, "m.room.join_rules", "", restricted_to(&unknown))],
    )
    .await;
    let (status, body) = get(&room.router, &make_join_path(&room.room_id, ZARA)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body:?}");
    assert_eq!(body["errcode"], "M_UNABLE_TO_AUTHORISE_JOIN");
}

#[tokio::test]
async fn make_join_restricted_allowing_no_room_returns_403() {
    let room = seed_restricted_room(
        ALICE,
        true,
        &[(
            ALICE,
            "m.room.join_rules",
            "",
            json!({ "join_rule": "knock_restricted", "allow": [] }),
        )],
    )
    .await;
    let (status, body) = get(&room.router, &make_join_path(&room.room_id, ZARA)).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body:?}");
}

#[tokio::test]
async fn make_join_restricted_without_local_inviter_cannot_grant() {
    // yan (other.example) created the room; alice, our only member, lacks
    // invite power.
    let room = seed_restricted_room(
        YAN,
        true,
        &[
            (
                ALICE,
                "m.room.member",
                ALICE,
                json!({ "membership": "join" }),
            ),
            (YAN, "m.room.power_levels", "", json!({ "invite": 50 })),
        ],
    )
    .await;
    let (status, body) = get(&room.router, &make_join_path(&room.room_id, ZARA)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body:?}");
    assert_eq!(body["errcode"], "M_UNABLE_TO_GRANT_JOIN");
}

#[tokio::test]
async fn make_join_restricted_invited_user_needs_no_authoriser() {
    let room = seed_restricted_room(
        ALICE,
        false,
        &[(
            ALICE,
            "m.room.member",
            ZARA,
            json!({ "membership": "invite" }),
        )],
    )
    .await;
    let (status, body) = get(&room.router, &make_join_path(&room.room_id, ZARA)).await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    assert!(
        body["event"]["content"]
            .get("join_authorised_via_users_server")
            .is_none(),
        "{body:?}"
    );
}

#[tokio::test]
async fn send_join_restricted_with_local_authoriser_is_accepted() {
    let room = seed_restricted_room(ALICE, true, &[]).await;
    let join = remote_join_with(
        &room.room_id,
        &room.head,
        ZARA,
        json!({ "membership": "join", "join_authorised_via_users_server": ALICE }),
    );
    let (status, body) = put_event(
        &room.router,
        &send_join_path(&room.room_id, &join.event_id),
        join.raw.get(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    let member = room
        .store
        .current_state_event(&room.room_id, "m.room.member", ZARA)
        .await
        .unwrap()
        .expect("zara member row");
    assert_eq!(member.event_id, join.event_id);
}

#[tokio::test]
async fn send_join_restricted_rejudges_allowed_membership() {
    // The joining server names alice without zara meeting the join rule.
    let room = seed_restricted_room(ALICE, false, &[]).await;
    let join = remote_join_with(
        &room.room_id,
        &room.head,
        ZARA,
        json!({ "membership": "join", "join_authorised_via_users_server": ALICE }),
    );
    let (status, body) = put_event(
        &room.router,
        &send_join_path(&room.room_id, &join.event_id),
        join.raw.get(),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body:?}");
}

#[tokio::test]
async fn send_join_naming_a_remote_authoriser_returns_400() {
    let room = seed_restricted_room(
        ALICE,
        true,
        &[(YAN, "m.room.member", YAN, json!({ "membership": "join" }))],
    )
    .await;
    let join = remote_join_with(
        &room.room_id,
        &room.head,
        ZARA,
        json!({ "membership": "join", "join_authorised_via_users_server": YAN }),
    );
    let (status, body) = put_event(
        &room.router,
        &send_join_path(&room.room_id, &join.event_id),
        join.raw.get(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body:?}");
}

#[tokio::test]
async fn send_join_restricted_without_authoriser_is_rejected() {
    let room = seed_restricted_room(ALICE, true, &[]).await;
    let join = remote_join(&room.room_id, &room.head, ZARA);
    let (status, body) = put_event(
        &room.router,
        &send_join_path(&room.room_id, &join.event_id),
        join.raw.get(),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body:?}");
}

#[tokio::test]
async fn send_join_restricted_to_a_room_we_are_not_in_cannot_authorise() {
    let unknown = ruma::owned_room_id!("!unknown:example.org");
    let room = seed_restricted_room(
        ALICE,
        true,
        &[(ALICE, "m.room.join_rules", "", restricted_to(&unknown))],
    )
    .await;
    let join = remote_join_with(
        &room.room_id,
        &room.head,
        ZARA,
        json!({ "membership": "join", "join_authorised_via_users_server": ALICE }),
    );
    let (status, body) = put_event(
        &room.router,
        &send_join_path(&room.room_id, &join.event_id),
        join.raw.get(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body:?}");
    assert_eq!(body["errcode"], "M_UNABLE_TO_AUTHORISE_JOIN");
}

#[tokio::test]
async fn send_join_naming_an_authoriser_without_invite_power_cannot_grant() {
    // yan (other.example) created the room; alice, the named authoriser,
    // lacks invite power.
    let room = seed_restricted_room(
        YAN,
        true,
        &[
            (
                ALICE,
                "m.room.member",
                ALICE,
                json!({ "membership": "join" }),
            ),
            (YAN, "m.room.power_levels", "", json!({ "invite": 50 })),
        ],
    )
    .await;
    let join = remote_join_with(
        &room.room_id,
        &room.head,
        ZARA,
        json!({ "membership": "join", "join_authorised_via_users_server": ALICE }),
    );
    let (status, body) = put_event(
        &room.router,
        &send_join_path(&room.room_id, &join.event_id),
        join.raw.get(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body:?}");
    assert_eq!(body["errcode"], "M_UNABLE_TO_GRANT_JOIN");
}

#[tokio::test]
async fn send_join_restricted_is_idempotent_on_resend() {
    let room = seed_restricted_room(ALICE, true, &[]).await;
    let join = remote_join_with(
        &room.room_id,
        &room.head,
        ZARA,
        json!({ "membership": "join", "join_authorised_via_users_server": ALICE }),
    );
    let path = send_join_path(&room.room_id, &join.event_id);
    let (s1, b1) = put_event(&room.router, &path, join.raw.get()).await;
    assert_eq!(s1, StatusCode::OK, "{b1:?}");

    // zara is now joined, so the re-sent join needs no authoriser.
    let (s2, b2) = put_event(&room.router, &path, join.raw.get()).await;
    assert_eq!(s2, StatusCode::OK, "{b2:?}");
    let member = room
        .store
        .current_state_event(&room.room_id, "m.room.member", ZARA)
        .await
        .unwrap()
        .expect("zara member row");
    assert_eq!(member.event_id, join.event_id);
}

#[tokio::test]
async fn send_join_naming_an_authoriser_in_an_unrestricted_room_is_accepted() {
    let room = seed_restricted_room(
        ALICE,
        true,
        &[(
            ALICE,
            "m.room.join_rules",
            "",
            json!({ "join_rule": "public" }),
        )],
    )
    .await;
    let join = remote_join_with(
        &room.room_id,
        &room.head,
        ZARA,
        json!({ "membership": "join", "join_authorised_via_users_server": ALICE }),
    );
    let (status, body) = put_event(
        &room.router,
        &send_join_path(&room.room_id, &join.event_id),
        join.raw.get(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
}
