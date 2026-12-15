//! Outbound federated join (joining-server side).
//!
//! When a local user joins a room we don't host, the CSAPI `/join` handler
//! delegates here. We run the handshake against each candidate resident server
//! (`?via=` hints — a v12 room id carries no server, so we cannot derive one):
//!
//! 1. `make_join` → a membership-event template on the resident's heads.
//! 2. Complete it (fill ts, recompute the reference-hash id, sign in signed
//!    mode) and `send_join` it back.
//! 3. **Ingest** the MSC4242 `state_dag` + `timeline`: register the room from
//!    its create event, then **stage** every event and let the per-room drain
//!    worker apply them through `apply_pdu` (auth + state-res + persist). No DAG
//!    cap; incremental memory; crash-resume is free via `staged_rooms()`.
//!
//! The dance runs in a task detached from the CSAPI request, registered in
//! `App::joins` under (room, user): the request merely awaits the dance's
//! outcome, and a client that times out and retries `/join` re-attaches to
//! the running dance instead of restarting the handshake. Over a slow link
//! the send_join transfer outlives the client's HTTP timeout, and a restart
//! would discard the transfer's progress (a fresh join event → a fresh
//! transaction) while the orphaned transfer's retransmissions keep competing
//! for the link — so the join would never converge.
//!
//! The dance blocks (watching current state for our `join`) until the worker
//! grounds the DAG, fails fast if the worker persists our join *rejected* (the
//! resident handed us a DAG our join cannot stand on — a gateway failure), or
//! times out — on timeout the client errors but the drain keeps running, so a
//! later sync still shows the join.

use std::time::Duration;

use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use neutrino_event::EventPolicy;
use neutrino_store::{EventStore, Membership, RoomStore, StagingStore, StateStore, StreamPos};
use ruma::events::room::member::{MembershipState, RoomMemberEventContent};
use ruma::{
    EventId, OwnedEventId, OwnedRoomId, OwnedServerName, OwnedUserId, RoomId, ServerName, UserId,
};
use serde_json::json;
use tokio::sync::{mpsc, watch};
use tracing::warn;

use crate::federation::client::{FederationClient, FederationClientError, SendJoinResponse};
use crate::{AppState, Store, error_response, lock_app};

/// How long the CSAPI `/join` request blocks waiting for the worker to ground
/// the fetched state DAG and apply our join. On timeout the client gets an
/// error but the drain keeps running (a later sync will show the join).
const JOIN_INGEST_TIMEOUT: Duration = Duration::from_secs(20);

/// Cloneable outcome of a join dance, published to every attached waiter.
/// `Ok` means our join is grounded in current state.
type JoinOutcome = Result<(), JoinFailure>;

/// A waiter's handle onto an in-flight join dance: `None` until the dance
/// resolves. Stored in `App::joins` so a later `/join` for the same
/// (room, user) re-attaches instead of restarting the handshake.
pub(crate) type JoinWatch = watch::Receiver<Option<JoinOutcome>>;

/// Join a room we don't host via the federation handshake, trying each
/// candidate resident server in turn. Returns the CSAPI `/join` response.
pub(crate) async fn federated_join<S: Store>(
    state: &AppState<S>,
    user: OwnedUserId,
    room_id: &RoomId,
    candidates: &[OwnedServerName],
    reason: Option<&str>,
) -> Response {
    federated_join_with(
        state,
        user,
        room_id,
        candidates,
        reason,
        JOIN_INGEST_TIMEOUT,
    )
    .await
}

/// As [`federated_join`], with the ingest-wait timeout injectable so a test can
/// exercise the timeout (504) path without a 20s wall-clock wait.
///
/// The handshake runs in a detached task registered in `App::joins`; this
/// function only spawns-or-attaches and awaits the outcome. A retried `/join`
/// therefore re-uses the running dance (its `candidates`/`reason`/`timeout`
/// are the spawning call's), and an aborted request never aborts the transfer.
pub(crate) async fn federated_join_with<S: Store>(
    state: &AppState<S>,
    user: OwnedUserId,
    room_id: &RoomId,
    candidates: &[OwnedServerName],
    reason: Option<&str>,
    timeout: Duration,
) -> Response {
    let key = (room_id.to_owned(), user);
    let mut rx = {
        let mut app = lock_app(state);
        match app.joins.get(&key) {
            Some(rx) => rx.clone(),
            None => {
                let (tx, rx) = watch::channel(None);
                app.joins.insert(key.clone(), rx.clone());
                let state = state.clone();
                let candidates = candidates.to_vec();
                let reason = reason.map(str::to_owned);
                tokio::spawn(async move {
                    let outcome = run_join_dance(
                        &state,
                        key.1.clone(),
                        &key.0,
                        &candidates,
                        reason.as_deref(),
                        timeout,
                    )
                    .await;
                    // Deregister before publishing: a /join arriving after the
                    // publish must start a fresh dance, not adopt a stale
                    // outcome. Waiters hold their receivers already.
                    lock_app(&state).joins.remove(&key);
                    let _ = tx.send(Some(outcome));
                });
                rx
            }
        }
    };
    loop {
        // Scoped: a `watch::Ref` must not be held across an await.
        {
            let outcome = rx.borrow_and_update();
            match outcome.as_ref() {
                Some(Ok(())) => {
                    return (StatusCode::OK, Json(json!({ "room_id": room_id }))).into_response();
                }
                Some(Err(f)) => return error_response(f.status, f.errcode, &f.reason),
                None => {}
            }
        }
        if rx.changed().await.is_err() {
            // The dance task died without publishing (only possible if it
            // panicked) — surface rather than hang the request.
            return error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "M_UNKNOWN",
                "join task terminated unexpectedly",
            );
        }
    }
}

/// One full join dance: try each candidate resident (make_join → send_join →
/// ingest), then block until our join lands in current state (or `timeout`).
/// Runs detached from any request — see [`federated_join_with`].
async fn run_join_dance<S: Store>(
    state: &AppState<S>,
    user: OwnedUserId,
    room_id: &RoomId,
    candidates: &[OwnedServerName],
    reason: Option<&str>,
    timeout: Duration,
) -> JoinOutcome {
    let (store, worker_poke, policy, client) = {
        let app = lock_app(state);
        (
            app.store.clone(),
            app.worker_poke.clone(),
            app.policy.clone(),
            app.fed_client.clone(),
        )
    };
    let display_name = crate::local_display_name(&*store).await;

    // Subscribe to the persist watch *before* staging anything (subscribe-
    // before-query: a persist between staging and subscribing can't be missed),
    // so `wait_for_join` can block on persists instead of polling.
    let mut persists = store.subscribe();

    let mut terminal: Option<JoinFailure> = None;
    for dest in candidates {
        match try_join_via(
            &client,
            &*store,
            &worker_poke,
            &policy,
            dest,
            room_id,
            &user,
            &display_name,
            reason,
        )
        .await
        {
            Ok(join_id) => {
                // Staged + worker poked; block until our join lands, is
                // rejected, or times out.
                wait_for_join(&*store, &mut persists, room_id, &user, &join_id, timeout).await?;
                // The join is grounded — drop any out-of-band invite stub
                // that sourced this join. A lingering stub would make a
                // later `/leave` route through the OOB-invite *decline*
                // path (`federation::leave::leave_out_of_band`), which leaves
                // for the inviting server but never updates our own room
                // state — so the leaver stays `join` in its own view while
                // peers see `leave`. Best-effort: a stale stub is otherwise
                // superseded by the joined state in sync, so a removal
                // fault must not fail an already-successful join.
                if let Err(e) = store.remove_oob_membership(room_id, &user, None).await {
                    warn!(%room_id, %user, error = %e, "failed to clear invite stub after federated join");
                }
                return Ok(());
            }
            Err(f) => {
                warn!(%dest, error = %f.reason, "federated join via candidate failed");
                // Keep the most authoritative failure, so a later unreachable
                // candidate cannot downgrade the client's error back to 502.
                if terminal
                    .as_ref()
                    .is_none_or(|t| f.authority() >= t.authority())
                {
                    terminal = Some(f);
                }
            }
        }
    }
    Err(terminal.unwrap_or_else(|| gateway("no resident server could be reached")))
}

/// For a room we do NOT host, assemble the candidate resident servers and run a
/// federated join. Candidates are `hints` (explicit `?via=`) followed by the
/// inviter's server when the user holds a pending out-of-band invite — the
/// client cannot supply a `via` for a v12 room id (no domain), so we mirror
/// Synapse (`handlers/room_member.py:1108`) and source it from the invite.
///
/// The inviter's `server_name` is used as an outbound join target verbatim —
/// there is no loopback / private-range / allowlist check, in either trust
/// mode. A hostile invite can point this request at an arbitrary host; event
/// signatures (signed mode) protect what the join accepts, not where it dials.
///
/// Returns:
///   - `Some(_)` when a federated join was attempted (its CSAPI response), or
///     when reading the invite hit a storage fault (surfaced as a `500`), or
///   - `None` when the room is hosted, or no candidate could be sourced — the
///     caller then falls back to the local join path.
pub(crate) async fn federated_join_if_remote<S: Store>(
    state: &AppState<S>,
    user: &UserId,
    room_id: &RoomId,
    hints: &[OwnedServerName],
    reason: Option<&str>,
) -> Option<Response> {
    let (store, own_server) = {
        let app = lock_app(state);
        (app.store.clone(), app.config.server_name.clone())
    };
    let mut candidates = match resident_candidates(state, room_id, hints).await {
        Ok(Some(c)) => c,
        Ok(None) => return None,
        Err(resp) => return Some(resp),
    };

    // A pending OOB invite supplies the inviter's server as a fallback candidate
    // (the client cannot supply a `via` for a v12 room id). A storage fault is a
    // 500, not silently mistaken for "no invite" — which would 404 a joinable room.
    match store.get_oob_membership(room_id, user).await {
        Ok(Some(oob)) if oob.membership == Membership::Invite => {
            let inviter = oob.event.sender.server_name().to_owned();
            if !candidates.contains(&inviter) && inviter.as_str() != own_server {
                candidates.push(inviter);
            }
        }
        Ok(Some(_)) | Ok(None) => {}
        Err(e) => {
            return Some(error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "M_UNKNOWN",
                &e.to_string(),
            ));
        }
    }

    if candidates.is_empty() {
        return None;
    }
    Some(federated_join(state, user.to_owned(), room_id, &candidates, reason).await)
}

/// The resident servers a membership handshake for `room_id` may go through:
/// `hints` (explicit `?via=`), plus, for a room we hold a stale copy of, the
/// other servers we last knew to be joined. Never our own server.
///
/// Returns:
///   - `Ok(None)` when our copy of the room is live — a local member is
///     joined, so the change goes through the local path — or a storage fault
///     checking existence (which the local path surfaces as a 500);
///   - `Ok(Some(_))` otherwise (possibly empty), and
///   - `Err(_)` with a ready 500 on a storage fault reading members.
///
/// Our copy is stale when no local member is joined: federation stops
/// delivering to a server once its last member leaves, so a re-join must go
/// through the remote handshake (which re-syncs us) rather than the local
/// path, which would build on our stale heads and never reconcile.
#[allow(clippy::result_large_err)] // see `membership::parse_room`
pub(crate) async fn resident_candidates<S: Store>(
    state: &AppState<S>,
    room_id: &RoomId,
    hints: &[OwnedServerName],
) -> Result<Option<Vec<OwnedServerName>>, Response> {
    let (store, own_server) = {
        let app = lock_app(state);
        (app.store.clone(), app.config.server_name.clone())
    };
    let mut candidates: Vec<OwnedServerName> = hints.to_vec();
    match store.room_exists(room_id).await {
        Ok(false) => {}
        Ok(true) => match store.joined_members(room_id).await {
            Ok(members) => {
                let mut have_local_member = false;
                for uid in members.keys() {
                    if uid.server_name().as_str() == own_server.as_str() {
                        have_local_member = true;
                    } else {
                        let srv = uid.server_name().to_owned();
                        if !candidates.contains(&srv) {
                            candidates.push(srv);
                        }
                    }
                }
                if have_local_member {
                    return Ok(None);
                }
            }
            Err(e) => {
                return Err(error_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "M_UNKNOWN",
                    &e.to_string(),
                ));
            }
        },
        Err(_) => return Ok(None),
    }
    // A stale member list (or a stray hint) could name our own server, and a
    // self-directed handshake would be nonsensical.
    candidates.retain(|c| c.as_str() != own_server.as_str());
    Ok(Some(candidates))
}

/// Why a join dance failed, plus how to surface it to the CSAPI client.
/// A remote `403` is an authoritative auth refusal (invite-only / banned) and
/// maps to the spec's `403 M_FORBIDDEN`; a restricted join the resident cannot
/// authorise or grant passes through as its `400`; every other failure
/// (transport, 5xx, version mismatch, ingest) is a gateway failure →
/// `502 M_UNKNOWN`. `Clone` so one dance's outcome can fan out to every
/// attached waiter.
#[derive(Clone)]
pub(crate) struct JoinFailure {
    reason: String,
    status: StatusCode,
    errcode: &'static str,
}

impl JoinFailure {
    /// How authoritative this failure is, compared across candidates: an
    /// auth refusal over a restricted-join refusal over a gateway failure.
    fn authority(&self) -> u8 {
        match self.status {
            StatusCode::FORBIDDEN => 2,
            StatusCode::BAD_REQUEST => 1,
            _ => 0,
        }
    }
}

/// A [`JoinFailure`] with an arbitrary status/errcode.
fn failure(status: StatusCode, errcode: &'static str, reason: impl Into<String>) -> JoinFailure {
    JoinFailure {
        reason: reason.into(),
        status,
        errcode,
    }
}

/// A retryable/opaque candidate failure: `502 M_UNKNOWN` carrying `reason`.
fn gateway(reason: impl Into<String>) -> JoinFailure {
    failure(StatusCode::BAD_GATEWAY, "M_UNKNOWN", reason)
}

/// Map a `make_join`/`send_join` client error into a [`JoinFailure`], promoting
/// a remote `403` into a client-visible `403 M_FORBIDDEN` and passing a
/// restricted-join `400` through; everything else is a gateway failure tagged
/// with `reason`.
fn from_client_err(e: FederationClientError, reason: &'static str) -> JoinFailure {
    match e {
        FederationClientError::Status(403, _) => failure(
            StatusCode::FORBIDDEN,
            "M_FORBIDDEN",
            "resident refused the join",
        ),
        FederationClientError::Status(400, Some(errcode)) => match errcode.as_str() {
            "M_UNABLE_TO_AUTHORISE_JOIN" => failure(
                StatusCode::BAD_REQUEST,
                "M_UNABLE_TO_AUTHORISE_JOIN",
                "resident cannot judge the join rule",
            ),
            "M_UNABLE_TO_GRANT_JOIN" => failure(
                StatusCode::BAD_REQUEST,
                "M_UNABLE_TO_GRANT_JOIN",
                "resident has no member who can authorise the join",
            ),
            _ => gateway(reason),
        },
        _ => gateway(reason),
    }
}

/// One candidate's handshake: make_join → complete → send_join → ingest. Any
/// failure returns a [`JoinFailure`] so the caller can try the next candidate
/// and, if all fail, surface the most authoritative error to the client.
#[allow(clippy::too_many_arguments)]
async fn try_join_via(
    client: &FederationClient,
    store: &(impl RoomStore + StagingStore + EventStore),
    worker_poke: &mpsc::Sender<OwnedRoomId>,
    policy: &EventPolicy,
    dest: &ServerName,
    room_id: &RoomId,
    user: &UserId,
    display_name: &str,
    reason: Option<&str>,
) -> Result<OwnedEventId, JoinFailure> {
    // Offer every version we understand; the resident answers with the room's.
    let offered: Vec<&str> = policy.versions.ids().collect();
    let template = client
        .make_join(dest, room_id, user, &offered)
        .await
        .map_err(|e| from_client_err(e, "make_join request failed"))?;
    // The room's version, as the resident states it — everything from here on
    // (the join we build, and every event in the send_join response) is named
    // under it.
    let version = policy
        .versions
        .get(&template.room_version)
        .cloned()
        .ok_or_else(|| gateway("resident room version is unsupported"))?;

    let incomplete = || gateway("could not complete the join template");
    let template = crate::federation::parse_membership_template(&template.event, room_id, user)
        .ok_or_else(incomplete)?;
    let mut content = RoomMemberEventContent::new(MembershipState::Join);
    content.displayname = Some(display_name.to_owned());
    content.reason = reason.map(str::to_owned);
    // The resident can sign for no other server's authorisation (rule 5.2).
    content.join_authorized_via_users_server = template
        .join_authoriser
        .clone()
        .filter(|authoriser| authoriser.server_name() == dest);
    let join = crate::federation::complete_template_with_content(
        policy, &version, &template, room_id, user, content,
    )
    .ok_or_else(incomplete)?;
    let join_id = join.event_id.clone();

    let resp = client
        .send_join(dest, room_id, &join_id, &join.raw)
        .await
        .map_err(|e| from_client_err(e, "send_join request failed"))?;

    ingest_state_dag(
        store,
        worker_poke,
        policy,
        &version,
        dest,
        room_id,
        &join_id,
        resp,
    )
    .await
    .map_err(gateway)?;
    Ok(join_id)
}

/// Ingest a `send_join` response: check the state DAG is closed, register the
/// room from its create event (if new), then stage every returned event for the
/// worker to apply. The create is staged too — it re-applies as an idempotent
/// no-op. `resp.event` is staged as the join, so it must be ours (`join_id`):
/// the resident's countersignature does not change the event id.
#[allow(clippy::too_many_arguments)]
async fn ingest_state_dag(
    store: &(impl RoomStore + StagingStore + EventStore),
    worker_poke: &mpsc::Sender<OwnedRoomId>,
    policy: &EventPolicy,
    version: &std::sync::Arc<neutrino_event::RoomVersion>,
    origin: &ServerName,
    room_id: &RoomId,
    join_id: &EventId,
    resp: SendJoinResponse,
) -> Result<(), &'static str> {
    // Admit each event, keeping the *connected* half (the state DAG plus the
    // join) separate from the timeline. Only state-DAG events are subject to
    // the connectedness rule below: `timeline` carries message events, and may
    // carry rejected ones, which `walk_state_dag` legitimately omits from
    // `state_dag` — checking their `prev_state_events` would fail handshakes on
    // well-formed responses.
    let admit = async |raw| match policy.admit_wire(raw, version).await {
        Ok(neutrino_event::Wire::Valid(ev)) => Some(ev),
        // Rejected events are staged too — they persist as rejected rows
        // so references to them cascade-reject instead of gapfilling.
        Ok(neutrino_event::Wire::Rejected(ev, defect)) => {
            warn!(%room_id, event_id = %ev.event_id, %defect, "send_join response: keeping malformed event as rejected");
            Some(ev)
        }
        Err(_) => {
            warn!(%room_id, "dropping unparseable event in send_join response");
            None
        }
    };
    let mut state_dag = Vec::new();
    for raw in resp.state_dag {
        state_dag.extend(admit(raw).await);
    }
    let mut timeline = Vec::new();
    for raw in resp.timeline {
        timeline.extend(admit(raw).await);
    }
    let join = admit(resp.event)
        .await
        .filter(|e| e.event_id == join_id)
        .ok_or("send_join response event is not our join")?;
    state_dag.push(join);

    // MSC4242: "verify that you have ALL paths from the `prev_state_events` of
    // the join event to the create event for the room". The response carries
    // the *entire* state DAG, so every `prev_state_events` reference within it
    // must resolve — to an event in the state DAG or to one we already hold (a
    // re-join of a room we left). A dangling reference is a malformed response:
    // fail the handshake here rather than stage a DAG the worker could only try
    // to gap-fill from a resident that just claimed to have sent everything.
    require_closed_state_dag(store, &state_dag)
        .await
        .map_err(|e| e.unwrap_or("send_join state DAG is not closed"))?;

    let mut events = state_dag;
    events.append(&mut timeline);

    // Register the room from its create event so the actor can bootstrap (the
    // worker drops PDUs for an unknown room). The rest is staged + auth-checked.
    if !store
        .room_exists(room_id)
        .await
        .map_err(|_| "storage error checking room")?
    {
        let create = events
            .iter()
            .find(|e| e.event_type == "m.room.create" && e.state_key.as_deref() == Some(""))
            .ok_or("state DAG is missing the create event")?;
        if create.room_id != *room_id {
            return Err("create event is for a different room");
        }
        // Unreachable today (every create-rule failure is drop-class, so a
        // rejected create never parses out of `from_wire`) — but a room must
        // never be founded on a condemned genesis event, so guard the
        // classification rather than assume it.
        if create.rejected {
            return Err("create event in the send_join response is invalid");
        }
        store
            .create_room(create, &[])
            .await
            .map_err(|_| "could not register the room")?;
    }

    // Stage every event + poke the worker (cross-room events are skipped inside;
    // the poke is awaited so a fresh-room ingest can't be silently dropped).
    neutrino_engine::stage_and_poke(store, worker_poke, origin, room_id, &events)
        .await
        .map_err(|_| "could not stage room state")?;
    Ok(())
}

/// Every `prev_state_events` reference across `events` must name an event in
/// `events` or one already committed. Called with the response's state DAG
/// (plus the join event), never its timeline — only state-DAG events are
/// subject to the connectedness rule. `Err(None)` = dangling reference;
/// `Err(Some(msg))` = storage fault.
async fn require_closed_state_dag(
    store: &impl EventStore,
    events: &[neutrino_event::Event],
) -> Result<(), Option<&'static str>> {
    let present: std::collections::HashSet<&EventId> =
        events.iter().map(|e| e.event_id.as_ref()).collect();
    let mut unresolved: Vec<&EventId> = events
        .iter()
        .flat_map(|e| e.prev_state_events.iter().map(AsRef::as_ref))
        .filter(|id| !present.contains(id))
        .collect();
    unresolved.sort_unstable();
    unresolved.dedup();
    if unresolved.is_empty() {
        return Ok(());
    }
    let held = store
        .get_events(&unresolved)
        .await
        .map_err(|_| Some("storage error checking the state DAG"))?;
    if held.len() == unresolved.len() {
        Ok(())
    } else {
        Err(None)
    }
}

/// Block until our `join` lands in current state, is persisted rejected, or
/// times out. Driven by the store's persist watch rather than a fixed poll:
/// only a persist can change either outcome, so we re-read after each persist
/// (any room) instead of spinning. current_state stays the source of truth for
/// success, so this also catches a join that lands via a concurrent path. A
/// rejected join is a gateway failure: the resident accepted it in `send_join`,
/// so a local rejection means the DAG it handed us cannot support it. On
/// timeout the drain keeps running off the request path, so the client error
/// is recoverable by a later sync.
async fn wait_for_join(
    store: &(impl StateStore + EventStore),
    persists: &mut watch::Receiver<StreamPos>,
    room_id: &RoomId,
    user: &UserId,
    join_id: &EventId,
    timeout: Duration,
) -> Result<(), JoinFailure> {
    let deadline = tokio::time::Instant::now() + timeout;
    let timed_out = || {
        failure(
            StatusCode::GATEWAY_TIMEOUT,
            "M_UNKNOWN",
            "timed out applying room state; the join is still being processed",
        )
    };
    let storage = |e: neutrino_store::StorageError| {
        failure(
            StatusCode::INTERNAL_SERVER_ERROR,
            "M_UNKNOWN",
            e.to_string(),
        )
    };
    loop {
        match store
            .current_state_event(room_id, "m.room.member", user.as_str())
            .await
        {
            Ok(Some(ev)) if membership_is_join(&ev) => return Ok(()),
            Ok(_) => {}
            Err(e) => return Err(storage(e)),
        }
        if store
            .get_events(&[join_id])
            .await
            .map_err(storage)?
            .iter()
            .any(|ev| ev.rejected)
        {
            return Err(gateway("the resident's state DAG rejected our join"));
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err(timed_out());
        }
        // Wait for the next persist, bounded by the deadline. `changed()`
        // coalesces multiple persists into one wakeup — harmless, since the
        // next loop re-reads the full current state.
        match tokio::time::timeout(remaining, persists.changed()).await {
            Ok(Ok(())) => {}
            // Watch sender dropped (store shutting down) — nothing more will land.
            Ok(Err(_)) => {
                return Err(failure(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "M_UNKNOWN",
                    "store closed while joining",
                ));
            }
            Err(_elapsed) => return Err(timed_out()),
        }
    }
}

/// True if an `m.room.member` event's `content.membership` is `join`.
fn membership_is_join(event: &neutrino_event::Event) -> bool {
    event.content_str("membership").as_deref() == Some("join")
}

/// Parse repeated `?via=` (or the pre-1.12 alias `?server_name=`) query values
/// into resident-server candidates. `via` superseded `server_name` in Matrix
/// v1.12; we advertise v1.16, so ruma clients send `via` — accept both.
/// Tolerates a percent-encoded port colon (`%3A`) — the common client encoding;
/// other escapes are left as-is (server names are host[:port], rarely encoded).
pub(crate) fn parse_server_names(raw: Option<&str>) -> Vec<OwnedServerName> {
    let Some(raw) = raw else {
        return Vec::new();
    };
    raw.split('&')
        .filter_map(|pair| {
            let (key, val) = pair.split_once('=')?;
            if key != "via" && key != "server_name" {
                return None;
            }
            let decoded = val.replace("%3A", ":").replace("%3a", ":");
            OwnedServerName::try_from(decoded.as_str()).ok()
        })
        .collect()
}
