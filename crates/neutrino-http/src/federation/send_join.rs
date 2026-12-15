//! `PUT /_matrix/federation/v2/send_join/{roomId}/{eventId}` — the second half
//! of the federated join handshake, where **we are the resident** server.
//!
//! The joining server sends the completed `m.room.member`/`join` event. We
//! validate its shape, apply it through the room actor (auth + state-res +
//! persist), fan it out to the other servers in the room (our **distribution
//! duty** — the joiner delivered it only to us), and reply with the room state
//! the joiner needs.
//!
//! ## MSC4242 response
//!
//! Room version 12 + MSC4242 ⇒ the response is `{ state_dag, timeline, event }`
//! and **never** `auth_chain` / `state` / `servers_in_room`:
//! - `state_dag` — the entire state DAG (every state event reachable via
//!   `prev_state_events` from the current state-DAG heads back to the create
//!   event), wire-verbatim so the joiner can recompute reference hashes and run
//!   state resolution itself. No size cap (a large room must still be joinable).
//! - `timeline` — the most recent timeline events the joiner may see under
//!   the room's history visibility, so the joiner has context.
//! - `event` — our copy of the membership event, co-signed in signed mode.
//!
//! Idempotent: a re-sent `send_join` (our response was lost) re-applies the
//! same join as a no-op and we simply rebuild and return the state again.

use axum::{Json, extract::State, extract::rejection::JsonRejection, http::HeaderMap};
use neutrino_event::JOIN_AUTHORISER_FIELD;
use neutrino_store::{DagStore, EventStore};
use ruma::{EventId, OwnedEventId, OwnedServerName, OwnedUserId};
use serde::Serialize;
use serde_json::value::RawValue as RawJsonValue;

use crate::federation::make_join::authoriser;
use crate::federation::{FedError, auth, co_sign_if_signed, map_apply_err};
use crate::{AppState, Store, lock_app};
use neutrino_room::join_authorisation::AuthoriserChoice;

/// Recent timeline events to consider for the `send_join` response, before
/// history-visibility filtering. The joiner backfills deeper history lazily via
/// `/backfill`; this only needs a little context.
const TIMELINE_LIMIT: usize = 20;

/// `send_join` (v2) response — MSC4242 shape. See the module docs.
#[derive(Serialize)]
pub(crate) struct ResponseBody {
    /// Every state event in the room's state DAG, wire-verbatim, in no
    /// particular order (the joiner toposorts via `prev_state_events`).
    state_dag: Vec<Box<RawJsonValue>>,
    /// Recent timeline events, wire-verbatim, newest-first.
    timeline: Vec<Box<RawJsonValue>>,
    /// Our copy of the membership event.
    event: Box<RawJsonValue>,
}

/// # `PUT /_matrix/federation/v2/send_join/{roomId}/{eventId}`
///
/// Accepts a remote user's join event and returns the room's state.
///
/// The `{roomId}`/`{eventId}` path segments are IGNORED: the event body is
/// authoritative for both (the event id is recomputed from the reference hash,
/// never read), so a transport is free to compress/elide them and send
/// placeholder segments.
pub(crate) async fn handle<S: Store>(
    State(state): State<AppState<S>>,
    headers: HeaderMap,
    body: Result<Json<Box<RawJsonValue>>, JsonRejection>,
) -> Result<Json<ResponseBody>, FedError> {
    let raw = body
        .map_err(|_| FedError::BadRequest("body is not valid JSON"))?
        .0;

    let (store, registry, our_name) = {
        let app = lock_app(&state);
        (
            app.store.clone(),
            app.room_registry.clone(),
            app.config.server_name.clone(),
        )
    };

    // The join names itself under the version of the room it joins, so the
    // version has to be resolved from the room *before* the event can be
    // parsed. The `{roomId}` path segment is not trusted for this (it is
    // ignored by contract); the room the event itself claims is.
    let version =
        neutrino_engine::room_version_for_wire(store.as_ref(), &state.policy().versions, &raw)
            .await?;

    // Co-sign (signed deployments) before admission: a join naming one of our
    // users as authoriser passes rule 5.2 only with our signature. The copy we
    // persist + fan out AND the response copy the joiner keeps both carry the
    // two signatures; a join refused below is discarded with ours on it.
    let mut raw = raw;
    co_sign_if_signed(&state, &mut raw, &version)?;

    // Parse + compute the event id from the reference hash. `auth_events`
    // start empty — apply_pdu is their sole authority. Resident membership
    // follows the *local* reject policy (refused, never persisted), so a
    // `Wire::Rejected` join is a 400 like any other malformed event.
    let event = match state.policy().admit_wire(raw, &version).await {
        Ok(neutrino_event::Wire::Valid(ev)) => ev,
        Ok(neutrino_event::Wire::Rejected(ev, defect)) => {
            tracing::warn!(event_id = %ev.event_id, %defect, "send_join: refusing Wire::Rejected join");
            return Err(FedError::BadRequest("malformed join event"));
        }
        Err(e) => {
            tracing::warn!(error = %e, "send_join: refusing unparseable join");
            return Err(FedError::BadRequest("malformed join event"));
        }
    };
    let room_id = event.room_id.clone();

    // Structural validation (spec §send_join). The sender-on-origin check is
    // enforced below via the network-attested `X-Matrix` origin. apply_resident
    // remains the real auth.
    if event.event_type != "m.room.member" {
        return Err(FedError::BadRequest("event is not an m.room.member event"));
    }
    if event.content_str("membership").as_deref() != Some("join") {
        return Err(FedError::BadRequest("membership is not join"));
    }
    if event.state_key.as_deref() != Some(event.sender.as_str()) {
        return Err(FedError::BadRequest("state_key must equal sender"));
    }

    // A server may only send_join its own user's membership event — the
    // authenticated origin must own the event's sender. Cheap pre-filter;
    // apply_resident's auth rules remain authoritative.
    let origin = auth::authenticated_origin(&headers, &our_name)?;
    if origin != event.sender.server_name() {
        return Err(FedError::Forbidden(
            "origin server does not own the event sender",
        ));
    }

    // A join naming an authoriser carries our signature (rule 5.2) as our
    // promise that the user meets the join rule and the authoriser can invite,
    // so the authoriser must be ours and the promise is re-judged here rather
    // than trusted from make_join. A join that needs no authoriser (the user
    // is already joined or invited, as on a re-sent send_join, or the room is
    // not restricted) passes rule 5.3 regardless of the named user.
    if let Some(named) = event.content_str(JOIN_AUTHORISER_FIELD) {
        let our_server = OwnedServerName::try_from(our_name.as_str())
            .map_err(|_| FedError::Internal("this server's name is not a valid server name"))?;
        let named = named
            .parse::<OwnedUserId>()
            .ok()
            .filter(|a| a.server_name() == our_server)
            .ok_or(FedError::BadRequest(
                "join is not authorised by a user on this server",
            ))?;
        let choice = AuthoriserChoice::Named(&named);
        authoriser(&*store, &room_id, &event.sender, &our_server, choice).await?;
    }

    // Keep the wire bytes for the response `event` field before the apply
    // consumes the parsed event.
    let event_raw = event.raw.clone();

    // Apply through the resident path: accept ⇒ persisted + fanned out; reject
    // ⇒ 403; idempotent re-send ⇒ Ok. (`apply_resident` enqueues the fan-out.)
    registry
        .apply_resident(&room_id, event)
        .await
        .map_err(map_apply_err)?;

    // Build the MSC4242 response from the post-apply state.
    let (timeline_fes, state_fes) = store
        .forward_extremities(&room_id)
        .await?
        .ok_or(FedError::RoomNotFound)?;
    let state_dag = collect_state_dag(&*store, &room_id, &state_fes).await?;
    let timeline_refs: Vec<&EventId> = timeline_fes.iter().map(|id| id.as_ref()).collect();
    let timeline = crate::federation::events_before_raw(
        &*store,
        &room_id,
        &timeline_refs,
        TIMELINE_LIMIT,
        &origin,
    )
    .await?;

    Ok(Json(ResponseBody {
        state_dag,
        timeline,
        event: event_raw,
    }))
}

/// The entire state DAG: the current state-DAG heads (`state_fes`) plus every
/// state event reachable from them via `prev_state_events`, back to create.
/// `missing_events(state_dag=true)` walks the ancestry and excludes the seeds,
/// so the heads themselves are fetched separately. No `limit` (whole DAG).
async fn collect_state_dag(
    store: &(impl DagStore + EventStore),
    room_id: &ruma::RoomId,
    state_fes: &std::collections::BTreeSet<OwnedEventId>,
) -> Result<Vec<Box<RawJsonValue>>, FedError> {
    let fe_refs: Vec<&EventId> = state_fes.iter().map(|id| id.as_ref()).collect();
    let mut events = store.get_events(&fe_refs).await?;
    let no_boundary: &[&EventId] = &[];
    let ancestry = store
        .missing_events(room_id, &fe_refs, no_boundary, usize::MAX, true)
        .await?;
    events.extend(ancestry);
    Ok(events.into_iter().map(|e| e.raw).collect())
}
