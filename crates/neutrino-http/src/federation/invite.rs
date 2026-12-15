//! `PUT /_matrix/federation/v2/invite/{roomId}/{eventId}` — inbound federated
//! invite, where **we host the invited user**.
//!
//! A remote resident server invites one of our local users to a room. The
//! request body is the **v2 envelope** `{ event, room_version, invite_room_state }`
//! (the v2 endpoint wraps the PDU; v1's bare event is not accepted). The invite
//! is **out-of-band membership**: in the common case this server is not in the
//! room — no state at all, or stale state from an earlier membership — so the
//! event cannot go through `apply_pdu` (there is nothing current to auth it
//! against). Two dispositions, keyed on [`server_in_room`]:
//!
//! - **Server not in the room** (the common case): merge the envelope's
//!   `invite_room_state` into the event's `unsigned`, then store it via
//!   [`OobMembershipStore::put_oob_membership`]. That stripped state is what
//!   sync renders the room from.
//! - **Server in the room** (the inviting server may not realise we're
//!   resident — *not* an error): stage the event
//!   and let the per-room worker integrate it through `apply_pdu` like any
//!   inbound PDU (auth + state-res + persist), so it becomes normal
//!   `current_state` rather than a redundant out-of-band stub.
//!
//! Response is `{ event }` — our copy of the invite event, co-signed in signed
//! mode.
//!
//! Requires an authenticated `X-Matrix` origin (network-attested — see
//! [`crate::federation::auth`]). Unlike send_join/leave it does NOT require
//! `origin == sender.server` on the hosted-room path (an invite may be authored
//! by a local user yet arrive over federation, and apply_pdu is authoritative
//! there); the out-of-band path, which has no state to auth against, DOES
//! require it. The invite event's
//! `sender` domain is the staged row's gap-fill fetch target.

use axum::{
    Json,
    extract::State,
    extract::rejection::JsonRejection,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use neutrino_store::{OobWrite, StateStore};
use ruma::events::AnyStrippedStateEvent;
use ruma::serde::Raw;
use ruma::{OwnedRoomId, OwnedUserId, RoomId, UserId};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue as RawJsonValue;
use serde_json::{Value, json};
use tokio::sync::watch;
use tracing::{debug, warn};

use crate::federation::client::FederationClientError;
use crate::federation::{FedError, auth, co_sign_if_signed};
use crate::{AppState, Store, error_response, lock_app};
use neutrino_engine::reconcile::server_in_room;
use neutrino_engine::{RoomActorError, stage_and_poke};

/// v2 `/invite` request envelope: the PDU plus the room version and an optional
/// stripped `invite_room_state` for the invitee to render the room. The v2
/// endpoint wraps the event in this envelope (v1 sent the bare event); we parse
/// the envelope and merge `invite_room_state` into the event's `unsigned` so the
/// sync invite path (which reads `unsigned.invite_room_state`) surfaces it.
#[derive(Deserialize)]
pub(crate) struct InviteRequestBody {
    event: Box<RawJsonValue>,
    room_version: String,
    #[serde(default)]
    invite_room_state: Vec<Box<RawJsonValue>>,
}

/// `/invite/v2` response: `{ event }` — our copy of the invite event.
#[derive(Serialize)]
pub(crate) struct ResponseBody {
    event: Box<RawJsonValue>,
}

/// # `PUT /_matrix/federation/v2/invite/{roomId}/{eventId}`
///
/// Accepts an invite for a local user from another server.
///
/// The `{roomId}`/`{eventId}` path segments are IGNORED: the event body is
/// authoritative for both (the event id is recomputed from the reference hash,
/// never read), so a transport is free to compress/elide them and send
/// placeholder segments.
pub(crate) async fn handle<S: Store>(
    State(state): State<AppState<S>>,
    headers: HeaderMap,
    body: Result<Json<InviteRequestBody>, JsonRejection>,
) -> Result<Json<ResponseBody>, FedError> {
    let body = body
        .map_err(|_| FedError::BadRequest("body is not the v2 invite envelope"))?
        .0;

    // Version negotiation: the envelope states the room's version, and we can
    // only name (or render) an invite to a room whose version we speak. An
    // out-of-band invite has no room state here, so the envelope is the only
    // source — which is why the version rides the v2 envelope at all.
    let version = state
        .policy()
        .versions
        .get(&body.room_version)
        .cloned()
        .ok_or_else(|| {
            FedError::IncompatibleRoomVersion(
                state
                    .policy()
                    .versions
                    .default_for_new_rooms()
                    .id
                    .to_owned(),
            )
        })?;

    // Merge the envelope's `invite_room_state` into the event's `unsigned` (the
    // sync invite path reads it from there). `unsigned` is outside the reference
    // hash, so this leaves the computed event_id unchanged.
    let raw = merge_stripped_state(body.event, "invite_room_state", body.invite_room_state);

    // Parse + compute the event id. `auth_events` start empty — they are
    // never on the v12 wire. A `Wire::Rejected` invite (state-independent
    // rule failure) is refused outright: neither branch below has any use
    // for a condemned invite — the hosted branch would just persist a
    // rejected row nobody reads, and the OOB branch must never surface an
    // invalid stub to sync.
    let event = match state.policy().admit_wire(raw, &version).await {
        Ok(neutrino_event::Wire::Valid(ev)) => ev,
        Ok(neutrino_event::Wire::Rejected(ev, defect)) => {
            tracing::warn!(event_id = %ev.event_id, %defect, "invite: refusing Wire::Rejected invite");
            return Err(FedError::BadRequest("malformed invite event"));
        }
        Err(e) => {
            tracing::warn!(error = %e, "invite: refusing unparseable invite");
            return Err(FedError::BadRequest("malformed invite event"));
        }
    };

    let room_id = event.room_id.clone();

    // Structural validation (spec §invite). The X-Matrix origin is authenticated below; the origin==sender
    // constraint is imposed only on the out-of-band path (see below).
    if event.event_type != "m.room.member" {
        return Err(FedError::BadRequest("event is not an m.room.member event"));
    }
    if event.content_str("membership").as_deref() != Some("invite") {
        return Err(FedError::BadRequest("membership is not invite"));
    }
    // The invited user is the `state_key`; it MUST be one of our local users —
    // we have no business storing an invite addressed to another server's user.
    let invited: OwnedUserId = event
        .state_key
        .as_deref()
        .ok_or(FedError::BadRequest("invite is missing a state_key"))?
        .parse()
        .map_err(|_| FedError::BadRequest("state_key is not a valid user id"))?;

    let (store, worker_poke, our_server) = {
        let app = lock_app(&state);
        (
            app.store.clone(),
            app.worker_poke.clone(),
            app.config.server_name.clone(),
        )
    };

    if our_server != invited.server_name().as_str() {
        return Err(FedError::BadRequest(
            "invited user is not local to this server",
        ));
    }

    // Require an authenticated `X-Matrix` origin (rejects a missing header or a
    // peer impersonating us). For a room we host, `apply_pdu` is the authoritative
    // gate and the inviter may legitimately be a local user, so we do not also
    // require `origin == sender.server` there. The OOB branch below has no room
    // state to auth against, so it imposes that check itself.
    let caller = auth::authenticated_origin(&headers, &our_server)?;

    // Co-sign (signed deployments): the invited server's signature is what the
    // round-trip exists to collect — it rides both the copy we keep (hosted
    // stage / OOB stub) and the response copy the inviter persists and fans
    // out. No-op on a trusted network. Event id unchanged.
    let mut event = event;
    co_sign_if_signed(&state, &mut event.raw, &version)?;

    // Keep the wire bytes for the response before either path moves `event`.
    let event_raw = event.raw.clone();

    if !server_in_room(&*store, &room_id, invited.server_name()).await? {
        // Out-of-band: no room state to auth against, and apply_pdu never runs, so
        // the network-attested origin MUST own the invite's sender (the inviting
        // server) — otherwise an authenticated peer could plant a stub with a
        // forged inviter, which sync would surface to the local user verbatim.
        if caller != event.sender.server_name() {
            return Err(FedError::Forbidden(
                "origin server does not own the invite sender",
            ));
        }
        // Store the stub so sync can surface the invite from its
        // `unsigned.invite_room_state`. Refused if we joined since the check
        // above, in which case the invite is staged below.
        if store
            .put_oob_membership(&room_id, &invited, &event, version.id, None)
            .await?
            == OobWrite::Written
        {
            return Ok(Json(ResponseBody { event: event_raw }));
        }
    }

    // We are in the room: integrate the invite as a normal inbound PDU. The
    // worker auth-checks + state-resolves + persists it (gap-filling its
    // ancestry if needed), so it lands in `current_state`. Origin = the
    // invite's sender domain (the worker's gap-fill fetch target).
    let origin = event.sender.server_name().to_owned();
    stage_and_poke(
        &*store,
        &worker_poke,
        &origin,
        &room_id,
        std::slice::from_ref(&event),
    )
    .await?;

    Ok(Json(ResponseBody { event: event_raw }))
}

// ── Outbound: we are the resident inviting a remote user ──────────────────────

/// Current-state types worth giving an invitee or knocker to render the room
/// with (spec `invite_room_state` / `knock_room_state`). A curated subset; an
/// invite adds the inviter's member event separately.
const STRIPPED_STATE_TYPES: &[&str] = &[
    "m.room.create",
    "m.room.join_rules",
    "m.room.canonical_alias",
    "m.room.avatar",
    "m.room.name",
    "m.room.encryption",
    "m.room.topic",
];

/// A waiter's handle onto an in-flight outbound invite: `changed()` errors once
/// the invite has been committed or abandoned.
pub(crate) type InviteWatch = watch::Receiver<()>;

/// Registers an outbound invite in `App::invites` for as long as it lives.
///
/// The invitee's server offers the invite to its user as soon as it answers
/// `/invite`, but we commit it only once that answer arrives; over a slow link
/// the invitee's `make_join` can arrive in between. `make_join` waits on the
/// registered [`InviteWatch`] so that join is judged against the committed
/// invite rather than refused.
struct PendingInvite<S: Store> {
    state: AppState<S>,
    key: (OwnedRoomId, OwnedUserId),
    watch: InviteWatch,
    _settled: watch::Sender<()>,
}

impl<S: Store> PendingInvite<S> {
    fn register(state: &AppState<S>, room_id: &RoomId, invitee: &UserId) -> Self {
        let (settled, watch) = watch::channel(());
        let key = (room_id.to_owned(), invitee.to_owned());
        lock_app(state).invites.insert(key.clone(), watch.clone());
        Self {
            state: state.clone(),
            key,
            watch,
            _settled: settled,
        }
    }
}

impl<S: Store> Drop for PendingInvite<S> {
    fn drop(&mut self) {
        let mut app = lock_app(&self.state);
        // A concurrent invite of the same user may have replaced our entry.
        if app
            .invites
            .get(&self.key)
            .is_some_and(|w| w.same_channel(&self.watch))
        {
            app.invites.remove(&self.key);
        }
    }
}

/// Outbound CSAPI `/invite` of a **remote** user: **federate-then-persist,
/// atomic, non-durable** (the client is the retry mechanism — no outbox). Build
/// a candidate invite off current heads (not persisted) → `PUT /invite/v2` to
/// the invitee's server → on 200, commit the returned event through
/// `apply_resident` (persist + distribute to the *other* room servers; the
/// invitee already has it from the handshake, and invites are excluded from
/// transaction broadcast) → 200. Any failure persists nothing, so 200 OK ⟺ the
/// invitee server acked AND it's persisted AND propagating.
pub(crate) async fn federated_invite<S: Store>(
    state: &AppState<S>,
    sender: OwnedUserId,
    room_id: &RoomId,
    target: &UserId,
    reason: Option<String>,
) -> Response {
    let (store, registry, policy, client) = {
        let app = lock_app(state);
        (
            app.store.clone(),
            app.room_registry.clone(),
            app.policy.clone(),
            app.fed_client.clone(),
        )
    };

    // 1. Build the candidate on the room's current heads — read-only, NOT
    //    persisted. Auth (can the inviter invite?) is deferred to the commit
    //    (`apply_resident`); a build failure / unknown room surfaces now.
    let mut content = json!({ "membership": "invite" });
    if let Some(r) = &reason {
        content["reason"] = json!(r);
    }
    let candidate = match registry
        .build_event(
            room_id,
            sender.clone(),
            "m.room.member".to_owned(),
            Some(target.to_string()),
            content,
        )
        .await
    {
        Ok(ev) => ev,
        Err(RoomActorError::UnknownRoom) => {
            return error_response(StatusCode::NOT_FOUND, "M_NOT_FOUND", "Not a known room");
        }
        Err(e) => {
            return error_response(StatusCode::BAD_REQUEST, "M_INVALID_PARAM", &e.to_string());
        }
    };

    // 2. Federate to the invitee's server (the target's domain — a v12 room id
    //    carries no server) as the v2 envelope: the bare candidate event +
    //    room_version + stripped `invite_room_state` (the peer merges the latter
    //    into the event's `unsigned` for its sync to render).
    // The room's version: it goes on the wire in the v2 envelope, and it names
    // the event the invitee hands back. The candidate above was built under it
    // too (the room actor holds it).
    let version = match neutrino_engine::room_version(&*store, &policy.versions, room_id).await {
        Ok(v) => v,
        Err(neutrino_engine::VersionError::UnknownRoom) => {
            return error_response(StatusCode::NOT_FOUND, "M_NOT_FOUND", "Not a known room");
        }
        Err(e) => {
            return error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "M_UNKNOWN",
                &e.to_string(),
            );
        }
    };
    let irs = stripped_room_state(&*store, room_id, Some(&sender)).await;
    let _pending = PendingInvite::register(state, room_id, target);
    let returned = match client
        .invite(
            target.server_name(),
            room_id,
            &candidate.event_id,
            &candidate.raw,
            version.id,
            &irs,
        )
        .await
    {
        Ok(resp) => resp.event,
        // The invitee server refused (e.g. 403 from its own checks). Map 403 →
        // 403, anything else → 502; persist nothing either way. (The client has
        // already logged the peer's response body alongside this status.)
        Err(FederationClientError::Status(code, _)) => {
            warn!(dest = %target.server_name(), %room_id, status = code, "outbound invite: invitee server rejected the invite");
            let (status, errcode) = if code == StatusCode::FORBIDDEN.as_u16() {
                (StatusCode::FORBIDDEN, "M_FORBIDDEN")
            } else {
                (StatusCode::BAD_GATEWAY, "M_UNKNOWN")
            };
            return error_response(status, errcode, "invitee server rejected the invite");
        }
        // Transport failure (connection refused, DNS, timeout, TLS) or an
        // unparseable response — propagated from the client `?` and logged
        // nowhere else, so surface the underlying cause here.
        Err(e) => {
            warn!(dest = %target.server_name(), %room_id, error = %e, "outbound invite: federation request to the invitee's server failed");
            return error_response(
                StatusCode::BAD_GATEWAY,
                "M_UNKNOWN",
                "could not reach the invitee's server",
            );
        }
    };

    // 3. Commit through the resident apply path (persist + distribute). Validate
    //    the peer returned *our* event (same reference hash) — it can't swap in a
    //    different one. `unsigned.invite_room_state` rides along harmlessly (it
    //    is outside the hash and never read for a remote member).
    let returned_event = match policy.admit_wire(returned, &version).await {
        // `Wire::Valid` with our reference hash: byte-identical to what we
        // sent (a `Rejected` variant with the same id is impossible — our
        // candidate came from `EventBuilder`, which validates).
        Ok(neutrino_event::Wire::Valid(ev)) if ev.event_id == candidate.event_id => ev,
        // The peer handed back a *different* (or condemned) event than we
        // sent — a swap attempt worth a distinct log line, not just a parse
        // failure.
        Ok(wire) => {
            let ev = wire.event();
            warn!(dest = %target.server_name(), %room_id, expected = %candidate.event_id, returned = %ev.event_id, "outbound invite: invitee server returned a different event id");
            return error_response(
                StatusCode::BAD_GATEWAY,
                "M_UNKNOWN",
                "invitee server returned an unexpected event",
            );
        }
        Err(e) => {
            warn!(dest = %target.server_name(), %room_id, error = %e, "outbound invite: invitee server returned an unparseable event");
            return error_response(
                StatusCode::BAD_GATEWAY,
                "M_UNKNOWN",
                "invitee server returned an unexpected event",
            );
        }
    };
    // On a Signed deployment the whole round-trip exists to collect the
    // invited server's co-signature — require it before committing, or a
    // buggy/hostile invitee could hand back our own singly-signed event and
    // we would distribute an invite its server never endorsed.
    if let neutrino_event::EventSecurity::Signed { resolver, .. } = &policy.security
        && let Err(e) = neutrino_event::verify_event_signed_by(
            &returned_event,
            target.server_name().as_str(),
            resolver.as_ref(),
            &version,
        )
        .await
    {
        warn!(dest = %target.server_name(), %room_id, error = %e, "outbound invite: returned event lacks the invitee server's co-signature");
        return error_response(
            StatusCode::BAD_GATEWAY,
            "M_UNKNOWN",
            "invitee server did not co-sign the invite",
        );
    }

    match registry.apply_resident(room_id, returned_event).await {
        Ok(()) => (StatusCode::OK, Json(json!({}))).into_response(),
        Err(RoomActorError::Rejected) => error_response(
            StatusCode::FORBIDDEN,
            "M_FORBIDDEN",
            "you do not have permission to invite this user",
        ),
        Err(RoomActorError::UnknownRoom) => {
            error_response(StatusCode::NOT_FOUND, "M_NOT_FOUND", "Not a known room")
        }
        Err(e) => error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "M_UNKNOWN",
            &e.to_string(),
        ),
    }
}

/// Build stripped room state (`invite_room_state` / `knock_room_state`) from
/// current room state: the curated rendering types plus `member`'s member
/// event, if given, each reduced to a StrippedStateEvent (`type` / `state_key` / `sender`
/// / `content`). Re-stripped here on egress rather than trusting any stored
/// stripped form.
pub(crate) async fn stripped_room_state(
    store: &impl StateStore,
    room_id: &RoomId,
    member: Option<&UserId>,
) -> Vec<Raw<AnyStrippedStateEvent>> {
    let Ok(state) = store.current_room_state(room_id).await else {
        warn!(%room_id, "stripped room state: could not read current room state; sending an empty room preview");
        return Vec::new();
    };
    let mut out = Vec::new();
    for ((event_type, state_key), ev) in &state {
        let keep = STRIPPED_STATE_TYPES.contains(&event_type.as_str())
            || (event_type == "m.room.member"
                && member.is_some_and(|m| state_key.as_str() == m.as_str()));
        if !keep {
            continue;
        }
        if let Ok(stripped) = Raw::<AnyStrippedStateEvent>::try_from(ev) {
            out.push(stripped);
        } else {
            debug!(%room_id, %event_type, %state_key, "stripped room state: could not strip event; omitting from the room preview");
        }
    }
    out
}

/// Merge stripped room state (the v2 invite envelope's `invite_room_state`, or
/// a `send_knock` response's `knock_room_state`) into the event's
/// `unsigned.{key}`, where the sync path reads it. `unsigned` is outside the
/// reference hash, so this does not change the computed event id. An empty
/// `irs` is a no-op — the event is returned untouched (preserving any
/// `unsigned` the sender already set). Any JSON fault degrades to the original
/// event (the membership still works, just without a room preview) rather
/// than failing the request.
pub(crate) fn merge_stripped_state(
    event: Box<RawJsonValue>,
    key: &str,
    irs: Vec<Box<RawJsonValue>>,
) -> Box<RawJsonValue> {
    if irs.is_empty() {
        return event;
    }
    let Ok(mut v) = serde_json::from_str::<Value>(event.get()) else {
        debug!(
            key,
            "stripped state merge skipped: event body is not valid JSON"
        );
        return event;
    };
    let Some(obj) = v.as_object_mut() else {
        debug!(
            key,
            "stripped state merge skipped: event body is not a JSON object"
        );
        return event;
    };
    let arr: Vec<Value> = irs
        .iter()
        .filter_map(|r| serde_json::from_str::<Value>(r.get()).ok())
        .collect();
    let unsigned = obj
        .entry("unsigned")
        .or_insert_with(|| Value::Object(Default::default()));
    if let Some(uobj) = unsigned.as_object_mut() {
        uobj.insert(key.to_owned(), Value::Array(arr));
    }
    RawJsonValue::from_string(v.to_string()).unwrap_or(event)
}
