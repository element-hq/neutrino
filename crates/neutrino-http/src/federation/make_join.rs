//! `GET /_matrix/federation/v1/make_join/{roomId}/{userId}` — the first half of
//! the federated join handshake, where **we are the resident** server.
//!
//! We return an unsigned `m.room.member` (`membership: join`) *template* built
//! on the room's current heads. The joining server completes it (filling
//! `origin_server_ts`, recomputing the reference-hash event id, signing it in
//! signed mode) and sends it back via `send_join`.
//!
//! Per MSC4242 the template carries `prev_events` (timeline forward
//! extremities) and `prev_state_events` (state-DAG forward extremities) but
//! **no `auth_events`** — those are server-computed at apply time, so the
//! joining server neither has nor needs the state DAG to produce a valid id.
//!
//! No `join_authorised_via_users_server` (restricted rooms are out of scope — a
//! `restricted` join rule is refused 403 here). The `X-Matrix` origin is
//! authenticated and must own the joining user (see handler).

use axum::{
    Json,
    extract::{Path, RawQuery, State},
    http::HeaderMap,
};
use neutrino_store::StateStore;
use ruma::{OwnedRoomId, OwnedUserId};
use serde::Serialize;
use serde_json::value::RawValue as RawJsonValue;

use crate::federation::{FedError, auth};
use crate::{AppState, Store, lock_app};
use neutrino_engine::RoomActorError;

/// `make_join` response: the membership-event `template` plus the room's
/// version. (MSC4242 `omit_members` / `partial_state` is out of scope, so no
/// extra fields.)
#[derive(Serialize)]
pub(crate) struct ResponseBody {
    /// The unsigned template event, wire-verbatim (`Event.raw`).
    event: Box<RawJsonValue>,
    room_version: String,
}

/// # `GET /_matrix/federation/v1/make_join/{roomId}/{userId}`
///
/// Returns a join event template for a remote user.
///
/// 1. Parse `room_id` (400 JSON) + `user_id` (400 JSON).
/// 2. Negotiate the room version: the room must exist (else 404) and our
///    version must appear in the requester's `?ver=` list (else 400
///    `M_INCOMPATIBLE_ROOM_VERSION`).
/// 3. Join-rules pre-check against current state (banned ⇒ 403; invite-only or
///    knock and not invited ⇒ 403; `public` ⇒ allow; `restricted` ⇒ 403, out of
///    scope). Fail-fast only — `send_join`'s apply is authoritative.
/// 4. Build the `m.room.member`/`join` template on the current heads (no
///    persist) and return it with `room_version`.
pub(crate) async fn handle<S: Store>(
    State(state): State<AppState<S>>,
    Path((room_id, user_id)): Path<(String, String)>,
    headers: HeaderMap,
    RawQuery(raw_query): RawQuery,
) -> Result<Json<ResponseBody>, FedError> {
    let room_id = OwnedRoomId::try_from(room_id.as_str())
        .map_err(|_| FedError::BadRequest("invalid room_id"))?;
    let user_id = OwnedUserId::try_from(user_id.as_str())
        .map_err(|_| FedError::BadRequest("invalid user_id"))?;

    let (store, registry, our_name) = {
        let app = lock_app(&state);
        (
            app.store.clone(),
            app.room_registry.clone(),
            app.config.server_name.clone(),
        )
    };

    // A server may only request a join template for its own users — the
    // authenticated `X-Matrix` origin must own `user_id`.
    let origin = auth::authenticated_origin(&headers, &our_name)?;
    if origin != user_id.server_name() {
        return Err(FedError::Forbidden(
            "origin server does not own the joining user",
        ));
    }

    // (2) — room must exist, and the requester must offer its version.
    let room_version = store
        .get_room_version(&room_id)
        .await?
        .ok_or(FedError::RoomNotFound)?;
    if !ver_includes(raw_query.as_deref(), room_version.as_str()) {
        return Err(FedError::IncompatibleRoomVersion(
            room_version.as_str().to_owned(),
        ));
    }

    // (3) — join-rules gate.
    check_can_join(&*store, &room_id, &user_id).await?;

    // (4) — build the template on the current heads (read-only).
    let template = registry
        .build_event(
            &room_id,
            user_id.clone(),
            "m.room.member".to_owned(),
            Some(user_id.to_string()),
            serde_json::json!({ "membership": "join" }),
        )
        .await
        .map_err(map_build_err)?;

    Ok(Json(ResponseBody {
        event: template.raw.clone(),
        room_version: room_version.as_str().to_owned(),
    }))
}

/// True if the requester's repeated `?ver=` query includes `want` — the version
/// of the room being joined/left, which is the only version its template can be
/// built under. A wholly-absent `ver` defaults to `["1"]` per spec, which never
/// matches any version we host, so an absent `ver` is (correctly) incompatible.
/// make_join only: the spec defines no `ver` query for make_leave, which must
/// never gate on it.
pub(crate) fn ver_includes(raw: Option<&str>, want: &str) -> bool {
    let Some(raw) = raw else {
        return false;
    };
    raw.split('&').any(|pair| {
        let (key, val) = pair.split_once('=').unwrap_or((pair, ""));
        key == "ver" && val == want
    })
}

/// Join-rules pre-check. Reads the user's current member event once (ban +
/// invite) and the room's join rule. The out-of-scope `restricted` rules are
/// refused.
async fn check_can_join(
    store: &impl StateStore,
    room_id: &ruma::RoomId,
    user_id: &ruma::UserId,
) -> Result<(), FedError> {
    let member = store
        .current_state_event(room_id, "m.room.member", user_id.as_str())
        .await?;
    let membership = member.as_ref().and_then(|e| e.content_str("membership"));
    if membership.as_deref() == Some("ban") {
        return Err(FedError::Forbidden("user is banned from the room"));
    }

    let join_rule = store
        .current_state_event(room_id, "m.room.join_rules", "")
        .await?
        .and_then(|e| e.content_str("join_rule"))
        .unwrap_or_else(|| "invite".to_owned());

    match join_rule.as_str() {
        "public" => Ok(()),
        // Default, invite-only and knock: a currently-invited user may join —
        // and so may an already-`join`ed user (a re-`make_join`, e.g. after the
        // joining server lost its DB), matching auth rule 5.3.4 which the
        // authoritative apply at `send_join` enforces.
        "invite" | "knock" => {
            if matches!(membership.as_deref(), Some("invite") | Some("join")) {
                Ok(())
            } else {
                Err(FedError::Forbidden("you are not invited to this room"))
            }
        }
        // restricted rules are out of scope for this server.
        _ => Err(FedError::Forbidden(
            "this room's join rule is not supported",
        )),
    }
}

/// Map a `build_event` actor error onto the HTTP layer. `UnknownRoom` is a 404
/// (the room vanished between the version check and the build — a race);
/// anything else is internal. Shared with `make_leave` (same template-build
/// path).
pub(crate) fn map_build_err(err: RoomActorError) -> FedError {
    match err {
        RoomActorError::UnknownRoom => FedError::RoomNotFound,
        RoomActorError::Storage(e) => FedError::Storage(e),
        _ => FedError::Internal("could not build membership template"),
    }
}
