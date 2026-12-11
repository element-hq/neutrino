//! `GET /_matrix/federation/v1/make_knock/{roomId}/{userId}` — the first half of
//! the federated knock handshake, where **we are the resident** server.
//!
//! Like [`crate::federation::make_join`]: the requester must offer the room's
//! version in `?ver=`, and the template is an `m.room.member`/`knock` event on
//! the current heads with `prev_events` + `prev_state_events` and no
//! `auth_events`. Nothing is persisted.

use axum::{
    Json,
    extract::{Path, RawQuery, State},
    http::HeaderMap,
};
use neutrino_store::StateStore;
use ruma::{OwnedRoomId, OwnedUserId};
use serde::Serialize;
use serde_json::json;
use serde_json::value::RawValue as RawJsonValue;

use crate::federation::make_join::{map_build_err, ver_includes};
use crate::federation::{FedError, auth};
use crate::{AppState, Store, lock_app};

/// `make_knock` response: the knock-event `template` plus the room's version.
#[derive(Serialize)]
pub(crate) struct ResponseBody {
    /// The unsigned knock template, wire-verbatim (`Event.raw`).
    event: Box<RawJsonValue>,
    room_version: String,
}

/// # `GET /_matrix/federation/v1/make_knock/{roomId}/{userId}`
///
/// Returns a knock event template for a remote user. The knock pre-check is
/// fail-fast only; `send_knock`'s apply is authoritative.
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

    let origin = auth::authenticated_origin(&headers, &our_name)?;
    if origin != user_id.server_name() {
        return Err(FedError::Forbidden(
            "origin server does not own the knocking user",
        ));
    }

    let room_version = store
        .get_room_version(&room_id)
        .await?
        .ok_or(FedError::RoomNotFound)?;
    if !ver_includes(raw_query.as_deref(), room_version.as_str()) {
        return Err(FedError::IncompatibleRoomVersion(
            room_version.as_str().to_owned(),
        ));
    }

    check_can_knock(&*store, &room_id, &user_id).await?;

    let template = registry
        .build_event(
            &room_id,
            user_id.clone(),
            "m.room.member".to_owned(),
            Some(user_id.to_string()),
            json!({ "membership": "knock" }),
        )
        .await
        .map_err(map_build_err)?;

    Ok(Json(ResponseBody {
        event: template.raw.clone(),
        room_version: room_version.as_str().to_owned(),
    }))
}

/// Auth rule 5.7 against current state: the join rule must be `knock` (or
/// `knock_restricted`), and the user must not be banned, invited or joined.
async fn check_can_knock(
    store: &impl StateStore,
    room_id: &ruma::RoomId,
    user_id: &ruma::UserId,
) -> Result<(), FedError> {
    let join_rule = store
        .current_state_event(room_id, "m.room.join_rules", "")
        .await?
        .and_then(|e| e.content_str("join_rule"));
    if !matches!(join_rule.as_deref(), Some("knock" | "knock_restricted")) {
        return Err(FedError::Forbidden("this room does not accept knocks"));
    }
    let membership = store
        .current_state_event(room_id, "m.room.member", user_id.as_str())
        .await?
        .and_then(|e| e.content_str("membership"));
    match membership.as_deref() {
        Some("ban") => Err(FedError::Forbidden("user is banned from the room")),
        Some("invite") => Err(FedError::Forbidden("user is already invited")),
        Some("join") => Err(FedError::Forbidden("user is already in the room")),
        _ => Ok(()),
    }
}
