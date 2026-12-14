//! `PUT /_matrix/federation/v1/send_knock/{roomId}/{eventId}` — the second half
//! of the federated knock handshake, where **we are the resident** server.
//!
//! As [`crate::federation::send_leave`], for an `m.room.member`/`knock`: the
//! knock is applied through the room actor and fanned out. The response's
//! `knock_room_state` is the stripped state the knocking server renders the
//! room from, since it holds no other state for it.

use axum::{Json, extract::State, extract::rejection::JsonRejection, http::HeaderMap};
use ruma::events::AnyStrippedStateEvent;
use ruma::serde::Raw;
use serde::Serialize;
use serde_json::value::RawValue as RawJsonValue;

use crate::federation::invite::stripped_room_state;
use crate::federation::{FedError, auth, co_sign_if_signed, map_apply_err};
use crate::{AppState, Store, lock_app};

/// `send_knock` response.
#[derive(Serialize)]
pub(crate) struct ResponseBody {
    knock_room_state: Vec<Raw<AnyStrippedStateEvent>>,
}

/// # `PUT /_matrix/federation/v1/send_knock/{roomId}/{eventId}`
///
/// Accepts a remote user's knock event. The `{roomId}`/`{eventId}` path
/// segments are IGNORED: the event body is authoritative for both.
pub(crate) async fn handle<S: Store>(
    State(state): State<AppState<S>>,
    headers: HeaderMap,
    body: Result<Json<Box<RawJsonValue>>, JsonRejection>,
) -> Result<Json<ResponseBody>, FedError> {
    let raw = body
        .map_err(|_| FedError::BadRequest("body is not valid JSON"))?
        .0;

    let version = {
        let store = lock_app(&state).store.clone();
        neutrino_engine::room_version_for_wire(store.as_ref(), &state.policy().versions, &raw)
            .await?
    };

    let event = match state.policy().admit_wire(raw, &version).await {
        Ok(neutrino_event::Wire::Valid(ev)) => ev,
        Ok(neutrino_event::Wire::Rejected(ev, defect)) => {
            tracing::warn!(event_id = %ev.event_id, %defect, "send_knock: refusing Wire::Rejected knock");
            return Err(FedError::BadRequest("malformed knock event"));
        }
        Err(e) => {
            tracing::warn!(error = %e, "send_knock: refusing unparseable knock");
            return Err(FedError::BadRequest("malformed knock event"));
        }
    };
    let room_id = event.room_id.clone();

    if event.event_type != "m.room.member" {
        return Err(FedError::BadRequest("event is not an m.room.member event"));
    }
    if event.content_str("membership").as_deref() != Some("knock") {
        return Err(FedError::BadRequest("membership is not knock"));
    }
    if event.state_key.as_deref() != Some(event.sender.as_str()) {
        return Err(FedError::BadRequest("state_key must equal sender"));
    }

    let (store, registry, our_name) = {
        let app = lock_app(&state);
        (
            app.store.clone(),
            app.room_registry.clone(),
            app.config.server_name.clone(),
        )
    };

    let origin = auth::authenticated_origin(&headers, &our_name)?;
    if origin != event.sender.server_name() {
        return Err(FedError::Forbidden(
            "origin server does not own the event sender",
        ));
    }

    let mut event = event;
    co_sign_if_signed(&state, &mut event.raw, &version)?;

    registry
        .apply_resident(&room_id, event)
        .await
        .map_err(map_apply_err)?;
    Ok(Json(ResponseBody {
        knock_room_state: stripped_room_state(&*store, &room_id, None).await,
    }))
}
