//! CSAPI `GET /_matrix/client/v3/rooms/{roomId}/event/{eventId}`.

use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use ruma::events::AnyTimelineEvent;
use ruma::events::room::member::MembershipState;
use ruma::serde::Raw;
use ruma::{OwnedEventId, OwnedRoomId};

use neutrino_event::event_view::ViewedEvent;
use neutrino_room::visibility::Viewer;
use neutrino_store::StorageError;

use crate::visibility::VisibleEvents;
use crate::{AppState, AuthUser, Store, error_response, lock_app};

const MEMBER_TYPE: &str = "m.room.member";

/// # `GET /_matrix/client/v3/rooms/{roomId}/event/{eventId}`
///
/// Gets a single event. An unknown event, one in another room, one withheld
/// from clients (rejected, or soft-failed while those are hidden), and one
/// hidden from the user by history visibility are all 404, so the response
/// does not reveal which applies.
pub(crate) async fn get_event<S: Store>(
    state: State<AppState<S>>,
    AuthUser(user): AuthUser,
    Path((room_id, event_id)): Path<(String, String)>,
) -> axum::response::Response {
    let rid = match OwnedRoomId::try_from(room_id) {
        Ok(r) => r,
        Err(e) => {
            return error_response(StatusCode::BAD_REQUEST, "M_INVALID_PARAM", &e.to_string());
        }
    };
    let eid = match OwnedEventId::try_from(event_id) {
        Ok(e) => e,
        Err(e) => {
            return error_response(StatusCode::BAD_REQUEST, "M_INVALID_PARAM", &e.to_string());
        }
    };
    // `world_readable` events are served to non-members, so non-membership is
    // judged by visibility rather than rejected up front.
    let store = lock_app(&state.0).store.clone();
    let internal = |e: StorageError| {
        error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "M_UNKNOWN",
            &e.to_string(),
        )
    };
    let member = match store
        .current_state_event(&rid, MEMBER_TYPE, user.as_str())
        .await
    {
        Ok(member) => member,
        Err(e) => return internal(e),
    };
    let event = match store.client_event(&rid, &eid).await {
        Ok(Some(event)) => event,
        Ok(None) => return not_found(),
        Err(e) => return internal(e),
    };
    let membership = member
        .as_ref()
        .and_then(|m| m.content_str("membership"))
        .map(|m| MembershipState::from(m.as_str()));
    let mut viewer = Viewer::for_user(user.clone(), membership.as_ref());
    // A user who left or was banned is judged as a member only up to their
    // departure.
    if let (Some(member), Some(MembershipState::Leave | MembershipState::Ban)) =
        (&member, &membership)
    {
        let positions = (
            store.event_stream_pos(&rid, &event.event_id).await,
            store.event_stream_pos(&rid, &member.event_id).await,
        );
        match positions {
            (Ok(Some(at)), Ok(Some(departure))) if at.signed() <= departure.signed() => {}
            (Ok(_), Ok(_)) => {
                viewer = Viewer::User {
                    id: user.clone(),
                    peeking: true,
                };
            }
            (Err(e), _) | (_, Err(e)) => return internal(e),
        }
    }
    let visible = match store.visible_to(viewer, vec![event]).await {
        Ok(events) => events,
        Err(e) => return internal(e),
    };
    match visible.first() {
        Some(event) => {
            let raw: Raw<AnyTimelineEvent> = ViewedEvent {
                event,
                viewer: &user,
            }
            .into();
            (StatusCode::OK, Json(raw)).into_response()
        }
        None => not_found(),
    }
}

fn not_found() -> axum::response::Response {
    error_response(StatusCode::NOT_FOUND, "M_NOT_FOUND", "Event not found.")
}

#[cfg(test)]
mod tests;
