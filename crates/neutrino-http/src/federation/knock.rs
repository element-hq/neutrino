//! Outbound federated knock (knocking-server side).
//!
//! When a local user knocks on a room this server is not in, the CSAPI
//! `/knock` handler delegates here. Against each candidate resident in turn we
//! run `make_knock` → complete → `send_knock`, then store the knock as an
//! out-of-band membership carrying the resident's `knock_room_state` in its
//! `unsigned`, which is what sync renders the room from. The template is
//! completed, never echoed (see [`complete_template_with_content`]).

use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use neutrino_event::{Event, EventPolicy, RoomVersion};
use ruma::events::AnyStrippedStateEvent;
use ruma::events::room::member::{MembershipState, RoomMemberEventContent};
use ruma::{OwnedServerName, OwnedUserId, RoomId, ServerName, UserId};
use serde_json::json;
use serde_json::value::RawValue as RawJsonValue;
use std::sync::Arc;
use tracing::warn;

use crate::federation::client::{FederationClient, FederationClientError};
use crate::federation::invite::merge_stripped_state;
use crate::federation::{complete_template_with_content, parse_membership_template};
use crate::{AppState, Store, error_response, lock_app};

/// Why one candidate's knock handshake failed. Declared in increasing
/// precedence: across candidates the greatest is reported to the client.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
enum KnockFailure {
    /// Transport, a 5xx, an unusable template: says nothing about the room.
    Gateway(String),
    /// The resident does not know the room (a `404`).
    NotFound,
    /// The resident speaks none of the room versions we offered (a `400` to
    /// `make_knock`).
    IncompatibleRoomVersion,
    /// The resident's auth refused the knock (a `403`).
    Forbidden,
}

impl From<FederationClientError> for KnockFailure {
    fn from(e: FederationClientError) -> Self {
        match e {
            FederationClientError::Status(403, _) => KnockFailure::Forbidden,
            FederationClientError::Status(404, _) => KnockFailure::NotFound,
            e => KnockFailure::Gateway(e.to_string()),
        }
    }
}

impl IntoResponse for KnockFailure {
    fn into_response(self) -> Response {
        match self {
            KnockFailure::Forbidden => error_response(
                StatusCode::FORBIDDEN,
                "M_FORBIDDEN",
                "resident refused the knock",
            ),
            KnockFailure::IncompatibleRoomVersion => error_response(
                StatusCode::BAD_REQUEST,
                "M_INCOMPATIBLE_ROOM_VERSION",
                "the room's version is not supported by this server",
            ),
            KnockFailure::NotFound => {
                error_response(StatusCode::NOT_FOUND, "M_NOT_FOUND", "room not found")
            }
            KnockFailure::Gateway(_) => error_response(
                StatusCode::BAD_GATEWAY,
                "M_UNKNOWN",
                "no resident server could be reached",
            ),
        }
    }
}

/// Knock on a room we are not in through `candidates`. Returns the CSAPI
/// `/knock` response: `200 {room_id}` once a resident accepted the knock, else
/// the most authoritative [`KnockFailure`] any candidate returned.
pub(crate) async fn federated_knock<S: Store>(
    state: &AppState<S>,
    user: OwnedUserId,
    room_id: &RoomId,
    candidates: &[OwnedServerName],
    reason: Option<&str>,
) -> Response {
    let (store, policy, client) = {
        let app = lock_app(state);
        (
            app.store.clone(),
            app.policy.clone(),
            app.fed_client.clone(),
        )
    };
    let mut content = RoomMemberEventContent::new(MembershipState::Knock);
    content.displayname = Some(crate::local_display_name(&*store).await);
    content.reason = reason.map(str::to_owned);

    let mut terminal = KnockFailure::Gateway(String::new());
    for dest in candidates {
        let (knock, version) =
            match try_knock_via(&client, &policy, dest, room_id, &user, &content).await {
                Ok(accepted) => accepted,
                Err(f) => {
                    warn!(%dest, %room_id, failure = ?f, "federated knock via candidate failed");
                    terminal = terminal.max(f);
                    continue;
                }
            };
        // A `ServerJoined` refusal means a local user joined meanwhile; the
        // resident applied the knock, so it reaches us through the room.
        return match store
            .put_oob_membership(room_id, &user, &knock, version.id, None)
            .await
        {
            Ok(_) => (StatusCode::OK, Json(json!({ "room_id": room_id }))).into_response(),
            Err(e) => error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "M_UNKNOWN",
                &e.to_string(),
            ),
        };
    }
    terminal.into_response()
}

/// One candidate's handshake. Returns the accepted knock, with the resident's
/// `knock_room_state` merged into its `unsigned`, and the room's version.
async fn try_knock_via(
    client: &FederationClient,
    policy: &EventPolicy,
    dest: &ServerName,
    room_id: &RoomId,
    user: &UserId,
    content: &RoomMemberEventContent,
) -> Result<(Event, Arc<RoomVersion>), KnockFailure> {
    let offered: Vec<&str> = policy.versions.ids().collect();
    let template = client
        .make_knock(dest, room_id, user, &offered)
        .await
        .map_err(|e| match e {
            FederationClientError::Status(400, _) => KnockFailure::IncompatibleRoomVersion,
            e => e.into(),
        })?;
    let version = policy
        .versions
        .get(&template.room_version)
        .cloned()
        .ok_or_else(|| KnockFailure::Gateway("resident room version is unsupported".to_owned()))?;
    let mut knock = parse_membership_template(&template.event, room_id, user)
        .and_then(|template| {
            complete_template_with_content(
                policy,
                &version,
                &template,
                room_id,
                user,
                content.clone(),
            )
        })
        .ok_or_else(|| KnockFailure::Gateway("could not complete the knock template".to_owned()))?;
    let resp = client
        .send_knock(dest, room_id, &knock.event_id, &knock.raw)
        .await?;
    let knock_room_state = resp
        .knock_room_state
        .into_iter()
        .filter(|s| is_stripped_state(dest, s))
        .collect();
    knock.raw = merge_stripped_state(knock.raw, "knock_room_state", knock_room_state);
    Ok((knock, version))
}

/// Whether a `knock_room_state` entry from `dest` parses as a stripped state
/// event. Sync passes the stored entries to the client verbatim, so one that
/// does not would fail the client's parse of the room.
fn is_stripped_state(dest: &ServerName, entry: &RawJsonValue) -> bool {
    let parsed = serde_json::from_str::<AnyStrippedStateEvent>(entry.get());
    if let Err(e) = &parsed {
        warn!(%dest, error = %e, "dropping malformed knock_room_state entry");
    }
    parsed.is_ok()
}
