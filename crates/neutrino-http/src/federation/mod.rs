//! Server-to-server (federation) HTTP handlers.
//!
//! Houses the inbound + outbound Server-Server handlers (see the submodules
//! below). `X-Matrix` origin auth is network-attested (see [`auth`]). The
//! history reads (`get_missing_events`, `backfill`) apply no history-visibility
//! filter.
//!
//! New federation endpoints land as sibling modules and register their
//! routes in `lib.rs::build_router`.

use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use neutrino_room::visibility::{Side, Viewer};
use neutrino_store::StorageError;
use ruma::events::room::member::RoomMemberEventContent;
use serde_json::json;
use thiserror::Error;

use crate::visibility::VisibleEvents;

pub(crate) mod auth;
pub(crate) mod backfill;
pub(crate) mod backfill_out;
pub(crate) mod client;
pub(crate) mod get_missing_events;
pub(crate) mod invite;
pub(crate) mod join;
pub mod keys;
pub(crate) mod knock;
pub(crate) mod leave;
pub(crate) mod make_join;
pub(crate) mod make_knock;
pub(crate) mod make_leave;
pub(crate) mod send;
pub(crate) mod send_join;
pub(crate) mod send_knock;
pub(crate) mod send_leave;

#[cfg(test)]
mod tests;

/// Errors any federation handler can surface to the HTTP layer.
///
/// Mirrors `sliding_sync::SyncError`'s mapping pattern: the variant determines
/// both the HTTP status and the Matrix `errcode` (per spec
/// <https://spec.matrix.org/v1.18/client-server-api/#standard-error-response>).
///
/// - [`FedError::BadRequest`] → 400 `M_INVALID_PARAM`
/// - [`FedError::RoomNotFound`] → 404 `M_NOT_FOUND`
/// - [`FedError::Storage`] → 500 `M_UNKNOWN`
#[derive(Debug, Error)]
pub(crate) enum FedError {
    /// Static reason string. The string is the human-readable detail
    /// returned in the response body's `error` field (per the spec's
    /// `M_INVALID_PARAM` shape).
    #[error("bad request: {0}")]
    BadRequest(&'static str),
    /// 401 `M_UNAUTHORIZED` — the `X-Matrix` authorization header is missing,
    /// malformed, or impersonates this server. (`destination` is parsed but not
    /// enforced — see [`auth`].) See [`auth`] for the network-attested
    /// (non-cryptographic) trust model.
    #[error("unauthorized: {0}")]
    Unauthorized(&'static str),
    /// 403 `M_FORBIDDEN` — the user/server is not permitted to perform the
    /// membership change (e.g. an uninvited user joining an invite-only room,
    /// or a `send_join` the auth rules reject).
    #[error("forbidden: {0}")]
    Forbidden(&'static str),
    /// 400 `M_INCOMPATIBLE_ROOM_VERSION` — `make_join`'s `ver` list does not
    /// include the room's version. The wrapped string is the version we support
    /// and is echoed back in the response body's `room_version` field (the spec
    /// shape for this error), so the caller learns what to offer.
    #[error("incompatible room version (supported: {0})")]
    IncompatibleRoomVersion(String),
    /// 400 `M_UNABLE_TO_AUTHORISE_JOIN` — a restricted join that this server
    /// cannot judge, being in none of the rooms the join rule allows.
    #[error("unable to authorise join")]
    UnableToAuthoriseJoin,
    /// 400 `M_UNABLE_TO_GRANT_JOIN` — a restricted join the user qualifies
    /// for, but none of this server's members can invite.
    #[error("unable to grant join")]
    UnableToGrantJoin,
    /// Fixed message — `"room not found"` is returned verbatim in the
    /// response body's `error` field.
    #[error("room not found")]
    RoomNotFound,
    /// 500 `M_UNKNOWN` for an internal fault that isn't a storage error (e.g. a
    /// room actor that vanished). The static string is the `error` detail.
    #[error("internal: {0}")]
    Internal(&'static str),
    /// The wrapped `StorageError`'s `Display` is rendered into the response
    /// body's `error` field. This is acceptable in Neutrino's trusted-mesh
    /// model; revisit if the server is ever exposed to untrusted peers.
    #[error("storage: {0}")]
    Storage(#[from] StorageError),
}

/// A version we could not resolve, told apart by whether a retry can help: a
/// storage fault is ours to own (500, the peer should retry), a room we are not
/// in is a 404, and a version this build cannot speak is a 500 — not the peer's
/// fault either, and not an `M_INCOMPATIBLE_ROOM_VERSION`, which means the
/// *requester* lacks the version.
impl From<neutrino_engine::VersionError> for FedError {
    fn from(e: neutrino_engine::VersionError) -> Self {
        use neutrino_engine::VersionError;
        match e {
            VersionError::UnknownRoom => FedError::RoomNotFound,
            VersionError::Unsupported(_) => {
                FedError::Internal("room is of an unsupported room version")
            }
            VersionError::Fault(e) => FedError::Storage(e),
        }
    }
}

impl From<crate::restricted::JoinVerdictError> for FedError {
    fn from(e: crate::restricted::JoinVerdictError) -> Self {
        use crate::restricted::JoinVerdictError;
        match e {
            JoinVerdictError::Storage(e) => FedError::Storage(e),
            JoinVerdictError::State(_) => FedError::Internal("room state is unusable"),
        }
    }
}

impl IntoResponse for FedError {
    fn into_response(self) -> Response {
        // `M_INCOMPATIBLE_ROOM_VERSION` carries an extra `room_version` field
        // (the spec shape for `/make_join`); every other variant is the plain
        // `{errcode, error}` standard error body.
        if let FedError::IncompatibleRoomVersion(supported) = &self {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({
                    "errcode": "M_INCOMPATIBLE_ROOM_VERSION",
                    "error": "room version not supported by the requester",
                    "room_version": supported,
                })),
            )
                .into_response();
        }
        let (status, errcode, msg) = match &self {
            FedError::BadRequest(m) => {
                (StatusCode::BAD_REQUEST, "M_INVALID_PARAM", (*m).to_string())
            }
            FedError::Unauthorized(m) => {
                (StatusCode::UNAUTHORIZED, "M_UNAUTHORIZED", (*m).to_string())
            }
            FedError::Forbidden(m) => (StatusCode::FORBIDDEN, "M_FORBIDDEN", (*m).to_string()),
            FedError::UnableToAuthoriseJoin => (
                StatusCode::BAD_REQUEST,
                "M_UNABLE_TO_AUTHORISE_JOIN",
                "this server is in none of the rooms the join rule allows".to_string(),
            ),
            FedError::UnableToGrantJoin => (
                StatusCode::BAD_REQUEST,
                "M_UNABLE_TO_GRANT_JOIN",
                "no user on this server can authorise the join".to_string(),
            ),
            FedError::RoomNotFound => (
                StatusCode::NOT_FOUND,
                "M_NOT_FOUND",
                "room not found".to_string(),
            ),
            FedError::Internal(m) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                "M_UNKNOWN",
                (*m).to_string(),
            ),
            FedError::Storage(e) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                "M_UNKNOWN",
                e.to_string(),
            ),
            // Handled above with its bespoke body.
            FedError::IncompatibleRoomVersion(_) => unreachable!(),
        };
        (status, Json(json!({"errcode": errcode, "error": msg}))).into_response()
    }
}

/// Walk `prev_events` back from `heads` (seeds included, newest-first, capped at
/// `limit`) and return the wire bytes, verbatim, of the events `server` may
/// see. Shared by `/backfill` and `send_join`'s `timeline` (both want "recent
/// PDUs as raw bytes").
pub(crate) async fn events_before_raw(
    store: &(impl neutrino_store::DagStore + neutrino_store::WithStateProvider),
    room_id: &ruma::RoomId,
    heads: &[&ruma::EventId],
    limit: usize,
    server: &ruma::ServerName,
) -> Result<Vec<Box<serde_json::value::RawValue>>, neutrino_store::StorageError> {
    let events = store.events_before(room_id, heads, limit).await?;
    Ok(store
        .visible_to(
            Viewer::Server {
                name: server.to_owned(),
                side: Side::After,
            },
            events,
        )
        .await?
        .into_iter()
        .map(|e| e.raw)
        .collect())
}

/// Map a `RoomRegistry::apply_resident` error onto the HTTP layer. Shared by the
/// `send_join` and `send_leave` handlers, whose apply step is identical: a policy
/// reject is a 403, an unknown room a 404, a malformed/unauthorisable event a
/// 400, and storage / lost-result faults a 500. The human-readable strings are
/// deliberately membership-agnostic so the two endpoints share one mapping.
pub(crate) fn map_apply_err(err: neutrino_engine::RoomActorError) -> FedError {
    use neutrino_engine::RoomActorError;
    match err {
        RoomActorError::Rejected => {
            FedError::Forbidden("you are not permitted to perform this membership change")
        }
        RoomActorError::UnknownRoom => FedError::RoomNotFound,
        RoomActorError::Storage(e) => FedError::Storage(e),
        // Build/Apply — the event is malformed or unauthorisable against our state.
        RoomActorError::Build(_) | RoomActorError::Apply(_) => {
            FedError::BadRequest("could not authorise the membership event")
        }
        RoomActorError::NotApplied | RoomActorError::ActorGone => {
            FedError::Internal("apply did not produce a result")
        }
        // Our own store holds a room whose version this build cannot speak, so
        // we cannot name its events. Not the peer's fault: a 500, not an
        // incompatible-version 400.
        RoomActorError::UnsupportedRoomVersion(_) => {
            FedError::Internal("room is of an unsupported room version")
        }
    }
}

/// Co-sign a locally-committed federation event with this server's signature
/// when the deployment is signed — the resident/invitee side of the
/// `send_join` / `send_leave` / `invite` round-trips, so the copy we persist +
/// fan out (and the response copy the peer keeps) carries our signature beside
/// the origin's. A no-op on a trusted network (`signer()` is `None`). The event
/// id is unchanged (signatures are outside the reference hash). Signing fails
/// only on a malformed `raw` — mapped to a 400.
pub(crate) fn co_sign_if_signed<S: crate::Store>(
    state: &crate::AppState<S>,
    raw: &mut Box<serde_json::value::RawValue>,
    version: &neutrino_event::RoomVersion,
) -> Result<(), FedError> {
    if let Some(signer) = state.signer() {
        signer
            .co_sign_raw(raw, version)
            .map_err(|_| FedError::BadRequest("event cannot be co-signed"))?;
    }
    Ok(())
}

/// Rebuild an `m.room.member` event from a remote `make_join`/`make_leave`
/// template, taking **only** the template's DAG references (`prev_events` /
/// `prev_state_events`) and setting `type` / `sender` / `state_key` / `content`
/// ourselves. `auth_events` are left empty (the resident computes them at apply);
/// the id is the reference hash of the result.
///
/// **Security — complete, don't echo.** Every authoritative field is set by us;
/// only the two DAG-reference vectors come from the remote template. A naïve
/// completion that echoed the template's `type`/`content`/`state_key`/`sender`
/// would let a malicious resident hand back an arbitrary event for us to author
/// as one of our users (the make_join/make_leave template-completion forgery —
/// worst for leave, where `content` is otherwise unconstrained). Do not
/// "simplify" this into reusing the template's fields; a regression test pins
/// the invariant. `None` if the template is unparseable.
pub(crate) fn complete_membership_template(
    policy: &neutrino_event::EventPolicy,
    version: &std::sync::Arc<neutrino_event::RoomVersion>,
    template: &serde_json::value::RawValue,
    room_id: &ruma::RoomId,
    user: &ruma::UserId,
    membership: &str,
    display_name: &str,
) -> Option<neutrino_event::Event> {
    // `user` is always our own local user here (we are completing our own
    // join/leave), so it carries the server-wide display name.
    let mut content = RoomMemberEventContent::new(membership.into());
    content.displayname = Some(display_name.to_owned());
    let template = parse_membership_template(template, room_id, user)?;
    complete_template_with_content(policy, version, &template, room_id, user, content)
}

/// Parse a remote make_* template, logging why it is unusable.
///
/// A make_* template is a protoevent, not a PDU: the resident authors it with
/// OUR user as `sender`, so it can carry no valid signature, and it need not
/// carry `origin_server_ts` / `hashes` / `depth` at all (gomatrixserverlib's
/// template has none of them). So it is neither admitted nor parsed as an
/// event — only the fields of [`MembershipTemplate`] are read. That is safe
/// precisely because nothing here is trusted: the event is rebuilt from them,
/// re-validated by `EventBuilder::build`, and auth-checked by the resident.
///
/// [`MembershipTemplate`]: neutrino_event::validate::MembershipTemplate
pub(crate) fn parse_membership_template(
    template: &serde_json::value::RawValue,
    room_id: &ruma::RoomId,
    user: &ruma::UserId,
) -> Option<neutrino_event::validate::MembershipTemplate> {
    neutrino_event::validate::MembershipTemplate::parse(template)
        .inspect_err(|e| {
            tracing::warn!(target: "neutrino_http", %room_id, %user, error = %e, "could not parse the membership template from the resident server");
        })
        .ok()
}

/// [`complete_membership_template`] with the member event's `content` supplied
/// by the caller, for a membership that carries more than the display name
/// (a knock's `reason`, a join's authoriser). The same complete-don't-echo rule
/// applies: `content` must be built by us, never taken from the template.
pub(crate) fn complete_template_with_content(
    policy: &neutrino_event::EventPolicy,
    version: &std::sync::Arc<neutrino_event::RoomVersion>,
    template: &neutrino_event::validate::MembershipTemplate,
    room_id: &ruma::RoomId,
    user: &ruma::UserId,
    content: RoomMemberEventContent,
) -> Option<neutrino_event::Event> {
    use neutrino_event::event_builder::EventBuilder;
    let membership = content.membership.clone();
    match EventBuilder::new(user.to_owned(), "m.room.member".to_owned(), version.clone())
        .room_id(room_id.to_owned())
        .state_key(user.to_string())
        .content(content)
        .prev_events(template.prev_events.clone())
        .prev_state_events(template.prev_state_events.clone())
        .signer(policy.signer().cloned())
        .build()
    {
        Ok(event) => Some(event),
        Err(e) => {
            tracing::warn!(target: "neutrino_http", %room_id, %user, %membership, error = %e, "could not build the membership event from the resident's template");
            None
        }
    }
}
