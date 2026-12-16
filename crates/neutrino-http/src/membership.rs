//! CSAPI membership-change endpoints (testing scope). Each handler emits one
//! `m.room.member` state event through the room actor; authorisation (v12
//! rule 5), state resolution, and persistence all happen inside
//! [`neutrino_engine::RoomRegistry::send_event`] unchanged.

use axum::{
    Json,
    body::Bytes,
    extract::{FromRequest, Path, RawQuery, Request, State},
    http::StatusCode,
    response::IntoResponse,
};
use neutrino_event::JOIN_AUTHORISER_FIELD;
use neutrino_store::Membership;
use ruma::{OwnedServerName, OwnedUserId, RoomAliasId, RoomId, UserId};
use serde_json::{Value, json};

use crate::restricted::JoinVerdict;
use crate::{AppState, AuthUser, Store, error_response, lock_app, room_actor_response};
use neutrino_room::join_authorisation::AuthoriserChoice;

/// Body extractor for the membership endpoints, whose request body is optional.
/// `Option<Json<T>>` is not sufficient: axum yields `None` only when the
/// `Content-Type` is absent, but rejects an **empty** body sent *with*
/// `application/json` as a 400 — it runs `serde_json` on zero bytes (axum
/// `json.rs`). Several clients (and Complement's bare `POST …/join`) send
/// exactly that, so we treat an empty body as "no body" and otherwise parse
/// leniently.
pub(crate) struct OptionalBody(Option<Value>);

impl<S: Send + Sync> FromRequest<S> for OptionalBody {
    type Rejection = axum::response::Response;

    async fn from_request(req: Request, state: &S) -> Result<Self, Self::Rejection> {
        let bytes = Bytes::from_request(req, state)
            .await
            .map_err(IntoResponse::into_response)?;
        if bytes.is_empty() {
            return Ok(Self(None));
        }
        serde_json::from_slice(&bytes)
            .map(|v| Self(Some(v)))
            .map_err(|e: serde_json::Error| {
                error_response(StatusCode::BAD_REQUEST, "M_NOT_JSON", &e.to_string())
            })
    }
}

/// Parse a room id from a path segment, returning a ready 400 response when
/// it is malformed.
// A built HTTP `Response` is the deliberate error payload here (mirroring the
// async helpers below); boxing every client-error response just to satisfy the
// large-Err heuristic would add noise for no real benefit on a per-request path.
#[allow(clippy::result_large_err)]
fn parse_room(room_id: &str) -> Result<ruma::OwnedRoomId, axum::response::Response> {
    room_id.parse().map_err(|e: ruma::IdParseError| {
        error_response(StatusCode::BAD_REQUEST, "M_INVALID_PARAM", &e.to_string())
    })
}

/// Lift the required `user_id` target out of a request body, returning a ready
/// 400 response when it is missing or malformed.
#[allow(clippy::result_large_err)] // see `parse_room`
fn body_target(body: Option<&Value>) -> Result<OwnedUserId, axum::response::Response> {
    let raw = body
        .and_then(|b| b.pointer("/user_id"))
        .and_then(Value::as_str)
        .ok_or_else(|| {
            error_response(
                StatusCode::BAD_REQUEST,
                "M_MISSING_PARAM",
                "Missing required parameter: user_id",
            )
        })?;
    OwnedUserId::try_from(raw)
        .map_err(|e| error_response(StatusCode::BAD_REQUEST, "M_INVALID_PARAM", &e.to_string()))
}

/// Lift an optional `reason` string from the request body.
fn body_reason(body: Option<&Value>) -> Option<String> {
    body?
        .pointer("/reason")
        .and_then(Value::as_str)
        .map(str::to_owned)
}

/// The current `content.membership` of `target` in `room`, or `None` when the
/// user has no member event. Maps a storage failure to a ready 500 response.
#[allow(clippy::result_large_err)] // see `parse_room`
pub(crate) async fn current_membership<S: Store>(
    state: &AppState<S>,
    room: &RoomId,
    target: &UserId,
) -> Result<Option<String>, axum::response::Response> {
    let store = lock_app(state).store.clone();
    let event = store
        .current_state_event(room, "m.room.member", target.as_str())
        .await
        .map_err(|e| {
            error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "M_UNKNOWN",
                &e.to_string(),
            )
        })?;
    Ok(event.and_then(|e| e.content_str("membership")))
}

/// Return a ready `404 M_NOT_FOUND` ("Not a known room") when `room` was never
/// created. Mirrors Synapse, which 404s a leave/unban for a room the server is
/// not in (`room_member.py:1135-1152`) before any membership-state check; only
/// a room that *exists* falls through to the no-op / bad-state handling. Maps a
/// storage failure to a ready 500.
#[allow(clippy::result_large_err)] // see `parse_room`
async fn require_room<S: Store>(
    state: &AppState<S>,
    room: &RoomId,
) -> Result<(), axum::response::Response> {
    let store = lock_app(state).store.clone();
    match store.room_exists(room).await {
        Ok(true) => Ok(()),
        Ok(false) => Err(error_response(
            StatusCode::NOT_FOUND,
            "M_NOT_FOUND",
            "Not a known room",
        )),
        Err(e) => Err(error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "M_UNKNOWN",
            &e.to_string(),
        )),
    }
}

/// Emit one `m.room.member` event through the room actor. `target` is the
/// state_key (the user whose membership changes); `membership` is the
/// resulting membership string; `reason`, when present, is copied into
/// content. Returns `Ok(())` on accept, or the actor's standard error response.
#[allow(clippy::result_large_err)] // see `parse_room`
async fn change_membership<S: Store>(
    state: &AppState<S>,
    sender: OwnedUserId,
    room: &RoomId,
    target: &UserId,
    membership: &str,
    reason: Option<&str>,
) -> Result<(), axum::response::Response> {
    send_member_event(
        state,
        sender,
        room,
        target,
        membership_content(membership, reason),
    )
    .await
}

/// `m.room.member` content for `membership`, with `reason` when present.
fn membership_content(membership: &str, reason: Option<&str>) -> Value {
    let mut content = json!({ "membership": membership });
    if let Some(r) = reason {
        content["reason"] = json!(r);
    }
    content
}

/// Emit one `m.room.member` event with `content` through the room actor. See
/// [`change_membership`].
#[allow(clippy::result_large_err)] // see `parse_room`
async fn send_member_event<S: Store>(
    state: &AppState<S>,
    sender: OwnedUserId,
    room: &RoomId,
    target: &UserId,
    mut content: Value,
) -> Result<(), axum::response::Response> {
    let (registry, store, own_server) = {
        let app = lock_app(state);
        (
            app.room_registry.clone(),
            app.store.clone(),
            app.config.server_name.clone(),
        )
    };
    // The `displayname` describes the state_key user; set the server-wide name
    // only when that target is one of our local users.
    if target.server_name().as_str() == own_server {
        let name = crate::local_display_name(&*store).await;
        crate::set_member_displayname(&mut content, &name);
    }
    registry
        .send_event(
            room,
            sender,
            "m.room.member".to_owned(),
            Some(target.to_string()),
            content,
        )
        .await
        .map(|_| ())
        .map_err(room_actor_response)
}

/// # `POST /_matrix/client/v3/rooms/{roomId}/join`
///
/// The caller joins the room. Returns the room id per spec. Re-joining when
/// already `join` is an idempotent `200` with no new event (Synapse
/// `room_member.py:1015-1025`); without this short-circuit every call would stack
/// a duplicate `m.room.member` join into the timeline. Only the `join` state is
/// skipped — `invite`/`leave`/`ban`/absent all fall through so accepting an
/// invite, re-joining after leaving, or a public join still emit an event (and
/// `ban` is left for the auth rules to reject).
pub(crate) async fn join<S: Store>(
    state: State<AppState<S>>,
    AuthUser(sender): AuthUser,
    Path(room_id): Path<String>,
    OptionalBody(body): OptionalBody,
) -> axum::response::Response {
    let body = body.as_ref();
    let reason = body_reason(body);
    let room = match parse_room(&room_id) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    // A room we don't host + a pending invite ⇒ federated join via the
    // inviter's server (the SDK accepts invites through this endpoint and
    // supplies no `via`). Hosted rooms / no invite return None and
    // fall through to the local path below.
    if let Some(resp) = crate::federation::join::federated_join_if_remote(
        &state.0,
        &sender,
        &room,
        &[],
        reason.as_deref(),
    )
    .await
    {
        return resp;
    }
    match current_membership(&state.0, &room, &sender).await {
        Ok(Some(m)) if m == "join" => {
            return (StatusCode::OK, Json(json!({ "room_id": room }))).into_response();
        }
        Ok(_) => {}
        Err(resp) => return resp,
    }
    let mut content = membership_content("join", reason.as_deref());
    match LocalJoin::plan(&state.0, &sender, &room).await {
        Ok(LocalJoin::Direct(Some(authoriser))) => {
            content[JOIN_AUTHORISER_FIELD] = json!(authoriser)
        }
        Ok(LocalJoin::Direct(None)) => {}
        Ok(LocalJoin::ViaResidents(residents)) => {
            return crate::federation::join::federated_join(
                &state.0,
                sender,
                &room,
                &residents,
                reason.as_deref(),
            )
            .await;
        }
        Err(resp) => return resp,
    }
    match send_member_event(&state.0, sender.clone(), &room, &sender, content).await {
        Ok(()) => (StatusCode::OK, Json(json!({ "room_id": room }))).into_response(),
        Err(resp) => resp,
    }
}

/// How a local user's `/join` to a room proceeds.
enum LocalJoin {
    /// Join locally, naming this authoriser when the join rule needs one.
    Direct(Option<OwnedUserId>),
    /// Join through these other residents: the user meets the join rule, but
    /// none of our members can authorise the join.
    ViaResidents(Vec<OwnedServerName>),
}

impl LocalJoin {
    /// Plan `sender`'s join to `room`, judging its restricted join rule.
    #[allow(clippy::result_large_err)] // see `parse_room`
    async fn plan<S: Store>(
        state: &AppState<S>,
        sender: &UserId,
        room: &RoomId,
    ) -> Result<Self, axum::response::Response> {
        let (store, own_server) = {
            let app = lock_app(state);
            (app.store.clone(), app.config.server_name.clone())
        };
        let internal = |e: &dyn std::fmt::Display| {
            error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "M_UNKNOWN",
                &e.to_string(),
            )
        };
        // An unknown room is the actor's 404 to report.
        if !store.room_exists(room).await.map_err(|e| internal(&e))? {
            return Ok(Self::Direct(None));
        }
        let own_server = OwnedServerName::try_from(own_server).map_err(|e| internal(&e))?;
        let choice = AuthoriserChoice::BestOf(&own_server);
        match JoinVerdict::judge(&*store, room, sender, &own_server, choice)
            .await
            .map_err(|e| internal(&e))?
        {
            JoinVerdict::Unrestricted => Ok(Self::Direct(None)),
            JoinVerdict::Authorised(authoriser) => Ok(Self::Direct(Some(authoriser))),
            JoinVerdict::NoAuthoriser => {
                let mut residents = store.joined_servers(room).await.map_err(|e| internal(&e))?;
                residents.retain(|server| *server != own_server);
                if residents.is_empty() {
                    return Err(error_response(
                        StatusCode::FORBIDDEN,
                        "M_FORBIDDEN",
                        "no member of the room can authorise the join",
                    ));
                }
                Ok(Self::ViaResidents(residents))
            }
            // A local user's joined rooms are rooms we are in, so a user we
            // cannot judge has joined none of the allowed rooms.
            JoinVerdict::NotAllowed | JoinVerdict::Undecidable => Err(error_response(
                StatusCode::FORBIDDEN,
                "M_FORBIDDEN",
                "you are not joined to a room the join rule allows",
            )),
        }
    }
}

/// # `POST /_matrix/client/v3/rooms/{roomId}/leave`
///
/// The caller leaves the room. A room that was never created is `404
/// M_NOT_FOUND` (see [`require_room`]). For a room that exists, leaving is only
/// defined from `invite`/`join`/`knock`; from any other state (never joined,
/// already left, banned) the spec treats the call as a no-op success, so the
/// handler short-circuits rather than emit an event the auth rules would reject
/// as an invalid self-leave (rule 5.5.1 → 403).
pub(crate) async fn leave<S: Store>(
    state: State<AppState<S>>,
    AuthUser(sender): AuthUser,
    Path(room_id): Path<String>,
    OptionalBody(body): OptionalBody,
) -> axum::response::Response {
    let body = body.as_ref();
    let reason = body_reason(body);
    let room = match parse_room(&room_id) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    // Which of the two membership tables holds the current fact is the store's
    // call (see `ResolvedMembership`) — either can be the newer one, and the
    // server's presence in the room does not decide it. Resolved *before*
    // `require_room`, which would otherwise 404 a room we have no `rooms` row
    // for. A storage fault is surfaced as a 500 rather than silently mistaken
    // for "no invite" (which would 404 the room).
    let store = lock_app(&state.0).store.clone();
    let resolved = match store.resolved_member_event(&room, &sender).await {
        Ok(r) => r,
        Err(e) => {
            return error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "M_UNKNOWN",
                &e.to_string(),
            );
        }
    };
    // An out-of-band invite or knock (held as a stub, for a room whose DAG
    // cannot carry it) is left via the federated leave handshake, the
    // completed leave replacing the stub.
    if resolved.as_ref().is_some_and(|r| r.out_of_band) {
        match store.get_oob_membership(&room, &sender).await {
            Ok(Some(oob)) if matches!(oob.membership, Membership::Invite | Membership::Knock) => {
                return crate::federation::leave::leave_out_of_band(&state.0, sender, &room, oob)
                    .await;
            }
            // Already left (or banned) out of band: nothing to leave.
            Ok(Some(_)) => return (StatusCode::OK, Json(json!({}))).into_response(),
            Ok(None) => {}
            Err(e) => {
                return error_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "M_UNKNOWN",
                    &e.to_string(),
                );
            }
        }
    }
    if let Err(resp) = require_room(&state.0, &room).await {
        return resp;
    }
    match current_membership(&state.0, &room, &sender).await {
        Ok(Some(m)) if matches!(m.as_str(), "invite" | "join" | "knock") => {}
        Ok(_) => return (StatusCode::OK, Json(json!({}))).into_response(),
        Err(resp) => return resp,
    }
    match change_membership(
        &state.0,
        sender.clone(),
        &room,
        &sender,
        "leave",
        reason.as_deref(),
    )
    .await
    {
        Ok(()) => (StatusCode::OK, Json(json!({}))).into_response(),
        Err(resp) => resp,
    }
}

/// # `POST /_matrix/client/v3/join/{roomIdOrAlias}`
///
/// The global join endpoint most clients (and Complement's `MustJoinRoom`) use;
/// for a room *id* it is the same operation as the room-scoped [`join`], so it
/// delegates straight to it. We have no room directory, so any syntactically
/// valid alias (`#…`) is unresolvable: we report `404 M_NOT_FOUND` ("No such room
/// alias", matching Synapse) rather than the `400` a room-id parse would give, so
/// clients see the alias as *unknown* not *malformed*. A string that is neither a
/// valid id nor a valid alias still falls through to [`join`]'s `400`. The `via`
/// query lists candidate resident servers: for a room we don't host they trigger
/// a federated join (`federation::join::federated_join`); for a room we already
/// host they are ignored (we are the resident).
pub(crate) async fn join_by_id_or_alias<S: Store>(
    state: State<AppState<S>>,
    auth: AuthUser,
    Path(room_id_or_alias): Path<String>,
    RawQuery(query): RawQuery,
    body: OptionalBody,
) -> axum::response::Response {
    if RoomAliasId::parse(&room_id_or_alias).is_ok() {
        return error_response(StatusCode::NOT_FOUND, "M_NOT_FOUND", "No such room alias");
    }
    let room = match parse_room(&room_id_or_alias) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    // A room we don't host ⇒ federated join via the explicit `via` hints
    // plus the inviter's server from any pending invite (a v12 room id
    // carries no server, so without one of these we can only try locally,
    // which 404s an unknown room). On None, fall through to the local path.
    let hints = crate::federation::join::parse_server_names(query.as_deref());
    let reason = body_reason(body.0.as_ref());
    if let Some(resp) = crate::federation::join::federated_join_if_remote(
        &state.0,
        &auth.0,
        &room,
        &hints,
        reason.as_deref(),
    )
    .await
    {
        return resp;
    }
    join(state, auth, Path(room_id_or_alias), body).await
}

/// # `POST /_matrix/client/v3/knock/{roomIdOrAlias}`
///
/// The caller knocks on the room. An alias is unresolvable, as for
/// [`join_by_id_or_alias`]. A room whose copy here is not live goes through
/// the federated handshake (`federation::knock::federated_knock`) via the
/// `via` / `server_name` hints; otherwise the knock is a local member event,
/// authorised by rule 5.7. Knocking again while knocked in a live room is an
/// idempotent `200` that keeps the original knock, as Synapse does. An
/// out-of-band knock is re-sent through the handshake: the resident may have
/// rejected it without this server learning of the leave.
pub(crate) async fn knock<S: Store>(
    state: State<AppState<S>>,
    AuthUser(sender): AuthUser,
    Path(room_id_or_alias): Path<String>,
    RawQuery(query): RawQuery,
    OptionalBody(body): OptionalBody,
) -> axum::response::Response {
    if RoomAliasId::parse(&room_id_or_alias).is_ok() {
        return error_response(StatusCode::NOT_FOUND, "M_NOT_FOUND", "No such room alias");
    }
    let room = match parse_room(&room_id_or_alias) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    let store = lock_app(&state.0).store.clone();
    match store.resolved_member_event(&room, &sender).await {
        Ok(Some(r)) if r.membership == Membership::Knock && !r.out_of_band => {
            return (StatusCode::OK, Json(json!({ "room_id": room }))).into_response();
        }
        Ok(_) => {}
        Err(e) => {
            return error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "M_UNKNOWN",
                &e.to_string(),
            );
        }
    }
    let reason = body_reason(body.as_ref());
    let hints = crate::federation::join::parse_server_names(query.as_deref());
    match crate::federation::join::resident_candidates(&state.0, &room, &hints).await {
        Ok(Some(candidates)) if !candidates.is_empty() => {
            return crate::federation::knock::federated_knock(
                &state.0,
                sender,
                &room,
                &candidates,
                reason.as_deref(),
            )
            .await;
        }
        Ok(_) => {}
        Err(resp) => return resp,
    }
    if let Err(resp) = require_room(&state.0, &room).await {
        return resp;
    }
    match change_membership(
        &state.0,
        sender.clone(),
        &room,
        &sender,
        "knock",
        reason.as_deref(),
    )
    .await
    {
        Ok(()) => (StatusCode::OK, Json(json!({ "room_id": room }))).into_response(),
        Err(resp) => resp,
    }
}

/// Shared body for the target-from-body endpoints (`invite`/`kick`/`ban`):
/// resolve the required `user_id` target, lift an optional `reason`, emit the
/// member event, and return `{}` on success.
async fn targeted<S: Store>(
    state: &AppState<S>,
    sender: OwnedUserId,
    room_id: &str,
    body: Option<&Value>,
    membership: &str,
) -> axum::response::Response {
    let target = match body_target(body) {
        Ok(t) => t,
        Err(resp) => return resp,
    };
    let room = match parse_room(room_id) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    let reason = body_reason(body);
    match change_membership(state, sender, &room, &target, membership, reason.as_deref()).await {
        Ok(()) => (StatusCode::OK, Json(json!({}))).into_response(),
        Err(resp) => resp,
    }
}

/// # `POST /_matrix/client/v3/rooms/{roomId}/invite`
///
/// Invites `body.user_id` to the room. A **local** invitee emits an
/// `m.room.member` event through the actor. A **remote** invitee (a v12 room id
/// carries no server, so "remote" is decided by the target's domain vs ours)
/// takes the federated path — `federation::invite::federated_invite`
/// (federate-then-persist, atomic).
pub(crate) async fn invite<S: Store>(
    state: State<AppState<S>>,
    AuthUser(sender): AuthUser,
    Path(room_id): Path<String>,
    OptionalBody(body): OptionalBody,
) -> axum::response::Response {
    let body = body.as_ref();
    let target = match body_target(body) {
        Ok(t) => t,
        Err(resp) => return resp,
    };
    let room = match parse_room(&room_id) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    let reason = body_reason(body);
    let own_server = lock_app(&state.0).config.server_name.clone();
    if own_server != target.server_name().as_str() {
        return crate::federation::invite::federated_invite(
            &state.0, sender, &room, &target, reason,
        )
        .await;
    }
    match change_membership(
        &state.0,
        sender,
        &room,
        &target,
        "invite",
        reason.as_deref(),
    )
    .await
    {
        Ok(()) => (StatusCode::OK, Json(json!({}))).into_response(),
        Err(resp) => resp,
    }
}

/// # `POST /_matrix/client/v3/rooms/{roomId}/kick`
///
/// Forces `body.user_id` to `leave`. A kick is only valid against a user who is
/// in the room: if the target's current membership is `leave`/`ban` or they have
/// no member event, Synapse 403s ("The target user is not in the room",
/// `room_member.py:1027-1045`) rather than emitting a redundant `leave` (which
/// v12 auth would otherwise accept from a powerful sender). We mirror that with a
/// current-membership pre-check; only `join`/`invite`/`knock` are kickable.
pub(crate) async fn kick<S: Store>(
    state: State<AppState<S>>,
    AuthUser(sender): AuthUser,
    Path(room_id): Path<String>,
    OptionalBody(body): OptionalBody,
) -> axum::response::Response {
    let body = body.as_ref();
    let target = match body_target(body) {
        Ok(t) => t,
        Err(resp) => return resp,
    };
    let room = match parse_room(&room_id) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    match current_membership(&state.0, &room, &target).await {
        Ok(Some(m)) if matches!(m.as_str(), "join" | "invite" | "knock") => {}
        Ok(_) => {
            return error_response(
                StatusCode::FORBIDDEN,
                "M_FORBIDDEN",
                "The target user is not in the room",
            );
        }
        Err(resp) => return resp,
    }
    let reason = body_reason(body);
    match change_membership(&state.0, sender, &room, &target, "leave", reason.as_deref()).await {
        Ok(()) => (StatusCode::OK, Json(json!({}))).into_response(),
        Err(resp) => resp,
    }
}

/// # `POST /_matrix/client/v3/rooms/{roomId}/ban`
///
/// Bans `body.user_id` from the room.
pub(crate) async fn ban<S: Store>(
    state: State<AppState<S>>,
    AuthUser(sender): AuthUser,
    Path(room_id): Path<String>,
    OptionalBody(body): OptionalBody,
) -> axum::response::Response {
    targeted(&state.0, sender, &room_id, body.as_ref(), "ban").await
}

/// # `POST /_matrix/client/v3/rooms/{roomId}/unban`
///
/// Lifts a ban on `body.user_id` (membership returns to `leave`). A room that
/// was never created is `404 M_NOT_FOUND` (see [`require_room`]): Synapse treats
/// unban as a leave internally, so it hits the not-a-known-room 404 before any
/// state check. For a room that exists, unban is defined purely as removing a
/// ban, so the target must currently be `ban`: emitting a bare `leave` against a
/// joined user would otherwise be accepted by the auth rules as a *kick* (the
/// kick-vs-unban arm of rule 5.5 is selected from the target's current
/// membership). We pre-check and reject the non-ban case with `403 M_BAD_STATE`
/// (matching Synapse) rather than silently kick.
pub(crate) async fn unban<S: Store>(
    state: State<AppState<S>>,
    AuthUser(sender): AuthUser,
    Path(room_id): Path<String>,
    OptionalBody(body): OptionalBody,
) -> axum::response::Response {
    let body = body.as_ref();
    let target = match body_target(body) {
        Ok(t) => t,
        Err(resp) => return resp,
    };
    let room = match parse_room(&room_id) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    if let Err(resp) = require_room(&state.0, &room).await {
        return resp;
    }
    match current_membership(&state.0, &room, &target).await {
        Ok(Some(m)) if m == "ban" => {}
        Ok(_) => {
            return error_response(
                StatusCode::FORBIDDEN,
                "M_BAD_STATE",
                "Cannot unban a user who is not banned",
            );
        }
        Err(resp) => return resp,
    }
    let reason = body_reason(body);
    match change_membership(&state.0, sender, &room, &target, "leave", reason.as_deref()).await {
        Ok(()) => (StatusCode::OK, Json(json!({}))).into_response(),
        Err(resp) => resp,
    }
}
