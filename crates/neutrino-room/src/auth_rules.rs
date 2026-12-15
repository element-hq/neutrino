//! v12 state-dependent authorization rules.
//!
//! Functions and `AuthError` variants are named after the spec rule numbers
//! they enforce, so a reader can grep `5.3.2` and find the code. The
//! top-level dispatcher visits the rules in spec order; rules handled in
//! other modules are noted in their slot rather than dropped, with the
//! specific function that owns them:
//!
//! - Rule 1 (`m.room.create`) — 1.1 (no prev_events), 1.3 (room_version),
//!   1.4 (additional_creators) in `validate::validate_pdu`; 1.2 (no
//!   wire-level room_id) in `validate::parse_event`; 1.5 terminal allow
//!   lives here.
//! - Rule 2 (room exists, room_id ↔ create event) —
//!   `validate::validate_references` (yields `ReferenceError::UnknownRoom`,
//!   `RoomRejected`, `RoomTypeMismatch`).
//! - Rule 3 (`auth_events` checks) — dead under MSC4242. The wire field is
//!   rejected up front by `validate::parse_event`
//!   (`FormatError::AuthEventsPresent`); the algorithm uses
//!   `auth_events::calculate_auth_events` instead.
//! - Rule 9 (state_key starts with `@`) — `validate::validate_pdu` raises
//!   `FormatError::StateKeyAtSignSenderMismatch`. (Excludes `m.room.member`;
//!   rule 5 handles that case end-to-end.)
//! - Rule 10.1–10.3 (`m.room.power_levels` content shape) —
//!   `validate::validate_pdu` via `check_power_levels`
//!   (`FormatError::PowerLevelsBadIntField`, `PowerLevelsBadObjectField`,
//!   `PowerLevelsBadUsers`).
//! - Rule 5.2 (`join_authorised_via_users_server` signature) —
//!   `UnverifiedWire::verify`, in signed deployments only.
//! - Third-party invite `signed.*` signature checks — not implemented.
//!
//! `check_auth_rules` is a pure function over an `Event` and a fully-resolved
//! `StateMap<Arc<Event>>` (state-before-event). The caller is responsible for
//! materialising the state map from a `StateProvider`.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use ruma::{OwnedUserId, RoomId, UserId};
use serde_json::Value;

use crate::provider::StateProvider;
use crate::validate::derive_create_event_id;
use crate::{AuthError, Event, StateMap, StateResError};

// ----------------- public API -----------------

/// Run the v12 authorization rules against `state` (state-before-event).
///
/// Pre:  `event` has passed `validate::parse_event` (wire format is
///       well-formed) AND `validate::validate_pdu` (semantic rules: for
///       `m.room.member` events, `state_key` and `content.membership` are
///       guaranteed present, so the rule-5 `.expect()`s below are safe).
///       The caller has also called `validate::validate_references` (room
///       exists, `prev_state_events` triad ok) — rule 2 references are
///       trusted here. `state` is the resolved state-before-event keyed by
///       `(type, state_key)`, materialised by the caller (`apply_pdu`)
///       by state-resolving over `event.prev_state_events` via the
///       `StateProvider`.
/// Post: `Ok(())` means the event passes v12 authorization against `state`
///       and may be applied. `Err(AuthError::*)` names the specific rule
///       that rejected — the event must not be applied — or
///       `AuthError::CreateUnavailable` if the room's create event could not
///       be resolved at all. Reads `provider` only to resolve the create
///       event when it is absent from `state` (v12 keeps create out of
///       `auth_events`); no mutation. Soft-fail handling
///       (auth-vs-current-state) is the caller's concern — `apply_pdu` runs
///       this function twice, once against state-before-event and once
///       against the current-state basis (for a state event, the state
///       resolved across our heads and its `prev_state_events`).
pub fn check_auth_rules(
    event: &Event,
    state: &StateMap<Arc<Event>>,
    provider: &dyn StateProvider,
) -> Result<(), AuthError> {
    // Rule 1 (m.room.create):
    //   1.1 prev_events absent       → validate::validate_pdu (CreateHasPrevEvents)
    //   1.2 room_id absent on wire   → validate::parse_event (CreateHasRoomId)
    //   1.3 room_version recognised  → validate::validate_pdu (UnrecognisedRoomVersion)
    //   1.4 additional_creators ok   → validate::validate_pdu (InvalidAdditionalCreators)
    //   1.5 terminal allow           → here.
    if event.event_type == "m.room.create" {
        return Ok(());
    }
    // Rule 2 (room_id ↔ accepted m.room.create event):
    //   validate::validate_references (UnknownRoom / RoomRejected / RoomTypeMismatch).
    // Rule 3 (auth_events): dead under MSC4242. Wire field rejected by
    // validate::parse_event (AuthEventsPresent); state-res uses
    // auth_events::calculate_auth_events instead.

    // AuthContext owns "create is implicit in v12": it resolves the room's
    // create event from `state`, falling back to deriving it from `room_id`
    // and fetching via `provider`. A failure to resolve create is surfaced as
    // a verdict (the event can't be authorized without its room's create).
    let ctx = AuthContext::new(&event.room_id, state, provider)
        .map_err(|_| AuthError::CreateUnavailable)?;

    check_rule_4_federation(event, &ctx)?;

    // Rule 5 (m.room.member): terminal for membership events; see
    // check_rule_5_member. 5.1 (state_key + content.membership presence) is
    // already enforced by validate::validate_pdu (via check_member).
    if event.event_type == "m.room.member" {
        return check_rule_5_member(event, &ctx);
    }

    check_rule_6_sender_joined(event, &ctx)?;

    // Rule 7 (m.room.third_party_invite): terminal; see
    // check_rule_7_third_party_invite.
    if event.event_type == "m.room.third_party_invite" {
        return check_rule_7_third_party_invite(event, &ctx);
    }

    check_rule_8_required_power_level(event, &ctx)?;

    // Rule 9 (state_key starts with `@`): validate::validate_pdu raises
    // FormatError::StateKeyAtSignSenderMismatch. (Excluded for m.room.member,
    // which rule 5 owns end-to-end.)

    // Rule 10 (m.room.power_levels): terminal; see
    // check_rule_10_power_levels. 10.1–10.3 (content shape) live in
    // validate::validate_pdu (via check_power_levels).
    if event.event_type == "m.room.power_levels" {
        return check_rule_10_power_levels(event, &ctx);
    }

    // Rule 11: terminal allow.
    Ok(())
}

// ----------------- AuthContext -----------------

/// Pre-computed views over state-before-event. Built once per
/// `check_auth_rules` call; rule sub-functions only borrow.
///
/// `pub(crate)` so `state_res::power_of_sender` can reuse the creator-set and
/// power-level parsing — under MSC4242 the "state" we hand it is the synthetic
/// 2-entry map (create + latest PL) derived from `event.auth_events`.
pub(crate) struct AuthContext<'a> {
    state: &'a StateMap<Arc<Event>>,
    create_event: Arc<Event>,
    creators: HashSet<OwnedUserId>,
    power_levels: PowerLevels,
    /// `true` if state-before-event has an `m.room.power_levels` event.
    /// Used by rule 10.5 ("no previous power_levels → allow").
    present_power_levels: bool,
    /// `m.federate` from the create event's content, defaulting to `true`
    /// when absent. Pre-parsed so rule 4 doesn't re-walk the create content.
    federate: bool,
    /// `create_event.sender.server_name()` — used by rule 4 to compare
    /// against `event.sender.server_name()`.
    create_domain: String,
}

impl<'a> AuthContext<'a> {
    /// Build the auth context. The room's `m.room.create` event is resolved
    /// first from `state` (the common case — state-before-event and the normal
    /// apply path always include it), then by deriving its id from `room_id`
    /// and fetching it from `provider`. v12 **excludes** create from
    /// `auth_events`, so state-res's restricted auth maps (built from
    /// `event.auth_events`) do not carry it — this is the single place that
    /// makes create implicit, so no caller has to remember to inject it.
    /// Errors with [`StateResError`] if create is resolvable from neither.
    pub(crate) fn new(
        room_id: &RoomId,
        state: &'a StateMap<Arc<Event>>,
        provider: &dyn StateProvider,
    ) -> Result<Self, StateResError> {
        let create_key = ("m.room.create".to_string(), String::new());
        let create_event = match state.get(&create_key) {
            Some(ev) => ev.clone(),
            None => {
                let create_id = derive_create_event_id(&room_id.to_owned()).ok_or_else(|| {
                    StateResError::Internal(format!("malformed room_id {room_id}"))
                })?;
                provider
                    .get_event(&create_id)?
                    .ok_or(StateResError::MissingEvent(create_id))?
            }
        };

        let create_content = parse_content(&create_event);
        let mut creators: HashSet<OwnedUserId> = HashSet::new();
        creators.insert(create_event.sender.clone());
        if let Some(arr) = create_content
            .get("additional_creators")
            .and_then(Value::as_array)
        {
            for entry in arr {
                // validate::check_create guarantees `[valid-user-id, ...]`
                // for every accepted event; a mismatch here means a corrupt
                // row or a validation regression (see
                // `AuthError::MalformedStateContent`).
                let uid: OwnedUserId = entry
                    .as_str()
                    .and_then(|s| s.parse().ok())
                    .ok_or(AuthError::MalformedStateContent {
                        event_type: "m.room.create",
                        detail: "additional_creators entry is not a valid user id",
                    })
                    .map_err(corrupt_state)?;
                creators.insert(uid);
            }
        }

        let federate = create_content
            .get("m.federate")
            .and_then(Value::as_bool)
            // `m.federate` "Defaults to true if key does not exist." per
            // <https://spec.matrix.org/v1.18/client-server-api/#mroomcreate>.
            .unwrap_or(true);
        let create_domain = create_event.sender.server_name().as_str().to_owned();

        let pl_event = state.get(&("m.room.power_levels".to_string(), String::new()));
        let present_power_levels = pl_event.is_some();
        let power_levels = PowerLevels::parse(pl_event.map(Arc::as_ref)).map_err(corrupt_state)?;

        Ok(Self {
            state,
            create_event,
            creators,
            power_levels,
            present_power_levels,
            federate,
            create_domain,
        })
    }

    /// User's effective power level. Creators have `i64::MAX` ("cannot be
    /// demoted to a lower power level, even through m.room.power_levels").
    pub(crate) fn user_power(&self, user: &UserId) -> i64 {
        if self.creators.contains(user) {
            return i64::MAX;
        }
        *self
            .power_levels
            .users
            .get(user.as_str())
            .unwrap_or(&self.power_levels.users_default)
    }

    /// Current membership of `user`, or `None` if absent.
    pub(crate) fn membership(&self, user: &UserId) -> Option<String> {
        let ev = self
            .state
            .get(&("m.room.member".to_string(), user.as_str().to_string()))?;
        parse_content(ev)
            .get("membership")
            .and_then(Value::as_str)
            .map(str::to_owned)
    }

    /// Current `join_rule`, defaulting to `invite` if no `m.room.join_rules`
    /// state event is in state.
    ///
    /// The `m.room.join_rules` schema at
    /// <https://spec.matrix.org/v1.18/client-server-api/#mroomjoin_rules>
    /// declares `join_rule` as required and does **not** specify a
    /// "no event present" fallback. We default to `invite` to match
    /// synapse's `event_auth.py` behaviour — this is the most restrictive
    /// reasonable default and matches the rule 5.3.4 invite/knock branch.
    pub(crate) fn join_rule(&self) -> String {
        self.state
            .get(&("m.room.join_rules".to_string(), String::new()))
            .and_then(|ev| {
                parse_content(ev)
                    .get("join_rule")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            })
            .unwrap_or_else(|| "invite".to_owned())
    }

    /// Whether `user` may authorise a restricted join (rule 5.3.5.2): joined,
    /// with power to invite.
    pub(crate) fn can_authorise_join(&self, user: &UserId) -> bool {
        self.membership(user).as_deref() == Some("join")
            && self.user_power(user) >= self.power_levels.invite
    }

    /// Required power level for `event`'s type. State events use
    /// `events[type]` or `state_default`; non-state use `events[type]` or
    /// `events_default`.
    fn required_power_for(&self, event: &Event) -> i64 {
        if let Some(level) = self.power_levels.events.get(&event.event_type) {
            return *level;
        }
        if event.state_key.is_some() {
            self.power_levels.state_default
        } else {
            self.power_levels.events_default
        }
    }
}

// ----------------- PowerLevels -----------------

struct PowerLevels {
    users_default: i64,
    events_default: i64,
    state_default: i64,
    ban: i64,
    redact: i64,
    kick: i64,
    invite: i64,
    users: HashMap<String, i64>,
    events: HashMap<String, i64>,
    notifications: HashMap<String, i64>,
}

impl PowerLevels {
    fn parse(event: Option<&Event>) -> Result<Self, AuthError> {
        // Field-level defaults per the `m.room.power_levels` schema. Every
        // string below is a verbatim "Defaults to X if unspecified." clause
        // from https://spec.matrix.org/v1.18/client-server-api/#mroompower_levels
        // (cross-ref: data/event-schemas/schema/m.room.power_levels.yaml in
        // matrix-org/matrix-spec).
        let mut out = PowerLevels {
            users_default: 0,  // "Defaults to 0 if unspecified."
            events_default: 0, // "Defaults to 0 if unspecified."
            state_default: 50, // "Defaults to 50 if unspecified."
            ban: 50,           // "Defaults to 50 if unspecified."
            redact: 50,        // "Defaults to 50 if unspecified."
            kick: 50,          // "Defaults to 50 if unspecified."
            invite: 0,         // "Defaults to 0 if unspecified."
            users: HashMap::new(),
            events: HashMap::new(),
            notifications: HashMap::new(),
        };
        let Some(ev) = event else { return Ok(out) };
        let content = parse_content(ev);
        // `validate::validate_pdu` (via `check_power_levels`) has rejected
        // non-integer scalars (`PowerLevelsBadIntField`) and
        // non-`{string: int}` objects (`PowerLevelsBadObjectField` /
        // `PowerLevelsBadUsers`) for every accepted event — and rejected
        // events never enter a state map — so every value below either
        // matches its expected shape or the field is absent. A mismatch
        // means a corrupt row or a validation regression; surfaced as
        // `MalformedStateContent` rather than a panic so one bad row can't
        // crash the room actor.
        const MALFORMED: fn(&'static str) -> AuthError =
            |detail| AuthError::MalformedStateContent {
                event_type: "m.room.power_levels",
                detail,
            };
        let take_scalar = |field: &'static str, slot: &mut i64| -> Result<(), AuthError> {
            if let Some(v) = content.get(field) {
                *slot = v.as_i64().ok_or_else(|| MALFORMED("non-integer scalar"))?;
            }
            Ok(())
        };
        take_scalar("users_default", &mut out.users_default)?;
        take_scalar("events_default", &mut out.events_default)?;
        take_scalar("state_default", &mut out.state_default)?;
        take_scalar("ban", &mut out.ban)?;
        take_scalar("redact", &mut out.redact)?;
        take_scalar("kick", &mut out.kick)?;
        take_scalar("invite", &mut out.invite)?;
        for (target, key) in [
            (&mut out.users, "users"),
            (&mut out.events, "events"),
            (&mut out.notifications, "notifications"),
        ] {
            if let Some(obj) = content.get(key) {
                let obj = obj
                    .as_object()
                    .ok_or_else(|| MALFORMED("map field is not an object"))?;
                for (k, v) in obj {
                    let n = v
                        .as_i64()
                        .ok_or_else(|| MALFORMED("non-integer map value"))?;
                    target.insert(k.clone(), n);
                }
            }
        }
        Ok(out)
    }
}

fn parse_content(event: &Event) -> Value {
    // `validate::parse_event` parsed this same raw JSON to land an Event;
    // round-tripping it here cannot fail.
    serde_json::from_str(event.content.get())
        .expect("validate::parse_event guarantees event.content is valid JSON")
}

/// Map a corrupt-state [`AuthError::MalformedStateContent`] into
/// `AuthContext::new`'s error domain. `StateResError::Internal` is the
/// established "storage-side fault, not a verdict about the event" carrier.
///
/// Where that fault-not-verdict intent actually holds: the
/// state-res walk callers (`power_of_sender`, IAC) propagate it as a
/// retryable fault; `check_auth_rules`, however, flattens every
/// `AuthContext::new` error into `AuthError::CreateUnavailable`, so on the
/// live apply path a corrupt state row surfaces as a REJECT verdict on the
/// incoming event. Both are only reachable via genuine DB corruption or a
/// validation regression (`from_wire` classification keeps malformed content
/// out of accepted rows, and rejected rows out of state maps) — the point of
/// this mapping is that neither path panics.
fn corrupt_state(err: AuthError) -> StateResError {
    StateResError::Internal(err.to_string())
}

// ----------------- rule 4 -----------------

fn check_rule_4_federation(event: &Event, ctx: &AuthContext) -> Result<(), AuthError> {
    // "If the content of the m.room.create event in the room state has the
    // property m.federate set to false, and the sender domain of the event
    // does not match the sender domain of the create event, reject."
    if ctx.federate {
        return Ok(());
    }
    let sender_domain = event.sender.server_name().as_str();
    if sender_domain == ctx.create_domain {
        return Ok(());
    }
    Err(AuthError::Rule4FederationDisallowed {
        sender_domain: sender_domain.to_owned(),
        create_domain: ctx.create_domain.clone(),
    })
}

// ----------------- rule 5 -----------------

fn check_rule_5_member(member_event: &Event, ctx: &AuthContext) -> Result<(), AuthError> {
    // Invariant: the top-level dispatcher only calls us for m.room.member.
    debug_assert_eq!(member_event.event_type, "m.room.member");

    // 5.1 (state_key + content.membership presence): enforced upstream by
    // validate::check_member (FormatError::MemberMissingStateKey /
    // MemberMissingMembership) — the `.expect()`s below are guaranteed safe
    // for events that reach the state-dependent authorization rules.
    // 5.2 (signature on join_authorised_via_users_server): checked at signed
    // admission by `UnverifiedWire::verify`.
    let state_key = member_event
        .state_key
        .as_deref()
        .expect("validate::check_member guarantees state_key on m.room.member");
    let content = parse_content(member_event);
    let membership = content
        .get("membership")
        .and_then(Value::as_str)
        .expect("validate::check_member guarantees content.membership on m.room.member")
        .to_owned();

    match membership.as_str() {
        "join" => check_rule_5_3_join(member_event, ctx, &content, state_key),
        "invite" => check_rule_5_4_invite(member_event, ctx, &content, state_key),
        "leave" => check_rule_5_5_leave(member_event, ctx, state_key),
        "ban" => check_rule_5_6_ban(member_event, ctx, state_key),
        "knock" => check_rule_5_7_knock(member_event, ctx, state_key),
        _ => Err(AuthError::Rule5_8_UnknownMembership(membership)),
    }
}

fn check_rule_5_3_join(
    member_event: &Event,
    ctx: &AuthContext,
    content: &Value,
    state_key: &str,
) -> Result<(), AuthError> {
    let sender = member_event.sender.as_str();

    // 5.3.1: "If the only previous event is an m.room.create and the
    // state_key is the sender of the m.room.create, allow."
    //
    // Under MSC4242 the room/state DAGs are linked separately, so the
    // "only previous event" condition must hold for both `prev_events`
    // and `prev_state_events` — and in both cases the sole entry must be
    // the create event.
    if member_event.prev_events.len() == 1
        && member_event.prev_events[0] == ctx.create_event.event_id
        && member_event.prev_state_events.len() == 1
        && member_event.prev_state_events[0] == ctx.create_event.event_id
        && state_key == ctx.create_event.sender.as_str()
    {
        return Ok(());
    }

    // 5.3.2: sender == state_key
    if sender != state_key {
        return Err(AuthError::Rule5_3_2_JoinSenderMismatch);
    }

    // 5.3.3: sender is banned
    if ctx.membership(member_event.sender.as_ref()).as_deref() == Some("ban") {
        return Err(AuthError::Rule5_3_3_JoinWhileBanned);
    }

    // 5.3.4 / 5.3.5 / 5.3.6 / 5.3.7
    let join_rule = ctx.join_rule();
    let current = ctx.membership(member_event.sender.as_ref());
    match join_rule.as_str() {
        "invite" | "knock" => match current.as_deref() {
            Some("invite") | Some("join") => Ok(()),
            _ => Err(AuthError::Rule5_3_4_JoinNotInvited),
        },
        "restricted" | "knock_restricted" => {
            if matches!(current.as_deref(), Some("join") | Some("invite")) {
                return Ok(());
            }
            let authoriser_str = content
                .get("join_authorised_via_users_server")
                .and_then(Value::as_str)
                .ok_or(AuthError::Rule5_3_5_RestrictedAuthoriserInvalid)?;
            let authoriser: OwnedUserId = authoriser_str
                .parse()
                .map_err(|_| AuthError::Rule5_3_5_RestrictedAuthoriserInvalid)?;
            if !ctx.can_authorise_join(&authoriser) {
                return Err(AuthError::Rule5_3_5_RestrictedAuthoriserInvalid);
            }
            Ok(())
        }
        "public" => Ok(()),
        _ => Err(AuthError::Rule5_3_7_JoinNotAllowed),
    }
}

fn check_rule_5_4_invite(
    member_event: &Event,
    ctx: &AuthContext,
    content: &Value,
    state_key: &str,
) -> Result<(), AuthError> {
    let target: OwnedUserId = state_key
        .parse()
        .map_err(|_| AuthError::InvalidMemberStateKey {
            state_key: state_key.to_owned(),
        })?;

    // 5.4.1: third_party_invite path
    if let Some(tpi) = content.get("third_party_invite") {
        return check_third_party_invite_path(member_event, ctx, tpi, &target);
    }

    // 5.4.2: sender joined
    if ctx.membership(member_event.sender.as_ref()).as_deref() != Some("join") {
        return Err(AuthError::Rule5_4_2_InviteSenderNotJoined);
    }

    // 5.4.3: target not already joined or banned
    if matches!(
        ctx.membership(&target).as_deref(),
        Some("join") | Some("ban")
    ) {
        return Err(AuthError::Rule5_4_3_InviteTargetJoinedOrBanned);
    }

    // 5.4.4 / 5.4.5: sender power vs invite level
    let sender_power = ctx.user_power(member_event.sender.as_ref());
    if sender_power >= ctx.power_levels.invite {
        return Ok(());
    }
    Err(AuthError::Rule5_4_5_InvitePowerInsufficient {
        sender: sender_power,
        needed: ctx.power_levels.invite,
    })
}

fn check_third_party_invite_path(
    member_event: &Event,
    ctx: &AuthContext,
    tpi: &Value,
    target: &OwnedUserId,
) -> Result<(), AuthError> {
    // "If target user is banned, reject."
    if ctx.membership(target).as_deref() == Some("ban") {
        return Err(AuthError::Rule5_4_1_ThirdPartyInviteInvalid(
            "target banned",
        ));
    }
    let signed = tpi
        .get("signed")
        .ok_or(AuthError::Rule5_4_1_ThirdPartyInviteInvalid("no signed"))?;
    let mxid = signed
        .get("mxid")
        .and_then(Value::as_str)
        .ok_or(AuthError::Rule5_4_1_ThirdPartyInviteInvalid("no mxid"))?;
    let token = signed
        .get("token")
        .and_then(Value::as_str)
        .ok_or(AuthError::Rule5_4_1_ThirdPartyInviteInvalid("no token"))?;
    if mxid != target.as_str() {
        return Err(AuthError::Rule5_4_1_ThirdPartyInviteInvalid(
            "mxid does not match state_key",
        ));
    }
    let tpi_event = ctx
        .state
        .get(&("m.room.third_party_invite".to_string(), token.to_string()))
        .ok_or(AuthError::Rule5_4_1_ThirdPartyInviteInvalid(
            "no matching m.room.third_party_invite",
        ))?;
    if tpi_event.sender != member_event.sender {
        return Err(AuthError::Rule5_4_1_ThirdPartyInviteInvalid(
            "sender does not match third_party_invite sender",
        ));
    }
    // The `signed` block's signature is not verified. Accept once a
    // `public_key` or `public_keys` is present on the invite.
    let tpi_content = parse_content(tpi_event);
    if tpi_content.get("public_key").is_some() || tpi_content.get("public_keys").is_some() {
        return Ok(());
    }
    Err(AuthError::Rule5_4_1_ThirdPartyInviteInvalid(
        "no public_key(s) on third_party_invite",
    ))
}

fn check_rule_5_5_leave(
    member_event: &Event,
    ctx: &AuthContext,
    state_key: &str,
) -> Result<(), AuthError> {
    let sender = member_event.sender.as_str();

    // 5.5.1: self-leave allowed iff current is invite/join/knock
    if sender == state_key {
        return match ctx.membership(member_event.sender.as_ref()).as_deref() {
            Some("invite") | Some("join") | Some("knock") => Ok(()),
            _ => Err(AuthError::Rule5_5_1_SelfLeaveInvalid),
        };
    }

    let target: OwnedUserId = state_key
        .parse()
        .map_err(|_| AuthError::InvalidMemberStateKey {
            state_key: state_key.to_owned(),
        })?;

    // 5.5.2: kick sender must be joined
    if ctx.membership(member_event.sender.as_ref()).as_deref() != Some("join") {
        return Err(AuthError::Rule5_5_2_LeaveSenderNotJoined);
    }

    let sender_power = ctx.user_power(member_event.sender.as_ref());
    let target_power = ctx.user_power(&target);

    // 5.5.3: unban (target currently banned) requires ban-level power
    if ctx.membership(&target).as_deref() == Some("ban") && sender_power < ctx.power_levels.ban {
        return Err(AuthError::Rule5_5_3_UnbanInsufficient {
            sender: sender_power,
            needed: ctx.power_levels.ban,
        });
    }

    // 5.5.4: kick — sender power ≥ kick level AND target power < sender power
    if sender_power >= ctx.power_levels.kick && target_power < sender_power {
        return Ok(());
    }
    Err(AuthError::Rule5_5_5_KickNotAllowed {
        sender: sender_power,
        target: target_power,
        kick_level: ctx.power_levels.kick,
    })
}

fn check_rule_5_6_ban(
    member_event: &Event,
    ctx: &AuthContext,
    state_key: &str,
) -> Result<(), AuthError> {
    let target: OwnedUserId = state_key
        .parse()
        .map_err(|_| AuthError::InvalidMemberStateKey {
            state_key: state_key.to_owned(),
        })?;

    // 5.6.1: sender joined
    if ctx.membership(member_event.sender.as_ref()).as_deref() != Some("join") {
        return Err(AuthError::Rule5_6_1_BanSenderNotJoined);
    }

    let sender_power = ctx.user_power(member_event.sender.as_ref());
    let target_power = ctx.user_power(&target);

    // 5.6.2: ban — sender power ≥ ban level AND target power < sender power
    if sender_power >= ctx.power_levels.ban && target_power < sender_power {
        return Ok(());
    }
    Err(AuthError::Rule5_6_3_BanNotAllowed {
        sender: sender_power,
        target: target_power,
        ban_level: ctx.power_levels.ban,
    })
}

fn check_rule_5_7_knock(
    member_event: &Event,
    ctx: &AuthContext,
    state_key: &str,
) -> Result<(), AuthError> {
    // 5.7.1: join_rule must be knock or knock_restricted
    let jr = ctx.join_rule();
    if jr != "knock" && jr != "knock_restricted" {
        return Err(AuthError::Rule5_7_1_KnockNotKnockable);
    }
    // 5.7.2: sender == state_key
    if member_event.sender.as_str() != state_key {
        return Err(AuthError::Rule5_7_2_KnockSenderMismatch);
    }
    // 5.7.3: current membership NOT in {ban, invite, join} → allow
    match ctx.membership(member_event.sender.as_ref()).as_deref() {
        Some("ban") | Some("invite") | Some("join") => {
            Err(AuthError::Rule5_7_4_KnockFromInvalidMembership)
        }
        _ => Ok(()),
    }
}

// ----------------- rule 6 -----------------

fn check_rule_6_sender_joined(event: &Event, ctx: &AuthContext) -> Result<(), AuthError> {
    if ctx.membership(event.sender.as_ref()).as_deref() == Some("join") {
        return Ok(());
    }
    Err(AuthError::Rule6_SenderNotJoined)
}

// ----------------- rule 7 -----------------

fn check_rule_7_third_party_invite(
    third_party_invite_event: &Event,
    ctx: &AuthContext,
) -> Result<(), AuthError> {
    // Invariant: the dispatcher only calls us for m.room.third_party_invite.
    debug_assert_eq!(
        third_party_invite_event.event_type,
        "m.room.third_party_invite"
    );

    let sender_power = ctx.user_power(third_party_invite_event.sender.as_ref());
    if sender_power >= ctx.power_levels.invite {
        return Ok(());
    }
    Err(AuthError::Rule7_ThirdPartyInviteInsufficient {
        sender: sender_power,
        needed: ctx.power_levels.invite,
    })
}

// ----------------- rule 8 -----------------

fn check_rule_8_required_power_level(event: &Event, ctx: &AuthContext) -> Result<(), AuthError> {
    let sender_power = ctx.user_power(event.sender.as_ref());
    let required = ctx.required_power_for(event);
    if sender_power >= required {
        return Ok(());
    }
    Err(AuthError::Rule8_RequiredPowerInsufficient {
        event_type: event.event_type.clone(),
        required,
        sender: sender_power,
    })
}

// ----------------- rule 10 -----------------

fn check_rule_10_power_levels(
    power_levels_event: &Event,
    ctx: &AuthContext,
) -> Result<(), AuthError> {
    // Invariant: the dispatcher only calls us for m.room.power_levels.
    debug_assert_eq!(power_levels_event.event_type, "m.room.power_levels");

    // 10.1–10.3 (content shape — integer scalars, {string: int} events /
    // notifications, {valid-user-id: int} users): enforced upstream by
    // validate::check_power_levels (FormatError::PowerLevelsBadIntField /
    // PowerLevelsBadObjectField / PowerLevelsBadUsers). 10.4–10.11 below.
    let content = parse_content(power_levels_event);

    // 10.4: users must not name any creator.
    if let Some(users) = content.get("users").and_then(Value::as_object) {
        for k in users.keys() {
            if let Ok(uid) = k.parse::<OwnedUserId>()
                && ctx.creators.contains(&uid)
            {
                return Err(AuthError::Rule10_4_CreatorInUsers(uid));
            }
        }
    }

    // 10.5: no previous power_levels event → allow.
    if !ctx.present_power_levels {
        return Ok(());
    }

    let new_pl = PowerLevels::parse(Some(power_levels_event))?;
    let cur_pl = &ctx.power_levels;
    let sender_power = ctx.user_power(power_levels_event.sender.as_ref());

    // Rule 10's alteration gates (10.6 / 10.7 / 10.8 / 10.9 / 10.10) only fire
    // when an entry is being *altered* — added, removed, or changed. Each
    // `if cur == new { continue; }` below short-circuits the unchanged case;
    // copying an existing power level forward unchanged is always allowed.

    // 10.6: scalar default-level alterations.
    //
    // Raw-presence comparison, like the 10.7/10.8 maps below: a key absent
    // on one side and explicitly present on the other *is* an alteration,
    // even when the explicit value equals the spec default (synapse
    // `_check_power_levels` contributes `None` for an absent key, never the
    // default). `PowerLevels::parse` substitutes defaults for absent keys,
    // so compare the raw contents instead; an absent side contributes no
    // value and cannot itself trigger a reject.
    let cur_content = ctx
        .state
        .get(&("m.room.power_levels".to_string(), String::new()))
        .map(|ev| parse_content(ev))
        // Unreachable: the 10.5 gate above returned unless a previous
        // power_levels event is in state.
        .unwrap_or(Value::Null);
    let scalars = [
        "users_default",
        "events_default",
        "state_default",
        "ban",
        "redact",
        "kick",
        "invite",
    ];
    for field in scalars {
        let cur = cur_content.get(field).and_then(Value::as_i64);
        let new = content.get(field).and_then(Value::as_i64);
        if cur == new {
            continue;
        }
        if let Some(cv) = cur
            && cv > sender_power
        {
            return Err(AuthError::Rule10_6_1_CurrentDefaultAboveSender {
                property: field.to_string(),
                value: cv,
                sender: sender_power,
            });
        }
        if let Some(nv) = new
            && nv > sender_power
        {
            return Err(AuthError::Rule10_6_2_NewDefaultAboveSender {
                property: field.to_string(),
                value: nv,
                sender: sender_power,
            });
        }
    }

    // 10.7 / 10.8: events and notifications maps.
    //
    // Raw-presence comparison, matching synapse `event_auth.py` —
    // `_check_power_levels` only treats an entry as unchanged when both the
    // old and new sides have it present AND equal. Adding an entry from
    // absent to explicit-anything (including the spec default) counts as
    // an addition under 10.8; removing one counts as a change under 10.7.
    // No map-wide default is applied for `notifications`; the spec only
    // documents `notifications.room = 50` and does not generalise.
    for (property, cur_map, new_map) in [
        ("events", &cur_pl.events, &new_pl.events),
        (
            "notifications",
            &cur_pl.notifications,
            &new_pl.notifications,
        ),
    ] {
        let mut all_keys: HashSet<&String> = HashSet::new();
        all_keys.extend(cur_map.keys());
        all_keys.extend(new_map.keys());
        for key in all_keys {
            let cur_val = cur_map.get(key);
            let new_val = new_map.get(key);
            if let (Some(cv), Some(nv)) = (cur_val, new_val)
                && cv == nv
            {
                continue;
            }
            if let Some(cv) = cur_val
                && *cv > sender_power
            {
                return Err(AuthError::Rule10_7_CurrentEventEntryAboveSender {
                    property: property.to_string(),
                    key: key.clone(),
                    value: *cv,
                    sender: sender_power,
                });
            }
            if let Some(nv) = new_val
                && *nv > sender_power
            {
                return Err(AuthError::Rule10_8_NewEventEntryAboveSender {
                    property: property.to_string(),
                    key: key.clone(),
                    value: *nv,
                    sender: sender_power,
                });
            }
        }
    }

    // 10.9 / 10.10: users map.
    let mut all_user_keys: HashSet<&String> = HashSet::new();
    all_user_keys.extend(cur_pl.users.keys());
    all_user_keys.extend(new_pl.users.keys());
    for key in all_user_keys {
        let cur_val = cur_pl.users.get(key);
        let new_val = new_pl.users.get(key);
        if cur_val == new_val {
            continue;
        }
        let uid: OwnedUserId = match key.parse() {
            Ok(u) => u,
            // `validate::validate_pdu` (via PowerLevelsBadUsers)
            // already rejects malformed user ids in the `users` map; this
            // arm is unreachable in practice.
            Err(_) => continue,
        };
        // 10.9: change/removal of an entry other than sender's own — current
        // value must be strictly less than sender's power.
        if power_levels_event.sender != uid
            && let Some(cv) = cur_val
            && *cv >= sender_power
        {
            return Err(AuthError::Rule10_9_CurrentUsersEntryAtOrAboveSender {
                user: uid.clone(),
                value: *cv,
                sender: sender_power,
            });
        }
        // 10.10: addition/change — new value must not exceed sender's power.
        if let Some(nv) = new_val
            && *nv > sender_power
        {
            return Err(AuthError::Rule10_10_NewUsersEntryAboveSender {
                user: uid,
                value: *nv,
                sender: sender_power,
            });
        }
    }

    // 10.11: terminal allow.
    Ok(())
}

// ============== tests ==============

#[cfg(test)]
mod tests;
