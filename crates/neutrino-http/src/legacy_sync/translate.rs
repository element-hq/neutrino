//! Pure translation helpers used by the legacy `/sync` stub.
//!
//! Three public functions:
//!
//! - [`parse_legacy_query`]: v3 query string → [`LegacyQuery`].
//! - [`synthesize_v5_request`]: [`LegacyQuery`] → [`msc4186::Request`].
//! - [`translate_response`]: [`SyncResponse`] → v3 JSON.
//!
//! The handler that ties them together lives in
//! `legacy_sync` proper; these helpers have no I/O, no awaits, and
//! no fallible logic on the happy path so they're easy to test.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Duration;

use crate::sliding_sync::SyncResponse;
use neutrino_event::event_view;
use neutrino_store::Membership;
use ruma::OwnedEventId;
use ruma::api::client::sync::sync_events::msc4186;
use ruma::events::{AnyStrippedStateEvent, AnySyncStateEvent, StateEventType};
use ruma::serde::Raw;
use serde_json::{Value, json};

/// Parsed v3 `/sync` query parameters.
///
/// Only the fields that influence the synthesized v5 request are kept;
/// `filter`, `full_state` and `set_presence` are read-and-discarded.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LegacyQuery {
    /// Opaque continuation token. Passed straight to v5 `pos`.
    pub since: Option<String>,
    /// Long-poll timeout. Defaults to zero (no waiting) when absent or
    /// unparseable, matching legacy `/sync` semantics.
    pub timeout: Duration,
    /// `true` iff the client advertised MSC4222 awareness via either
    /// `use_state_after=true` or `org.matrix.msc4222.use_state_after=true`.
    /// Unread: the translator dual-emits regardless.
    pub use_state_after: bool,
}

/// Parse a v3 `/sync` query parameter map.
///
/// Behaviour:
/// - `since` → `LegacyQuery::since`. An empty string (`?since=`) is treated
///   the same as absent — both mean "initial sync". Legacy `/sync` clients
///   routinely send `since=` empty on the first request; passing `Some("")`
///   through to v5 would be rejected as an invalid `pos` by the u64 parser.
/// - `timeout` → ms → `Duration`. Missing or unparseable → `Duration::ZERO`.
/// - `use_state_after` / `org.matrix.msc4222.use_state_after` → either with
///   value `"true"` (case-insensitive) flips `use_state_after` to `true`.
/// - `filter`, `full_state`, `set_presence` → silently ignored.
pub fn parse_legacy_query(query: &HashMap<String, String>) -> LegacyQuery {
    let since = query.get("since").filter(|s| !s.is_empty()).cloned();
    let timeout = query
        .get("timeout")
        .and_then(|s| s.parse::<u64>().ok())
        .map(Duration::from_millis)
        .unwrap_or(Duration::ZERO);
    let use_state_after = is_truthy(query.get("use_state_after"))
        || is_truthy(query.get("org.matrix.msc4222.use_state_after"));
    LegacyQuery {
        since,
        timeout,
        use_state_after,
    }
}

fn is_truthy(value: Option<&String>) -> bool {
    value
        .map(|v| v.eq_ignore_ascii_case("true"))
        .unwrap_or(false)
}

/// Build the synthesized [`msc4186::Request`] from a parsed legacy query.
///
/// Shape:
/// - `pos` carries `query.since` verbatim,
/// - `timeout` is `Some(d)` only when the legacy query asked for a non-zero
///   wait (legacy `/sync` defaults to "return immediately"; the v5 handler
///   treats `None` and `Some(ZERO)` the same way, so the distinction matters
///   only for log readability),
/// - `conn_id = Some("__legacy__")` so legacy and any real sliding-sync
///   sessions never collide in the `ConnRegistry`,
/// - exactly one list named `"all"` covering the full window with a
///   wildcard `required_state`. `StateEventType::from("*")` is the
///   wildcard form already exercised by the `required_state_wildcard_*`
///   tests in `sliding_sync/tests.rs` (e.g.
///   `required_state_wildcard_matches_everything` and
///   `required_state_wildcard_event_type_matches_specific_state_key`)
///   which round-trip through the v5 type and are matched by
///   `required_state_matches` in `build.rs` — using the wildcard avoids
///   enumerating event types and matches what the existing tests
///   verify works.
pub fn synthesize_v5_request(query: &LegacyQuery) -> msc4186::Request {
    let mut req = msc4186::Request::new();
    req.pos = query.since.clone();
    req.timeout = if query.timeout.is_zero() {
        None
    } else {
        Some(query.timeout)
    };
    req.conn_id = Some(LEGACY_CONN_ID.to_string());

    let mut list = msc4186::request::List::default();
    list.ranges = vec![(ruma::UInt::from(0u32), ruma::UInt::MAX)];
    // Wildcard required_state: verified to round-trip cleanly through ruma's
    // `StateEventType` / `msc4186::Request` machinery — see the doc comment on
    // this function and the matching tests in `sliding_sync/tests.rs`.
    list.room_details.required_state = vec![(StateEventType::from("*"), "*".to_string())];
    list.room_details.timeline_limit = ruma::UInt::from(LEGACY_TIMELINE_LIMIT);

    let mut lists = BTreeMap::new();
    lists.insert(LEGACY_LIST_NAME.to_string(), list);
    req.lists = lists;

    req.room_subscriptions = BTreeMap::new();
    req.extensions = Default::default();

    req
}

/// The `conn_id` legacy syncs reserve for themselves. Distinct namespace so
/// the `ConnRegistry` never collides legacy and real sliding-sync sessions
/// under the same `(user_id, conn_id)` key.
const LEGACY_CONN_ID: &str = "__legacy__";

/// Name of the single synthesized list. Arbitrary — the v5 handler keys
/// `Conn::lists` on this name internally and we never read it back.
const LEGACY_LIST_NAME: &str = "all";

/// Per-room timeline cap for the synthesized list. Matches the doc's
/// recommendation and is large enough that single-user complement tests
/// don't lose recent events to truncation.
const LEGACY_TIMELINE_LIMIT: u32 = 50;

/// Translate a v5 sliding-sync response into a legacy `/sync` JSON payload.
///
/// `resp.memberships` is the bucketing map keyed by `OwnedRoomId`, filled by
/// the v5 handler from the same read that built each room.
///
/// Bucketing rules:
/// - `Membership::Invite` → `rooms.invite` with the v5 `invite_state` lifted
///   verbatim under `invite_state.events`. No timeline, no state.
/// - `Membership::Join` → `rooms.join` with `timeline`, `state`,
///   `org.matrix.msc4222.state_after`, plus empty `ephemeral` and
///   `account_data`.
/// - `Membership::Knock` → emitted under `rooms.knock` with
///   `knock_state.events` carrying stripped state: see [`knock_room_shape`].
/// - `Membership::Leave` / `Membership::Ban` → `rooms.leave` with the
///   same per-room shape as a joined room (state delta + final timeline
///   for the kick / leave event).
/// - Rooms in the v5 response without a `memberships` entry: log via
///   `tracing::warn!`, then probe `room.invite_state` as a tiebreaker. If
///   v5 supplied stripped invite state we bucket into `rooms.invite` so
///   those events aren't lost; otherwise we graceful-default to
///   `rooms.join`. Only a direct subscription to a room the user has no
///   membership in lands here.
///
/// Per-room `prev_batch` is the empty string (no `/messages` impl); `limited`
/// is `false`. `state` and `org.matrix.msc4222.state_after` are dual-emitted
/// whether or not the client sent `use_state_after`; `state` omits the state
/// events the timeline carries, as it is the state before the timeline.
pub fn translate_response(resp: SyncResponse) -> Value {
    let mut join = serde_json::Map::new();
    let mut invite = serde_json::Map::new();
    let mut leave = serde_json::Map::new();
    let mut knock = serde_json::Map::new();

    // Each room is filed under the membership the sliding-sync builder read
    // when it built that room, so bucket and contents come from one read. A
    // room with no membership there (a direct subscription to a room the user
    // is not in) is shaped by probing what the builder emitted.
    for (room_id, room) in resp.response.rooms {
        let bucket = match resp.memberships.get(&room_id) {
            Some(Membership::Invite) => Bucket::Invite,
            Some(Membership::Join) => Bucket::Join,
            Some(Membership::Knock) => Bucket::Knock,
            Some(Membership::Leave) | Some(Membership::Ban) => Bucket::Leave,
            None => {
                tracing::warn!(
                    room_id = %room_id,
                    "translate_response: room missing from memberships map; probing invite_state",
                );
                if room.invite_state.is_some() {
                    Bucket::Invite
                } else {
                    Bucket::Join
                }
            }
        };

        let key = room_id.to_string();
        match bucket {
            Bucket::Invite => {
                invite.insert(key, invite_room_shape(&room));
            }
            Bucket::Join => {
                join.insert(key, joined_room_shape(&room));
            }
            Bucket::Leave => {
                leave.insert(key, joined_room_shape(&room));
            }
            Bucket::Knock => {
                knock.insert(key, knock_room_shape(&room));
            }
        }
    }

    json!({
        "next_batch": resp.response.pos,
        "rooms": {
            "join": Value::Object(join),
            "invite": Value::Object(invite),
            "leave": Value::Object(leave),
            "knock": Value::Object(knock),
        },
        "presence": {"events": []},
        "account_data": {"events": []},
        "to_device": {"events": []},
        "device_lists": {"changed": [], "left": []},
        "device_one_time_keys_count": {},
    })
}

/// Which top-level v3 bucket a v5-response room maps to.
#[derive(PartialEq, Eq)]
enum Bucket {
    Join,
    Invite,
    Leave,
    Knock,
}

/// Shape for a joined or left room. Both buckets use the identical shape;
/// the difference is *which* outer key they live under.
fn joined_room_shape(room: &msc4186::response::Room) -> Value {
    let event_id = |ev: &Raw<_>| ev.get_field::<OwnedEventId>("event_id").ok().flatten();
    let in_timeline: HashSet<OwnedEventId> = room.timeline.iter().filter_map(event_id).collect();
    let state_after: Vec<&Raw<AnySyncStateEvent>> = room.required_state.iter().collect();
    let state_events: Vec<&Raw<AnySyncStateEvent>> = room
        .required_state
        .iter()
        .filter(|ev| event_id(ev.cast_ref()).is_none_or(|id| !in_timeline.contains(&id)))
        .collect();
    json!({
        "timeline": {
            "events": room.timeline,
            "limited": false,
            "prev_batch": "",
        },
        "state": {
            "events": state_events,
        },
        "org.matrix.msc4222.state_after": {
            "events": state_after,
        },
        "ephemeral": {"events": []},
        "account_data": {"events": []},
    })
}

/// Shape for an invited room. v5's `invite_state` is already stripped state;
/// pass it through verbatim under `invite_state.events`.
fn invite_room_shape(room: &msc4186::response::Room) -> Value {
    let events: &[ruma::serde::Raw<ruma::events::AnyStrippedStateEvent>] =
        room.invite_state.as_deref().unwrap_or(&[]);
    json!({
        "invite_state": {
            "events": events,
        },
    })
}

/// Shape for a knocked room. A knock on a room this server is not in carries
/// the resident's `knock_room_state`, already stripped, in `invite_state`.
/// A knock on a room held here has no `invite_state`, so we lift
/// `required_state` instead — the user's own knock member event (and any
/// other state we requested via the wildcard) lives there. Each entry is
/// reshaped through [`strip_state_event`] so the emitted `knock_state.events`
/// carries only the four canonical stripped fields, matching the v3 spec.
fn knock_room_shape(room: &msc4186::response::Room) -> Value {
    let events: Vec<Raw<AnyStrippedStateEvent>> = match &room.invite_state {
        Some(stripped) => stripped.clone(),
        None => room
            .required_state
            .iter()
            .map(event_view::strip_state_event)
            .collect(),
    };
    json!({
        "knock_state": {
            "events": events,
        },
    })
}

#[cfg(test)]
mod tests;
