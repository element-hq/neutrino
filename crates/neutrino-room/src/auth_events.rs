//! Auth events selection.
//!
//! Under MSC4242, `auth_events` is no longer carried on the wire; the server
//! calculates it from state-before-event using the algorithm in v1.18 §
//! Server-Server API § auth-events-selection.
//!
//! v12 modifies the algorithm by **excluding** the `m.room.create` event
//! from any calculated auth_events. The room is identified by its `room_id`
//! (event ID of the create event with `!` instead of `$`), not by an entry in
//! auth_events.
//!
//! The output of this module is consumed by state resolution
//! (auth chain difference, reverse-topological power ordering, and mainline
//! ordering all walk the auth chain — under MSC4242 that chain is built
//! from these calculated sets, not from a wire field).

use ruma::OwnedEventId;
use serde_json::Value;

use crate::{Event, StateMap};

/// The `(type, state_key)` pairs that the spec asks for as `auth_events` for
/// this event, in insertion order, deduplicated.
///
/// Pure with respect to room state — it inspects the event itself and that's
/// all. Useful for callers that want the *keys* without performing the state
/// lookup (e.g. tests, or storage layers that index by them).
pub fn auth_event_keys(event: &Event) -> Vec<(String, String)> {
    // m.room.create events authorise themselves and have no auth_events.
    if event.event_type == "m.room.create" {
        return Vec::new();
    }

    let mut keys: Vec<(String, String)> = Vec::new();

    // v12 specifically: do NOT include m.room.create.

    // Current m.room.power_levels event.
    add_unique(&mut keys, "m.room.power_levels", String::new());

    // Sender's current m.room.member event.
    add_unique(&mut keys, "m.room.member", event.sender.as_str().to_owned());

    // Membership-event-specific additions.
    if event.event_type == "m.room.member" {
        // Target user's current m.room.member event.
        if let Some(sk) = &event.state_key {
            add_unique(&mut keys, "m.room.member", sk.clone());
        }

        // Parse content for membership-specific lookups. If content is
        // malformed at this point parse_event would have rejected it; the
        // defensive fallback returns no extra entries.
        let content: Value = serde_json::from_str(event.content.get()).unwrap_or(Value::Null);
        let membership = content.get("membership").and_then(Value::as_str);

        // Current m.room.join_rules event when the new membership is one
        // that's gated by join rules.
        if matches!(membership, Some("join") | Some("invite") | Some("knock")) {
            add_unique(&mut keys, "m.room.join_rules", String::new());
        }

        // Third-party invite for `invite` memberships that reference one.
        if membership == Some("invite")
            && let Some(token) = content
                .get("third_party_invite")
                .and_then(|v| v.get("signed"))
                .and_then(|v| v.get("token"))
                .and_then(Value::as_str)
        {
            add_unique(&mut keys, "m.room.third_party_invite", token.to_owned());
        }

        // join_authorised_via_users_server (restricted-join flow): include
        // the authoriser's member event.
        if membership == Some("join")
            && let Some(authoriser) = content
                .get("join_authorised_via_users_server")
                .and_then(Value::as_str)
        {
            add_unique(&mut keys, "m.room.member", authoriser.to_owned());
        }
    }

    keys
}

/// Calculate the `auth_events` for `event` from `state` (state-before-event).
///
/// MSC4242: `auth_events` is no longer on the wire — servers calculate it for
/// every incoming event. This is the authoritative computation; state
/// resolution walks the auth chain by following these calculated sets.
///
/// Entries the spec asks for but that are absent from state are silently
/// dropped (matches the "if present" wording throughout the selection
/// algorithm).
pub fn calculate_auth_events(event: &Event, state: &StateMap<OwnedEventId>) -> Vec<OwnedEventId> {
    auth_event_keys(event)
        .into_iter()
        .filter_map(|key| state.get(&key).cloned())
        .collect()
}

fn add_unique(keys: &mut Vec<(String, String)>, event_type: &str, state_key: String) {
    let key = (event_type.to_string(), state_key);
    if !keys.contains(&key) {
        keys.push(key);
    }
}

#[cfg(test)]
mod tests;
