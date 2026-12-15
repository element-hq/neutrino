use super::*;
use crate::test_utils::next_ts;
use neutrino_event::ROOM_VERSION_ID;
use neutrino_event::event_builder::EventBuilder;
use ruma::room_id;
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};

fn eid(s: &str) -> OwnedEventId {
    s.parse().expect("test event id")
}

/// Build a default-shape `m.room.message` event with a chosen sender —
/// the auth_event tests only consult `event_type` and `sender` here.
fn message_from(sender: &str) -> Event {
    EventBuilder::new(
        sender.parse().expect("sender"),
        "m.room.message".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id!("!room:example.org").to_owned())
    .content(json!({ "msgtype": "m.text", "body": "hi" }))
    .origin_server_ts(next_ts())
    .build()
    .expect("valid message")
}

fn member(sender: &str, target: &str, content: Value) -> Event {
    EventBuilder::new(
        sender.parse().expect("sender"),
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id!("!room:example.org").to_owned())
    .state_key(target.to_owned())
    .content(content)
    .origin_server_ts(next_ts())
    .build()
    .expect("valid member")
}

/// Build a state map from `(type, state_key, event_id)` triples.
fn state(entries: &[(&str, &str, &str)]) -> StateMap<OwnedEventId> {
    let mut map: HashMap<(String, String), OwnedEventId> = HashMap::new();
    for (t, sk, id) in entries {
        map.insert(((*t).to_string(), (*sk).to_string()), eid(id));
    }
    map
}

fn as_set(ids: Vec<OwnedEventId>) -> HashSet<OwnedEventId> {
    ids.into_iter().collect()
}

// ---------- auth_event_keys ----------

#[test]
fn create_event_has_no_auth_events() {
    let ev = EventBuilder::new(
        "@alice:example.org".parse().expect("user id"),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .origin_server_ts(next_ts())
    .build()
    .expect("valid create");
    assert!(auth_event_keys(&ev).is_empty());
}

#[test]
fn non_member_keys() {
    let ev = message_from("@alice:example.org");
    assert_eq!(
        auth_event_keys(&ev),
        vec![
            ("m.room.power_levels".to_string(), String::new()),
            (
                "m.room.member".to_string(),
                "@alice:example.org".to_string()
            ),
        ]
    );
}

#[test]
fn v12_omits_create_event_key() {
    // Sanity: even when state contains a create event, auth_event_keys
    // for a non-create event must not ask for it.
    let ev = message_from("@alice:example.org");
    let keys = auth_event_keys(&ev);
    assert!(
        !keys.iter().any(|(t, _)| t == "m.room.create"),
        "v12 must not request m.room.create"
    );
}

#[test]
fn member_join_includes_join_rules_and_target() {
    let ev = member(
        "@alice:example.org",
        "@bob:example.org",
        json!({ "membership": "join" }),
    );
    assert_eq!(
        auth_event_keys(&ev),
        vec![
            ("m.room.power_levels".to_string(), String::new()),
            (
                "m.room.member".to_string(),
                "@alice:example.org".to_string()
            ),
            ("m.room.member".to_string(), "@bob:example.org".to_string()),
            ("m.room.join_rules".to_string(), String::new()),
        ]
    );
}

#[test]
fn member_leave_excludes_join_rules() {
    let ev = member(
        "@alice:example.org",
        "@bob:example.org",
        json!({ "membership": "leave" }),
    );
    let keys = auth_event_keys(&ev);
    assert!(!keys.iter().any(|(t, _)| t == "m.room.join_rules"));
    assert!(
        keys.iter()
            .any(|(t, sk)| t == "m.room.member" && sk == "@bob:example.org")
    );
}

#[test]
fn member_self_membership_dedups_target() {
    // sender == state_key — the (m.room.member, sender) pair must only
    // appear once.
    let ev = member(
        "@alice:example.org",
        "@alice:example.org",
        json!({ "membership": "join" }),
    );
    let keys = auth_event_keys(&ev);
    let member_entries: Vec<_> = keys.iter().filter(|(t, _)| t == "m.room.member").collect();
    assert_eq!(member_entries.len(), 1);
    assert_eq!(member_entries[0].1, "@alice:example.org");
}

#[test]
fn invite_with_third_party_invite_token() {
    let ev = member(
        "@alice:example.org",
        "@bob:example.org",
        json!({
            "membership": "invite",
            "third_party_invite": {
                "signed": { "token": "tok123" }
            }
        }),
    );
    let keys = auth_event_keys(&ev);
    assert!(
        keys.iter()
            .any(|(t, sk)| t == "m.room.third_party_invite" && sk == "tok123")
    );
}

#[test]
fn invite_without_third_party_invite_omits_it() {
    let ev = member(
        "@alice:example.org",
        "@bob:example.org",
        json!({ "membership": "invite" }),
    );
    let keys = auth_event_keys(&ev);
    assert!(!keys.iter().any(|(t, _)| t == "m.room.third_party_invite"));
}

#[test]
fn join_with_authoriser_includes_authoriser_member_event() {
    let ev = member(
        "@alice:example.org",
        "@alice:example.org",
        json!({
            "membership": "join",
            "join_authorised_via_users_server": "@carol:example.org"
        }),
    );
    let keys = auth_event_keys(&ev);
    assert!(
        keys.iter()
            .any(|(t, sk)| t == "m.room.member" && sk == "@carol:example.org")
    );
}

#[test]
fn join_authorised_only_applies_on_join_membership() {
    // join_authorised_via_users_server on a leave: irrelevant, ignored.
    let ev = member(
        "@alice:example.org",
        "@alice:example.org",
        json!({
            "membership": "leave",
            "join_authorised_via_users_server": "@carol:example.org"
        }),
    );
    let keys = auth_event_keys(&ev);
    assert!(
        !keys
            .iter()
            .any(|(t, sk)| t == "m.room.member" && sk == "@carol:example.org")
    );
}

#[test]
fn unrecognised_membership_excludes_join_rules() {
    // Defensive: an unknown membership value (not in {join, invite,
    // knock}) doesn't pull in join_rules. `auth_rules::check_rule_5_member`
    // rejects unknown values via rule 5.8 (`Rule5_8_UnknownMembership`).
    let ev = member(
        "@alice:example.org",
        "@bob:example.org",
        json!({ "membership": "lurking" }),
    );
    let keys = auth_event_keys(&ev);
    assert!(!keys.iter().any(|(t, _)| t == "m.room.join_rules"));
}

// ---------- calculate_auth_events ----------

#[test]
fn expected_resolves_keys_through_state() {
    let ev = message_from("@alice:example.org");
    let st = state(&[
        ("m.room.power_levels", "", "$pl:example.org"),
        (
            "m.room.member",
            "@alice:example.org",
            "$alice-mem:example.org",
        ),
    ]);
    assert_eq!(
        as_set(calculate_auth_events(&ev, &st)),
        as_set(vec![eid("$pl:example.org"), eid("$alice-mem:example.org")])
    );
}

#[test]
fn expected_drops_absent_entries() {
    // No power_levels and no sender member event in state → output is empty.
    let ev = message_from("@alice:example.org");
    let st = HashMap::new();
    assert!(calculate_auth_events(&ev, &st).is_empty());
}

#[test]
fn expected_v12_excludes_create_even_when_in_state() {
    // Put a create event in state under (m.room.create, "") — auth_events
    // must not include it.
    let ev = message_from("@alice:example.org");
    let st = state(&[
        ("m.room.create", "", "$create:example.org"),
        ("m.room.power_levels", "", "$pl:example.org"),
        (
            "m.room.member",
            "@alice:example.org",
            "$alice-mem:example.org",
        ),
    ]);
    let result = as_set(calculate_auth_events(&ev, &st));
    assert!(!result.contains(&eid("$create:example.org")));
    assert!(result.contains(&eid("$pl:example.org")));
    assert!(result.contains(&eid("$alice-mem:example.org")));
}

#[test]
fn expected_for_member_join_full_chain() {
    let ev = member(
        "@alice:example.org",
        "@bob:example.org",
        json!({ "membership": "join" }),
    );
    let st = state(&[
        ("m.room.power_levels", "", "$pl:example.org"),
        (
            "m.room.member",
            "@alice:example.org",
            "$alice-mem:example.org",
        ),
        ("m.room.member", "@bob:example.org", "$bob-mem:example.org"),
        ("m.room.join_rules", "", "$jr:example.org"),
    ]);
    assert_eq!(
        as_set(calculate_auth_events(&ev, &st)),
        as_set(vec![
            eid("$pl:example.org"),
            eid("$alice-mem:example.org"),
            eid("$bob-mem:example.org"),
            eid("$jr:example.org"),
        ])
    );
}
