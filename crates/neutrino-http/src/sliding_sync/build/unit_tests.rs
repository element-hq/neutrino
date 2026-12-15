use std::collections::HashMap;

use neutrino_event::Event;
use neutrino_store::{EventStore, OobMembershipStore};
use ruma::events::StateEventType;
use ruma::{event_id, room_id, user_id};

use super::super::conn::RoomSent;
use super::super::tests::{make_event_from_json, no_shutdown, setup_joined_room};
use super::super::{Membership, SyncState};
use super::{
    CombinedCfg, build_room, diff_required_state, effective_range, required_state_matches,
};
use crate::test_support::fresh_store;

#[tokio::test]
async fn build_room_shapes_a_rescinded_invite_as_a_leave() {
    // The stub is a leave (the inviter rescinded): it is emitted as the
    // leave it is now, whatever it was ranked under.
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let room = room_id!("!remote:other.example.org");
    let leave = make_event_from_json(
        room,
        "m.room.member",
        Some(user.as_str()),
        user_id!("@bob:other.example.org"),
        90,
        serde_json::json!({
            "room_id": room.as_str(),
            "type": "m.room.member",
            "state_key": user.as_str(),
            "sender": "@bob:other.example.org",
            "origin_server_ts": 90,
            "content": {"membership": "leave"},
            "hashes": {"sha256": "abcDEF0123456789"},
            "prev_events": [],
            "prev_state_events": [],
        }),
    );
    store
        .put_oob_membership(room, user, &leave, neutrino_event::ROOM_VERSION_ID, None)
        .await
        .unwrap();
    let member = store.resolved_member_event(room, user).await.unwrap();
    assert_eq!(
        member.as_ref().map(|r| r.membership),
        Some(Membership::Leave)
    );
    let state = SyncState::new(store, no_shutdown());
    let cfg = CombinedCfg {
        timeline_limit: 5,
        required_state: Vec::new(),
        bump_stamp: 0,
    };

    let (room_out, _, _) = build_room(
        &state,
        user,
        &room.to_owned(),
        member,
        &cfg,
        true,
        false,
        true,
        &[],
        None,
    )
    .await
    .unwrap()
    .expect("the leave is emitted");
    assert!(room_out.invite_state.is_none());
    assert_eq!(room_out.timeline.len(), 1);
}

#[tokio::test]
async fn build_room_ends_a_departed_users_timeline_at_the_departure() {
    // Nothing sent after a kick reaches the kicked user, on the room's
    // first emission or in a later delta.
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let bob = user_id!("@bob:example.org");
    let room = room_id!("!hosted:example.org");
    setup_joined_room(&store, room, user).await;
    let message = |ts: u64, body: &str| {
        make_event_from_json(
            room,
            "m.room.message",
            None,
            bob,
            ts,
            serde_json::json!({
                "room_id": room.as_str(),
                "type": "m.room.message",
                "sender": bob.as_str(),
                "origin_server_ts": ts,
                "content": {"msgtype": "m.text", "body": body},
            }),
        )
    };
    let before = message(10, "before");
    let kick = make_event_from_json(
        room,
        "m.room.member",
        Some(user.as_str()),
        bob,
        20,
        serde_json::json!({
            "room_id": room.as_str(),
            "type": "m.room.member",
            "state_key": user.as_str(),
            "sender": bob.as_str(),
            "origin_server_ts": 20,
            "content": {"membership": "leave"},
        }),
    );
    let after = message(30, "after");
    for event in [&before, &kick, &after] {
        store.persist_event(event, &[]).await.unwrap();
    }
    let state = SyncState::new(store.clone(), no_shutdown());
    let cfg = CombinedCfg {
        timeline_limit: 5,
        required_state: Vec::new(),
        bump_stamp: 0,
    };
    let timeline_ids = |room_out: &super::response::Room| -> Vec<String> {
        room_out
            .timeline
            .iter()
            .filter_map(|e| e.get_field::<String>("event_id").ok().flatten())
            .collect()
    };

    let member = store.resolved_member_event(room, user).await.unwrap();
    let (initial, _, _) = build_room(
        &state,
        user,
        &room.to_owned(),
        member,
        &cfg,
        true,
        false,
        true,
        &[],
        None,
    )
    .await
    .unwrap()
    .expect("the left room is emitted");
    let ids = timeline_ids(&initial);
    assert!(ids.contains(&before.event_id.to_string()), "{ids:?}");
    assert_eq!(ids.last(), Some(&kick.event_id.to_string()));

    let member = store.resolved_member_event(room, user).await.unwrap();
    let delta = build_room(
        &state,
        user,
        &room.to_owned(),
        member,
        &cfg,
        false,
        false,
        false,
        std::slice::from_ref(&after),
        Some(&RoomSent::default()),
    )
    .await
    .unwrap();
    assert!(delta.is_none_or(|(room_out, _, _)| timeline_ids(&room_out).is_empty()));
}

#[tokio::test]
async fn build_room_emits_the_drained_delta_after_a_mid_build_kick() {
    // A message is drained for a room the connection already knows, then
    // a kick lands before the room is built. The room is still emitted
    // with the message: skipping it would lose the message, because the
    // cursor has already moved past it.
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let bob = user_id!("@bob:example.org");
    let room = room_id!("!hosted:example.org");
    setup_joined_room(&store, room, user).await;
    let message = make_event_from_json(
        room,
        "m.room.message",
        None,
        bob,
        10,
        serde_json::json!({
            "room_id": room.as_str(),
            "type": "m.room.message",
            "sender": bob.as_str(),
            "origin_server_ts": 10,
            "content": {"msgtype": "m.text", "body": "hi"},
        }),
    );
    store.persist_event(&message, &[]).await.unwrap();
    let kick = make_event_from_json(
        room,
        "m.room.member",
        Some(user.as_str()),
        bob,
        20,
        serde_json::json!({
            "room_id": room.as_str(),
            "type": "m.room.member",
            "state_key": user.as_str(),
            "sender": bob.as_str(),
            "origin_server_ts": 20,
            "content": {"membership": "leave"},
        }),
    );
    store.persist_event(&kick, &[]).await.unwrap();
    let member = store.resolved_member_event(room, user).await.unwrap();
    assert_eq!(
        member.as_ref().map(|r| r.membership),
        Some(Membership::Leave)
    );
    let state = SyncState::new(store, no_shutdown());
    let cfg = CombinedCfg {
        timeline_limit: 5,
        required_state: Vec::new(),
        bump_stamp: 0,
    };

    let (room_out, _, _) = build_room(
        &state,
        user,
        &room.to_owned(),
        member,
        &cfg,
        false,
        false,
        false,
        std::slice::from_ref(&message),
        Some(&RoomSent::default()),
    )
    .await
    .unwrap()
    .expect("the drained delta is emitted");
    let ids: Vec<_> = room_out
        .timeline
        .iter()
        .filter_map(|e| e.get_field::<String>("event_id").ok().flatten())
        .collect();
    assert_eq!(ids, vec![message.event_id.to_string()]);
}

#[test]
fn required_state_me_matches_only_callers_own_member() {
    let rules = vec![(StateEventType::RoomMember, "$ME".to_string())];
    let me = "@me:example.org";
    assert!(required_state_matches(
        &rules,
        me,
        "m.room.member",
        "@me:example.org"
    ));
    assert!(!required_state_matches(
        &rules,
        me,
        "m.room.member",
        "@other:example.org"
    ));
}

#[test]
fn required_state_lazy_matches_every_member() {
    // `$LAZY` is treated as `*` for the state key: every member matches.
    let rules = vec![(StateEventType::RoomMember, "$LAZY".to_string())];
    let me = "@me:example.org";
    assert!(required_state_matches(
        &rules,
        me,
        "m.room.member",
        "@me:example.org"
    ));
    assert!(required_state_matches(
        &rules,
        me,
        "m.room.member",
        "@other:example.org"
    ));
    // Type still has to match: `$LAZY` doesn't leak past m.room.member.
    assert!(!required_state_matches(&rules, me, "m.room.name", ""));
}

#[test]
fn effective_range_none_input_full_window() {
    assert_eq!(effective_range(None, 5), Some((0, 4)));
}

#[test]
fn effective_range_zero_total_returns_none() {
    assert_eq!(effective_range(Some((0, 4)), 0), None);
    assert_eq!(effective_range(None, 0), None);
}

#[test]
fn effective_range_clamps_upper_bound() {
    assert_eq!(effective_range(Some((0, 99)), 3), Some((0, 2)));
}

#[test]
fn effective_range_drops_fully_out_of_range() {
    // start ≥ total → drop.
    assert_eq!(effective_range(Some((10, 20)), 5), None);
}

/// `diff_required_state` correctly identifies a state key that was sent
/// before but no longer matches current state — regardless of whether
/// `EMIT_STATE_STUBS` is on or off (the caller decides whether to
/// surface it). Keeps coverage of the detection path even when the wire
/// emission is gated off.
#[test]
fn diff_required_state_detects_deletion() {
    let room = room_id!("!r:example.org");
    let user = user_id!("@u:example.org");
    let content_value = serde_json::json!({"name": "X"});
    let name_ev = Event {
        event_id: event_id!("$name:example.org").to_owned(),
        room_id: room.to_owned(),
        event_type: "m.room.name".to_string(),
        state_key: Some(String::new()),
        sender: user.to_owned(),
        origin_server_ts: 100,
        content: serde_json::value::to_raw_value(&content_value).unwrap(),
        prev_events: Vec::new(),
        prev_state_events: Vec::new(),
        auth_events: Vec::new(),
        rejected: false,
        soft_failed: false,
        transaction_id: None,
        raw: serde_json::value::to_raw_value(&serde_json::json!({
            "type": "m.room.name",
            "state_key": "",
            "content": content_value,
        }))
        .unwrap(),
    };

    // Pretend the previous sync sent this name event.
    let mut sent = RoomSent::default();
    sent.required_state_keys.insert(
        ("m.room.name".to_string(), String::new()),
        event_id!("$name:example.org").to_owned(),
    );

    // First call: name is still current → no change, no deletion.
    let current_state: HashMap<(String, String), Event> = {
        let mut m = HashMap::new();
        m.insert(("m.room.name".to_string(), String::new()), name_ev.clone());
        m
    };
    let rules = vec![(StateEventType::RoomName, String::new())];
    let (changed, deleted) =
        diff_required_state(&current_state, &rules, "@test:example.org", Some(&sent));
    assert!(changed.is_empty());
    assert!(deleted.is_empty());

    // Second call: current state no longer has the name → deletion
    // surfaced regardless of EMIT_STATE_STUBS.
    let empty_state: HashMap<(String, String), Event> = HashMap::new();
    let (changed, deleted) =
        diff_required_state(&empty_state, &rules, "@test:example.org", Some(&sent));
    assert!(changed.is_empty());
    assert_eq!(deleted, vec![("m.room.name".to_string(), String::new())]);
}

#[test]
fn effective_range_drops_inverted_range() {
    // a > b describes an empty interval; the slicing iterator would
    // silently zero-out. Drop explicitly so the malformed case is visible.
    assert_eq!(effective_range(Some((5, 2)), 10), None);
    // a == b is a valid single-element range, not inverted.
    assert_eq!(effective_range(Some((3, 3)), 10), Some((3, 3)));
}
