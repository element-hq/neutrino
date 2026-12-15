use super::*;
use ruma::events::AnyStrippedStateEvent;
use ruma::serde::Raw;
use ruma::{OwnedRoomId, room_id};
use serde_json::value::to_raw_value;

// ----- parse_legacy_query --------------------------------------------

fn query<const N: usize>(pairs: [(&str, &str); N]) -> HashMap<String, String> {
    pairs
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

#[test]
fn parse_query_empty() {
    let q = parse_legacy_query(&query([]));
    assert_eq!(q.since, None);
    assert_eq!(q.timeout, Duration::ZERO);
    assert!(!q.use_state_after);
}

#[test]
fn parse_query_since_passthrough() {
    let q = parse_legacy_query(&query([("since", "s_token_42")]));
    assert_eq!(q.since.as_deref(), Some("s_token_42"));
}

#[test]
fn parse_query_timeout_custom_ms() {
    let q = parse_legacy_query(&query([("timeout", "30000")]));
    assert_eq!(q.timeout, Duration::from_millis(30_000));
}

#[test]
fn parse_query_timeout_unparseable_falls_back_to_zero() {
    // Garbage strings don't error — legacy /sync clients sometimes
    // send `timeout=` (empty) or non-numeric values; we treat
    // "couldn't parse" the same as "absent" so the request still
    // succeeds with the no-wait default.
    let q = parse_legacy_query(&query([("timeout", "not-a-number")]));
    assert_eq!(q.timeout, Duration::ZERO);
}

#[test]
fn parse_query_use_state_after_plain() {
    let q = parse_legacy_query(&query([("use_state_after", "true")]));
    assert!(q.use_state_after);
}

#[test]
fn parse_query_use_state_after_prefixed() {
    let q = parse_legacy_query(&query([("org.matrix.msc4222.use_state_after", "true")]));
    assert!(q.use_state_after);
}

#[test]
fn parse_query_use_state_after_either_form_truthy() {
    // Both flags present and truthy → still true (no double-toggle).
    let q = parse_legacy_query(&query([
        ("use_state_after", "true"),
        ("org.matrix.msc4222.use_state_after", "true"),
    ]));
    assert!(q.use_state_after);
}

#[test]
fn parse_query_use_state_after_false_when_absent_or_off() {
    let q = parse_legacy_query(&query([("use_state_after", "false")]));
    assert!(!q.use_state_after);
    let q = parse_legacy_query(&query([("use_state_after", "")]));
    assert!(!q.use_state_after);
}

#[test]
fn parse_query_empty_since_treated_as_none() {
    // Legacy clients send `?since=` (empty) on initial sync. Empty
    // string must collapse to `None` — passing `Some("")` through
    // to v5 would be rejected as an invalid `pos` by its u64 parser.
    let q = parse_legacy_query(&query([("since", "")]));
    assert_eq!(q.since, None);
    // Non-empty values still pass through verbatim.
    let q = parse_legacy_query(&query([("since", "abc")]));
    assert_eq!(q.since.as_deref(), Some("abc"));
}

#[test]
fn parse_query_filter_full_state_set_presence_ignored() {
    // The parser must accept these three params without erroring and
    // not surface them in `LegacyQuery`.
    let q = parse_legacy_query(&query([
        ("filter", "0"),
        ("full_state", "true"),
        ("set_presence", "offline"),
    ]));
    assert_eq!(q.since, None);
    assert_eq!(q.timeout, Duration::ZERO);
    assert!(!q.use_state_after);
}

// ----- synthesize_v5_request -----------------------------------------

#[test]
fn synthesize_uses_legacy_conn_id() {
    let req = synthesize_v5_request(&LegacyQuery::default());
    assert_eq!(req.conn_id.as_deref(), Some(LEGACY_CONN_ID));
}

#[test]
fn synthesize_has_single_list_named_all() {
    let req = synthesize_v5_request(&LegacyQuery::default());
    assert_eq!(req.lists.len(), 1);
    assert!(req.lists.contains_key("all"));
}

#[test]
fn synthesize_list_ranges_and_timeline_limit() {
    let req = synthesize_v5_request(&LegacyQuery::default());
    let list = req.lists.get("all").expect("list \"all\" present");
    assert_eq!(
        list.ranges,
        vec![(ruma::UInt::from(0u32), ruma::UInt::MAX)],
        "full window",
    );
    assert_eq!(
        list.room_details.timeline_limit,
        ruma::UInt::from(50u32),
        "timeline_limit fixed at 50",
    );
}

#[test]
fn synthesize_required_state_wildcard() {
    let req = synthesize_v5_request(&LegacyQuery::default());
    let list = req.lists.get("all").expect("list present");
    assert_eq!(list.room_details.required_state.len(), 1);
    let (evt_type, state_key) = &list.room_details.required_state[0];
    assert_eq!(evt_type.to_string(), "*");
    assert_eq!(state_key, "*");
}

#[test]
fn synthesize_passes_pos_through() {
    let q = LegacyQuery {
        since: Some("xyz".to_string()),
        ..Default::default()
    };
    let req = synthesize_v5_request(&q);
    assert_eq!(req.pos.as_deref(), Some("xyz"));
}

#[test]
fn synthesize_timeout_none_when_zero() {
    let req = synthesize_v5_request(&LegacyQuery::default());
    assert_eq!(req.timeout, None);
}

#[test]
fn synthesize_timeout_some_when_nonzero() {
    let q = LegacyQuery {
        timeout: Duration::from_millis(12_345),
        ..Default::default()
    };
    let req = synthesize_v5_request(&q);
    assert_eq!(req.timeout, Some(Duration::from_millis(12_345)));
}

#[test]
fn synthesize_room_subscriptions_empty() {
    let req = synthesize_v5_request(&LegacyQuery::default());
    assert!(req.room_subscriptions.is_empty());
}

// ----- translate_response --------------------------------------------

/// Build a `msc4186::Response` with `pos = pos` and the supplied rooms.
fn make_response(
    pos: &str,
    rooms: Vec<(OwnedRoomId, msc4186::response::Room)>,
) -> msc4186::Response {
    let mut resp = msc4186::Response::new(pos.to_string());
    for (room_id, room) in rooms {
        resp.rooms.insert(room_id, room);
    }
    resp
}

/// Pair a v5 response with the memberships the builder would have read.
fn with_memberships(
    response: msc4186::Response,
    memberships: BTreeMap<OwnedRoomId, Membership>,
) -> SyncResponse {
    SyncResponse {
        response,
        memberships,
    }
}

/// Build a minimal `msc4186::response::Room` carrying one timeline event
/// (`type = "m.room.message"`) and one required_state event
/// (`m.room.name`). Returns the room plus the JSON snippets so tests
/// can assert on shape.
fn joined_room() -> msc4186::response::Room {
    let mut r = msc4186::response::Room::new();
    r.timeline = vec![ruma::serde::Raw::from_json(
        to_raw_value(&json!({
            "type": "m.room.message",
            "event_id": "$msg:example.org",
            "content": {"body": "hi"},
        }))
        .unwrap(),
    )];
    r.required_state = vec![ruma::serde::Raw::from_json(
        to_raw_value(&json!({
            "type": "m.room.name",
            "state_key": "",
            "content": {"name": "Room"},
        }))
        .unwrap(),
    )];
    r
}

/// Build a minimal invite-shape `msc4186::response::Room`. The v5 type
/// uses `Vec<Raw<AnyStrippedStateEvent>>` for invite_state, so we
/// pre-strip the events.
fn invite_room() -> msc4186::response::Room {
    let mut r = msc4186::response::Room::new();
    let stripped: Raw<AnyStrippedStateEvent> = Raw::from_json(
        to_raw_value(&json!({
            "type": "m.room.member",
            "state_key": "@u:example.org",
            "sender": "@inviter:example.org",
            "content": {"membership": "invite"},
        }))
        .unwrap(),
    );
    r.invite_state = Some(vec![stripped]);
    r
}

#[test]
fn translate_empty_response_has_only_stubs() {
    let resp = make_response("pos1", vec![]);
    let v = translate_response(with_memberships(resp, BTreeMap::new()));

    assert_eq!(v["next_batch"], "pos1");
    assert_eq!(v["rooms"]["join"], json!({}));
    assert_eq!(v["rooms"]["invite"], json!({}));
    assert_eq!(v["rooms"]["leave"], json!({}));
    assert_eq!(v["rooms"]["knock"], json!({}));
    assert_eq!(v["presence"], json!({"events": []}));
    assert_eq!(v["account_data"], json!({"events": []}));
    assert_eq!(v["to_device"], json!({"events": []}));
    assert_eq!(v["device_lists"], json!({"changed": [], "left": []}));
    assert_eq!(v["device_one_time_keys_count"], json!({}));
}

#[test]
fn translate_next_batch_equals_pos() {
    let resp = make_response("opaque-cursor-xyz", vec![]);
    let v = translate_response(with_memberships(resp, BTreeMap::new()));
    assert_eq!(v["next_batch"], "opaque-cursor-xyz");
}

#[test]
fn translate_joined_room_buckets_to_join_with_dual_state() {
    let r = room_id!("!joined:example.org").to_owned();
    let resp = make_response("p", vec![(r.clone(), joined_room())]);
    let mut memberships = BTreeMap::new();
    memberships.insert(r.clone(), Membership::Join);

    let v = translate_response(with_memberships(resp, memberships));
    let join = &v["rooms"]["join"];
    let room_v = &join[r.as_str()];
    assert!(!room_v.is_null(), "room landed in rooms.join");
    assert!(v["rooms"]["invite"][r.as_str()].is_null());
    assert!(v["rooms"]["leave"][r.as_str()].is_null());

    // Both `state` and `state_after` are present with identical
    // contents (single name event).
    let state_events = &room_v["state"]["events"];
    let state_after_events = &room_v["org.matrix.msc4222.state_after"]["events"];
    assert_eq!(state_events, state_after_events);
    assert_eq!(state_events.as_array().map(|a| a.len()), Some(1));

    // Per-room shape sanity.
    assert_eq!(room_v["timeline"]["limited"], json!(false));
    assert_eq!(room_v["timeline"]["prev_batch"], json!(""));
    assert_eq!(
        room_v["timeline"]["events"].as_array().map(|a| a.len()),
        Some(1)
    );
    assert_eq!(room_v["ephemeral"], json!({"events": []}));
    assert_eq!(room_v["account_data"], json!({"events": []}));
}

#[test]
fn translate_knock_buckets_to_knock() {
    // Knock rooms land in `rooms.knock` with `knock_state.events` carrying
    // **stripped** (`type` / `state_key` / `sender` / `content`)
    // projections of v5's `required_state`. The upstream handler doesn't
    // populate `invite_state` for knocks — its `is_invited` check matches
    // only `invite` — so `required_state` is the source field, but the v3
    // spec defines `knock_state` as stripped state, so the translator must
    // reshape each entry rather than passing the full state event through.
    let r = room_id!("!knocked:example.org").to_owned();

    // Build a room whose required_state event carries the full set of
    // server-side fields. Stripping must drop event_id, origin_server_ts,
    // unsigned, prev_content and room_id, keeping only the canonical four.
    let mut room = msc4186::response::Room::new();
    room.required_state = vec![ruma::serde::Raw::from_json(
        to_raw_value(&json!({
            "type": "m.room.member",
            "state_key": "@knocker:example.org",
            "sender": "@knocker:example.org",
            "content": {"membership": "knock"},
            "event_id": "$knock-evt:example.org",
            "origin_server_ts": 1_700_000_000_000u64,
            "unsigned": {"age": 42},
            "prev_content": {"membership": "leave"},
            "room_id": "!knocked:example.org",
        }))
        .unwrap(),
    )];
    let resp = make_response("p", vec![(r.clone(), room)]);
    let mut memberships = BTreeMap::new();
    memberships.insert(r.clone(), Membership::Knock);

    let v = translate_response(with_memberships(resp, memberships));
    let room_v = &v["rooms"]["knock"][r.as_str()];
    assert!(!room_v.is_null(), "knock room landed in rooms.knock");
    assert!(
        v["rooms"]["join"][r.as_str()].is_null(),
        "knock room must not appear in rooms.join",
    );
    assert!(
        v["rooms"]["invite"][r.as_str()].is_null(),
        "knock room must not appear in rooms.invite",
    );
    assert!(
        v["rooms"]["leave"][r.as_str()].is_null(),
        "knock room must not appear in rooms.leave",
    );

    // `knock_state.events` length matches the v5 `required_state` length.
    let events = room_v["knock_state"]["events"]
        .as_array()
        .expect("knock_state.events is an array");
    assert_eq!(events.len(), 1);

    // The event must be stripped: only the four canonical fields, no
    // event_id / origin_server_ts / unsigned / prev_content / room_id.
    let evt = &events[0];
    let obj = evt.as_object().expect("event is a JSON object");
    let keys: std::collections::BTreeSet<&str> = obj.keys().map(String::as_str).collect();
    assert_eq!(
        keys,
        ["content", "sender", "state_key", "type"]
            .into_iter()
            .collect::<std::collections::BTreeSet<_>>(),
        "knock_state events carry only the four canonical stripped fields",
    );
    assert_eq!(evt["type"], "m.room.member");
    assert_eq!(evt["state_key"], "@knocker:example.org");
    assert_eq!(evt["sender"], "@knocker:example.org");
    assert_eq!(evt["content"], json!({"membership": "knock"}));
    for dropped in [
        "event_id",
        "origin_server_ts",
        "unsigned",
        "prev_content",
        "room_id",
    ] {
        assert!(
            evt.get(dropped).is_none(),
            "stripped event must not carry {dropped}",
        );
    }
}

#[test]
fn translate_unknown_membership_falling_back_does_not_land_in_knock() {
    // The None-branch fallback (missing memberships entry → probe
    // invite_state → join) must never spill into the knock bucket.
    // Cover both fallback sub-paths:
    //   (a) no invite_state → join bucket
    //   (b) invite_state present → invite bucket
    // Neither should populate rooms.knock.
    let r_join = room_id!("!stray-join:example.org").to_owned();
    let r_invite = room_id!("!stray-invite:example.org").to_owned();
    let resp = make_response(
        "p",
        vec![
            (r_join.clone(), joined_room()),
            (r_invite.clone(), invite_room()),
        ],
    );
    let v = translate_response(with_memberships(resp, BTreeMap::new()));

    // Knock bucket stays empty.
    assert_eq!(
        v["rooms"]["knock"].as_object().map(|o| o.len()),
        Some(0),
        "fallback path must not produce knock entries",
    );
    assert!(v["rooms"]["knock"][r_join.as_str()].is_null());
    assert!(v["rooms"]["knock"][r_invite.as_str()].is_null());

    // And the rooms land where the fallback says they should.
    assert!(!v["rooms"]["join"][r_join.as_str()].is_null());
    assert!(!v["rooms"]["invite"][r_invite.as_str()].is_null());
}

#[test]
fn translate_invite_room_lifts_invite_state() {
    let r = room_id!("!invited:example.org").to_owned();
    let resp = make_response("p", vec![(r.clone(), invite_room())]);
    let mut memberships = BTreeMap::new();
    memberships.insert(r.clone(), Membership::Invite);

    let v = translate_response(with_memberships(resp, memberships));
    let room_v = &v["rooms"]["invite"][r.as_str()];
    assert!(!room_v.is_null(), "room landed in rooms.invite");
    assert!(v["rooms"]["join"][r.as_str()].is_null());
    assert!(v["rooms"]["leave"][r.as_str()].is_null());

    let events = room_v["invite_state"]["events"]
        .as_array()
        .expect("invite_state.events is an array");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["type"], "m.room.member");
    assert_eq!(events[0]["content"]["membership"], "invite");
}

#[test]
fn translate_leave_room_buckets_to_leave() {
    let r = room_id!("!left:example.org").to_owned();
    let resp = make_response("p", vec![(r.clone(), joined_room())]);
    let mut memberships = BTreeMap::new();
    memberships.insert(r.clone(), Membership::Leave);

    let v = translate_response(with_memberships(resp, memberships));
    assert!(!v["rooms"]["leave"][r.as_str()].is_null());
    assert!(v["rooms"]["join"][r.as_str()].is_null());
    assert!(v["rooms"]["invite"][r.as_str()].is_null());
}

#[test]
fn translate_ban_buckets_to_leave() {
    let r = room_id!("!banned:example.org").to_owned();
    let resp = make_response("p", vec![(r.clone(), joined_room())]);
    let mut memberships = BTreeMap::new();
    memberships.insert(r.clone(), Membership::Ban);

    let v = translate_response(with_memberships(resp, memberships));
    assert!(!v["rooms"]["leave"][r.as_str()].is_null());
}

#[test]
fn translate_multiple_rooms_correctly_bucketed() {
    let r_join = room_id!("!join:example.org").to_owned();
    let r_invite = room_id!("!invite:example.org").to_owned();
    let r_leave = room_id!("!leave:example.org").to_owned();
    let resp = make_response(
        "p",
        vec![
            (r_join.clone(), joined_room()),
            (r_invite.clone(), invite_room()),
            (r_leave.clone(), joined_room()),
        ],
    );
    let mut memberships = BTreeMap::new();
    memberships.insert(r_join.clone(), Membership::Join);
    memberships.insert(r_invite.clone(), Membership::Invite);
    memberships.insert(r_leave.clone(), Membership::Leave);

    let v = translate_response(with_memberships(resp, memberships));
    assert!(!v["rooms"]["join"][r_join.as_str()].is_null());
    assert!(!v["rooms"]["invite"][r_invite.as_str()].is_null());
    assert!(!v["rooms"]["leave"][r_leave.as_str()].is_null());
    assert_eq!(v["rooms"]["join"].as_object().map(|o| o.len()), Some(1));
    assert_eq!(v["rooms"]["invite"].as_object().map(|o| o.len()), Some(1));
    assert_eq!(v["rooms"]["leave"].as_object().map(|o| o.len()), Some(1));
}

#[test]
fn translate_unknown_membership_defaults_to_join() {
    // The handler ought to prefill `memberships` for every room in the v5
    // response, but the helper must degrade gracefully (warn + put in
    // join) rather than drop the room or panic.
    let r = room_id!("!stray:example.org").to_owned();
    let resp = make_response("p", vec![(r.clone(), joined_room())]);
    let v = translate_response(with_memberships(resp, BTreeMap::new()));
    assert!(
        !v["rooms"]["join"][r.as_str()].is_null(),
        "missing-from-memberships room falls into join bucket",
    );
}

#[test]
fn translate_unknown_membership_with_invite_state_buckets_to_invite() {
    // Race: a fresh invite lands between the membership pre-query and the
    // v5 call, so `memberships` lacks an entry but the v5 response
    // carries stripped invite_state. The helper must bucket into
    // `rooms.invite` and preserve the stripped events rather than
    // dropping them into a join-shaped envelope with empty timeline.
    let r = room_id!("!race-invite:example.org").to_owned();
    let resp = make_response("p", vec![(r.clone(), invite_room())]);
    // Note: empty memberships map — room is missing.
    let v = translate_response(with_memberships(resp, BTreeMap::new()));

    let room_v = &v["rooms"]["invite"][r.as_str()];
    assert!(
        !room_v.is_null(),
        "room with invite_state but no memberships entry landed in rooms.invite",
    );
    assert!(v["rooms"]["join"][r.as_str()].is_null());
    assert!(v["rooms"]["leave"][r.as_str()].is_null());

    let events = room_v["invite_state"]["events"]
        .as_array()
        .expect("invite_state.events is an array");
    assert_eq!(events.len(), 1, "stripped event preserved");
    assert_eq!(events[0]["type"], "m.room.member");
    assert_eq!(events[0]["content"]["membership"], "invite");
}

#[test]
fn translate_stubs_always_present_and_well_shaped() {
    let resp = make_response("p", vec![]);
    let v = translate_response(with_memberships(resp, BTreeMap::new()));
    assert_eq!(v["presence"]["events"], json!([]));
    assert_eq!(v["account_data"]["events"], json!([]));
    assert_eq!(v["to_device"]["events"], json!([]));
    assert_eq!(v["device_lists"]["changed"], json!([]));
    assert_eq!(v["device_lists"]["left"], json!([]));
    assert_eq!(v["device_one_time_keys_count"], json!({}));
}
