use std::collections::BTreeMap;
use std::sync::Arc;

use neutrino_event::ROOM_VERSION_ID;
use neutrino_event::event_id::base_version_event_id;
use neutrino_store::{Event, EventStore, OobMembershipStore, RoomStore};
use neutrino_store_sqlite::SqliteStore;
use ruma::api::client::sync::sync_events::msc4186::{Request, request};
use ruma::events::StateEventType;
use ruma::{OwnedRoomId, RoomId, UInt, UserId, room_id, user_id};
use serde_json::Value;

use super::conn::ConnKey;
use super::{SyncError, SyncState, handle};

/// A shutdown token that never fires — for tests exercising non-shutdown paths.
pub(super) fn no_shutdown() -> tokio_util::sync::CancellationToken {
    tokio_util::sync::CancellationToken::new()
}

/// The HTTP-wrapper backstop must sit strictly above the long-poll cap: a
/// healthy sync waits up to `MAX_LONG_POLL_TIMEOUT` plus a little build time,
/// so a backstop at or below that would kill healthy 30s long-polls as if they
/// were wedged. Guards against someone lowering `BACKSTOP_TIMEOUT` too far.
#[test]
fn backstop_sits_above_long_poll_cap() {
    assert!(super::BACKSTOP_TIMEOUT > super::MAX_LONG_POLL_TIMEOUT);
}

/// Wait until a long-poll on `(user_id, conn_id)` has subscribed to
/// its cancel signal and is in (or about to enter) its idle wait.
///
/// Deterministic alternative to `tokio::time::sleep(50ms)` for the cancel
/// and wake tests. The signal we observe is `cancel_gen.receiver_count() > 0`:
/// `super::handle` calls `entry.subscribe_cancel()` synchronously after
/// resolving the entry, so the receiver count bumps to 1 before the task
/// hits any `.await` that could yield indefinitely. Once we see > 0, the
/// task is past the cancel-subscribe point and any cancellation we issue
/// next will be observed (either immediately if the task is already in
/// `select!`, or on the next `.changed()` because `watch` values are
/// sticky).
///
/// `conn_id` matches the wire form: `None` → the empty-string default slot.
async fn wait_for_in_flight_cancel_sub<S>(
    state: &SyncState<S>,
    user_id: &UserId,
    conn_id: Option<&str>,
) {
    let key = ConnKey {
        user_id: user_id.to_owned(),
        conn_id: conn_id.unwrap_or_default().to_string(),
    };
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        if let Some(entry) = state.registry.get(&key).await
            && entry.cancel_gen.receiver_count() > 0
        {
            return;
        }
        if std::time::Instant::now() > deadline {
            panic!("long-poll never subscribed to its cancel signal within 2s");
        }
        tokio::task::yield_now().await;
    }
}

// -----------------------------------------------------------------------------
// Test fixtures.
//
// Each test owns its own file-backed `SqliteStore`. `open_in_memory` uses
// SQLite's shared-cache backing under a per-store UUID URI, which is fine for
// single-task tests but unsafe for the concurrent reader+writer workloads the
// long-poll tests drive (the shared-cache lock manager doesn't honour
// `busy_timeout`). A `TempDir` per test gives every case a private DB
// that auto-deletes on drop.
// -----------------------------------------------------------------------------

pub(super) use crate::test_support::fresh_store;

/// Build a `Event` whose JSON field is exactly the caller-supplied
/// `Value`. Lower-level helper — most tests want `make_event` (which
/// constructs the standard PDU wrapper); `make_event_from_json` is the
/// escape hatch when tests need to set `unsigned.invite_room_state` or
/// otherwise control the full body.
///
/// The `event_id` is derived from the canonical bytes of `json` via
/// [`base_version_event_id`], so a fixture's id matches its own bytes as a
/// real event's does. Callers that need to refer to the resulting
/// event_id capture it from the returned `Event`.
fn build_stored_event(
    room_id: &RoomId,
    event_type: &str,
    state_key: Option<&str>,
    sender: &UserId,
    origin_server_ts: u64,
    json: Value,
) -> Event {
    let raw = serde_json::value::to_raw_value(&json).expect("to_raw_value");
    let event_id = base_version_event_id(&raw).expect("test fixture must compute event_id");
    // Extract `content` to the canonical position; default `{}` if the
    // caller-supplied JSON doesn't include one (a small handful of
    // sliding-sync tests synthesise minimal fixtures).
    let content_value = json
        .get("content")
        .cloned()
        .unwrap_or(Value::Object(Default::default()));
    let content = serde_json::value::to_raw_value(&content_value).expect("content");
    Event {
        event_id,
        room_id: room_id.to_owned(),
        event_type: event_type.to_string(),
        state_key: state_key.map(String::from),
        sender: sender.to_owned(),
        origin_server_ts,
        content,
        prev_events: Vec::new(),
        prev_state_events: Vec::new(),
        auth_events: Vec::new(),
        rejected: false,
        soft_failed: false,
        transaction_id: None,
        raw,
    }
}

/// Build a `Event` whose `json` field is a flat object with the
/// standard PDU keys. Tests pass `content` separately so they don't have
/// to construct the wrapper themselves. The returned event's `event_id`
/// is derived from the canonical bytes via [`base_version_event_id`].
fn make_event(
    room_id: &RoomId,
    event_type: &str,
    state_key: Option<&str>,
    sender: &UserId,
    origin_server_ts: u64,
    content: Value,
) -> Event {
    let json = serde_json::json!({
        "room_id": room_id.as_str(),
        "type": event_type,
        "state_key": state_key,
        "sender": sender.as_str(),
        "origin_server_ts": origin_server_ts,
        "content": content,
    });
    build_stored_event(
        room_id,
        event_type,
        state_key,
        sender,
        origin_server_ts,
        json,
    )
}

/// Same as `make_event` but the caller supplies the full JSON body — used
/// when a test needs `unsigned.invite_room_state` or other top-level keys
/// the standard wrapper doesn't expose. The returned event's `event_id`
/// is derived from the canonical bytes via [`base_version_event_id`].
pub(super) fn make_event_from_json(
    room_id: &RoomId,
    event_type: &str,
    state_key: Option<&str>,
    sender: &UserId,
    origin_server_ts: u64,
    json: Value,
) -> Event {
    build_stored_event(
        room_id,
        event_type,
        state_key,
        sender,
        origin_server_ts,
        json,
    )
}

/// Build a minimal v12 `m.room.create` event for `room_id` with `creator` as
/// sender. Distinct rooms hash to distinct event_ids automatically because
/// the room_id is part of the canonical bytes.
///
/// `content.creator` is intentionally omitted — v12 / MSC4242 derive the
/// creator from the create event's `sender` and the explicit field is
/// deprecated.
fn create_event_for(room_id: &RoomId, creator: &UserId) -> Event {
    make_event(
        room_id,
        "m.room.create",
        Some(""),
        creator,
        0,
        serde_json::json!({"room_version": ROOM_VERSION_ID}),
    )
}

/// Open `room_id` in the store with `creator` as the create-event sender,
/// and immediately seed `creator`'s own `member=join` event. Mirrors the
/// production `createRoom` flow (`neutrino-http::lib::create_room`), which
/// writes the create event + the creator's join as a single atomic batch
/// via `RoomStore::create_room`. Tests that subsequently add other users'
/// membership events (invite/knock/leave/ban) get a room whose state is
/// reachable in production — without the creator's join, the room would
/// have a `m.room.create` but no member events at all, which production
/// never produces.
async fn setup_room(store: &SqliteStore, room_id: &RoomId, creator: &UserId) {
    let create = create_event_for(room_id, creator);
    let join = make_event(
        room_id,
        "m.room.member",
        Some(creator.as_str()),
        creator,
        0,
        serde_json::json!({"membership": "join"}),
    );
    store
        .create_room(&create, std::slice::from_ref(&join))
        .await
        .expect("create_room + creator-join succeeds");
}

/// Open `room_id` and immediately add a `member=join` event for `user` —
/// what most tests want: a room the test user is joined to.
pub(super) async fn setup_joined_room(store: &SqliteStore, room_id: &RoomId, user: &UserId) {
    let create = create_event_for(room_id, user);
    let join = make_event(
        room_id,
        "m.room.member",
        Some(user.as_str()),
        user,
        0,
        serde_json::json!({"membership": "join"}),
    );
    store
        .create_room(&create, std::slice::from_ref(&join))
        .await
        .expect("create_room+join succeeds");
}

/// Persist any pre-built event via the trait surface. Panics on error so the
/// failure is visible at the call site — every test in this module wants
/// "this seeding succeeded" as a precondition.
async fn seed(store: &SqliteStore, ev: &Event) {
    store
        .persist_event(ev, &[])
        .await
        .expect("persist_event succeeds");
}

/// Seed an `m.room.member` event with caller-controlled sender/target/
/// membership. Used by the kick / ban / self-leave / knock tests where the
/// sender-vs-target distinction matters. The event_id is derived from the
/// canonical bytes — callers that need it can `make_event` themselves and
/// seed manually instead.
async fn seed_member(
    store: &SqliteStore,
    room: &RoomId,
    target: &UserId,
    sender: &UserId,
    membership: &str,
    ts: u64,
) {
    let ev = make_event(
        room,
        "m.room.member",
        Some(target.as_str()),
        sender,
        ts,
        serde_json::json!({"membership": membership}),
    );
    seed(store, &ev).await;
}

// -----------------------------------------------------------------------------
// Common request shapes.
// -----------------------------------------------------------------------------

fn list_with(timeline_limit: u32, required: Vec<(StateEventType, &str)>) -> request::List {
    let mut list = request::List::default();
    list.ranges = vec![(UInt::from(0u32), UInt::from(99u32))];
    list.room_details.timeline_limit = UInt::from(timeline_limit);
    list.room_details.required_state = required
        .into_iter()
        .map(|(t, k)| (t, k.to_string()))
        .collect();
    list
}

// -----------------------------------------------------------------------------
// Initial sync, candidate rooms, range slicing.
// -----------------------------------------------------------------------------

#[tokio::test]
async fn initial_sync_with_no_lists_returns_empty_rooms_and_fresh_pos() {
    let (store, _tmp) = fresh_store().await;
    let state = SyncState::new(store, no_shutdown());
    let user = user_id!("@alice:example.org");

    let req = Request::new();
    let resp = handle(&state, user, req).await.unwrap().response;

    assert!(resp.rooms.is_empty(), "no rooms when no lists or subs");
    assert!(resp.lists.is_empty(), "no list results when no lists");
    let pos: u64 = resp.pos.parse().expect("pos is u64");
    assert!(pos >= 1, "pos advances past 0 on initial sync");
}

#[tokio::test]
async fn initial_sync_with_list_returns_joined_rooms_and_calls_storage() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let room_a = room_id!("!room-a:example.org");
    let room_b = room_id!("!room-b:example.org");

    setup_joined_room(&store, room_a, user).await;
    setup_joined_room(&store, room_b, user).await;
    seed(
        &store,
        &make_event(
            room_a,
            "m.room.message",
            None,
            user,
            1000,
            serde_json::json!({"body": "hello a", "msgtype": "m.text"}),
        ),
    )
    .await;
    seed(
        &store,
        &make_event(
            room_b,
            "m.room.message",
            None,
            user,
            2000,
            serde_json::json!({"body": "hello b", "msgtype": "m.text"}),
        ),
    )
    .await;

    let state = SyncState::new(store, no_shutdown());

    let mut req = Request::new();
    let mut lists = BTreeMap::new();
    lists.insert("all".to_string(), list_with(5, vec![]));
    req.lists = lists;

    let resp = handle(&state, user, req).await.unwrap().response;

    assert_eq!(resp.rooms.len(), 2, "both joined rooms returned");
    assert!(resp.rooms.contains_key(room_a));
    assert!(resp.rooms.contains_key(room_b));

    let a_result = resp.rooms.get(room_a).unwrap();
    assert_eq!(
        a_result.initial,
        Some(true),
        "initial=true on first emission"
    );
    // Timeline contains: create + member-join + message (3 events).
    assert!(
        !a_result.timeline.is_empty(),
        "timeline includes at least the message event"
    );

    let b_result = resp.rooms.get(room_b).unwrap();
    assert!(!b_result.timeline.is_empty());
    assert_eq!(
        b_result.bump_stamp,
        Some(UInt::from(2000u32)),
        "bump_stamp = origin_server_ts of latest event"
    );

    let list_result = resp.lists.get("all").unwrap();
    assert_eq!(list_result.count, UInt::from(2u32));
}

#[tokio::test]
async fn required_state_filters_current_state() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let room = room_id!("!room:example.org");
    // `setup_joined_room` writes create + member-join via `create_room`.
    setup_joined_room(&store, room, user).await;
    seed(
        &store,
        &make_event(
            room,
            "m.room.name",
            Some(""),
            user,
            300,
            serde_json::json!({"name": "Alice's room"}),
        ),
    )
    .await;

    let state = SyncState::new(store, no_shutdown());

    let mut req = Request::new();
    let mut lists = BTreeMap::new();
    lists.insert(
        "all".to_string(),
        list_with(
            10,
            vec![
                (StateEventType::RoomName, ""),
                (StateEventType::RoomCreate, ""),
            ],
        ),
    );
    req.lists = lists;

    let resp = handle(&state, user, req).await.unwrap().response;

    let room_result = resp.rooms.get(room).unwrap();
    let state_types: Vec<String> = room_result
        .required_state
        .iter()
        .map(|raw| raw.get_field::<String>("type").unwrap().unwrap())
        .collect();
    assert_eq!(state_types.len(), 2, "two state events emitted");
    assert!(state_types.contains(&"m.room.name".to_string()));
    assert!(state_types.contains(&"m.room.create".to_string()));
    assert!(
        !state_types.contains(&"m.room.member".to_string()),
        "member state not included since not in required_state"
    );
}

#[tokio::test]
async fn unknown_pos_returns_error() {
    let (store, _tmp) = fresh_store().await;
    let state = SyncState::new(store, no_shutdown());
    let user = user_id!("@alice:example.org");

    let mut req = Request::new();
    req.pos = Some("9999".to_string());
    let res = handle(&state, user, req).await;
    assert!(matches!(res, Err(SyncError::UnknownPos)));
}

#[tokio::test]
async fn second_sync_with_correct_pos_succeeds() {
    let (store, _tmp) = fresh_store().await;
    let state = SyncState::new(store, no_shutdown());
    let user = user_id!("@alice:example.org");

    let resp1 = handle(&state, user, Request::new()).await.unwrap().response;
    let pos1 = resp1.pos.clone();

    let mut req2 = Request::new();
    req2.pos = Some(pos1);
    let resp2 = handle(&state, user, req2).await;
    assert!(resp2.is_ok(), "valid pos accepted on second call");
}

#[tokio::test]
async fn invited_rooms_are_candidates() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let inviter = user_id!("@bob:example.org");
    let invited_room: &RoomId = room_id!("!invited:example.org");
    // Production gets the create event for an invited room over federation
    // alongside the invite. Tests simulate that arrival by writing the create
    // before the invite member event.
    setup_room(&store, invited_room, inviter).await;
    seed_member(&store, invited_room, user, inviter, "invite", 100).await;

    let state = SyncState::new(store, no_shutdown());

    let mut req = Request::new();
    let mut lists = BTreeMap::new();
    lists.insert("all".to_string(), list_with(5, vec![]));
    req.lists = lists;

    let resp = handle(&state, user, req).await.unwrap().response;

    let owned: OwnedRoomId = invited_room.to_owned();
    assert!(
        resp.rooms.contains_key(&owned),
        "invited room appears in candidates"
    );
}

/// Seed N rooms named `!room-{i}:example.org` each with `(create, join, msg)`
/// where the message's `origin_server_ts` is `ts[i]`. Returns the room IDs in
/// seed order so tests can assert membership against ranking-derived subsets.
async fn seed_rooms_with_timestamps(
    store: &SqliteStore,
    user: &UserId,
    timestamps: &[u64],
) -> Vec<OwnedRoomId> {
    let mut ids = Vec::with_capacity(timestamps.len());
    for (i, ts) in timestamps.iter().enumerate() {
        let room_id: OwnedRoomId = format!("!room-{i}:example.org").try_into().unwrap();
        setup_joined_room(store, &room_id, user).await;
        let ev = make_event(
            &room_id,
            "m.room.message",
            None,
            user,
            *ts,
            serde_json::json!({"body": "x", "msgtype": "m.text"}),
        );
        seed(store, &ev).await;
        ids.push(room_id);
    }
    ids
}

#[tokio::test]
async fn rooms_sorted_by_bump_stamp_desc() {
    // 3 rooms with descending bump stamps assigned to ascending room IDs —
    // room IDs sort opposite to bump_stamp, so any room_id-based ordering
    // would give different results than bump_stamp-based ordering.
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let ids = seed_rooms_with_timestamps(&store, user, &[300, 200, 100]).await;
    let state = SyncState::new(store, no_shutdown());

    let mut req = Request::new();
    let mut lists = BTreeMap::new();
    let mut list = request::List::default();
    list.ranges = vec![(UInt::from(0u32), UInt::from(1u32))];
    list.room_details.timeline_limit = UInt::from(5u32);
    lists.insert("top2".to_string(), list);
    req.lists = lists;

    let resp = handle(&state, user, req).await.unwrap().response;

    assert_eq!(resp.rooms.len(), 2, "exactly the top 2 returned");
    assert!(
        resp.rooms.contains_key(&ids[0]),
        "room with ts=300 included"
    );
    assert!(
        resp.rooms.contains_key(&ids[1]),
        "room with ts=200 included"
    );
    assert!(
        !resp.rooms.contains_key(&ids[2]),
        "room with ts=100 (rank 2) excluded by range [0,1]"
    );

    let list_result = resp.lists.get("top2").unwrap();
    assert_eq!(
        list_result.count,
        UInt::from(3u32),
        "count is full candidate set, not range size"
    );
}

#[tokio::test]
async fn range_slicing_returns_only_requested_indexes() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let timestamps: Vec<u64> = (1..=10).map(|i| i * 100).collect();
    let ids = seed_rooms_with_timestamps(&store, user, &timestamps).await;
    let state = SyncState::new(store, no_shutdown());

    let mut req = Request::new();
    let mut lists = BTreeMap::new();
    let mut list = request::List::default();
    list.ranges = vec![(UInt::from(2u32), UInt::from(4u32))];
    list.room_details.timeline_limit = UInt::from(1u32);
    lists.insert("slice".to_string(), list);
    req.lists = lists;

    let resp = handle(&state, user, req).await.unwrap().response;

    assert_eq!(resp.rooms.len(), 3, "range [2,4] is inclusive on both ends");
    assert!(resp.rooms.contains_key(&ids[7]));
    assert!(resp.rooms.contains_key(&ids[6]));
    assert!(resp.rooms.contains_key(&ids[5]));
    assert!(!resp.rooms.contains_key(&ids[9]), "rank 0 excluded");
    assert!(!resp.rooms.contains_key(&ids[4]), "rank 5 excluded");
}

#[tokio::test]
async fn subscription_bypasses_list_range() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let ids = seed_rooms_with_timestamps(&store, user, &[300, 200, 100]).await;
    let state = SyncState::new(store, no_shutdown());

    let mut req = Request::new();
    let mut lists = BTreeMap::new();
    let mut list = request::List::default();
    list.ranges = vec![(UInt::from(0u32), UInt::from(0u32))];
    list.room_details.timeline_limit = UInt::from(1u32);
    lists.insert("top1".to_string(), list);
    req.lists = lists;
    let mut subs = BTreeMap::new();
    let mut sub = request::RoomSubscription::default();
    sub.timeline_limit = UInt::from(1u32);
    subs.insert(ids[2].clone(), sub);
    req.room_subscriptions = subs;

    let resp = handle(&state, user, req).await.unwrap().response;

    assert!(
        resp.rooms.contains_key(&ids[0]),
        "list top includes rank-0 room"
    );
    assert!(
        resp.rooms.contains_key(&ids[2]),
        "subscription pulls in rank-2 room despite range [0,0]"
    );
    assert!(
        !resp.rooms.contains_key(&ids[1]),
        "rank-1 room not in list range and not subscribed"
    );
}

#[tokio::test]
async fn multi_range_request_only_honours_first() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let ids = seed_rooms_with_timestamps(&store, user, &[100, 200, 300, 400, 500]).await;
    let state = SyncState::new(store, no_shutdown());

    let mut req = Request::new();
    let mut lists = BTreeMap::new();
    let mut list = request::List::default();
    list.ranges = vec![
        (UInt::from(0u32), UInt::from(0u32)),
        (UInt::from(3u32), UInt::from(4u32)),
    ];
    list.room_details.timeline_limit = UInt::from(1u32);
    lists.insert("multi".to_string(), list);
    req.lists = lists;

    let resp = handle(&state, user, req).await.unwrap().response;
    assert_eq!(resp.rooms.len(), 1, "only the first range applied");
    assert!(resp.rooms.contains_key(&ids[4]));
}

#[tokio::test]
async fn invited_room_bump_stamp_uses_invitee_member_event() {
    // For an invited room we don't take the latest event in the room — we use
    // the invitee's own `m.room.member` event ts. Seed an invited room where
    // a later inviter-side member event would otherwise inflate bump_stamp.
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let inviter = user_id!("@bob:example.org");
    let invited = room_id!("!invited:example.org");
    setup_room(&store, invited, inviter).await;

    seed_member(&store, invited, user, inviter, "invite", 500).await;
    // A later member event in the same room — inviter's own state. Without
    // the per-membership branch this would inflate bump_stamp to 1000.
    seed_member(&store, invited, inviter, inviter, "join", 1000).await;

    let state = SyncState::new(store, no_shutdown());
    let mut req = Request::new();
    let mut lists = BTreeMap::new();
    lists.insert("all".to_string(), list_with(5, vec![]));
    req.lists = lists;

    let resp = handle(&state, user, req).await.unwrap().response;
    let owned: OwnedRoomId = invited.to_owned();
    let room = resp.rooms.get(&owned).expect("invited room emitted");
    assert_eq!(
        room.bump_stamp,
        Some(UInt::from(500u32)),
        "bump_stamp comes from the invitee's m.room.member event ts (500), \
         not the room's most recent event (1000)"
    );
}

#[tokio::test]
async fn list_count_independent_of_range_size() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let _ids = seed_rooms_with_timestamps(&store, user, &[100, 200, 300, 400, 500]).await;
    let state = SyncState::new(store, no_shutdown());

    let mut req = Request::new();
    let mut lists = BTreeMap::new();
    let mut list = request::List::default();
    list.ranges = vec![(UInt::from(0u32), UInt::from(0u32))];
    list.room_details.timeline_limit = UInt::from(1u32);
    lists.insert("one".to_string(), list);
    req.lists = lists;

    let resp = handle(&state, user, req).await.unwrap().response;

    assert_eq!(resp.rooms.len(), 1);
    let list_result = resp.lists.get("one").unwrap();
    assert_eq!(list_result.count, UInt::from(5u32));
}

// -----------------------------------------------------------------------------
// Deltas, `limited`, invite_state, name/avatar/counts, state stubs.
// -----------------------------------------------------------------------------

#[tokio::test]
async fn second_sync_returns_only_new_events() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let room = room_id!("!room:example.org");
    setup_joined_room(&store, room, user).await;
    seed(
        &store,
        &make_event(
            room,
            "m.room.message",
            None,
            user,
            1000,
            serde_json::json!({"body": "first", "msgtype": "m.text"}),
        ),
    )
    .await;
    let state = SyncState::new(store.clone(), no_shutdown());

    let mut req1 = Request::new();
    let mut lists = BTreeMap::new();
    lists.insert("all".to_string(), list_with(10, vec![]));
    req1.lists = lists.clone();

    let resp1 = handle(&state, user, req1).await.unwrap().response;
    let room1 = resp1.rooms.get(room).unwrap();
    assert!(
        !room1.timeline.is_empty(),
        "initial: snapshot includes the seed message"
    );
    assert_eq!(room1.num_live, None, "initial sync events are historical");

    // Add a second event between syncs.
    seed(
        &store,
        &make_event(
            room,
            "m.room.message",
            None,
            user,
            2000,
            serde_json::json!({"body": "second", "msgtype": "m.text"}),
        ),
    )
    .await;

    let mut req2 = Request::new();
    req2.pos = Some(resp1.pos.clone());
    req2.lists = lists;
    let resp2 = handle(&state, user, req2).await.unwrap().response;

    let room2 = resp2.rooms.get(room).unwrap();
    assert_eq!(
        room2.timeline.len(),
        1,
        "delta: only the new event, not the earlier snapshot"
    );
    // The wire bytes don't carry an `event_id` field (v12 / MSC4242 — the id
    // is the reference hash of the canonical bytes, not embedded in them), so
    // we identify the returned event via its body — which is unique per seed.
    let returned_body: String = room2.timeline[0]
        .get_field::<serde_json::Value>("content")
        .unwrap()
        .and_then(|c| c.get("body").and_then(|v| v.as_str()).map(str::to_owned))
        .expect("timeline event has content.body");
    assert_eq!(returned_body, "second");
    assert_eq!(
        room2.num_live,
        Some(UInt::from(1u32)),
        "delta events are live"
    );
}

#[tokio::test]
async fn third_sync_with_no_new_events_omits_room() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let room = room_id!("!room:example.org");
    setup_joined_room(&store, room, user).await;
    seed(
        &store,
        &make_event(
            room,
            "m.room.message",
            None,
            user,
            1000,
            serde_json::json!({"body": "x", "msgtype": "m.text"}),
        ),
    )
    .await;
    let state = SyncState::new(store, no_shutdown());

    let mut lists = BTreeMap::new();
    lists.insert("all".to_string(), list_with(5, vec![]));

    let mut req = Request::new();
    req.lists = lists.clone();
    let resp1 = handle(&state, user, req).await.unwrap().response;
    assert!(resp1.rooms.contains_key(room));

    let mut req2 = Request::new();
    req2.pos = Some(resp1.pos);
    req2.lists = lists;
    let resp2 = handle(&state, user, req2).await.unwrap().response;
    assert!(
        !resp2.rooms.contains_key(room),
        "no-update room omitted from delta"
    );
}

/// Rejected and soft-failed events are persisted (federation policy) but must
/// never surface to a client: not in an initial snapshot, and a delta window
/// containing only invisible events reads as "no update" (room omitted) —
/// exactly the ban-evasion traffic soft-fail exists to suppress.
#[tokio::test]
async fn rejected_and_soft_failed_events_hidden_from_sync() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let room = room_id!("!room:example.org");
    setup_joined_room(&store, room, user).await;
    let mut rejected = make_event(
        room,
        "m.room.message",
        None,
        user,
        1000,
        serde_json::json!({"body": "rejected", "msgtype": "m.text"}),
    );
    rejected.rejected = true;
    seed(&store, &rejected).await;
    let mut soft = make_event(
        room,
        "m.room.message",
        None,
        user,
        2000,
        serde_json::json!({"body": "soft-failed", "msgtype": "m.text"}),
    );
    soft.soft_failed = true;
    seed(&store, &soft).await;
    let state = SyncState::new(store.clone(), no_shutdown());

    let mut lists = BTreeMap::new();
    lists.insert("all".to_string(), list_with(10, vec![]));

    // Initial snapshot: the room emits (the user is joined) but neither
    // invisible event appears in the timeline.
    let mut req = Request::new();
    req.lists = lists.clone();
    let resp1 = handle(&state, user, req).await.unwrap().response;
    if let Some(r) = resp1.rooms.get(room) {
        for ev in &r.timeline {
            let body = ev
                .get_field::<serde_json::Value>("content")
                .unwrap()
                .and_then(|c| c.get("body").and_then(|v| v.as_str()).map(str::to_owned));
            assert!(
                body.as_deref() != Some("rejected") && body.as_deref() != Some("soft-failed"),
                "invisible event leaked into the initial snapshot: {body:?}"
            );
        }
    }

    // Delta window containing only invisible events → no update for the room.
    let mut soft2 = make_event(
        room,
        "m.room.message",
        None,
        user,
        3000,
        serde_json::json!({"body": "soft-failed-2", "msgtype": "m.text"}),
    );
    soft2.soft_failed = true;
    seed(&store, &soft2).await;
    let mut req2 = Request::new();
    req2.pos = Some(resp1.pos);
    req2.lists = lists.clone();
    let resp2 = handle(&state, user, req2).await.unwrap().response;
    assert!(
        !resp2.rooms.contains_key(room),
        "a delta of purely invisible events must read as no-update"
    );

    // A later visible event still syncs normally (the cursor recovers past
    // the invisible run).
    seed(
        &store,
        &make_event(
            room,
            "m.room.message",
            None,
            user,
            4000,
            serde_json::json!({"body": "visible", "msgtype": "m.text"}),
        ),
    )
    .await;
    let mut req3 = Request::new();
    req3.pos = Some(resp2.pos);
    req3.lists = lists;
    let resp3 = handle(&state, user, req3).await.unwrap().response;
    let room3 = resp3.rooms.get(room).expect("visible event emits the room");
    assert_eq!(
        room3.timeline.len(),
        1,
        "only the visible event in the delta"
    );
    let body: String = room3.timeline[0]
        .get_field::<serde_json::Value>("content")
        .unwrap()
        .and_then(|c| c.get("body").and_then(|v| v.as_str()).map(str::to_owned))
        .expect("timeline event has content.body");
    assert_eq!(body, "visible");
}

#[tokio::test]
async fn limited_set_when_timeline_truncated() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let room = room_id!("!room:example.org");
    setup_joined_room(&store, room, user).await;
    seed(
        &store,
        &make_event(
            room,
            "m.room.message",
            None,
            user,
            100,
            serde_json::json!({"body": "seed", "msgtype": "m.text"}),
        ),
    )
    .await;
    let state = SyncState::new(store.clone(), no_shutdown());

    let mut lists = BTreeMap::new();
    lists.insert("all".to_string(), list_with(2, vec![]));
    let mut req1 = Request::new();
    req1.lists = lists.clone();
    let resp1 = handle(&state, user, req1).await.unwrap().response;

    for i in 0..5 {
        seed(
            &store,
            &make_event(
                room,
                "m.room.message",
                None,
                user,
                200 + i,
                serde_json::json!({"body": "x", "msgtype": "m.text"}),
            ),
        )
        .await;
    }

    let mut req2 = Request::new();
    req2.pos = Some(resp1.pos);
    req2.lists = lists;
    let resp2 = handle(&state, user, req2).await.unwrap().response;
    let room_res = resp2.rooms.get(room).unwrap();
    assert_eq!(room_res.timeline.len(), 2, "capped at timeline_limit=2");
    assert!(
        room_res.limited,
        "limited=true when older delta events were dropped"
    );
}

#[tokio::test]
async fn required_state_not_re_sent_when_unchanged() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let room = room_id!("!room:example.org");
    setup_joined_room(&store, room, user).await;
    seed(
        &store,
        &make_event(
            room,
            "m.room.name",
            Some(""),
            user,
            100,
            serde_json::json!({"name": "Alice's room"}),
        ),
    )
    .await;
    let state = SyncState::new(store.clone(), no_shutdown());

    let mut lists = BTreeMap::new();
    lists.insert(
        "all".to_string(),
        list_with(5, vec![(StateEventType::RoomName, "")]),
    );

    let mut req1 = Request::new();
    req1.lists = lists.clone();
    let resp1 = handle(&state, user, req1).await.unwrap().response;
    let room1 = resp1.rooms.get(room).unwrap();
    assert_eq!(room1.required_state.len(), 1, "name emitted on first sync");

    seed(
        &store,
        &make_event(
            room,
            "m.room.message",
            None,
            user,
            200,
            serde_json::json!({"body": "x", "msgtype": "m.text"}),
        ),
    )
    .await;

    let mut req2 = Request::new();
    req2.pos = Some(resp1.pos);
    req2.lists = lists;
    let resp2 = handle(&state, user, req2).await.unwrap().response;
    let room2 = resp2.rooms.get(room).unwrap();
    assert!(
        room2.required_state.is_empty(),
        "name unchanged → not re-emitted on delta"
    );
}

/// Seed an invited-room scenario: an `m.room.member` event with
/// `membership = "invite"` for `user`, carrying the canonical pieces of
/// stripped state inside `unsigned.invite_room_state`. Mirrors what would
/// come in from a federation `/invite` call. Caller is responsible for
/// having called `setup_room` (or `setup_joined_room`) first so the
/// events-table FK to `rooms(room_id)` resolves.
async fn seed_invite(
    store: &SqliteStore,
    room: &RoomId,
    user: &UserId,
    inviter: &UserId,
    room_name: &str,
    ts: u64,
) {
    let invite_json = serde_json::json!({
        "room_id": room.as_str(),
        "type": "m.room.member",
        "state_key": user.as_str(),
        "sender": inviter.as_str(),
        "origin_server_ts": ts,
        "content": {"membership": "invite"},
        "unsigned": {
            "invite_room_state": [
                {
                    "type": "m.room.create",
                    "state_key": "",
                    "sender": inviter.as_str(),
                    "content": {"room_version": ROOM_VERSION_ID}
                },
                {
                    "type": "m.room.name",
                    "state_key": "",
                    "sender": inviter.as_str(),
                    "content": {"name": room_name}
                },
                {
                    "type": "m.room.member",
                    "state_key": inviter.as_str(),
                    "sender": inviter.as_str(),
                    "content": {"membership": "join"}
                }
            ]
        }
    });
    let invite_event = make_event_from_json(
        room,
        "m.room.member",
        Some(user.as_str()),
        inviter,
        ts,
        invite_json,
    );
    seed(store, &invite_event).await;
}

/// Build an out-of-band invite `m.room.member` `Event` for a room we don't
/// host: carries `hashes` (as a signed peer's invite would) and the
/// inviting server's stripped
/// `unsigned.invite_room_state`. `ts` is the invite's `origin_server_ts`, which
/// `bump_stamp_for_invited` ranks on.
fn oob_invite_event(
    room: &RoomId,
    invited: &UserId,
    inviter: &UserId,
    name: &str,
    ts: u64,
) -> Event {
    let invite_json = serde_json::json!({
        "room_id": room.as_str(),
        "type": "m.room.member",
        "state_key": invited.as_str(),
        "sender": inviter.as_str(),
        "origin_server_ts": ts,
        "content": {"membership": "invite"},
        "hashes": {"sha256": "abcDEF0123456789"},
        "prev_events": [],
        "prev_state_events": [],
        "unsigned": {
            "invite_room_state": [
                {"type": "m.room.name", "state_key": "", "sender": inviter.as_str(),
                 "content": {"name": name}},
                {"type": "m.room.member", "state_key": inviter.as_str(),
                 "sender": inviter.as_str(), "content": {"membership": "join"}}
            ]
        }
    });
    make_event_from_json(
        room,
        "m.room.member",
        Some(invited.as_str()),
        inviter,
        ts,
        invite_json,
    )
}

/// An out-of-band federated invite (no room state — stored via `OobMembershipStore`,
/// not `current_state`) must surface in sliding sync exactly like an in-room
/// invite: the room appears, carries `invite_state` (stripped state from the
/// invite's `unsigned.invite_room_state`), and its name lifts to the top level.
/// This is the OOB-invite read-path: `candidate_rooms` unions `oob_memberships` and
/// `build_invite_room` sources the event from `get_oob_membership`.
#[tokio::test]
async fn oob_invite_surfaces_in_sliding_sync() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let inviter = user_id!("@bob:other.example.org");
    // A room we do NOT host — no `setup_room`, no create event, no current_state.
    let room = room_id!("!remote:other.example.org");

    let invite_event = oob_invite_event(room, user, inviter, "Remote Room", 80);
    store
        .put_oob_membership(
            room,
            user,
            &invite_event,
            neutrino_event::ROOM_VERSION_ID,
            None,
        )
        .await
        .unwrap();

    let state = SyncState::new(store, no_shutdown());
    let mut req = Request::new();
    let mut lists = BTreeMap::new();
    lists.insert("all".to_string(), list_with(5, vec![]));
    req.lists = lists;
    let resp = handle(&state, user, req).await.unwrap().response;

    let room_res = resp
        .rooms
        .get(room)
        .expect("out-of-band invite room surfaces in sliding sync");
    assert!(
        room_res.timeline.is_empty(),
        "invited rooms don't carry a timeline"
    );
    let invite_state = room_res
        .invite_state
        .as_ref()
        .expect("invite_state populated for an OOB invite");
    let types: Vec<String> = invite_state
        .iter()
        .map(|raw| raw.get_field::<String>("type").unwrap().unwrap())
        .collect();
    assert!(
        types.contains(&"m.room.name".to_string()),
        "stripped invite_room_state passed through"
    );
    assert!(
        types.contains(&"m.room.member".to_string()),
        "invite membership itself included in invite_state"
    );
    assert_eq!(
        room_res.name.as_deref(),
        Some("Remote Room"),
        "room name lifted from stripped state for the OOB invite"
    );
}

/// Rejecting (or having rescinded) an out-of-band invite leaves the user's
/// leave event as the room's out-of-band membership. The room then surfaces
/// once more — the leave as its whole timeline and state, so a legacy client
/// sees it under `rooms.leave` — and not again after that.
#[tokio::test]
async fn oob_leave_surfaces_once_after_the_invite() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let inviter = user_id!("@bob:other.example.org");
    let room = room_id!("!remote:other.example.org");
    store
        .put_oob_membership(
            room,
            user,
            &oob_invite_event(room, user, inviter, "Remote Room", 80),
            neutrino_event::ROOM_VERSION_ID,
            None,
        )
        .await
        .unwrap();

    let state = SyncState::new(store.clone(), no_shutdown());
    let mut lists = BTreeMap::new();
    lists.insert("all".to_string(), list_with(5, vec![]));
    let mut req = Request::new();
    req.lists = lists.clone();
    let resp1 = handle(&state, user, req).await.unwrap().response;
    assert!(
        resp1.rooms[room].invite_state.is_some(),
        "first emission is the invite"
    );

    // The user declines: the completed leave (a real PDU: `hashes`, DAG
    // pointers) replaces the invite stub.
    let leave = make_event_from_json(
        room,
        "m.room.member",
        Some(user.as_str()),
        user,
        90,
        serde_json::json!({
            "room_id": room.as_str(),
            "type": "m.room.member",
            "state_key": user.as_str(),
            "sender": user.as_str(),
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

    let mut req2 = Request::new();
    req2.pos = Some(resp1.pos.clone());
    req2.lists = lists.clone();
    let resp2 = handle(&state, user, req2).await.unwrap().response;
    let left = resp2
        .rooms
        .get(room)
        .expect("the left room is emitted once more");
    assert!(left.invite_state.is_none(), "no longer an invite");
    assert_eq!(left.timeline.len(), 1, "the leave is the whole timeline");
    let ev = left.timeline[0]
        .get_field::<String>("event_id")
        .unwrap()
        .unwrap();
    assert_eq!(ev, leave.event_id.as_str());
    assert_eq!(
        left.required_state.len(),
        1,
        "and the whole state, for the legacy `rooms.leave.state` shape"
    );

    let mut req3 = Request::new();
    req3.pos = Some(resp2.pos.clone());
    req3.lists = lists;
    let resp3 = handle(&state, user, req3).await.unwrap().response;
    assert!(
        !resp3.rooms.contains_key(room),
        "an already-emitted out-of-band leave is not re-sent"
    );
}

#[tokio::test]
async fn re_invite_after_rejection_is_emitted_on_the_same_connection() {
    // invite → reject → invite again, all on one connection. The second invite
    // is a new member event and must reach the client; an emission rule of
    // "only if the room was never emitted on this connection" would drop it.
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let inviter = user_id!("@bob:other.example.org");
    let room = room_id!("!remote:other.example.org");
    let put = |ev: Event| {
        let store = store.clone();
        async move {
            store
                .put_oob_membership(room, user, &ev, neutrino_event::ROOM_VERSION_ID, None)
                .await
                .unwrap();
        }
    };
    put(oob_invite_event(room, user, inviter, "Remote Room", 80)).await;

    let state = SyncState::new(store.clone(), no_shutdown());
    let mut lists = BTreeMap::new();
    lists.insert("all".to_string(), list_with(5, vec![]));
    let sync = |pos: Option<String>| {
        let lists = lists.clone();
        let state = &state;
        async move {
            let mut req = Request::new();
            req.pos = pos;
            req.lists = lists;
            handle(state, user, req).await.unwrap().response
        }
    };

    let resp1 = sync(None).await;
    assert!(resp1.rooms[room].invite_state.is_some(), "first invite");

    // Same invite, next sync: not re-sent.
    let resp2 = sync(Some(resp1.pos.clone())).await;
    assert!(
        !resp2.rooms.contains_key(room),
        "an unchanged invite is not retransmitted"
    );

    // Rejected: the leave replaces the stub and is emitted once.
    put(make_event_from_json(
        room,
        "m.room.member",
        Some(user.as_str()),
        user,
        90,
        serde_json::json!({
            "room_id": room.as_str(),
            "type": "m.room.member",
            "state_key": user.as_str(),
            "sender": user.as_str(),
            "origin_server_ts": 90,
            "content": {"membership": "leave"},
            "hashes": {"sha256": "abcDEF0123456789"},
            "prev_events": [],
            "prev_state_events": [],
        }),
    ))
    .await;
    let resp3 = sync(Some(resp2.pos.clone())).await;
    assert!(resp3.rooms[room].invite_state.is_none(), "the leave");

    // Re-invited: a new invite event, emitted as an invite again.
    put(oob_invite_event(room, user, inviter, "Remote Room", 100)).await;
    let resp4 = sync(Some(resp3.pos.clone())).await;
    let again = resp4
        .rooms
        .get(room)
        .expect("the re-invite is emitted on the same connection");
    assert!(again.invite_state.is_some(), "as an invite");
}

#[tokio::test]
async fn in_room_membership_wins_over_oob_invite_stub() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let inviter = user_id!("@bob:other.example.org");
    let room = room_id!("!shared:example.org");

    // An OOB invite stub arrives first …
    let stub = oob_invite_event(room, user, inviter, "Stale Invite", 50);
    store
        .put_oob_membership(room, user, &stub, neutrino_event::ROOM_VERSION_ID, None)
        .await
        .unwrap();
    // … and is then superseded: we host the room and the user joins for real.
    // Order is the point — the stub is stale because it is *older*, not
    // because it is out-of-band (see `ResolvedMembership`).
    setup_joined_room(&store, room, user).await;

    let state = SyncState::new(store, no_shutdown());
    let mut req = Request::new();
    let mut lists = BTreeMap::new();
    lists.insert("all".to_string(), list_with(5, vec![]));
    req.lists = lists;
    let resp = handle(&state, user, req).await.unwrap().response;

    let room_res = resp.rooms.get(room).expect("the joined room is present");
    assert!(
        room_res.invite_state.is_none(),
        "in-room join membership wins: the room is NOT rendered as an invite \
         despite the lingering OOB stub"
    );
    // And it appears exactly once — the store resolves the two sources into
    // a single row per room.
    assert_eq!(resp.lists.get("all").unwrap().count, UInt::from(1u32));
}

/// Out-of-band invites rank by their invite member-event `origin_server_ts`
/// (via `bump_stamp_for_invited`), not by room id. Two OOB invites whose room
/// ids sort opposite to their timestamps: the higher-ts one must take the top
/// slot.
#[tokio::test]
async fn oob_invites_rank_by_member_event_ts() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let inviter = user_id!("@bob:other.example.org");
    // room ids sort `!a-…` < `!z-…`; timestamps are the inverse, so a room-id
    // sort would rank `older` first — only a ts sort puts `newer` on top.
    let newer = room_id!("!z-newer:other.example.org");
    let older = room_id!("!a-older:other.example.org");
    store
        .put_oob_membership(
            newer,
            user,
            &oob_invite_event(newer, user, inviter, "Newer", 900),
            neutrino_event::ROOM_VERSION_ID,
            None,
        )
        .await
        .unwrap();
    store
        .put_oob_membership(
            older,
            user,
            &oob_invite_event(older, user, inviter, "Older", 100),
            neutrino_event::ROOM_VERSION_ID,
            None,
        )
        .await
        .unwrap();

    let state = SyncState::new(store, no_shutdown());
    let mut req = Request::new();
    let mut lists = BTreeMap::new();
    let mut list = request::List::default();
    list.ranges = vec![(UInt::from(0u32), UInt::from(0u32))];
    list.room_details.timeline_limit = UInt::from(5u32);
    lists.insert("top".to_string(), list);
    req.lists = lists;

    let resp = handle(&state, user, req).await.unwrap().response;

    assert_eq!(
        resp.rooms.len(),
        1,
        "range [0,0] yields exactly the top room"
    );
    assert!(
        resp.rooms.contains_key(newer),
        "the higher-ts OOB invite (bump_stamp 900) ranks first, not the lower room id"
    );
    assert!(
        !resp.rooms.contains_key(older),
        "the lower-ts OOB invite falls below the [0,0] range"
    );
    assert_eq!(
        resp.lists.get("top").unwrap().count,
        UInt::from(2u32),
        "both OOB invites are counted in the candidate set"
    );
}

#[tokio::test]
async fn invited_room_emits_invite_state() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let inviter = user_id!("@bob:example.org");
    let room = room_id!("!invite:example.org");
    setup_room(&store, room, inviter).await;

    let invite_json = serde_json::json!({
        "room_id": room.as_str(),
        "type": "m.room.member",
        "state_key": user.as_str(),
        "sender": inviter.as_str(),
        "origin_server_ts": 80,
        "content": {"membership": "invite"},
        "unsigned": {
            "invite_room_state": [
                {
                    "type": "m.room.create",
                    "state_key": "",
                    "sender": inviter.as_str(),
                    "content": {"room_version": ROOM_VERSION_ID}
                },
                {
                    "type": "m.room.name",
                    "state_key": "",
                    "sender": inviter.as_str(),
                    "content": {"name": "Bob's invite"}
                },
                {
                    "type": "m.room.avatar",
                    "state_key": "",
                    "sender": inviter.as_str(),
                    "content": {"url": "mxc://example.org/invite-avatar"}
                },
                {
                    "type": "m.room.member",
                    "state_key": inviter.as_str(),
                    "sender": inviter.as_str(),
                    "content": {"membership": "join"}
                }
            ]
        }
    });
    let invite_event = make_event_from_json(
        room,
        "m.room.member",
        Some(user.as_str()),
        inviter,
        80,
        invite_json,
    );
    seed(&store, &invite_event).await;

    let state = SyncState::new(store, no_shutdown());
    let mut req = Request::new();
    let mut lists = BTreeMap::new();
    lists.insert("all".to_string(), list_with(5, vec![]));
    req.lists = lists;
    let resp = handle(&state, user, req).await.unwrap().response;

    let room_res = resp.rooms.get(room).unwrap();
    assert!(
        room_res.timeline.is_empty(),
        "invited rooms don't carry a timeline"
    );
    let invite_state = room_res
        .invite_state
        .as_ref()
        .expect("invite_state populated for invites");
    let types: Vec<String> = invite_state
        .iter()
        .map(|raw| raw.get_field::<String>("type").unwrap().unwrap())
        .collect();
    assert!(types.contains(&"m.room.create".to_string()));
    assert!(types.contains(&"m.room.name".to_string()));
    assert!(types.contains(&"m.room.avatar".to_string()));
    let member_count = types
        .iter()
        .filter(|t| t.as_str() == "m.room.member")
        .count();
    assert_eq!(member_count, 2);

    assert_eq!(
        room_res.name.as_deref(),
        Some("Bob's invite"),
        "name lifted from invite_room_state"
    );
    match &room_res.avatar {
        ruma::JsOption::Some(uri) => assert_eq!(uri.as_str(), "mxc://example.org/invite-avatar"),
        _ => panic!("avatar should be Some, lifted from invite_room_state"),
    }
}

#[tokio::test]
async fn fresh_invite_emitted_while_existing_invite_pending() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let inviter = user_id!("@bob:example.org");
    let room_a = room_id!("!a:example.org");
    let room_b = room_id!("!b:example.org");

    setup_room(&store, room_a, inviter).await;
    seed_invite(&store, room_a, user, inviter, "Room A", 100).await;
    let state = SyncState::new(store.clone(), no_shutdown());

    let mut lists = BTreeMap::new();
    lists.insert("all".to_string(), list_with(5, vec![]));

    let mut req1 = Request::new();
    req1.lists = lists.clone();
    let resp1 = handle(&state, user, req1).await.unwrap().response;
    let a_first = resp1
        .rooms
        .get(room_a)
        .expect("A in first response")
        .invite_state
        .as_ref()
        .expect("invite_state populated on first emission");
    assert!(!a_first.is_empty());

    let mut req2 = Request::new();
    req2.pos = Some(resp1.pos);
    req2.lists = lists.clone();
    let resp2 = handle(&state, user, req2).await.unwrap().response;
    assert!(
        !resp2.rooms.contains_key(room_a),
        "A no longer in response — invite_state already delivered"
    );

    setup_room(&store, room_b, inviter).await;
    seed_invite(&store, room_b, user, inviter, "Room B", 200).await;

    let mut req3 = Request::new();
    req3.pos = Some(resp2.pos);
    req3.lists = lists;
    let resp3 = handle(&state, user, req3).await.unwrap().response;

    let b_invite_state = resp3
        .rooms
        .get(room_b)
        .expect("B in third response")
        .invite_state
        .as_ref()
        .expect("invite_state populated for the new invite");
    let b_types: Vec<String> = b_invite_state
        .iter()
        .map(|raw| raw.get_field::<String>("type").unwrap().unwrap())
        .collect();
    assert!(b_types.contains(&"m.room.name".to_string()));
    assert!(b_types.iter().any(|t| t == "m.room.member"));

    // Pin the stripped state to room B specifically — a regression where A's
    // `invite_room_state` leaks into B's response would pass the `contains`
    // checks above (both invites carry `m.room.name`), so we also assert on
    // the name's value and confirm there's no `Room A`-named entry.
    let b_name = b_invite_state
        .iter()
        .find_map(|raw| {
            let ty = raw.get_field::<String>("type").ok().flatten()?;
            if ty != "m.room.name" {
                return None;
            }
            let content = raw
                .get_field::<serde_json::Value>("content")
                .ok()
                .flatten()?;
            content
                .get("name")
                .and_then(|v| v.as_str())
                .map(str::to_owned)
        })
        .expect("m.room.name present in B's stripped state");
    assert_eq!(b_name, "Room B", "B's stripped name event belongs to B");
    assert!(
        !b_invite_state.iter().any(|raw| {
            raw.get_field::<serde_json::Value>("content")
                .ok()
                .flatten()
                .and_then(|c| c.get("name").and_then(|v| v.as_str()).map(str::to_owned))
                .is_some_and(|n| n == "Room A")
        }),
        "B's stripped state must not contain Room A's name"
    );

    assert!(
        !resp3.rooms.contains_key(room_a),
        "A's invite is still pending but not re-emitted"
    );
}

#[tokio::test]
async fn name_avatar_and_counts_emitted() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let bob = user_id!("@bob:example.org");
    let carol = user_id!("@carol:example.org");
    let room = room_id!("!room:example.org");
    // `setup_joined_room` covers create + alice-join.
    setup_joined_room(&store, room, user).await;

    seed(
        &store,
        &make_event(
            room,
            "m.room.name",
            Some(""),
            user,
            100,
            serde_json::json!({"name": "Alice's room"}),
        ),
    )
    .await;
    seed(
        &store,
        &make_event(
            room,
            "m.room.avatar",
            Some(""),
            user,
            110,
            serde_json::json!({"url": "mxc://example.org/abc"}),
        ),
    )
    .await;
    seed_member(&store, room, bob, bob, "join", 130).await;
    seed_member(&store, room, carol, user, "invite", 140).await;

    let state = SyncState::new(store, no_shutdown());
    let mut req = Request::new();
    let mut lists = BTreeMap::new();
    lists.insert("all".to_string(), list_with(5, vec![]));
    req.lists = lists;
    let resp = handle(&state, user, req).await.unwrap().response;

    let room_res = resp.rooms.get(room).unwrap();
    assert_eq!(room_res.name.as_deref(), Some("Alice's room"));
    match &room_res.avatar {
        ruma::JsOption::Some(uri) => assert_eq!(uri.as_str(), "mxc://example.org/abc"),
        _ => panic!("avatar should be Some"),
    }
    assert_eq!(room_res.joined_count, Some(UInt::from(2u32)));
    assert_eq!(
        room_res.invited_count,
        Some(UInt::from(1u32)),
        "carol's invite counted"
    );
}

// -----------------------------------------------------------------------------
// Request validation + extension echoes.
// -----------------------------------------------------------------------------

#[tokio::test]
async fn conn_id_over_16_chars_rejected() {
    let (store, _tmp) = fresh_store().await;
    let state = SyncState::new(store, no_shutdown());
    let user = user_id!("@alice:example.org");

    let mut req = Request::new();
    req.conn_id = Some("this-string-is-way-longer-than-sixteen".to_string());
    let res = handle(&state, user, req).await;
    assert!(matches!(res, Err(SyncError::BadRequest(_))));
}

#[tokio::test]
async fn conn_id_at_limit_16_chars_accepted() {
    // MSC4186 limits `conn_id` to ≤16 characters. Boundary test: exactly
    // 16 chars must be accepted.
    let (store, _tmp) = fresh_store().await;
    let state = SyncState::new(store, no_shutdown());
    let user = user_id!("@alice:example.org");

    let mut req = Request::new();
    let id = "x".repeat(16);
    req.conn_id = Some(id);
    let res = handle(&state, user, req).await;
    assert!(
        res.is_ok(),
        "16-char conn_id sits exactly at the MSC4186 limit and must be \
         accepted, got: {res:?}"
    );
}

#[tokio::test]
async fn conn_id_at_17_chars_rejected() {
    // Boundary test: 17 chars (one over the MSC4186 limit) must be rejected.
    let (store, _tmp) = fresh_store().await;
    let state = SyncState::new(store, no_shutdown());
    let user = user_id!("@alice:example.org");

    let mut req = Request::new();
    req.conn_id = Some("x".repeat(17));
    let res = handle(&state, user, req).await;
    assert!(
        matches!(res, Err(SyncError::BadRequest(_))),
        "17-char conn_id is one over the MSC4186 limit and must be \
         rejected, got: {res:?}"
    );
}

#[tokio::test]
async fn too_many_lists_rejected() {
    let (store, _tmp) = fresh_store().await;
    let state = SyncState::new(store, no_shutdown());
    let user = user_id!("@alice:example.org");

    let mut req = Request::new();
    let mut lists = BTreeMap::new();
    for i in 0..101 {
        lists.insert(format!("list-{i}"), list_with(1, vec![]));
    }
    req.lists = lists;
    let res = handle(&state, user, req).await;
    assert!(matches!(res, Err(SyncError::BadRequest(_))));
}

#[tokio::test]
async fn e2ee_extension_echoed_when_enabled() {
    let (store, _tmp) = fresh_store().await;
    let state = SyncState::new(store, no_shutdown());
    let user = user_id!("@alice:example.org");

    let mut req = Request::new();
    req.extensions.e2ee.enabled = true;
    let resp = handle(&state, user, req).await.unwrap().response;

    assert!(
        !resp.extensions.e2ee.device_one_time_keys_count.is_empty(),
        "OTK count populated"
    );
    assert!(
        resp.extensions
            .e2ee
            .device_unused_fallback_key_types
            .is_some()
    );
}

#[tokio::test]
async fn to_device_extension_echoed_when_enabled() {
    let (store, _tmp) = fresh_store().await;
    let state = SyncState::new(store, no_shutdown());
    let user = user_id!("@alice:example.org");

    let mut req = Request::new();
    req.extensions.to_device.enabled = true;
    let resp = handle(&state, user, req).await.unwrap().response;

    let to_device = resp
        .extensions
        .to_device
        .as_ref()
        .expect("to_device echo populated");
    assert_eq!(to_device.next_batch, "0");
    assert!(to_device.events.is_empty());
}

#[tokio::test]
async fn extensions_not_echoed_when_not_requested() {
    let (store, _tmp) = fresh_store().await;
    let state = SyncState::new(store, no_shutdown());
    let user = user_id!("@alice:example.org");

    let resp = handle(&state, user, Request::new()).await.unwrap().response;
    assert!(resp.extensions.e2ee.device_one_time_keys_count.is_empty());
    assert!(resp.extensions.to_device.is_none());
}

// -----------------------------------------------------------------------------
// Long-poll loop + retry idempotency.
// -----------------------------------------------------------------------------

#[tokio::test]
async fn initial_sync_ignores_timeout() {
    let (store, _tmp) = fresh_store().await;
    let state = SyncState::new(store, no_shutdown());
    let user = user_id!("@alice:example.org");

    let mut req = Request::new();
    req.timeout = Some(std::time::Duration::from_secs(10));

    let start = std::time::Instant::now();
    let _resp = handle(&state, user, req).await.unwrap().response;
    assert!(
        start.elapsed() < std::time::Duration::from_millis(500),
        "initial sync should return immediately"
    );
}

#[tokio::test]
async fn long_poll_returns_empty_after_timeout() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let room = room_id!("!room:example.org");
    setup_joined_room(&store, room, user).await;
    seed(
        &store,
        &make_event(
            room,
            "m.room.message",
            None,
            user,
            100,
            serde_json::json!({"body": "seed", "msgtype": "m.text"}),
        ),
    )
    .await;
    let state = SyncState::new(store, no_shutdown());

    let mut lists = BTreeMap::new();
    lists.insert("all".to_string(), list_with(5, vec![]));

    let mut req1 = Request::new();
    req1.lists = lists.clone();
    let resp1 = handle(&state, user, req1).await.unwrap().response;

    let mut req2 = Request::new();
    req2.pos = Some(resp1.pos);
    req2.lists = lists;
    req2.timeout = Some(std::time::Duration::from_millis(80));

    let start = std::time::Instant::now();
    let resp2 = handle(&state, user, req2).await.unwrap().response;
    let elapsed = start.elapsed();

    assert!(
        elapsed >= std::time::Duration::from_millis(60),
        "should have waited the full timeout, got {elapsed:?}"
    );
    assert!(resp2.rooms.is_empty(), "no rooms when nothing changed");
}

#[tokio::test]
async fn long_poll_wakes_on_new_event() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let room = room_id!("!room:example.org");
    setup_joined_room(&store, room, user).await;
    seed(
        &store,
        &make_event(
            room,
            "m.room.message",
            None,
            user,
            100,
            serde_json::json!({"body": "seed", "msgtype": "m.text"}),
        ),
    )
    .await;
    let state_arc = Arc::new(SyncState::new(store.clone(), no_shutdown()));

    let mut lists = BTreeMap::new();
    lists.insert("all".to_string(), list_with(5, vec![]));

    let mut req1 = Request::new();
    req1.lists = lists.clone();
    let resp1 = handle(&state_arc, user, req1).await.unwrap().response;

    let store_for_task = store.clone();
    let state_for_task = state_arc.clone();
    let waker_user = user.to_owned();
    let waker_room = room.to_owned();
    let waker = tokio::spawn(async move {
        wait_for_in_flight_cancel_sub(&state_for_task, &waker_user, None).await;
        seed(
            &store_for_task,
            &make_event(
                &waker_room,
                "m.room.message",
                None,
                &waker_user,
                200,
                serde_json::json!({"body": "late", "msgtype": "m.text"}),
            ),
        )
        .await;
    });

    let mut req2 = Request::new();
    req2.pos = Some(resp1.pos);
    req2.lists = lists;
    req2.timeout = Some(std::time::Duration::from_millis(2000));

    let start = std::time::Instant::now();
    let resp2 = handle(&state_arc, user, req2).await.unwrap().response;
    let elapsed = start.elapsed();
    waker.await.unwrap();

    // The event arrives once the poll is in flight; a working notify wakes
    // the poll near-immediately. The ceiling sits far above that wake latency
    // (so CPU-load drift can't cross it) yet well below the 2s timeout — a
    // broken notify would only return at the timeout (~2000ms), so this still
    // catches the regression. Mirrors `long_poll_wakes_on_concurrent_put_event`.
    assert!(
        elapsed < std::time::Duration::from_millis(1500),
        "should wake on the event well before the 2s timeout, got {elapsed:?}"
    );
    assert_eq!(
        resp2.rooms.get(room).unwrap().timeline.len(),
        1,
        "the late event is in the timeline"
    );
}

/// An inbound out-of-band federated invite (`OobMembershipStore::put_oob_membership`) must
/// wake an in-flight long-poll, not leave it parked until timeout: `put_oob_membership`
/// writes the `oob_memberships` table and bumps the stream-watch, so the federation
/// `PUT /invite` wakes the invitee's open `/sync` immediately rather than only
/// on its next poll. Mirrors `long_poll_wakes_on_new_event`, but the wake is
/// driven by an invite rather than a room event.
#[tokio::test]
async fn long_poll_wakes_on_oob_invite() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let inviter = user_id!("@bob:other.example.org");
    // A room we do NOT host — the OOB-invite path (no create event, no state).
    let room = room_id!("!remote:other.example.org");
    let state_arc = Arc::new(SyncState::new(store.clone(), no_shutdown()));

    let mut lists = BTreeMap::new();
    lists.insert("all".to_string(), list_with(5, vec![]));

    // Initial sync: no invite yet, so no rooms.
    let mut req1 = Request::new();
    req1.lists = lists.clone();
    let resp1 = handle(&state_arc, user, req1).await.unwrap().response;
    assert!(resp1.rooms.is_empty(), "no rooms before the invite arrives");

    // Federation delivers the invite once the long-poll is in flight.
    let store_for_task = store.clone();
    let waker_user = user.to_owned();
    let waker_room = room.to_owned();
    let waker_inviter = inviter.to_owned();
    let state_for_task = state_arc.clone();
    let waker = tokio::spawn(async move {
        wait_for_in_flight_cancel_sub(&state_for_task, &waker_user, None).await;
        let invite = oob_invite_event(&waker_room, &waker_user, &waker_inviter, "Remote Room", 200);
        store_for_task
            .put_oob_membership(
                &waker_room,
                &waker_user,
                &invite,
                neutrino_event::ROOM_VERSION_ID,
                None,
            )
            .await
            .unwrap();
    });

    let mut req2 = Request::new();
    req2.pos = Some(resp1.pos);
    req2.lists = lists;
    req2.timeout = Some(std::time::Duration::from_millis(2000));

    let start = std::time::Instant::now();
    let resp2 = handle(&state_arc, user, req2).await.unwrap().response;
    let elapsed = start.elapsed();
    waker.await.unwrap();

    // A working notify wakes the poll near-immediately after the invite.
    // A broken notify would only return at the 2s timeout — same ceiling
    // rationale as `long_poll_wakes_on_new_event`.
    assert!(
        elapsed < std::time::Duration::from_millis(1500),
        "should wake on the invite well before the 2s timeout, got {elapsed:?}"
    );
    let room_res = resp2
        .rooms
        .get(room)
        .expect("the invited room surfaces on the woken poll");
    assert!(
        room_res.invite_state.is_some(),
        "the woken poll carries the invite's stripped invite_state"
    );
}

#[tokio::test]
async fn retry_with_same_pos_returns_cached_response() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let room = room_id!("!room:example.org");
    setup_joined_room(&store, room, user).await;
    seed(
        &store,
        &make_event(
            room,
            "m.room.message",
            None,
            user,
            100,
            serde_json::json!({"body": "a", "msgtype": "m.text"}),
        ),
    )
    .await;
    let state = SyncState::new(store, no_shutdown());

    let mut lists = BTreeMap::new();
    lists.insert("all".to_string(), list_with(5, vec![]));

    let mut req1 = Request::new();
    req1.lists = lists.clone();
    let resp1 = handle(&state, user, req1).await.unwrap().response;

    let mut req2 = Request::new();
    req2.pos = Some(resp1.pos.clone());
    req2.lists = lists.clone();
    let resp2 = handle(&state, user, req2).await.unwrap().response;
    let pos_after_second = resp2.pos.clone();

    let mut retry = Request::new();
    retry.pos = Some(resp1.pos.clone());
    retry.lists = lists;
    let retry_resp = handle(&state, user, retry).await.unwrap().response;

    assert_eq!(
        retry_resp.pos, pos_after_second,
        "retry returns the same pos as the original"
    );
    assert_eq!(
        retry_resp.rooms.len(),
        resp2.rooms.len(),
        "retry returns the same set of rooms"
    );
}

#[tokio::test]
async fn retry_at_same_pos_with_different_body_misses_cache() {
    // Companion to `retry_with_same_pos_returns_cached_response`: the
    // idempotency cache key is `(pos, body_hash)`, so a retry that keeps
    // the same `pos` but changes the body (e.g. opting into a different
    // `timeline_limit`, switching `conn_id`, adding/removing an
    // extension) must NOT hit the cache. Sequentially the cache-miss
    // surfaces as `UnknownPos` because the original request already
    // advanced `conn.pos` past the retry's stale value — but the
    // important thing being asserted is "the cached response is not
    // returned", which UnknownPos cleanly distinguishes from a hit
    // (which would have returned the cached `resp2`).
    //
    // If the cache key were only `pos` (regressing the body-hash half),
    // this test would observe the cached response instead of UnknownPos
    // and fail.
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let room = room_id!("!room:example.org");
    setup_joined_room(&store, room, user).await;
    let state = SyncState::new(store, no_shutdown());

    let mut lists_a = BTreeMap::new();
    lists_a.insert("all".to_string(), list_with(5, vec![]));

    let mut req1 = Request::new();
    req1.lists = lists_a.clone();
    let resp1 = handle(&state, user, req1).await.unwrap().response;

    let mut req2 = Request::new();
    req2.pos = Some(resp1.pos.clone());
    req2.lists = lists_a.clone();
    let resp2 = handle(&state, user, req2).await.unwrap().response;

    // Retry at the *same pos as req2* but with a body-different request
    // (timeline_limit 50 vs 5). Same pos, different hash → cache misses.
    let mut lists_b = BTreeMap::new();
    lists_b.insert("all".to_string(), list_with(50, vec![]));
    let mut retry = Request::new();
    retry.pos = Some(resp1.pos.clone());
    retry.lists = lists_b;
    let result = handle(&state, user, retry).await;

    assert!(
        matches!(result, Err(SyncError::UnknownPos)),
        "body-different retry at the cached pos misses the cache and \
         hits the pos-validation gate (returning UnknownPos because \
         conn.pos has advanced); a cache hit would have returned a \
         response. got: {result:?}"
    );

    // Sanity: `_resp2` was actually consumed by the original processing,
    // not by the retry — assert pos kept advancing through the cache miss
    // path attempt (it doesn't, because UnknownPos is the gate response).
    let _ = resp2;
}

#[tokio::test]
async fn stale_pos_returns_unknown_pos_after_advancing() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let state = SyncState::new(store, no_shutdown());

    let resp1 = handle(&state, user, Request::new()).await.unwrap().response;

    let mut req2 = Request::new();
    req2.pos = Some(resp1.pos.clone());
    let resp2 = handle(&state, user, req2).await.unwrap().response;

    let mut req3 = Request::new();
    req3.pos = Some(resp2.pos.clone());
    let _resp3 = handle(&state, user, req3).await.unwrap().response;

    let mut stale = Request::new();
    stale.pos = Some(resp1.pos);
    let res = handle(&state, user, stale).await;
    assert!(
        matches!(res, Err(SyncError::UnknownPos)),
        "stale pos returns UnknownPos once we've moved past the cached request"
    );
}

#[tokio::test]
async fn retry_does_not_consume_pending_events() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let room = room_id!("!room:example.org");
    setup_joined_room(&store, room, user).await;
    seed(
        &store,
        &make_event(
            room,
            "m.room.message",
            None,
            user,
            100,
            serde_json::json!({"body": "first", "msgtype": "m.text"}),
        ),
    )
    .await;
    let state = SyncState::new(store.clone(), no_shutdown());

    let mut lists = BTreeMap::new();
    lists.insert("all".to_string(), list_with(5, vec![]));
    let mut req1 = Request::new();
    req1.lists = lists.clone();
    let resp1 = handle(&state, user, req1).await.unwrap().response;

    let mut req2 = Request::new();
    req2.pos = Some(resp1.pos.clone());
    req2.lists = lists.clone();
    let resp2 = handle(&state, user, req2).await.unwrap().response;

    seed(
        &store,
        &make_event(
            room,
            "m.room.message",
            None,
            user,
            200,
            serde_json::json!({"body": "second", "msgtype": "m.text"}),
        ),
    )
    .await;

    let mut retry = Request::new();
    retry.pos = Some(resp1.pos.clone());
    retry.lists = lists.clone();
    let retry_resp = handle(&state, user, retry).await.unwrap().response;
    assert_eq!(
        retry_resp.rooms.get(room).map(|r| r.timeline.len()),
        resp2.rooms.get(room).map(|r| r.timeline.len()),
        "retry mirrors the cached response — no late event leakage"
    );

    let mut req3 = Request::new();
    req3.pos = Some(resp2.pos.clone());
    req3.lists = lists;
    let resp3 = handle(&state, user, req3).await.unwrap().response;
    assert_eq!(
        resp3.rooms.get(room).unwrap().timeline.len(),
        1,
        "the late event is still available on the proper next sync"
    );
}

// -----------------------------------------------------------------------------
// Ported from Synapse `tests/rest/client/sliding_sync/`.
// -----------------------------------------------------------------------------

#[tokio::test]
async fn required_state_wildcard_matches_everything() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let room = room_id!("!room:example.org");
    setup_joined_room(&store, room, user).await;
    seed(
        &store,
        &make_event(
            room,
            "m.room.name",
            Some(""),
            user,
            110,
            serde_json::json!({"name": "X"}),
        ),
    )
    .await;
    let state = SyncState::new(store, no_shutdown());

    let mut lists = BTreeMap::new();
    let mut list = request::List::default();
    list.ranges = vec![(UInt::from(0u32), UInt::from(0u32))];
    list.room_details.timeline_limit = UInt::from(5u32);
    list.room_details.required_state = vec![(StateEventType::from("*"), "*".to_string())];
    lists.insert("all".to_string(), list);
    let mut req = Request::new();
    req.lists = lists;

    let resp = handle(&state, user, req).await.unwrap().response;
    let types: Vec<String> = resp
        .rooms
        .get(room)
        .unwrap()
        .required_state
        .iter()
        .map(|raw| raw.get_field::<String>("type").unwrap().unwrap())
        .collect();
    assert_eq!(types.len(), 3, "all 3 state events emitted");
    assert!(types.contains(&"m.room.create".to_string()));
    assert!(types.contains(&"m.room.name".to_string()));
    assert!(types.contains(&"m.room.member".to_string()));
}

#[tokio::test]
async fn required_state_wildcard_state_key_returns_all_keys_of_type() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let bob = user_id!("@bob:example.org");
    let room = room_id!("!room:example.org");
    setup_joined_room(&store, room, user).await;
    seed_member(&store, room, bob, bob, "join", 110).await;
    // Different event type — must NOT come back when the rule targets members.
    seed(
        &store,
        &make_event(
            room,
            "m.room.name",
            Some(""),
            user,
            120,
            serde_json::json!({"name": "X"}),
        ),
    )
    .await;
    let state = SyncState::new(store, no_shutdown());

    let mut list = request::List::default();
    list.ranges = vec![(UInt::from(0u32), UInt::from(0u32))];
    list.room_details.timeline_limit = UInt::from(5u32);
    list.room_details.required_state = vec![(StateEventType::RoomMember, "*".to_string())];
    let mut lists = BTreeMap::new();
    lists.insert("all".to_string(), list);
    let mut req = Request::new();
    req.lists = lists;

    let resp = handle(&state, user, req).await.unwrap().response;
    let raws = &resp.rooms.get(room).unwrap().required_state;
    assert_eq!(raws.len(), 2, "both members emitted, name skipped");
    for raw in raws {
        assert_eq!(
            raw.get_field::<String>("type").unwrap().unwrap(),
            "m.room.member"
        );
    }
}

#[tokio::test]
async fn required_state_wildcard_event_type_matches_specific_state_key() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let room = room_id!("!room:example.org");
    setup_joined_room(&store, room, user).await;
    seed(
        &store,
        &make_event(
            room,
            "m.room.name",
            Some(""),
            user,
            110,
            serde_json::json!({"name": "X"}),
        ),
    )
    .await;
    let state = SyncState::new(store, no_shutdown());

    let mut list = request::List::default();
    list.ranges = vec![(UInt::from(0u32), UInt::from(0u32))];
    list.room_details.timeline_limit = UInt::from(5u32);
    list.room_details.required_state = vec![(StateEventType::from("*"), String::new())];
    let mut lists = BTreeMap::new();
    lists.insert("all".to_string(), list);
    let mut req = Request::new();
    req.lists = lists;

    let resp = handle(&state, user, req).await.unwrap().response;
    let raws = &resp.rooms.get(room).unwrap().required_state;
    assert_eq!(raws.len(), 2, "create + name (both state_key=\"\")");
    let types: Vec<String> = raws
        .iter()
        .map(|raw| raw.get_field::<String>("type").unwrap().unwrap())
        .collect();
    assert!(types.contains(&"m.room.create".to_string()));
    assert!(types.contains(&"m.room.name".to_string()));
    assert!(
        !types.contains(&"m.room.member".to_string()),
        "member has non-empty state_key"
    );
}

#[tokio::test]
async fn initial_sync_sets_limited_true_when_room_has_more_events_than_limit() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let room = room_id!("!room:example.org");
    setup_joined_room(&store, room, user).await;
    for i in 0..5 {
        seed(
            &store,
            &make_event(
                room,
                "m.room.message",
                None,
                user,
                (i + 1) * 100,
                serde_json::json!({"body": "x", "msgtype": "m.text"}),
            ),
        )
        .await;
    }
    let state = SyncState::new(store, no_shutdown());

    let mut lists = BTreeMap::new();
    lists.insert("all".to_string(), list_with(2, vec![]));
    let mut req = Request::new();
    req.lists = lists;
    let resp = handle(&state, user, req).await.unwrap().response;

    let room_res = resp.rooms.get(room).unwrap();
    assert_eq!(room_res.timeline.len(), 2);
    assert!(
        room_res.limited,
        "limited=true: more history exists beyond the timeline window"
    );
    assert!(
        room_res.prev_batch.is_some(),
        "prev_batch token issued for backpagination"
    );
}

#[tokio::test]
async fn initial_sync_sets_limited_false_when_all_events_fit() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let room = room_id!("!room:example.org");
    setup_joined_room(&store, room, user).await;
    seed(
        &store,
        &make_event(
            room,
            "m.room.message",
            None,
            user,
            100,
            serde_json::json!({"body": "x", "msgtype": "m.text"}),
        ),
    )
    .await;
    let state = SyncState::new(store, no_shutdown());

    let mut lists = BTreeMap::new();
    lists.insert("all".to_string(), list_with(10, vec![]));
    let mut req = Request::new();
    req.lists = lists;
    let resp = handle(&state, user, req).await.unwrap().response;

    let room_res = resp.rooms.get(room).unwrap();
    // create + join + only = 3 events. timeline_limit=10 so they all fit.
    assert!(
        !room_res.limited,
        "limited=false: every event in the room fits the window"
    );
}

#[tokio::test]
async fn newly_joined_room_emits_initial_snapshot_on_incremental_sync() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let existing = room_id!("!existing:example.org");
    let fresh = room_id!("!fresh:example.org");
    setup_joined_room(&store, existing, user).await;
    seed(
        &store,
        &make_event(
            existing,
            "m.room.message",
            None,
            user,
            50,
            serde_json::json!({"body": "old", "msgtype": "m.text"}),
        ),
    )
    .await;
    let state = SyncState::new(store.clone(), no_shutdown());

    let mut lists = BTreeMap::new();
    lists.insert("all".to_string(), list_with(5, vec![]));
    let mut req1 = Request::new();
    req1.lists = lists.clone();
    let resp1 = handle(&state, user, req1).await.unwrap().response;
    assert!(resp1.rooms.contains_key(existing));
    assert!(!resp1.rooms.contains_key(fresh));

    setup_joined_room(&store, fresh, user).await;
    seed(
        &store,
        &make_event(
            fresh,
            "m.room.message",
            None,
            user,
            100,
            serde_json::json!({"body": "a", "msgtype": "m.text"}),
        ),
    )
    .await;
    seed(
        &store,
        &make_event(
            fresh,
            "m.room.message",
            None,
            user,
            110,
            serde_json::json!({"body": "b", "msgtype": "m.text"}),
        ),
    )
    .await;

    let mut req2 = Request::new();
    req2.pos = Some(resp1.pos);
    req2.lists = lists;
    let resp2 = handle(&state, user, req2).await.unwrap().response;

    let fresh_room = resp2
        .rooms
        .get(fresh)
        .expect("freshly-joined room appears in delta sync");
    assert_eq!(
        fresh_room.initial,
        Some(true),
        "initial=true on first emission"
    );
    assert!(
        fresh_room.timeline.len() >= 2,
        "full snapshot of timeline includes both new messages"
    );
}

/// A room the client was **invited** to and then **joined** must be re-emitted
/// as a fresh initial snapshot on the sync where membership flips — not as a
/// capped delta. During the invite phase `build_invite_room` records the room
/// in `conn.sent`, which would otherwise make the subsequent join look like a
/// delta (`is_initial_for_room == false`). The delta path caps the timeline at
/// `timeline_limit` and — critically — issues no `prev_batch`, so the client
/// can never backpaginate into the history that predates the invite, and the
/// `/messages` federation-backfill trigger never fires. The transition must
/// therefore yield `initial = Some(true)` with a `prev_batch` token.
#[tokio::test]
async fn invite_then_join_re_emits_initial_snapshot_with_prev_batch() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let inviter = user_id!("@bob:example.org");
    let room = room_id!("!room:example.org");
    // Room + inviter join, then history that predates Alice's involvement.
    setup_room(&store, room, inviter).await;
    for i in 0..5 {
        seed(
            &store,
            &make_event(
                room,
                "m.room.message",
                None,
                inviter,
                (i + 1) * 100,
                serde_json::json!({"body": "history", "msgtype": "m.text"}),
            ),
        )
        .await;
    }
    // Alice is invited.
    seed_member(&store, room, user, inviter, "invite", 600).await;
    let state = SyncState::new(store.clone(), no_shutdown());

    // Sync 1 (initial): the room appears as an invite, which populates
    // `conn.sent` for the room.
    let mut lists = BTreeMap::new();
    lists.insert("all".to_string(), list_with(2, vec![]));
    let mut req1 = Request::new();
    req1.lists = lists.clone();
    let resp1 = handle(&state, user, req1).await.unwrap().response;
    assert!(
        resp1
            .rooms
            .get(room)
            .and_then(|r| r.invite_state.as_ref())
            .is_some(),
        "precondition: the room first appears as an invite"
    );

    // Alice accepts: her membership flips invite -> join.
    seed_member(&store, room, user, user, "join", 700).await;

    // Sync 2 (incremental): the join must be a fresh snapshot, not a delta.
    let mut req2 = Request::new();
    req2.pos = Some(resp1.pos);
    req2.lists = lists;
    let resp2 = handle(&state, user, req2).await.unwrap().response;

    let room_res = resp2
        .rooms
        .get(room)
        .expect("the joined room is emitted on the invite->join transition");
    assert_eq!(
        room_res.initial,
        Some(true),
        "invite->join is re-initialised as a full snapshot, not a capped delta"
    );
    assert!(
        room_res.prev_batch.is_some(),
        "prev_batch issued so the client can backpaginate the pre-invite \
         history (which is what triggers federation backfill via /messages)"
    );
}

#[tokio::test]
async fn empty_room_still_emitted_on_initial_sync() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let room = room_id!("!empty:example.org");
    // `setup_joined_room` already writes create + member-join (the minimum to
    // make the room visible). "Empty" here means no additional content.
    setup_joined_room(&store, room, user).await;
    let state = SyncState::new(store, no_shutdown());

    let mut lists = BTreeMap::new();
    lists.insert("all".to_string(), list_with(5, vec![]));
    let mut req = Request::new();
    req.lists = lists;
    let resp = handle(&state, user, req).await.unwrap().response;

    let room_res = resp
        .rooms
        .get(room)
        .expect("empty room still appears so the client knows about it");
    assert_eq!(room_res.initial, Some(true));
}

#[tokio::test]
async fn name_change_propagates_on_incremental_sync() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let room = room_id!("!room:example.org");
    setup_joined_room(&store, room, user).await;
    seed(
        &store,
        &make_event(
            room,
            "m.room.name",
            Some(""),
            user,
            100,
            serde_json::json!({"name": "Old Name"}),
        ),
    )
    .await;
    let state = SyncState::new(store.clone(), no_shutdown());

    let mut lists = BTreeMap::new();
    lists.insert(
        "all".to_string(),
        list_with(5, vec![(StateEventType::RoomName, "")]),
    );
    let mut req1 = Request::new();
    req1.lists = lists.clone();
    let resp1 = handle(&state, user, req1).await.unwrap().response;
    assert_eq!(
        resp1.rooms.get(room).unwrap().name.as_deref(),
        Some("Old Name")
    );

    seed(
        &store,
        &make_event(
            room,
            "m.room.name",
            Some(""),
            user,
            200,
            serde_json::json!({"name": "New Name"}),
        ),
    )
    .await;

    let mut req2 = Request::new();
    req2.pos = Some(resp1.pos);
    req2.lists = lists;
    let resp2 = handle(&state, user, req2).await.unwrap().response;
    let room_res = resp2
        .rooms
        .get(room)
        .expect("room emitted because its state changed");
    assert_eq!(room_res.name.as_deref(), Some("New Name"));
    assert_eq!(
        room_res.required_state.len(),
        1,
        "single state diff: the new m.room.name"
    );
}

#[tokio::test]
async fn invited_room_emits_name_and_avatar_from_stripped_state() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let inviter = user_id!("@bob:example.org");
    let room = room_id!("!invite:example.org");
    setup_room(&store, room, inviter).await;

    let invite_json = serde_json::json!({
        "room_id": room.as_str(),
        "type": "m.room.member",
        "state_key": user.as_str(),
        "sender": inviter.as_str(),
        "origin_server_ts": 100,
        "content": {"membership": "invite"},
        "unsigned": {
            "invite_room_state": [
                {
                    "type": "m.room.name",
                    "state_key": "",
                    "sender": inviter.as_str(),
                    "content": {"name": "Bob's Place"}
                },
                {
                    "type": "m.room.avatar",
                    "state_key": "",
                    "sender": inviter.as_str(),
                    "content": {"url": "mxc://example.org/avatar"}
                }
            ]
        }
    });
    let invite_event = make_event_from_json(
        room,
        "m.room.member",
        Some(user.as_str()),
        inviter,
        100,
        invite_json,
    );
    seed(&store, &invite_event).await;

    let state = SyncState::new(store, no_shutdown());

    let mut lists = BTreeMap::new();
    lists.insert("all".to_string(), list_with(5, vec![]));
    let mut req = Request::new();
    req.lists = lists;
    let resp = handle(&state, user, req).await.unwrap().response;

    let room_res = resp.rooms.get(room).unwrap();
    assert_eq!(room_res.name.as_deref(), Some("Bob's Place"));
    match &room_res.avatar {
        ruma::JsOption::Some(uri) => assert_eq!(uri.as_str(), "mxc://example.org/avatar"),
        _ => panic!("avatar should be populated from the stripped state"),
    }
    assert_eq!(room_res.joined_count, None);
    assert_eq!(room_res.invited_count, None);
}

// -----------------------------------------------------------------------------
// MSC4186 §"Rooms included in the server list" — kicked / banned / left /
// knocked. See `build::include_room_per_msc4186` and the storage trait
// `OobMembershipStore::resolved_memberships`.
// -----------------------------------------------------------------------------

#[tokio::test]
async fn knocked_room_appears_in_candidates() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let knocker = user_id!("@knock-host:example.org");
    let room = room_id!("!knock:example.org");
    setup_room(&store, room, knocker).await;
    seed_member(&store, room, user, user, "knock", 100).await;

    let state = SyncState::new(store, no_shutdown());

    let mut req = Request::new();
    let mut lists = BTreeMap::new();
    lists.insert("all".to_string(), list_with(5, vec![]));
    req.lists = lists;
    let resp = handle(&state, user, req).await.unwrap().response;

    assert!(
        resp.rooms.contains_key(room),
        "knocked rooms are always included per MSC4186"
    );
}

#[tokio::test]
async fn kicked_room_appears_in_candidates_even_on_fresh_connection() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let kicker = user_id!("@bob:example.org");
    let room = room_id!("!kicked:example.org");
    setup_room(&store, room, kicker).await;
    // Member event with sender != target — that's a kick. The kicker's own
    // join also needs to exist for an authentic-looking pre-kick state.
    seed_member(&store, room, kicker, kicker, "join", 50).await;
    seed_member(&store, room, user, user, "join", 60).await;
    seed_member(&store, room, user, kicker, "leave", 100).await;

    let state = SyncState::new(store, no_shutdown());
    let mut req = Request::new();
    let mut lists = BTreeMap::new();
    lists.insert("all".to_string(), list_with(5, vec![]));
    req.lists = lists;
    let resp = handle(&state, user, req).await.unwrap().response;

    assert!(
        resp.rooms.contains_key(room),
        "kick (sender ≠ user) → always included, even on first sync"
    );
}

#[tokio::test]
async fn self_left_room_only_appears_if_previously_emitted() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let room = room_id!("!leave:example.org");

    // Step 1: user is joined. Sync once to put the room into conn.sent.
    setup_joined_room(&store, room, user).await;
    let state = SyncState::new(store.clone(), no_shutdown());
    let mut lists = BTreeMap::new();
    lists.insert("all".to_string(), list_with(5, vec![]));
    let mut req1 = Request::new();
    req1.lists = lists.clone();
    let resp1 = handle(&state, user, req1).await.unwrap().response;
    assert!(resp1.rooms.contains_key(room), "join is included initially");

    // Step 2: user self-leaves. They should still see the room because the
    // conn previously emitted it.
    seed_member(&store, room, user, user, "leave", 200).await;
    let mut req2 = Request::new();
    req2.pos = Some(resp1.pos);
    req2.lists = lists;
    let resp2 = handle(&state, user, req2).await.unwrap().response;
    assert!(
        resp2.rooms.contains_key(room),
        "self-leave keeps the room visible because it was previously emitted"
    );

    // Step 3: a brand-new connection (no `pos`) does NOT see the
    // self-leave-only room — it was never emitted on this conn.
    let new_state = SyncState::new(store, no_shutdown());
    let mut req3 = Request::new();
    let mut lists2 = BTreeMap::new();
    lists2.insert("all".to_string(), list_with(5, vec![]));
    req3.lists = lists2;
    let resp3 = handle(&new_state, user, req3).await.unwrap().response;
    assert!(
        !resp3.rooms.contains_key(room),
        "fresh connection skips self-left rooms with no prior emission"
    );
}

#[tokio::test]
async fn banned_room_only_appears_if_previously_emitted() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let banner = user_id!("@bob:example.org");
    let room = room_id!("!ban:example.org");
    setup_room(&store, room, banner).await;
    seed_member(&store, room, banner, banner, "join", 50).await;
    seed_member(&store, room, user, banner, "ban", 100).await;
    let state = SyncState::new(store, no_shutdown());
    let mut lists = BTreeMap::new();
    lists.insert("all".to_string(), list_with(5, vec![]));
    let mut req1 = Request::new();
    req1.lists = lists.clone();
    let resp1 = handle(&state, user, req1).await.unwrap().response;
    assert!(
        !resp1.rooms.contains_key(room),
        "ban with no prior emission is not included (we can't prove previous-join)"
    );
}

#[tokio::test]
async fn banned_room_remains_visible_after_being_emitted_while_joined() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let banner = user_id!("@bob:example.org");
    let room = room_id!("!ban:example.org");

    // Join → sync to register the room with the conn → get banned → next sync
    // must still show the room because conn.sent recorded it.
    setup_joined_room(&store, room, user).await;
    let state = SyncState::new(store.clone(), no_shutdown());
    let mut lists = BTreeMap::new();
    lists.insert("all".to_string(), list_with(5, vec![]));
    let mut req1 = Request::new();
    req1.lists = lists.clone();
    let resp1 = handle(&state, user, req1).await.unwrap().response;
    assert!(resp1.rooms.contains_key(room));

    seed_member(&store, room, user, banner, "ban", 200).await;
    let mut req2 = Request::new();
    req2.pos = Some(resp1.pos);
    req2.lists = lists;
    let resp2 = handle(&state, user, req2).await.unwrap().response;
    assert!(
        resp2.rooms.contains_key(room),
        "ban after a prior emission stays visible (approximates MSC4186's 'previously joined')"
    );
}

// -----------------------------------------------------------------------------
// Concurrent same-conn requests — cancel-older-on-newer semantics.
//
// MSC3575/4186 forbids concurrent requests with the same conn_id. The
// embedded server cancels the in-flight long-poll rather than queueing the
// newcomer (which would otherwise block for up to 30 s) or rejecting it.
// -----------------------------------------------------------------------------

#[tokio::test]
async fn concurrent_long_poll_is_cancelled_by_newer_request() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let room = room_id!("!room:example.org");
    setup_joined_room(&store, room, user).await;
    seed(
        &store,
        &make_event(
            room,
            "m.room.message",
            None,
            user,
            100,
            serde_json::json!({"body": "seed", "msgtype": "m.text"}),
        ),
    )
    .await;
    let state = Arc::new(SyncState::new(store, no_shutdown()));

    let mut lists = BTreeMap::new();
    lists.insert("all".to_string(), list_with(5, vec![]));
    let conn_id = Some("c1".to_string());

    let mut req1 = Request::new();
    req1.conn_id = conn_id.clone();
    req1.lists = lists.clone();
    let resp1 = handle(&state, user, req1).await.unwrap().response;

    // Spawn the long-poll. 10 s timeout is well past the test's deadline so
    // a "without cancellation" regression would hang the test out instead of
    // silently passing.
    let state_a = state.clone();
    let lists_a = lists.clone();
    let conn_id_a = conn_id.clone();
    let resp1_pos = resp1.pos.clone();
    let user_owned = user.to_owned();
    let a_started = std::time::Instant::now();
    let a = tokio::spawn(async move {
        let mut req = Request::new();
        req.conn_id = conn_id_a;
        req.pos = Some(resp1_pos);
        req.lists = lists_a;
        req.timeout = Some(std::time::Duration::from_secs(10));
        handle(&state_a, &user_owned, req).await
    });

    // Wait until A has subscribed to its cancel signal (deterministic;
    // see `wait_for_in_flight_cancel_sub`). Without this we'd race A's
    // subscribe with B's bump and the test would be timing-dependent.
    wait_for_in_flight_cancel_sub(&state, user, Some("c1")).await;

    let mut req_b = Request::new();
    req_b.conn_id = conn_id.clone();
    req_b.pos = Some(resp1.pos.clone());
    req_b.lists = lists.clone();
    let resp_b = handle(&state, user, req_b).await.unwrap().response;

    let resp_a = a.await.unwrap().unwrap().response;
    let elapsed = a_started.elapsed();

    assert!(
        elapsed < std::time::Duration::from_secs(2),
        "cancelled long-poll should return well before its 10s timeout, got {elapsed:?}"
    );
    // B was a byte-identical retry of A's request (same pos, same body).
    // A's cancellation wrote the idempotency cache on its way out, so B
    // hits the cache and gets the same response A returned.
    assert_eq!(
        resp_a.pos, resp_b.pos,
        "B's cache hit returns the response A wrote on cancellation"
    );
    assert!(resp_a.rooms.is_empty(), "cancelled A returns empty rooms");
}

#[tokio::test]
async fn initial_sync_cancels_prior_entrys_long_poll() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let room = room_id!("!room:example.org");
    setup_joined_room(&store, room, user).await;
    seed(
        &store,
        &make_event(
            room,
            "m.room.message",
            None,
            user,
            100,
            serde_json::json!({"body": "seed", "msgtype": "m.text"}),
        ),
    )
    .await;
    let state = Arc::new(SyncState::new(store, no_shutdown()));

    let mut lists = BTreeMap::new();
    lists.insert("all".to_string(), list_with(5, vec![]));
    let conn_id = Some("c1".to_string());

    let mut req1 = Request::new();
    req1.conn_id = conn_id.clone();
    req1.lists = lists.clone();
    let resp1 = handle(&state, user, req1).await.unwrap().response;

    let state_a = state.clone();
    let lists_a = lists.clone();
    let conn_id_a = conn_id.clone();
    let resp1_pos = resp1.pos.clone();
    let user_owned = user.to_owned();
    let a_started = std::time::Instant::now();
    let a = tokio::spawn(async move {
        let mut req = Request::new();
        req.conn_id = conn_id_a;
        req.pos = Some(resp1_pos);
        req.lists = lists_a;
        req.timeout = Some(std::time::Duration::from_secs(10));
        handle(&state_a, &user_owned, req).await
    });

    wait_for_in_flight_cancel_sub(&state, user, Some("c1")).await;

    // Initial sync (pos=None) on the same conn_id. `registry.create`
    // cancels the prior entry on the way to inserting the replacement,
    // which is what should wake A.
    let mut req_b = Request::new();
    req_b.conn_id = conn_id.clone();
    req_b.lists = lists.clone();
    let resp_b = handle(&state, user, req_b).await.unwrap().response;
    assert!(
        resp_b.rooms.contains_key(room),
        "initial sync re-emits the joined room"
    );

    let resp_a = a.await.unwrap().unwrap().response;
    let elapsed = a_started.elapsed();

    assert!(
        elapsed < std::time::Duration::from_secs(2),
        "orphan long-poll should wake when prior entry is replaced, got {elapsed:?}"
    );
    // The orphan A still completes successfully — its response goes to the
    // (cancelled-by-client) HTTP connection. We only assert it returned;
    // the body is empty because no events arrived during A's brief window.
    assert!(resp_a.rooms.is_empty());
}

#[tokio::test]
async fn concurrent_body_differing_request_gets_unknown_pos_after_cancellation() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let room = room_id!("!room:example.org");
    setup_joined_room(&store, room, user).await;
    seed(
        &store,
        &make_event(
            room,
            "m.room.message",
            None,
            user,
            100,
            serde_json::json!({"body": "seed", "msgtype": "m.text"}),
        ),
    )
    .await;
    let state = Arc::new(SyncState::new(store.clone(), no_shutdown()));

    let mut lists = BTreeMap::new();
    lists.insert("all".to_string(), list_with(5, vec![]));
    let conn_id = Some("c1".to_string());

    let mut req1 = Request::new();
    req1.conn_id = conn_id.clone();
    req1.lists = lists.clone();
    let resp1 = handle(&state, user, req1).await.unwrap().response;

    // A: long-poll in flight on the post-init pos.
    let state_a = state.clone();
    let lists_a = lists.clone();
    let conn_id_a = conn_id.clone();
    let resp1_pos = resp1.pos.clone();
    let user_owned = user.to_owned();
    let a = tokio::spawn(async move {
        let mut req = Request::new();
        req.conn_id = conn_id_a;
        req.pos = Some(resp1_pos);
        req.lists = lists_a;
        req.timeout = Some(std::time::Duration::from_secs(10));
        handle(&state_a, &user_owned, req).await
    });

    wait_for_in_flight_cancel_sub(&state, user, Some("c1")).await;

    // B fires truly concurrently with A. Body-different (timeline_limit=50
    // vs A's 5) so B's body hash won't match anything in A's cache, and at
    // the same `pos` A was using.
    //
    // Expected chain: B's `entry.cancel()` bumps A's cancel signal → A
    // wakes from its long-poll select, advances `conn.pos`, writes its
    // cache, drops the lock. B acquires the lock; B's pos (= resp1.pos)
    // no longer matches the now-advanced `conn.pos`, so the pos-validation
    // gate in `handle` returns `M_UNKNOWN_POS`. The client is expected to
    // re-init from scratch — an accepted single-re-init cost.
    let state_b = state.clone();
    let conn_id_b = conn_id.clone();
    let resp1_pos_b = resp1.pos.clone();
    let user_owned_b = user.to_owned();
    let mut lists_b = lists.clone();
    lists_b.insert("all".to_string(), list_with(50, vec![]));
    let b = tokio::spawn(async move {
        let mut req = Request::new();
        req.conn_id = conn_id_b;
        req.pos = Some(resp1_pos_b);
        req.lists = lists_b;
        handle(&state_b, &user_owned_b, req).await
    });

    let result_b = b.await.unwrap();
    let resp_a = a.await.unwrap().unwrap().response;

    assert!(
        resp_a.rooms.is_empty(),
        "A's cancellation tail produces an empty response"
    );
    assert!(
        matches!(result_b, Err(SyncError::UnknownPos)),
        "B's stale pos is rejected after A's cancellation advances conn.pos"
    );
}

#[tokio::test]
async fn initial_sync_anchors_high_water_at_store_head() {
    let (store, _tmp) = fresh_store().await;
    let user = user_id!("@alice:example.org");
    let room = room_id!("!room:example.org");
    setup_joined_room(&store, room, user).await;
    // > EVENTS_PER_SYNC_LIMIT (1000) is required to trip the bug. We seed
    // 1100 events past the create + member-join already written by setup.
    for i in 0..1100u64 {
        seed(
            &store,
            &make_event(
                room,
                "m.room.message",
                None,
                user,
                100 + i,
                serde_json::json!({"body": "x", "msgtype": "m.text"}),
            ),
        )
        .await;
    }
    let state = SyncState::new(store, no_shutdown());

    let mut lists = BTreeMap::new();
    lists.insert("all".to_string(), list_with(5, vec![]));

    let mut req1 = Request::new();
    req1.lists = lists.clone();
    let resp1 = handle(&state, user, req1).await.unwrap().response;
    assert!(
        resp1.rooms.contains_key(room),
        "initial sync emits the room"
    );

    let mut req2 = Request::new();
    req2.pos = Some(resp1.pos);
    req2.lists = lists;
    let resp2 = handle(&state, user, req2).await.unwrap().response;
    assert!(
        !resp2.rooms.contains_key(room),
        "second sync with no new events omits room — high-water is at store head"
    );
}

// -----------------------------------------------------------------------------
// Synthesised delivery receipts (`Config::delivery_receipts`).
//
// The fact under test is `DeliveryStore`'s mark — "peer.test acknowledged this
// event" — being rendered as an `m.read` receipt for that peer's users. See
// `super::receipts` for why the receipt type is a deliberate lie.
// -----------------------------------------------------------------------------

/// A room `alice` (local) and `bob` (on `peer.test`) are both joined to, plus
/// one message from alice. Returns the message's event id — the thing a
/// delivery mark points at.
async fn room_with_remote_member(
    store: &SqliteStore,
    room: &RoomId,
    alice: &UserId,
    bob: &UserId,
) -> ruma::OwnedEventId {
    setup_joined_room(store, room, alice).await;
    seed_member(store, room, bob, bob, "join", 50).await;
    let msg = make_event(
        room,
        "m.room.message",
        None,
        alice,
        100,
        serde_json::json!({"body": "hi bob", "msgtype": "m.text"}),
    );
    seed(store, &msg).await;
    msg.event_id
}

/// A sync request opted into the receipts extension.
fn req_with_receipts(lists: BTreeMap<String, request::List>) -> Request {
    let mut req = Request::new();
    req.lists = lists;
    req.extensions.receipts.enabled = Some(true);
    req
}

/// The `{user: ts}` map of an `m.read` receipt for `event_id` in `room`'s
/// receipts extension entry, or `None` if there is no such entry.
fn read_receipt_users(
    resp: &ruma::api::client::sync::sync_events::msc4186::Response,
    room: &RoomId,
    event_id: &ruma::EventId,
) -> Option<BTreeMap<String, u64>> {
    let raw = resp.extensions.receipts.rooms.get(room)?;
    let value: Value = serde_json::from_str(raw.json().get()).expect("receipt is JSON");
    assert_eq!(value["type"], "m.receipt", "ephemeral is an m.receipt");
    let read = value["content"][event_id.as_str()]["m.read"].as_object()?;
    Some(
        read.iter()
            .map(|(user, body)| {
                (
                    user.clone(),
                    body["ts"].as_u64().expect("receipt carries a ts"),
                )
            })
            .collect(),
    )
}

/// The load-bearing case: once `peer.test` has 2xx'd the transaction carrying
/// the event, the sync surfaces an `m.read` receipt for `peer.test`'s user —
/// with the delivery's timestamp, not the event's.
#[tokio::test]
async fn delivery_mark_surfaces_as_a_receipt_for_that_servers_users() {
    use neutrino_store::DeliveryStore;

    let (store, _tmp) = fresh_store().await;
    let alice = user_id!("@alice:example.org");
    let bob = user_id!("@bob:peer.test");
    let room = room_id!("!room:example.org");
    let event_id = room_with_remote_member(&store, room, alice, bob).await;
    store
        .record_delivery(
            ruma::server_name!("peer.test"),
            room,
            &event_id,
            1_700_000_000_000,
        )
        .await
        .unwrap();

    let mut state = SyncState::new(store, no_shutdown());
    state.delivery_receipts = true;
    let mut lists = BTreeMap::new();
    lists.insert("all".to_string(), list_with(5, vec![]));
    let resp = handle(&state, alice, req_with_receipts(lists))
        .await
        .unwrap()
        .response;

    let users = read_receipt_users(&resp, room, &event_id).expect("room has a receipt");
    assert_eq!(
        users,
        BTreeMap::from([("@bob:peer.test".to_owned(), 1_700_000_000_000)]),
        "the acknowledging server's user, stamped with the delivery time"
    );
}

/// The knob is the whole point: with `delivery_receipts` off (the default) the
/// marks still accrue but no client ever sees them.
#[tokio::test]
async fn no_receipts_when_the_server_knob_is_off() {
    use neutrino_store::DeliveryStore;

    let (store, _tmp) = fresh_store().await;
    let alice = user_id!("@alice:example.org");
    let bob = user_id!("@bob:peer.test");
    let room = room_id!("!room:example.org");
    let event_id = room_with_remote_member(&store, room, alice, bob).await;
    store
        .record_delivery(ruma::server_name!("peer.test"), room, &event_id, 1)
        .await
        .unwrap();

    // `SyncState::new` leaves `delivery_receipts` off.
    let state = SyncState::new(store, no_shutdown());
    let mut lists = BTreeMap::new();
    lists.insert("all".to_string(), list_with(5, vec![]));
    let resp = handle(&state, alice, req_with_receipts(lists))
        .await
        .unwrap()
        .response;

    assert!(
        resp.extensions.receipts.rooms.is_empty(),
        "receipts stay off the wire until the deployment asks for them"
    );
}

/// Extension semantics: a client that didn't opt into receipts gets none, even
/// with the server knob on.
#[tokio::test]
async fn no_receipts_when_the_client_did_not_opt_in() {
    use neutrino_store::DeliveryStore;

    let (store, _tmp) = fresh_store().await;
    let alice = user_id!("@alice:example.org");
    let bob = user_id!("@bob:peer.test");
    let room = room_id!("!room:example.org");
    let event_id = room_with_remote_member(&store, room, alice, bob).await;
    store
        .record_delivery(ruma::server_name!("peer.test"), room, &event_id, 1)
        .await
        .unwrap();

    let mut state = SyncState::new(store, no_shutdown());
    state.delivery_receipts = true;
    let mut lists = BTreeMap::new();
    lists.insert("all".to_string(), list_with(5, vec![]));
    let mut req = Request::new();
    req.lists = lists;
    let resp = handle(&state, alice, req).await.unwrap().response;

    assert!(
        resp.extensions.receipts.rooms.is_empty(),
        "the receipts extension is opt-in per MSC3960"
    );
}

/// Delta semantics: a mark already rendered is not rendered again, and a mark
/// that moves afterwards is.
#[tokio::test]
async fn receipts_are_not_repeated_across_syncs() {
    use neutrino_store::DeliveryStore;

    let (store, _tmp) = fresh_store().await;
    let alice = user_id!("@alice:example.org");
    let bob = user_id!("@bob:peer.test");
    let room = room_id!("!room:example.org");
    let first = room_with_remote_member(&store, room, alice, bob).await;
    let peer = ruma::server_name!("peer.test");
    store.record_delivery(peer, room, &first, 10).await.unwrap();

    let mut state = SyncState::new(store.clone(), no_shutdown());
    state.delivery_receipts = true;
    let mut lists = BTreeMap::new();
    lists.insert("all".to_string(), list_with(5, vec![]));

    let resp1 = handle(&state, alice, req_with_receipts(lists.clone()))
        .await
        .unwrap()
        .response;
    assert!(
        read_receipt_users(&resp1, room, &first).is_some(),
        "initial sync carries the current marks"
    );

    let mut req2 = req_with_receipts(lists.clone());
    req2.pos = Some(resp1.pos);
    let resp2 = handle(&state, alice, req2).await.unwrap().response;
    assert!(
        resp2.extensions.receipts.rooms.is_empty(),
        "an unchanged mark is not re-sent"
    );

    // The peer acknowledges a newer event: the mark moves, so the delta carries
    // it — against the new event id, not the old one.
    let second = make_event(
        room,
        "m.room.message",
        None,
        alice,
        200,
        serde_json::json!({"body": "and again", "msgtype": "m.text"}),
    );
    seed(&store, &second).await;
    store
        .record_delivery(peer, room, &second.event_id, 20)
        .await
        .unwrap();

    let mut req3 = req_with_receipts(lists);
    req3.pos = Some(resp2.pos);
    let resp3 = handle(&state, alice, req3).await.unwrap().response;
    assert!(
        read_receipt_users(&resp3, room, &second.event_id).is_some(),
        "a mark that moved is sent again at its new event"
    );
    assert!(
        read_receipt_users(&resp3, room, &first).is_none(),
        "and only at its new event"
    );
}

/// A delivery mark is new data with no new event behind it, so it must wake an
/// idle long-poll on its own — otherwise the tick lands up to a timeout late.
#[tokio::test]
async fn long_poll_wakes_on_a_delivery_mark() {
    use neutrino_store::DeliveryStore;

    let (store, _tmp) = fresh_store().await;
    let alice = user_id!("@alice:example.org");
    let bob = user_id!("@bob:peer.test");
    let room = room_id!("!room:example.org");
    let event_id = room_with_remote_member(&store, room, alice, bob).await;

    let mut state = SyncState::new(store.clone(), no_shutdown());
    state.delivery_receipts = true;
    let state = Arc::new(state);
    let mut lists = BTreeMap::new();
    lists.insert("all".to_string(), list_with(5, vec![]));
    let resp1 = handle(&state, alice, req_with_receipts(lists.clone()))
        .await
        .unwrap()
        .response;

    let store_for_task = store.clone();
    let mark_event = event_id.clone();
    let room_owned = room.to_owned();
    let state_for_task = state.clone();
    let waker = tokio::spawn(async move {
        wait_for_in_flight_cancel_sub(&state_for_task, alice, None).await;
        store_for_task
            .record_delivery(
                ruma::server_name!("peer.test"),
                &room_owned,
                &mark_event,
                1_700_000_000_000,
            )
            .await
            .unwrap();
    });

    let mut req2 = req_with_receipts(lists);
    req2.pos = Some(resp1.pos);
    req2.timeout = Some(std::time::Duration::from_millis(2000));

    let start = std::time::Instant::now();
    let resp2 = handle(&state, alice, req2).await.unwrap().response;
    let elapsed = start.elapsed();
    waker.await.unwrap();

    // Same latency reasoning as `long_poll_wakes_on_new_event`: a broken wake
    // (or a `has_data` that ignores receipts) only returns at the 2s timeout.
    assert!(
        elapsed < std::time::Duration::from_millis(1500),
        "should wake on the delivery mark well before the 2s timeout, got {elapsed:?}"
    );
    assert!(
        read_receipt_users(&resp2, room, &event_id).is_some(),
        "the mark that woke the poll is in the response"
    );
}

/// Delivery is per-server; the receipt is per-user. A second user on the same
/// peer is covered by the one acknowledgement, while a user on a server that
/// hasn't acknowledged is not.
#[tokio::test]
async fn receipt_covers_every_user_of_the_acking_server_only() {
    use neutrino_store::DeliveryStore;

    let (store, _tmp) = fresh_store().await;
    let alice = user_id!("@alice:example.org");
    let bob = user_id!("@bob:peer.test");
    let carol = user_id!("@carol:peer.test");
    let dave = user_id!("@dave:other.test");
    let room = room_id!("!room:example.org");
    let event_id = room_with_remote_member(&store, room, alice, bob).await;
    seed_member(&store, room, carol, carol, "join", 60).await;
    seed_member(&store, room, dave, dave, "join", 70).await;
    store
        .record_delivery(ruma::server_name!("peer.test"), room, &event_id, 5)
        .await
        .unwrap();

    let mut state = SyncState::new(store, no_shutdown());
    state.delivery_receipts = true;
    let mut lists = BTreeMap::new();
    lists.insert("all".to_string(), list_with(5, vec![]));
    let resp = handle(&state, alice, req_with_receipts(lists))
        .await
        .unwrap()
        .response;

    let users = read_receipt_users(&resp, room, &event_id).expect("room has a receipt");
    assert_eq!(
        users.keys().cloned().collect::<Vec<_>>(),
        vec!["@bob:peer.test".to_owned(), "@carol:peer.test".to_owned()],
        "both of peer.test's users, and nobody from a server that never acked"
    );
}

/// The user's own receipt and a delivery receipt on the same event land in
/// one `m.receipt` for the room.
#[tokio::test]
async fn own_receipt_merges_with_a_delivery_receipt() {
    use neutrino_store::{DeliveryStore, ReadStateStore};

    let (store, _tmp) = fresh_store().await;
    let alice = user_id!("@alice:example.org");
    let bob = user_id!("@bob:peer.test");
    let room = room_id!("!room:example.org");
    let event_id = room_with_remote_member(&store, room, alice, bob).await;
    store
        .record_delivery(ruma::server_name!("peer.test"), room, &event_id, 5)
        .await
        .unwrap();
    store
        .record_receipt(room, alice, "m.read", "", &event_id, 7)
        .await
        .unwrap();

    let mut state = SyncState::new(store, no_shutdown());
    state.delivery_receipts = true;
    let mut lists = BTreeMap::new();
    lists.insert("all".to_string(), list_with(5, vec![]));
    let resp = handle(&state, alice, req_with_receipts(lists))
        .await
        .unwrap()
        .response;

    assert_eq!(
        read_receipt_users(&resp, room, &event_id).expect("room has a receipt"),
        BTreeMap::from([
            ("@alice:example.org".to_owned(), 7),
            ("@bob:peer.test".to_owned(), 5),
        ]),
    );
}

// -----------------------------------------------------------------------------
// Profiles extension (MSC4262): host-owned profile fields.
// -----------------------------------------------------------------------------

const STATUS: &str = "org.matrix.msc4426.status";

fn req_with_profiles() -> Request {
    let mut req = Request::new();
    req.extensions.profiles.enabled = Some(true);
    req
}

fn set_status(state: &SyncState<SqliteStore>, values: &[(&UserId, Value)]) {
    let values = values
        .iter()
        .map(|(user, value)| ((*user).to_owned(), value.clone()))
        .collect();
    state.host_profiles.send_modify(|profiles| {
        profiles.insert(STATUS.into(), values);
    });
}

fn profile_json(resp: &super::SyncResponse) -> Value {
    serde_json::to_value(&resp.response.extensions.profiles.users).unwrap()
}

/// A connection is first told a field's value for the users that have it,
/// and its removal for every other room member, so a value the client kept
/// from an earlier run cannot outlive it.
#[tokio::test]
async fn profiles_first_report_clears_members_without_the_field() {
    let (store, _tmp) = fresh_store().await;
    let alice = user_id!("@alice:example.org");
    let bob = user_id!("@bob:peer.test");
    let carol = user_id!("@carol:other.test");
    let room = room_id!("!room:example.org");
    room_with_remote_member(&store, room, alice, bob).await;
    seed_member(&store, room, carol, carol, "join", 60).await;

    let state = SyncState::new(store, no_shutdown());
    set_status(
        &state,
        &[(
            bob,
            serde_json::json!({"text": "12 m away", "emoji": "12 m"}),
        )],
    );

    let resp = handle(&state, alice, req_with_profiles()).await.unwrap();
    assert_eq!(
        profile_json(&resp),
        serde_json::json!({
            "@alice:example.org": { "removed": [STATUS] },
            "@bob:peer.test": { "updated": { STATUS: {"text": "12 m away", "emoji": "12 m"} } },
            "@carol:other.test": { "removed": [STATUS] },
        })
    );
}

/// Later syncs carry only what changed, and a change wakes the long-poll.
#[tokio::test]
async fn profiles_changes_are_incremental_and_wake_the_long_poll() {
    let (store, _tmp) = fresh_store().await;
    let alice = user_id!("@alice:example.org");
    let bob = user_id!("@bob:peer.test");
    let room = room_id!("!room:example.org");
    room_with_remote_member(&store, room, alice, bob).await;

    let state = Arc::new(SyncState::new(store, no_shutdown()));
    set_status(
        &state,
        &[(bob, serde_json::json!({"text": "", "emoji": "5 m"}))],
    );
    let resp1 = handle(&state, alice, req_with_profiles()).await.unwrap();

    // Unchanged: nothing to report, so the poll runs to its timeout.
    let mut req2 = req_with_profiles();
    req2.pos = Some(resp1.response.pos.clone());
    req2.timeout = Some(std::time::Duration::from_millis(100));
    let resp2 = handle(&state, alice, req2).await.unwrap();
    assert!(
        resp2.response.extensions.profiles.is_empty(),
        "{:?}",
        resp2.response.extensions.profiles
    );

    let waker = tokio::spawn({
        let state = state.clone();
        async move {
            wait_for_in_flight_cancel_sub(&state, alice, None).await;
            set_status(&state, &[]);
        }
    });
    let mut req3 = req_with_profiles();
    req3.pos = Some(resp2.response.pos.clone());
    req3.timeout = Some(std::time::Duration::from_millis(2000));
    let start = std::time::Instant::now();
    let resp3 = handle(&state, alice, req3).await.unwrap();
    waker.await.unwrap();

    assert!(
        start.elapsed() < std::time::Duration::from_millis(1500),
        "should wake on the change, got {:?}",
        start.elapsed()
    );
    assert_eq!(
        profile_json(&resp3),
        serde_json::json!({ "@bob:peer.test": { "removed": [STATUS] } })
    );
}

/// A client that did not ask for the extension is never sent it.
#[tokio::test]
async fn profiles_need_the_extension() {
    let (store, _tmp) = fresh_store().await;
    let alice = user_id!("@alice:example.org");
    let bob = user_id!("@bob:peer.test");
    let room = room_id!("!room:example.org");
    room_with_remote_member(&store, room, alice, bob).await;

    let state = SyncState::new(store, no_shutdown());
    set_status(
        &state,
        &[(bob, serde_json::json!({"text": "", "emoji": "5 m"}))],
    );
    let resp = handle(&state, alice, Request::new()).await.unwrap();
    assert!(resp.response.extensions.profiles.is_empty());
}

#[tokio::test]
async fn timeline_omits_history_before_the_users_join() {
    use neutrino_event::event_builder::EventBuilder;
    use ruma::OwnedUserId;

    let (store, _tmp) = fresh_store().await;
    let alice: OwnedUserId = "@alice:example.org".parse().unwrap();
    let bob: OwnedUserId = "@bob:example.org".parse().unwrap();
    let build = |sender: &OwnedUserId,
                 event_type: &str,
                 state_key: Option<&str>,
                 content: Value,
                 room: Option<&OwnedRoomId>,
                 prev: Option<(&Event, &Event)>| {
        let mut builder = EventBuilder::new(
            sender.clone(),
            event_type.to_owned(),
            neutrino_event::base_version().clone(),
        )
        .content(content);
        if let Some(room) = room {
            builder = builder.room_id(room.clone());
        }
        if let Some(state_key) = state_key {
            builder = builder.state_key(state_key.to_owned());
        }
        if let Some((prev, prev_state)) = prev {
            builder = builder
                .prev_events(vec![prev.event_id.clone()])
                .prev_state_events(vec![prev_state.event_id.clone()]);
        }
        builder.build().expect("build event")
    };
    let create = build(
        &alice,
        "m.room.create",
        Some(""),
        serde_json::json!({ "room_version": ROOM_VERSION_ID }),
        None,
        None,
    );
    let room = create.room_id.clone();
    let alice_join = build(
        &alice,
        "m.room.member",
        Some(alice.as_str()),
        serde_json::json!({ "membership": "join" }),
        Some(&room),
        Some((&create, &create)),
    );
    let visibility = build(
        &alice,
        "m.room.history_visibility",
        Some(""),
        serde_json::json!({ "history_visibility": "joined" }),
        Some(&room),
        Some((&alice_join, &alice_join)),
    );
    let message = |body: &str, prev: &Event, prev_state: &Event| {
        build(
            &alice,
            "m.room.message",
            None,
            serde_json::json!({ "msgtype": "m.text", "body": body }),
            Some(&room),
            Some((prev, prev_state)),
        )
    };
    let before = message("before", &visibility, &visibility);
    let bob_join = build(
        &bob,
        "m.room.member",
        Some(bob.as_str()),
        serde_json::json!({ "membership": "join" }),
        Some(&room),
        Some((&before, &visibility)),
    );
    let after = message("after", &bob_join, &bob_join);
    // `create_room` is a path that maintains the state index `persist_event`
    // does not.
    store
        .create_room(&create, &[alice_join, visibility, before, bob_join, after])
        .await
        .expect("create_room");
    let state = SyncState::new(store.clone(), no_shutdown());

    let timeline_bodies = |user: OwnedUserId| {
        let state = &state;
        let room = room.clone();
        async move {
            let mut req = Request::new();
            req.lists.insert("all".to_string(), list_with(10, vec![]));
            let resp = handle(state, &user, req).await.unwrap().response;
            resp.rooms[&room]
                .timeline
                .iter()
                .filter_map(|ev| {
                    ev.get_field::<Value>("content")
                        .unwrap()
                        .and_then(|c| c.get("body").and_then(Value::as_str).map(str::to_owned))
                })
                .collect::<Vec<_>>()
        }
    };
    assert_eq!(timeline_bodies(bob).await, vec!["after"]);
    assert_eq!(timeline_bodies(alice).await, vec!["before", "after"]);
}
