//! Shared test fixtures for in-crate unit tests.
//!
//! Helpers name events via [`base_version_event_id`], so a fixture's
//! `event_id` matches its own bytes as a real event's does.
//! Callers must capture the returned event's `event_id` if they need it for
//! assertions — there is no caller-supplied id parameter.
//!
//! Not every fixture is used by every submodule's tests, so individual
//! helpers can look "unused" to dead-code analysis. The allow below covers
//! that — these are shared helpers across multiple `mod tests` blocks.

#![allow(dead_code)]

use deadpool_sqlite::rusqlite::params;
use lazy_static::lazy_static;
use neutrino_event::Event;
use neutrino_event::ROOM_VERSION_ID;
use neutrino_event::event_id::base_version_event_id;
use ruma::{EventId, OwnedEventId, RoomId, UserId, room_id, user_id};
use serde_json::{Value, json, value::RawValue};

use crate::SqliteStore;
use crate::error::Error;
use crate::row::EventRow;

// Canonical IDs.

lazy_static! {
    pub(crate) static ref ALICE_ROOM_ID: &'static RoomId = room_id!("!r1:example.com");
    pub(crate) static ref BOB_ROOM_ID: &'static RoomId = room_id!("!r2:example.com");
    pub(crate) static ref ALICE_USER_ID: &'static UserId = user_id!("@alice:example.com");
    pub(crate) static ref BOB_USER_ID: &'static UserId = user_id!("@bob:example.com");
}

// Store fixtures.

pub(crate) async fn store() -> SqliteStore {
    SqliteStore::open_in_memory().await.unwrap()
}

/// Open a fresh in-memory store and create [`ALICE_ROOM_ID`] with a single
/// create event owned by [`ALICE_USER_ID`]. Returns the store paired with
/// the create event so tests can reference its `event_id` if needed.
pub(crate) async fn store_with_room() -> SqliteStore {
    let (s, _) = store_with_room_and_create().await;
    s
}

/// Variant of [`store_with_room`] that also returns the create event so
/// tests can use its computed `event_id` (e.g. for `prev_events` linkage).
pub(crate) async fn store_with_room_and_create() -> (SqliteStore, Event) {
    use neutrino_store::RoomStore;
    let s = store().await;
    let create = create_event(*ALICE_ROOM_ID, *ALICE_USER_ID);
    s.create_room(&create, &[]).await.unwrap();
    (s, create)
}

/// Build a v12-shaped `Event` and compute its event_id via the reference-hash
/// pipeline. All callers go through this — the only caller-controlled inputs
/// are the structural fields; `event_id` is derived from `raw`.
///
/// `origin_server_ts` is exposed so tests that need distinct event_ids for
/// otherwise-identical events can disambiguate via the timestamp.
#[allow(clippy::too_many_arguments)]
pub(crate) fn make_event(
    room_id: &RoomId,
    sender: &UserId,
    event_type: &str,
    state_key: Option<&str>,
    content: Value,
    origin_server_ts: u64,
    prev_events: &[&EventId],
    prev_state_events: &[&EventId],
) -> Event {
    let prev_event_strs: Vec<&str> = prev_events.iter().map(|e| e.as_str()).collect();
    let prev_state_strs: Vec<&str> = prev_state_events.iter().map(|e| e.as_str()).collect();

    let mut obj = serde_json::Map::new();
    obj.insert(
        "room_id".to_owned(),
        Value::String(room_id.as_str().to_owned()),
    );
    obj.insert(
        "sender".to_owned(),
        Value::String(sender.as_str().to_owned()),
    );
    obj.insert("type".to_owned(), Value::String(event_type.to_owned()));
    if let Some(sk) = state_key {
        obj.insert("state_key".to_owned(), Value::String(sk.to_owned()));
    }
    obj.insert("content".to_owned(), content.clone());
    obj.insert("origin_server_ts".to_owned(), Value::from(origin_server_ts));
    obj.insert(
        "prev_events".to_owned(),
        Value::Array(
            prev_event_strs
                .iter()
                .map(|s| Value::String((*s).to_owned()))
                .collect(),
        ),
    );
    obj.insert(
        "prev_state_events".to_owned(),
        Value::Array(
            prev_state_strs
                .iter()
                .map(|s| Value::String((*s).to_owned()))
                .collect(),
        ),
    );

    let json_str = serde_json::to_string(&Value::Object(obj)).unwrap();
    let raw = RawValue::from_string(json_str).unwrap();
    let event_id = base_version_event_id(&raw).expect("test fixture must compute event_id");
    let content_raw = serde_json::value::to_raw_value(&content).unwrap();

    let prev_events_owned: Vec<OwnedEventId> =
        prev_events.iter().map(|e| (*e).to_owned()).collect();
    let prev_state_owned: Vec<OwnedEventId> =
        prev_state_events.iter().map(|e| (*e).to_owned()).collect();

    Event {
        event_id,
        room_id: room_id.to_owned(),
        event_type: event_type.to_owned(),
        state_key: state_key.map(str::to_owned),
        sender: sender.to_owned(),
        origin_server_ts,
        content: content_raw,
        prev_events: prev_events_owned,
        prev_state_events: prev_state_owned,
        auth_events: Vec::new(),
        rejected: false,
        soft_failed: false,
        transaction_id: None,
        raw,
    }
}

/// Construct an `Event` with caller-supplied raw JSON and a caller-supplied
/// event_id. Used by tests that need to exercise the deserializer error path
/// — the raw bytes are intentionally malformed, so `base_version_event_id` would
/// fail and isn't called.
///
/// This is the **one** helper that bypasses [`base_version_event_id`]; tests that
/// use it persist the result via `write_into_tx` directly, never through
/// `persist_event`'s debug-asserted entry point.
pub(crate) fn make_event_with_raw_json(
    event_id: &EventId,
    room_id: &RoomId,
    sender: &UserId,
    event_type: &str,
    state_key: Option<&str>,
    raw_json: &str,
) -> Event {
    let raw = RawValue::from_string(raw_json.to_owned()).unwrap();
    let parsed: serde_json::Value =
        serde_json::from_str(raw_json).unwrap_or(serde_json::Value::Object(Default::default()));
    let content_value = parsed
        .get("content")
        .cloned()
        .unwrap_or(serde_json::Value::Object(Default::default()));
    let content = serde_json::value::to_raw_value(&content_value).unwrap();
    Event {
        event_id: event_id.to_owned(),
        room_id: room_id.to_owned(),
        event_type: event_type.to_owned(),
        state_key: state_key.map(str::to_owned),
        sender: sender.to_owned(),
        origin_server_ts: 0,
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

pub(crate) fn create_event(room_id: &RoomId, sender: &UserId) -> Event {
    make_event(
        room_id,
        sender,
        "m.room.create",
        Some(""),
        json!({"creator": sender.as_str(), "room_version": ROOM_VERSION_ID}),
        0,
        &[],
        &[],
    )
}

pub(crate) fn member_join(room_id: &RoomId, user_id: &UserId) -> Event {
    make_event(
        room_id,
        user_id,
        "m.room.member",
        Some(user_id.as_str()),
        json!({"membership": "join"}),
        0,
        &[],
        &[],
    )
}

pub(crate) fn member_leave(room_id: &RoomId, user_id: &UserId) -> Event {
    make_event(
        room_id,
        user_id,
        "m.room.member",
        Some(user_id.as_str()),
        json!({"membership": "leave"}),
        0,
        &[],
        &[],
    )
}

/// Generic membership helper with caller-controlled sender/target —
/// invites and bans want `sender != target` (the actor and the affected
/// user are different); knocks always have `sender == target`.
pub(crate) fn member_event(
    room_id: &RoomId,
    target: &UserId,
    sender: &UserId,
    membership: &str,
) -> Event {
    make_event(
        room_id,
        sender,
        "m.room.member",
        Some(target.as_str()),
        json!({"membership": membership}),
        0,
        &[],
        &[],
    )
}

pub(crate) fn name_event(room_id: &RoomId, sender: &UserId, name: &str) -> Event {
    make_event(
        room_id,
        sender,
        "m.room.name",
        Some(""),
        json!({"name": name}),
        0,
        &[],
        &[],
    )
}

/// Message event. `ts` disambiguates otherwise-identical messages (same
/// room, sender, body) so each gets a unique event_id under the reference
/// hash. Tests that loop and want distinct ids pass `i as u64`.
pub(crate) fn message_with_ts(room_id: &RoomId, sender: &UserId, body: &str, ts: u64) -> Event {
    make_event(
        room_id,
        sender,
        "m.room.message",
        None,
        json!({"body": body, "msgtype": "m.text"}),
        ts,
        &[],
        &[],
    )
}

/// Shorthand for `message_with_ts(.., 0)`. Callers that need multiple
/// distinct messages in the same test must use `message_with_ts` directly.
pub(crate) fn message(room_id: &RoomId, sender: &UserId, body: &str) -> Event {
    message_with_ts(room_id, sender, body, 0)
}

/// Message with caller-supplied `prev_events`. Used by DAG tests to build
/// specific chain / branch / cycle shapes.
pub(crate) fn message_with_prev(
    room_id: &RoomId,
    sender: &UserId,
    body: &str,
    prev_events: &[&EventId],
) -> Event {
    make_event(
        room_id,
        sender,
        "m.room.message",
        None,
        json!({"body": body, "msgtype": "m.text"}),
        0,
        prev_events,
        &[],
    )
}

/// Insert a room + its `m.room.create` event, bypassing the `RoomStore`
/// trait's JSON validation. Useful when a test wants the room (FK target)
/// to exist but doesn't want — or doesn't have access to — a working
/// `RoomStore` impl.
///
/// Returns the create event so tests can use its computed `event_id` for
/// `prev_events` linkage. The create event goes through
/// [`EventRow::write_into_tx`], the same path `RoomStore::create_room` uses,
/// so observable surfaces (`events_after`, `room_messages`, `event_edges`,
/// `current_state`) are consistent with a real `create_room` call. The
/// watch is NOT advanced — tests subscribe-after-setup, and never rely on
/// the watch for the create event.
pub(crate) async fn setup_room(s: &SqliteStore, room_id: &RoomId, user_id: &UserId) -> Event {
    let ce = create_event(room_id, user_id);
    let row = EventRow::from(&ce).to_owned();
    let room_id_owned = room_id.to_owned();

    s.run_write(move |conn| -> Result<(), Error> {
        let tx = conn.transaction()?;
        tx.execute(
            "INSERT INTO rooms (room_id, room_version) VALUES (?, ?)",
            params![room_id_owned.as_str(), ROOM_VERSION_ID],
        )?;
        let stream_pos = row.write_into_tx(&tx)?;
        // Keep the temporal state-group index complete, matching the real
        // `create_room` path — otherwise this helper is the only thing that
        // leaves a known room with no `room_state` rows.
        crate::store::maintain_room_state(&tx, &row, stream_pos)?;
        tx.commit()?;
        Ok(())
    })
    .await
    .unwrap();
    ce
}
