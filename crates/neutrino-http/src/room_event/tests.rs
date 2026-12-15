use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use neutrino_ctl::Config;
use neutrino_event::event_builder::EventBuilder;
use neutrino_event::{Event, ROOM_VERSION_ID};
use neutrino_store::{EventStore, RoomStore};
use neutrino_store_sqlite::SqliteStore;
use ruma::{OwnedEventId, OwnedUserId};
use serde_json::{Value, json};
use tempfile::TempDir;

use super::get_event;
use crate::{AppState, AuthUser};

const OWN: &str = "example.org";

fn member(user: &OwnedUserId, room: &Event, membership: &str, prev: &OwnedEventId) -> Event {
    EventBuilder::new(
        user.clone(),
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room.room_id.clone())
    .state_key(user.as_str().to_owned())
    .content(json!({ "membership": membership }))
    .prev_events(vec![prev.clone()])
    .prev_state_events(vec![prev.clone()])
    .build()
    .expect("build member")
}

/// A user who joined a `shared` room and left sees a message sent before
/// their join that was backfilled after their departure, and so sits at a
/// negative stream position.
#[tokio::test]
async fn get_event_shows_a_departed_user_backfilled_shared_history() {
    let tmp = TempDir::new().expect("tempdir");
    let store = Arc::new(
        SqliteStore::open_in_dir(tmp.path())
            .await
            .expect("open store"),
    );
    let alice: OwnedUserId = format!("@alice:{OWN}").parse().expect("alice");
    let bob: OwnedUserId = format!("@bob:{OWN}").parse().expect("bob");
    let create = EventBuilder::new(
        alice.clone(),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .build()
    .expect("build create");
    let alice_join = member(&alice, &create, "join", &create.event_id);
    let bob_join = member(&bob, &create, "join", &alice_join.event_id);
    let bob_leave = member(&bob, &create, "leave", &bob_join.event_id);
    let message = |body: &str, ts: u64| {
        EventBuilder::new(
            alice.clone(),
            "m.room.message".to_owned(),
            neutrino_event::base_version().clone(),
        )
        .room_id(create.room_id.clone())
        .content(json!({ "msgtype": "m.text", "body": body }))
        .origin_server_ts(ts)
        .prev_events(vec![alice_join.event_id.clone()])
        .prev_state_events(vec![alice_join.event_id.clone()])
        .build()
        .expect("build message")
    };
    // Backfill allocates below the room's lowest position, which starts at 1:
    // the first backfilled event takes 0 and the next one -1.
    let first_backfilled = message("first backfilled", 1);
    let before_bob = message("before bob", 2);
    store
        .create_room(
            &create,
            &[alice_join.clone(), bob_join.clone(), bob_leave.clone()],
        )
        .await
        .expect("create");
    for event in [&first_backfilled, &before_bob] {
        store
            .persist_historical_event(event)
            .await
            .expect("persist historical");
    }
    let position = store
        .event_stream_pos(&create.room_id, &before_bob.event_id)
        .await
        .expect("position")
        .expect("persisted");
    assert!(position.signed() < 0, "backfilled: {position:?}");

    let config = Config {
        server_name: OWN.to_owned(),
        storage_dir: tmp.path().to_path_buf(),
        ..Default::default()
    };
    let response = get_event(
        State(AppState::from_store(config, store)),
        AuthUser(bob),
        Path((create.room_id.to_string(), before_bob.event_id.to_string())),
    )
    .await;
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    let body: Value = serde_json::from_slice(&bytes).expect("json");
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["event_id"], json!(before_bob.event_id), "{body}");
}
