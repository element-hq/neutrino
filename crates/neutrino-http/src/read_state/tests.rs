use neutrino_event::event_builder::EventBuilder;
use neutrino_event::{Event, ROOM_VERSION_ID};
use neutrino_store::{EventStore, ReadStateStore, RoomStore};
use neutrino_store_sqlite::SqliteStore;
use ruma::events::fully_read::FullyReadEventContent;
use ruma::{OwnedEventId, OwnedUserId};
use serde_json::json;
use tempfile::TempDir;

use super::{FULLY_READ, set_fully_read};

const OWN: &str = "example.org";

/// A room whose creator has joined, and a message backfilled into it, which
/// sits at a negative stream position.
struct BackfilledRoom {
    _tmp: TempDir,
    store: SqliteStore,
    alice: OwnedUserId,
    create: Event,
    live: OwnedEventId,
    backfilled: OwnedEventId,
}

impl BackfilledRoom {
    async fn new() -> Self {
        let tmp = TempDir::new().expect("tempdir");
        let store = SqliteStore::open_in_dir(tmp.path())
            .await
            .expect("open store");
        let alice: OwnedUserId = format!("@alice:{OWN}").parse().expect("alice");
        let create = EventBuilder::new(
            alice.clone(),
            "m.room.create".to_owned(),
            neutrino_event::base_version().clone(),
        )
        .state_key(String::new())
        .content(json!({ "room_version": ROOM_VERSION_ID }))
        .build()
        .expect("build create");
        let join = EventBuilder::new(
            alice.clone(),
            "m.room.member".to_owned(),
            neutrino_event::base_version().clone(),
        )
        .room_id(create.room_id.clone())
        .state_key(alice.as_str().to_owned())
        .content(json!({ "membership": "join" }))
        .prev_events(vec![create.event_id.clone()])
        .prev_state_events(vec![create.event_id.clone()])
        .build()
        .expect("build join");
        let message = |body: &str, ts: u64| {
            EventBuilder::new(
                alice.clone(),
                "m.room.message".to_owned(),
                neutrino_event::base_version().clone(),
            )
            .room_id(create.room_id.clone())
            .content(json!({ "msgtype": "m.text", "body": body }))
            .origin_server_ts(ts)
            .prev_events(vec![join.event_id.clone()])
            .prev_state_events(vec![join.event_id.clone()])
            .build()
            .expect("build message")
        };
        let first_backfilled = message("first backfilled", 1);
        let backfilled = message("history", 2);
        store
            .create_room(&create, std::slice::from_ref(&join))
            .await
            .expect("create");
        // Backfill allocates below the room's lowest position, which starts at
        // 1: the first backfilled event takes 0 and the next one -1.
        for event in [&first_backfilled, &backfilled] {
            store
                .persist_historical_event(event)
                .await
                .expect("persist historical");
        }
        let room = Self {
            _tmp: tmp,
            store,
            alice,
            live: join.event_id.clone(),
            backfilled: backfilled.event_id.clone(),
            create,
        };
        let position = room
            .store
            .event_stream_pos(&room.create.room_id, &room.backfilled)
            .await
            .expect("position")
            .expect("persisted");
        assert!(position.signed() < 0, "backfilled: {position:?}");
        room
    }

    async fn mark(&self, event_id: &OwnedEventId) {
        set_fully_read(&self.store, &self.alice, &self.create.room_id, event_id)
            .await
            .expect("set fully read");
    }

    async fn marker(&self) -> OwnedEventId {
        let raw = self
            .store
            .room_account_data(&self.alice, &self.create.room_id, FULLY_READ)
            .await
            .expect("read account data")
            .expect("marker set");
        serde_json::from_str::<FullyReadEventContent>(raw.get())
            .expect("fully read content")
            .event_id
    }
}

#[tokio::test]
async fn set_fully_read_advances_from_a_backfilled_event_to_a_live_one() {
    let room = BackfilledRoom::new().await;
    room.mark(&room.backfilled).await;

    room.mark(&room.live).await;

    assert_eq!(room.marker().await, room.live);
}

#[tokio::test]
async fn set_fully_read_keeps_a_live_marker_over_a_backfilled_event() {
    let room = BackfilledRoom::new().await;
    room.mark(&room.live).await;

    room.mark(&room.backfilled).await;

    assert_eq!(room.marker().await, room.live);
}
