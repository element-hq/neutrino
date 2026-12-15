use std::sync::Mutex;
use std::time::Duration;

use neutrino_main::ruma::{RoomId, room_id, user_id};
use neutrino_main::{RoomStore, SqliteStore};
use serde_json::{Value, json};

use super::*;

const ROOM_VERSION: &str = "org.matrix.msc4242.12";

fn me() -> OwnedUserId {
    user_id!("@n:me").to_owned()
}

fn bob() -> OwnedUserId {
    user_id!("@bob:other").to_owned()
}

/// The store keys events by id and does not recompute it, so a fixture
/// names its own.
fn event(
    id: &str,
    room_id: &RoomId,
    event_type: &str,
    state_key: Option<&str>,
    sender: &UserId,
    content: Value,
) -> Event {
    let raw = json!({
        "room_id": room_id,
        "type": event_type,
        "state_key": state_key,
        "sender": sender,
        "origin_server_ts": 0,
        "content": content,
        "prev_events": [],
        "prev_state_events": [],
        "unsigned": {"invite_room_state": []},
    });
    Event {
        event_id: OwnedEventId::try_from(format!("${id}")).expect("valid event id"),
        room_id: room_id.to_owned(),
        sender: sender.to_owned(),
        event_type: event_type.to_owned(),
        state_key: state_key.map(str::to_owned),
        origin_server_ts: 0,
        content: serde_json::value::to_raw_value(&content).expect("content"),
        prev_events: Vec::new(),
        prev_state_events: Vec::new(),
        auth_events: Vec::new(),
        rejected: false,
        soft_failed: false,
        transaction_id: None,
        raw: serde_json::value::to_raw_value(&raw).expect("raw"),
    }
}

fn message(id: &str, room_id: &RoomId, sender: &UserId) -> Event {
    event(
        id,
        room_id,
        "m.room.message",
        None,
        sender,
        json!({"msgtype": "m.text", "body": id}),
    )
}

fn invite(id: &str, room_id: &RoomId, sender: &UserId, target: &UserId) -> Event {
    let target = target.as_str();
    event(
        id,
        room_id,
        "m.room.member",
        Some(target),
        sender,
        json!({"membership": "invite"}),
    )
}

/// A store holding one room the local user created and joined.
async fn store_with_room(room_id: &RoomId) -> Arc<SqliteStore> {
    let store = SqliteStore::open_in_memory().await.expect("open store");
    let me = me();
    let create = event(
        "create",
        room_id,
        "m.room.create",
        Some(""),
        &me,
        json!({"room_version": ROOM_VERSION}),
    );
    let join = event(
        "join",
        room_id,
        "m.room.member",
        Some(me.as_str()),
        &me,
        json!({"membership": "join"}),
    );
    store
        .create_room(&create, &[join])
        .await
        .expect("create room");
    Arc::new(store)
}

async fn persist(store: &SqliteStore, event: &Event) {
    store.persist_event(event, &[]).await.expect("persist");
}

async fn notifier(store: &Arc<SqliteStore>) -> Notifier<SqliteStore> {
    let head = *store.subscribe().borrow();
    Notifier::new(store.clone(), me(), head)
        .await
        .expect("notifier")
}

fn ids(notifiable: &[Notifiable]) -> Vec<&str> {
    notifiable.iter().map(|n| n.event_id.as_str()).collect()
}

#[tokio::test]
async fn remote_message_is_reported_once() {
    let room = room_id!("!room:me");
    let store = store_with_room(room).await;
    let mut notifier = notifier(&store).await;

    persist(&store, &message("hi", room, &bob())).await;

    let got = notifier.poll().await.expect("poll");
    assert_eq!(
        got,
        vec![Notifiable {
            room_id: room.to_owned(),
            event_id: OwnedEventId::try_from("$hi").expect("id"),
        }]
    );
    assert!(notifier.poll().await.expect("poll").is_empty());
}

#[tokio::test]
async fn events_before_start_are_not_reported() {
    let room = room_id!("!room:me");
    let store = store_with_room(room).await;
    persist(&store, &message("old", room, &bob())).await;

    let mut notifier = notifier(&store).await;

    assert!(notifier.poll().await.expect("poll").is_empty());
}

#[tokio::test]
async fn own_messages_and_state_are_not_reported() {
    let room = room_id!("!room:me");
    let store = store_with_room(room).await;
    let mut notifier = notifier(&store).await;

    persist(&store, &message("mine", room, &me())).await;
    let name = event(
        "name",
        room,
        "m.room.name",
        Some(""),
        &bob(),
        json!({"name": "x"}),
    );
    persist(&store, &name).await;
    let carol = user_id!("@carol:other");
    persist(&store, &invite("carol", room, &bob(), carol)).await;

    assert!(notifier.poll().await.expect("poll").is_empty());
}

#[tokio::test]
async fn messages_after_leaving_are_not_reported() {
    let room = room_id!("!room:me");
    let store = store_with_room(room).await;
    let mut notifier = notifier(&store).await;
    let me = me();

    let leave = event(
        "leave",
        room,
        "m.room.member",
        Some(me.as_str()),
        &me,
        json!({"membership": "leave"}),
    );
    persist(&store, &leave).await;
    persist(&store, &message("late", room, &bob())).await;

    assert!(notifier.poll().await.expect("poll").is_empty());
}

fn member(id: &str, room_id: &RoomId, sender: &UserId, membership: &str) -> Event {
    let me = me();
    event(
        id,
        room_id,
        "m.room.member",
        Some(me.as_str()),
        sender,
        json!({"membership": membership}),
    )
}

#[tokio::test]
async fn invite_is_reported_once_and_again_after_a_rescind() {
    let store = store_with_room(room_id!("!room:me")).await;
    let remote = room_id!("!remote:other");
    let mut notifier = notifier(&store).await;
    let oob = |event: Event| {
        let store = store.clone();
        async move {
            store
                .put_oob_membership(remote, &me(), &event, ROOM_VERSION, None)
                .await
                .expect("oob write");
        }
    };

    oob(invite("inv1", remote, &bob(), &me())).await;
    assert_eq!(ids(&notifier.poll().await.expect("poll")), ["$inv1"]);
    assert!(notifier.poll().await.expect("poll").is_empty());

    oob(member("rescind", remote, &bob(), "leave")).await;
    assert!(notifier.poll().await.expect("poll").is_empty());

    oob(invite("inv2", remote, &bob(), &me())).await;
    assert_eq!(ids(&notifier.poll().await.expect("poll")), ["$inv2"]);
}

/// A join applies the room's state history one event at a time, so each
/// of the user's past member events is briefly their membership.
#[tokio::test]
async fn joining_after_a_reinvite_reports_nothing() {
    let store = store_with_room(room_id!("!room:me")).await;
    let remote = room_id!("!remote:other");
    let inv1 = invite("inv1", remote, &bob(), &me());
    let rescind = member("rescind", remote, &bob(), "leave");
    let inv2 = invite("inv2", remote, &bob(), &me());
    let mut notifier = notifier(&store).await;
    for (event, expected) in [
        (&inv1, vec!["$inv1"]),
        (&rescind, vec![]),
        (&inv2, vec!["$inv2"]),
    ] {
        store
            .put_oob_membership(remote, &me(), event, ROOM_VERSION, None)
            .await
            .expect("oob write");
        assert_eq!(ids(&notifier.poll().await.expect("poll")), expected);
    }

    let create = event(
        "remote-create",
        remote,
        "m.room.create",
        Some(""),
        &bob(),
        json!({"room_version": ROOM_VERSION}),
    );
    let bob_join = event(
        "bob-join",
        remote,
        "m.room.member",
        Some(bob().as_str()),
        &bob(),
        json!({"membership": "join"}),
    );
    store
        .create_room(&create, &[bob_join])
        .await
        .expect("create room");
    for event in [
        &inv1,
        &rescind,
        &inv2,
        &member("my-join", remote, &me(), "join"),
    ] {
        persist(&store, event).await;
        assert!(
            notifier.poll().await.expect("poll").is_empty(),
            "reported after replaying {}",
            event.event_id
        );
    }
}

#[tokio::test]
async fn backfilled_events_are_not_reported() {
    let room = room_id!("!room:me");
    let store = store_with_room(room).await;
    let mut notifier = notifier(&store).await;

    store
        .persist_historical_event(&message("past", room, &bob()))
        .await
        .expect("backfill");

    assert!(notifier.poll().await.expect("poll").is_empty());
}

#[tokio::test]
async fn oob_invite_is_reported_once_and_again_after_a_reinvite() {
    let store = store_with_room(room_id!("!room:me")).await;
    let remote = room_id!("!remote:other");
    let me = me();
    let oob = |event: Event| {
        let store = store.clone();
        let me = me.clone();
        async move {
            store
                .put_oob_membership(remote, &me, &event, ROOM_VERSION, None)
                .await
                .expect("oob write");
        }
    };
    let mut notifier = notifier(&store).await;

    oob(invite("inv1", remote, &bob(), &me)).await;
    assert_eq!(ids(&notifier.poll().await.expect("poll")), ["$inv1"]);
    assert!(notifier.poll().await.expect("poll").is_empty());

    let leave = event(
        "leave",
        remote,
        "m.room.member",
        Some(me.as_str()),
        &me,
        json!({"membership": "leave"}),
    );
    oob(leave).await;
    assert!(notifier.poll().await.expect("poll").is_empty());

    oob(invite("inv2", remote, &bob(), &me)).await;
    assert_eq!(ids(&notifier.poll().await.expect("poll")), ["$inv2"]);
}

#[tokio::test]
async fn oob_invite_held_at_start_is_not_reported() {
    let store = store_with_room(room_id!("!room:me")).await;
    let remote = room_id!("!remote:other");
    store
        .put_oob_membership(
            remote,
            &me(),
            &invite("inv", remote, &bob(), &me()),
            ROOM_VERSION,
            None,
        )
        .await
        .expect("oob write");

    let mut notifier = notifier(&store).await;

    assert!(notifier.poll().await.expect("poll").is_empty());
}

struct Recorder(Mutex<Vec<String>>, tokio::sync::Notify);

impl NotificationListener for Recorder {
    fn on_notifiable_event(&self, _room_id: String, event_id: String) {
        self.0.lock().expect("lock").push(event_id);
        self.1.notify_one();
    }
}

#[tokio::test]
async fn run_reports_to_the_listener() {
    let room = room_id!("!room:me");
    let store = store_with_room(room).await;
    let recorder = Arc::new(Recorder(Mutex::new(Vec::new()), tokio::sync::Notify::new()));
    let slot: ListenerSlot = Some(recorder.clone());
    let (_listener_tx, listener_rx) = watch::channel(slot);
    let (identity_tx, identity_rx) = watch::channel(None);
    tokio::spawn(run(store.clone(), "n".to_owned(), identity_rx, listener_rx));
    // `run` subscribes, then parks until the server has a name. Persisting
    // meanwhile keeps the in-memory store free of concurrent access, and
    // shows the cursor dates from the subscription, not the name.
    tokio::task::yield_now().await;
    persist(&store, &message("mine", room, &me())).await;
    persist(&store, &message("hi", room, &bob())).await;
    identity_tx.send_replace(Some("me".to_owned()));

    tokio::time::timeout(Duration::from_secs(5), recorder.1.notified())
        .await
        .expect("listener called");
    assert_eq!(*recorder.0.lock().expect("lock"), ["$hi"]);
}
