use neutrino_event::ROOM_VERSION_ID;
use neutrino_event::event_builder::EventBuilder;
use neutrino_store::{EventStore, RoomStore, StagingStore};
use ruma::{OwnedUserId, server_name};
use serde_json::json;

use super::*;

fn staged(event: Event) -> Staged {
    Staged {
        event,
        origin: server_name!("example.org").to_owned(),
        fetched_for: None,
    }
}

/// A linear chain create → a → b → c (each `prev_*` points at the previous),
/// returned oldest-first; `create` is the grounded root, not part of a batch.
fn chain() -> (Event, Event, Event) {
    let alice: OwnedUserId = "@alice:example.org".parse().unwrap();
    let create = EventBuilder::new(
        alice.clone(),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .build()
    .unwrap();
    let room_id = create.room_id.clone();
    let on = |prev: &Event, body: &str| {
        EventBuilder::new(
            alice.clone(),
            "m.room.message".to_owned(),
            neutrino_event::base_version().clone(),
        )
        .room_id(room_id.clone())
        .content(json!({ "msgtype": "m.text", "body": body }))
        .prev_events(vec![prev.event_id.clone()])
        .prev_state_events(vec![prev.event_id.clone()])
        .build()
        .unwrap()
    };
    let a = on(&create, "a");
    let b = on(&a, "b");
    let c = on(&b, "c");
    (a, b, c)
}

/// A gap-fill peer whose timeline round returns `timeline` and whose every
/// state round fails with a 502.
#[derive(Default)]
struct TimelineThenUnreachable {
    timeline: std::sync::Mutex<Vec<String>>,
    calls: std::sync::atomic::AtomicUsize,
}

impl TimelineThenUnreachable {
    fn calls(&self) -> usize {
        self.calls.load(std::sync::atomic::Ordering::SeqCst)
    }
}

#[async_trait::async_trait]
impl MissingEventsFetcher for TimelineThenUnreachable {
    async fn fetch(
        &self,
        q: crate::ports::MissingEventsQuery<'_>,
    ) -> Result<Vec<Box<serde_json::value::RawValue>>, crate::ports::TransportError> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if q.state_dag {
            return Err(crate::ports::TransportError::Status(502));
        }
        Ok(self
            .timeline
            .lock()
            .unwrap()
            .iter()
            .map(|j| serde_json::value::RawValue::from_string(j.clone()).unwrap())
            .collect())
    }
}

/// A room (create + alice's join) on an in-memory store, with a worker
/// whose backoff floor is an hour, so a row gated on a backoff window stays
/// put for the length of a test.
async fn worker_over(
    fetcher: Arc<TimelineThenUnreachable>,
) -> (
    Arc<neutrino_store_sqlite::SqliteStore>,
    mpsc::Sender<OwnedRoomId>,
    OwnedUserId,
    Event,
) {
    let store = Arc::new(
        neutrino_store_sqlite::SqliteStore::open_in_memory()
            .await
            .unwrap(),
    );
    let alice: OwnedUserId = "@alice:example.org".parse().unwrap();
    let create = EventBuilder::new(
        alice.clone(),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .build()
    .unwrap();
    let join = EventBuilder::new(
        alice.clone(),
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(create.room_id.clone())
    .state_key(alice.to_string())
    .content(json!({ "membership": "join" }))
    .prev_events(vec![create.event_id.clone()])
    .prev_state_events(vec![create.event_id.clone()])
    .build()
    .unwrap();
    store
        .create_room(&create, std::slice::from_ref(&join))
        .await
        .unwrap();
    let policy = EventPolicy::trusted_network();
    let registry = Arc::new(RoomRegistry::new(
        store.clone(),
        "example.org".to_owned(),
        policy.clone(),
        Arc::new(crate::GroupTags::new(false)),
    ));
    let poke = spawn_with(
        store.clone(),
        registry,
        fetcher,
        policy,
        Duration::from_secs(3600),
    );
    (store, poke, alice, join)
}

/// A message (or, for `m.room.topic`, a state event) by `alice` on the
/// given parents.
fn event_on(
    alice: &OwnedUserId,
    room_id: &RoomId,
    ty: &str,
    prev: &OwnedEventId,
    prev_state: &OwnedEventId,
) -> Event {
    let builder = EventBuilder::new(
        alice.clone(),
        ty.to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.to_owned())
    .prev_events(vec![prev.clone()])
    .prev_state_events(vec![prev_state.clone()]);
    let builder = if ty == "m.room.topic" {
        builder
            .state_key(String::new())
            .content(json!({ "topic": "t" }))
    } else {
        builder.content(json!({ "msgtype": "m.text", "body": "m" }))
    };
    builder.build().unwrap()
}

/// Polls `cond` until it holds, failing after five seconds.
async fn eventually<F: std::future::Future<Output = bool>>(what: &str, cond: impl Fn() -> F) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !cond().await {
        assert!(Instant::now() < deadline, "timed out waiting for: {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A fetched row whose ancestry is already grounded applies while its root
/// backs off: here the root's timeline parent, which sits on held state,
/// while the root's state round keeps failing.
#[tokio::test]
async fn grounded_fetched_row_applies_while_its_root_backs_off() {
    let fetcher = Arc::new(TimelineThenUnreachable::default());
    let (store, poke, alice, join) = worker_over(fetcher.clone()).await;
    let room = &join.room_id;
    let parent = event_on(
        &alice,
        room,
        "m.room.message",
        &join.event_id,
        &join.event_id,
    );
    let never_delivered = event_on(&alice, room, "m.room.topic", &join.event_id, &join.event_id);
    let missing = event_on(
        &alice,
        room,
        "m.room.topic",
        &never_delivered.event_id,
        &never_delivered.event_id,
    );
    let root = event_on(
        &alice,
        room,
        "m.room.message",
        &parent.event_id,
        &missing.event_id,
    );
    *fetcher.timeline.lock().unwrap() = vec![parent.raw.get().to_owned()];

    let origin = ruma::server_name!("remote.example.org");
    store
        .stage_pdu(origin, room, &root.event_id, &root.raw, None)
        .await
        .unwrap();
    poke.send(room.clone()).await.unwrap();

    eventually("the timeline parent to commit", || async {
        !store
            .get_events(&[parent.event_id.as_ref()])
            .await
            .unwrap()
            .is_empty()
    })
    .await;
    let staged: Vec<OwnedEventId> = store
        .staged_for_room(room)
        .await
        .unwrap()
        .into_iter()
        .map(|p| p.event_id)
        .collect();
    assert_eq!(
        staged,
        vec![root.event_id.clone()],
        "the root still backs off"
    );
    assert_eq!(
        fetcher.calls(),
        2,
        "one timeline round, one failed state round"
    );
}

/// A fetched row whose root is no longer staged is dropped, not retried
/// every pass with nothing left to ground it.
#[tokio::test]
async fn fetched_row_without_its_root_is_dropped() {
    let fetcher = Arc::new(TimelineThenUnreachable::default());
    let (store, poke, alice, join) = worker_over(fetcher.clone()).await;
    let room = &join.room_id;
    let never_delivered = event_on(&alice, room, "m.room.topic", &join.event_id, &join.event_id);
    let gone_root = event_on(
        &alice,
        room,
        "m.room.message",
        &join.event_id,
        &join.event_id,
    );
    let orphan = event_on(
        &alice,
        room,
        "m.room.topic",
        &never_delivered.event_id,
        &never_delivered.event_id,
    );

    let origin = ruma::server_name!("remote.example.org");
    store
        .stage_pdu(
            origin,
            room,
            &orphan.event_id,
            &orphan.raw,
            Some(&gone_root.event_id),
        )
        .await
        .unwrap();
    poke.send(room.clone()).await.unwrap();

    eventually("staging to drain", || async {
        store.staged_for_room(room).await.unwrap().is_empty()
    })
    .await;
    assert!(
        store
            .get_events(&[orphan.event_id.as_ref()])
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(fetcher.calls(), 0, "an orphan never walks");
}

#[test]
fn toposort_orders_parents_before_children() {
    let (a, b, c) = chain();
    let (a_id, b_id, c_id) = (a.event_id.clone(), b.event_id.clone(), c.event_id.clone());

    // Feed in a shuffled, child-before-parent order.
    let ordered = toposort(vec![staged(c), staged(a), staged(b)]);
    let ids: Vec<OwnedEventId> = ordered.into_iter().map(|s| s.event.event_id).collect();
    let pos = |id: &OwnedEventId| ids.iter().position(|x| x == id).unwrap();

    assert_eq!(ids.len(), 3);
    assert!(pos(&a_id) < pos(&b_id), "a must precede b: {ids:?}");
    assert!(pos(&b_id) < pos(&c_id), "b must precede c: {ids:?}");
}
