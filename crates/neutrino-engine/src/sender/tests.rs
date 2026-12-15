use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use neutrino_event::ROOM_VERSION_ID;
use neutrino_event::event_builder::EventBuilder;
use neutrino_store::{EventStore, FederationOutbox, RoomStore};
use ruma::{OwnedEventId, OwnedRoomId, OwnedServerName, OwnedUserId};
use serde_json::{Value, json};
use tempfile::TempDir;

use super::*;
use crate::util::BACKOFF_CAP;

/// A shutdown token that never fires — for tests exercising non-shutdown paths.
fn no_shutdown() -> CancellationToken {
    CancellationToken::new()
}

/// A kick receiver whose sender is dropped immediately — no kick ever
/// arrives, so the sender behaves exactly as it did before `KickBackoff`
/// (a dropped sender makes `sleep_backoff` fall back to a normal backoff).
fn no_kick() -> watch::Receiver<()> {
    watch::channel(()).1
}

/// A no-op fetcher for the sender tests: these stubs respond with no
/// `forward_extremities`, so reconciliation never fires and the fetcher is
/// never called — but the sender pool now requires one.
struct NoFetcher;
#[async_trait::async_trait]
impl MissingEventsFetcher for NoFetcher {
    async fn fetch(
        &self,
        _q: crate::ports::MissingEventsQuery<'_>,
    ) -> Result<Vec<Box<RawJsonValue>>, TransportError> {
        Ok(Vec::new())
    }
}
fn null_fetcher() -> Arc<dyn MissingEventsFetcher> {
    Arc::new(NoFetcher)
}

/// A worker-poke sender whose receiver is dropped — `try_send` just fails,
/// which reconciliation tolerates. Reconciliation never fires in these tests
/// anyway (see [`NoFetcher`]).
fn null_poke() -> mpsc::Sender<OwnedRoomId> {
    mpsc::channel(1).0
}

/// In-process [`FederationTransport`] stub — the sender pool's outbound port,
/// not an HTTP peer. The runtime is tested against transport *outcomes*
/// (deliver / 4xx / 5xx / unreachable) directly; the on-the-wire Matrix
/// round-trip is covered by the `e2e_lb_*` + `neutrino` federation tests.
///
/// The first `fail_until` calls to a non-`dead` destination return
/// `Status(fail_status)`; the rest succeed and record their PDUs +
/// advertised forward extremities. A destination in `dead` always fails
/// `Transient` (an unreachable peer). `attempts`/`txns` count every
/// recorded (non-`dead`) call (to assert retry + txn-id reuse).
#[derive(Default)]
struct Stub {
    /// Decoded PDUs of every accepted transaction (one `Vec` per txn).
    accepted: Mutex<Vec<Vec<Value>>>,
    /// The advertised `forward_extremities` of every accepted transaction,
    /// as JSON — lets anti-entropy tests assert an advertisement carried our
    /// heads (`fes[0].get(room).is_some()`).
    fes: Mutex<Vec<Value>>,
    txns: Mutex<Vec<String>>,
    attempts: AtomicU64,
    fail_until: u64,
    fail_status: u16,
    /// Destinations that are unreachable (always `Transient`).
    dead: Mutex<BTreeSet<OwnedServerName>>,
}

#[async_trait::async_trait]
impl FederationTransport for Stub {
    async fn send_transaction(
        &self,
        dest: &ServerName,
        txn_id: &str,
        pdus: &[Box<RawJsonValue>],
        forward_extremities: &BTreeMap<OwnedRoomId, ForwardExtremities>,
    ) -> Result<BTreeMap<OwnedRoomId, ForwardExtremities>, TransportError> {
        if self.dead.lock().unwrap().contains(dest) {
            return Err(TransportError::Transient("unreachable".to_owned()));
        }
        self.txns.lock().unwrap().push(txn_id.to_owned());
        let n = self.attempts.fetch_add(1, Ordering::SeqCst);
        if n < self.fail_until {
            return Err(TransportError::Status(self.fail_status));
        }
        let decoded: Vec<Value> = pdus
            .iter()
            .map(|p| serde_json::from_str(p.get()).expect("stub pdu is valid JSON"))
            .collect();
        self.fes
            .lock()
            .unwrap()
            .push(serde_json::to_value(forward_extremities).unwrap());
        self.accepted.lock().unwrap().push(decoded);
        // The peer reports no forward extremities, so reconciliation never fires.
        Ok(BTreeMap::new())
    }
}

/// A fixed destination name. The stub ignores reachability, so any valid
/// `ServerName` works as an outbox target.
fn peer() -> OwnedServerName {
    "peer.test".parse().unwrap()
}

/// Open a store, create a room, and enqueue `n` linked message events to
/// `dest` in the outbox. Returns the store + tempfile guard + the event ids
/// in causal order. `create_room` itself enqueues nothing (no destinations),
/// so the outbox holds exactly the `n` messages.
async fn store_with_outbox(
    dest: &ServerName,
    n: usize,
) -> (Arc<SqliteStore>, TempDir, OwnedRoomId, Vec<OwnedEventId>) {
    let tempfile = TempDir::new().unwrap();
    let store = Arc::new(SqliteStore::open_in_dir(tempfile.path()).await.unwrap());
    let sender: OwnedUserId = "@alice:local.test".parse().unwrap();

    let create = EventBuilder::new(
        sender.clone(),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .build()
    .unwrap();
    let room_id = create.room_id.clone();
    let create_id = create.event_id.clone();
    let join = EventBuilder::new(
        sender.clone(),
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .state_key(sender.as_str().to_owned())
    .content(json!({ "membership": "join" }))
    .prev_events(vec![create_id.clone()])
    .prev_state_events(vec![create_id.clone()])
    .build()
    .unwrap();
    let mut prev = join.event_id.clone();
    store.create_room(&create, &[join]).await.unwrap();

    let mut ids = Vec::with_capacity(n);
    for i in 0..n {
        let ev = EventBuilder::new(
            sender.clone(),
            "m.room.message".to_owned(),
            neutrino_event::base_version().clone(),
        )
        .room_id(room_id.clone())
        .content(json!({ "msgtype": "m.text", "body": format!("msg {i}") }))
        .prev_events(vec![prev.clone()])
        .origin_server_ts(1_700_000_000_000 + i as u64)
        .build()
        .unwrap();
        store.persist_event(&ev, &[dest]).await.unwrap();
        prev = ev.event_id.clone();
        ids.push(ev.event_id);
    }
    (store, tempfile, room_id, ids)
}

/// Poll until `dest`'s outbox is empty, or panic after ~10s.
async fn wait_drained(store: &SqliteStore, dest: &ServerName) {
    for _ in 0..500 {
        if store
            .pending_pdus(dest, usize::MAX)
            .await
            .unwrap()
            .is_empty()
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("outbox for {dest} not drained within timeout");
}

/// With time paused, returns once no task can make progress: a sleep
/// auto-advances only when the runtime is idle, and the store's I/O runs on
/// the blocking pool, which holds the clock while it works.
async fn until_idle() {
    tokio::time::sleep(Duration::from_millis(1)).await;
}

/// Enqueue a durable advertisement obligation for `dest` + `room` by
/// persisting a non-state event with `advertise_to = [dest]` (and no outbox
/// destination). The event also advances the timeline head, so our heads
/// differ from `dest`'s notional join point — exactly the divergence an
/// advertisement reconciles. Mirrors what `persist_resolved_event` does on a
/// real joined-set-growth trigger.
async fn enqueue_advertisement(store: &SqliteStore, room: &RoomId, dest: &ServerName) {
    use neutrino_store::RoomStore;
    let alice: OwnedUserId = "@alice:local.test".parse().unwrap();
    let (timeline, state) = store.forward_extremities(room).await.unwrap().unwrap();
    let prev = timeline.iter().next().expect("room has a head").clone();
    let msg = EventBuilder::new(
        alice,
        "m.room.message".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room.to_owned())
    .content(json!({ "msgtype": "m.text", "body": "advertise-me" }))
    .prev_events(vec![prev])
    .origin_server_ts(1_700_000_000_123)
    .build()
    .unwrap();
    let new_timeline: BTreeSet<OwnedEventId> = [msg.event_id.clone()].into_iter().collect();
    store
        .persist_resolved_event(&msg, &new_timeline, &state, &BTreeMap::new(), &[], &[dest])
        .await
        .unwrap();
}

/// Build a message on the room's heads exactly as `RoomCore::build_local_event`
/// would: `prev_events` = the timeline heads, `prev_state_events` = the state
/// heads. Nothing is persisted — the caller commits it (and decides the
/// resulting head-set), so two of these built from one snapshot are genuine
/// concurrent siblings.
///
/// `ts` is what makes two such siblings distinct events: the reference hash is
/// taken over the *redacted* event, and redaction strips a message's `content`
/// entirely, so two messages agreeing on metadata share one event id however
/// much their bodies differ.
async fn message_on_heads(
    store: &SqliteStore,
    room: &RoomId,
    body: &str,
    ts: u64,
) -> neutrino_event::Event {
    use neutrino_store::RoomStore;
    let alice: OwnedUserId = "@alice:local.test".parse().unwrap();
    let (timeline, state) = store.forward_extremities(room).await.unwrap().unwrap();
    EventBuilder::new(
        alice,
        "m.room.message".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room.to_owned())
    .content(json!({ "msgtype": "m.text", "body": body }))
    .prev_events(timeline.iter().cloned().collect())
    .prev_state_events(state.iter().cloned().collect())
    .origin_server_ts(ts)
    .build()
    .unwrap()
}

/// Commit `event` with `heads` as the room's timeline head-set (state heads
/// unchanged), enqueued for `dests`. The explicit head-set is what lets a test
/// model a fork: commit two siblings and name both as heads.
async fn commit_with_heads(
    store: &SqliteStore,
    event: &neutrino_event::Event,
    heads: &[OwnedEventId],
    dests: &[&ServerName],
) {
    use neutrino_store::RoomStore;
    let (_, state) = store
        .forward_extremities(&event.room_id)
        .await
        .unwrap()
        .unwrap();
    let timeline: BTreeSet<OwnedEventId> = heads.iter().cloned().collect();
    store
        .persist_resolved_event(event, &timeline, &state, &BTreeMap::new(), dests, &[])
        .await
        .unwrap();
}

/// Poll until `dest` has no pending advertisement obligation, or panic ~10s.
async fn wait_adv_drained(store: &SqliteStore, dest: &ServerName) {
    for _ in 0..500 {
        if store.pending_advertisements(dest).await.unwrap().is_empty() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("advertisement obligation for {dest} not drained within timeout");
}

/// A `SenderCtx` for calling `deliver_batch` / `send_advertisement` directly
/// (deterministic, no supervisor/pool timing). One global send permit.
fn test_ctx(
    store: Arc<SqliteStore>,
    transport: Arc<dyn FederationTransport>,
) -> SenderCtx<SqliteStore> {
    SenderCtx {
        store,
        transport,
        tags: Arc::new(GroupTags::new(false)),
        send_slots: Arc::new(Semaphore::new(1)),
        fetcher: null_fetcher(),
        policy: EventPolicy::trusted_network(),
        worker_poke: null_poke(),
    }
}

/// A backoff receiver whose sender is dropped — no kick ever arrives, so
/// `sleep_backoff` falls back to a normal timed backoff.
fn test_backoff() -> watch::Receiver<()> {
    let (_tx, mut rx) = watch::channel(());
    rx.borrow_and_update();
    rx
}

// No startup jitter in tests — exercise the full path without the wait.
const NO_JITTER: Duration = Duration::ZERO;

/// The `content.body` of a wire PDU. v12 PDUs carry no `event_id` (it's the
/// reference hash, computed not transmitted), so identity/order is checked
/// via the per-message body we set in `store_with_outbox`.
fn body_of(pdu: &Value) -> String {
    pdu["content"]["body"]
        .as_str()
        .unwrap_or_default()
        .to_owned()
}

#[tokio::test]
async fn delivers_pending_and_drains_outbox() {
    let stub = Arc::new(Stub::default());
    let dest = peer();
    let (store, _tmp, _room, _ids) = store_with_outbox(&dest, 3).await;

    drop(spawn(
        store.clone(),
        stub.clone(),
        Arc::new(GroupTags::new(false)),
        2,
        NO_JITTER,
        no_shutdown(),
        no_kick(),
        null_fetcher(),
        EventPolicy::trusted_network(),
        null_poke(),
    ));
    wait_drained(&store, &dest).await;

    // Every event was delivered, in causal order, across the transaction(s).
    let delivered: Vec<String> = stub
        .accepted
        .lock()
        .unwrap()
        .iter()
        .flatten()
        .map(body_of)
        .collect();
    let expected: Vec<String> = (0..3).map(|i| format!("msg {i}")).collect();
    assert_eq!(delivered, expected);
}

#[tokio::test]
async fn retries_after_transient_5xx() {
    // First request 500s, then succeeds — the batch must survive and retry.
    let stub = Arc::new(Stub {
        fail_until: 1,
        fail_status: 500,
        ..Stub::default()
    });
    let dest = peer();
    let (store, _tmp, _room, _ids) = store_with_outbox(&dest, 1).await;

    drop(spawn(
        store.clone(),
        stub.clone(),
        Arc::new(GroupTags::new(false)),
        2,
        NO_JITTER,
        no_shutdown(),
        no_kick(),
        null_fetcher(),
        EventPolicy::trusted_network(),
        null_poke(),
    ));
    wait_drained(&store, &dest).await;

    assert!(
        stub.attempts.load(Ordering::SeqCst) >= 2,
        "should have retried"
    );
    let accepted = stub.accepted.lock().unwrap();
    assert_eq!(accepted.len(), 1);
    assert_eq!(body_of(&accepted[0][0]), "msg 0");
}

#[tokio::test]
async fn drops_batch_on_4xx_without_retry() {
    // A permanent 400 must drop the batch (not loop forever).
    let stub = Arc::new(Stub {
        fail_until: u64::MAX,
        fail_status: 400,
        ..Stub::default()
    });
    let dest = peer();
    let (store, _tmp, _room, _ids) = store_with_outbox(&dest, 1).await;

    drop(spawn(
        store.clone(),
        stub.clone(),
        Arc::new(GroupTags::new(false)),
        2,
        NO_JITTER,
        no_shutdown(),
        no_kick(),
        null_fetcher(),
        EventPolicy::trusted_network(),
        null_poke(),
    ));
    wait_drained(&store, &dest).await; // dropped → outbox empties

    // Exactly one attempt: the 4xx was not retried.
    assert_eq!(stub.attempts.load(Ordering::SeqCst), 1);
    assert!(stub.accepted.lock().unwrap().is_empty());
}

#[tokio::test]
async fn chunks_backlog_over_the_50_pdu_cap() {
    let stub = Arc::new(Stub::default());
    let dest = peer();
    let (store, _tmp, _room, _ids) = store_with_outbox(&dest, 60).await;

    drop(spawn(
        store.clone(),
        stub.clone(),
        Arc::new(GroupTags::new(false)),
        2,
        NO_JITTER,
        no_shutdown(),
        no_kick(),
        null_fetcher(),
        EventPolicy::trusted_network(),
        null_poke(),
    ));
    wait_drained(&store, &dest).await;

    let accepted = stub.accepted.lock().unwrap();
    // The byte budget may split earlier than the PDU cap.
    assert!(accepted.len() >= 2);
    assert!(accepted.iter().all(|txn| txn.len() <= MAX_PDUS_PER_TXN));
    // Order preserved across the chunk boundary.
    let delivered: Vec<String> = accepted.iter().flatten().map(body_of).collect();
    let expected: Vec<String> = (0..60).map(|i| format!("msg {i}")).collect();
    assert_eq!(delivered, expected);
}

#[tokio::test]
async fn a_transaction_stops_at_the_byte_budget() {
    let dest = peer();
    let (store, _tmp, _room, _ids) = store_with_outbox(&dest, 60).await;
    let batch = store.pending_pdus(&dest, 60).await.unwrap();
    let bytes =
        |rows: &[neutrino_event::Event]| -> usize { rows.iter().map(|e| e.raw.get().len()).sum() };
    assert!(
        bytes(&batch) > MAX_TXN_PDU_BYTES,
        "fixture must exceed the budget"
    );

    let n: usize = pdus_within_bytes(&batch);
    assert!(bytes(&batch[..n]) <= MAX_TXN_PDU_BYTES);
    assert!(
        bytes(&batch[..=n]) > MAX_TXN_PDU_BYTES,
        "the budget is filled"
    );
    assert_eq!(pdus_within_bytes(&batch[..0]), 0);
}

#[tokio::test]
async fn dead_peer_does_not_block_healthy_one() {
    let stub = Arc::new(Stub::default());
    let healthy = peer();
    let dead: OwnedServerName = "dead.test".parse().unwrap();
    stub.dead.lock().unwrap().insert(dead.clone());

    // One store, both destinations enqueued.
    let (store, _tmp, room_id, _ids) = store_with_outbox(&healthy, 2).await;
    let sender: OwnedUserId = "@alice:local.test".parse().unwrap();
    // Add a message destined for the dead peer too.
    let ev = EventBuilder::new(
        sender,
        "m.room.message".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id)
    .content(json!({ "msgtype": "m.text", "body": "to-dead" }))
    .origin_server_ts(1_800_000_000_000)
    .build()
    .unwrap();
    store.persist_event(&ev, &[&dead]).await.unwrap();

    drop(spawn(
        store.clone(),
        stub.clone(),
        Arc::new(GroupTags::new(false)),
        2,
        NO_JITTER,
        no_shutdown(),
        no_kick(),
        null_fetcher(),
        EventPolicy::trusted_network(),
        null_poke(),
    ));

    // The healthy peer drains despite the dead peer retrying forever.
    wait_drained(&store, &healthy).await;
    assert!(
        !store
            .pending_pdus(&dead, usize::MAX)
            .await
            .unwrap()
            .is_empty(),
        "dead peer's PDU should still be pending"
    );
}

#[tokio::test(start_paused = true)]
async fn discovers_destination_added_after_startup() {
    // Pool starts against an empty outbox; a later persist must wake it.
    let stub = Arc::new(Stub::default());
    let dest = peer();
    // n=0: a real room exists but the outbox starts empty.
    let (store, _tmp, room_id, _ids) = store_with_outbox(&dest, 0).await;

    drop(spawn(
        store.clone(),
        stub.clone(),
        Arc::new(GroupTags::new(false)),
        2,
        NO_JITTER,
        no_shutdown(),
        no_kick(),
        null_fetcher(),
        EventPolicy::trusted_network(),
        null_poke(),
    ));
    // The supervisor has reached its idle `changed()` await.
    until_idle().await;

    // A later persist must wake the supervisor and spawn the task.
    let sender: OwnedUserId = "@alice:local.test".parse().unwrap();
    let ev = EventBuilder::new(
        sender,
        "m.room.message".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id)
    .content(json!({ "msgtype": "m.text", "body": "later" }))
    .origin_server_ts(1_900_000_000_000)
    .build()
    .unwrap();
    store.persist_event(&ev, &[&dest]).await.unwrap();

    wait_drained(&store, &dest).await;
    let accepted = stub.accepted.lock().unwrap();
    assert_eq!(accepted.len(), 1);
    assert_eq!(body_of(&accepted[0][0]), "later");
}

// Anti-entropy: a destination owed only an advertisement (no pending PDUs)
// gets a sender task that delivers an empty-`pdus` transaction carrying our
// forward extremities, then clears the obligation. The obligation is seeded
// into the store *before* the pool starts, so this also covers crash-safety:
// a durable obligation persisted in one run is re-sent by a fresh pool.
#[tokio::test]
async fn sends_advertisement_for_quiescent_obligation() {
    let stub = Arc::new(Stub::default());
    let dest = peer();
    // n=0: a real room, empty outbox — the only work is the advertisement.
    let (store, _tmp, room, _ids) = store_with_outbox(&dest, 0).await;
    enqueue_advertisement(&store, &room, &dest).await;

    drop(spawn(
        store.clone(),
        stub.clone(),
        Arc::new(GroupTags::new(false)),
        2,
        NO_JITTER,
        no_shutdown(),
        no_kick(),
        null_fetcher(),
        EventPolicy::trusted_network(),
        null_poke(),
    ));
    wait_adv_drained(&store, &dest).await;

    // Exactly one transaction, with no PDUs and our heads for the room.
    let accepted = stub.accepted.lock().unwrap();
    assert_eq!(accepted.len(), 1, "one advertisement transaction");
    assert!(accepted[0].is_empty(), "an advertisement carries no PDUs");
    let fes = stub.fes.lock().unwrap();
    assert!(
        fes[0].get(room.as_str()).is_some(),
        "advertisement carried our forward extremities for the room: {:?}",
        fes[0]
    );
}

// Anti-entropy: a normal FE-carrying `/send` to a destination satisfies a
// standing advertisement obligation for the rooms it covers — the piggyback
// IS the advertisement, so no separate advertisement transaction is sent.
#[tokio::test]
async fn covering_send_clears_advertisement_obligation() {
    let stub = Arc::new(Stub::default());
    let dest = peer();
    // One pending PDU for dest, plus a standing advertisement obligation for
    // the same room.
    let (store, _tmp, room, _ids) = store_with_outbox(&dest, 1).await;
    enqueue_advertisement(&store, &room, &dest).await;

    drop(spawn(
        store.clone(),
        stub.clone(),
        Arc::new(GroupTags::new(false)),
        2,
        NO_JITTER,
        no_shutdown(),
        no_kick(),
        null_fetcher(),
        EventPolicy::trusted_network(),
        null_poke(),
    ));
    wait_drained(&store, &dest).await;
    wait_adv_drained(&store, &dest).await;

    // The PDU batch carried our heads and cleared the obligation, so there
    // is exactly one transaction (the batch), not a second advertisement.
    let accepted = stub.accepted.lock().unwrap();
    assert_eq!(
        accepted.len(),
        1,
        "only the PDU batch, no extra advertisement"
    );
    assert_eq!(
        accepted[0].len(),
        1,
        "the batch carried the one pending PDU"
    );
}

// Byte thrift, common case: a batch that already tells the peer our heads (the
// message IS our timeline head, and its `prev_state_events` ARE our state
// heads) carries no `forward_extremities` at all — the peer derives the
// identical head-sets by applying the PDU. The standing obligation is still
// discharged: the peer ends up holding those heads, which is stronger than
// being told their ids, so no second (empty-`pdus`) advertisement is sent.
#[tokio::test]
async fn omits_forward_extremities_the_batch_already_covers() {
    let stub = Arc::new(Stub::default());
    let dest = peer();
    let (store, _tmp, room, _ids) = store_with_outbox(&dest, 0).await;
    // Obligation first, so the event below lands on top of it and its head
    // stops being an extremity — otherwise the batch wouldn't cover our heads.
    enqueue_advertisement(&store, &room, &dest).await;
    let msg = message_on_heads(&store, &room, "on-our-head", 1_700_000_000_456).await;
    commit_with_heads(&store, &msg, std::slice::from_ref(&msg.event_id), &[&dest]).await;

    let ctx = test_ctx(store.clone(), stub.clone());
    let batch = store.pending_pdus(&dest, MAX_PDUS_PER_TXN).await.unwrap();
    let mut backoff = BACKOFF_BASE;
    let mut kick_rx = test_backoff();
    assert!(deliver_batch(&ctx, &dest, &batch, None, &mut backoff, &mut kick_rx).await);

    // Checked before the stub locks are taken, so no guard is held across it.
    assert!(
        store
            .pending_advertisements(&dest)
            .await
            .unwrap()
            .is_empty(),
        "a covering batch still discharges the obligation, filtered or not"
    );

    let accepted = stub.accepted.lock().unwrap();
    assert_eq!(accepted.len(), 1, "one transaction");
    assert_eq!(accepted[0].len(), 1, "carrying the one pending PDU");
    let fes = stub.fes.lock().unwrap();
    assert_eq!(
        fes[0],
        json!({}),
        "every head is covered by the batch, so nothing is advertised: {:?}",
        fes[0]
    );
}

// The flip side: a concurrent extremity the batch does NOT carry is exactly
// what the advertisement exists for, so it survives — while the covered heads
// beside it are stripped.
#[tokio::test]
async fn advertises_only_the_heads_the_batch_leaves_out() {
    let stub = Arc::new(Stub::default());
    let dest = peer();
    let (store, _tmp, room, _ids) = store_with_outbox(&dest, 0).await;
    // Two siblings built from the same snapshot — neither references the other,
    // so both are genuine concurrent extremities. Only `msg` is enqueued for
    // `dest`, so `fork` is a head this batch cannot tell `dest` about.
    let elsewhere: OwnedServerName = "other.test".parse().unwrap();
    let fork = message_on_heads(&store, &room, "concurrent-fork", 1_700_000_000_456).await;
    let msg = message_on_heads(&store, &room, "on-our-head", 1_700_000_000_789).await;
    let heads = [msg.event_id.clone(), fork.event_id.clone()];
    commit_with_heads(&store, &fork, &heads, &[&elsewhere]).await;
    commit_with_heads(&store, &msg, &heads, &[&dest]).await;

    let ctx = test_ctx(store.clone(), stub.clone());
    let batch = store.pending_pdus(&dest, MAX_PDUS_PER_TXN).await.unwrap();
    let mut backoff = BACKOFF_BASE;
    let mut kick_rx = test_backoff();
    assert!(deliver_batch(&ctx, &dest, &batch, None, &mut backoff, &mut kick_rx).await);

    assert_eq!(
        batch.iter().map(|e| e.event_id.clone()).collect::<Vec<_>>(),
        vec![msg.event_id.clone()],
        "the batch carries only our own event, not the fork"
    );
    let fes = stub.fes.lock().unwrap();
    assert_eq!(
        fes[0][room.as_str()]["timeline"],
        json!([fork.event_id.as_str()]),
        "the uncovered fork head is advertised, the batch's own head is not: {:?}",
        fes[0]
    );
    assert_eq!(
        fes[0][room.as_str()]["state"],
        json!([]),
        "state heads are all covered by the PDU's prev_state_events: {:?}",
        fes[0]
    );
}

// Anti-entropy 4xx handling, advertisement side: a 4xx on an advertisement is
// terminal — the obligation is dropped (a malformed empty-pdus envelope can't
// be fixed by retrying), not retried forever. Driven through `send_advertisement`
// directly so there's no pool-timing nondeterminism.
#[tokio::test]
async fn advertisement_4xx_drops_obligation() {
    let stub = Arc::new(Stub {
        fail_until: u64::MAX,
        fail_status: 400,
        ..Stub::default()
    });
    let dest = peer();
    let (store, _tmp, room, _ids) = store_with_outbox(&dest, 0).await;
    enqueue_advertisement(&store, &room, &dest).await;

    let ctx = test_ctx(store.clone(), stub.clone());
    let rooms = store.pending_advertisements(&dest).await.unwrap();
    let mut backoff = BACKOFF_BASE;
    let mut kick_rx = test_backoff();
    let proceeded = send_advertisement(&ctx, &dest, &rooms, &mut backoff, &mut kick_rx).await;

    assert!(proceeded, "a 4xx is terminal (returns true), not shutdown");
    assert!(
        stub.attempts.load(Ordering::SeqCst) >= 1,
        "the peer was contacted"
    );
    assert!(
        store
            .pending_advertisements(&dest)
            .await
            .unwrap()
            .is_empty(),
        "a 4xx drops the advertisement obligation rather than looping forever"
    );
}

// Anti-entropy 4xx handling, PDU-batch side: a
// 4xx on a batch drops the batch from the outbox but must NOT clear a standing
// advertisement obligation — our forward extremities never landed, so the duty
// still stands. Driven through `deliver_batch` directly.
#[tokio::test]
async fn batch_4xx_keeps_advertisement_obligation() {
    let stub = Arc::new(Stub {
        fail_until: u64::MAX,
        fail_status: 400,
        ..Stub::default()
    });
    let dest = peer();
    let (store, _tmp, room, _ids) = store_with_outbox(&dest, 1).await;
    enqueue_advertisement(&store, &room, &dest).await;

    let ctx = test_ctx(store.clone(), stub.clone());
    let batch = store.pending_pdus(&dest, MAX_PDUS_PER_TXN).await.unwrap();
    let mut backoff = BACKOFF_BASE;
    let mut kick_rx = test_backoff();
    let delivered = deliver_batch(&ctx, &dest, &batch, None, &mut backoff, &mut kick_rx).await;

    assert!(delivered, "a 4xx drops the batch (returns true)");
    assert!(
        store
            .pending_pdus(&dest, usize::MAX)
            .await
            .unwrap()
            .is_empty(),
        "the rejected batch is removed from the outbox"
    );
    assert_eq!(
        store.pending_advertisements(&dest).await.unwrap().len(),
        1,
        "a batch 4xx must leave the advertisement obligation intact (heads never landed)"
    );
}

/// The delivery marks a store holds, as `(room, destination, event_id)`
/// triples — enough to assert both "who was told what" and "how many rows".
async fn marks(store: &SqliteStore) -> Vec<(String, String, String)> {
    use neutrino_store::{DeliveryPos, DeliveryStore};
    store
        .deliveries_since(DeliveryPos(0))
        .await
        .unwrap()
        .into_iter()
        .map(|d| {
            (
                d.room_id.to_string(),
                d.destination.to_string(),
                d.event_id.to_string(),
            )
        })
        .collect()
}

/// A 2xx marks the batch's newest event per room as delivered to that peer
/// — one mark, not one per event, since the mark means "up to here".
#[tokio::test]
async fn delivery_records_the_batch_high_water_mark() {
    let stub = Arc::new(Stub::default());
    let dest = peer();
    let (store, _tmp, room, ids) = store_with_outbox(&dest, 3).await;

    let ctx = test_ctx(store.clone(), stub.clone());
    let batch = store.pending_pdus(&dest, MAX_PDUS_PER_TXN).await.unwrap();
    let mut backoff = BACKOFF_BASE;
    let mut kick_rx = test_backoff();
    assert!(deliver_batch(&ctx, &dest, &batch, None, &mut backoff, &mut kick_rx).await);

    assert_eq!(
        marks(&store).await,
        vec![(
            room.to_string(),
            dest.to_string(),
            ids[2].to_string() // the newest of the three, not all three
        )]
    );
}

/// A 4xx drops the batch without marking anything: the peer rejected the
/// envelope, so it holds none of it. Claiming delivery here would tick a
/// receipt for an event that never landed.
#[tokio::test]
async fn rejected_batch_records_no_delivery() {
    let stub = Arc::new(Stub {
        fail_until: u64::MAX,
        fail_status: 400,
        ..Stub::default()
    });
    let dest = peer();
    let (store, _tmp, _room, _ids) = store_with_outbox(&dest, 1).await;

    let ctx = test_ctx(store.clone(), stub.clone());
    let batch = store.pending_pdus(&dest, MAX_PDUS_PER_TXN).await.unwrap();
    let mut backoff = BACKOFF_BASE;
    let mut kick_rx = test_backoff();
    assert!(deliver_batch(&ctx, &dest, &batch, None, &mut backoff, &mut kick_rx).await);

    assert!(
        marks(&store).await.is_empty(),
        "a rejected transaction delivered nothing"
    );
}

/// An advertisement carries no PDUs, so a 2xx on one says nothing about any
/// event and must leave the marks alone.
#[tokio::test]
async fn advertisement_records_no_delivery() {
    let stub = Arc::new(Stub::default());
    let dest = peer();
    let (store, _tmp, room, _ids) = store_with_outbox(&dest, 0).await;
    enqueue_advertisement(&store, &room, &dest).await;

    let ctx = test_ctx(store.clone(), stub.clone());
    let rooms = store.pending_advertisements(&dest).await.unwrap();
    let mut backoff = BACKOFF_BASE;
    let mut kick_rx = test_backoff();
    assert!(send_advertisement(&ctx, &dest, &rooms, &mut backoff, &mut kick_rx).await);

    assert!(
        marks(&store).await.is_empty(),
        "an empty-pdus advertisement delivers no event"
    );
}

/// Two peers are marked independently, each at the event *it* was sent —
/// a peer must never inherit another peer's progress.
#[tokio::test]
async fn marks_are_per_destination() {
    let stub = Arc::new(Stub::default());
    let one = peer();
    let two: OwnedServerName = "other.test".parse().unwrap();
    // `one` is sent both messages; `two` only the second.
    let (store, _tmp, room, ids) = store_with_outbox(&one, 1).await;
    let second = message_on_heads(&store, &room, "second", 1_700_000_001_000).await;
    commit_with_heads(
        &store,
        &second,
        std::slice::from_ref(&second.event_id),
        &[&two],
    )
    .await;

    let ctx = test_ctx(store.clone(), stub.clone());
    let mut backoff = BACKOFF_BASE;
    let mut kick_rx = test_backoff();
    for dest in [&one, &two] {
        let batch = store.pending_pdus(dest, MAX_PDUS_PER_TXN).await.unwrap();
        assert!(deliver_batch(&ctx, dest, &batch, None, &mut backoff, &mut kick_rx).await);
    }

    let mut got = marks(&store).await;
    got.sort();
    let mut want = vec![
        (room.to_string(), one.to_string(), ids[0].to_string()),
        (
            room.to_string(),
            two.to_string(),
            second.event_id.to_string(),
        ),
    ];
    want.sort();
    assert_eq!(got, want);
}

#[test]
fn next_backoff_doubles_then_caps() {
    let mut b = BACKOFF_BASE;
    let mut seq = vec![b];
    for _ in 0..20 {
        b = next_backoff(b);
        seq.push(b);
    }
    // Doubling: 1, 2, 4, 8, … seconds.
    assert_eq!(seq[0], Duration::from_secs(1));
    assert_eq!(seq[1], Duration::from_secs(2));
    assert_eq!(seq[2], Duration::from_secs(4));
    assert_eq!(seq[3], Duration::from_secs(8));
    // Eventually pinned at the cap and never exceeding it.
    assert_eq!(*seq.last().unwrap(), BACKOFF_CAP);
    assert!(seq.iter().all(|d| *d <= BACKOFF_CAP));
}

#[test]
fn jitter_stays_within_ceiling() {
    let ceiling = Duration::from_secs(8);
    for _ in 0..1000 {
        assert!(jitter(ceiling) <= ceiling);
    }
    assert_eq!(jitter(Duration::ZERO), Duration::ZERO);
}

/// A `KickBackoff` (network restored) interrupts an in-progress backoff
/// sleep: `sleep_backoff` returns `true` immediately and leaves the ceiling
/// untouched, so the caller resets to base and retries now instead of
/// waiting out a long (up to [`BACKOFF_CAP`]) backoff. A pulse sent before we
/// poll is observed by the `biased` select's first arm, so this is
/// deterministic without any real sleep.
#[tokio::test]
async fn kick_interrupts_backoff_and_preserves_ceiling() {
    let (tx, mut rx) = watch::channel(());
    rx.borrow_and_update(); // baseline; only a later pulse counts as a kick
    let mut backoff = BACKOFF_CAP; // a long ceiling we must NOT wait out
    tx.send_modify(|_| {}); // network restored: kick pending before poll
    let kicked = sleep_backoff(&mut backoff, &mut rx).await;
    assert!(kicked, "a pending kick must interrupt the backoff sleep");
    assert_eq!(
        backoff, BACKOFF_CAP,
        "a kick must not advance the backoff ceiling"
    );
}

/// With no kick, `sleep_backoff` waits out the jittered interval and advances
/// the ceiling toward the cap — the pre-existing behaviour. `_tx` is kept
/// alive so `changed()` stays pending (a dropped sender would resolve `Err`).
#[tokio::test]
async fn backoff_sleep_without_kick_advances_ceiling() {
    let (_tx, mut rx) = watch::channel(());
    rx.borrow_and_update();
    let mut backoff = Duration::from_millis(10);
    let kicked = sleep_backoff(&mut backoff, &mut rx).await;
    assert!(!kicked, "no kick: must report a normal timed backoff");
    assert_eq!(
        backoff,
        Duration::from_millis(20),
        "a timed backoff must double the ceiling"
    );
}

/// Cancelling the shutdown token makes the supervisor break out of its loop,
/// abort its per-destination children, and RETURN — even with a live store and
/// a forever-retrying dead-peer child task.
#[tokio::test(start_paused = true)]
async fn supervisor_returns_on_shutdown() {
    let dead: OwnedServerName = "dead.test".parse().unwrap();
    let stub = Arc::new(Stub::default());
    stub.dead.lock().unwrap().insert(dead.clone());
    let (store, _tmp, _room, _ids) = store_with_outbox(&dead, 1).await;
    let shutdown = CancellationToken::new();

    let supervisor = spawn(
        store.clone(),
        stub.clone(),
        Arc::new(GroupTags::new(false)),
        2,
        NO_JITTER,
        shutdown.clone(),
        no_kick(),
        null_fetcher(),
        EventPolicy::trusted_network(),
        null_poke(),
    );

    // Let the supervisor enumerate the dead peer and spawn its (forever-retrying)
    // child before we signal shutdown, so we exercise the drain+abort path.
    until_idle().await;

    shutdown.cancel();

    tokio::time::timeout(Duration::from_secs(5), supervisor)
        .await
        .expect("supervisor must return promptly after shutdown, not hang")
        .expect("supervisor task must not panic");
}

/// A permanent 5xx must keep the batch in the outbox — never lost —
/// and reuse the SAME txn_id on every retry, so the receiver dedups.
#[tokio::test]
async fn permanent_5xx_keeps_batch_and_reuses_txn_id() {
    let stub = Arc::new(Stub {
        fail_until: u64::MAX,
        fail_status: 500,
        ..Stub::default()
    });
    let dest = peer();
    let (store, _tmp, _room, _ids) = store_with_outbox(&dest, 1).await;

    drop(spawn(
        store.clone(),
        stub.clone(),
        Arc::new(GroupTags::new(false)),
        2,
        NO_JITTER,
        no_shutdown(),
        no_kick(),
        null_fetcher(),
        EventPolicy::trusted_network(),
        null_poke(),
    ));

    // Wait for at least two attempts — proves it retried after the first 5xx.
    for _ in 0..500 {
        if stub.attempts.load(Ordering::SeqCst) >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let attempts = stub.attempts.load(Ordering::SeqCst);
    assert!(attempts >= 2, "expected retries, got {attempts}");

    // A 5xx never removes the batch, and nothing was accepted.
    assert!(
        !store
            .pending_pdus(&dest, usize::MAX)
            .await
            .unwrap()
            .is_empty(),
        "a 5xx must leave the batch pending"
    );
    assert!(stub.accepted.lock().unwrap().is_empty());

    // Every retry carried one and the same txn_id.
    let txns = stub.txns.lock().unwrap();
    assert!(txns.len() >= 2);
    assert!(
        txns.iter().all(|t| t == &txns[0]),
        "txn_id must be reused across retries: {txns:?}"
    );
}

/// One send a [`Recorder`] received.
#[derive(Clone, Debug, PartialEq)]
struct Call {
    txn: String,
    /// `Some(size)` for a `send_group_transaction`.
    group: Option<usize>,
    bodies: Vec<String>,
}

/// Records every send in order. A grouped send fails with `group_status`
/// when set; every other send succeeds.
#[derive(Default)]
struct Recorder {
    calls: Mutex<Vec<Call>>,
    group_status: Option<u16>,
}

impl Recorder {
    fn record(&self, txn_id: &str, group: Option<usize>, pdus: &[Box<RawJsonValue>]) {
        let bodies = pdus
            .iter()
            .map(|p| body_of(&serde_json::from_str(p.get()).unwrap()))
            .collect();
        self.calls.lock().unwrap().push(Call {
            txn: txn_id.to_owned(),
            group,
            bodies,
        });
    }

    fn calls(&self) -> Vec<Call> {
        self.calls.lock().unwrap().clone()
    }
}

#[async_trait::async_trait]
impl FederationTransport for Recorder {
    async fn send_transaction(
        &self,
        _dest: &ServerName,
        txn_id: &str,
        pdus: &[Box<RawJsonValue>],
        _forward_extremities: &BTreeMap<OwnedRoomId, ForwardExtremities>,
    ) -> Result<BTreeMap<OwnedRoomId, ForwardExtremities>, TransportError> {
        self.record(txn_id, None, pdus);
        Ok(BTreeMap::new())
    }

    async fn send_group_transaction(
        &self,
        _dest: &ServerName,
        txn_id: &str,
        pdus: &[Box<RawJsonValue>],
        _forward_extremities: &BTreeMap<OwnedRoomId, ForwardExtremities>,
        group_size: usize,
    ) -> Result<BTreeMap<OwnedRoomId, ForwardExtremities>, TransportError> {
        self.record(txn_id, Some(group_size), pdus);
        match self.group_status {
            Some(code) => Err(TransportError::Status(code)),
            None => Ok(BTreeMap::new()),
        }
    }
}

/// A second member for the groups these tests tag.
fn other() -> OwnedServerName {
    "other.test".parse().unwrap()
}

/// Tag `event` for a group of `peer()` and `other()`.
fn tag_pair(tags: &GroupTags, event: &EventId) {
    tags.tag(event, [peer(), other()].into_iter().collect());
}

/// Run the pool over `store` until `peer()` has drained.
async fn drain_through_pool(
    store: &Arc<SqliteStore>,
    transport: Arc<dyn FederationTransport>,
    tags: Arc<GroupTags>,
) {
    drop(spawn(
        store.clone(),
        transport,
        tags,
        2,
        NO_JITTER,
        no_shutdown(),
        no_kick(),
        null_fetcher(),
        EventPolicy::trusted_network(),
        null_poke(),
    ));
    wait_drained(store, &peer()).await;
}

#[tokio::test]
async fn a_tagged_row_is_sent_as_its_group() {
    let recorder = Arc::new(Recorder::default());
    let (store, _tmp, _room, ids) = store_with_outbox(&peer(), 1).await;
    let tags = Arc::new(GroupTags::new(true));
    tag_pair(&tags, &ids[0]);

    drain_through_pool(&store, recorder.clone(), tags.clone()).await;

    // The other member's share names the same transaction.
    let group = tags.take(&ids[0], &other()).expect("other is still tagged");
    assert_eq!(group.size, 2);
    assert_eq!(
        recorder.calls(),
        vec![Call {
            txn: group.txn_id,
            group: Some(2),
            bodies: vec!["msg 0".to_owned()],
        }]
    );
    assert!(!tags.tagged_for(&ids[0], &peer()), "peer took its send");
}

#[tokio::test]
async fn a_failed_group_send_retries_ungrouped_under_its_txn_id() {
    let recorder = Arc::new(Recorder {
        group_status: Some(500),
        ..Recorder::default()
    });
    let dest = peer();
    let (store, _tmp, _room, _ids) = store_with_outbox(&dest, 1).await;

    let ctx = test_ctx(store.clone(), recorder.clone());
    let batch = store.pending_pdus(&dest, MAX_PDUS_PER_TXN).await.unwrap();
    let group = GroupSend {
        txn_id: "group-txn".to_owned(),
        size: 3,
    };
    let mut backoff = Duration::ZERO;
    let mut kick_rx = test_backoff();
    let delivery = deliver_batch(&ctx, &dest, &batch, Some(group), &mut backoff, &mut kick_rx);
    assert!(
        tokio::time::timeout(Duration::from_secs(5), delivery)
            .await
            .expect("the retry is ungrouped, so it succeeds")
    );

    let attempt = |group| Call {
        txn: "group-txn".to_owned(),
        group,
        bodies: vec!["msg 0".to_owned()],
    };
    assert_eq!(recorder.calls(), vec![attempt(Some(3)), attempt(None)]);
    assert!(
        store
            .pending_pdus(&dest, usize::MAX)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn a_group_send_takes_no_send_permit() {
    let recorder = Arc::new(Recorder::default());
    let dest = peer();
    let (store, _tmp, _room, _ids) = store_with_outbox(&dest, 1).await;

    let ctx = test_ctx(store.clone(), recorder.clone());
    let _permit = ctx.send_slots.clone().try_acquire_owned().unwrap();
    let batch = store.pending_pdus(&dest, MAX_PDUS_PER_TXN).await.unwrap();
    let group = GroupSend {
        txn_id: "group-txn".to_owned(),
        size: 2,
    };
    let mut backoff = BACKOFF_BASE;
    let mut kick_rx = test_backoff();
    let grouped = deliver_batch(&ctx, &dest, &batch, Some(group), &mut backoff, &mut kick_rx);
    assert!(
        tokio::time::timeout(Duration::from_secs(5), grouped)
            .await
            .expect("a grouped send proceeds without the permit")
    );

    let ungrouped = deliver_batch(&ctx, &dest, &batch, None, &mut backoff, &mut kick_rx);
    assert!(
        tokio::time::timeout(Duration::from_millis(100), ungrouped)
            .await
            .is_err(),
        "an ungrouped send waits for the permit"
    );
    assert_eq!(recorder.calls().len(), 1);
}

#[tokio::test]
async fn rows_before_a_tagged_row_go_first_ungrouped() {
    let recorder = Arc::new(Recorder::default());
    let (store, _tmp, _room, ids) = store_with_outbox(&peer(), 2).await;
    let tags = Arc::new(GroupTags::new(true));
    tag_pair(&tags, &ids[1]);

    drain_through_pool(&store, recorder.clone(), tags.clone()).await;

    let group = tags.take(&ids[1], &other()).expect("other is still tagged");
    let calls = recorder.calls();
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert_eq!(
        calls[0],
        Call {
            txn: calls[0].txn.clone(),
            group: None,
            bodies: vec!["msg 0".to_owned()],
        }
    );
    assert_ne!(calls[0].txn, group.txn_id);
    assert_eq!(
        calls[1],
        Call {
            txn: group.txn_id,
            group: Some(2),
            bodies: vec!["msg 1".to_owned()],
        }
    );
}
