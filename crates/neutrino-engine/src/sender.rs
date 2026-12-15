//! Outbound federation delivery: the per-destination sender pool.
//!
//! Drains the durable `outbox` (populated atomically with each accepted event
//! — see `EventStore::persist_resolved_event`) and PUTs transactions to peers
//! via the [`FederationTransport`] port.
//! This is where the "events MUST eventually be sent / never lost / retry on
//! restart" guarantee lives.
//!
//! ## Shape
//!
//! - **One task per destination.** It drains that destination's pending PDUs in
//!   causal (insertion) order, chunking to [`MAX_PDUS_PER_TXN`] per transaction,
//!   and removes a batch from the outbox only after the peer returns 2xx. When
//!   the destination drains empty it blocks on a [`watch::Receiver<StreamPos>`]
//!   clone (advanced by every persist) and re-drains on the next wake-up.
//! - **A supervisor task** owns the discovery side: on startup and on every
//!   watch advance it enumerates [`neutrino_store::FederationOutbox::pending_destinations`] and
//!   spawns a task for any destination not already running. Idle destination
//!   tasks stay alive (bounded by the size of the mesh) rather than being
//!   reaped and respawned.
//!
//! ## Flood control on startup
//!
//! On a restart with a large backlog, every destination would otherwise fire at
//! once. Two bounds prevent that thundering herd:
//!
//! - **Startup jitter.** Destinations present in the *first* enumeration round
//!   wait a random `[0, config.startup_jitter]` before their first drain. Spreads
//!   the restart burst. Destinations discovered *later* (a live send to a new
//!   peer) drain immediately — no added latency on the common path.
//! - **A global send semaphore.** At most `NEUTRINO_OUTBOUND_CONCURRENCY` (default
//!   `DEFAULT_OUTBOUND_CONCURRENCY`, min 1) transactions are in flight across
//!   all destinations at once. A backing-off destination holds no permit, so it
//!   never starves a healthy one. A grouped first attempt takes none either:
//!   the group's requests must reach the transport together.
//!
//! ## Failure handling
//!
//! - **4xx** from a peer = the transaction was malformed/rejected at the
//!   envelope level (the inbound handler only 4xxs the whole transaction, never
//!   an individual PDU). Retrying won't help, so the batch is dropped from the
//!   outbox and we move on.
//! - **5xx / transport / unreachable** = transient. Retry the same batch after
//!   an exponential backoff (full jitter, doubling `BACKOFF_BASE` → capped at
//!   `BACKOFF_CAP`); never remove until a 2xx. Backoff state is in-memory
//!   only, so a restart re-enumerates and retries within the startup jitter
//!   window — restarting the app is a way to "kick" a stuck destination.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Duration;

use neutrino_store::{StorageBackend, StreamPos};
#[cfg(test)]
use neutrino_store_sqlite::SqliteStore;
use ruma::{EventId, OwnedEventId, OwnedRoomId, OwnedServerName, RoomId, ServerName};
use serde_json::value::RawValue as RawJsonValue;
use tokio::sync::{Semaphore, mpsc, watch};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use neutrino_event::{EventPolicy, now_ms};

use crate::group::{GroupSend, GroupTags};
use crate::ports::{FederationTransport, ForwardExtremities, MissingEventsFetcher, TransportError};
use crate::reconcile;
use crate::util::{BACKOFF_BASE, MAX_PDUS_PER_TXN, MAX_TXN_PDU_BYTES, jitter, next_backoff};

/// Shared, cheaply-cloneable handles every sender task needs. Bundled so the
/// per-destination signatures stay readable as the pool grows (mirrors
/// `worker::WorkerCtx`).
struct SenderCtx<S> {
    store: Arc<S>,
    transport: Arc<dyn FederationTransport>,
    tags: Arc<GroupTags>,
    send_slots: Arc<Semaphore>,
    /// Anti-entropy: peer fetcher for reconciling against the forward extremities
    /// a peer advertises on a transaction *response*. Shared with the inbound
    /// worker/handler (see `AppState`).
    fetcher: Arc<dyn MissingEventsFetcher>,
    /// Deployment-wide event policy: the security posture composed from the
    /// medium's declared link trust, and the room versions this build speaks
    /// (each room's own version is read from the store, per room).
    policy: EventPolicy,
    /// Poke the inbound worker after reconciliation stages fetched events.
    worker_poke: mpsc::Sender<OwnedRoomId>,
}

// Hand-written so the bound is `S` (not `S: Clone`) — every field is an `Arc`/
// channel that clones regardless of `S`. `#[derive(Clone)]` would spuriously
// demand `S: Clone`.
impl<S> Clone for SenderCtx<S> {
    fn clone(&self) -> Self {
        Self {
            store: self.store.clone(),
            transport: self.transport.clone(),
            tags: self.tags.clone(),
            send_slots: self.send_slots.clone(),
            fetcher: self.fetcher.clone(),
            policy: self.policy.clone(),
            worker_poke: self.worker_poke.clone(),
        }
    }
}

/// Spawn the outbound sender pool. Returns the supervisor's `JoinHandle` so
/// the caller can await it after the shutdown token fires.
///
/// Subscribes to the persist watch *before* the first enumeration so a
/// destination added concurrently with startup can't be missed (the watch will
/// have advanced, waking the supervisor's first `changed()`). Tests pass a zero
/// `startup_jitter_max` to run the full supervisor → task path without the wait.
#[allow(clippy::too_many_arguments)]
pub fn spawn<S: StorageBackend + 'static>(
    store: Arc<S>,
    transport: Arc<dyn FederationTransport>,
    tags: Arc<GroupTags>,
    concurrency: usize,
    startup_jitter_max: Duration,
    shutdown: CancellationToken,
    kick_rx: watch::Receiver<()>,
    fetcher: Arc<dyn MissingEventsFetcher>,
    policy: EventPolicy,
    worker_poke: mpsc::Sender<OwnedRoomId>,
) -> JoinHandle<()> {
    let watch_rx = store.subscribe();
    // `Semaphore::new(0)` would block every send forever; clamp here so the
    // "≥ 1" invariant holds regardless of how `Config` was constructed (the
    // `from_env` path already clamps, but the field is `pub`).
    let send_slots = Arc::new(Semaphore::new(concurrency.max(1)));
    let ctx = SenderCtx {
        store,
        transport,
        tags,
        send_slots,
        fetcher,
        policy,
        worker_poke,
    };
    tokio::spawn(supervise(
        ctx,
        watch_rx,
        startup_jitter_max,
        shutdown,
        kick_rx,
    ))
}

/// Discovery loop: ensure every destination with pending PDUs has a running
/// sender task. Runs until the shutdown token is cancelled or the store's watch
/// sender is dropped. On exit, aborts all per-destination child tasks.
async fn supervise<S: StorageBackend + 'static>(
    ctx: SenderCtx<S>,
    mut watch_rx: watch::Receiver<StreamPos>,
    startup_jitter_max: Duration,
    shutdown: CancellationToken,
    kick_rx: watch::Receiver<()>,
) {
    let mut running: HashMap<OwnedServerName, JoinHandle<()>> = HashMap::new();
    let mut first_round = true;
    loop {
        // Union the outbox destinations with destinations owed only an
        // anti-entropy advertisement, so a quiescent peer with no pending PDUs
        // but a standing advertisement obligation still gets a sender task.
        match destinations_needing_a_task(&ctx).await {
            Ok(dests) => {
                for dest in dests {
                    running.entry(dest.clone()).or_insert_with(|| {
                        // Only the startup backlog gets jittered; a destination
                        // discovered mid-run is a single live send, not a flood.
                        let initial_delay = if first_round {
                            jitter(startup_jitter_max)
                        } else {
                            Duration::ZERO
                        };
                        debug!(%dest, ?initial_delay, "spawning outbound sender task");
                        tokio::spawn(run_destination(
                            ctx.clone(),
                            dest,
                            watch_rx.clone(),
                            kick_rx.clone(),
                            initial_delay,
                        ))
                    });
                }
            }
            Err(e) => error!(error = %e, "enumerating outbound destinations"),
        }
        first_round = false;
        // Wait for the next persist (which may have added a new destination) or
        // for the shutdown signal. `Err` on `changed()` means the watch sender
        // was dropped — the store is gone, so the pool shuts down with it.
        tokio::select! {
            biased;
            _ = shutdown.cancelled() => break,                      // shutdown requested
            res = watch_rx.changed() => if res.is_err() { break },  // store gone
        }
    }
    info!(
        "outbound supervisor stopping; aborting {} child task(s)",
        running.len()
    );
    for (_, handle) in running.drain() {
        handle.abort();
    }
}

/// Every destination that needs a running sender task: the union of those with
/// pending outbox PDUs and those owed an anti-entropy advertisement. A peer in
/// only the second set has fallen quiet with a standing obligation — the task
/// it gets here drains that obligation (an empty-`pdus` advertisement) and then
/// idles like any other.
async fn destinations_needing_a_task<S: StorageBackend + 'static>(
    ctx: &SenderCtx<S>,
) -> Result<BTreeSet<OwnedServerName>, neutrino_store::StorageError> {
    let mut dests: BTreeSet<OwnedServerName> = ctx
        .store
        .pending_destinations()
        .await?
        .into_iter()
        .collect();
    dests.extend(ctx.store.advertisement_destinations().await?);
    Ok(dests)
}

/// Drain a single destination forever: deliver pending PDUs, then block until
/// the next persist wakes us. Owns its own backoff state.
async fn run_destination<S: StorageBackend + 'static>(
    ctx: SenderCtx<S>,
    dest: OwnedServerName,
    mut watch_rx: watch::Receiver<StreamPos>,
    mut kick_rx: watch::Receiver<()>,
    initial_delay: Duration,
) {
    // Baseline the kick signal: only a `KickBackoff` sent *after* this task
    // starts should shortcut a backoff. (A just-spawned destination is at base
    // and about to drain anyway, so a kick racing spawn is harmless to miss.)
    kick_rx.borrow_and_update();

    if !initial_delay.is_zero() {
        tokio::time::sleep(initial_delay).await;
    }

    let mut backoff = BACKOFF_BASE;
    loop {
        // One transaction's worth, in causal order. `pending_pdus` caps the
        // load at `MAX_PDUS_PER_TXN`, so a huge backlog never lands in memory
        // at once — we drain it a batch at a time across loop iterations.
        let batch = match ctx.store.pending_pdus(&dest, MAX_PDUS_PER_TXN).await {
            Ok(b) => b,
            Err(e) => {
                // A storage read fault is transient; back off and retry.
                error!(%dest, error = %e, "reading pending PDUs");
                if sleep_backoff(&mut backoff, &mut kick_rx).await {
                    backoff = BACKOFF_BASE;
                }
                continue;
            }
        };

        if !batch.is_empty() {
            // A row tagged for this destination goes alone, as its group's send;
            // the rows before it go first, ungrouped.
            let (rows, group) = match ctx.tags.take(&batch[0].event_id, &dest) {
                Some(group) => (&batch[..1], Some(group)),
                None => {
                    let cut = batch
                        .iter()
                        .position(|e| ctx.tags.tagged_for(&e.event_id, &dest))
                        .unwrap_or(batch.len());
                    (&batch[..pdus_within_bytes(&batch[..cut])], None)
                }
            };
            if deliver_batch(&ctx, &dest, rows, group, &mut backoff, &mut kick_rx).await {
                backoff = BACKOFF_BASE;
                continue;
            }
            // Shutdown (semaphore closed). Stop the task.
            return;
        }

        // No PDUs pending. Drain any anti-entropy advertisement obligations
        // before idling — a quiescent peer owed an advertisement reaches us
        // only here (a normal `/send` would have cleared it already). Read
        // faults are transient: back off and retry, same as the PDU read.
        let adv_rooms = match ctx.store.pending_advertisements(&dest).await {
            Ok(r) => r,
            Err(e) => {
                error!(%dest, error = %e, "reading pending advertisements");
                if sleep_backoff(&mut backoff, &mut kick_rx).await {
                    backoff = BACKOFF_BASE;
                }
                continue;
            }
        };
        if !adv_rooms.is_empty() {
            if send_advertisement(&ctx, &dest, &adv_rooms, &mut backoff, &mut kick_rx).await {
                backoff = BACKOFF_BASE;
                continue;
            }
            return;
        }

        // Fully drained (no PDUs, no advertisements): reset backoff and idle
        // until the next persist wakes us.
        backoff = BACKOFF_BASE;
        if watch_rx.changed().await.is_err() {
            return;
        }
    }
}

/// The terminal result of attempting one transaction, after transient (5xx /
/// transport) failures have been retried in place under one reused `txn_id`.
enum SendOutcome {
    /// Peer returned 2xx; carries the forward extremities it advertised back.
    Delivered(BTreeMap<OwnedRoomId, ForwardExtremities>),
    /// Peer returned 4xx — the transaction envelope was rejected; retrying it
    /// can't help, so the caller drops the work that produced it.
    Rejected,
    /// The global send semaphore was closed (shutdown); the caller must stop.
    Shutdown,
}

/// Send one transaction (`pdus` + advertised `our_fes`) to `dest` under a fixed
/// `txn_id`, retrying transient failures in place with backoff until the peer
/// returns a terminal status. The shared core of [`deliver_batch`] and
/// [`send_advertisement`] — an advertisement is just this with an empty `pdus`
/// array. The caller owns `txn_id` (so a post-success durable-write fault can
/// re-call this under the *same* id, which the peer dedups on `(origin, txnId)`)
/// and decides what `Delivered` / `Rejected` mean for its durable state.
///
/// With `group_size`, the first attempt is one of a group's copies; every retry
/// is an ordinary send.
#[allow(clippy::too_many_arguments)]
async fn send_transaction_with_retry<S: StorageBackend + 'static>(
    ctx: &SenderCtx<S>,
    dest: &ServerName,
    txn_id: &str,
    pdus: &[Box<RawJsonValue>],
    our_fes: &BTreeMap<OwnedRoomId, ForwardExtremities>,
    mut group_size: Option<usize>,
    backoff: &mut Duration,
    kick_rx: &mut watch::Receiver<()>,
) -> SendOutcome {
    let mut attempt = 0u32;
    loop {
        // One INFO line per attempt under the `neutrino_http` target (same as the
        // inbound request log). Retries reuse `txn_id`, so a peer being retried
        // (e.g. while partitioned) shows as repeating lines with a climbing
        // `attempt`; `pdus = 0` marks an anti-entropy advertisement. The `/send`
        // path is spelled out so it surfaces when filtering on `_matrix/federation/`.
        attempt += 1;
        let group = group_size.take();
        info!(
            target: "neutrino_http",
            %dest,
            txn = %txn_id,
            pdus = pdus.len(),
            rooms = our_fes.len(),
            attempt,
            group,
            "outbound PUT /_matrix/federation/v1/send",
        );
        let send_result = match group {
            // No permit: the semaphore would hold back the group's other copies.
            Some(size) => {
                ctx.transport
                    .send_group_transaction(dest, txn_id, pdus, our_fes, size)
                    .await
            }
            // Hold a global permit only around the network call — released before
            // any backoff sleep, so a slow peer can't pin a concurrency slot.
            None => match ctx.send_slots.acquire().await {
                Ok(_permit) => {
                    ctx.transport
                        .send_transaction(dest, txn_id, pdus, our_fes)
                        .await
                }
                // The semaphore is never closed in normal operation; an error here
                // means shutdown.
                Err(_) => return SendOutcome::Shutdown,
            },
        };

        match send_result {
            Ok(peer_fes) => return SendOutcome::Delivered(peer_fes),
            // 4xx: the peer rejected the envelope. Retrying is futile.
            Err(TransportError::Status(code)) if (400..500).contains(&code) => {
                warn!(%dest, code, pdus = pdus.len(), "peer rejected transaction (4xx)");
                return SendOutcome::Rejected;
            }
            // 5xx / transport / URL: transient. Back off and retry under the same
            // txn_id.
            Err(e) => {
                warn!(%dest, error = %e, backoff = ?backoff, "transaction delivery failed; will retry");
                if sleep_backoff(backoff, kick_rx).await {
                    *backoff = BACKOFF_BASE;
                }
            }
        }
    }
}

/// How many of `batch`'s leading PDUs fit in [`MAX_TXN_PDU_BYTES`]; at least
/// one, so an oversized PDU still goes.
fn pdus_within_bytes(batch: &[neutrino_event::Event]) -> usize {
    let mut total = 0;
    batch
        .iter()
        .position(|e| {
            total += e.raw.get().len();
            total > MAX_TXN_PDU_BYTES
        })
        .map_or(batch.len(), |over| over.max(1))
}

/// The event ids a transaction carrying `batch` tells its peer about by itself:
/// each event in it, plus the `prev_state_events` those events force the peer to
/// gap-fill in order to auth them. Fed to [`reconcile::strip_known`] so heads the
/// peer will hold anyway are left off the wire; see that function for why
/// `prev_events` is excluded.
fn covered_by(batch: &[neutrino_event::Event]) -> BTreeSet<OwnedEventId> {
    batch
        .iter()
        .flat_map(|e| {
            std::iter::once(e.event_id.clone()).chain(e.prev_state_events.iter().cloned())
        })
        .collect()
}

/// Deliver one outbox batch to `dest`: a transaction carrying the batch's PDUs
/// and our forward extremities. On a 2xx the batch is removed from the outbox
/// and — because the transaction carried our heads — any standing advertisement
/// obligation for the rooms it covered is cleared (the piggyback IS the
/// advertisement). A 4xx drops the batch but leaves the obligation (our heads
/// never landed, so the duty stands). A post-2xx `remove_pdus` fault re-sends
/// under the same txn id (the peer dedups). Returns `false` only on shutdown.
///
/// With `group`, the batch is sent under the group's `txn_id`, and only its
/// first attempt is grouped.
async fn deliver_batch<S: StorageBackend + 'static>(
    ctx: &SenderCtx<S>,
    dest: &ServerName,
    batch: &[neutrino_event::Event],
    group: Option<GroupSend>,
    backoff: &mut Duration,
    kick_rx: &mut watch::Receiver<()>,
) -> bool {
    let pdus: Vec<Box<RawJsonValue>> = batch.iter().map(|e| e.raw.clone()).collect();
    let ids: Vec<&EventId> = batch.iter().map(|e| &*e.event_id).collect();

    // Our forward extremities for every room in the batch, so the peer can
    // reconcile against us. Computed once (reused across retries — it's a hint).
    let mut our_fes: BTreeMap<OwnedRoomId, ForwardExtremities> = BTreeMap::new();
    let rooms: BTreeSet<OwnedRoomId> = batch.iter().map(|e| e.room_id.clone()).collect();
    for room in &rooms {
        let fes = reconcile::local_extremities(&*ctx.store, room).await;
        if !fes.is_empty() {
            our_fes.insert(room.clone(), fes);
        }
    }
    // What actually goes on the wire is only the part this transaction doesn't
    // already tell the peer — commonly nothing at all (a message sits on our own
    // head, so the peer derives the identical head-sets by applying the PDUs), in
    // which case the field is omitted outright. `our_fes` stays whole below: it is
    // the obligation ledger, not the advertisement. The two are different facts —
    // the peer ends up *holding* a stripped head, which discharges the duty to
    // advertise it more strongly than telling it the id would.
    let advert = reconcile::strip_known(&our_fes, &covered_by(batch));

    let (txn_id, mut group_size) = match group {
        Some(GroupSend { txn_id, size }) => (txn_id, Some(size)),
        None => (ctx.tags.next_txn_id(), None),
    };
    loop {
        match send_transaction_with_retry(
            ctx,
            dest,
            &txn_id,
            &pdus,
            &advert,
            group_size.take(),
            backoff,
            kick_rx,
        )
        .await
        {
            SendOutcome::Shutdown => return false,
            // 4xx: drop the batch (retrying won't help), but DO NOT clear the
            // advertisement obligation — our heads never landed, so it stands. A
            // removal fault re-sends (and re-4xxs) under the same txn id.
            SendOutcome::Rejected => match ctx.store.remove_pdus(dest, &ids).await {
                Ok(()) => return true,
                Err(e) => {
                    error!(%dest, error = %e, "removing rejected PDUs from outbox");
                    if sleep_backoff(backoff, kick_rx).await {
                        *backoff = BACKOFF_BASE;
                    }
                }
            },
            SendOutcome::Delivered(peer_fes) => {
                // Before the outbox rows go: once they're gone this batch is
                // unrecoverable, so a mark written after a crashed removal
                // would be a mark we could never derive again. Recording first
                // can only ever duplicate (the re-send re-marks the same event,
                // which the store's max-guard absorbs).
                record_deliveries(ctx, dest, batch).await;
                match ctx.store.remove_pdus(dest, &ids).await {
                    Ok(()) => {
                        // The transaction carried `our_fes`, so this 2xx satisfied any
                        // standing advertisement obligation for the rooms it covered.
                        if !our_fes.is_empty() {
                            let room_refs: Vec<&RoomId> =
                                our_fes.keys().map(AsRef::as_ref).collect();
                            if let Err(e) = ctx.store.remove_advertisements(dest, &room_refs).await
                            {
                                warn!(%dest, error = %e, "clearing satisfied advertisement obligations");
                            }
                        }
                        // Reconcile against the heads the peer advertised back. Spawned
                        // so a peer round-trip doesn't stall this destination's drain.
                        spawn_reconcile(ctx, dest, peer_fes);
                        return true;
                    }
                    Err(e) => {
                        // Rows survive a removal fault; back off and re-send under the
                        // same txn id (the peer dedups) rather than hot-looping.
                        error!(%dest, error = %e, "removing delivered PDUs from outbox");
                        if sleep_backoff(backoff, kick_rx).await {
                            *backoff = BACKOFF_BASE;
                        }
                    }
                }
            }
        }
    }
}

/// Mark, per room in the delivered batch, the newest event `dest` has now
/// acknowledged holding — the raw material sync turns into delivery receipts.
///
/// One mark per room rather than per event: the mark means "everything up to
/// here", exactly as a read receipt does, and the batch is drained in causal
/// order so the last event of a room in the batch is its newest. `dest`
/// acknowledged the *transaction*, so every event in it is covered.
///
/// Best-effort by design, in both directions:
/// - A write fault is logged and swallowed. Federation delivery must never
///   stall on a receipt, and the mark is self-repairing — the next delivery to
///   this destination re-marks the room from wherever it got to.
/// - The peer 2xx'd a *durably staged* transaction, not an applied one, so a
///   marked event can still be dropped later at auth. This is delivery, not
///   acceptance; see `DeliveryStore`.
async fn record_deliveries<S: StorageBackend + 'static>(
    ctx: &SenderCtx<S>,
    dest: &ServerName,
    batch: &[neutrino_event::Event],
) {
    let mut newest: BTreeMap<&RoomId, &EventId> = BTreeMap::new();
    for event in batch {
        newest.insert(&event.room_id, &event.event_id);
    }
    let ts = now_ms();
    for (room, event_id) in newest {
        if let Err(e) = ctx.store.record_delivery(dest, room, event_id, ts).await {
            warn!(%dest, %room, error = %e, "recording federation delivery mark");
        }
    }
}

/// Deliver one anti-entropy advertisement to `dest`: an empty-`pdus` transaction
/// carrying our current forward extremities for the rooms `dest` is owed (MSC
/// anti-entropy-extension). On a 2xx the obligation rows are cleared and the
/// peer's response heads are reconciled (symmetric exchange); a 4xx drops the
/// obligation for what we tried (a malformed empty-`pdus` envelope retrying can't
/// fix); a transient error retries, leaving the durable rows so a restart
/// re-sends. Returns `false` only on shutdown.
///
/// Only the rooms we actually advertise are cleared on success. Rooms whose
/// current extremities read back empty (unknown / no heads — not expected for a
/// room we just applied a join to) carry nothing to advertise; their obligation
/// rows are cleared up-front so a junk row can't wedge the drain.
async fn send_advertisement<S: StorageBackend + 'static>(
    ctx: &SenderCtx<S>,
    dest: &ServerName,
    rooms: &[OwnedRoomId],
    backoff: &mut Duration,
    kick_rx: &mut watch::Receiver<()>,
) -> bool {
    let mut our_fes: BTreeMap<OwnedRoomId, ForwardExtremities> = BTreeMap::new();
    for room in rooms {
        let fes = reconcile::local_extremities(&*ctx.store, room).await;
        if !fes.is_empty() {
            our_fes.insert(room.clone(), fes);
        }
    }

    // Nothing advertisable for any owed room — clear the (junk) obligations and
    // move on rather than re-reading the same rows forever.
    if our_fes.is_empty() {
        let room_refs: Vec<&RoomId> = rooms.iter().map(AsRef::as_ref).collect();
        if let Err(e) = ctx.store.remove_advertisements(dest, &room_refs).await {
            warn!(%dest, error = %e, "clearing un-advertisable advertisement obligations");
        }
        return true;
    }

    // Clear only the rooms we actually advertise; an owed room with no heads is
    // left for the junk-clear branch above to reap on a later pass.
    let advertised: Vec<&RoomId> = our_fes.keys().map(AsRef::as_ref).collect();
    let empty_pdus: Vec<Box<RawJsonValue>> = Vec::new();
    let txn_id = ctx.tags.next_txn_id();
    loop {
        match send_transaction_with_retry(
            ctx,
            dest,
            &txn_id,
            &empty_pdus,
            &our_fes,
            None,
            backoff,
            kick_rx,
        )
        .await
        {
            SendOutcome::Shutdown => return false,
            // 4xx on an empty-`pdus` envelope shouldn't happen against a conforming
            // peer; retrying won't help, so drop the obligation for what we tried.
            SendOutcome::Rejected => {
                if let Err(e) = ctx.store.remove_advertisements(dest, &advertised).await {
                    warn!(%dest, error = %e, "clearing rejected advertisement obligations");
                }
                return true;
            }
            SendOutcome::Delivered(peer_fes) => {
                match ctx.store.remove_advertisements(dest, &advertised).await {
                    Ok(()) => {
                        spawn_reconcile(ctx, dest, peer_fes);
                        return true;
                    }
                    Err(e) => {
                        // Rows survive a clear fault; back off and re-send under the
                        // same txn id (the peer dedups) rather than hot-looping.
                        error!(%dest, error = %e, "clearing advertisement obligations after send");
                        if sleep_backoff(backoff, kick_rx).await {
                            *backoff = BACKOFF_BASE;
                        }
                    }
                }
            }
        }
    }
}

/// Spawn a best-effort reconciliation task per room the peer advertised in its
/// transaction response. Fire-and-forget: a healed link's divergence is closed
/// off the outbox's hot path (see [`reconcile::reconcile_room`]).
fn spawn_reconcile<S: StorageBackend + 'static>(
    ctx: &SenderCtx<S>,
    dest: &ServerName,
    peer_fes: BTreeMap<OwnedRoomId, ForwardExtremities>,
) {
    for (room, heads) in peer_fes {
        let store = ctx.store.clone();
        let fetcher = ctx.fetcher.clone();
        let policy = ctx.policy.clone();
        let worker_poke = ctx.worker_poke.clone();
        let dest = dest.to_owned();
        tokio::spawn(async move {
            reconcile::reconcile_room(
                &*store,
                &*fetcher,
                &policy,
                &worker_poke,
                &dest,
                &room,
                &heads,
            )
            .await;
        });
    }
}

/// Sleep for a full-jittered interval in `[0, *backoff]`, then advance the
/// backoff ceiling toward [`BACKOFF_CAP`](crate::util::BACKOFF_CAP).
///
/// Returns `true` if a `KickBackoff` (`kick_rx` advanced — the host signalled
/// connectivity restored) interrupts the wait: the caller resets `*backoff` to
/// base and retries immediately, and the ceiling is left unadvanced. A kick that
/// landed while the caller was mid-send is caught here too — `watch` retains the
/// unobserved pulse, so `changed()` resolves at once. An `Err` from
/// `changed()` means the kick sender was dropped (teardown, this task is about
/// to be aborted); fall back to a normal backoff so we never busy-loop on a
/// closed channel.
async fn sleep_backoff(backoff: &mut Duration, kick_rx: &mut watch::Receiver<()>) -> bool {
    let wait = jitter(*backoff);
    tokio::select! {
        biased;
        res = kick_rx.changed() => {
            if res.is_ok() {
                return true;
            }
            tokio::time::sleep(wait).await;
            *backoff = next_backoff(*backoff);
            false
        }
        _ = tokio::time::sleep(wait) => {
            *backoff = next_backoff(*backoff);
            false
        }
    }
}

#[cfg(test)]
mod tests;
