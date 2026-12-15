//! Per-room state-machine actor.
//!
//! Exactly one [`RoomCore`] per room runs at a time, owned by a dedicated
//! async task fed from an mpsc channel. Serialising every apply through a
//! single owner is what keeps the state DAG consistent: two concurrent
//! applies against the same forward extremities would each read the same
//! heads, both extend them, and the second commit would clobber the first —
//! corrupting the DAG.
//!
//! ## Layering
//!
//! - The actor owns the mutable state ([`RoomCore`]: the two head-sets +
//!   current_state) in memory. Single owner ⇒ no concurrent writer.
//! - `RoomCore::apply_pdu` reads only immutable data (persisted events + auth
//!   chains) through a provider, so it needs no write transaction. The actor
//!   borrows one for the apply via
//!   [`WithStateProvider::with_state_provider`], which hands back a
//!   `&dyn StateProvider`; the apply itself stays here in the actor.
//! - Persisting the accepted event + new head-sets is the one short write
//!   transaction — `EventStore::persist_resolved_event`.
//!
//! The actor applies to a **clone** of its `RoomCore` and adopts it only
//! after the persist commits, so an apply error or a storage fault
//! leaves the in-memory state untouched.
//!
//! The CSAPI write handlers (`/send`, `/state`) drive this via the
//! `RoomRegistry` held in `AppState`.

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex};

use neutrino_event::{Event, FormatError};
use neutrino_room::room_core::{Effect, RoomCore};
use neutrino_room::{CoreError, StateDelta, StateMap, joined_servers};
use neutrino_store::{Membership, StorageBackend, StorageError, WithStateProvider};
#[cfg(test)]
use neutrino_store_sqlite::SqliteStore;
use ruma::{
    EventId, OwnedEventId, OwnedRoomId, OwnedServerName, OwnedUserId, RoomId, ServerName, UserId,
};
use serde_json::Value;
use tokio::sync::{mpsc, oneshot};
use tracing::{info, warn};

use crate::group::GroupTags;

/// Inbox depth for a room actor. Senders `.await` when full, applying
/// natural back-pressure rather than unbounded buffering.
const ACTOR_INBOX: usize = 32;

#[derive(Debug, thiserror::Error)]
pub enum RoomActorError {
    #[error("no such room")]
    UnknownRoom,
    /// The room exists on disk but its `rooms.room_version` is one this build
    /// does not speak — a peer's medium declared a version we lack. Its events
    /// cannot be named, so the room cannot be served at all.
    #[error("unsupported room version {0}")]
    UnsupportedRoomVersion(String),
    #[error("building event: {0}")]
    Build(#[from] FormatError),
    #[error("event rejected: {0}")]
    Apply(#[from] CoreError),
    /// A locally-originated event passed the pipeline but was *rejected* by
    /// the auth rules (REJECT disposition). Distinct from [`Self::Apply`]
    /// (a retryable/missing-data `CoreError`): a reject is a verdict, surfaced
    /// to the client as 403, and the event is NOT persisted (Synapse parity —
    /// locally-refused events are never stored). Federation PDUs take the
    /// opposite policy and persist their rejects, so this never arises there.
    #[error("event rejected by auth rules")]
    Rejected,
    #[error("storage: {0}")]
    Storage(#[from] StorageError),
    /// Apply produced no event to persist. A freshly built event (unique
    /// heads + timestamp) is never an idempotent no-op, so this is
    /// unreachable in practice — surfaced rather than panicked on.
    #[error("apply produced no event")]
    NotApplied,
    /// The actor task is gone (channel closed) — it panicked or was dropped.
    #[error("room actor unavailable")]
    ActorGone,
}

/// Preserve the retryable/terminal distinction across the boundary: a storage
/// fault stays a `Storage` error (transient, 500), an unknown room stays a 404,
/// and a version this build cannot speak is its own verdict.
impl From<crate::util::VersionError> for RoomActorError {
    fn from(e: crate::util::VersionError) -> Self {
        use crate::util::VersionError;
        match e {
            VersionError::UnknownRoom => Self::UnknownRoom,
            VersionError::Unsupported(v) => Self::UnsupportedRoomVersion(v),
            VersionError::Fault(e) => Self::Storage(e),
        }
    }
}

/// A command processed by a room actor.
enum Command {
    /// Build, apply, and persist a locally-originated event, then reply with
    /// the outcome.
    Send {
        sender: OwnedUserId,
        event_type: String,
        /// `Some` for a state event, `None` for a message-type event.
        state_key: Option<String>,
        content: Value,
        /// The client transaction id; a repeat resolves to the event the
        /// first send persisted.
        transaction_id: Option<String>,
        reply: oneshot::Sender<Result<Arc<Event>, RoomActorError>>,
    },
    /// Apply a fully-formed PDU received over federation. Unlike [`Self::Send`]
    /// there is nothing to build — the event arrives complete — and the
    /// federation persist policy applies: an accepted, soft-failed, or rejected
    /// event is all persisted (rejects are recorded, not dropped); only a
    /// missing-ancestry / fault `CoreError` propagates so the caller can
    /// backfill and re-deliver. `event` is boxed to keep the `Command` enum
    /// small (an `Event` dwarfs `Send`'s fields).
    ///
    /// Driven by [`RoomRegistry::apply_pdu`], called from the federation
    /// `PUT /send/{txn}` handler (`federation::send`).
    ApplyPdu {
        event: Box<Event>,
        reply: oneshot::Sender<Result<(), RoomActorError>>,
    },
    /// Build a locally-originated event on the room's current heads **without
    /// applying or persisting it** — the read-only event-builder primitive used
    /// to produce a federation `make_join` / `make_leave` template. Runs on the
    /// actor so it sees consistent heads, but mutates nothing.
    BuildEvent {
        sender: OwnedUserId,
        event_type: String,
        state_key: Option<String>,
        content: Value,
        reply: oneshot::Sender<Result<Arc<Event>, RoomActorError>>,
    },
    /// Apply a membership PDU for which **we are the resident** (received via
    /// `send_join` / `send_leave`). Unlike [`Self::ApplyPdu`] — a `/send`
    /// event whose origin already broadcast it, so it re-originates nothing and
    /// persists rejects — a resident membership follows the *local* reject
    /// policy (a rejected join/leave is refused with 403 and NOT persisted) and
    /// triggers our **distribution duty**: on accept we are the fan-out origin,
    /// so we federate the event to every other server in the room (minus the
    /// sending server, which delivered it to us, and minus ourselves).
    ApplyResident {
        event: Box<Event>,
        reply: oneshot::Sender<Result<(), RoomActorError>>,
    },
}

/// The owned state machine for one room. Lives inside a spawned task; the
/// only handle to it is the mpsc `Sender` held in the [`RoomRegistry`].
struct RoomActor<S> {
    room: RoomCore,
    store: Arc<S>,
    /// This homeserver's own name, excluded from every outbound destination
    /// set so we never federate an event back to ourselves. Held as a `String`
    /// (the config form) since it's only ever compared by value.
    own_server: String,
    /// The deployment's event policy: how locally-built events are signed
    /// (never, on a trusted network) and how their ids are derived. Handed to
    /// `RoomCore::build_local_event`.
    policy: neutrino_event::EventPolicy,
    tags: Arc<GroupTags>,
}

impl<S: StorageBackend + WithStateProvider + 'static> RoomActor<S> {
    async fn run(mut self, mut rx: mpsc::Receiver<Command>) {
        while let Some(cmd) = rx.recv().await {
            match cmd {
                Command::Send {
                    sender,
                    event_type,
                    state_key,
                    content,
                    transaction_id,
                    reply,
                } => {
                    let outcome = self
                        .handle_send(sender, event_type, state_key, content, transaction_id)
                        .await;
                    // The caller may have given up (dropped the receiver);
                    // that's fine — the apply already committed or didn't.
                    let _ = reply.send(outcome);
                }
                Command::ApplyPdu { event, reply } => {
                    let outcome = self.handle_apply_pdu(*event).await;
                    let _ = reply.send(outcome);
                }
                Command::BuildEvent {
                    sender,
                    event_type,
                    state_key,
                    content,
                    reply,
                } => {
                    let outcome = self.handle_build_event(sender, event_type, state_key, content);
                    let _ = reply.send(outcome);
                }
                Command::ApplyResident { event, reply } => {
                    let outcome = self.handle_apply_resident(*event).await;
                    let _ = reply.send(outcome);
                }
            }
        }
    }

    /// Build (only) a locally-originated event on the current heads. Mutates
    /// nothing — `build_local_event` reads the head-sets and computes the
    /// reference-hash event id, leaving `auth_events` empty (`apply_pdu` is
    /// their sole authority). Used to produce federation membership templates.
    fn handle_build_event(
        &self,
        sender: OwnedUserId,
        event_type: String,
        state_key: Option<String>,
        content: Value,
    ) -> Result<Arc<Event>, RoomActorError> {
        let event = self.room.build_local_event(
            sender,
            event_type,
            state_key,
            content,
            self.policy.signer(),
        )?;
        Ok(Arc::new(event))
    }

    /// Integrate a membership PDU for which we are the resident server
    /// (`send_join` / `send_leave`). Reject ⇒ `Err(Rejected)` (403, not
    /// persisted — local policy); accept ⇒ persist + fan out to the other
    /// servers in the room (distribution duty); a re-delivered (already
    /// persisted) PDU is an idempotent `Ok(())`.
    async fn handle_apply_resident(&mut self, event: Event) -> Result<(), RoomActorError> {
        // The sending server already holds the event — capture its server name
        // before the apply consumes `event` so we can exclude it from fan-out.
        let sender_server = event.sender.server_name().to_owned();

        let (next, effects) = self.run_apply("resident", event).await?;
        // Idempotent re-send: already persisted, nothing to commit.
        if effects.is_empty() {
            return Ok(());
        }

        // Distribution duty: we are the fan-out origin. Federate to every other
        // server in the post-apply room state, minus the sender's server (it
        // delivered the event to us) and minus our own (excluded by
        // `outbound_destinations`).
        let own = self.own_server.clone();
        self.commit_accepted(next, effects, false, |event, next| {
            let mut dests = outbound_destinations(next.current_state(), event, &own);
            dests.retain(|s| s.as_str() != sender_server.as_str());
            dests
        })
        .await
        .map(|_| ())
    }

    /// Shared accept→persist→adopt tail for the local-send and resident-apply
    /// paths. Both run an event through `apply_pdu`, refuse a reject (403, not
    /// persisted — local policy), enqueue federation destinations, and persist
    /// atomically. The two callers differ on how they derive the destination
    /// set (computed by `destinations` from the persisted event and post-apply
    /// core), so that is a closure, and on whether the event's first send may be
    /// grouped (`tag`). Returns the persisted event.
    async fn commit_accepted(
        &mut self,
        next: RoomCore,
        effects: Vec<Effect>,
        tag: bool,
        destinations: impl FnOnce(&Event, &RoomCore) -> Vec<OwnedServerName>,
    ) -> Result<Arc<Event>, RoomActorError> {
        let (persisted, delta) = collect_effects(effects);
        let event = persisted.ok_or(RoomActorError::NotApplied)?;

        // Local policy: a rejected event is surfaced to the client as 403 and is
        // NOT persisted (Synapse never stores a locally-refused event). The
        // post-apply clone is discarded — `apply_pdu` doesn't mutate on reject,
        // so `self.room` is already correct.
        if event.rejected {
            return Err(RoomActorError::Rejected);
        }

        let dests = destinations(&event, &next);
        let dest_refs: Vec<&ServerName> = dests.iter().map(AsRef::as_ref).collect();
        let advertise = self.advertise_targets(&next, &delta);
        let advertise_refs: Vec<&ServerName> = advertise.iter().map(AsRef::as_ref).collect();
        // Tagged before the persist: any task that reads the outbox row also sees
        // the tag.
        if tag && self.tags.enabled() {
            let members = self.group_members(&next, &dests).await;
            self.tags.tag(&event.event_id, members);
        }
        if let Err(e) = self
            .store
            .persist_resolved_event(
                &event,
                next.forward_extremities(),
                next.state_forward_extremities(),
                &delta,
                &dest_refs,
                &advertise_refs,
            )
            .await
        {
            self.tags.untag(&event.event_id);
            return Err(e.into());
        }
        // Commit succeeded — adopt the post-apply state.
        self.room = next;
        Ok(event)
    }

    /// The `dests` that may share an event's first send: joined to the room and
    /// with nothing pending. A departing server need not be in the room (for a
    /// rescinded invite it holds only an out-of-band stub), and the `/send`
    /// handler answers a grouped copy for a room it is not in with 404.
    async fn group_members(
        &self,
        next: &RoomCore,
        dests: &[OwnedServerName],
    ) -> BTreeSet<OwnedServerName> {
        let joined = joined_servers(next.current_state());
        let mut members = BTreeSet::new();
        for dest in dests {
            if joined.contains(dest) && self.idle(dest).await {
                members.insert(dest.clone());
            }
        }
        members
    }

    /// Whether `dest` has no outbox row and no advertisement owed. Both stay in
    /// the store until a 2xx, so this excludes a destination that is mid-send or
    /// backing off. A read error counts as busy.
    async fn idle(&self, dest: &ServerName) -> bool {
        self.store
            .pending_pdus(dest, 1)
            .await
            .is_ok_and(|rows| rows.is_empty())
            && self
                .store
                .pending_advertisements(dest)
                .await
                .is_ok_and(|rooms| rooms.is_empty())
    }

    /// Anti-entropy (MSC anti-entropy-extension): the servers that just became
    /// *joined* in the room's current state by the apply that produced `next`,
    /// and to which we therefore owe a one-shot forward-extremity advertisement.
    ///
    /// The trigger is joined-set *growth* — a server in `next`'s joined set that
    /// was not joined in the pre-apply state (`self.room`, not yet adopted). Our
    /// own server is never a target. A newly-joined server `P` is then dropped
    /// unless we hold a forward extremity `P`'s join does not cover: if the room
    /// is linear, applying `P`'s join made it the sole head on both DAGs, equal
    /// to the seed, so we owe nothing; an advertisement arises only when we hold
    /// an extremity concurrent with the join. Must be called *before* adopting
    /// `next` so `self.room` is still the pre-apply state.
    ///
    /// `state_delta` is the apply's `current_state` change. An empty delta means
    /// current state did not move, so the joined set cannot have grown — we skip
    /// the two full state scans entirely, which is the common case (every
    /// message and every state event that loses state resolution).
    fn advertise_targets(&self, next: &RoomCore, state_delta: &StateDelta) -> Vec<OwnedServerName> {
        if state_delta.is_empty() {
            return Vec::new();
        }
        let before = joined_servers(self.room.current_state());
        let after = joined_servers(next.current_state());
        after
            .into_iter()
            .filter(|p| !before.contains(p) && p.as_str() != self.own_server)
            .filter(|p| we_owe_advertisement(next, p))
            .collect()
    }

    /// Run `apply_pdu` against a *clone* of the live `RoomCore`, off to the
    /// side. The store hands us a read-only provider; the state-machine logic
    /// stays here in the actor. Returns the post-apply core (adopted by the
    /// caller only after any persist commits) and the emitted effects.
    ///
    /// `source` labels where the event came from (`federation` / `resident` /
    /// `local`) so the one-line-per-event apply log can be filtered. Logging
    /// lives here, not in `apply_pdu`, because `neutrino-room` carries no
    /// `tracing` dependency and isn't in the default log filter — and the
    /// verdict (accept / reject / soft-fail / duplicate / retry, and whether
    /// `current_state` moved) is fully reconstructable from the effects.
    async fn run_apply(
        &self,
        source: &'static str,
        event: Event,
    ) -> Result<(RoomCore, Vec<Effect>), RoomActorError> {
        // Snapshot identity before `event` is moved into the provider closure.
        let event_id = event.event_id.clone();
        let event_type = event.event_type.clone();
        let state_key = event.state_key.clone();
        let sender = event.sender.clone();
        let prev = event.prev_events.len();
        let prev_state = event.prev_state_events.len();

        let room = self.room.clone();
        let (next, verdict) = self
            .store
            .with_state_provider(move |provider| {
                let mut room = room;
                let verdict = room.apply_pdu(event, provider);
                (room, verdict)
            })
            .await?;

        log_apply(
            source,
            &event_id,
            &event_type,
            &state_key,
            &sender,
            prev,
            prev_state,
            &verdict,
        );

        Ok((next, verdict?))
    }

    async fn handle_send(
        &mut self,
        sender: OwnedUserId,
        event_type: String,
        state_key: Option<String>,
        content: Value,
        transaction_id: Option<String>,
    ) -> Result<Arc<Event>, RoomActorError> {
        // The actor handles one command at a time, so a repeat cannot pass
        // this lookup while the first send is still being persisted.
        if let Some(txn_id) = &transaction_id
            && let Some(sent) = self
                .store
                .event_for_transaction(self.room.room_id(), &sender, &event_type, txn_id)
                .await?
        {
            return Ok(Arc::new(sent));
        }
        // Build the event on the room's current heads — the state machine owns
        // the builder (`RoomCore::build_local_event`) so the actor and the
        // createRoom batch share one construction path.
        let mut event = self.room.build_local_event(
            sender,
            event_type,
            state_key,
            content,
            self.policy.signer(),
        )?;
        event.transaction_id = transaction_id;

        let (next, effects) = self.run_apply("local", event).await?;

        // Federate to every remote server in the post-apply room state — but a
        // soft-failed event must not be relayed (it failed auth against current
        // state, so peers would reject it too). State or not: a local event is
        // built on current state so it cannot soft-fail in practice, but the
        // rule is the same for both kinds.
        let own = self.own_server.clone();
        self.commit_accepted(next, effects, true, |event, next| {
            if event.soft_failed {
                Vec::new()
            } else {
                outbound_destinations(next.current_state(), event, &own)
            }
        })
        .await
    }

    /// Integrate a fully-formed federation PDU. The federation persist policy:
    /// an accepted, soft-failed, or rejected event is all persisted (a reject
    /// is recorded so it can be referenced and is never re-requested). A
    /// re-delivered PDU that is already persisted is an idempotent no-op
    /// (`apply_pdu` returns no effects). A missing-ancestry / fault `CoreError`
    /// propagates so the caller can backfill and re-deliver.
    async fn handle_apply_pdu(&mut self, event: Event) -> Result<(), RoomActorError> {
        let (next, effects) = self.run_apply("federation", event).await?;
        // Idempotent no-op: the PDU is already persisted. Nothing to commit.
        if effects.is_empty() {
            return Ok(());
        }
        let (persisted, delta) = collect_effects(effects);
        let event = persisted.ok_or(RoomActorError::NotApplied)?;

        // No outbox rows: a federation-received PDU is not re-originated by us.
        // Its origin server fans it out to the rest of the room. But applying it
        // may have grown the joined set (the motivating anti-entropy case: a
        // late-delivered remote join), so we still owe an advertisement to any
        // server that just became joined while we hold a concurrent extremity.
        let advertise = self.advertise_targets(&next, &delta);
        let advertise_refs: Vec<&ServerName> = advertise.iter().map(AsRef::as_ref).collect();
        self.store
            .persist_resolved_event(
                &event,
                next.forward_extremities(),
                next.state_forward_extremities(),
                &delta,
                &[],
                &advertise_refs,
            )
            .await?;
        self.room = next;
        Ok(())
    }
}

/// Servers that must receive a locally-originated event over federation: every
/// server with a `join` member in the post-apply `current_state`, plus — for an
/// `m.room.member` event — the target user's server, so a leave/kick/ban
/// reaches the departing server even though it has already dropped out of the
/// joined set. Our own server is never a destination.
fn outbound_destinations(
    current_state: &StateMap<Arc<Event>>,
    event: &Event,
    own_server: &str,
) -> Vec<OwnedServerName> {
    let mut servers = joined_servers(current_state);

    // A departing member (leave/ban) has already dropped out of the joined set
    // above, so explicitly notify their server of its own departure. Joins are
    // already covered by the joined-set scan; invites/knocks are delivered via
    // the dedicated `/invite` handshake endpoint, not transaction broadcast, so
    // they are deliberately excluded here.
    if event.event_type == "m.room.member"
        && matches!(
            event_membership(event),
            Some(Membership::Leave | Membership::Ban)
        )
        && let Some(state_key) = &event.state_key
        && let Ok(user) = UserId::parse(state_key.as_str())
    {
        servers.insert(user.server_name().to_owned());
    }

    servers.retain(|s| s.as_str() != own_server);
    servers.into_iter().collect()
}

/// The event ids of `server`'s `join` membership events in `current_state` —
/// the join point(s) a newly-joined server is known to hold. Used by
/// [`RoomActor::advertise_targets`] to seed the anti-entropy comparison: a
/// server whose only forward extremity is its own join owes nothing.
fn server_join_event_ids(
    current_state: &StateMap<Arc<Event>>,
    server: &ServerName,
) -> BTreeSet<OwnedEventId> {
    let mut ids: BTreeSet<OwnedEventId> = BTreeSet::new();
    for ((event_type, state_key), member) in current_state {
        if event_type == "m.room.member"
            && event_membership(member) == Some(Membership::Join)
            && let Ok(user) = UserId::parse(state_key.as_str())
            && user.server_name() == server
        {
            ids.insert(member.event_id.clone());
        }
    }
    ids
}

/// Anti-entropy advertisement decision for a single newly-joined server `P`,
/// against the post-apply room `next`: `true` iff we hold a forward extremity
/// `P`'s join does not cover. The converged (linear) case — our sole head on
/// *both* DAGs is exactly one of `P`'s join events — owes nothing; every other
/// shape advertises (a redundant advertisement the receiver de-duplicates is
/// the safe direction). This is the MSC's "set `last_advertised[P]` to `P`'s
/// join, then compare against current forward extremities" gate, computed
/// in-process from the post-apply heads.
fn we_owe_advertisement(next: &RoomCore, p: &ServerName) -> bool {
    let timeline = next.forward_extremities();
    let state = next.state_forward_extremities();
    // Linear-join shortcut: a single, identical head on both DAGs that is one of
    // P's own join events means applying the join converged us with P — owe
    // nothing. Any other shape (a concurrent extremity) advertises.
    if timeline.len() == 1
        && timeline == state
        && let Some(head) = timeline.iter().next()
        && server_join_event_ids(next.current_state(), p).contains(head)
    {
        return false;
    }
    true
}

/// An `m.room.member` event's `content.membership`, parsed through the
/// canonical [`Membership`] alphabet. `None` for a non-member event or any
/// missing / unrecognised membership string.
fn event_membership(event: &Event) -> Option<Membership> {
    event
        .content_str("membership")
        .and_then(|m| Membership::from_wire(&m))
}

/// Split `apply_pdu`'s effects into the event to persist and the current-state
/// delta. An accepted event emits exactly one `Persist`; a state event that
/// changes current_state additionally emits `UpdateCurrentState` (others leave
/// the delta empty). The returned event carries its own `soft_failed` /
/// `rejected` flags.
fn collect_effects(effects: Vec<Effect>) -> (Option<Arc<Event>>, StateDelta) {
    let mut persisted: Option<Arc<Event>> = None;
    let mut delta = StateDelta::new();
    for effect in effects {
        match effect {
            Effect::Persist { event } => persisted = Some(event),
            Effect::UpdateCurrentState(d) => delta = d,
        }
    }
    (persisted, delta)
}

/// One INFO line per integrated event (WARN when not integrated), keyed by
/// `event_id` — the per-event counterpart to the per-request HTTP log. Makes
/// incoming federation traffic visible by id and classifies the `apply_pdu`
/// verdict: accepted (and whether `current_state` moved), rejected,
/// soft-failed, an idempotent duplicate re-send, or a retry/fault (missing
/// ancestry → the caller backfills and re-delivers). The accepted-but-no-change
/// case is the tell for a state event that lost state resolution.
#[allow(clippy::too_many_arguments)]
fn log_apply(
    source: &str,
    event_id: &EventId,
    event_type: &str,
    state_key: &Option<String>,
    sender: &UserId,
    prev: usize,
    prev_state: usize,
    verdict: &Result<Vec<Effect>, CoreError>,
) {
    match verdict {
        Err(e) => warn!(
            source, %event_id, event_type, ?state_key, %sender, prev, prev_state,
            error = %e, "apply: not integrated (retry/fault)"
        ),
        Ok(effects) if effects.is_empty() => info!(
            source, %event_id, event_type, ?state_key, %sender,
            "apply: duplicate re-delivery, no-op"
        ),
        Ok(effects) => {
            let persisted = effects.iter().find_map(|e| match e {
                Effect::Persist { event } => Some(event),
                Effect::UpdateCurrentState(_) => None,
            });
            let state_keys_changed = effects.iter().find_map(|e| match e {
                Effect::UpdateCurrentState(d) => Some(d.len()),
                Effect::Persist { .. } => None,
            });
            let outcome = match persisted {
                Some(ev) if ev.rejected => "rejected",
                Some(ev) if ev.soft_failed => "soft-failed (persisted, not relayed)",
                _ if state_keys_changed.is_some() => "accepted (current_state changed)",
                _ if state_key.is_some() => "accepted (state event; lost state-res / no change)",
                _ => "accepted (timeline)",
            };
            info!(
                source, %event_id, event_type, ?state_key, %sender, prev, prev_state,
                state_keys_changed = state_keys_changed.unwrap_or(0), outcome, "apply"
            );
        }
    }
}

/// Registry of per-room actors. Looks up (or lazily bootstraps + spawns) the
/// single actor for a room and forwards commands to it.
///
/// The map grows monotonically: an entry (and its spawned task) is created on
/// first access to a room and is never evicted. This is intentional for the
/// embedded single-user homeserver — the live room set is small and bounded by
/// the device's own membership, so there's no idle-eviction / LRU policy. If
/// this ever backs a multi-tenant deployment, add one.
pub struct RoomRegistry<S> {
    store: Arc<S>,
    /// This homeserver's own name, handed to each spawned actor so it can
    /// exclude itself from outbound federation destinations.
    own_server: String,
    /// Cloned into every spawned actor — see `RoomActor::policy`.
    policy: neutrino_event::EventPolicy,
    /// Shared with every spawned actor and the outbound sender pool.
    tags: Arc<GroupTags>,
    actors: Mutex<HashMap<OwnedRoomId, mpsc::Sender<Command>>>,
}

impl<S: StorageBackend + WithStateProvider + 'static> RoomRegistry<S> {
    pub fn new(
        store: Arc<S>,
        own_server: String,
        policy: neutrino_event::EventPolicy,
        tags: Arc<GroupTags>,
    ) -> Self {
        Self {
            store,
            own_server,
            policy,
            tags,
            actors: Mutex::new(HashMap::new()),
        }
    }

    /// Send a locally-originated event into `room_id` and await its outcome.
    /// Bootstraps + spawns the room's actor on first use.
    pub async fn send_event(
        &self,
        room_id: &RoomId,
        sender: OwnedUserId,
        event_type: String,
        state_key: Option<String>,
        content: Value,
    ) -> Result<Arc<Event>, RoomActorError> {
        self.send(room_id, sender, event_type, state_key, content, None)
            .await
    }

    /// As [`Self::send_event`], carrying the client transaction id
    /// `transaction_id`. A repeat of `(room_id, sender, event_type,
    /// transaction_id)` returns the event the first send persisted and builds
    /// nothing.
    pub async fn send(
        &self,
        room_id: &RoomId,
        sender: OwnedUserId,
        event_type: String,
        state_key: Option<String>,
        content: Value,
        transaction_id: Option<String>,
    ) -> Result<Arc<Event>, RoomActorError> {
        let actor = self.actor_for(room_id).await?;
        let (reply, rx) = oneshot::channel();
        actor
            .send(Command::Send {
                sender,
                event_type,
                state_key,
                content,
                transaction_id,
                reply,
            })
            .await
            .map_err(|_| RoomActorError::ActorGone)?;
        rx.await.map_err(|_| RoomActorError::ActorGone)?
    }

    /// Integrate a fully-formed PDU received over federation into `room_id`
    /// and await its outcome. Bootstraps + spawns the room's actor on first
    /// use. `Ok(())` covers acceptance, soft-fail, rejection (all persisted),
    /// and idempotent re-delivery; an `Err` carrying a retryable `CoreError`
    /// (see [`CoreError::is_retryable`]) signals the caller to backfill the
    /// missing ancestry and re-deliver.
    ///
    /// Called from the federation `PUT /send/{txn}` handler
    /// (`federation::send::apply_with_gapfill`), which owns the backfill loop.
    pub async fn apply_pdu(&self, room_id: &RoomId, event: Event) -> Result<(), RoomActorError> {
        let actor = self.actor_for(room_id).await?;
        let (reply, rx) = oneshot::channel();
        actor
            .send(Command::ApplyPdu {
                event: Box::new(event),
                reply,
            })
            .await
            .map_err(|_| RoomActorError::ActorGone)?;
        rx.await.map_err(|_| RoomActorError::ActorGone)?
    }

    /// Build a federation membership template (`make_join` / `make_leave`) on
    /// the room's current heads, without persisting. Bootstraps the actor on
    /// first use; `UnknownRoom` if the room doesn't exist.
    pub async fn build_event(
        &self,
        room_id: &RoomId,
        sender: OwnedUserId,
        event_type: String,
        state_key: Option<String>,
        content: Value,
    ) -> Result<Arc<Event>, RoomActorError> {
        let actor = self.actor_for(room_id).await?;
        let (reply, rx) = oneshot::channel();
        actor
            .send(Command::BuildEvent {
                sender,
                event_type,
                state_key,
                content,
                reply,
            })
            .await
            .map_err(|_| RoomActorError::ActorGone)?;
        rx.await.map_err(|_| RoomActorError::ActorGone)?
    }

    /// Apply a membership PDU received via `send_join` / `send_leave` where we
    /// are the resident. Accept ⇒ persisted + fanned out to the other room
    /// servers; reject ⇒ `Err(Rejected)` (403, not persisted); already-present
    /// ⇒ idempotent `Ok(())`. Bootstraps the actor on first use.
    pub async fn apply_resident(
        &self,
        room_id: &RoomId,
        event: Event,
    ) -> Result<(), RoomActorError> {
        let actor = self.actor_for(room_id).await?;
        let (reply, rx) = oneshot::channel();
        actor
            .send(Command::ApplyResident {
                event: Box::new(event),
                reply,
            })
            .await
            .map_err(|_| RoomActorError::ActorGone)?;
        rx.await.map_err(|_| RoomActorError::ActorGone)?
    }

    /// Existing handle, or bootstrap from storage and spawn a new actor.
    async fn actor_for(&self, room_id: &RoomId) -> Result<mpsc::Sender<Command>, RoomActorError> {
        if let Some(tx) = self.lookup(room_id) {
            return Ok(tx);
        }

        // Bootstrap the RoomCore from storage (no lock held — this is I/O).
        let (timeline_fes, state_fes) = self
            .store
            .forward_extremities(room_id)
            .await?
            .ok_or(RoomActorError::UnknownRoom)?;
        let current_state: StateMap<Arc<Event>> = self
            .store
            .current_room_state(room_id)
            .await?
            .into_iter()
            .map(|(key, ev)| (key, Arc::new(ev)))
            .collect();
        // The room's version, from `rooms.room_version`. Every event this actor
        // names, validates or signs uses it, so it is resolved once here and
        // held by the `RoomCore` rather than passed down each call.
        let version =
            crate::util::room_version(self.store.as_ref(), &self.policy.versions, room_id).await?;
        let room = RoomCore::hydrate(
            room_id.to_owned(),
            version,
            timeline_fes,
            state_fes,
            current_state,
        );

        // Insert under the lock, re-checking so a racing bootstrap doesn't
        // spawn a second actor for the same room (the loser discards `room`).
        let mut actors = self.actors.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(tx) = actors.get(room_id) {
            return Ok(tx.clone());
        }
        let (tx, rx) = mpsc::channel(ACTOR_INBOX);
        tokio::spawn(
            RoomActor {
                room,
                store: self.store.clone(),
                own_server: self.own_server.clone(),
                policy: self.policy.clone(),
                tags: self.tags.clone(),
            }
            .run(rx),
        );
        actors.insert(room_id.to_owned(), tx.clone());
        Ok(tx)
    }

    fn lookup(&self, room_id: &RoomId) -> Option<mpsc::Sender<Command>> {
        self.actors
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(room_id)
            .cloned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use neutrino_event::ROOM_VERSION_ID;
    use neutrino_event::event_builder::EventBuilder;
    use neutrino_store::{EventStore, FederationOutbox, RoomStore, StateStore};
    use ruma::server_name;
    use serde_json::json;

    const ALICE: &str = "@alice:example.org";
    const BOB: &str = "@bob:example.org";
    const ZARA: &str = "@zara:remote.example";

    /// Open an in-memory store, create a room with `ALICE` as creator (just
    /// the create event — no members yet), and return the registry, store,
    /// room id, and alice's user id. createRoom seeds the forward extremities
    /// to the create event, so the actor can bootstrap.
    async fn setup() -> (
        RoomRegistry<SqliteStore>,
        Arc<SqliteStore>,
        OwnedRoomId,
        OwnedUserId,
    ) {
        let store = Arc::new(SqliteStore::open_in_memory().await.expect("open store"));
        let alice: OwnedUserId = ALICE.parse().expect("alice");
        let create = EventBuilder::new(
            alice.clone(),
            "m.room.create".to_owned(),
            neutrino_event::base_version().clone(),
        )
        .state_key(String::new())
        .content(json!({ "room_version": ROOM_VERSION_ID }))
        .build()
        .expect("build create");
        let room_id = create.room_id.clone();
        store.create_room(&create, &[]).await.expect("create_room");
        let registry = RoomRegistry::new(
            store.clone(),
            "example.org".to_owned(),
            neutrino_event::EventPolicy::trusted_network(),
            Arc::new(GroupTags::new(false)),
        );
        (registry, store, room_id, alice)
    }

    #[tokio::test]
    async fn applies_state_event_and_advances_heads() {
        let (registry, store, room_id, alice) = setup().await;

        let event = registry
            .send_event(
                &room_id,
                alice.clone(),
                "m.room.member".to_owned(),
                Some(alice.to_string()),
                json!({ "membership": "join" }),
            )
            .await
            .expect("alice join accepted");
        assert!(!event.soft_failed);

        // current_state now carries alice's join.
        let member = store
            .current_state_event(&room_id, "m.room.member", alice.as_str())
            .await
            .unwrap()
            .expect("alice member row");
        assert_eq!(member.event_id, event.event_id);

        // Both head-sets advanced to the join.
        let (timeline, state) = store
            .forward_extremities(&room_id)
            .await
            .unwrap()
            .expect("room exists");
        assert_eq!(timeline, [event.event_id.clone()].into_iter().collect());
        assert_eq!(state, [event.event_id.clone()].into_iter().collect());
    }

    #[tokio::test]
    async fn concurrent_sends_of_one_transaction_build_one_event() {
        let (registry, _store, room_id, alice) = setup().await;
        registry
            .send_event(
                &room_id,
                alice.clone(),
                "m.room.member".to_owned(),
                Some(alice.to_string()),
                json!({ "membership": "join" }),
            )
            .await
            .expect("join");
        let send = |event_type: &str, body: &str| {
            registry.send(
                &room_id,
                alice.clone(),
                event_type.to_owned(),
                None,
                json!({ "msgtype": "m.text", "body": body }),
                Some("txn-1".to_owned()),
            )
        };

        let (first, retry) = tokio::join!(
            send("m.room.message", "first"),
            send("m.room.message", "retry")
        );
        let other_type = send("org.example.other", "other").await.expect("other");

        let (first, retry) = (first.expect("first"), retry.expect("retry"));
        assert_eq!(first.event_id, retry.event_id);
        assert_ne!(other_type.event_id, first.event_id);
    }

    #[tokio::test]
    async fn persists_message_without_changing_current_state() {
        let (registry, store, room_id, alice) = setup().await;
        registry
            .send_event(
                &room_id,
                alice.clone(),
                "m.room.member".to_owned(),
                Some(alice.to_string()),
                json!({ "membership": "join" }),
            )
            .await
            .expect("join");

        let state_before = store.current_room_state(&room_id).await.unwrap();

        let event = registry
            .send_event(
                &room_id,
                alice.clone(),
                "m.room.message".to_owned(),
                None,
                json!({ "msgtype": "m.text", "body": "hi" }),
            )
            .await
            .expect("message accepted");

        // current_state unchanged by a message.
        let state_after = store.current_room_state(&room_id).await.unwrap();
        assert_eq!(state_before.len(), state_after.len());
        assert!(!state_after.values().any(|e| e.event_id == event.event_id));

        // Timeline head advanced to the message; state head still the join.
        let (timeline, _state) = store
            .forward_extremities(&room_id)
            .await
            .unwrap()
            .expect("room exists");
        assert_eq!(timeline, [event.event_id.clone()].into_iter().collect());
    }

    #[tokio::test]
    async fn rejects_unauthorized_event_and_leaves_state_untouched() {
        let (registry, store, room_id, _alice) = setup().await;
        let (timeline_before, _) = store.forward_extremities(&room_id).await.unwrap().unwrap();

        // bob has never joined — a topic from him fails the auth rules.
        let bob: OwnedUserId = BOB.parse().unwrap();
        let err = registry
            .send_event(
                &room_id,
                bob,
                "m.room.topic".to_owned(),
                Some(String::new()),
                json!({ "topic": "nope" }),
            )
            .await
            .expect_err("unauthorized topic rejected");
        assert!(matches!(err, RoomActorError::Rejected), "got {err:?}");

        // Nothing persisted: heads unchanged.
        let (timeline_after, _) = store.forward_extremities(&room_id).await.unwrap().unwrap();
        assert_eq!(timeline_before, timeline_after);
    }

    #[tokio::test]
    async fn public_room_allows_join_without_invite() {
        // Demonstrates the `public` join rule: a user who was never invited can
        // join. alice (creator) joins and opens the room to public; bob — never
        // invited — then joins successfully. This can't be driven over HTTP
        // (the CSAPI write path hardwires the sender to the single embedded
        // user), so it goes through the actor, which takes an explicit sender.
        let (registry, store, room_id, alice) = setup().await;

        registry
            .send_event(
                &room_id,
                alice.clone(),
                "m.room.member".to_owned(),
                Some(alice.to_string()),
                json!({ "membership": "join" }),
            )
            .await
            .expect("alice join");
        registry
            .send_event(
                &room_id,
                alice.clone(),
                "m.room.join_rules".to_owned(),
                Some(String::new()),
                json!({ "join_rule": "public" }),
            )
            .await
            .expect("alice opens the room to public");

        let bob: OwnedUserId = BOB.parse().unwrap();
        let join = registry
            .send_event(
                &room_id,
                bob.clone(),
                "m.room.member".to_owned(),
                Some(bob.to_string()),
                json!({ "membership": "join" }),
            )
            .await
            .expect("bob joins a public room without an invite");
        assert!(!join.soft_failed);

        // bob's join is now the current membership for him.
        let member = store
            .current_state_event(&room_id, "m.room.member", bob.as_str())
            .await
            .unwrap()
            .expect("bob membership in state");
        assert_eq!(member.event_id, join.event_id);
    }

    #[tokio::test]
    async fn invite_only_room_rejects_join_without_invite() {
        // Contrast to the public case: with no `m.room.join_rules` the default
        // is `invite`, so an uninvited bob is rejected — proving the public
        // join above isn't being accepted for some unrelated reason.
        let (registry, _store, room_id, alice) = setup().await;
        registry
            .send_event(
                &room_id,
                alice.clone(),
                "m.room.member".to_owned(),
                Some(alice.to_string()),
                json!({ "membership": "join" }),
            )
            .await
            .expect("alice join");

        let bob: OwnedUserId = BOB.parse().unwrap();
        let err = registry
            .send_event(
                &room_id,
                bob.clone(),
                "m.room.member".to_owned(),
                Some(bob.to_string()),
                json!({ "membership": "join" }),
            )
            .await
            .expect_err("uninvited bob rejected in an invite-only room");
        assert!(matches!(err, RoomActorError::Rejected), "got {err:?}");
    }

    // ----- apply_pdu (federation receive) -----

    /// Build a room with just the create event and return the registry, store,
    /// room id, creator id, and the create event's id — enough to author a
    /// federation PDU that references the create as its parent.
    async fn setup_with_create_id() -> (
        RoomRegistry<SqliteStore>,
        Arc<SqliteStore>,
        OwnedRoomId,
        OwnedUserId,
        ruma::OwnedEventId,
    ) {
        let store = Arc::new(SqliteStore::open_in_memory().await.expect("open store"));
        let alice: OwnedUserId = ALICE.parse().expect("alice");
        let create = EventBuilder::new(
            alice.clone(),
            "m.room.create".to_owned(),
            neutrino_event::base_version().clone(),
        )
        .state_key(String::new())
        .content(json!({ "room_version": ROOM_VERSION_ID }))
        .build()
        .expect("build create");
        let room_id = create.room_id.clone();
        let create_id = create.event_id.clone();
        store.create_room(&create, &[]).await.expect("create_room");
        let registry = RoomRegistry::new(
            store.clone(),
            "example.org".to_owned(),
            neutrino_event::EventPolicy::trusted_network(),
            Arc::new(GroupTags::new(false)),
        );
        (registry, store, room_id, alice, create_id)
    }

    #[tokio::test]
    async fn apply_pdu_accepts_state_event_and_persists() {
        // alice's self-join arrives as a fully-formed federation PDU (no
        // auth_events on the wire — apply_pdu computes them).
        let (registry, store, room_id, alice, create_id) = setup_with_create_id().await;

        let join = EventBuilder::new(
            alice.clone(),
            "m.room.member".to_owned(),
            neutrino_event::base_version().clone(),
        )
        .room_id(room_id.clone())
        .state_key(alice.to_string())
        .content(json!({ "membership": "join" }))
        .prev_events(vec![create_id.clone()])
        .prev_state_events(vec![create_id])
        .build()
        .expect("build join pdu");
        let join_id = join.event_id.clone();

        registry
            .apply_pdu(&room_id, join)
            .await
            .expect("pdu accepted");

        let member = store
            .current_state_event(&room_id, "m.room.member", alice.as_str())
            .await
            .unwrap()
            .expect("alice member row");
        assert_eq!(member.event_id, join_id);
        let (timeline, state) = store.forward_extremities(&room_id).await.unwrap().unwrap();
        assert_eq!(timeline, [join_id.clone()].into_iter().collect());
        assert_eq!(state, [join_id].into_iter().collect());
    }

    #[tokio::test]
    async fn apply_pdu_persists_rejected_event_without_advancing_heads() {
        // alice joins (locally); then bob — never invited — sends a join PDU
        // over federation. It fails auth in an invite-only room → REJECT.
        // Federation policy: the rejected event is persisted, but it does not
        // advance the heads or enter current_state.
        let (registry, store, room_id, alice, _create_id) = setup_with_create_id().await;
        let alice_join = registry
            .send_event(
                &room_id,
                alice.clone(),
                "m.room.member".to_owned(),
                Some(alice.to_string()),
                json!({ "membership": "join" }),
            )
            .await
            .expect("alice join");

        let bob: OwnedUserId = BOB.parse().unwrap();
        let bob_join = EventBuilder::new(
            bob.clone(),
            "m.room.member".to_owned(),
            neutrino_event::base_version().clone(),
        )
        .room_id(room_id.clone())
        .state_key(bob.to_string())
        .content(json!({ "membership": "join" }))
        .prev_events(vec![alice_join.event_id.clone()])
        .prev_state_events(vec![alice_join.event_id.clone()])
        .build()
        .expect("build bob join pdu");
        let bob_join_id = bob_join.event_id.clone();

        let (timeline_before, state_before) =
            store.forward_extremities(&room_id).await.unwrap().unwrap();

        // Federation accepts the PDU into the store even though it's rejected.
        registry
            .apply_pdu(&room_id, bob_join)
            .await
            .expect("federation persists a reject (Ok, not Err)");

        // Heads unchanged; bob absent from current_state.
        let (timeline_after, state_after) =
            store.forward_extremities(&room_id).await.unwrap().unwrap();
        assert_eq!(timeline_before, timeline_after);
        assert_eq!(state_before, state_after);
        assert!(
            store
                .current_state_event(&room_id, "m.room.member", bob.as_str())
                .await
                .unwrap()
                .is_none()
        );
        // But the event itself is persisted, marked rejected.
        let fetched = store.get_events(&[&bob_join_id]).await.unwrap();
        assert_eq!(fetched.len(), 1);
        assert!(fetched[0].rejected);
    }

    // ----- outbound federation destinations -----

    /// alice (local) creates + joins + opens the room to `public`, then a
    /// remote user `@zara:remote.example` joins via a federation PDU. Returns
    /// everything needed to drive further sends. After this, `remote.example`
    /// has a *joined* member, so subsequent local events must federate to it.
    async fn setup_with_remote_member() -> (
        RoomRegistry<SqliteStore>,
        Arc<SqliteStore>,
        OwnedRoomId,
        OwnedUserId,
    ) {
        let (registry, store, room_id, alice) = setup().await;
        registry
            .send_event(
                &room_id,
                alice.clone(),
                "m.room.member".to_owned(),
                Some(alice.to_string()),
                json!({ "membership": "join" }),
            )
            .await
            .expect("alice join");
        let rules = registry
            .send_event(
                &room_id,
                alice.clone(),
                "m.room.join_rules".to_owned(),
                Some(String::new()),
                json!({ "join_rule": "public" }),
            )
            .await
            .expect("alice opens public");

        let zara: OwnedUserId = ZARA.parse().unwrap();
        let zara_join = EventBuilder::new(
            zara.clone(),
            "m.room.member".to_owned(),
            neutrino_event::base_version().clone(),
        )
        .room_id(room_id.clone())
        .state_key(zara.to_string())
        .content(json!({ "membership": "join" }))
        .prev_events(vec![rules.event_id.clone()])
        .prev_state_events(vec![rules.event_id.clone()])
        .build()
        .expect("build zara join pdu");
        let zara_join_id = zara_join.event_id.clone();
        registry
            .apply_pdu(&room_id, zara_join)
            .await
            .expect("zara joins via federation");

        // Precondition the rest of the suite leans on: zara is *actually*
        // joined in current_state. `apply_pdu` returns `Ok` even for a rejected
        // PDU (federation persists rejects), so the `expect` above is not
        // enough — assert the join landed in state, not just that it applied.
        let zara_member = store
            .current_state_event(&room_id, "m.room.member", zara.as_str())
            .await
            .unwrap()
            .expect("zara is a current member");
        assert_eq!(zara_member.event_id, zara_join_id, "zara's join must win");

        // A federation-received PDU is never re-originated: it writes no outbox.
        assert!(
            store
                .pending_pdus(server_name!("remote.example"), usize::MAX)
                .await
                .unwrap()
                .is_empty(),
            "apply_pdu must not enqueue outbox rows"
        );
        (registry, store, room_id, alice)
    }

    #[tokio::test]
    async fn local_send_federates_to_remote_joined_member_not_self() {
        let (registry, store, room_id, alice) = setup_with_remote_member().await;

        let msg = registry
            .send_event(
                &room_id,
                alice.clone(),
                "m.room.message".to_owned(),
                None,
                json!({ "msgtype": "m.text", "body": "hi" }),
            )
            .await
            .expect("alice message");

        // The remote server with a joined member gets the message.
        let pending = store
            .pending_pdus(server_name!("remote.example"), usize::MAX)
            .await
            .unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].event_id, msg.event_id);

        // Our own server is never an outbound destination.
        assert!(
            store
                .pending_pdus(server_name!("example.org"), usize::MAX)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn kick_of_remote_member_still_federates_to_their_server() {
        // Post-apply, zara is no longer joined — so the "+target server" clause
        // is the only reason remote.example is still notified of its departure.
        let (registry, store, room_id, alice) = setup_with_remote_member().await;
        let zara: OwnedUserId = ZARA.parse().unwrap();

        let kick = registry
            .send_event(
                &room_id,
                alice.clone(),
                "m.room.member".to_owned(),
                Some(zara.to_string()),
                json!({ "membership": "leave" }),
            )
            .await
            .expect("alice kicks zara");

        let pending = store
            .pending_pdus(server_name!("remote.example"), usize::MAX)
            .await
            .unwrap();
        assert!(
            pending.iter().any(|e| e.event_id == kick.event_id),
            "departing server must receive the kick"
        );
    }

    #[tokio::test]
    async fn invite_of_remote_user_is_not_federated_via_send() {
        // The "+target server" clause fires only for departing memberships
        // (leave/ban). An invite is delivered via the dedicated `/invite`
        // handshake, not transaction broadcast, so inviting a remote user must
        // NOT enqueue an outbox row for their server.
        let (registry, store, room_id, alice) = setup().await;
        registry
            .send_event(
                &room_id,
                alice.clone(),
                "m.room.member".to_owned(),
                Some(alice.to_string()),
                json!({ "membership": "join" }),
            )
            .await
            .expect("alice join");

        let zara: OwnedUserId = ZARA.parse().unwrap();
        registry
            .send_event(
                &room_id,
                alice.clone(),
                "m.room.member".to_owned(),
                Some(zara.to_string()),
                json!({ "membership": "invite" }),
            )
            .await
            .expect("alice invites zara");

        assert!(
            store
                .pending_pdus(server_name!("remote.example"), usize::MAX)
                .await
                .unwrap()
                .is_empty(),
            "an invite must not federate over /send"
        );
    }

    // ----- anti-entropy: advertise on joined-set growth -----

    /// Drive alice (local) to join + open the room to public, then have a remote
    /// user join via a federation PDU built on `built_on`. Returns the registry,
    /// store, room, and the remote join's event id. `built_on` lets the caller
    /// choose a linear join (on the current head) or a concurrent one (on an
    /// older head, leaving a forward extremity the join does not cover).
    async fn join_remote_built_on(
        concurrent_extremity: bool,
    ) -> (RoomRegistry<SqliteStore>, Arc<SqliteStore>, OwnedRoomId) {
        let (registry, store, room_id, alice) = setup().await;
        registry
            .send_event(
                &room_id,
                alice.clone(),
                "m.room.member".to_owned(),
                Some(alice.to_string()),
                json!({ "membership": "join" }),
            )
            .await
            .expect("alice join");
        let rules = registry
            .send_event(
                &room_id,
                alice.clone(),
                "m.room.join_rules".to_owned(),
                Some(String::new()),
                json!({ "join_rule": "public" }),
            )
            .await
            .expect("alice opens public");

        // For the concurrent case, a local message advances the timeline head
        // off `rules`, so the remote join (built on `rules`) lands concurrent
        // with it — leaving us holding an extremity the join does not cover.
        if concurrent_extremity {
            registry
                .send_event(
                    &room_id,
                    alice.clone(),
                    "m.room.message".to_owned(),
                    None,
                    json!({ "msgtype": "m.text", "body": "concurrent" }),
                )
                .await
                .expect("alice message");
        }

        let zara: OwnedUserId = ZARA.parse().unwrap();
        let zara_join = EventBuilder::new(
            zara.clone(),
            "m.room.member".to_owned(),
            neutrino_event::base_version().clone(),
        )
        .room_id(room_id.clone())
        .state_key(zara.to_string())
        .content(json!({ "membership": "join" }))
        .prev_events(vec![rules.event_id.clone()])
        .prev_state_events(vec![rules.event_id.clone()])
        .build()
        .expect("build zara join pdu");
        registry
            .apply_pdu(&room_id, zara_join)
            .await
            .expect("zara joins via federation");
        // Precondition: zara is actually joined in current state.
        assert!(
            store
                .current_state_event(&room_id, "m.room.member", zara.as_str())
                .await
                .unwrap()
                .is_some(),
            "zara must be joined for the trigger to fire"
        );
        (registry, store, room_id)
    }

    #[tokio::test]
    async fn apply_pdu_join_with_concurrent_extremity_enqueues_advertisement() {
        // We hold a timeline extremity (the local message) concurrent with
        // zara's join, so zara's server enters the joined set while our heads
        // differ from its join — exactly the MSC's unconverged case. We owe
        // remote.example one advertisement, and our own server nothing.
        let (_registry, store, room_id) = join_remote_built_on(true).await;

        let owed = store
            .pending_advertisements(server_name!("remote.example"))
            .await
            .unwrap();
        assert_eq!(
            owed.iter().map(|r| r.as_str()).collect::<Vec<_>>(),
            [room_id.as_str()],
            "remote.example is owed an advertisement for the room"
        );
        assert!(
            store
                .pending_advertisements(server_name!("example.org"))
                .await
                .unwrap()
                .is_empty(),
            "we never owe ourselves an advertisement"
        );
    }

    #[tokio::test]
    async fn apply_pdu_linear_join_enqueues_no_advertisement() {
        // zara's join is built on the current head, so applying it makes the
        // join the sole forward extremity on both DAGs — equal to the seed, so
        // there is nothing to advertise.
        let (_registry, store, _room_id) = join_remote_built_on(false).await;

        assert!(
            store
                .pending_advertisements(server_name!("remote.example"))
                .await
                .unwrap()
                .is_empty(),
            "a linear join leaves us converged with the joiner — no advertisement owed"
        );
    }

    // ----- group tags -----

    /// `user`'s self-join, built on the room's current heads.
    async fn join_on_heads(store: &SqliteStore, room_id: &OwnedRoomId, user: &UserId) -> Event {
        let (timeline, state) = store.forward_extremities(room_id).await.unwrap().unwrap();
        EventBuilder::new(
            user.to_owned(),
            "m.room.member".to_owned(),
            neutrino_event::base_version().clone(),
        )
        .room_id(room_id.clone())
        .state_key(user.to_string())
        .content(json!({ "membership": "join" }))
        .prev_events(timeline.into_iter().collect())
        .prev_state_events(state.into_iter().collect())
        .build()
        .expect("build join pdu")
    }

    /// A public room with alice and one joined user on each of `remotes`, none of
    /// which has anything pending, served by a registry over `tags`.
    async fn room_with_remotes(
        remotes: &[&ServerName],
        tags: Arc<GroupTags>,
    ) -> (
        RoomRegistry<SqliteStore>,
        Arc<SqliteStore>,
        OwnedRoomId,
        OwnedUserId,
    ) {
        let (registry, store, room_id, alice) = setup().await;
        for (event_type, state_key, content) in [
            (
                "m.room.member",
                alice.to_string(),
                json!({ "membership": "join" }),
            ),
            (
                "m.room.join_rules",
                String::new(),
                json!({ "join_rule": "public" }),
            ),
        ] {
            registry
                .send_event(
                    &room_id,
                    alice.clone(),
                    event_type.to_owned(),
                    Some(state_key),
                    content,
                )
                .await
                .expect("alice sets up the room");
        }
        for server in remotes {
            let user: OwnedUserId = format!("@user:{server}").parse().unwrap();
            let join = join_on_heads(&store, &room_id, &user).await;
            registry
                .apply_pdu(&room_id, join)
                .await
                .expect("remote join");
            assert!(
                store
                    .current_state_event(&room_id, "m.room.member", user.as_str())
                    .await
                    .unwrap()
                    .is_some(),
                "{user} must be joined"
            );
        }
        // `setup`'s registry groups nothing; a fresh one over the same store
        // carries `tags`.
        let registry = RoomRegistry::new(
            store.clone(),
            "example.org".to_owned(),
            neutrino_event::EventPolicy::trusted_network(),
            tags,
        );
        (registry, store, room_id, alice)
    }

    async fn say(
        registry: &RoomRegistry<SqliteStore>,
        room_id: &RoomId,
        alice: &OwnedUserId,
        body: &str,
    ) -> Arc<Event> {
        registry
            .send_event(
                room_id,
                alice.clone(),
                "m.room.message".to_owned(),
                None,
                json!({ "msgtype": "m.text", "body": body }),
            )
            .await
            .expect("alice message")
    }

    #[tokio::test]
    async fn local_send_tags_every_idle_joined_server() {
        let (a, b) = (server_name!("a.example"), server_name!("b.example"));
        let tags = Arc::new(GroupTags::new(true));
        let (registry, _store, room_id, alice) = room_with_remotes(&[a, b], tags.clone()).await;

        let msg = say(&registry, &room_id, &alice, "hi").await;

        for server in [a, b] {
            let group = tags
                .take(&msg.event_id, server)
                .unwrap_or_else(|| panic!("{server} is tagged"));
            assert_eq!(group.size, 2);
        }
    }

    #[tokio::test]
    async fn a_server_with_a_pending_row_is_left_out() {
        let (a, b, c) = (
            server_name!("a.example"),
            server_name!("b.example"),
            server_name!("c.example"),
        );
        let tags = Arc::new(GroupTags::new(true));
        let (registry, store, room_id, alice) = room_with_remotes(&[a, b, c], tags.clone()).await;

        // Every server gets a row for `one`; a and b have taken theirs.
        let one = say(&registry, &room_id, &alice, "one").await;
        store.remove_pdus(a, &[&one.event_id]).await.unwrap();
        store.remove_pdus(b, &[&one.event_id]).await.unwrap();
        let two = say(&registry, &room_id, &alice, "two").await;
        assert!(tags.tagged_for(&two.event_id, a) && tags.tagged_for(&two.event_id, b));
        assert!(!tags.tagged_for(&two.event_id, c), "c has a row pending");

        // Only a has taken `two`: one idle server is no group.
        store.remove_pdus(a, &[&two.event_id]).await.unwrap();
        let three = say(&registry, &room_id, &alice, "three").await;
        for server in [a, b, c] {
            assert!(!tags.tagged_for(&three.event_id, server), "{server}");
        }
    }

    #[tokio::test]
    async fn a_departing_server_is_never_tagged() {
        let (a, b, c) = (
            server_name!("a.example"),
            server_name!("b.example"),
            server_name!("c.example"),
        );
        let tags = Arc::new(GroupTags::new(true));
        let (registry, store, room_id, alice) = room_with_remotes(&[a, b, c], tags.clone()).await;

        let kick = registry
            .send_event(
                &room_id,
                alice.clone(),
                "m.room.member".to_owned(),
                Some(format!("@user:{a}")),
                json!({ "membership": "leave" }),
            )
            .await
            .expect("alice kicks a's user");

        let pending = store.pending_pdus(a, usize::MAX).await.unwrap();
        assert!(
            pending.iter().any(|e| e.event_id == kick.event_id),
            "the departing server still gets the kick"
        );
        assert!(!tags.tagged_for(&kick.event_id, a));
        assert!(tags.tagged_for(&kick.event_id, b) && tags.tagged_for(&kick.event_id, c));
    }

    #[tokio::test]
    async fn nothing_is_tagged_with_grouping_disabled() {
        let (a, b) = (server_name!("a.example"), server_name!("b.example"));
        let tags = Arc::new(GroupTags::new(false));
        let (registry, store, room_id, alice) = room_with_remotes(&[a, b], tags.clone()).await;

        let msg = say(&registry, &room_id, &alice, "hi").await;

        for server in [a, b] {
            assert!(!tags.tagged_for(&msg.event_id, server));
            assert_eq!(
                store.pending_pdus(server, usize::MAX).await.unwrap().len(),
                1
            );
        }
    }

    #[tokio::test]
    async fn a_resident_apply_is_never_tagged() {
        let (a, b) = (server_name!("a.example"), server_name!("b.example"));
        let tags = Arc::new(GroupTags::new(true));
        let (registry, store, room_id, _alice) = room_with_remotes(&[a, b], tags.clone()).await;

        let joiner: OwnedUserId = "@user:c.example".parse().unwrap();
        let join = join_on_heads(&store, &room_id, &joiner).await;
        let join_id = join.event_id.clone();
        registry
            .apply_resident(&room_id, join)
            .await
            .expect("resident join");

        for server in [a, b] {
            let pending = store.pending_pdus(server, usize::MAX).await.unwrap();
            assert!(pending.iter().any(|e| e.event_id == join_id), "{server}");
            assert!(!tags.tagged_for(&join_id, server), "{server}");
        }
    }
}
