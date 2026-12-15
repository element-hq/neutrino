//! Per-room state machine orchestration.
//!
//! `RoomCore::apply_pdu(event, provider)` integrates a single incoming event
//! against the receipt-of-PDU checks the spec defines at
//! <https://spec.matrix.org/v1.18/server-server-api/#checks-performed-on-receipt-of-a-pdu>.
//! Reading the spec's numbered list against our implementation:
//!
//! - **Step 1** (PDU schema / required fields): wire-format part is
//!   upstream of `apply_pdu` (`validate::parse_event` — enforced by
//!   `EventBuilder::build()` / `Event::from_wire`). The semantic rules
//!   that don't need a provider (count limits, create structural rules,
//!   rule 9, per-type content shape) run inside `apply_pdu` via
//!   `validate::validate_pdu`. Running validate_pdu here
//!   defensively means a caller that hand-constructs an `Event` (bypassing
//!   the builder/wire path) still can't smuggle a semantically-malformed
//!   event past us.
//! - **Step 2** (signature verification): upstream of `apply_pdu`, at
//!   ingress via `EventSecurity::admit` (signed deployments only).
//! - **Step 3** (auth check against the event's auth_events): under
//!   MSC4242 the wire-level `auth_events` field is gone; the equivalent
//!   check is "auth against state-before-event", which we derive from
//!   `prev_state_events` via `state_res::state_at_heads`.
//! - **Step 4** (auth check against state-at-event): removed under
//!   MSC4242 / state DAGs — step 3 subsumes it.
//! - **Step 5** (soft-fail check against current room state): every event,
//!   state or not, is auth-checked against `current_state` (synapse
//!   `_check_for_soft_fail`, which has no state-event exemption). Synapse's
//!   MSC4242 branch additionally resolves the event's own `prev_state_events`
//!   into that basis, in case the event's state is newer than the server's
//!   heads; here that is redundant — an event only reaches this step once its
//!   `prev_state_events` are held, and every held, accepted state event is a
//!   head or below one, so `current_state` already dominates the event's
//!   state-before. A soft-failed event is still persisted (Matrix soft-fail
//!   semantics) — the `soft_failed` flag on the persisted `Event` lets storage
//!   keep it out of client timelines.
//! - **Step 6** (state-set check): removed under MSC4242 / state DAGs.
//!
//! Local additions on top of the spec list: reference validation
//! (`validate::validate_references`) runs before the auth checks to
//! ensure the room exists and `prev_state_events` are well-formed.
//!
//! ## What `apply_pdu` mutates
//!
//! A dropped or retryable event (`Err(CoreError)`) does NOT mutate
//! `RoomCore`. A rejected event returns `Ok` with `rejected = true` and is
//! persisted, without FE/state mutation. On acceptance:
//! - **every accepted, non-soft-failed event** advances the timeline forward
//!   extremities (`forward_extremities`): the parents listed in the event's
//!   `prev_events` are removed and the event itself is inserted. This holds
//!   for state and non-state events alike — both sit in the timeline DAG. A
//!   soft-failed event is the exception: it is persisted but does NOT advance
//!   the timeline heads (Synapse parity, synapse#5269 / #5274).
//! - **state events** additionally advance the state forward extremities
//!   (parents in `prev_state_events` removed, the new event inserted), then
//!   recompute `current_state` by state-resolving across the new state-FE
//!   set. Mutation is committed atomically after every fallible call has
//!   succeeded. This holds **even when the state event is soft-failed**: per
//!   MSC4242 (and synapse's `_calculate_new_state_dag_extremities`) every
//!   accepted state event is a state-DAG head, so peers filling their state
//!   DAG from ours still see it — soft-fail only withholds it from clients
//!   and from the timeline heads.
//! - **non-state events** run the soft-fail check against the existing
//!   `current_state` (which they do not change); only if the event is not
//!   soft-failed do the timeline heads advance.

use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;

use neutrino_event::event_builder::EventBuilder;
use neutrino_event::{Event, FormatError, RoomVersion};
use ruma::{EventId, OwnedEventId, OwnedRoomId, OwnedUserId};
use serde_json::Value;

use crate::auth_events::calculate_auth_events;
use crate::auth_rules::check_auth_rules;
use crate::provider::StateProvider;
use crate::state_res;
use crate::validate;
use crate::{CoreError, ReferenceError, StateDelta, StateMap, StateResError};

/// Provider wrapper that transparently resolves a single `local_event` —
/// the event currently being applied — while delegating everything else to
/// the inner provider. Lets `apply_pdu` reuse the same `state_at_heads` /
/// `resolve_state` code paths whether the FE under consideration is an
/// already-persisted event or the not-yet-persisted local one.
struct ProviderWithLocal<'a> {
    inner: &'a dyn StateProvider,
    local_event: Arc<Event>,
}

impl StateProvider for ProviderWithLocal<'_> {
    fn get_event(&self, id: &EventId) -> Result<Option<Arc<Event>>, StateResError> {
        if id == self.local_event.event_id {
            // The local event is in-flight — by definition not rejected
            // yet (apply returns Err on hard-reject, never reaches this
            // resolver), so we hand it back as-is.
            return Ok(Some(self.local_event.clone()));
        }
        self.inner.get_event(id)
    }

    fn auth_chain(
        &self,
        seeds: &HashSet<OwnedEventId>,
    ) -> Result<HashSet<OwnedEventId>, StateResError> {
        // If the local event isn't among the seeds, the inner provider's
        // closure already covers everything — no need to think about the
        // local event at all.
        let local_id = &self.local_event.event_id;
        if !seeds.contains(local_id) {
            return self.inner.auth_chain(seeds);
        }
        // The local event's `auth_events` parents are all already-persisted
        // events (every event's auth chain is locally resolvable — project
        // invariant). Swap the local id out of the seed set for those parents
        // and let the inner provider's optimised impl walk the rest. Then add
        // the local event back to the result (the seeds-included property).
        let mut new_seeds: HashSet<OwnedEventId> =
            seeds.iter().filter(|id| *id != local_id).cloned().collect();
        for parent in &self.local_event.auth_events {
            new_seeds.insert(parent.clone());
        }
        let mut chain = self.inner.auth_chain(&new_seeds)?;
        chain.insert(local_id.clone());
        Ok(chain)
    }

    fn state_after(
        &self,
        event_id: &EventId,
    ) -> Result<Option<StateMap<OwnedEventId>>, StateResError> {
        // The in-flight local event isn't in the index yet — force the
        // recursive fallback for it (its `prev_state_events` are persisted and
        // do hit the index). Every other id delegates to the inner provider.
        if event_id == self.local_event.event_id {
            return Ok(None);
        }
        self.inner.state_after(event_id)
    }
}

/// Side-effects emitted by `RoomCore::apply_pdu`. The caller (storage and
/// federation layers) interprets them sequentially in emission order.
#[derive(Debug, Clone)]
pub enum Effect {
    /// Persist the event to storage. Whether the event was soft-failed is
    /// carried on the event itself (`Event.soft_failed`) — a soft-failed
    /// event passed reference + state-before auth but failed the soft-fail
    /// check against `current_state`; storage keeps it but it must not be
    /// relayed to clients (Matrix soft-fail semantics).
    Persist { event: Arc<Event> },
    /// Apply this delta to the persisted `current_state`. Emitted only when
    /// the accepted event is a state event. Each entry is keyed by
    /// `(event_type, state_key)`: `Some(id)` sets/replaces that key, `None`
    /// removes it. The delta — not a full map — is the difference between
    /// the old current state and the recomputed one; for a locally-accepted
    /// state event on a linear DAG it is a single `Some` entry (the event's
    /// own key), but a federation state-merge may set or remove several keys
    /// at once.
    UpdateCurrentState(StateDelta),
}

/// Per-room state machine state: the two head-sets of the room's DAGs and
/// the current resolved state. `apply_pdu` mutates all three as it accepts
/// events.
///
/// - `forward_extremities` — timeline-DAG heads (events not yet referenced
///   by any event's `prev_events`). Every accepted, non-soft-failed event
///   advances this, state and non-state alike, because every such event sits
///   in the timeline DAG. (A soft-failed event is persisted but never becomes
///   a head — see `apply_pdu`.) This is the set a locally-originated event draws
///   its `prev_events` from.
/// - `state_forward_extremities` — state-DAG heads (state events not yet
///   referenced by any `prev_state_events`). Only state events advance it.
///   A locally-originated event draws its `prev_state_events` from here.
///
/// The two sets diverge: a non-state event references a state event via
/// `prev_events` (dropping it from the timeline heads) without referencing
/// it via `prev_state_events` (so it stays a state head). They are tracked
/// separately for exactly that reason.
///
/// Cheap to clone — events are `Arc`-shared. State groups are deferred per
/// the project plan; until they land, `current_state` is materialised
/// directly as `StateMap<Arc<Event>>` for fast auth-check lookups.
#[derive(Debug, Clone)]
pub struct RoomCore {
    pub(crate) room_id: OwnedRoomId,
    pub(crate) version: Arc<RoomVersion>,
    pub(crate) forward_extremities: BTreeSet<OwnedEventId>,
    pub(crate) state_forward_extremities: BTreeSet<OwnedEventId>,
    pub(crate) current_state: Arc<StateMap<Arc<Event>>>,
}

impl RoomCore {
    /// Create a fresh `RoomCore` for `room_id` under `version`. Starts with
    /// empty forward extremities and empty current_state — the first `apply_pdu`
    /// call is expected to be the room's create event.
    pub fn new(room_id: OwnedRoomId, version: Arc<RoomVersion>) -> Self {
        Self {
            room_id,
            version,
            forward_extremities: BTreeSet::new(),
            state_forward_extremities: BTreeSet::new(),
            current_state: Arc::new(StateMap::new()),
        }
    }

    /// Rebuild a `RoomCore` from state previously persisted to storage: the
    /// two head-sets and the resolved current state. Bootstraps a room's
    /// in-memory state machine on first access (e.g. after a restart) — the
    /// inverse of persisting `apply_pdu`'s effects. `timeline_fes` are the
    /// timeline-DAG heads (`forward_extremities`), `state_fes` the state-DAG
    /// heads (`state_forward_extremities`).
    pub fn hydrate(
        room_id: OwnedRoomId,
        version: Arc<RoomVersion>,
        timeline_fes: BTreeSet<OwnedEventId>,
        state_fes: BTreeSet<OwnedEventId>,
        current_state: StateMap<Arc<Event>>,
    ) -> Self {
        Self {
            room_id,
            version,
            forward_extremities: timeline_fes,
            state_forward_extremities: state_fes,
            current_state: Arc::new(current_state),
        }
    }

    /// The version of the room this state machine is tracking
    pub fn version(&self) -> &Arc<RoomVersion> {
        &self.version
    }

    /// The room this state machine is tracking.
    pub fn room_id(&self) -> &ruma::RoomId {
        &self.room_id
    }

    /// Current forward extremities of the timeline DAG (the events a new
    /// local event would list in its `prev_events`). Read-only view;
    /// mutation is the exclusive responsibility of `apply_pdu`.
    pub fn forward_extremities(&self) -> &BTreeSet<OwnedEventId> {
        &self.forward_extremities
    }

    /// Current forward extremities of the state DAG (the events a new local
    /// event would list in its `prev_state_events`). Read-only view;
    /// mutation is the exclusive responsibility of `apply_pdu`.
    pub fn state_forward_extremities(&self) -> &BTreeSet<OwnedEventId> {
        &self.state_forward_extremities
    }

    /// Current resolved state. Read-only; mutate only through `apply_pdu`.
    pub fn current_state(&self) -> &Arc<StateMap<Arc<Event>>> {
        &self.current_state
    }

    /// Build a locally-originated event sitting on the room's current heads —
    /// all in memory. `prev_events` / `prev_state_events` come from the two
    /// head-sets. `state_key = None` builds a message event, `Some(_)` a state
    /// event. The result is ready to feed straight back into
    /// [`apply_pdu`](Self::apply_pdu) (or to persist as part of an initial
    /// batch) — `auth_events` are deliberately left empty here; `apply_pdu`
    /// computes and stamps them as the sole authority (see its docs).
    ///
    /// `signer` is `None` on a trusted network (events MUST NOT carry
    /// signatures there); the room's version comes from the core itself.
    pub fn build_local_event(
        &self,
        sender: OwnedUserId,
        event_type: String,
        state_key: Option<String>,
        content: Value,
        signer: Option<&Arc<neutrino_event::EventSigner>>,
    ) -> Result<Event, FormatError> {
        let prev_events: Vec<OwnedEventId> = self.forward_extremities.iter().cloned().collect();
        let mut prev_state_events: Vec<OwnedEventId> =
            self.state_forward_extremities.iter().cloned().collect();
        if event_type == "m.room.member"
            && let Some(id) = state_key
                .as_deref()
                .and_then(|t| self.out_of_band_member(t))
            && !prev_state_events.contains(id)
        {
            prev_state_events.push(id.clone());
        }
        let prev_content = state_key.as_ref().and_then(|sk| {
            self.current_state
                .get(&(event_type.clone(), sk.clone()))
                .map(|prev| serde_json::json!({ "prev_content": prev.content }))
        });
        let mut builder = EventBuilder::new(sender, event_type, self.version.clone())
            .room_id(self.room_id.clone())
            .content(content)
            .prev_events(prev_events)
            .prev_state_events(prev_state_events)
            .signer(signer.cloned());
        if let Some(sk) = state_key {
            builder = builder.state_key(sk);
        }
        if let Some(unsigned) = prev_content {
            builder = builder.unsigned(unsigned);
        }
        let event = builder.build()?;
        Ok(event)
    }

    /// MSC4242 out-of-band events: the current membership event of `target`
    /// when no user on `target`'s server is joined. A membership change for
    /// such a user MUST name it in `prev_state_events`.
    fn out_of_band_member(&self, target: &str) -> Option<&OwnedEventId> {
        let user = target.parse::<OwnedUserId>().ok()?;
        if crate::joined_servers(&self.current_state).contains(user.server_name()) {
            return None;
        }
        self.current_state
            .get(&("m.room.member".to_owned(), target.to_owned()))
            .map(|ev| &ev.event_id)
    }

    /// Integrate a single event into the room. Returns the list of effects
    /// (in emission order) the caller should process. On hard-reject paths
    /// returns `Err(CoreError)` and emits no effects — the event must not
    /// be persisted. If `event` is already persisted in `provider`, returns
    /// `Ok(vec![])` (idempotent no-op).
    ///
    /// This is the single integration path for both locally-originated events
    /// (built via [`build_local_event`](Self::build_local_event), then handed
    /// straight here) and PDUs received over federation — there is nothing
    /// "local" about an event once it has been built. The only caller-level
    /// distinction is what to do with the verdict: a locally-refused event is
    /// returned to the client as a 403 and discarded, whereas a federation
    /// PDU that is rejected is still persisted (`rejected = true`) so it can
    /// be referenced and is never re-requested.
    ///
    /// Three failure dispositions, distinguished so the caller can react:
    /// - **DROP** (`Err`, never persisted): the event is not a valid PDU —
    ///   `room_id` mismatch (a dispatch bug, not a verdict about the event)
    ///   or a `validate_pdu` failure classified
    ///   [`SemanticVerdict::Drop`](neutrino_event::SemanticVerdict) (size
    ///   limits, DAG fan-in caps, create rules). Wire events in this class
    ///   never get here — `from_wire` already refused to construct them.
    /// - **RETRY** (`Err`, caller backfills missing ancestry and re-applies):
    ///   `ReferenceError::PrevStateNotFound` / `UnknownRoom`,
    ///   `StateResError::MissingEvent`, or a storage fault. "We lack data",
    ///   not "the event is bad". See [`CoreError::is_retryable`].
    /// - **REJECT** (`Ok`, `event.rejected = true`, no FE/state mutation): the
    ///   event is present and evaluable but fails a rule — a state-independent
    ///   auth rule (rule 9 / 5.1 / 10.1–10.3, pre-classified by `from_wire`
    ///   as `Wire::Rejected`), auth against state-before-event, or a
    ///   `prev_state_events` entry that is itself rejected / not a state event
    ///   / in a different room (rejection cascades). The verdict is a
    ///   deterministic function of the event and its references, never of this
    ///   `RoomCore`'s in-memory state. Persisting (not dropping) these is what
    ///   lets a descendant's reference check terminate via the cascade instead
    ///   of gapfill-refetching the offender forever.
    ///
    /// **auth_events**: MSC4242 removes them from the wire, so `apply_pdu` is
    /// their sole authority — it computes them from state-before-event and
    /// stamps them onto the event before persisting. (For a locally-built
    /// event, state-before-event equals current_state, so the result matches
    /// what the builder would have computed; `build_local_event` therefore
    /// does not set them.)
    ///
    /// **Semantic validation happens at parse.** Both `Event` constructors
    /// classify: `EventBuilder::build()` errors on any `validate_pdu` failure
    /// (a malformed local event 400s before the pipeline), and `from_wire`
    /// returns `Wire::Rejected` (with `rejected = true` baked in) for a
    /// state-independent auth-rule failure, or `Err` for the drop class. So a
    /// pre-rejected event arriving here short-circuits to persist, and the
    /// `validate_pdu` re-run below is a backstop for hand-constructed
    /// `Event`s only. Wire-format checks (`parse_event`) are NOT re-run —
    /// they require the raw JSON bytes, which `Event` doesn't expose in
    /// structured form.
    ///
    /// Note: `apply_pdu` does NOT insert the event into `provider`. The caller
    /// is expected to honour `Effect::Persist` by writing through to storage
    /// (which doubles as the provider for subsequent `apply_pdu` calls).
    pub fn apply_pdu(
        &mut self,
        event: Event,
        provider: &dyn StateProvider,
    ) -> Result<Vec<Effect>, CoreError> {
        // DROP: room_id sanity. A RoomCore is per-room; an event whose
        // room_id doesn't match was dispatched to the wrong state machine —
        // a programming error, not a verdict about the event. Never persisted.
        if event.room_id != self.room_id {
            return Err(CoreError::RoomMismatch {
                expected: self.room_id.clone(),
                actual: event.room_id.clone(),
            });
        }

        let mut event = Arc::new(event);

        // Idempotency: if the event is already persisted, this room has
        // integrated it; re-running the pipeline would emit a duplicate
        // `Persist`. The persisted-check (not head-membership) is the real
        // question — federation re-sends the same PDU on every transaction
        // retry, and a re-delivered event is rarely still a head. For a
        // freshly-built local event this is a cheap miss.
        if provider.get_event(&event.event_id)?.is_some() {
            return Ok(Vec::new());
        }

        // Backstop for hand-constructed events only. Wire events arrive
        // pre-classified — `from_wire` returns `Wire::Rejected` with the flag
        // already set for a state-independent auth-rule failure — and local
        // events come from `EventBuilder::build`, which errors on any
        // `validate_pdu` failure. So this re-run fires only for an `Event`
        // assembled by hand; it applies the same classification `from_wire`
        // would have.
        if !event.rejected
            && let Err(e) = neutrino_event::validate::validate_pdu(&event, &self.version)
        {
            match neutrino_event::semantic_verdict(&e) {
                // Not a valid event (receipt-check 1): DROP, never persisted.
                neutrino_event::SemanticVerdict::Drop => return Err(e.into()),
                // State-independent auth rule: same REJECT as `Wire::Rejected`.
                neutrino_event::SemanticVerdict::Reject => {
                    Arc::make_mut(&mut event).rejected = true;
                }
            }
        }

        // REJECT (pre-classified at parse, or by the backstop above): the
        // verdict already rides the event. Establish only that the room
        // exists — the persist needs the room row (`events.room_id` FK), and
        // an unknown room stays RETRY until it lands — then persist.
        // Deliberately nothing else: a condemned event's ancestry is dead
        // weight (no reference walk, so no gapfill round-trips for it), and
        // the auth machinery never sees its malformed content. Persisted with
        // empty auth_events like the cascade branch below — rejected rows are
        // excluded from every state-res / auth-chain walk, so the field is
        // never read.
        if event.rejected {
            // Shared with validate_references so the "is the room grounded?"
            // check can't drift: an unfetched create stays RETRY (UnknownRoom),
            // a missing/rejected/malformed create is a terminal reject.
            validate::require_room_grounded(&event.room_id, provider)?;
            return Ok(vec![Effect::Persist { event }]);
        }

        // Reference validation, classified: a "bad reference" (rejected /
        // non-state / different-room prev_state, rejected create) is a REJECT
        // — persist the event marked rejected; rejection cascades. Everything
        // else (missing ancestry, lookup fault) is RETRY/DROP and propagates
        // as `Err`. The split is purely a function of the references, not of
        // this room's state.
        if let Err(ref_err) = validate::validate_references(&event, provider) {
            if is_reference_rejection(&ref_err) {
                Arc::make_mut(&mut event).rejected = true;
                return Ok(vec![Effect::Persist { event }]);
            }
            return Err(ref_err.into());
        }

        // Shared cache for state-before walks: state_before(event) and
        // (for state events) state_at_heads(new_fes) overlap heavily on the
        // old FEs' subgraphs. One cache amortises the duplicate work.
        let mut cache = state_res::StateBeforeCache::new();

        // Spec step 3: auth against state-before-event. A `MissingEvent`
        // here is RETRY (missing ancestry) and propagates as `Err`.
        let state_before_ids =
            state_res::state_at_heads(&event.prev_state_events, provider, &mut cache)?;
        let state_before_events = materialize_state(&state_before_ids, provider)?;

        // auth_events: apply_pdu is the sole authority (MSC4242 — never on the
        // wire). Computed from state-before-event and stamped before persist;
        // the provider's auth_chain walks it for future state resolution.
        let auth_events = calculate_auth_events(&event, &state_before_ids);
        Arc::make_mut(&mut event).auth_events = auth_events;

        // REJECT: auth against state-before-event fails. The event is present
        // and evaluable but unauthorized — persist it marked rejected, mutate
        // nothing. (Local callers read the flag and surface a 403 instead.)
        if check_auth_rules(&event, &state_before_events, provider).is_err() {
            Arc::make_mut(&mut event).rejected = true;
            return Ok(vec![Effect::Persist { event }]);
        }

        let is_state_event = event.state_key.is_some();
        if is_state_event {
            // State-event acceptance: compute new FEs + new current_state into
            // LOCAL bindings, only commit to `self` after every fallible call
            // has returned `Ok`. Atomic on the error path.
            //
            // The new event isn't in `provider` yet — wrap with
            // `ProviderWithLocal` so the existing `state_res` paths transparently
            // resolve `event.event_id` to the in-flight `event`.
            let wrapper = ProviderWithLocal {
                inner: provider,
                local_event: event.clone(),
            };

            let mut new_fes = self.state_forward_extremities.clone();
            for parent in &event.prev_state_events {
                new_fes.remove(parent);
            }
            new_fes.insert(event.event_id.clone());

            let new_fes_slice: Vec<OwnedEventId> = new_fes.iter().cloned().collect();
            let new_current_ids = state_res::state_at_heads(&new_fes_slice, &wrapper, &mut cache)?;
            let new_current_events = materialize_state(&new_current_ids, &wrapper)?;

            // Spec step 5: soft-fail against the current state *before* this
            // event (synapse `_check_for_soft_fail`; no state-event exemption).
            // The event's `prev_state_events` are held (else RETRY above) and
            // every held accepted state event is a head or below one, so
            // `current_state` already dominates the event's state-before —
            // a ban that postdates the event's stale state is in it. If the
            // event sits exactly on our heads this is the step-3 check again
            // and passes trivially.
            let soft_failed = check_auth_rules(&event, &self.current_state, provider).is_err();

            // Timeline heads advance too — a state event sits in the timeline
            // DAG like any other event — unless soft-failed: a soft-failed
            // event must not become a forward extremity nor drop the parents
            // it references (same rule as the non-state branch below). Pure;
            // computed before the commit.
            let new_timeline_fes = if soft_failed {
                self.forward_extremities.clone()
            } else {
                self.next_forward_extremities(&event)
            };

            // Delta between the old current state and the recomputed one,
            // computed before we overwrite `self.current_state`. This is what
            // the persist layer applies — see `Effect::UpdateCurrentState`.
            let delta = current_state_delta(&self.current_state, &new_current_ids);

            // Commit. All fallible work above is done.
            self.forward_extremities = new_timeline_fes;
            self.state_forward_extremities = new_fes;
            self.current_state = Arc::new(new_current_events);

            // A soft-failed state event still advanced the *state* heads and
            // recomputed current_state above (MSC4242: it is part of the state
            // DAG and peers must be able to fetch it), but is stamped so
            // storage keeps it out of client timelines and the actor does not
            // relay it. It will normally have lost state resolution to
            // whatever made it fail (a ban), leaving the delta empty.
            //
            // An accepted state event may also *lose* state resolution without
            // soft-failing — a conflicting event already in the resolved set
            // wins its (type, state_key), so current_state is unchanged and
            // the delta is empty. In either case emit `Persist` alone: the FE
            // advance rides on the committed RoomCore mutation, not on the
            // effects.
            if soft_failed {
                Arc::make_mut(&mut event).soft_failed = true;
            }
            let mut effects = vec![Effect::Persist { event }];
            if !delta.is_empty() {
                effects.push(Effect::UpdateCurrentState(delta));
            }
            Ok(effects)
        } else {
            // Spec step 5: soft-fail against current_state. A non-state event's
            // `prev_state_events` grounded below our heads (or it would be
            // RETRY), so current_state already dominates its state-before —
            // no need for the merged basis the state branch uses.
            let soft_failed = check_auth_rules(&event, &self.current_state, provider).is_err();

            // Non-state events don't touch the state DAG or current_state, but
            // an *accepted* one extends the timeline DAG — advance the timeline
            // heads. A SOFT-FAILED event does NOT: it is persisted and sits in
            // the DAG, but it must not become a forward extremity and must not
            // drop the parents it references from the head-set. Otherwise a
            // locally-originated event would draw its `prev_events` from a
            // soft-failed event — exactly what soft-fail exists to prevent —
            // and the referenced extremity would leak. The parent extremities
            // are cleared only later, when a non-soft-failed successor that
            // references this event arrives. (Synapse parity: matrix-org/
            // synapse#5269, fixed by #5274.)
            if !soft_failed {
                self.forward_extremities = self.next_forward_extremities(&event);
            }

            // Stamp the verdict onto the event so it persists with the row
            // (the `soft_failed` column). The `Arc` is unique on this branch —
            // created at the top of `apply_pdu`, not cloned here — so
            // `make_mut` mutates in place without copying.
            if soft_failed {
                Arc::make_mut(&mut event).soft_failed = true;
            }

            Ok(vec![Effect::Persist { event }])
        }
    }

    /// Timeline forward extremities after accepting `event`: drop the
    /// parents it lists in `prev_events`, insert the event itself. Pure —
    /// the caller commits the result to `self` only once all fallible work
    /// has succeeded.
    fn next_forward_extremities(&self, event: &Event) -> BTreeSet<OwnedEventId> {
        let mut fes = self.forward_extremities.clone();
        for parent in &event.prev_events {
            fes.remove(parent);
        }
        fes.insert(event.event_id.clone());
        fes
    }
}

/// Classify a [`ReferenceError`] as a REJECT (the referenced data is present
/// but bad — persist the event marked rejected; rejection cascades) versus a
/// RETRY/DROP (missing ancestry or a lookup fault, which propagates as `Err`).
/// The decision is a deterministic function of the event's references, never
/// of any `RoomCore`'s in-memory state.
fn is_reference_rejection(err: &ReferenceError) -> bool {
    matches!(
        err,
        ReferenceError::PrevStateRejected(_)
            | ReferenceError::PrevStateNotStateEvent(_)
            | ReferenceError::PrevStateDifferentRoom(_)
            | ReferenceError::RoomRejected(_)
            | ReferenceError::RoomTypeMismatch(_)
    )
}

/// Materialise a `StateMap<OwnedEventId>` into a `StateMap<Arc<Event>>` by
/// looking up each event_id in `provider`. The error case is unreachable in
/// practice — every id here came out of `state_res::state_at_heads` /
/// `resolve_state`, which already demanded the same provider to resolve
/// them. We surface `MissingEvent` rather than panicking because corruption
/// is recoverable as an error; a panic would tear down the whole apply
/// pipeline.
fn materialize_state(
    ids: &StateMap<OwnedEventId>,
    provider: &dyn StateProvider,
) -> Result<StateMap<Arc<Event>>, CoreError> {
    let mut out = StateMap::new();
    for (key, id) in ids {
        let info = provider
            .get_event(id)?
            .ok_or_else(|| CoreError::StateRes(StateResError::MissingEvent(id.clone())))?;
        out.insert(key.clone(), info);
    }
    Ok(out)
}

/// Diff the old current state against the recomputed one, producing the
/// minimal set of changes (see [`StateDelta`]). A key whose pointer changed
/// or is newly present maps to `Some(new_id)`; a key present in `old` but
/// absent from `new` maps to `None` (removal). Keys whose pointer is
/// unchanged are omitted.
fn current_state_delta(old: &StateMap<Arc<Event>>, new: &StateMap<OwnedEventId>) -> StateDelta {
    let mut delta = StateDelta::new();
    for (key, new_id) in new {
        if old.get(key).map(|e| &e.event_id) != Some(new_id) {
            delta.insert(key.clone(), Some(new_id.clone()));
        }
    }
    for key in old.keys() {
        if !new.contains_key(key) {
            delta.insert(key.clone(), None);
        }
    }
    delta
}

#[cfg(test)]
mod tests;
