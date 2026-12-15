//! State resolution v2.1 (v12).
//!
//! This module composes a `StateMap<OwnedEventId>` from a list of input state
//! maps (state-after each of an event's `prev_state_events`, or state-after
//! each forward extremity when computing current state). Under MSC4242 the
//! input shape is smaller and well-defined; the algorithm itself is unchanged
//! from synapse `state/v2.py`, modulo two v12 deltas:
//!
//! - The full conflicted set includes the **conflicted state subgraph** —
//!   the events on `auth_events` paths between any pair of conflicted state
//!   events, endpoints included. v2 didn't have this.
//! - Iterative auth checks pass 1 starts from the **empty state**, not from
//!   the unconflicted state. v2 started from unconflicted.
//!
//! The pipeline is the reverse-topological power sort, the iterative auth
//! checks loop, mainline ordering, and IAC pass 2, all wrapped by the
//! `resolve_state` top-level entry point.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::sync::Arc;

use ruma::{EventId, OwnedEventId};

use crate::auth_events::auth_event_keys;
use crate::auth_rules::{AuthContext, check_auth_rules};
use crate::provider::StateProvider;
use crate::{Event, StateMap, StateResError};

// ----------------- separate -----------------

/// Output of `separate`: state map keys partitioned into those everybody
/// agrees on and those that differ.
#[derive(Debug, Default)]
pub struct Separated {
    /// Keys present with the **same value** in every input state set.
    pub unconflicted: StateMap<OwnedEventId>,
    /// Keys with differing values, or absent from at least one input. The
    /// value set is every distinct `OwnedEventId` that appears at that key
    /// across the input state sets.
    pub conflicted: HashMap<(String, String), HashSet<OwnedEventId>>,
}

/// Split the input state maps into unconflicted and conflicted portions.
///
/// A key is **unconflicted** iff every input state set carries that key and
/// the value is identical across all of them. A key is **conflicted** if it
/// is missing from at least one input set OR the values differ. Conflicted
/// values are collected into a `HashSet<OwnedEventId>` for downstream
/// processing.
///
/// Pure function, allocation only. Matches synapse `state/v2.py::_separate`.
pub fn separate(state_sets: &[&StateMap<OwnedEventId>]) -> Separated {
    let mut out = Separated::default();
    if state_sets.is_empty() {
        return out;
    }

    let mut all_keys: HashSet<(String, String)> = HashSet::new();
    for set in state_sets {
        for key in set.keys() {
            all_keys.insert(key.clone());
        }
    }

    for key in all_keys {
        let mut values: HashSet<OwnedEventId> = HashSet::new();
        let mut present_in_all = true;
        for set in state_sets {
            match set.get(&key) {
                Some(v) => {
                    values.insert(v.clone());
                }
                None => present_in_all = false,
            }
        }
        if present_in_all && values.len() == 1 {
            let v = values.into_iter().next().expect("len == 1");
            out.unconflicted.insert(key, v);
        } else {
            out.conflicted.insert(key, values);
        }
    }
    out
}

// ----------------- conflicted_subgraph -----------------

/// v12 (state-res v2.1) addition: the **conflicted state subgraph** — the
/// union of all `auth_events` paths between any pair of events in `seeds`,
/// endpoints included. Spec v12 §state resolution: "The union of all such
/// paths between any pair of events in the conflicted state set (including
/// endpoints) forms a subgraph of the original `auth_event` graph, called
/// the _conflicted state subgraph_." The seeds themselves are always in the
/// output, even when no path connects them — synapse parity (`state/v2.py`
/// unions the conflicted events into the subgraph unconditionally).
///
/// Computed as backwards ∩ forwards reachability, mirroring synapse
/// (`state/v2.py::_get_auth_chain_difference`'s
/// `backwards_conflicted_set.intersection(forwards_conflicted_set)`):
/// `provider.auth_chain` gives the backwards closure of the seeds; a forward
/// walk from the seeds along reversed auth edges *within that closure* then
/// keeps exactly the events that both descend from a seed and are an
/// ancestor of one. Restricting the forward walk to the closure loses
/// nothing — every node on a seed⇒seed path is an ancestor of the
/// descendant endpoint, so the whole path lies inside the closure.
///
/// `seeds` is the union of all event IDs across the conflicted values
/// produced by `separate`.
pub fn conflicted_subgraph(
    seeds: &HashSet<OwnedEventId>,
    provider: &dyn StateProvider,
) -> Result<HashSet<OwnedEventId>, StateResError> {
    let backwards = provider.auth_chain(seeds)?;

    // Reversed auth edges within the backwards closure: parent → children.
    // The closure is transitively complete, so every auth parent of a member
    // is itself a member — no membership filter needed on the edge target.
    let mut children_of: HashMap<OwnedEventId, Vec<OwnedEventId>> = HashMap::new();
    for id in &backwards {
        let event = provider
            .get_event(id)?
            .ok_or_else(|| StateResError::MissingEvent(id.clone()))?;
        for parent in &event.auth_events {
            children_of
                .entry(parent.clone())
                .or_default()
                .push(id.clone());
        }
    }

    // Forward walk from the seeds: everything reached descends from a seed
    // (by construction) and is an ancestor of one (it's in `backwards`) —
    // i.e. it lies on a path between two conflicted events.
    let mut subgraph: HashSet<OwnedEventId> = seeds.clone();
    let mut stack: Vec<OwnedEventId> = seeds.iter().cloned().collect();
    while let Some(id) = stack.pop() {
        let Some(children) = children_of.get(&id) else {
            continue;
        };
        for child in children {
            if subgraph.insert(child.clone()) {
                stack.push(child.clone());
            }
        }
    }
    Ok(subgraph)
}

// ----------------- auth_chain_difference -----------------

/// Events that appear in *some* but not *all* auth chains across the input
/// state sets — i.e. `(∪ chains) \ (∩ chains)` where each chain is the
/// transitive backwards closure of an entire state set via
/// `provider.auth_chain`.
///
/// This is the v2 quantity (synapse `_get_auth_chain_difference`); the v2.1
/// conflicted subgraph is a *separate* set computed by `conflicted_subgraph`.
/// `resolve_state` unions them.
///
/// One state set or zero state sets produces the empty set (no disagreement
/// to surface).
pub fn auth_chain_difference(
    state_sets: &[&StateMap<OwnedEventId>],
    provider: &dyn StateProvider,
) -> Result<HashSet<OwnedEventId>, StateResError> {
    if state_sets.len() < 2 {
        return Ok(HashSet::new());
    }

    let chains: Vec<HashSet<OwnedEventId>> = state_sets
        .iter()
        .map(|set| {
            let seeds: HashSet<OwnedEventId> = set.values().cloned().collect();
            provider.auth_chain(&seeds)
        })
        .collect::<Result<_, _>>()?;

    let union: HashSet<OwnedEventId> = chains.iter().flatten().cloned().collect();
    let mut intersection = chains[0].clone();
    for c in chains.iter().skip(1) {
        intersection = intersection.intersection(c).cloned().collect();
    }
    Ok(union.difference(&intersection).cloned().collect())
}

// ----------------- power_of_sender -----------------

/// Effective power level of `event.sender` *at the time of `event`*, computed
/// by inspecting `event.auth_events` directly (spec v12 state-res §reverse
/// topological power ordering: "looking at their respective `auth_event`s").
///
/// Synapse parity (`state/v2.py::_get_power_level_for_sender`):
/// - Walk `event.auth_events`; pick out the create event and the latest
///   `m.room.power_levels` event referenced directly.
/// - If a PL event is found, use it. If no PL is found but a create event is,
///   the only signal is creator-set membership → `i64::MAX` for creators,
///   `0` for non-creators (no PL ⇒ `users_default` is 0).
/// - If neither create nor PL is found (an invariant violation by the caller —
///   our `calculate_auth_events` always emits a create reference for
///   non-create events), return `0`.
///
/// `m.room.create` events have no `auth_events` and are authored by the
/// creator → MAX.
///
/// Reuses `AuthContext` so creator detection (sender + `additional_creators`)
/// and PL parsing stay defined in exactly one place.
pub fn power_of_sender(event: &Event, provider: &dyn StateProvider) -> Result<i64, StateResError> {
    if event.event_type == "m.room.create" {
        return Ok(i64::MAX);
    }

    let mut state: StateMap<Arc<Event>> = HashMap::new();
    for aid in &event.auth_events {
        let info = provider
            .get_event(aid)?
            .ok_or_else(|| StateResError::MissingEvent(aid.clone()))?;
        if info.rejected {
            continue;
        }
        match info.event_type.as_str() {
            "m.room.create" => {
                state.insert(("m.room.create".to_owned(), String::new()), info);
            }
            "m.room.power_levels" => {
                state.insert(("m.room.power_levels".to_owned(), String::new()), info);
            }
            _ => {}
        }
    }

    // AuthContext resolves the create event itself (v12 excludes it from
    // auth_events, so it may be absent from the mini-state built above) —
    // deriving it from the room_id and fetching via the provider.
    let ctx = AuthContext::new(&event.room_id, &state, provider)?;
    Ok(ctx.user_power(&event.sender))
}

// ----------------- reverse_topological_power_sort -----------------

/// Reverse-topological power sort over the auth subgraph induced by `events`.
///
/// Output order: parents (events others depend on via `auth_events`) come
/// before their dependents. Ties broken by **higher power first**, then by
/// **lower `origin_server_ts`**, then by **lower `event_id`** — matching
/// synapse `state/v2.py::_reverse_topological_power_sort`'s heap key
/// `(-power_level, origin_server_ts, event_id)`.
///
/// Outdegree-restricted Kahn's: `outdegree(e) = |e.auth_events ∩ events|`. The
/// algorithm short-circuits if a cycle traps any subset — surfaced as a
/// shorter-than-input output rather than an error (cycles can't form in a
/// hash-derived auth chain, so this is a defensive observation, not a path
/// the caller is expected to hit).
pub fn reverse_topological_power_sort(
    events: &HashSet<OwnedEventId>,
    provider: &dyn StateProvider,
) -> Result<Vec<OwnedEventId>, StateResError> {
    if events.is_empty() {
        return Ok(Vec::new());
    }

    // Resolve each input event and its power once.
    let mut event_map: HashMap<OwnedEventId, Arc<Event>> = HashMap::with_capacity(events.len());
    let mut event_to_pl: HashMap<OwnedEventId, i64> = HashMap::with_capacity(events.len());
    for eid in events {
        let info = provider
            .get_event(eid)?
            .ok_or_else(|| StateResError::MissingEvent(eid.clone()))?;
        let pl = power_of_sender(&info, provider)?;
        event_map.insert(eid.clone(), info);
        event_to_pl.insert(eid.clone(), pl);
    }

    // outdegree[e] = how many of e.auth_events are in `events`.
    // children_of[p] = events e where p ∈ e.auth_events ∩ events.
    let mut outdegree: HashMap<OwnedEventId, usize> = HashMap::with_capacity(events.len());
    let mut children_of: HashMap<OwnedEventId, Vec<OwnedEventId>> = HashMap::new();
    for eid in events {
        let ev = &event_map[eid];
        let mut deg = 0usize;
        for parent in &ev.auth_events {
            if events.contains(parent) {
                deg += 1;
                children_of
                    .entry(parent.clone())
                    .or_default()
                    .push(eid.clone());
            }
        }
        outdegree.insert(eid.clone(), deg);
    }

    // Max-heap on (power, Reverse(ts), Reverse(event_id)) → pop yields
    // (highest power, lowest ts, lowest event_id). Synapse equivalent is a
    // min-heap on (-power, ts, event_id).
    type Key = (i64, Reverse<u64>, Reverse<OwnedEventId>);
    let mut heap: BinaryHeap<Key> = BinaryHeap::new();
    let key_for = |eid: &OwnedEventId, event_map: &HashMap<OwnedEventId, Arc<Event>>| -> Key {
        let ev = &event_map[eid];
        (
            event_to_pl[eid],
            Reverse(ev.origin_server_ts),
            Reverse(eid.clone()),
        )
    };
    for eid in events {
        if outdegree[eid] == 0 {
            heap.push(key_for(eid, &event_map));
        }
    }

    let mut sorted = Vec::with_capacity(events.len());
    while let Some((_, _, Reverse(eid))) = heap.pop() {
        if let Some(child_list) = children_of.get(&eid) {
            for child in child_list {
                let deg = outdegree
                    .get_mut(child)
                    .expect("child registered during outdegree pass");
                *deg -= 1;
                if *deg == 0 {
                    heap.push(key_for(child, &event_map));
                }
            }
        }
        sorted.push(eid);
    }
    Ok(sorted)
}

// ----------------- iterative_auth_checks -----------------

/// IAC: walk `sorted` in order, accept-or-reject each event against an
/// `auth_events` map built from the event's own `auth_events` overlaid with
/// the current `resolved` state for keys the event needs (`auth_event_keys`).
///
/// Synapse parity (`state/v2.py::_iterative_auth_checks`):
/// 1. Build per-event auth map from `event.auth_events` (skipping rejected).
/// 2. Overlay entries from `resolved` for each key in
///    `auth_events::auth_event_keys(event)` — earlier accepted events in this
///    pass override the as-shipped auth_events. This is the iterative step.
/// 3. Skip events the provider has pre-marked rejected.
/// 4. Run `check_auth_rules`; on `Ok`, write the event into `resolved` if it's
///    a state event. Message events leave `resolved` unchanged.
///
/// `initial_state` is **empty** for v12 IAC pass 1 (v2.1 divergence), passed
/// through unchanged for IAC pass 2. This function is agnostic to
/// which pass is running.
///
/// **Caller contract**: every event_id reachable from this run — every entry
/// in `sorted`, every id in their `event.auth_events`, and every value in
/// `initial_state` — must be in `provider`. A missing lookup raises
/// `StateResError::MissingEvent`. In particular: if `initial_state` is
/// not empty (i.e. IAC pass 2), the caller must ensure every
/// value in it is provider-known. Pass 1 sidesteps this by passing
/// `StateMap::new()`.
pub fn iterative_auth_checks(
    sorted: &[OwnedEventId],
    initial_state: StateMap<OwnedEventId>,
    provider: &dyn StateProvider,
) -> Result<StateMap<OwnedEventId>, StateResError> {
    let mut resolved = initial_state;

    // The room's create event is the same for every event in this run (state-
    // res is per-room) but v12 keeps create out of `auth_events`, so the auth
    // map built below never carries it and each `AuthContext` would otherwise
    // re-derive + re-fetch it. Resolve it once and seed it into every auth map;
    // `AuthContext` still resolves create itself when this misses, so the seed
    // is a pure optimisation, not a correctness dependency.
    let mut create: Option<Arc<Event>> = None;

    for eid in sorted {
        let info = provider
            .get_event(eid)?
            .ok_or_else(|| StateResError::MissingEvent(eid.clone()))?;
        if info.rejected {
            continue;
        }
        let event = info;

        if create.is_none()
            && let Some(create_id) = crate::validate::derive_create_event_id(&event.room_id)
        {
            create = provider.get_event(&create_id)?;
        }

        let mut auth_map: StateMap<Arc<Event>> = HashMap::new();
        for aid in &event.auth_events {
            let parent = provider
                .get_event(aid)?
                .ok_or_else(|| StateResError::MissingEvent(aid.clone()))?;
            if parent.rejected {
                continue;
            }
            // calculate_auth_events only selects state events into auth_events;
            // a None state_key here means upstream (storage or calculate_auth_events)
            // produced a malformed auth chain. Surface loudly rather than
            // inserting under `(type, "")` and masking the corruption.
            let sk = parent
                .state_key
                .clone()
                .expect("auth_events entries are state events (state_key present)");
            let key = (parent.event_type.clone(), sk);
            auth_map.insert(key, parent);
        }

        // Iterative step: overlay resolved-state entries for the keys this
        // event actually consults.
        for key in auth_event_keys(&event) {
            if let Some(rs_id) = resolved.get(&key) {
                let rs_info = provider
                    .get_event(rs_id)?
                    .ok_or_else(|| StateResError::MissingEvent(rs_id.clone()))?;
                if !rs_info.rejected {
                    auth_map.insert(key, rs_info);
                }
            }
        }

        if let Some(create) = &create {
            auth_map
                .entry(("m.room.create".to_owned(), String::new()))
                .or_insert_with(|| create.clone());
        }

        if check_auth_rules(&event, &auth_map, provider).is_ok()
            && let Some(sk) = &event.state_key
        {
            resolved.insert((event.event_type.clone(), sk.clone()), eid.clone());
        }
    }

    Ok(resolved)
}

// ----------------- is_power_event / split_power_events -----------------

/// Whether `event` is a "power event" — one of the event types that affects
/// the room's power structure and therefore goes through the
/// reverse-topological power sort in `resolve_state`. The complement set
/// (non-power events) goes through mainline ordering.
///
/// Per spec v12 §state resolution + MSC4242 author guidance, the power-event
/// set is:
/// - `m.room.create` (creator membership is a power source — v12 addition
///   over v2.0's predicate set; non-default-creator demotion requires this).
/// - `m.room.join_rules` (state_key `""`).
/// - `m.room.power_levels` (state_key `""`).
/// - `m.room.member` with `content.membership` ∈ {`leave`, `ban`} AND
///   `sender != state_key` (i.e. kicks and bans — self-leaves, joins,
///   invites, and knocks are not power events).
pub fn is_power_event(event: &Event) -> bool {
    match event.event_type.as_str() {
        "m.room.create" => true,
        "m.room.join_rules" | "m.room.power_levels" => event.state_key.as_deref() == Some(""),
        "m.room.member" => {
            let Some(state_key) = event.state_key.as_deref() else {
                return false;
            };
            if event.sender.as_str() == state_key {
                return false;
            }
            let content: serde_json::Value =
                serde_json::from_str(event.content.get()).unwrap_or(serde_json::Value::Null);
            let membership = content.get("membership").and_then(|v| v.as_str());
            matches!(membership, Some("leave") | Some("ban"))
        }
        _ => false,
    }
}

/// Partition `events` into `(power, non_power)` using `is_power_event`.
/// Every id must resolve through the provider; missing ids → `MissingEvent`.
pub fn split_power_events(
    events: &HashSet<OwnedEventId>,
    provider: &dyn StateProvider,
) -> Result<(HashSet<OwnedEventId>, HashSet<OwnedEventId>), StateResError> {
    let mut power = HashSet::new();
    let mut non_power = HashSet::new();
    for eid in events {
        let info = provider
            .get_event(eid)?
            .ok_or_else(|| StateResError::MissingEvent(eid.clone()))?;
        if is_power_event(&info) {
            power.insert(eid.clone());
        } else {
            non_power.insert(eid.clone());
        }
    }
    Ok((power, non_power))
}

/// Step 1 of the v2 algorithm: the set of events that go through the
/// reverse-topological power sort.
///
/// Spec v11/v12 §state resolution step 1: "Select the set X of all power events
/// that appear in the full conflicted set. For each such power event P, enlarge
/// X by adding the events in the auth chain of P which also belong to the full
/// conflicted set." Synapse parity: `_add_event_and_auth_chain_to_graph` walks
/// each power event's `auth_events` and pulls in any ancestor that is in the
/// full conflicted set.
///
/// The complement (`full_conflicted \ <this set>`) is what `resolve_state`
/// hands to the mainline sort in step 3 — so this enlargement is *not* a
/// no-op: it moves the conflicted auth-chain ancestors of power events (e.g. a
/// contested membership a power_levels event depends on) out of the mainline
/// pass and into the power-ordered pass, where the spec requires them.
fn power_sort_set(
    full_conflicted: &HashSet<OwnedEventId>,
    provider: &dyn StateProvider,
) -> Result<HashSet<OwnedEventId>, StateResError> {
    let (power_seed, _) = split_power_events(full_conflicted, provider)?;
    if power_seed.is_empty() {
        return Ok(power_seed);
    }
    // `auth_chain` returns the transitive backwards closure including the
    // seeds; intersecting with `full_conflicted` keeps the power events plus
    // their in-conflict auth-chain ancestors and drops everything else.
    let closure = provider.auth_chain(&power_seed)?;
    Ok(closure.intersection(full_conflicted).cloned().collect())
}

// ----------------- mainline -----------------

/// Walk the m.room.power_levels chain backwards starting at `seed_pl_id`.
///
/// **Caller contract**: `seed_pl_id`, if `Some`, MUST reference an
/// `m.room.power_levels` event with `state_key == ""` (the canonical PL
/// state-key). The function does not verify this — it pushes `seed_pl_id`
/// onto the chain unconditionally and walks `auth_events` from there. A
/// non-PL seed produces a meaningless chain that breaks `mainline_position`
/// indexing downstream. In practice `resolve_state` produces the seed via
/// `after_pass_1.get(("m.room.power_levels", ""))`, which IAC only writes
/// for accepted PL events; external callers must enforce this themselves.
///
/// Each step inspects the current PL's `auth_events` for a parent PL
/// reference. Returns `[current_pl, prev_pl, prev_prev_pl, ...]` head-first
/// (most recent first), terminating when a PL has no PL ancestor in its
/// auth_events.
///
/// `None` seed → empty mainline. A `None` here is normal: it means IAC pass 1
/// produced no PL in the resolved state (e.g. the room has never set
/// power_levels). The mainline-position function treats every event as
/// "depth == 0" in that case (all equal, ts/id tiebreak only).
///
/// The walk is **transitive** across PLs (PL → prev PL → prev-prev PL) but
/// performs only a **single linear scan** of each PL's `auth_events` vec
/// looking for a PL parent — first-match-wins. No transitive walk inside a
/// single PL's auth_events (we never look at a non-PL parent's own
/// auth_events while building the mainline).
///
/// Synapse parity: `state/v2.py::_get_mainline_chain`.
pub fn mainline(
    seed_pl_id: Option<OwnedEventId>,
    provider: &dyn StateProvider,
) -> Result<Vec<OwnedEventId>, StateResError> {
    let mut chain = Vec::new();
    let mut current = seed_pl_id;
    while let Some(pl_id) = current {
        chain.push(pl_id.clone());
        let info = provider
            .get_event(&pl_id)?
            .ok_or_else(|| StateResError::MissingEvent(pl_id.clone()))?;
        // Find the previous PL in this PL's auth_events. Single-step lookup
        // (no transitive walk): under MSC4242 v12, `calculate_auth_events`
        // emits the immediately-prior PL directly in `auth_events`.
        let mut next: Option<OwnedEventId> = None;
        for aid in &info.auth_events {
            let parent = provider
                .get_event(aid)?
                .ok_or_else(|| StateResError::MissingEvent(aid.clone()))?;
            if parent.rejected {
                continue;
            }
            if parent.event_type == "m.room.power_levels" && parent.state_key.as_deref() == Some("")
            {
                next = Some(aid.clone());
                break;
            }
        }
        current = next;
    }
    Ok(chain)
}

// ----------------- mainline_position -----------------

/// Mainline depth of `event_id`: the index in `mainline_map` of the nearest
/// PL ancestor reachable from `event_id` through its `auth_events` chain.
/// `mainline_map` indexes the mainline oldest→newest with a 1-based offset
/// (oldest PL → 1, newest PL → `mainline_len`), so a LARGER index = closer to
/// the resolved PL and sorts LATER (wins last-write-wins in IAC pass 2).
///
/// If no PL ancestor is found (or the closest PL isn't in the mainline),
/// returns `0` — strictly below every in-mainline index, so such events sort
/// FIRST among non-power events. Synapse parity:
/// `state/v2.py::_get_mainline_depth` (the `return 0` default, reserved by the
/// 1-based mainline indexing).
///
/// The walk follows each event's `m.room.power_levels` reference in
/// `auth_events`, recursing into that PL's own auth_events if its id isn't
/// in `mainline_map`. Visited set guards against cycles (which can't form
/// in a hash-derived auth chain, but the defence is cheap).
pub fn mainline_position(
    event_id: &OwnedEventId,
    mainline_map: &HashMap<OwnedEventId, usize>,
    provider: &dyn StateProvider,
) -> Result<usize, StateResError> {
    let mut current = event_id.clone();
    let mut visited: HashSet<OwnedEventId> = HashSet::new();
    loop {
        if let Some(&depth) = mainline_map.get(&current) {
            return Ok(depth);
        }
        if !visited.insert(current.clone()) {
            // Defensive cycle break — shouldn't trigger under hash-derived ids.
            return Ok(0);
        }
        let info = provider
            .get_event(&current)?
            .ok_or_else(|| StateResError::MissingEvent(current.clone()))?;
        let mut next: Option<OwnedEventId> = None;
        for aid in &info.auth_events {
            let parent = provider
                .get_event(aid)?
                .ok_or_else(|| StateResError::MissingEvent(aid.clone()))?;
            if parent.rejected {
                continue;
            }
            if parent.event_type == "m.room.power_levels" && parent.state_key.as_deref() == Some("")
            {
                next = Some(aid.clone());
                break;
            }
        }
        match next {
            Some(n) => current = n,
            None => return Ok(0),
        }
    }
}

// ----------------- mainline_sort -----------------

/// Sort `events` ascending by `(mainline_position, origin_server_ts, event_id)`.
///
/// `resolved_pl_id` is the PL event_id selected by IAC pass 1 (typically
/// `pass_1.get(("m.room.power_levels", ""))`). If `None`, the mainline is
/// empty and every event gets depth 0 — the sort collapses to
/// `(origin_server_ts, event_id)` ascending.
///
/// `mainline()` returns the PL chain newest-first; the index map is built over
/// its REVERSE (oldest→newest) with a 1-based offset, so the oldest PL gets
/// index 1 and the newest (resolved) PL gets the highest index. Ascending sort
/// then places events anchored at newer power_levels LAST, where IAC pass 2's
/// last-write-wins makes them win — and reserves index 0 for the no-PL-ancestor
/// default so those events sort first. Synapse parity:
/// `state/v2.py::_mainline_sort` + the `{ev: i + 1 for i, ev in
/// enumerate(reversed(mainline))}` indexing. The output is the order IAC pass 2
/// processes the non-power conflict set.
pub fn mainline_sort(
    events: &HashSet<OwnedEventId>,
    resolved_pl_id: Option<OwnedEventId>,
    provider: &dyn StateProvider,
) -> Result<Vec<OwnedEventId>, StateResError> {
    let chain = mainline(resolved_pl_id, provider)?;
    let mainline_map: HashMap<OwnedEventId, usize> = chain
        .iter()
        .rev()
        .enumerate()
        .map(|(i, id)| (id.clone(), i + 1))
        .collect();

    // (depth, ts, id) → ascending; OwnedEventId implements Ord.
    let mut decorated: Vec<(usize, u64, OwnedEventId)> = Vec::with_capacity(events.len());
    for eid in events {
        let info = provider
            .get_event(eid)?
            .ok_or_else(|| StateResError::MissingEvent(eid.clone()))?;
        let depth = mainline_position(eid, &mainline_map, provider)?;
        decorated.push((depth, info.origin_server_ts, eid.clone()));
    }
    decorated.sort();
    Ok(decorated.into_iter().map(|(_, _, id)| id).collect())
}

// ----------------- state_before / state_at_heads -----------------

/// Memoisation table for `state_at_heads` / `state_before` walks. Threaded
/// through both calls in `RoomCore::apply_pdu` so the overlapping
/// `prev_state_events` ↔ forward-extremity subgraphs are walked once.
pub type StateBeforeCache = HashMap<OwnedEventId, Arc<StateMap<OwnedEventId>>>;

/// Resolved state at the merge of `heads` — equivalently, state-before an
/// imaginary event whose `prev_state_events` are `heads`.
///
/// Spec semantics (v12 + MSC4242): for `heads = [H1, H2, ...]`, returns
/// `resolve_state(state_after(H1), state_after(H2), ...)`, where
/// `state_after(H) = state_before(H) ∪ {(H.type, H.state_key) → H.id}` if H
/// is itself a state event (message events leave state unchanged).
///
/// `cache` is consulted (and populated) for every event_id whose
/// `state_before` is computed during the walk. Pass a fresh cache for a
/// one-shot call; share one across multiple calls within the same `apply_pdu`
/// to amortise the overlap.
///
/// **Errors**: any unknown id traversed (a head, or any
/// `prev_state_events` ancestor) raises `StateResError::MissingEvent`,
/// per the strict-closure invariant.
pub fn state_at_heads(
    heads: &[OwnedEventId],
    provider: &dyn StateProvider,
    cache: &mut StateBeforeCache,
) -> Result<StateMap<OwnedEventId>, StateResError> {
    if heads.is_empty() {
        return Ok(StateMap::new());
    }
    let mut state_sets: Vec<StateMap<OwnedEventId>> = Vec::with_capacity(heads.len());
    for head in heads {
        // Fast path: the temporal state-group index serves state-after `head`
        // directly, collapsing the recursive `prev_state_events` walk to one
        // indexed query. `None` (untracked room / index-less provider) falls
        // back to the recursive computation below — same result, slower.
        if let Some(state_after) = provider.state_after(head)? {
            state_sets.push(state_after);
            continue;
        }
        let state_before_head = state_before_inner(head, provider, cache)?;
        let head_info = provider
            .get_event(head)?
            .ok_or_else(|| StateResError::MissingEvent(head.clone()))?;
        let mut state_after = (*state_before_head).clone();
        // A rejected event is not part of state, so it does not contribute its
        // own slot — matching the index fast path, which never records a
        // rejected event (`maintain_room_state` skips them). Without this guard
        // the two paths would disagree for a rejected head.
        if !head_info.rejected
            && let Some(sk) = &head_info.state_key
        {
            state_after.insert((head_info.event_type.clone(), sk.clone()), head.clone());
        }
        state_sets.push(state_after);
    }
    let refs: Vec<&StateMap<OwnedEventId>> = state_sets.iter().collect();
    resolve_state(&refs, provider)
}

/// Compute state-before-`event_id`: `state_at_heads(event.prev_state_events)`
/// after a `get_event` lookup. Root case (no `prev_state_events`, i.e. a
/// create event) returns the empty map.
///
/// Convenience wrapper that allocates its own cache; for `apply_pdu`'s
/// back-to-back walks, prefer `state_at_heads` with a shared
/// `StateBeforeCache`.
pub fn state_before(
    event_id: &EventId,
    provider: &dyn StateProvider,
) -> Result<StateMap<OwnedEventId>, StateResError> {
    let mut cache = StateBeforeCache::new();
    let arc = state_before_inner(event_id, provider, &mut cache)?;
    Ok((*arc).clone())
}

fn state_before_inner(
    event_id: &EventId,
    provider: &dyn StateProvider,
    cache: &mut StateBeforeCache,
) -> Result<Arc<StateMap<OwnedEventId>>, StateResError> {
    let owned: OwnedEventId = event_id.to_owned();
    if let Some(cached) = cache.get(&owned) {
        return Ok(cached.clone());
    }

    let info = provider
        .get_event(event_id)?
        .ok_or_else(|| StateResError::MissingEvent(owned.clone()))?;

    // Root: no prev_state_events (create event) → empty state-before.
    if info.prev_state_events.is_empty() {
        let empty = Arc::new(StateMap::new());
        cache.insert(owned, empty.clone());
        return Ok(empty);
    }

    let resolved = state_at_heads(&info.prev_state_events, provider, cache)?;
    let arc = Arc::new(resolved);
    cache.insert(owned, arc.clone());
    Ok(arc)
}

// ----------------- resolve_state -----------------

/// Resolve a list of state sets into a single `StateMap<OwnedEventId>` per
/// the v12 / state-res v2.1 algorithm.
///
/// Steps (spec v12 §state resolution):
/// 1. `separate` the state sets into unconflicted + conflicted. No
///    conflicted keys → return the unconflicted map immediately (synapse
///    parity; no auth-chain walks on the converged path).
/// 2. Compute the **full conflicted set** = `auth_chain_difference ∪
///    conflicted_subgraph ∪ conflicted-state-values` (v2.1 adds the subgraph;
///    v2 used just the diff + conflicted values).
/// 3. Compute the **step-1 set** via `power_sort_set`: the power events in the
///    full conflicted set plus their auth-chain ancestors that are also in it.
///    The complement is the mainline set.
/// 4. Reverse-topological power sort over the step-1 set.
/// 5. **IAC pass 1**: iterative auth checks from the **empty** state (v2.1
///    divergence from v2.0's "from unconflicted").
/// 6. Mainline sort over non-power events, anchored on pass-1's resolved PL.
/// 7. **IAC pass 2**: iterative auth checks seeded with pass-1's result.
/// 8. Overlay the unconflicted state onto pass-2's result. Keys are disjoint
///    by construction (unconflicted = keys where every input state set
///    agrees; the conflict path only touches keys with disagreement), but
///    the spec mandates "add entries from the unconflicted state map" so
///    unconflicted wins on the unlikely-collision path.
pub fn resolve_state(
    state_sets: &[&StateMap<OwnedEventId>],
    provider: &dyn StateProvider,
) -> Result<StateMap<OwnedEventId>, StateResError> {
    // (1) Separate.
    let Separated {
        unconflicted,
        conflicted,
    } = separate(state_sets);

    // No conflicts → the unconflicted map IS the resolution. Matches synapse
    // `state/v2.py` ("if not conflicted_state: return unconflicted_state")
    // and skips the auth-chain walks entirely on the common converged path.
    if conflicted.is_empty() {
        return Ok(unconflicted);
    }

    // (2) Full conflicted set.
    let conflicted_values: HashSet<OwnedEventId> = conflicted.values().flatten().cloned().collect();
    let auth_diff = auth_chain_difference(state_sets, provider)?;
    let subgraph = conflicted_subgraph(&conflicted_values, provider)?;
    let full_conflicted: HashSet<OwnedEventId> = auth_diff
        .into_iter()
        .chain(subgraph)
        .chain(conflicted_values)
        .collect();

    // (3) Step 1 set: power events PLUS their in-conflict auth-chain ancestors
    // (spec step 1's "enlarge X"). The remainder goes to the mainline sort.
    let power_events = power_sort_set(&full_conflicted, provider)?;
    let non_power_events: HashSet<OwnedEventId> =
        full_conflicted.difference(&power_events).cloned().collect();

    // (4) Reverse-topological power sort + (5) IAC pass 1 from empty.
    let sorted_power = reverse_topological_power_sort(&power_events, provider)?;
    let after_pass_1 = iterative_auth_checks(&sorted_power, StateMap::new(), provider)?;

    // (6) Mainline sort over non-power events.
    let resolved_pl = after_pass_1
        .get(&("m.room.power_levels".to_string(), String::new()))
        .cloned();
    let sorted_non_power = mainline_sort(&non_power_events, resolved_pl, provider)?;

    // (7) IAC pass 2 seeded with pass-1's result.
    let after_pass_2 = iterative_auth_checks(&sorted_non_power, after_pass_1, provider)?;

    // (8) Overlay unconflicted (disjoint by construction; unconflicted wins
    // on the unlikely-collision path per spec step 7).
    let mut final_state = after_pass_2;
    for (k, v) in unconflicted {
        final_state.insert(k, v);
    }
    Ok(final_state)
}

#[cfg(test)]
mod tests;
