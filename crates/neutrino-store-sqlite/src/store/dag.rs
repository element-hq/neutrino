//! `DagStore` impl on `SqliteStore`.
//!
//! Both methods walk `event_edges` (`edge_type = 'prev'`) backward from a
//! set of seeds. The frontier is a **max-priority-queue keyed on
//! `origin_server_ts`** (newest popped first), tie-broken on `event_id`
//! for determinism — mirroring Synapse's depth-descending backfill walk,
//! with `origin_server_ts` standing in for `depth` (this server stores no
//! `depth`; see `neutrino-event`'s `validate.rs`). Popping highest-ts-first
//! means a multi-seed or forked walk merges branches in true
//! newest-first order rather than per-seed BFS-level order. A `visited`
//! set defends against malformed cycles (MSC4242 says the DAG is acyclic,
//! but we don't trust it). The walk as a whole terminates only on `limit`
//! or an empty frontier; individual branches are *pruned* (not terminated)
//! when:
//!
//! - a parent isn't in the local store, or sits in a different room
//!   (federation-backfill boundary — [`hydrate_pdu`] returns `None` and
//!   the walker keeps draining the rest of the frontier); or
//! - the parent is in the `excluded` set passed to
//!   [`walk_prev_events`] (marked visited, skipped, its own parents
//!   are never enqueued). `events_before` passes an empty set;
//!   `missing_events` passes `earliest ∪ latest` — `latest` events
//!   are the boundary the requester already has, per Synapse-style
//!   `_get_missing_events` semantics.
//!
//! So a missing parent in one subtree doesn't stop the walk — siblings
//! and the rest of the frontier still get walked.

use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashSet};

use async_trait::async_trait;
use deadpool_sqlite::rusqlite::{Connection, OptionalExtension, params, params_from_iter};
use neutrino_store::{DagStore, Event, ExtremitySuccessor, StorageError};
use ruma::{EventId, OwnedEventId, RoomId};

use crate::{
    SqliteStore,
    error::Error,
    row::{EVENT_COLUMNS, EVENT_COLUMNS_PREFIXED, EventRow},
};

/// Fetch an event + its `prev_events` / `prev_state_events` from the DB,
/// constrained to a specific room. Returns `Ok(None)` if the event is
/// not in `events` (federation backfill may reference parents we haven't
/// yet seen) *or* if the event exists but belongs to a different room
/// (defence against cross-room edges from a corrupt `event_edges` row,
/// or callers passing event IDs from the wrong room).
fn hydrate_pdu(
    conn: &Connection,
    event_id: &EventId,
    room_id: &RoomId,
) -> Result<Option<Event>, Error> {
    let query = format!("SELECT {EVENT_COLUMNS} FROM events WHERE event_id = ? AND room_id = ?");
    let event_result: Option<Result<Event, Error>> = conn
        .query_row(
            &query,
            params![event_id.as_str(), room_id.as_str()],
            |row| Ok(EventRow::try_from(row).map(EventRow::into_event)),
        )
        .optional()?;

    let Some(inner) = event_result else {
        return Ok(None);
    };
    // `prev_events` and `prev_state_events` are populated by row hydration
    // from the canonical JSON in `events.json` — no edge-table lookup
    // needed for the per-event view. `event_edges` serves graph
    // queries (the priority-queue walk in `events_before` /
    // `missing_events`).
    Ok(Some(inner?))
}

/// Fetch a child's parents of a given edge type from `event_edges`,
/// sorted by `parent_event_id`. Used by `missing_events` to gather the
/// initial frontier (parents of `latest`); the sort is not
/// load-bearing for the *walk* order — [`walk_prev_events`] re-orders the
/// whole frontier by `origin_server_ts` in its priority queue — but the
/// deterministic read keeps the seed-gathering reproducible. `event_edges`
/// has a `WITHOUT ROWID PRIMARY KEY (child_event_id, edge_type,
/// parent_event_id)`, so the explicit `ORDER BY` matches the natural
/// PK scan — free at runtime.
fn fetch_edges(
    conn: &Connection,
    child_event_id: &EventId,
    edge_type: &str,
) -> Result<Vec<OwnedEventId>, Error> {
    let mut stmt = conn.prepare(
        "SELECT parent_event_id FROM event_edges \
         WHERE child_event_id = ? AND edge_type = ? \
         ORDER BY parent_event_id",
    )?;
    let rows = stmt.query_map(params![child_event_id.as_str(), edge_type], |row| {
        row.get::<_, String>(0)
    })?;
    let mut out = Vec::new();
    for r in rows {
        let s = r?;
        let id = OwnedEventId::try_from(s)
            .map_err(|e| Error::Internal(format!("malformed parent_event_id in DB: {e}")))?;
        out.push(id);
    }
    Ok(out)
}

/// One entry in [`walk_prev_events`]' priority queue. Ordered so the
/// `BinaryHeap` (a max-heap) pops the **newest** event first: highest
/// `origin_server_ts` wins, and equal timestamps (forks, clock ties) fall
/// back to the **lowest** `event_id` for a deterministic, reproducible
/// order. `origin_server_ts` is this server's stand-in for Synapse's
/// `depth` (see `neutrino-event`'s `validate.rs`).
#[derive(PartialEq, Eq)]
struct WalkEntry {
    origin_server_ts: i64,
    event_id: OwnedEventId,
}

impl Ord for WalkEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        // Max-heap pops the greatest element: rank higher ts as greater so
        // the newest event pops first. On equal ts, rank the *lower*
        // event_id as greater (reverse the id comparison) so ties pop in
        // ascending event_id order.
        self.origin_server_ts
            .cmp(&other.origin_server_ts)
            .then_with(|| other.event_id.cmp(&self.event_id))
    }
}

impl PartialOrd for WalkEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// `origin_server_ts` of `event_id`, or `None` if it isn't in the local
/// `events` table. Used to prime the priority queue with seed timestamps;
/// a seed we don't hold contributes nothing.
fn fetch_event_ts(conn: &Connection, event_id: &EventId) -> Result<Option<i64>, Error> {
    let ts: Option<i64> = conn
        .query_row(
            "SELECT origin_server_ts FROM events WHERE event_id = ?",
            params![event_id.as_str()],
            |row| row.get(0),
        )
        .optional()?;
    Ok(ts)
}

/// Parents of `child_event_id` via `edge_type` edges (`'prev'` for the
/// timeline DAG, `'prev_state'` for the state DAG), each paired with the
/// parent's `origin_server_ts` so the priority-queue walk can enqueue them
/// in newest-first order. `INNER JOIN events`: a parent we don't hold is
/// omitted (it can't be hydrated or expanded). No room filter — a parent
/// in another room is still returned so the walk enqueues it and
/// `hydrate_pdu` terminates the branch at the room boundary (see D10).
fn fetch_prev_parents_with_ts(
    conn: &Connection,
    child_event_id: &EventId,
    edge_type: &str,
) -> Result<Vec<(i64, OwnedEventId)>, Error> {
    let mut stmt = conn.prepare(
        "SELECT e.origin_server_ts, ed.parent_event_id \
         FROM event_edges ed \
         JOIN events e ON e.event_id = ed.parent_event_id \
         WHERE ed.child_event_id = ? AND ed.edge_type = ?",
    )?;
    let rows = stmt.query_map(params![child_event_id.as_str(), edge_type], |row| {
        Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
    })?;
    let mut out = Vec::new();
    for r in rows {
        let (ts, s) = r?;
        let id = OwnedEventId::try_from(s)
            .map_err(|e| Error::Internal(format!("malformed parent_event_id in DB: {e}")))?;
        out.push((ts, id));
    }
    Ok(out)
}

/// Walk `prev_events` edges backward from `start` via a max-priority-queue
/// keyed on `origin_server_ts` (newest popped first), stopping at `limit`
/// or when no more parents resolve in the local store. `excluded` IDs are
/// skipped (and don't seed traversal). The walk is scoped to `room_id` —
/// events from any other room are treated as if they don't exist, so a
/// corrupt cross-room `event_edges` row terminates the walk rather than
/// leaking PDUs from a different room. The result is reverse-chronological
/// (highest `origin_server_ts` first; ties broken by ascending `event_id`).
fn walk_prev_events(
    conn: &Connection,
    room_id: &RoomId,
    start: Vec<OwnedEventId>,
    excluded: &HashSet<OwnedEventId>,
    limit: usize,
    edge_type: &str,
) -> Result<Vec<Event>, Error> {
    let mut visited: HashSet<OwnedEventId> = HashSet::new();
    let mut frontier: BinaryHeap<WalkEntry> = BinaryHeap::new();
    // Prime the queue with the seeds we actually hold, carrying their
    // timestamps so the heap can order across seeds from the first pop.
    for event_id in start {
        if let Some(origin_server_ts) = fetch_event_ts(conn, &event_id)? {
            frontier.push(WalkEntry {
                origin_server_ts,
                event_id,
            });
        }
    }
    let mut results = Vec::new();

    while let Some(WalkEntry { event_id: id, .. }) = frontier.pop() {
        if results.len() >= limit {
            break;
        }
        if !visited.insert(id.clone()) {
            continue;
        }
        if excluded.contains(&id) {
            continue;
        }
        let Some(pdu) = hydrate_pdu(conn, &id, room_id)? else {
            // Event not in local store, or in a different room — either
            // way, federation-backfill / wrong-room boundary.
            continue;
        };
        // Enqueue parents with their timestamps. Walk via `event_edges`
        // rather than the JSON-derived `pdu.prev_events` — the edge table
        // is the canonical graph and the JSON order is whatever the sender
        // chose. The heap, not insertion order, decides the visit order.
        for (origin_server_ts, parent) in fetch_prev_parents_with_ts(conn, &id, edge_type)? {
            frontier.push(WalkEntry {
                origin_server_ts,
                event_id: parent,
            });
        }
        results.push(pdu);
    }
    Ok(results)
}

/// MSC4242 `/get_missing_events` state-DAG walk: breadth-first over
/// `prev_state` edges from `latest`, each event placed at its shortest hop,
/// hops ascending (nearest first), siblings within a hop by ascending
/// `event_id`. `earliest ∪ latest` are neither returned nor expanded. Rejected
/// events are neither returned nor expanded, and a rejected `latest` seeds
/// nothing: the state DAG a peer may learn from us is the one we accepted.
/// Soft-failed events are ordinary members of it. Scoped to `room_id`
/// (`hydrate_pdu` drops cross-room ids). Mirrors Synapse's
/// `get_missing_events_state_dag`.
fn walk_state_dag(
    conn: &Connection,
    room_id: &RoomId,
    latest: Vec<OwnedEventId>,
    earliest: Vec<OwnedEventId>,
    limit: usize,
) -> Result<Vec<Event>, Error> {
    let mut seen: HashSet<OwnedEventId> = earliest.into_iter().collect();
    seen.extend(latest.iter().cloned());
    let mut frontier: Vec<OwnedEventId> = Vec::new();
    for id in latest {
        if hydrate_pdu(conn, &id, room_id)?.is_some_and(|ev| !ev.rejected) {
            frontier.push(id);
        }
    }
    frontier.sort();

    let mut results: Vec<Event> = Vec::new();
    while !frontier.is_empty() && results.len() < limit {
        let mut hop: Vec<OwnedEventId> = Vec::new();
        for id in &frontier {
            for parent in fetch_edges(conn, id, "prev_state")? {
                if seen.insert(parent.clone()) {
                    hop.push(parent);
                }
            }
        }
        hop.sort();
        frontier.clear();
        for id in hop {
            if results.len() >= limit {
                break;
            }
            let Some(pdu) = hydrate_pdu(conn, &id, room_id)? else {
                continue;
            };
            if pdu.rejected {
                continue;
            }
            frontier.push(id);
            results.push(pdu);
        }
    }
    Ok(results)
}

/// IN-clause chunk size used by [`validate_events_exist`]. Stays well below
/// `SQLITE_LIMIT_VARIABLE_NUMBER` on every SQLite build (the default is
/// 999 pre-3.32, 32766 since), and small enough that the prepared-
/// statement compile cost stays bounded even on pathological inputs.
///
/// Tests override to a tiny value so the chunk boundary is reachable
/// from the test suite without persisting hundreds of events per case.
#[cfg(not(test))]
const VALIDATE_EVENTS_EXIST_CHUNK: usize = 256;
#[cfg(test)]
const VALIDATE_EVENTS_EXIST_CHUNK: usize = 4;

/// Confirm `room_id` exists in `rooms`. Standalone so callers that
/// don't validate event IDs (federation-leaning paths like
/// `missing_events`) can still cheaply 404 on unknown rooms.
fn validate_room_exists(conn: &Connection, room_id: &RoomId) -> Result<(), Error> {
    let room_exists: Option<i64> = conn
        .query_row(
            "SELECT 1 FROM rooms WHERE room_id = ?",
            params![room_id.as_str()],
            |row| row.get(0),
        )
        .optional()?;
    if room_exists.is_none() {
        return Err(Error::InvalidInput(format!(
            "room {room_id} does not exist"
        )));
    }
    Ok(())
}

/// Confirm every ID in `event_ids` exists in the `events` table
/// globally. Whether each event is in any particular room is
/// intentionally *not* checked — the walk is scoped via
/// [`hydrate_pdu`], so a cross-room seed naturally produces empty
/// walk output rather than an error here. All queries share the
/// read connection holding the snapshot the subsequent walk runs
/// against, so a concurrent writer can't sneak rows out from under
/// us between validate and walk. Chunked to stay below
/// `SQLITE_LIMIT_VARIABLE_NUMBER` on every build.
fn validate_events_exist(conn: &Connection, event_ids: &[&OwnedEventId]) -> Result<(), Error> {
    if event_ids.is_empty() {
        return Ok(());
    }
    // Dedupe before chunking so a caller passing the same ID in both
    // `latest` and `earliest` (or any other duplication) doesn't
    // multiply the round-trip count.
    let unique: Vec<&str> = {
        let mut set: HashSet<&str> = HashSet::with_capacity(event_ids.len());
        for id in event_ids {
            set.insert(id.as_str());
        }
        set.into_iter().collect()
    };

    let mut found: HashSet<String> = HashSet::with_capacity(unique.len());
    for window in unique.chunks(VALIDATE_EVENTS_EXIST_CHUNK) {
        let placeholders = vec!["?"; window.len()].join(",");
        let query = format!("SELECT event_id FROM events WHERE event_id IN ({placeholders})");
        let mut stmt = conn.prepare(&query)?;
        let rows = stmt.query_map(params_from_iter(window.iter()), |row| {
            row.get::<_, String>(0)
        })?;
        for row in rows {
            found.insert(row?);
        }
    }

    // Iterate the original input (not `unique`) so the error message
    // reports the first missing ID in caller order, which is the most
    // useful thing for the caller to see.
    for id in event_ids {
        if !found.contains(id.as_str()) {
            return Err(Error::InvalidInput(format!(
                "event {id} does not exist in the store"
            )));
        }
    }
    Ok(())
}

#[async_trait]
impl DagStore for SqliteStore {
    async fn events_before(
        &self,
        room_id: &RoomId,
        from: &[&EventId],
        limit: usize,
    ) -> Result<Vec<Event>, StorageError> {
        let room_id = room_id.to_owned();
        let from: Vec<OwnedEventId> = from.iter().map(|&e| e.to_owned()).collect();

        self.run_read(move |conn| -> Result<Vec<Event>, Error> {
            validate_room_exists(conn, &room_id)?;
            let id_refs: Vec<&OwnedEventId> = from.iter().collect();
            validate_events_exist(conn, &id_refs)?;
            walk_prev_events(conn, &room_id, from, &HashSet::new(), limit, "prev")
        })
        .await
    }

    async fn missing_events(
        &self,
        room_id: &RoomId,
        latest: &[&EventId],
        earliest: &[&EventId],
        limit: usize,
        state_dag: bool,
    ) -> Result<Vec<Event>, StorageError> {
        let room_id = room_id.to_owned();
        let latest: Vec<OwnedEventId> = latest.iter().map(|&e| e.to_owned()).collect();
        let earliest: Vec<OwnedEventId> = earliest.iter().map(|&e| e.to_owned()).collect();

        self.run_read(move |conn| -> Result<Vec<Event>, Error> {
            validate_room_exists(conn, &room_id)?;
            // Synapse-style semantics: `latest_events` are the
            // boundary the requester already has; the response is
            // events the requester *doesn't* have, walked backward
            // from latest's parents. Concretely:
            //   1. Initial frontier is parents-of-`latest`, not
            //      `latest` itself — so seeds never land in results.
            //   2. `excluded` is `earliest ∪ latest`, so a path that
            //      loops back into a sibling latest stops cleanly
            //      (and a parent-of-latest that happens to be in
            //      `earliest` is also stopped).
            //
            // Unknown IDs in `latest` resolve to no parents (empty
            // edges row → empty expansion), so they contribute
            // nothing — matches Synapse's no-existence-check
            // behaviour. Unknown IDs in `earliest` are no-ops on the
            // walk because no walked event matches.
            //
            // See `_get_missing_events` in synapse's
            // storage/databases/main/event_federation.py.
            //
            // The MSC4242 state-DAG walk (`state_dag`) has its own ordering
            // and rejection rules — see `walk_state_dag`. Below is the
            // timeline-DAG walk over `prev` edges.
            if state_dag {
                return walk_state_dag(conn, &room_id, latest, earliest, limit);
            }
            let edge_type = "prev";
            let mut initial_frontier: Vec<OwnedEventId> = Vec::new();
            for id in &latest {
                for parent in fetch_edges(conn, id, edge_type)? {
                    initial_frontier.push(parent);
                }
            }
            let mut excluded: HashSet<OwnedEventId> = earliest.into_iter().collect();
            for id in latest {
                excluded.insert(id);
            }
            walk_prev_events(
                conn,
                &room_id,
                initial_frontier,
                &excluded,
                limit,
                edge_type,
            )
        })
        .await
    }

    async fn backward_extremities(
        &self,
        room_id: &RoomId,
    ) -> Result<Vec<OwnedEventId>, StorageError> {
        let room_id = room_id.to_owned();
        self.run_read(move |conn| -> Result<Vec<OwnedEventId>, Error> {
            let mut stmt = conn.prepare(
                "SELECT DISTINCT e.parent_event_id \
                 FROM event_edges e \
                 JOIN events c ON c.event_id = e.child_event_id \
                 WHERE c.room_id = ? AND e.edge_type = 'prev' \
                   AND e.parent_event_id NOT IN (SELECT event_id FROM events)",
            )?;
            let rows = stmt.query_map(params![room_id.as_str()], |row| row.get::<_, String>(0))?;
            let mut out = Vec::new();
            for row in rows {
                let id = OwnedEventId::try_from(row?).map_err(|e| {
                    Error::Internal(format!("malformed parent_event_id in DB: {e}"))
                })?;
                out.push(id);
            }
            Ok(out)
        })
        .await
    }

    async fn backward_extremity_successors(
        &self,
        room_id: &RoomId,
    ) -> Result<Vec<ExtremitySuccessor>, StorageError> {
        let room_id = room_id.to_owned();
        self.run_read(move |conn| -> Result<Vec<ExtremitySuccessor>, Error> {
            // One row per (successor, missing prev), grouped by successor.
            let mut stmt = conn.prepare(&format!(
                "SELECT {EVENT_COLUMNS_PREFIXED}, g.parent_event_id \
                 FROM event_edges g \
                 JOIN events e ON e.event_id = g.child_event_id \
                 WHERE e.room_id = ? AND g.edge_type = 'prev' \
                   AND g.parent_event_id NOT IN (SELECT event_id FROM events) \
                 ORDER BY e.event_id"
            ))?;
            let rows = stmt.query_map(params![room_id.as_str()], |row| {
                let parent: String = row.get("parent_event_id")?;
                Ok((EventRow::try_from(row), parent))
            })?;
            let mut out: Vec<ExtremitySuccessor> = Vec::new();
            for row in rows {
                let (event, parent) = row?;
                let parent = OwnedEventId::try_from(parent).map_err(|e| {
                    Error::Internal(format!("malformed parent_event_id in DB: {e}"))
                })?;
                let event = event?.into_event();
                match out.last_mut() {
                    Some(last) if last.event.event_id == event.event_id => {
                        last.missing_prevs.push(parent);
                    }
                    _ => out.push(ExtremitySuccessor {
                        event,
                        missing_prevs: vec![parent],
                    }),
                }
            }
            Ok(out)
        })
        .await
    }
}

#[cfg(test)]
mod tests;
