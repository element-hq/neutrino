//! [`neutrino_room::StateProvider`] impl backed by a borrowed
//! [`rusqlite::Connection`].
//!
//! `StateProvider` is a synchronous trait — by design (the state-res
//! machinery doesn't `await`). To bridge that to the async [`SqliteStore`],
//! callers construct a `SqliteStateProvider<'a>` *inside* a `run_read` /
//! `run_write` closure on the blocking thread and use it there. The
//! provider holds a borrow of that connection, so its lifetime is tied to
//! the closure scope:
//!
//! ```text
//! storage.run_read(move |conn| {
//!     let provider = SqliteStateProvider::new(conn);
//!     // ... call state-res / `RoomCore::apply_pdu` against `&provider`
//! }).await
//! ```
//!
//! `maintain_room_state` needs the state-res read *and* the index write to
//! share one write transaction. The `&Connection` borrow composes with that:
//! a [`rusqlite::Transaction`] derefs to `&Connection`, so the provider is
//! built from `&tx`, used for reads, then dropped before the `tx` is consumed
//! by `commit`:
//!
//! ```text
//! storage.run_write(move |conn| {
//!     let tx = conn.transaction()?;
//!     let state = {
//!         let provider = SqliteStateProvider::new(&tx); // Transaction: Deref<Connection>
//!         state_at_heads(&prev_state_events, &provider, &mut cache)? // reads via provider
//!     };                                                // provider dropped here
//!     // ... write `state`: writes via the *same* `tx` ...
//!     tx.commit()?;                                     // consumes `tx`
//! }).await
//! ```
//!
//! The provider's shared `&Connection` borrow and the `tx`'s own writes
//! (`tx.execute`, also `&self`) coexist as shared borrows; only `commit`
//! takes `tx` by value, which is why the provider lives in an inner scope.
//! `provider_usable_inside_write_transaction` in the tests pins this down.
//!
//! Trait methods:
//!
//! - [`get_event`]: one SELECT against `events`, hydrating the row through
//!   the existing [`EventRow`] machinery so `auth_events` / `rejected` /
//!   `prev_events` / `prev_state_events` round-trip exactly like every
//!   other read path.
//! - [`auth_chain`]: one recursive CTE seeded from a JSON-array of input
//!   ids, walking `event_edges WHERE edge_type = 'auth'` backwards. A
//!   `LEFT JOIN events` flags any id (seed or transitively discovered)
//!   that doesn't have a row — those bubble up as
//!   [`StateResError::MissingEvent`] per the strict-closure invariant
//!   documented on the trait. `event_edges.parent_event_id` has no FK
//!   (federation backfill can reference parents we haven't yet seen),
//!   so the join is the only way to detect a dangling edge.
//! - [`state_after`]: reads back the `room_state` interval rows that
//!   `maintain_room_state` writes, without walking `prev_state_events`.
//!
//! [`StateResError::MissingEvent`]: neutrino_room::StateResError::MissingEvent
//! [`SqliteStore`]: crate::SqliteStore
//! [`get_event`]: neutrino_room::provider::StateProvider::get_event
//! [`auth_chain`]: neutrino_room::provider::StateProvider::auth_chain
//! [`state_after`]: neutrino_room::provider::StateProvider::state_after

use std::collections::HashSet;
use std::sync::Arc;

use deadpool_sqlite::rusqlite::{Connection, OptionalExtension, params};
use neutrino_event::Event;
use neutrino_room::provider::StateProvider;
use neutrino_room::{StateMap, StateResError};
use ruma::{EventId, OwnedEventId};

use crate::error::Error;
use crate::row::{EVENT_COLUMNS, EventRow};

/// `StateProvider` impl backed by a borrowed [`rusqlite::Connection`].
///
/// Construct inside a `run_read` / `run_write` closure on the blocking
/// thread; lifetime tied to the closure scope. See module-level docs.
pub struct SqliteStateProvider<'a> {
    conn: &'a Connection,
}

impl<'a> SqliteStateProvider<'a> {
    pub fn new(conn: &'a Connection) -> Self {
        Self { conn }
    }

    /// All trait methods funnel SQL errors through this — the trait
    /// only knows about [`StateResError`], so driver / hydration faults
    /// surface as `StateResError::Internal`.
    fn into_internal(err: Error) -> StateResError {
        StateResError::Internal(err.to_string())
    }
}

impl StateProvider for SqliteStateProvider<'_> {
    fn get_event(&self, id: &EventId) -> Result<Option<Arc<Event>>, StateResError> {
        // `Ok(None)` is reserved for a genuine miss (no row). SQL driver
        // and row-hydration faults are real failures, not "absent", and
        // must surface as `Internal` so callers never mistake a transient
        // DB error for an unknown event (which, in `validate_references`,
        // would hard-reject an otherwise-valid event).
        let query = format!("SELECT {EVENT_COLUMNS} FROM events WHERE event_id = ?");
        let row: Option<Result<Event, Error>> = self
            .conn
            .query_row(&query, params![id.as_str()], |row| {
                Ok(EventRow::try_from(row).map(EventRow::into_event))
            })
            .optional()
            .map_err(|e| Self::into_internal(Error::Sqlite(e)))?;
        match row {
            None => Ok(None),
            Some(hydrated) => {
                let event = hydrated.map_err(Self::into_internal)?;
                Ok(Some(Arc::new(event)))
            }
        }
    }

    fn auth_chain(
        &self,
        seeds: &HashSet<OwnedEventId>,
    ) -> Result<HashSet<OwnedEventId>, StateResError> {
        if seeds.is_empty() {
            return Ok(HashSet::new());
        }

        // Seeds enter the recursive CTE via `json_each(?)`, the recursive
        // arm follows `event_edges WHERE edge_type='auth'` backwards. The
        // outer SELECT LEFT JOINs `events` so a row with `e.event_id IS
        // NULL` flags an id (seed or discovered) that has no row —
        // those become `MissingEvent` errors per the strict-closure
        // invariant.
        let seeds_json: String =
            serde_json::to_string(&seeds.iter().map(|id| id.as_str()).collect::<Vec<_>>())
                .map_err(|e| StateResError::Internal(format!("serialising seeds: {e}")))?;

        let mut stmt = self
            .conn
            .prepare(
                "WITH RECURSIVE chain(event_id) AS ( \
                     SELECT value FROM json_each(?) \
                     UNION \
                     SELECT ee.parent_event_id \
                       FROM event_edges ee \
                       JOIN chain c ON ee.child_event_id = c.event_id \
                      WHERE ee.edge_type = 'auth' \
                 ) \
                 SELECT c.event_id, e.event_id IS NULL AS missing \
                   FROM chain c \
                   LEFT JOIN events e ON c.event_id = e.event_id",
            )
            .map_err(|e| Self::into_internal(Error::Sqlite(e)))?;

        let rows = stmt
            .query_map(params![seeds_json], |row| {
                let id: String = row.get(0)?;
                let missing: bool = row.get(1)?;
                Ok((id, missing))
            })
            .map_err(|e| Self::into_internal(Error::Sqlite(e)))?;

        let mut out: HashSet<OwnedEventId> = HashSet::new();
        for r in rows {
            let (id, missing) = r.map_err(|e| Self::into_internal(Error::Sqlite(e)))?;
            let owned = OwnedEventId::try_from(id).map_err(|e| {
                Self::into_internal(Error::Internal(format!(
                    "malformed event_id in DB row: {e}"
                )))
            })?;
            if missing {
                return Err(StateResError::MissingEvent(owned));
            }
            out.insert(owned);
        }
        Ok(out)
    }

    fn state_after(
        &self,
        event_id: &EventId,
    ) -> Result<Option<StateMap<OwnedEventId>>, StateResError> {
        // Deterministic read-back of the precomputed interval rows: locate the
        // event's room + `stream_pos` and reconstruct the state-after it.
        //
        // The contract is "complete index, or unknown event". `Ok(None)` means
        // the event is not in `events` at all → the caller falls back to the
        // recursive walk, which surfaces the `MissingEvent` verdict. It does
        // NOT mean "event known but not indexed": a state event present in
        // `events` but never passed through `maintain_room_state` would read
        // back a *wrong* (incomplete) map here, not `None`, and the caller
        // would trust it. The system avoids that by maintaining the index on
        // every state-event write path; the `debug_assert!` below makes a
        // violation loud in tests/debug rather than a silent wrong answer. Only
        // a SQL fault is an error.
        let header: Option<(String, i64, String, Option<String>)> = self
            .conn
            .query_row(
                "SELECT room_id, stream_pos, event_type, state_key \
                   FROM events WHERE event_id = ?",
                params![event_id.as_str()],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .optional()
            .map_err(|e| Self::into_internal(Error::Sqlite(e)))?;
        let Some((room_id, stream_pos, event_type, state_key)) = header else {
            return Ok(None);
        };

        // Interval reconstruction: every slot live at `stream_pos`. Intervals
        // for a slot are disjoint (open-then-close in `maintain_room_state`),
        // so at most one row per (event_type, state_key) matches — no grouping
        // needed.
        let mut stmt = self
            .conn
            .prepare(
                "SELECT event_type, state_key, event_id FROM room_state \
                  WHERE room_id = ? \
                    AND start_pos <= ? \
                    AND (end_pos IS NULL OR end_pos > ?)",
            )
            .map_err(|e| Self::into_internal(Error::Sqlite(e)))?;
        let rows = stmt
            .query_map(params![room_id, stream_pos, stream_pos], |row| {
                let event_type: String = row.get(0)?;
                let state_key: String = row.get(1)?;
                let id: String = row.get(2)?;
                Ok((event_type, state_key, id))
            })
            .map_err(|e| Self::into_internal(Error::Sqlite(e)))?;

        let mut state: StateMap<OwnedEventId> = StateMap::new();
        for r in rows {
            let (event_type, state_key, id) =
                r.map_err(|e| Self::into_internal(Error::Sqlite(e)))?;
            let owned = OwnedEventId::try_from(id).map_err(|e| {
                Self::into_internal(Error::Internal(format!(
                    "malformed event_id in room_state row: {e}"
                )))
            })?;
            state.insert((event_type, state_key), owned);
        }

        // A maintained state event always records its own slot pointing at
        // itself at its own `stream_pos`, so the reconstruction at that pos must
        // contain it. If it doesn't, this event reached `events` without
        // `maintain_room_state` (a missing write-path), and the map we'd return
        // is silently wrong — fail loud here rather than feed bad state into
        // auth. Non-state events have no own slot, so they are exempt.
        debug_assert!(
            state_key.as_deref().is_none_or(|sk| {
                state
                    .get(&(event_type.clone(), sk.to_owned()))
                    .is_some_and(|id| id.as_str() == event_id.as_str())
            }),
            "room_state index incomplete for state event {event_id}: own slot \
             absent — a state-event persist path is not calling maintain_room_state"
        );
        Ok(Some(state))
    }
}

#[cfg(test)]
mod tests;
