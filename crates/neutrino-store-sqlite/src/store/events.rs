//! `EventStore` impl on `SqliteStore`.

use std::collections::{BTreeMap, BTreeSet};

use async_trait::async_trait;
use deadpool_sqlite::rusqlite::{OptionalExtension, Transaction, params, params_from_iter};
use neutrino_room::StateMap;
use neutrino_room::state_res::{self, StateBeforeCache};
use neutrino_store::{Direction, Event, EventStore, PaginationToken, StorageError, StreamPos};
use ruma::{EventId, OwnedEventId, OwnedServerName, RoomId, ServerName, UserId};
use tokio::sync::watch;

use crate::{
    SqliteStore,
    error::Error,
    row::{EVENT_COLUMNS, EventRow},
    store::SqliteStateProvider,
};

#[async_trait]
impl EventStore for SqliteStore {
    async fn persist_event(
        &self,
        event: &Event,
        destinations: &[&ServerName],
    ) -> Result<(), StorageError> {
        let event = EventRow::from(event).to_owned();
        let destinations: Vec<OwnedServerName> =
            destinations.iter().map(|s| (*s).to_owned()).collect();
        let watch_tx = self.watch_tx.clone();

        self.run_write(move |conn| -> Result<(), Error> {
            let tx = conn.transaction()?;

            let stream_pos = event.write_into_tx(&tx)?;

            // Drop any out-of-band stub this room's current state has now
            // superseded. See `prune_superseded_oob`.
            crate::store::oob_memberships::prune_superseded_oob(&tx, event.room_id.as_str())?;

            // Outbox: one row per destination. `event.event_id` resolves
            // through `EventRow: Deref<Target = Event>`.
            insert_outbox_rows(&tx, event.event_id.as_str(), &destinations)?;

            tx.commit()?;

            // Notify *after* commit — never strand a committed event
            // without a wake-up signal.
            SqliteStore::notify_watch(&watch_tx, stream_pos);

            Ok(())
        })
        .await
    }

    async fn persist_historical_event(&self, event: &Event) -> Result<(), StorageError> {
        let event = EventRow::from(event).to_owned();

        self.run_write(move |conn| -> Result<(), Error> {
            let tx = conn.transaction()?;

            // `write_into_tx_historical` assigns a `stream_pos` *below* the
            // existing minimum and skips the `current_state` upsert — see
            // `row::EventRow::write_into_tx_historical` for the rationale.
            // No outbox writes either: backfill is strictly the read
            // direction, no federation traffic originates from a historical
            // insert.
            event.write_into_tx_historical(&tx)?;

            tx.commit()?;

            // The `subscribe()` watch is deliberately NOT advanced: a
            // backfilled event is older than the head (its `stream_pos` is
            // below the minimum), so it must never wake sliding-sync
            // long-polls — incremental sync only surfaces forward extension.
            Ok(())
        })
        .await
    }

    async fn persist_resolved_event(
        &self,
        event: &Event,
        timeline_fes: &BTreeSet<OwnedEventId>,
        state_fes: &BTreeSet<OwnedEventId>,
        current_state_delta: &BTreeMap<(String, String), Option<OwnedEventId>>,
        destinations: &[&ServerName],
        advertise_to: &[&ServerName],
    ) -> Result<(), StorageError> {
        let event = EventRow::from(event).to_owned();
        let room_id = event.room_id.clone();
        let timeline_json = fe_json(timeline_fes)?;
        let state_json = fe_json(state_fes)?;
        let delta = current_state_delta.clone();
        let destinations: Vec<OwnedServerName> =
            destinations.iter().map(|s| (*s).to_owned()).collect();
        let advertise_to: Vec<OwnedServerName> =
            advertise_to.iter().map(|s| (*s).to_owned()).collect();
        let watch_tx = self.watch_tx.clone();

        self.run_write(move |conn| -> Result<(), Error> {
            let tx = conn.transaction()?;

            // Event row + DAG edges only — current_state is NOT touched here.
            // State resolution may change current-state keys other than (or
            // instead of) this event's own, so we drive current_state from
            // the explicit `current_state_delta` below rather than via
            // `write_into_tx`'s implicit single-key upsert.
            let stream_pos = event.write_into_tx_no_current_state(&tx)?;

            // Apply the current-state delta. `Some(id)` upserts the key to
            // point at `id`; `None` removes the key. The pointer's metadata
            // (membership for `m.room.member`) is derived from the
            // already-persisted `events` row via `INSERT ... SELECT`, so the
            // delta only needs to carry the event id — and 0 affected rows on
            // an upsert means the referenced event isn't persisted, which is
            // a caller-contract violation we surface rather than swallow.
            apply_current_state_delta(&tx, room_id.as_str(), &delta)?;

            // Replace the room's two head-sets. The `events.room_id` FK that
            // the event write just satisfied guarantees the room exists, so
            // this UPDATE always matches its row.
            tx.execute(
                "UPDATE rooms \
                 SET forward_extremities = ?, state_dag_forward_extremities = ? \
                 WHERE room_id = ?",
                params![timeline_json, state_json, room_id.as_str()],
            )?;

            // Temporal state-group index — maintained in the same txn so it
            // can never desync from the event write. See `maintain_room_state`.
            maintain_room_state(&tx, &event, stream_pos)?;

            // Drop any out-of-band stub this room's current state has now
            // superseded. See `prune_superseded_oob`.
            crate::store::oob_memberships::prune_superseded_oob(&tx, room_id.as_str())?;

            // Outbox: one row per federation destination, same txn as the
            // event so a crash can't persist the event but drop its delivery.
            insert_outbox_rows(&tx, event.event_id.as_str(), &destinations)?;

            // Anti-entropy: one obligation row per server that just became
            // joined by this event, same txn so a crash can't persist the join
            // but drop the duty to advertise our heads to it.
            insert_advertisement_rows(&tx, room_id.as_str(), &advertise_to)?;

            tx.commit()?;

            // Notify after commit, like `persist_event`.
            SqliteStore::notify_watch(&watch_tx, stream_pos);

            Ok(())
        })
        .await
    }

    async fn get_events(&self, ids: &[&EventId]) -> Result<Vec<Event>, StorageError> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let ids: Vec<String> = ids.iter().map(|e| e.as_str().to_owned()).collect();

        self.run_read(move |conn| -> Result<Vec<Event>, Error> {
            // SQLite caps host parameters per statement (default 999 on
            // older builds, 32766 on 3.32+; the bundled rusqlite tracks
            // this). Chunk the `IN (?, …)` query so callers can pass any
            // size of `ids` without hitting a `too many SQL variables`
            // error from the driver. Trait post-condition doesn't
            // promise ordering, so concatenating per-chunk results is
            // fine.
            const MAX_PARAMS: usize = 900;
            let mut out = Vec::with_capacity(ids.len());
            for chunk in ids.chunks(MAX_PARAMS) {
                let placeholders = vec!["?"; chunk.len()].join(",");
                let query = format!(
                    "SELECT {EVENT_COLUMNS} FROM events WHERE event_id IN ({placeholders})"
                );
                let mut stmt = conn.prepare(&query)?;
                // Wrap the `TryFrom<&Row>` so its `Result<_, Error>` becomes
                // a `rusqlite::Result<Result<_, Error>>` that `query_map`
                // accepts; we peel both layers in the loop below.
                let rows = stmt.query_map(params_from_iter(chunk.iter()), |row| {
                    Ok(EventRow::try_from(row))
                })?;
                for row in rows {
                    out.push(row??.into_event());
                }
            }
            Ok(out)
        })
        .await
    }

    async fn events_after(
        &self,
        pos: StreamPos,
        limit: usize,
    ) -> Result<Vec<(StreamPos, Event)>, StorageError> {
        let pos = i64::try_from(pos.0)
            .map_err(|_| Error::InvalidInput(format!("StreamPos {} exceeds i64::MAX", pos.0)))?;
        let limit_i64 = i64::try_from(limit)
            .map_err(|_| Error::InvalidInput(format!("limit {limit} exceeds i64::MAX")))?;

        let soft_filter = self.soft_failed_filter();
        self.run_read(move |conn| -> Result<Vec<(StreamPos, Event)>, Error> {
            // Client-visible reader: rejected events (always) and soft-failed
            // events (unless the client-side filter is disabled) are persisted
            // (federation policy) but must never reach a client timeline.
            // Federation reads go through `get_events` (by id, unfiltered) so
            // peers can still ground rejected ancestry.
            let query = format!(
                "SELECT stream_pos, {EVENT_COLUMNS} FROM events \
                 WHERE stream_pos > ? AND rejected = 0{soft_filter} \
                 ORDER BY stream_pos ASC LIMIT ?"
            );
            let mut stmt = conn.prepare(&query)?;
            let rows = stmt.query_map(params![pos, limit_i64], |row| {
                let stream_pos: i64 = row.get("stream_pos")?;
                Ok((stream_pos, EventRow::try_from(row)))
            })?;

            let mut out = Vec::new();
            for r in rows {
                let (sp, ev) = r?;
                let sp = u64::try_from(sp).map_err(|_| {
                    Error::Internal(format!("Invalid negative stream_pos {sp} in events table"))
                })?;
                out.push((StreamPos(sp), ev?.into_event()));
            }
            Ok(out)
        })
        .await
    }

    async fn room_messages(
        &self,
        room_id: &RoomId,
        from: Option<PaginationToken>,
        to: Option<PaginationToken>,
        dir: Direction,
        limit: usize,
    ) -> Result<(Vec<Event>, Option<PaginationToken>), StorageError> {
        let room_id = room_id.to_owned();
        // Fetch one extra row so we can distinguish "exactly `limit` events
        // remain" (return `None` token) from "more than `limit` remain"
        // (return a `Some` token).
        let fetch_limit_i64 = i64::try_from(limit.saturating_add(1))
            .map_err(|_| Error::InvalidInput(format!("limit {limit} exceeds i64::MAX")))?;
        // Default `from` per direction: Forward starts at 0, Backward at i64::MAX.
        let from_pos: i64 = match from {
            Some(t) => t.0,
            None => match dir {
                Direction::Forward => 0,
                Direction::Backward => i64::MAX,
            },
        };
        // Exclusive stop boundary. Unconstraining sentinels when `to` is None:
        // Forward never reaches i64::MAX, Backward never reaches i64::MIN.
        let to_pos: i64 = match to {
            Some(t) => t.0,
            None => match dir {
                Direction::Forward => i64::MAX,
                Direction::Backward => i64::MIN,
            },
        };

        let soft_filter = self.soft_failed_filter();
        self.run_read(
            move |conn| -> Result<(Vec<Event>, Option<PaginationToken>), Error> {
                // Pre-condition (trait: "the room must exist"). Surface a
                // violation rather than silently returning empty — caller
                // wants a fault, not a successful no-op.
                let exists: Option<i64> = conn
                    .query_row(
                        "SELECT 1 FROM rooms WHERE room_id = ?",
                        params![room_id.as_str()],
                        |row| row.get(0),
                    )
                    .optional()?;
                if exists.is_none() {
                    return Err(Error::InvalidInput(format!(
                        "unknown room: {}",
                        room_id.as_str()
                    )));
                }

                // `limit == 0` is degenerate: no row to hang a token on.
                if limit == 0 {
                    return Ok((Vec::new(), None));
                }

                // Synapse pagination-token convention (`generate_pagination_
                // where_clause`): a token points *after* the row it names. So
                // `from` is exclusive going forward but inclusive going
                // backward, and `to` is inclusive going forward but exclusive
                // going backward.
                let (from_cmp, to_cmp, order) = match dir {
                    Direction::Forward => (">", "<=", "ASC"),
                    Direction::Backward => ("<=", ">", "DESC"),
                };

                // Client-visible reader (see `events_after`): the filter is
                // in SQL so `LIMIT` counts visible rows and the sentinel /
                // continuation token track visible data only — a page that
                // straddles invisible rows skips them without shorting.
                let query = format!(
                    "SELECT stream_pos, {EVENT_COLUMNS} FROM events \
                     WHERE room_id = ? AND stream_pos {from_cmp} ? AND stream_pos {to_cmp} ? \
                     AND rejected = 0{soft_filter} \
                     ORDER BY stream_pos {order} LIMIT ?"
                );
                let mut stmt = conn.prepare(&query)?;
                let rows = stmt.query_map(
                    params![room_id.as_str(), from_pos, to_pos, fetch_limit_i64],
                    |row| {
                        let stream_pos: i64 = row.get("stream_pos")?;
                        Ok((stream_pos, EventRow::try_from(row)))
                    },
                )?;

                let mut events = Vec::with_capacity(limit);
                let mut last_in_page: Option<i64> = None;
                let mut overflow_seen = false;
                for r in rows {
                    let (sp, ev) = r?;
                    if events.len() == limit {
                        // Sentinel (limit+1)-th row materialised — there
                        // is more data past `last_in_page`. Don't include
                        // it in the page itself.
                        overflow_seen = true;
                        break;
                    }
                    last_in_page = Some(sp);
                    events.push(ev?.into_event());
                }

                // Only emit a token when the sentinel proved more data
                // exists. A "full but final" page (events.len() == limit
                // with no overflow row) terminates the stream cleanly.
                let next = if overflow_seen {
                    match last_in_page {
                        // The continuation token points *after* the last
                        // returned row. Forward `from` is exclusive, so the
                        // token is that row's position; backward `from` is
                        // inclusive, so subtract one to exclude the last row
                        // from the next page (Synapse `generate_next_token`).
                        // The token may be negative once backfilled events
                        // occupy the negative stream-position region.
                        Some(p) => {
                            let tok = match dir {
                                Direction::Forward => p,
                                Direction::Backward => p - 1,
                            };
                            Some(PaginationToken(tok))
                        }
                        None => None,
                    }
                } else {
                    None
                };

                Ok((events, next))
            },
        )
        .await
    }

    async fn room_stream_head(&self, room_id: &RoomId) -> Result<StreamPos, StorageError> {
        let room_id = room_id.to_owned();
        self.run_read(move |conn| -> Result<StreamPos, Error> {
            // `MAX` over an aggregate always returns one row; it is NULL (→
            // `None`) when the room holds no events, which we map to 0.
            let max: Option<i64> = conn.query_row(
                "SELECT MAX(stream_pos) FROM events WHERE room_id = ?",
                params![room_id.as_str()],
                |row| row.get(0),
            )?;
            let head = match max {
                Some(p) => u64::try_from(p).map_err(|_| {
                    Error::Internal(format!("negative stream_pos {p} in events table"))
                })?,
                None => 0,
            };
            Ok(StreamPos(head))
        })
        .await
    }

    async fn event_stream_pos(
        &self,
        room_id: &RoomId,
        event_id: &EventId,
    ) -> Result<Option<StreamPos>, StorageError> {
        let room_id = room_id.to_owned();
        let event_id = event_id.to_owned();
        self.run_read(move |conn| -> Result<Option<StreamPos>, Error> {
            let pos: Option<i64> = conn
                .query_row(
                    "SELECT stream_pos FROM events WHERE event_id = ? AND room_id = ?",
                    params![event_id.as_str(), room_id.as_str()],
                    |row| row.get(0),
                )
                .optional()?;
            Ok(pos.map(|p| StreamPos(p as u64)))
        })
        .await
    }

    async fn event_for_transaction(
        &self,
        room_id: &RoomId,
        sender: &UserId,
        event_type: &str,
        txn_id: &str,
    ) -> Result<Option<Event>, StorageError> {
        let room_id = room_id.to_owned();
        let sender = sender.to_owned();
        let event_type = event_type.to_owned();
        let txn_id = txn_id.to_owned();
        self.run_read(move |conn| -> Result<Option<Event>, Error> {
            let row = conn
                .query_row(
                    &format!(
                        "SELECT {EVENT_COLUMNS} FROM events \
                         WHERE room_id = ? AND sender = ? AND event_type = ? AND txn_id = ?"
                    ),
                    params![room_id.as_str(), sender.as_str(), event_type, txn_id],
                    |row| Ok(EventRow::try_from(row)),
                )
                .optional()?;
            Ok(row.transpose()?.map(EventRow::into_event))
        })
        .await
    }

    async fn client_event(
        &self,
        room_id: &RoomId,
        event_id: &EventId,
    ) -> Result<Option<Event>, StorageError> {
        let room_id = room_id.to_owned();
        let event_id = event_id.to_owned();
        let soft_filter = self.soft_failed_filter();
        self.run_read(move |conn| -> Result<Option<Event>, Error> {
            let row = conn
                .query_row(
                    &format!(
                        "SELECT {EVENT_COLUMNS} FROM events \
                         WHERE room_id = ? AND event_id = ? AND rejected = 0{soft_filter}"
                    ),
                    params![room_id.as_str(), event_id.as_str()],
                    |row| Ok(EventRow::try_from(row)),
                )
                .optional()?;
            Ok(row.transpose()?.map(EventRow::into_event))
        })
        .await
    }

    fn subscribe(&self) -> watch::Receiver<StreamPos> {
        SqliteStore::subscribe(self)
    }
}

/// Serialise a forward-extremity set to the JSON-array form stored in the
/// `rooms` columns. Mirror of `parse_event_id_set` in `rooms.rs`.
/// Serialisation of a list of typed ids can't fail in practice; any error
/// maps to `Internal`.
fn fe_json(fes: &BTreeSet<OwnedEventId>) -> Result<String, Error> {
    serde_json::to_string(&fes.iter().map(|id| id.as_str()).collect::<Vec<_>>())
        .map_err(|e| Error::Internal(format!("serialising forward_extremities: {e}")))
}

/// Insert one `outbox` row per destination for `event_id`, idempotent via the
/// `UNIQUE(destination, event_id)` constraint. Shared by `persist_event` and
/// `persist_resolved_event`; an empty `destinations` slice writes nothing.
fn insert_outbox_rows(
    tx: &Transaction,
    event_id: &str,
    destinations: &[OwnedServerName],
) -> Result<(), Error> {
    if destinations.is_empty() {
        return Ok(());
    }
    let mut stmt =
        tx.prepare("INSERT OR IGNORE INTO outbox (destination, event_id) VALUES (?, ?)")?;
    for dest in destinations {
        stmt.execute(params![dest.as_str(), event_id])?;
    }
    Ok(())
}

/// Insert one `pending_advertisements` row per destination owed a
/// forward-extremity advertisement for `room_id`, idempotent via the
/// `(destination, room_id)` PK (repeated triggers coalesce). An empty
/// `advertise_to` slice writes nothing. Called only from
/// `persist_resolved_event`, in the same transaction as the join.
fn insert_advertisement_rows(
    tx: &Transaction,
    room_id: &str,
    advertise_to: &[OwnedServerName],
) -> Result<(), Error> {
    if advertise_to.is_empty() {
        return Ok(());
    }
    let mut stmt = tx.prepare(
        "INSERT OR IGNORE INTO pending_advertisements (destination, room_id) VALUES (?, ?)",
    )?;
    for dest in advertise_to {
        stmt.execute(params![dest.as_str(), room_id])?;
    }
    Ok(())
}

/// Apply a resolved current-state delta within `tx`. Each `Some(id)` upserts
/// the `(room_id, event_type, state_key)` row to point at `id`; each `None`
/// removes the row. The upsert derives `event_id`'s `event_type` /
/// `state_key` / `membership` straight from the already-persisted `events`
/// row, so the delta need only carry the id. An upsert that affects zero rows
/// means the referenced event isn't persisted — a violation of the method's
/// pre-condition — surfaced as `Internal` rather than silently dropped.
fn apply_current_state_delta(
    tx: &Transaction<'_>,
    room_id: &str,
    delta: &BTreeMap<(String, String), Option<OwnedEventId>>,
) -> Result<(), Error> {
    for ((event_type, state_key), change) in delta {
        match change {
            Some(event_id) => {
                let affected = tx.execute(
                    "INSERT INTO current_state \
                         (room_id, event_type, state_key, event_id, membership) \
                     SELECT room_id, event_type, state_key, event_id, \
                            json_extract(json, '$.content.membership') \
                     FROM events WHERE event_id = ? \
                     ON CONFLICT(room_id, event_type, state_key) DO UPDATE SET \
                         event_id = excluded.event_id, \
                         membership = excluded.membership",
                    params![event_id.as_str()],
                )?;
                if affected == 0 {
                    return Err(Error::Internal(format!(
                        "current_state delta references unpersisted event {event_id}"
                    )));
                }
            }
            None => {
                tx.execute(
                    "DELETE FROM current_state \
                     WHERE room_id = ? AND event_type = ? AND state_key = ?",
                    params![room_id, event_type, state_key],
                )?;
            }
        }
    }
    Ok(())
}

/// Maintain the temporal `room_state` index for one freshly-written event.
///
/// Only an accepted state event enters the index: a non-state event never
/// changes resolved state, and a rejected event (federation persists rejects)
/// is not part of it. A state event that *loses* state resolution is still
/// recorded — it remains a state-DAG head a later event can name in its
/// `prev_state_events`, so its state-after must be resolvable; that it does not
/// move `current_state` (the FE-merge) is a separate concern.
///
/// The event's state-after is `resolve(state-after(prev_state_events)) ∪
/// {event}` — computed via the index itself (the parents are already recorded,
/// so this is a bounded read + resolve, never a recursive `prev_state_events`
/// walk).
///
/// Shared by `persist_resolved_event` (the apply path), `create_room` (the
/// linear createRoom batch), and `setup_room` (tests); each calls it inside its
/// write transaction so the index cannot desync from the `events` write, and so
/// every room we know about has a complete index.
pub(crate) fn maintain_room_state(
    tx: &Transaction<'_>,
    event: &Event,
    stream_pos: i64,
) -> Result<(), Error> {
    let Some(state_key) = event.state_key.as_deref() else {
        return Ok(());
    };
    if event.rejected {
        return Ok(());
    }
    let room_id = event.room_id.as_str();

    let mut state_after = {
        let provider = SqliteStateProvider::new(tx);
        let mut cache = StateBeforeCache::new();
        state_res::state_at_heads(&event.prev_state_events, &provider, &mut cache).map_err(|e| {
            Error::Internal(format!(
                "room_state: computing state_after({}): {e}",
                event.event_id
            ))
        })?
    };
    state_after.insert(
        (event.event_type.clone(), state_key.to_owned()),
        event.event_id.clone(),
    );

    apply_room_state_transition(tx, room_id, &state_after, stream_pos)
}

/// Record `state_after` (the resolved state-after the event at `stream_pos`)
/// into the temporal `room_state` index as a set of interval transitions.
///
/// The live set (`end_pos IS NULL`) is, by induction, the state-after the
/// previous state event in stream order. Diffing `state_after` against it per
/// slot:
///   * a slot whose value is unchanged is left open;
///   * a slot with a new value has the live row closed (`end_pos = stream_pos`)
///     and a fresh row opened (`start_pos = stream_pos`);
///   * a slot present live but absent from `state_after` is closed.
///
/// This keeps each slot's intervals disjoint, so the reconstruction query in
/// [`SqliteStateProvider::state_after`] never sees overlapping rows.
fn apply_room_state_transition(
    tx: &Transaction<'_>,
    room_id: &str,
    state_after: &StateMap<OwnedEventId>,
    stream_pos: i64,
) -> Result<(), Error> {
    // Live set = state-after the previous state event.
    let mut live: StateMap<String> = StateMap::new();
    {
        let mut stmt = tx.prepare(
            "SELECT event_type, state_key, event_id FROM room_state \
             WHERE room_id = ? AND end_pos IS NULL",
        )?;
        let rows = stmt.query_map(params![room_id], |row| {
            Ok((
                (row.get::<_, String>(0)?, row.get::<_, String>(1)?),
                row.get::<_, String>(2)?,
            ))
        })?;
        for r in rows {
            let (key, id) = r?;
            live.insert(key, id);
        }
    }

    let mut close = tx.prepare(
        "UPDATE room_state SET end_pos = ? \
         WHERE room_id = ? AND event_type = ? AND state_key = ? AND end_pos IS NULL",
    )?;
    let mut open = tx.prepare(
        "INSERT INTO room_state \
             (room_id, event_type, state_key, event_id, start_pos, end_pos) \
         VALUES (?, ?, ?, ?, ?, NULL)",
    )?;

    // New / changed slots.
    for ((event_type, state_key), id) in state_after {
        match live.get(&(event_type.clone(), state_key.clone())) {
            Some(current) if current == id.as_str() => {}
            Some(_) => {
                close.execute(params![stream_pos, room_id, event_type, state_key])?;
                open.execute(params![
                    room_id,
                    event_type,
                    state_key,
                    id.as_str(),
                    stream_pos
                ])?;
            }
            None => {
                open.execute(params![
                    room_id,
                    event_type,
                    state_key,
                    id.as_str(),
                    stream_pos
                ])?;
            }
        }
    }

    // Removed slots: live but no longer present.
    for (event_type, state_key) in live.keys() {
        if !state_after.contains_key(&(event_type.clone(), state_key.clone())) {
            close.execute(params![stream_pos, room_id, event_type, state_key])?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use deadpool_sqlite::rusqlite::params;
    use neutrino_event::Event;
    use neutrino_store::{
        Direction, EventStore, PaginationToken, RoomStore, StateStore, StorageError, StreamPos,
        WithStateProvider,
    };
    use ruma::{EventId, OwnedEventId, event_id, room_id, server_name};
    use serde_json::json;

    use std::sync::Arc;

    use neutrino_room::StateMap;
    use neutrino_room::provider::InMemoryStateProvider;
    use neutrino_room::state_res;

    use crate::SqliteStore;
    use crate::error::Error;
    use crate::tests::{
        ALICE_ROOM_ID, ALICE_USER_ID, BOB_ROOM_ID, BOB_USER_ID, create_event, make_event,
        make_event_with_raw_json, message, message_with_ts, name_event, setup_room, store,
    };

    /// Open an in-memory store with a single create event in `*ALICE_ROOM_ID`
    /// and return the store along with the create event (for tests that need
    /// its computed event_id).
    async fn store_with_room_and_create() -> (SqliteStore, Event) {
        let s = store().await;
        let ce = setup_room(&s, *ALICE_ROOM_ID, *ALICE_USER_ID).await;
        (s, ce)
    }

    /// Convenience wrapper for tests that don't need the create event id.
    async fn store_with_room() -> SqliteStore {
        store_with_room_and_create().await.0
    }

    /// A single-entry "set" delta for `(event_type, state_key)` → `id`.
    fn set_delta(
        event_type: &str,
        state_key: &str,
        id: &OwnedEventId,
    ) -> BTreeMap<(String, String), Option<OwnedEventId>> {
        BTreeMap::from([(
            (event_type.to_string(), state_key.to_string()),
            Some(id.clone()),
        )])
    }

    // EZ1: persist_resolved_event writes the event and applies a one-key
    // "set" delta to current_state, then replaces both forward-extremity
    // columns. The load half (`forward_extremities`) round-trips the
    // head-sets.
    #[tokio::test]
    async fn persist_resolved_event_state_event_updates_state_and_fe_columns() {
        let (s, create) = store_with_room_and_create().await;
        let name = name_event(*ALICE_ROOM_ID, *ALICE_USER_ID, "Room");
        let name_id = name.event_id.clone();
        let timeline: BTreeSet<OwnedEventId> = [name_id.clone()].into_iter().collect();
        let state: BTreeSet<OwnedEventId> = [create.event_id.clone(), name_id.clone()]
            .into_iter()
            .collect();
        let delta = set_delta("m.room.name", "", &name_id);

        s.persist_resolved_event(&name, &timeline, &state, &delta, &[], &[])
            .await
            .unwrap();

        assert_eq!(s.get_events(&[&name_id]).await.unwrap().len(), 1);
        let cs = s
            .current_state_event(*ALICE_ROOM_ID, "m.room.name", "")
            .await
            .unwrap();
        assert_eq!(cs.map(|e| e.event_id), Some(name_id));
        let (tl, st) = s
            .forward_extremities(*ALICE_ROOM_ID)
            .await
            .unwrap()
            .expect("room exists");
        assert_eq!(tl, timeline);
        assert_eq!(st, state);
    }

    // EZ2: persist_resolved_event for a non-state event (empty delta) moves
    // the timeline column but writes no current_state row.
    #[tokio::test]
    async fn persist_resolved_event_non_state_event_writes_no_current_state() {
        let (s, create) = store_with_room_and_create().await;
        let msg = message(*ALICE_ROOM_ID, *ALICE_USER_ID, "hi");
        let msg_id = msg.event_id.clone();
        let timeline: BTreeSet<OwnedEventId> = [msg_id.clone()].into_iter().collect();
        let state: BTreeSet<OwnedEventId> = [create.event_id.clone()].into_iter().collect();

        s.persist_resolved_event(&msg, &timeline, &state, &BTreeMap::new(), &[], &[])
            .await
            .unwrap();

        let (tl, st) = s
            .forward_extremities(*ALICE_ROOM_ID)
            .await
            .unwrap()
            .expect("room exists");
        assert_eq!(tl, timeline);
        assert_eq!(st, state);

        let current = s.current_room_state(*ALICE_ROOM_ID).await.unwrap();
        assert!(!current.values().any(|e| e.event_id == msg_id));
    }

    // EZ3: a `None` delta entry removes the current_state row. Set a name,
    // then persist a later event whose delta removes the name key, and
    // confirm the key is gone. (The carrier event is incidental — the test
    // exercises the delete branch of the delta applier.)
    #[tokio::test]
    async fn persist_resolved_event_delta_none_removes_current_state_key() {
        let (s, create) = store_with_room_and_create().await;
        let name = name_event(*ALICE_ROOM_ID, *ALICE_USER_ID, "Room");
        let name_id = name.event_id.clone();
        let fe1: BTreeSet<OwnedEventId> = [name_id.clone()].into_iter().collect();
        s.persist_resolved_event(
            &name,
            &fe1,
            &fe1,
            &set_delta("m.room.name", "", &name_id),
            &[],
            &[],
        )
        .await
        .unwrap();
        assert!(
            s.current_state_event(*ALICE_ROOM_ID, "m.room.name", "")
                .await
                .unwrap()
                .is_some()
        );

        let msg = message(*ALICE_ROOM_ID, *ALICE_USER_ID, "hi");
        let msg_id = msg.event_id.clone();
        let fe2: BTreeSet<OwnedEventId> = [msg_id].into_iter().collect();
        let state_fe: BTreeSet<OwnedEventId> = [create.event_id.clone()].into_iter().collect();
        let remove: BTreeMap<(String, String), Option<OwnedEventId>> =
            BTreeMap::from([(("m.room.name".to_string(), String::new()), None)]);
        s.persist_resolved_event(&msg, &fe2, &state_fe, &remove, &[], &[])
            .await
            .unwrap();

        assert!(
            s.current_state_event(*ALICE_ROOM_ID, "m.room.name", "")
                .await
                .unwrap()
                .is_none()
        );
    }

    // EZ4: a "set" delta referencing an event that isn't persisted is a
    // pre-condition violation → Internal (0 rows affected by the upsert).
    #[tokio::test]
    async fn persist_resolved_event_delta_unpersisted_target_errors() {
        let (s, _create) = store_with_room_and_create().await;
        let msg = message(*ALICE_ROOM_ID, *ALICE_USER_ID, "hi");
        let msg_id = msg.event_id.clone();
        let fe: BTreeSet<OwnedEventId> = [msg_id].into_iter().collect();
        let ghost = event_id!("$ghost:example.org").to_owned();
        let delta = set_delta("m.room.name", "", &ghost);

        let result = s
            .persist_resolved_event(&msg, &fe, &fe, &delta, &[], &[])
            .await;
        assert!(
            matches!(result, Err(StorageError::Internal(_))),
            "{result:?}"
        );
    }

    // EZ5: the soft_failed verdict round-trips through the event row.
    #[tokio::test]
    async fn persist_resolved_event_round_trips_soft_failed_flag() {
        let s = store_with_room().await;
        let mut msg = message(*ALICE_ROOM_ID, *ALICE_USER_ID, "hi");
        msg.soft_failed = true;
        let msg_id = msg.event_id.clone();
        let fe: BTreeSet<OwnedEventId> = [msg_id.clone()].into_iter().collect();

        s.persist_resolved_event(&msg, &fe, &fe, &BTreeMap::new(), &[], &[])
            .await
            .unwrap();

        let got = s.get_events(&[&msg_id]).await.unwrap();
        assert_eq!(got.len(), 1);
        assert!(got[0].soft_failed);
    }

    #[tokio::test]
    async fn event_for_transaction_finds_the_sender_room_and_types_event() {
        let s = store_with_room().await;
        setup_room(&s, *BOB_ROOM_ID, *ALICE_USER_ID).await;
        let mut msg = message(*ALICE_ROOM_ID, *ALICE_USER_ID, "hi");
        msg.transaction_id = Some("txn-1".to_owned());
        let msg_id = msg.event_id.clone();
        let fe: BTreeSet<OwnedEventId> = [msg_id.clone()].into_iter().collect();

        s.persist_resolved_event(&msg, &fe, &fe, &BTreeMap::new(), &[], &[])
            .await
            .unwrap();

        let lookup = |room, user, event_type, txn_id| {
            s.event_for_transaction(room, user, event_type, txn_id)
        };
        let found = lookup(*ALICE_ROOM_ID, *ALICE_USER_ID, "m.room.message", "txn-1")
            .await
            .unwrap()
            .expect("event for txn-1");
        assert_eq!(found.event_id, msg_id);
        assert_eq!(found.transaction_id.as_deref(), Some("txn-1"));
        for (room, user, event_type, txn_id) in [
            (*ALICE_ROOM_ID, *ALICE_USER_ID, "m.room.message", "txn-2"),
            (*ALICE_ROOM_ID, *BOB_USER_ID, "m.room.message", "txn-1"),
            (*ALICE_ROOM_ID, *ALICE_USER_ID, "m.reaction", "txn-1"),
            (*BOB_ROOM_ID, *ALICE_USER_ID, "m.room.message", "txn-1"),
        ] {
            assert!(
                lookup(room, user, event_type, txn_id)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
    }

    #[tokio::test]
    async fn a_transaction_id_names_one_event_per_sender_room_and_type() {
        let s = store_with_room().await;
        let mut first = message(*ALICE_ROOM_ID, *ALICE_USER_ID, "first");
        first.transaction_id = Some("txn-1".to_owned());
        let mut second = message_with_ts(*ALICE_ROOM_ID, *ALICE_USER_ID, "second", 1);
        second.transaction_id = Some("txn-1".to_owned());
        let fe: BTreeSet<OwnedEventId> = [first.event_id.clone()].into_iter().collect();

        s.persist_resolved_event(&first, &fe, &fe, &BTreeMap::new(), &[], &[])
            .await
            .unwrap();
        let fe: BTreeSet<OwnedEventId> = [second.event_id.clone()].into_iter().collect();
        let err = s
            .persist_resolved_event(&second, &fe, &fe, &BTreeMap::new(), &[], &[])
            .await
            .expect_err("a second event under txn-1");
        assert!(err.to_string().contains("txn_id"), "{err}");
    }

    #[tokio::test]
    async fn client_event_withholds_rejected_events_and_other_rooms() {
        let s = store_with_room().await;
        setup_room(&s, *BOB_ROOM_ID, *ALICE_USER_ID).await;
        let accepted = message(*ALICE_ROOM_ID, *ALICE_USER_ID, "accepted");
        let mut rejected = message_with_ts(*ALICE_ROOM_ID, *ALICE_USER_ID, "rejected", 1);
        rejected.rejected = true;
        for event in [&accepted, &rejected] {
            s.persist_event(event, &[]).await.unwrap();
        }

        let found = s
            .client_event(*ALICE_ROOM_ID, &accepted.event_id)
            .await
            .unwrap();
        assert_eq!(found.map(|e| e.event_id), Some(accepted.event_id.clone()));
        assert!(
            s.client_event(*ALICE_ROOM_ID, &rejected.event_id)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            s.client_event(*BOB_ROOM_ID, &accepted.event_id)
                .await
                .unwrap()
                .is_none()
        );
    }

    // The client-side soft-fail filter is parameterised: hidden from
    // `/messages` by default (production), visible when
    // `client_hides_soft_failed(false)` (the convergence harness, so an
    // order-dependent soft-fail verdict doesn't diverge client timelines).
    #[tokio::test]
    async fn room_messages_soft_fail_visibility_is_parameterised() {
        async fn soft_failed_visible(hide: bool) -> bool {
            let s = SqliteStore::open_in_memory()
                .await
                .unwrap()
                .client_hides_soft_failed(hide);
            setup_room(&s, *ALICE_ROOM_ID, *ALICE_USER_ID).await;
            let mut msg = message(*ALICE_ROOM_ID, *ALICE_USER_ID, "sf");
            msg.soft_failed = true;
            let id = msg.event_id.clone();
            let fe: BTreeSet<OwnedEventId> = [id.clone()].into_iter().collect();
            s.persist_resolved_event(&msg, &fe, &fe, &BTreeMap::new(), &[], &[])
                .await
                .unwrap();
            let (msgs, _) = s
                .room_messages(*ALICE_ROOM_ID, None, None, Direction::Forward, 100)
                .await
                .unwrap();
            msgs.iter().any(|e| e.event_id == id)
        }
        assert!(
            !soft_failed_visible(true).await,
            "default hides soft-failed from /messages"
        );
        assert!(
            soft_failed_visible(false).await,
            "filter off makes soft-failed visible in /messages"
        );
    }

    // E2: persist_event for unknown room → InvalidInput (FK violation)
    #[tokio::test]
    async fn persist_event_rejects_unknown_room() {
        let s = store().await;
        let msg = message(*ALICE_ROOM_ID, *ALICE_USER_ID, "hi");
        let result = s.persist_event(&msg, &[]).await;
        assert!(matches!(result, Err(StorageError::InvalidInput(_))));
    }

    // E3: duplicate event_id → InvalidInput (UNIQUE violation)
    #[tokio::test]
    async fn persist_event_rejects_duplicate_event_id() {
        let s = store_with_room().await;
        let msg = message(*ALICE_ROOM_ID, *ALICE_USER_ID, "hi");
        s.persist_event(&msg, &[]).await.unwrap();
        let dup = message(*ALICE_ROOM_ID, *ALICE_USER_ID, "again");
        let result = s.persist_event(&dup, &[]).await;
        assert!(matches!(result, Err(StorageError::InvalidInput(_))));
    }

    // Helper: write a hand-rolled `Event` via the raw `write_into_tx`
    // path. These tests intentionally use malformed/mismatched raw bytes
    // whose id wouldn't agree with the column event_id — that disagreement
    // is what the storage-layer validation under test has to catch.
    async fn write_event_directly(
        s: &SqliteStore,
        ev: &neutrino_event::Event,
    ) -> Result<(), neutrino_store::StorageError> {
        let row = crate::row::EventRow::unchecked(ev).to_owned();
        s.run_write(move |conn| -> Result<(), Error> {
            let tx = conn.transaction()?;
            row.write_into_tx(&tx)?;
            tx.commit()?;
            Ok(())
        })
        .await
    }

    // E4: malformed JSON shape (top-level is a string)
    #[tokio::test]
    async fn persist_event_rejects_invalid_json() {
        let s = store_with_room().await;
        let bad = make_event_with_raw_json(
            event_id!("$m1:example.com"),
            *ALICE_ROOM_ID,
            *ALICE_USER_ID,
            "m.room.message",
            None,
            "\"not an object\"",
        );
        let result = write_event_directly(&s, &bad).await;
        assert!(matches!(result, Err(StorageError::InvalidInput(_))));
    }

    // E4a-d: `Event` columns must agree with the raw JSON copy on
    // every axis where both are present. Defence-in-depth at the storage
    // write boundary — a buggy caller (or a future code path) that
    // builds a `Event` with column values disagreeing with the
    // JSON would otherwise silently desync the two surfaces (column
    // reads vs. wire re-emission).
    #[tokio::test]
    async fn persist_event_rejects_event_type_column_json_mismatch() {
        let s = store_with_room().await;
        // Column says `m.room.message`; JSON says `m.room.member`.
        let bad = make_event_with_raw_json(
            event_id!("$m1:example.com"),
            *ALICE_ROOM_ID,
            *ALICE_USER_ID,
            "m.room.message",
            None,
            r#"{
                "type": "m.room.member",
                "room_id": "!r1:example.com",
                "sender": "@alice:example.com",
                "state_key": null,
                "content": {},
                "origin_server_ts": 0,
                "prev_events": [],
                "prev_state_events": []
            }"#,
        );
        let result = write_event_directly(&s, &bad).await;
        assert!(matches!(result, Err(StorageError::InvalidInput(_))));
    }

    #[tokio::test]
    async fn persist_event_rejects_room_id_column_json_mismatch() {
        let s = store_with_room().await;
        let bad = make_event_with_raw_json(
            event_id!("$m1:example.com"),
            *ALICE_ROOM_ID,
            *ALICE_USER_ID,
            "m.room.message",
            None,
            r#"{
                "type": "m.room.message",
                "room_id": "!r2:example.com",
                "sender": "@alice:example.com",
                "state_key": null,
                "content": {},
                "origin_server_ts": 0,
                "prev_events": [],
                "prev_state_events": []
            }"#,
        );
        let result = write_event_directly(&s, &bad).await;
        assert!(matches!(result, Err(StorageError::InvalidInput(_))));
    }

    #[tokio::test]
    async fn persist_event_rejects_sender_column_json_mismatch() {
        let s = store_with_room().await;
        let bad = make_event_with_raw_json(
            event_id!("$m1:example.com"),
            *ALICE_ROOM_ID,
            *ALICE_USER_ID,
            "m.room.message",
            None,
            r#"{
                "type": "m.room.message",
                "room_id": "!r1:example.com",
                "sender": "@bob:example.com",
                "state_key": null,
                "content": {},
                "origin_server_ts": 0,
                "prev_events": [],
                "prev_state_events": []
            }"#,
        );
        let result = write_event_directly(&s, &bad).await;
        assert!(matches!(result, Err(StorageError::InvalidInput(_))));
    }

    #[tokio::test]
    async fn persist_event_rejects_state_key_column_json_mismatch() {
        let s = store_with_room().await;
        // Column says state_key = Some(""); JSON says state_key = "wrong".
        let bad = make_event_with_raw_json(
            event_id!("$n1:example.com"),
            *ALICE_ROOM_ID,
            *ALICE_USER_ID,
            "m.room.name",
            Some(""),
            r#"{
                "type": "m.room.name",
                "room_id": "!r1:example.com",
                "sender": "@alice:example.com",
                "state_key": "wrong",
                "content": {"name": "X"},
                "origin_server_ts": 0,
                "prev_events": [],
                "prev_state_events": []
            }"#,
        );
        let result = write_event_directly(&s, &bad).await;
        assert!(matches!(result, Err(StorageError::InvalidInput(_))));
    }

    // E4e: JSON omitting any of the cross-checked fields is allowed — the
    // column is the canonical value, and a caller is free to elide
    // redundant fields from the JSON copy. (Today's test helpers always
    // emit them, but the trait surface doesn't require it.)
    #[tokio::test]
    async fn persist_event_accepts_json_missing_cross_check_fields() {
        let s = store_with_room().await;
        let ok = make_event_with_raw_json(
            event_id!("$m1:example.com"),
            *ALICE_ROOM_ID,
            *ALICE_USER_ID,
            "m.room.message",
            None,
            r#"{
                "content": {"body": "hi", "msgtype": "m.text"},
                "origin_server_ts": 0,
                "prev_events": [],
                "prev_state_events": []
            }"#,
        );
        write_event_directly(&s, &ok).await.unwrap();
    }

    // E17: empty ids → empty result, no SQL run
    #[tokio::test]
    async fn get_events_empty_ids_returns_empty() {
        let s = store().await;
        assert!(s.get_events(&[]).await.unwrap().is_empty());
    }

    // E18: unknown ids → empty result
    #[tokio::test]
    async fn get_events_unknown_returns_empty() {
        let s = store().await;
        let id = event_id!("$nope:example.com");
        assert!(s.get_events(&[id]).await.unwrap().is_empty());
    }

    // E19: mix of known + unknown returns only known
    #[tokio::test]
    async fn get_events_partial_match_returns_subset() {
        let s = store_with_room().await;
        let msg = message(*ALICE_ROOM_ID, *ALICE_USER_ID, "hi");
        let known_id = msg.event_id.clone();
        s.persist_event(&msg, &[]).await.unwrap();

        let unknown = event_id!("$nope:example.com");
        let result = s.get_events(&[&known_id, unknown]).await.unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].event_id.as_str(), known_id.as_str());
    }

    // E20: StreamPos(0) returns all events
    #[tokio::test]
    async fn events_after_zero_returns_all() {
        let s = store_with_room().await;
        // Distinct ts so the two messages get distinct event_ids (v12
        // redaction strips body for m.room.message).
        let m1 = message_with_ts(*ALICE_ROOM_ID, *ALICE_USER_ID, "a", 1);
        let m2 = message_with_ts(*ALICE_ROOM_ID, *ALICE_USER_ID, "b", 2);
        s.persist_event(&m1, &[]).await.unwrap();
        s.persist_event(&m2, &[]).await.unwrap();

        let result = s.events_after(StreamPos(0), 100).await.unwrap();
        assert_eq!(result.len(), 3); // create + 2 messages
    }

    // E21: limit honored
    #[tokio::test]
    async fn events_after_respects_limit() {
        let s = store_with_room().await;
        for i in 0..5 {
            let m = message_with_ts(*ALICE_ROOM_ID, *ALICE_USER_ID, "x", i as u64 + 1);
            s.persist_event(&m, &[]).await.unwrap();
        }
        let result = s.events_after(StreamPos(0), 3).await.unwrap();
        assert_eq!(result.len(), 3);
    }

    // E22: strictly ascending stream_pos
    #[tokio::test]
    async fn events_after_ascending() {
        let s = store_with_room().await;
        for i in 0..3 {
            let m = message_with_ts(*ALICE_ROOM_ID, *ALICE_USER_ID, "x", i as u64 + 1);
            s.persist_event(&m, &[]).await.unwrap();
        }
        let result = s.events_after(StreamPos(0), 100).await.unwrap();
        for w in result.windows(2) {
            assert!(w[0].0 < w[1].0);
        }
    }

    // E22b: `events_after` is intentionally global — no `room_id` filter.
    // Sliding sync's per-connection state walks the cross-room stream and
    // post-filters in the handler, so the trait surface returns events
    // from every room interleaved in commit order. Pin the behaviour with
    // a multi-room test so a future change that adds room-scoping (or
    // drops it) is flagged.
    #[tokio::test]
    async fn events_after_returns_events_across_rooms() {
        let s = store().await;
        setup_room(&s, *ALICE_ROOM_ID, *ALICE_USER_ID).await;
        setup_room(&s, *BOB_ROOM_ID, *ALICE_USER_ID).await;
        s.persist_event(&message(*ALICE_ROOM_ID, *ALICE_USER_ID, "in A"), &[])
            .await
            .unwrap();
        s.persist_event(&message(*BOB_ROOM_ID, *ALICE_USER_ID, "in B"), &[])
            .await
            .unwrap();

        let result = s.events_after(StreamPos(0), 100).await.unwrap();
        let rooms: std::collections::HashSet<&str> =
            result.iter().map(|(_, e)| e.room_id.as_str()).collect();
        assert!(
            rooms.contains(ALICE_ROOM_ID.as_str()),
            "events_after must surface room A events"
        );
        assert!(
            rooms.contains(BOB_ROOM_ID.as_str()),
            "events_after must surface room B events"
        );
        assert_eq!(
            result.len(),
            4,
            "expected 2 creates + 2 messages across both rooms"
        );
    }

    // E33: huge starting pos → empty
    #[tokio::test]
    async fn events_after_high_pos_returns_empty() {
        let s = store_with_room().await;
        let result = s
            .events_after(StreamPos(i64::MAX as u64), 100)
            .await
            .unwrap();
        assert!(result.is_empty());
    }

    // E34: client-visibility filter. Rejected and soft-failed events are
    // persisted but must never surface via `events_after` (the sync feed) —
    // while `get_events` (the federation read) still returns them, so peers
    // can ground rejected ancestry (MSC4242).
    #[tokio::test]
    async fn events_after_excludes_rejected_and_soft_failed() {
        let s = store_with_room().await;
        let visible = message_with_ts(*ALICE_ROOM_ID, *ALICE_USER_ID, "seen", 1);
        let mut rejected = message_with_ts(*ALICE_ROOM_ID, *ALICE_USER_ID, "rejected", 2);
        rejected.rejected = true;
        let mut soft = message_with_ts(*ALICE_ROOM_ID, *ALICE_USER_ID, "soft", 3);
        soft.soft_failed = true;
        for ev in [&visible, &rejected, &soft] {
            s.persist_event(ev, &[]).await.unwrap();
        }

        let stream = s.events_after(StreamPos(0), 100).await.unwrap();
        let ids: Vec<&str> = stream.iter().map(|(_, e)| e.event_id.as_str()).collect();
        assert!(ids.contains(&visible.event_id.as_str()));
        assert!(!ids.contains(&rejected.event_id.as_str()));
        assert!(!ids.contains(&soft.event_id.as_str()));

        // Federation parity pin: `get_events` is the unfiltered by-id read.
        let fed = s
            .get_events(&[&rejected.event_id, &soft.event_id])
            .await
            .unwrap();
        assert_eq!(fed.len(), 2, "get_events must still serve invisible events");
    }

    // E35: invisible rows don't burn `limit` — the filter is in SQL, so a
    // page fills with visible events even when invisible rows sit between
    // them.
    #[tokio::test]
    async fn room_messages_invisible_rows_do_not_count_against_limit() {
        let s = store_with_room().await;
        let v1 = message_with_ts(*ALICE_ROOM_ID, *ALICE_USER_ID, "v1", 1);
        let mut r = message_with_ts(*ALICE_ROOM_ID, *ALICE_USER_ID, "rejected", 2);
        r.rejected = true;
        let mut sf = message_with_ts(*ALICE_ROOM_ID, *ALICE_USER_ID, "soft", 3);
        sf.soft_failed = true;
        let v2 = message_with_ts(*ALICE_ROOM_ID, *ALICE_USER_ID, "v2", 4);
        for ev in [&v1, &r, &sf, &v2] {
            s.persist_event(ev, &[]).await.unwrap();
        }

        // Backward page of 2 from the head: both visible messages, straddling
        // the two invisible rows between them.
        let (events, _next) = s
            .room_messages(*ALICE_ROOM_ID, None, None, Direction::Backward, 2)
            .await
            .unwrap();
        let ids: Vec<&str> = events.iter().map(|e| e.event_id.as_str()).collect();
        assert_eq!(ids, vec![v2.event_id.as_str(), v1.event_id.as_str()]);
    }

    // E36: pagination tokens stay correct across invisible rows — a page
    // ending just before an invisible run resumes at the next *visible*
    // event, neither repeating nor leaking the invisible ones.
    #[tokio::test]
    async fn room_messages_pagination_skips_invisible_rows() {
        let s = store_with_room().await;
        let v1 = message_with_ts(*ALICE_ROOM_ID, *ALICE_USER_ID, "v1", 1);
        let mut r = message_with_ts(*ALICE_ROOM_ID, *ALICE_USER_ID, "rejected", 2);
        r.rejected = true;
        let v2 = message_with_ts(*ALICE_ROOM_ID, *ALICE_USER_ID, "v2", 3);
        for ev in [&v1, &r, &v2] {
            s.persist_event(ev, &[]).await.unwrap();
        }

        let (page1, next) = s
            .room_messages(*ALICE_ROOM_ID, None, None, Direction::Backward, 1)
            .await
            .unwrap();
        assert_eq!(page1[0].event_id, v2.event_id);
        let tok = next.expect("more visible events remain");

        let (page2, _next) = s
            .room_messages(*ALICE_ROOM_ID, Some(tok), None, Direction::Backward, 1)
            .await
            .unwrap();
        assert_eq!(
            page2[0].event_id, v1.event_id,
            "the rejected row between the pages must be skipped, not returned"
        );
    }

    // E23: Forward, from=None → ascending from earliest
    #[tokio::test]
    async fn room_messages_forward_default_from() {
        let s = store_with_room().await;
        let m1 = message_with_ts(*ALICE_ROOM_ID, *ALICE_USER_ID, "a", 1);
        let m2 = message_with_ts(*ALICE_ROOM_ID, *ALICE_USER_ID, "b", 2);
        s.persist_event(&m1, &[]).await.unwrap();
        s.persist_event(&m2, &[]).await.unwrap();

        let (events, _next) = s
            .room_messages(*ALICE_ROOM_ID, None, None, Direction::Forward, 10)
            .await
            .unwrap();
        let types: Vec<&str> = events.iter().map(|e| e.event_type.as_str()).collect();
        assert_eq!(types, ["m.room.create", "m.room.message", "m.room.message"]);
    }

    // E24: Backward, from=None → descending from latest
    #[tokio::test]
    async fn room_messages_backward_default_from() {
        let (s, ce) = store_with_room_and_create().await;
        let m1 = message_with_ts(*ALICE_ROOM_ID, *ALICE_USER_ID, "a", 1);
        let id_m1 = m1.event_id.clone();
        let m2 = message_with_ts(*ALICE_ROOM_ID, *ALICE_USER_ID, "b", 2);
        let id_m2 = m2.event_id.clone();
        s.persist_event(&m1, &[]).await.unwrap();
        s.persist_event(&m2, &[]).await.unwrap();

        let (events, _next) = s
            .room_messages(*ALICE_ROOM_ID, None, None, Direction::Backward, 10)
            .await
            .unwrap();
        let ids: Vec<&str> = events.iter().map(|e| e.event_id.as_str()).collect();
        assert_eq!(ids, [id_m2.as_str(), id_m1.as_str(), ce.event_id.as_str()]);
    }

    // E25: short page → no next token
    #[tokio::test]
    async fn room_messages_short_page_returns_no_token() {
        let s = store_with_room().await;
        // One create event total. Asking for 10 → page is 1 item → no token.
        let (events, next) = s
            .room_messages(*ALICE_ROOM_ID, None, None, Direction::Forward, 10)
            .await
            .unwrap();
        assert_eq!(events.len(), 1);
        assert!(next.is_none());
    }

    // E26: pagination round-trip — page, then continue
    #[tokio::test]
    async fn room_messages_pagination_roundtrip() {
        let s = store_with_room().await;
        for i in 0..4 {
            let m = message_with_ts(*ALICE_ROOM_ID, *ALICE_USER_ID, "x", i as u64 + 1);
            s.persist_event(&m, &[]).await.unwrap();
        }
        let room = *ALICE_ROOM_ID;

        // First page of 2 events (forward).
        let (page1, next1) = s
            .room_messages(room, None, None, Direction::Forward, 2)
            .await
            .unwrap();
        assert_eq!(page1.len(), 2);
        let token = next1.unwrap();

        // Second page using the token.
        let (page2, next2) = s
            .room_messages(room, Some(token.clone()), None, Direction::Forward, 2)
            .await
            .unwrap();
        assert_eq!(page2.len(), 2);

        // No event_id appears in both pages.
        let p1_ids: Vec<&str> = page1.iter().map(|e| e.event_id.as_str()).collect();
        for ev in &page2 {
            assert!(!p1_ids.contains(&ev.event_id.as_str()));
        }

        // Third page should be empty (5 total events, 2+2 consumed → 1 left,
        // but we asked for 2 — third call returns the last one with no token).
        let (page3, next3) = s
            .room_messages(room, next2, None, Direction::Forward, 2)
            .await
            .unwrap();
        assert_eq!(page3.len(), 1);
        assert!(next3.is_none());
    }

    // E33: page size matches remaining exactly → no next token (trait
    // post-condition: "token is None when no further events exist").
    // Distinguishes "full page + more" from "full page + nothing past it".
    #[tokio::test]
    async fn room_messages_exact_remaining_returns_no_token() {
        let s = store_with_room().await;
        // store_with_room has 1 create event; add 1 more so total = 2.
        s.persist_event(&message(*ALICE_ROOM_ID, *ALICE_USER_ID, "hi"), &[])
            .await
            .unwrap();
        let (events, next) = s
            .room_messages(*ALICE_ROOM_ID, None, None, Direction::Forward, 2)
            .await
            .unwrap();
        assert_eq!(events.len(), 2);
        assert!(next.is_none());
    }

    // E34: limit == 0 short-circuits — empty page, no token, even
    // when more events exist. Degenerate caller input but defined.
    #[tokio::test]
    async fn room_messages_zero_limit_returns_empty() {
        let s = store_with_room().await;
        s.persist_event(&message(*ALICE_ROOM_ID, *ALICE_USER_ID, "hi"), &[])
            .await
            .unwrap();
        let (events, next) = s
            .room_messages(*ALICE_ROOM_ID, None, None, Direction::Forward, 0)
            .await
            .unwrap();
        assert!(events.is_empty());
        assert!(next.is_none());
    }

    // E27: events from a different room not returned
    #[tokio::test]
    async fn room_messages_filters_by_room_id() {
        let s = store_with_room().await;
        // Set up a second room via raw SQL (bypassing RoomStore).
        setup_room(&s, *BOB_ROOM_ID, *ALICE_USER_ID).await;
        let m_r1 = message(*ALICE_ROOM_ID, *ALICE_USER_ID, "in r1");
        let m_r2 = message(*BOB_ROOM_ID, *ALICE_USER_ID, "in r2");
        s.persist_event(&m_r1, &[]).await.unwrap();
        s.persist_event(&m_r2, &[]).await.unwrap();

        let (events, _) = s
            .room_messages(*ALICE_ROOM_ID, None, None, Direction::Forward, 10)
            .await
            .unwrap();
        for ev in &events {
            assert_eq!(ev.room_id.as_str(), ALICE_ROOM_ID.as_str());
        }
    }

    // E32: room_messages for unknown room → InvalidInput (precondition violation)
    #[tokio::test]
    async fn room_messages_unknown_room_errors() {
        let s = store().await;
        let unknown = room_id!("!nope:example.com");
        let result = s
            .room_messages(unknown, None, None, Direction::Forward, 10)
            .await;
        assert!(matches!(result, Err(StorageError::InvalidInput(_))));
    }

    // E50: Forward `to` bound is INCLUSIVE (Synapse convention — a token
    // points *after* the row it names). Bounding a forward query at a probe's
    // continuation token reproduces exactly that probe's page: the token sits
    // after the page's last event, the inclusive `to` keeps that event, and
    // the (limit+1)-th overflow row stays excluded. Under an exclusive `to`
    // this page would come back one event short.
    #[tokio::test]
    async fn room_messages_forward_to_is_inclusive() {
        let s = store_with_room().await;
        for i in 0..4 {
            let m = message_with_ts(*ALICE_ROOM_ID, *ALICE_USER_ID, "x", i as u64 + 1);
            s.persist_event(&m, &[]).await.unwrap();
        }

        // Probe: first two events forward, plus a continuation token.
        let (probe, tok) = s
            .room_messages(*ALICE_ROOM_ID, None, None, Direction::Forward, 2)
            .await
            .unwrap();
        assert_eq!(probe.len(), 2);
        let stop = tok.expect("more than two events seeded");

        // Stopping at that token reproduces exactly the probe's page.
        let (bounded, _) = s
            .room_messages(*ALICE_ROOM_ID, None, Some(stop), Direction::Forward, 100)
            .await
            .unwrap();
        let bounded_ids: Vec<&str> = bounded.iter().map(|e| e.event_id.as_str()).collect();
        let probe_ids: Vec<&str> = probe.iter().map(|e| e.event_id.as_str()).collect();
        assert_eq!(
            bounded_ids, probe_ids,
            "forward `to` is inclusive: bounding at a probe token reproduces its page"
        );
    }

    // E51: `to = None` is unbounded — a no-stop query returns every event in
    // range and is never truncated.
    #[tokio::test]
    async fn room_messages_to_none_matches_unbounded() {
        let s = store_with_room().await;
        for i in 0..3 {
            let m = message_with_ts(*ALICE_ROOM_ID, *ALICE_USER_ID, "x", i as u64 + 1);
            s.persist_event(&m, &[]).await.unwrap();
        }
        let (events, next) = s
            .room_messages(*ALICE_ROOM_ID, None, None, Direction::Backward, 100)
            .await
            .unwrap();
        // 1 create + 3 messages, all fit in one page → no further token.
        assert_eq!(events.len(), 4, "all seeded events returned");
        assert!(next.is_none(), "all events fit, so no further token");
    }

    // E52: Backward `to` bound is EXCLUSIVE, and the backward continuation
    // token is offset by one (Synapse `generate_next_token`) precisely so the
    // exclusive `to` lands correctly. Bounding a backward query at a probe's
    // token reproduces exactly that probe's page — the mirror of E50 for the
    // backward bound pair. Under an exclusive-`from`/no-offset scheme this
    // page would come back one event short.
    #[tokio::test]
    async fn room_messages_backward_to_is_exclusive() {
        let s = store_with_room().await;
        for i in 0..4 {
            let m = message_with_ts(*ALICE_ROOM_ID, *ALICE_USER_ID, "x", i as u64 + 1);
            s.persist_event(&m, &[]).await.unwrap();
        }

        let (probe, tok) = s
            .room_messages(*ALICE_ROOM_ID, None, None, Direction::Backward, 2)
            .await
            .unwrap();
        assert_eq!(probe.len(), 2);
        let stop = tok.expect("more than two events seeded");

        let (bounded, _) = s
            .room_messages(*ALICE_ROOM_ID, None, Some(stop), Direction::Backward, 100)
            .await
            .unwrap();
        let bounded_ids: Vec<&str> = bounded.iter().map(|e| e.event_id.as_str()).collect();
        let probe_ids: Vec<&str> = probe.iter().map(|e| e.event_id.as_str()).collect();
        assert_eq!(
            bounded_ids, probe_ids,
            "backward `to` is exclusive: bounding at a probe token reproduces its page"
        );
    }

    // E53: `room_stream_head` is room-scoped — it returns *this* room's newest
    // stream_pos, never the global maximum (which can belong to another room).
    #[tokio::test]
    async fn room_stream_head_is_room_scoped() {
        let s = store_with_room().await; // create event in ALICE_ROOM
        s.persist_event(&message(*ALICE_ROOM_ID, *ALICE_USER_ID, "a"), &[])
            .await
            .unwrap();
        // A second room whose event is persisted *after* Alice's → Bob's room
        // owns the global stream head.
        setup_room(&s, *BOB_ROOM_ID, *ALICE_USER_ID).await;
        s.persist_event(&message(*BOB_ROOM_ID, *ALICE_USER_ID, "b"), &[])
            .await
            .unwrap();

        // Ground truth from the raw stream: Alice's max stream_pos vs the
        // global max (Bob's later event). Read positions directly via
        // `events_after` rather than a pagination token, whose value is offset
        // by the Synapse continuation convention.
        let all = s.events_after(StreamPos(0), 1000).await.unwrap();
        let alice_max = all
            .iter()
            .filter(|(_, e)| e.room_id.as_str() == ALICE_ROOM_ID.as_str())
            .map(|(sp, _)| sp.0)
            .max()
            .expect("Alice's room has events");
        let global_max = all.iter().map(|(sp, _)| sp.0).max().expect("events exist");
        assert!(
            global_max > alice_max,
            "Bob's later event owns the global max"
        );

        let head = s.room_stream_head(*ALICE_ROOM_ID).await.unwrap();
        assert_eq!(
            head.0, alice_max,
            "head is Alice's newest event, not Bob's later one"
        );
        // The global watch has advanced past Alice's room head onto Bob's event.
        assert!(
            s.subscribe().borrow().0 > head.0,
            "global watch is ahead of the room-scoped head"
        );
    }

    // E54: `room_stream_head` of a room with no events is `StreamPos(0)`.
    #[tokio::test]
    async fn room_stream_head_empty_is_zero() {
        let s = store().await;
        let head = s
            .room_stream_head(room_id!("!nope:example.com"))
            .await
            .unwrap();
        assert_eq!(head.0, 0);
    }

    // E28: empty store → subscribe initial value is StreamPos(0)
    #[tokio::test]
    async fn subscribe_initial_zero_for_empty_store() {
        let s = store().await;
        let receiver = s.subscribe();
        assert_eq!(*receiver.borrow(), StreamPos(0));
    }

    // E30: empty string state_key is valid (e.g. m.room.name, m.room.create)
    #[tokio::test]
    async fn persist_event_with_empty_state_key_ok() {
        let s = store_with_room().await;
        let evt = name_event(*ALICE_ROOM_ID, *ALICE_USER_ID, "Test Room");
        let id = evt.event_id.clone();
        s.persist_event(&evt, &[]).await.unwrap();
        // Verify it landed in events.
        let got = s.get_events(&[&id]).await.unwrap();
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].state_key.as_deref(), Some(""));
    }

    // E35: m.room.member event without `content.membership` → InvalidInput.
    // Writing it would leave `current_state.membership` NULL, which makes
    // the row invisible to `joined_members` / `joined_rooms` filtering.
    // Reject at the write boundary (`EventRow::write_into_tx`).
    #[tokio::test]
    async fn persist_event_rejects_member_without_membership() {
        let s = store_with_room().await;
        let bad = make_event(
            *ALICE_ROOM_ID,
            *ALICE_USER_ID,
            "m.room.member",
            Some(ALICE_USER_ID.as_str()),
            json!({}), // no `membership` key
            0,
            &[],
            &[],
        );
        let result = s.persist_event(&bad, &[]).await;
        assert!(matches!(result, Err(StorageError::InvalidInput(_))));
    }

    // E35b: the membership guard is scoped to non-rejected rows. A
    // semantically-malformed member (rule 5.1) is persisted *as rejected* so
    // descendants cascade-reject — the write boundary must accept it; it never
    // reaches the `current_state` upsert, so the membership invariant is
    // untouched.
    #[tokio::test]
    async fn persist_event_accepts_rejected_member_without_membership() {
        let s = store_with_room().await;
        let mut bad = make_event(
            *ALICE_ROOM_ID,
            *ALICE_USER_ID,
            "m.room.member",
            Some(ALICE_USER_ID.as_str()),
            json!({}), // no `membership` key
            0,
            &[],
            &[],
        );
        bad.rejected = true;
        let bad_id = bad.event_id.clone();
        s.persist_event(&bad, &[])
            .await
            .expect("rejected row persists");
        let got = s.get_events(&[&bad_id]).await.unwrap();
        assert_eq!(got.len(), 1);
        assert!(got[0].rejected);
        // The malformed member never lands in current_state.
        assert!(
            s.current_state_event(*ALICE_ROOM_ID, "m.room.member", ALICE_USER_ID.as_str())
                .await
                .unwrap()
                .is_none()
        );
    }

    // E36: m.room.member event without state_key → InvalidInput. State
    // key carries the user_id for member rows; missing it would silently
    // skip the `current_state` upsert and leave the membership invisible.
    #[tokio::test]
    async fn persist_event_rejects_member_without_state_key() {
        let s = store_with_room().await;
        let bad = make_event(
            *ALICE_ROOM_ID,
            *ALICE_USER_ID,
            "m.room.member",
            None, // missing state_key
            json!({"membership": "join"}),
            0,
            &[],
            &[],
        );
        let result = s.persist_event(&bad, &[]).await;
        assert!(matches!(result, Err(StorageError::InvalidInput(_))));
    }

    // E37: `persist_event` writes one `outbox` row per destination
    // (idempotent via `UNIQUE(destination, event_id)`). This test peeks at
    // the `outbox` table directly via `run_read`.
    #[tokio::test]
    async fn persist_event_writes_outbox_rows_per_destination() {
        let s = store_with_room().await;
        let msg = message(*ALICE_ROOM_ID, *ALICE_USER_ID, "hi");
        let msg_id = msg.event_id.as_str().to_owned();
        let dest_a = server_name!("a.example.com");
        let dest_b = server_name!("b.example.com");
        s.persist_event(&msg, &[dest_a, dest_b]).await.unwrap();

        let rows: Vec<String> = s
            .run_read(move |conn| -> Result<Vec<String>, Error> {
                let mut stmt = conn.prepare(
                    "SELECT destination FROM outbox WHERE event_id = ? \
                     ORDER BY destination",
                )?;
                let it = stmt.query_map(params![msg_id.as_str()], |row| row.get::<_, String>(0))?;
                let mut out = Vec::new();
                for r in it {
                    out.push(r?);
                }
                Ok(out)
            })
            .await
            .unwrap();
        assert_eq!(
            rows,
            vec!["a.example.com".to_string(), "b.example.com".to_string()]
        );
    }

    // E37b: `persist_resolved_event` writes one outbox row per destination in
    // the same txn (the actor's federation-delivery path), readable back via
    // the `FederationOutbox` trait. An empty destinations slice writes none.
    #[tokio::test]
    async fn persist_resolved_event_writes_outbox_rows_per_destination() {
        use neutrino_store::FederationOutbox;

        let (s, create) = store_with_room_and_create().await;
        let name = name_event(*ALICE_ROOM_ID, *ALICE_USER_ID, "Room");
        let name_id = name.event_id.clone();
        let timeline: BTreeSet<OwnedEventId> = [name_id.clone()].into_iter().collect();
        let state: BTreeSet<OwnedEventId> = [create.event_id.clone(), name_id.clone()]
            .into_iter()
            .collect();
        let delta = set_delta("m.room.name", "", &name_id);

        let dest_a = server_name!("a.example.com");
        let dest_b = server_name!("b.example.com");
        s.persist_resolved_event(&name, &timeline, &state, &delta, &[dest_a, dest_b], &[])
            .await
            .unwrap();

        // Each destination has the event queued.
        for dest in [dest_a, dest_b] {
            let pending = s.pending_pdus(dest, usize::MAX).await.unwrap();
            assert_eq!(pending.len(), 1, "one pending pdu for {dest}");
            assert_eq!(pending[0].event_id, name_id);
        }
        // A third, unaddressed destination has nothing.
        assert!(
            s.pending_pdus(server_name!("c.example.com"), usize::MAX)
                .await
                .unwrap()
                .is_empty()
        );
    }

    // E37c: an empty destinations slice writes no outbox rows — the
    // federation-received PDU path (`handle_apply_pdu` passes `&[]`).
    #[tokio::test]
    async fn persist_resolved_event_empty_destinations_writes_no_outbox() {
        let (s, _create) = store_with_room_and_create().await;
        let msg = message(*ALICE_ROOM_ID, *ALICE_USER_ID, "hi");
        let msg_id = msg.event_id.as_str().to_owned();
        let timeline: BTreeSet<OwnedEventId> = [msg.event_id.clone()].into_iter().collect();

        s.persist_resolved_event(&msg, &timeline, &timeline, &BTreeMap::new(), &[], &[])
            .await
            .unwrap();

        let count: i64 = s
            .run_read(move |conn| -> Result<i64, Error> {
                Ok(conn.query_row(
                    "SELECT COUNT(*) FROM outbox WHERE event_id = ?",
                    params![msg_id.as_str()],
                    |r| r.get(0),
                )?)
            })
            .await
            .unwrap();
        assert_eq!(count, 0);
    }

    // E38: `subscribe()` receiver observes a value advance after
    // `persist_event` commits — covers the post-condition that
    // notification fires from inside the `spawn_blocking` closure after
    // `tx.commit()?`.
    #[tokio::test]
    async fn subscribe_advances_after_persist_event() {
        let s = store_with_room().await;
        let mut rx = s.subscribe();
        let initial = *rx.borrow();
        let msg = message(*ALICE_ROOM_ID, *ALICE_USER_ID, "hi");
        s.persist_event(&msg, &[]).await.unwrap();
        rx.changed().await.unwrap();
        let after = *rx.borrow();
        assert!(
            after > initial,
            "watch did not advance after persist_event: {initial:?} -> {after:?}"
        );
    }

    // E39: `get_events` chunks `IN (?, …)` at MAX_PARAMS = 900 so it can
    // accept any `ids.len()` without hitting SQLite's host-parameter cap.
    // Persist > MAX_PARAMS events, request all of them, and verify every
    // event makes it back out. Single-chunk paths are covered by E18/E19;
    // this is the explicit multi-chunk witness.
    #[tokio::test]
    async fn get_events_chunks_above_max_params() {
        let s = store_with_room().await;
        let n: usize = 950;
        let mut ids: Vec<OwnedEventId> = Vec::with_capacity(n);
        for i in 0..n {
            let m = message_with_ts(*ALICE_ROOM_ID, *ALICE_USER_ID, "x", i as u64 + 1);
            ids.push(m.event_id.clone());
            s.persist_event(&m, &[]).await.unwrap();
        }
        let refs: Vec<&EventId> = ids.iter().map(|i| i.as_ref()).collect();
        let result = s.get_events(&refs).await.unwrap();
        assert_eq!(result.len(), n);
    }

    // E40: a duplicate event ID that straddles two chunks currently
    // surfaces twice in the result — SQL `IN (…)` dedupes within a chunk
    // but the impl concatenates per-chunk results without further dedup.
    // Trait post-condition is silent on duplicates ("result length may be
    // < ids.len()"), so this pins current behavior rather than asserting
    // a tighter contract. If the trait gains a "result is a set" promise,
    // this test should flip to `count == 1`.
    #[tokio::test]
    async fn get_events_duplicate_id_across_chunks_returns_twice() {
        let s = store_with_room().await;
        // Need at least MAX_PARAMS (900) IDs in the request to force a
        // second chunk. Persist 900 events; ID at index 0 will appear in
        // both chunks of the request.
        let n: usize = 900;
        let mut ids: Vec<OwnedEventId> = Vec::with_capacity(n);
        for i in 0..n {
            let m = message_with_ts(*ALICE_ROOM_ID, *ALICE_USER_ID, "x", i as u64 + 1);
            ids.push(m.event_id.clone());
            s.persist_event(&m, &[]).await.unwrap();
        }
        // Construct a request with the first ID duplicated into chunk #2:
        // [id0, id1, …, id899, id0]. Length 901 → chunks of 900 + 1.
        let dup = ids[0].clone();
        let mut req: Vec<&EventId> = ids.iter().map(|i| i.as_ref()).collect();
        req.push(dup.as_ref());

        let result = s.get_events(&req).await.unwrap();
        // 900 distinct events + the cross-chunk duplicate of id0 = 901
        // rows. If a future change adds cross-chunk dedup, this number
        // drops to 900.
        assert_eq!(result.len(), 901);
        let dup_str = dup.as_str();
        let dup_count = result
            .iter()
            .filter(|e| e.event_id.as_str() == dup_str)
            .count();
        assert_eq!(dup_count, 2);
    }

    // E41: `events_after` honors `limit == 0` — empty page even when
    // events exist past `pos`. The bounded SELECT receives `LIMIT 0` and
    // returns no rows; the surrounding code does no post-filtering.
    #[tokio::test]
    async fn events_after_zero_limit_returns_empty() {
        let s = store_with_room().await;
        s.persist_event(&message(*ALICE_ROOM_ID, *ALICE_USER_ID, "hi"), &[])
            .await
            .unwrap();
        let result = s.events_after(StreamPos(0), 0).await.unwrap();
        assert!(result.is_empty());
    }

    // E42: `room_messages` Backward with `from = Some(PaginationToken(0))`
    // is the natural start-of-stream terminator: cursor 0 with the inclusive
    // `<=` cmp still matches nothing (stream positions start at 1). Empty page,
    // no next token. Mirrors the boundary a paginating client hits after
    // consuming the earliest event.
    #[tokio::test]
    async fn room_messages_backward_from_zero_token_returns_empty() {
        let s = store_with_room().await;
        s.persist_event(&message(*ALICE_ROOM_ID, *ALICE_USER_ID, "hi"), &[])
            .await
            .unwrap();
        let (events, next) = s
            .room_messages(
                *ALICE_ROOM_ID,
                Some(PaginationToken(0)),
                None,
                Direction::Backward,
                10,
            )
            .await
            .unwrap();
        assert!(events.is_empty());
        assert!(next.is_none());
    }

    // E43: `room_messages` Backward, page size matches remaining exactly
    // → no next token. Mirrors E33 (Forward) for the backward direction;
    // the `limit + 1` sentinel fetch must not be misclassified as
    // "more data exists" when the sentinel row simply doesn't exist.
    #[tokio::test]
    async fn room_messages_backward_exact_remaining_returns_no_token() {
        let s = store_with_room().await;
        // store_with_room has 1 create event; add 1 more so total = 2.
        s.persist_event(&message(*ALICE_ROOM_ID, *ALICE_USER_ID, "hi"), &[])
            .await
            .unwrap();
        let (events, next) = s
            .room_messages(*ALICE_ROOM_ID, None, None, Direction::Backward, 2)
            .await
            .unwrap();
        assert_eq!(events.len(), 2);
        assert!(next.is_none());
    }

    // A negative pagination token is a valid backfilled-region cursor:
    // backward pagination from a positive `from` must be able to address rows in
    // the negative `stream_pos` region (where `persist_historical_event` places
    // backfilled history) and hand back a negative `next` token — exercising the
    // `p - 1` backward next-token path across the 0 boundary.
    #[tokio::test]
    async fn room_messages_backward_crosses_into_negative_region() {
        let s = store_with_room().await;
        // Forward event in the positive region (stream_pos > 0).
        s.persist_event(
            &message_with_ts(*ALICE_ROOM_ID, *ALICE_USER_ID, "newer", 1),
            &[],
        )
        .await
        .unwrap();
        // Two historical events in the negative region: each
        // `persist_historical_event` allocates a stream_pos below the running
        // minimum, so these land at stream_pos <= 0, below the create/setup rows.
        let older = message_with_ts(*ALICE_ROOM_ID, *ALICE_USER_ID, "older", 2);
        let oldest = message_with_ts(*ALICE_ROOM_ID, *ALICE_USER_ID, "oldest", 3);
        s.persist_historical_event(&older).await.unwrap();
        s.persist_historical_event(&oldest).await.unwrap();

        // The room now holds, newest→oldest: "newer" (positive), the create row
        // (positive), "older" (negative), "oldest" (negative). Page backward from
        // the head with limit 3 so the page is [newer, create, older] and the
        // oldest row overflows — forcing a continuation token whose value is
        // `older`'s negative position minus one (the backward `p - 1` path).
        let head = s.room_stream_head(*ALICE_ROOM_ID).await.unwrap();
        let (events, next) = s
            .room_messages(
                *ALICE_ROOM_ID,
                Some(PaginationToken(head.0 as i64)),
                None,
                Direction::Backward,
                3,
            )
            .await
            .unwrap();

        // The page must reach into the negative region: the "older" historical
        // event (a row at stream_pos <= 0) is addressable and returned.
        assert!(
            events.iter().any(|e| e.event_id == older.event_id),
            "backward pagination must surface the negatively-positioned historical event"
        );
        // More history remains beyond this page → a continuation token, and it
        // must be negative (the `p - 1` of a negative last-in-page position),
        // proving the cursor can address the negative region. Without an `i64`
        // token this could not be expressed.
        let tok = next.expect("more history remains → a continuation token");
        assert!(
            tok.0 < 0,
            "the backward continuation token crosses into the negative region: {}",
            tok.0
        );

        // And following that negative token returns the still-older event,
        // confirming the negative cursor actually addresses the right rows.
        let (rest, _) = s
            .room_messages(*ALICE_ROOM_ID, Some(tok), None, Direction::Backward, 4)
            .await
            .unwrap();
        assert!(
            rest.iter().any(|e| e.event_id == oldest.event_id),
            "the negative continuation token addresses the oldest historical row"
        );
    }

    // E44-E49: `persist_historical_event` — backfill-class persistence
    // that writes events + edges but deliberately does *not* update
    // `current_state` or the outbox. Backfill has its own code path so
    // `persist_event` keeps its forward-extension semantics (its
    // unconditional current-state UPSERT).

    // E44: a historical event is visible via `get_events` and backward
    // `room_messages` (history reads), but — being assigned a `stream_pos`
    // *below* the minimum — it does NOT surface in the forward stream
    // (`events_after(StreamPos(0), ..)`, `stream_pos > 0`), which only
    // carries forward extension towards incremental sync.
    #[tokio::test]
    async fn persist_historical_event_visible_via_reads() {
        let s = store_with_room().await;
        let msg = message(*ALICE_ROOM_ID, *ALICE_USER_ID, "history");
        let id = msg.event_id.clone();
        s.persist_historical_event(&msg).await.unwrap();

        let got = s.get_events(&[&id]).await.unwrap();
        assert_eq!(got.len(), 1);
        let (back, _) = s
            .room_messages(*ALICE_ROOM_ID, None, None, Direction::Backward, 100)
            .await
            .unwrap();
        assert!(
            back.iter().any(|e| e.event_id.as_str() == id.as_str()),
            "historical event must appear in backward pagination"
        );
        let stream = s.events_after(StreamPos(0), 100).await.unwrap();
        assert!(
            !stream
                .iter()
                .any(|(_, e)| e.event_id.as_str() == id.as_str()),
            "historical event is below the head and must not appear in the forward stream"
        );
    }

    // (`does_not_update_current_state` and `does_not_regress_current_state`
    // are cross-trait scenarios — they live in `tests/storage.rs` as
    // X12 / X13 to keep this in-crate suite scoped to the EventStore
    // trait surface.)

    // E47: `persist_historical_event` does not write any outbox rows —
    // backfill is purely the read direction, no federation traffic
    // originates from a historical insert.
    #[tokio::test]
    async fn persist_historical_event_writes_no_outbox_rows() {
        let s = store_with_room().await;
        let msg = message(*ALICE_ROOM_ID, *ALICE_USER_ID, "history");
        s.persist_historical_event(&msg).await.unwrap();

        let count: i64 = s
            .run_read(|conn| -> Result<i64, Error> {
                Ok(conn.query_row("SELECT COUNT(*) FROM outbox", [], |r| r.get(0))?)
            })
            .await
            .unwrap();
        assert_eq!(
            count, 0,
            "persist_historical_event must not write outbox rows"
        );
    }

    // E48: validation still fires for malformed events — a member
    // event missing `content.membership` is rejected even on the
    // historical path. The cross-checks, FK, etc. still apply: the
    // events table has to be queryable, so well-formedness is a
    // hard requirement regardless of which path wrote the row.
    #[tokio::test]
    async fn persist_historical_event_rejects_malformed_member() {
        let s = store_with_room().await;
        let bad = make_event(
            *ALICE_ROOM_ID,
            *ALICE_USER_ID,
            "m.room.member",
            Some(ALICE_USER_ID.as_str()),
            json!({}), // no `membership`
            0,
            &[],
            &[],
        );
        let result = s.persist_historical_event(&bad).await;
        assert!(matches!(result, Err(StorageError::InvalidInput(_))));
    }

    // E49: `persist_historical_event` does NOT advance the `subscribe()`
    // watch. A backfilled event is older than the head (its `stream_pos`
    // is below the minimum), so it must never wake sliding-sync long-polls
    // — incremental sync only surfaces forward extension. Contrast with
    // `persist_event`, which advances the watch.
    #[tokio::test]
    async fn persist_historical_event_does_not_advance_watch() {
        let s = store_with_room().await;
        let rx = s.subscribe();
        let initial = *rx.borrow();
        let msg = message(*ALICE_ROOM_ID, *ALICE_USER_ID, "history");
        s.persist_historical_event(&msg).await.unwrap();
        // The write has committed; the watch value must be unchanged and
        // no change should be pending for a waiting subscriber.
        assert!(
            !rx.has_changed().unwrap(),
            "watch must not signal a change after persist_historical_event"
        );
        assert_eq!(
            *rx.borrow(),
            initial,
            "watch value must be unchanged after persist_historical_event: {initial:?}"
        );
    }

    // E50: `persist_historical_event` allocates a `stream_pos` *below* the
    // existing minimum, decremented per call, so backward pagination
    // (`stream_pos DESC`) walks into the backfilled tail in correct order.
    #[tokio::test]
    async fn persist_historical_event_allocates_below_minimum() {
        let s = store_with_room().await; // create/setup events occupy stream_pos >= 1
        // Distinct `origin_server_ts` so the two messages get distinct
        // event_ids — `content.body` is stripped by redaction in the
        // reference hash, so `message(.., "older-1"/"older-2")` would collide.
        let h1 = message_with_ts(*ALICE_ROOM_ID, *ALICE_USER_ID, "older-1", 1);
        let h2 = message_with_ts(*ALICE_ROOM_ID, *ALICE_USER_ID, "older-2", 2);
        s.persist_historical_event(&h1).await.unwrap();
        s.persist_historical_event(&h2).await.unwrap();

        // Read both back via backward pagination from the top; the two historical
        // events must sort *after* the forward events and strictly descending.
        let (events, _) = s
            .room_messages(*ALICE_ROOM_ID, None, None, Direction::Backward, 100)
            .await
            .unwrap();
        let ids: Vec<&str> = events.iter().map(|e| e.event_id.as_str()).collect();
        let p1 = ids.iter().position(|i| *i == h1.event_id.as_str()).unwrap();
        let p2 = ids.iter().position(|i| *i == h2.event_id.as_str()).unwrap();
        // h2 inserted last → lowest stream_pos → appears last in DESC order.
        assert!(p2 > p1, "later historical insert sorts older: {ids:?}");
        assert!(
            p1 == ids.len() - 2 && p2 == ids.len() - 1,
            "historical tail: {ids:?}"
        );
    }

    // ---- room_state temporal index (state-group implementation) ----

    /// A linear state chain in `*ALICE_ROOM_ID`: each event lists the previous
    /// one as its sole `prev_events` / `prev_state_events`, so it is a single
    /// path through both DAGs. Includes an `m.room.name` supersession
    /// (First → Second) to exercise interval close-then-open. Returned in
    /// stream order, create first.
    fn linear_state_chain() -> Vec<Event> {
        let room = *ALICE_ROOM_ID;
        let alice = *ALICE_USER_ID;
        let create = create_event(room, alice);
        let join = make_event(
            room,
            alice,
            "m.room.member",
            Some(alice.as_str()),
            json!({"membership": "join"}),
            1,
            &[&create.event_id],
            &[&create.event_id],
        );
        let name1 = make_event(
            room,
            alice,
            "m.room.name",
            Some(""),
            json!({"name": "First"}),
            2,
            &[&join.event_id],
            &[&join.event_id],
        );
        let topic = make_event(
            room,
            alice,
            "m.room.topic",
            Some(""),
            json!({"topic": "T"}),
            3,
            &[&name1.event_id],
            &[&name1.event_id],
        );
        let name2 = make_event(
            room,
            alice,
            "m.room.name",
            Some(""),
            json!({"name": "Second"}),
            4,
            &[&topic.event_id],
            &[&topic.event_id],
        );
        vec![create, join, name1, topic, name2]
    }

    /// Read `state_after(event_id)` through a store-backed provider.
    async fn state_after(s: &SqliteStore, id: &OwnedEventId) -> Option<StateMap<OwnedEventId>> {
        let id = id.clone();
        s.with_state_provider(move |p| p.state_after(&id))
            .await
            .unwrap()
            .unwrap()
    }

    /// Differential oracle: the temporal index's `state_after(E)` must equal
    /// the recursive `state_before(E) ∪ {E}` computed against an index-less
    /// in-memory provider (which always takes the recursive path). Pins the
    /// index as a faithful cache of the recursion at every event.
    #[tokio::test]
    async fn room_state_state_after_matches_recursive_oracle() {
        let chain = linear_state_chain();
        let (create, rest) = chain.split_first().unwrap();

        let s = store().await;
        s.create_room(create, rest).await.unwrap();

        // Recursive oracle over the same events.
        let mut inmem = InMemoryStateProvider::new();
        for ev in &chain {
            inmem.insert(Arc::new(ev.clone()));
        }

        for ev in &chain {
            let mut recursive = state_res::state_before(&ev.event_id, &inmem).unwrap();
            if let Some(sk) = &ev.state_key {
                recursive.insert((ev.event_type.clone(), sk.clone()), ev.event_id.clone());
            }
            let indexed = state_after(&s, &ev.event_id).await;
            assert_eq!(
                indexed.as_ref(),
                Some(&recursive),
                "state_after mismatch at {} ({})",
                ev.event_id,
                ev.event_type
            );
        }
    }

    /// A `m.room.name` supersession is point-in-time: querying at the old
    /// event's position still sees the old value (its interval stays open
    /// across that position), at the new event's position the new one.
    #[tokio::test]
    async fn room_state_supersession_is_point_in_time() {
        let chain = linear_state_chain();
        let (create, rest) = chain.split_first().unwrap();
        let s = store().await;
        s.create_room(create, rest).await.unwrap();

        let name_key = ("m.room.name".to_owned(), String::new());
        let name1_id = chain[2].event_id.clone(); // "First"
        let name2_id = chain[4].event_id.clone(); // "Second"

        let at_name1 = state_after(&s, &name1_id).await.expect("tracked");
        let at_name2 = state_after(&s, &name2_id).await.expect("tracked");

        assert_eq!(at_name1.get(&name_key), Some(&name1_id));
        assert_eq!(at_name2.get(&name_key), Some(&name2_id));
    }

    /// An event the store has never seen yields `None` — the only `None` case
    /// now that every known room has a complete index — so the caller falls
    /// back to the recursive walk (which surfaces the missing-event verdict).
    #[tokio::test]
    async fn room_state_unknown_event_returns_none() {
        let s = store().await;
        let ghost = name_event(*ALICE_ROOM_ID, *ALICE_USER_ID, "ghost");
        assert_eq!(state_after(&s, &ghost.event_id).await, None);
    }

    /// `setup_room` records the create event like the real create path, so its
    /// state-after is the create slot alone.
    #[tokio::test]
    async fn room_state_setup_room_records_create() {
        let s = store().await;
        let create = setup_room(&s, *ALICE_ROOM_ID, *ALICE_USER_ID).await;
        let map = state_after(&s, &create.event_id).await.expect("recorded");
        let create_key = ("m.room.create".to_owned(), String::new());
        assert_eq!(map.get(&create_key), Some(&create.event_id));
        assert_eq!(map.len(), 1);
    }

    /// Persist one already-resolved event with trivial heads and an empty
    /// current-state delta — enough to drive `maintain_room_state` for events
    /// that aren't part of a linear `create_room` batch (forks, rejects).
    async fn persist_one(s: &SqliteStore, ev: &Event) {
        let fe: BTreeSet<OwnedEventId> = std::iter::once(ev.event_id.clone()).collect();
        s.persist_resolved_event(ev, &fe, &fe, &BTreeMap::new(), &[], &[])
            .await
            .unwrap();
    }

    /// Number of `room_state` rows recorded for `event_id` (its own-slot
    /// interval, if any).
    async fn room_state_rows(s: &SqliteStore, event_id: &OwnedEventId) -> i64 {
        let id = event_id.clone();
        s.run_read(move |conn| -> Result<i64, Error> {
            Ok(conn.query_row(
                "SELECT COUNT(*) FROM room_state WHERE event_id = ?",
                params![id.as_str()],
                |r| r.get(0),
            )?)
        })
        .await
        .unwrap()
    }

    /// Forked state DAG: two competing `m.room.name` events branch off the
    /// create, then a `m.room.topic` merges both. Exercises the multi-head
    /// `state_at_heads` path (untested by the linear oracle), the losing-branch
    /// recording (each fork tip still resolves to its own value at its own
    /// position), and the slot-removal close — the merge keeps neither name
    /// (both fork events fail the membership auth rule with no join in state),
    /// so the contested `m.room.name` slot is dropped at the merge. The index
    /// must equal the recursive oracle at every event, the merge included.
    #[tokio::test]
    async fn room_state_fork_merge_matches_recursive_oracle() {
        let room = *ALICE_ROOM_ID;
        let alice = *ALICE_USER_ID;
        let s = store().await;
        let create = setup_room(&s, room, alice).await;

        let name_a = make_event(
            room,
            alice,
            "m.room.name",
            Some(""),
            json!({"name": "A"}),
            1,
            &[&create.event_id],
            &[&create.event_id],
        );
        let name_b = make_event(
            room,
            alice,
            "m.room.name",
            Some(""),
            json!({"name": "B"}),
            2,
            &[&create.event_id],
            &[&create.event_id],
        );
        let merge = make_event(
            room,
            alice,
            "m.room.topic",
            Some(""),
            json!({"topic": "T"}),
            3,
            &[&name_a.event_id, &name_b.event_id],
            &[&name_a.event_id, &name_b.event_id],
        );

        persist_one(&s, &name_a).await;
        persist_one(&s, &name_b).await;
        persist_one(&s, &merge).await;

        let chain = [create, name_a, name_b, merge];
        let mut inmem = InMemoryStateProvider::new();
        for ev in &chain {
            inmem.insert(Arc::new(ev.clone()));
        }
        for ev in &chain {
            let mut recursive = state_res::state_before(&ev.event_id, &inmem).unwrap();
            if let Some(sk) = &ev.state_key {
                recursive.insert((ev.event_type.clone(), sk.clone()), ev.event_id.clone());
            }
            let indexed = state_after(&s, &ev.event_id).await;
            assert_eq!(
                indexed.as_ref(),
                Some(&recursive),
                "fork mismatch at {} ({})",
                ev.event_id,
                ev.event_type
            );
        }
    }

    /// A rejected state event is persisted to `events` but NOT recorded in the
    /// index — it is not part of resolved state.
    #[tokio::test]
    async fn room_state_rejected_event_not_recorded() {
        let room = *ALICE_ROOM_ID;
        let alice = *ALICE_USER_ID;
        let s = store().await;
        let create = setup_room(&s, room, alice).await;
        let mut rejected = make_event(
            room,
            alice,
            "m.room.name",
            Some(""),
            json!({"name": "nope"}),
            1,
            &[&create.event_id],
            &[&create.event_id],
        );
        rejected.rejected = true;
        persist_one(&s, &rejected).await;
        assert_eq!(room_state_rows(&s, &rejected.event_id).await, 0);
    }

    /// A non-state event records nothing; `state_after` for it reflects the
    /// state as of its position (messages don't move state).
    #[tokio::test]
    async fn room_state_message_not_recorded() {
        let room = *ALICE_ROOM_ID;
        let alice = *ALICE_USER_ID;
        let s = store().await;
        let create = setup_room(&s, room, alice).await;
        let msg = make_event(
            room,
            alice,
            "m.room.message",
            None,
            json!({"msgtype": "m.text", "body": "hi"}),
            1,
            &[&create.event_id],
            &[&create.event_id],
        );
        persist_one(&s, &msg).await;
        assert_eq!(room_state_rows(&s, &msg.event_id).await, 0);

        let after = state_after(&s, &msg.event_id).await.expect("known event");
        let create_key = ("m.room.create".to_owned(), String::new());
        assert_eq!(after.get(&create_key), Some(&create.event_id));
        assert_eq!(after.len(), 1);
    }
}
