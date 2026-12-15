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
mod tests;
