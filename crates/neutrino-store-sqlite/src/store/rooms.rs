//! `RoomStore` impl on `SqliteStore`.

use std::collections::BTreeSet;
use std::str::FromStr;

use async_trait::async_trait;
use deadpool_sqlite::rusqlite::{OptionalExtension, params};
use neutrino_store::{Event, RoomStore, StorageError};
use ruma::{OwnedEventId, RoomId, RoomVersionId};
use serde_json::Value;

use crate::store::maintain_room_state;
use crate::{SqliteStore, error::Error, row::EventRow};

#[async_trait]
impl RoomStore for SqliteStore {
    async fn create_room(
        &self,
        create_event: &Event,
        initial_events: &[Event],
    ) -> Result<(), StorageError> {
        // The schema is structurally agnostic to which (event_type,
        // state_key) lands in `events` / `current_state`. A non-create
        // or wrong-state-key event would still INSERT cleanly but leave
        // the room without a proper `("m.room.create", "")` state row —
        // silent corruption that downstream auth / state resolution
        // assumes can't happen. Fail fast at the trait boundary.
        if create_event.event_type != "m.room.create" {
            return Err(Error::InvalidInput(format!(
                "create_event has event_type {:?}, expected \"m.room.create\"",
                create_event.event_type
            ))
            .into());
        }
        if create_event.state_key.as_deref() != Some("") {
            return Err(Error::InvalidInput(format!(
                "create_event state_key must be Some(\"\"), got {:?}",
                create_event.state_key
            ))
            .into());
        }

        // Pull `content.room_version` out of the create event JSON before
        // crossing the closure boundary — it is the room's version, stored
        // verbatim. Caller-supplied JSON, so a missing/malformed field is
        // `InvalidInput`.
        //
        // Not checked against a list of known versions here: the registry
        // (`RoomVersions`) is the authority on which versions this build
        // speaks, and it has already been consulted — an event can only be
        // named under a version the registry resolved, and `validate_pdu`'s
        // create check pins `content.room_version` to that same version. A
        // store that refused anything else would have to be taught every new
        // version, and it is legitimate for one store to hold rooms of several.
        let parsed: Value = serde_json::from_str(create_event.raw.get())
            .map_err(|e| Error::InvalidInput(format!("create_event json: {e}")))?;
        let room_version = parsed
            .pointer("/content/room_version")
            .and_then(Value::as_str)
            .ok_or_else(|| Error::InvalidInput("create_event missing content.room_version".into()))?
            .to_owned();

        // v12 m.room.create is the genesis event — it has no parents.
        // A create event that declares `prev_events` or `prev_state_events`
        // would otherwise land silently and write orphan `event_edges` rows
        // pointing at non-existent ancestors, which would then show up as
        // federation-backfill boundaries on every DAG walk. Reject at the
        // create boundary; arrays must be either absent or empty.
        let prev_events_empty = parsed
            .get("prev_events")
            .is_none_or(|v| v.as_array().is_some_and(|a| a.is_empty()));
        let prev_state_events_empty = parsed
            .get("prev_state_events")
            .is_none_or(|v| v.as_array().is_some_and(|a| a.is_empty()));
        if !prev_events_empty {
            return Err(
                Error::InvalidInput("create_event must not declare prev_events".into()).into(),
            );
        }
        if !prev_state_events_empty {
            return Err(Error::InvalidInput(
                "create_event must not declare prev_state_events".into(),
            )
            .into());
        }

        // Wrap borrowed events into `'static` `EventRow`s for the closure.
        let create_event = EventRow::from(create_event).to_owned();
        let initial_events: Vec<EventRow<'static>> = initial_events
            .iter()
            .map(|e| EventRow::from(e).to_owned())
            .collect();
        let watch_tx = self.watch_tx.clone();

        self.run_write(move |conn| -> Result<(), Error> {
            let tx = conn.transaction()?;

            // 1. Register the room row first — the events table's
            //    `room_id REFERENCES rooms(room_id)` FK would reject the
            //    create event otherwise. `create_event.room_id` resolves
            //    through `EventRow: Deref<Target = Event>`.
            //    The version is stored verbatim: it is what every peer sees in
            //    `content.room_version`, and what `get_room_version` hands back
            //    to the registry to recover the room's rules.
            tx.execute(
                "INSERT INTO rooms (room_id, room_version) VALUES (?, ?)",
                params![create_event.room_id.as_str(), room_version],
            )?;

            // 2. Write the create event itself, and seed the temporal
            //    state-group index from it, so the room has a complete index
            //    from genesis.
            let create_pos = create_event.write_into_tx(&tx)?;
            maintain_room_state(&tx, &create_event, create_pos)?;
            let mut last_pos = create_pos;

            // 3. Write every initial event in order, extending the index. The
            //    batch is a linear state chain, so each event's
            //    `prev_state_events` are already written + recorded by the time
            //    it is processed.
            for ev in &initial_events {
                last_pos = ev.write_into_tx(&tx)?;
                maintain_room_state(&tx, ev, last_pos)?;
            }

            // 4. Seed the room's forward extremities. createRoom writes a
            //    linear chain of state events (create → power_levels →
            //    creator-join → …), so the last event written is the sole
            //    head of *both* the timeline DAG and the state DAG; an empty
            //    `initial_events` leaves the create event as that head. This
            //    is what lets the per-room actor bootstrap a freshly created
            //    room (a `[]` head-set would give a new local event no
            //    `prev_events`). A non-linear / non-state initial batch would
            //    need the resolved heads computed via apply — out of scope
            //    while createRoom only emits linear state chains.
            let head = initial_events
                .last()
                .map(|e| e.event_id.as_str())
                .unwrap_or_else(|| create_event.event_id.as_str());
            let head_json = serde_json::to_string(&[head])
                .map_err(|e| Error::Internal(format!("serialising forward_extremities: {e}")))?;
            tx.execute(
                "UPDATE rooms \
                 SET forward_extremities = ?, state_dag_forward_extremities = ? \
                 WHERE room_id = ?",
                params![head_json, head_json, create_event.room_id.as_str()],
            )?;

            tx.commit()?;

            // 5. One watch advance for the whole batch — clients waking
            //    up will fetch all the new events via a single
            //    `events_after`.
            SqliteStore::notify_watch(&watch_tx, last_pos);

            Ok(())
        })
        .await
    }

    async fn get_room_version(
        &self,
        room_id: &RoomId,
    ) -> Result<Option<RoomVersionId>, StorageError> {
        let room_id = room_id.to_owned();

        self.run_read(move |conn| -> Result<Option<RoomVersionId>, Error> {
            let row: Option<String> = conn
                .query_row(
                    "SELECT room_version FROM rooms WHERE room_id = ?",
                    params![room_id.as_str()],
                    |row| row.get(0),
                )
                .optional()?;

            row.map(|s| {
                RoomVersionId::from_str(&s)
                    .map_err(|e| Error::Internal(format!("malformed room_version in DB: {e}")))
            })
            .transpose()
        })
        .await
    }

    async fn room_count(&self) -> Result<u64, StorageError> {
        self.run_read(move |conn| -> Result<u64, Error> {
            let n: i64 = conn.query_row("SELECT COUNT(*) FROM rooms", [], |r| r.get(0))?;
            Ok(n as u64)
        })
        .await
    }

    async fn forward_extremities(
        &self,
        room_id: &RoomId,
    ) -> Result<Option<(BTreeSet<OwnedEventId>, BTreeSet<OwnedEventId>)>, StorageError> {
        let room_id = room_id.to_owned();

        self.run_read(
            move |conn| -> Result<Option<(BTreeSet<OwnedEventId>, BTreeSet<OwnedEventId>)>, Error> {
                let row: Option<(String, String)> = conn
                    .query_row(
                        "SELECT forward_extremities, state_dag_forward_extremities \
                         FROM rooms WHERE room_id = ?",
                        params![room_id.as_str()],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .optional()?;

                match row {
                    None => Ok(None),
                    Some((timeline_json, state_json)) => Ok(Some((
                        parse_event_id_set(&timeline_json)?,
                        parse_event_id_set(&state_json)?,
                    ))),
                }
            },
        )
        .await
    }
}

/// Parse a JSON array of event ids (as stored in the `rooms`
/// forward-extremity columns) into a `BTreeSet`. A malformed column or a
/// non-parseable id is DB corruption, surfaced as `Internal` rather than
/// swallowed.
fn parse_event_id_set(json: &str) -> Result<BTreeSet<OwnedEventId>, Error> {
    let ids: Vec<String> = serde_json::from_str(json)
        .map_err(|e| Error::Internal(format!("malformed forward_extremities json: {e}")))?;
    ids.into_iter()
        .map(|s| {
            OwnedEventId::try_from(s).map_err(|e| {
                Error::Internal(format!("malformed event_id in forward_extremities: {e}"))
            })
        })
        .collect()
}

#[cfg(test)]
mod tests;
