//! `StagingStore` impl on `SqliteStore`.
//!
//! The pre-auth holding pen for federation ancestry fetched during gap-fill.
//! See the `staged_events` table comment in `schema.sql` and the
//! `neutrino_store::StagingStore` trait docs for the contract. Nothing here
//! advances the persist watch — staged events are invisible until promoted.

use async_trait::async_trait;
use deadpool_sqlite::rusqlite::{params, params_from_iter};
use neutrino_store::{AncestryGap, StagedPdu, StagingStore, StorageError};
use ruma::{EventId, OwnedEventId, OwnedRoomId, OwnedServerName, RoomId, ServerName};
use serde_json::value::RawValue as RawJsonValue;

use crate::{SqliteStore, error::Error};

/// IN-clause / batch chunk size, well below `SQLITE_LIMIT_VARIABLE_NUMBER` on
/// every build (default 999 pre-3.32, 32766 since). Matches `events.rs`.
const MAX_PARAMS: usize = 900;

#[async_trait]
impl StagingStore for SqliteStore {
    async fn stage_pdu(
        &self,
        origin: &ServerName,
        room_id: &RoomId,
        event_id: &EventId,
        raw: &RawJsonValue,
        fetched_for: Option<&EventId>,
    ) -> Result<bool, StorageError> {
        let origin = origin.as_str().to_owned();
        let room_id = room_id.as_str().to_owned();
        let event_id = event_id.as_str().to_owned();
        let json = raw.get().to_owned();
        let fetched_for = fetched_for.map(|e| e.as_str().to_owned());

        self.run_write(move |conn| -> Result<bool, Error> {
            // `INSERT OR IGNORE … SELECT … WHERE NOT EXISTS` so the row is staged
            // only when the event is *neither* already staged *nor* already
            // committed:
            //   - `OR IGNORE` drops a re-stage of the same staged id (the
            //     event_id is content-derived, so a collision is a genuine
            //     duplicate — keep the first; a peer may resend and gap-fill may
            //     re-fetch).
            //   - `WHERE NOT EXISTS (… events …)` drops an event we already hold
            //     committed: a peer's `get_missing_events` walk can over-return
            //     ancestry below our boundary, and re-staging an already-grounded
            //     event would be pointless churn the worker has to re-drain.
            // `execute` returns the inserted-row count, so a fresh stage is 1 and
            // either skip is 0. The gap-fill loop reads this as its no-progress
            // signal: a round that only re-surfaces events we already hold
            // (staged or committed) returns `false`, terminating the walk instead
            // of spinning. Staging is otherwise *unbounded* — grounding an event
            // means fetching its entire state-DAG ancestry to `m.room.create`,
            // however deep (inherent to MSC4242 / auth-chain CRDTs), and the mesh
            // is trusted.
            let inserted = conn.execute(
                "INSERT OR IGNORE INTO staged_events (event_id, room_id, origin, json, fetched_for) \
                 SELECT ?1, ?2, ?3, ?4, ?5 \
                 WHERE NOT EXISTS (SELECT 1 FROM events WHERE event_id = ?1)",
                params![event_id, room_id, origin, json, fetched_for],
            )?;
            // Promotion: an event we had only as fetched ancestry has now
            // arrived in its own right, so it becomes a gap-fill root (and no
            // longer lives or dies with the root that fetched it). The reverse
            // never happens — a root re-fetched as someone's ancestry stays a
            // root, since `OR IGNORE` leaves the existing row untouched.
            if inserted == 0 && fetched_for.is_none() {
                conn.execute(
                    "UPDATE staged_events SET fetched_for = NULL \
                     WHERE event_id = ?1 AND fetched_for IS NOT NULL",
                    params![event_id],
                )?;
            }
            Ok(inserted == 1)
        })
        .await
    }

    async fn staged_rooms(&self) -> Result<Vec<OwnedRoomId>, StorageError> {
        self.run_read(move |conn| -> Result<Vec<OwnedRoomId>, Error> {
            let mut stmt = conn.prepare("SELECT DISTINCT room_id FROM staged_events")?;
            let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
            let mut out = Vec::new();
            for r in rows {
                let id = OwnedRoomId::try_from(r?)
                    .map_err(|e| Error::Internal(format!("malformed staged room_id: {e}")))?;
                out.push(id);
            }
            Ok(out)
        })
        .await
    }

    async fn staged_for_room(&self, room_id: &RoomId) -> Result<Vec<StagedPdu>, StorageError> {
        let room_id = room_id.as_str().to_owned();
        self.run_read(move |conn| -> Result<Vec<StagedPdu>, Error> {
            let mut stmt = conn.prepare(
                "SELECT event_id, origin, json, fetched_for FROM staged_events WHERE room_id = ?",
            )?;
            let rows = stmt.query_map(params![room_id], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, Option<String>>(3)?,
                ))
            })?;
            let mut out = Vec::new();
            for r in rows {
                let (event_id, origin, json, fetched_for) = r?;
                let event_id = OwnedEventId::try_from(event_id)
                    .map_err(|e| Error::Internal(format!("malformed staged event_id: {e}")))?;
                let origin = OwnedServerName::try_from(origin)
                    .map_err(|e| Error::Internal(format!("malformed staged origin: {e}")))?;
                let raw = RawJsonValue::from_string(json).map_err(|e| {
                    Error::Internal(format!("malformed staged json in DB row: {e}"))
                })?;
                let fetched_for = fetched_for
                    .map(OwnedEventId::try_from)
                    .transpose()
                    .map_err(|e| Error::Internal(format!("malformed staged fetched_for: {e}")))?;
                out.push(StagedPdu {
                    event_id,
                    origin,
                    raw,
                    fetched_for,
                });
            }
            Ok(out)
        })
        .await
    }

    async fn ancestry_gap(
        &self,
        room_id: &RoomId,
        heads: &[&EventId],
    ) -> Result<AncestryGap, StorageError> {
        let room_id = room_id.as_str().to_owned();
        // Seed the recursive walk with a JSON array of the head ids so a
        // single `json_each(?)` expands them — avoids an N-placeholder IN list
        // inside the CTE.
        let heads_json =
            serde_json::to_string(&heads.iter().map(|e| e.as_str()).collect::<Vec<_>>())
                .map_err(|e| Error::Internal(format!("serialising ancestry heads: {e}")))?;

        self.run_read(move |conn| -> Result<AncestryGap, Error> {
            // Walk `prev_state_events` back from the heads *through staged
            // events only* — a committed `events` row is a grounded boundary
            // and is never expanded (the state ancestry below it is already
            // ours). `UNION` (not `UNION ALL`) dedups, so diamonds and cycles
            // in the DAG terminate. For each reached id, classify it: staged
            // (cache hit, to promote), committed (grounded boundary, ignore),
            // or neither (the still-missing frontier to fetch). A staged row
            // with a parent in neither table is on the frontier.
            let mut stmt = conn.prepare(
                "WITH RECURSIVE walk(event_id) AS ( \
                     SELECT je.value FROM json_each(?1) AS je \
                   UNION \
                     SELECT cje.value \
                     FROM walk w \
                     JOIN staged_events s \
                       ON s.event_id = w.event_id AND s.room_id = ?2 \
                     JOIN json_each(s.json, '$.prev_state_events') AS cje \
                 ) \
                 SELECT \
                     w.event_id, \
                     EXISTS(SELECT 1 FROM staged_events s2 \
                            WHERE s2.event_id = w.event_id AND s2.room_id = ?2), \
                     EXISTS(SELECT 1 FROM events e \
                            WHERE e.event_id = w.event_id AND e.room_id = ?2), \
                     EXISTS(SELECT 1 FROM staged_events s3 \
                            JOIN json_each(s3.json, '$.prev_state_events') AS p \
                            WHERE s3.event_id = w.event_id AND s3.room_id = ?2 \
                              AND NOT EXISTS(SELECT 1 FROM staged_events sp \
                                             WHERE sp.event_id = p.value AND sp.room_id = ?2) \
                              AND NOT EXISTS(SELECT 1 FROM events ep \
                                             WHERE ep.event_id = p.value AND ep.room_id = ?2)) \
                 FROM walk w",
            )?;
            let rows = stmt.query_map(params![heads_json, room_id], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, bool>(1)?,
                    row.get::<_, bool>(2)?,
                    row.get::<_, bool>(3)?,
                ))
            })?;

            let mut gap = AncestryGap::default();
            for r in rows {
                let (id, is_staged, is_committed, parent_missing) = r?;
                let id = OwnedEventId::try_from(id)
                    .map_err(|e| Error::Internal(format!("malformed staged event_id: {e}")))?;
                if is_staged {
                    if parent_missing {
                        gap.frontier.push(id);
                    }
                } else if !is_committed {
                    gap.missing.push(id);
                }
            }
            Ok(gap)
        })
        .await
    }

    async fn unstage_events(&self, event_ids: &[&EventId]) -> Result<(), StorageError> {
        if event_ids.is_empty() {
            return Ok(());
        }
        let ids: Vec<String> = event_ids.iter().map(|e| e.as_str().to_owned()).collect();

        self.run_write(move |conn| -> Result<(), Error> {
            for chunk in ids.chunks(MAX_PARAMS) {
                let placeholders = vec!["?"; chunk.len()].join(",");
                let query = format!("DELETE FROM staged_events WHERE event_id IN ({placeholders})");
                conn.execute(&query, params_from_iter(chunk.iter()))?;
            }
            Ok(())
        })
        .await
    }

    async fn unstage_with_fetched(
        &self,
        room_id: &RoomId,
        root: &EventId,
    ) -> Result<(), StorageError> {
        let room_id = room_id.as_str().to_owned();
        let root = root.as_str().to_owned();
        self.run_write(move |conn| -> Result<(), Error> {
            // One statement, so the root and its fetched ancestry go together:
            // a crash between two deletes would orphan fetched rows that no
            // root will ever ground or clean up.
            conn.execute(
                "DELETE FROM staged_events \
                 WHERE room_id = ?1 AND (event_id = ?2 OR fetched_for = ?2)",
                params![room_id, root],
            )?;
            Ok(())
        })
        .await
    }
}

#[cfg(test)]
mod tests;
