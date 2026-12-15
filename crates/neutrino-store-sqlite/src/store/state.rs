//! `StateStore` impl on `SqliteStore`.
//!
//! Two query shapes, split by what the caller actually needs:
//!
//! - **State-event returns** (`current_room_state`,
//!   `current_state_event`, `current_state_events_of_type`,
//!   `joined_members`) JOIN `current_state` with `events` to project the
//!   [`crate::row::EVENT_COLUMNS_PREFIXED`] columns. The schema-level
//!   composite FK
//!   `current_state(event_id, room_id, event_type, state_key) →
//!   events(event_id, room_id, event_type, state_key)` (see
//!   `schema.sql`) guarantees that the two rows agree on all four
//!   columns, so a single-column JOIN on `cs.event_id = e.event_id` is
//!   sufficient — any desync between `current_state` and `events` is
//!   rejected at write time, not papered over at read time.
//! - **Membership lookups** (`joined_rooms`, `invited_rooms`)
//!   read from `current_state` only, filtering on the indexed
//!   `membership` column. They deliberately don't JOIN `events` —
//!   sliding sync calls these on every connect and we don't want to
//!   load member-event JSON when the only fact the caller needs is "is
//!   this user in this room with this membership". `joined_members`
//!   *does* need the event row (it returns full `Event`s), so it
//!   pays the JOIN; the partial index `ix_current_state_room_member`
//!   still lets the planner narrow before the JOIN.
//!
//! The `joined_rooms` / `joined_members` / `invited_rooms`
//! queries match the partial-index `WHERE` clauses from `schema.sql`
//! exactly so SQLite picks the indexes.

use std::collections::{BTreeSet, HashMap};

use async_trait::async_trait;
use deadpool_sqlite::rusqlite::{OptionalExtension, params};
use neutrino_store::{Event, StateStore, StorageError};
use ruma::{OwnedRoomId, OwnedServerName, OwnedUserId, RoomId, UserId};

use crate::{
    SqliteStore,
    error::Error,
    row::{EVENT_COLUMNS_PREFIXED, EventRow},
};

#[async_trait]
impl StateStore for SqliteStore {
    async fn current_room_state(
        &self,
        room_id: &RoomId,
    ) -> Result<HashMap<(String, String), Event>, StorageError> {
        let room_id = room_id.to_owned();

        self.run_read(
            move |conn| -> Result<HashMap<(String, String), Event>, Error> {
                let query = format!(
                    "SELECT cs.event_type AS map_event_type, cs.state_key AS map_state_key, \
                            {EVENT_COLUMNS_PREFIXED} \
                     FROM current_state cs \
                     JOIN events e ON cs.event_id = e.event_id \
                     WHERE cs.room_id = ?"
                );
                let mut stmt = conn.prepare(&query)?;
                let rows = stmt.query_map(params![room_id.as_str()], |row| {
                    let map_event_type: String = row.get("map_event_type")?;
                    let map_state_key: String = row.get("map_state_key")?;
                    Ok((map_event_type, map_state_key, EventRow::try_from(row)))
                })?;

                let mut out = HashMap::new();
                for r in rows {
                    let (et, sk, ev) = r?;
                    out.insert((et, sk), ev?.into_event());
                }
                Ok(out)
            },
        )
        .await
    }

    async fn current_state_event(
        &self,
        room_id: &RoomId,
        event_type: &str,
        state_key: &str,
    ) -> Result<Option<Event>, StorageError> {
        let room_id = room_id.to_owned();
        let event_type = event_type.to_owned();
        let state_key = state_key.to_owned();

        self.run_read(move |conn| -> Result<Option<Event>, Error> {
            let query = format!(
                "SELECT {EVENT_COLUMNS_PREFIXED} \
                 FROM current_state cs \
                 JOIN events e ON cs.event_id = e.event_id \
                 WHERE cs.room_id = ? AND cs.event_type = ? AND cs.state_key = ?"
            );
            let result = conn
                .query_row(
                    &query,
                    params![room_id.as_str(), event_type, state_key],
                    |row| Ok(EventRow::try_from(row)),
                )
                .optional()?;
            match result {
                None => Ok(None),
                Some(inner) => Ok(Some(inner?.into_event())),
            }
        })
        .await
    }

    async fn current_state_events_of_type(
        &self,
        room_id: &RoomId,
        event_type: &str,
    ) -> Result<HashMap<String, Event>, StorageError> {
        let room_id = room_id.to_owned();
        let event_type = event_type.to_owned();

        self.run_read(move |conn| -> Result<HashMap<String, Event>, Error> {
            let query = format!(
                "SELECT cs.state_key AS map_state_key, {EVENT_COLUMNS_PREFIXED} \
                 FROM current_state cs \
                 JOIN events e ON cs.event_id = e.event_id \
                 WHERE cs.room_id = ? AND cs.event_type = ?"
            );
            let mut stmt = conn.prepare(&query)?;
            let rows = stmt.query_map(params![room_id.as_str(), event_type], |row| {
                let map_state_key: String = row.get("map_state_key")?;
                Ok((map_state_key, EventRow::try_from(row)))
            })?;

            let mut out = HashMap::new();
            for r in rows {
                let (sk, ev) = r?;
                out.insert(sk, ev?.into_event());
            }
            Ok(out)
        })
        .await
    }

    async fn joined_rooms(&self, user_id: &UserId) -> Result<Vec<OwnedRoomId>, StorageError> {
        let user_id = user_id.to_owned();

        self.run_read(move |conn| -> Result<Vec<OwnedRoomId>, Error> {
            // `state_key`-prefix + `event_type` matches the partial index
            // `ix_current_state_member`; `membership` filter narrows within
            // the index.
            let mut stmt = conn.prepare(
                "SELECT room_id FROM current_state \
                 WHERE state_key = ? AND event_type = 'm.room.member' AND membership = 'join'",
            )?;
            let rows = stmt.query_map(params![user_id.as_str()], |row| row.get::<_, String>(0))?;

            let mut out = Vec::new();
            for r in rows {
                let s = r?;
                let id = OwnedRoomId::try_from(s)
                    .map_err(|e| Error::Internal(format!("malformed room_id in DB: {e}")))?;
                out.push(id);
            }
            Ok(out)
        })
        .await
    }

    async fn joined_servers(&self, room_id: &RoomId) -> Result<Vec<OwnedServerName>, StorageError> {
        let room_id = room_id.to_owned();

        self.run_read(move |conn| -> Result<Vec<OwnedServerName>, Error> {
            // `room_id` + `event_type` + `membership` narrows within the
            // `current_state` member index; DISTINCT dedups state_keys at the
            // SQL layer, the `BTreeSet` dedups again at server-name granularity.
            let mut stmt = conn.prepare(
                "SELECT DISTINCT state_key FROM current_state \
                 WHERE room_id = ? AND event_type = 'm.room.member' AND membership = 'join'",
            )?;
            let rows = stmt.query_map(params![room_id.as_str()], |row| row.get::<_, String>(0))?;

            let mut servers = BTreeSet::new();
            for r in rows {
                let state_key = r?;
                let user = ruma::UserId::parse(state_key.as_str()).map_err(|e| {
                    Error::Internal(format!("malformed member state_key in DB: {e}"))
                })?;
                servers.insert(user.server_name().to_owned());
            }
            Ok(servers.into_iter().collect())
        })
        .await
    }

    async fn invited_rooms(&self, user_id: &UserId) -> Result<Vec<OwnedRoomId>, StorageError> {
        let user_id = user_id.to_owned();

        self.run_read(move |conn| -> Result<Vec<OwnedRoomId>, Error> {
            // `state_key`-prefix + `event_type` matches the partial index
            // `ix_current_state_member`; `membership` filter narrows within
            // the index.
            let mut stmt = conn.prepare(
                "SELECT room_id FROM current_state \
                 WHERE state_key = ? AND event_type = 'm.room.member' AND membership = 'invite'",
            )?;
            let rows = stmt.query_map(params![user_id.as_str()], |row| row.get::<_, String>(0))?;

            let mut out = Vec::new();
            for r in rows {
                let s = r?;
                let id = OwnedRoomId::try_from(s)
                    .map_err(|e| Error::Internal(format!("malformed room_id in DB: {e}")))?;
                out.push(id);
            }
            Ok(out)
        })
        .await
    }

    async fn joined_members(
        &self,
        room_id: &RoomId,
    ) -> Result<HashMap<OwnedUserId, Event>, StorageError> {
        let room_id = room_id.to_owned();

        self.run_read(move |conn| -> Result<HashMap<OwnedUserId, Event>, Error> {
            // `room_id`-prefix matches the partial index
            // `ix_current_state_room_member`; `membership` filter
            // narrows within the index.
            let query = format!(
                "SELECT cs.state_key AS user_id, {EVENT_COLUMNS_PREFIXED} \
                     FROM current_state cs \
                     JOIN events e ON cs.event_id = e.event_id \
                     WHERE cs.room_id = ? AND cs.event_type = 'm.room.member' \
                       AND cs.membership = 'join'"
            );
            let mut stmt = conn.prepare(&query)?;
            let rows = stmt.query_map(params![room_id.as_str()], |row| {
                let user: String = row.get("user_id")?;
                Ok((user, EventRow::try_from(row)))
            })?;

            let mut out = HashMap::new();
            for r in rows {
                let (user, ev) = r?;
                let user_id = OwnedUserId::try_from(user)
                    .map_err(|e| Error::Internal(format!("malformed user_id in DB: {e}")))?;
                out.insert(user_id, ev?.into_event());
            }
            Ok(out)
        })
        .await
    }
}

#[cfg(test)]
mod tests;
