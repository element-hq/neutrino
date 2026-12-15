//! `OobMembershipStore` impl on [`crate::SqliteStore`].
//!
//! Out-of-band memberships — the invite / knock / leave / ban events for a local user
//! in a room this server is not in. See the `oob_memberships` table comment in
//! `schema.sql` and the [`neutrino_store::OobMembershipStore`] trait docs for
//! the contract. Keyed by `(room_id, state_key)` where the `state_key` is the
//! local user; `INSERT OR REPLACE` on that PK gives latest-wins.
//!
//! `get_oob_membership` rehydrates the `Event` verbatim from its stored id +
//! `parse_event` — the same wire→`Event` field parsing `from_wire` uses,
//! **minus the redaction step**. Skipping redaction is the point: `from_wire`
//! redacts on a content-hash miss, which would strip the inviting server's
//! `unsigned.invite_room_state` (the stripped state the sync builder renders
//! from). An out-of-band event is not a room event, so it does not advance
//! the stream cursor; but storing or removing one *does* wake the stream watch
//! (via [`SqliteStore::notify_watch_changed`]) so an in-flight sliding-sync
//! long-poll surfaces the change immediately instead of after its full timeout.

use std::collections::{BTreeMap, BTreeSet};

use async_trait::async_trait;
use deadpool_sqlite::rusqlite::{self, OptionalExtension, params};
use neutrino_event::Event;
use neutrino_event::validate::parse_event;
use neutrino_store::{
    Membership, OobMembership, OobMembershipStore, OobWrite, ResolvedMembership, StorageError,
};
use ruma::{EventId, OwnedEventId, OwnedRoomId, RoomId, UserId};
use serde_json::value::RawValue as RawJsonValue;

use crate::row::{EVENT_COLUMNS_PREFIXED, EventRow};
use crate::{SqliteStore, error::Error};

#[async_trait]
impl OobMembershipStore for SqliteStore {
    async fn put_oob_membership(
        &self,
        room_id: &RoomId,
        user_id: &UserId,
        event: &Event,
        room_version: &str,
        replaces: Option<&EventId>,
    ) -> Result<OobWrite, StorageError> {
        let membership = event
            .content_str("membership")
            .as_deref()
            .and_then(Membership::from_wire)
            .filter(|m| {
                matches!(
                    m,
                    Membership::Invite | Membership::Knock | Membership::Leave | Membership::Ban
                )
            })
            .ok_or_else(|| {
                StorageError::InvalidInput(
                    "out-of-band membership must be invite, knock, leave or ban".to_owned(),
                )
            })?;
        let room_id = room_id.as_str().to_owned();
        let state_key = user_id.as_str().to_owned();
        let json = event.raw.get().to_owned();
        let event_id = event.event_id.as_str().to_owned();
        let room_version = room_version.to_owned();
        let server_suffix = format!(":{}", user_id.server_name());
        let replaces = replaces.map(|id| id.as_str().to_owned());
        let watch_tx = self.watch_tx.clone();

        self.run_write(move |conn| -> Result<OobWrite, Error> {
            // One transaction, so the checks and the insert see the same state:
            // a join persisted before this write refuses it, one persisted after
            // outranks its watermark.
            let tx = conn.transaction()?;
            let server_joined: bool = tx.query_row(
                "SELECT EXISTS (SELECT 1 FROM current_state \
                 WHERE room_id = ?1 AND event_type = 'm.room.member' \
                   AND membership = 'join' AND substr(state_key, -length(?2)) = ?2)",
                params![room_id, server_suffix],
                |row| row.get(0),
            )?;
            if server_joined {
                return Ok(OobWrite::ServerJoined);
            }
            if let Some(replaces) = replaces {
                let held: Option<String> = tx
                    .query_row(
                        "SELECT event_id FROM oob_memberships WHERE room_id = ? AND state_key = ?",
                        params![room_id, state_key],
                        |row| row.get(0),
                    )
                    .optional()?;
                if held.as_deref() != Some(replaces.as_str()) {
                    return Ok(OobWrite::Superseded);
                }
            }
            // `learned_after` is the stream high-water mark, so this row can be
            // ordered against the in-room member event for the same pair.
            // `MAX` over the rowid PK is an index lookup, not a scan, and is
            // preferred over `sqlite_sequence.seq` — after a delete they
            // diverge, and "the newest event we hold" is what the comparison
            // means.
            tx.execute(
                "INSERT OR REPLACE INTO oob_memberships \
                 (room_id, state_key, event_id, membership, room_version, json, learned_after) \
                 VALUES (?, ?, ?, ?, ?, ?, (SELECT COALESCE(MAX(stream_pos), 0) FROM events))",
                params![
                    room_id,
                    state_key,
                    event_id,
                    membership.as_str(),
                    room_version,
                    json
                ],
            )?;
            tx.commit()?;
            // Wake any in-flight sliding-sync long-poll so the change surfaces
            // now, not at the poll's timeout. Inside the closure (like
            // `notify_watch`) so a committed row is never stranded.
            SqliteStore::notify_watch_changed(&watch_tx);
            Ok(OobWrite::Written)
        })
        .await
    }

    async fn get_oob_membership(
        &self,
        room_id: &RoomId,
        user_id: &UserId,
    ) -> Result<Option<OobMembership>, StorageError> {
        let room_id = room_id.as_str().to_owned();
        let state_key = user_id.as_str().to_owned();
        self.run_read(move |conn| -> Result<Option<OobMembership>, Error> {
            let row: Option<(String, String, String, String)> = conn
                .query_row(
                    "SELECT event_id, membership, room_version, json FROM oob_memberships \
                     WHERE room_id = ? AND state_key = ?",
                    params![room_id, state_key],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                )
                .optional()?;
            let Some((event_id, membership, room_version, json)) = row else {
                return Ok(None);
            };
            let raw = RawJsonValue::from_string(json).map_err(|e| {
                Error::Internal(format!("malformed oob membership json in DB row: {e}"))
            })?;
            // Verbatim rehydrate: id from its column, fields parsed keeping `raw`
            // (and `unsigned.invite_room_state`) byte-for-byte. The event was
            // validated on receipt, so a failure here is DB corruption ⇒ Internal.
            let event_id = OwnedEventId::try_from(event_id).map_err(|e| {
                Error::Internal(format!("malformed event_id in oob_memberships row: {e}"))
            })?;
            let event = parse_event(raw, event_id, Vec::new()).map_err(|e| {
                Error::Internal(format!("malformed oob membership event in DB row: {e}"))
            })?;
            let membership = Membership::from_wire(&membership).ok_or_else(|| {
                Error::Internal(format!(
                    "malformed membership {membership:?} in oob_memberships row"
                ))
            })?;
            Ok(Some(OobMembership {
                event,
                membership,
                room_version,
            }))
        })
        .await
    }

    async fn remove_oob_membership(
        &self,
        room_id: &RoomId,
        user_id: &UserId,
        replaces: Option<&EventId>,
    ) -> Result<(), StorageError> {
        let room_id = room_id.as_str().to_owned();
        let state_key = user_id.as_str().to_owned();
        let replaces = replaces.map(|id| id.as_str().to_owned());
        let watch_tx = self.watch_tx.clone();
        self.run_write(move |conn| -> Result<(), Error> {
            conn.execute(
                "DELETE FROM oob_memberships \
                 WHERE room_id = ?1 AND state_key = ?2 AND (?3 IS NULL OR event_id = ?3)",
                params![room_id, state_key, replaces],
            )?;
            SqliteStore::notify_watch_changed(&watch_tx);
            Ok(())
        })
        .await
    }

    async fn resolved_member_event(
        &self,
        room_id: &RoomId,
        user_id: &UserId,
    ) -> Result<Option<ResolvedMembership>, StorageError> {
        let room = room_id.as_str().to_owned();
        let state_key = user_id.as_str().to_owned();
        self.run_read(move |conn| -> Result<Option<ResolvedMembership>, Error> {
            // One snapshot for both tables, so a concurrent persist that prunes
            // the stub cannot pair it with a stale in-room row.
            let tx = conn.transaction()?;
            let in_room = in_room_member(&tx, &room, &state_key)?;
            let stub = stub_member(&tx, &room, &state_key)?;
            Ok(pick(in_room, stub))
        })
        .await
    }

    async fn resolved_memberships(
        &self,
        user_id: &UserId,
        memberships: &BTreeSet<Membership>,
    ) -> Result<Vec<(OwnedRoomId, Membership, bool)>, StorageError> {
        if memberships.is_empty() {
            return Ok(Vec::new());
        }
        let state_key = user_id.as_str().to_owned();
        let wanted: Vec<Membership> = memberships.iter().copied().collect();

        self.run_read(
            move |conn| -> Result<Vec<(OwnedRoomId, Membership, bool)>, Error> {
                // One snapshot for both tables — see `resolved_member_event`.
                let tx = conn.transaction()?;
                // (membership, learned_after/stream_pos, out_of_band) per room.
                let mut best: BTreeMap<OwnedRoomId, (Membership, i64, bool)> = BTreeMap::new();

                let mut stmt = tx.prepare(
                    "SELECT cs.room_id, cs.membership, e.stream_pos \
                     FROM current_state cs JOIN events e ON e.event_id = cs.event_id \
                     WHERE cs.state_key = ? AND cs.event_type = 'm.room.member'",
                )?;
                let rows = stmt.query_map(params![state_key], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, Option<String>>(1)?,
                        row.get::<_, i64>(2)?,
                    ))
                })?;
                for r in rows {
                    let (room_id, membership, pos) = r?;
                    let Some(membership) = membership.as_deref().and_then(Membership::from_wire)
                    else {
                        continue;
                    };
                    best.insert(parse_room(room_id)?, (membership, pos, false));
                }

                let mut stmt = tx.prepare(
                    "SELECT room_id, membership, learned_after FROM oob_memberships \
                     WHERE state_key = ?",
                )?;
                let rows = stmt.query_map(params![state_key], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, i64>(2)?,
                    ))
                })?;
                for r in rows {
                    let (room_id, membership, learned_after) = r?;
                    let Some(membership) = Membership::from_wire(&membership) else {
                        continue;
                    };
                    let room_id = parse_room(room_id)?;
                    // Ties favour the stub — see `ResolvedMembership`.
                    match best.get(&room_id) {
                        Some((_, pos, _)) if *pos > learned_after => {}
                        _ => {
                            best.insert(room_id, (membership, learned_after, true));
                        }
                    }
                }

                Ok(best
                    .into_iter()
                    .filter(|(_, (m, _, _))| wanted.contains(m))
                    .map(|(room_id, (m, _, oob))| (room_id, m, oob))
                    .collect())
            },
        )
        .await
    }
}

/// Delete every stub in `room_id` that the room's current state has since
/// superseded. Hygiene, not correctness: a superseded stub already loses the
/// comparison in [`pick`], so this only bounds table growth and the per-sync
/// scan. Correlated per `state_key` and guarded on the *current-state* member
/// event, so a rejected or losing member event — which never enters
/// `current_state` — cannot delete a stub that would still have won.
///
/// Called inside the persist transaction, so a stub can never be dropped by a
/// write that later rolls back.
pub(crate) fn prune_superseded_oob(
    tx: &rusqlite::Transaction<'_>,
    room_id: &str,
) -> Result<(), Error> {
    tx.execute(
        "DELETE FROM oob_memberships \
         WHERE room_id = ?1 AND learned_after < ( \
             SELECT e.stream_pos FROM current_state cs \
             JOIN events e ON e.event_id = cs.event_id \
             WHERE cs.room_id = ?1 AND cs.event_type = 'm.room.member' \
               AND cs.state_key = oob_memberships.state_key)",
        params![room_id],
    )?;
    Ok(())
}

fn parse_room(room_id: String) -> Result<OwnedRoomId, Error> {
    OwnedRoomId::try_from(room_id)
        .map_err(|e| Error::Internal(format!("malformed room_id in DB row: {e}")))
}

/// The in-room current-state member event plus its `events.stream_pos`.
fn in_room_member(
    conn: &rusqlite::Connection,
    room_id: &str,
    state_key: &str,
) -> Result<Option<(Event, i64)>, Error> {
    let query = format!(
        "SELECT {EVENT_COLUMNS_PREFIXED}, e.stream_pos \
         FROM current_state cs JOIN events e ON e.event_id = cs.event_id \
         WHERE cs.room_id = ? AND cs.event_type = 'm.room.member' AND cs.state_key = ?"
    );
    let row = conn
        .query_row(&query, params![room_id, state_key], |row| {
            Ok((EventRow::try_from(row), row.get::<_, i64>("stream_pos")?))
        })
        .optional()?;
    match row {
        None => Ok(None),
        Some((ev, pos)) => Ok(Some((ev?.into_event(), pos))),
    }
}

/// The out-of-band stub plus its `learned_after` watermark.
fn stub_member(
    conn: &rusqlite::Connection,
    room_id: &str,
    state_key: &str,
) -> Result<Option<(Event, Membership, i64)>, Error> {
    let row: Option<(String, String, String, i64)> = conn
        .query_row(
            "SELECT event_id, membership, json, learned_after FROM oob_memberships \
             WHERE room_id = ? AND state_key = ?",
            params![room_id, state_key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional()?;
    let Some((event_id, membership, json, learned_after)) = row else {
        return Ok(None);
    };
    let raw = RawJsonValue::from_string(json)
        .map_err(|e| Error::Internal(format!("malformed oob membership json in DB row: {e}")))?;
    let event_id = OwnedEventId::try_from(event_id)
        .map_err(|e| Error::Internal(format!("malformed event_id in oob_memberships row: {e}")))?;
    let event = parse_event(raw, event_id, Vec::new())
        .map_err(|e| Error::Internal(format!("malformed oob membership event in DB row: {e}")))?;
    let parsed = Membership::from_wire(&membership).ok_or_else(|| {
        Error::Internal(format!(
            "malformed membership {membership:?} in oob_memberships row"
        ))
    })?;
    Ok(Some((event, parsed, learned_after)))
}

/// The newer of the two wins; ties favour the stub. See [`ResolvedMembership`].
fn pick(
    in_room: Option<(Event, i64)>,
    stub: Option<(Event, Membership, i64)>,
) -> Option<ResolvedMembership> {
    let from_stub = |(event, membership, _): (Event, Membership, i64)| ResolvedMembership {
        event,
        membership,
        out_of_band: true,
    };
    let from_room = |event: Event| {
        let membership = event
            .content_str("membership")
            .as_deref()
            .and_then(Membership::from_wire)?;
        Some(ResolvedMembership {
            event,
            membership,
            out_of_band: false,
        })
    };
    match (in_room, stub) {
        (None, None) => None,
        (Some((ev, _)), None) => from_room(ev),
        (None, Some(stub)) => Some(from_stub(stub)),
        (Some((ev, pos)), Some(stub)) => {
            if pos > stub.2 {
                from_room(ev)
            } else {
                Some(from_stub(stub))
            }
        }
    }
}

#[cfg(test)]
mod tests;
