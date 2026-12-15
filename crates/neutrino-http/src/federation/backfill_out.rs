//! One outbound `/backfill` round: pick a joined peer, request older PDUs from
//! the backward extremities bordering history we may see, persist the fresh,
//! correct-room ones as history. Best-effort — every fault logs and yields 0;
//! the next pagination retries.
//!
//! Ties together the storage primitives
//! ([`backward_extremities`](neutrino_store::DagStore::backward_extremities),
//! [`joined_servers`](neutrino_store::StateStore::joined_servers),
//! [`get_events`](neutrino_store::EventStore::get_events),
//! [`persist_historical_event`](neutrino_store::EventStore::persist_historical_event))
//! with the outbound [`FederationClient::backfill`] client call.

use std::collections::{BTreeSet, HashMap};

use neutrino_event::EventPolicy;
use neutrino_room::visibility::{Side, Viewer};
use neutrino_store::{StorageBackend, StorageError, WithStateProvider};
use ruma::{OwnedEventId, RoomId, ServerName};
use tracing::{debug, info, warn};

use crate::federation::client::FederationClient;
use crate::visibility::VisibleEvents;

/// Synapse parity: cap the number of seeds we send so the `/backfill` URI's
/// repeated `v` params stay bounded regardless of how forked the room is.
const MAX_SEEDS: usize = 5;

/// Run ONE outbound backfill round for `room_id`. Best-effort: returns the
/// number of new historical events persisted (0 on any no-op / failure).
/// Never errors out to the caller — logs and returns 0.
// The single live head of the outbound-backfill chain (`backfill_once` →
// `persist_pdus` → `FederationClient::backfill`); its production caller is the
// backward-underflow trigger in the `/messages` handler (`messages.rs`).
pub(crate) async fn backfill_once(
    store: &(impl StorageBackend + WithStateProvider),
    client: &FederationClient,
    policy: &EventPolicy,
    own_server: &str,
    room_id: &RoomId,
    limit: u32,
) -> usize {
    let Ok(own) = <&ServerName>::try_from(own_server) else {
        warn!(target: "neutrino_http", %room_id, own_server, "backfill: own server name is invalid");
        return 0;
    };
    let seeds = match visible_seeds(store, own, room_id).await {
        Ok(s) if !s.is_empty() => s,
        Ok(_) => return 0,
        Err(e) => {
            warn!(target: "neutrino_http", %room_id, error = %e, "backfill: backward-extremity read failed");
            return 0;
        }
    };
    let dests: Vec<_> = match store.joined_servers(room_id).await {
        Ok(d) => d.into_iter().filter(|s| s.as_str() != own_server).collect(),
        Err(e) => {
            warn!(target: "neutrino_http", %room_id, error = %e, "backfill: joined_servers read failed");
            return 0;
        }
    };
    if dests.is_empty() {
        return 0;
    }

    // Sequential failover: the first peer that answers wins; on a peer fault we
    // move on to the next.
    for dest in dests {
        match client.backfill(&dest, room_id, &seeds, limit).await {
            Ok(pdus) => return persist_pdus(store, policy, room_id, pdus, limit).await,
            Err(e) => {
                info!(target: "neutrino_http", %dest, %room_id, error = %e, "backfill: peer failed, trying next");
            }
        }
    }
    0
}

/// Up to [`MAX_SEEDS`] backward extremities bordering history `own` may see.
/// An extremity's own state is unknown until it is fetched, so it is judged on
/// the state before each event that follows it.
async fn visible_seeds(
    store: &(impl StorageBackend + WithStateProvider),
    own: &ServerName,
    room_id: &RoomId,
) -> Result<Vec<OwnedEventId>, StorageError> {
    let successors = store.backward_extremity_successors(room_id).await?;
    if successors.is_empty() {
        return Ok(Vec::new());
    }
    let mut missing_prevs: HashMap<OwnedEventId, Vec<OwnedEventId>> = HashMap::new();
    let mut events = Vec::with_capacity(successors.len());
    for successor in successors {
        missing_prevs.insert(successor.event.event_id.clone(), successor.missing_prevs);
        events.push(successor.event);
    }
    let viewer = Viewer::Server {
        name: own.to_owned(),
        side: Side::Before,
    };
    let visible = store.visible_to(viewer, events).await?;
    let seeds: BTreeSet<&OwnedEventId> = visible
        .iter()
        .filter_map(|event| missing_prevs.get(&event.event_id))
        .flatten()
        .collect();
    if seeds.is_empty() {
        debug!(target: "neutrino_http", %room_id, "backfill: no backward extremity borders visible history");
    }
    Ok(seeds.into_iter().take(MAX_SEEDS).cloned().collect())
}

/// Persist the fresh, correct-room PDUs from one `/backfill` response, returning
/// the count persisted. The response is newest-first; we persist in that same
/// order so each successive `persist_historical_event` (which allocates a
/// stream position one below the running minimum) lays the newest backfilled
/// event closest to 0, preserving timeline order under a `room_messages` DESC
/// read. Do NOT reverse the list.
///
/// Defensive cap: we sent `limit` on the wire, but a buggy/hostile peer could
/// return more — `.take(limit)` bounds how many we persist regardless.
async fn persist_pdus(
    store: &impl StorageBackend,
    policy: &EventPolicy,
    room_id: &RoomId,
    pdus: Vec<Box<serde_json::value::RawValue>>,
    limit: u32,
) -> usize {
    // One lookup for the whole response: every PDU in it belongs to `room_id`
    // (foreign-room ones are dropped below), so they share its version.
    let version = match neutrino_engine::room_version(store, &policy.versions, room_id).await {
        Ok(v) => v,
        Err(e) => {
            warn!(target: "neutrino_http", %room_id, error = %e, "backfill: cannot name events in this room, dropping response");
            return 0;
        }
    };
    let mut persisted = 0usize;
    for raw in pdus.into_iter().take(limit as usize) {
        // `from_wire` derives the id from the reference hash; an unparseable
        // or drop-class PDU is dropped, exactly as the inbound `/send` path
        // does. A `Wire::Rejected` event persists *as rejected* — history
        // must carry the verdict so a descendant's reference check
        // cascade-rejects, and so the malformed content can never surface as
        // an accepted row (clients filter rejected; state-res excludes it).
        let event = match policy.admit_wire(raw, &version).await {
            Ok(neutrino_event::Wire::Valid(ev)) => ev,
            Ok(neutrino_event::Wire::Rejected(ev, defect)) => {
                warn!(target: "neutrino_http", %room_id, event_id = %ev.event_id, %defect, "backfill: serving malformed PDU as rejected");
                ev
            }
            Err(e) => {
                warn!(target: "neutrino_http", %room_id, error = %e, "backfill: skipping unparseable PDU");
                continue;
            }
        };
        // A peer can return events for any room; only persist ones in *this* room.
        if event.room_id != *room_id {
            continue;
        }
        // Dedup: skip a PDU we already hold.
        match store.get_events(&[event.event_id.as_ref()]).await {
            Ok(held) if !held.is_empty() => continue,
            Ok(_) => {}
            Err(e) => {
                warn!(target: "neutrino_http", %room_id, error = %e, "backfill: dedup read failed, skipping PDU");
                continue;
            }
        }
        match store.persist_historical_event(&event).await {
            Ok(()) => persisted += 1,
            Err(e) => {
                warn!(target: "neutrino_http", %room_id, error = %e, "backfill: persist failed")
            }
        }
    }
    persisted
}

#[cfg(test)]
mod tests;
