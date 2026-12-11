use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use neutrino_event::event_view::ViewedEvent;
use neutrino_room::visibility::Viewer;
use neutrino_store::{
    Direction, Event, Membership, PaginationToken, ReadStatePos, ResolvedMembership,
    RoomAccountData, StorageBackend, StorageError, StreamPos,
};
use ruma::UInt;
use ruma::api::client::sync::sync_events::msc4186::response;
use ruma::api::client::sync::sync_events::msc4186::{Request, Response};
use ruma::events::room::member::MembershipState;
use ruma::events::{
    AnyRoomAccountDataEvent, AnyStrippedStateEvent, AnySyncStateEvent, AnySyncTimelineEvent,
    StateEventType,
};
use ruma::serde::Raw;
use ruma::{EventId, OwnedRoomId, RoomId, UserId};
use serde_json::value::RawValue;

use super::conn::{Conn, ListCfg, RoomSent, SubCfg};
use super::{SyncError, SyncResponse, SyncState, profiles, receipts};
use crate::Store;
use crate::visibility::VisibleEvents;

/// One room's contribution to a response: the room, the state events it
/// emitted (recorded on the connection so they are not re-sent) and the
/// `(type, state_key)` pairs whose state was deleted. `None` = nothing new for
/// this room.
type BuiltRoom = Option<(response::Room, Vec<Event>, Vec<(String, String)>)>;

/// How many globally-new events we drain from the store per sync request.
/// Mobile-scale: the embedded server processes events at modest rates, and a
/// short-polling client requests every few seconds, so 1000 events per
/// request is generously over-sized in practice. If we ever hit this ceiling
/// the bookkeeping still advances correctly (we just process the oldest 1000
/// this sync and the rest next time), but `limited` won't get set globally —
/// only per-room when we cap that room's timeline at `timeline_limit`.
const EVENTS_PER_SYNC_LIMIT: usize = 1000;

/// Whether to surface MSC4186 §StateStub `{type, state_key}` markers when a
/// previously-sent state key disappears from current state.
///
/// **Set to `false`** because the practical failure mode of *not* informing
/// the client is mild — the client keeps its last view of that key until the
/// state is re-set to something new, at which point the diff path picks up
/// the change and emits the new event. Setting it `true` would surface
/// genuine deletions promptly, at the cost of pushing a JSON shape (`{"type",
/// "state_key"}` with no `content`) that not every client handles uniformly.
/// Flip when we have a confirmed need from a target client.
const EMIT_STATE_STUBS: bool = false;

/// Build one sliding-sync response into the supplied connection.
///
/// The caller is responsible for resolving the `Conn` (see
/// `super::handle`) and holding its lock for the duration of the
/// call. This split exists so that the long-poll loop in `handle` can call
/// `build_response` multiple times against the same locked conn, and so that
/// the idempotency-cache check can short-circuit before we ever enter this
/// path.
///
/// Flow:
/// 1. Merge the request's list/sub configs into the conn (sticky update).
/// 2. Fetch globally-new events via `events_after(last_event_stream_pos)`,
///    group by room. This drives the timeline delta path.
/// 3. Rank candidate rooms (joined ∪ invited) by recency, slice by ranges.
/// 4. For each selected room, build a `response::Room` — initial syncs get a
///    full snapshot via `room_messages`, deltas get only the new events.
///    Rooms with no updates (and already known) are omitted entirely.
/// 5. Record what we just sent in `conn.sent` so future deltas can diff.
/// 6. Compute the response pos as `conn.pos + 1` and bump
///    `conn.last_event_stream_pos`. **The actual `conn.pos` mutation is
///    deferred to `super::handle`** so the long-poll loop can call this
///    function multiple times per request and only commit one pos advance.
pub(super) async fn build_response<S: Store>(
    state: &SyncState<S>,
    user_id: &UserId,
    req: &Request,
    conn: &mut Conn,
) -> Result<SyncResponse, SyncError> {
    let initial_sync = req.pos.is_none();
    apply_sticky(conn, req);

    // Drain new events since our high-water mark and group them by room.
    // On initial sync we skip the drain entirely — the per-room snapshot
    // comes from `room_messages`, not from `events_after` — and instead
    // anchor `last_event_stream_pos` at the store's current head via the
    // watch's borrowed value. Draining and advancing only up to
    // `EVENTS_PER_SYNC_LIMIT` would, on a store holding > 1000 events, make
    // the next sync re-emit positions 1001+ as "new" deltas the client
    // already received in the snapshot.
    let (new_events_by_room, max_stream_pos) = if initial_sync {
        let head = state.store.subscribe().borrow().0;
        (HashMap::new(), head)
    } else {
        fetch_event_deltas(state, conn.last_event_stream_pos).await?
    };
    if max_stream_pos > conn.last_event_stream_pos {
        conn.last_event_stream_pos = max_stream_pos;
    }

    let ranked = candidate_rooms(state, user_id, conn).await?;
    let combined = combined_room_configs(conn, &ranked);

    let mut rooms_response = BTreeMap::new();
    let mut memberships = BTreeMap::new();
    for (room_id, combined_cfg) in &combined {
        let sent_snapshot = conn.sent.get(room_id).cloned();
        let is_initial_for_room = sent_snapshot.is_none();
        // A room previously emitted as an invite has a `conn.sent` entry, so it
        // no longer looks initial — but a join after an invite needs the full
        // snapshot path (timeline + `prev_batch`), not the delta path.
        let was_invite = sent_snapshot
            .as_ref()
            .map(|s| s.emitted_as_invite)
            .unwrap_or(false);
        let room_delta: &[Event] = new_events_by_room
            .get(room_id)
            .map(Vec::as_slice)
            .unwrap_or(&[]);

        let member = state.store.resolved_member_event(room_id, user_id).await?;
        let membership = member.as_ref().map(|r| r.membership);
        let built = build_room(
            state,
            user_id,
            room_id,
            member,
            combined_cfg,
            is_initial_for_room,
            was_invite,
            initial_sync,
            room_delta,
            sent_snapshot.as_ref(),
        )
        .await?;

        let Some((room_result, state_events, deleted_state_keys)) = built else {
            continue;
        };

        // `invite_state` is set iff `build_room` took the invite path, so it's
        // the authoritative record of which kind of emission this was — used
        // next sync to detect the invite→join transition.
        let emitted_as_invite = room_result.invite_state.is_some();
        let sent = conn.sent.entry(room_id.clone()).or_default();
        update_sent(sent, &state_events, &deleted_state_keys);
        sent.emitted_as_invite = emitted_as_invite;
        rooms_response.insert(room_id.clone(), room_result);
        if let Some(m) = membership {
            memberships.insert(room_id.clone(), m);
        }
    }

    // `count` is the size of the filtered candidate set (before slicing by
    // range). Filters are no-ops in our impl, so it's just `ranked.len()`.
    let lists_response: BTreeMap<_, _> = conn
        .lists
        .keys()
        .map(|name| {
            let mut list = response::List::default();
            list.count = UInt::try_from(ranked.len() as u64).unwrap_or(UInt::MIN);
            (name.clone(), list)
        })
        .collect();

    // Remember each list's current timeline_limit for next-time
    // expanded_timeline detection (tracked but not surfaced — ruma v5's
    // `response::Room` has no `expanded_timeline` field).
    let snapshot: Vec<(String, usize)> = conn
        .lists
        .iter()
        .map(|(n, cfg)| (n.clone(), cfg.timeline_limit))
        .collect();
    for (name, limit) in snapshot {
        conn.prev_list_timeline_limits.insert(name, limit);
    }

    // The pos token reflects what the conn *will* be advanced to once the
    // caller commits this response. We deliberately don't mutate `conn.pos`
    // here — the long-poll loop in `super::handle` may call this function
    // multiple times per request, but only the final response gets returned
    // to the client. Committing the bump there means each request consumes
    // exactly one pos value, and a mid-loop storage error leaves conn.pos
    // untouched so the client's last-good token still matches.
    let pos_token = conn.pos.saturating_add(1).to_string();

    let mut resp = Response::new(pos_token);
    resp.txn_id = req.txn_id.clone();
    resp.lists = lists_response;
    resp.rooms = rooms_response;
    let want_receipts = req.extensions.receipts.enabled == Some(true);
    let want_account_data = req.extensions.account_data.enabled == Some(true);
    if want_receipts || want_account_data {
        let since = if initial_sync {
            ReadStatePos(0)
        } else {
            ReadStatePos(conn.last_read_state_pos)
        };
        let read_state = state.store.read_state_since(user_id, since).await?;
        if want_receipts {
            resp.extensions.receipts =
                receipts::build_receipts(state, user_id, conn, initial_sync, &read_state.receipts)
                    .await?;
        }
        if want_account_data {
            resp.extensions.account_data.rooms = room_account_data(read_state.account_data)?;
        }
        // Advanced only once the extensions are built: a failed build must
        // not consume read state.
        if let Some(pos) = read_state.pos {
            conn.last_read_state_pos = conn.last_read_state_pos.max(pos.0);
        }
    }
    if req.extensions.profiles.enabled == Some(true) {
        let (updates, sent) = profiles::build(state, user_id, &conn.profiles_sent).await?;
        resp.extensions.profiles.users = updates;
        conn.profiles_sent = sent;
    }
    Ok(SyncResponse {
        response: resp,
        memberships,
    })
}

/// Group room account data by room, as `{type, content}` events.
fn room_account_data(
    data: Vec<RoomAccountData>,
) -> Result<BTreeMap<OwnedRoomId, Vec<Raw<AnyRoomAccountDataEvent>>>, SyncError> {
    let mut rooms: BTreeMap<_, Vec<_>> = BTreeMap::new();
    for d in data {
        let event = serde_json::value::to_raw_value(&serde_json::json!({
            "type": d.data_type,
            "content": d.content,
        }))
        .map_err(|e| SyncError::Storage(StorageError::Internal(e.to_string())))?;
        rooms
            .entry(d.room_id)
            .or_default()
            .push(Raw::from_json(event));
    }
    Ok(rooms)
}

/// Merge per-request sticky params into the connection's stored state.
///
/// MSC4186 lists and subscriptions are sticky — a single appearance keeps them
/// active across subsequent requests. We `insert` (not `merge field-by-field`)
/// because each list/sub re-send fully replaces its prior value. Lists that
/// stop appearing in requests stay active forever in our impl; MSC4186 doesn't
/// require deletion semantics.
fn apply_sticky(conn: &mut Conn, req: &Request) {
    for (name, list) in &req.lists {
        // MSC4186 removed MSC3575's multi-range support; the wire field is now
        // a singular `range`. Ruma v5's `ranges: Vec` is a half-migrated
        // artefact — we honour only the first entry and silently drop any
        // others. Going strict-with-400 would break clients that haven't fully
        // migrated.
        let range = list
            .ranges
            .first()
            .map(|(a, b)| (u64::from(*a) as usize, u64::from(*b) as usize));
        let cfg = ListCfg {
            timeline_limit: u64::from(list.room_details.timeline_limit) as usize,
            required_state: list.room_details.required_state.clone(),
            range,
            filters: list.filters.clone(),
        };
        conn.lists.insert(name.clone(), cfg);
    }

    for (room_id, sub) in &req.room_subscriptions {
        let cfg = SubCfg {
            timeline_limit: u64::from(sub.timeline_limit) as usize,
            required_state: sub.required_state.clone(),
        };
        conn.subs.insert(room_id.clone(), cfg);
    }
}

/// Drain everything in the event stream past `from_pos` and group by room.
///
/// Returns the per-room delta map plus the highest `StreamPos` seen so the
/// caller can advance the conn's high-water mark.
///
/// **Gap (low-severity, single-user embedded scale):** the caller bumps
/// `conn.last_event_stream_pos` to `max_stream_pos` unconditionally, even
/// for events belonging to rooms *outside* the connection's combined
/// candidate set (no matching list range, no subscription). Those events
/// silently advance the high-water mark and won't be re-fetched on the
/// next sync, even if the room later enters a list range. In practice
/// the embedded server has one user with no filters → every event maps
/// to an emitted room.
///
/// **Invisible-tail stall (benign):** `events_after` excludes rejected /
/// soft-failed events, and `max_pos` advances only over returned rows. If the
/// newest events in the store are all invisible, the high-water mark parks
/// just before them and each poll re-runs an indexed query that returns zero
/// rows, until the next visible event lands and jumps the mark past the run.
/// Correct, and cheap at embedded scale — kept in preference to widening the
/// `events_after` return shape with a "max scanned pos".
async fn fetch_event_deltas<S: StorageBackend>(
    state: &SyncState<S>,
    from_pos: u64,
) -> Result<(HashMap<OwnedRoomId, Vec<Event>>, u64), SyncError> {
    let events = state
        .store
        .events_after(StreamPos(from_pos), EVENTS_PER_SYNC_LIMIT)
        .await?;
    let mut max_pos = from_pos;
    let mut by_room: HashMap<OwnedRoomId, Vec<Event>> = HashMap::new();
    for (pos, ev) in events {
        if pos.0 > max_pos {
            max_pos = pos.0;
        }
        by_room.entry(ev.room_id.clone()).or_default().push(ev);
    }
    Ok((by_room, max_pos))
}

/// One candidate room plus its server-computed sort key.
///
/// `bump_stamp` uses `origin_server_ts` rather than stream position so that
/// federation-backfilled old events don't bump the room to the top. The
/// source depends on the user's membership:
/// - **Joined**: most recent event in the room (via `room_messages` Backward
///   limit 1), falling back to the `m.room.create` event ts.
/// - **Invited**: the invitee's own `m.room.member` event ts (i.e. the invite
///   itself) — we deliberately don't peek into the room's full timeline since
///   the user only cares about their own invite for sort purposes, and in
///   practice we may not have the rest of the room's events anyway.
///
/// Rooms with no resolvable source get 0 and sort to the bottom by room_id.
struct RankedRoom {
    room_id: OwnedRoomId,
    bump_stamp: u64,
}

/// Resolved per-room request after merging every rule that mentions it.
/// MSC4186 §"Room Config Combination": when a room matches multiple lists or
/// is also a direct subscription, the server unions the required_state and
/// takes the max timeline_limit. We also carry the pre-computed `bump_stamp`
/// so `build_room` doesn't recompute it.
struct CombinedCfg {
    timeline_limit: usize,
    required_state: Vec<(StateEventType, String)>,
    bump_stamp: u64,
}

/// Rank every room the user can see by recency.
///
/// Applies MSC4186 §"Rooms included in the server list":
/// - **Join / invite / knock:** always included.
/// - **Kick** (`m.room.member.content.membership == "leave"`, `sender != user`):
///   always included so the client can render the notification.
/// - **Self-leave** (`membership == "leave"`, `sender == user`): included
///   only if we've previously emitted the room on this connection
///   (`conn.sent.contains_key`). MSC4186: "Left rooms, unless previously
///   sent to this connection".
/// - **Ban** (`membership == "ban"`): included if previously emitted on
///   this connection. The spec says "previously joined"; we approximate
///   with "previously emitted" because we don't keep a separate
///   per-conn history of historical join events. False negatives are
///   possible after a restart (the conn is fresh, so prior emissions are
///   lost).
///
/// We don't apply MSC4186's `is_dm`/`is_encrypted`/`spaces`/`tags`/etc.
/// filters — the embedded single-user server returns the full set. Sorted
/// by `bump_stamp` desc, tiebroken by `room_id` asc so
/// tests are deterministic.
async fn candidate_rooms<S: StorageBackend>(
    state: &SyncState<S>,
    user_id: &UserId,
    conn: &Conn,
) -> Result<Vec<RankedRoom>, SyncError> {
    // One round-trip for the union across all five MSC4186-eligible
    // memberships. The store hands back `(room, current_membership)`
    // pairs so we can branch on membership without a second lookup. The
    // trait guarantees exactly one row per matching room (a user has at
    // most one current `m.room.member` event per room), so no dedup pass.
    let memberships = BTreeSet::from([
        Membership::Join,
        Membership::Invite,
        Membership::Knock,
        Membership::Leave,
        Membership::Ban,
    ]);
    // One row per room, with the in-room / out-of-band conflict already
    // resolved by the store (see `ResolvedMembership`): either table can hold
    // the newer fact, and a room present in both must not be counted twice.
    let pairs = state
        .store
        .resolved_memberships(user_id, &memberships)
        .await?;

    let mut ranked: Vec<RankedRoom> = Vec::with_capacity(pairs.len());
    for (room_id, membership, out_of_band) in pairs {
        if out_of_band {
            if !include_oob_per_msc4186(state, user_id, &room_id, membership, conn).await? {
                continue;
            }
            ranked.push(RankedRoom {
                bump_stamp: bump_stamp_for_invited(state, &room_id, user_id).await?,
                room_id,
            });
            continue;
        }
        if !include_room_per_msc4186(state, user_id, &room_id, membership, conn).await? {
            continue;
        }
        // For rooms we've never joined (`invite`, `knock`) we don't have the
        // create event or a replicated timeline — fall back to the user's own
        // member-event ts. For everything else (join, leave/kick, ban) the
        // timeline + create are available, so the joined path applies.
        let bump_stamp = match membership {
            Membership::Invite | Membership::Knock => {
                bump_stamp_for_invited(state, &room_id, user_id).await?
            }
            _ => bump_stamp_for_joined(state, &room_id).await?,
        };
        ranked.push(RankedRoom {
            room_id,
            bump_stamp,
        });
    }

    ranked.sort_by(|a, b| {
        b.bump_stamp
            .cmp(&a.bump_stamp)
            .then_with(|| a.room_id.cmp(&b.room_id))
    });
    Ok(ranked)
}

/// Decide whether to include a room with the given current membership,
/// per MSC4186 §"Rooms included in the server list". For `leave` we have
/// to look at the member event itself to distinguish a kick (always
/// include) from a self-leave (only if previously emitted on this conn).
async fn include_room_per_msc4186<S: StorageBackend>(
    state: &SyncState<S>,
    user_id: &UserId,
    room_id: &RoomId,
    membership: Membership,
    conn: &Conn,
) -> Result<bool, SyncError> {
    match membership {
        Membership::Join | Membership::Invite | Membership::Knock => Ok(true),
        Membership::Leave => {
            let kicked = is_kick(state, room_id, user_id).await?;
            Ok(kicked || conn.sent.contains_key(room_id))
        }
        Membership::Ban => Ok(conn.sent.contains_key(room_id)),
    }
}

/// [`include_room_per_msc4186`] for an out-of-band membership, whose only
/// member event is the stub: a leave is a kick iff someone else sent it.
async fn include_oob_per_msc4186<S: StorageBackend>(
    state: &SyncState<S>,
    user_id: &UserId,
    room_id: &RoomId,
    membership: Membership,
    conn: &Conn,
) -> Result<bool, SyncError> {
    match membership {
        Membership::Leave => {
            let kicked = member_event(state, user_id, room_id)
                .await?
                .is_some_and(|ev| ev.sender.as_str() != user_id.as_str());
            Ok(kicked || conn.sent.contains_key(room_id))
        }
        Membership::Ban => Ok(conn.sent.contains_key(room_id)),
        Membership::Join | Membership::Invite | Membership::Knock => Ok(true),
    }
}

/// True iff the user's current `m.room.member` event has membership
/// `leave` AND was set by somebody other than the user themself — i.e.
/// a kick rather than a self-leave. Reads `content.membership` from the
/// stored JSON instead of trusting a caller's classification, so the
/// contract is self-contained: callers can invoke this on any room
/// without first guaranteeing the user is `leave` — the function returns
/// `false` for any other membership (including missing/malformed).
async fn is_kick<S: StorageBackend>(
    state: &SyncState<S>,
    room_id: &RoomId,
    user_id: &UserId,
) -> Result<bool, SyncError> {
    let Some(ev) = state
        .store
        .current_state_event(room_id, "m.room.member", user_id.as_str())
        .await?
    else {
        return Ok(false);
    };
    let Ok(parsed) = serde_json::from_str::<serde_json::Value>(ev.raw.get()) else {
        return Ok(false);
    };
    let is_leave = parsed
        .pointer("/content/membership")
        .and_then(|v| v.as_str())
        == Some("leave");
    if !is_leave {
        return Ok(false);
    }
    Ok(ev.sender.as_str() != user_id.as_str())
}

/// Best-available recency stamp for a **joined** (or previously-joined: kick
/// / self-leave / ban) room. Peek the most recent event (Backward, limit 1),
/// else fall back to the create event. Returns 0 if neither exists — that
/// room sorts to the bottom by room_id.
///
/// **Cost:** called once per candidate room from `candidate_rooms` on every
/// sync request, so this is `O(n)` storage round-trips where `n` is the
/// user's joined+invited room count. Acceptable for the embedded single-user
/// case (small `n`, no concurrency). Future optimisations if it becomes a
/// problem: (a) cache `(room_id → bump_stamp)` in `SyncState` and update on
/// `EventStore::subscribe()` wakeups; (b) add a batched
/// `StateStore::room_bump_stamps(rooms)` trait method; (c) maintain a
/// `bump_stamp` column on the rooms table updated transactionally on every
/// `persist_event`. (c) is the cleanest long-term; (a) is cheapest if storage
/// stays single-process. None are implemented yet.
async fn bump_stamp_for_joined<S: StorageBackend>(
    state: &SyncState<S>,
    room_id: &RoomId,
) -> Result<u64, SyncError> {
    let (events, _) = state
        .store
        .room_messages(room_id, None, None, Direction::Backward, 1)
        .await?;
    if let Some(ev) = events.first() {
        return Ok(ev.origin_server_ts);
    }
    let create = state
        .store
        .current_state_event(room_id, "m.room.create", "")
        .await?;
    Ok(create.map(|e| e.origin_server_ts).unwrap_or(0))
}

/// Best-available recency stamp for an **invited** room. For invited rooms we
/// haven't joined yet, the timeline and full room state aren't (necessarily)
/// replicated to us, but the invitee's own `m.room.member` event always is —
/// it's how we knew to add the room to the invited set in the first place.
/// Use its `origin_server_ts` as the bump stamp; that's "when this room
/// changed in a way relevant to the user".
async fn bump_stamp_for_invited<S: StorageBackend>(
    state: &SyncState<S>,
    room_id: &RoomId,
    user_id: &UserId,
) -> Result<u64, SyncError> {
    // In-room member event (invite/knock we hold state for) or, for a
    // federated out-of-band invite, the stored invite stub.
    let member = member_event(state, user_id, room_id).await?;
    Ok(member.map(|e| e.origin_server_ts).unwrap_or(0))
}

/// Slice the ranked candidates by each list's `range`, union in subscriptions,
/// and merge per-room timeline/required_state configs.
///
/// Subscriptions bypass ranges: an explicitly subscribed room shows up even if
/// it's not in any list's window (MSC4186 §"Subscriptions"). A subscribed room
/// not in `ranked` (shouldn't happen with joined ∪ invited candidates, but
/// could once we add kicked/banned) gets `bump_stamp = 0`.
fn combined_room_configs(conn: &Conn, ranked: &[RankedRoom]) -> BTreeMap<OwnedRoomId, CombinedCfg> {
    let mut out: BTreeMap<OwnedRoomId, CombinedCfg> = BTreeMap::new();
    let ranked_by_room: HashMap<&OwnedRoomId, &RankedRoom> =
        ranked.iter().map(|r| (&r.room_id, r)).collect();

    let apply = |out: &mut BTreeMap<OwnedRoomId, CombinedCfg>,
                 room_id: &OwnedRoomId,
                 bump_stamp: u64,
                 timeline_limit: usize,
                 required_state: &[(StateEventType, String)]| {
        let entry = out.entry(room_id.clone()).or_insert(CombinedCfg {
            timeline_limit: 0,
            required_state: Vec::new(),
            bump_stamp,
        });
        entry.timeline_limit = entry.timeline_limit.max(timeline_limit);
        for pair in required_state {
            if !entry.required_state.contains(pair) {
                entry.required_state.push(pair.clone());
            }
        }
    };

    for cfg in conn.lists.values() {
        let Some((lo, hi)) = effective_range(cfg.range, ranked.len()) else {
            continue;
        };
        for room in ranked.iter().take(hi + 1).skip(lo) {
            apply(
                &mut out,
                &room.room_id,
                room.bump_stamp,
                cfg.timeline_limit,
                &cfg.required_state,
            );
        }
    }
    for (room_id, cfg) in &conn.subs {
        let ranked = ranked_by_room.get(room_id);
        apply(
            &mut out,
            room_id,
            ranked.map_or(0, |r| r.bump_stamp),
            cfg.timeline_limit,
            &cfg.required_state,
        );
    }

    out
}

/// Normalise a list's `range` against the actual candidate count: clamp the
/// upper bound to `total - 1`, drop the range if it starts past the end, and
/// drop inverted ranges (`a > b`) since they describe an empty interval that
/// the slicing iterator would silently zero-out. `None` input (no `range`
/// field on the request) becomes the full window `[0, total-1]`. Zero
/// candidates → `None` (caller iterates zero times anyway).
///
/// We *drop* malformed ranges rather than 400'ing because there is no
/// request-validation step yet; this could later be upgraded to a `BadRequest`.
///
/// Only one range is honoured per list (MSC4186 removed MSC3575's multi-range
/// support; see `apply_sticky`).
fn effective_range(range: Option<(usize, usize)>, total: usize) -> Option<(usize, usize)> {
    if total == 0 {
        return None;
    }
    let Some((a, b)) = range else {
        return Some((0, total - 1));
    };
    if a >= total || a > b {
        return None;
    }
    Some((a, b.min(total - 1)))
}

/// The [signed](StreamPos::signed) stream position of `event_id` in `room_id`.
async fn signed_stream_pos<S: Store>(
    state: &SyncState<S>,
    room_id: &RoomId,
    event_id: &EventId,
) -> Result<i64, SyncError> {
    match state.store.event_stream_pos(room_id, event_id).await? {
        Some(pos) => Ok(pos.signed()),
        None => Err(StorageError::Internal(format!("{event_id} has no stream position")).into()),
    }
}

/// Produce one room's slice of the sync response, shaped by `member` (the
/// user's resolved membership, which the caller files the room under).
///
/// Returns `(response::Room, state_events, deleted_state_keys)`:
/// - `state_events` are the state events we just emitted (caller records them
///   in `conn.sent` for future diffing).
/// - `deleted_state_keys` are `(type, state_key)` pairs that were sent before
///   but are no longer current — caller removes them from `conn.sent`.
///
/// Returns `None` when the room has no updates worth sending (already known,
/// no new timeline events, no state changes) — MSC4186 §"Room Matching Rules"
/// excludes such rooms from the response.
///
/// **Invite rooms** (user's current membership is `invite`): we emit
/// `invite_state` instead of timeline, populated from a curated state set
/// (create + name + avatar + inviter member + receiver member). MSC4186
/// §"Invite/Knock/Rejected Rooms".
///
/// **Joined rooms, initial emission:** full snapshot via
/// `room_messages(.., Backward, timeline_limit)`. `limited = prev_batch.is_some()`.
///
/// **Joined rooms, delta emission:** timeline from `room_delta` (the
/// caller-supplied slice of `events_after`), capped at `timeline_limit`.
/// `limited = true` iff we capped.
#[allow(clippy::too_many_arguments)] // each arg is genuinely distinct
async fn build_room<S: Store>(
    state: &SyncState<S>,
    user_id: &UserId,
    room_id: &OwnedRoomId,
    member: Option<ResolvedMembership>,
    cfg: &CombinedCfg,
    is_initial_for_room: bool,
    was_invite: bool,
    is_initial_sync: bool,
    room_delta: &[Event],
    sent_snapshot: Option<&RoomSent>,
) -> Result<BuiltRoom, SyncError> {
    match member {
        Some(r) if r.membership == Membership::Invite => {
            return build_invite_room(r.event, "invite_room_state", cfg, sent_snapshot);
        }
        // A knock this server is not in the room for: its stripped state is
        // the `knock_room_state` the resident returned from `send_knock`.
        Some(r) if r.out_of_band && r.membership == Membership::Knock => {
            return build_invite_room(r.event, "knock_room_state", cfg, sent_snapshot);
        }
        Some(r) if r.out_of_band && matches!(r.membership, Membership::Leave | Membership::Ban) => {
            return build_oob_left_room(r.event, cfg, sent_snapshot);
        }
        _ => {}
    }

    // Invite→join transition: the room's only prior emission was `invite_state`,
    // so from the client's perspective it has never seen the timeline. Treat
    // this first joined emission as initial — a full `room_messages` snapshot
    // with a `prev_batch` token — rather than a `prev_batch`-less delta.
    let is_initial_for_room = is_initial_for_room || was_invite;

    let mut room = response::Room::new();
    if is_initial_for_room {
        room.initial = Some(true);
    }

    // A user who left or was banned sees the timeline up to their departure.
    let departure = match member
        .as_ref()
        .filter(|r| matches!(r.membership, Membership::Leave | Membership::Ban))
    {
        Some(r) => Some((
            &r.event.event_id,
            signed_stream_pos(state, room_id, &r.event.event_id).await?,
        )),
        None => None,
    };
    let viewer = Viewer::for_user(
        user_id.to_owned(),
        member
            .as_ref()
            .map(|r| MembershipState::from(r.membership.as_str()))
            .as_ref(),
    );

    // ---- Timeline ----
    let (timeline_events, prev_batch_str, limited) = if is_initial_for_room {
        // Backward `from` is inclusive, so the page ends with the departure.
        let from = departure.map(|(_, pos)| PaginationToken(pos));
        let (mut events, prev_batch_token) = state
            .store
            .room_messages(room_id, from, None, Direction::Backward, cfg.timeline_limit)
            .await?;
        events.reverse();
        let limited = prev_batch_token.is_some();
        let token = prev_batch_token.map(|t| t.0.to_string());
        (events, token, limited)
    } else {
        // The delta is in stream order. A departure outside it either precedes
        // all of it or follows all of it.
        let room_delta = match (departure, room_delta.first()) {
            (Some((leave, leave_pos)), Some(first)) => {
                match room_delta.iter().position(|e| &e.event_id == leave) {
                    Some(at) => &room_delta[..=at],
                    None if signed_stream_pos(state, room_id, &first.event_id).await?
                        > leave_pos =>
                    {
                        &[]
                    }
                    None => room_delta,
                }
            }
            _ => room_delta,
        };
        let total_new = room_delta.len();
        let (events, limited) = if total_new > cfg.timeline_limit {
            // Drop the older events that don't fit; client backfills via
            // `prev_batch` if it wants them.
            let start = total_new - cfg.timeline_limit;
            (room_delta[start..].to_vec(), true)
        } else {
            (room_delta.to_vec(), false)
        };
        (events, None, limited)
    };
    let timeline_events = state.store.visible_to(viewer, timeline_events).await?;

    let timeline_raw: Vec<Raw<AnySyncTimelineEvent>> = timeline_events
        .iter()
        .map(|event| {
            ViewedEvent {
                event,
                viewer: user_id,
            }
            .into()
        })
        .collect();
    room.timeline = timeline_raw;
    room.prev_batch = prev_batch_str;
    room.limited = limited;
    // `num_live`: MSC4186 = recent live events. Initial sync events are
    // historical from the client's POV; delta events are live.
    if !is_initial_for_room && !timeline_events.is_empty() {
        room.num_live = UInt::try_from(timeline_events.len() as u64).ok();
    }

    // ---- Required state diff ----
    let current_state = state.store.current_room_state(room_id).await?;
    let (state_events, mut deleted_state_keys) = diff_required_state(
        &current_state,
        &cfg.required_state,
        user_id.as_str(),
        sent_snapshot,
    );
    if !EMIT_STATE_STUBS {
        // Drop the list so the rest of the pipeline behaves as if no
        // deletions occurred: no stubs in `required_state`, no "deletion-only"
        // emissions, no `RoomSent` entries removed via `update_sent`.
        deleted_state_keys.clear();
    }

    if !state_events.is_empty() || !deleted_state_keys.is_empty() {
        // Conversion fails iff a stored "state" event has no state_key — a
        // storage-layer invariant violation, surfaced as 500 M_UNKNOWN via
        // `SyncError::EventConversion` rather than panicked at the .expect.
        let mut raw: Vec<Raw<AnySyncStateEvent>> = state_events
            .iter()
            .map(TryInto::try_into)
            .collect::<Result<_, _>>()?;
        raw.extend(
            deleted_state_keys
                .iter()
                .filter_map(|(t, k)| state_stub_raw(t, k)),
        );
        room.required_state = raw;
    }

    // ---- Skip-or-emit decision ----
    // MSC4186 §"Room Matching Rules": a room only goes in the response if
    // it's new to the connection OR has updates since last return.
    let has_updates = is_initial_for_room
        || !timeline_events.is_empty()
        || !state_events.is_empty()
        || !deleted_state_keys.is_empty();
    if !has_updates {
        return Ok(None);
    }

    // ---- Name / avatar / counts / bump_stamp ----
    populate_room_metadata(state, room_id, &mut room, &current_state, cfg.bump_stamp).await?;

    // `num_live` for initial sync stays unset (the events are historical
    // from the client's perspective even though they're in the timeline).
    if is_initial_sync && is_initial_for_room {
        room.num_live = None;
    }

    Ok(Some((room, state_events, deleted_state_keys)))
}

/// An out-of-band leave/ban has no timeline here: the member event itself is
/// the whole update, emitted once (tracked through `required_state_keys` like
/// any state event) as both timeline and state so either legacy `rooms.leave`
/// shape carries it.
fn build_oob_left_room(
    left: Event,
    cfg: &CombinedCfg,
    sent: Option<&RoomSent>,
) -> Result<BuiltRoom, SyncError> {
    let key = (
        left.event_type.clone(),
        left.state_key.clone().unwrap_or_default(),
    );
    if sent.and_then(|s| s.required_state_keys.get(&key)) == Some(&left.event_id) {
        return Ok(None);
    }
    let mut room = response::Room::new();
    room.initial = Some(true);
    room.timeline = vec![(&left).into()];
    room.required_state = vec![(&left).try_into()?];
    if cfg.bump_stamp > 0 {
        room.bump_stamp = UInt::try_from(cfg.bump_stamp).ok();
    }
    Ok(Some((room, vec![left], Vec::new())))
}

/// The user's `m.room.member` event for the room: the newer of the in-room
/// current-state event and the out-of-band stub (see `ResolvedMembership`).
async fn member_event<S: StorageBackend>(
    state: &SyncState<S>,
    user_id: &UserId,
    room_id: &RoomId,
) -> Result<Option<Event>, SyncError> {
    Ok(state
        .store
        .resolved_member_event(room_id, user_id)
        .await?
        .map(|r| r.event))
}

/// MSC4186 §"Invite/Knock/Rejected Rooms": invited rooms return
/// `invite_state` (stripped state) instead of a timeline.
///
/// **Source of the stripped state.** Per the Matrix S2S spec, when a remote
/// server invites our user it calls `PUT /_matrix/federation/v2/invite/...`
/// with the invite `m.room.member` event carrying an
/// `unsigned.invite_room_state` array of already-stripped state events
/// (`m.room.create`, `m.room.name`, `m.room.avatar`, the inviter's
/// membership, etc.). That array is the *only* room context we have —
/// we have not joined the room, so we don't have its full state in the
/// DB. We pass those events through verbatim and additionally include a
/// freshly-stripped copy of the invite `m.room.member` event itself so the
/// client can show "Bob invited you" without parsing the array.
///
/// Once the invite is accepted, the full state arrives via federation and
/// the room enters the normal joined-room path.
///
/// An out-of-band knock takes the same shape, its stripped state read from
/// `unsigned.{stripped_key}` (`knock_room_state`).
fn build_invite_room(
    invite_event: Event,
    stripped_key: &str,
    cfg: &CombinedCfg,
    sent: Option<&RoomSent>,
) -> Result<BuiltRoom, SyncError> {
    // Emit each invite exactly once per connection, keyed by the member event
    // itself (tracked through `required_state_keys` like any state event): the
    // stripped state is fixed at invite time, so re-sending the same invite is
    // pure retransmission, while a *new* invite after a leave (a re-invite, a
    // rescinded-then-renewed invite) is a new event and must reach the client.
    let key = (
        invite_event.event_type.clone(),
        invite_event.state_key.clone().unwrap_or_default(),
    );
    if sent.and_then(|s| s.required_state_keys.get(&key)) == Some(&invite_event.event_id) {
        return Ok(None);
    }

    let mut room = response::Room::new();
    room.initial = Some(true);

    let mut stripped: Vec<Raw<AnyStrippedStateEvent>> = Vec::new();
    {
        let ev = &invite_event;
        stripped.extend(extract_stripped_state(ev, stripped_key)?);
        // Include the invite membership itself so the client can render the
        // "you've been invited by …" preview without parsing the array.
        // Conversion fails iff the stored member event has no state_key — a
        // storage-layer invariant violation, surfaced as 500 M_UNKNOWN.
        stripped.push(ev.try_into()?);
        // Lift `m.room.name` / `m.room.avatar` out of `invite_room_state` to
        // the top-level fields. Without this the client sees only the
        // stripped array and falls back to heroes (unimplemented)
        // → renders the raw room id. Member counts are intentionally left
        // `None` for invites (Synapse-parity, no pre-accept room-size leak).
        let (name, avatar) = lift_invite_metadata(ev, stripped_key);
        if let Some(n) = name {
            room.name = Some(n);
        }
        if let Some(url) = avatar {
            room.avatar = ruma::JsOption::Some(url.into());
        }
    }
    room.invite_state = Some(stripped);

    if cfg.bump_stamp > 0 {
        room.bump_stamp = UInt::try_from(cfg.bump_stamp).ok();
    }

    // The invite event is the one tracked state event: its id in
    // `required_state_keys` is what dedups this emission and what the join or
    // leave that supersedes it is diffed against.
    Ok(Some((room, vec![invite_event], Vec::new())))
}

/// Scan an invite event's `unsigned.invite_room_state` for the stripped
/// `m.room.name` / `m.room.avatar` entries (state_key="") and return their
/// `content.name` / `content.url` strings. Either or both may be absent if
/// the federating server didn't include them. A malformed
/// `invite_room_state` (parse failure or non-array) silently yields
/// `(None, None)` — better to render a name-less invite than to surface a
/// "couldn't read invite" error for what's basically a presentation
/// fallback. Member counts deliberately not populated — Synapse doesn't
/// expose them on invites either (no leakage of room size pre-accept).
fn lift_invite_metadata(
    invite_event: &Event,
    stripped_key: &str,
) -> (Option<String>, Option<String>) {
    let Ok(parsed) = serde_json::from_str::<serde_json::Value>(invite_event.raw.get()) else {
        return (None, None);
    };
    let Some(arr) = parsed
        .pointer(&format!("/unsigned/{stripped_key}"))
        .and_then(|v| v.as_array())
    else {
        return (None, None);
    };
    let mut name = None;
    let mut avatar = None;
    for v in arr {
        let event_type = v.pointer("/type").and_then(|x| x.as_str());
        let state_key = v.pointer("/state_key").and_then(|x| x.as_str());
        if state_key != Some("") {
            continue;
        }
        match event_type {
            Some("m.room.name") if name.is_none() => {
                if let Some(n) = v.pointer("/content/name").and_then(|x| x.as_str()) {
                    name = Some(n.to_string());
                }
            }
            Some("m.room.avatar") if avatar.is_none() => {
                if let Some(u) = v.pointer("/content/url").and_then(|x| x.as_str()) {
                    avatar = Some(u.to_string());
                }
            }
            _ => {}
        }
    }
    (name, avatar)
}

/// Pull stripped state out of `unsigned.{stripped_key}` on an `m.room.member`
/// invite or knock event. The resident is required by the spec to populate
/// this array with stripped events (`type`, `state_key`, `sender`, `content`
/// only), so we pass them through as `Raw<AnyStrippedStateEvent>` without
/// re-stripping.
///
/// Returns an empty vec when `unsigned.{stripped_key}` is missing or
/// not an array — better to surface a name-less invite than to fail the
/// whole sync over a single malformed event.
fn extract_stripped_state(
    invite_event: &Event,
    stripped_key: &str,
) -> Result<Vec<Raw<AnyStrippedStateEvent>>, SyncError> {
    let parsed: serde_json::Value = serde_json::from_str(invite_event.raw.get())
        .map_err(|e| SyncError::Storage(neutrino_store::StorageError::Internal(e.to_string())))?;
    let Some(arr) = parsed
        .pointer(&format!("/unsigned/{stripped_key}"))
        .and_then(|v| v.as_array())
    else {
        return Ok(Vec::new());
    };
    let mut out = Vec::with_capacity(arr.len());
    for v in arr {
        let raw: Box<RawValue> = serde_json::value::to_raw_value(v).map_err(|e| {
            SyncError::Storage(neutrino_store::StorageError::Internal(e.to_string()))
        })?;
        out.push(Raw::<AnyStrippedStateEvent>::from_json(raw));
    }
    Ok(out)
}

/// Filter `current_state` through `required_state` rules and diff against
/// what we previously sent for this conn+room. Returns:
/// - `state_events`: new or changed entries the client hasn't seen.
/// - `deleted_state_keys`: keys we sent before but are no longer current.
fn diff_required_state(
    current_state: &HashMap<(String, String), Event>,
    required_state: &[(StateEventType, String)],
    user_id: &str,
    sent_snapshot: Option<&RoomSent>,
) -> (Vec<Event>, Vec<(String, String)>) {
    let filtered: Vec<(&(String, String), &Event)> = current_state
        .iter()
        .filter(|((t, k), _)| required_state_matches(required_state, user_id, t, k))
        .collect();

    let mut state_events: Vec<Event> = Vec::new();
    for (key, ev) in &filtered {
        let already_sent = sent_snapshot
            .and_then(|s| s.required_state_keys.get(*key))
            .map(|prev_id| prev_id == &ev.event_id)
            .unwrap_or(false);
        if !already_sent {
            state_events.push((*ev).clone());
        }
    }

    let mut deleted: Vec<(String, String)> = Vec::new();
    if let Some(sent) = sent_snapshot {
        let live: HashSet<(String, String)> = filtered
            .iter()
            .map(|((t, k), _)| (t.clone(), k.clone()))
            .collect();
        for key in sent.required_state_keys.keys() {
            // Only flag a deletion if the rule that produced it is still in
            // effect — otherwise we'd emit stubs for state the client no
            // longer cares about because required_state shrank.
            let (t, k) = key;
            if required_state_matches(required_state, user_id, t, k) && !live.contains(key) {
                deleted.push(key.clone());
            }
        }
    }

    (state_events, deleted)
}

/// MSC4186 §StateStub: emit `{"type": …, "state_key": …}` with no `content`
/// to tell the client a state key was deleted from the room. Ruma v5 types
/// `required_state` as `Vec<Raw<AnySyncStateEvent>>` with no stub variant, so
/// we hand-roll the JSON and lean on `Raw` being lazy about its phantom type.
fn state_stub_raw(event_type: &str, state_key: &str) -> Option<Raw<AnySyncStateEvent>> {
    let stub = serde_json::json!({
        "type": event_type,
        "state_key": state_key,
    });
    let raw: Box<RawValue> = serde_json::value::to_raw_value(&stub).ok()?;
    Some(Raw::from_json(raw))
}

/// Populate `name`, `avatar`, `joined_count`, `invited_count`, `bump_stamp`
/// from current state. Called for every emitted joined room.
async fn populate_room_metadata<S: StorageBackend>(
    state: &SyncState<S>,
    room_id: &RoomId,
    room: &mut response::Room,
    current_state: &HashMap<(String, String), Event>,
    bump_stamp: u64,
) -> Result<(), SyncError> {
    // Name.
    if let Some(ev) = current_state.get(&("m.room.name".to_string(), String::new())) {
        let parsed: serde_json::Value = serde_json::from_str(ev.raw.get()).map_err(|e| {
            SyncError::Storage(neutrino_store::StorageError::Internal(e.to_string()))
        })?;
        if let Some(n) = parsed.pointer("/content/name").and_then(|v| v.as_str()) {
            room.name = Some(n.to_string());
        }
    }

    // Avatar. Ruma's `JsOption<OwnedMxcUri>` distinguishes set/unset/null.
    if let Some(ev) = current_state.get(&("m.room.avatar".to_string(), String::new())) {
        let parsed: serde_json::Value = serde_json::from_str(ev.raw.get()).map_err(|e| {
            SyncError::Storage(neutrino_store::StorageError::Internal(e.to_string()))
        })?;
        if let Some(url) = parsed.pointer("/content/url").and_then(|v| v.as_str()) {
            let uri: ruma::OwnedMxcUri = url.into();
            room.avatar = ruma::JsOption::Some(uri);
        }
    }

    // joined_count via the indexed `joined_members` lookup.
    let joined = state.store.joined_members(room_id).await?;
    room.joined_count = UInt::try_from(joined.len() as u64).ok();

    // invited_count: scan `m.room.member` state for membership == "invite".
    // No indexed helper for this in the trait; fine for embedded scale.
    let members = state
        .store
        .current_state_events_of_type(room_id, "m.room.member")
        .await?;
    let invited_count = members
        .values()
        .filter(|ev| {
            serde_json::from_str::<serde_json::Value>(ev.raw.get())
                .ok()
                .and_then(|v| {
                    v.pointer("/content/membership")
                        .and_then(|m| m.as_str())
                        .map(|m| m == "invite")
                })
                .unwrap_or(false)
        })
        .count();
    room.invited_count = UInt::try_from(invited_count as u64).ok();

    if bump_stamp > 0 {
        room.bump_stamp = UInt::try_from(bump_stamp).ok();
    }

    Ok(())
}

/// MSC3575 §"Required State" matching: each `(event_type, state_key)` rule is
/// OR'd against the current state; `"*"` is a wildcard for either field.
///
/// The special state-key tokens are also honoured:
/// - `$ME` matches the state key equal to the syncing user's ID (their own
///   `m.room.member` event).
/// - `$LAZY` requests lazy-loaded members. Since this homeserver is embedded
///   and never needs to lazy-load, we treat it as `"*"` — send every matching
///   event (i.e. all members).
fn required_state_matches(
    rules: &[(StateEventType, String)],
    user_id: &str,
    evt_type: &str,
    state_key: &str,
) -> bool {
    for (rule_type, rule_key) in rules {
        let rule_type = rule_type.to_string();
        let type_match = rule_type == "*" || rule_type == evt_type;
        let key_match = match rule_key.as_str() {
            "*" | "$LAZY" => true,
            "$ME" => state_key == user_id,
            other => other == state_key,
        };
        if type_match && key_match {
            return true;
        }
    }
    false
}

/// Update what was just emitted to this connection for this room.
///
/// - For new/changed state events: write the latest event_id into
///   `required_state_keys`.
/// - For deleted state keys: drop them from `required_state_keys` so future
///   syncs don't keep emitting the stub.
fn update_sent(sent: &mut RoomSent, state_events: &[Event], deleted: &[(String, String)]) {
    for ev in state_events {
        if let Some(state_key) = &ev.state_key {
            sent.required_state_keys.insert(
                (ev.event_type.clone(), state_key.clone()),
                ev.event_id.clone(),
            );
        }
    }
    for key in deleted {
        sent.required_state_keys.remove(key);
    }
}

#[cfg(test)]
mod unit_tests {
    use std::collections::HashMap;

    use neutrino_event::Event;
    use neutrino_store::{EventStore, OobMembershipStore};
    use ruma::events::StateEventType;
    use ruma::{event_id, room_id, user_id};

    use super::super::conn::RoomSent;
    use super::super::tests::{make_event_from_json, no_shutdown, setup_joined_room};
    use super::super::{Membership, SyncState};
    use super::{
        CombinedCfg, build_room, diff_required_state, effective_range, required_state_matches,
    };
    use crate::test_support::fresh_store;

    #[tokio::test]
    async fn build_room_shapes_a_rescinded_invite_as_a_leave() {
        // The stub is a leave (the inviter rescinded): it is emitted as the
        // leave it is now, whatever it was ranked under.
        let (store, _tmp) = fresh_store().await;
        let user = user_id!("@alice:example.org");
        let room = room_id!("!remote:other.example.org");
        let leave = make_event_from_json(
            room,
            "m.room.member",
            Some(user.as_str()),
            user_id!("@bob:other.example.org"),
            90,
            serde_json::json!({
                "room_id": room.as_str(),
                "type": "m.room.member",
                "state_key": user.as_str(),
                "sender": "@bob:other.example.org",
                "origin_server_ts": 90,
                "content": {"membership": "leave"},
                "hashes": {"sha256": "abcDEF0123456789"},
                "prev_events": [],
                "prev_state_events": [],
            }),
        );
        store
            .put_oob_membership(room, user, &leave, neutrino_event::ROOM_VERSION_ID, None)
            .await
            .unwrap();
        let member = store.resolved_member_event(room, user).await.unwrap();
        assert_eq!(
            member.as_ref().map(|r| r.membership),
            Some(Membership::Leave)
        );
        let state = SyncState::new(store, no_shutdown());
        let cfg = CombinedCfg {
            timeline_limit: 5,
            required_state: Vec::new(),
            bump_stamp: 0,
        };

        let (room_out, _, _) = build_room(
            &state,
            user,
            &room.to_owned(),
            member,
            &cfg,
            true,
            false,
            true,
            &[],
            None,
        )
        .await
        .unwrap()
        .expect("the leave is emitted");
        assert!(room_out.invite_state.is_none());
        assert_eq!(room_out.timeline.len(), 1);
    }

    #[tokio::test]
    async fn build_room_ends_a_departed_users_timeline_at_the_departure() {
        // Nothing sent after a kick reaches the kicked user, on the room's
        // first emission or in a later delta.
        let (store, _tmp) = fresh_store().await;
        let user = user_id!("@alice:example.org");
        let bob = user_id!("@bob:example.org");
        let room = room_id!("!hosted:example.org");
        setup_joined_room(&store, room, user).await;
        let message = |ts: u64, body: &str| {
            make_event_from_json(
                room,
                "m.room.message",
                None,
                bob,
                ts,
                serde_json::json!({
                    "room_id": room.as_str(),
                    "type": "m.room.message",
                    "sender": bob.as_str(),
                    "origin_server_ts": ts,
                    "content": {"msgtype": "m.text", "body": body},
                }),
            )
        };
        let before = message(10, "before");
        let kick = make_event_from_json(
            room,
            "m.room.member",
            Some(user.as_str()),
            bob,
            20,
            serde_json::json!({
                "room_id": room.as_str(),
                "type": "m.room.member",
                "state_key": user.as_str(),
                "sender": bob.as_str(),
                "origin_server_ts": 20,
                "content": {"membership": "leave"},
            }),
        );
        let after = message(30, "after");
        for event in [&before, &kick, &after] {
            store.persist_event(event, &[]).await.unwrap();
        }
        let state = SyncState::new(store.clone(), no_shutdown());
        let cfg = CombinedCfg {
            timeline_limit: 5,
            required_state: Vec::new(),
            bump_stamp: 0,
        };
        let timeline_ids = |room_out: &super::response::Room| -> Vec<String> {
            room_out
                .timeline
                .iter()
                .filter_map(|e| e.get_field::<String>("event_id").ok().flatten())
                .collect()
        };

        let member = store.resolved_member_event(room, user).await.unwrap();
        let (initial, _, _) = build_room(
            &state,
            user,
            &room.to_owned(),
            member,
            &cfg,
            true,
            false,
            true,
            &[],
            None,
        )
        .await
        .unwrap()
        .expect("the left room is emitted");
        let ids = timeline_ids(&initial);
        assert!(ids.contains(&before.event_id.to_string()), "{ids:?}");
        assert_eq!(ids.last(), Some(&kick.event_id.to_string()));

        let member = store.resolved_member_event(room, user).await.unwrap();
        let delta = build_room(
            &state,
            user,
            &room.to_owned(),
            member,
            &cfg,
            false,
            false,
            false,
            std::slice::from_ref(&after),
            Some(&RoomSent::default()),
        )
        .await
        .unwrap();
        assert!(delta.is_none_or(|(room_out, _, _)| timeline_ids(&room_out).is_empty()));
    }

    #[tokio::test]
    async fn build_room_emits_the_drained_delta_after_a_mid_build_kick() {
        // A message is drained for a room the connection already knows, then
        // a kick lands before the room is built. The room is still emitted
        // with the message: skipping it would lose the message, because the
        // cursor has already moved past it.
        let (store, _tmp) = fresh_store().await;
        let user = user_id!("@alice:example.org");
        let bob = user_id!("@bob:example.org");
        let room = room_id!("!hosted:example.org");
        setup_joined_room(&store, room, user).await;
        let message = make_event_from_json(
            room,
            "m.room.message",
            None,
            bob,
            10,
            serde_json::json!({
                "room_id": room.as_str(),
                "type": "m.room.message",
                "sender": bob.as_str(),
                "origin_server_ts": 10,
                "content": {"msgtype": "m.text", "body": "hi"},
            }),
        );
        store.persist_event(&message, &[]).await.unwrap();
        let kick = make_event_from_json(
            room,
            "m.room.member",
            Some(user.as_str()),
            bob,
            20,
            serde_json::json!({
                "room_id": room.as_str(),
                "type": "m.room.member",
                "state_key": user.as_str(),
                "sender": bob.as_str(),
                "origin_server_ts": 20,
                "content": {"membership": "leave"},
            }),
        );
        store.persist_event(&kick, &[]).await.unwrap();
        let member = store.resolved_member_event(room, user).await.unwrap();
        assert_eq!(
            member.as_ref().map(|r| r.membership),
            Some(Membership::Leave)
        );
        let state = SyncState::new(store, no_shutdown());
        let cfg = CombinedCfg {
            timeline_limit: 5,
            required_state: Vec::new(),
            bump_stamp: 0,
        };

        let (room_out, _, _) = build_room(
            &state,
            user,
            &room.to_owned(),
            member,
            &cfg,
            false,
            false,
            false,
            std::slice::from_ref(&message),
            Some(&RoomSent::default()),
        )
        .await
        .unwrap()
        .expect("the drained delta is emitted");
        let ids: Vec<_> = room_out
            .timeline
            .iter()
            .filter_map(|e| e.get_field::<String>("event_id").ok().flatten())
            .collect();
        assert_eq!(ids, vec![message.event_id.to_string()]);
    }

    #[test]
    fn required_state_me_matches_only_callers_own_member() {
        let rules = vec![(StateEventType::RoomMember, "$ME".to_string())];
        let me = "@me:example.org";
        assert!(required_state_matches(
            &rules,
            me,
            "m.room.member",
            "@me:example.org"
        ));
        assert!(!required_state_matches(
            &rules,
            me,
            "m.room.member",
            "@other:example.org"
        ));
    }

    #[test]
    fn required_state_lazy_matches_every_member() {
        // `$LAZY` is treated as `*` for the state key: every member matches.
        let rules = vec![(StateEventType::RoomMember, "$LAZY".to_string())];
        let me = "@me:example.org";
        assert!(required_state_matches(
            &rules,
            me,
            "m.room.member",
            "@me:example.org"
        ));
        assert!(required_state_matches(
            &rules,
            me,
            "m.room.member",
            "@other:example.org"
        ));
        // Type still has to match: `$LAZY` doesn't leak past m.room.member.
        assert!(!required_state_matches(&rules, me, "m.room.name", ""));
    }

    #[test]
    fn effective_range_none_input_full_window() {
        assert_eq!(effective_range(None, 5), Some((0, 4)));
    }

    #[test]
    fn effective_range_zero_total_returns_none() {
        assert_eq!(effective_range(Some((0, 4)), 0), None);
        assert_eq!(effective_range(None, 0), None);
    }

    #[test]
    fn effective_range_clamps_upper_bound() {
        assert_eq!(effective_range(Some((0, 99)), 3), Some((0, 2)));
    }

    #[test]
    fn effective_range_drops_fully_out_of_range() {
        // start ≥ total → drop.
        assert_eq!(effective_range(Some((10, 20)), 5), None);
    }

    /// `diff_required_state` correctly identifies a state key that was sent
    /// before but no longer matches current state — regardless of whether
    /// `EMIT_STATE_STUBS` is on or off (the caller decides whether to
    /// surface it). Keeps coverage of the detection path even when the wire
    /// emission is gated off.
    #[test]
    fn diff_required_state_detects_deletion() {
        let room = room_id!("!r:example.org");
        let user = user_id!("@u:example.org");
        let content_value = serde_json::json!({"name": "X"});
        let name_ev = Event {
            event_id: event_id!("$name:example.org").to_owned(),
            room_id: room.to_owned(),
            event_type: "m.room.name".to_string(),
            state_key: Some(String::new()),
            sender: user.to_owned(),
            origin_server_ts: 100,
            content: serde_json::value::to_raw_value(&content_value).unwrap(),
            prev_events: Vec::new(),
            prev_state_events: Vec::new(),
            auth_events: Vec::new(),
            rejected: false,
            soft_failed: false,
            transaction_id: None,
            raw: serde_json::value::to_raw_value(&serde_json::json!({
                "type": "m.room.name",
                "state_key": "",
                "content": content_value,
            }))
            .unwrap(),
        };

        // Pretend the previous sync sent this name event.
        let mut sent = RoomSent::default();
        sent.required_state_keys.insert(
            ("m.room.name".to_string(), String::new()),
            event_id!("$name:example.org").to_owned(),
        );

        // First call: name is still current → no change, no deletion.
        let current_state: HashMap<(String, String), Event> = {
            let mut m = HashMap::new();
            m.insert(("m.room.name".to_string(), String::new()), name_ev.clone());
            m
        };
        let rules = vec![(StateEventType::RoomName, String::new())];
        let (changed, deleted) =
            diff_required_state(&current_state, &rules, "@test:example.org", Some(&sent));
        assert!(changed.is_empty());
        assert!(deleted.is_empty());

        // Second call: current state no longer has the name → deletion
        // surfaced regardless of EMIT_STATE_STUBS.
        let empty_state: HashMap<(String, String), Event> = HashMap::new();
        let (changed, deleted) =
            diff_required_state(&empty_state, &rules, "@test:example.org", Some(&sent));
        assert!(changed.is_empty());
        assert_eq!(deleted, vec![("m.room.name".to_string(), String::new())]);
    }

    #[test]
    fn effective_range_drops_inverted_range() {
        // a > b describes an empty interval; the slicing iterator would
        // silently zero-out. Drop explicitly so the malformed case is visible.
        assert_eq!(effective_range(Some((5, 2)), 10), None);
        // a == b is a valid single-element range, not inverted.
        assert_eq!(effective_range(Some((3, 3)), 10), Some((3, 3)));
    }
}
