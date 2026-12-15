use std::collections::HashSet;

use neutrino_store::{DagStore, Event, EventStore, RoomStore};
use ruma::{EventId, OwnedEventId, event_id, room_id};

use crate::tests::{
    ALICE_ROOM_ID, ALICE_USER_ID, create_event, message_with_prev, store, store_with_room,
};

/// Message event with an explicit `origin_server_ts` and `prev_events`.
/// The walk orders by `origin_server_ts` (the depth proxy), so DAG tests
/// that pin a *sequence* assign ascending timestamps along causal order
/// to make the expected newest-first order unambiguous. `ts` also
/// disambiguates otherwise-identical message bodies into distinct ids.
fn chain_msg(
    room_id: &ruma::RoomId,
    sender: &ruma::UserId,
    body: &str,
    ts: u64,
    prev_events: &[&EventId],
) -> Event {
    crate::tests::make_event(
        room_id,
        sender,
        "m.room.message",
        None,
        serde_json::json!({"body": body, "msgtype": "m.text"}),
        ts,
        prev_events,
        &[],
    )
}

// D1: empty `from` → empty result.
#[tokio::test]
async fn events_before_empty_from_returns_empty() {
    let s = store_with_room().await;
    let got = s.events_before(*ALICE_ROOM_ID, &[], 10).await.unwrap();
    assert!(got.is_empty());
}

// D2: chain a → b → c with ascending timestamps; walk from [c] returns
// newest-first [c, b, a]. The chain's `origin_server_ts` increases with
// causal order (the normal case for a single-server timeline), so the
// ts-priority-queue walk yields the same order a topological walk would.
#[tokio::test]
async fn events_before_walks_prev_events_chain() {
    let s = store_with_room().await;
    let ev_a = chain_msg(*ALICE_ROOM_ID, *ALICE_USER_ID, "a", 1, &[]);
    let id_a = ev_a.event_id.clone();
    s.persist_event(&ev_a, &[]).await.unwrap();
    let ev_b = chain_msg(*ALICE_ROOM_ID, *ALICE_USER_ID, "b", 2, &[&id_a]);
    let id_b = ev_b.event_id.clone();
    s.persist_event(&ev_b, &[]).await.unwrap();
    let ev_c = chain_msg(*ALICE_ROOM_ID, *ALICE_USER_ID, "c", 3, &[&id_b]);
    let id_c = ev_c.event_id.clone();
    s.persist_event(&ev_c, &[]).await.unwrap();

    let got = s.events_before(*ALICE_ROOM_ID, &[&id_c], 10).await.unwrap();
    let ids: Vec<&str> = got.iter().map(|p| p.event_id.as_str()).collect();
    assert_eq!(ids, [id_c.as_str(), id_b.as_str(), id_a.as_str()]);
}

// D3: chain of 5, limit=3 → first 3 returned.
#[tokio::test]
async fn events_before_respects_limit() {
    let s = store_with_room().await;
    // Build a chain of 5 events; each one's prev points at the prior id.
    let mut ids: Vec<OwnedEventId> = Vec::with_capacity(5);
    for i in 0..5 {
        let prevs: Vec<&EventId> = if i == 0 {
            Vec::new()
        } else {
            vec![ids[i - 1].as_ref()]
        };
        // Distinct ts disambiguates otherwise-identical bodies.
        let ev = crate::tests::make_event(
            *ALICE_ROOM_ID,
            *ALICE_USER_ID,
            "m.room.message",
            None,
            serde_json::json!({"body": "x", "msgtype": "m.text"}),
            i as u64,
            &prevs,
            &[],
        );
        ids.push(ev.event_id.clone());
        s.persist_event(&ev, &[]).await.unwrap();
    }

    let got = s
        .events_before(*ALICE_ROOM_ID, &[ids[4].as_ref()], 3)
        .await
        .unwrap();
    assert_eq!(got.len(), 3);
    let result_ids: Vec<&str> = got.iter().map(|p| p.event_id.as_str()).collect();
    assert_eq!(
        result_ids,
        [ids[4].as_str(), ids[3].as_str(), ids[2].as_str()]
    );
}

// D4: event with two `prev_events` → the walk visits both parents,
// newest (highest origin_server_ts) first. a(ts=1), b(ts=2), c(ts=3)
// with c declaring prev=[a, b]: c is the seed, then b (newer) before a.
#[tokio::test]
async fn events_before_handles_branching() {
    let s = store_with_room().await;
    let ev_a = chain_msg(*ALICE_ROOM_ID, *ALICE_USER_ID, "a", 1, &[]);
    let id_a = ev_a.event_id.clone();
    s.persist_event(&ev_a, &[]).await.unwrap();
    let ev_b = chain_msg(*ALICE_ROOM_ID, *ALICE_USER_ID, "b", 2, &[]);
    let id_b = ev_b.event_id.clone();
    s.persist_event(&ev_b, &[]).await.unwrap();
    let ev_c = chain_msg(*ALICE_ROOM_ID, *ALICE_USER_ID, "c", 3, &[&id_a, &id_b]);
    let id_c = ev_c.event_id.clone();
    s.persist_event(&ev_c, &[]).await.unwrap();

    let got = s.events_before(*ALICE_ROOM_ID, &[&id_c], 10).await.unwrap();
    let ids: Vec<&str> = got.iter().map(|p| p.event_id.as_str()).collect();
    // c (seed) first, then its parents newest-first: b (ts 2) before a
    // (ts 1).
    assert_eq!(ids, [id_c.as_str(), id_b.as_str(), id_a.as_str()]);
}

// D5: event's prev_events references an ID not in the local store →
// walker hits the federation-backfill boundary, doesn't error.
#[tokio::test]
async fn events_before_skips_missing_parents() {
    let s = store_with_room().await;
    let ev_a = message_with_prev(
        *ALICE_ROOM_ID,
        *ALICE_USER_ID,
        "a",
        &[event_id!("$ghost:e")],
    );
    let id_a = ev_a.event_id.clone();
    s.persist_event(&ev_a, &[]).await.unwrap();

    let got = s.events_before(*ALICE_ROOM_ID, &[&id_a], 10).await.unwrap();
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].event_id.as_str(), id_a.as_str());
}

// D6: storage-corruption defence — event with self-loop in `prev_events`
// doesn't trap the walker in an infinite loop. See module docstring on
// why federation-supplied cycles aren't constructable in practice.
#[tokio::test]
async fn events_before_cycle_handling() {
    let s = store_with_room().await;
    // Forward self-loop is unbuildable under hash-derived ids (the id is
    // a fixed point of `reference_hash`, which can't exist). Inject an
    // a→b→a cycle via raw SQL on `event_edges` to exercise the walker's
    // visited-set defence.
    let ev_probe = message_with_prev(*ALICE_ROOM_ID, *ALICE_USER_ID, "a", &[]);
    let probe_id = ev_probe.event_id.clone();
    s.persist_event(&ev_probe, &[]).await.unwrap();
    // b declares a as prev.
    let ev_b = message_with_prev(*ALICE_ROOM_ID, *ALICE_USER_ID, "b", &[&probe_id]);
    let id_b = ev_b.event_id.clone();
    s.persist_event(&ev_b, &[]).await.unwrap();
    // Inject a cycle directly via the edges table: a's prev now points
    // back to b. `write_into_tx`'s edge insertion already wrote
    // (b -> a); we manually add (a -> b) to close the cycle, exercising
    // the walker's `visited` defence.
    let probe_id_str = probe_id.as_str().to_owned();
    let id_b_str = id_b.as_str().to_owned();
    s.run_write(move |conn| -> Result<(), crate::error::Error> {
        let tx = conn.transaction()?;
        tx.execute(
            "INSERT INTO event_edges (child_event_id, edge_type, parent_event_id) \
             VALUES (?, ?, ?)",
            deadpool_sqlite::rusqlite::params![probe_id_str, "prev", id_b_str],
        )?;
        tx.commit()?;
        Ok(())
    })
    .await
    .unwrap();

    let got = s
        .events_before(*ALICE_ROOM_ID, &[&probe_id], 10)
        .await
        .unwrap();
    // Both a and b are reachable; walker terminates rather than looping.
    assert_eq!(got.len(), 2);
    let ids: std::collections::HashSet<&str> = got.iter().map(|p| p.event_id.as_str()).collect();
    assert!(ids.contains(probe_id.as_str()));
    assert!(ids.contains(id_b.as_str()));
}

// D7: missing_events walks the ancestors of `latest` and excludes
// IDs listed in `earliest`. Synapse-style semantics:
//   - `latest_events` themselves are NEVER in the response (the
//     requester already has them — they're the boundary).
//   - `earliest_events` are likewise never in the response.
// For chain a ← b ← c with latest=[c], earliest=[a], the only
// event "between" them is b.
#[tokio::test]
async fn missing_events_excludes_earliest() {
    let s = store_with_room().await;
    let ev_a = message_with_prev(*ALICE_ROOM_ID, *ALICE_USER_ID, "a", &[]);
    let id_a = ev_a.event_id.clone();
    s.persist_event(&ev_a, &[]).await.unwrap();
    let ev_b = message_with_prev(*ALICE_ROOM_ID, *ALICE_USER_ID, "b", &[&id_a]);
    let id_b = ev_b.event_id.clone();
    s.persist_event(&ev_b, &[]).await.unwrap();
    let ev_c = message_with_prev(*ALICE_ROOM_ID, *ALICE_USER_ID, "c", &[&id_b]);
    let id_c = ev_c.event_id.clone();
    s.persist_event(&ev_c, &[]).await.unwrap();

    let got = s
        .missing_events(*ALICE_ROOM_ID, &[&id_c], &[&id_a], 10, false)
        .await
        .unwrap();
    let ids: Vec<&str> = got.iter().map(|p| p.event_id.as_str()).collect();
    // c is the latest (boundary, never returned); a is earliest
    // (boundary, never returned). Only b is "between" them.
    assert_eq!(ids, [id_b.as_str()]);
}

// D8: empty `latest` → empty result.
#[tokio::test]
async fn missing_events_empty_latest_returns_empty() {
    let s = store_with_room().await;
    let got = s
        .missing_events(*ALICE_ROOM_ID, &[], &[], 10, false)
        .await
        .unwrap();
    assert!(got.is_empty());
}

// D9: events_before / missing_events are scoped to the requested
// room. Passing an event ID that exists in a *different* room
// (or following a corrupt cross-room edge) must not leak PDUs from
// outside `room_id` — caller's mistake or DB corruption should
// terminate the walk, not surface unrelated history.
#[tokio::test]
async fn dag_queries_scoped_to_room_id() {
    let s = store_with_room().await; // room A = *ALICE_ROOM_ID
    let other_room = room_id!("!r2:example.com");
    s.create_room(&create_event(other_room, *ALICE_USER_ID), &[])
        .await
        .unwrap();
    let ev_other = message_with_prev(other_room, *ALICE_USER_ID, "x", &[]);
    let id_other = ev_other.event_id.clone();
    s.persist_event(&ev_other, &[]).await.unwrap();

    // Seed exists, but in the *other* room. Both methods return
    // empty here, for slightly different reasons:
    //   - `events_before` calls `validate_events_exist`, which
    //     only checks global existence; that passes. The walk
    //     then seeds with the cross-room id, `hydrate_pdu`
    //     room-scopes it to None, and the walk returns empty.
    //   - `missing_events` does not validate event IDs
    //     (Synapse-style), so the seed is fed straight to
    //     `fetch_edges` — which returns no parents because the
    //     cross-room event has no `prev_events` here — and the
    //     walk frontier starts empty. Even if it did have parents,
    //     `hydrate_pdu` would room-scope them out.
    //
    // Either way the load-bearing property is room-scoping
    // (`hydrate_pdu`, not validation), so D19 / D10 cover the
    // walked-edge cross-room case in more depth.
    let got = s
        .events_before(*ALICE_ROOM_ID, &[&id_other], 10)
        .await
        .unwrap();
    assert!(got.is_empty(), "events_before leaked cross-room PDU");

    let got = s
        .missing_events(*ALICE_ROOM_ID, &[&id_other], &[], 10, false)
        .await
        .unwrap();
    assert!(got.is_empty(), "missing_events leaked cross-room PDU");
}

// D10: the walk in R1 follows a `prev_events` edge whose parent_event_id
// resolves to a real event in R2. D9 covered "seed is in the wrong
// room"; this covers the harder shape — the seed is legitimately in
// R1, but its declared parent points across the room boundary.
// `hydrate_pdu` rejects the cross-room hit, so the walker terminates
// at $a rather than chasing the edge into R2.
#[tokio::test]
async fn events_before_does_not_cross_room_boundary_via_edges() {
    let s = store_with_room().await; // room A = *ALICE_ROOM_ID
    let other_room = room_id!("!r2:example.com");
    s.create_room(&create_event(other_room, *ALICE_USER_ID), &[])
        .await
        .unwrap();
    // $b is a real persisted event in R2 — so the edge actually
    // resolves; the cross-room filter is the only thing stopping it.
    let ev_b = message_with_prev(other_room, *ALICE_USER_ID, "b", &[]);
    let id_b = ev_b.event_id.clone();
    s.persist_event(&ev_b, &[]).await.unwrap();
    // $a is in R1 with prev_events=[$b:e]. `write_into_tx` only
    // records the edge string — it doesn't validate that the parent
    // is in the same room.
    let ev_a = message_with_prev(*ALICE_ROOM_ID, *ALICE_USER_ID, "a", &[&id_b]);
    let id_a = ev_a.event_id.clone();
    s.persist_event(&ev_a, &[]).await.unwrap();

    let got = s.events_before(*ALICE_ROOM_ID, &[&id_a], 10).await.unwrap();
    let ids: Vec<&str> = got.iter().map(|p| p.event_id.as_str()).collect();
    assert_eq!(
        ids,
        [id_a.as_str()],
        "walker leaked cross-room PDU via edge"
    );

    // Same shape via missing_events. Under Synapse-style semantics,
    // a is the latest (boundary, excluded). The walker expands to
    // a's parent, which is the cross-room `b`; `hydrate_pdu`
    // rejects b for being in another room. Result: empty. The
    // cross-room boundary is the load-bearing property here —
    // the test name still applies.
    let got = s
        .missing_events(*ALICE_ROOM_ID, &[&id_a], &[], 10, false)
        .await
        .unwrap();
    assert!(
        got.is_empty(),
        "missing_events leaked cross-room PDU via edge: {got:?}"
    );
}

// D11: limit=0 returns empty without doing any work. Pins the
// boundary so a refactor that flips the `>=` comparison can't
// silently start returning one row.
#[tokio::test]
async fn events_before_limit_zero_returns_empty() {
    let s = store_with_room().await;
    let ev_a = message_with_prev(*ALICE_ROOM_ID, *ALICE_USER_ID, "a", &[]);
    let id_a = ev_a.event_id.clone();
    s.persist_event(&ev_a, &[]).await.unwrap();
    let got = s.events_before(*ALICE_ROOM_ID, &[&id_a], 0).await.unwrap();
    assert!(got.is_empty());
}

// D12: multiple disjoint seeds. The priority queue merges the two
// chains into one global newest-first stream — it does NOT interleave
// by seed. Two parallel single-parent chains a(1) ← c(3) and
// b(2) ← d(4); seeds [c, d] come back ordered purely by ts: d, c, b, a.
#[tokio::test]
async fn events_before_handles_multiple_seeds() {
    let s = store_with_room().await;
    let ev_a = chain_msg(*ALICE_ROOM_ID, *ALICE_USER_ID, "a", 1, &[]);
    let id_a = ev_a.event_id.clone();
    s.persist_event(&ev_a, &[]).await.unwrap();
    let ev_b = chain_msg(*ALICE_ROOM_ID, *ALICE_USER_ID, "b", 2, &[]);
    let id_b = ev_b.event_id.clone();
    s.persist_event(&ev_b, &[]).await.unwrap();
    let ev_c = chain_msg(*ALICE_ROOM_ID, *ALICE_USER_ID, "c", 3, &[&id_a]);
    let id_c = ev_c.event_id.clone();
    s.persist_event(&ev_c, &[]).await.unwrap();
    let ev_d = chain_msg(*ALICE_ROOM_ID, *ALICE_USER_ID, "d", 4, &[&id_b]);
    let id_d = ev_d.event_id.clone();
    s.persist_event(&ev_d, &[]).await.unwrap();

    let got = s
        .events_before(*ALICE_ROOM_ID, &[&id_c, &id_d], 10)
        .await
        .unwrap();
    let ids: Vec<&str> = got.iter().map(|p| p.event_id.as_str()).collect();
    // Global newest-first across both seeds: d(4), c(3), b(2), a(1).
    assert_eq!(
        ids,
        [id_d.as_str(), id_c.as_str(), id_b.as_str(), id_a.as_str()]
    );
}

// D12b: multi-seed walk with a `limit` returns the *globally* newest
// events, not one level per seed. This is the property the priority
// queue buys over a FIFO BFS: with seeds [c(3), d(4)] across two
// forks and limit=2, the result is [d, c] (the two newest by ts) — a
// FIFO would have returned [c, d] (seed order) or [d, c] but then, at
// limit=3, leaked an older event before a newer one on the other fork.
#[tokio::test]
async fn events_before_multi_seed_limit_returns_globally_newest() {
    let s = store_with_room().await;
    let ev_a = chain_msg(*ALICE_ROOM_ID, *ALICE_USER_ID, "a", 1, &[]);
    let id_a = ev_a.event_id.clone();
    s.persist_event(&ev_a, &[]).await.unwrap();
    let ev_b = chain_msg(*ALICE_ROOM_ID, *ALICE_USER_ID, "b", 2, &[]);
    let id_b = ev_b.event_id.clone();
    s.persist_event(&ev_b, &[]).await.unwrap();
    let ev_c = chain_msg(*ALICE_ROOM_ID, *ALICE_USER_ID, "c", 3, &[&id_a]);
    let id_c = ev_c.event_id.clone();
    s.persist_event(&ev_c, &[]).await.unwrap();
    let ev_d = chain_msg(*ALICE_ROOM_ID, *ALICE_USER_ID, "d", 4, &[&id_b]);
    let id_d = ev_d.event_id.clone();
    s.persist_event(&ev_d, &[]).await.unwrap();

    let got = s
        .events_before(*ALICE_ROOM_ID, &[&id_c, &id_d], 2)
        .await
        .unwrap();
    let ids: Vec<&str> = got.iter().map(|p| p.event_id.as_str()).collect();
    assert_eq!(ids, [id_d.as_str(), id_c.as_str()], "two newest by ts");
}

// D13: diamond DAG — the `visited` set must dedup shared ancestors
// so they appear exactly once in the result. a ← b, a ← c, {b,c} ← d
// with ascending ts a(1), b(2), c(3), d(4); walking from [d] yields
// d, c, b, a (newest-first) — never a twice even though both b and c
// reach it.
#[tokio::test]
async fn events_before_dedups_shared_ancestors_in_diamond() {
    let s = store_with_room().await;
    let ev_a = chain_msg(*ALICE_ROOM_ID, *ALICE_USER_ID, "a", 1, &[]);
    let id_a = ev_a.event_id.clone();
    s.persist_event(&ev_a, &[]).await.unwrap();
    let ev_b = chain_msg(*ALICE_ROOM_ID, *ALICE_USER_ID, "b", 2, &[&id_a]);
    let id_b = ev_b.event_id.clone();
    s.persist_event(&ev_b, &[]).await.unwrap();
    let ev_c = chain_msg(*ALICE_ROOM_ID, *ALICE_USER_ID, "c", 3, &[&id_a]);
    let id_c = ev_c.event_id.clone();
    s.persist_event(&ev_c, &[]).await.unwrap();
    let ev_d = chain_msg(*ALICE_ROOM_ID, *ALICE_USER_ID, "d", 4, &[&id_b, &id_c]);
    let id_d = ev_d.event_id.clone();
    s.persist_event(&ev_d, &[]).await.unwrap();

    let got = s.events_before(*ALICE_ROOM_ID, &[&id_d], 10).await.unwrap();
    let ids: Vec<&str> = got.iter().map(|p| p.event_id.as_str()).collect();
    // Newest-first: d(4), c(3), b(2), a(1) — a surfaces exactly once.
    assert_eq!(
        ids,
        [id_d.as_str(), id_c.as_str(), id_b.as_str(), id_a.as_str()]
    );
    assert_eq!(ids.len(), 4, "shared ancestor surfaced more than once");
}

// D14: determinism applies at every level, not just one hop from the
// seed. D4 only verified ordering for the seed's direct parents. Build
// two layers with distinct, ascending timestamps and intentionally
// insert each `prev_events` array in reverse lex order — the priority
// queue orders by `(origin_server_ts, event_id)`, so the JSON-side
// insertion order must not affect the result.
#[tokio::test]
async fn events_before_determinism_holds_at_every_level() {
    let s = store_with_room().await;
    let ev_g1 = chain_msg(*ALICE_ROOM_ID, *ALICE_USER_ID, "g1", 1, &[]);
    let id_g1 = ev_g1.event_id.clone();
    s.persist_event(&ev_g1, &[]).await.unwrap();
    let ev_g2 = chain_msg(*ALICE_ROOM_ID, *ALICE_USER_ID, "g2", 2, &[]);
    let id_g2 = ev_g2.event_id.clone();
    s.persist_event(&ev_g2, &[]).await.unwrap();
    // Parents both reference grandparents in REVERSE lex order; the
    // heap orders by ts (g2 newer than g1) regardless of insertion.
    let mut gs_reversed = [id_g1.clone(), id_g2.clone()];
    gs_reversed.sort_by(|a, b| b.as_str().cmp(a.as_str())); // descending
    let gs_refs: Vec<&EventId> = gs_reversed.iter().map(|i| i.as_ref()).collect();
    let ev_p1 = chain_msg(*ALICE_ROOM_ID, *ALICE_USER_ID, "p1", 10, &gs_refs);
    let id_p1 = ev_p1.event_id.clone();
    s.persist_event(&ev_p1, &[]).await.unwrap();
    let ev_p2 = chain_msg(*ALICE_ROOM_ID, *ALICE_USER_ID, "p2", 11, &gs_refs);
    let id_p2 = ev_p2.event_id.clone();
    s.persist_event(&ev_p2, &[]).await.unwrap();
    // Child references parents in reverse lex order too.
    let mut ps_reversed = [id_p1.clone(), id_p2.clone()];
    ps_reversed.sort_by(|a, b| b.as_str().cmp(a.as_str()));
    let ps_refs: Vec<&EventId> = ps_reversed.iter().map(|i| i.as_ref()).collect();
    let ev_c = chain_msg(*ALICE_ROOM_ID, *ALICE_USER_ID, "c", 20, &ps_refs);
    let id_c = ev_c.event_id.clone();
    s.persist_event(&ev_c, &[]).await.unwrap();

    let got = s.events_before(*ALICE_ROOM_ID, &[&id_c], 10).await.unwrap();
    let ids: Vec<&str> = got.iter().map(|p| p.event_id.as_str()).collect();
    // Strict ts-descending at every level: c(20), then p2(11), p1(10),
    // then g2(2), g1(1) — independent of the reversed JSON insertion.
    assert_eq!(
        ids,
        [
            id_c.as_str(),
            id_p2.as_str(),
            id_p1.as_str(),
            id_g2.as_str(),
            id_g1.as_str(),
        ]
    );
}

// D15: `hydrate_pdu` populates `prev_state_events` on the returned
// `Event`. The walk itself only follows `prev` edges (MSC4242
// state DAG is walked separately), but downstream callers — state
// resolution, etc. — rely on `prev_state_events` being present on
// the PDUs `events_before` hands back. Build a message with both
// edge kinds and assert both fields land.
#[tokio::test]
async fn stored_pdu_exposes_prev_state_events() {
    let s = store_with_room().await;
    // Build a message whose JSON declares both prev_events and
    // prev_state_events pointing at the room's create event. The
    // create event is real, so the walk will hydrate it.
    let create_event_id: OwnedEventId = {
        // Recreate the create event to learn its computed id.
        let ce = create_event(*ALICE_ROOM_ID, *ALICE_USER_ID);
        ce.event_id
    };
    let msg = crate::tests::make_event(
        *ALICE_ROOM_ID,
        *ALICE_USER_ID,
        "m.room.message",
        None,
        serde_json::json!({"body": "msg", "msgtype": "m.text"}),
        0,
        &[create_event_id.as_ref()],
        &[create_event_id.as_ref()],
    );
    let msg_id = msg.event_id.clone();
    s.persist_event(&msg, &[]).await.unwrap();

    let got = s
        .events_before(*ALICE_ROOM_ID, &[&msg_id], 1)
        .await
        .unwrap();
    assert_eq!(got.len(), 1);
    let pdu = &got[0];
    let prev_ids: Vec<&str> = pdu.prev_events.iter().map(|e| e.as_str()).collect();
    let prev_state_ids: Vec<&str> = pdu.prev_state_events.iter().map(|e| e.as_str()).collect();
    assert_eq!(prev_ids, [create_event_id.as_str()]);
    assert_eq!(prev_state_ids, [create_event_id.as_str()]);
}

// D16: missing_events limit=0 parity with D11. `events_before` and
// `missing_events` share `walk_prev_events`, but the wiring through
// the trait surface is independent — pin the boundary on both
// surfaces so neither can regress in isolation.
#[tokio::test]
async fn missing_events_limit_zero_returns_empty() {
    let s = store_with_room().await;
    let ev_a = message_with_prev(*ALICE_ROOM_ID, *ALICE_USER_ID, "a", &[]);
    let id_a = ev_a.event_id.clone();
    s.persist_event(&ev_a, &[]).await.unwrap();
    let got = s
        .missing_events(*ALICE_ROOM_ID, &[&id_a], &[], 0, false)
        .await
        .unwrap();
    assert!(got.is_empty());
}

// D18: unknown room_id → InvalidInput on events_before.
#[tokio::test]
async fn events_before_unknown_room_returns_invalid_input() {
    let s = store().await; // no rooms set up
    let err = s
        .events_before(*ALICE_ROOM_ID, &[], 10)
        .await
        .expect_err("unknown room must reject");
    assert!(
        matches!(err, neutrino_store::StorageError::InvalidInput(_)),
        "expected InvalidInput, got {err:?}"
    );
}

// D19: seed ID that isn't in the events table → InvalidInput.
// Distinct from D5 (the federation-backfill case): in D5 the seed
// exists and only its `prev_events` are missing. Here the seed
// itself is bogus.
#[tokio::test]
async fn events_before_missing_seed_returns_invalid_input() {
    let s = store_with_room().await;
    let err = s
        .events_before(*ALICE_ROOM_ID, &[event_id!("$nope:e")], 10)
        .await
        .expect_err("missing seed must reject");
    assert!(
        matches!(err, neutrino_store::StorageError::InvalidInput(_)),
        "expected InvalidInput, got {err:?}"
    );
}

// D20: unknown room_id → InvalidInput on missing_events.
#[tokio::test]
async fn missing_events_unknown_room_returns_invalid_input() {
    let s = store().await;
    let err = s
        .missing_events(*ALICE_ROOM_ID, &[], &[], 10, false)
        .await
        .expect_err("unknown room must reject");
    assert!(
        matches!(err, neutrino_store::StorageError::InvalidInput(_)),
        "expected InvalidInput, got {err:?}"
    );
}

// D21: an unknown `latest_events` reference is treated as a starting
// point with no parents in the local store — the walk produces no
// events. This mirrors Synapse's `_get_missing_events`
// (storage/databases/main/event_federation.py), which performs no
// existence pre-check. A strict-reject contract would contradict
// the federation use case where peers legitimately hold events we
// haven't seen.
#[tokio::test]
async fn missing_events_unknown_latest_returns_empty() {
    let s = store_with_room().await;
    let got = s
        .missing_events(*ALICE_ROOM_ID, &[event_id!("$nope:e")], &[], 10, false)
        .await
        .expect("unknown latest must not error");
    assert!(got.is_empty(), "expected empty result, got {got:?}");
}

// D23: validator chunks the IN-clause. With VALIDATE_EVENTS_EXIST_CHUNK=4
// under cfg(test), six inputs cross at least two chunks; all six
// resolve, so validation passes and the walk runs normally. Catches
// a regression where the chunk loop only writes results from the
// last window into the `found` set (or only checks the first).
#[tokio::test]
async fn events_before_validates_inputs_in_chunks() {
    let s = store_with_room().await;
    let count = 6usize;
    let mut owned_ids: Vec<OwnedEventId> = Vec::with_capacity(count);
    for i in 0..count {
        // Distinct ts so each event has a distinct computed id.
        let ev = crate::tests::message_with_ts(*ALICE_ROOM_ID, *ALICE_USER_ID, "x", i as u64);
        owned_ids.push(ev.event_id.clone());
        s.persist_event(&ev, &[]).await.unwrap();
    }
    let id_refs: Vec<&EventId> = owned_ids.iter().map(|id| id.as_ref()).collect();
    let got = s
        .events_before(*ALICE_ROOM_ID, &id_refs, 100)
        .await
        .unwrap();
    // Each seed has no prev_events, so the result is just the seeds
    // themselves — order doesn't matter, just cardinality.
    assert_eq!(got.len(), count);
}

// D24: a missing ID anywhere across multiple chunks still produces
// InvalidInput. With CHUNK=4 and 6 inputs, the missing ID lands in
// some chunk depending on HashSet iteration order — the validator
// must aggregate `found` across chunks and only report a miss when
// *no* chunk surfaced the ID.
#[tokio::test]
async fn events_before_chunked_validation_rejects_missing() {
    let s = store_with_room().await;
    let count = 5usize;
    let mut owned_ids: Vec<OwnedEventId> = Vec::with_capacity(count);
    for i in 0..count {
        let ev = crate::tests::message_with_ts(*ALICE_ROOM_ID, *ALICE_USER_ID, "x", i as u64);
        owned_ids.push(ev.event_id.clone());
        s.persist_event(&ev, &[]).await.unwrap();
    }
    let fake = OwnedEventId::try_from("$nope:e".to_owned()).unwrap();
    let mut all_ids: Vec<&EventId> = owned_ids.iter().map(|id| id.as_ref()).collect();
    all_ids.push(fake.as_ref());

    let err = s
        .events_before(*ALICE_ROOM_ID, &all_ids, 100)
        .await
        .expect_err("missing seed must reject across chunks");
    assert!(
        matches!(err, neutrino_store::StorageError::InvalidInput(_)),
        "expected InvalidInput, got {err:?}"
    );
}

// D22: an unknown `earliest_events` reference is a no-op — no
// walked event will ever match it, so the walk proceeds as if
// `earliest` were empty. Same rationale as D21.
//
// Under Synapse-style semantics, `latest_events` are also
// excluded from results, so a single-event seed `[a]` with no
// ancestors produces an empty walk: a is excluded, and a has no
// parents to expand into. The point of this test is that the
// call *doesn't error* on the bogus earliest — empty is the
// right success outcome.
#[tokio::test]
async fn missing_events_unknown_earliest_ignored() {
    let s = store_with_room().await;
    let ev_a = message_with_prev(*ALICE_ROOM_ID, *ALICE_USER_ID, "a", &[]);
    let id_a = ev_a.event_id.clone();
    s.persist_event(&ev_a, &[]).await.unwrap();
    let got = s
        .missing_events(*ALICE_ROOM_ID, &[&id_a], &[event_id!("$nope:e")], 10, false)
        .await
        .expect("unknown earliest must not error");
    assert!(got.is_empty(), "no ancestors to walk into; expected empty");
}

// D23a: a single node with 50 prev_events. Catches a regression
// where the walk frontier is bounded or `fetch_edges` truncates the
// parent set. Under Synapse-style semantics, head is excluded
// (latest = boundary), so the result is just the 50 leaves.
#[tokio::test]
async fn missing_events_wide_fanout() {
    let s = store_with_room().await;

    let mut leaf_ids: Vec<OwnedEventId> = Vec::with_capacity(50);
    for i in 0..50u64 {
        let ev = crate::tests::message_with_ts(*ALICE_ROOM_ID, *ALICE_USER_ID, "leaf", i);
        leaf_ids.push(ev.event_id.clone());
        s.persist_event(&ev, &[]).await.unwrap();
    }

    let leaf_refs: Vec<&EventId> = leaf_ids.iter().map(|id| id.as_ref()).collect();
    let head = message_with_prev(*ALICE_ROOM_ID, *ALICE_USER_ID, "head", &leaf_refs);
    let head_id = head.event_id.clone();
    s.persist_event(&head, &[]).await.unwrap();

    let got = s
        .missing_events(*ALICE_ROOM_ID, &[&head_id], &[], 100, false)
        .await
        .unwrap();

    assert_eq!(got.len(), 50, "50 leaves reachable; head itself excluded");
    let returned: HashSet<&str> = got.iter().map(|e| e.event_id.as_str()).collect();
    assert!(
        !returned.contains(head_id.as_str()),
        "head is latest/boundary, must not appear"
    );
}

// D23c: DAG shape ported from Synapse's
// `_setup_room_for_backfill_tests` (tests/storage/test_event_federation.py).
// Synapse uses this shape to test `get_backfill_points_in_room` —
// a different primitive — so the assertions here are fresh, not
// direct ports. The DAG: a main spine `1 → 2 → 3 → 4 → 5` with
// two fan-out branches: events b1/b2/b3 between 2 and 3 merging
// via event A, and events b4/b5/b6 between 3 and 4 merging via
// event B. We persist the full 13-event DAG locally (Synapse's
// test deliberately omits some to model backward extremities,
// which is irrelevant to `missing_events`).
//
// Asserts:
//  - walk from 5 with no earliest, generous limit → all 12
//    ancestors of 5 (the `latest` event itself is excluded)
//  - walk from 5 with earliest=[3], generous limit → exactly 5
//    events (4, B, b4, b5, b6) — `latest` (5) and `earliest`
//    (3) are excluded, and 3's transitive ancestors are
//    unreachable past the earliest boundary; b4/b5/b6 enqueue
//    but their sole prev (3) is in `excluded` so the chain stops.
#[tokio::test]
async fn missing_events_synapse_backfill_dag_shape() {
    use crate::tests::make_event;
    use serde_json::json;

    let s = store_with_room().await;

    // Build leaf-first so each event's prev_events resolve to real
    // ids. ts is the topological index; not load-bearing for our
    // walker (event_edges sort is by parent_event_id) but assigns
    // each event a distinct content hash so event_ids differ.
    let mk = |body: &str, prev: &[&EventId], ts: u64| -> Event {
        make_event(
            *ALICE_ROOM_ID,
            *ALICE_USER_ID,
            "m.room.message",
            None,
            json!({"body": body, "msgtype": "m.text"}),
            ts,
            prev,
            &[],
        )
    };

    let e1 = mk("1", &[], 1);
    let id1 = e1.event_id.clone();
    s.persist_event(&e1, &[]).await.unwrap();

    let e2 = mk("2", &[&id1], 2);
    let id2 = e2.event_id.clone();
    s.persist_event(&e2, &[]).await.unwrap();

    let b1 = mk("b1", &[&id2], 3);
    let b2 = mk("b2", &[&id2], 4);
    let b3 = mk("b3", &[&id2], 5);
    let id_b1 = b1.event_id.clone();
    let id_b2 = b2.event_id.clone();
    let id_b3 = b3.event_id.clone();
    s.persist_event(&b1, &[]).await.unwrap();
    s.persist_event(&b2, &[]).await.unwrap();
    s.persist_event(&b3, &[]).await.unwrap();

    let a = mk("A", &[&id_b1, &id_b2, &id_b3], 6);
    let id_a = a.event_id.clone();
    s.persist_event(&a, &[]).await.unwrap();

    let e3 = mk("3", &[&id2, &id_a], 7);
    let id3 = e3.event_id.clone();
    s.persist_event(&e3, &[]).await.unwrap();

    let b4 = mk("b4", &[&id3], 8);
    let b5 = mk("b5", &[&id3], 9);
    let b6 = mk("b6", &[&id3], 10);
    let id_b4 = b4.event_id.clone();
    let id_b5 = b5.event_id.clone();
    let id_b6 = b6.event_id.clone();
    s.persist_event(&b4, &[]).await.unwrap();
    s.persist_event(&b5, &[]).await.unwrap();
    s.persist_event(&b6, &[]).await.unwrap();

    let b = mk("B", &[&id_b4, &id_b5, &id_b6], 11);
    let id_b = b.event_id.clone();
    s.persist_event(&b, &[]).await.unwrap();

    let e4 = mk("4", &[&id3, &id_b], 12);
    let id4 = e4.event_id.clone();
    s.persist_event(&e4, &[]).await.unwrap();

    let e5 = mk("5", &[&id4], 13);
    let id5 = e5.event_id.clone();
    s.persist_event(&e5, &[]).await.unwrap();

    // Walk from 5 with no earliest, generous limit. Synapse-style
    // semantics: 5 is the boundary (excluded); the walk expands
    // to its parents and beyond. All 12 events strictly behind
    // 5 are reachable: 1, 2, 3, A, b1, b2, b3, 4, B, b4, b5, b6.
    let got_all = s
        .missing_events(*ALICE_ROOM_ID, &[&id5], &[], 100, false)
        .await
        .unwrap();
    let all_ids: HashSet<OwnedEventId> = got_all.iter().map(|e| e.event_id.clone()).collect();
    assert_eq!(
        all_ids.len(),
        12,
        "expected 12 ancestors of spine head 5, got {all_ids:?}"
    );
    assert!(!all_ids.contains(&id5), "latest 5 must not be in result");
    // Spot-check the deepest events to confirm the walk reached
    // the bottom of both branches and the spine root.
    assert!(all_ids.contains(&id1));
    assert!(all_ids.contains(&id_b1));
    assert!(all_ids.contains(&id_b2));
    assert!(all_ids.contains(&id_b3));

    // Walk from 5 with earliest=[3]. Both 5 (latest boundary)
    // and 3 (earliest boundary) are excluded; the walk reaches 4
    // and B and B's children (b4/b5/b6), but stops when those
    // children's only prev (= 3) hits the boundary. Reachable
    // result: 4, B, b4, b5, b6. (Cardinality 5.)
    let got_bounded = s
        .missing_events(*ALICE_ROOM_ID, &[&id5], &[&id3], 100, false)
        .await
        .unwrap();
    let bounded_ids: HashSet<OwnedEventId> =
        got_bounded.iter().map(|e| e.event_id.clone()).collect();
    assert_eq!(
        bounded_ids.len(),
        5,
        "expected 5 events strictly between 3 and 5, got {bounded_ids:?}"
    );
    assert!(bounded_ids.contains(&id4));
    assert!(bounded_ids.contains(&id_b));
    assert!(bounded_ids.contains(&id_b4));
    assert!(bounded_ids.contains(&id_b5));
    assert!(bounded_ids.contains(&id_b6));
    assert!(!bounded_ids.contains(&id5), "latest must not be in result");
    assert!(
        !bounded_ids.contains(&id3),
        "earliest must not be in result"
    );
    assert!(!bounded_ids.contains(&id2));
    assert!(!bounded_ids.contains(&id1));
    assert!(!bounded_ids.contains(&id_a));
}

// D23b: limit=1 returns exactly one event. Under Synapse-style
// semantics, b is excluded (latest = boundary); the only walked
// event is its parent a. Boundary between D16 (limit=0 → empty)
// and the unbounded case.
#[tokio::test]
async fn missing_events_limit_one() {
    let s = store_with_room().await;
    let ev_a = message_with_prev(*ALICE_ROOM_ID, *ALICE_USER_ID, "a", &[]);
    let id_a = ev_a.event_id.clone();
    s.persist_event(&ev_a, &[]).await.unwrap();
    let ev_b = message_with_prev(*ALICE_ROOM_ID, *ALICE_USER_ID, "b", &[&id_a]);
    let id_b = ev_b.event_id.clone();
    s.persist_event(&ev_b, &[]).await.unwrap();

    let got = s
        .missing_events(*ALICE_ROOM_ID, &[&id_b], &[], 1, false)
        .await
        .unwrap();
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].event_id, id_a, "expect ancestor a, not latest b");
}

// D25: schema-level — the FK `event_edges.child_event_id REFERENCES
// events(event_id)` rejects orphan-child edges. `write_into_tx`
// always INSERTs the child event before any edges within the same
// transaction (so the FK is naturally satisfied on the canonical
// write path); this test exercises the schema directly to pin the
// constraint, against a future write path that tries to insert
// edges first.
#[tokio::test]
async fn event_edges_rejects_orphan_child() {
    use deadpool_sqlite::rusqlite::params;

    use crate::error::Error;

    let s = store_with_room().await;
    let err = s
        .run_write(|conn| -> Result<(), Error> {
            let tx = conn.transaction()?;
            tx.execute(
                "INSERT INTO event_edges (child_event_id, edge_type, parent_event_id) \
                 VALUES (?, ?, ?)",
                params!["$orphan_child:e", "prev", "$create:e"],
            )?;
            tx.commit()?;
            Ok(())
        })
        .await
        .expect_err("FK on child_event_id must reject orphan-child edge");
    assert!(
        matches!(err, neutrino_store::StorageError::InvalidInput(_)),
        "expected InvalidInput from FK violation, got {err:?}"
    );
}

// D17: multi-seed `latest` — two parallel chains c→a and d→b,
// with latest=[c, d]. Under Synapse-style semantics, c and d are
// boundary (never returned); the walk expands to their parents
// [a, b] and emits them. The implementation produces a
// deterministic order (caller's `latest` order + `fetch_edges`'s
// parent sort), but `DagStore::missing_events`'s trait doc
// doesn't pin the interleaving across seeds — so this test
// asserts cardinality + set membership rather than a sequence.
#[tokio::test]
async fn missing_events_handles_multiple_latest() {
    let s = store_with_room().await;
    let ev_a = crate::tests::message_with_ts(*ALICE_ROOM_ID, *ALICE_USER_ID, "x", 0);
    let id_a = ev_a.event_id.clone();
    s.persist_event(&ev_a, &[]).await.unwrap();
    let ev_b = crate::tests::message_with_ts(*ALICE_ROOM_ID, *ALICE_USER_ID, "x", 1);
    let id_b = ev_b.event_id.clone();
    s.persist_event(&ev_b, &[]).await.unwrap();
    let ev_c = crate::tests::make_event(
        *ALICE_ROOM_ID,
        *ALICE_USER_ID,
        "m.room.message",
        None,
        serde_json::json!({"body": "c", "msgtype": "m.text"}),
        0,
        &[&id_a],
        &[],
    );
    let id_c = ev_c.event_id.clone();
    s.persist_event(&ev_c, &[]).await.unwrap();
    let ev_d = crate::tests::make_event(
        *ALICE_ROOM_ID,
        *ALICE_USER_ID,
        "m.room.message",
        None,
        serde_json::json!({"body": "d", "msgtype": "m.text"}),
        0,
        &[&id_b],
        &[],
    );
    let id_d = ev_d.event_id.clone();
    s.persist_event(&ev_d, &[]).await.unwrap();

    let got = s
        .missing_events(*ALICE_ROOM_ID, &[&id_c, &id_d], &[], 10, false)
        .await
        .unwrap();
    let ids: HashSet<&str> = got.iter().map(|p| p.event_id.as_str()).collect();
    assert_eq!(ids.len(), 2, "exactly the two parents a, b");
    assert!(ids.contains(id_a.as_str()));
    assert!(ids.contains(id_b.as_str()));
    assert!(!ids.contains(id_c.as_str()), "latest c must not appear");
    assert!(!ids.contains(id_d.as_str()), "latest d must not appear");
}

// MSC4242 `state_dag`: the walk follows `prev_state_events` when `true`,
// `prev_events` when `false`. Build C with *divergent* parents on the two
// edge kinds (prev=A, prev_state=B) so each walk returns a different event.
#[tokio::test]
async fn missing_events_state_dag_walks_prev_state_edges() {
    use crate::tests::{make_event, store_with_room_and_create};
    let (s, create) = store_with_room_and_create().await;
    let create_id = create.event_id.clone();

    // Two sibling state events off create.
    let ev_a = make_event(
        *ALICE_ROOM_ID,
        *ALICE_USER_ID,
        "m.room.topic",
        Some(""),
        serde_json::json!({ "topic": "a" }),
        1,
        &[&create_id],
        &[&create_id],
    );
    let ev_b = make_event(
        *ALICE_ROOM_ID,
        *ALICE_USER_ID,
        "m.room.name",
        Some(""),
        serde_json::json!({ "name": "b" }),
        2,
        &[&create_id],
        &[&create_id],
    );
    let id_a = ev_a.event_id.clone();
    let id_b = ev_b.event_id.clone();
    s.persist_historical_event(&ev_a).await.unwrap();
    s.persist_historical_event(&ev_b).await.unwrap();

    // C: timeline parent A, state parent B.
    let ev_c = make_event(
        *ALICE_ROOM_ID,
        *ALICE_USER_ID,
        "m.room.message",
        None,
        serde_json::json!({ "body": "c", "msgtype": "m.text" }),
        3,
        &[&id_a],
        &[&id_b],
    );
    let id_c = ev_c.event_id.clone();
    s.persist_historical_event(&ev_c).await.unwrap();

    // Timeline walk → A (not B).
    let timeline = s
        .missing_events(*ALICE_ROOM_ID, &[&id_c], &[], 10, false)
        .await
        .unwrap();
    let t_ids: HashSet<&str> = timeline.iter().map(|p| p.event_id.as_str()).collect();
    assert!(t_ids.contains(id_a.as_str()), "timeline walk yields A");
    assert!(!t_ids.contains(id_b.as_str()), "timeline walk skips B");

    // State-DAG walk → B (not A).
    let state = s
        .missing_events(*ALICE_ROOM_ID, &[&id_c], &[], 10, true)
        .await
        .unwrap();
    let s_ids: HashSet<&str> = state.iter().map(|p| p.event_id.as_str()).collect();
    assert!(s_ids.contains(id_b.as_str()), "state walk yields B");
    assert!(!s_ids.contains(id_a.as_str()), "state walk skips A");
}

// BE1: a `prev` edge whose target we don't hold is a backward
// extremity (a backfill seed); a `prev` edge we *do* hold is not.
#[tokio::test]
async fn backward_extremities_returns_dangling_prev_only() {
    use crate::tests::{make_event, message};
    use serde_json::json;

    let s = store_with_room().await;
    // Persist child C with prev_events = [grounded, missing_parent]; the
    // missing parent is a backward extremity. A grounded prev (one we
    // hold) is NOT returned.
    let grounded = message(*ALICE_ROOM_ID, *ALICE_USER_ID, "grounded");
    s.persist_historical_event(&grounded).await.unwrap();
    let missing_parent = event_id!("$missing_parent:hs1");
    let child = make_event(
        *ALICE_ROOM_ID,
        *ALICE_USER_ID,
        "m.room.message",
        None,
        json!({"msgtype":"m.text","body":"c"}),
        0,
        &[grounded.event_id.as_ref(), missing_parent],
        &[],
    );
    s.persist_historical_event(&child).await.unwrap();

    let mut ex = s.backward_extremities(*ALICE_ROOM_ID).await.unwrap();
    ex.sort();
    assert_eq!(
        ex,
        vec![missing_parent.to_owned()],
        "only the unheld prev target is an extremity"
    );
}

// BE3: the successors of the backward extremities are the held events
// with an unheld prev, each once with all its unheld prevs. An event
// whose prevs are all held, an unheld `prev_state` parent and a
// successor in another room are not counted.
#[tokio::test]
async fn backward_extremity_successors_returns_events_with_dangling_prev() {
    use crate::tests::{BOB_ROOM_ID, make_event, message, setup_room};
    use serde_json::json;

    let s = store_with_room().await;
    setup_room(&s, *BOB_ROOM_ID, *ALICE_USER_ID).await;
    let grounded = message(*ALICE_ROOM_ID, *ALICE_USER_ID, "grounded");
    s.persist_historical_event(&grounded).await.unwrap();
    let body = json!({"msgtype":"m.text","body":"c"});
    let child = make_event(
        *ALICE_ROOM_ID,
        *ALICE_USER_ID,
        "m.room.message",
        None,
        body.clone(),
        0,
        &[
            grounded.event_id.as_ref(),
            event_id!("$missing_a:hs1"),
            event_id!("$missing_b:hs1"),
        ],
        &[],
    );
    let state_orphan = make_event(
        *ALICE_ROOM_ID,
        *ALICE_USER_ID,
        "m.room.message",
        None,
        body.clone(),
        1,
        &[grounded.event_id.as_ref()],
        &[event_id!("$missing_state:hs1")],
    );
    let elsewhere = make_event(
        *BOB_ROOM_ID,
        *ALICE_USER_ID,
        "m.room.message",
        None,
        body,
        2,
        &[event_id!("$missing_elsewhere:hs1")],
        &[],
    );
    for event in [&child, &state_orphan, &elsewhere] {
        s.persist_historical_event(event).await.unwrap();
    }

    let successors = s
        .backward_extremity_successors(*ALICE_ROOM_ID)
        .await
        .unwrap();
    assert_eq!(successors.len(), 1);
    assert_eq!(successors[0].event.event_id, child.event_id);
    let mut missing = successors[0].missing_prevs.clone();
    missing.sort();
    assert_eq!(
        missing,
        vec![
            event_id!("$missing_a:hs1").to_owned(),
            event_id!("$missing_b:hs1").to_owned(),
        ]
    );
}

// BE2: a fully-grounded room (only the create event, no dangling prev)
// has no backward extremities.
#[tokio::test]
async fn backward_extremities_empty_when_grounded() {
    let s = store_with_room().await;
    assert!(
        s.backward_extremities(*ALICE_ROOM_ID)
            .await
            .unwrap()
            .is_empty()
    );
}
// MSC4242 state-DAG walk (Complement GME03): BFS by hop with siblings in
// ascending event_id, nearest hop first; soft-failed events are members of
// the DAG, rejected events are neither returned nor expanded, and a
// rejected seed yields nothing.
//
//            join
//          /      \
//   charlie_name   doris_join
//   (rejected)     /        \
//       |        ban       doris_name (soft-failed)
//   bob_profile     \       /
//   (rejected)        topic
//          \          /
//           bob_name (rejected)
#[tokio::test]
async fn missing_events_state_dag_orders_by_hop_and_hides_rejected() {
    use crate::tests::{make_event, store_with_room_and_create};
    let (s, create) = store_with_room_and_create().await;
    let state = |body: &str, ts: u64, parents: &[&EventId]| {
        make_event(
            *ALICE_ROOM_ID,
            *ALICE_USER_ID,
            "m.room.topic",
            Some(""),
            serde_json::json!({ "k": body }),
            ts,
            parents,
            parents,
        )
    };
    let join = state("join", 1, &[&create.event_id]);
    let mut charlie_name = state("charlie", 2, &[&join.event_id]);
    charlie_name.rejected = true;
    let doris_join = state("join", 3, &[&join.event_id]);
    let mut bob_profile = state("bob", 4, &[&charlie_name.event_id]);
    bob_profile.rejected = true;
    let ban = state("ban", 5, &[&doris_join.event_id]);
    let mut doris_name = state("doris", 6, &[&doris_join.event_id]);
    doris_name.soft_failed = true;
    let topic = state("t", 7, &[&ban.event_id, &doris_name.event_id]);
    let mut bob_name = state("bob", 8, &[&bob_profile.event_id, &topic.event_id]);
    bob_name.rejected = true;
    for ev in [
        &join,
        &charlie_name,
        &doris_join,
        &bob_profile,
        &ban,
        &doris_name,
        &topic,
        &bob_name,
    ] {
        s.persist_event(ev, &[]).await.unwrap();
    }
    let ids = |events: Vec<Event>| -> Vec<OwnedEventId> {
        events.into_iter().map(|e| e.event_id).collect()
    };

    // Hop 1 = topic's parents in id order (one of them soft-failed), hop 2,
    // hop 3; `limit` truncates the ordered list.
    let mut hop1 = vec![ban.event_id.clone(), doris_name.event_id.clone()];
    hop1.sort();
    let got = ids(s
        .missing_events(*ALICE_ROOM_ID, &[&topic.event_id], &[], 4, true)
        .await
        .unwrap());
    let mut want = hop1.clone();
    want.extend([doris_join.event_id.clone(), join.event_id.clone()]);
    assert_eq!(got, want);
    let got = ids(s
        .missing_events(*ALICE_ROOM_ID, &[&topic.event_id], &[], 1, true)
        .await
        .unwrap());
    assert_eq!(got, hop1[..1].to_vec(), "limit truncates the hop order");

    // `earliest` is neither returned nor walked through.
    let got = ids(s
        .missing_events(
            *ALICE_ROOM_ID,
            &[&topic.event_id],
            &[&doris_join.event_id],
            10,
            true,
        )
        .await
        .unwrap());
    assert_eq!(
        got, hop1,
        "the walk stops at doris_join, so join is unreachable"
    );

    // A rejected seed, directly or via the cascade, yields nothing.
    for seed in [&charlie_name, &bob_profile, &bob_name] {
        let got = s
            .missing_events(*ALICE_ROOM_ID, &[&seed.event_id], &[], 10, true)
            .await
            .unwrap();
        assert!(
            got.is_empty(),
            "rejected seed {} must yield nothing",
            seed.event_id
        );
    }
}
