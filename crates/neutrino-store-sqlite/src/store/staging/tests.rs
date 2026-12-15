use neutrino_store::{EventStore, StagedPdu, StagingStore};
use ruma::{OwnedEventId, ServerName, server_name};
use serde_json::json;

use crate::tests::{ALICE_ROOM_ID, ALICE_USER_ID, make_event, store_with_room_and_create};

/// The originating server recorded for staged rows in these tests.
fn origin() -> &'static ServerName {
    server_name!("remote.example.org")
}

/// Build a state event on the given state-DAG head.
fn state_event(prev_state: &[&ruma::EventId], ts: u64) -> neutrino_event::Event {
    make_event(
        *ALICE_ROOM_ID,
        *ALICE_USER_ID,
        "m.room.topic",
        Some(""),
        json!({ "topic": format!("t{ts}") }),
        ts,
        prev_state, // prev_events mirror prev_state for these fixtures
        prev_state,
    )
}

#[tokio::test]
async fn stage_and_unstage_roundtrip() {
    let (s, create) = store_with_room_and_create().await;
    let a = state_event(&[create.event_id.as_ref()], 1);

    s.stage_pdu(origin(), *ALICE_ROOM_ID, &a.event_id, &a.raw, None)
        .await
        .unwrap();
    // Idempotent: re-staging the same id is a no-op.
    s.stage_pdu(origin(), *ALICE_ROOM_ID, &a.event_id, &a.raw, None)
        .await
        .unwrap();

    let rows = s.staged_for_room(*ALICE_ROOM_ID).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].event_id, a.event_id);
    assert_eq!(rows[0].raw.get(), a.raw.get());

    s.unstage_events(&[a.event_id.as_ref()]).await.unwrap();
    assert!(s.staged_for_room(*ALICE_ROOM_ID).await.unwrap().is_empty());
    // Unstaging a missing id is a no-op, not an error.
    s.unstage_events(&[a.event_id.as_ref()]).await.unwrap();
}

#[tokio::test]
async fn fetched_for_is_recorded_and_promoted_by_own_arrival() {
    // root ← a (fetched for root). Staging `a` again in its own right
    // clears the tag (promotion); re-fetching a root never demotes it.
    let (s, create) = store_with_room_and_create().await;
    let a = state_event(&[create.event_id.as_ref()], 1);
    let root = state_event(&[a.event_id.as_ref()], 2);

    assert!(
        s.stage_pdu(origin(), *ALICE_ROOM_ID, &root.event_id, &root.raw, None)
            .await
            .unwrap()
    );
    assert!(
        s.stage_pdu(
            origin(),
            *ALICE_ROOM_ID,
            &a.event_id,
            &a.raw,
            Some(&root.event_id)
        )
        .await
        .unwrap()
    );
    let by_id =
        |rows: Vec<StagedPdu>| -> std::collections::BTreeMap<OwnedEventId, Option<OwnedEventId>> {
            rows.into_iter()
                .map(|p| (p.event_id, p.fetched_for))
                .collect()
        };
    let rows = by_id(s.staged_for_room(*ALICE_ROOM_ID).await.unwrap());
    assert_eq!(rows[&a.event_id], Some(root.event_id.clone()));
    assert_eq!(rows[&root.event_id], None);

    // `a` arrives in its own right: not a new row, but promoted to a root.
    assert!(
        !s.stage_pdu(origin(), *ALICE_ROOM_ID, &a.event_id, &a.raw, None)
            .await
            .unwrap()
    );
    let rows = by_id(s.staged_for_room(*ALICE_ROOM_ID).await.unwrap());
    assert_eq!(
        rows[&a.event_id], None,
        "own arrival promotes a fetched row"
    );

    // A root re-fetched as someone else's ancestry stays a root.
    assert!(
        !s.stage_pdu(
            origin(),
            *ALICE_ROOM_ID,
            &root.event_id,
            &root.raw,
            Some(&a.event_id)
        )
        .await
        .unwrap()
    );
    let rows = by_id(s.staged_for_room(*ALICE_ROOM_ID).await.unwrap());
    assert_eq!(rows[&root.event_id], None, "a root is never demoted");
}

#[tokio::test]
async fn unstage_with_fetched_cascades_to_fetched_rows_only() {
    // root ← a ← b, both fetched for root; `other` is an unrelated root.
    // Dropping `root` takes a and b, leaves `other`; idempotent on a
    // missing root.
    let (s, create) = store_with_room_and_create().await;
    let b = state_event(&[create.event_id.as_ref()], 1);
    let a = state_event(&[b.event_id.as_ref()], 2);
    let root = state_event(&[a.event_id.as_ref()], 3);
    let other = state_event(&[create.event_id.as_ref()], 4);

    for (ev, tag) in [
        (&root, None),
        (&a, Some(root.event_id.as_ref())),
        (&b, Some(root.event_id.as_ref())),
        (&other, None),
    ] {
        s.stage_pdu(origin(), *ALICE_ROOM_ID, &ev.event_id, &ev.raw, tag)
            .await
            .unwrap();
    }
    assert_eq!(s.staged_for_room(*ALICE_ROOM_ID).await.unwrap().len(), 4);

    s.unstage_with_fetched(*ALICE_ROOM_ID, &root.event_id)
        .await
        .unwrap();
    let left: Vec<OwnedEventId> = s
        .staged_for_room(*ALICE_ROOM_ID)
        .await
        .unwrap()
        .into_iter()
        .map(|p| p.event_id)
        .collect();
    assert_eq!(left, vec![other.event_id.clone()]);

    // A non-root / already-gone id is a no-op, not an error.
    s.unstage_with_fetched(*ALICE_ROOM_ID, &root.event_id)
        .await
        .unwrap();
    s.unstage_with_fetched(*ALICE_ROOM_ID, &a.event_id)
        .await
        .unwrap();
    assert_eq!(s.staged_for_room(*ALICE_ROOM_ID).await.unwrap().len(), 1);
}

#[tokio::test]
async fn ancestry_gap_classifies_missing_staged_committed() {
    // Chain: create ←(prev_state) A ← B ← C. create is committed; we stage
    // and commit the rest in stages to exercise each classification.
    let (s, create) = store_with_room_and_create().await;
    let a = state_event(&[create.event_id.as_ref()], 1);
    let b = state_event(&[a.event_id.as_ref()], 2);
    let c = state_event(&[b.event_id.as_ref()], 3);

    // Stage C only. Walking from C's parent B: B is neither staged nor
    // committed ⇒ the missing frontier.
    s.stage_pdu(origin(), *ALICE_ROOM_ID, &c.event_id, &c.raw, None)
        .await
        .unwrap();
    let gap = s
        .ancestry_gap(*ALICE_ROOM_ID, &[c.event_id.as_ref()])
        .await
        .unwrap();
    assert_eq!(gap.missing, vec![b.event_id.clone()]);
    assert_eq!(
        gap.frontier,
        vec![c.event_id.clone()],
        "C's parent is missing"
    );

    // Stage B too. Now the frontier recedes to A (B's parent).
    s.stage_pdu(origin(), *ALICE_ROOM_ID, &b.event_id, &b.raw, None)
        .await
        .unwrap();
    let gap = s
        .ancestry_gap(*ALICE_ROOM_ID, &[c.event_id.as_ref()])
        .await
        .unwrap();
    assert_eq!(gap.missing, vec![a.event_id.clone()]);
    assert_eq!(
        gap.frontier,
        vec![b.event_id.clone()],
        "only B has a missing parent; C's parent B is staged"
    );

    // Commit A. Its parent is create (committed) ⇒ nothing missing; the
    // staged subgraph {B, C} is now fully grounded and promotable.
    s.persist_historical_event(&a).await.unwrap();
    let gap = s
        .ancestry_gap(*ALICE_ROOM_ID, &[c.event_id.as_ref()])
        .await
        .unwrap();
    assert!(gap.missing.is_empty(), "grounded once A is committed");
    assert!(
        gap.frontier.is_empty(),
        "no staged event has a missing parent"
    );
}

#[tokio::test]
async fn ancestry_gap_dedups_diamond_parents() {
    // Two staged events C and D both name A in prev_state_events (a diamond
    // merging at A). The recursive CTE uses UNION, so A must appear in
    // `missing` exactly once — a regression to UNION ALL would duplicate it.
    let (s, create) = store_with_room_and_create().await;
    let a = state_event(&[create.event_id.as_ref()], 1); // never staged/committed
    let c = state_event(&[a.event_id.as_ref()], 2);
    let d = state_event(&[a.event_id.as_ref()], 3);
    s.stage_pdu(origin(), *ALICE_ROOM_ID, &c.event_id, &c.raw, None)
        .await
        .unwrap();
    s.stage_pdu(origin(), *ALICE_ROOM_ID, &d.event_id, &d.raw, None)
        .await
        .unwrap();

    let gap = s
        .ancestry_gap(*ALICE_ROOM_ID, &[c.event_id.as_ref(), d.event_id.as_ref()])
        .await
        .unwrap();
    assert_eq!(
        gap.missing,
        vec![a.event_id.clone()],
        "A reached via two staged paths must appear once (UNION, not UNION ALL)"
    );
}

#[tokio::test]
async fn ancestry_gap_is_scoped_to_room() {
    // An event staged under room A must not count as held when the walk is
    // scoped to a different room id.
    let (s, create) = store_with_room_and_create().await;
    let a = state_event(&[create.event_id.as_ref()], 1);
    s.stage_pdu(origin(), *ALICE_ROOM_ID, &a.event_id, &a.raw, None)
        .await
        .unwrap();

    let other_room = ruma::room_id!("!other:example.org");
    let gap = s
        .ancestry_gap(other_room, &[a.event_id.as_ref()])
        .await
        .unwrap();
    // Under the other room it is neither staged nor committed → missing.
    assert_eq!(gap.missing, vec![a.event_id.clone()]);
    assert!(gap.frontier.is_empty());
}

#[tokio::test]
async fn staged_rooms_and_staged_for_room_roundtrip() {
    // `staged_rooms` returns the distinct rooms with pending work;
    // `staged_for_room` returns that room's rows carrying origin + raw.
    let (s, create) = store_with_room_and_create().await;
    let a = state_event(&[create.event_id.as_ref()], 1);
    let b = state_event(&[a.event_id.as_ref()], 2);

    // No staged rows yet ⇒ no rooms.
    assert!(s.staged_rooms().await.unwrap().is_empty());

    s.stage_pdu(origin(), *ALICE_ROOM_ID, &a.event_id, &a.raw, None)
        .await
        .unwrap();
    s.stage_pdu(origin(), *ALICE_ROOM_ID, &b.event_id, &b.raw, None)
        .await
        .unwrap();

    // One distinct room despite two staged events.
    assert_eq!(
        s.staged_rooms().await.unwrap(),
        vec![ALICE_ROOM_ID.to_owned()]
    );

    let mut rows = s.staged_for_room(*ALICE_ROOM_ID).await.unwrap();
    assert_eq!(rows.len(), 2);
    // Each row carries the origin we staged under and its canonical bytes.
    assert!(rows.iter().all(|p| p.origin == origin()));
    rows.sort_by(|x, y| x.event_id.cmp(&y.event_id));
    let mut want = [(&a.event_id, a.raw.get()), (&b.event_id, b.raw.get())];
    want.sort_by(|x, y| x.0.cmp(y.0));
    for (row, (id, raw)) in rows.iter().zip(want) {
        assert_eq!(&row.event_id, id);
        assert_eq!(row.raw.get(), raw);
    }

    // A different room has no staged rows.
    assert!(
        s.staged_for_room(ruma::room_id!("!other:example.org"))
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn stage_pdu_records_per_row_origin_and_keeps_first_on_duplicate() {
    // The whole point of the `origin` column is per-row fidelity (different
    // peers into the same room), so stage two events under *different*
    // origins and assert each round-trips its own.
    let (s, create) = store_with_room_and_create().await;
    let x = state_event(&[create.event_id.as_ref()], 1);
    let y = state_event(&[create.event_id.as_ref()], 2);
    let origin_a = server_name!("a.example.org");
    let origin_b = server_name!("b.example.org");

    s.stage_pdu(origin_a, *ALICE_ROOM_ID, &x.event_id, &x.raw, None)
        .await
        .unwrap();
    s.stage_pdu(origin_b, *ALICE_ROOM_ID, &y.event_id, &y.raw, None)
        .await
        .unwrap();

    let origin_of = |rows: &[StagedPdu], id: &OwnedEventId| {
        rows.iter()
            .find(|p| &p.event_id == id)
            .map(|p| p.origin.clone())
            .expect("row present")
    };
    let rows = s.staged_for_room(*ALICE_ROOM_ID).await.unwrap();
    assert_eq!(origin_of(&rows, &x.event_id), origin_a);
    assert_eq!(origin_of(&rows, &y.event_id), origin_b);

    // Re-staging X under a *different* origin is an INSERT OR IGNORE no-op:
    // the first origin wins (the event_id is content-derived, so a re-stage
    // is a genuine duplicate — we keep the original sender).
    s.stage_pdu(origin_b, *ALICE_ROOM_ID, &x.event_id, &x.raw, None)
        .await
        .unwrap();
    let rows = s.staged_for_room(*ALICE_ROOM_ID).await.unwrap();
    assert_eq!(rows.len(), 2, "duplicate must not add a row");
    assert_eq!(
        origin_of(&rows, &x.event_id),
        origin_a,
        "first origin must win on a duplicate stage"
    );
}

#[tokio::test]
async fn stage_pdu_reports_newly_inserted_vs_duplicate() {
    // The returned bool is the gap-fill loop's no-progress signal: `true`
    // for a freshly-inserted row, `false` for an ignored duplicate.
    let (s, create) = store_with_room_and_create().await;
    let a = state_event(&[create.event_id.as_ref()], 1);

    assert!(
        s.stage_pdu(origin(), *ALICE_ROOM_ID, &a.event_id, &a.raw, None)
            .await
            .unwrap(),
        "first stage of an id inserts a row"
    );
    assert!(
        !s.stage_pdu(origin(), *ALICE_ROOM_ID, &a.event_id, &a.raw, None)
            .await
            .unwrap(),
        "re-staging the same id is an ignored duplicate"
    );
}

#[tokio::test]
async fn stage_pdu_skips_already_committed_event() {
    // An event we already hold committed must NOT be staged: the gap-fill
    // loop relies on the returned bool to tell "fetched new ancestry" from
    // "peer over-returned something we already have". Staging a committed
    // event would falsely report progress and leave a redundant row for the
    // worker to re-drain.
    let (s, create) = store_with_room_and_create().await;
    let a = state_event(&[create.event_id.as_ref()], 1);
    s.persist_event(&a, &[]).await.unwrap();

    assert!(
        !s.stage_pdu(origin(), *ALICE_ROOM_ID, &a.event_id, &a.raw, None)
            .await
            .unwrap(),
        "staging an already-committed event must report no progress"
    );
    assert!(
        s.staged_for_room(*ALICE_ROOM_ID).await.unwrap().is_empty(),
        "no staged row may be created for a committed event"
    );
}
