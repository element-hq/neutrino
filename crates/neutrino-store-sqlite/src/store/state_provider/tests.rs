use super::*;
use crate::SqliteStore;
use crate::tests::{
    ALICE_ROOM_ID, ALICE_USER_ID, make_event, message_with_ts, store_with_room_and_create,
};
use neutrino_store::EventStore;
use ruma::{OwnedEventId, event_id};
use serde_json::json;

/// Run a closure on a reader connection synchronously — wraps the
/// pool's async `interact` so each test reads like a sync block.
async fn with_provider<F, T>(s: &SqliteStore, f: F) -> T
where
    F: FnOnce(&SqliteStateProvider<'_>) -> T + Send + 'static,
    T: Send + 'static,
{
    s.run_read(move |conn| {
        let provider = SqliteStateProvider::new(conn);
        Ok::<_, Error>(f(&provider))
    })
    .await
    .expect("with_provider")
}

/// Build a message with caller-supplied `auth_events`. The base
/// `make_event` helper doesn't expose auth_events (state-res tests
/// are the only consumer); mutate after construction so the
/// reference-hash check stays satisfied (`auth_events` lives on the
/// struct only, not in `raw`).
fn message_with_auth(body: &str, ts: u64, auth_events: Vec<OwnedEventId>) -> neutrino_event::Event {
    let mut ev = make_event(
        *ALICE_ROOM_ID,
        *ALICE_USER_ID,
        "m.room.message",
        None,
        json!({"body": body, "msgtype": "m.text"}),
        ts,
        &[],
        &[],
    );
    ev.auth_events = auth_events;
    ev
}

// -------- get_event --------

#[tokio::test]
async fn get_event_returns_persisted_event_with_full_struct() {
    let (s, create) = store_with_room_and_create().await;
    let create_id = create.event_id.clone();
    let got = with_provider(&s, move |p| p.get_event(&create_id)).await;
    let got = got.expect("lookup ok").expect("create event present");
    assert_eq!(got.event_id, create.event_id);
    assert_eq!(got.room_id, create.room_id);
    assert_eq!(got.event_type, "m.room.create");
    assert!(!got.rejected);
}

#[tokio::test]
async fn get_event_returns_none_for_unknown_id() {
    let s = store_with_room_and_create().await.0;
    let got = with_provider(&s, |p| {
        p.get_event(event_id!("$nope:example.org"))
            .expect("lookup ok")
            .is_none()
    })
    .await;
    assert!(got, "unknown id must return None");
}

#[tokio::test]
async fn get_event_round_trips_rejected_flag() {
    let (s, create) = store_with_room_and_create().await;
    let create_id_str = create.event_id.as_str().to_owned();
    // No production write path persists `rejected = 1` yet — flip
    // the column directly so the read-back is exercised.
    s.run_write(move |conn| -> Result<(), Error> {
        let tx = conn.transaction()?;
        tx.execute(
            "UPDATE events SET rejected = 1 WHERE event_id = ?",
            params![create_id_str],
        )?;
        tx.commit()?;
        Ok(())
    })
    .await
    .unwrap();
    let create_id = create.event_id.clone();
    let got = with_provider(&s, move |p| p.get_event(&create_id)).await;
    assert!(got.expect("lookup ok").expect("event present").rejected);
}

// -------- auth_chain --------

#[tokio::test]
async fn auth_chain_empty_seeds_returns_empty() {
    let s = store_with_room_and_create().await.0;
    let got = with_provider(&s, |p| p.auth_chain(&HashSet::new()).expect("ok")).await;
    assert!(got.is_empty());
}

#[tokio::test]
async fn auth_chain_seed_with_no_auth_events_yields_just_the_seed() {
    // The create event has empty `auth_events` — auth_chain([create])
    // should return {create}.
    let (s, create) = store_with_room_and_create().await;
    let create_id = create.event_id.clone();
    let seeds: HashSet<OwnedEventId> = [create_id.clone()].into_iter().collect();
    let got = with_provider(&s, move |p| p.auth_chain(&seeds).expect("ok")).await;
    assert_eq!(got, [create_id].into_iter().collect::<HashSet<_>>());
}

#[tokio::test]
async fn auth_chain_walks_linear_chain_via_auth_events() {
    // a (no auth) ← b (auth=[a]) ← c (auth=[b])
    // Seed [c] yields {a, b, c}.
    let (s, create) = store_with_room_and_create().await;
    let a = message_with_auth("a", 1, vec![create.event_id.clone()]);
    let a_id = a.event_id.clone();
    s.persist_event(&a, &[]).await.unwrap();

    let b = message_with_auth("b", 2, vec![a_id.clone()]);
    let b_id = b.event_id.clone();
    s.persist_event(&b, &[]).await.unwrap();

    let c = message_with_auth("c", 3, vec![b_id.clone()]);
    let c_id = c.event_id.clone();
    s.persist_event(&c, &[]).await.unwrap();

    let seeds: HashSet<OwnedEventId> = [c_id.clone()].into_iter().collect();
    let got = with_provider(&s, move |p| p.auth_chain(&seeds).expect("ok")).await;

    let expected: HashSet<OwnedEventId> = [create.event_id, a_id, b_id, c_id].into_iter().collect();
    assert_eq!(got, expected);
}

#[tokio::test]
async fn auth_chain_diamond_dedups_shared_ancestor() {
    //       a
    //      / \
    //     b   c
    //      \ /
    //       d
    // Seed [d] yields {a, b, c, d} (a once, not twice).
    let (s, create) = store_with_room_and_create().await;
    let a = message_with_auth("a", 1, vec![create.event_id.clone()]);
    let a_id = a.event_id.clone();
    s.persist_event(&a, &[]).await.unwrap();

    let b = message_with_auth("b", 2, vec![a_id.clone()]);
    let b_id = b.event_id.clone();
    s.persist_event(&b, &[]).await.unwrap();

    let c = message_with_auth("c", 3, vec![a_id.clone()]);
    let c_id = c.event_id.clone();
    s.persist_event(&c, &[]).await.unwrap();

    let d = message_with_auth("d", 4, vec![b_id.clone(), c_id.clone()]);
    let d_id = d.event_id.clone();
    s.persist_event(&d, &[]).await.unwrap();

    let seeds: HashSet<OwnedEventId> = [d_id.clone()].into_iter().collect();
    let got = with_provider(&s, move |p| p.auth_chain(&seeds).expect("ok")).await;

    let expected: HashSet<OwnedEventId> = [create.event_id, a_id, b_id, c_id, d_id]
        .into_iter()
        .collect();
    assert_eq!(got, expected);
    assert_eq!(got.len(), 5, "shared ancestor surfaced more than once");
}

#[tokio::test]
async fn auth_chain_unknown_seed_returns_missing_event() {
    let s = store_with_room_and_create().await.0;
    let fake: OwnedEventId = "$nope:example.org".parse().unwrap();
    let seeds: HashSet<OwnedEventId> = [fake.clone()].into_iter().collect();
    let err = with_provider(&s, move |p| p.auth_chain(&seeds).unwrap_err()).await;
    match err {
        StateResError::MissingEvent(id) => assert_eq!(id, fake),
        other => panic!("expected MissingEvent, got {other:?}"),
    }
}

#[tokio::test]
async fn auth_chain_dangling_parent_edge_returns_missing_event() {
    // Inject an auth edge whose parent has no row in `events`. The
    // FK on `child_event_id` keeps the child honest, but
    // `parent_event_id` has no FK (federation backfill can reference
    // unseen parents) — so a hand-crafted dangling auth edge is
    // exactly the corruption case the strict-closure invariant
    // exists to catch.
    let (s, create) = store_with_room_and_create().await;
    let a = message_with_ts(*ALICE_ROOM_ID, *ALICE_USER_ID, "a", 1);
    let a_id = a.event_id.clone();
    s.persist_event(&a, &[]).await.unwrap();

    let a_id_str = a_id.as_str().to_owned();
    s.run_write(move |conn| -> Result<(), Error> {
        let tx = conn.transaction()?;
        tx.execute(
            "INSERT INTO event_edges (child_event_id, edge_type, parent_event_id) \
             VALUES (?, 'auth', '$ghost:example.org')",
            params![a_id_str],
        )?;
        tx.commit()?;
        Ok(())
    })
    .await
    .unwrap();

    let seeds: HashSet<OwnedEventId> = [a_id].into_iter().collect();
    let err = with_provider(&s, move |p| p.auth_chain(&seeds).unwrap_err()).await;
    let _ = create; // keep alive
    match err {
        StateResError::MissingEvent(id) => {
            assert_eq!(id.as_str(), "$ghost:example.org");
        }
        other => panic!("expected MissingEvent, got {other:?}"),
    }
}

// -------- usage inside a write transaction (forward-looking) --------

#[tokio::test]
async fn provider_usable_inside_write_transaction() {
    // `maintain_room_state` builds the provider and writes in ONE write
    // transaction. The provider borrows `&Connection`; a `Transaction`
    // derefs to one, so it's constructed from `&tx`, used for reads, then
    // dropped before `commit` consumes the `tx`. This pins that borrow
    // pattern.
    let (s, create) = store_with_room_and_create().await;
    let create_id = create.event_id.clone();
    let present = s
        .run_write(move |conn| -> Result<bool, Error> {
            let tx = conn.transaction()?;
            let present = {
                let provider = SqliteStateProvider::new(&tx);
                provider
                    .get_event(&create_id)
                    .map_err(|e| Error::Internal(e.to_string()))?
                    .is_some()
            };
            // A write on the same `tx`, after the provider read — proves
            // the shared `&Connection` borrow coexists with `tx.execute`.
            tx.execute(
                "UPDATE events SET rejected = 0 WHERE event_id = ?",
                params![create_id.as_str()],
            )?;
            tx.commit()?;
            Ok(present)
        })
        .await
        .unwrap();
    assert!(present, "provider must read the create event inside the tx");
}

// -------- denormalisation invariant --------

#[tokio::test]
async fn auth_edges_mirror_auth_events_json() {
    // State-res correctness now rests on the auth subset of `event_edges`
    // being a faithful mirror of `auth_events_json`: `get_event` reads the
    // column, `auth_chain` walks the edges, and both must agree for the
    // SQLite provider to match the in-memory one. Both are written from
    // `Event.auth_events` in one transaction; this pins that they agree
    // per-event so a future writer touching one encoding and not the
    // other can't drift silently (nothing structural — FK / trigger /
    // generated column — enforces it).
    let (s, create) = store_with_room_and_create().await;

    let a = message_with_auth("a", 1, vec![create.event_id.clone()]);
    let a_id = a.event_id.clone();
    s.persist_event(&a, &[]).await.unwrap();

    let b = message_with_auth("b", 2, vec![create.event_id.clone(), a_id.clone()]);
    let b_id = b.event_id.clone();
    s.persist_event(&b, &[]).await.unwrap();

    // create: [] · a: [create] · b: [create, a].
    for id in [create.event_id.clone(), a_id, b_id] {
        let id_str = id.as_str().to_owned();
        let (column, edges) = s
            .run_read(move |conn| -> Result<(Vec<String>, Vec<String>), Error> {
                let json: String = conn.query_row(
                    "SELECT auth_events_json FROM events WHERE event_id = ?",
                    params![id_str],
                    |row| row.get(0),
                )?;
                let column: Vec<String> =
                    serde_json::from_str(&json).map_err(|e| Error::Internal(e.to_string()))?;
                let mut stmt = conn.prepare(
                    "SELECT parent_event_id FROM event_edges \
                     WHERE child_event_id = ? AND edge_type = 'auth'",
                )?;
                let edges: Vec<String> = stmt
                    .query_map(params![id_str], |row| row.get(0))?
                    .collect::<Result<_, _>>()?;
                Ok((column, edges))
            })
            .await
            .unwrap();
        // The column is an ordered list; edge rows have no guaranteed
        // order — compare as sets.
        let column_set: HashSet<String> = column.into_iter().collect();
        let edges_set: HashSet<String> = edges.into_iter().collect();
        assert_eq!(
            column_set, edges_set,
            "auth edges disagree with auth_events_json for {id}"
        );
    }
}
