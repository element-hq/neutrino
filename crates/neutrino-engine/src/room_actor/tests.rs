use super::*;
use neutrino_event::ROOM_VERSION_ID;
use neutrino_event::event_builder::EventBuilder;
use neutrino_store::{EventStore, FederationOutbox, RoomStore, StateStore};
use ruma::server_name;
use serde_json::json;

const ALICE: &str = "@alice:example.org";
const BOB: &str = "@bob:example.org";
const ZARA: &str = "@zara:remote.example";

/// Open an in-memory store, create a room with `ALICE` as creator (just
/// the create event — no members yet), and return the registry, store,
/// room id, and alice's user id. createRoom seeds the forward extremities
/// to the create event, so the actor can bootstrap.
async fn setup() -> (
    RoomRegistry<SqliteStore>,
    Arc<SqliteStore>,
    OwnedRoomId,
    OwnedUserId,
) {
    let store = Arc::new(SqliteStore::open_in_memory().await.expect("open store"));
    let alice: OwnedUserId = ALICE.parse().expect("alice");
    let create = EventBuilder::new(
        alice.clone(),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .build()
    .expect("build create");
    let room_id = create.room_id.clone();
    store.create_room(&create, &[]).await.expect("create_room");
    let registry = RoomRegistry::new(
        store.clone(),
        "example.org".to_owned(),
        neutrino_event::EventPolicy::trusted_network(),
        Arc::new(GroupTags::new(false)),
    );
    (registry, store, room_id, alice)
}

#[tokio::test]
async fn applies_state_event_and_advances_heads() {
    let (registry, store, room_id, alice) = setup().await;

    let event = registry
        .send_event(
            &room_id,
            alice.clone(),
            "m.room.member".to_owned(),
            Some(alice.to_string()),
            json!({ "membership": "join" }),
        )
        .await
        .expect("alice join accepted");
    assert!(!event.soft_failed);

    // current_state now carries alice's join.
    let member = store
        .current_state_event(&room_id, "m.room.member", alice.as_str())
        .await
        .unwrap()
        .expect("alice member row");
    assert_eq!(member.event_id, event.event_id);

    // Both head-sets advanced to the join.
    let (timeline, state) = store
        .forward_extremities(&room_id)
        .await
        .unwrap()
        .expect("room exists");
    assert_eq!(timeline, [event.event_id.clone()].into_iter().collect());
    assert_eq!(state, [event.event_id.clone()].into_iter().collect());
}

#[tokio::test]
async fn concurrent_sends_of_one_transaction_build_one_event() {
    let (registry, _store, room_id, alice) = setup().await;
    registry
        .send_event(
            &room_id,
            alice.clone(),
            "m.room.member".to_owned(),
            Some(alice.to_string()),
            json!({ "membership": "join" }),
        )
        .await
        .expect("join");
    let send = |event_type: &str, body: &str| {
        registry.send(
            &room_id,
            alice.clone(),
            event_type.to_owned(),
            None,
            json!({ "msgtype": "m.text", "body": body }),
            Some("txn-1".to_owned()),
        )
    };

    let (first, retry) = tokio::join!(
        send("m.room.message", "first"),
        send("m.room.message", "retry")
    );
    let other_type = send("org.example.other", "other").await.expect("other");

    let (first, retry) = (first.expect("first"), retry.expect("retry"));
    assert_eq!(first.event_id, retry.event_id);
    assert_ne!(other_type.event_id, first.event_id);
}

#[tokio::test]
async fn persists_message_without_changing_current_state() {
    let (registry, store, room_id, alice) = setup().await;
    registry
        .send_event(
            &room_id,
            alice.clone(),
            "m.room.member".to_owned(),
            Some(alice.to_string()),
            json!({ "membership": "join" }),
        )
        .await
        .expect("join");

    let state_before = store.current_room_state(&room_id).await.unwrap();

    let event = registry
        .send_event(
            &room_id,
            alice.clone(),
            "m.room.message".to_owned(),
            None,
            json!({ "msgtype": "m.text", "body": "hi" }),
        )
        .await
        .expect("message accepted");

    // current_state unchanged by a message.
    let state_after = store.current_room_state(&room_id).await.unwrap();
    assert_eq!(state_before.len(), state_after.len());
    assert!(!state_after.values().any(|e| e.event_id == event.event_id));

    // Timeline head advanced to the message; state head still the join.
    let (timeline, _state) = store
        .forward_extremities(&room_id)
        .await
        .unwrap()
        .expect("room exists");
    assert_eq!(timeline, [event.event_id.clone()].into_iter().collect());
}

#[tokio::test]
async fn rejects_unauthorized_event_and_leaves_state_untouched() {
    let (registry, store, room_id, _alice) = setup().await;
    let (timeline_before, _) = store.forward_extremities(&room_id).await.unwrap().unwrap();

    // bob has never joined — a topic from him fails the auth rules.
    let bob: OwnedUserId = BOB.parse().unwrap();
    let err = registry
        .send_event(
            &room_id,
            bob,
            "m.room.topic".to_owned(),
            Some(String::new()),
            json!({ "topic": "nope" }),
        )
        .await
        .expect_err("unauthorized topic rejected");
    assert!(matches!(err, RoomActorError::Rejected), "got {err:?}");

    // Nothing persisted: heads unchanged.
    let (timeline_after, _) = store.forward_extremities(&room_id).await.unwrap().unwrap();
    assert_eq!(timeline_before, timeline_after);
}

#[tokio::test]
async fn public_room_allows_join_without_invite() {
    // Demonstrates the `public` join rule: a user who was never invited can
    // join. alice (creator) joins and opens the room to public; bob — never
    // invited — then joins successfully. This can't be driven over HTTP
    // (the CSAPI write path hardwires the sender to the single embedded
    // user), so it goes through the actor, which takes an explicit sender.
    let (registry, store, room_id, alice) = setup().await;

    registry
        .send_event(
            &room_id,
            alice.clone(),
            "m.room.member".to_owned(),
            Some(alice.to_string()),
            json!({ "membership": "join" }),
        )
        .await
        .expect("alice join");
    registry
        .send_event(
            &room_id,
            alice.clone(),
            "m.room.join_rules".to_owned(),
            Some(String::new()),
            json!({ "join_rule": "public" }),
        )
        .await
        .expect("alice opens the room to public");

    let bob: OwnedUserId = BOB.parse().unwrap();
    let join = registry
        .send_event(
            &room_id,
            bob.clone(),
            "m.room.member".to_owned(),
            Some(bob.to_string()),
            json!({ "membership": "join" }),
        )
        .await
        .expect("bob joins a public room without an invite");
    assert!(!join.soft_failed);

    // bob's join is now the current membership for him.
    let member = store
        .current_state_event(&room_id, "m.room.member", bob.as_str())
        .await
        .unwrap()
        .expect("bob membership in state");
    assert_eq!(member.event_id, join.event_id);
}

#[tokio::test]
async fn invite_only_room_rejects_join_without_invite() {
    // Contrast to the public case: with no `m.room.join_rules` the default
    // is `invite`, so an uninvited bob is rejected — proving the public
    // join above isn't being accepted for some unrelated reason.
    let (registry, _store, room_id, alice) = setup().await;
    registry
        .send_event(
            &room_id,
            alice.clone(),
            "m.room.member".to_owned(),
            Some(alice.to_string()),
            json!({ "membership": "join" }),
        )
        .await
        .expect("alice join");

    let bob: OwnedUserId = BOB.parse().unwrap();
    let err = registry
        .send_event(
            &room_id,
            bob.clone(),
            "m.room.member".to_owned(),
            Some(bob.to_string()),
            json!({ "membership": "join" }),
        )
        .await
        .expect_err("uninvited bob rejected in an invite-only room");
    assert!(matches!(err, RoomActorError::Rejected), "got {err:?}");
}

// ----- apply_pdu (federation receive) -----

/// Build a room with just the create event and return the registry, store,
/// room id, creator id, and the create event's id — enough to author a
/// federation PDU that references the create as its parent.
async fn setup_with_create_id() -> (
    RoomRegistry<SqliteStore>,
    Arc<SqliteStore>,
    OwnedRoomId,
    OwnedUserId,
    ruma::OwnedEventId,
) {
    let store = Arc::new(SqliteStore::open_in_memory().await.expect("open store"));
    let alice: OwnedUserId = ALICE.parse().expect("alice");
    let create = EventBuilder::new(
        alice.clone(),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(json!({ "room_version": ROOM_VERSION_ID }))
    .build()
    .expect("build create");
    let room_id = create.room_id.clone();
    let create_id = create.event_id.clone();
    store.create_room(&create, &[]).await.expect("create_room");
    let registry = RoomRegistry::new(
        store.clone(),
        "example.org".to_owned(),
        neutrino_event::EventPolicy::trusted_network(),
        Arc::new(GroupTags::new(false)),
    );
    (registry, store, room_id, alice, create_id)
}

#[tokio::test]
async fn apply_pdu_accepts_state_event_and_persists() {
    // alice's self-join arrives as a fully-formed federation PDU (no
    // auth_events on the wire — apply_pdu computes them).
    let (registry, store, room_id, alice, create_id) = setup_with_create_id().await;

    let join = EventBuilder::new(
        alice.clone(),
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .state_key(alice.to_string())
    .content(json!({ "membership": "join" }))
    .prev_events(vec![create_id.clone()])
    .prev_state_events(vec![create_id])
    .build()
    .expect("build join pdu");
    let join_id = join.event_id.clone();

    registry
        .apply_pdu(&room_id, join)
        .await
        .expect("pdu accepted");

    let member = store
        .current_state_event(&room_id, "m.room.member", alice.as_str())
        .await
        .unwrap()
        .expect("alice member row");
    assert_eq!(member.event_id, join_id);
    let (timeline, state) = store.forward_extremities(&room_id).await.unwrap().unwrap();
    assert_eq!(timeline, [join_id.clone()].into_iter().collect());
    assert_eq!(state, [join_id].into_iter().collect());
}

#[tokio::test]
async fn apply_pdu_persists_rejected_event_without_advancing_heads() {
    // alice joins (locally); then bob — never invited — sends a join PDU
    // over federation. It fails auth in an invite-only room → REJECT.
    // Federation policy: the rejected event is persisted, but it does not
    // advance the heads or enter current_state.
    let (registry, store, room_id, alice, _create_id) = setup_with_create_id().await;
    let alice_join = registry
        .send_event(
            &room_id,
            alice.clone(),
            "m.room.member".to_owned(),
            Some(alice.to_string()),
            json!({ "membership": "join" }),
        )
        .await
        .expect("alice join");

    let bob: OwnedUserId = BOB.parse().unwrap();
    let bob_join = EventBuilder::new(
        bob.clone(),
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .state_key(bob.to_string())
    .content(json!({ "membership": "join" }))
    .prev_events(vec![alice_join.event_id.clone()])
    .prev_state_events(vec![alice_join.event_id.clone()])
    .build()
    .expect("build bob join pdu");
    let bob_join_id = bob_join.event_id.clone();

    let (timeline_before, state_before) =
        store.forward_extremities(&room_id).await.unwrap().unwrap();

    // Federation accepts the PDU into the store even though it's rejected.
    registry
        .apply_pdu(&room_id, bob_join)
        .await
        .expect("federation persists a reject (Ok, not Err)");

    // Heads unchanged; bob absent from current_state.
    let (timeline_after, state_after) = store.forward_extremities(&room_id).await.unwrap().unwrap();
    assert_eq!(timeline_before, timeline_after);
    assert_eq!(state_before, state_after);
    assert!(
        store
            .current_state_event(&room_id, "m.room.member", bob.as_str())
            .await
            .unwrap()
            .is_none()
    );
    // But the event itself is persisted, marked rejected.
    let fetched = store.get_events(&[&bob_join_id]).await.unwrap();
    assert_eq!(fetched.len(), 1);
    assert!(fetched[0].rejected);
}

// ----- outbound federation destinations -----

/// alice (local) creates + joins + opens the room to `public`, then a
/// remote user `@zara:remote.example` joins via a federation PDU. Returns
/// everything needed to drive further sends. After this, `remote.example`
/// has a *joined* member, so subsequent local events must federate to it.
async fn setup_with_remote_member() -> (
    RoomRegistry<SqliteStore>,
    Arc<SqliteStore>,
    OwnedRoomId,
    OwnedUserId,
) {
    let (registry, store, room_id, alice) = setup().await;
    registry
        .send_event(
            &room_id,
            alice.clone(),
            "m.room.member".to_owned(),
            Some(alice.to_string()),
            json!({ "membership": "join" }),
        )
        .await
        .expect("alice join");
    let rules = registry
        .send_event(
            &room_id,
            alice.clone(),
            "m.room.join_rules".to_owned(),
            Some(String::new()),
            json!({ "join_rule": "public" }),
        )
        .await
        .expect("alice opens public");

    let zara: OwnedUserId = ZARA.parse().unwrap();
    let zara_join = EventBuilder::new(
        zara.clone(),
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .state_key(zara.to_string())
    .content(json!({ "membership": "join" }))
    .prev_events(vec![rules.event_id.clone()])
    .prev_state_events(vec![rules.event_id.clone()])
    .build()
    .expect("build zara join pdu");
    let zara_join_id = zara_join.event_id.clone();
    registry
        .apply_pdu(&room_id, zara_join)
        .await
        .expect("zara joins via federation");

    // Precondition the rest of the suite leans on: zara is *actually*
    // joined in current_state. `apply_pdu` returns `Ok` even for a rejected
    // PDU (federation persists rejects), so the `expect` above is not
    // enough — assert the join landed in state, not just that it applied.
    let zara_member = store
        .current_state_event(&room_id, "m.room.member", zara.as_str())
        .await
        .unwrap()
        .expect("zara is a current member");
    assert_eq!(zara_member.event_id, zara_join_id, "zara's join must win");

    // A federation-received PDU is never re-originated: it writes no outbox.
    assert!(
        store
            .pending_pdus(server_name!("remote.example"), usize::MAX)
            .await
            .unwrap()
            .is_empty(),
        "apply_pdu must not enqueue outbox rows"
    );
    (registry, store, room_id, alice)
}

#[tokio::test]
async fn local_send_federates_to_remote_joined_member_not_self() {
    let (registry, store, room_id, alice) = setup_with_remote_member().await;

    let msg = registry
        .send_event(
            &room_id,
            alice.clone(),
            "m.room.message".to_owned(),
            None,
            json!({ "msgtype": "m.text", "body": "hi" }),
        )
        .await
        .expect("alice message");

    // The remote server with a joined member gets the message.
    let pending = store
        .pending_pdus(server_name!("remote.example"), usize::MAX)
        .await
        .unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].event_id, msg.event_id);

    // Our own server is never an outbound destination.
    assert!(
        store
            .pending_pdus(server_name!("example.org"), usize::MAX)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn kick_of_remote_member_still_federates_to_their_server() {
    // Post-apply, zara is no longer joined — so the "+target server" clause
    // is the only reason remote.example is still notified of its departure.
    let (registry, store, room_id, alice) = setup_with_remote_member().await;
    let zara: OwnedUserId = ZARA.parse().unwrap();

    let kick = registry
        .send_event(
            &room_id,
            alice.clone(),
            "m.room.member".to_owned(),
            Some(zara.to_string()),
            json!({ "membership": "leave" }),
        )
        .await
        .expect("alice kicks zara");

    let pending = store
        .pending_pdus(server_name!("remote.example"), usize::MAX)
        .await
        .unwrap();
    assert!(
        pending.iter().any(|e| e.event_id == kick.event_id),
        "departing server must receive the kick"
    );
}

#[tokio::test]
async fn invite_of_remote_user_is_not_federated_via_send() {
    // The "+target server" clause fires only for departing memberships
    // (leave/ban). An invite is delivered via the dedicated `/invite`
    // handshake, not transaction broadcast, so inviting a remote user must
    // NOT enqueue an outbox row for their server.
    let (registry, store, room_id, alice) = setup().await;
    registry
        .send_event(
            &room_id,
            alice.clone(),
            "m.room.member".to_owned(),
            Some(alice.to_string()),
            json!({ "membership": "join" }),
        )
        .await
        .expect("alice join");

    let zara: OwnedUserId = ZARA.parse().unwrap();
    registry
        .send_event(
            &room_id,
            alice.clone(),
            "m.room.member".to_owned(),
            Some(zara.to_string()),
            json!({ "membership": "invite" }),
        )
        .await
        .expect("alice invites zara");

    assert!(
        store
            .pending_pdus(server_name!("remote.example"), usize::MAX)
            .await
            .unwrap()
            .is_empty(),
        "an invite must not federate over /send"
    );
}

// ----- anti-entropy: advertise on joined-set growth -----

/// Drive alice (local) to join + open the room to public, then have a remote
/// user join via a federation PDU built on `built_on`. Returns the registry,
/// store, room, and the remote join's event id. `built_on` lets the caller
/// choose a linear join (on the current head) or a concurrent one (on an
/// older head, leaving a forward extremity the join does not cover).
async fn join_remote_built_on(
    concurrent_extremity: bool,
) -> (RoomRegistry<SqliteStore>, Arc<SqliteStore>, OwnedRoomId) {
    let (registry, store, room_id, alice) = setup().await;
    registry
        .send_event(
            &room_id,
            alice.clone(),
            "m.room.member".to_owned(),
            Some(alice.to_string()),
            json!({ "membership": "join" }),
        )
        .await
        .expect("alice join");
    let rules = registry
        .send_event(
            &room_id,
            alice.clone(),
            "m.room.join_rules".to_owned(),
            Some(String::new()),
            json!({ "join_rule": "public" }),
        )
        .await
        .expect("alice opens public");

    // For the concurrent case, a local message advances the timeline head
    // off `rules`, so the remote join (built on `rules`) lands concurrent
    // with it — leaving us holding an extremity the join does not cover.
    if concurrent_extremity {
        registry
            .send_event(
                &room_id,
                alice.clone(),
                "m.room.message".to_owned(),
                None,
                json!({ "msgtype": "m.text", "body": "concurrent" }),
            )
            .await
            .expect("alice message");
    }

    let zara: OwnedUserId = ZARA.parse().unwrap();
    let zara_join = EventBuilder::new(
        zara.clone(),
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .state_key(zara.to_string())
    .content(json!({ "membership": "join" }))
    .prev_events(vec![rules.event_id.clone()])
    .prev_state_events(vec![rules.event_id.clone()])
    .build()
    .expect("build zara join pdu");
    registry
        .apply_pdu(&room_id, zara_join)
        .await
        .expect("zara joins via federation");
    // Precondition: zara is actually joined in current state.
    assert!(
        store
            .current_state_event(&room_id, "m.room.member", zara.as_str())
            .await
            .unwrap()
            .is_some(),
        "zara must be joined for the trigger to fire"
    );
    (registry, store, room_id)
}

#[tokio::test]
async fn apply_pdu_join_with_concurrent_extremity_enqueues_advertisement() {
    // We hold a timeline extremity (the local message) concurrent with
    // zara's join, so zara's server enters the joined set while our heads
    // differ from its join — exactly the MSC's unconverged case. We owe
    // remote.example one advertisement, and our own server nothing.
    let (_registry, store, room_id) = join_remote_built_on(true).await;

    let owed = store
        .pending_advertisements(server_name!("remote.example"))
        .await
        .unwrap();
    assert_eq!(
        owed.iter().map(|r| r.as_str()).collect::<Vec<_>>(),
        [room_id.as_str()],
        "remote.example is owed an advertisement for the room"
    );
    assert!(
        store
            .pending_advertisements(server_name!("example.org"))
            .await
            .unwrap()
            .is_empty(),
        "we never owe ourselves an advertisement"
    );
}

#[tokio::test]
async fn apply_pdu_linear_join_enqueues_no_advertisement() {
    // zara's join is built on the current head, so applying it makes the
    // join the sole forward extremity on both DAGs — equal to the seed, so
    // there is nothing to advertise.
    let (_registry, store, _room_id) = join_remote_built_on(false).await;

    assert!(
        store
            .pending_advertisements(server_name!("remote.example"))
            .await
            .unwrap()
            .is_empty(),
        "a linear join leaves us converged with the joiner — no advertisement owed"
    );
}

// ----- group tags -----

/// `user`'s self-join, built on the room's current heads.
async fn join_on_heads(store: &SqliteStore, room_id: &OwnedRoomId, user: &UserId) -> Event {
    let (timeline, state) = store.forward_extremities(room_id).await.unwrap().unwrap();
    EventBuilder::new(
        user.to_owned(),
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .state_key(user.to_string())
    .content(json!({ "membership": "join" }))
    .prev_events(timeline.into_iter().collect())
    .prev_state_events(state.into_iter().collect())
    .build()
    .expect("build join pdu")
}

/// A public room with alice and one joined user on each of `remotes`, none of
/// which has anything pending, served by a registry over `tags`.
async fn room_with_remotes(
    remotes: &[&ServerName],
    tags: Arc<GroupTags>,
) -> (
    RoomRegistry<SqliteStore>,
    Arc<SqliteStore>,
    OwnedRoomId,
    OwnedUserId,
) {
    let (registry, store, room_id, alice) = setup().await;
    for (event_type, state_key, content) in [
        (
            "m.room.member",
            alice.to_string(),
            json!({ "membership": "join" }),
        ),
        (
            "m.room.join_rules",
            String::new(),
            json!({ "join_rule": "public" }),
        ),
    ] {
        registry
            .send_event(
                &room_id,
                alice.clone(),
                event_type.to_owned(),
                Some(state_key),
                content,
            )
            .await
            .expect("alice sets up the room");
    }
    for server in remotes {
        let user: OwnedUserId = format!("@user:{server}").parse().unwrap();
        let join = join_on_heads(&store, &room_id, &user).await;
        registry
            .apply_pdu(&room_id, join)
            .await
            .expect("remote join");
        assert!(
            store
                .current_state_event(&room_id, "m.room.member", user.as_str())
                .await
                .unwrap()
                .is_some(),
            "{user} must be joined"
        );
    }
    // `setup`'s registry groups nothing; a fresh one over the same store
    // carries `tags`.
    let registry = RoomRegistry::new(
        store.clone(),
        "example.org".to_owned(),
        neutrino_event::EventPolicy::trusted_network(),
        tags,
    );
    (registry, store, room_id, alice)
}

async fn say(
    registry: &RoomRegistry<SqliteStore>,
    room_id: &RoomId,
    alice: &OwnedUserId,
    body: &str,
) -> Arc<Event> {
    registry
        .send_event(
            room_id,
            alice.clone(),
            "m.room.message".to_owned(),
            None,
            json!({ "msgtype": "m.text", "body": body }),
        )
        .await
        .expect("alice message")
}

#[tokio::test]
async fn local_send_tags_every_idle_joined_server() {
    let (a, b) = (server_name!("a.example"), server_name!("b.example"));
    let tags = Arc::new(GroupTags::new(true));
    let (registry, _store, room_id, alice) = room_with_remotes(&[a, b], tags.clone()).await;

    let msg = say(&registry, &room_id, &alice, "hi").await;

    for server in [a, b] {
        let group = tags
            .take(&msg.event_id, server)
            .unwrap_or_else(|| panic!("{server} is tagged"));
        assert_eq!(group.size, 2);
    }
}

#[tokio::test]
async fn a_server_with_a_pending_row_is_left_out() {
    let (a, b, c) = (
        server_name!("a.example"),
        server_name!("b.example"),
        server_name!("c.example"),
    );
    let tags = Arc::new(GroupTags::new(true));
    let (registry, store, room_id, alice) = room_with_remotes(&[a, b, c], tags.clone()).await;

    // Every server gets a row for `one`; a and b have taken theirs.
    let one = say(&registry, &room_id, &alice, "one").await;
    store.remove_pdus(a, &[&one.event_id]).await.unwrap();
    store.remove_pdus(b, &[&one.event_id]).await.unwrap();
    let two = say(&registry, &room_id, &alice, "two").await;
    assert!(tags.tagged_for(&two.event_id, a) && tags.tagged_for(&two.event_id, b));
    assert!(!tags.tagged_for(&two.event_id, c), "c has a row pending");

    // Only a has taken `two`: one idle server is no group.
    store.remove_pdus(a, &[&two.event_id]).await.unwrap();
    let three = say(&registry, &room_id, &alice, "three").await;
    for server in [a, b, c] {
        assert!(!tags.tagged_for(&three.event_id, server), "{server}");
    }
}

#[tokio::test]
async fn a_departing_server_is_never_tagged() {
    let (a, b, c) = (
        server_name!("a.example"),
        server_name!("b.example"),
        server_name!("c.example"),
    );
    let tags = Arc::new(GroupTags::new(true));
    let (registry, store, room_id, alice) = room_with_remotes(&[a, b, c], tags.clone()).await;

    let kick = registry
        .send_event(
            &room_id,
            alice.clone(),
            "m.room.member".to_owned(),
            Some(format!("@user:{a}")),
            json!({ "membership": "leave" }),
        )
        .await
        .expect("alice kicks a's user");

    let pending = store.pending_pdus(a, usize::MAX).await.unwrap();
    assert!(
        pending.iter().any(|e| e.event_id == kick.event_id),
        "the departing server still gets the kick"
    );
    assert!(!tags.tagged_for(&kick.event_id, a));
    assert!(tags.tagged_for(&kick.event_id, b) && tags.tagged_for(&kick.event_id, c));
}

#[tokio::test]
async fn nothing_is_tagged_with_grouping_disabled() {
    let (a, b) = (server_name!("a.example"), server_name!("b.example"));
    let tags = Arc::new(GroupTags::new(false));
    let (registry, store, room_id, alice) = room_with_remotes(&[a, b], tags.clone()).await;

    let msg = say(&registry, &room_id, &alice, "hi").await;

    for server in [a, b] {
        assert!(!tags.tagged_for(&msg.event_id, server));
        assert_eq!(
            store.pending_pdus(server, usize::MAX).await.unwrap().len(),
            1
        );
    }
}

#[tokio::test]
async fn a_resident_apply_is_never_tagged() {
    let (a, b) = (server_name!("a.example"), server_name!("b.example"));
    let tags = Arc::new(GroupTags::new(true));
    let (registry, store, room_id, _alice) = room_with_remotes(&[a, b], tags.clone()).await;

    let joiner: OwnedUserId = "@user:c.example".parse().unwrap();
    let join = join_on_heads(&store, &room_id, &joiner).await;
    let join_id = join.event_id.clone();
    registry
        .apply_resident(&room_id, join)
        .await
        .expect("resident join");

    for server in [a, b] {
        let pending = store.pending_pdus(server, usize::MAX).await.unwrap();
        assert!(pending.iter().any(|e| e.event_id == join_id), "{server}");
        assert!(!tags.tagged_for(&join_id, server), "{server}");
    }
}
