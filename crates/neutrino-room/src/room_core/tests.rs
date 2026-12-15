use super::*;
use crate::provider::InMemoryStateProvider;
use crate::test_utils::next_ts;
use neutrino_event::ROOM_VERSION_ID;
use neutrino_event::event_builder::EventBuilder;
use neutrino_event::event_id::room_id_from_create;
use serde_json::json;

/// Build a create event by `creator` (no additional_creators, federate=true).
fn create_event(creator: &str) -> Event {
    create_event_with(creator, true)
}

/// Build a create event with explicit `m.federate` flag.
fn create_event_with(creator: &str, federate: bool) -> Event {
    let mut content = json!({ "room_version": ROOM_VERSION_ID });
    if !federate {
        content["m.federate"] = json!(false);
    }
    EventBuilder::new(
        creator.parse().expect("user"),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(content)
    .origin_server_ts(next_ts())
    .build()
    .expect("valid create")
}

/// Build an `m.room.member` event. `prev_state_events` and `auth_events`
/// share the same list for simplicity (apply only consults
/// `prev_state_events` for state-before-event; auth_events is opaque to
/// it). `prev_events` also matches so the rule-5.3.1 self-join shape
/// (`prev_events == [create_id]`) can be expressed when the caller
/// passes just the create id.
fn member_event(
    sender: &str,
    target: &str,
    membership: &str,
    prev_state: Vec<OwnedEventId>,
    room: &ruma::RoomId,
) -> Event {
    EventBuilder::new(
        sender.parse().expect("user"),
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room.to_owned())
    .state_key(target.to_owned())
    .content(json!({ "membership": membership }))
    .auth_events(prev_state.clone())
    .prev_events(prev_state.clone())
    .prev_state_events(prev_state)
    .origin_server_ts(next_ts())
    .build()
    .expect("valid member")
}

/// Build an `m.room.power_levels` event.
fn pl_event(
    sender: &str,
    content: serde_json::Value,
    prev_state: Vec<OwnedEventId>,
    room: &ruma::RoomId,
) -> Event {
    EventBuilder::new(
        sender.parse().expect("user"),
        "m.room.power_levels".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room.to_owned())
    .state_key(String::new())
    .content(content)
    .auth_events(prev_state.clone())
    .prev_events(prev_state.clone())
    .prev_state_events(prev_state)
    .origin_server_ts(next_ts())
    .build()
    .expect("valid pl")
}

/// Drive a complete create → alice_join setup through `apply_pdu`. Returns
/// the room, provider (with both events inserted), and the create +
/// alice_join ids.
fn alice_creates_and_joins(
    federate: bool,
) -> (
    RoomCore,
    InMemoryStateProvider,
    OwnedEventId,
    OwnedEventId,
    ruma::OwnedRoomId,
) {
    let create = Arc::new(create_event_with("@alice:example.org", federate));
    let room_id = room_id_from_create(&create.event_id);
    let create_id = create.event_id.clone();
    let mut provider = InMemoryStateProvider::new();
    let mut room = RoomCore::new(room_id.clone(), neutrino_event::base_version().clone());
    room.apply_pdu((*create).clone(), &provider)
        .expect("create");
    // Honour Persist after apply (matches real usage; pre-inserting would
    // make the create event hit the idempotent persisted-check).
    insert(&mut provider, create.clone());
    let join = Arc::new(alice_join_event(&create_id, &room_id));
    let join_id = join.event_id.clone();
    room.apply_pdu((*join).clone(), &provider)
        .expect("alice join");
    insert(&mut provider, join.clone());
    (room, provider, create_id, join_id, room_id)
}

/// Apply `event` and insert the event `apply_pdu` *returned* (with its
/// calculated `auth_events`) into the provider — what the real persist
/// layer stores. Inserting the hand-built input instead would leave the
/// helper's placeholder `auth_events` in the provider, and state
/// resolution walks those. Asserts a clean accept.
fn apply_clean(
    room: &mut RoomCore,
    provider: &mut InMemoryStateProvider,
    event: Event,
    what: &str,
) -> OwnedEventId {
    let effects = room.apply_pdu(event, provider).expect(what);
    let persisted = match effects.first() {
        Some(Effect::Persist { event }) if !event.rejected && !event.soft_failed => event.clone(),
        _ => panic!("{what}: expected a clean accept, got {effects:?}"),
    };
    insert(provider, persisted.clone());
    persisted.event_id.clone()
}

/// Alice sets `m.room.join_rules = public` on `head` (the fixture room has
/// no join rules, so the default is invite-only and a stranger's join is
/// rejected). Applies + inserts it; returns its id, the new head.
fn alice_opens_room(
    room: &mut RoomCore,
    provider: &mut InMemoryStateProvider,
    head: &OwnedEventId,
    room_id: &ruma::RoomId,
) -> OwnedEventId {
    let jr = Arc::new(
        EventBuilder::new(
            "@alice:example.org".parse().expect("user"),
            "m.room.join_rules".to_owned(),
            neutrino_event::base_version().clone(),
        )
        .room_id(room_id.to_owned())
        .state_key(String::new())
        .content(json!({ "join_rule": "public" }))
        .prev_events(vec![head.clone()])
        .prev_state_events(vec![head.clone()])
        .origin_server_ts(next_ts())
        .build()
        .expect("valid join_rules"),
    );
    apply_clean(room, provider, (*jr).clone(), "join rules")
}

/// Build alice's m.room.member join event, post-create, with the
/// rule-5.3.1 shape: `prev_events == prev_state_events == [create_id]`.
fn alice_join_event(create_id: &OwnedEventId, room: &ruma::RoomId) -> Event {
    EventBuilder::new(
        "@alice:example.org".parse().expect("user"),
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room.to_owned())
    .state_key("@alice:example.org".to_owned())
    .content(json!({ "membership": "join" }))
    .auth_events(vec![create_id.clone()])
    .prev_events(vec![create_id.clone()])
    .prev_state_events(vec![create_id.clone()])
    .origin_server_ts(next_ts())
    .build()
    .expect("valid join")
}

fn insert(provider: &mut InMemoryStateProvider, event: Arc<Event>) {
    provider.insert(event);
}

/// Assert `effects` is exactly one `Persist` of a `rejected` event — the
/// REJECT disposition (auth / bad-reference failure on an evaluable event).
fn assert_rejected(effects: &[Effect]) {
    assert!(
        matches!(effects, [Effect::Persist { event }] if event.rejected),
        "expected a single rejected Persist, got {effects:?}"
    );
}

// ----- apply (happy path) -----

#[test]
fn apply_create_event_initializes_room_state() {
    let create = create_event("@alice:example.org");
    let room_id = room_id_from_create(&create.event_id);
    let create_id = create.event_id.clone();
    let provider = InMemoryStateProvider::new();
    let mut room = RoomCore::new(room_id, neutrino_event::base_version().clone());

    let effects = room
        .apply_pdu(create.clone(), &provider)
        .expect("create accepted");

    assert_eq!(effects.len(), 2);
    assert!(matches!(
        &effects[0],
        Effect::Persist { event } if event.event_id == create_id && !event.soft_failed
    ));
    match &effects[1] {
        // First event in the room: old current_state is empty, so the
        // delta equals the full state — a single Some entry for the
        // create key.
        Effect::UpdateCurrentState(delta) => {
            assert_eq!(delta.len(), 1);
            assert_eq!(
                delta.get(&("m.room.create".to_string(), String::new())),
                Some(&Some(create_id.clone()))
            );
        }
        other => panic!("expected UpdateCurrentState, got {other:?}"),
    }
    // FE = the create event; current_state has only the create event.
    assert_eq!(room.state_forward_extremities.len(), 1);
    assert!(room.state_forward_extremities.contains(&create_id));
    assert_eq!(room.current_state.len(), 1);
}

#[test]
fn apply_alice_join_updates_state_and_forward_extremities() {
    // Start: create already in room + provider. Apply alice's join.
    let create = Arc::new(create_event("@alice:example.org"));
    let room_id = room_id_from_create(&create.event_id);
    let create_id = create.event_id.clone();
    let mut provider = InMemoryStateProvider::new();
    let mut room = RoomCore::new(room_id.clone(), neutrino_event::base_version().clone());
    room.apply_pdu((*create).clone(), &provider)
        .expect("create");
    // Honour Persist after apply (matches real usage; pre-inserting would
    // make the create event hit the idempotent persisted-check).
    insert(&mut provider, create.clone());

    // Caller honours Persist by also storing alice_join into the provider
    // — for these tests we insert manually before calling apply for the
    // next event.
    let join = alice_join_event(&create_id, &room_id);
    let join_id = join.event_id.clone();
    let effects = room
        .apply_pdu(join.clone(), &provider)
        .expect("join accepted");
    insert(&mut provider, Arc::new(join));

    assert!(effects.iter().any(|e| matches!(
        e,
        Effect::Persist { event } if !event.soft_failed
    )));
    assert!(
        effects
            .iter()
            .any(|e| matches!(e, Effect::UpdateCurrentState(_)))
    );
    // FE was {create_id} (parent removed because alice_join lists it in
    // prev_state_events), now {join_id}.
    assert_eq!(room.state_forward_extremities.len(), 1);
    assert!(room.state_forward_extremities.contains(&join_id));
    // current_state now has create + alice's member.
    assert_eq!(room.current_state.len(), 2);
    assert!(
        room.current_state
            .contains_key(&("m.room.create".to_string(), String::new()))
    );
    assert!(room.current_state.contains_key(&(
        "m.room.member".to_string(),
        "@alice:example.org".to_string()
    )));
}

#[test]
fn apply_message_event_persists_but_does_not_update_state() {
    // Build a happy-path room: create + alice_join in both provider and
    // RoomCore. Then apply alice's m.room.message.
    let create = Arc::new(create_event("@alice:example.org"));
    let room_id = room_id_from_create(&create.event_id);
    let create_id = create.event_id.clone();
    let mut provider = InMemoryStateProvider::new();
    let mut room = RoomCore::new(room_id.clone(), neutrino_event::base_version().clone());
    room.apply_pdu((*create).clone(), &provider)
        .expect("create");
    // Honour Persist after apply (matches real usage; pre-inserting would
    // make the create event hit the idempotent persisted-check).
    insert(&mut provider, create.clone());

    let join = Arc::new(alice_join_event(&create_id, &room_id));
    let join_id = join.event_id.clone();
    room.apply_pdu((*join).clone(), &provider).expect("join");
    insert(&mut provider, join.clone());

    let msg = EventBuilder::new(
        "@alice:example.org".parse().expect("user"),
        "m.room.message".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .content(json!({ "msgtype": "m.text", "body": "hi" }))
    .auth_events(vec![create_id.clone(), join_id.clone()])
    .prev_events(vec![join_id.clone()])
    .prev_state_events(vec![join_id.clone()])
    .origin_server_ts(next_ts())
    .build()
    .expect("valid message");

    let pre_fe = room.state_forward_extremities.clone();
    let pre_state_len = room.current_state.len();
    let effects = room.apply_pdu(msg, &provider).expect("message accepted");

    // Message events emit Persist but NOT UpdateCurrentState.
    assert!(effects.iter().any(|e| matches!(
        e,
        Effect::Persist { event } if !event.soft_failed
    )));
    assert!(
        !effects
            .iter()
            .any(|e| matches!(e, Effect::UpdateCurrentState(_))),
        "non-state event must not update current_state"
    );
    // FEs unchanged.
    assert_eq!(room.state_forward_extremities, pre_fe);
    // current_state unchanged.
    assert_eq!(room.current_state.len(), pre_state_len);
}

// ----- apply (hard reject paths) -----

#[test]
fn apply_unknown_room_reference_errors() {
    // Build an alice_join referencing a create event that the provider
    // doesn't know. validate_references → ReferenceError::UnknownRoom.
    let phantom_create = create_event("@alice:example.org");
    let room_id = room_id_from_create(&phantom_create.event_id);
    let create_id = phantom_create.event_id.clone();
    // Provider has nothing — the create is NOT inserted.
    let provider = InMemoryStateProvider::new();
    let mut room = RoomCore::new(room_id.clone(), neutrino_event::base_version().clone());

    let join = alice_join_event(&create_id, &room_id);
    let err = room.apply_pdu(join, &provider).expect_err("unknown room");
    assert!(matches!(err, CoreError::Reference(_)));
}

#[test]
fn apply_auth_failure_does_not_mutate_room_core() {
    // Topic by a non-joined sender → rule 6 fails. Auth-against-state-
    // before failure is a REJECT: the event is persisted marked rejected
    // and the RoomCore is not mutated.
    let create = Arc::new(create_event("@alice:example.org"));
    let room_id = room_id_from_create(&create.event_id);
    let create_id = create.event_id.clone();
    let mut provider = InMemoryStateProvider::new();
    let mut room = RoomCore::new(room_id.clone(), neutrino_event::base_version().clone());
    room.apply_pdu((*create).clone(), &provider)
        .expect("create");
    // Honour Persist after apply (matches real usage; pre-inserting would
    // make the create event hit the idempotent persisted-check).
    insert(&mut provider, create.clone());
    let snapshot_fe = room.state_forward_extremities.clone();
    let snapshot_state_len = room.current_state.len();

    // Bob hasn't joined; sending a topic should fail rule 6.
    let bob_topic = EventBuilder::new(
        "@bob:example.org".parse().expect("user"),
        "m.room.topic".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id)
    .state_key(String::new())
    .content(json!({ "topic": "hi" }))
    .auth_events(vec![create_id.clone()])
    .prev_events(vec![create_id.clone()])
    .prev_state_events(vec![create_id])
    .origin_server_ts(next_ts())
    .build()
    .expect("valid topic");

    let effects = room
        .apply_pdu(bob_topic, &provider)
        .expect("rejected, not Err");
    assert_rejected(&effects);
    // RoomCore must not have mutated on the reject path.
    assert_eq!(room.state_forward_extremities, snapshot_fe);
    assert_eq!(room.current_state.len(), snapshot_state_len);
}

#[test]
fn apply_foreign_room_id_rejected() {
    // An event whose room_id doesn't match the RoomCore's room_id is
    // refused upfront, even if the foreign room is well-formed and
    // present in the provider.
    let our_create = Arc::new(create_event("@alice:example.org"));
    let our_room_id = room_id_from_create(&our_create.event_id);
    let other_create = Arc::new(create_event("@alice:example.org"));
    let other_room_id = room_id_from_create(&other_create.event_id);
    assert_ne!(our_room_id, other_room_id);

    let mut provider = InMemoryStateProvider::new();
    insert(&mut provider, our_create.clone());
    insert(&mut provider, other_create.clone());

    let mut room = RoomCore::new(our_room_id.clone(), neutrino_event::base_version().clone());
    room.apply_pdu((*our_create).clone(), &provider)
        .expect("ours");

    // Build a member event in the OTHER room.
    let foreign_join = alice_join_event(&other_create.event_id, &other_room_id);
    let err = room
        .apply_pdu(foreign_join, &provider)
        .expect_err("wrong room");
    assert!(matches!(err, CoreError::RoomMismatch { .. }));
}

#[test]
fn apply_event_already_in_forward_extremities_is_noop() {
    // Re-applying a state event that is already a forward extremity
    // returns an empty effects list and does not mutate the RoomCore.
    let create = Arc::new(create_event("@alice:example.org"));
    let room_id = room_id_from_create(&create.event_id);
    let mut provider = InMemoryStateProvider::new();
    let mut room = RoomCore::new(room_id.clone(), neutrino_event::base_version().clone());
    room.apply_pdu((*create).clone(), &provider)
        .expect("create");
    // Honour Persist after apply (matches real usage; pre-inserting would
    // make the create event hit the idempotent persisted-check).
    insert(&mut provider, create.clone());

    let pre_fe = room.state_forward_extremities.clone();
    let pre_state = room.current_state.clone();

    // Re-apply the same create event.
    let effects = room.apply_pdu((*create).clone(), &provider).expect("noop");
    assert!(
        effects.is_empty(),
        "expected empty effects, got {effects:?}"
    );
    assert_eq!(room.state_forward_extremities, pre_fe);
    assert!(Arc::ptr_eq(&room.current_state, &pre_state));
}

// ----- apply: timeline forward extremities -----

#[test]
fn apply_create_sets_both_head_sets() {
    // The create event is the sole head of both the timeline and the
    // state DAG.
    let create = create_event("@alice:example.org");
    let room_id = room_id_from_create(&create.event_id);
    let create_id = create.event_id.clone();
    let provider = InMemoryStateProvider::new();
    let mut room = RoomCore::new(room_id, neutrino_event::base_version().clone());
    room.apply_pdu(create, &provider).expect("create accepted");

    assert_eq!(
        room.forward_extremities,
        [create_id.clone()].into_iter().collect()
    );
    assert_eq!(
        room.state_forward_extremities,
        [create_id].into_iter().collect()
    );
}

#[test]
fn apply_join_advances_both_head_sets() {
    // alice's join lists create in both prev_events and prev_state_events,
    // so both head-sets advance create → join in lockstep.
    let (room, _provider, _create_id, join_id, _room_id) = alice_creates_and_joins(true);

    assert_eq!(
        room.forward_extremities,
        [join_id.clone()].into_iter().collect()
    );
    assert_eq!(
        room.state_forward_extremities,
        [join_id].into_iter().collect()
    );
}

#[test]
fn apply_message_advances_timeline_head_only() {
    // A message lists `join` in prev_events but is not a state event, so
    // the timeline head moves to the message while the state head stays
    // at the join. This divergence is the reason the two head-sets are
    // tracked separately.
    let (mut room, provider, create_id, join_id, room_id) = alice_creates_and_joins(true);

    let msg = EventBuilder::new(
        "@alice:example.org".parse().expect("user"),
        "m.room.message".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id)
    .content(json!({ "msgtype": "m.text", "body": "hi" }))
    .auth_events(vec![create_id, join_id.clone()])
    .prev_events(vec![join_id.clone()])
    .prev_state_events(vec![join_id.clone()])
    .origin_server_ts(next_ts())
    .build()
    .expect("valid message");
    let msg_id = msg.event_id.clone();

    room.apply_pdu(msg, &provider).expect("message accepted");

    assert_eq!(
        room.forward_extremities,
        [msg_id].into_iter().collect(),
        "timeline head must advance to the message"
    );
    assert_eq!(
        room.state_forward_extremities,
        [join_id].into_iter().collect(),
        "state head must remain at the join — a message is not a state event"
    );
}

#[test]
fn apply_redelivered_non_state_event_is_noop() {
    // Idempotency is persisted-based: once the caller has honoured the
    // first `Persist` (here: inserting into the provider), a re-delivered
    // copy is a no-op. This mirrors real usage — the actor persists the
    // event before any federation re-send can arrive.
    let (mut room, mut provider, create_id, join_id, room_id) = alice_creates_and_joins(true);

    let msg = Arc::new(
        EventBuilder::new(
            "@alice:example.org".parse().expect("user"),
            "m.room.message".to_owned(),
            neutrino_event::base_version().clone(),
        )
        .room_id(room_id)
        .content(json!({ "msgtype": "m.text", "body": "hi" }))
        .auth_events(vec![create_id, join_id.clone()])
        .prev_events(vec![join_id.clone()])
        .prev_state_events(vec![join_id])
        .origin_server_ts(next_ts())
        .build()
        .expect("valid message"),
    );

    room.apply_pdu((*msg).clone(), &provider)
        .expect("first apply");
    // Caller honours Persist: the event is now in the provider.
    insert(&mut provider, msg.clone());
    let pre_fe = room.forward_extremities.clone();

    let effects = room
        .apply_pdu((*msg).clone(), &provider)
        .expect("redelivery noop");
    assert!(
        effects.is_empty(),
        "expected empty effects, got {effects:?}"
    );
    assert_eq!(room.forward_extremities, pre_fe);
}

#[test]
fn hydrate_round_trips_supplied_state() {
    // `hydrate` is the inverse of persisting apply's effects: it rebuilds
    // a RoomCore from the two head-sets and current_state read out of
    // storage. Assert each piece lands on the right field.
    let create = create_event("@alice:example.org");
    let room_id = room_id_from_create(&create.event_id);
    let create_id = create.event_id.clone();
    let timeline: BTreeSet<OwnedEventId> = [create_id.clone()].into_iter().collect();
    let state: BTreeSet<OwnedEventId> = [create_id.clone()].into_iter().collect();
    let mut current: StateMap<Arc<Event>> = StateMap::new();
    current.insert(
        ("m.room.create".to_string(), String::new()),
        Arc::new(create),
    );

    let room = RoomCore::hydrate(
        room_id.clone(),
        neutrino_event::base_version().clone(),
        timeline.clone(),
        state.clone(),
        current,
    );

    assert_eq!(room.room_id(), &*room_id);
    assert_eq!(room.forward_extremities(), &timeline);
    assert_eq!(room.state_forward_extremities(), &state);
    assert_eq!(room.current_state().len(), 1);
    assert_eq!(
        room.current_state()
            .get(&("m.room.create".to_string(), String::new()))
            .map(|e| e.event_id.clone()),
        Some(create_id)
    );
}

#[test]
fn apply_soft_failed_event_does_not_advance_timeline_head() {
    // synapse#5269: a soft-failed event is persisted but must NOT
    // become a forward extremity nor drop the parents it references.
    // Setup: alice joins, then leaves. A message that claims its
    // state-before is the (stale) join passes step-3 auth but soft-fails
    // against current_state (alice has left). The timeline head must stay
    // at the leave, not advance to the message.
    let (mut room, mut provider, create_id, join_id, room_id) = alice_creates_and_joins(true);

    let leave = Arc::new(member_event(
        "@alice:example.org",
        "@alice:example.org",
        "leave",
        vec![join_id.clone()],
        &room_id,
    ));
    let leave_id = leave.event_id.clone();
    room.apply_pdu((*leave).clone(), &provider)
        .expect("alice leave");
    insert(&mut provider, leave);

    // Message auths against the join (joined) but soft-fails against
    // current_state (left). prev_events points at the leave.
    let msg = EventBuilder::new(
        "@alice:example.org".parse().expect("user"),
        "m.room.message".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id)
    .content(json!({ "msgtype": "m.text", "body": "hi" }))
    .auth_events(vec![create_id, join_id.clone()])
    .prev_events(vec![leave_id.clone()])
    .prev_state_events(vec![join_id])
    .origin_server_ts(next_ts())
    .build()
    .expect("valid message");

    let effects = room.apply_pdu(msg, &provider).expect("message accepted");
    assert!(
        matches!(
            effects.as_slice(),
            [Effect::Persist { event }] if event.soft_failed
        ),
        "expected a single soft-failed Persist, got {effects:?}"
    );
    assert_eq!(
        room.forward_extremities,
        [leave_id].into_iter().collect(),
        "soft-failed event must not advance the timeline head off the leave"
    );
}

#[test]
fn apply_soft_fails_state_event_from_banned_user() {
    // Complement SEND01B: alice bans bob; bob then sends an m.room.member
    // state event whose `prev_state_events` predate the ban (his join), so
    // it passes step 3 (state-before: joined) and only fails against
    // current state. It must be soft-failed — synapse `_check_for_soft_fail`
    // has no state-event exemption — while still advancing the state-DAG
    // heads (MSC4242: peers can fetch it) but not the timeline heads.
    let (mut room, mut provider, _create_id, alice_join_id, room_id) =
        alice_creates_and_joins(true);
    let jr_id = alice_opens_room(&mut room, &mut provider, &alice_join_id, &room_id);

    let bob_join_id = apply_clean(
        &mut room,
        &mut provider,
        member_event(
            "@bob:example.org",
            "@bob:example.org",
            "join",
            vec![jr_id],
            &room_id,
        ),
        "bob join",
    );
    let ban_id = apply_clean(
        &mut room,
        &mut provider,
        member_event(
            "@alice:example.org",
            "@bob:example.org",
            "ban",
            vec![bob_join_id.clone()],
            &room_id,
        ),
        "alice bans bob",
    );
    assert_eq!(
        room.forward_extremities,
        [ban_id.clone()].into_iter().collect()
    );
    assert_eq!(
        room.state_forward_extremities,
        [ban_id.clone()].into_iter().collect()
    );

    // Bob's evasion attempt: prev_events after the ban, prev_state_events
    // before it.
    let evade = EventBuilder::new(
        "@bob:example.org".parse().expect("user"),
        "m.room.member".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .state_key("@bob:example.org".to_owned())
    .content(json!({ "membership": "join", "displayname": "State" }))
    .prev_events(vec![ban_id.clone()])
    .prev_state_events(vec![bob_join_id.clone()])
    .origin_server_ts(next_ts())
    .build()
    .expect("valid member");
    let evade_id = evade.event_id.clone();

    let effects = room
        .apply_pdu(evade, &provider)
        .expect("evasion is accepted, not rejected");
    assert!(
        matches!(
            effects.as_slice(),
            [Effect::Persist { event }] if event.soft_failed && !event.rejected
        ),
        "expected a single soft-failed Persist, got {effects:?}"
    );
    // Timeline heads unchanged; state heads gained the event (its parent,
    // bob's join, was not a head, so the ban stays too).
    assert_eq!(
        room.forward_extremities,
        [ban_id.clone()].into_iter().collect(),
        "soft-failed state event must not advance the timeline head"
    );
    assert_eq!(
        room.state_forward_extremities,
        [ban_id.clone(), evade_id].into_iter().collect(),
        "soft-failed state event is still a state-DAG head"
    );
    // Current state still says banned: the evasion lost state resolution.
    assert_eq!(
        room.current_state()
            .get(&("m.room.member".to_string(), "@bob:example.org".to_string()))
            .map(|e| e.event_id.clone()),
        Some(ban_id)
    );
}

#[test]
fn apply_does_not_soft_fail_state_event_authorised_by_current_state() {
    // Guard against over-reach: a state event that needs a power grant
    // must not be soft-failed when that grant *is* in current state.
    // Alice grants bob PL 50; bob's topic (state_default 50) sits on the
    // grant and is accepted cleanly.
    let (mut room, mut provider, _create_id, alice_join_id, room_id) =
        alice_creates_and_joins(true);
    let jr_id = alice_opens_room(&mut room, &mut provider, &alice_join_id, &room_id);
    let bob_join_id = apply_clean(
        &mut room,
        &mut provider,
        member_event(
            "@bob:example.org",
            "@bob:example.org",
            "join",
            vec![jr_id],
            &room_id,
        ),
        "bob join",
    );

    // Alice grants bob PL 50. Applied normally so it is a head we hold.
    let pl_id = apply_clean(
        &mut room,
        &mut provider,
        EventBuilder::new(
            "@alice:example.org".parse().expect("user"),
            "m.room.power_levels".to_owned(),
            neutrino_event::base_version().clone(),
        )
        .room_id(room_id.clone())
        .state_key(String::new())
        .content(json!({ "users": { "@bob:example.org": 50 }, "state_default": 50 }))
        .prev_events(vec![bob_join_id.clone()])
        .prev_state_events(vec![bob_join_id.clone()])
        .origin_server_ts(next_ts())
        .build()
        .expect("valid pl"),
        "pl",
    );

    let topic = EventBuilder::new(
        "@bob:example.org".parse().expect("user"),
        "m.room.topic".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .state_key(String::new())
    .content(json!({ "topic": "hi" }))
    .prev_events(vec![pl_id.clone()])
    .prev_state_events(vec![pl_id.clone()])
    .origin_server_ts(next_ts())
    .build()
    .expect("valid topic");
    let effects = room.apply_pdu(topic, &provider).expect("topic accepted");
    assert!(
        matches!(effects.first(), Some(Effect::Persist { event }) if !event.soft_failed && !event.rejected),
        "a state event authorised by current state is not soft-failed, got {effects:?}"
    );
}

// ----- apply: auth-rule integration (rules 4 / 5.4 / 5.5 / 5.6 / 8 / 10.4) -----

#[test]
fn rule_4_cross_domain_self_join_rejected_when_federate_false() {
    // Create has m.federate=false. bob@other.org attempts to self-join.
    // Rule 4 fires (sender_domain != create_domain && !federate) before
    // any rule-5 path → REJECT (persisted rejected, no Err).
    let create = Arc::new(create_event_with("@alice:here.org", false));
    let room_id = room_id_from_create(&create.event_id);
    let create_id = create.event_id.clone();
    let mut provider = InMemoryStateProvider::new();
    let mut room = RoomCore::new(room_id.clone(), neutrino_event::base_version().clone());
    room.apply_pdu((*create).clone(), &provider)
        .expect("create");
    // Honour Persist after apply (matches real usage; pre-inserting would
    // make the create event hit the idempotent persisted-check).
    insert(&mut provider, create.clone());

    let bob_self_join = member_event(
        "@bob:other.org",
        "@bob:other.org",
        "join",
        vec![create_id],
        &room_id,
    );
    let effects = room
        .apply_pdu(bob_self_join, &provider)
        .expect("rejected, not Err");
    assert_rejected(&effects);
}

#[test]
fn rule_5_4_invite_by_joined_creator_accepted() {
    let (mut room, provider, _create_id, alice_join_id, room_id) = alice_creates_and_joins(true);
    let invite = member_event(
        "@alice:example.org",
        "@bob:example.org",
        "invite",
        vec![alice_join_id],
        &room_id,
    );
    let effects = room.apply_pdu(invite, &provider).expect("invite accepted");
    assert!(effects.iter().any(|e| matches!(
        e,
        Effect::Persist { event } if !event.soft_failed
    )));
    assert!(
        effects
            .iter()
            .any(|e| matches!(e, Effect::UpdateCurrentState(_)))
    );
    // bob's invite-state should now appear in current_state.
    assert!(
        room.current_state
            .contains_key(&("m.room.member".to_string(), "@bob:example.org".to_string()))
    );
}

#[test]
fn rule_5_4_2_invite_by_non_joined_sender_rejected() {
    // charlie has never joined the room. charlie tries to invite bob —
    // rule 5.4.2 ("invite sender is not joined") fires.
    let (mut room, provider, _create_id, alice_join_id, room_id) = alice_creates_and_joins(true);
    let invite = member_event(
        "@charlie:example.org",
        "@bob:example.org",
        "invite",
        vec![alice_join_id],
        &room_id,
    );
    let effects = room
        .apply_pdu(invite, &provider)
        .expect("rejected, not Err");
    assert_rejected(&effects);
}

#[test]
fn rule_5_5_creator_kicks_joined_user_accepted() {
    // Setup: create + alice_join + bob_invite + bob_join, then alice
    // kicks bob (m.room.member, sender=alice, target=bob, leave).
    // Rule 5 dispatches to 5.5 (leave); alice (creator → MAX power)
    // satisfies the kick conjuncts → accepted.
    let (mut room, mut provider, _, alice_join_id, room_id) = alice_creates_and_joins(true);
    let invite = Arc::new(member_event(
        "@alice:example.org",
        "@bob:example.org",
        "invite",
        vec![alice_join_id.clone()],
        &room_id,
    ));
    let invite_id = invite.event_id.clone();
    room.apply_pdu((*invite).clone(), &provider)
        .expect("invite");
    insert(&mut provider, invite.clone());

    let bob_join = Arc::new(member_event(
        "@bob:example.org",
        "@bob:example.org",
        "join",
        vec![invite_id.clone()],
        &room_id,
    ));
    let bob_join_id = bob_join.event_id.clone();
    room.apply_pdu((*bob_join).clone(), &provider)
        .expect("bob join");
    insert(&mut provider, bob_join.clone());

    let kick = member_event(
        "@alice:example.org",
        "@bob:example.org",
        "leave",
        vec![bob_join_id],
        &room_id,
    );
    let effects = room.apply_pdu(kick, &provider).expect("kick accepted");
    assert!(effects.iter().any(|e| matches!(
        e,
        Effect::Persist { event } if !event.soft_failed
    )));
    // bob's membership entry now references the kick event.
    let bob_member_key = ("m.room.member".to_string(), "@bob:example.org".to_string());
    let bob_now = room
        .current_state
        .get(&bob_member_key)
        .expect("bob membership in state");
    // The kick is the latest member event for bob; verify content.
    let content: serde_json::Value = serde_json::from_str(bob_now.content.get()).expect("content");
    assert_eq!(
        content.get("membership").and_then(|v| v.as_str()),
        Some("leave")
    );
}

#[test]
fn rule_5_6_creator_bans_joined_user_accepted() {
    let (mut room, mut provider, _, alice_join_id, room_id) = alice_creates_and_joins(true);
    let invite = Arc::new(member_event(
        "@alice:example.org",
        "@bob:example.org",
        "invite",
        vec![alice_join_id.clone()],
        &room_id,
    ));
    let invite_id = invite.event_id.clone();
    room.apply_pdu((*invite).clone(), &provider)
        .expect("invite");
    insert(&mut provider, invite.clone());

    let bob_join = Arc::new(member_event(
        "@bob:example.org",
        "@bob:example.org",
        "join",
        vec![invite_id],
        &room_id,
    ));
    let bob_join_id = bob_join.event_id.clone();
    room.apply_pdu((*bob_join).clone(), &provider)
        .expect("bob join");
    insert(&mut provider, bob_join.clone());

    let ban = member_event(
        "@alice:example.org",
        "@bob:example.org",
        "ban",
        vec![bob_join_id],
        &room_id,
    );
    let effects = room.apply_pdu(ban, &provider).expect("ban accepted");
    assert!(effects.iter().any(|e| matches!(
        e,
        Effect::Persist { event } if !event.soft_failed
    )));
    let bob_now = room
        .current_state
        .get(&("m.room.member".to_string(), "@bob:example.org".to_string()))
        .expect("bob membership in state");
    let content: serde_json::Value = serde_json::from_str(bob_now.content.get()).expect("content");
    assert_eq!(
        content.get("membership").and_then(|v| v.as_str()),
        Some("ban")
    );
}

#[test]
fn rule_8_pl_event_by_low_power_sender_rejected() {
    // bob joins, then attempts to send a PL event. Default users_default
    // is 0, state_default is 50. bob's power = 0 < 50 → rule 8 rejects.
    let (mut room, mut provider, _, alice_join_id, room_id) = alice_creates_and_joins(true);
    let invite = Arc::new(member_event(
        "@alice:example.org",
        "@bob:example.org",
        "invite",
        vec![alice_join_id.clone()],
        &room_id,
    ));
    let invite_id = invite.event_id.clone();
    room.apply_pdu((*invite).clone(), &provider)
        .expect("invite");
    insert(&mut provider, invite.clone());

    let bob_join = Arc::new(member_event(
        "@bob:example.org",
        "@bob:example.org",
        "join",
        vec![invite_id],
        &room_id,
    ));
    let bob_join_id = bob_join.event_id.clone();
    room.apply_pdu((*bob_join).clone(), &provider)
        .expect("bob join");
    insert(&mut provider, bob_join.clone());

    // Bob attempts to set a PL.
    let bob_pl = pl_event(
        "@bob:example.org",
        json!({ "users_default": 99 }),
        vec![bob_join_id],
        &room_id,
    );
    let effects = room
        .apply_pdu(bob_pl, &provider)
        .expect("rejected, not Err");
    assert_rejected(&effects);
}

#[test]
fn rule_10_4_pl_listing_creator_in_users_rejected() {
    // alice (creator) sends a PL listing herself in `users`. Rule 10.4
    // rejects: "power_levels.users names a creator".
    let (mut room, provider, _, alice_join_id, room_id) = alice_creates_and_joins(true);
    let bad_pl = pl_event(
        "@alice:example.org",
        json!({ "users": { "@alice:example.org": 50 } }),
        vec![alice_join_id],
        &room_id,
    );
    let effects = room
        .apply_pdu(bad_pl, &provider)
        .expect("rejected, not Err");
    assert_rejected(&effects);
}

// ----- apply_pdu: federation-specific behaviour -----

/// Build an `m.room.topic` state event with an explicit timestamp.
/// `prev_state` doubles as prev_events / auth_events (apply_pdu recomputes
/// auth_events anyway).
fn topic_event_ts(
    topic: &str,
    ts: u64,
    prev_state: Vec<OwnedEventId>,
    room: &ruma::RoomId,
) -> Event {
    EventBuilder::new(
        "@alice:example.org".parse().expect("user"),
        "m.room.topic".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room.to_owned())
    .state_key(String::new())
    .content(json!({ "topic": topic }))
    .auth_events(prev_state.clone())
    .prev_events(prev_state.clone())
    .prev_state_events(prev_state)
    .origin_server_ts(ts)
    .build()
    .expect("valid topic")
}

#[test]
fn apply_state_event_that_loses_state_res_emits_persist_only() {
    // Two competing topics rooted at alice's join → a state-DAG fork. The
    // larger-timestamp topic wins state resolution. We apply the winner
    // first (it becomes current_state), then the loser: the loser passes
    // auth (so it's accepted and advances both head-sets) but loses
    // state-res, so current_state is unchanged → `Persist` alone, no
    // `UpdateCurrentState`. This is the empty-delta case.
    let (mut room, mut provider, _create_id, join_id, room_id) = alice_creates_and_joins(true);

    let topic_win = Arc::new(topic_event_ts(
        "winner",
        2_000_000_000_000,
        vec![join_id.clone()],
        &room_id,
    ));
    let topic_lose = Arc::new(topic_event_ts(
        "loser",
        1_000_000_000_000,
        vec![join_id],
        &room_id,
    ));

    room.apply_pdu((*topic_win).clone(), &provider)
        .expect("winner accepted");
    insert(&mut provider, topic_win.clone());

    let effects = room
        .apply_pdu((*topic_lose).clone(), &provider)
        .expect("loser accepted");
    assert!(
        matches!(
            effects.as_slice(),
            [Effect::Persist { event }] if !event.rejected && !event.soft_failed
        ),
        "a state event that loses state-res emits Persist alone, got {effects:?}"
    );

    // The state DAG forked: both topics are heads.
    assert!(room.state_forward_extremities.contains(&topic_win.event_id));
    assert!(
        room.state_forward_extremities
            .contains(&topic_lose.event_id)
    );
    // current_state still points at the winner — the loser was accepted
    // but did not become the resolved topic.
    let topic_key = ("m.room.topic".to_string(), String::new());
    assert_eq!(
        room.current_state
            .get(&topic_key)
            .map(|e| e.event_id.clone()),
        Some(topic_win.event_id.clone()),
    );
}

#[test]
fn apply_pdu_rejected_prev_state_reference_cascades_to_rejection() {
    // Rejection cascades: an otherwise-valid event whose prev_state points
    // at an already-rejected event is itself rejected (persisted, not Err).
    let (mut room, mut provider, _create_id, join_id, room_id) = alice_creates_and_joins(true);

    let mut rejected_member = member_event(
        "@bob:example.org",
        "@bob:example.org",
        "join",
        vec![join_id],
        &room_id,
    );
    rejected_member.rejected = true;
    let rejected_member = Arc::new(rejected_member);
    insert(&mut provider, rejected_member.clone());

    let child = member_event(
        "@alice:example.org",
        "@bob:example.org",
        "leave",
        vec![rejected_member.event_id.clone()],
        &room_id,
    );
    let effects = room.apply_pdu(child, &provider).expect("rejected, not Err");
    assert_rejected(&effects);
}

// ----- state-independent semantic rejects (rule 9 / 5.1 / 10.1-10.3) -----
//
// `EventBuilder::build` refuses to construct these, so the fixtures go
// through `from_wire`, which classifies them `Wire::Rejected` (rejected =
// true baked in) — the same pre-classified event `apply_pdu` sees for a
// real wire PDU. The wrong `hashes.sha256` below is intentional:
// `from_wire` redacts on mismatch, and the redacted event still carries
// the semantic defect under test.

/// Parse a hand-rolled wire PDU. `content`/`state_key` shapes that
/// `EventBuilder` would reject are exactly the point.
fn wire_event(
    event_type: &str,
    state_key: Option<&str>,
    sender: &str,
    content: serde_json::Value,
    prev: &OwnedEventId,
    room: &ruma::RoomId,
) -> Event {
    let mut obj = json!({
        "type": event_type,
        "sender": sender,
        "room_id": room.as_str(),
        "content": content,
        "prev_events": [prev],
        "prev_state_events": [prev],
        "origin_server_ts": next_ts(),
        "hashes": { "sha256": "wrong" },
    });
    if let Some(sk) = state_key {
        obj["state_key"] = json!(sk);
    }
    neutrino_event::event_builder::from_wire(
        serde_json::value::RawValue::from_string(obj.to_string()).expect("valid JSON"),
        Vec::new(),
        neutrino_event::base_version(),
    )
    .expect("parseable wire event")
    .admit_on_faith()
    .into_event()
}

#[test]
fn apply_pdu_member_missing_membership_is_persisted_rejected() {
    // Rule 5.1 (state-independent): REJECT-persist, not DROP — so a
    // descendant's reference check cascade-rejects instead of
    // gapfill-refetching the offender forever. auth_events stay empty
    // (the state-before walk is skipped; rejected rows are excluded from
    // every state-res walk, so the field is never read). `wire_event`
    // hands the event over pre-rejected (`Wire::Rejected`), exercising
    // the short-circuit path production wire events take.
    let (mut room, provider, _create_id, join_id, room_id) = alice_creates_and_joins(true);
    let heads_before = room.forward_extremities.clone();
    let state_heads_before = room.state_forward_extremities.clone();
    let bad = wire_event(
        "m.room.member",
        Some("@mallory:example.org"),
        "@alice:example.org",
        json!({}),
        &join_id,
        &room_id,
    );
    assert!(bad.rejected, "from_wire pre-classifies rule-5.1 defects");
    let effects = room.apply_pdu(bad, &provider).expect("rejected, not Err");
    assert_rejected(&effects);
    let [Effect::Persist { event }] = &effects[..] else {
        unreachable!("assert_rejected pinned the shape");
    };
    assert!(event.auth_events.is_empty(), "state walk must be skipped");
    // The REJECT contract's other half: neither head-set moved.
    assert_eq!(room.forward_extremities, heads_before);
    assert_eq!(room.state_forward_extremities, state_heads_before);
}

#[test]
fn apply_pdu_backstop_classifies_unflagged_malformed_event() {
    // A hand-constructed malformed `Event` that bypassed both
    // constructors (no rejected flag) still can't sneak past: the
    // backstop re-runs `validate_pdu` and applies the same
    // classification `from_wire` would have.
    let (mut room, provider, _create_id, join_id, room_id) = alice_creates_and_joins(true);
    let mut bad = wire_event(
        "m.room.member",
        Some("@mallory:example.org"),
        "@alice:example.org",
        json!({}),
        &join_id,
        &room_id,
    );
    bad.rejected = false; // simulate a constructor bypass
    let effects = room.apply_pdu(bad, &provider).expect("rejected, not Err");
    assert_rejected(&effects);
}

#[test]
fn apply_pdu_rule9_state_key_sender_mismatch_is_persisted_rejected() {
    // Rule 9: non-member state event with an `@`-state_key ≠ sender.
    let (mut room, provider, _create_id, join_id, room_id) = alice_creates_and_joins(true);
    let bad = wire_event(
        "m.example.custom",
        Some("@bob:example.org"),
        "@alice:example.org",
        json!({}),
        &join_id,
        &room_id,
    );
    let effects = room.apply_pdu(bad, &provider).expect("rejected, not Err");
    assert_rejected(&effects);
}

#[test]
fn apply_pdu_malformed_power_levels_is_persisted_rejected() {
    // Rule 10.1: non-integer scalar level. (`ban` survives redaction, so
    // the defect reaches validate_pdu even on the redacted-body path.)
    let (mut room, provider, _create_id, join_id, room_id) = alice_creates_and_joins(true);
    let bad = wire_event(
        "m.room.power_levels",
        Some(""),
        "@alice:example.org",
        json!({ "ban": "50" }),
        &join_id,
        &room_id,
    );
    let effects = room.apply_pdu(bad, &provider).expect("rejected, not Err");
    assert_rejected(&effects);
}

#[test]
fn apply_pdu_semantic_reject_cascades_to_descendants() {
    // The wedge-terminating property end-to-end at core level: once the
    // semantically-bad event is persisted rejected, a child referencing
    // it in prev_state_events cascade-rejects via PrevStateRejected —
    // two persisted rows, zero retries. The positive control at the end
    // pins the cascade as the sole cause: the SAME invite pointing at a
    // valid prev_state entry instead of bad_id auths cleanly, so the
    // rejection can only be the PrevStateRejected cascade, not an
    // incidental auth failure.
    let (mut room, mut provider, _create_id, join_id, room_id) = alice_creates_and_joins(true);
    let bad = wire_event(
        "m.room.member",
        Some("@mallory:example.org"),
        "@alice:example.org",
        json!({}),
        &join_id,
        &room_id,
    );
    let bad_id = bad.event_id.clone();
    let effects = room.apply_pdu(bad, &provider).expect("rejected, not Err");
    let [Effect::Persist { event }] = &effects[..] else {
        panic!("expected single Persist, got {effects:?}");
    };
    insert(&mut provider, event.clone());

    let child = member_event(
        "@alice:example.org",
        "@bob:example.org",
        "invite",
        vec![bad_id],
        &room_id,
    );
    let effects = room.apply_pdu(child, &provider).expect("rejected, not Err");
    assert_rejected(&effects);

    // Positive control: same invite, valid prev_state (alice's join)
    // instead of bad_id. This one auths, proving bad_id was the cause.
    let control = member_event(
        "@alice:example.org",
        "@bob:example.org",
        "invite",
        vec![join_id],
        &room_id,
    );
    let effects = room.apply_pdu(control, &provider).expect("accepted");
    assert!(
        effects
            .iter()
            .any(|e| matches!(e, Effect::Persist { event } if !event.rejected)),
        "control invite must be accepted, got {effects:?}"
    );
}

#[test]
fn apply_pdu_semantic_reject_in_unknown_room_stays_retryable() {
    // The FK guard: a semantically-bad event for a room we don't hold
    // can't be persisted (no room row). A pre-rejected event skips
    // validate_references entirely; the UnknownRoom comes from the
    // rejected short-circuit's own create-existence check (derive the
    // create id, look it up, absent → UnknownRoom). The event stays RETRY
    // until the room lands — then the re-apply persists the rejection.
    let ghost_create = create_event("@ghost:example.org");
    let ghost_room = room_id_from_create(&ghost_create.event_id);
    let mut room = RoomCore::new(ghost_room.clone(), neutrino_event::base_version().clone());
    let provider = InMemoryStateProvider::new(); // knows nothing
    let bad = wire_event(
        "m.room.member",
        Some("@mallory:example.org"),
        "@ghost:example.org",
        json!({}),
        &ghost_create.event_id,
        &ghost_room,
    );
    let err = room.apply_pdu(bad, &provider).expect_err("unknown room");
    assert!(err.is_retryable(), "must stay RETRY, got {err:?}");
}

#[test]
fn apply_pdu_drop_class_backstop_rejects_hand_constructed_event() {
    // Drop-class defects are refused by `from_wire` itself (see the
    // neutrino-event tests), so the only way one reaches `apply_pdu` is a
    // hand-constructed `Event`. The backstop must DROP it (`Err`, never
    // persisted). Constructed by mutating a built event's `state_key`
    // past the 255-byte cap — `apply_pdu` doesn't re-check hashes, so the
    // field/raw inconsistency is irrelevant here.
    let (mut room, provider, _create_id, join_id, room_id) = alice_creates_and_joins(true);
    let mut big = EventBuilder::new(
        "@alice:example.org".parse().expect("user"),
        "m.example.big".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id.clone())
    .state_key("x".to_owned())
    .content(json!({}))
    .prev_events(vec![join_id.clone()])
    .prev_state_events(vec![join_id.clone()])
    .origin_server_ts(next_ts())
    .build()
    .expect("valid event");
    big.state_key = Some("x".repeat(300));
    let err = room.apply_pdu(big, &provider).expect_err("dropped");
    assert!(
        matches!(
            err,
            CoreError::Format(FormatError::FieldTooLong("state_key"))
        ),
        "got {err:?}"
    );
    assert!(!err.is_retryable());
}

#[test]
fn apply_pdu_missing_prev_state_is_retryable_error() {
    // A prev_state_events entry absent from the store is RETRY (missing
    // ancestry), not REJECT — it propagates as a retryable `Err`.
    let (mut room, provider, _create_id, _join_id, room_id) = alice_creates_and_joins(true);
    // A v12 event id (no `:server` suffix) the provider doesn't know.
    let phantom: OwnedEventId = "$WadCIT8wxAK3K7zCT9OmewBHyQFIzTRLo15lobAE3zE"
        .parse()
        .expect("event id");
    let orphan = member_event(
        "@alice:example.org",
        "@bob:example.org",
        "invite",
        vec![phantom],
        &room_id,
    );
    let err = room
        .apply_pdu(orphan, &provider)
        .expect_err("missing ancestry");
    assert!(matches!(
        err,
        CoreError::Reference(ReferenceError::PrevStateNotFound(_))
    ));
    assert!(err.is_retryable());
}

#[test]
fn apply_pdu_stamps_auth_events_that_build_left_empty() {
    // build_local_event leaves auth_events empty; apply_pdu computes and
    // stamps them as the sole authority.
    let (mut room, provider, _create_id, join_id, _room_id) = alice_creates_and_joins(true);
    let built = room
        .build_local_event(
            "@alice:example.org".parse().expect("user"),
            "m.room.message".to_owned(),
            None,
            json!({ "msgtype": "m.text", "body": "hi" }),
            None,
        )
        .expect("build");
    assert!(
        built.auth_events.is_empty(),
        "build_local_event must not set auth_events"
    );

    let effects = room.apply_pdu(built, &provider).expect("accepted");
    let persisted = match effects.as_slice() {
        [Effect::Persist { event }] => event.clone(),
        other => panic!("expected a single Persist, got {other:?}"),
    };
    // v12 excludes the create event from auth_events (the room_id derives
    // from it), so a message auths against the sender's membership only.
    assert_eq!(persisted.auth_events, vec![join_id]);
}

#[test]
fn build_local_member_names_out_of_band_target_membership() {
    // MSC4242 out-of-band events: rescinding an invite to a user whose
    // server is not in the room names the invite in `prev_state_events`,
    // even once later state has moved the heads past it.
    let (mut room, mut provider, _create_id, _join_id, _room_id) = alice_creates_and_joins(true);
    let alice: OwnedUserId = "@alice:example.org".parse().expect("user");
    let mut local = |room: &mut RoomCore, ty: &str, sk: &str, content| {
        let ev = room
            .build_local_event(
                alice.clone(),
                ty.to_owned(),
                Some(sk.to_owned()),
                content,
                None,
            )
            .expect("build");
        let prev_state = ev.prev_state_events.clone();
        (apply_clean(room, &mut provider, ev, ty), prev_state)
    };
    let member = json!({ "membership": "invite" });
    let (remote_invite, _) = local(
        &mut room,
        "m.room.member",
        "@bob:remote.org",
        member.clone(),
    );
    let (local_invite, _) = local(&mut room, "m.room.member", "@carol:example.org", member);
    let (topic, _) = local(&mut room, "m.room.topic", "", json!({ "topic": "t" }));

    let leave = json!({ "membership": "leave" });
    let (_, prev_state) = local(&mut room, "m.room.member", "@bob:remote.org", leave.clone());
    assert_eq!(prev_state, vec![topic.clone(), remote_invite]);

    // example.org is in the room (alice), so carol's change needs no extra
    // reference.
    let (_, prev_state) = local(&mut room, "m.room.member", "@carol:example.org", leave);
    assert!(!prev_state.contains(&local_invite));
}

#[test]
fn build_local_state_event_carries_replaced_content_as_prev_content() {
    let (room, _provider, _create_id, _join_id, _room_id) = alice_creates_and_joins(true);
    let alice = "@alice:example.org";
    let build = |ty: &str, sk: &str, content| {
        let ev = room
            .build_local_event(
                alice.parse().expect("user"),
                ty.to_owned(),
                Some(sk.to_owned()),
                content,
                None,
            )
            .expect("build");
        serde_json::from_str::<serde_json::Value>(ev.raw.get()).expect("raw")
    };

    let rename = build(
        "m.room.member",
        alice,
        json!({ "membership": "join", "displayname": "new" }),
    );
    let join = &room.current_state[&("m.room.member".to_owned(), alice.to_owned())];
    let join_content: serde_json::Value =
        serde_json::from_str(join.content.get()).expect("content");
    assert_eq!(rename["unsigned"]["prev_content"], join_content);

    let topic = build("m.room.topic", "", json!({ "topic": "t" }));
    assert!(topic.get("unsigned").is_none());
}
