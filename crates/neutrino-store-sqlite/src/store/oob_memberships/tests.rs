use std::collections::BTreeSet;

use neutrino_event::Event;
use neutrino_event::event_id::base_version_event_id;
use neutrino_store::{Membership, OobMembershipStore, OobWrite};
use ruma::{RoomId, UserId, room_id, user_id};
use serde_json::value::RawValue;
use serde_json::{Value, json};

use crate::tests::{
    ALICE_ROOM_ID, ALICE_USER_ID, BOB_USER_ID, create_event, member_join, member_leave, store,
};

const VERSION: &str = "org.matrix.msc4242.12";

/// A wire-shaped `m.room.member` event for a *remote* room we don't host,
/// carrying `hashes` (as a signed peer's event would) and, for an invite,
/// the inviting server's `unsigned.invite_room_state`. The `event_id` is
/// the real reference hash of the bytes; storing the whole raw is what
/// preserves `unsigned` across the round trip.
fn remote_member(
    room: &RoomId,
    target: &UserId,
    sender: &UserId,
    membership: &str,
    room_name: &str,
) -> Event {
    let body: Value = json!({
        "type": "m.room.member",
        "room_id": room.as_str(),
        "sender": sender.as_str(),
        "state_key": target.as_str(),
        "origin_server_ts": 1_700_000_000_000u64,
        "content": { "membership": membership },
        // `parse_event` shape-checks `hashes` but never verifies the value
        // (that is `from_wire`'s receipt check) — any string suffices here.
        "hashes": { "sha256": "abcDEF0123456789" },
        "prev_events": [],
        "prev_state_events": [],
        "unsigned": {
            "invite_room_state": [
                { "type": "m.room.name", "state_key": "", "sender": sender.as_str(),
                  "content": { "name": room_name } },
                { "type": "m.room.member", "state_key": sender.as_str(),
                  "sender": sender.as_str(), "content": { "membership": "join" } }
            ]
        }
    });
    let raw = RawValue::from_string(serde_json::to_string(&body).unwrap()).unwrap();
    let event_id = base_version_event_id(&raw).expect("fixture computes event_id");
    let content = serde_json::value::to_raw_value(body.get("content").unwrap()).unwrap();
    Event {
        event_id,
        room_id: room.to_owned(),
        event_type: "m.room.member".to_owned(),
        state_key: Some(target.as_str().to_owned()),
        sender: sender.to_owned(),
        origin_server_ts: 1_700_000_000_000,
        content,
        prev_events: Vec::new(),
        prev_state_events: Vec::new(),
        auth_events: Vec::new(),
        rejected: false,
        soft_failed: false,
        transaction_id: None,
        raw,
    }
}

#[tokio::test]
async fn put_get_remove_roundtrip_preserves_raw() {
    let s = store().await;
    let room = room_id!("!remote:other.example.org");
    let invited = user_id!("@alice:example.com");
    let inviter = user_id!("@bob:other.example.org");
    let ev = remote_member(room, invited, inviter, "invite", "Cool Room");

    assert!(s.get_oob_membership(room, invited).await.unwrap().is_none());

    s.put_oob_membership(room, invited, &ev, VERSION, None)
        .await
        .unwrap();
    let got = s
        .get_oob_membership(room, invited)
        .await
        .unwrap()
        .expect("stored");
    // Raw bytes verbatim ⇒ unsigned.invite_room_state survived the round
    // trip (the property the sync invite path depends on).
    assert_eq!(got.event.raw.get(), ev.raw.get());
    assert_eq!(got.event.event_id, ev.event_id);
    assert_eq!(got.event.state_key.as_deref(), Some(invited.as_str()));
    assert_eq!(got.event.sender, inviter);
    // ts is parsed back from the stored json (no denormalised column), so
    // it must round-trip — the value `bump_stamp_for_invited` ranks on.
    assert_eq!(got.event.origin_server_ts, 1_700_000_000_000);
    assert_eq!(got.membership, Membership::Invite);
    assert_eq!(got.room_version, VERSION);

    s.remove_oob_membership(room, invited, None).await.unwrap();
    assert!(s.get_oob_membership(room, invited).await.unwrap().is_none());
    // Removing a missing pair is a no-op, not an error.
    s.remove_oob_membership(room, invited, None).await.unwrap();
}

// A leave (our rejection) or ban (the inviter's rescission) replaces the
// invite for the same pair, and the listing reports the new membership.
#[tokio::test]
async fn leave_replaces_invite_and_lists_as_leave() {
    let s = store().await;
    let room = room_id!("!remote:other.example.org");
    let alice = user_id!("@alice:example.com");
    let bob = user_id!("@bob:other.example.org");

    s.put_oob_membership(
        room,
        alice,
        &remote_member(room, alice, bob, "invite", "R"),
        VERSION,
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        s.get_oob_membership(room, alice)
            .await
            .unwrap()
            .unwrap()
            .membership,
        Membership::Invite
    );

    let leave = remote_member(room, alice, alice, "leave", "R");
    s.put_oob_membership(room, alice, &leave, VERSION, None)
        .await
        .unwrap();
    let got = s.get_oob_membership(room, alice).await.unwrap().unwrap();
    assert_eq!(got.membership, Membership::Leave);
    assert_eq!(got.event.event_id, leave.event_id);
    // REPLACE, not a second row: the PK is (room_id, state_key), so the
    // resolver can only ever see one stub per pair.
    assert_eq!(
        s.resolved_memberships(
            alice,
            &BTreeSet::from([Membership::Invite, Membership::Leave])
        )
        .await
        .unwrap(),
        vec![(room.to_owned(), Membership::Leave, true)]
    );

    // `join` is in-room state, never out-of-band.
    let err = s
        .put_oob_membership(
            room,
            alice,
            &remote_member(room, alice, alice, "join", "R"),
            VERSION,
            None,
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err, neutrino_store::StorageError::InvalidInput(_)),
        "{err:?}"
    );
}

// ---- ordering between the two membership tables -----------------------

/// Neither table wins by default: whichever row was learned later does.
/// These four cases are the whole rule.
#[tokio::test]
async fn resolved_member_event_picks_the_newer_of_the_two_tables() {
    use neutrino_store::{EventStore, RoomStore};

    // Only a stub.
    let s = store().await;
    let remote = ruma::room_id!("!remote:other.example.org");
    let invite = remote_member(remote, *BOB_USER_ID, *ALICE_USER_ID, "invite", "R");
    s.put_oob_membership(remote, *BOB_USER_ID, &invite, VERSION, None)
        .await
        .unwrap();
    let got = s
        .resolved_member_event(remote, *BOB_USER_ID)
        .await
        .unwrap()
        .expect("stub alone wins");
    assert!(got.out_of_band);
    assert_eq!(got.membership, Membership::Invite);

    // Only an in-room event.
    let s = store().await;
    s.create_room(
        &create_event(*ALICE_ROOM_ID, *ALICE_USER_ID),
        &[member_join(*ALICE_ROOM_ID, *BOB_USER_ID)],
    )
    .await
    .unwrap();
    let got = s
        .resolved_member_event(*ALICE_ROOM_ID, *BOB_USER_ID)
        .await
        .unwrap()
        .expect("in-room alone wins");
    assert!(!got.out_of_band);
    assert_eq!(got.membership, Membership::Join);

    // In-room first, stub after — the F3 shape: a re-invite to a room we
    // left must beat the stale in-room leave.
    let s = store().await;
    s.create_room(
        &create_event(*ALICE_ROOM_ID, *ALICE_USER_ID),
        &[member_leave(*ALICE_ROOM_ID, *BOB_USER_ID)],
    )
    .await
    .unwrap();
    let invite = remote_member(*ALICE_ROOM_ID, *BOB_USER_ID, *ALICE_USER_ID, "invite", "R");
    s.put_oob_membership(*ALICE_ROOM_ID, *BOB_USER_ID, &invite, VERSION, None)
        .await
        .unwrap();
    let got = s
        .resolved_member_event(*ALICE_ROOM_ID, *BOB_USER_ID)
        .await
        .unwrap()
        .expect("resolved");
    assert!(
        got.out_of_band,
        "the later stub wins over a stale in-room leave"
    );
    assert_eq!(got.membership, Membership::Invite);

    // Stub first, in-room event after — the reverse: a dead stub must not
    // resurrect once the room's own state moves on.
    let s = store().await;
    s.create_room(&create_event(*ALICE_ROOM_ID, *ALICE_USER_ID), &[])
        .await
        .unwrap();
    let invite = remote_member(*ALICE_ROOM_ID, *BOB_USER_ID, *ALICE_USER_ID, "invite", "R");
    s.put_oob_membership(*ALICE_ROOM_ID, *BOB_USER_ID, &invite, VERSION, None)
        .await
        .unwrap();
    s.persist_event(&member_join(*ALICE_ROOM_ID, *BOB_USER_ID), &[])
        .await
        .unwrap();
    let got = s
        .resolved_member_event(*ALICE_ROOM_ID, *BOB_USER_ID)
        .await
        .unwrap()
        .expect("resolved");
    assert!(
        !got.out_of_band,
        "the later in-room event wins over the stub"
    );
    assert_eq!(got.membership, Membership::Join);
}

/// A stub must not be written once a user on the stub user's server is
/// joined: the write is refused rather than stamped with a watermark that
/// ties the join and wins.
#[tokio::test]
async fn put_is_refused_while_a_same_server_user_is_joined() {
    use neutrino_store::{EventStore, RoomStore};

    let s = store().await;
    let carol = user_id!("@carol:other.example.org");
    s.create_room(
        &create_event(*ALICE_ROOM_ID, carol),
        &[member_join(*ALICE_ROOM_ID, carol)],
    )
    .await
    .unwrap();
    let invite = remote_member(*ALICE_ROOM_ID, *BOB_USER_ID, carol, "invite", "R");
    assert_eq!(
        s.put_oob_membership(*ALICE_ROOM_ID, *BOB_USER_ID, &invite, VERSION, None)
            .await
            .unwrap(),
        OobWrite::Written,
        "a remote user's join does not put this server in the room"
    );

    s.persist_event(&member_join(*ALICE_ROOM_ID, *ALICE_USER_ID), &[])
        .await
        .unwrap();
    let rescind = remote_member(*ALICE_ROOM_ID, *BOB_USER_ID, carol, "leave", "R");
    assert_eq!(
        s.put_oob_membership(*ALICE_ROOM_ID, *BOB_USER_ID, &rescind, VERSION, None)
            .await
            .unwrap(),
        OobWrite::ServerJoined
    );
    let held = s
        .get_oob_membership(*ALICE_ROOM_ID, *BOB_USER_ID)
        .await
        .unwrap()
        .expect("earlier stub kept");
    assert_eq!(held.event.event_id, invite.event_id);
}

/// A write naming the stub it replaces is refused once that stub has been
/// replaced: a rescission or decline of the first invite must not clobber
/// a re-invite that landed meanwhile.
#[tokio::test]
async fn put_naming_a_replaced_stub_is_refused() {
    let s = store().await;
    let room = room_id!("!remote:other.example.org");
    let inviter = user_id!("@bob:other.example.org");
    let reinviter = user_id!("@dave:other.example.org");
    let first = remote_member(room, *ALICE_USER_ID, inviter, "invite", "first");
    let second = remote_member(room, *ALICE_USER_ID, reinviter, "invite", "second");
    let leave = remote_member(room, *ALICE_USER_ID, inviter, "leave", "R");

    assert_eq!(
        s.put_oob_membership(room, *ALICE_USER_ID, &leave, VERSION, Some(&first.event_id))
            .await
            .unwrap(),
        OobWrite::Superseded,
        "no row is not the named row"
    );
    s.put_oob_membership(room, *ALICE_USER_ID, &first, VERSION, None)
        .await
        .unwrap();
    s.put_oob_membership(room, *ALICE_USER_ID, &second, VERSION, None)
        .await
        .unwrap();
    assert_eq!(
        s.put_oob_membership(room, *ALICE_USER_ID, &leave, VERSION, Some(&first.event_id))
            .await
            .unwrap(),
        OobWrite::Superseded
    );
    let held = s.get_oob_membership(room, *ALICE_USER_ID).await.unwrap();
    assert_eq!(held.expect("kept").event.event_id, second.event_id);

    assert_eq!(
        s.put_oob_membership(
            room,
            *ALICE_USER_ID,
            &leave,
            VERSION,
            Some(&second.event_id)
        )
        .await
        .unwrap(),
        OobWrite::Written
    );
    let held = s.get_oob_membership(room, *ALICE_USER_ID).await.unwrap();
    assert_eq!(held.expect("replaced").event.event_id, leave.event_id);
}

#[tokio::test]
async fn remove_naming_a_replaced_stub_keeps_the_newer_one() {
    let s = store().await;
    let room = room_id!("!remote:other.example.org");
    let inviter = user_id!("@bob:other.example.org");
    let reinviter = user_id!("@dave:other.example.org");
    let first = remote_member(room, *ALICE_USER_ID, inviter, "invite", "first");
    let second = remote_member(room, *ALICE_USER_ID, reinviter, "invite", "second");
    s.put_oob_membership(room, *ALICE_USER_ID, &second, VERSION, None)
        .await
        .unwrap();

    s.remove_oob_membership(room, *ALICE_USER_ID, Some(&first.event_id))
        .await
        .unwrap();
    assert!(
        s.get_oob_membership(room, *ALICE_USER_ID)
            .await
            .unwrap()
            .is_some()
    );

    s.remove_oob_membership(room, *ALICE_USER_ID, Some(&second.event_id))
        .await
        .unwrap();
    assert!(
        s.get_oob_membership(room, *ALICE_USER_ID)
            .await
            .unwrap()
            .is_none()
    );
}

/// The bulk form must agree with the point form, emit exactly one row per
/// room when both tables hold one, and filter on the winner.
#[tokio::test]
async fn resolved_memberships_matches_point_resolver_one_row_per_room() {
    use neutrino_store::RoomStore;

    let s = store().await;
    s.create_room(
        &create_event(*ALICE_ROOM_ID, *ALICE_USER_ID),
        &[member_leave(*ALICE_ROOM_ID, *BOB_USER_ID)],
    )
    .await
    .unwrap();
    let invite = remote_member(*ALICE_ROOM_ID, *BOB_USER_ID, *ALICE_USER_ID, "invite", "R");
    s.put_oob_membership(*ALICE_ROOM_ID, *BOB_USER_ID, &invite, VERSION, None)
        .await
        .unwrap();

    let wanted = BTreeSet::from([
        Membership::Join,
        Membership::Invite,
        Membership::Knock,
        Membership::Leave,
        Membership::Ban,
    ]);
    let rows = s.resolved_memberships(*BOB_USER_ID, &wanted).await.unwrap();
    let point = s
        .resolved_member_event(*ALICE_ROOM_ID, *BOB_USER_ID)
        .await
        .unwrap()
        .expect("resolved");
    assert_eq!(
        rows,
        vec![(
            ALICE_ROOM_ID.to_owned(),
            point.membership,
            point.out_of_band
        )]
    );
    assert_eq!(rows[0].1, Membership::Invite);
    assert!(rows[0].2, "out_of_band");

    // Asking only for `leave` must not surface the room via the losing
    // in-room row.
    assert!(
        s.resolved_memberships(*BOB_USER_ID, &BTreeSet::from([Membership::Leave]))
            .await
            .unwrap()
            .is_empty()
    );
}

/// Persisting a member event that becomes current state drops the stub it
/// superseded — hygiene, so the table and the per-sync scan stay bounded.
#[tokio::test]
async fn persisting_a_superseding_member_event_prunes_the_stub() {
    use neutrino_store::{EventStore, RoomStore};

    let s = store().await;
    s.create_room(&create_event(*ALICE_ROOM_ID, *ALICE_USER_ID), &[])
        .await
        .unwrap();
    let invite = remote_member(*ALICE_ROOM_ID, *BOB_USER_ID, *ALICE_USER_ID, "invite", "R");
    s.put_oob_membership(*ALICE_ROOM_ID, *BOB_USER_ID, &invite, VERSION, None)
        .await
        .unwrap();
    assert!(
        s.get_oob_membership(*ALICE_ROOM_ID, *BOB_USER_ID)
            .await
            .unwrap()
            .is_some()
    );

    s.persist_event(&member_join(*ALICE_ROOM_ID, *BOB_USER_ID), &[])
        .await
        .unwrap();
    assert!(
        s.get_oob_membership(*ALICE_ROOM_ID, *BOB_USER_ID)
            .await
            .unwrap()
            .is_none(),
        "the superseded stub is pruned"
    );
}

/// The rule is per-(room, user), not per-room or per-server: two users in
/// one room can have different winners at the same time. This is what
/// makes the multi-user case unremarkable — a predicate keyed on the
/// server's presence in the room (`server_in_room`) cannot express it,
/// because the server is equally present for both users.
#[tokio::test]
async fn resolution_is_per_user_not_per_room() {
    use neutrino_store::{EventStore, RoomStore};

    let s = store().await;
    let dave = user_id!("@dave:other.example.org");
    s.create_room(
        &create_event(*ALICE_ROOM_ID, dave),
        &[member_join(*ALICE_ROOM_ID, dave)],
    )
    .await
    .unwrap();

    // Carol: in-room leave first, then a stub — the stub wins.
    let carol = user_id!("@carol:example.com");
    s.persist_event(&member_leave(*ALICE_ROOM_ID, carol), &[])
        .await
        .unwrap();
    let carol_invite = remote_member(*ALICE_ROOM_ID, carol, dave, "invite", "R");
    s.put_oob_membership(*ALICE_ROOM_ID, carol, &carol_invite, VERSION, None)
        .await
        .unwrap();

    // Bob: stub first, then an in-room join — in-room wins.
    let bob_invite = remote_member(*ALICE_ROOM_ID, *BOB_USER_ID, dave, "invite", "R");
    s.put_oob_membership(*ALICE_ROOM_ID, *BOB_USER_ID, &bob_invite, VERSION, None)
        .await
        .unwrap();
    s.persist_event(&member_join(*ALICE_ROOM_ID, *BOB_USER_ID), &[])
        .await
        .unwrap();

    let bob = s
        .resolved_member_event(*ALICE_ROOM_ID, *BOB_USER_ID)
        .await
        .unwrap()
        .expect("bob resolved");
    assert!(!bob.out_of_band, "bob's in-room join is the newer fact");
    assert_eq!(bob.membership, Membership::Join);

    let got = s
        .resolved_member_event(*ALICE_ROOM_ID, carol)
        .await
        .unwrap()
        .expect("carol resolved");
    assert!(got.out_of_band, "carol's stub is the newer fact");
    assert_eq!(got.membership, Membership::Invite);
}

/// The reverse: a stub newer than the room's current state survives the
/// prune, or the prune would be the F3 bug with extra steps.
#[tokio::test]
async fn prune_keeps_a_stub_newer_than_current_state() {
    use neutrino_store::{EventStore, RoomStore};

    let s = store().await;
    s.create_room(
        &create_event(*ALICE_ROOM_ID, *ALICE_USER_ID),
        &[member_leave(*ALICE_ROOM_ID, *BOB_USER_ID)],
    )
    .await
    .unwrap();
    let invite = remote_member(*ALICE_ROOM_ID, *BOB_USER_ID, *ALICE_USER_ID, "invite", "R");
    s.put_oob_membership(*ALICE_ROOM_ID, *BOB_USER_ID, &invite, VERSION, None)
        .await
        .unwrap();

    // An unrelated event in the same room runs the prune.
    s.persist_event(&member_join(*ALICE_ROOM_ID, *ALICE_USER_ID), &[])
        .await
        .unwrap();
    assert!(
        s.get_oob_membership(*ALICE_ROOM_ID, *BOB_USER_ID)
            .await
            .unwrap()
            .is_some(),
        "a stub newer than the user's current-state member event survives"
    );
}
