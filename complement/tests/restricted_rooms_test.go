package neutrino_tests

import (
	"testing"

	"github.com/tidwall/gjson"

	"github.com/matrix-org/complement"
	"github.com/matrix-org/complement/b"
	"github.com/matrix-org/complement/client"
	"github.com/matrix-org/complement/helpers"
	"github.com/matrix-org/complement/match"
	"github.com/matrix-org/complement/must"
	"github.com/matrix-org/gomatrixserverlib/spec"
)

// Room version 12 variants of upstream's TestRestrictedRoomsRemoteJoinFailOver
// and TestRestrictedRoomsRemoteJoinLocalUser. neutrino creates every room
// under version 12, where a creator holds unlimited power and must not be
// listed in m.room.power_levels, and its rooms default to `invite: 0`.
// TODO: Upstream this. See https://github.com/matrix-org/complement/issues/979
// and https://github.com/matrix-org/complement/issues/978

func restrictedRoomContent(t *testing.T, deployment complement.Deployment, allowedRoom, via string) map[string]interface{} {
	t.Helper()
	return map[string]interface{}{
		"join_rule": "restricted",
		"allow": []map[string]interface{}{
			{
				"type":    "m.room_membership",
				"room_id": allowedRoom,
				"via":     []string{string(deployment.GetFullyQualifiedHomeserverName(t, via))},
			},
		},
	}
}

// Matches a join naming authoriser, so a sync waits past earlier joins.
func joinAuthorisedBy(authoriser string) func(gjson.Result) bool {
	return func(ev gjson.Result) bool {
		return ev.Get("content.join_authorised_via_users_server").Str == authoriser
	}
}

// A resident that cannot authorise a restricted join answers make_join with an
// error, and the joining server fails over to the next resident.
func TestRestrictedRoomsRemoteJoinFailOverV12(t *testing.T) {
	deployment := complement.Deploy(t, 3)
	defer deployment.Destroy(t)
	hs1 := deployment.GetFullyQualifiedHomeserverName(t, "hs1")
	hs2 := deployment.GetFullyQualifiedHomeserverName(t, "hs2")

	alice := deployment.Register(t, "hs1", helpers.RegistrationOpts{})
	allowedRoom := alice.MustCreateRoom(t, map[string]interface{}{"preset": "public_chat"})
	room := alice.MustCreateRoom(t, map[string]interface{}{
		"preset": "public_chat",
		"initial_state": []map[string]interface{}{
			{"type": "m.room.join_rules", "state_key": "", "content": restrictedRoomContent(t, deployment, allowedRoom, "hs1")},
		},
	})
	stateKey := ""
	alice.SendEventSynced(t, room, b.Event{
		Type:     "m.room.power_levels",
		StateKey: &stateKey,
		Content:  map[string]interface{}{"invite": 100},
	})

	bob := deployment.Register(t, "hs2", helpers.RegistrationOpts{})
	bob.MustJoinRoom(t, allowedRoom, []spec.ServerName{hs1})
	bob.MustJoinRoom(t, room, []spec.ServerName{hs1})

	charlie := deployment.Register(t, "hs3", helpers.RegistrationOpts{})
	charlie.MustJoinRoom(t, allowedRoom, []spec.ServerName{hs1})

	// hs2 has no member who can invite.
	must.MatchFailure(t, charlie.JoinRoom(t, room, []spec.ServerName{hs2}))
	charlie.MustJoinRoom(t, room, []spec.ServerName{hs2, hs1})
	bob.MustSyncUntil(t, client.SyncReq{}, client.SyncJoinedTo(charlie.UserID, room, joinAuthorisedBy(alice.UserID)))

	alice.SendEventSynced(t, room, b.Event{
		Type:     "m.room.power_levels",
		StateKey: &stateKey,
		Content: map[string]interface{}{
			"invite": 100,
			"users":  map[string]interface{}{bob.UserID: 100},
		},
	})
	charlie.MustLeaveRoom(t, room)
	alice.MustSyncUntil(t, client.SyncReq{}, client.SyncLeftFrom(charlie.UserID, room))
	bob.MustSyncUntil(t, client.SyncReq{}, client.SyncLeftFrom(charlie.UserID, room))

	// hs2 is in none of the allowed rooms, so cannot judge charlie's join
	// although bob can invite: alice authorises it. Upstream also expects a
	// join via hs2 alone to fail, but hs3 holds a stale copy of the room by
	// now and adds the residents it last knew, hs1 among them.
	bob.MustLeaveRoom(t, allowedRoom)
	charlie.MustJoinRoom(t, room, []spec.ServerName{hs2, hs1})
	bob.MustSyncUntil(t, client.SyncReq{}, client.SyncJoinedTo(charlie.UserID, room, joinAuthorisedBy(alice.UserID)))
}

// A server whose members cannot authorise a restricted join for its own user
// joins through a resident that can.
func TestRestrictedRoomsRemoteJoinLocalUserV12(t *testing.T) {
	deployment := complement.Deploy(t, 2)
	defer deployment.Destroy(t)
	hs1 := deployment.GetFullyQualifiedHomeserverName(t, "hs1")
	hs2 := deployment.GetFullyQualifiedHomeserverName(t, "hs2")

	charlie := deployment.Register(t, "hs2", helpers.RegistrationOpts{})
	allowedRoom := charlie.MustCreateRoom(t, map[string]interface{}{"preset": "public_chat"})
	room := charlie.MustCreateRoom(t, map[string]interface{}{
		"preset": "public_chat",
		"initial_state": []map[string]interface{}{
			{"type": "m.room.join_rules", "state_key": "", "content": restrictedRoomContent(t, deployment, allowedRoom, "hs2")},
			{"type": "m.room.power_levels", "state_key": "", "content": map[string]interface{}{"invite": 50}},
		},
	})

	alice := deployment.Register(t, "hs1", helpers.RegistrationOpts{})
	charlie.MustInviteRoom(t, room, alice.UserID)
	alice.MustJoinRoom(t, room, []spec.ServerName{hs2})

	bob := deployment.Register(t, "hs1", helpers.RegistrationOpts{})
	must.MatchResponse(t, alice.InviteRoom(t, room, bob.UserID), match.HTTPResponse{StatusCode: 403})
	must.MatchFailure(t, bob.JoinRoom(t, room, []spec.ServerName{hs1}))

	bob.MustJoinRoom(t, allowedRoom, []spec.ServerName{hs2})
	bob.MustJoinRoom(t, room, []spec.ServerName{hs1})
	charlie.MustSyncUntil(t, client.SyncReq{}, client.SyncJoinedTo(bob.UserID, room, joinAuthorisedBy(charlie.UserID)))

	// With invite power, hs1 authorises bob's rejoin itself, after hs2 left.
	stateKey := ""
	charlie.SendEventSynced(t, room, b.Event{
		Type:     "m.room.power_levels",
		StateKey: &stateKey,
		Content:  map[string]interface{}{"invite": 0},
	})
	charlie.MustLeaveRoom(t, room)
	alice.MustSyncUntil(t, client.SyncReq{}, client.SyncLeftFrom(charlie.UserID, room))

	bob.MustLeaveRoom(t, room)
	bob.MustJoinRoom(t, room, []spec.ServerName{hs1})
	alice.MustSyncUntil(t, client.SyncReq{}, client.SyncJoinedTo(bob.UserID, room, joinAuthorisedBy(alice.UserID)))
}
