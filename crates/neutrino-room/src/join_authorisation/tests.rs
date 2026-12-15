use neutrino_event::event_builder::EventBuilder;
use ruma::{owned_room_id, server_name};
use serde_json::{Value, json};

use super::*;

const CREATOR: &str = "@creator:hs1";
const MOD: &str = "@mod:hs2";
const MEMBER: &str = "@member:hs2";
const JOINER: &str = "@joiner:hs3";

/// A room's current state, built from events whose DAG pointers are
/// irrelevant to [`JoinAuthorisation::evaluate`].
struct State {
    room_id: OwnedRoomId,
    map: StateMap<Arc<Event>>,
}

impl State {
    fn new() -> Self {
        let create = EventBuilder::new(
            CREATOR.parse().expect("user"),
            "m.room.create".to_owned(),
            neutrino_event::base_version().clone(),
        )
        .state_key(String::new())
        .content(json!({ "room_version": neutrino_event::ROOM_VERSION_ID }))
        .build()
        .expect("create");
        let mut state = Self {
            room_id: create.room_id.clone(),
            map: StateMap::new(),
        };
        state.insert(create);
        state.set(
            CREATOR,
            MEMBER_TYPE,
            CREATOR,
            json!({ "membership": "join" }),
        );
        state
    }

    fn insert(&mut self, event: Event) {
        let key = (
            event.event_type.clone(),
            event.state_key.clone().expect("state event"),
        );
        self.map.insert(key, Arc::new(event));
    }

    fn set(&mut self, sender: &str, event_type: &str, state_key: &str, content: Value) {
        let head = self.map.values().next().expect("create").event_id.clone();
        let event = EventBuilder::new(
            sender.parse().expect("user"),
            event_type.to_owned(),
            neutrino_event::base_version().clone(),
        )
        .room_id(self.room_id.clone())
        .state_key(state_key.to_owned())
        .content(content)
        .prev_events(vec![head.clone()])
        .prev_state_events(vec![head])
        .build()
        .expect("state event");
        self.insert(event);
    }

    fn join(&mut self, user: &str) {
        self.set(user, MEMBER_TYPE, user, json!({ "membership": "join" }));
    }

    fn join_rule(&mut self, content: Value) {
        self.set(CREATOR, JOIN_RULES_TYPE, "", content);
    }

    fn restricted_to(&mut self, rule: &str, room: &RoomId) {
        self.join_rule(json!({
            "join_rule": rule,
            "allow": [{ "type": "m.room_membership", "room_id": room }],
        }));
    }

    fn evaluate(&self, server: &ServerName) -> JoinAuthorisation {
        self.evaluate_choosing(AuthoriserChoice::BestOf(server))
    }

    fn evaluate_choosing(&self, choice: AuthoriserChoice<'_>) -> JoinAuthorisation {
        JoinAuthorisation::evaluate(
            &self.room_id,
            &self.map,
            &JOINER.parse::<OwnedUserId>().expect("user"),
            choice,
        )
        .expect("evaluate")
    }
}

fn user(id: &str) -> OwnedUserId {
    id.parse().expect("user")
}

#[test]
fn public_room_is_unrestricted() {
    let mut state = State::new();
    state.join_rule(json!({ "join_rule": "public" }));
    assert_eq!(
        state.evaluate(server_name!("hs1")),
        JoinAuthorisation::Unrestricted
    );
}

#[test]
fn restricted_room_names_allowed_rooms_and_local_creator() {
    let allowed = owned_room_id!("!allowed:hs1");
    let mut state = State::new();
    state.restricted_to("restricted", &allowed);
    assert_eq!(
        state.evaluate(server_name!("hs1")),
        JoinAuthorisation::Restricted {
            allowed_rooms: vec![allowed],
            authoriser: Some(user(CREATOR)),
        }
    );
}

#[test]
fn knock_restricted_room_is_restricted() {
    let allowed = owned_room_id!("!allowed:hs1");
    let mut state = State::new();
    state.restricted_to("knock_restricted", &allowed);
    assert!(matches!(
        state.evaluate(server_name!("hs1")),
        JoinAuthorisation::Restricted { .. }
    ));
}

#[test]
fn invited_or_joined_user_is_unrestricted() {
    for membership in ["invite", "join"] {
        let mut state = State::new();
        state.restricted_to("restricted", &owned_room_id!("!allowed:hs1"));
        state.set(
            CREATOR,
            MEMBER_TYPE,
            JOINER,
            json!({ "membership": membership }),
        );
        assert_eq!(
            state.evaluate(server_name!("hs1")),
            JoinAuthorisation::Unrestricted,
            "{membership}"
        );
    }
}

#[test]
fn server_without_a_joined_member_has_no_authoriser() {
    let mut state = State::new();
    state.restricted_to("restricted", &owned_room_id!("!allowed:hs1"));
    let JoinAuthorisation::Restricted { authoriser, .. } = state.evaluate(server_name!("hs2"))
    else {
        panic!("restricted");
    };
    assert_eq!(authoriser, None);
}

#[test]
fn authoriser_needs_invite_power() {
    let mut state = State::new();
    state.restricted_to("restricted", &owned_room_id!("!allowed:hs1"));
    state.set(CREATOR, "m.room.power_levels", "", json!({ "invite": 50 }));
    state.join(MEMBER);
    let JoinAuthorisation::Restricted { authoriser, .. } = state.evaluate(server_name!("hs2"))
    else {
        panic!("restricted");
    };
    assert_eq!(authoriser, None);
}

#[test]
fn named_authoriser_is_kept_only_with_invite_power() {
    let mut state = State::new();
    state.restricted_to("restricted", &owned_room_id!("!allowed:hs1"));
    state.set(
        CREATOR,
        "m.room.power_levels",
        "",
        json!({ "invite": 50, "users": { MOD: 50 } }),
    );
    state.join(MOD);
    state.join(MEMBER);
    for (named, expected) in [(MOD, Some(user(MOD))), (MEMBER, None)] {
        let JoinAuthorisation::Restricted { authoriser, .. } =
            state.evaluate_choosing(AuthoriserChoice::Named(&user(named)))
        else {
            panic!("restricted");
        };
        assert_eq!(authoriser, expected, "{named}");
    }
}

#[test]
fn authoriser_must_be_joined() {
    let mut state = State::new();
    state.restricted_to("restricted", &owned_room_id!("!allowed:hs1"));
    state.set(
        CREATOR,
        MEMBER_TYPE,
        MEMBER,
        json!({ "membership": "invite" }),
    );
    let JoinAuthorisation::Restricted { authoriser, .. } = state.evaluate(server_name!("hs2"))
    else {
        panic!("restricted");
    };
    assert_eq!(authoriser, None);
}

#[test]
fn highest_powered_member_authorises() {
    let mut state = State::new();
    state.restricted_to("restricted", &owned_room_id!("!allowed:hs1"));
    state.set(
        CREATOR,
        "m.room.power_levels",
        "",
        json!({ "users": { MOD: 50 } }),
    );
    state.join(MEMBER);
    state.join(MOD);
    let JoinAuthorisation::Restricted { authoriser, .. } = state.evaluate(server_name!("hs2"))
    else {
        panic!("restricted");
    };
    assert_eq!(authoriser, Some(user(MOD)));
}

#[test]
fn invalid_allow_entries_allow_no_room() {
    for allow in [json!(["invalid"]), json!("invalid")] {
        let mut state = State::new();
        state.join_rule(json!({ "join_rule": "restricted", "allow": allow }));
        let JoinAuthorisation::Restricted { allowed_rooms, .. } =
            state.evaluate(server_name!("hs1"))
        else {
            panic!("restricted");
        };
        assert!(allowed_rooms.is_empty(), "{allow}");
    }
}
