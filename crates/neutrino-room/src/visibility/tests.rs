use std::collections::HashSet;

use neutrino_event::event_builder::EventBuilder;
use ruma::{EventId, OwnedRoomId, event_id, server_name};
use serde_json::{Value, json};

use super::*;
use crate::provider::InMemoryStateProvider;
use crate::test_utils::next_ts;

const RESIDENT: &str = "@resident:hs";

/// A linear room: each event sits on the previous one, and each state
/// event extends a single-branch state DAG.
struct Room {
    provider: InMemoryStateProvider,
    room_id: OwnedRoomId,
    head: OwnedEventId,
    state_head: OwnedEventId,
}

impl Room {
    fn new() -> Self {
        let create = EventBuilder::new(
            RESIDENT.parse().expect("user"),
            "m.room.create".to_owned(),
            neutrino_event::base_version().clone(),
        )
        .state_key(String::new())
        .content(json!({ "room_version": neutrino_event::ROOM_VERSION_ID }))
        .origin_server_ts(next_ts())
        .build()
        .expect("create");
        let mut provider = InMemoryStateProvider::new();
        let (room_id, id) = (create.room_id.clone(), create.event_id.clone());
        provider.insert(Arc::new(create));
        let mut room = Self {
            provider,
            room_id,
            head: id.clone(),
            state_head: id,
        };
        room.member(RESIDENT, "join");
        room
    }

    fn push(
        &mut self,
        sender: &str,
        event_type: &str,
        state_key: Option<&str>,
        content: Value,
    ) -> Event {
        let mut builder = EventBuilder::new(
            sender.parse().expect("user"),
            event_type.to_owned(),
            neutrino_event::base_version().clone(),
        )
        .room_id(self.room_id.clone())
        .content(content)
        .prev_events(vec![self.head.clone()])
        .prev_state_events(vec![self.state_head.clone()])
        .origin_server_ts(next_ts());
        if let Some(state_key) = state_key {
            builder = builder.state_key(state_key.to_owned());
        }
        let event = builder.build().expect("event");
        self.head = event.event_id.clone();
        if state_key.is_some() {
            self.state_head = event.event_id.clone();
        }
        self.provider.insert(Arc::new(event.clone()));
        event
    }

    fn member(&mut self, user: &str, membership: &str) -> Event {
        self.push(
            user,
            MEMBER_TYPE,
            Some(user),
            json!({ "membership": membership }),
        )
    }

    /// `user`'s membership authored by the resident, for invites, kicks and
    /// bans.
    fn member_by_resident(&mut self, user: &str, membership: &str) -> Event {
        self.push(
            RESIDENT,
            MEMBER_TYPE,
            Some(user),
            json!({ "membership": membership }),
        )
    }

    fn visibility(&mut self, visibility: &str) -> Event {
        self.push(
            RESIDENT,
            HISTORY_VISIBILITY_TYPE,
            Some(""),
            json!({ "history_visibility": visibility }),
        )
    }

    fn message(&mut self) -> Event {
        self.push(
            RESIDENT,
            "m.room.message",
            None,
            json!({ "msgtype": "m.text", "body": "hi" }),
        )
    }

    fn visible(&self, events: &[Event], viewer: &Viewer) -> Vec<OwnedEventId> {
        VisibilityFilter::new(&self.provider)
            .retain_visible(events.to_vec(), viewer)
            .expect("filter")
            .into_iter()
            .map(|e| e.event_id)
            .collect()
    }
}

fn ids(events: &[&Event]) -> Vec<OwnedEventId> {
    events.iter().map(|e| e.event_id.clone()).collect()
}

fn user(id: &str) -> Viewer {
    Viewer::User {
        id: id.parse().expect("user"),
        peeking: false,
    }
}

fn peeker(id: &str) -> Viewer {
    Viewer::User {
        id: id.parse().expect("user"),
        peeking: true,
    }
}

fn server(name: &ServerName, side: Side) -> Viewer {
    Viewer::Server {
        name: name.to_owned(),
        side,
    }
}

#[test]
fn server_sees_events_from_its_first_join() {
    let mut room = Room::new();
    room.visibility("joined");
    for i in 0..10 {
        room.member(&format!("@resident{i}:hs"), "join");
    }
    let joins: Vec<Event> = (0..10)
        .map(|i| {
            let server = if i == 5 {
                "test.server"
            } else {
                "other.server"
            };
            room.member(&format!("@user{i}:{server}"), "join")
        })
        .collect();

    let visible = room.visible(&joins, &server(server_name!("test.server"), Side::After));

    assert_eq!(visible, ids(&joins[5..].iter().collect::<Vec<_>>()));
}

#[test]
fn server_sees_invited_history_from_its_users_invite() {
    let mut room = Room::new();
    room.visibility("invited");
    let before = room.message();
    let invite = room.member_by_resident("@guest:remote", "invite");
    let invited = room.message();
    let events = [before, invite, invited];
    let remote = server(server_name!("remote"), Side::After);

    assert_eq!(
        room.visible(&events, &remote),
        ids(&[&events[1], &events[2]])
    );
}

#[test]
fn joined_user_sees_only_events_while_joined() {
    let mut room = Room::new();
    room.visibility("joined");
    let before = room.message();
    let join = room.member("@joiner:hs", "join");
    let during = room.message();
    let leave = room.member("@joiner:hs", "leave");
    let after = room.message();
    let events = [before, join, during, leave, after];

    assert_eq!(
        room.visible(&events, &user("@joiner:hs")),
        ids(&[&events[1], &events[2], &events[3]])
    );
    assert_eq!(
        room.visible(&events, &user(RESIDENT)),
        ids(&events.iter().collect::<Vec<_>>())
    );
}

#[test]
fn invited_visibility_shows_history_from_the_invite() {
    let mut room = Room::new();
    room.visibility("invited");
    let before = room.message();
    let invite = room.member_by_resident("@joiner:hs", "invite");
    let invited = room.message();
    let join = room.member("@joiner:hs", "join");
    let events = [before, invite, invited, join];

    assert_eq!(
        room.visible(&events, &user("@joiner:hs")),
        ids(&[&events[1], &events[2], &events[3]])
    );
}

/// Under `shared`, a peeker sees only what they were joined for, while a
/// non-peeking user sees all of it.
#[test]
fn peeker_does_not_see_shared_history() {
    let mut room = Room::new();
    room.visibility("shared");
    let before = room.message();
    let join = room.member("@leaver:hs", "join");
    let during = room.message();
    let leave = room.member("@leaver:hs", "leave");
    let after = room.message();
    let events = [before, join, during, leave, after];

    assert_eq!(
        room.visible(&events, &peeker("@leaver:hs")),
        ids(&[&events[1], &events[2], &events[3]])
    );
    assert!(room.visible(&events, &peeker("@outsider:hs")).is_empty());
    assert_eq!(
        room.visible(&events, &user("@leaver:hs")),
        ids(&events.iter().collect::<Vec<_>>())
    );
}

#[test]
fn world_readable_history_is_seen_by_peekers_and_servers() {
    let mut room = Room::new();
    room.visibility("world_readable");
    let message = room.message();
    let events = [message];

    assert_eq!(
        room.visible(&events, &peeker("@outsider:hs")),
        ids(&[&events[0]])
    );
    assert_eq!(
        room.visible(&events, &server(server_name!("remote"), Side::After)),
        ids(&[&events[0]])
    );
}

/// The change itself is judged under the more permissive of its old and
/// new values; what follows it, under the new one.
#[test]
fn visibility_change_is_seen_from_the_permissive_side() {
    let mut room = Room::new();
    let change = room.visibility("joined");
    let after = room.message();
    room.member("@joiner:hs", "join");
    let events = [change, after];

    assert_eq!(
        room.visible(&events, &user("@joiner:hs")),
        ids(&[&events[0]])
    );
}

#[test]
fn change_between_explicit_visibilities_is_seen_from_the_permissive_side() {
    let mut room = Room::new();
    room.visibility("invited");
    room.member_by_resident("@guest:hs", "invite");
    let change = room.visibility("joined");
    let after = room.message();
    let events = [change, after];

    assert_eq!(
        room.visible(&events, &user("@guest:hs")),
        ids(&[&events[0]])
    );
}

/// A rejected state event does not fill its own slot, so it is judged on
/// the state before it.
#[test]
fn rejected_visibility_change_is_judged_on_the_state_before_it() {
    let mut room = Room::new();
    room.visibility("joined");
    let mut change = room.visibility("world_readable");
    let viewer = user("@outsider:hs");

    assert_eq!(
        room.visible(std::slice::from_ref(&change), &viewer),
        ids(&[&change])
    );
    change.rejected = true;
    assert!(room.visible(&[change], &viewer).is_empty());
}

#[test]
fn banned_user_sees_their_own_ban() {
    let mut room = Room::new();
    room.visibility("joined");
    room.member("@joiner:hs", "join");
    let ban = room.member_by_resident("@joiner:hs", "ban");
    let after = room.message();
    let events = [ban, after];

    assert_eq!(
        room.visible(&events, &user("@joiner:hs")),
        ids(&[&events[0]])
    );
}

#[test]
fn server_cannot_see_history_before_its_own_join() {
    let mut room = Room::new();
    room.visibility("joined");
    let join = room.member("@joiner:remote", "join");
    let remote = server_name!("remote");
    let mut filter = VisibilityFilter::new(&room.provider);

    assert!(
        filter
            .can_see(&join, &server(remote, Side::After))
            .expect("judge")
    );
    assert!(
        !filter
            .can_see(&join, &server(remote, Side::Before))
            .expect("judge")
    );
}

#[test]
fn event_on_unresolvable_state_is_dropped() {
    let mut room = Room::new();
    room.visibility("joined");
    let mut orphan = room.message();
    orphan.prev_state_events = vec![event_id!("$unheld").to_owned()];

    assert!(room.visible(&[orphan], &user(RESIDENT)).is_empty());
}

/// A provider whose lookup of one event fails as a storage fault.
struct FailingProvider<'p> {
    inner: &'p InMemoryStateProvider,
    failing: OwnedEventId,
}

impl StateProvider for FailingProvider<'_> {
    fn get_event(&self, id: &EventId) -> Result<Option<Arc<Event>>, StateResError> {
        if id == self.failing {
            return Err(StateResError::Internal("lookup failed".to_owned()));
        }
        self.inner.get_event(id)
    }

    fn auth_chain(
        &self,
        seeds: &HashSet<OwnedEventId>,
    ) -> Result<HashSet<OwnedEventId>, StateResError> {
        self.inner.auth_chain(seeds)
    }
}

#[test]
fn storage_fault_is_propagated_rather_than_dropping_the_event() {
    let mut room = Room::new();
    let change = room.visibility("joined");
    let message = room.message();
    let provider = FailingProvider {
        inner: &room.provider,
        failing: change.event_id,
    };

    let judged = VisibilityFilter::new(&provider).retain_visible(vec![message], &user(RESIDENT));

    assert!(matches!(judged, Err(StateResError::Internal(_))));
}
