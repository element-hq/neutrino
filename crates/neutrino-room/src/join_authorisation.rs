//! Restricted joins: which rooms' membership admits a user under a
//! `restricted` or `knock_restricted` join rule, and which member of a server
//! may authorise the join (`join_authorised_via_users_server`, auth rule
//! 5.3.5).

use std::sync::Arc;

use ruma::events::room::join_rules::{AllowRule, JoinRule, RoomJoinRulesEventContent};
use ruma::{OwnedRoomId, OwnedUserId, RoomId, ServerName, UserId};

use crate::auth_rules::AuthContext;
use crate::provider::InMemoryStateProvider;
use crate::{Event, StateMap, StateResError};

const MEMBER_TYPE: &str = "m.room.member";
const JOIN_RULES_TYPE: &str = "m.room.join_rules";
const JOIN: &str = "join";
const INVITE: &str = "invite";

/// What a user's join to a room needs, judged on the room's current state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum JoinAuthorisation {
    /// The join needs no authorising user: the join rule is not restricted,
    /// or the user is already invited or joined.
    Unrestricted,
    /// The user must be joined to one of `allowed_rooms`, and the join must
    /// name an `authoriser`. `authoriser` is `None` when the
    /// [`AuthoriserChoice`] yields no member who can invite.
    Restricted {
        allowed_rooms: Vec<OwnedRoomId>,
        authoriser: Option<OwnedUserId>,
    },
}

/// Which user a restricted join names as its authoriser.
#[derive(Clone, Copy, Debug)]
pub enum AuthoriserChoice<'a> {
    /// The highest-powered joined member of this server who can invite, ties
    /// broken by user id, so repeated evaluations agree.
    BestOf(&'a ServerName),
    /// This user, when they can invite.
    Named(&'a UserId),
}

impl JoinAuthorisation {
    /// Judge `user`'s join to `room_id` on `state`, choosing the authoriser by
    /// `choice`.
    pub fn evaluate(
        room_id: &RoomId,
        state: &StateMap<Arc<Event>>,
        user: &UserId,
        choice: AuthoriserChoice<'_>,
    ) -> Result<Self, StateResError> {
        let ctx = AuthContext::new(room_id, state, &InMemoryStateProvider::new())?;
        if !matches!(ctx.join_rule().as_str(), "restricted" | "knock_restricted") {
            return Ok(Self::Unrestricted);
        }
        if matches!(ctx.membership(user).as_deref(), Some(JOIN | INVITE)) {
            return Ok(Self::Unrestricted);
        }
        let authoriser = match choice {
            AuthoriserChoice::BestOf(server) => state
                .iter()
                .filter(|((ty, _), _)| ty == MEMBER_TYPE)
                .filter_map(|((_, key), _)| key.parse::<OwnedUserId>().ok())
                .filter(|member| member.server_name() == server)
                .filter(|member| ctx.can_authorise_join(member))
                .max_by(|a, b| {
                    ctx.user_power(a)
                        .cmp(&ctx.user_power(b))
                        .then_with(|| b.cmp(a))
                }),
            AuthoriserChoice::Named(named) => {
                ctx.can_authorise_join(named).then(|| named.to_owned())
            }
        };
        Ok(Self::Restricted {
            allowed_rooms: allowed_rooms(state),
            authoriser,
        })
    }
}

/// The rooms named by the current join rule's `m.room_membership` allow
/// entries. Content that does not parse as a restricted join rule allows no
/// room, which leaves invites as the only way in.
fn allowed_rooms(state: &StateMap<Arc<Event>>) -> Vec<OwnedRoomId> {
    let Some(event) = state.get(&(JOIN_RULES_TYPE.to_owned(), String::new())) else {
        return Vec::new();
    };
    let Ok(content) = serde_json::from_str::<RoomJoinRulesEventContent>(event.content.get()) else {
        return Vec::new();
    };
    let allow = match content.join_rule {
        JoinRule::Restricted(r) | JoinRule::KnockRestricted(r) => r.allow,
        _ => return Vec::new(),
    };
    allow
        .into_iter()
        .filter_map(|rule| match rule {
            AllowRule::RoomMembership(m) => Some(m.room_id),
            _ => None,
        })
        .collect()
}

#[cfg(test)]
mod tests;
