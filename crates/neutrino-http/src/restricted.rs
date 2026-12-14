//! Restricted joins as this server can judge them: whether a user meets the
//! join rule's allow conditions, and which of our users authorises the join.

use std::sync::Arc;

use neutrino_room::join_authorisation::{AuthoriserChoice, JoinAuthorisation};
use neutrino_store::{StateStore, StorageError};
use ruma::{OwnedUserId, RoomId, ServerName, UserId};

/// This server's answer to a request for a user to join a room.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum JoinVerdict {
    /// The join needs no authoriser.
    Unrestricted,
    /// The user meets an allow condition; the join names this user of ours.
    Authorised(OwnedUserId),
    /// The user meets an allow condition, but the [`AuthoriserChoice`] yields
    /// no member who can invite.
    NoAuthoriser,
    /// No allowed room admits the user: we are in one and the user has joined
    /// none we are in, or the join rule allows no room at all.
    NotAllowed,
    /// We are in none of the allowed rooms, so cannot tell.
    Undecidable,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum JoinVerdictError {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error("room state is unusable: {0}")]
    State(#[from] neutrino_room::StateResError),
}

impl JoinVerdict {
    /// Judge `user`'s join to `room_id` on our current state of it and of
    /// each room its join rule allows, choosing the authoriser by `choice`.
    pub(crate) async fn judge(
        store: &impl StateStore,
        room_id: &RoomId,
        user: &UserId,
        own_server: &ServerName,
        choice: AuthoriserChoice<'_>,
    ) -> Result<Self, JoinVerdictError> {
        let state = store
            .current_room_state(room_id)
            .await?
            .into_iter()
            .map(|(key, event)| (key, Arc::new(event)))
            .collect();
        let (allowed_rooms, authoriser) =
            match JoinAuthorisation::evaluate(room_id, &state, user, choice)? {
                JoinAuthorisation::Unrestricted => return Ok(Self::Unrestricted),
                JoinAuthorisation::Restricted {
                    allowed_rooms,
                    authoriser,
                } => (allowed_rooms, authoriser),
            };
        let mut in_an_allowed_room = false;
        for allowed in &allowed_rooms {
            if !neutrino_engine::reconcile::server_in_room(store, allowed, own_server).await? {
                continue;
            }
            in_an_allowed_room = true;
            let membership = store
                .current_state_event(allowed, "m.room.member", user.as_str())
                .await?
                .and_then(|e| e.content_str("membership"));
            if membership.as_deref() == Some("join") {
                return Ok(authoriser.map_or(Self::NoAuthoriser, Self::Authorised));
            }
        }
        Ok(if in_an_allowed_room || allowed_rooms.is_empty() {
            Self::NotAllowed
        } else {
            Self::Undecidable
        })
    }
}
