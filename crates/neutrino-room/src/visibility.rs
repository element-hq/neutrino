//! History visibility: whether a user or a server may see an event, judged on
//! the room state at that event.
//!
//! "State at an event" is the state after it, resolved from its
//! `prev_state_events` plus its own slot when it is an accepted state event.

use std::collections::HashMap;
use std::sync::Arc;

use neutrino_event::Event;
use ruma::events::room::history_visibility::HistoryVisibility;
use ruma::events::room::member::MembershipState;
use ruma::{OwnedEventId, OwnedServerName, OwnedUserId, ServerName, UserId};

use crate::provider::StateProvider;
use crate::state_res::{StateBeforeCache, state_at_heads};
use crate::{StateMap, StateResError};

const HISTORY_VISIBILITY_TYPE: &str = "m.room.history_visibility";
const HISTORY_VISIBILITY_FIELD: &str = "history_visibility";
const MEMBER_TYPE: &str = "m.room.member";
const MEMBERSHIP_FIELD: &str = "membership";

/// Who an event's visibility is judged for.
#[derive(Clone, Debug)]
pub enum Viewer {
    /// A server, on the state on `side` of each event.
    Server { name: OwnedServerName, side: Side },
    /// A user, on the state after each event. A `peeking` user is judged as
    /// one not joined to the room since the event: `shared` history alone does
    /// not make it visible to them.
    User { id: OwnedUserId, peeking: bool },
}

impl Viewer {
    /// The user `id`, whose current membership is `membership`. A user who
    /// left or was banned is judged as a member, so their caller must not
    /// serve them events from after their departure.
    pub fn for_user(id: OwnedUserId, membership: Option<&MembershipState>) -> Self {
        let peeking = !matches!(
            membership,
            Some(MembershipState::Join | MembershipState::Leave | MembershipState::Ban)
        );
        Self::User { id, peeking }
    }
}

/// Which side of an event the room state is read on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Side {
    /// The state the event follows: for a server, whether it may see the
    /// history leading up to the event.
    Before,
    /// The state including the event itself.
    After,
}

/// A closed scale on which a value ranks by how far it restricts visibility.
trait Restrictiveness: PartialEq + Sized + 'static {
    /// Every value on the scale, least restrictive first.
    const SCALE: &'static [Self];

    fn restrictiveness(&self) -> usize {
        Self::SCALE
            .iter()
            .position(|v| v == self)
            .unwrap_or(Self::SCALE.len())
    }
}

impl Restrictiveness for HistoryVisibility {
    const SCALE: &'static [Self] = &[
        Self::WorldReadable,
        Self::Shared,
        Self::Invited,
        Self::Joined,
    ];
}

impl Restrictiveness for MembershipState {
    const SCALE: &'static [Self] = &[
        Self::Join,
        Self::Invite,
        Self::Knock,
        Self::Leave,
        Self::Ban,
    ];
}

/// The resolved state before every event on one `prev_state_events` set.
struct StateBefore {
    state: StateMap<OwnedEventId>,
    /// The member state keys of `state`, by the server of their user.
    members_by_server: HashMap<OwnedServerName, Vec<String>>,
}

impl StateBefore {
    fn new(state: StateMap<OwnedEventId>) -> Self {
        let mut members_by_server: HashMap<OwnedServerName, Vec<String>> = HashMap::new();
        for (event_type, state_key) in state.keys() {
            if event_type == MEMBER_TYPE
                && let Ok(user) = <&UserId>::try_from(state_key.as_str())
            {
                members_by_server
                    .entry(user.server_name().to_owned())
                    .or_default()
                    .push(state_key.clone());
            }
        }
        Self {
            state,
            members_by_server,
        }
    }
}

/// [`StateBefore`] by the sorted `prev_state_events` it was resolved from.
type StatesByHeads = HashMap<Vec<OwnedEventId>, Arc<StateBefore>>;

/// The room state on either side of one event.
struct StateAt<'e> {
    before: Arc<StateBefore>,
    /// The event itself when it is an accepted state event, filling its own
    /// slot in the state after it.
    own: Option<&'e Event>,
}

impl StateAt<'_> {
    fn own_slot(&self, side: Side, event_type: &str, state_key: &str) -> Option<&Event> {
        self.own.filter(|own| {
            side == Side::After
                && own.event_type == event_type
                && own.state_key.as_deref() == Some(state_key)
        })
    }

    /// The state keys of the member slots on `side` held by users of
    /// `server`. A key may repeat.
    fn members_of(&self, side: Side, server: &ServerName) -> impl Iterator<Item = &str> {
        let own = self
            .own
            .filter(|own| side == Side::After && own.event_type == MEMBER_TYPE)
            .and_then(|own| own.state_key.as_deref())
            .filter(|state_key| {
                <&UserId>::try_from(*state_key).is_ok_and(|user| user.server_name() == server)
            });
        self.before
            .members_by_server
            .get(server)
            .into_iter()
            .flatten()
            .map(String::as_str)
            .chain(own)
    }
}

/// Judges events' visibility against the room state at each event.
///
/// The state before an event is resolved once per distinct
/// `prev_state_events` set, so a batch of events on the same state costs one
/// resolution.
pub struct VisibilityFilter<'p> {
    provider: &'p dyn StateProvider,
    states: StatesByHeads,
    cache: StateBeforeCache,
}

impl<'p> VisibilityFilter<'p> {
    pub fn new(provider: &'p dyn StateProvider) -> Self {
        Self {
            provider,
            states: HashMap::new(),
            cache: StateBeforeCache::new(),
        }
    }

    /// `events` minus those `viewer` may not see, order preserved. An event
    /// whose state references an event the provider does not hold is dropped:
    /// history that cannot be judged is not served.
    pub fn retain_visible(
        &mut self,
        events: Vec<Event>,
        viewer: &Viewer,
    ) -> Result<Vec<Event>, StateResError> {
        let mut visible = Vec::with_capacity(events.len());
        for event in events {
            match self.can_see(&event, viewer) {
                Ok(true) => visible.push(event),
                Ok(false) | Err(StateResError::MissingEvent(_)) => {}
                Err(e @ StateResError::Internal(_)) => return Err(e),
            }
        }
        Ok(visible)
    }

    pub fn can_see(&mut self, event: &Event, viewer: &Viewer) -> Result<bool, StateResError> {
        let at = self.state_at(event)?;
        match viewer {
            Viewer::Server { name, side } => self.server_sees(&at, *side, name),
            Viewer::User { id, peeking } => self.user_sees(&at, id, *peeking),
        }
    }

    /// A server sees an event when the history visibility is neither
    /// `invited` nor `joined`, or when one of its users is joined (or, under
    /// `invited`, invited).
    fn server_sees(
        &self,
        at: &StateAt<'_>,
        side: Side,
        server: &ServerName,
    ) -> Result<bool, StateResError> {
        let visibility = self.history_visibility(at, side)?;
        if !matches!(
            visibility,
            HistoryVisibility::Invited | HistoryVisibility::Joined
        ) {
            return Ok(true);
        }
        for user in at.members_of(side, server) {
            match self.membership(at, side, user)? {
                MembershipState::Join => return Ok(true),
                MembershipState::Invite if visibility == HistoryVisibility::Invited => {
                    return Ok(true);
                }
                _ => {}
            }
        }
        Ok(false)
    }

    /// A user sees an event when the history visibility is `world_readable`,
    /// or `shared` and they are not `peeking`, or when they are joined (or,
    /// under `invited`, invited).
    fn user_sees(
        &self,
        at: &StateAt<'_>,
        user: &UserId,
        peeking: bool,
    ) -> Result<bool, StateResError> {
        let mut visibility = self.history_visibility(at, Side::After)?;
        // A visibility change is seen under the more permissive of its old and
        // new values, so both sides of the boundary see where it moved.
        if at
            .own_slot(Side::After, HISTORY_VISIBILITY_TYPE, "")
            .is_some()
        {
            let previous = self.history_visibility(at, Side::Before)?;
            if previous.restrictiveness() < visibility.restrictiveness() {
                visibility = previous;
            }
        }
        match visibility {
            HistoryVisibility::Invited | HistoryVisibility::Joined => {}
            HistoryVisibility::Shared if peeking => {}
            _ => return Ok(true),
        }

        let mut membership = self.membership(at, Side::After, user.as_str())?;
        if at
            .own_slot(Side::After, MEMBER_TYPE, user.as_str())
            .is_some()
        {
            // A user's own membership change is judged on the more joined of
            // its old and new values. Their leave from a room they were joined
            // or invited to is always shown, so a rejected invite or a
            // departure reaches them whatever the visibility (as Synapse).
            let previous = self.membership(at, Side::Before, user.as_str())?;
            if membership == MembershipState::Leave
                && matches!(previous, MembershipState::Join | MembershipState::Invite)
            {
                return Ok(true);
            }
            if previous.restrictiveness() < membership.restrictiveness() {
                membership = previous;
            }
        }
        if membership == MembershipState::Join {
            return Ok(true);
        }
        Ok(visibility == HistoryVisibility::Invited && membership == MembershipState::Invite)
    }

    fn state_at<'e>(&mut self, event: &'e Event) -> Result<StateAt<'e>, StateResError> {
        let mut heads = event.prev_state_events.clone();
        heads.sort();
        let before = match self.states.get(&heads) {
            Some(state) => state.clone(),
            None => {
                let state = state_at_heads(&heads, self.provider, &mut self.cache)?;
                let state = Arc::new(StateBefore::new(state));
                self.states.insert(heads, state.clone());
                state
            }
        };
        let own = (!event.rejected && event.state_key.is_some()).then_some(event);
        Ok(StateAt { before, own })
    }

    /// A string field of the event holding `(event_type, state_key)` on `side`.
    fn state_field(
        &self,
        at: &StateAt<'_>,
        side: Side,
        event_type: &str,
        state_key: &str,
        field: &str,
    ) -> Result<Option<String>, StateResError> {
        if let Some(own) = at.own_slot(side, event_type, state_key) {
            return Ok(own.content_str(field));
        }
        let Some(id) = at
            .before
            .state
            .get(&(event_type.to_owned(), state_key.to_owned()))
        else {
            return Ok(None);
        };
        let event = self
            .provider
            .get_event(id)?
            .ok_or_else(|| StateResError::MissingEvent(id.clone()))?;
        Ok(event.content_str(field))
    }

    /// The history visibility on `side`; absent or unrecognised reads as
    /// `shared`.
    fn history_visibility(
        &self,
        at: &StateAt<'_>,
        side: Side,
    ) -> Result<HistoryVisibility, StateResError> {
        let value = self.state_field(
            at,
            side,
            HISTORY_VISIBILITY_TYPE,
            "",
            HISTORY_VISIBILITY_FIELD,
        )?;
        Ok(match value.map(|v| HistoryVisibility::from(v.as_str())) {
            Some(
                v @ (HistoryVisibility::WorldReadable
                | HistoryVisibility::Invited
                | HistoryVisibility::Joined),
            ) => v,
            _ => HistoryVisibility::Shared,
        })
    }

    /// `user`'s membership on `side`; absent or unrecognised reads as `leave`.
    fn membership(
        &self,
        at: &StateAt<'_>,
        side: Side,
        user: &str,
    ) -> Result<MembershipState, StateResError> {
        let value = self.state_field(at, side, MEMBER_TYPE, user, MEMBERSHIP_FIELD)?;
        Ok(match value.map(|v| MembershipState::from(v.as_str())) {
            Some(
                m @ (MembershipState::Join
                | MembershipState::Invite
                | MembershipState::Knock
                | MembershipState::Ban),
            ) => m,
            _ => MembershipState::Leave,
        })
    }
}

#[cfg(test)]
mod tests;
