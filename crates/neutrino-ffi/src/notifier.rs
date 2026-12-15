//! Tells the host about events that may deserve a notification for the local
//! user, so a host without push can raise them anyway.
//!
//! Push rules are not evaluated here: the host's client applies them when it
//! resolves the event, and drops whatever should not notify.
//!
//! Invites are reported from the out-of-band memberships `/invite` stores. An
//! invite for a user whose server is in the room is rejected, since that user
//! is joined, so an invite among the room's events is a copy of one already
//! reported, or history a join replays.
//!
//! A remote join applies the room's recent timeline as live events, so it is
//! reported too. The host opens the room as the join completes, which
//! suppresses it.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use neutrino_main::ruma::{OwnedEventId, OwnedRoomId, OwnedUserId, UserId};
use neutrino_main::{Event, EventStore, Membership, OobMembershipStore, StorageError, StreamPos};
use tokio::sync::watch;

/// Receives events that may deserve a notification. Called on the server's
/// only runtime thread, so an implementation must return at once.
#[uniffi::export(with_foreign)]
pub trait NotificationListener: Send + Sync {
    fn on_notifiable_event(&self, room_id: String, event_id: String);
}

pub(crate) type ListenerSlot = Option<Arc<dyn NotificationListener>>;

/// Rows per `events_after` read.
const PAGE: usize = 100;

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Notifiable {
    pub room_id: OwnedRoomId,
    pub event_id: OwnedEventId,
}

pub(crate) struct Notifier<S> {
    store: Arc<S>,
    user_id: OwnedUserId,
    cursor: StreamPos,
    /// Invites already reported, or held when the notifier started.
    seen_invites: HashSet<OwnedEventId>,
}

struct Memberships {
    joined: HashSet<OwnedRoomId>,
    /// The event behind each out-of-band invite the user holds.
    invites: HashMap<OwnedEventId, OwnedRoomId>,
}

impl<S: EventStore + OobMembershipStore> Notifier<S> {
    /// Reports only what arrives after `cursor`, and no invite held now.
    pub(crate) async fn new(
        store: Arc<S>,
        user_id: OwnedUserId,
        cursor: StreamPos,
    ) -> Result<Self, StorageError> {
        let mut notifier = Self {
            store,
            user_id,
            cursor,
            seen_invites: HashSet::new(),
        };
        notifier.seen_invites = notifier.memberships().await?.invites.into_keys().collect();
        Ok(notifier)
    }

    /// Everything that arrived since the last call, in stream order, with new
    /// invites last.
    pub(crate) async fn poll(&mut self) -> Result<Vec<Notifiable>, StorageError> {
        let mut out = Vec::new();
        let mut cursor = self.cursor;
        let Memberships { joined, invites } = self.memberships().await?;
        loop {
            let page = self.store.events_after(cursor, PAGE).await?;
            let full = page.len() == PAGE;
            for (pos, event) in page {
                cursor = pos;
                if self.notifies(&event, &joined) {
                    out.push(Notifiable {
                        room_id: event.room_id,
                        event_id: event.event_id,
                    });
                }
            }
            if !full {
                break;
            }
        }
        for (event_id, room_id) in &invites {
            if !self.seen_invites.contains(event_id) {
                out.push(Notifiable {
                    room_id: room_id.clone(),
                    event_id: event_id.clone(),
                });
            }
        }
        self.cursor = cursor;
        // A re-invite is a new event, so an invite no longer held cannot
        // return.
        self.seen_invites = invites.into_keys().collect();
        Ok(out)
    }

    fn notifies(&self, event: &Event, joined: &HashSet<OwnedRoomId>) -> bool {
        // A room the user has left keeps receiving events from members who
        // have not yet seen the leave.
        event.sender != self.user_id && event.state_key.is_none() && joined.contains(&event.room_id)
    }

    async fn memberships(&self) -> Result<Memberships, StorageError> {
        let rooms = self
            .store
            .resolved_memberships(
                &self.user_id,
                &[Membership::Join, Membership::Invite].into(),
            )
            .await?;
        let mut memberships = Memberships {
            joined: HashSet::new(),
            invites: HashMap::new(),
        };
        for (room_id, membership, out_of_band) in rooms {
            if membership == Membership::Join {
                memberships.joined.insert(room_id);
                continue;
            }
            if !out_of_band {
                continue;
            }
            // A separate read, so the invite may have been replaced since.
            let Some(member) = self
                .store
                .resolved_member_event(&room_id, &self.user_id)
                .await?
            else {
                continue;
            };
            if member.out_of_band && member.membership == Membership::Invite {
                memberships.invites.insert(member.event.event_id, room_id);
            }
        }
        Ok(memberships)
    }
}

/// Feeds `listener` until the store goes away. Waits for the server to resolve
/// its name, since the local user id depends on it, but counts only events
/// persisted after this call.
pub(crate) async fn run<S: EventStore + OobMembershipStore>(
    store: Arc<S>,
    localpart: String,
    mut identity: watch::Receiver<Option<String>>,
    listener: watch::Receiver<ListenerSlot>,
) {
    let mut stream = store.subscribe();
    let cursor = *stream.borrow_and_update();
    let server_name = match identity.wait_for(Option::is_some).await {
        Ok(name) => name.clone().unwrap_or_default(),
        Err(_) => return,
    };
    let user_id = match UserId::parse(format!("@{localpart}:{server_name}")) {
        Ok(user_id) => user_id,
        Err(e) => {
            tracing::error!(error = %e, "notifier: invalid local user id");
            return;
        }
    };
    let mut notifier = match Notifier::new(store, user_id, cursor).await {
        Ok(notifier) => notifier,
        Err(e) => {
            tracing::error!(error = %e, "notifier: failed to start");
            return;
        }
    };
    while stream.changed().await.is_ok() {
        let notifiable = match notifier.poll().await {
            Ok(notifiable) => notifiable,
            Err(e) => {
                // Nothing was consumed, so the next wake retries.
                tracing::warn!(error = %e, "notifier: failed to read new events");
                continue;
            }
        };
        let Some(listener) = listener.borrow().clone() else {
            continue;
        };
        for n in notifiable {
            listener.on_notifiable_event(n.room_id.to_string(), n.event_id.to_string());
        }
    }
}

#[cfg(test)]
mod tests;
