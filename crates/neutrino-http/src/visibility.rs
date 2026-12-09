//! History-visibility filtering of the events a read path serves.

use std::future::Future;

use neutrino_room::visibility::{Viewer, VisibilityFilter};
use neutrino_store::{Event, StorageError, WithStateProvider};

pub(crate) trait VisibleEvents: WithStateProvider {
    /// `events` minus those `viewer` may not see, order preserved.
    fn visible_to(
        &self,
        viewer: Viewer,
        events: Vec<Event>,
    ) -> impl Future<Output = Result<Vec<Event>, StorageError>> + Send {
        let judged = self.with_state_provider(move |provider| {
            VisibilityFilter::new(provider).retain_visible(events, &viewer)
        });
        async move {
            judged
                .await?
                .map_err(|e| StorageError::Internal(e.to_string()))
        }
    }
}

impl<T: WithStateProvider> VisibleEvents for T {}
