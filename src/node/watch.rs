//! Publish applied views and Watch event batches to local watch streams.

use std::sync::Arc;

use tokio::sync::{broadcast, watch};

use crate::watch::{Batch, FeedBytes, FeedState, Subscription};

pub(super) struct Publisher {
    events: broadcast::Sender<Arc<Batch>>,
    state: watch::Sender<FeedState>,
    bytes: FeedBytes,
}

impl Publisher {
    pub(super) fn new(state: FeedState) -> Self {
        Self {
            events: broadcast::channel(crate::watch::FEED_BATCHES).0,
            state: watch::channel(state).0,
            bytes: FeedBytes::new(crate::watch::FEED_BATCHES, crate::watch::FEED_BYTES),
        }
    }

    /// Both receivers start at the same applied view. Later batches follow that view.
    pub(super) fn subscribe(&self) -> Subscription {
        Subscription {
            events: self.events.subscribe(),
            state: self.state.subscribe(),
        }
    }

    /// Publish the view first. A stream that sees a batch can then read its storage rows.
    pub(super) fn publish(&mut self, state: FeedState, batch: Option<Arc<Batch>>) {
        self.state.send_if_modified(|current| {
            let changed = !Arc::ptr_eq(&current.view, &state.view)
                || current.header != state.header
                || current.leader != state.leader;
            if changed {
                *current = state;
            }
            changed
        });
        if let Some(batch) = batch {
            self.bytes.send(&self.events, batch);
        }
    }
}
