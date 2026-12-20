//! Atomically registers subscribers and fans out ordered publications.

use std::{
    num::NonZeroUsize,
    sync::{Arc, Mutex},
};

use serde::Serialize;
use thiserror::Error;
use tokio::sync::{Semaphore, mpsc};
use tokio_util::sync::CancellationToken;

use crate::Publisher;

/// Shares a typed publisher and its bounded subscriber queues.
pub struct SharedPublisher<V> {
    /// Serializes registration with publication, never with socket I/O.
    inner: Arc<Mutex<Inner<V>>>,
}

impl<V> Clone for SharedPublisher<V> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

/// Owns publication state and subscriber lifetimes.
struct Inner<V> {
    /// Computes snapshots and patches.
    core: Publisher<V>,
    /// Tracks active subscriber queues.
    subscribers: Vec<Subscriber>,
    /// Bounds each subscriber's backlog.
    capacity: NonZeroUsize,
    /// Prevents subscriptions and publications after shutdown.
    closed: bool,
}

impl<V> Inner<V> {
    /// Terminates delivery without relying on the retained publication state.
    fn close(&mut self) {
        self.closed = true;
        for subscriber in self.subscribers.drain(..) {
            subscriber.closed.cancel();
        }
    }
}

impl<V> Drop for Inner<V> {
    fn drop(&mut self) {
        self.close();
    }
}

/// Tracks one consumer without retaining its receiving endpoint.
struct Subscriber {
    /// Carries ordered patches without blocking publication.
    updates: mpsc::Sender<Arc<str>>,
    /// Interrupts delivery immediately when a queue overflows or closes.
    closed: CancellationToken,
}

/// Provides an initial snapshot followed by a gap-free stream of patches.
pub struct Subscription {
    /// Shares the full view captured at registration.
    pub snapshot: Arc<str>,
    /// Signals shutdown or eviction independently of queued patches.
    pub closed: CancellationToken,
    /// Receives patches published after registration.
    pub(crate) updates: mpsc::Receiver<Arc<str>>,
}

impl Subscription {
    /// Receives the next patch, discarding queued data after eviction.
    pub async fn recv(&mut self) -> Option<Arc<str>> {
        tokio::select! {
            biased;
            _ = self.closed.cancelled() => None,
            patch = self.updates.recv() => patch,
        }
    }
}

/// Reports publication or lifecycle failures without changing the retained view.
#[derive(Debug, Error)]
pub enum Error {
    /// Serialization failed before committing a publication.
    #[error("view encoding failed")]
    Encoding(#[source] serde_json::Error),
    /// The requested backlog exceeds Tokio's channel capacity limit.
    #[error("subscriber capacity exceeds the channel limit")]
    InvalidCapacity,
    /// The publisher no longer accepts work.
    #[error("view publisher is closed")]
    Closed,
    /// A previous panic invalidated the shared publisher.
    #[error("view publisher lock is poisoned")]
    Poisoned,
}

impl<V: Serialize> SharedPublisher<V> {
    /// Creates a publisher with bounded subscriber queues.
    pub fn new(initial: &V) -> Result<Self, Error> {
        Self::with_capacity(initial, NonZeroUsize::new(128).expect("positive capacity"))
    }

    /// Sets the backlog per subscriber, up to [`Semaphore::MAX_PERMITS`].
    pub fn with_capacity(initial: &V, capacity: NonZeroUsize) -> Result<Self, Error> {
        if capacity.get() > Semaphore::MAX_PERMITS {
            return Err(Error::InvalidCapacity);
        }
        Ok(Self {
            inner: Arc::new(Mutex::new(Inner {
                core: Publisher::new(initial).map_err(Error::Encoding)?,
                subscribers: Vec::new(),
                capacity,
                closed: false,
            })),
        })
    }

    /// Captures a snapshot and registers for subsequent patches atomically.
    pub fn subscribe(&self) -> Result<Subscription, Error> {
        let mut inner = self.inner.lock().map_err(|_| Error::Poisoned)?;
        if inner.closed {
            return Err(Error::Closed);
        }
        inner.subscribers.retain(|s| !s.updates.is_closed());
        let (sender, updates) = mpsc::channel(inner.capacity.get());
        let closed = CancellationToken::new();
        inner.subscribers.push(Subscriber {
            updates: sender,
            closed: closed.clone(),
        });
        Ok(Subscription {
            snapshot: inner.core.snapshot(),
            closed,
            updates,
        })
    }

    /// Publishes without waiting for consumers, evicting those that fall behind.
    ///
    /// Views serialize outside the lock and commit in lock acquisition order.
    pub fn publish(&self, view: &V) -> Result<(), Error> {
        let state = serde_json::to_value(view);
        let mut inner = self.inner.lock().map_err(|_| Error::Poisoned)?;
        if inner.closed {
            return Err(Error::Closed);
        }
        let state = state.map_err(Error::Encoding)?;
        let Some(patch) = inner.core.publish_value(state).map_err(Error::Encoding)? else {
            return Ok(());
        };
        inner.subscribers.retain(|subscriber| {
            if subscriber.updates.try_send(Arc::clone(&patch)).is_ok() {
                true
            } else {
                subscriber.closed.cancel();
                false
            }
        });
        Ok(())
    }

    /// Interrupts current consumers and rejects subsequent operations.
    ///
    /// Cancels subscribers even when returning [`Error::Poisoned`].
    pub fn close(&self) -> Result<(), Error> {
        let (mut inner, result) = match self.inner.lock() {
            Ok(inner) => (inner, Ok(())),
            Err(error) => (error.into_inner(), Err(Error::Poisoned)),
        };
        inner.close();
        result
    }
}

#[cfg(test)]
mod tests {
    use std::{num::NonZeroUsize, panic::catch_unwind, sync::Arc};

    use serde::{Serialize, Serializer};
    use serde_json::{Value, json};

    use super::{Error, SharedPublisher};

    /// Closes the publisher from within serialization when supplied.
    struct Reentrant(Option<SharedPublisher<Self>>);

    impl Serialize for Reentrant {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            if let Some(publisher) = &self.0 {
                // Fail rather than deadlock if serialization holds the lock.
                assert!(publisher.inner.try_lock().is_ok());
                publisher.close().expect("reentrant close");
            }
            serializer.serialize_bool(self.0.is_some())
        }
    }

    /// Honors shutdown during serialization before committing a new view.
    #[test]
    fn serialization_can_close_publisher() {
        let publisher = SharedPublisher::new(&Reentrant(None)).expect("publisher");
        let result = publisher.publish(&Reentrant(Some(publisher.clone())));
        assert!(matches!(result, Err(Error::Closed)));
        let inner = publisher.inner.lock().expect("lock");
        assert_eq!(&*inner.core.snapshot(), "false");
    }

    /// Cancels queued delivery on shutdown without clearing lock poisoning.
    #[tokio::test]
    async fn close_terminates_poisoned_publisher() {
        let publisher = SharedPublisher::new(&0).expect("publisher");
        let mut subscriber = publisher.subscribe().expect("subscribe");
        publisher.publish(&1).expect("queue patch");
        let panic = catch_unwind(|| {
            let _guard = publisher.inner.lock().expect("lock");
            panic!("poison publisher");
        });
        assert!(panic.is_err());
        assert!(matches!(publisher.close(), Err(Error::Poisoned)));
        assert!(subscriber.closed.is_cancelled());
        assert!(subscriber.recv().await.is_none());
        assert!(matches!(publisher.publish(&2), Err(Error::Poisoned)));
        assert!(matches!(publisher.subscribe(), Err(Error::Poisoned)));
    }

    /// Preserves ordered replicas and disconnects only lagging consumers.
    #[tokio::test]
    async fn replicates_and_bounds_backlogs() {
        let publisher =
            SharedPublisher::with_capacity(&json!(0), NonZeroUsize::new(1).expect("capacity"))
                .expect("publisher");
        let mut fast = publisher.subscribe().expect("subscribe");
        let mut slow = publisher.subscribe().expect("subscribe");
        assert!(Arc::ptr_eq(&fast.snapshot, &slow.snapshot));
        let mut replica: Value = serde_json::from_str(&fast.snapshot).expect("snapshot");
        for value in [1, 2] {
            publisher.publish(&json!(value)).expect("publish");
            let patch = fast.recv().await.expect("patch");
            json_patch::patch(
                &mut replica,
                &serde_json::from_str::<json_patch::Patch>(&patch).expect("decode"),
            )
            .expect("apply");
            assert_eq!(replica, json!(value));
        }
        assert!(slow.recv().await.is_none());
        let late = publisher.subscribe().expect("resubscribe");
        assert_eq!(&*late.snapshot, "2");
        publisher.publish(&json!(2)).expect("unchanged");
        assert!(fast.updates.try_recv().is_err());
        publisher.close().expect("close");
        assert!(fast.recv().await.is_none());
        assert!(matches!(publisher.subscribe(), Err(Error::Closed)));
        assert!(matches!(publisher.publish(&json!(3)), Err(Error::Closed)));
    }
}
