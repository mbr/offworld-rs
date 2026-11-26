//! Computes shared snapshots and RFC 6902 patches without performing I/O.

use std::{marker::PhantomData, sync::Arc};

use serde::Serialize;
use serde_json::Value;

pub mod cadence;
pub mod delivery;
pub mod websocket;

/// Retains one typed view's encoded snapshot and JSON diff base.
#[derive(Debug)]
pub struct ViewPublisher<V> {
    /// Holds the last successfully published JSON model.
    state: Value,
    /// Shares the encoded snapshot without copying it per subscriber.
    snapshot: Arc<str>,
    /// Restricts publications to the selected view type.
    view_type: PhantomData<fn() -> V>,
}

impl<V: Serialize> ViewPublisher<V> {
    /// Encodes the initial view before accepting publications.
    pub fn new(view: &V) -> Result<Self, serde_json::Error> {
        let state = serde_json::to_value(view)?;
        let snapshot = serde_json::to_string(&state)?.into();
        Ok(Self {
            state,
            snapshot,
            view_type: PhantomData,
        })
    }

    /// Returns the current complete snapshot.
    pub fn snapshot(&self) -> Arc<str> {
        Arc::clone(&self.snapshot)
    }

    /// Returns a patch when changed, leaving state untouched on encoding failure.
    pub fn publish(&mut self, view: &V) -> Result<Option<Arc<str>>, serde_json::Error> {
        let state = serde_json::to_value(view)?;
        let patch = json_patch::diff(&self.state, &state);
        if patch.0.is_empty() {
            return Ok(None);
        }
        let snapshot = serde_json::to_string(&state)?.into();
        let patch = serde_json::to_string(&patch)?.into();
        self.state = state;
        self.snapshot = snapshot;
        Ok(Some(patch))
    }
}

#[cfg(test)]
mod tests {
    use serde::Serialize;
    use serde_json::{Value, json};

    use super::ViewPublisher;

    /// Reconstructs successive views including removals and array changes.
    #[test]
    fn patches_reconstruct_snapshots() {
        let initial = json!({"items": [1, 2], "removed": true});
        let mut publisher = ViewPublisher::new(&initial).expect("initial view");
        let mut replica: Value = serde_json::from_str(&publisher.snapshot()).expect("snapshot");
        assert!(
            publisher
                .publish(&initial)
                .expect("unchanged view")
                .is_none()
        );
        for view in [
            json!({"items": [3], "added": null}),
            json!({}),
            json!([1, 2]),
        ] {
            let patch = publisher.publish(&view).expect("publish").expect("changed");
            json_patch::patch(
                &mut replica,
                &serde_json::from_str::<json_patch::Patch>(&patch).expect("patch"),
            )
            .expect("apply patch");
            assert_eq!(replica, view);
            assert_eq!(
                replica,
                serde_json::from_str::<Value>(&publisher.snapshot()).expect("snapshot")
            );
        }
    }

    /// Leaves the previous snapshot intact when serialization fails.
    #[test]
    fn failed_publication_is_atomic() {
        let mut publisher = ViewPublisher::new(&Fallible(false)).expect("initial view");
        let snapshot = publisher.snapshot();
        assert!(publisher.publish(&Fallible(true)).is_err());
        assert_eq!(publisher.snapshot(), snapshot);
        assert!(
            publisher
                .publish(&Fallible(false))
                .expect("recovery")
                .is_none()
        );
    }

    /// Injects a serialization failure without modifying publisher state.
    struct Fallible(bool);

    impl Serialize for Fallible {
        fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            if self.0 {
                Err(serde::ser::Error::custom("injected failure"))
            } else {
                serializer.serialize_bool(false)
            }
        }
    }
}
