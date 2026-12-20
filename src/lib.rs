#![doc = include_str!("../README.md")]

use std::{marker::PhantomData, sync::Arc};

use serde::Serialize;
use serde_json::Value;

pub mod cadence;
#[cfg(feature = "tokio")]
pub mod delivery;
#[cfg(feature = "axum")]
pub mod websocket;

/// Computes snapshots and ordered JSON patches for a serializable view.
#[derive(Debug)]
pub struct Publisher<V> {
    /// Holds the last successfully published JSON model.
    state: Value,
    /// Shares the encoded snapshot without copying it per subscriber.
    snapshot: Arc<str>,
    /// Restricts publications to the selected view type.
    view_type: PhantomData<fn() -> V>,
}

impl<V: Serialize> Publisher<V> {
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

    /// Returns a patch relative to the previous snapshot, or `None` if unchanged.
    ///
    /// If replacing the root takes fewer bytes than the diff, the patch contains
    /// a single `replace` operation. Encoding errors leave the snapshot intact.
    pub fn publish(&mut self, view: &V) -> Result<Option<Arc<str>>, serde_json::Error> {
        self.publish_value(serde_json::to_value(view)?)
    }

    /// Commits a serialized view and returns its patch if the view changed.
    fn publish_value(&mut self, state: Value) -> Result<Option<Arc<str>>, serde_json::Error> {
        let patch = json_patch::diff(&self.state, &state);
        if patch.0.is_empty() {
            return Ok(None);
        }
        let snapshot = serde_json::to_string(&state)?;
        let patch = compact_patch(serde_json::to_string(&patch)?, &snapshot);
        self.state = state;
        self.snapshot = snapshot.into();
        Ok(Some(patch.into()))
    }
}

/// Compares complete wire sizes and reuses the encoded view for a root replace.
fn compact_patch(diff: String, snapshot: &str) -> String {
    let prefix = r#"[{"op":"replace","path":"","value":"#;
    let suffix = "}]";
    if diff.len() > prefix.len() + snapshot.len() + suffix.len() {
        format!("{prefix}{snapshot}{suffix}")
    } else {
        diff
    }
}

#[cfg(test)]
mod tests {
    use serde::Serialize;
    use serde_json::{Value, json};

    use super::Publisher;

    /// Reconstructs successive views including removals and array changes.
    #[test]
    fn patches_reconstruct_snapshots() {
        let initial = json!({"items": [1, 2], "removed": true});
        let mut publisher = Publisher::new(&initial).expect("initial view");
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

    /// Replaces a growing array in one operation, then diffs the new base.
    #[test]
    fn chooses_smaller_patch() {
        let mut publisher = Publisher::new(&json!([])).expect("publisher");
        for (view, expected) in [
            (
                json!([1, 2, 3]),
                json!([{"op":"replace","path":"","value":[1, 2, 3]}]),
            ),
            (
                json!([1, 4, 3]),
                json!([{"op":"replace","path":"/1","value":4}]),
            ),
        ] {
            let patch = publisher.publish(&view).expect("publish").expect("changed");
            assert_eq!(
                serde_json::from_str::<Value>(&patch).expect("patch"),
                expected
            );
        }
    }

    /// Leaves the previous snapshot intact when serialization fails.
    #[test]
    fn failed_publication_is_atomic() {
        let mut publisher = Publisher::new(&Fallible(false)).expect("initial view");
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
