//! Coalesces dirty notifications behind a maximum publication frequency.
//!
//! Callers retain the latest state, supply monotonic time, and schedule wakeups.
//! No intermediate views or patches are queued. Late wakeups never cause catch-up
//! bursts: each successful take starts a fresh minimum interval.

use std::{
    num::NonZeroU16,
    time::{Duration, Instant},
};

/// Gates publication work without owning the model or an async runtime.
#[derive(Debug)]
pub struct Cadence {
    /// Bounds how often projection and diff computation may start.
    interval: Duration,
    /// Records the earliest permitted publication start.
    next: Instant,
    /// Records whether any state change awaits publication.
    dirty: bool,
}

impl Cadence {
    /// Starts a cadence with an initial coalescing window.
    pub fn new(max_fps: NonZeroU16, now: Instant) -> Self {
        let interval = Duration::from_nanos(1_000_000_000_u64.div_ceil(u64::from(max_fps.get())));
        Self {
            interval,
            next: now + interval,
            dirty: false,
        }
    }

    /// Marks the caller's latest state as needing publication.
    pub fn mark_dirty(&mut self) {
        self.dirty = true;
    }

    /// Returns a wakeup only while unpublished state exists.
    pub fn deadline(&self) -> Option<Instant> {
        self.dirty.then_some(self.next)
    }

    /// Consumes pending work when due, scheduling from actual rather than ideal time.
    pub fn take(&mut self, now: Instant) -> bool {
        if !self.dirty || now < self.next {
            return false;
        }
        self.dirty = false;
        self.next = now + self.interval;
        true
    }
}

#[cfg(test)]
mod tests {
    use std::{
        num::NonZeroU16,
        time::{Duration, Instant},
    };

    use super::Cadence;

    /// Coalesces bursts, sleeps while idle, and prevents catch-up after late wakeups.
    #[test]
    fn limits_publication_starts() {
        let start = Instant::now();
        let mut cadence = Cadence::new(NonZeroU16::new(4).expect("rate"), start);
        assert!(cadence.deadline().is_none());
        for _ in 0..100 {
            cadence.mark_dirty();
        }
        assert!(!cadence.take(start + Duration::from_millis(249)));
        assert!(cadence.take(start + Duration::from_millis(250)));
        assert!(cadence.deadline().is_none());
        cadence.mark_dirty();
        let late = start + Duration::from_millis(999);
        assert!(cadence.take(late));
        cadence.mark_dirty();
        assert!(!cadence.take(late + Duration::from_millis(1)));
        assert!(cadence.take(late + Duration::from_millis(250)));
    }
}
