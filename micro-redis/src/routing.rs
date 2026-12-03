//! Effective ownership while intervals move between two consistent-hash rings.

use std::error::Error;
use std::fmt;

use xxhash_rust::xxh3::xxh3_64;

use crate::ring::HashRing;

/// A changed interval `(start_exclusive, end_inclusive]` on the hash ring.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Interval {
    pub start_exclusive: u64,
    pub end_inclusive: u64,
    pub source: String,
    pub destination: String,
    pub transferred: bool,
}

impl Interval {
    /// Equal endpoints represent the full ring, not an empty interval.
    pub fn contains(&self, position: u64) -> bool {
        match self.start_exclusive.cmp(&self.end_inclusive) {
            std::cmp::Ordering::Less => {
                position > self.start_exclusive && position <= self.end_inclusive
            }
            std::cmp::Ordering::Greater => {
                position > self.start_exclusive || position <= self.end_inclusive
            }
            std::cmp::Ordering::Equal => true,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RoutingError {
    InvalidEpoch,
    InvalidInterval(usize),
    AlreadyTransferred(usize),
    EpochExhausted,
}

impl fmt::Display for RoutingError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidEpoch => write!(f, "routing epoch must not be negative"),
            Self::InvalidInterval(index) => write!(f, "unknown interval index {index}"),
            Self::AlreadyTransferred(index) => write!(f, "interval {index} is already transferred"),
            Self::EpochExhausted => write!(f, "routing epoch cannot be incremented"),
        }
    }
}

impl Error for RoutingError {}

/// An in-memory view of old and desired ownership during one membership change.
///
/// This does not transfer data or publish the view. A caller must only mark an
/// interval transferred after its ownership handoff is complete.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EffectiveRouting {
    epoch: i64,
    old: HashRing,
    desired: HashRing,
    intervals: Vec<Interval>,
}

impl EffectiveRouting {
    pub fn new(epoch: i64, old: HashRing, desired: &HashRing) -> Result<Self, RoutingError> {
        if epoch < 0 {
            return Err(RoutingError::InvalidEpoch);
        }

        let mut boundaries: Vec<_> = old.positions().chain(desired.positions()).collect();
        boundaries.sort_unstable();
        boundaries.dedup();
        let mut previous = *boundaries.last().expect("rings are nonempty");
        let mut intervals = Vec::new();
        for boundary in boundaries {
            let source = old.owner_at(boundary);
            let destination = desired.owner_at(boundary);
            if source != destination {
                intervals.push(Interval {
                    start_exclusive: previous,
                    end_inclusive: boundary,
                    source: source.to_owned(),
                    destination: destination.to_owned(),
                    transferred: false,
                });
            }
            previous = boundary;
        }
        Ok(Self {
            epoch,
            old,
            desired: desired.clone(),
            intervals,
        })
    }

    /// Restore a published view without advancing its epoch.
    pub fn from_transferred(
        epoch: i64,
        old: HashRing,
        desired: &HashRing,
        transferred: &[usize],
    ) -> Result<Self, RoutingError> {
        let mut view = Self::new(epoch, old, desired)?;
        for &index in transferred {
            let interval = view
                .intervals
                .get_mut(index)
                .ok_or(RoutingError::InvalidInterval(index))?;
            if interval.transferred {
                return Err(RoutingError::AlreadyTransferred(index));
            }
            interval.transferred = true;
        }
        Ok(view)
    }

    pub fn epoch(&self) -> i64 {
        self.epoch
    }

    /// Changed intervals, ordered by their inclusive end position.
    pub fn intervals(&self) -> &[Interval] {
        &self.intervals
    }

    pub fn old_ring(&self) -> &HashRing {
        &self.old
    }

    pub fn desired_ring(&self) -> &HashRing {
        &self.desired
    }

    pub fn is_complete(&self) -> bool {
        self.intervals.iter().all(|interval| interval.transferred)
    }

    pub fn owner(&self, key: &[u8]) -> &str {
        self.owner_at(xxh3_64(key))
    }

    pub(crate) fn owner_at(&self, position: u64) -> &str {
        if !self.intervals.is_empty() {
            let index = self
                .intervals
                .partition_point(|interval| interval.end_inclusive < position)
                % self.intervals.len();
            let interval = &self.intervals[index];
            if interval.transferred && interval.contains(position) {
                return &interval.destination;
            }
        }
        self.old.owner_at(position)
    }

    /// Record a completed handoff and advance the view's epoch.
    pub fn mark_transferred(&mut self, index: usize) -> Result<(), RoutingError> {
        let interval = self
            .intervals
            .get(index)
            .ok_or(RoutingError::InvalidInterval(index))?;
        if interval.transferred {
            return Err(RoutingError::AlreadyTransferred(index));
        }
        let epoch = self
            .epoch
            .checked_add(1)
            .ok_or(RoutingError::EpochExhausted)?;
        self.intervals[index].transferred = true;
        self.epoch = epoch;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ring(addresses: &[&str]) -> HashRing {
        HashRing::new(
            &addresses
                .iter()
                .map(|address| (*address).to_owned())
                .collect::<Vec<_>>(),
            20,
        )
        .unwrap()
    }

    #[test]
    fn interval_boundaries_include_end_and_handle_wraparound() {
        let interval = Interval {
            start_exclusive: 100,
            end_inclusive: 10,
            source: "a".into(),
            destination: "b".into(),
            transferred: false,
        };
        assert!(interval.contains(101));
        assert!(interval.contains(u64::MAX));
        assert!(interval.contains(0));
        assert!(interval.contains(10));
        assert!(!interval.contains(11));
        assert!(!interval.contains(100));

        let normal = Interval {
            start_exclusive: 10,
            end_inclusive: 100,
            ..interval
        };
        assert!(!normal.contains(10));
        assert!(normal.contains(11));
        assert!(normal.contains(100));
        assert!(!normal.contains(101));
    }

    #[test]
    fn partial_addition_and_removal_route_only_completed_intervals() {
        for (old, desired) in [
            (ring(&["a", "b"]), ring(&["a", "b", "c"])),
            (ring(&["a", "b", "c"]), ring(&["a", "b"])),
        ] {
            let mut view = EffectiveRouting::new(4, old.clone(), &desired).unwrap();
            assert!(!view.intervals().is_empty());
            let mut positions = vec![0, u64::MAX];
            for boundary in old.positions().chain(desired.positions()) {
                positions.extend([boundary, boundary.wrapping_add(1), boundary.wrapping_sub(1)]);
            }
            positions.extend((0..1000).map(|i| xxh3_64(i.to_string().as_bytes())));

            for step in 0..=view.intervals().len() {
                for &position in &positions {
                    let transferred = view.intervals().iter().any(|interval| {
                        let width = interval
                            .end_inclusive
                            .wrapping_sub(interval.start_exclusive);
                        let offset = position.wrapping_sub(interval.start_exclusive);
                        interval.transferred && (width == 0 || (offset > 0 && offset <= width))
                    });
                    let expected = if transferred {
                        desired.owner_at(position)
                    } else {
                        old.owner_at(position)
                    };
                    assert_eq!(
                        view.owner_at(position),
                        expected,
                        "position {position}, step {step}"
                    );
                }
                if step < view.intervals().len() {
                    let index = view.intervals().len() - 1 - step;
                    view.mark_transferred(index).unwrap();
                    assert_eq!(view.epoch(), 5 + step as i64);
                }
            }
            assert!(view.is_complete());
            assert_eq!(view.owner(b"binary\0key"), desired.owner(b"binary\0key"));
        }
    }

    #[test]
    fn invalid_transitions_do_not_change_the_view() {
        let old = ring(&["a"]);
        let desired = ring(&["a", "b"]);
        assert_eq!(
            EffectiveRouting::new(-1, old.clone(), &desired).unwrap_err(),
            RoutingError::InvalidEpoch
        );
        let mut view = EffectiveRouting::new(1, old.clone(), &desired).unwrap();
        let unchanged = view.clone();
        assert_eq!(
            view.mark_transferred(usize::MAX),
            Err(RoutingError::InvalidInterval(usize::MAX))
        );
        assert_eq!(view, unchanged);
        view.mark_transferred(0).unwrap();
        let transferred = view.clone();
        assert_eq!(
            view.mark_transferred(0),
            Err(RoutingError::AlreadyTransferred(0))
        );
        assert_eq!(view, transferred);

        let mut exhausted = EffectiveRouting::new(i64::MAX, old, &desired).unwrap();
        let unchanged = exhausted.clone();
        assert_eq!(
            exhausted.mark_transferred(0),
            Err(RoutingError::EpochExhausted)
        );
        assert_eq!(exhausted, unchanged);
    }

    #[test]
    fn identical_rings_need_no_transfers() {
        let ring = ring(&["a", "b"]);
        let view = EffectiveRouting::new(9, ring.clone(), &ring).unwrap();
        assert!(view.is_complete());
        assert!(view.intervals().is_empty());
        assert_eq!(view.owner(b"key"), ring.owner(b"key"));
    }
}
