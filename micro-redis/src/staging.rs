//! Inactive destination data for one local interval transfer.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::error::Error;
use std::fmt;

use bytes::Bytes;
use xxhash_rust::xxh3::xxh3_64;

use crate::db::CapturedImage;
use crate::routing::Interval;

/// A local staging area. Sealing does not install data or change ownership.
pub struct Staging {
    interval: Interval,
    baseline: HashSet<Bytes>,
    snapshots: HashMap<Bytes, CapturedImage>,
    journal: BTreeMap<u64, CapturedImage>,
    images: HashMap<Bytes, CapturedImage>,
    sealed: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub enum StagingError {
    DuplicateBaseline,
    OutsideInterval,
    NotBaseline,
    InvalidSequence,
    ConflictingImage,
    IncompleteBaseline,
    IncompleteJournal,
    SnapshotMismatch,
    NotSealed,
    Sealed,
}

impl fmt::Display for StagingError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let message = match self {
            Self::DuplicateBaseline => "duplicate baseline key",
            Self::OutsideInterval => "key is outside the transfer interval",
            Self::NotBaseline => "snapshot key is not in the baseline",
            Self::InvalidSequence => "invalid image sequence",
            Self::ConflictingImage => "conflicting images for the same sequence",
            Self::IncompleteBaseline => "not all baseline snapshots have arrived",
            Self::IncompleteJournal => "journal is incomplete through the watermark",
            Self::SnapshotMismatch => "snapshot does not match its journal image",
            Self::NotSealed => "staging area is not sealed",
            Self::Sealed => "staging area is sealed",
        };
        f.write_str(message)
    }
}

impl Error for StagingError {}

impl Staging {
    /// Prepare an empty staging area for the complete baseline key list.
    pub fn new(interval: Interval, baseline: Vec<Bytes>) -> Result<Self, StagingError> {
        let mut keys = HashSet::new();
        for key in baseline {
            if !interval.contains(xxh3_64(&key)) {
                return Err(StagingError::OutsideInterval);
            }
            if !keys.insert(key) {
                return Err(StagingError::DuplicateBaseline);
            }
        }
        Ok(Self {
            interval,
            baseline: keys,
            snapshots: HashMap::new(),
            journal: BTreeMap::new(),
            images: HashMap::new(),
            sealed: false,
        })
    }

    /// Record a snapshot of a baseline key, including a deletion tombstone.
    pub fn snapshot(&mut self, image: CapturedImage) -> Result<(), StagingError> {
        self.check_open(&image)?;
        if !self.baseline.contains(&image.key) {
            return Err(StagingError::NotBaseline);
        }
        if image.sequence == 0 && image.value.is_none() {
            return Err(StagingError::InvalidSequence);
        }
        Self::check_conflict(self.snapshots.get(&image.key), &image)?;
        Self::check_conflict(self.images.get(&image.key), &image)?;
        Self::update(&mut self.snapshots, &image);
        Self::update(&mut self.images, &image);
        Ok(())
    }

    /// Record an ordered journal image; delivery may be out of order or repeated.
    pub fn journal(&mut self, image: CapturedImage) -> Result<(), StagingError> {
        self.check_open(&image)?;
        if image.sequence == 0 {
            return Err(StagingError::InvalidSequence);
        }
        if let Some(previous) = self.journal.get(&image.sequence) {
            if previous != &image {
                return Err(StagingError::ConflictingImage);
            }
        }
        Self::check_conflict(self.images.get(&image.key), &image)?;
        self.journal.insert(image.sequence, image.clone());
        Self::update(&mut self.images, &image);
        Ok(())
    }

    /// Seal only after every baseline snapshot and every journal entry through
    /// the source's final watermark have arrived. This does not activate data.
    pub fn seal(&mut self, watermark: u64) -> Result<(), StagingError> {
        if self.sealed {
            return Err(StagingError::Sealed);
        }
        if self.snapshots.len() != self.baseline.len() {
            return Err(StagingError::IncompleteBaseline);
        }
        if u64::try_from(self.journal.len()).ok() != Some(watermark)
            || self.journal.keys().copied().ne(1..=watermark)
        {
            return Err(StagingError::IncompleteJournal);
        }
        for snapshot in self.snapshots.values() {
            if snapshot.sequence > 0 && self.journal.get(&snapshot.sequence) != Some(snapshot) {
                return Err(StagingError::SnapshotMismatch);
            }
        }
        self.sealed = true;
        Ok(())
    }

    /// Inspect sealed images; tombstones must remain available for installation.
    pub fn sealed_images(&self) -> Result<&HashMap<Bytes, CapturedImage>, StagingError> {
        if !self.sealed {
            return Err(StagingError::NotSealed);
        }
        Ok(&self.images)
    }

    fn check_open(&self, image: &CapturedImage) -> Result<(), StagingError> {
        if self.sealed {
            return Err(StagingError::Sealed);
        }
        if !self.interval.contains(xxh3_64(&image.key)) {
            return Err(StagingError::OutsideInterval);
        }
        Ok(())
    }

    fn check_conflict(
        existing: Option<&CapturedImage>,
        image: &CapturedImage,
    ) -> Result<(), StagingError> {
        if let Some(existing) = existing {
            if existing.sequence == image.sequence && existing != image {
                return Err(StagingError::ConflictingImage);
            }
        }
        Ok(())
    }

    fn update(images: &mut HashMap<Bytes, CapturedImage>, image: &CapturedImage) {
        if images
            .get(&image.key)
            .map_or(true, |current| image.sequence > current.sequence)
        {
            images.insert(image.key.clone(), image.clone());
        }
    }
}
