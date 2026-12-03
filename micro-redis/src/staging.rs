//! Inactive destination data for one local interval transfer.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::error::Error;
use std::fmt;
use std::sync::Arc;

use bytes::Bytes;
use xxhash_rust::xxh3::xxh3_64;

use crate::db::{CaptureError, CapturedImage, Db, FreezePoint, Value};
use crate::routing::Interval;

/// An unbound staging area. Its caller supplies the baseline and watermark;
/// sealing alone does not verify a source or change ownership.
pub struct Staging {
    interval: Interval,
    baseline: HashSet<Bytes>,
    snapshots: HashMap<Bytes, CapturedImage>,
    journal: BTreeMap<u64, CapturedImage>,
    images: HashMap<Bytes, CapturedImage>,
    sealed: bool,
}

/// Staging bound to one local source capture and its freeze point.
pub struct LocalStaging {
    source: Db,
    id: String,
    identity: Arc<()>,
    staging: Staging,
    sealed_at: Option<FreezePoint>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum LocalStagingError {
    Capture(CaptureError),
    Staging(StagingError),
}

impl fmt::Display for LocalStagingError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Capture(error) => write!(f, "capture: {error}"),
            Self::Staging(error) => write!(f, "staging: {error}"),
        }
    }
}

impl Error for LocalStagingError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Capture(error) => Some(error),
            Self::Staging(error) => Some(error),
        }
    }
}

impl From<CaptureError> for LocalStagingError {
    fn from(error: CaptureError) -> Self {
        Self::Capture(error)
    }
}

impl From<StagingError> for LocalStagingError {
    fn from(error: StagingError) -> Self {
        Self::Staging(error)
    }
}

impl LocalStaging {
    pub(crate) fn new(source: Db, id: String, identity: Arc<()>, staging: Staging) -> Self {
        Self {
            source,
            id,
            identity,
            staging,
            sealed_at: None,
        }
    }

    pub fn snapshot(&mut self, image: CapturedImage) -> Result<(), StagingError> {
        self.staging.snapshot(image)
    }

    pub fn journal(&mut self, image: CapturedImage) -> Result<(), StagingError> {
        self.staging.journal(image)
    }

    /// Validate and seal against the currently frozen local source.
    pub fn seal(&mut self, point: FreezePoint) -> Result<(), LocalStagingError> {
        self.source
            .seal_local_staging(&self.id, &self.identity, point, &mut self.staging)?;
        self.sealed_at = Some(point);
        Ok(())
    }

    /// Inspect images only while the matching source freeze remains active.
    /// The callback runs under the source lock; it must be quick and must not
    /// call source methods or perform network operations. Copied images are not
    /// proof of a later valid handoff. This does not install or activate data.
    pub fn with_sealed_images<R>(
        &self,
        f: impl FnOnce(&HashMap<Bytes, CapturedImage>) -> R,
    ) -> Result<R, LocalStagingError> {
        let point = self.sealed_at.ok_or(StagingError::NotSealed)?;
        self.source
            .with_local_staging(&self.id, &self.identity, point, &self.staging, f)
    }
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
    SourceMismatch,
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
            Self::SourceMismatch => "staging does not match the frozen source",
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
        self.check_complete(watermark)?;
        self.sealed = true;
        Ok(())
    }

    fn check_complete(&self, watermark: u64) -> Result<(), StagingError> {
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
        Ok(())
    }

    pub(crate) fn validate_source(
        &self,
        watermark: u64,
        baseline: &HashSet<Bytes>,
        versions: &HashMap<Bytes, u64>,
        journal: &[CapturedImage],
        data: &HashMap<Bytes, Value>,
    ) -> Result<(), StagingError> {
        self.check_complete(watermark)?;
        if &self.baseline != baseline || self.journal.values().ne(journal.iter()) {
            return Err(StagingError::SourceMismatch);
        }
        for (key, image) in &self.images {
            if versions.get(key).copied().unwrap_or(0) != image.sequence
                || data.get(key) != image.value.as_ref()
            {
                return Err(StagingError::SourceMismatch);
            }
        }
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
