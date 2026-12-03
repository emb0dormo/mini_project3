//! The key space.

use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet, VecDeque};
use std::error::Error;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard};

use bytes::Bytes;
use xxhash_rust::xxh3::xxh3_64;

use crate::routing::Interval;
use crate::staging::{LocalStaging, LocalStagingError, Staging};

/// What a key holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Value {
    Str(Bytes),
    List(VecDeque<Bytes>),
}

/// A key-space operation could not execute.
#[derive(Debug, PartialEq, Eq)]
pub enum DbError {
    WrongType,
    Frozen,
}

impl fmt::Display for DbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::WrongType => f.write_str("key holds the wrong value type"),
            Self::Frozen => f.write_str("key is in a frozen interval"),
        }
    }
}

impl Error for DbError {}

/// Which end of a list to push onto.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum End {
    Left,
    Right,
}

/// The whole key space. Cheap to clone; clones share the same data.
///
/// *Why one big lock?* Every operation takes a single `std::sync::Mutex`, does
/// a small amount of work, and lets go, never holding it across an `.await`.
/// This makes operations atomic. Interval capture can hold the lock for long
/// scans and value copies, so its effect on contention has not been measured.
#[derive(Clone, Default)]
pub struct Db {
    data: Arc<Mutex<State>>,
}

#[derive(Default)]
struct State {
    data: HashMap<Bytes, Value>,
    capture: Option<Capture>,
    last_freeze_generation: u64,
}

struct Capture {
    id: String,
    identity: Arc<()>,
    interval: Interval,
    baseline: HashSet<Bytes>,
    versions: HashMap<Bytes, u64>,
    journal: Vec<CapturedImage>,
    frozen: Option<FreezePoint>,
}

/// Identifies one frozen period and its final journal sequence.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FreezePoint {
    pub generation: u64,
    pub watermark: u64,
}

/// A full value after a write, or a tombstone if an internal mutation removed it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CapturedImage {
    pub key: Bytes,
    pub sequence: u64,
    pub value: Option<Value>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum CaptureError {
    EmptyId,
    AlreadyActive,
    NotActive,
    WrongId,
    NotBaseline,
    InvalidCursor,
    ZeroLimit,
    Frozen,
    NotFrozen,
    StaleFreeze,
    StaleCapture,
    FreezeGenerationExhausted,
}

impl fmt::Display for CaptureError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyId => write!(f, "capture ID must not be empty"),
            Self::AlreadyActive => write!(f, "a capture is already active"),
            Self::NotActive => write!(f, "no capture is active"),
            Self::WrongId => write!(f, "capture ID does not match"),
            Self::NotBaseline => write!(f, "key was not present when capture began"),
            Self::InvalidCursor => write!(f, "journal cursor is beyond the latest sequence"),
            Self::ZeroLimit => write!(f, "journal page limit must be greater than zero"),
            Self::Frozen => write!(f, "a frozen capture cannot be cancelled"),
            Self::NotFrozen => write!(f, "capture is not frozen"),
            Self::StaleFreeze => write!(f, "freeze point does not match the current freeze"),
            Self::StaleCapture => write!(f, "staging belongs to a different capture"),
            Self::FreezeGenerationExhausted => write!(f, "freeze generation is exhausted"),
        }
    }
}

impl Error for CaptureError {}

impl State {
    fn check_keys<'a>(&self, keys: impl IntoIterator<Item = &'a [u8]>) -> Result<(), DbError> {
        if let Some(capture) = &self.capture {
            if capture.frozen.is_some()
                && keys.into_iter().any(|key| capture.interval.contains(xxh3_64(key)))
            {
                return Err(DbError::Frozen);
            }
        }
        Ok(())
    }

    fn record(&mut self, key: Bytes) {
        let Some(capture) = self.capture.as_mut() else { return };
        if !capture.interval.contains(xxh3_64(&key)) {
            return;
        }
        let sequence = u64::try_from(capture.journal.len())
            .expect("journal length must fit in u64") + 1;
        capture.versions.insert(key.clone(), sequence);
        capture.journal.push(CapturedImage {
            value: self.data.get(&key).cloned(),
            key,
            sequence,
        });
    }

    fn capture(&self, id: &str) -> Result<&Capture, CaptureError> {
        let capture = self.capture.as_ref().ok_or(CaptureError::NotActive)?;
        if capture.id != id {
            return Err(CaptureError::WrongId);
        }
        Ok(capture)
    }

    fn current_freeze(
        &self,
        id: &str,
        identity: &Arc<()>,
        point: FreezePoint,
    ) -> Result<&Capture, CaptureError> {
        let capture = self.capture(id)?;
        if !Arc::ptr_eq(&capture.identity, identity) {
            return Err(CaptureError::StaleCapture);
        }
        match capture.frozen {
            None => Err(CaptureError::NotFrozen),
            Some(current) if current != point => Err(CaptureError::StaleFreeze),
            Some(_) => Ok(capture),
        }
    }
}

impl Db {
    pub fn new() -> Db {
        Db::default()
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        // A panic while holding the lock can't leave the map half-updated in
        // a way that matters here, so we keep going rather than poisoning
        // every later request.
        self.data.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<Bytes>, DbError> {
        let state = self.lock();
        state.check_keys([key])?;
        match state.data.get(key) {
            None => Ok(None),
            Some(Value::Str(s)) => Ok(Some(s.clone())),
            Some(Value::List(_)) => Err(DbError::WrongType),
        }
    }

    /// Set `key` to a string, replacing whatever it held before.
    pub fn set(&self, key: Bytes, value: Bytes) -> Result<(), DbError> {
        let mut state = self.lock();
        state.check_keys([key.as_ref()])?;
        state.data.insert(key.clone(), Value::Str(value));
        state.record(key);
        Ok(())
    }

    /// How many of `keys` exist. A key listed twice counts twice.
    pub fn exists(&self, keys: &[Bytes]) -> Result<i64, DbError> {
        let data = self.lock();
        data.check_keys(keys.iter().map(|key| key.as_ref()))?;
        Ok(keys.iter().filter(|k| data.data.contains_key(&k[..])).count() as i64)
    }

    /// Push `values` onto the list at `key`, one at a time, creating it if
    /// needed. Returns the list's new length.
    pub fn push(&self, key: Bytes, values: Vec<Bytes>, end: End) -> Result<i64, DbError> {
        let mut state = self.lock();
        state.check_keys([key.as_ref()])?;
        let list = match state.data.entry(key.clone()) {
            Entry::Vacant(e) => match e.insert(Value::List(VecDeque::new())) {
                Value::List(list) => list,
                Value::Str(_) => unreachable!(),
            },
            Entry::Occupied(e) => match e.into_mut() {
                Value::List(list) => list,
                Value::Str(_) => return Err(DbError::WrongType),
            },
        };
        for v in values {
            match end {
                End::Left => list.push_front(v),
                End::Right => list.push_back(v),
            }
        }
        let len = list.len() as i64;
        state.record(key);
        Ok(len)
    }

    /// The elements of the list at `key` from `start` to `stop`, inclusive.
    /// Negative indices count from the end, as in `LRANGE`.
    pub fn lrange(&self, key: &[u8], start: i64, stop: i64) -> Result<Vec<Bytes>, DbError> {
        let data = self.lock();
        data.check_keys([key])?;
        let list = match data.data.get(key) {
            None => return Ok(vec![]),
            Some(Value::List(list)) => list,
            Some(Value::Str(_)) => return Err(DbError::WrongType),
        };
        let len = list.len() as i64;
        let start = if start < 0 { (start + len).max(0) } else { start };
        let stop = if stop < 0 { stop + len } else { stop.min(len - 1) };
        if start > stop || start >= len {
            return Ok(vec![]);
        }
        Ok(list.range(start as usize..=stop as usize).cloned().collect())
    }

    pub fn llen(&self, key: &[u8]) -> Result<i64, DbError> {
        let state = self.lock();
        state.check_keys([key])?;
        match state.data.get(key) {
            None => Ok(0),
            Some(Value::List(list)) => Ok(list.len() as i64),
            Some(Value::Str(_)) => Err(DbError::WrongType),
        }
    }

    /// Run `f` with exclusive access to the whole key space.
    ///
    /// This is the escape hatch for anything that has to happen atomically
    /// across many keys. Keep `f` quick: every other request waits for it.
    /// It is refused while an interval is frozen because `f` may access any key.
    pub fn with_data<R>(
        &self,
        f: impl FnOnce(&mut HashMap<Bytes, Value>) -> R,
    ) -> Result<R, DbError> {
        let mut state = self.lock();
        if state.capture.as_ref().map_or(false, |capture| capture.frozen.is_some()) {
            return Err(DbError::Frozen);
        }
        if state.capture.is_none() {
            return Ok(f(&mut state.data));
        }
        let mut updated = state.data.clone();
        let result = f(&mut updated);
        let keys: HashSet<_> = state.data.keys().chain(updated.keys()).cloned().collect();
        let mut changed: Vec<_> = keys
            .into_iter()
            .filter(|key| state.data.get(key) != updated.get(key))
            .collect();
        changed.sort_unstable();
        state.data = updated;
        for key in changed {
            state.record(key);
        }
        Ok(result)
    }

    /// Return the current number of keys without making a data copy.
    pub fn key_count(&self) -> usize {
        self.lock().data.len()
    }

    /// Start capturing one interval and atomically enumerate its existing keys.
    /// Capture is local only; it does not transfer data.
    pub fn begin_capture(&self, id: String, interval: Interval) -> Result<Vec<Bytes>, CaptureError> {
        if id.is_empty() {
            return Err(CaptureError::EmptyId);
        }
        let mut state = self.lock();
        if state.capture.is_some() {
            return Err(CaptureError::AlreadyActive);
        }
        let mut keys: Vec<_> = state.data.keys()
            .filter(|key| interval.contains(xxh3_64(key)))
            .cloned()
            .collect();
        keys.sort_unstable();
        state.capture = Some(Capture {
            id,
            identity: Arc::new(()),
            interval,
            baseline: keys.iter().cloned().collect(),
            versions: HashMap::new(),
            journal: Vec::new(),
            frozen: None,
        });
        Ok(keys)
    }

    /// Create local staging bound to this exact capture and its baseline.
    pub fn capture_staging(&self, id: &str) -> Result<LocalStaging, LocalStagingError> {
        let state = self.lock();
        let capture = state.capture(id)?;
        let staging = Staging::new(
            capture.interval.clone(),
            capture.baseline.iter().cloned().collect(),
        )?;
        Ok(LocalStaging::new(
            self.clone(),
            id.to_owned(),
            Arc::clone(&capture.identity),
            staging,
        ))
    }

    /// Snapshot a baseline key and its latest captured write sequence.
    pub fn capture_snapshot(&self, id: &str, key: &[u8]) -> Result<CapturedImage, CaptureError> {
        let state = self.lock();
        let capture = state.capture(id)?;
        if !capture.baseline.contains(key) {
            return Err(CaptureError::NotBaseline);
        }
        Ok(CapturedImage {
            key: Bytes::copy_from_slice(key),
            sequence: capture.versions.get(key).copied().unwrap_or(0),
            value: state.data.get(key).cloned(),
        })
    }

    /// Return up to `limit` journal images after `cursor`, without consuming them.
    pub fn capture_journal(&self, id: &str, cursor: u64, limit: usize) -> Result<Vec<CapturedImage>, CaptureError> {
        if limit == 0 {
            return Err(CaptureError::ZeroLimit);
        }
        let state = self.lock();
        let capture = state.capture(id)?;
        let index = usize::try_from(cursor).map_err(|_| CaptureError::InvalidCursor)?;
        if index > capture.journal.len() {
            return Err(CaptureError::InvalidCursor);
        }
        Ok(capture.journal[index..].iter().take(limit).cloned().collect())
    }

    /// Freeze the interval and return its identity and journal sequence.
    /// Repeating the operation while frozen returns the same freeze point.
    /// Resuming invalidates this watermark as a final handoff boundary.
    pub fn freeze_capture(&self, id: &str) -> Result<FreezePoint, CaptureError> {
        let mut state = self.lock();
        let capture = state.capture(id)?;
        if let Some(point) = capture.frozen {
            return Ok(point);
        }
        let watermark = u64::try_from(capture.journal.len())
            .expect("journal length must fit in u64");
        let generation = state
            .last_freeze_generation
            .checked_add(1)
            .ok_or(CaptureError::FreezeGenerationExhausted)?;
        let point = FreezePoint { generation, watermark };
        state.last_freeze_generation = generation;
        state.capture.as_mut().expect("capture was validated").frozen = Some(point);
        Ok(point)
    }

    /// Resume a local capture without discarding its journal.
    ///
    /// Locally bound staging from this freeze becomes invalid.
    /// The caller must discard other staged or sealed data from this freeze.
    /// This primitive must not be used after ownership has been handed off.
    pub fn resume_capture(&self, id: &str, point: FreezePoint) -> Result<(), CaptureError> {
        let mut state = self.lock();
        let capture = state.capture.as_mut().ok_or(CaptureError::NotActive)?;
        if capture.id != id {
            return Err(CaptureError::WrongId);
        }
        match capture.frozen {
            None => Err(CaptureError::NotFrozen),
            Some(current) if current != point => Err(CaptureError::StaleFreeze),
            Some(_) => {
                capture.frozen = None;
                Ok(())
            }
        }
    }

    /// Cancel an unfrozen local capture. No ownership handoff is implemented.
    pub fn cancel_capture(&self, id: &str) -> Result<(), CaptureError> {
        let mut state = self.lock();
        if state.capture(id)?.frozen.is_some() {
            return Err(CaptureError::Frozen);
        }
        state.capture = None;
        Ok(())
    }

    pub(crate) fn seal_local_staging(
        &self,
        id: &str,
        identity: &Arc<()>,
        point: FreezePoint,
        staging: &mut Staging,
    ) -> Result<(), LocalStagingError> {
        let state = self.lock();
        let capture = state.current_freeze(id, identity, point)?;
        staging.validate_source(
            point.watermark,
            &capture.baseline,
            &capture.versions,
            &capture.journal,
            &state.data,
        )?;
        staging.seal(point.watermark)?;
        Ok(())
    }

    pub(crate) fn with_local_staging<R>(
        &self,
        id: &str,
        identity: &Arc<()>,
        point: FreezePoint,
        staging: &Staging,
        f: impl FnOnce(&HashMap<Bytes, CapturedImage>) -> R,
    ) -> Result<R, LocalStagingError> {
        let state = self.lock();
        state.current_freeze(id, identity, point)?;
        Ok(f(staging.sealed_images()?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn b(s: &str) -> Bytes {
        Bytes::copy_from_slice(s.as_bytes())
    }

    fn list(db: &Db, key: &str, start: i64, stop: i64) -> Vec<String> {
        db.lrange(key.as_bytes(), start, stop)
            .unwrap()
            .into_iter()
            .map(|v| String::from_utf8(v.to_vec()).unwrap())
            .collect()
    }

    #[test]
    fn strings() {
        let db = Db::new();
        assert_eq!(db.get(b"k"), Ok(None));
        db.set(b("k"), b("v1")).unwrap();
        db.set(b("k"), b("v2")).unwrap();
        assert_eq!(db.get(b"k"), Ok(Some(b("v2"))));
        assert_eq!(db.exists(&[b("k"), b("k"), b("nope")]), Ok(2));
    }

    #[test]
    fn push_order() {
        let db = Db::new();
        assert_eq!(db.push(b("l"), vec![b("a"), b("b")], End::Right), Ok(2));
        assert_eq!(db.push(b("l"), vec![b("x"), b("y")], End::Left), Ok(4));
        assert_eq!(list(&db, "l", 0, -1), ["y", "x", "a", "b"]);
    }

    #[test]
    fn lrange_indices() {
        let db = Db::new();
        let items: Vec<Bytes> = ["0", "1", "2", "3", "4"].map(b).into();
        db.push(b("l"), items, End::Right).unwrap();
        assert_eq!(list(&db, "l", 1, 3), ["1", "2", "3"]);
        assert_eq!(list(&db, "l", -2, -1), ["3", "4"]);
        assert_eq!(list(&db, "l", -100, 1), ["0", "1"]);
        assert_eq!(list(&db, "l", 3, 100), ["3", "4"]);
        assert!(list(&db, "l", 3, 1).is_empty());
        assert!(list(&db, "l", 5, 10).is_empty());
        assert!(list(&db, "l", 0, -6).is_empty());
        assert!(list(&db, "missing", 0, -1).is_empty());
    }

    #[test]
    fn wrong_type() {
        let db = Db::new();
        db.set(b("s"), b("v")).unwrap();
        db.push(b("l"), vec![b("a")], End::Right).unwrap();
        assert_eq!(db.get(b"l"), Err(DbError::WrongType));
        assert_eq!(db.push(b("s"), vec![b("a")], End::Left), Err(DbError::WrongType));
        assert_eq!(db.lrange(b"s", 0, -1), Err(DbError::WrongType));
        assert_eq!(db.llen(b"s"), Err(DbError::WrongType));
        // SET overwrites any type.
        db.set(b("l"), b("now a string")).unwrap();
        assert_eq!(db.get(b"l"), Ok(Some(b("now a string"))));
    }

    fn full_ring() -> Interval {
        Interval {
            start_exclusive: 0,
            end_inclusive: 0,
            source: "source".into(),
            destination: "destination".into(),
            transferred: false,
        }
    }

    #[test]
    fn exhausted_freeze_generation_does_not_change_capture() {
        let db = Db::new();
        db.begin_capture("transfer".into(), full_ring()).unwrap();
        db.lock().last_freeze_generation = u64::MAX;
        assert_eq!(
            db.freeze_capture("transfer"),
            Err(CaptureError::FreezeGenerationExhausted)
        );
        db.set(b("key"), b("value")).unwrap();
        assert_eq!(db.capture_journal("transfer", 0, 10).unwrap().len(), 1);
    }

    #[test]
    fn capture_tracks_baseline_new_keys_and_internal_mutations() {
        let db = Db::new();
        db.set(b("existing"), b("old")).unwrap();
        db.push(b("list"), vec![b("first")], End::Right).unwrap();
        assert_eq!(
            db.begin_capture("transfer".into(), full_ring()).unwrap(),
            vec![b("existing"), b("list")]
        );
        assert_eq!(
            db.capture_snapshot("transfer", b"existing").unwrap(),
            CapturedImage { key: b("existing"), sequence: 0, value: Some(Value::Str(b("old"))) }
        );
        db.set(b("existing"), b("new")).unwrap();
        db.push(b("list"), vec![b("second")], End::Right).unwrap();
        db.set(b("created"), b("value")).unwrap();
        assert_eq!(db.capture_snapshot("transfer", b"existing").unwrap().sequence, 1);
        assert_eq!(db.capture_snapshot("transfer", b"created"), Err(CaptureError::NotBaseline));
        let first = db.capture_journal("transfer", 0, 2).unwrap();
        assert_eq!(first.len(), 2);
        assert_eq!(first[0].value, Some(Value::Str(b("new"))));
        assert_eq!(first[1].value, Some(Value::List(VecDeque::from([b("first"), b("second")]))));
        let second = db.capture_journal("transfer", 2, 10).unwrap();
        assert_eq!(second.len(), 1);
        assert_eq!(second[0].sequence, 3);
        assert_eq!(second[0].key, b("created"));
        assert_eq!(db.push(b("existing"), vec![b("invalid")], End::Right), Err(DbError::WrongType));
        assert!(db.capture_journal("transfer", 3, 10).unwrap().is_empty());

        db.with_data(|data| {
            data.remove(b"existing".as_slice());
            data.insert(b("internal"), Value::Str(b("value")));
        }).unwrap();
        let changes = db.capture_journal("transfer", 3, 10).unwrap();
        assert_eq!(changes.len(), 2);
        assert_eq!(changes[0], CapturedImage { key: b("existing"), sequence: 4, value: None });
        assert_eq!(changes[1], CapturedImage { key: b("internal"), sequence: 5, value: Some(Value::Str(b("value"))) });
        assert_eq!(db.capture_snapshot("transfer", b"existing").unwrap(), changes[0]);
        assert_eq!(db.capture_journal("transfer", 6, 10), Err(CaptureError::InvalidCursor));
        assert_eq!(db.capture_journal("transfer", 0, 0), Err(CaptureError::ZeroLimit));
        assert_eq!(db.cancel_capture("wrong"), Err(CaptureError::WrongId));
        assert_eq!(db.begin_capture("another".into(), full_ring()), Err(CaptureError::AlreadyActive));
        db.cancel_capture("transfer").unwrap();
        assert_eq!(db.capture_journal("transfer", 0, 10), Err(CaptureError::NotActive));
        assert_eq!(db.begin_capture("".into(), full_ring()), Err(CaptureError::EmptyId));
    }

    #[test]
    fn capture_filters_keys_by_hash_interval() {
        let db = Db::new();
        let moving = b("\0moving");
        let other = b("other");
        let interval = Interval {
            start_exclusive: xxh3_64(&other),
            end_inclusive: xxh3_64(&moving),
            ..full_ring()
        };
        assert_ne!(interval.start_exclusive, interval.end_inclusive);
        db.set(moving.clone(), b("before")).unwrap();
        db.set(other.clone(), b("outside")).unwrap();
        assert_eq!(db.begin_capture("range".into(), interval).unwrap(), vec![moving.clone()]);
        db.set(other, b("outside-updated")).unwrap();
        db.set(moving.clone(), b("after")).unwrap();
        let journal = db.capture_journal("range", 0, 10).unwrap();
        assert_eq!(journal.len(), 1);
        assert_eq!(journal[0].key, moving);
        assert_eq!(journal[0].value, Some(Value::Str(b("after"))));
    }

    #[test]
    fn capture_serializes_concurrent_pushes() {
        let db = Db::new();
        db.begin_capture("concurrent".into(), full_ring()).unwrap();
        let threads: Vec<_> = (0..4).map(|thread| {
            let db = db.clone();
            std::thread::spawn(move || {
                for index in 0..100 {
                    db.push(b("list"), vec![b(&format!("{thread}:{index}"))], End::Right).unwrap();
                }
            })
        }).collect();
        for thread in threads {
            thread.join().unwrap();
        }
        let journal = db.capture_journal("concurrent", 0, 500).unwrap();
        assert_eq!(journal.len(), 400);
        for (index, image) in journal.iter().enumerate() {
            assert_eq!(image.sequence, (index + 1) as u64);
            assert!(matches!(&image.value, Some(Value::List(items)) if items.len() == index + 1));
        }
        assert_eq!(db.llen(b"list"), Ok(400));
    }

    #[test]
    fn failed_internal_mutation_does_not_bypass_capture() {
        let db = Db::new();
        db.set(b("key"), b("original")).unwrap();
        db.begin_capture("transfer".into(), full_ring()).unwrap();
        let result = std::panic::catch_unwind(|| {
            db.with_data(|data| {
                data.insert(b("key"), Value::Str(b("uncommitted")));
                panic!("test interrupted mutation");
            }).unwrap();
        });
        assert!(result.is_err());
        assert_eq!(db.get(b"key"), Ok(Some(b("original"))));
        assert!(db.capture_journal("transfer", 0, 10).unwrap().is_empty());
    }
}
