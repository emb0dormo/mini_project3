use bytes::Bytes;
use micro_redis::{
    db::{CapturedImage, End, Value},
    routing::Interval,
    staging::{Staging, StagingError},
    Db,
};
use xxhash_rust::xxh3::xxh3_64;

fn interval() -> Interval {
    Interval {
        start_exclusive: 0,
        end_inclusive: 0,
        source: "source".into(),
        destination: "destination".into(),
        transferred: false,
    }
}

fn image(key: &'static str, sequence: u64, value: Option<&'static str>) -> CapturedImage {
    CapturedImage {
        key: Bytes::from_static(key.as_bytes()),
        sequence,
        value: value.map(|s| Value::Str(Bytes::from_static(s.as_bytes()))),
    }
}

#[test]
fn stages_real_capture_with_reordered_and_repeated_delivery() {
    let db = Db::new();
    db.set("string".into(), "old".into()).unwrap();
    db.push("list".into(), vec!["first".into()], End::Right)
        .unwrap();
    let baseline = db.begin_capture("transfer".into(), interval()).unwrap();
    let old_snapshot = db.capture_snapshot("transfer", b"string").unwrap();
    db.set("string".into(), "new".into()).unwrap();
    db.push("list".into(), vec!["second".into()], End::Right)
        .unwrap();
    let list_snapshot = db.capture_snapshot("transfer", b"list").unwrap();
    db.set("created".into(), "value".into()).unwrap();
    db.with_data(|data| {
        data.remove(b"string".as_slice());
    })
    .unwrap();
    let journal = db.capture_journal("transfer", 0, 10).unwrap();
    let mut staging = Staging::new(interval(), baseline).unwrap();
    assert_eq!(staging.sealed_images(), Err(StagingError::NotSealed));

    for entry in journal.iter().rev() {
        staging.journal(entry.clone()).unwrap();
        staging.journal(entry.clone()).unwrap();
    }
    staging.snapshot(old_snapshot.clone()).unwrap();
    staging.snapshot(old_snapshot).unwrap();
    staging.snapshot(list_snapshot).unwrap();
    staging.seal(4).unwrap();

    let images = staging.sealed_images().unwrap();
    assert_eq!(images.get(b"string".as_slice()), Some(&journal[3]));
    assert_eq!(images.get(b"list".as_slice()), Some(&journal[1]));
    assert_eq!(images.get(b"created".as_slice()), Some(&journal[2]));
    assert_eq!(
        staging.journal(journal[0].clone()),
        Err(StagingError::Sealed)
    );
    assert_eq!(staging.seal(4), Err(StagingError::Sealed));
}

#[test]
fn seal_requires_baseline_and_contiguous_journal() {
    let mut staging = Staging::new(interval(), vec!["key".into()]).unwrap();
    assert_eq!(staging.seal(0), Err(StagingError::IncompleteBaseline));
    assert_eq!(
        staging.snapshot(image("new", 0, Some("not a baseline key"))),
        Err(StagingError::NotBaseline)
    );
    staging.snapshot(image("key", 0, Some("old"))).unwrap();
    staging.journal(image("new", 2, Some("created"))).unwrap();
    assert_eq!(staging.seal(2), Err(StagingError::IncompleteJournal));
    staging.journal(image("key", 1, Some("updated"))).unwrap();
    assert_eq!(staging.seal(1), Err(StagingError::IncompleteJournal));
    staging.seal(2).unwrap();
}

#[test]
fn empty_baseline_accepts_new_keys_from_the_journal() {
    let mut staging = Staging::new(interval(), vec![]).unwrap();
    staging.journal(image("created", 1, Some("value"))).unwrap();
    staging.seal(1).unwrap();
    assert_eq!(
        staging.sealed_images().unwrap().get(b"created".as_slice()),
        Some(&image("created", 1, Some("value")))
    );
    Staging::new(interval(), vec![]).unwrap().seal(0).unwrap();
}

#[test]
fn rejects_conflicting_or_invalid_images() {
    assert!(matches!(
        Staging::new(interval(), vec!["key".into(), "key".into()]),
        Err(StagingError::DuplicateBaseline)
    ));
    let excluded = Interval {
        start_exclusive: xxh3_64(b"outside"),
        end_inclusive: xxh3_64(b"inside"),
        ..interval()
    };
    assert!(matches!(
        Staging::new(excluded.clone(), vec!["outside".into()]),
        Err(StagingError::OutsideInterval)
    ));
    let mut staging = Staging::new(excluded, vec!["inside".into()]).unwrap();
    assert_eq!(
        staging.snapshot(image("outside", 0, Some("x"))),
        Err(StagingError::OutsideInterval)
    );
    assert_eq!(
        staging.snapshot(image("inside", 0, None)),
        Err(StagingError::InvalidSequence)
    );
    assert_eq!(
        staging.journal(image("inside", 0, Some("x"))),
        Err(StagingError::InvalidSequence)
    );
    staging.journal(image("inside", 1, Some("x"))).unwrap();
    assert_eq!(
        staging.journal(image("inside", 1, Some("different"))),
        Err(StagingError::ConflictingImage)
    );
    assert_eq!(
        staging.snapshot(image("inside", 1, Some("different"))),
        Err(StagingError::ConflictingImage)
    );
}

#[test]
fn seal_rejects_snapshot_that_disagrees_with_journal() {
    let mut staging = Staging::new(interval(), vec!["key".into()]).unwrap();
    staging.snapshot(image("key", 1, Some("snapshot"))).unwrap();
    staging.journal(image("other", 1, Some("journal"))).unwrap();
    assert_eq!(staging.seal(1), Err(StagingError::SnapshotMismatch));
}
