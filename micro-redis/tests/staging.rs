use bytes::Bytes;
use micro_redis::{
    db::{CaptureError, CapturedImage, End, Value},
    routing::Interval,
    staging::{LocalStagingError, Staging, StagingError},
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

#[test]
fn local_seal_is_invalidated_by_resume_and_refreeze() {
    let db = Db::new();
    db.set("key".into(), "original".into()).unwrap();
    db.begin_capture("transfer".into(), interval()).unwrap();
    let mut staging = db.capture_staging("transfer").unwrap();
    staging
        .snapshot(db.capture_snapshot("transfer", b"key").unwrap())
        .unwrap();
    db.set("key".into(), "updated".into()).unwrap();
    db.set("new".into(), "value".into()).unwrap();
    for image in db
        .capture_journal("transfer", 0, 10)
        .unwrap()
        .into_iter()
        .rev()
    {
        staging.journal(image).unwrap();
    }
    let point = db.freeze_capture("transfer").unwrap();
    staging.seal(point).unwrap();
    staging
        .with_sealed_images(|images| {
            assert_eq!(
                images.get(b"key".as_slice()).unwrap().value,
                Some(Value::Str("updated".into()))
            );
            assert_eq!(
                images.get(b"new".as_slice()).unwrap().value,
                Some(Value::Str("value".into()))
            );
        })
        .unwrap();

    db.resume_capture("transfer", point).unwrap();
    assert_eq!(
        staging.with_sealed_images(|_| ()),
        Err(LocalStagingError::Capture(CaptureError::NotFrozen))
    );
    let next = db.freeze_capture("transfer").unwrap();
    assert_eq!(next.watermark, point.watermark);
    assert_eq!(
        staging.with_sealed_images(|_| ()),
        Err(LocalStagingError::Capture(CaptureError::StaleFreeze))
    );
}

#[test]
fn local_seal_rejects_forged_source_images() {
    let db = Db::new();
    db.set("key".into(), "original".into()).unwrap();
    db.begin_capture("transfer".into(), interval()).unwrap();
    let mut forged_baseline = db.capture_staging("transfer").unwrap();
    forged_baseline
        .snapshot(image("key", 0, Some("forged")))
        .unwrap();
    let mut forged_journal = db.capture_staging("transfer").unwrap();
    forged_journal
        .snapshot(db.capture_snapshot("transfer", b"key").unwrap())
        .unwrap();
    db.set("key".into(), "updated".into()).unwrap();
    forged_journal
        .journal(image("key", 1, Some("forged")))
        .unwrap();
    let point = db.freeze_capture("transfer").unwrap();
    assert_eq!(
        forged_journal.seal(point),
        Err(LocalStagingError::Staging(StagingError::SourceMismatch))
    );
    assert_eq!(
        forged_journal.with_sealed_images(|_| ()),
        Err(LocalStagingError::Staging(StagingError::NotSealed))
    );
    forged_baseline
        .journal(db.capture_journal("transfer", 0, 10).unwrap().remove(0))
        .unwrap();
    forged_baseline.seal(point).unwrap();
    forged_baseline
        .with_sealed_images(|images| {
            assert_eq!(
                images.get(b"key".as_slice()).unwrap().value,
                Some(Value::Str("updated".into()))
            );
        })
        .unwrap();

    let db = Db::new();
    db.set("key".into(), "original".into()).unwrap();
    db.begin_capture("transfer".into(), interval()).unwrap();
    let mut forged = db.capture_staging("transfer").unwrap();
    forged.snapshot(image("key", 0, Some("forged"))).unwrap();
    let point = db.freeze_capture("transfer").unwrap();
    assert_eq!(
        forged.seal(point),
        Err(LocalStagingError::Staging(StagingError::SourceMismatch))
    );
}

#[test]
fn incomplete_local_stage_can_catch_up_and_seal() {
    let db = Db::new();
    db.set("key".into(), "original".into()).unwrap();
    db.begin_capture("transfer".into(), interval()).unwrap();
    let mut staging = db.capture_staging("transfer").unwrap();
    staging
        .snapshot(db.capture_snapshot("transfer", b"key").unwrap())
        .unwrap();
    db.set("key".into(), "updated".into()).unwrap();
    let point = db.freeze_capture("transfer").unwrap();
    assert_eq!(
        staging.seal(point),
        Err(LocalStagingError::Staging(StagingError::IncompleteJournal))
    );
    staging
        .journal(db.capture_journal("transfer", 0, 10).unwrap().remove(0))
        .unwrap();
    staging.seal(point).unwrap();
}

#[test]
fn local_staging_rejects_reused_capture_id() {
    let db = Db::new();
    db.begin_capture("transfer".into(), interval()).unwrap();
    let mut staging = db.capture_staging("transfer").unwrap();
    let old = db.freeze_capture("transfer").unwrap();
    staging.seal(old).unwrap();
    db.resume_capture("transfer", old).unwrap();
    db.cancel_capture("transfer").unwrap();
    db.begin_capture("transfer".into(), interval()).unwrap();
    let current = db.freeze_capture("transfer").unwrap();
    assert_eq!(
        staging.with_sealed_images(|_| ()),
        Err(LocalStagingError::Capture(CaptureError::StaleCapture))
    );
    assert_eq!(
        staging.seal(current),
        Err(LocalStagingError::Capture(CaptureError::StaleCapture))
    );
}

#[test]
fn local_seal_rejects_old_freeze_even_with_same_watermark() {
    let db = Db::new();
    db.begin_capture("transfer".into(), interval()).unwrap();
    let mut staging = db.capture_staging("transfer").unwrap();
    let old = db.freeze_capture("transfer").unwrap();
    db.resume_capture("transfer", old).unwrap();
    let current = db.freeze_capture("transfer").unwrap();
    assert_eq!(old.watermark, current.watermark);
    assert_eq!(
        staging.seal(old),
        Err(LocalStagingError::Capture(CaptureError::StaleFreeze))
    );
    staging.seal(current).unwrap();
}

#[test]
fn local_inspection_holds_the_freeze_until_callback_finishes() {
    use std::sync::mpsc;
    use std::time::Duration;
    let db = Db::new();
    db.begin_capture("transfer".into(), interval()).unwrap();
    let mut staging = db.capture_staging("transfer").unwrap();
    let point = db.freeze_capture("transfer").unwrap();
    staging.seal(point).unwrap();
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let inspection = std::thread::spawn(move || {
        staging
            .with_sealed_images(|_| {
                entered_tx.send(()).unwrap();
                release_rx.recv().unwrap();
            })
            .unwrap();
        staging
    });
    entered_rx.recv().unwrap();
    let resume_db = db.clone();
    let (started_tx, started_rx) = mpsc::channel();
    let (done_tx, done_rx) = mpsc::channel();
    let resume = std::thread::spawn(move || {
        started_tx.send(()).unwrap();
        done_tx
            .send(resume_db.resume_capture("transfer", point))
            .unwrap();
    });
    started_rx.recv().unwrap();
    assert_eq!(
        done_rx.recv_timeout(Duration::from_millis(100)),
        Err(mpsc::RecvTimeoutError::Timeout)
    );
    release_tx.send(()).unwrap();
    let staging = inspection.join().unwrap();
    done_rx
        .recv_timeout(Duration::from_secs(5))
        .unwrap()
        .unwrap();
    resume.join().unwrap();
    assert_eq!(
        staging.with_sealed_images(|_| ()),
        Err(LocalStagingError::Capture(CaptureError::NotFrozen))
    );
}

#[test]
fn local_seal_cannot_race_a_resume_into_valid_staging() {
    use std::sync::{Arc, Barrier};
    let db = Db::new();
    db.begin_capture("transfer".into(), interval()).unwrap();
    let mut staging = db.capture_staging("transfer").unwrap();
    let point = db.freeze_capture("transfer").unwrap();
    let barrier = Arc::new(Barrier::new(2));
    let wait = Arc::clone(&barrier);
    let thread = std::thread::spawn(move || {
        wait.wait();
        let result = staging.seal(point);
        (staging, result)
    });
    barrier.wait();
    db.resume_capture("transfer", point).unwrap();
    let (staging, result) = thread.join().unwrap();
    match result {
        Ok(()) => assert_eq!(
            staging.with_sealed_images(|_| ()),
            Err(LocalStagingError::Capture(CaptureError::NotFrozen))
        ),
        Err(error) => assert_eq!(error, LocalStagingError::Capture(CaptureError::NotFrozen)),
    }
}
