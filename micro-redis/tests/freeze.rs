use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    mpsc, Arc, Barrier,
};

use bytes::Bytes;
use micro_redis::{
    coordinator::RingView,
    db::{CaptureError, DbError, End, Value},
    ring::HashRing,
    routing::Interval,
    server::{self, Ownership},
    staging::Staging,
    Client, Db, Frame,
};
use tokio::net::TcpListener;
use xxhash_rust::xxh3::xxh3_64;

fn interval() -> Interval {
    Interval {
        start_exclusive: xxh3_64(b"outside"),
        end_inclusive: xxh3_64(b"moving"),
        source: "source".into(),
        destination: "destination".into(),
        transferred: false,
    }
}

#[test]
fn empty_capture_freezes_at_zero_and_rejects_missing_keys() {
    let db = Db::new();
    assert_eq!(db.freeze_capture("transfer"), Err(CaptureError::NotActive));
    let full_ring = Interval {
        start_exclusive: 0,
        end_inclusive: 0,
        ..interval()
    };
    db.begin_capture("transfer".into(), full_ring).unwrap();
    assert_eq!(db.freeze_capture("transfer").unwrap().watermark, 0);
    assert_eq!(db.get(b"missing"), Err(DbError::Frozen));
    assert_eq!(db.capture_journal("transfer", 0, 10).unwrap().len(), 0);
}

async fn request(client: &mut Client, args: &[&str]) -> Frame {
    client
        .command(
            args.iter()
                .map(|arg| Bytes::copy_from_slice(arg.as_bytes())),
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn frozen_interval_rejects_storage_requests_without_mutation() {
    let db = Db::new();
    let interval = interval();
    assert!(interval.contains(xxh3_64(b"moving")));
    assert!(!interval.contains(xxh3_64(b"outside")));
    let keys: Vec<String> = (0..100_000)
        .map(|index| format!("candidate-{index}"))
        .filter(|key| interval.contains(xxh3_64(key.as_bytes())))
        .take(2)
        .collect();
    assert_eq!(keys.len(), 2);
    let (list, absent) = (&keys[0], &keys[1]);
    db.set("moving".into(), "before".into()).unwrap();
    db.set("outside".into(), "before".into()).unwrap();
    let baseline = db
        .begin_capture("transfer".into(), interval.clone())
        .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let ring = HashRing::new(&[address.clone()], 10).unwrap();
    let ownership = Ownership::new(address.clone(), RingView::stable(0, ring).unwrap()).unwrap();
    tokio::spawn(server::run_cluster(listener, db.clone(), ownership));
    let mut client = Client::connect(&address).await.unwrap();
    assert_eq!(
        client.command(["SET", "moving", "updated"]).await.unwrap(),
        Frame::ok()
    );
    assert_eq!(
        request(&mut client, &["RPUSH", list, "one"]).await,
        Frame::Integer(1)
    );
    assert_eq!(db.freeze_capture("wrong"), Err(CaptureError::WrongId));
    let freeze = db.freeze_capture("transfer").unwrap();
    assert_eq!(freeze.watermark, 2);
    assert_eq!(db.freeze_capture("transfer"), Ok(freeze));
    assert_eq!(db.cancel_capture("transfer"), Err(CaptureError::Frozen));

    for args in [
        vec!["GET", "moving"],
        vec!["SET", "moving", "blocked"],
        vec!["SET", absent, "blocked"],
        vec!["GET", absent],
        vec!["RPUSH", list, "blocked"],
        vec!["LPUSH", list, "blocked"],
        vec!["LRANGE", list, "0", "-1"],
        vec!["LLEN", list],
        vec!["EXISTS", "outside", "moving"],
        vec!["EXISTS", "outside", absent],
    ] {
        assert_eq!(
            request(&mut client, &args).await,
            Frame::error("MRC.FROZEN")
        );
    }
    assert_eq!(
        client.command(["SET", "outside", "after"]).await.unwrap(),
        Frame::ok()
    );
    assert_eq!(
        client.command(["GET", "outside"]).await.unwrap(),
        Frame::bulk("after")
    );
    assert_eq!(
        client.command(["EXISTS", "outside"]).await.unwrap(),
        Frame::Integer(1)
    );
    assert_eq!(
        client.command(["MRC.KEYCOUNT"]).await.unwrap(),
        Frame::Integer(3)
    );

    let called = AtomicBool::new(false);
    assert_eq!(
        db.with_data(|_| called.store(true, Ordering::SeqCst)),
        Err(DbError::Frozen)
    );
    assert!(!called.load(Ordering::SeqCst));
    assert_eq!(
        db.set(Bytes::copy_from_slice(absent.as_bytes()), "blocked".into()),
        Err(DbError::Frozen)
    );
    let journal = db.capture_journal("transfer", 0, 10).unwrap();
    assert_eq!(journal.len(), 2);
    let mut staging = Staging::new(interval, baseline.clone()).unwrap();
    for key in baseline {
        staging
            .snapshot(db.capture_snapshot("transfer", &key).unwrap())
            .unwrap();
    }
    for image in journal {
        staging.journal(image).unwrap();
    }
    staging.seal(freeze.watermark).unwrap();
    let images = staging.sealed_images().unwrap();
    assert_eq!(
        images.get(b"moving".as_slice()).unwrap().value,
        Some(Value::Str("updated".into()))
    );
    assert!(
        matches!(&images.get(list.as_bytes()).unwrap().value, Some(Value::List(values)) if values.len() == 1)
    );
    assert!(!images.contains_key(absent.as_bytes()));
}

#[test]
fn freeze_waits_for_in_progress_internal_mutation() {
    let db = Db::new();
    let full_ring = Interval {
        start_exclusive: 0,
        end_inclusive: 0,
        ..interval()
    };
    db.begin_capture("race".into(), full_ring).unwrap();
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let writer_db = db.clone();
    let writer = std::thread::spawn(move || {
        writer_db
            .with_data(|data| {
                data.insert("key".into(), Value::Str("value".into()));
                entered_tx.send(()).unwrap();
                release_rx.recv().unwrap();
            })
            .unwrap();
    });
    entered_rx.recv().unwrap();
    let freezer_db = db.clone();
    let (started_tx, started_rx) = mpsc::channel();
    let freezer = std::thread::spawn(move || {
        started_tx.send(()).unwrap();
        freezer_db.freeze_capture("race").unwrap()
    });
    started_rx.recv().unwrap();
    release_tx.send(()).unwrap();
    writer.join().unwrap();
    assert_eq!(freezer.join().unwrap().watermark, 1);
    let journal = db.capture_journal("race", 0, 10).unwrap();
    assert_eq!(journal.len(), 1);
    assert_eq!(journal[0].value, Some(Value::Str("value".into())));
}

#[test]
fn freeze_watermark_includes_every_successful_concurrent_write() {
    let db = Db::new();
    let full_ring = Interval {
        start_exclusive: 0,
        end_inclusive: 0,
        ..interval()
    };
    db.begin_capture("race".into(), full_ring).unwrap();
    db.push("list".into(), vec!["initial".into()], End::Right)
        .unwrap();
    let start = Arc::new(Barrier::new(5));
    let successful = Arc::new(AtomicUsize::new(0));
    let threads: Vec<_> = (0..4)
        .map(|_| {
            let db = db.clone();
            let start = Arc::clone(&start);
            let successful = Arc::clone(&successful);
            std::thread::spawn(move || {
                start.wait();
                for _ in 0..100 {
                    match db.push("list".into(), vec!["item".into()], End::Right) {
                        Ok(_) => {
                            successful.fetch_add(1, Ordering::SeqCst);
                        }
                        Err(DbError::Frozen) => {}
                        Err(error) => panic!("unexpected write error: {error}"),
                    }
                }
            })
        })
        .collect();
    start.wait();
    let freeze = db.freeze_capture("race").unwrap();
    for thread in threads {
        thread.join().unwrap();
    }
    assert_eq!(
        freeze.watermark,
        1 + successful.load(Ordering::SeqCst) as u64
    );
    let journal = db.capture_journal("race", 0, 500).unwrap();
    assert_eq!(journal.len() as u64, freeze.watermark);
    for (index, image) in journal.iter().enumerate() {
        assert_eq!(image.sequence, (index + 1) as u64);
        assert!(matches!(&image.value, Some(Value::List(values)) if values.len() == index + 1));
    }
    assert_eq!(db.freeze_capture("race"), Ok(freeze));
    assert_eq!(
        db.push("list".into(), vec!["late".into()], End::Right),
        Err(DbError::Frozen)
    );
}

#[test]
fn resume_preserves_the_journal_and_rejects_stale_freeze_points() {
    let db = Db::new();
    let full_ring = Interval {
        start_exclusive: 0,
        end_inclusive: 0,
        ..interval()
    };
    db.set("key".into(), "original".into()).unwrap();
    db.begin_capture("transfer".into(), full_ring.clone())
        .unwrap();
    db.set("key".into(), "first".into()).unwrap();
    let first = db.freeze_capture("transfer").unwrap();
    assert_eq!(first.watermark, 1);
    assert_eq!(
        db.resume_capture("wrong", first),
        Err(CaptureError::WrongId)
    );
    assert_eq!(db.get(b"key"), Err(DbError::Frozen));
    db.resume_capture("transfer", first).unwrap();
    assert_eq!(
        db.resume_capture("transfer", first),
        Err(CaptureError::NotFrozen)
    );

    let second = db.freeze_capture("transfer").unwrap();
    assert_eq!(second.watermark, first.watermark);
    assert_ne!(second.generation, first.generation);
    assert_eq!(
        db.resume_capture("transfer", first),
        Err(CaptureError::StaleFreeze)
    );
    assert_eq!(db.set("key".into(), "blocked".into()), Err(DbError::Frozen));
    db.resume_capture("transfer", second).unwrap();
    db.set("key".into(), "second".into()).unwrap();
    db.set("new".into(), "created".into()).unwrap();
    let third = db.freeze_capture("transfer").unwrap();
    assert_eq!(third.watermark, 3);
    let journal = db.capture_journal("transfer", 0, 10).unwrap();
    assert_eq!(
        journal
            .iter()
            .map(|image| image.sequence)
            .collect::<Vec<_>>(),
        vec![1, 2, 3]
    );
    assert_eq!(db.capture_snapshot("transfer", b"key").unwrap(), journal[1]);

    db.resume_capture("transfer", third).unwrap();
    db.cancel_capture("transfer").unwrap();
    assert_eq!(
        db.resume_capture("transfer", third),
        Err(CaptureError::NotActive)
    );
    db.begin_capture("transfer".into(), full_ring).unwrap();
    let next_capture = db.freeze_capture("transfer").unwrap();
    assert_ne!(third.generation, next_capture.generation);
    assert_eq!(
        db.resume_capture("transfer", third),
        Err(CaptureError::StaleFreeze)
    );
    assert_eq!(db.get(b"key"), Err(DbError::Frozen));
}
