use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc,
};
use std::time::Duration;

use bytes::Bytes;
use micro_redis::{
    cmd::Command,
    connection::Connection,
    coordinator::RingView,
    db::End,
    ring::HashRing,
    router,
    routing::Interval,
    server::{self, Ownership},
    Client, Db, Frame,
};
use tokio::net::TcpListener;
use xxhash_rust::xxh3::xxh3_64;

fn ring_reply(epoch: i64, nodes: &[String]) -> Frame {
    Frame::Array(vec![
        Frame::Integer(epoch),
        Frame::bulk("100"),
        Frame::Array(nodes.iter().cloned().map(Frame::bulk).collect()),
    ])
}

#[tokio::test]
async fn real_frozen_storage_waits_while_unrelated_keys_work() {
    let node = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let node_address = node.local_addr().unwrap().to_string();
    let db = Db::new();
    db.push("moving".into(), vec!["before".into()], End::Right)
        .unwrap();
    db.begin_capture(
        "transfer".into(),
        Interval {
            start_exclusive: xxh3_64(b"outside"),
            end_inclusive: xxh3_64(b"moving"),
            source: "source".into(),
            destination: "destination".into(),
            transferred: false,
        },
    )
    .unwrap();
    let freeze = db.freeze_capture("transfer").unwrap();
    tokio::spawn(server::run(node, db.clone()));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let router_address = listener.local_addr().unwrap();
    tokio::spawn(router::run(
        listener,
        HashRing::new(&[node_address], 100).unwrap(),
    ));
    let mut moving = Client::connect(router_address).await.unwrap();
    let mut pending =
        tokio::spawn(async move { moving.command(["RPUSH", "moving", "once"]).await });
    assert!(
        tokio::time::timeout(Duration::from_millis(150), &mut pending)
            .await
            .is_err()
    );
    let mut other = Client::connect(router_address).await.unwrap();
    assert_eq!(
        tokio::time::timeout(
            Duration::from_secs(5),
            other.command(["SET", "outside", "value"])
        )
        .await
        .unwrap()
        .unwrap(),
        Frame::ok()
    );
    assert!(db.capture_journal("transfer", 0, 10).unwrap().is_empty());
    db.resume_capture("transfer", freeze).unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), pending)
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        Frame::Integer(2)
    );
    assert_eq!(
        db.lrange(b"moving", 0, -1).unwrap(),
        vec![Bytes::from_static(b"before"), Bytes::from_static(b"once")]
    );
    assert_eq!(db.freeze_capture("transfer").unwrap().watermark, 1);
    assert_eq!(db.capture_journal("transfer", 0, 10).unwrap().len(), 1);
}

#[tokio::test]
async fn retries_frozen_requests_without_blocking_other_clients() {
    let node = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let node_address = node.local_addr().unwrap().to_string();
    let db = Db::new();
    db.push("list".into(), vec!["before".into()], End::Right)
        .unwrap();
    db.set("outside".into(), "initial".into()).unwrap();
    let released = Arc::new(AtomicBool::new(false));
    let attempts = Arc::new(AtomicUsize::new(0));
    let node_db = db.clone();
    let node_released = Arc::clone(&released);
    let node_attempts = Arc::clone(&attempts);
    tokio::spawn(async move {
        loop {
            let (socket, _) = node.accept().await.unwrap();
            let db = node_db.clone();
            let released = Arc::clone(&node_released);
            let attempts = Arc::clone(&node_attempts);
            tokio::spawn(async move {
                let mut conn = Connection::new(socket);
                let request = conn.read_request().await.unwrap().unwrap();
                let command = Command::parse(request).unwrap();
                let moving = match &command {
                    Command::Push { key, .. } => key.as_ref() == b"list",
                    Command::Exists(keys) => keys.iter().any(|key| key.as_ref() == b"list"),
                    _ => false,
                };
                let response = if moving && !released.load(Ordering::SeqCst) {
                    attempts.fetch_add(1, Ordering::SeqCst);
                    Frame::error("MRC.FROZEN")
                } else {
                    command.execute(&db)
                };
                conn.write_frame(&response).await.unwrap();
                conn.flush().await.unwrap();
            });
        }
    });

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let router_address = listener.local_addr().unwrap();
    tokio::spawn(router::run(
        listener,
        HashRing::new(&[node_address], 100).unwrap(),
    ));
    let mut writer = Client::connect(router_address).await.unwrap();
    let mut reader = Client::connect(router_address).await.unwrap();
    let push =
        tokio::spawn(async move { writer.command(["RPUSH", "list", "once"]).await.unwrap() });
    let exists =
        tokio::spawn(async move { reader.command(["EXISTS", "outside", "list"]).await.unwrap() });
    tokio::time::timeout(Duration::from_secs(5), async {
        while attempts.load(Ordering::SeqCst) < 3 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("router did not retry frozen requests");
    assert!(!push.is_finished());
    assert!(!exists.is_finished());
    let mut other = Client::connect(router_address).await.unwrap();
    assert_eq!(
        tokio::time::timeout(
            Duration::from_secs(5),
            other.command(["SET", "outside", "value"])
        )
        .await
        .unwrap()
        .unwrap(),
        Frame::ok()
    );
    released.store(true, Ordering::SeqCst);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), push)
            .await
            .unwrap()
            .unwrap(),
        Frame::Integer(2)
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), exists)
            .await
            .unwrap()
            .unwrap(),
        Frame::Integer(2)
    );
    assert_eq!(
        db.lrange(b"list", 0, -1).unwrap(),
        vec![Bytes::from_static(b"before"), Bytes::from_static(b"once")]
    );
}

#[tokio::test]
async fn frozen_retry_then_refreshes_on_moved() {
    let first = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let second = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addresses = vec![
        first.local_addr().unwrap().to_string(),
        second.local_addr().unwrap().to_string(),
    ];
    let old_ring = HashRing::new(&addresses[..1], 100).unwrap();
    let new_ring = HashRing::new(&addresses, 100).unwrap();
    let key = (0..10_000)
        .map(|index| format!("frozen-moving-{index}"))
        .find(|key| new_ring.owner(key.as_bytes()) == addresses[1])
        .unwrap();
    let attempts = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&attempts);
    let destination = addresses[1].clone();
    tokio::spawn(async move {
        loop {
            let (socket, _) = first.accept().await.unwrap();
            let seen = Arc::clone(&seen);
            let destination = destination.clone();
            tokio::spawn(async move {
                let mut conn = Connection::new(socket);
                assert!(conn.read_request().await.unwrap().is_some());
                let response = if seen.fetch_add(1, Ordering::SeqCst) < 2 {
                    Frame::error("MRC.FROZEN")
                } else {
                    Frame::error(format!("MRC.MOVED 1 {destination}"))
                };
                conn.write_frame(&response).await.unwrap();
                conn.flush().await.unwrap();
            });
        }
    });
    let db = Db::new();
    let ownership =
        Ownership::new(addresses[1].clone(), RingView::stable(1, new_ring).unwrap()).unwrap();
    tokio::spawn(server::run_cluster(second, db.clone(), ownership));
    let coordinator = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let coordinator_address = coordinator.local_addr().unwrap().to_string();
    let reply = ring_reply(1, &addresses);
    tokio::spawn(mock_coordinator(
        coordinator,
        reply.clone(),
        reply,
        Arc::new(AtomicUsize::new(0)),
    ));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let router_address = listener.local_addr().unwrap();
    tokio::spawn(router::run_with_coordinator(
        listener,
        RingView::stable(0, old_ring).unwrap(),
        coordinator_address,
    ));
    let mut client = Client::connect(router_address).await.unwrap();
    assert_eq!(
        tokio::time::timeout(
            Duration::from_secs(5),
            client.command(["RPUSH".to_owned(), key.clone(), "item".into()])
        )
        .await
        .unwrap()
        .unwrap(),
        Frame::Integer(1)
    );
    assert!(attempts.load(Ordering::SeqCst) >= 3);
    assert_eq!(
        db.lrange(key.as_bytes(), 0, -1).unwrap(),
        vec![Bytes::from_static(b"item")]
    );
}

#[tokio::test]
async fn does_not_retry_ambiguous_failure_after_freeze() {
    let node = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let node_address = node.local_addr().unwrap().to_string();
    let attempts = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&attempts);
    tokio::spawn(async move {
        loop {
            let (socket, _) = node.accept().await.unwrap();
            let seen = Arc::clone(&seen);
            tokio::spawn(async move {
                let mut conn = Connection::new(socket);
                assert!(conn.read_request().await.unwrap().is_some());
                if seen.fetch_add(1, Ordering::SeqCst) == 0 {
                    conn.write_frame(&Frame::error("MRC.FROZEN")).await.unwrap();
                    conn.flush().await.unwrap();
                }
            });
        }
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let router_address = listener.local_addr().unwrap();
    tokio::spawn(router::run(
        listener,
        HashRing::new(&[node_address], 100).unwrap(),
    ));
    let mut client = Client::connect(router_address).await.unwrap();
    assert_eq!(
        tokio::time::timeout(
            Duration::from_secs(5),
            client.command(["RPUSH", "key", "item"])
        )
        .await
        .unwrap()
        .unwrap(),
        Frame::error("ERR routing failed")
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn does_not_retry_other_errors_with_a_frozen_prefix() {
    let node = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let node_address = node.local_addr().unwrap().to_string();
    let attempts = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&attempts);
    tokio::spawn(async move {
        loop {
            let (socket, _) = node.accept().await.unwrap();
            let seen = Arc::clone(&seen);
            tokio::spawn(async move {
                let mut conn = Connection::new(socket);
                assert!(conn.read_request().await.unwrap().is_some());
                seen.fetch_add(1, Ordering::SeqCst);
                conn.write_frame(&Frame::error("MRC.FROZEN unexpected"))
                    .await
                    .unwrap();
                conn.flush().await.unwrap();
            });
        }
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let router_address = listener.local_addr().unwrap();
    tokio::spawn(router::run(
        listener,
        HashRing::new(&[node_address], 100).unwrap(),
    ));
    let mut client = Client::connect(router_address).await.unwrap();
    assert_eq!(
        tokio::time::timeout(
            Duration::from_secs(5),
            client.command(["RPUSH", "key", "item"])
        )
        .await
        .unwrap()
        .unwrap(),
        Frame::error("MRC.FROZEN unexpected")
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
}

async fn mock_coordinator(
    listener: TcpListener,
    first: Frame,
    later: Frame,
    requests: Arc<AtomicUsize>,
) {
    loop {
        let (socket, _) = listener.accept().await.unwrap();
        let first = first.clone();
        let later = later.clone();
        let requests = Arc::clone(&requests);
        tokio::spawn(async move {
            let mut conn = Connection::new(socket);
            assert_eq!(
                conn.read_request().await.unwrap(),
                Some(Frame::Array(vec![Frame::bulk("RING")]))
            );
            let reply = if requests.fetch_add(1, Ordering::SeqCst) == 0 {
                first
            } else {
                later
            };
            conn.write_frame(&reply).await.unwrap();
            conn.flush().await.unwrap();
        });
    }
}

#[tokio::test]
async fn refreshes_stale_ring_and_retries_only_the_refused_requests() {
    let first = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let second = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addresses = vec![
        first.local_addr().unwrap().to_string(),
        second.local_addr().unwrap().to_string(),
    ];
    let old_ring = HashRing::new(&addresses[..1], 100).unwrap();
    let new_ring = HashRing::new(&addresses, 100).unwrap();
    let key = (0..10_000)
        .map(|index| format!("moving-{index}"))
        .find(|key| new_ring.owner(key.as_bytes()) == addresses[1])
        .unwrap();
    let first_db = Db::new();
    let second_db = Db::new();
    for (listener, address, db) in [
        (first, &addresses[0], first_db.clone()),
        (second, &addresses[1], second_db.clone()),
    ] {
        let ownership = Ownership::new(
            address.clone(),
            RingView::stable(1, new_ring.clone()).unwrap(),
        )
        .unwrap();
        tokio::spawn(server::run_cluster(listener, db, ownership));
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let coordinator_address = listener.local_addr().unwrap().to_string();
    let requests = Arc::new(AtomicUsize::new(0));
    tokio::spawn(mock_coordinator(
        listener,
        ring_reply(0, &addresses[..1]),
        ring_reply(1, &addresses),
        Arc::clone(&requests),
    ));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let router_address = listener.local_addr().unwrap();
    tokio::spawn(router::run_with_coordinator(
        listener,
        RingView::stable(0, old_ring).unwrap(),
        coordinator_address,
    ));

    let mut writer = Client::connect(router_address).await.unwrap();
    let mut reader = Client::connect(router_address).await.unwrap();
    let (push, exists) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(
            writer.command(["RPUSH".to_owned(), key.clone(), "item".into()]),
            async {
                while requests.load(Ordering::SeqCst) < 2 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                reader.command(["EXISTS".to_owned(), key.clone()]).await
            },
        )
    })
    .await
    .expect("router did not refresh its stale ring");
    assert_eq!(push.unwrap(), Frame::Integer(1));
    assert!(matches!(exists.unwrap(), Frame::Integer(0 | 1)));
    assert_eq!(
        writer
            .command(["LRANGE".to_owned(), key.clone(), "0".into(), "-1".into()])
            .await
            .unwrap(),
        Frame::Array(vec![Frame::bulk("item")])
    );
    assert_eq!(first_db.key_count(), 0);
    assert_eq!(second_db.key_count(), 1);
    assert!(requests.load(Ordering::SeqCst) >= 2);
}

#[tokio::test]
async fn rejects_a_refusal_that_cannot_advance_the_ring() {
    let node = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = node.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        let (socket, _) = node.accept().await.unwrap();
        let mut conn = Connection::new(socket);
        assert!(conn.read_request().await.unwrap().is_some());
        conn.write_frame(&Frame::error("MRC.MOVED 0 other-node"))
            .await
            .unwrap();
        conn.flush().await.unwrap();
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let coordinator_address = listener.local_addr().unwrap().to_string();
    let reply = ring_reply(0, std::slice::from_ref(&address));
    tokio::spawn(mock_coordinator(
        listener,
        reply.clone(),
        reply,
        Arc::new(AtomicUsize::new(0)),
    ));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let router_address = listener.local_addr().unwrap();
    tokio::spawn(router::run_with_coordinator(
        listener,
        RingView::stable(0, HashRing::new(&[address], 100).unwrap()).unwrap(),
        coordinator_address,
    ));
    let mut client = Client::connect(router_address).await.unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), client.command(["GET", "key"]))
            .await
            .expect("router kept retrying an unchanged ring")
            .unwrap(),
        Frame::error("ERR routing failed")
    );
}

#[tokio::test]
async fn does_not_retry_an_ambiguous_network_failure() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let node_address = listener.local_addr().unwrap().to_string();
    let attempts = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&attempts);
    tokio::spawn(async move {
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            let seen = Arc::clone(&seen);
            tokio::spawn(async move {
                let mut conn = Connection::new(socket);
                assert!(conn.read_request().await.unwrap().is_some());
                seen.fetch_add(1, Ordering::SeqCst);
            });
        }
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let router_address = listener.local_addr().unwrap();
    tokio::spawn(router::run_with_coordinator(
        listener,
        RingView::stable(0, HashRing::new(&[node_address], 100).unwrap()).unwrap(),
        "127.0.0.1:1".to_owned(),
    ));
    let mut client = Client::connect(router_address).await.unwrap();
    assert_eq!(
        client.command(["RPUSH", "key", "item"]).await.unwrap(),
        Frame::error("ERR routing failed")
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn rejects_different_ring_for_same_epoch() {
    let first = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let second = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addresses = vec![
        first.local_addr().unwrap().to_string(),
        second.local_addr().unwrap().to_string(),
    ];
    let new_ring = HashRing::new(&addresses, 100).unwrap();
    let key = (0..10_000)
        .map(|index| format!("different-{index}"))
        .find(|key| new_ring.owner(key.as_bytes()) == addresses[1])
        .unwrap();
    let ownership =
        Ownership::new(addresses[0].clone(), RingView::stable(1, new_ring).unwrap()).unwrap();
    tokio::spawn(server::run_cluster(first, Db::new(), ownership));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let coordinator_address = listener.local_addr().unwrap().to_string();
    let reply = ring_reply(0, &addresses);
    tokio::spawn(mock_coordinator(
        listener,
        reply.clone(),
        reply,
        Arc::new(AtomicUsize::new(0)),
    ));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let router_address = listener.local_addr().unwrap();
    tokio::spawn(router::run_with_coordinator(
        listener,
        RingView::stable(0, HashRing::new(&addresses[..1], 100).unwrap()).unwrap(),
        coordinator_address,
    ));
    let mut client = Client::connect(router_address).await.unwrap();
    assert_eq!(
        client.command(["GET".to_owned(), key]).await.unwrap(),
        Frame::error("ERR routing failed")
    );
}
