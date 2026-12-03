use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use std::time::Duration;

use micro_redis::{
    connection::Connection,
    coordinator::RingView,
    ring::HashRing,
    router,
    server::{self, Ownership},
    Client, Db, Frame,
};
use tokio::net::TcpListener;

fn ring_reply(epoch: i64, nodes: &[String]) -> Frame {
    Frame::Array(vec![
        Frame::Integer(epoch),
        Frame::bulk("100"),
        Frame::Array(nodes.iter().cloned().map(Frame::bulk).collect()),
    ])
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
            RingView {
                epoch: 1,
                ring: new_ring.clone(),
            },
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
        RingView {
            epoch: 0,
            ring: old_ring,
        },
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
    assert_eq!(first_db.with_data(|data| data.len()), 0);
    assert_eq!(second_db.with_data(|data| data.len()), 1);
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
        RingView {
            epoch: 0,
            ring: HashRing::new(&[address], 100).unwrap(),
        },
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
        RingView {
            epoch: 0,
            ring: HashRing::new(&[node_address], 100).unwrap(),
        },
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
    let ownership = Ownership::new(
        addresses[0].clone(),
        RingView {
            epoch: 1,
            ring: new_ring,
        },
    )
    .unwrap();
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
        RingView {
            epoch: 0,
            ring: HashRing::new(&addresses[..1], 100).unwrap(),
        },
        coordinator_address,
    ));
    let mut client = Client::connect(router_address).await.unwrap();
    assert_eq!(
        client.command(["GET".to_owned(), key]).await.unwrap(),
        Frame::error("ERR routing failed")
    );
}
