use micro_redis::{
    connection::Connection,
    coordinator::{self, RingView},
    ring::HashRing,
    router,
    routing::EffectiveRouting,
    server::{self, Ownership},
    Client, Db, Frame,
};
use tokio::net::TcpListener;

#[tokio::test]
async fn nodes_and_router_use_a_published_partial_view() {
    let first = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let second = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addresses = vec![
        first.local_addr().unwrap().to_string(),
        second.local_addr().unwrap().to_string(),
    ];
    let old = HashRing::new(&addresses[..1], 100).unwrap();
    let desired = HashRing::new(&addresses, 100).unwrap();
    let mut partial = EffectiveRouting::new(4, old.clone(), &desired).unwrap();
    let index = partial
        .intervals()
        .iter()
        .enumerate()
        .max_by_key(|(_, interval)| {
            interval
                .end_inclusive
                .wrapping_sub(interval.start_exclusive)
        })
        .unwrap()
        .0;
    partial.mark_transferred(index).unwrap();
    let moved_key = (0..100_000)
        .map(|index| format!("moved-{index}"))
        .find(|key| partial.owner(key.as_bytes()) == addresses[1])
        .expect("test needs a key in the completed interval");
    let pending_key = (0..100_000)
        .map(|index| format!("pending-{index}"))
        .find(|key| {
            desired.owner(key.as_bytes()) == addresses[1]
                && partial.owner(key.as_bytes()) == addresses[0]
        })
        .expect("test needs a key in an untransferred interval");

    let reply = RingView::transition(partial.clone()).to_frame().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let coordinator_address = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            let reply = reply.clone();
            tokio::spawn(async move {
                let mut conn = Connection::new(socket);
                assert_eq!(
                    conn.read_request().await.unwrap(),
                    Some(Frame::Array(vec![Frame::bulk("RING")]))
                );
                conn.write_frame(&reply).await.unwrap();
                conn.flush().await.unwrap();
            });
        }
    });

    let view = coordinator::fetch_ring(&coordinator_address).await.unwrap();
    assert_eq!(view, RingView::transition(partial));
    let first_db = Db::new();
    let second_db = Db::new();
    for (listener, address, db) in [
        (first, &addresses[0], first_db.clone()),
        (second, &addresses[1], second_db.clone()),
    ] {
        let ownership = Ownership::new(address.clone(), view.clone()).unwrap();
        tokio::spawn(server::run_cluster(listener, db, ownership));
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let router_address = listener.local_addr().unwrap();
    tokio::spawn(router::run_with_coordinator(
        listener,
        RingView::stable(4, old).unwrap(),
        coordinator_address.clone(),
    ));
    let mut client = Client::connect(router_address).await.unwrap();
    for key in [&moved_key, &pending_key] {
        assert_eq!(
            client
                .command(["SET".to_owned(), key.clone(), "value".into()])
                .await
                .unwrap(),
            Frame::ok()
        );
        assert_eq!(
            client
                .command(["GET".to_owned(), key.clone()])
                .await
                .unwrap(),
            Frame::bulk("value")
        );
    }
    assert!(first_db.get(pending_key.as_bytes()).unwrap().is_some());
    assert!(first_db.get(moved_key.as_bytes()).unwrap().is_none());
    assert!(second_db.get(moved_key.as_bytes()).unwrap().is_some());
    assert!(second_db.get(pending_key.as_bytes()).unwrap().is_none());

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let second_router_address = listener.local_addr().unwrap();
    tokio::spawn(router::run_with_coordinator(
        listener,
        view,
        coordinator_address,
    ));
    let mut second_router = Client::connect(second_router_address).await.unwrap();
    assert_eq!(
        second_router
            .command(["GET".to_owned(), moved_key.clone()])
            .await
            .unwrap(),
        Frame::bulk("value")
    );

    let mut wrong_node = Client::connect(&addresses[0]).await.unwrap();
    assert_eq!(
        wrong_node
            .command(["GET".to_owned(), moved_key])
            .await
            .unwrap(),
        Frame::error(format!("MRC.MOVED 5 {}", addresses[1]))
    );
}
