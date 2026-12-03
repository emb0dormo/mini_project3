use std::process::Stdio;
use std::time::Duration;

use bytes::Bytes;
use micro_redis::{
    coordinator::{self, Coordinator},
    router,
    server::{self, Ownership},
    Client, Db, Frame,
};
use tokio::net::TcpListener;
use tokio::process::Command;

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
async fn storage_rejects_wrong_owner_and_router_uses_correct_owner() {
    let first = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let second = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addresses = vec![
        first.local_addr().unwrap().to_string(),
        second.local_addr().unwrap().to_string(),
    ];
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let coordinator_address = listener.local_addr().unwrap().to_string();
    tokio::spawn(coordinator::run(
        listener,
        Coordinator::new(addresses.clone(), 100).unwrap(),
    ));
    let view = coordinator::fetch_ring(&coordinator_address).await.unwrap();
    let keys: Vec<String> = addresses
        .iter()
        .map(|address| {
            (0..10_000)
                .map(|index| format!("key-{index}"))
                .find(|key| view.owner(key.as_bytes()) == address)
                .unwrap()
        })
        .collect();
    let list_key = (0..10_000)
        .map(|index| format!("list-{index}"))
        .find(|key| view.owner(key.as_bytes()) == addresses[1])
        .unwrap();
    for (listener, address) in [(first, &addresses[0]), (second, &addresses[1])] {
        let view = coordinator::fetch_ring(&coordinator_address).await.unwrap();
        let ownership = Ownership::new(address.clone(), view).unwrap();
        tokio::spawn(server::run_cluster(listener, Db::new(), ownership));
    }

    let mut node = Client::connect(&addresses[0]).await.unwrap();
    let refusal = Frame::error(format!("MRC.MOVED 0 {}", addresses[1]));
    for args in [
        vec!["GET", &keys[1]],
        vec!["SET", &keys[1], "value"],
        vec!["RPUSH", &keys[1], "value"],
        vec!["LPUSH", &keys[1], "value"],
        vec!["LRANGE", &keys[1], "0", "-1"],
        vec!["LLEN", &keys[1]],
        vec!["EXISTS", &keys[0], &keys[1]],
    ] {
        assert_eq!(request(&mut node, &args).await, refusal);
    }
    assert_eq!(
        node.command(["MRC.KEYCOUNT"]).await.unwrap(),
        Frame::Integer(0)
    );
    assert_eq!(
        node.command(["PING"]).await.unwrap(),
        Frame::Simple("PONG".into())
    );
    assert_eq!(
        request(&mut node, &["SET", &keys[0], "local"]).await,
        Frame::ok()
    );
    assert_eq!(
        request(&mut node, &["GET", &keys[0]]).await,
        Frame::bulk("local")
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let router_address = listener.local_addr().unwrap();
    tokio::spawn(router::run_with_coordinator(
        listener,
        view,
        coordinator_address,
    ));
    let mut client = Client::connect(router_address).await.unwrap();
    assert_eq!(
        request(&mut client, &["SET", &keys[1], "routed"]).await,
        Frame::ok()
    );
    assert_eq!(
        request(&mut client, &["GET", &keys[1]]).await,
        Frame::bulk("routed")
    );
    assert_eq!(
        request(&mut client, &["EXISTS", &keys[0], &keys[1]]).await,
        Frame::Integer(2)
    );
    assert_eq!(
        request(&mut client, &["RPUSH", &list_key, "a"]).await,
        Frame::Integer(1)
    );
    assert_eq!(
        request(&mut client, &["LPUSH", &list_key, "b"]).await,
        Frame::Integer(2)
    );
    assert_eq!(
        request(&mut client, &["LRANGE", &list_key, "0", "-1"]).await,
        Frame::Array(vec![Frame::bulk("b"), Frame::bulk("a")])
    );
    assert_eq!(
        request(&mut client, &["LLEN", &list_key]).await,
        Frame::Integer(2)
    );
}

#[tokio::test]
async fn storage_binary_requires_coordinator_membership() {
    let reserved = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let node_address = reserved.local_addr().unwrap().to_string();
    drop(reserved);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let coordinator_address = listener.local_addr().unwrap().to_string();
    tokio::spawn(coordinator::run(
        listener,
        Coordinator::new(vec![node_address.clone()], 10).unwrap(),
    ));

    let output = Command::new(env!("CARGO_BIN_EXE_storage-node"))
        .args([
            "--address",
            "not-a-member:1234",
            "--coordinator",
            &coordinator_address,
        ])
        .output()
        .await
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("not in the coordinator ring"));

    let mut child = Command::new(env!("CARGO_BIN_EXE_storage-node"))
        .args([
            "--address",
            &node_address,
            "--coordinator",
            &coordinator_address,
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut client = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Ok(client) = Client::connect(&node_address).await {
                break client;
            }
            if let Some(status) = child.try_wait().unwrap() {
                panic!("storage node exited before accepting connections: {status}");
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("storage node did not start");
    assert_eq!(
        client.command(["SET", "key", "value"]).await.unwrap(),
        Frame::ok()
    );
    assert_eq!(
        client.command(["GET", "key"]).await.unwrap(),
        Frame::bulk("value")
    );
    child.kill().await.unwrap();
}
