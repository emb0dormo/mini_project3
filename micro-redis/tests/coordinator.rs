use std::process::Stdio;
use std::time::Duration;

use micro_redis::{
    coordinator::{self, Coordinator, NodeStatus, Status},
    ring::HashRing,
    server, Client, Db, Frame,
};
use tokio::net::TcpListener;
use tokio::process::Command;

#[tokio::test]
async fn status_reports_live_node_counts_and_cli_output() {
    let mut addresses = Vec::new();
    for _ in 0..2 {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        addresses.push(listener.local_addr().unwrap().to_string());
        tokio::spawn(server::run(listener, Db::new()));
    }
    let coordinator = Coordinator::new(addresses.clone(), 100).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let coordinator_address = listener.local_addr().unwrap().to_string();
    tokio::spawn(coordinator::run(listener, coordinator));

    let initial = coordinator::fetch_status(&coordinator_address)
        .await
        .unwrap();
    assert_eq!(
        initial,
        Status {
            epoch: 0,
            progress: "idle".into(),
            nodes: addresses
                .iter()
                .map(|address| NodeStatus {
                    address: address.clone(),
                    keys: 0,
                })
                .collect(),
        }
    );

    let mut first = Client::connect(&addresses[0]).await.unwrap();
    assert_eq!(
        first.command(["SET", "one", "value"]).await.unwrap(),
        Frame::ok()
    );
    assert_eq!(
        first.command(["SET", "one", "updated"]).await.unwrap(),
        Frame::ok()
    );
    let mut second = Client::connect(&addresses[1]).await.unwrap();
    assert_eq!(
        second.command(["RPUSH", "list", "x"]).await.unwrap(),
        Frame::Integer(1)
    );
    assert_eq!(
        second.command(["SET", "other", "value"]).await.unwrap(),
        Frame::ok()
    );

    let status = coordinator::fetch_status(&coordinator_address)
        .await
        .unwrap();
    assert_eq!(status.nodes[0].keys, 1);
    assert_eq!(status.nodes[1].keys, 2);

    let output = Command::new(env!("CARGO_BIN_EXE_cluster-ctl"))
        .args(["--coordinator", &coordinator_address, "status"])
        .output()
        .await
        .unwrap();
    assert!(output.status.success(), "{:?}", output);
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(stdout.contains("Epoch: 0"));
    assert!(stdout.contains("Change: idle"));
    assert!(stdout.contains(&format!("{}: 1 keys", addresses[0])));
    assert!(stdout.contains(&format!("{}: 2 keys", addresses[1])));

    let mut control = Client::connect(&coordinator_address).await.unwrap();
    assert!(matches!(
        control.command(["STATUS", "extra"]).await.unwrap(),
        Frame::Error(_)
    ));
}

#[tokio::test]
async fn router_binary_fetches_coordinator_ring_at_startup() {
    let mut addresses = Vec::new();
    for _ in 0..2 {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        addresses.push(listener.local_addr().unwrap().to_string());
        tokio::spawn(server::run(listener, Db::new()));
    }
    let coordinator = Coordinator::new(addresses.clone(), 7).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let coordinator_address = listener.local_addr().unwrap().to_string();
    tokio::spawn(coordinator::run(listener, coordinator));

    let view = coordinator::fetch_ring(&coordinator_address).await.unwrap();
    assert_eq!(view.epoch, 0);
    let expected = HashRing::new(&addresses, 7).unwrap();
    let default_ring = HashRing::new(&addresses, 100).unwrap();
    let key = (0..10_000)
        .map(|index| format!("ring-key-{index}"))
        .find(|key| expected.owner(key.as_bytes()) != default_ring.owner(key.as_bytes()))
        .expect("test needs a key sensitive to the virtual-node count");
    let expected_owner = expected.owner(key.as_bytes());
    assert_eq!(view.ring.owner(key.as_bytes()), expected_owner);

    let reserved = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let router_address = reserved.local_addr().unwrap().to_string();
    drop(reserved);
    let mut router = Command::new(env!("CARGO_BIN_EXE_router"))
        .args([
            "--bind",
            &router_address,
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
            if let Ok(client) = Client::connect(&router_address).await {
                break client;
            }
            if let Some(status) = router.try_wait().unwrap() {
                panic!("router exited before accepting connections: {status}");
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("router did not start");
    assert_eq!(
        client
            .command(["SET".to_owned(), key.clone(), "value".into()])
            .await
            .unwrap(),
        Frame::ok()
    );
    for address in &addresses {
        let mut node = Client::connect(address).await.unwrap();
        let value = node.command(["GET".to_owned(), key.clone()]).await.unwrap();
        assert_eq!(
            value,
            if address == expected_owner {
                Frame::bulk("value")
            } else {
                Frame::Null
            }
        );
    }
    router.kill().await.unwrap();
}

#[tokio::test]
async fn router_fails_to_start_without_a_coordinator() {
    let unavailable = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = unavailable.local_addr().unwrap().to_string();
    drop(unavailable);
    let output = Command::new(env!("CARGO_BIN_EXE_router"))
        .args(["--bind", "127.0.0.1:0", "--coordinator", &address])
        .output()
        .await
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("fetching coordinator ring"));
}

#[tokio::test]
async fn status_fails_if_a_node_is_unavailable() {
    let unavailable = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let node_address = unavailable.local_addr().unwrap().to_string();
    drop(unavailable);
    let coordinator = Coordinator::new(vec![node_address.clone()], 1).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    tokio::spawn(coordinator::run(listener, coordinator));

    let error = coordinator::fetch_status(&address).await.unwrap_err();
    assert!(error.to_string().contains(&node_address));
    let output = Command::new(env!("CARGO_BIN_EXE_cluster-ctl"))
        .args(["--coordinator", &address, "status"])
        .output()
        .await
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains(&node_address));
}
