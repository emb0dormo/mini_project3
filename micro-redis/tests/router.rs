use bytes::Bytes;
use micro_redis::{ring::HashRing, router, server, Client, Db, Frame};
use tokio::net::TcpListener;

async fn command(client: &mut Client, args: &[&str]) -> Frame {
    client
        .command(
            args.iter()
                .map(|arg| Bytes::copy_from_slice(arg.as_bytes())),
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn routes_commands_to_static_owners() {
    let mut addresses = Vec::new();
    for _ in 0..2 {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        addresses.push(listener.local_addr().unwrap().to_string());
        tokio::spawn(server::run(listener, Db::new()));
    }
    let ring = HashRing::new(&addresses, 100).unwrap();
    let keys: Vec<String> = addresses
        .iter()
        .map(|address| {
            (0..10_000)
                .map(|i| format!("key-{i}"))
                .find(|key| ring.owner(key.as_bytes()) == address)
                .expect("test should find a key owned by each node")
        })
        .collect();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let router_address = listener.local_addr().unwrap();
    tokio::spawn(router::run(listener, ring));
    let mut client = Client::connect(router_address).await.unwrap();

    assert_eq!(
        client.command(["PING"]).await.unwrap(),
        Frame::Simple("PONG".into())
    );
    assert_eq!(
        client.command(["PING", "hello"]).await.unwrap(),
        Frame::bulk("hello")
    );
    assert_eq!(client.command(["SELECT", "0"]).await.unwrap(), Frame::ok());
    assert!(matches!(
        client.command(["SELECT", "1"]).await.unwrap(),
        Frame::Error(_)
    ));
    assert!(matches!(
        client.command(["MRC.KEYCOUNT"]).await.unwrap(),
        Frame::Error(e) if e.starts_with("ERR unknown command")
    ));
    assert_eq!(
        command(&mut client, &["SET", &keys[0], "value"]).await,
        Frame::ok()
    );
    assert_eq!(
        command(&mut client, &["GET", &keys[0]]).await,
        Frame::bulk("value")
    );
    assert_eq!(
        command(&mut client, &["RPUSH", &keys[1], "a", "b"]).await,
        Frame::Integer(2)
    );
    assert_eq!(
        command(&mut client, &["LPUSH", &keys[1], "z"]).await,
        Frame::Integer(3)
    );
    assert_eq!(
        command(&mut client, &["LLEN", &keys[1]]).await,
        Frame::Integer(3)
    );
    assert_eq!(
        command(&mut client, &["LRANGE", &keys[1], "0", "-1"]).await,
        Frame::Array(vec![Frame::bulk("z"), Frame::bulk("a"), Frame::bulk("b")])
    );
    assert_eq!(
        command(
            &mut client,
            &["EXISTS", &keys[0], &keys[1], &keys[0], "missing"]
        )
        .await,
        Frame::Integer(3)
    );
    assert!(
        matches!(command(&mut client, &["GET", &keys[1]]).await, Frame::Error(e) if e.starts_with("WRONGTYPE"))
    );
    assert!(
        matches!(client.command(["GET"]).await.unwrap(), Frame::Error(e) if e.starts_with("ERR wrong number"))
    );

    for (index, address) in addresses.iter().enumerate() {
        let mut node = Client::connect(address).await.unwrap();
        assert_eq!(
            command(&mut node, &["EXISTS", &keys[index]]).await,
            Frame::Integer(1)
        );
        assert_eq!(
            command(&mut node, &["EXISTS", &keys[1 - index]]).await,
            Frame::Integer(0)
        );
    }

    let key = Bytes::from_static(b"\0\xff");
    let value = Bytes::from_static(b"\xff\0");
    assert_eq!(
        client
            .command([Bytes::from_static(b"SET"), key.clone(), value.clone()])
            .await
            .unwrap(),
        Frame::ok()
    );
    assert_eq!(
        client
            .command([Bytes::from_static(b"GET"), key])
            .await
            .unwrap(),
        Frame::Bulk(value)
    );
}

#[tokio::test]
async fn reports_unavailable_storage_node() {
    let unavailable = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = unavailable.local_addr().unwrap();
    drop(unavailable);
    let ring = HashRing::new(&[address.to_string()], 1).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let router_address = listener.local_addr().unwrap();
    tokio::spawn(router::run(listener, ring));
    let mut client = Client::connect(router_address).await.unwrap();

    assert!(matches!(
        client.command(["GET", "key"]).await.unwrap(),
        Frame::Error(e) if e == "ERR storage node unavailable"
    ));
    assert_eq!(
        client.command(["PING"]).await.unwrap(),
        Frame::Simple("PONG".into())
    );
}
