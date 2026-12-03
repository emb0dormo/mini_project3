use micro_redis::{db::Value, routing::Interval, server, Client, Db, Frame};
use tokio::net::TcpListener;

#[tokio::test]
async fn resp_writes_are_recorded_in_the_active_capture() {
    let db = Db::new();
    let interval = Interval {
        start_exclusive: 0,
        end_inclusive: 0,
        source: "source".into(),
        destination: "destination".into(),
        transferred: false,
    };
    db.begin_capture("transfer".into(), interval).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(server::run(listener, db.clone()));
    let mut client = Client::connect(address).await.unwrap();

    assert_eq!(
        client.command(["SET", "key", "value"]).await.unwrap(),
        Frame::ok()
    );
    assert_eq!(
        client.command(["RPUSH", "list", "item"]).await.unwrap(),
        Frame::Integer(1)
    );
    assert!(matches!(
        client.command(["RPUSH", "key", "wrong"]).await.unwrap(),
        Frame::Error(_)
    ));
    let journal = db.capture_journal("transfer", 0, 10).unwrap();
    assert_eq!(journal.len(), 2);
    assert_eq!(journal[0].key.as_ref(), b"key");
    assert_eq!(journal[0].value, Some(Value::Str("value".into())));
    assert_eq!(journal[1].key.as_ref(), b"list");
    assert!(
        matches!(&journal[1].value, Some(Value::List(items)) if items.len() == 1 && items[0] == "item")
    );
}
