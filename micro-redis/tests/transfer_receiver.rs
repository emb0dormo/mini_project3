use micro_redis::{
    connection::Connection,
    db::{End, FreezePoint, Value},
    resp::{self, Frame},
    routing::Interval,
    staging::StagingError,
    transfer_protocol::{TransferClient, TransferRequest},
    transfer_receiver::{self, TransferReceiver, TransferReceiverError},
    Db,
};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};

fn interval() -> Interval {
    Interval {
        start_exclusive: 0,
        end_inclusive: 0,
        source: "source".into(),
        destination: "destination".into(),
        transferred: false,
    }
}

fn deliver(
    receiver: &mut TransferReceiver,
    request: TransferRequest,
) -> Result<(), TransferReceiverError> {
    let wire = request.to_frame().unwrap().to_bytes();
    let (frame, consumed) = resp::parse_request(&wire).unwrap();
    assert_eq!(consumed, wire.len());
    receiver.apply(TransferRequest::from_frame(frame).unwrap())
}

#[test]
fn stages_source_images_after_wire_round_trip() {
    let source = Db::new();
    source.set("key".into(), "old".into()).unwrap();
    source
        .push("list".into(), vec!["first".into()], End::Right)
        .unwrap();
    let baseline = source.begin_capture("transfer".into(), interval()).unwrap();
    let snapshots: Vec<_> = baseline
        .iter()
        .map(|key| source.capture_snapshot("transfer", key).unwrap())
        .collect();
    source.set("key".into(), "new".into()).unwrap();
    source
        .push("list".into(), vec!["second".into()], End::Right)
        .unwrap();
    source.set("created".into(), "value".into()).unwrap();
    let point = source.freeze_capture("transfer").unwrap();
    let journal = source.capture_journal("transfer", 0, 10).unwrap();
    let mut receiver = TransferReceiver::new("destination".into()).unwrap();
    deliver(
        &mut receiver,
        TransferRequest::Prepare {
            id: "transfer".into(),
            interval: interval(),
            baseline,
        },
    )
    .unwrap();
    for image in snapshots {
        deliver(
            &mut receiver,
            TransferRequest::Snapshot {
                id: "transfer".into(),
                image,
            },
        )
        .unwrap();
    }
    let seal = TransferRequest::Seal {
        id: "transfer".into(),
        point,
    };
    assert_eq!(
        deliver(&mut receiver, seal.clone()),
        Err(TransferReceiverError::Staging(
            StagingError::IncompleteJournal
        ))
    );
    for image in journal.into_iter().rev() {
        let message = TransferRequest::Journal {
            id: "transfer".into(),
            image,
        };
        deliver(&mut receiver, message.clone()).unwrap();
        deliver(&mut receiver, message).unwrap();
    }
    deliver(&mut receiver, seal.clone()).unwrap();
    deliver(&mut receiver, seal).unwrap();
    receiver.inspect("transfer", point, |images| {
        assert_eq!(images.get(b"key".as_slice()).unwrap().value, Some(Value::Str("new".into())));
        assert!(matches!(&images.get(b"list".as_slice()).unwrap().value, Some(Value::List(values)) if values.len() == 2));
        assert_eq!(images.get(b"created".as_slice()).unwrap().value, Some(Value::Str("value".into())));
    }).unwrap();
    assert_eq!(
        receiver.inspect(
            "transfer",
            FreezePoint {
                generation: point.generation + 1,
                ..point
            },
            |_| ()
        ),
        Err(TransferReceiverError::StaleFreeze)
    );
    assert_eq!(
        deliver(
            &mut receiver,
            TransferRequest::Abort {
                id: "transfer".into()
            }
        ),
        Err(TransferReceiverError::Sealed)
    );
}

#[test]
fn rejects_mismatched_destination_active_and_reused_ids() {
    let mut receiver = TransferReceiver::new("destination".into()).unwrap();
    let wrong = TransferRequest::Prepare {
        id: "id".into(),
        interval: Interval {
            destination: "other".into(),
            ..interval()
        },
        baseline: vec![],
    };
    assert_eq!(
        deliver(&mut receiver, wrong),
        Err(TransferReceiverError::WrongDestination)
    );
    let prepare = TransferRequest::Prepare {
        id: "id".into(),
        interval: interval(),
        baseline: vec![],
    };
    deliver(&mut receiver, prepare.clone()).unwrap();
    assert_eq!(
        deliver(&mut receiver, prepare.clone()),
        Err(TransferReceiverError::AlreadyActive)
    );
    assert_eq!(
        deliver(&mut receiver, TransferRequest::Abort { id: "other".into() }),
        Err(TransferReceiverError::WrongId)
    );
    deliver(&mut receiver, TransferRequest::Abort { id: "id".into() }).unwrap();
    assert_eq!(
        deliver(&mut receiver, prepare),
        Err(TransferReceiverError::ReusedId)
    );
}

#[tokio::test]
async fn sends_source_capture_to_inactive_receiver_over_tcp() {
    let source = Db::new();
    source.set("key".into(), "old".into()).unwrap();
    let baseline = source.begin_capture("transfer".into(), interval()).unwrap();
    let snapshot = source.capture_snapshot("transfer", b"key").unwrap();
    source.set("key".into(), "new".into()).unwrap();
    let point = source.freeze_capture("transfer").unwrap();
    let journal = source.capture_journal("transfer", 0, 10).unwrap();
    let receiver = Arc::new(Mutex::new(
        TransferReceiver::new("destination".into()).unwrap(),
    ));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(transfer_receiver::run(listener, Arc::clone(&receiver)));
    let mut client = TransferClient::connect(address).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        client
            .send(&TransferRequest::Prepare {
                id: "transfer".into(),
                interval: interval(),
                baseline,
            })
            .await
            .unwrap();
        let error = client
            .send(&TransferRequest::Snapshot {
                id: "wrong".into(),
                image: snapshot.clone(),
            })
            .await
            .unwrap_err();
        assert!(error.to_string().contains("transfer ID"));
        client
            .send(&TransferRequest::Snapshot {
                id: "transfer".into(),
                image: snapshot,
            })
            .await
            .unwrap();
        for image in journal {
            client
                .send(&TransferRequest::Journal {
                    id: "transfer".into(),
                    image,
                })
                .await
                .unwrap();
        }
        client
            .send(&TransferRequest::Seal {
                id: "transfer".into(),
                point,
            })
            .await
            .unwrap();
    })
    .await
    .expect("transfer requests timed out");
    receiver
        .lock()
        .unwrap()
        .inspect("transfer", point, |images| {
            assert_eq!(
                images.get(b"key".as_slice()).unwrap().value,
                Some(Value::Str("new".into()))
            );
        })
        .unwrap();
    drop(client);
    server.abort();
}

#[tokio::test]
async fn transfer_client_does_not_retry_an_ambiguous_failure() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut connection = Connection::new(socket);
        assert!(connection.read_request().await.unwrap().is_some());
        drop(connection);
        assert!(
            tokio::time::timeout(Duration::from_millis(150), listener.accept())
                .await
                .is_err()
        );
    });
    let mut client = TransferClient::connect(address).await.unwrap();
    let error = client
        .send(&TransferRequest::Abort {
            id: "transfer".into(),
        })
        .await
        .unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::UnexpectedEof);
    server.await.unwrap();
}

#[tokio::test]
async fn tcp_receiver_rejects_malformed_requests() {
    let receiver = Arc::new(Mutex::new(
        TransferReceiver::new("destination".into()).unwrap(),
    ));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(transfer_receiver::run(listener, Arc::clone(&receiver)));

    tokio::time::timeout(Duration::from_secs(5), async {
        let mut connection = Connection::new(TcpStream::connect(address).await.unwrap());
        connection
            .write_frame(&Frame::Array(vec![Frame::bulk("bad")]))
            .await
            .unwrap();
        assert!(matches!(
            connection.read_frame().await.unwrap(),
            Some(Frame::Error(message)) if message.contains("invalid transfer message")
        ));

        let mut socket = TcpStream::connect(address).await.unwrap();
        socket.write_all(b"*x\r\n").await.unwrap();
        let mut connection = Connection::new(socket);
        assert!(matches!(
            connection.read_frame().await.unwrap(),
            Some(Frame::Error(message)) if message.contains("Protocol error")
        ));
        assert!(connection.read_frame().await.unwrap().is_none());
    })
    .await
    .expect("malformed requests timed out");

    assert_eq!(
        receiver.lock().unwrap().apply(TransferRequest::Abort {
            id: "unused".into()
        }),
        Err(TransferReceiverError::NotActive)
    );
    server.abort();
}
