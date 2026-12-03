use std::collections::VecDeque;

use bytes::Bytes;
use micro_redis::{
    db::{CapturedImage, FreezePoint, Value},
    resp::{self, Frame},
    routing::Interval,
    transfer_protocol::{TransferProtocolError, TransferRequest},
};

fn interval() -> Interval {
    Interval {
        start_exclusive: 0,
        end_inclusive: 0,
        source: "source".into(),
        destination: "destination".into(),
        transferred: false,
    }
}

fn image(sequence: u64, value: Option<Value>) -> CapturedImage {
    CapturedImage {
        key: Bytes::from_static(b"\0key\r\n\xff"),
        sequence,
        value,
    }
}

#[test]
fn transfer_messages_round_trip_through_resp() {
    let messages = vec![
        TransferRequest::Prepare {
            id: "transfer".into(),
            interval: Interval {
                start_exclusive: u64::MAX,
                end_inclusive: u64::MAX,
                ..interval()
            },
            baseline: vec![
                Bytes::from_static(b"\0key\r\n\xff"),
                Bytes::from_static(b""),
            ],
        },
        TransferRequest::Snapshot {
            id: "transfer".into(),
            image: image(0, Some(Value::Str(Bytes::from_static(b"\xff\r\n\0")))),
        },
        TransferRequest::Snapshot {
            id: "transfer".into(),
            image: image(8, None),
        },
        TransferRequest::Journal {
            id: "transfer".into(),
            image: image(
                u64::MAX,
                Some(Value::List(VecDeque::from([
                    Bytes::from_static(b"first"),
                    Bytes::from_static(b"\0\xff\r\n"),
                ]))),
            ),
        },
        TransferRequest::Seal {
            id: "transfer".into(),
            point: FreezePoint {
                generation: u64::MAX,
                watermark: u64::MAX,
            },
        },
        TransferRequest::Abort {
            id: "transfer".into(),
        },
    ];
    for message in messages {
        let frame = message.to_frame().unwrap();
        let wire = frame.to_bytes();
        let (parsed, consumed) = resp::parse_request(&wire).unwrap();
        assert_eq!(consumed, wire.len());
        assert_eq!(TransferRequest::from_frame(parsed).unwrap(), message);
    }
}

#[test]
fn rejects_malformed_and_unsafe_transfer_messages() {
    let seal = TransferRequest::Seal {
        id: "transfer".into(),
        point: FreezePoint {
            generation: 1,
            watermark: 0,
        },
    };
    let mut fields = match seal.to_frame().unwrap() {
        Frame::Array(fields) => fields,
        _ => unreachable!(),
    };
    fields[1] = Frame::bulk("2");
    assert_eq!(
        TransferRequest::from_frame(Frame::Array(fields.clone())),
        Err(TransferProtocolError::UnsupportedVersion)
    );
    fields[1] = Frame::bulk("1");
    fields[4] = Frame::bulk("0");
    assert_eq!(
        TransferRequest::from_frame(Frame::Array(fields.clone())),
        Err(TransferProtocolError::InvalidFreezePoint)
    );
    fields[4] = Frame::bulk("-1");
    assert_eq!(
        TransferRequest::from_frame(Frame::Array(fields)),
        Err(TransferProtocolError::InvalidFreezePoint)
    );

    let zero_journal = TransferRequest::Journal {
        id: "transfer".into(),
        image: image(0, None),
    };
    assert_eq!(
        zero_journal.to_frame(),
        Err(TransferProtocolError::InvalidImage)
    );
    let empty_id = TransferRequest::Snapshot {
        id: "".into(),
        image: image(0, Some(Value::Str("x".into()))),
    };
    assert_eq!(empty_id.to_frame(), Err(TransferProtocolError::InvalidId));
    let duplicated = TransferRequest::Prepare {
        id: "transfer".into(),
        interval: interval(),
        baseline: vec!["key".into(), "key".into()],
    };
    assert_eq!(
        duplicated.to_frame(),
        Err(TransferProtocolError::InvalidBaseline)
    );
    let invalid_interval = TransferRequest::Prepare {
        id: "transfer".into(),
        interval: Interval {
            transferred: true,
            ..interval()
        },
        baseline: vec![],
    };
    assert_eq!(
        invalid_interval.to_frame(),
        Err(TransferProtocolError::InvalidInterval)
    );

    let malformed_image = Frame::Array(vec![
        Frame::bulk("MRC.TRANSFER"),
        Frame::bulk("1"),
        Frame::bulk("JOURNAL"),
        Frame::bulk("transfer"),
        Frame::bulk("1"),
        Frame::bulk("key"),
        Frame::Array(vec![Frame::Integer(1)]),
    ]);
    assert_eq!(
        TransferRequest::from_frame(malformed_image),
        Err(TransferProtocolError::InvalidImage)
    );
    assert_eq!(
        TransferRequest::from_frame(Frame::Null),
        Err(TransferProtocolError::InvalidMessage)
    );
}
