//! Versioned RESP messages for inactive interval-transfer staging.

use std::collections::{HashSet, VecDeque};
use std::error::Error;
use std::fmt;
use std::io;

use bytes::Bytes;
use tokio::net::{TcpStream, ToSocketAddrs};
use xxhash_rust::xxh3::xxh3_64;

use crate::connection::Connection;
use crate::db::{CapturedImage, FreezePoint, Value};
use crate::resp::Frame;
use crate::routing::Interval;

/// Transfer messages only describe staging; they do not activate ownership.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TransferRequest {
    Prepare {
        id: String,
        interval: Interval,
        baseline: Vec<Bytes>,
    },
    Snapshot {
        id: String,
        image: CapturedImage,
    },
    Journal {
        id: String,
        image: CapturedImage,
    },
    Seal {
        id: String,
        point: FreezePoint,
    },
    Abort {
        id: String,
    },
}

#[derive(Debug, PartialEq, Eq)]
pub enum TransferProtocolError {
    InvalidMessage,
    UnsupportedVersion,
    InvalidId,
    InvalidInterval,
    InvalidBaseline,
    InvalidImage,
    InvalidFreezePoint,
}

impl fmt::Display for TransferProtocolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let message = match self {
            Self::InvalidMessage => "invalid transfer message",
            Self::UnsupportedVersion => "unsupported transfer protocol version",
            Self::InvalidId => "invalid transfer ID",
            Self::InvalidInterval => "invalid transfer interval",
            Self::InvalidBaseline => "invalid transfer baseline",
            Self::InvalidImage => "invalid transfer image",
            Self::InvalidFreezePoint => "invalid freeze point",
        };
        f.write_str(message)
    }
}

impl Error for TransferProtocolError {}

/// An experimental transfer connection. Requests are never retried on I/O errors.
pub struct TransferClient {
    connection: Connection,
}

impl TransferClient {
    pub async fn connect(address: impl ToSocketAddrs) -> io::Result<Self> {
        let socket = TcpStream::connect(address).await?;
        socket.set_nodelay(true)?;
        Ok(Self {
            connection: Connection::new(socket),
        })
    }

    pub async fn send(&mut self, request: &TransferRequest) -> io::Result<()> {
        let frame = request
            .to_frame()
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
        self.connection.write_frame(&frame).await?;
        match self.connection.read_frame().await? {
            Some(Frame::Simple(message)) if message == "OK" => Ok(()),
            Some(Frame::Error(message)) => Err(io::Error::other(message)),
            Some(_) => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid transfer response",
            )),
            None => Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "transfer receiver closed connection",
            )),
        }
    }
}

impl TransferRequest {
    /// Encode a request as a RESP array. Decoding validates all fields.
    pub fn to_frame(&self) -> Result<Frame, TransferProtocolError> {
        self.validate()?;
        let mut fields = vec![Frame::bulk("MRC.TRANSFER"), Frame::bulk("1")];
        match self {
            Self::Prepare {
                id,
                interval,
                baseline,
            } => {
                fields.extend([
                    Frame::bulk("PREPARE"),
                    Frame::bulk(id.clone()),
                    Frame::bulk(interval.start_exclusive.to_string()),
                    Frame::bulk(interval.end_inclusive.to_string()),
                    Frame::bulk(interval.source.clone()),
                    Frame::bulk(interval.destination.clone()),
                    Frame::Array(baseline.iter().cloned().map(Frame::Bulk).collect()),
                ]);
            }
            Self::Snapshot { id, image } | Self::Journal { id, image } => {
                let kind = if matches!(self, Self::Snapshot { .. }) {
                    "SNAPSHOT"
                } else {
                    "JOURNAL"
                };
                let value = match &image.value {
                    None => Frame::Null,
                    Some(Value::Str(value)) => Frame::Bulk(value.clone()),
                    Some(Value::List(values)) => {
                        Frame::Array(values.iter().cloned().map(Frame::Bulk).collect())
                    }
                };
                fields.extend([
                    Frame::bulk(kind),
                    Frame::bulk(id.clone()),
                    Frame::bulk(image.sequence.to_string()),
                    Frame::Bulk(image.key.clone()),
                    value,
                ]);
            }
            Self::Seal { id, point } => {
                fields.extend([
                    Frame::bulk("SEAL"),
                    Frame::bulk(id.clone()),
                    Frame::bulk(point.generation.to_string()),
                    Frame::bulk(point.watermark.to_string()),
                ]);
            }
            Self::Abort { id } => {
                fields.extend([Frame::bulk("ABORT"), Frame::bulk(id.clone())]);
            }
        }
        Ok(Frame::Array(fields))
    }

    pub(crate) fn validate(&self) -> Result<(), TransferProtocolError> {
        use TransferProtocolError as E;
        let id = match self {
            Self::Prepare { id, .. }
            | Self::Snapshot { id, .. }
            | Self::Journal { id, .. }
            | Self::Seal { id, .. }
            | Self::Abort { id } => id,
        };
        if id.is_empty() {
            return Err(E::InvalidId);
        }
        match self {
            Self::Prepare {
                interval, baseline, ..
            } => {
                if interval.transferred
                    || interval.source.is_empty()
                    || interval.destination.is_empty()
                    || interval.source == interval.destination
                {
                    return Err(E::InvalidInterval);
                }
                let mut seen = HashSet::new();
                for key in baseline {
                    if !interval.contains(xxh3_64(key)) || !seen.insert(key) {
                        return Err(E::InvalidBaseline);
                    }
                }
            }
            Self::Snapshot { image, .. } if image.sequence == 0 && image.value.is_none() => {
                return Err(E::InvalidImage);
            }
            Self::Journal { image, .. } if image.sequence == 0 => return Err(E::InvalidImage),
            Self::Seal { point, .. } if point.generation == 0 => return Err(E::InvalidFreezePoint),
            _ => {}
        }
        Ok(())
    }

    /// Parse and validate a complete request without mutating transfer state.
    pub fn from_frame(frame: Frame) -> Result<Self, TransferProtocolError> {
        use TransferProtocolError as E;
        let Frame::Array(fields) = frame else {
            return Err(E::InvalidMessage);
        };
        let [Frame::Bulk(command), Frame::Bulk(version), Frame::Bulk(action), Frame::Bulk(id), rest @ ..] =
            fields.as_slice()
        else {
            return Err(E::InvalidMessage);
        };
        if command.as_ref() != b"MRC.TRANSFER" {
            return Err(E::InvalidMessage);
        }
        if version.as_ref() != b"1" {
            return Err(E::UnsupportedVersion);
        }
        let id = nonempty_text(id).ok_or(E::InvalidId)?.to_owned();
        let request = match action.as_ref() {
            b"PREPARE" => {
                let [Frame::Bulk(start), Frame::Bulk(end), Frame::Bulk(source), Frame::Bulk(destination), Frame::Array(keys)] =
                    rest
                else {
                    return Err(E::InvalidMessage);
                };
                let source = nonempty_text(source).ok_or(E::InvalidInterval)?;
                let destination = nonempty_text(destination).ok_or(E::InvalidInterval)?;
                let interval = Interval {
                    start_exclusive: number(start).ok_or(E::InvalidInterval)?,
                    end_inclusive: number(end).ok_or(E::InvalidInterval)?,
                    source: source.to_owned(),
                    destination: destination.to_owned(),
                    transferred: false,
                };
                let mut baseline = Vec::with_capacity(keys.len());
                for key in keys {
                    let Frame::Bulk(key) = key else {
                        return Err(E::InvalidBaseline);
                    };
                    baseline.push(key.clone());
                }
                Self::Prepare {
                    id,
                    interval,
                    baseline,
                }
            }
            b"SNAPSHOT" | b"JOURNAL" => {
                let [Frame::Bulk(sequence), Frame::Bulk(key), value] = rest else {
                    return Err(E::InvalidMessage);
                };
                let sequence = number(sequence).ok_or(E::InvalidImage)?;
                let value = match value {
                    Frame::Null => None,
                    Frame::Bulk(value) => Some(Value::Str(value.clone())),
                    Frame::Array(items) => Some(Value::List(
                        items
                            .iter()
                            .map(|item| match item {
                                Frame::Bulk(value) => Ok(value.clone()),
                                _ => Err(E::InvalidImage),
                            })
                            .collect::<Result<VecDeque<_>, _>>()?,
                    )),
                    _ => return Err(E::InvalidImage),
                };
                let image = CapturedImage {
                    key: key.clone(),
                    sequence,
                    value,
                };
                if action.as_ref() == b"SNAPSHOT" {
                    Self::Snapshot { id, image }
                } else {
                    Self::Journal { id, image }
                }
            }
            b"SEAL" => {
                let [Frame::Bulk(generation), Frame::Bulk(watermark)] = rest else {
                    return Err(E::InvalidMessage);
                };
                let generation = number(generation).ok_or(E::InvalidFreezePoint)?;
                let watermark = number(watermark).ok_or(E::InvalidFreezePoint)?;
                Self::Seal {
                    id,
                    point: FreezePoint {
                        generation,
                        watermark,
                    },
                }
            }
            b"ABORT" => {
                if !rest.is_empty() {
                    return Err(E::InvalidMessage);
                }
                Self::Abort { id }
            }
            _ => return Err(E::InvalidMessage),
        };
        request.validate()?;
        Ok(request)
    }
}

fn nonempty_text(bytes: &[u8]) -> Option<&str> {
    std::str::from_utf8(bytes)
        .ok()
        .filter(|value| !value.is_empty())
}

fn number(bytes: &[u8]) -> Option<u64> {
    if bytes.is_empty() || !bytes.iter().all(u8::is_ascii_digit) {
        return None;
    }
    std::str::from_utf8(bytes).ok()?.parse().ok()
}
