//! Inactive receiver state for versioned transfer requests.

use std::collections::{HashMap, HashSet};
use std::error::Error;
use std::fmt;
use std::io;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use tokio::net::{TcpListener, TcpStream};

use crate::connection::Connection;
use crate::db::{CapturedImage, FreezePoint};
use crate::resp::Frame;
use crate::staging::{Staging, StagingError};
use crate::transfer_protocol::{TransferProtocolError, TransferRequest};

/// One local inactive transfer receiver. It does not activate or install data.
pub struct TransferReceiver {
    address: String,
    used_ids: HashSet<String>,
    active: Option<Incoming>,
}

struct Incoming {
    id: String,
    staging: Staging,
    sealed_at: Option<FreezePoint>,
}

/// Serve an experimental, unauthenticated staging endpoint on a trusted network.
/// This endpoint is not started by the storage binary and cannot activate data.
pub async fn run(listener: TcpListener, receiver: Arc<Mutex<TransferReceiver>>) -> io::Result<()> {
    loop {
        let (socket, _) = listener.accept().await?;
        let receiver = Arc::clone(&receiver);
        tokio::spawn(async move {
            if let Err(error) = serve(socket, &receiver).await {
                if !matches!(
                    error.kind(),
                    io::ErrorKind::ConnectionReset | io::ErrorKind::BrokenPipe
                ) {
                    eprintln!("transfer connection error: {error}");
                }
            }
        });
    }
}

async fn serve(socket: TcpStream, receiver: &Mutex<TransferReceiver>) -> io::Result<()> {
    let mut connection = Connection::new(socket);
    loop {
        let request = match connection.read_request().await {
            Ok(Some(request)) => request,
            Ok(None) => return Ok(()),
            Err(error) if error.kind() == io::ErrorKind::InvalidData => {
                connection
                    .write_frame(&Frame::error(format!("ERR Protocol error: {error}")))
                    .await?;
                connection.flush().await?;
                return Ok(());
            }
            Err(error) => return Err(error),
        };
        let result = match TransferRequest::from_frame(request) {
            Ok(request) => match receiver.lock() {
                Ok(mut receiver) => receiver.apply(request).map_err(|error| error.to_string()),
                Err(_) => Err("transfer receiver state lock is poisoned".to_owned()),
            },
            Err(error) => Err(error.to_string()),
        };
        let reply = match result {
            Ok(()) => Frame::ok(),
            Err(error) => {
                eprintln!("transfer request rejected: {error}");
                Frame::error(format!("ERR transfer: {error}"))
            }
        };
        connection.write_frame(&reply).await?;
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum TransferReceiverError {
    Protocol(TransferProtocolError),
    Staging(StagingError),
    EmptyAddress,
    WrongDestination,
    AlreadyActive,
    ReusedId,
    NotActive,
    WrongId,
    NotSealed,
    Sealed,
    StaleFreeze,
}

impl fmt::Display for TransferReceiverError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Protocol(error) => write!(f, "transfer message: {error}"),
            Self::Staging(error) => write!(f, "staging: {error}"),
            Self::EmptyAddress => f.write_str("receiver address is empty"),
            Self::WrongDestination => f.write_str("transfer targets a different destination"),
            Self::AlreadyActive => f.write_str("another transfer is active"),
            Self::ReusedId => f.write_str("transfer ID has already been used"),
            Self::NotActive => f.write_str("no transfer is active"),
            Self::WrongId => f.write_str("transfer ID does not match the active transfer"),
            Self::NotSealed => f.write_str("transfer is not sealed"),
            Self::Sealed => f.write_str("a sealed transfer cannot be aborted"),
            Self::StaleFreeze => f.write_str("freeze point does not match the sealed transfer"),
        }
    }
}

impl Error for TransferReceiverError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Protocol(error) => Some(error),
            Self::Staging(error) => Some(error),
            _ => None,
        }
    }
}

impl From<TransferProtocolError> for TransferReceiverError {
    fn from(error: TransferProtocolError) -> Self {
        Self::Protocol(error)
    }
}

impl From<StagingError> for TransferReceiverError {
    fn from(error: StagingError) -> Self {
        Self::Staging(error)
    }
}

impl TransferReceiver {
    pub fn new(address: String) -> Result<Self, TransferReceiverError> {
        if address.is_empty() {
            return Err(TransferReceiverError::EmptyAddress);
        }
        Ok(Self {
            address,
            used_ids: HashSet::new(),
            active: None,
        })
    }

    /// Apply one staging request. No message can make the data serve clients.
    pub fn apply(&mut self, request: TransferRequest) -> Result<(), TransferReceiverError> {
        request.validate()?;
        match request {
            TransferRequest::Prepare {
                id,
                interval,
                baseline,
            } => {
                if interval.destination != self.address {
                    return Err(TransferReceiverError::WrongDestination);
                }
                if self.active.is_some() {
                    return Err(TransferReceiverError::AlreadyActive);
                }
                if self.used_ids.contains(&id) {
                    return Err(TransferReceiverError::ReusedId);
                }
                let staging = Staging::new(interval, baseline)?;
                self.used_ids.insert(id.clone());
                self.active = Some(Incoming {
                    id,
                    staging,
                    sealed_at: None,
                });
                Ok(())
            }
            TransferRequest::Snapshot { id, image } => {
                self.active(&id)?.staging.snapshot(image)?;
                Ok(())
            }
            TransferRequest::Journal { id, image } => {
                self.active(&id)?.staging.journal(image)?;
                Ok(())
            }
            TransferRequest::Seal { id, point } => {
                let incoming = self.active(&id)?;
                if let Some(previous) = incoming.sealed_at {
                    return if previous == point {
                        Ok(())
                    } else {
                        Err(TransferReceiverError::StaleFreeze)
                    };
                }
                incoming.staging.seal(point.watermark)?;
                incoming.sealed_at = Some(point);
                Ok(())
            }
            TransferRequest::Abort { id } => {
                if self.active(&id)?.sealed_at.is_some() {
                    return Err(TransferReceiverError::Sealed);
                }
                self.active = None;
                Ok(())
            }
        }
    }

    /// Inspect unverified staged data. A seal is not proof of source retirement.
    pub fn inspect<R>(
        &mut self,
        id: &str,
        point: FreezePoint,
        f: impl FnOnce(&HashMap<Bytes, CapturedImage>) -> R,
    ) -> Result<R, TransferReceiverError> {
        let incoming = self.active(id)?;
        match incoming.sealed_at {
            None => Err(TransferReceiverError::NotSealed),
            Some(current) if current != point => Err(TransferReceiverError::StaleFreeze),
            Some(_) => Ok(f(incoming.staging.sealed_images()?)),
        }
    }

    fn active(&mut self, id: &str) -> Result<&mut Incoming, TransferReceiverError> {
        let incoming = self
            .active
            .as_mut()
            .ok_or(TransferReceiverError::NotActive)?;
        if incoming.id != id {
            return Err(TransferReceiverError::WrongId);
        }
        Ok(incoming)
    }
}
