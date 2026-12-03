//! Coordinator and control protocol for fixed cluster membership.

use std::io;
use std::sync::Arc;
use std::time::Duration;

use tokio::net::{TcpListener, TcpStream};

use crate::connection::Connection;
use crate::resp::Frame;
use crate::ring::{HashRing, RingError};
use crate::Client;

/// A fixed initial membership configuration.
pub struct Coordinator {
    nodes: Vec<String>,
}

impl Coordinator {
    pub fn new(nodes: Vec<String>, virtual_nodes: usize) -> Result<Self, RingError> {
        HashRing::new(&nodes, virtual_nodes)?;
        Ok(Self { nodes })
    }

    async fn status(&self) -> io::Result<Frame> {
        let mut nodes = Vec::with_capacity(self.nodes.len());
        for address in &self.nodes {
            let mut client = Client::connect(address).await.map_err(|error| {
                io::Error::new(error.kind(), format!("connecting to {address}: {error}"))
            })?;
            let reply = client.command(["MRC.KEYCOUNT"]).await.map_err(|error| {
                io::Error::new(error.kind(), format!("querying {address}: {error}"))
            })?;
            match reply {
                Frame::Integer(count) if count >= 0 => nodes.push(Frame::Array(vec![
                    Frame::bulk(address.clone()),
                    Frame::Integer(count),
                ])),
                other => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("invalid key count from {address}: {other:?}"),
                    ));
                }
            }
        }
        Ok(Frame::Array(vec![
            Frame::Integer(0),
            Frame::bulk("idle"),
            Frame::Array(nodes),
        ]))
    }
}

/// Listen for control connections. Membership remains fixed for this version.
pub async fn run(listener: TcpListener, coordinator: Coordinator) -> io::Result<()> {
    let coordinator = Arc::new(coordinator);
    loop {
        let (socket, _) = match listener.accept().await {
            Ok(accepted) => accepted,
            Err(error) => {
                eprintln!("coordinator accept failed: {error}");
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        let coordinator = Arc::clone(&coordinator);
        tokio::spawn(async move {
            if let Err(error) = serve(socket, &coordinator).await {
                if !matches!(
                    error.kind(),
                    io::ErrorKind::ConnectionReset | io::ErrorKind::BrokenPipe
                ) {
                    eprintln!("coordinator connection error: {error}");
                }
            }
        });
    }
}

async fn serve(socket: TcpStream, coordinator: &Coordinator) -> io::Result<()> {
    socket.set_nodelay(true)?;
    let mut conn = Connection::new(socket);
    loop {
        let request = match conn.read_request().await {
            Ok(Some(request)) => request,
            Ok(None) => return Ok(()),
            Err(error) if error.kind() == io::ErrorKind::InvalidData => {
                conn.write_frame(&Frame::error(format!("ERR Protocol error: {error}")))
                    .await?;
                conn.flush().await?;
                return Ok(());
            }
            Err(error) => return Err(error),
        };
        if request == Frame::Array(vec![]) {
            continue;
        }
        let reply = match &request {
            Frame::Array(items) if matches!(items.as_slice(), [Frame::Bulk(command)] if command.eq_ignore_ascii_case(b"STATUS")) => {
                match coordinator.status().await {
                    Ok(status) => status,
                    Err(error) => {
                        eprintln!("coordinator status failed: {error}");
                        Frame::error(format!("ERR status failed: {error}"))
                    }
                }
            }
            _ => Frame::error("ERR expected STATUS with no arguments"),
        };
        conn.write_frame(&reply).await?;
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct Status {
    pub epoch: i64,
    pub progress: String,
    pub nodes: Vec<NodeStatus>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct NodeStatus {
    pub address: String,
    pub keys: i64,
}

/// Query the coordinator and validate its status response.
pub async fn fetch_status(address: &str) -> io::Result<Status> {
    let mut client = Client::connect(address).await?;
    let response = client.command(["STATUS"]).await?;
    if let Frame::Error(message) = &response {
        return Err(io::Error::other(message.clone()));
    }
    let Frame::Array(items) = &response else {
        return Err(invalid_status());
    };
    let [Frame::Integer(epoch), Frame::Bulk(progress), Frame::Array(nodes)] = items.as_slice()
    else {
        return Err(invalid_status());
    };
    if *epoch < 0 {
        return Err(invalid_status());
    }
    let progress = std::str::from_utf8(progress)
        .map_err(|_| invalid_status())?
        .to_owned();
    let nodes = nodes
        .iter()
        .map(|node| {
            let Frame::Array(fields) = node else {
                return Err(invalid_status());
            };
            let [Frame::Bulk(address), Frame::Integer(keys)] = fields.as_slice() else {
                return Err(invalid_status());
            };
            if *keys < 0 {
                return Err(invalid_status());
            }
            Ok(NodeStatus {
                address: std::str::from_utf8(address)
                    .map_err(|_| invalid_status())?
                    .to_owned(),
                keys: *keys,
            })
        })
        .collect::<io::Result<Vec<_>>>()?;
    Ok(Status {
        epoch: *epoch,
        progress,
        nodes,
    })
}

fn invalid_status() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "invalid coordinator status response",
    )
}
