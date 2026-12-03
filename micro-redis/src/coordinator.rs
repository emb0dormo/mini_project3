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
    virtual_nodes: usize,
    epoch: i64,
}

impl Coordinator {
    pub fn new(nodes: Vec<String>, virtual_nodes: usize) -> Result<Self, RingError> {
        HashRing::new(&nodes, virtual_nodes)?;
        Ok(Self {
            nodes,
            virtual_nodes,
            epoch: 0,
        })
    }

    fn ring(&self) -> Frame {
        Frame::Array(vec![
            Frame::Integer(self.epoch),
            Frame::bulk(self.virtual_nodes.to_string()),
            Frame::Array(self.nodes.iter().cloned().map(Frame::bulk).collect()),
        ])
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
            Frame::Integer(self.epoch),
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
            Frame::Array(items) if matches!(items.as_slice(), [Frame::Bulk(command)] if command.eq_ignore_ascii_case(b"RING")) => {
                coordinator.ring()
            }
            _ => Frame::error("ERR expected STATUS or RING with no arguments"),
        };
        conn.write_frame(&reply).await?;
    }
}

/// A ring and its coordinator epoch, captured at one point in time.
pub struct RingView {
    pub epoch: i64,
    pub ring: HashRing,
}

/// Fetch and validate the coordinator's current ring.
pub async fn fetch_ring(address: &str) -> io::Result<RingView> {
    let mut client = Client::connect(address).await?;
    parse_ring_response(client.command(["RING"]).await?)
}

fn parse_ring_response(response: Frame) -> io::Result<RingView> {
    if let Frame::Error(message) = &response {
        return Err(io::Error::other(message.clone()));
    }
    let Frame::Array(items) = response else {
        return Err(invalid_ring());
    };
    let [Frame::Integer(epoch), Frame::Bulk(virtual_nodes), Frame::Array(nodes)] = items.as_slice()
    else {
        return Err(invalid_ring());
    };
    if *epoch < 0 {
        return Err(invalid_ring());
    }
    let virtual_nodes = std::str::from_utf8(virtual_nodes)
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .ok_or_else(invalid_ring)?;
    let nodes = nodes
        .iter()
        .map(|node| match node {
            Frame::Bulk(address) => std::str::from_utf8(address)
                .map(str::to_owned)
                .map_err(|_| invalid_ring()),
            _ => Err(invalid_ring()),
        })
        .collect::<io::Result<Vec<_>>>()?;
    let ring = HashRing::new(&nodes, virtual_nodes)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    Ok(RingView {
        epoch: *epoch,
        ring,
    })
}

fn invalid_ring() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "invalid coordinator ring response",
    )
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

#[cfg(test)]
mod tests {
    use super::*;

    fn ring_response(epoch: i64, virtual_nodes: &str, nodes: &[&str]) -> Frame {
        Frame::Array(vec![
            Frame::Integer(epoch),
            Frame::bulk(virtual_nodes.to_owned()),
            Frame::Array(
                nodes
                    .iter()
                    .map(|node| Frame::bulk((*node).to_owned()))
                    .collect(),
            ),
        ])
    }

    #[test]
    fn rejects_invalid_ring_responses() {
        for response in [
            Frame::Null,
            ring_response(-1, "10", &["node"]),
            ring_response(0, "0", &["node"]),
            ring_response(0, "bad", &["node"]),
            ring_response(0, "10", &[]),
            ring_response(0, "10", &["node", "node"]),
        ] {
            assert!(parse_ring_response(response).is_err());
        }
        assert!(parse_ring_response(Frame::error("ERR unavailable"))
            .err()
            .unwrap()
            .to_string()
            .contains("unavailable"));
    }
}
