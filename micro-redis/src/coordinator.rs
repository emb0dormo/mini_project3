//! Coordinator and control protocol for fixed cluster membership.

use std::io;
use std::sync::Arc;
use std::time::Duration;

use tokio::net::{TcpListener, TcpStream};

use crate::connection::Connection;
use crate::resp::Frame;
use crate::ring::{HashRing, RingError};
use crate::routing::EffectiveRouting;
use crate::Client;

/// A fixed initial membership configuration.
pub struct Coordinator {
    nodes: Vec<String>,
    view: RingView,
}

impl Coordinator {
    pub fn new(nodes: Vec<String>, virtual_nodes: usize) -> Result<Self, RingError> {
        let ring = HashRing::new(&nodes, virtual_nodes)?;
        Ok(Self {
            nodes,
            view: RingView {
                epoch: 0,
                routing: Routing::Stable(ring),
            },
        })
    }

    fn ring(&self) -> io::Result<Frame> {
        self.view.to_frame()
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
            Frame::Integer(self.view.epoch),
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
                match coordinator.ring() {
                    Ok(ring) => ring,
                    Err(error) => {
                        eprintln!("coordinator ring failed: {error}");
                        Frame::error(format!("ERR ring failed: {error}"))
                    }
                }
            }
            _ => Frame::error("ERR expected STATUS or RING with no arguments"),
        };
        conn.write_frame(&reply).await?;
    }
}

/// A routing view and its coordinator epoch, captured at one point in time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RingView {
    epoch: i64,
    routing: Routing,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Routing {
    Stable(HashRing),
    Transition(EffectiveRouting),
}

impl RingView {
    pub fn epoch(&self) -> i64 {
        self.epoch
    }

    pub fn stable(epoch: i64, ring: HashRing) -> io::Result<Self> {
        if epoch < 0 {
            return Err(invalid_ring());
        }
        Ok(Self {
            epoch,
            routing: Routing::Stable(ring),
        })
    }

    pub fn transition(routing: EffectiveRouting) -> Self {
        Self {
            epoch: routing.epoch(),
            routing: Routing::Transition(routing),
        }
    }

    pub fn owner(&self, key: &[u8]) -> &str {
        match &self.routing {
            Routing::Stable(ring) => ring.owner(key),
            Routing::Transition(view) => view.owner(key),
        }
    }

    pub fn contains_node(&self, address: &str) -> bool {
        match &self.routing {
            Routing::Stable(ring) => ring.contains_node(address),
            Routing::Transition(view) => {
                view.old_ring().contains_node(address) || view.desired_ring().contains_node(address)
            }
        }
    }

    /// Encode a stable or transitional view for a `RING` response.
    pub fn to_frame(&self) -> io::Result<Frame> {
        fn fields(ring: &HashRing) -> (Frame, Frame) {
            let (nodes, count) = ring.configuration();
            (
                Frame::bulk(count.to_string()),
                Frame::Array(nodes.into_iter().map(Frame::bulk).collect()),
            )
        }
        match &self.routing {
            Routing::Stable(ring) => {
                let (count, nodes) = fields(ring);
                Ok(Frame::Array(vec![Frame::Integer(self.epoch), count, nodes]))
            }
            Routing::Transition(view) => {
                let (old_count, old_nodes) = fields(view.old_ring());
                let (new_count, new_nodes) = fields(view.desired_ring());
                let transferred = view
                    .intervals()
                    .iter()
                    .enumerate()
                    .filter(|(_, interval)| interval.transferred)
                    .map(|(index, _)| {
                        i64::try_from(index)
                            .map(Frame::Integer)
                            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
                    })
                    .collect::<io::Result<Vec<_>>>()?;
                Ok(Frame::Array(vec![
                    Frame::Integer(self.epoch),
                    old_count,
                    old_nodes,
                    new_count,
                    new_nodes,
                    Frame::Array(transferred),
                ]))
            }
        }
    }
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
    match items.as_slice() {
        [Frame::Integer(epoch), count, nodes] if *epoch >= 0 => {
            RingView::stable(*epoch, parse_ring(count, nodes)?)
        }
        [Frame::Integer(epoch), old_count, old_nodes, new_count, new_nodes, Frame::Array(transferred)]
            if *epoch >= 0 =>
        {
            let old = parse_ring(old_count, old_nodes)?;
            let desired = parse_ring(new_count, new_nodes)?;
            let indexes = transferred
                .iter()
                .map(|item| match item {
                    Frame::Integer(index) => usize::try_from(*index).map_err(|_| invalid_ring()),
                    _ => Err(invalid_ring()),
                })
                .collect::<io::Result<Vec<_>>>()?;
            let routing = EffectiveRouting::from_transferred(*epoch, old, &desired, &indexes)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
            Ok(RingView::transition(routing))
        }
        _ => Err(invalid_ring()),
    }
}

fn parse_ring(count: &Frame, nodes: &Frame) -> io::Result<HashRing> {
    let (Frame::Bulk(virtual_nodes), Frame::Array(nodes)) = (count, nodes) else {
        return Err(invalid_ring());
    };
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
    HashRing::new(&nodes, virtual_nodes)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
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

    fn transition_response(transferred: Vec<Frame>) -> Frame {
        Frame::Array(vec![
            Frame::Integer(7),
            Frame::bulk("10"),
            Frame::Array(vec![Frame::bulk("a")]),
            Frame::bulk("10"),
            Frame::Array(vec![Frame::bulk("a"), Frame::bulk("b")]),
            Frame::Array(transferred),
        ])
    }

    #[test]
    fn parses_partial_views_and_rejects_bad_interval_indexes() {
        let old = HashRing::new(&["a".into()], 10).unwrap();
        let desired = HashRing::new(&["a".into(), "b".into()], 10).unwrap();
        let expected = EffectiveRouting::from_transferred(7, old, &desired, &[0]).unwrap();
        let parsed = parse_ring_response(transition_response(vec![Frame::Integer(0)])).unwrap();
        assert_eq!(parsed, RingView::transition(expected));
        assert_eq!(
            parse_ring_response(parsed.to_frame().unwrap()).unwrap(),
            parsed
        );

        for transferred in [
            vec![Frame::Integer(-1)],
            vec![Frame::Integer(9999)],
            vec![Frame::Integer(0), Frame::Integer(0)],
            vec![Frame::bulk("0")],
        ] {
            assert!(parse_ring_response(transition_response(transferred)).is_err());
        }
    }
}
