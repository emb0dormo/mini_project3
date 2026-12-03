//! RESP router with coordinator-backed ring refresh on ownership refusals.

use std::io;
use std::sync::Arc;
use std::time::Duration;

use tokio::net::{TcpListener, TcpStream};
use tokio::sync::RwLock;

use crate::cmd::Command;
use crate::connection::Connection;
use crate::coordinator::{fetch_ring, RingView};
use crate::resp::Frame;
use crate::ring::HashRing;

const RETRY_DELAY: Duration = Duration::from_millis(50);

/// Serve clients with a fixed ring. This does not support membership changes.
pub async fn run(listener: TcpListener, ring: HashRing) -> io::Result<()> {
    serve_connections(
        listener,
        RouterState {
            view: RwLock::new(RingView::stable(0, ring)?),
            coordinator: None,
        },
    )
    .await
}

/// Serve clients with a coordinator-backed ring, refreshing on ownership refusal.
pub async fn run_with_coordinator(
    listener: TcpListener,
    view: RingView,
    coordinator: String,
) -> io::Result<()> {
    serve_connections(
        listener,
        RouterState {
            view: RwLock::new(view),
            coordinator: Some(coordinator),
        },
    )
    .await
}

struct RouterState {
    view: RwLock<RingView>,
    coordinator: Option<String>,
}

async fn serve_connections(listener: TcpListener, state: RouterState) -> io::Result<()> {
    let state = Arc::new(state);
    loop {
        let (socket, _) = match listener.accept().await {
            Ok(accepted) => accepted,
            Err(error) => {
                eprintln!("router accept failed: {error}");
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        let state = Arc::clone(&state);
        tokio::spawn(async move {
            if let Err(error) = serve(socket, &state).await {
                if !matches!(
                    error.kind(),
                    io::ErrorKind::ConnectionReset | io::ErrorKind::BrokenPipe
                ) {
                    eprintln!("router connection error: {error}");
                }
            }
        });
    }
}

async fn serve(socket: TcpStream, state: &RouterState) -> io::Result<()> {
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
        let reply = match Command::parse(request.clone()) {
            Ok(command) => match route(command, request, state).await {
                Ok(reply) => reply,
                Err(error) => {
                    eprintln!("router storage request failed: {error}");
                    Frame::error("ERR routing failed")
                }
            },
            Err(error) => error,
        };
        conn.write_frame(&reply).await?;
    }
}

async fn route(command: Command, request: Frame, state: &RouterState) -> io::Result<Frame> {
    match command {
        Command::Ping(None) => Ok(Frame::Simple("PONG".into())),
        Command::Ping(Some(message)) => Ok(Frame::Bulk(message)),
        Command::Select(0) => Ok(Frame::ok()),
        Command::Select(_) => Ok(Frame::error("ERR DB index is out of range")),
        Command::KeyCount => Ok(Frame::error("ERR unknown command 'mrc.keycount'")),
        Command::Exists(keys) => {
            let mut count = 0;
            for key in keys {
                let request = Frame::Array(vec![Frame::bulk("EXISTS"), Frame::Bulk(key.clone())]);
                match forward_for_key(state, &key, &request).await? {
                    Frame::Integer(value) if (0..=1).contains(&value) => count += value,
                    Frame::Error(error) => return Ok(Frame::Error(error)),
                    reply => {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!("unexpected EXISTS reply: {reply:?}"),
                        ));
                    }
                }
            }
            Ok(Frame::Integer(count))
        }
        Command::Get(key)
        | Command::Set(key, _)
        | Command::Push { key, .. }
        | Command::LRange { key, .. }
        | Command::LLen(key) => forward_for_key(state, &key, &request).await,
    }
}

async fn forward_for_key(state: &RouterState, key: &[u8], request: &Frame) -> io::Result<Frame> {
    loop {
        let (epoch, owner) = {
            let view = state.view.read().await;
            (view.epoch(), view.owner(key).to_owned())
        };
        let reply = forward(&owner, request).await?;
        let Frame::Error(message) = &reply else {
            return Ok(reply);
        };
        if message == "MRC.FROZEN" {
            tokio::time::sleep(RETRY_DELAY).await;
            continue;
        }
        if !message.starts_with("MRC.MOVED") {
            return Ok(reply);
        }
        let refusal_epoch = parse_refusal(message)?;
        let Some(coordinator) = &state.coordinator else {
            return Ok(reply);
        };
        refresh_for_refusal(state, coordinator, key, epoch, &owner, refusal_epoch).await?;
    }
}

fn parse_refusal(message: &str) -> io::Result<i64> {
    let mut parts = message.split_whitespace();
    let epoch = match (parts.next(), parts.next(), parts.next(), parts.next()) {
        (Some("MRC.MOVED"), Some(epoch), Some(_owner), None) => epoch.parse::<i64>().ok(),
        _ => None,
    };
    epoch
        .filter(|epoch| *epoch >= 0)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "invalid ownership refusal"))
}

async fn refresh_for_refusal(
    state: &RouterState,
    coordinator: &str,
    key: &[u8],
    attempted_epoch: i64,
    attempted_owner: &str,
    refusal_epoch: i64,
) -> io::Result<()> {
    let mut reported_wait = false;
    loop {
        {
            let view = state.view.read().await;
            if view.epoch() > attempted_epoch && view.epoch() >= refusal_epoch {
                return ensure_new_owner(&view, key, attempted_owner, refusal_epoch);
            }
        }

        let refreshed = fetch_ring(coordinator).await?;
        {
            let mut view = state.view.write().await;
            if refreshed.epoch() > view.epoch() {
                *view = refreshed;
            } else if refreshed.epoch() == view.epoch() && refreshed != *view {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "coordinator returned different rings for the same epoch",
                ));
            }
            if view.epoch() > attempted_epoch && view.epoch() >= refusal_epoch {
                return ensure_new_owner(&view, key, attempted_owner, refusal_epoch);
            }
            if refusal_epoch <= attempted_epoch && view.epoch() <= attempted_epoch {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "ownership refusal did not advance the ring epoch",
                ));
            }
        }
        // A node may know about an epoch before the coordinator publishes it.
        if !reported_wait {
            eprintln!("router waiting for coordinator to publish epoch {refusal_epoch}");
            reported_wait = true;
        }
        tokio::time::sleep(RETRY_DELAY).await;
    }
}

fn ensure_new_owner(
    view: &RingView,
    key: &[u8],
    previous: &str,
    refusal_epoch: i64,
) -> io::Result<()> {
    if view.epoch() == refusal_epoch && view.owner(key) == previous {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "refreshed ring still assigns the key to the refusing node",
        ));
    }
    Ok(())
}

async fn forward(owner: &str, request: &Frame) -> io::Result<Frame> {
    let socket = TcpStream::connect(owner).await?;
    socket.set_nodelay(true)?;
    let mut conn = Connection::new(socket);
    conn.write_frame(request).await?;
    conn.read_frame().await?.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "storage node closed connection",
        )
    })
}
