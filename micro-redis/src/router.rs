//! RESP router for a fixed, preconfigured set of storage nodes.

use std::io;
use std::sync::Arc;
use std::time::Duration;

use tokio::net::{TcpListener, TcpStream};

use crate::cmd::Command;
use crate::connection::Connection;
use crate::resp::Frame;
use crate::ring::HashRing;

/// Serve clients with a fixed ring. This does not support membership changes.
pub async fn run(listener: TcpListener, ring: HashRing) -> io::Result<()> {
    let ring = Arc::new(ring);
    loop {
        let (socket, _) = match listener.accept().await {
            Ok(accepted) => accepted,
            Err(error) => {
                eprintln!("router accept failed: {error}");
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        let ring = Arc::clone(&ring);
        tokio::spawn(async move {
            if let Err(error) = serve(socket, &ring).await {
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

async fn serve(socket: TcpStream, ring: &HashRing) -> io::Result<()> {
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
            Ok(command) => match route(command, request, ring).await {
                Ok(reply) => reply,
                Err(error) => {
                    eprintln!("router storage request failed: {error}");
                    Frame::error("ERR storage node unavailable")
                }
            },
            Err(error) => error,
        };
        conn.write_frame(&reply).await?;
    }
}

async fn route(command: Command, request: Frame, ring: &HashRing) -> io::Result<Frame> {
    match command {
        Command::Ping(None) => Ok(Frame::Simple("PONG".into())),
        Command::Ping(Some(message)) => Ok(Frame::Bulk(message)),
        Command::Select(0) => Ok(Frame::ok()),
        Command::Select(_) => Ok(Frame::error("ERR DB index is out of range")),
        Command::KeyCount => Ok(Frame::error("ERR unknown command 'mrc.keycount'")),
        Command::Exists(keys) => {
            let mut count = 0;
            for key in keys {
                let owner = ring.owner(&key);
                let request = Frame::Array(vec![Frame::bulk("EXISTS"), Frame::Bulk(key)]);
                match forward(owner, &request).await? {
                    Frame::Integer(value) if (0..=1).contains(&value) => count += value,
                    Frame::Error(error) => return Ok(Frame::Error(error)),
                    reply => {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!("unexpected EXISTS reply from {owner}: {reply:?}"),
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
        | Command::LLen(key) => forward(ring.owner(&key), &request).await,
    }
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
