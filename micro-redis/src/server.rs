//! Accepting connections and serving them.

use std::io;
use std::sync::Arc;
use std::time::Duration;

use tokio::net::{TcpListener, TcpStream};

use crate::cmd::Command;
use crate::connection::Connection;
use crate::coordinator::RingView;
use crate::db::Db;
use crate::resp::Frame;

/// Serve clients on `listener` forever, one task per connection.
pub async fn run(listener: TcpListener, db: Db) -> io::Result<()> {
    serve_connections(listener, db, None).await
}

/// Serve a storage node that checks key ownership against a fixed ring.
pub async fn run_cluster(listener: TcpListener, db: Db, ownership: Ownership) -> io::Result<()> {
    serve_connections(listener, db, Some(Arc::new(ownership))).await
}

/// A storage node's identity and fixed coordinator ring view.
pub struct Ownership {
    address: String,
    view: RingView,
}

impl Ownership {
    pub fn new(address: String, view: RingView) -> io::Result<Self> {
        if !view.ring.contains_node(&address) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("storage node {address} is not in the coordinator ring"),
            ));
        }
        Ok(Self { address, view })
    }

    fn rejection(&self, command: &Command) -> Option<Frame> {
        let check = |key: &[u8]| {
            let owner = self.view.ring.owner(key);
            (owner != self.address).then(|| {
                Frame::error(format!("MRC.MOVED {} {owner}", self.view.epoch))
            })
        };
        match command {
            Command::Get(key)
            | Command::Set(key, _)
            | Command::Push { key, .. }
            | Command::LRange { key, .. }
            | Command::LLen(key) => check(key),
            Command::Exists(keys) => keys.iter().find_map(|key| check(key)),
            Command::Ping(_) | Command::Select(_) | Command::KeyCount => None,
        }
    }
}

async fn serve_connections(
    listener: TcpListener,
    db: Db,
    ownership: Option<Arc<Ownership>>,
) -> io::Result<()> {
    loop {
        let (socket, _) = match listener.accept().await {
            Ok(accepted) => accepted,
            Err(e) => {
                // Usually "too many open files". Back off and keep going.
                eprintln!("accept failed: {e}");
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        let _ = socket.set_nodelay(true);
        let db = db.clone();
        let ownership = ownership.clone();
        tokio::spawn(async move {
            if let Err(e) = serve(socket, db, ownership).await {
                if !matches!(e.kind(), io::ErrorKind::ConnectionReset | io::ErrorKind::BrokenPipe) {
                    eprintln!("connection error: {e}");
                }
            }
        });
    }
}

/// Answer one client's requests, in order, until it hangs up.
async fn serve(socket: TcpStream, db: Db, ownership: Option<Arc<Ownership>>) -> io::Result<()> {
    let mut conn = Connection::new(socket);
    loop {
        let request = match conn.read_request().await {
            Ok(Some(request)) => request,
            Ok(None) => return Ok(()),
            Err(e) if e.kind() == io::ErrorKind::InvalidData => {
                // Like Redis: report the protocol error, then hang up, since
                // we can't tell where the next request starts.
                conn.write_frame(&Frame::error(format!("ERR Protocol error: {e}"))).await?;
                conn.flush().await?;
                return Ok(());
            }
            Err(e) => return Err(e),
        };
        // An empty inline line is ignored, as in Redis.
        if request == Frame::Array(vec![]) {
            continue;
        }
        let reply = match Command::parse(request) {
            Ok(cmd) => match ownership.as_ref().and_then(|owner| owner.rejection(&cmd)) {
                Some(rejection) => rejection,
                None => cmd.execute(&db),
            },
            Err(err) => err,
        };
        conn.write_frame(&reply).await?;
    }
}
