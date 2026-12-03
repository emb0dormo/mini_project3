use std::io;

use clap::Parser;
use micro_redis::{
    coordinator::fetch_ring,
    server::{self, Ownership},
    Db,
};
use tokio::net::TcpListener;

/// Run a storage node with fixed coordinator-provided ownership.
#[derive(Parser)]
#[command(version)]
struct Args {
    /// This node's address exactly as listed in the coordinator ring.
    #[arg(long)]
    address: String,

    /// Local listening address (defaults to the node address).
    #[arg(long)]
    bind: Option<String>,

    /// Coordinator address and port.
    #[arg(long, default_value = "127.0.0.1:7000")]
    coordinator: String,
}

#[tokio::main]
async fn main() -> io::Result<()> {
    let args = Args::parse();
    let view = fetch_ring(&args.coordinator).await.map_err(|error| {
        io::Error::new(error.kind(), format!("fetching coordinator ring: {error}"))
    })?;
    let epoch = view.epoch();
    let ownership = Ownership::new(args.address.clone(), view)?;
    let listener = TcpListener::bind(args.bind.as_deref().unwrap_or(&args.address)).await?;
    eprintln!(
        "storage node {} listening on {}, ring epoch {epoch}",
        args.address,
        listener.local_addr()?
    );
    tokio::select! {
        result = server::run_cluster(listener, Db::new(), ownership) => result,
        _ = tokio::signal::ctrl_c() => {
            eprintln!("shutting down");
            Ok(())
        }
    }
}
