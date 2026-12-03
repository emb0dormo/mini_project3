use std::io;

use clap::Parser;
use micro_redis::coordinator::{self, Coordinator};
use tokio::net::TcpListener;

/// Coordinate a cluster with fixed initial membership.
#[derive(Parser)]
#[command(version)]
struct Args {
    /// Address and port for control connections.
    #[arg(long, default_value = "127.0.0.1:7000")]
    bind: String,

    /// Initial storage node address, repeated for each node.
    #[arg(long, required = true)]
    node: Vec<String>,

    /// Number of virtual nodes per storage node.
    #[arg(long, default_value_t = 100)]
    virtual_nodes: usize,
}

#[tokio::main]
async fn main() -> io::Result<()> {
    let args = Args::parse();
    let coordinator = Coordinator::new(args.node, args.virtual_nodes)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
    let listener = TcpListener::bind(&args.bind).await?;
    eprintln!("coordinator listening on {}", listener.local_addr()?);
    tokio::select! {
        result = coordinator::run(listener, coordinator) => result,
        _ = tokio::signal::ctrl_c() => {
            eprintln!("shutting down");
            Ok(())
        }
    }
}
