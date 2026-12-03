use std::io;

use clap::Parser;
use micro_redis::{ring::HashRing, router};
use tokio::net::TcpListener;

/// Route RESP commands to a fixed set of Micro-Redis storage nodes.
#[derive(Parser)]
#[command(version)]
struct Args {
    /// Address and port for client connections.
    #[arg(long, default_value = "127.0.0.1:6379")]
    bind: String,

    /// Storage node address, repeated for each node.
    #[arg(long, required = true)]
    node: Vec<String>,

    /// Number of virtual nodes per storage node.
    #[arg(long, default_value_t = 100)]
    virtual_nodes: usize,
}

#[tokio::main]
async fn main() -> io::Result<()> {
    let args = Args::parse();
    let ring = HashRing::new(&args.node, args.virtual_nodes)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
    let listener = TcpListener::bind(&args.bind).await?;
    eprintln!("static router listening on {}", listener.local_addr()?);
    tokio::select! {
        result = router::run(listener, ring) => result,
        _ = tokio::signal::ctrl_c() => {
            eprintln!("shutting down");
            Ok(())
        }
    }
}
