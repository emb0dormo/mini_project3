use std::io;

use clap::Parser;
use micro_redis::{coordinator::fetch_ring, router};
use tokio::net::TcpListener;

/// Route RESP commands to a fixed set of Micro-Redis storage nodes.
#[derive(Parser)]
#[command(version)]
struct Args {
    /// Address and port for client connections.
    #[arg(long, default_value = "127.0.0.1:6379")]
    bind: String,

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
    let listener = TcpListener::bind(&args.bind).await?;
    eprintln!(
        "static router listening on {}, ring epoch {}",
        listener.local_addr()?,
        view.epoch()
    );
    tokio::select! {
        result = router::run_with_coordinator(listener, view, args.coordinator) => result,
        _ = tokio::signal::ctrl_c() => {
            eprintln!("shutting down");
            Ok(())
        }
    }
}
