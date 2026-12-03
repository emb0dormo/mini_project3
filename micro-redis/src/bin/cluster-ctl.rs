use std::io;

use clap::{Parser, Subcommand};
use micro_redis::coordinator::fetch_status;

/// Control the Micro-Redis cluster.
#[derive(Parser)]
#[command(version)]
struct Args {
    /// Coordinator address and port.
    #[arg(long, default_value = "127.0.0.1:7000")]
    coordinator: String,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Show the epoch, node key counts, and membership-change progress.
    Status,
}

#[tokio::main]
async fn main() -> io::Result<()> {
    let args = Args::parse();
    match args.command {
        Command::Status => {
            let status = fetch_status(&args.coordinator).await?;
            println!("Epoch: {}", status.epoch);
            println!("Change: {}", status.progress);
            for node in status.nodes {
                println!("{}: {} keys", node.address, node.keys);
            }
        }
    }
    Ok(())
}
