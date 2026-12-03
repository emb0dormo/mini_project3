//! Micro-Redis: a small, linearizable, Redis-compatible server.
//!
//! - [`resp`]: the wire protocol (RESP2).
//! - [`connection`]: reading and writing frames on a socket.
//! - [`db`]: the key space.
//! - [`cmd`]: parsing and running commands.
//! - [`server`]: the accept loop.
//! - [`client`]: a minimal client, for talking to other servers.
//! - [`ring`]: consistent hashing for cluster key placement.
//! - [`routing`]: in-memory routing views for interval transfers.
//! - [`staging`]: inactive destination images for interval transfers.
//! - [`transfer_protocol`]: versioned interval-transfer message encoding.
//! - [`transfer_receiver`]: inactive transfer staging state.
//! - [`router`]: a router for a fixed set of storage nodes.
//! - [`coordinator`]: static cluster status and control protocol.

pub mod client;
pub mod cmd;
pub mod connection;
pub mod coordinator;
pub mod db;
pub mod resp;
pub mod ring;
pub mod routing;
pub mod router;
pub mod server;
pub mod staging;
pub mod transfer_protocol;
pub mod transfer_receiver;

pub use client::Client;
pub use db::Db;
pub use resp::Frame;
