//! The `fleetr` integration crate: glue that turns the sans-IO crates into processes.
//!
//! - [`creds`]: credential files for the built-in CA and leaf certificates.
//! - [`peer`]: Raft/API envelope transport between servers over mutual TLS.
//! - [`controller`]: the leader-only controller and scheduler loop.
//! - [`server`]: one replicated control-plane node.
//! - [`agent`]: the node agent loop.

pub mod agent;
pub mod controller;
pub mod creds;
pub mod peer;
pub mod server;
