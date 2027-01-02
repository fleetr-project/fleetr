//! The `fleetr` integration crate: glue that turns the sans-IO crates into processes.
//!
//! - [`creds`]: credential files for the built-in CA and leaf certificates.
//! - [`peer`]: Raft/API envelope transport between servers over mutual TLS.
//! - [`pod_csr`]: Pod leaf issuer installation and serial-registry persistence (fleetr#306).
//! - [`service_csr`]: Service leaf issuer installation and serial-registry persistence (fleetr#308).
//! - [`controller`]: the leader-only controller and scheduler loop.
//! - [`dev`]: `fleetr dev`, three nodes in one process.
//! - [`dns`]: the agent-local cluster DNS server for Service names.
//! - [`ingress`]: the agent's HTTP/HTTPS Ingress controller (TLS termination by SNI).
//! - [`proxy`]: the agent's userspace Service proxy.
//! - [`request_metrics`]: server-side ingest of API request counters (fleetr#302).
//! - [`server`]: one replicated control-plane node.
//! - [`agent`]: the node agent loop.
//! - [`backup`]: offline backup/restore of a server data directory.
//! - [`checkpoint_transfer`]: checkpoint-image transfer between hosts (fleetr#286).
//! - [`logs`]: Pod log serving (agent listener, server fetcher).
//! - [`log_store`]: the node-local log store and its shipper (fleetr#144).
//! - [`log_aggregator`]: the cluster log aggregator and node-store shipper (fleetr#293).
//! - [`metrics`]: agent-side Pod/Node metrics collection and the top query (fleetr#146, fleetr#147).
//! - [`migration_agent`]: agent-shell migration executor with durable dedupe (fleetr#291).
//! - `oci_runtime` (Linux only): the agent's container runtime on `fleetr-runtime`.
//! - [`ctl`]: `fleetr ctl` over the mutual-TLS API.

pub mod agent;
pub mod backup;
pub mod checkpoint_transfer;
pub mod controller;
pub mod creds;
pub mod ctl;
pub mod dev;
pub mod dns;
pub mod indicators;
pub mod ingress;
pub mod log_aggregator;
pub mod log_store;
pub mod logs;
pub mod metrics;
pub mod migration_agent;
#[cfg(target_os = "linux")]
pub mod oci_runtime;
pub mod peer;
pub mod pod_csr;
pub mod proxy;
pub mod request_metrics;
pub mod server;
pub mod service_csr;
