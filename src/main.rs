//! `fleetr`: the single binary that links the crate repos.

use clap::{Args, Parser, Subcommand};
use fleetr::{agent, creds, peer, server};
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

// Link every crate repo so a broken dependency fails this build.
use fleetr_ctl as _;
use fleetr_raft as _;
use fleetr_runtime as _;
use fleetr_store as _;

#[derive(Parser)]
#[command(
    name = "fleetr",
    version,
    about = "Fault-tolerant container orchestrator"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run a control-plane server.
    Server(ServerArgs),
    /// Run a node agent.
    Agent(AgentArgs),
    /// Command-line client.
    Ctl,
    /// Local development cluster.
    Dev,
    /// Create credential files for a cluster.
    Pki {
        #[command(subcommand)]
        command: PkiCommand,
    },
}

#[derive(Subcommand)]
enum PkiCommand {
    /// Generate a CA and one certificate per identity into DIR. The CA key is discarded.
    Init {
        #[arg(long)]
        dir: PathBuf,
        /// Certificate identity, e.g. node-1 or the name of an agent. Repeatable.
        #[arg(long = "identity", required = true)]
        identities: Vec<String>,
        #[arg(long, default_value_t = 30)]
        validity_days: u64,
    },
}

#[derive(Args)]
struct ServerArgs {
    /// Raft node id (a positive integer, unique in the cluster).
    #[arg(long)]
    id: u64,
    #[arg(long)]
    data_dir: PathBuf,
    /// Directory made by `fleetr pki init`; must hold ca.der and node-<id>.leaf.
    #[arg(long)]
    creds: PathBuf,
    #[arg(long, default_value = "127.0.0.1:7000")]
    api_addr: SocketAddr,
    /// Address to accept Raft peers on; must equal this node's `--peer` entry.
    #[arg(long)]
    peer_addr: SocketAddr,
    /// Every voter as ID=ADDR, this node included. Repeatable.
    #[arg(long = "peer", required = true, value_parser = parse_peer)]
    peers: Vec<(u64, SocketAddr)>,
}

#[derive(Args)]
struct AgentArgs {
    /// Node name; the certificate identity must be the same.
    #[arg(long)]
    node: String,
    #[arg(long)]
    creds: PathBuf,
    /// API server as ADDR=IDENTITY (for example 127.0.0.1:7000=node-1). Repeatable; tried in order.
    #[arg(long = "server", required = true, value_parser = parse_server)]
    servers: Vec<(SocketAddr, String)>,
    #[arg(long, default_value_t = 4000)]
    cpu_millis: u64,
    #[arg(long, default_value_t = 4 << 30)]
    memory_bytes: u64,
}

fn parse_peer(s: &str) -> Result<(u64, SocketAddr), String> {
    let (id, addr) = s.split_once('=').ok_or("expected ID=ADDR")?;
    Ok((
        id.parse().map_err(|e| format!("bad id: {e}"))?,
        addr.parse().map_err(|e| format!("bad address: {e}"))?,
    ))
}

fn parse_server(s: &str) -> Result<(SocketAddr, String), String> {
    let (addr, name) = s.split_once('=').ok_or("expected ADDR=IDENTITY")?;
    Ok((
        addr.parse().map_err(|e| format!("bad address: {e}"))?,
        name.to_string(),
    ))
}

fn fail(msg: impl std::fmt::Display) -> ! {
    eprintln!("fleetr: {msg}");
    std::process::exit(1);
}

#[tokio::main]
async fn main() {
    match Cli::parse().command {
        Command::Pki {
            command:
                PkiCommand::Init {
                    dir,
                    identities,
                    validity_days,
                },
        } => {
            let validity = Duration::from_secs(validity_days.max(1) * 86_400);
            creds::init(&dir, &identities, validity).unwrap_or_else(|e| fail(e));
        }
        Command::Server(a) => {
            let identity = peer::node_identity(a.id);
            let ca = creds::read_ca(&a.creds).unwrap_or_else(|e| fail(format!("ca.der: {e}")));
            let leaf = creds::read_leaf(&a.creds, &identity)
                .unwrap_or_else(|e| fail(format!("{identity}.leaf: {e}")));
            let tls = server::Tls::new(&ca, &leaf).unwrap_or_else(|e| fail(e));
            let peers: BTreeMap<_, _> = a.peers.into_iter().collect();
            if peers.get(&a.id) != Some(&a.peer_addr) {
                fail("--peer must list this node's id with its --peer-addr");
            }
            let cfg = server::NodeConfig::new(a.id, a.data_dir, peers);
            let running = server::start(cfg, tls, a.api_addr, a.peer_addr)
                .await
                .unwrap_or_else(|e| fail(format!("start: {e}")));
            eprintln!(
                "fleetr server {}: api {} peers {}",
                running.id, running.api_addr, running.peer_addr
            );
            running.wait().await;
        }
        Command::Agent(a) => {
            let ca = creds::read_ca(&a.creds).unwrap_or_else(|e| fail(format!("ca.der: {e}")));
            let leaf = creds::read_leaf(&a.creds, &a.node)
                .unwrap_or_else(|e| fail(format!("{}.leaf: {e}", a.node)));
            let tls = server::Tls::new(&ca, &leaf).unwrap_or_else(|e| fail(e));
            let cfg = agent::AgentConfig {
                node: a.node,
                servers: a.servers,
                capacity: fleetr_api::types::Resources {
                    cpu_millis: a.cpu_millis,
                    memory_bytes: a.memory_bytes,
                },
                tick: Duration::from_millis(200),
                lease_ttl: Duration::from_secs(3),
            };
            // shortcut: the agent drives the in-memory fake runtime; an adapter from
            // `fleetr_runtime::Runtime` to `ContainerRuntime` comes with the E2E script
            // (fleetr-project/fleetr#5), which is where a real workload first runs.
            let rt = fleetr_agent::sync::fake::FakeRuntime::default();
            agent::run(cfg, tls.client, rt, server::now_ms).await;
        }
        Command::Ctl => fail("ctl: not implemented"),
        Command::Dev => fail("dev: not implemented"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    #[test]
    fn cli_is_valid() {
        Cli::command().debug_assert();
    }
}
