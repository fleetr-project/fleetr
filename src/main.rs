//! `fleetr`: the single binary that links the crate repos.

use clap::{Args, Parser, Subcommand};
#[cfg(target_os = "linux")]
use fleetr::oci_runtime;
use fleetr::{agent, backup, controller, creds, ctl, dev, peer, server};
use std::collections::BTreeMap;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::time::{Duration, SystemTime};

// Link every crate repo so a broken dependency fails this build.
use fleetr_ctl as _;
use fleetr_raft as _;
#[cfg(target_os = "linux")]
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
    Ctl(CtlArgs),
    /// Local development cluster: three servers in one process, in-process peer transport.
    Dev(DevArgs),
    /// Back up a stopped server's data directory (docs/upgrade-backup.md).
    Backup {
        /// Data directory of the stopped server (holds raft.wal + audit.log).
        #[arg(long)]
        data_dir: PathBuf,
        /// New backup directory to create; must not exist yet.
        #[arg(long)]
        out: PathBuf,
    },
    /// Restore a backup into a fresh server data directory
    /// (docs/upgrade-backup.md).
    Restore {
        /// Backup directory made by `fleetr backup`.
        #[arg(long)]
        backup: PathBuf,
        /// Data directory to restore into; must not exist yet or be empty.
        #[arg(long)]
        data_dir: PathBuf,
    },
    /// Create credential files for a cluster.
    Pki {
        #[command(subcommand)]
        command: PkiCommand,
    },
}

#[derive(Subcommand)]
enum PkiCommand {
    /// Generate a CA and one certificate per identity into DIR. The CA is stored
    /// as ca.pem (mode 0600; passphrase-encrypted when FLEETR_CA_PASSPHRASE or
    /// FLEETR_CA_PASSPHRASE_FILE is set, plaintext otherwise: keep it on a
    /// trusted host only) so leaves can be added or renewed later with
    /// `pki issue`.
    Init {
        #[arg(long)]
        dir: PathBuf,
        /// Certificate identity, e.g. node-1 or the name of an agent. Repeatable.
        #[arg(long = "identity", required = true)]
        identities: Vec<String>,
        #[arg(long, default_value_t = 30)]
        validity_days: u64,
    },
    /// Issue a new leaf from the CA stored in DIR (ca.pem), without touching
    /// existing leaves. Re-issuing an identity renews its leaf. An encrypted
    /// ca.pem needs the same FLEETR_CA_PASSPHRASE[_FILE] it was created with.
    Issue {
        #[arg(long)]
        dir: PathBuf,
        /// Certificate identity, e.g. node-1 or the name of an agent.
        #[arg(long)]
        identity: String,
        /// What the leaf may be used for: server, client, or peer (both).
        #[arg(long, value_enum, default_value_t = LeafUsage::Peer)]
        usage: LeafUsage,
        #[arg(long, default_value_t = 30)]
        validity_days: u64,
    },
}

#[derive(clap::ValueEnum, Clone, Copy)]
enum LeafUsage {
    Server,
    Client,
    Peer,
}

impl From<LeafUsage> for fleetr_pki::Usage {
    fn from(u: LeafUsage) -> Self {
        match u {
            LeafUsage::Server => fleetr_pki::Usage::Server,
            LeafUsage::Client => fleetr_pki::Usage::Client,
            LeafUsage::Peer => fleetr_pki::Usage::Peer,
        }
    }
}

#[derive(Args)]
struct ServerArgs {
    /// Raft node id (a positive integer, unique in the cluster).
    #[arg(long)]
    id: u64,
    #[arg(long)]
    data_dir: PathBuf,
    /// Directory made by `fleetr pki init`; must hold ca.der and node-<id>.leaf.
    /// If it also holds ca.pem (the CA signing key), this server issues Pod
    /// and Service leaves for authorized agents and persists the
    /// issued-serial registries in --data-dir (fleetr#306, fleetr#308);
    /// without ca.pem it does not issue.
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
    /// MVCC history window retained, in revisions: the leader compacts history
    /// older than this window (plus a quarter-window of batching slack) and each
    /// server snapshots and truncates its Raft log on the same bound, so the WAL
    /// and retained history stay bounded under lease rewrites. Time-travel reads
    /// and watches inside the window keep working; older ones fail with an
    /// explicit too-old error. Audit records of compacted revisions are archived
    /// to audit.log first, so `ctl audit` still answers for them. Set the same
    /// value on every server.
    #[arg(long, default_value_t = server::DEFAULT_RETENTION_REVISIONS)]
    retention_revisions: u64,
    /// Cluster Pod CIDR each Node's Pod slice is carved from
    /// (docs/networking.md). Set the same value on every server.
    #[arg(long, default_value = "10.244.0.0/16")]
    pod_cidr: String,
    /// Prefix length of each Node's Pod slice within --pod-cidr.
    #[arg(long, default_value_t = 24)]
    node_cidr_mask: u8,
    /// Service cluster-IP range (docs/networking.md). Must not overlap
    /// --pod-cidr. Set the same value on every server.
    #[arg(long, default_value = "10.96.0.0/16")]
    service_cidr: String,
    /// Enable Raft self-healing: the leader demotes a persistently
    /// silent voter to learner and promotes it back after resync
    /// (fleetr#195). Off by default because the monitor thresholds
    /// are unverified until the fleetr-sim fault-injection sweep
    /// measures them; set the same value on every server.
    #[arg(long, overrides_with = "no_raft_heal")]
    raft_heal: bool,
    /// Disable Raft self-healing (the default).
    #[arg(long = "no-raft-heal", overrides_with = "raft_heal")]
    no_raft_heal: bool,
    /// Enable automatic evacuation: the leader scores Nodes from
    /// their published disk-error / memory-pressure conditions and
    /// lease delay, and moves Pods off a latched Node by deleting
    /// them for their Deployment to recreate elsewhere (fleetr#199).
    /// Off by default because the risk weights and thresholds are
    /// unverified until the fleetr-sim false-evacuation sweep
    /// measures them; set the same value on every server.
    #[arg(long, overrides_with = "no_evacuate")]
    evacuate: bool,
    /// Disable automatic evacuation (the default).
    #[arg(long = "no-evacuate", overrides_with = "evacuate")]
    no_evacuate: bool,
    /// Address the cluster log aggregator accepts shipped log batches
    /// on (fleetr#293); unset runs no aggregator on this server.
    /// Agents point --log-aggregator at it. Stored segments live
    /// under <data-dir>/log-aggregator.
    #[arg(long)]
    log_aggregator_addr: Option<SocketAddr>,
    /// Aggregator segment size cap per stream, in bytes.
    #[arg(long, default_value_t = fleetr::log_aggregator::DEFAULT_CAPS.segment_bytes)]
    log_aggregator_segment_bytes: usize,
    /// Aggregator retention cap per stream, in bytes.
    #[arg(long, default_value_t = fleetr::log_aggregator::DEFAULT_CAPS.total_bytes)]
    log_aggregator_total_bytes: usize,
    /// Aggregator age retention per stream, in milliseconds.
    #[arg(long, default_value_t = fleetr::log_aggregator::DEFAULT_CAPS.max_age_ms)]
    log_aggregator_max_age_ms: u64,
}

#[derive(Args)]
struct DevArgs {
    /// Credentials and data directory (created if missing; resumed if it holds a cluster).
    /// Default: a fresh directory under the system temp dir.
    #[arg(long)]
    dir: Option<PathBuf>,
    /// First API port; the three nodes use PORT, PORT+1 and PORT+2. 0 picks free ports.
    #[arg(long, default_value_t = 7001)]
    port: u16,
    /// Seed for the Raft election timeouts and for fault injection.
    #[arg(long, default_value_t = 0)]
    seed: u64,
    /// Drop, duplicate and delay peer messages, partition the nodes and crash/restart
    /// one node at a time (the simulator's fault model), seeded by --seed.
    #[arg(long)]
    faults: bool,
    /// MVCC history window each node retains, in revisions (see `fleetr server
    /// --retention-revisions`).
    #[arg(long, default_value_t = server::DEFAULT_RETENTION_REVISIONS)]
    retention_revisions: u64,
    /// Also run an in-process agent with the fake runtime, so an applied
    /// Deployment reaches Running with no separate `fleetr agent` process.
    /// The fake runtime runs nothing; it is bookkeeping only.
    #[arg(long)]
    with_agent: bool,
    /// Node name (and certificate identity) of the `--with-agent` agent.
    #[arg(long, default_value = dev::AGENT, requires = "with_agent")]
    agent_node: String,
    /// Cluster Pod CIDR each Node's Pod slice is carved from
    /// (docs/networking.md), as `fleetr server --pod-cidr`.
    #[arg(long, default_value = "10.244.0.0/16")]
    pod_cidr: String,
    /// Prefix length of each Node's Pod slice within --pod-cidr.
    #[arg(long, default_value_t = 24)]
    node_cidr_mask: u8,
    /// Service cluster-IP range, as `fleetr server --service-cidr`.
    #[arg(long, default_value = "10.96.0.0/16")]
    service_cidr: String,
    /// Ingress listen port of the `--with-agent` agent
    /// (docs/networking.md); 0 disables Ingress.
    #[arg(long, default_value_t = agent::DEFAULT_INGRESS_PORT)]
    ingress_port: u16,
}

#[derive(Args)]
struct CtlArgs {
    /// Directory made by `fleetr pki init`; must hold ca.der and <identity>.leaf.
    /// Falls back to FLEETR_CREDS, then the selected config context. Required for
    /// every command except the offline `validate` and `render`.
    #[arg(long)]
    creds: Option<PathBuf>,
    /// Certificate identity used to talk to the servers. Falls back to
    /// FLEETR_IDENTITY, then the selected config context, then `admin`.
    #[arg(long)]
    identity: Option<String>,
    /// API server as ADDR=IDENTITY (for example 127.0.0.1:7000=node-1). Repeatable; tried
    /// in order. Falls back to FLEETR_SERVER (comma-separated), then the selected
    /// config context. Required for every command except the offline `validate`
    /// and `render`.
    #[arg(long = "server")]
    servers: Vec<String>,
    #[command(flatten)]
    cli: fleetr_ctl::Cli,
}

/// Collect the process environment for config resolution. Entries whose key or
/// value is not valid Unicode are skipped: `std::env::vars` would panic on
/// them, and an unrelated non-Unicode variable must not crash `ctl`. A
/// non-Unicode `FLEETR_*` value is likewise ignored rather than fatal.
fn collect_env(
    vars: impl IntoIterator<Item = (std::ffi::OsString, std::ffi::OsString)>,
) -> BTreeMap<String, String> {
    vars.into_iter()
        .filter_map(|(k, v)| Some((k.into_string().ok()?, v.into_string().ok()?)))
        .collect()
}

/// Resolve the effective ctl connection settings from the flags, the environment
/// and the config text (`None` when there is no config file). Pure: the caller
/// supplies the real environment and file contents.
fn ctl_settings(
    a: &CtlArgs,
    env: &BTreeMap<String, String>,
    config: Option<&str>,
) -> Result<fleetr_ctl::config::Settings, fleetr_ctl::config::ConfigError> {
    let flags = fleetr_ctl::config::Flags {
        server: a.servers.clone(),
        creds: a.creds.as_ref().map(|p| p.display().to_string()),
        identity: a.identity.clone(),
        context: a.cli.context.clone(),
    };
    fleetr_ctl::config::resolve(&flags, env, config)
}

/// Read the config file `config_path` selects. A missing file at the default
/// path is fine (`Ok(None)`); a missing file at an explicit `--config` /
/// `FLEETR_CONFIG` path, or any other read error, is reported.
fn load_config(
    flag: Option<&str>,
    env: &BTreeMap<String, String>,
    read: impl Fn(&std::path::Path) -> std::io::Result<String>,
) -> Result<Option<String>, String> {
    let Some((path, explicit)) = fleetr_ctl::config::config_path(flag, env) else {
        return Ok(None);
    };
    match read(&path) {
        Ok(text) => Ok(Some(text)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound && !explicit => Ok(None),
        Err(e) => Err(format!("config {}: {e}", path.display())),
    }
}

#[derive(clap::ValueEnum, Clone, Copy)]
enum RuntimeKind {
    /// In-memory fake: containers are bookkeeping only.
    Fake,
    /// fleetr-runtime: real namespaces and cgroups; needs root. Linux only:
    /// on other platforms the agent exits with an error naming that limit
    /// (kept in help so the failure is explicit, not a usage error).
    Oci,
}

/// Why `--runtime oci` cannot run on `os`, or `None` where it can. Pure so
/// the non-Linux failure is unit-tested on Linux too (fleetr#32); the caller
/// passes `std::env::consts::OS`.
fn oci_unsupported_error(kind: RuntimeKind, os: &str) -> Option<String> {
    match kind {
        RuntimeKind::Fake => None,
        RuntimeKind::Oci if os == "linux" => None,
        RuntimeKind::Oci => Some(format!(
            "--runtime oci is only supported on Linux, not on {os} \
             (namespaces, cgroups and pivot_root have no equivalent there); \
             use --runtime fake for dev/ctl on this platform"
        )),
    }
}

#[derive(Args)]
struct AgentArgs {
    /// Container runtime (required; there is no default, so an agent never
    /// silently runs the bookkeeping-only fake). With `oci`, a container's
    /// image must be `rootfs:<dir>`, `oci-layout:<dir>`, or a registry
    /// reference (pulled through the image cache).
    #[arg(long, value_enum, required = true)]
    runtime: RuntimeKind,
    /// Where the `oci` runtime keeps per-container files.
    #[arg(long, default_value = "/var/lib/fleetr/containers")]
    state_dir: PathBuf,
    /// Where the agent keeps per-Pod log segments.
    #[arg(long, default_value = "/var/lib/fleetr/logs")]
    log_dir: PathBuf,
    /// Address the agent serves Pod logs on for `ctl logs` (registered in the
    /// Node's status; must be reachable from the API servers, so an
    /// unspecified 0.0.0.0/[::] is refused registration with a warning).
    /// Port 0 picks an ephemeral port.
    #[arg(long, default_value = "127.0.0.1:0")]
    log_addr: SocketAddr,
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
    /// MTU of the Pod bridge and veth interfaces (docs/networking.md);
    /// match the host when it runs jumbo frames or a tunnel.
    #[arg(long, default_value_t = agent::DEFAULT_POD_MTU)]
    pod_mtu: u32,
    /// Port the Ingress controller listens on (docs/networking.md);
    /// 0 disables plain-HTTP Ingress on this Node.
    #[arg(long, default_value_t = agent::DEFAULT_INGRESS_PORT)]
    ingress_port: u16,
    /// Port the Ingress TLS listener binds (docs/networking.md);
    /// 0 disables it. Bound only with at least one --ingress-tls-cert.
    #[arg(long, default_value_t = agent::DEFAULT_INGRESS_TLS_PORT)]
    ingress_tls_port: u16,
    /// SNI certificate for Ingress TLS termination, as
    /// HOST=CERT_PEM,KEY_PEM (HOST may be *.example.com). Repeatable;
    /// the PEM files live on this host, like the pki credentials.
    #[arg(long = "ingress-tls-cert", value_parser = fleetr::ingress::parse_tls_cert_spec)]
    ingress_tls_certs: Vec<fleetr::ingress::TlsCertSpec>,
    /// Host address registered in the Node's status as the next hop for
    /// its Pod slice (docs/cross-node-networking.md). Default: the local
    /// address of the route to the first --server. Must be assigned to a
    /// host interface and on-link from every other Node.
    #[arg(long)]
    node_address: Option<Ipv4Addr>,
    /// Cluster Pod CIDR, as `fleetr server --pod-cidr`.
    #[arg(long, default_value = agent::DEFAULT_POD_CIDR)]
    pod_cidr: String,
    /// Service cluster-IP range, as `fleetr server --service-cidr`.
    #[arg(long, default_value = agent::DEFAULT_SERVICE_CIDR)]
    service_cidr: String,
    /// Do not masquerade Pod traffic leaving the cluster
    /// (docs/cross-node-networking.md, fleetr#157). The NAT table is
    /// still synced every tick, scoped to Pod-to-Pod with other
    /// forwarded Pod traffic dropped.
    #[arg(long)]
    no_nat_egress: bool,
    /// Cluster log aggregator as ADDR=IDENTITY (for example
    /// 127.0.0.1:7100=node-1). Repeatable; tried in order. Unset
    /// disables shipping and stored logs live only on this Node.
    #[arg(long = "log-aggregator", value_parser = parse_server)]
    log_aggregators: Vec<(SocketAddr, String)>,
}

/// Validate `--pod-cidr` / `--node-cidr-mask` / `--service-cidr` at
/// startup, before serving: a bad or overlapping range is a startup error,
/// not a controller that never assigns (docs/networking.md: the server
/// refuses to start when the Pod and Service ranges overlap).
fn network_configs(
    pod_cidr: &str,
    node_cidr_mask: u8,
    service_cidr: &str,
) -> (controller::PodCidrConfig, controller::ServiceCidrConfig) {
    let pod =
        controller::PodCidrConfig::parse(pod_cidr, node_cidr_mask).unwrap_or_else(|e| fail(e));
    let service = controller::ServiceCidrConfig::parse(service_cidr).unwrap_or_else(|e| fail(e));
    if fleetr_api::types::cidrs_overlap(pod_cidr, service_cidr) == Some(true) {
        fail(format!(
            "--pod-cidr {pod_cidr} and --service-cidr {service_cidr} overlap: \
             Pod and Service addresses must be disjoint"
        ));
    }
    (pod, service)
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

/// Read a manifest file for ctl; `-` reads stdin.
fn read_manifest(path: &str) -> std::io::Result<String> {
    if path == "-" {
        let mut s = String::new();
        std::io::Read::read_to_string(&mut std::io::stdin(), &mut s).map(|_| s)
    } else {
        std::fs::read_to_string(path)
    }
}

/// Resolve on SIGINT or (on Unix) SIGTERM, the signals a supervisor
/// stops a server with.
async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        match signal(SignalKind::terminate()) {
            Ok(mut term) => {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {}
                    _ = term.recv() => {}
                }
            }
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

/// One leaf-reload poll for a long-running server/agent (fleetr#219): a
/// leaf renewed on disk by `fleetr pki issue` is hot-swapped into the live
/// TLS configs; a bad replacement keeps the current leaf and is logged
/// once per distinct bad content.
fn poll_leaf(reloader: &mut creds::LeafReloader, tls: &server::Tls, who: &str) {
    match reloader.poll(SystemTime::now(), |leaf| tls.swap_leaf(leaf)) {
        creds::LeafReload::Swapped { serial } => {
            eprintln!("fleetr {who}: renewed leaf swapped in (serial {serial})");
        }
        creds::LeafReload::Rejected(why) => {
            eprintln!("fleetr {who}: keeping current leaf, renewed leaf rejected: {why}");
        }
        creds::LeafReload::Unchanged | creds::LeafReload::AlreadyRejected => {}
    }
}

fn fail(msg: impl std::fmt::Display) -> ! {
    eprintln!("fleetr: {msg}");
    std::process::exit(1);
}

#[tokio::main]
async fn main() {
    match Cli::parse().command {
        Command::Backup { data_dir, out } => {
            let report =
                backup::backup(&data_dir, &out).unwrap_or_else(|e| fail(format!("backup: {e}")));
            println!(
                "backup of {} written to {} (raft.wal {} bytes, audit.log {} bytes{}, fleetr {})",
                data_dir.display(),
                out.display(),
                report.file_bytes[0],
                report.file_bytes[1],
                backup::registry_summary(&report),
                report.fleetr_version
            );
        }
        Command::Restore {
            backup: dir,
            data_dir,
        } => {
            let report =
                backup::restore(&dir, &data_dir).unwrap_or_else(|e| fail(format!("restore: {e}")));
            println!(
                "restored {} into {} (raft.wal {} bytes, audit.log {} bytes{}, backup written by fleetr {})",
                dir.display(),
                data_dir.display(),
                report.file_bytes[0],
                report.file_bytes[1],
                backup::registry_summary(&report),
                report.fleetr_version
            );
        }
        Command::Pki {
            command:
                PkiCommand::Init {
                    dir,
                    identities,
                    validity_days,
                },
        } => {
            let validity = Duration::from_secs(validity_days.max(1) * 86_400);
            let passphrase = creds::ca_passphrase().unwrap_or_else(|e| fail(e));
            creds::init_with_passphrase(&dir, &identities, validity, passphrase.as_deref())
                .unwrap_or_else(|e| fail(e));
        }
        Command::Pki {
            command:
                PkiCommand::Issue {
                    dir,
                    identity,
                    usage,
                    validity_days,
                },
        } => {
            let validity = Duration::from_secs(validity_days.max(1) * 86_400);
            let passphrase =
                creds::ca_passphrase().unwrap_or_else(|e| fail(format!("pki issue: {e}")));
            creds::issue_with_passphrase(
                &dir,
                &identity,
                usage.into(),
                validity,
                passphrase.as_deref(),
            )
            .unwrap_or_else(|e| fail(format!("pki issue: {e}")));
        }
        Command::Server(a) => {
            let (pod_network, service_network) =
                network_configs(&a.pod_cidr, a.node_cidr_mask, &a.service_cidr);
            let identity = peer::node_identity(a.id);
            // Construct the reloader before loading the startup leaf: it
            // seeds from the file as it is now, so a renewal landing
            // during startup is either loaded below or swapped in on the
            // first poll, never silently recorded as already in use
            // while `Tls` still presents the old leaf (fleetr#219).
            let mut reloader = creds::LeafReloader::new(&a.creds, &identity);
            let ca = creds::read_ca(&a.creds).unwrap_or_else(|e| fail(format!("ca.der: {e}")));
            let leaf = creds::read_leaf(&a.creds, &identity)
                .unwrap_or_else(|e| fail(format!("{identity}.leaf: {e}")));
            let tls = server::Tls::new(&ca, &leaf).unwrap_or_else(|e| fail(e));
            let peers: BTreeMap<_, _> = a.peers.into_iter().collect();
            if peers.get(&a.id) != Some(&a.peer_addr) {
                fail("--peer must list this node's id with its --peer-addr");
            }
            let mut cfg = server::NodeConfig::new(a.id, a.data_dir, peers);
            cfg.retention_revisions = a.retention_revisions;
            cfg.pod_network = pod_network;
            cfg.service_network = service_network;
            cfg.raft_heal = a.raft_heal;
            cfg.evacuate = a.evacuate;
            // Pod and Service leaf issuance is enabled by ca.pem
            // being present in the credentials directory (fleetr#306,
            // fleetr#308); see the --creds help and crate::pod_csr /
            // crate::service_csr.
            cfg.csr_creds = Some(a.creds.clone());
            cfg.log_aggregator = a
                .log_aggregator_addr
                .map(|addr| server::LogAggregatorConfig {
                    addr,
                    caps: fleetr::log_aggregator::AggregatorCaps {
                        segment_bytes: a.log_aggregator_segment_bytes,
                        total_bytes: a.log_aggregator_total_bytes,
                        max_age_ms: a.log_aggregator_max_age_ms,
                    },
                });
            // Shares the leaf resolver with the running node, so the
            // reload poll below swaps into its live configs.
            let tls_reload = tls.clone();
            let mut running = server::start(cfg, tls, a.api_addr, a.peer_addr)
                .await
                .unwrap_or_else(|e| fail(format!("start: {e}")));
            eprintln!(
                "fleetr server {}: api {} peers {}",
                running.id, running.api_addr, running.peer_addr
            );
            // SIGINT/SIGTERM stop gracefully so the shutdown flush
            // records the last window's coalesced RBAC denials
            // (docs/rbac.md section 4, fleetr#168); a task ending on
            // its own takes the same path. Between those, poll the leaf
            // file so a renewal written by `fleetr pki issue` is
            // hot-swapped without a restart (fleetr#219); `wait` is
            // cancellation-safe, so racing it again each poll is fine.
            let mut reload = tokio::time::interval(creds::LEAF_RELOAD_INTERVAL);
            reload.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            let shutdown = shutdown_signal();
            tokio::pin!(shutdown);
            loop {
                tokio::select! {
                    _ = &mut shutdown => {
                        eprintln!("fleetr server {}: stopping", running.id);
                        break;
                    }
                    _ = running.wait() => break,
                    _ = reload.tick() => poll_leaf(&mut reloader, &tls_reload, "server"),
                }
            }
            running.shutdown().await;
        }
        Command::Agent(a) => {
            if a.pod_mtu == 0 {
                fail("--pod-mtu must not be 0");
            }
            if !a.ingress_tls_certs.is_empty() && a.ingress_tls_port == 0 {
                fail("--ingress-tls-cert given but --ingress-tls-port is 0 (disabled)");
            }
            // Validate the Ingress TLS certificates now, so a bad path
            // or a certificate for the wrong host is a startup error,
            // not a silently missing HTTPS listener. The agent loads
            // them again when it builds the controller.
            if let Err(e) = fleetr::ingress::load_tls(&a.ingress_tls_certs) {
                fail(e);
            }
            if let Some(msg) = oci_unsupported_error(a.runtime, std::env::consts::OS) {
                fail(msg);
            }
            // Reloader before the startup leaf load, as in the server
            // path: a renewal during startup must not be missed.
            let mut reloader = creds::LeafReloader::new(&a.creds, &a.node);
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
                log_dir: a.log_dir.clone(),
                log_addr: a.log_addr,
                pod_mtu: a.pod_mtu,
                ingress_port: a.ingress_port,
                ingress_tls_port: a.ingress_tls_port,
                ingress_tls_certs: a.ingress_tls_certs,
                node_address: a.node_address,
                pod_cidr: a.pod_cidr,
                service_cidr: a.service_cidr,
                nat_egress: !a.no_nat_egress,
                // Only the OCI runtime creates the bridge whose
                // gateway/cluster IPs the agent binds (fleetr#287).
                bridge_addresses: matches!(a.runtime, RuntimeKind::Oci),
                log_aggregators: a.log_aggregators,
            };
            // Poll the leaf file alongside the agent loop so a renewal
            // written by `fleetr pki issue` is hot-swapped without a
            // restart (fleetr#219). The agent handles its own stop
            // signals inside `run`; this loop only adds the poll.
            let tls_reload = tls.clone();
            let run = async move {
                match a.runtime {
                    RuntimeKind::Fake => {
                        let rt = fleetr_agent::sync::fake::FakeRuntime::default();
                        agent::run(cfg, tls, rt, None, server::now_ms).await;
                    }
                    RuntimeKind::Oci => {
                        #[cfg(target_os = "linux")]
                        {
                            let rt = oci_runtime::OciRuntime::new(&a.state_dir)
                                .unwrap_or_else(|e| fail(format!("runtime: {e}")));
                            // Exec probes run inside the container
                            // through this handle (fleetr#256).
                            let exec = rt.exec_executor();
                            agent::run(cfg, tls, rt, Some(exec), server::now_ms).await;
                        }
                        #[cfg(not(target_os = "linux"))]
                        {
                            let _ = &a.state_dir;
                            unreachable!("oci_unsupported_error rejected --runtime oci above");
                        }
                    }
                }
            };
            tokio::pin!(run);
            let mut reload = tokio::time::interval(creds::LEAF_RELOAD_INTERVAL);
            reload.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = &mut run => break,
                    _ = reload.tick() => poll_leaf(&mut reloader, &tls_reload, "agent"),
                }
            }
        }
        Command::Ctl(mut a) => {
            // Offline commands (`validate`, `render`, `config`) need no cluster: run
            // them before any credential lookup, config resolution or connection,
            // ignoring any --creds/--server that was passed. The KCL evaluator is
            // stack-hungry, so use the same large-stack worker thread as the online
            // path below.
            if fleetr_ctl::is_offline(&a.cli) {
                // `config view` / `use-context` need the resolved config path even
                // when --config was not passed (--config, else FLEETR_CONFIG, else
                // the XDG/HOME default); validate/render ignore it.
                if a.cli.config.is_none() {
                    let env = collect_env(std::env::vars_os());
                    if let Some((path, _)) = fleetr_ctl::config::config_path(None, &env) {
                        a.cli.config = Some(path.to_string_lossy().into_owned());
                    }
                }
                let cli = a.cli;
                let worker = std::thread::Builder::new()
                    .name("ctl".into())
                    .stack_size(256 << 20)
                    .spawn(move || {
                        fleetr_ctl::run_offline(&cli, &mut read_manifest, &mut |path, text| {
                            std::fs::write(path, text)
                        })
                    })
                    .unwrap_or_else(|e| fail(e));
                let out = worker
                    .join()
                    .unwrap_or_else(|_| fail("ctl worker thread panicked"));
                match out {
                    Ok(text) => print!("{text}"),
                    Err(e) => fail(e),
                }
                return;
            }
            let env = collect_env(std::env::vars_os());
            let config = load_config(a.cli.config.as_deref(), &env, |p| {
                std::fs::read_to_string(p)
            })
            .unwrap_or_else(|e| fail(e));
            let settings = ctl_settings(&a, &env, config.as_deref()).unwrap_or_else(|e| fail(e));
            if settings.server.is_empty() {
                fail(
                    "no server configured: pass --server ADDR=IDENTITY, set FLEETR_SERVER, \
                     or add a context to the config file (only validate, render and config run offline)",
                );
            }
            let creds_dir = settings.creds.clone().unwrap_or_else(|| {
                fail(
                    "no credentials directory configured: pass --creds DIR, set \
                     FLEETR_CREDS, or add creds to the config context \
                     (only validate, render and config run offline)",
                )
            });
            settings.apply_to(&mut a.cli);
            let creds_dir = PathBuf::from(creds_dir);
            let ca = creds::read_ca(&creds_dir).unwrap_or_else(|e| fail(format!("ca.der: {e}")));
            let leaf = creds::read_leaf(&creds_dir, &settings.identity)
                .unwrap_or_else(|e| fail(format!("{}.leaf: {e}", settings.identity)));
            let tls = server::Tls::new(&ca, &leaf).unwrap_or_else(|e| fail(e));
            let servers = settings
                .servers()
                .iter()
                .map(|(addr, name)| {
                    fleetr_api::http::Client::new(*addr, name, tls.client.clone())
                        .unwrap_or_else(|e| fail(format!("server {addr}: {e:?}")))
                })
                .collect();
            let handle = tokio::runtime::Handle::current();
            let cli = a.cli;
            // A streaming command (`get -w`, `audit --follow`) runs until Ctrl-C:
            // record it in a flag the worker's idle step polls, instead of letting
            // SIGINT kill the process mid-line. One-shot commands keep the default.
            let interrupted = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            if fleetr_ctl::is_streaming(&cli) {
                let flag = interrupted.clone();
                tokio::spawn(async move {
                    if tokio::signal::ctrl_c().await.is_ok() {
                        flag.store(true, std::sync::atomic::Ordering::Relaxed);
                    }
                });
            }
            // The ctl library is synchronous (and the KCL evaluator stack-hungry): run it on
            // its own thread with a large stack, off the runtime's worker threads.
            let worker = std::thread::Builder::new()
                .name("ctl".into())
                .stack_size(256 << 20)
                .spawn(move || {
                    let mut client = ctl::NetClient::new(handle, servers);
                    let mut read = read_manifest;
                    let stdout = std::io::stdout();
                    let mut out = stdout.lock();
                    let mut idle = || ctl::wait_idle(&interrupted, Duration::from_millis(500));
                    ctl::dispatch(cli, &mut client, &mut read, &mut out, &mut idle)
                })
                .unwrap_or_else(|e| fail(e));
            let out = tokio::task::spawn_blocking(move || worker.join())
                .await
                .ok()
                .and_then(Result::ok)
                .unwrap_or_else(|| fail("ctl worker thread panicked"));
            if let Err(e) = out {
                fail(e);
            }
        }
        Command::Dev(a) => {
            let (pod_network, service_network) =
                network_configs(&a.pod_cidr, a.node_cidr_mask, &a.service_cidr);
            let dir = a.dir.unwrap_or_else(|| {
                std::env::temp_dir().join(format!("fleetr-dev-{}", std::process::id()))
            });
            let cfg = dev::DevConfig {
                dir,
                port: a.port,
                seed: a.seed,
                faults: a.faults,
                crashes: a.faults,
                tick: Duration::from_millis(50),
                retention_revisions: a.retention_revisions,
                agent_node: a.with_agent.then_some(a.agent_node.clone()),
                pod_network,
                service_network,
                ingress_port: a.ingress_port,
            };
            let cluster = dev::start(cfg)
                .await
                .unwrap_or_else(|e| fail(format!("dev: {e}")));
            let servers: String = cluster
                .api_addrs()
                .iter()
                .map(|(id, addr)| format!(" --server {addr}={}", peer::node_identity(*id)))
                .collect();
            eprintln!(
                "fleetr dev: 3 servers up (seed {}, faults {}), data in {}",
                a.seed,
                if a.faults { "on" } else { "off" },
                cluster.dir.display()
            );
            eprintln!(
                "  fleetr ctl --creds {} --identity {}{servers} get pod",
                cluster.dir.display(),
                dev::ADMIN
            );
            match cluster.agent_node() {
                Some(node) => eprintln!(
                    "  agent {node} running in-process (fake runtime); apply a Deployment and its Pods reach Running"
                ),
                None => eprintln!(
                    "  fleetr agent --runtime fake --node {} --creds {} --log-dir {}/logs{servers}",
                    dev::AGENT,
                    cluster.dir.display(),
                    cluster.dir.display()
                ),
            }
            eprintln!("Ctrl-C stops the cluster; --dir keeps its data.");
            let _ = tokio::signal::ctrl_c().await;
            cluster.shutdown().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    #[test]
    fn dev_flags_parse() {
        let Ok(cli) =
            Cli::try_parse_from(["fleetr", "dev", "--seed", "9", "--faults", "--port", "0"])
        else {
            panic!("dev flags did not parse")
        };
        let Command::Dev(a) = cli.command else {
            panic!("not dev")
        };
        assert_eq!((a.seed, a.faults, a.port), (9, true, 0));
        assert_eq!(
            (a.pod_cidr.as_str(), a.node_cidr_mask),
            ("10.244.0.0/16", 24)
        );
        assert!(!a.with_agent);
        assert_eq!(a.agent_node, dev::AGENT);
    }

    #[test]
    fn dev_with_agent_flags_parse() {
        let cli = Cli::try_parse_from(["fleetr", "dev", "--with-agent"])
            .unwrap_or_else(|e| panic!("dev --with-agent did not parse: {e}"));
        let Command::Dev(a) = cli.command else {
            panic!("not dev")
        };
        assert!(a.with_agent);
        assert_eq!(a.agent_node, dev::AGENT);
        let cli = Cli::try_parse_from(["fleetr", "dev", "--with-agent", "--agent-node", "agent-b"])
            .unwrap_or_else(|e| panic!("dev --agent-node did not parse: {e}"));
        let Command::Dev(a) = cli.command else {
            panic!("not dev")
        };
        assert_eq!(a.agent_node, "agent-b");
        // A node name without the agent it names is a usage error, not a
        // silently ignored flag.
        assert!(Cli::try_parse_from(["fleetr", "dev", "--agent-node", "agent-b"]).is_err());
    }

    #[test]
    fn pod_network_flags_parse_on_server_dev_and_agent() {
        let cli = Cli::try_parse_from([
            "fleetr",
            "server",
            "--id",
            "1",
            "--data-dir",
            "n1",
            "--creds",
            "pki",
            "--peer-addr",
            "127.0.0.1:7101",
            "--peer",
            "1=127.0.0.1:7101",
            "--pod-cidr",
            "10.42.0.0/16",
            "--node-cidr-mask",
            "25",
            "--service-cidr",
            "10.97.0.0/16",
        ])
        .unwrap_or_else(|e| panic!("server pod flags did not parse: {e}"));
        let Command::Server(a) = cli.command else {
            panic!("not server")
        };
        assert_eq!(
            (
                a.pod_cidr.as_str(),
                a.node_cidr_mask,
                a.service_cidr.as_str()
            ),
            ("10.42.0.0/16", 25, "10.97.0.0/16")
        );
        // Raft self-healing is off unless opted in (fleetr#195).
        assert!(!a.raft_heal && !a.no_raft_heal);
        let cli = Cli::try_parse_from([
            "fleetr",
            "server",
            "--id",
            "1",
            "--data-dir",
            "n1",
            "--creds",
            "pki",
            "--peer-addr",
            "127.0.0.1:7101",
            "--peer",
            "1=127.0.0.1:7101",
            "--raft-heal",
            "--no-raft-heal",
        ])
        .unwrap_or_else(|e| panic!("server heal flags did not parse: {e}"));
        let Command::Server(heal_a) = cli.command else {
            panic!("not server")
        };
        assert!(
            !heal_a.raft_heal && heal_a.no_raft_heal,
            "the last heal flag wins"
        );
        // Evacuation is off unless opted in (fleetr#199), and the
        // last flag wins there too.
        assert!(!a.evacuate && !a.no_evacuate);
        let cli = Cli::try_parse_from([
            "fleetr",
            "server",
            "--id",
            "1",
            "--data-dir",
            "n1",
            "--creds",
            "pki",
            "--peer-addr",
            "127.0.0.1:7101",
            "--peer",
            "1=127.0.0.1:7101",
            "--evacuate",
            "--no-evacuate",
        ])
        .unwrap_or_else(|e| panic!("server evacuate flags did not parse: {e}"));
        let Command::Server(evac_a) = cli.command else {
            panic!("not server")
        };
        assert!(
            !evac_a.evacuate && evac_a.no_evacuate,
            "the last evacuate flag wins"
        );

        // The parsed pair is what startup validates before serving.
        assert_eq!(
            controller::PodCidrConfig::parse(&a.pod_cidr, a.node_cidr_mask)
                .unwrap()
                .node_mask,
            25
        );

        let cli = Cli::try_parse_from([
            "fleetr",
            "dev",
            "--pod-cidr",
            "10.42.0.0/16",
            "--node-cidr-mask",
            "25",
            "--service-cidr",
            "10.97.0.0/16",
        ])
        .unwrap_or_else(|e| panic!("dev pod flags did not parse: {e}"));
        let Command::Dev(a) = cli.command else {
            panic!("not dev")
        };
        assert_eq!(
            (
                a.pod_cidr.as_str(),
                a.node_cidr_mask,
                a.service_cidr.as_str()
            ),
            ("10.42.0.0/16", 25, "10.97.0.0/16")
        );

        let base = [
            "fleetr",
            "agent",
            "--runtime",
            "fake",
            "--node",
            "agent-a",
            "--creds",
            "pki",
            "--server",
            "127.0.0.1:7001=node-1",
        ];
        let cli =
            Cli::try_parse_from(base).unwrap_or_else(|e| panic!("agent flags did not parse: {e}"));
        let Command::Agent(a) = cli.command else {
            panic!("not agent")
        };
        assert_eq!(a.pod_mtu, agent::DEFAULT_POD_MTU);
        assert_eq!(a.ingress_port, agent::DEFAULT_INGRESS_PORT);
        assert_eq!(a.ingress_tls_port, agent::DEFAULT_INGRESS_TLS_PORT);
        assert!(a.ingress_tls_certs.is_empty());
        let cli = Cli::try_parse_from(base.iter().copied().chain([
            "--ingress-tls-cert",
            "shop.example.com=shop.crt,shop.key",
            "--ingress-tls-cert",
            "*.example.com=wild.crt,wild.key",
        ]))
        .unwrap_or_else(|e| panic!("agent --ingress-tls-cert did not parse: {e}"));
        let Command::Agent(a) = cli.command else {
            panic!("not agent")
        };
        assert_eq!(a.ingress_tls_certs.len(), 2);
        assert_eq!(a.ingress_tls_certs[0].host, "shop.example.com");
        assert_eq!(a.ingress_tls_certs[1].host, "*.example.com");
        // A malformed spec is a parse error, not a runtime surprise.
        assert!(Cli::try_parse_from(
            base.iter()
                .copied()
                .chain(["--ingress-tls-cert", "shop.example.com"])
        )
        .is_err());
        let cli = Cli::try_parse_from(base.iter().copied().chain(["--ingress-port", "0"]))
            .unwrap_or_else(|e| panic!("agent --ingress-port did not parse: {e}"));
        let Command::Agent(a) = cli.command else {
            panic!("not agent")
        };
        assert_eq!(a.ingress_port, 0, "0 disables Ingress");
        let cli = Cli::try_parse_from(base.iter().copied().chain(["--pod-mtu", "1450"]))
            .unwrap_or_else(|e| panic!("agent --pod-mtu did not parse: {e}"));
        let Command::Agent(a) = cli.command else {
            panic!("not agent")
        };
        assert_eq!(a.pod_mtu, 1450);
    }

    #[test]
    fn oci_runtime_is_linux_only_and_says_so() {
        // fleetr#32: --runtime oci on macOS must fail clearly at startup,
        // not fail to build and not silently fall back to the fake runtime.
        assert_eq!(oci_unsupported_error(RuntimeKind::Oci, "linux"), None);
        assert_eq!(oci_unsupported_error(RuntimeKind::Fake, "macos"), None);
        assert_eq!(oci_unsupported_error(RuntimeKind::Fake, "linux"), None);
        let msg = oci_unsupported_error(RuntimeKind::Oci, "macos")
            .expect("oci on macos must be rejected");
        assert!(msg.contains("only supported on Linux"), "{msg}");
        assert!(msg.contains("macos"), "{msg}");
        assert!(msg.contains("--runtime fake"), "{msg}");
    }

    #[test]
    fn backup_and_restore_flags_parse() {
        let cli = Cli::try_parse_from(["fleetr", "backup", "--data-dir", "n1", "--out", "bk/n1"])
            .unwrap_or_else(|e| panic!("backup flags did not parse: {e}"));
        let Command::Backup { data_dir, out } = cli.command else {
            panic!("not backup")
        };
        assert_eq!(data_dir, PathBuf::from("n1"));
        assert_eq!(out, PathBuf::from("bk/n1"));
        let cli = Cli::try_parse_from([
            "fleetr",
            "restore",
            "--backup",
            "bk/n1",
            "--data-dir",
            "n1-new",
        ])
        .unwrap_or_else(|e| panic!("restore flags did not parse: {e}"));
        let Command::Restore { backup, data_dir } = cli.command else {
            panic!("not restore")
        };
        assert_eq!(backup, PathBuf::from("bk/n1"));
        assert_eq!(data_dir, PathBuf::from("n1-new"));
        // Both directories are required: no default could pick the wrong
        // cluster state to copy or overwrite.
        assert!(Cli::try_parse_from(["fleetr", "backup", "--data-dir", "n1"]).is_err());
        assert!(Cli::try_parse_from(["fleetr", "restore", "--backup", "bk/n1"]).is_err());
    }

    #[test]
    fn cli_is_valid() {
        Cli::command().debug_assert();
    }

    #[test]
    fn agent_requires_an_explicit_runtime() {
        // Omitting --runtime must be a usage error naming the flag, never a
        // silent fall-back to the bookkeeping-only fake runtime (fleetr#25).
        let base = [
            "fleetr",
            "agent",
            "--node",
            "agent-a",
            "--creds",
            "pki",
            "--server",
            "127.0.0.1:7001=node-1",
        ];
        let Err(err) = Cli::try_parse_from(base) else {
            panic!("agent without --runtime parsed")
        };
        assert_eq!(err.kind(), clap::error::ErrorKind::MissingRequiredArgument);
        assert!(
            err.to_string().contains("--runtime"),
            "usage error does not name --runtime: {err}"
        );
        for (flag, want_fake) in [("fake", true), ("oci", false)] {
            let cli = Cli::try_parse_from(base.iter().copied().chain(["--runtime", flag]))
                .unwrap_or_else(|e| panic!("agent --runtime {flag} did not parse: {e}"));
            let Command::Agent(a) = cli.command else {
                panic!("not agent")
            };
            assert_eq!(matches!(a.runtime, RuntimeKind::Fake), want_fake);
        }
    }

    fn parse_ctl(args: &[&str]) -> CtlArgs {
        let cli = Cli::try_parse_from(std::iter::once("fleetr").chain(args.iter().copied()))
            .unwrap_or_else(|e| panic!("ctl args {args:?} did not parse: {e}"));
        let Command::Ctl(a) = cli.command else {
            panic!("not ctl")
        };
        a
    }

    fn env(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    const CFG: &str = r#"
current-context = "lab"

[contexts.lab]
server = ["127.0.0.1:7001=node-1", "127.0.0.1:7002=node-2"]
creds = "lab-creds"
identity = "lab-id"

[contexts.prod]
server = "127.0.0.1:8001=node-9"
creds = "prod-creds"
"#;

    #[cfg(unix)]
    #[test]
    fn collect_env_skips_non_unicode_entries() {
        use std::os::unix::ffi::OsStringExt;
        let os = |b: &[u8]| std::ffi::OsString::from_vec(b.to_vec());
        let e = collect_env([
            (os(b"FLEETR_CREDS"), os(b"env-creds")),
            // An unrelated non-Unicode value must not crash ctl (vars() panics).
            (os(b"BADUTF8"), os(b"\xff\xfe")),
            // A non-Unicode key is skipped too.
            (os(b"BAD\xffKEY"), os(b"value")),
            // A non-Unicode FLEETR_* value is ignored, not fatal.
            (os(b"FLEETR_SERVER"), os(b"127.0.0.1:7001=node-\xff")),
        ]);
        assert_eq!(e, env(&[("FLEETR_CREDS", "env-creds")]));
    }

    #[test]
    fn ctl_settings_from_env_only() {
        let a = parse_ctl(&["ctl", "get", "pod"]);
        let e = env(&[
            (
                "FLEETR_SERVER",
                "127.0.0.1:7001=node-1,127.0.0.1:7002=node-2",
            ),
            ("FLEETR_CREDS", "env-creds"),
            ("FLEETR_IDENTITY", "env-id"),
        ]);
        let s = ctl_settings(&a, &e, None).unwrap();
        assert_eq!(s.server, ["127.0.0.1:7001=node-1", "127.0.0.1:7002=node-2"]);
        assert_eq!(s.creds.as_deref(), Some("env-creds"));
        assert_eq!(s.identity, "env-id");
        assert_eq!(
            s.servers(),
            [
                ("127.0.0.1:7001".parse().unwrap(), "node-1".to_string()),
                ("127.0.0.1:7002".parse().unwrap(), "node-2".to_string()),
            ]
        );
    }

    #[test]
    fn ctl_settings_from_config_file_only() {
        let a = parse_ctl(&["ctl", "get", "pod"]);
        let s = ctl_settings(&a, &env(&[]), Some(CFG)).unwrap();
        assert_eq!(s.server, ["127.0.0.1:7001=node-1", "127.0.0.1:7002=node-2"]);
        assert_eq!(s.creds.as_deref(), Some("lab-creds"));
        assert_eq!(s.identity, "lab-id");
        assert_eq!(s.context.as_deref(), Some("lab"));
    }

    #[test]
    fn ctl_settings_from_named_context() {
        let a = parse_ctl(&["ctl", "--context", "prod", "get", "pod"]);
        let s = ctl_settings(&a, &env(&[]), Some(CFG)).unwrap();
        assert_eq!(s.server, ["127.0.0.1:8001=node-9"]);
        assert_eq!(s.creds.as_deref(), Some("prod-creds"));
        // prod sets no identity: the built-in default applies.
        assert_eq!(s.identity, "admin");
        assert_eq!(s.context.as_deref(), Some("prod"));
    }

    #[test]
    fn ctl_flags_override_per_field() {
        let a = parse_ctl(&[
            "ctl",
            "--server",
            "127.0.0.1:9001=node-7",
            "--creds",
            "flag-creds",
            "get",
            "pod",
        ]);
        let e = env(&[
            ("FLEETR_SERVER", "127.0.0.1:7001=node-1"),
            ("FLEETR_CREDS", "env-creds"),
            ("FLEETR_IDENTITY", "env-id"),
        ]);
        let s = ctl_settings(&a, &e, Some(CFG)).unwrap();
        // Flags win for server and creds, env for identity: precedence is per
        // field, not all-or-nothing.
        assert_eq!(s.server, ["127.0.0.1:9001=node-7"]);
        assert_eq!(s.creds.as_deref(), Some("flag-creds"));
        assert_eq!(s.identity, "env-id");
    }

    #[test]
    fn ctl_context_identity_reaches_the_audit_entry() {
        // The audit actor is the certificate identity (fleetr#73): the context's
        // identity, applied to the CLI, is what the in-process audit entry records,
        // matching what the live server stamps from the mTLS certificate.
        let mut a = parse_ctl(&["ctl", "apply", "-f", "m"]);
        let s = ctl_settings(&a, &env(&[]), Some(CFG)).unwrap();
        s.apply_to(&mut a.cli);
        let manifest = r#"{"kind":"Deployment","metadata":{"name":"web"},
          "spec":{"replicas":1,"selector":{"app":"web"},
          "template":{"labels":{"app":"web"},"spec":{"containers":[{"name":"app","image":"rootfs:/img"}]}}}}"#;
        let mut client = fleetr_ctl::InProcess::default();
        fleetr_ctl::run(a.cli, &mut client, &mut |_| Ok(manifest.to_string())).unwrap();
        let audit = parse_ctl(&["ctl", "audit"]);
        let out = fleetr_ctl::run(audit.cli, &mut client, &mut |_| {
            Err(std::io::Error::new(std::io::ErrorKind::NotFound, "no file"))
        })
        .unwrap();
        assert!(out.contains("lab-id"), "audit output: {out}");
    }

    #[test]
    fn ctl_bad_settings_are_errors() {
        let a = parse_ctl(&["ctl", "get", "pod"]);
        // Malformed config and unknown key.
        assert!(ctl_settings(&a, &env(&[]), Some("current-context = [")).is_err());
        assert!(ctl_settings(&a, &env(&[]), Some("[contexts.lab]\nbogus = 1\n")).is_err());
        // Unknown context.
        let a = parse_ctl(&["ctl", "--context", "nope", "get", "pod"]);
        let e = ctl_settings(&a, &env(&[]), Some(CFG)).unwrap_err();
        assert!(e.to_string().contains("nope"), "{e}");
        // Bad ADDR=IDENTITY from flag and from env.
        let a = parse_ctl(&["ctl", "--server", "127.0.0.1:7001", "get", "pod"]);
        assert!(ctl_settings(&a, &env(&[]), None).is_err());
        let a = parse_ctl(&["ctl", "get", "pod"]);
        let e = env(&[("FLEETR_SERVER", "not-an-addr=node-1")]);
        assert!(ctl_settings(&a, &e, None).is_err());
    }

    #[test]
    fn load_config_missing_default_is_fine_missing_explicit_is_error() {
        let not_found =
            |_: &std::path::Path| Err(std::io::Error::new(std::io::ErrorKind::NotFound, "missing"));
        let e = env(&[("HOME", "/nonexistent-home")]);
        assert_eq!(load_config(None, &e, not_found).unwrap(), None);
        let err = load_config(Some("/nonexistent/config.toml"), &e, not_found).unwrap_err();
        assert!(err.contains("/nonexistent/config.toml"), "{err}");
        let e = env(&[("FLEETR_CONFIG", "/nonexistent/env.toml")]);
        assert!(load_config(None, &e, not_found).is_err());
        // A present default file is read.
        let e = env(&[("HOME", "/home/someone")]);
        let text = load_config(None, &e, |p| {
            assert!(p.ends_with(".config/fleetr/config.toml"), "{p:?}");
            Ok("current-context = \"lab\"\n".to_string())
        })
        .unwrap();
        assert_eq!(text.as_deref(), Some("current-context = \"lab\"\n"));
    }
}
