//! Load harness (fleetr#152): API operations and Pod create/delete churn
//! against three in-process servers and one fake-runtime agent, at stated
//! rates, with latency/error reporting.
//!
//! The harness itself is `#[ignore]`d so `scripts/check.sh` stays fast and
//! deterministic; run it through `scripts/load.sh` (locally or via the
//! `load` workflow_dispatch). The gate is completion plus error rate only:
//! absolute latencies are reported, never gated, because CI machine
//! variance makes a fixed latency bound meaningless (see docs/load.md).
//! The pure reporting math (percentiles, error rate, pacing, config
//! parsing) is unit-tested below on every check run.

use fleetr::server::{self, NodeConfig, Running, Tls};
use fleetr::{agent, creds, peer};
use fleetr_agent::sync::fake::FakeRuntime;
use fleetr_api::http::{At, Client};
use fleetr_api::types::*;
use rustls::ClientConfig;
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::TcpListener;

/// Latencies and errors for one phase. Errors count as attempted ops but
/// contribute no latency sample, so a fast failure cannot flatter p95.
#[derive(Default)]
struct Stats {
    latencies: Vec<Duration>,
    errors: usize,
    first_error: Option<String>,
}

impl Stats {
    fn record<T, E: std::fmt::Debug>(
        &mut self,
        started: Instant,
        result: Result<T, E>,
    ) -> Option<T> {
        match result {
            Ok(value) => {
                self.latencies.push(started.elapsed());
                Some(value)
            }
            Err(e) => {
                self.errors += 1;
                if self.first_error.is_none() {
                    self.first_error = Some(format!("{e:?}"));
                }
                None
            }
        }
    }

    fn attempted(&self) -> usize {
        self.latencies.len() + self.errors
    }

    fn error_rate(&self) -> f64 {
        if self.attempted() == 0 {
            0.0
        } else {
            self.errors as f64 / self.attempted() as f64
        }
    }

    /// Nearest-rank percentile: the smallest sample at or above `p`% of
    /// the sorted samples. `None` when there are no successful samples.
    fn percentile(&self, p: u32) -> Option<Duration> {
        if self.latencies.is_empty() {
            return None;
        }
        let mut sorted = self.latencies.clone();
        sorted.sort();
        let rank = ((p as usize * sorted.len()).div_ceil(100)).max(1);
        Some(sorted[rank - 1])
    }

    fn mean(&self) -> Option<Duration> {
        if self.latencies.is_empty() {
            return None;
        }
        Some(self.latencies.iter().sum::<Duration>() / self.latencies.len() as u32)
    }

    fn merge(&mut self, other: Stats) {
        self.latencies.extend(other.latencies);
        self.errors += other.errors;
        if self.first_error.is_none() {
            self.first_error = other.first_error;
        }
    }

    fn row(&self, phase: &str, wall: Duration) -> String {
        let ms = |d: Option<Duration>| match d {
            Some(d) => format!("{:.1}", d.as_secs_f64() * 1000.0),
            None => "-".to_string(),
        };
        let rate = if wall.is_zero() {
            0.0
        } else {
            self.attempted() as f64 / wall.as_secs_f64()
        };
        format!(
            "| {phase} | {} | {} | {:.2}% | {rate:.1} | {} | {} | {} | {} |",
            self.attempted(),
            self.errors,
            self.error_rate() * 100.0,
            ms(self.mean()),
            ms(self.percentile(50)),
            ms(self.percentile(95)),
            ms(self.percentile(99)),
        )
    }
}

/// Offset from phase start at which op `index` (0-based) of a worker may
/// start, when the worker's share of the target rate is `rate_per_sec`.
/// Op 0 starts immediately; a zero rate means unpaced.
fn pace_offset(index: usize, rate_per_sec: f64) -> Duration {
    if rate_per_sec <= 0.0 || index == 0 {
        Duration::ZERO
    } else {
        Duration::from_secs_f64(index as f64 / rate_per_sec)
    }
}

struct Config {
    api_ops: usize,
    api_rate: f64,
    workers: usize,
    churn_cycles: usize,
    churn_workers: usize,
    max_error_rate: f64,
}

fn parse_usize(name: &str, raw: Option<String>, default: usize) -> Result<usize, String> {
    match raw {
        None => Ok(default),
        Some(v) => {
            let n: usize = v
                .trim()
                .parse()
                .map_err(|_| format!("{name}={v:?} is not a non-negative integer"))?;
            if n == 0 {
                return Err(format!("{name} must be at least 1"));
            }
            Ok(n)
        }
    }
}

fn parse_rate(name: &str, raw: Option<String>, default: f64) -> Result<f64, String> {
    match raw {
        None => Ok(default),
        Some(v) => {
            let n: f64 = v
                .trim()
                .parse()
                .map_err(|_| format!("{name}={v:?} is not a number"))?;
            if !n.is_finite() || n < 0.0 {
                return Err(format!("{name} must be a finite number >= 0"));
            }
            Ok(n)
        }
    }
}

impl Config {
    fn from_env() -> Result<Config, String> {
        let get = |name: &str| std::env::var(name).ok();
        let max_error_rate = parse_rate(
            "FLEETR_LOAD_MAX_ERROR_RATE",
            get("FLEETR_LOAD_MAX_ERROR_RATE"),
            0.01,
        )?;
        if max_error_rate > 1.0 {
            return Err("FLEETR_LOAD_MAX_ERROR_RATE must be at most 1".into());
        }
        Ok(Config {
            api_ops: parse_usize("FLEETR_LOAD_API_OPS", get("FLEETR_LOAD_API_OPS"), 300)?,
            api_rate: parse_rate("FLEETR_LOAD_API_RATE", get("FLEETR_LOAD_API_RATE"), 100.0)?,
            workers: parse_usize("FLEETR_LOAD_WORKERS", get("FLEETR_LOAD_WORKERS"), 8)?,
            churn_cycles: parse_usize(
                "FLEETR_LOAD_CHURN_CYCLES",
                get("FLEETR_LOAD_CHURN_CYCLES"),
                30,
            )?,
            churn_workers: parse_usize(
                "FLEETR_LOAD_CHURN_WORKERS",
                get("FLEETR_LOAD_CHURN_WORKERS"),
                4,
            )?,
            max_error_rate,
        })
    }
}

const IDS: [u64; 3] = [1, 2, 3];
/// Production lease TTL, as in tests/cluster.rs (fleetr#66): a tighter
/// test-only value flakes when the machine is busy compiling.
const LEASE_TTL: Duration = Duration::from_secs(3);

struct Cluster {
    dir: PathBuf,
    tls: BTreeMap<u64, Tls>,
    peers: BTreeMap<u64, SocketAddr>,
    apis: BTreeMap<u64, SocketAddr>,
    nodes: BTreeMap<u64, Running>,
    admin: Arc<ClientConfig>,
    agent_tls: Tls,
}

fn leaf_tls(dir: &std::path::Path, identity: &str) -> Tls {
    let ca = creds::read_ca(dir).unwrap();
    Tls::new(&ca, &creds::read_leaf(dir, identity).unwrap()).unwrap()
}

impl Cluster {
    async fn start() -> Cluster {
        let dir = std::env::temp_dir().join(format!("fleetr-load-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let ids: Vec<String> = IDS
            .iter()
            .map(|i| peer::node_identity(*i))
            .chain(["agent-a".into(), "admin".into()])
            .collect();
        creds::init(&dir, &ids, Duration::from_secs(3600)).unwrap();
        let mut listeners = BTreeMap::new();
        let (mut peers, mut apis) = (BTreeMap::new(), BTreeMap::new());
        for id in IDS {
            let api = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
            apis.insert(id, api.local_addr().unwrap());
            peers.insert(id, peer.local_addr().unwrap());
            listeners.insert(id, (api, peer));
        }
        let mut c = Cluster {
            tls: IDS
                .iter()
                .map(|i| (*i, leaf_tls(&dir, &peer::node_identity(*i))))
                .collect(),
            admin: leaf_tls(&dir, "admin").client,
            agent_tls: leaf_tls(&dir, "agent-a"),
            dir,
            peers,
            apis,
            nodes: BTreeMap::new(),
        };
        for (id, (api, peer)) in listeners {
            let node = server::start_on(c.config(id), c.tls[&id].clone(), api, peer)
                .await
                .unwrap();
            c.nodes.insert(id, node);
        }
        c
    }

    fn config(&self, id: u64) -> NodeConfig {
        let mut cfg = NodeConfig::new(id, self.dir.join(format!("n{id}")), self.peers.clone());
        cfg.tick = Duration::from_millis(20);
        cfg.election_ticks = 15;
        cfg.heartbeat_ticks = 2;
        cfg.lease_ttl = LEASE_TTL;
        cfg
    }

    fn client(&self, id: u64) -> Client {
        Client::new(self.apis[&id], &peer::node_identity(id), self.admin.clone()).unwrap()
    }

    async fn wait_leader(&self) -> u64 {
        let start = Instant::now();
        loop {
            if let Some(id) = self
                .nodes
                .iter()
                .find(|(_, n)| n.is_leader())
                .map(|(i, _)| *i)
            {
                return id;
            }
            assert!(
                start.elapsed() < Duration::from_secs(30),
                "no leader in 30s"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    fn start_agent(&self) -> tokio::task::JoinHandle<()> {
        let cfg = agent::AgentConfig {
            node: "agent-a".into(),
            servers: IDS
                .iter()
                .map(|i| (self.apis[i], peer::node_identity(*i)))
                .collect(),
            capacity: Resources {
                cpu_millis: 64_000,
                memory_bytes: 1 << 36,
            },
            tick: Duration::from_millis(100),
            lease_ttl: LEASE_TTL,
            log_dir: self.dir.join("agent-a-logs"),
            log_addr: "127.0.0.1:0".parse().unwrap(),
            pod_mtu: agent::DEFAULT_POD_MTU,
            ingress_port: 0,
            ingress_tls_port: 0,
            ingress_tls_certs: Vec::new(),
            node_address: None,
            pod_cidr: agent::DEFAULT_POD_CIDR.into(),
            service_cidr: agent::DEFAULT_SERVICE_CIDR.into(),
            nat_egress: true,
            // Loopback service CIDR: proxy binds succeed
            // without a bridge (fleetr#287).
            bridge_addresses: true,
            log_aggregators: Vec::new(),
        };
        tokio::spawn(agent::run(
            cfg,
            self.agent_tls.clone(),
            FakeRuntime::default(),
            None,
            server::now_ms,
        ))
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn churn_pod(name: &str) -> Pod {
    Pod {
        metadata: ObjectMeta {
            name: name.into(),
            labels: [("app".to_string(), "load".to_string())].into(),
            ..Default::default()
        },
        spec: PodSpec {
            containers: vec![Container {
                name: "main".into(),
                image: "static-test".into(),
                ..Default::default()
            }],
            node_name: None,
            ..Default::default()
        },
        status: Default::default(),
    }
}

/// Flatten the ready-wait timeout outcome. The inner `Err` (an API error
/// from `get` while waiting) must propagate just like the elapsed case:
/// swallowing it would record a successful create-to-ready sample and the
/// error would never reach the error-rate gate.
fn ready_wait_result(
    name: &str,
    outcome: Result<Result<(), String>, tokio::time::error::Elapsed>,
) -> Result<(), String> {
    match outcome {
        Ok(Ok(())) => Ok(()),
        Ok(Err(e)) => Err(e),
        Err(e) => Err(format!("{name} not Running+ready in 30s ({e})")),
    }
}

/// One churn cycle: create, wait until Running+ready, delete. Returns the
/// three phase latencies, or the first error seen (best-effort delete on
/// the ready-wait failure path so a failed cycle leaves no Pod behind).
async fn churn_cycle(
    client: &Client,
    name: &str,
) -> Result<(Duration, Duration, Duration), String> {
    let started = Instant::now();
    client
        .create(&churn_pod(name), Some("load"))
        .await
        .map_err(|e| format!("create {name}: {e:?}"))?;
    let create = started.elapsed();

    let started = Instant::now();
    let ready = async {
        loop {
            match client.get::<Pod>(name, At::Latest).await {
                Ok(pod) if pod.status.phase == PodPhase::Running && pod.status.ready => {
                    return Ok(())
                }
                Ok(_) => tokio::time::sleep(Duration::from_millis(25)).await,
                Err(e) => return Err(format!("get {name}: {e:?}")),
            }
        }
    };
    if let Err(e) = ready_wait_result(
        name,
        tokio::time::timeout(Duration::from_secs(30), ready).await,
    ) {
        let _ = client.delete::<Pod>(name, None, Some("load-cleanup")).await;
        return Err(e);
    }
    let to_ready = started.elapsed();

    let started = Instant::now();
    client
        .delete::<Pod>(name, None, Some("load"))
        .await
        .map_err(|e| format!("delete {name}: {e:?}"))?;
    Ok((create, to_ready, started.elapsed()))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "load harness; run via scripts/load.sh"]
async fn load_harness() {
    let cfg = Config::from_env().unwrap_or_else(|e| panic!("{e}"));
    let cluster = Cluster::start().await;
    let leader = cluster.wait_leader().await;
    let _agent = cluster.start_agent();
    let api = cluster.client(leader);

    // The Node must be registered and ready before churn starts, or the
    // first cycles measure agent startup instead of steady-state churn.
    let start = Instant::now();
    loop {
        if let Ok(node) = api.get::<Node>("agent-a", At::Latest).await {
            if node.status.ready {
                break;
            }
        }
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "agent-a never ready"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Phase 1: API reads (list Pods / get Node / health) spread over the
    // workers, each worker paced at its share of the target rate.
    let api_started = Instant::now();
    let mut handles = Vec::new();
    for worker in 0..cfg.workers {
        let client = cluster.client(IDS[worker % IDS.len()]);
        let ops = cfg.api_ops / cfg.workers + usize::from(worker < cfg.api_ops % cfg.workers);
        let rate = cfg.api_rate / cfg.workers as f64;
        handles.push(tokio::spawn(async move {
            let mut stats = Stats::default();
            let phase_start = Instant::now();
            for i in 0..ops {
                let offset = pace_offset(i, rate);
                if let Some(wait) = offset.checked_sub(phase_start.elapsed()) {
                    tokio::time::sleep(wait).await;
                }
                let started = Instant::now();
                match i % 3 {
                    0 => {
                        stats.record(started, client.list::<Pod>(At::Latest).await.map(|_| ()));
                    }
                    1 => {
                        stats.record(
                            started,
                            client.get::<Node>("agent-a", At::Latest).await.map(|_| ()),
                        );
                    }
                    _ => {
                        stats.record(started, client.health().await.map(|_| ()));
                    }
                }
            }
            stats
        }));
    }
    let mut api_stats = Stats::default();
    for handle in handles {
        api_stats.merge(handle.await.unwrap());
    }
    let api_wall = api_started.elapsed();

    // Phase 2: Pod create -> Running+ready -> delete churn.
    let churn_started = Instant::now();
    let mut handles = Vec::new();
    for worker in 0..cfg.churn_workers {
        let client = cluster.client(IDS[worker % IDS.len()]);
        let cycles = cfg.churn_cycles / cfg.churn_workers
            + usize::from(worker < cfg.churn_cycles % cfg.churn_workers);
        handles.push(tokio::spawn(async move {
            let (mut create, mut ready, mut delete) =
                (Stats::default(), Stats::default(), Stats::default());
            for i in 0..cycles {
                let name = format!("load-churn-{worker}-{i}");
                match churn_cycle(&client, &name).await {
                    Ok((c, r, d)) => {
                        create.latencies.push(c);
                        ready.latencies.push(r);
                        delete.latencies.push(d);
                    }
                    Err(e) => {
                        // Attribute the failure to the create row so the
                        // attempted count still equals the cycle count.
                        create.errors += 1;
                        if create.first_error.is_none() {
                            create.first_error = Some(e);
                        }
                    }
                }
            }
            (create, ready, delete)
        }));
    }
    let (mut create_stats, mut ready_stats, mut delete_stats) =
        (Stats::default(), Stats::default(), Stats::default());
    for handle in handles {
        let (c, r, d) = handle.await.unwrap();
        create_stats.merge(c);
        ready_stats.merge(r);
        delete_stats.merge(d);
    }
    let churn_wall = churn_started.elapsed();

    // No churn Pod may survive the harness.
    let (pods, _) = api.list::<Pod>(At::Latest).await.unwrap();
    let leftovers: Vec<&str> = pods
        .iter()
        .map(|p| p.metadata.name.as_str())
        .filter(|n| n.starts_with("load-churn-"))
        .collect();

    let report = format!(
        "## fleetr load harness\n\n\
         Config: api_ops={} api_rate={}/s workers={} churn_cycles={} churn_workers={} \
         max_error_rate={:.2}%\n\n\
         | phase | ops | errors | error rate | ops/s | mean ms | p50 ms | p95 ms | p99 ms |\n\
         |---|---:|---:|---:|---:|---:|---:|---:|---:|\n\
         {}\n{}\n{}\n{}\n\n\
         First errors: api={:?} churn={:?}. Leftover churn Pods: {}.\n",
        cfg.api_ops,
        cfg.api_rate,
        cfg.workers,
        cfg.churn_cycles,
        cfg.churn_workers,
        cfg.max_error_rate * 100.0,
        api_stats.row("api-read", api_wall),
        create_stats.row("pod-create", churn_wall),
        ready_stats.row("pod-create-to-ready", churn_wall),
        delete_stats.row("pod-delete", churn_wall),
        api_stats.first_error,
        create_stats.first_error,
        leftovers.len(),
    );
    println!("{report}");
    if let Ok(path) = std::env::var("FLEETR_LOAD_REPORT") {
        std::fs::write(&path, &report).unwrap_or_else(|e| panic!("write {path}: {e}"));
    }

    // Gate: completion and error rate only, never absolute latency.
    assert_eq!(api_stats.attempted(), cfg.api_ops, "api phase incomplete");
    assert_eq!(
        create_stats.attempted(),
        cfg.churn_cycles,
        "churn phase incomplete"
    );
    for (phase, stats) in [("api-read", &api_stats), ("pod-churn", &create_stats)] {
        assert!(
            stats.error_rate() <= cfg.max_error_rate,
            "{phase} error rate {:.2}% exceeds {:.2}% (first error: {:?})",
            stats.error_rate() * 100.0,
            cfg.max_error_rate * 100.0,
            stats.first_error,
        );
    }
    assert!(leftovers.is_empty(), "leftover churn Pods: {leftovers:?}");
}

#[test]
fn percentile_is_nearest_rank_and_errors_carry_no_latency() {
    let mut stats = Stats::default();
    for ms in 1..=100u64 {
        stats.latencies.push(Duration::from_millis(ms));
    }
    assert_eq!(stats.percentile(50), Some(Duration::from_millis(50)));
    assert_eq!(stats.percentile(95), Some(Duration::from_millis(95)));
    assert_eq!(stats.percentile(99), Some(Duration::from_millis(99)));
    assert_eq!(stats.percentile(100), Some(Duration::from_millis(100)));
    assert_eq!(stats.mean(), Some(Duration::from_micros(50_500)));

    // A recorded error raises the error rate without adding a latency
    // sample, so p50 must not move.
    let before = stats.percentile(50);
    let recorded: Option<()> = stats.record(Instant::now(), Err::<(), _>("boom"));
    assert!(recorded.is_none());
    assert_eq!(stats.attempted(), 101);
    assert!((stats.error_rate() - 1.0 / 101.0).abs() < 1e-12);
    assert_eq!(stats.percentile(50), before);
    assert_eq!(stats.first_error.as_deref(), Some("\"boom\""));

    let empty = Stats::default();
    assert_eq!(empty.percentile(95), None);
    assert_eq!(empty.error_rate(), 0.0);
    assert!(empty.row("x", Duration::from_secs(1)).contains("| - |"));
}

#[tokio::test]
async fn ready_wait_propagates_get_errors_not_only_timeouts() {
    // Ready: proceeds.
    assert_eq!(ready_wait_result("p", Ok(Ok(()))), Ok(()));
    // An API error during the wait must reach the caller (and thus the
    // error-rate gate), not fall through as a successful sample.
    assert_eq!(
        ready_wait_result("p", Ok(Err("get p: boom".to_string()))),
        Err("get p: boom".to_string())
    );
    // Elapsed: keeps the timeout message naming the Pod.
    let elapsed = tokio::time::timeout(Duration::ZERO, std::future::pending::<()>())
        .await
        .unwrap_err();
    let err = ready_wait_result("p", Err(elapsed)).unwrap_err();
    assert!(err.starts_with("p not Running+ready in 30s ("), "{err}");
}

#[test]
fn pacing_offsets_follow_the_stated_rate() {
    assert_eq!(pace_offset(0, 100.0), Duration::ZERO);
    assert_eq!(pace_offset(100, 100.0), Duration::from_secs(1));
    assert_eq!(pace_offset(1, 4.0), Duration::from_millis(250));
    // A zero rate is unpaced, not a division by zero.
    assert_eq!(pace_offset(1000, 0.0), Duration::ZERO);
}

#[test]
fn config_parsing_rejects_zero_and_garbage() {
    assert_eq!(parse_usize("X", None, 7).unwrap(), 7);
    assert_eq!(parse_usize("X", Some(" 42 ".into()), 7).unwrap(), 42);
    assert!(parse_usize("X", Some("0".into()), 7).is_err());
    assert!(parse_usize("X", Some("-1".into()), 7).is_err());
    assert!(parse_usize("X", Some("many".into()), 7).is_err());
    assert_eq!(parse_rate("X", Some("0".into()), 1.0).unwrap(), 0.0);
    assert!(parse_rate("X", Some("-0.5".into()), 1.0).is_err());
    assert!(parse_rate("X", Some("inf".into()), 1.0).is_err());
    assert!(parse_rate("X", Some("fast".into()), 1.0).is_err());
}
