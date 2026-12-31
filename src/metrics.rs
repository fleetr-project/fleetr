//! Agent-side metrics collection into `fleetr-metrics` (fleetr#146).
//!
//! Every [`COLLECT_INTERVAL_MS`] the agent tick samples each running
//! container's cgroup usage (through
//! [`fleetr_agent::ContainerRuntime::stats`]) and ingests it into a
//! node-local [`fleetr_metrics::Store`]:
//!
//! | series | kind | labels |
//! |---|---|---|
//! | `pod_cpu_seconds_total` | counter | pod, container, node, deployment? |
//! | `pod_memory_bytes` | gauge | pod, container, node, deployment? |
//! | `pod_restarts_total` | counter | pod, container, node, deployment? |
//! | `node_capacity_cpu_millis` | gauge | node |
//! | `node_capacity_memory_bytes` | gauge | node |
//! | `node_memory_bytes` | gauge | node |
//! | `node_pods_running` | gauge | node |
//!
//! The `deployment` label comes from the Pod's `app` label (the
//! Deployment selector convention in this codebase) and is omitted
//! when absent. `node_memory_bytes` is the sum over running
//! containers, published only when *every* running container reported
//! memory: a partial sum would understate usage, so incomplete data
//! is a gap. The same rule applies per container: a `None` stat field
//! ingests nothing for that series — missing data is a gap, never a
//! zero.
//!
//! Bounds (stated, enforced by the store config): at most
//! [`MAX_SERIES`] series, [`MAX_LABELS`] labels per series, raw points
//! for 6 h downsampled to 5-minute buckets within 7 d retention (the
//! `fleetr-metrics` defaults). Ingest rejections (cardinality cap,
//! point cap, ...) are counted in [`MetricsCollector::rejected`] and
//! logged by the caller, never silently dropped. Compaction runs on
//! each collection so retention actually frees cardinality budget
//! for churned Pods.
//!
//! Query (fleetr#147): [`MetricsCollector::top`] answers the instant +
//! short-range top query over the store — CPU millicores as the
//! counter rate over the window, memory as the latest sample
//! (instant) and the window mean (range), restarts as the latest
//! counter — aggregated per Pod across its containers. Aggregation
//! is all-or-none per field: if any container of a Pod lacks the
//! data, the field is `None` (a partial sum would understate usage,
//! the same gap rule as collection). A row whose newest sample is
//! older than [`STALE_AFTER_MS`] is marked `stale` with its age, so
//! stale data is never shown as current. The agent serves the query
//! on its log listener (see [`crate::logs`]); the server fans out to
//! every Node through [`AgentMetricsFetcher`] behind the API's
//! `GET /v1/metrics` route, and `ctl top` renders the report.
//!
//! Persistence (fleetr#265): the store is node-local, but the agent
//! snapshots it to disk (see [`MetricsCollector::persist`]) under the
//! log directory's store area and restores it on startup, so `ctl
//! top` history survives an agent restart. Restored samples keep
//! their timestamps, so staleness marking applies to them exactly as
//! to live ones: restored data is never shown as current. A missing,
//! corrupt, oversized (over [`MAX_SNAPSHOT_BYTES`]), non-regular
//! (e.g. a FIFO or device at the snapshot path), or
//! version-mismatched snapshot starts empty and logs why;
//! it never blocks agent startup. The snapshot is replaced atomically
//! (temp file in the same directory, synced, renamed over the old
//! one), so a crash mid-write leaves the previous good snapshot, not
//! a torn one, as the copy on disk.

use fleetr_agent::ContainerStats;
use fleetr_api::http::{MetricsFetcher, MetricsQuery, MetricsReport, NodeUsage, PodUsage};
use fleetr_api::types::Resources;
use fleetr_metrics::{Config, Kind, Sample, SeriesKey, Store};
use rustls::ClientConfig;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::future::Future;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;

/// Nominal collection interval: the agent tick is far faster, so
/// collection is gated to this cadence (docs in fleetr-metrics).
pub const COLLECT_INTERVAL_MS: u64 = 15_000;
/// Hard cap on distinct series in the node-local store.
pub const MAX_SERIES: usize = 10_000;
/// Hard cap on labels per series (pod/container/node/deployment = 4).
pub const MAX_LABELS: usize = 8;
/// A top row is stale when its newest sample is older than this
/// (two missed collections): marked stale, never shown as current.
pub const STALE_AFTER_MS: u64 = 2 * COLLECT_INTERVAL_MS;
/// How long a vanished container stays in the top registry (shown
/// stale) before it is forgotten; bounds registry growth under churn.
pub const REGISTRY_RETENTION_MS: u64 = 3_600_000;
/// How often the collector snapshots itself to disk, tied to
/// collection: every 20th collection, not every 15 s tick, plus once
/// on clean shutdown (fleetr#265). A crash therefore loses at most
/// this much history. Hypothesis: a full-store snapshot rewrite at
/// this cadence is cheap enough on a real Node; verify by measuring
/// snapshot bytes and write time against series count there, and
/// lengthen the interval (or switch to the append format) if the
/// rewrite shows up in agent tick latency.
pub const PERSIST_INTERVAL_MS: u64 = 300_000;
/// Snapshot file name inside the log store directory
/// ([`snapshot_path`]).
pub const SNAPSHOT_FILE: &str = "metrics.snapshot";
/// Hard cap on the snapshot file size [`MetricsCollector::restore_from`]
/// will read into memory (fleetr#267). Derived from the store caps at
/// their steady state, plus a registry allowance:
///
/// - at most [`MAX_SERIES`] series;
/// - at most 3,500 points per series at steady state (6 h of raw
///   points at [`COLLECT_INTERVAL_MS`] is 1,440, plus 7 d of 5-minute
///   downsampled buckets is 2,016), at 25 bytes per point in the
///   `fleetr-metrics` snapshot encoding (timestamp, value, weight,
///   folded flag);
/// - 1 KiB per series for its key (name plus at most [`MAX_LABELS`]
///   labels; the collector writes 4);
/// - 512 bytes of registry JSON per container, with containers
///   capped at [`MAX_SERIES`] on restore;
/// - plus the collector snapshot header.
///
/// A file larger than this cannot be a snapshot this collector wrote
/// within those allowances, so it is treated as corrupt or replaced:
/// restore logs and starts empty instead of reading unbounded bytes
/// at agent startup. The allowances are generous but not proofs -- a
/// snapshot with very long Pod/container names could exceed them --
/// and the cost of rejecting one is only the restored history, never
/// a blocked startup.
pub const MAX_SNAPSHOT_BYTES: usize =
    SNAPSHOT_HEADER_BYTES + MAX_SERIES * (3_500 * 25 + 1_024) + MAX_SERIES * 512;

/// Where the metrics snapshot lives for an agent with this log
/// directory: inside `<log_dir>/.fleetr-store/`, the area reclaim
/// already exempts from Pod-directory cleanup, beside the log store
/// segments (fleetr#265).
pub fn snapshot_path(log_dir: &Path) -> PathBuf {
    log_dir
        .join(crate::log_store::STORE_DIR)
        .join(SNAPSHOT_FILE)
}

/// Collector snapshot framing: magic, version, the store snapshot
/// length, the `fleetr-metrics` snapshot bytes, then the top-query
/// registry as JSON. The registry rides along because the store has
/// no series enumeration: without it a restored collector could not
/// answer `top` for containers it has not seen since the restart.
const SNAPSHOT_MAGIC: &[u8; 4] = b"FLTC";
const SNAPSHOT_VERSION: u8 = 1;
const SNAPSHOT_HEADER_BYTES: usize = 4 + 1 + 8;

/// The persisted top-query registry (see [`SNAPSHOT_MAGIC`]).
#[derive(Debug, Default, Serialize, Deserialize)]
struct PersistedRegistry {
    containers: Vec<PersistedContainer>,
    node: Option<PersistedNode>,
    rejected_total: u64,
}

#[derive(Debug, Serialize, Deserialize)]
struct PersistedContainer {
    pod: String,
    container: String,
    deployment: Option<String>,
    last_seen_ms: u64,
    memory_bytes: Option<u64>,
    restarts: u32,
}

#[derive(Debug, Serialize, Deserialize)]
struct PersistedNode {
    capacity_cpu_millis: u64,
    capacity_memory_bytes: u64,
    memory_bytes: Option<u64>,
    pods_running: usize,
    last_seen_ms: u64,
}

/// The store configuration both construction and restore use, so a
/// snapshot is always decoded under the caps it was written with.
fn store_config() -> Config {
    Config {
        max_series: MAX_SERIES,
        max_labels: MAX_LABELS,
        ..Config::default()
    }
}

/// One running container's sample input for a collection pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContainerSample {
    pub pod: String,
    pub container: String,
    /// Deployment name from the Pod's `app` label, when present.
    pub deployment: Option<String>,
    pub stats: ContainerStats,
    /// Restarts observed by the agent for this container.
    pub restarts: u32,
}

/// What one collection pass did, for the caller's log.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct CollectReport {
    /// Samples ingested into the store.
    pub ingested: usize,
    /// Samples the store rejected (caps); counted, never silent.
    pub rejected: usize,
    /// The snapshot persist due this pass failed (a local disk
    /// failure); the caller notes it into the Node conditions
    /// sampler (fleetr#273). The error itself is logged here.
    pub persist_failed: bool,
}

/// What the collector last saw of one container, for top queries:
/// the store answers by exact series key only (no enumeration), so
/// the collector remembers which containers exist and their latest
/// instant values.
#[derive(Debug, Clone)]
struct ContainerSeen {
    deployment: Option<String>,
    last_seen_ms: u64,
    memory_bytes: Option<u64>,
    restarts: u32,
}

/// What the collector last saw of its Node, for top queries.
#[derive(Debug, Clone, Copy)]
struct NodeSeen {
    capacity: Resources,
    memory_bytes: Option<u64>,
    pods_running: usize,
    last_seen_ms: u64,
}

/// Open the snapshot for reading without ever blocking: on Unix
/// `O_NONBLOCK` makes opening a FIFO with no writer return at once
/// instead of waiting for a writer, so the caller can reject
/// non-regular files by metadata before reading. The flag has no
/// effect on regular files.
fn open_snapshot(path: &Path) -> std::io::Result<std::fs::File> {
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NONBLOCK);
    }
    options.open(path)
}

/// The agent's metrics state: the node-local TSDB plus collection
/// cadence and the cumulative rejection count.
#[derive(Debug)]
pub struct MetricsCollector {
    store: Store,
    last_collect_ms: Option<u64>,
    rejected_total: u64,
    containers: BTreeMap<(String, String), ContainerSeen>,
    node_seen: Option<NodeSeen>,
    /// Snapshot file to persist to (fleetr#265); `None` keeps the
    /// collector purely in-memory (tests, embedded use).
    persist_path: Option<PathBuf>,
    last_persist_ms: Option<u64>,
}

impl Default for MetricsCollector {
    fn default() -> Self {
        Self::new()
    }
}

impl MetricsCollector {
    pub fn new() -> Self {
        MetricsCollector {
            store: Store::new(store_config()),
            last_collect_ms: None,
            rejected_total: 0,
            containers: BTreeMap::new(),
            node_seen: None,
            persist_path: None,
            last_persist_ms: None,
        }
    }

    /// A collector restored from the snapshot at `path`, persisting
    /// back to the same file (fleetr#265). A missing, unreadable,
    /// corrupt, or version-mismatched snapshot starts empty and logs
    /// why; this never fails, so it cannot block agent startup.
    pub fn restore_from(path: PathBuf) -> Self {
        Self::restore_from_capped(path, MAX_SNAPSHOT_BYTES)
    }

    /// [`Self::restore_from`] with an explicit read cap, so tests can
    /// exercise the bound without writing a [`MAX_SNAPSHOT_BYTES`]
    /// fixture. The file is opened non-blocking and rejected unless
    /// it is a regular file, so a snapshot path replaced by a FIFO
    /// or device cannot block startup in `open` or be read at all.
    /// The metadata length is checked before reading and the read
    /// itself is capped at `cap + 1` bytes, so neither a huge
    /// regular file nor one that grows while being read is read
    /// unboundedly.
    fn restore_from_capped(path: PathBuf, cap: usize) -> Self {
        enum SnapshotRead {
            Bytes(Vec<u8>),
            Missing,
            Oversized(u64),
            NotRegularFile,
            Unreadable(std::io::Error),
        }
        let read = match open_snapshot(&path) {
            Ok(file) => match file.metadata() {
                Ok(meta) if !meta.is_file() => SnapshotRead::NotRegularFile,
                Ok(meta) if meta.len() > cap as u64 => SnapshotRead::Oversized(meta.len()),
                Ok(_) => {
                    let mut bytes = Vec::new();
                    match file.take(cap as u64 + 1).read_to_end(&mut bytes) {
                        Ok(_) if bytes.len() > cap => SnapshotRead::Oversized(bytes.len() as u64),
                        Ok(_) => SnapshotRead::Bytes(bytes),
                        Err(e) => SnapshotRead::Unreadable(e),
                    }
                }
                Err(e) => SnapshotRead::Unreadable(e),
            },
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => SnapshotRead::Missing,
            Err(e) => SnapshotRead::Unreadable(e),
        };
        let mut collector = match read {
            SnapshotRead::Bytes(bytes) => match Self::from_snapshot_bytes(&bytes) {
                Ok(collector) => {
                    eprintln!(
                        "fleetr agent: restored metrics snapshot {} ({} bytes)",
                        path.display(),
                        bytes.len()
                    );
                    collector
                }
                Err(e) => {
                    eprintln!(
                        "fleetr agent: metrics snapshot {} unusable ({e}); starting empty",
                        path.display()
                    );
                    Self::new()
                }
            },
            SnapshotRead::Missing => {
                eprintln!(
                    "fleetr agent: no metrics snapshot at {}; starting empty",
                    path.display()
                );
                Self::new()
            }
            SnapshotRead::Oversized(len) => {
                eprintln!(
                    "fleetr agent: metrics snapshot {} is {len} bytes, over the {cap} byte cap; starting empty",
                    path.display()
                );
                Self::new()
            }
            SnapshotRead::NotRegularFile => {
                eprintln!(
                    "fleetr agent: metrics snapshot {} is not a regular file; starting empty",
                    path.display()
                );
                Self::new()
            }
            SnapshotRead::Unreadable(e) => {
                eprintln!(
                    "fleetr agent: cannot read metrics snapshot {} ({e}); starting empty",
                    path.display()
                );
                Self::new()
            }
        };
        collector.persist_path = Some(path);
        collector
    }

    /// Encode the whole collector -- store plus top-query registry --
    /// as versioned bytes (see [`SNAPSHOT_MAGIC`]). Size is bounded
    /// by the store caps: at most [`MAX_SERIES`] series of at most
    /// the `fleetr-metrics` per-series point cap, plus one registry
    /// entry per container seen within [`REGISTRY_RETENTION_MS`].
    /// Hypothesis: at the steady state those caps imply (raw points
    /// 6 h at 15 s plus 7 d of 5-minute buckets, under 3,500 points
    /// per series) the snapshot stays small enough to rewrite whole
    /// every [`PERSIST_INTERVAL_MS`]; verify snapshot bytes against
    /// series count on a real Node.
    pub fn snapshot_bytes(&self) -> Vec<u8> {
        let store = self.store.snapshot();
        let registry = PersistedRegistry {
            containers: self
                .containers
                .iter()
                .map(|((pod, container), seen)| PersistedContainer {
                    pod: pod.clone(),
                    container: container.clone(),
                    deployment: seen.deployment.clone(),
                    last_seen_ms: seen.last_seen_ms,
                    memory_bytes: seen.memory_bytes,
                    restarts: seen.restarts,
                })
                .collect(),
            node: self.node_seen.map(|seen| PersistedNode {
                capacity_cpu_millis: seen.capacity.cpu_millis,
                capacity_memory_bytes: seen.capacity.memory_bytes,
                memory_bytes: seen.memory_bytes,
                pods_running: seen.pods_running,
                last_seen_ms: seen.last_seen_ms,
            }),
            rejected_total: self.rejected_total,
        };
        // The registry is plain data built above; serialization
        // cannot fail on it.
        let registry = serde_json::to_vec(&registry).expect("registry serializes");
        let mut out = Vec::with_capacity(SNAPSHOT_HEADER_BYTES + store.len() + registry.len());
        out.extend_from_slice(SNAPSHOT_MAGIC);
        out.push(SNAPSHOT_VERSION);
        out.extend_from_slice(&(store.len() as u64).to_le_bytes());
        out.extend_from_slice(&store);
        out.extend_from_slice(&registry);
        out
    }

    /// Decode [`Self::snapshot_bytes`]. Bounds-checked: a truncated
    /// or corrupt input errors instead of panicking, and the store
    /// half is decoded by `fleetr-metrics` under the same caps.
    pub fn from_snapshot_bytes(bytes: &[u8]) -> Result<Self, String> {
        if bytes.len() < SNAPSHOT_HEADER_BYTES {
            return Err(format!(
                "snapshot is truncated ({} bytes, header alone is {SNAPSHOT_HEADER_BYTES})",
                bytes.len()
            ));
        }
        if &bytes[..4] != SNAPSHOT_MAGIC {
            return Err("not a fleetr collector snapshot (bad magic)".to_string());
        }
        if bytes[4] != SNAPSHOT_VERSION {
            return Err(format!("unsupported snapshot version {}", bytes[4]));
        }
        let store_len = u64::from_le_bytes(bytes[5..13].try_into().unwrap());
        let store_len = usize::try_from(store_len)
            .ok()
            .filter(|&len| len <= bytes.len() - SNAPSHOT_HEADER_BYTES)
            .ok_or_else(|| "snapshot store length exceeds the input".to_string())?;
        let store_bytes = &bytes[SNAPSHOT_HEADER_BYTES..SNAPSHOT_HEADER_BYTES + store_len];
        let registry_bytes = &bytes[SNAPSHOT_HEADER_BYTES + store_len..];
        let store = Store::restore(store_config(), store_bytes)
            .map_err(|e| format!("store snapshot rejected: {e}"))?;
        let registry: PersistedRegistry = serde_json::from_slice(registry_bytes)
            .map_err(|e| format!("snapshot registry rejected: {e}"))?;
        if registry.containers.len() > MAX_SERIES {
            return Err(format!(
                "snapshot registry has {} containers, over the {MAX_SERIES} cap",
                registry.containers.len()
            ));
        }
        let mut containers = BTreeMap::new();
        for entry in registry.containers {
            if entry.pod.is_empty() || entry.container.is_empty() {
                return Err("snapshot registry has an empty pod/container name".to_string());
            }
            let seen = ContainerSeen {
                deployment: entry.deployment,
                last_seen_ms: entry.last_seen_ms,
                memory_bytes: entry.memory_bytes,
                restarts: entry.restarts,
            };
            if containers
                .insert((entry.pod, entry.container), seen)
                .is_some()
            {
                return Err("snapshot registry has a duplicate container".to_string());
            }
        }
        Ok(MetricsCollector {
            store,
            // First collection after a restart is immediate: fresh
            // samples replace the restored staleness as soon as the
            // agent ticks, instead of waiting out an interval.
            last_collect_ms: None,
            rejected_total: registry.rejected_total,
            containers,
            node_seen: registry.node.map(|node| NodeSeen {
                capacity: Resources {
                    cpu_millis: node.capacity_cpu_millis,
                    memory_bytes: node.capacity_memory_bytes,
                },
                memory_bytes: node.memory_bytes,
                pods_running: node.pods_running,
                last_seen_ms: node.last_seen_ms,
            }),
            persist_path: None,
            last_persist_ms: None,
        })
    }

    /// Write the snapshot to the persist path atomically (temp file
    /// in the same directory, synced, renamed over the old copy), so
    /// a crash mid-write never leaves a torn snapshot as the only
    /// copy. A no-op when no path is set. Called on the
    /// [`PERSIST_INTERVAL_MS`] cadence from collection and once on
    /// clean shutdown.
    pub fn persist(&self) -> Result<(), String> {
        let Some(path) = &self.persist_path else {
            return Ok(());
        };
        write_atomic(path, &self.snapshot_bytes())
    }

    /// The underlying store, for queries (fleetr#147) and tests.
    pub fn store(&self) -> &Store {
        &self.store
    }

    /// Cumulative ingest rejections since the agent started.
    pub fn rejected_total(&self) -> u64 {
        self.rejected_total
    }

    /// Collect if the interval has elapsed (first call always
    /// collects). Returns `None` when gated by the cadence.
    pub fn collect_if_due(
        &mut self,
        now_ms: u64,
        node: &str,
        capacity: Resources,
        samples: &[ContainerSample],
    ) -> Option<CollectReport> {
        if let Some(last) = self.last_collect_ms {
            if now_ms.saturating_sub(last) < COLLECT_INTERVAL_MS {
                return None;
            }
        }
        self.last_collect_ms = Some(now_ms);
        let mut report = self.collect(now_ms, node, capacity, samples);
        // Snapshot on the bounded cadence (fleetr#265): the first
        // collection after startup persists at once, then at most
        // once per PERSIST_INTERVAL_MS. The attempt time is recorded
        // either way, so a failing disk is retried on the cadence,
        // not every collection, and each failure is logged.
        let persist_due = self.persist_path.is_some()
            && self
                .last_persist_ms
                .is_none_or(|last| now_ms.saturating_sub(last) >= PERSIST_INTERVAL_MS);
        if persist_due {
            self.last_persist_ms = Some(now_ms);
            if let Err(e) = self.persist() {
                eprintln!("fleetr agent: metrics snapshot persist failed: {e}");
                report.persist_failed = true;
            }
        }
        Some(report)
    }

    /// Ingest one pass unconditionally (cadence lives in
    /// [`Self::collect_if_due`]).
    pub fn collect(
        &mut self,
        now_ms: u64,
        node: &str,
        capacity: Resources,
        samples: &[ContainerSample],
    ) -> CollectReport {
        let mut report = CollectReport::default();
        let ts = now_ms as i64;
        let node_labels = || vec![("node".to_string(), node.to_string())];
        self.ingest(
            &mut report,
            "node_capacity_cpu_millis",
            node_labels(),
            Kind::Gauge,
            ts,
            capacity.cpu_millis as f64,
        );
        self.ingest(
            &mut report,
            "node_capacity_memory_bytes",
            node_labels(),
            Kind::Gauge,
            ts,
            capacity.memory_bytes as f64,
        );
        let pods_running: std::collections::BTreeSet<&str> =
            samples.iter().map(|s| s.pod.as_str()).collect();
        self.ingest(
            &mut report,
            "node_pods_running",
            node_labels(),
            Kind::Gauge,
            ts,
            pods_running.len() as f64,
        );
        // Node memory usage only when complete (see module docs).
        if !samples.is_empty() && samples.iter().all(|s| s.stats.memory_bytes.is_some()) {
            let total: u64 = samples.iter().filter_map(|s| s.stats.memory_bytes).sum();
            self.ingest(
                &mut report,
                "node_memory_bytes",
                node_labels(),
                Kind::Gauge,
                ts,
                total as f64,
            );
        }
        for sample in samples {
            let mut labels = vec![
                ("pod".to_string(), sample.pod.clone()),
                ("container".to_string(), sample.container.clone()),
                ("node".to_string(), node.to_string()),
            ];
            if let Some(deployment) = &sample.deployment {
                labels.push(("deployment".to_string(), deployment.clone()));
            }
            if let Some(usec) = sample.stats.cpu_usage_usec {
                self.ingest(
                    &mut report,
                    "pod_cpu_seconds_total",
                    labels.clone(),
                    Kind::Counter,
                    ts,
                    usec as f64 / 1_000_000.0,
                );
            }
            if let Some(bytes) = sample.stats.memory_bytes {
                self.ingest(
                    &mut report,
                    "pod_memory_bytes",
                    labels.clone(),
                    Kind::Gauge,
                    ts,
                    bytes as f64,
                );
            }
            self.ingest(
                &mut report,
                "pod_restarts_total",
                labels,
                Kind::Counter,
                ts,
                sample.restarts as f64,
            );
        }
        // Registry for top queries (see ContainerSeen): latest instant
        // values plus last-seen, pruned past the retention bound.
        for sample in samples {
            self.containers.insert(
                (sample.pod.clone(), sample.container.clone()),
                ContainerSeen {
                    deployment: sample.deployment.clone(),
                    last_seen_ms: now_ms,
                    memory_bytes: sample.stats.memory_bytes,
                    restarts: sample.restarts,
                },
            );
        }
        self.containers
            .retain(|_, seen| now_ms.saturating_sub(seen.last_seen_ms) <= REGISTRY_RETENTION_MS);
        self.node_seen = Some(NodeSeen {
            capacity,
            memory_bytes: if !samples.is_empty()
                && samples.iter().all(|s| s.stats.memory_bytes.is_some())
            {
                Some(samples.iter().filter_map(|s| s.stats.memory_bytes).sum())
            } else {
                None
            },
            pods_running: pods_running.len(),
            last_seen_ms: now_ms,
        });
        self.store.compact(ts);
        report
    }

    /// The top report for this Node at `now_ms` over the trailing
    /// `window_ms` (fleetr#147; see the module docs for the
    /// aggregation and staleness rules).
    pub fn top(&self, node: &str, now_ms: u64, window_ms: u64) -> MetricsReport {
        let start = now_ms.saturating_sub(window_ms) as i64;
        let end = now_ms as i64;
        let mut by_pod: BTreeMap<&str, Vec<(&str, &ContainerSeen)>> = BTreeMap::new();
        for ((pod, container), seen) in &self.containers {
            by_pod
                .entry(pod.as_str())
                .or_default()
                .push((container.as_str(), seen));
        }
        let mut pods = Vec::new();
        for (pod, containers) in by_pod {
            let key = |name: &str, container: &str, seen: &ContainerSeen| {
                let mut labels = vec![
                    ("pod".to_string(), pod.to_string()),
                    ("container".to_string(), container.to_string()),
                    ("node".to_string(), node.to_string()),
                ];
                if let Some(deployment) = &seen.deployment {
                    labels.push(("deployment".to_string(), deployment.clone()));
                }
                SeriesKey::new(name, labels).ok()
            };
            // All-or-none per field (module docs): one container
            // without data makes the Pod field a gap, not a partial sum.
            let cpu_millis = containers
                .iter()
                .map(|(container, seen)| {
                    key("pod_cpu_seconds_total", container, seen)
                        .and_then(|k| self.store.rate(&k, start, end))
                        .map(|cores| cores * 1_000.0)
                })
                .collect::<Option<Vec<_>>>()
                .map(|v| v.iter().sum());
            let memory_mean_bytes = containers
                .iter()
                .map(|(container, seen)| {
                    key("pod_memory_bytes", container, seen)
                        .and_then(|k| self.store.gauge_mean(&k, start, end))
                })
                .collect::<Option<Vec<_>>>()
                .map(|v| v.iter().sum());
            let memory_bytes = containers
                .iter()
                .map(|(_, seen)| seen.memory_bytes)
                .collect::<Option<Vec<_>>>()
                .map(|v| v.iter().sum::<u64>() as f64);
            let restarts = containers
                .iter()
                .map(|(_, seen)| seen.restarts)
                .sum::<u32>() as f64;
            // Age of the oldest container data in the row: the row is
            // only as current as its stalest container.
            let oldest = containers
                .iter()
                .map(|(_, seen)| seen.last_seen_ms)
                .min()
                .unwrap_or(now_ms);
            let age = now_ms.saturating_sub(oldest);
            pods.push(PodUsage {
                pod: pod.to_string(),
                node: node.to_string(),
                cpu_millis,
                memory_bytes,
                memory_mean_bytes,
                restarts: Some(restarts),
                sample_age_ms: Some(age),
                stale: age > STALE_AFTER_MS,
            });
        }
        let node_row = match self.node_seen {
            Some(seen) => {
                let age = now_ms.saturating_sub(seen.last_seen_ms);
                NodeUsage {
                    node: node.to_string(),
                    cpu_capacity_millis: Some(seen.capacity.cpu_millis as f64),
                    memory_capacity_bytes: Some(seen.capacity.memory_bytes as f64),
                    memory_bytes: seen.memory_bytes.map(|b| b as f64),
                    pods_running: Some(seen.pods_running as f64),
                    sample_age_ms: Some(age),
                    stale: age > STALE_AFTER_MS,
                }
            }
            // Never collected: every field a gap, marked stale.
            None => NodeUsage {
                node: node.to_string(),
                cpu_capacity_millis: None,
                memory_capacity_bytes: None,
                memory_bytes: None,
                pods_running: None,
                sample_age_ms: None,
                stale: true,
            },
        };
        MetricsReport {
            generated_at_ms: now_ms,
            window_ms,
            pods,
            nodes: vec![node_row],
            unavailable: Vec::new(),
        }
    }

    fn ingest(
        &mut self,
        report: &mut CollectReport,
        name: &str,
        labels: Vec<(String, String)>,
        kind: Kind,
        timestamp_ms: i64,
        value: f64,
    ) {
        let key = match SeriesKey::new(name, labels) {
            Ok(key) => key,
            Err(e) => {
                report.rejected += 1;
                self.rejected_total += 1;
                eprintln!("fleetr agent: metrics sample {name} rejected: {e}");
                return;
            }
        };
        match self.store.ingest(Sample {
            key,
            kind,
            timestamp_ms,
            value,
        }) {
            Ok(()) => report.ingested += 1,
            Err(e) => {
                report.rejected += 1;
                self.rejected_total += 1;
                eprintln!("fleetr agent: metrics sample {name} rejected: {e}");
            }
        }
    }
}

/// The temp file a snapshot write stages through, beside the
/// snapshot itself so the rename stays on one filesystem.
fn snapshot_tmp_path(path: &Path) -> PathBuf {
    path.with_extension("snapshot.tmp")
}

/// Write `bytes` to `path` via a synced temp file and rename, the
/// on-disk convention the log store state files already use
/// (`save_json` in [`crate::log_store`]), plus a directory sync so
/// the rename itself survives a crash where the platform allows it.
fn write_atomic(path: &Path, bytes: &[u8]) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|e| format!("creating {} failed: {e}", parent.display()))?;
    }
    let tmp = snapshot_tmp_path(path);
    let staged = (|| -> Result<(), String> {
        let mut file = std::fs::File::create(&tmp)
            .map_err(|e| format!("writing {} failed: {e}", tmp.display()))?;
        file.write_all(bytes)
            .map_err(|e| format!("writing {} failed: {e}", tmp.display()))?;
        file.sync_all()
            .map_err(|e| format!("syncing {} failed: {e}", tmp.display()))?;
        std::fs::rename(&tmp, path).map_err(|e| {
            format!(
                "renaming {} to {} failed: {e}",
                tmp.display(),
                path.display()
            )
        })
    })();
    if staged.is_err() {
        let _ = std::fs::remove_file(&tmp);
        return staged;
    }
    #[cfg(unix)]
    if let Some(parent) = path.parent() {
        if let Ok(dir) = std::fs::File::open(parent) {
            let _ = dir.sync_all();
        }
    }
    Ok(())
}

/// The server side of the top query: fan out to every Node's agent
/// (the log listener, [`crate::logs`]) and merge the per-Node
/// reports. A Node with no registered address or an unreachable
/// agent lands in `unavailable` by name — named, never silently
/// dropped, and never reported as zero usage.
pub struct AgentMetricsFetcher {
    tls: Arc<ClientConfig>,
}

impl AgentMetricsFetcher {
    pub fn new(tls: Arc<ClientConfig>) -> AgentMetricsFetcher {
        AgentMetricsFetcher { tls }
    }
}

impl MetricsFetcher for AgentMetricsFetcher {
    fn fetch<'a>(
        &'a self,
        nodes: &'a [(String, Option<String>)],
        query: &'a MetricsQuery,
    ) -> Pin<Box<dyn Future<Output = Result<MetricsReport, String>> + Send + 'a>> {
        Box::pin(async move {
            let mut set = tokio::task::JoinSet::new();
            let mut unavailable = Vec::new();
            for (node, address) in nodes {
                match address {
                    Some(address) => {
                        let (tls, node, address, query) =
                            (self.tls.clone(), node.clone(), address.clone(), *query);
                        set.spawn(async move {
                            let result =
                                crate::logs::fetch_metrics(&tls, &node, &address, &query).await;
                            (node, result)
                        });
                    }
                    None => unavailable.push(node.clone()),
                }
            }
            let mut reports = Vec::new();
            while let Some(joined) = set.join_next().await {
                match joined {
                    Ok((_, Ok(report))) => reports.push(report),
                    Ok((node, Err(e))) => {
                        eprintln!("fleetr server: metrics fetch from Node {node} failed: {e}");
                        unavailable.push(node);
                    }
                    Err(e) => {
                        eprintln!("fleetr server: metrics fetch task failed: {e}");
                    }
                }
            }
            Ok(merge_reports(
                crate::server::now_ms(),
                query.window_ms,
                reports,
                unavailable,
            ))
        })
    }
}

/// Merge per-Node reports into one, sorted for stable output.
fn merge_reports(
    generated_at_ms: u64,
    window_ms: u64,
    reports: Vec<MetricsReport>,
    mut unavailable: Vec<String>,
) -> MetricsReport {
    let mut pods = Vec::new();
    let mut nodes = Vec::new();
    for report in reports {
        pods.extend(report.pods);
        nodes.extend(report.nodes);
        unavailable.extend(report.unavailable);
    }
    pods.sort_by(|a, b| (&a.node, &a.pod).cmp(&(&b.node, &b.pod)));
    nodes.sort_by(|a, b| a.node.cmp(&b.node));
    unavailable.sort();
    unavailable.dedup();
    MetricsReport {
        generated_at_ms,
        window_ms,
        pods,
        nodes,
        unavailable,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(pod: &str, cpu_usec: Option<u64>, mem: Option<u64>) -> ContainerSample {
        ContainerSample {
            pod: pod.into(),
            container: "app".into(),
            deployment: Some("web".into()),
            stats: ContainerStats {
                cpu_usage_usec: cpu_usec,
                memory_bytes: mem,
            },
            restarts: 2,
        }
    }

    fn key(name: &str, labels: &[(&str, &str)]) -> SeriesKey {
        SeriesKey::new(
            name,
            labels
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        )
        .unwrap()
    }

    fn pod_key(name: &str, pod: &str) -> SeriesKey {
        key(
            name,
            &[
                ("pod", pod),
                ("container", "app"),
                ("node", "node1"),
                ("deployment", "web"),
            ],
        )
    }

    #[test]
    fn running_pod_produces_queryable_cpu_and_memory_series() {
        let mut c = MetricsCollector::new();
        let capacity = Resources {
            cpu_millis: 4_000,
            memory_bytes: 8_000_000,
        };
        let r = c.collect(
            1_000,
            "node1",
            capacity,
            &[sample("web-0", Some(1_500_000), Some(2_048))],
        );
        assert_eq!(r.rejected, 0);
        c.collect(
            16_000,
            "node1",
            capacity,
            &[sample("web-0", Some(3_000_000), Some(4_096))],
        );
        let store = c.store();
        // CPU counter: 1.5s over 15s = 0.1 cores.
        let rate = store
            .rate(&pod_key("pod_cpu_seconds_total", "web-0"), 0, 20_000)
            .expect("cpu series queryable");
        assert!((rate - 0.1).abs() < 1e-9, "rate {rate}");
        assert_eq!(
            store.gauge_mean(&pod_key("pod_memory_bytes", "web-0"), 0, 20_000),
            Some(3_072.0)
        );
        assert_eq!(
            store.increase(&pod_key("pod_restarts_total", "web-0"), 0, 20_000),
            Some(0.0)
        );
        // Node capacity + usage.
        let node = |n: &str| key(n, &[("node", "node1")]);
        assert_eq!(
            store.gauge_mean(&node("node_capacity_cpu_millis"), 0, 20_000),
            Some(4_000.0)
        );
        assert_eq!(
            store.gauge_mean(&node("node_memory_bytes"), 0, 20_000),
            Some(3_072.0)
        );
        assert_eq!(
            store.gauge_mean(&node("node_pods_running"), 0, 20_000),
            Some(1.0)
        );
    }

    #[test]
    fn missing_stats_are_gaps_not_zeros_and_partial_node_sum_is_withheld() {
        let mut c = MetricsCollector::new();
        let capacity = Resources::default();
        c.collect(
            1_000,
            "node1",
            capacity,
            &[
                sample("web-0", None, Some(1_000)),
                sample("web-1", Some(500_000), None),
            ],
        );
        let store = c.store();
        // No CPU point for web-0, no memory point for web-1: a zero
        // would show up as a gauge mean / rate here.
        assert_eq!(
            store.rate(&pod_key("pod_cpu_seconds_total", "web-0"), 0, 2_000),
            None
        );
        assert_eq!(
            store.gauge_mean(&pod_key("pod_memory_bytes", "web-1"), 0, 2_000),
            None
        );
        // Partial memory data: node sum withheld entirely.
        assert_eq!(
            store.gauge_mean(&key("node_memory_bytes", &[("node", "node1")]), 0, 2_000),
            None
        );
        assert_eq!(
            store.gauge_mean(&key("node_pods_running", &[("node", "node1")]), 0, 2_000),
            Some(2.0)
        );
    }

    #[test]
    fn collect_if_due_gates_to_the_interval() {
        let mut c = MetricsCollector::new();
        let capacity = Resources::default();
        let samples = [sample("web-0", Some(1), Some(1))];
        assert!(c.collect_if_due(0, "node1", capacity, &samples).is_some());
        assert!(c
            .collect_if_due(COLLECT_INTERVAL_MS - 1, "node1", capacity, &samples)
            .is_none());
        assert!(c
            .collect_if_due(COLLECT_INTERVAL_MS, "node1", capacity, &samples)
            .is_some());
    }
    fn container_sample(
        pod: &str,
        container: &str,
        cpu_usec: Option<u64>,
        mem: Option<u64>,
        restarts: u32,
    ) -> ContainerSample {
        ContainerSample {
            pod: pod.into(),
            container: container.into(),
            deployment: Some("web".into()),
            stats: ContainerStats {
                cpu_usage_usec: cpu_usec,
                memory_bytes: mem,
            },
            restarts,
        }
    }

    /// Seeded metrics -> top report: CPU rate and memory aggregate
    /// across a Pod's containers, instant memory is the latest
    /// sample while the mean covers the window, and the Node row
    /// carries capacity. Fails if aggregation takes one container
    /// only, or if instant and mean are swapped.
    #[test]
    fn top_aggregates_containers_and_marks_fresh_rows_current() {
        let mut c = MetricsCollector::new();
        let capacity = Resources {
            cpu_millis: 4_000,
            memory_bytes: 8_000_000,
        };
        // web-0: app burns 1.5s CPU over 15s (100m), sidecar 3s (200m).
        c.collect(
            1_000,
            "node1",
            capacity,
            &[
                container_sample("web-0", "app", Some(0), Some(1_000), 1),
                container_sample("web-0", "sidecar", Some(0), Some(500), 2),
            ],
        );
        c.collect(
            16_000,
            "node1",
            capacity,
            &[
                container_sample("web-0", "app", Some(1_500_000), Some(3_000), 1),
                container_sample("web-0", "sidecar", Some(3_000_000), Some(700), 2),
            ],
        );
        let report = c.top("node1", 16_000, 60_000);
        assert_eq!(report.pods.len(), 1);
        let pod = &report.pods[0];
        assert_eq!((pod.pod.as_str(), pod.node.as_str()), ("web-0", "node1"));
        assert!((pod.cpu_millis.unwrap() - 300.0).abs() < 1e-9, "{pod:?}");
        assert_eq!(pod.memory_bytes, Some(3_700.0)); // latest: 3000+700
        assert_eq!(pod.memory_mean_bytes, Some(2_600.0)); // mean: 2000+600
        assert_eq!(pod.restarts, Some(3.0));
        assert_eq!(pod.sample_age_ms, Some(0));
        assert!(!pod.stale);
        let node = &report.nodes[0];
        assert_eq!(node.cpu_capacity_millis, Some(4_000.0));
        assert_eq!(node.memory_capacity_bytes, Some(8_000_000.0));
        assert_eq!(node.memory_bytes, Some(3_700.0));
        assert_eq!(node.pods_running, Some(1.0));
        assert!(!node.stale);
        assert!(report.unavailable.is_empty());
    }

    /// Stale data is marked stale with its age, never shown as
    /// current; a container missing a field makes the whole Pod
    /// field a gap (all-or-none), not a partial sum or a zero.
    #[test]
    fn top_marks_stale_rows_and_partial_data_as_gaps() {
        let mut c = MetricsCollector::new();
        let capacity = Resources::default();
        c.collect(
            1_000,
            "node1",
            capacity,
            &[
                container_sample("web-0", "app", Some(0), Some(1_000), 0),
                container_sample("web-0", "sidecar", Some(0), None, 0),
            ],
        );
        c.collect(
            16_000,
            "node1",
            capacity,
            &[
                container_sample("web-0", "app", Some(1_500_000), Some(1_000), 0),
                container_sample("web-0", "sidecar", None, None, 0),
            ],
        );
        // Just past the staleness bound after the last collection.
        let now = 16_000 + STALE_AFTER_MS + 1;
        let report = c.top("node1", now, 60_000);
        let pod = &report.pods[0];
        assert!(pod.stale, "{pod:?}");
        assert_eq!(pod.sample_age_ms, Some(STALE_AFTER_MS + 1));
        // sidecar has no memory and no second CPU point: gaps, even
        // though app alone could produce numbers.
        assert_eq!(pod.memory_bytes, None);
        assert_eq!(pod.memory_mean_bytes, None);
        assert_eq!(pod.cpu_millis, None);
        assert!(report.nodes[0].stale);
        // Exactly at the bound the row is still current.
        let report = c.top("node1", 16_000 + STALE_AFTER_MS, 60_000);
        assert!(!report.pods[0].stale);
    }

    /// A collector that never collected reports gaps marked stale,
    /// and merge keeps unavailable Nodes named and sorted.
    #[test]
    fn top_before_first_collect_is_stale_gaps_and_merge_names_unavailable() {
        let c = MetricsCollector::new();
        let report = c.top("node1", 5_000, 60_000);
        assert!(report.pods.is_empty());
        let node = &report.nodes[0];
        assert!(node.stale);
        assert_eq!(node.sample_age_ms, None);
        assert_eq!(node.cpu_capacity_millis, None);

        let mut a = MetricsCollector::new();
        a.collect(
            1_000,
            "node-b",
            Resources::default(),
            &[container_sample("web-0", "app", Some(0), Some(1), 0)],
        );
        let merged = merge_reports(
            2_000,
            60_000,
            vec![a.top("node-b", 1_000, 60_000)],
            vec!["node-c".into(), "node-a".into()],
        );
        assert_eq!(merged.unavailable, vec!["node-a", "node-c"]);
        assert_eq!(merged.nodes.len(), 1);
        assert_eq!(merged.pods[0].node, "node-b");
        assert_eq!(merged.generated_at_ms, 2_000);
    }
    fn snapshot_dir(name: &str) -> PathBuf {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let d = std::env::temp_dir().join(format!(
            "fleetr-metrics-snapshot-{}-{name}-{n}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    /// Collect -> snapshot -> a new collector restored from the bytes
    /// answers the same top query (fleetr#265): CPU rate and memory
    /// come from the restored store, instant memory/restarts from the
    /// restored registry, and the restored row keeps its sample age,
    /// so it goes stale on the original schedule instead of looking
    /// current after the restart. Fails on the in-memory-only
    /// collector, which has no bytes to restore from.
    #[test]
    fn snapshot_restore_answers_the_same_top_query_with_original_staleness() {
        let mut c = MetricsCollector::new();
        let capacity = Resources {
            cpu_millis: 4_000,
            memory_bytes: 8_000_000,
        };
        c.collect(
            1_000,
            "node1",
            capacity,
            &[sample("web-0", Some(0), Some(1_000))],
        );
        c.collect(
            16_000,
            "node1",
            capacity,
            &[sample("web-0", Some(1_500_000), Some(3_000))],
        );
        let restored = MetricsCollector::from_snapshot_bytes(&c.snapshot_bytes()).unwrap();
        let before = c.top("node1", 16_000, 60_000);
        let after = restored.top("node1", 16_000, 60_000);
        assert_eq!(after.pods.len(), 1);
        let (b, a) = (&before.pods[0], &after.pods[0]);
        assert_eq!(a.pod, b.pod);
        assert!((a.cpu_millis.unwrap() - b.cpu_millis.unwrap()).abs() < 1e-9);
        assert!((a.cpu_millis.unwrap() - 100.0).abs() < 1e-9, "{a:?}");
        assert_eq!(a.memory_bytes, Some(3_000.0));
        assert_eq!(a.memory_mean_bytes, Some(2_000.0));
        assert_eq!(a.restarts, b.restarts);
        assert_eq!(a.sample_age_ms, Some(0));
        assert!(!a.stale);
        assert_eq!(after.nodes[0].cpu_capacity_millis, Some(4_000.0));
        assert_eq!(after.nodes[0].memory_bytes, Some(3_000.0));
        assert_eq!(after.nodes[0].pods_running, Some(1.0));
        // Restored timestamps are original: past the staleness bound
        // the row is stale with its true age, never shown as current.
        let later = restored.top("node1", 16_000 + STALE_AFTER_MS + 1, 60_000);
        assert!(later.pods[0].stale, "{:?}", later.pods[0]);
        assert_eq!(later.pods[0].sample_age_ms, Some(STALE_AFTER_MS + 1));
        assert!(later.nodes[0].stale);
    }

    /// Corrupt, truncated, and version-mismatched snapshot bytes are
    /// rejected without panic, and `restore_from` on a corrupt or
    /// missing file starts empty (stale gaps) instead of blocking
    /// startup -- then persists over the bad file on the next write.
    #[test]
    fn corrupt_or_missing_snapshot_starts_empty_without_panic() {
        let mut c = MetricsCollector::new();
        c.collect(
            1_000,
            "node1",
            Resources::default(),
            &[sample("web-0", Some(0), Some(1_000))],
        );
        let bytes = c.snapshot_bytes();
        assert!(MetricsCollector::from_snapshot_bytes(b"").is_err());
        assert!(MetricsCollector::from_snapshot_bytes(b"garbage bytes here").is_err());
        assert!(MetricsCollector::from_snapshot_bytes(&bytes[..bytes.len() / 2]).is_err());
        let mut wrong_version = bytes.clone();
        wrong_version[4] = SNAPSHOT_VERSION + 1;
        let err = MetricsCollector::from_snapshot_bytes(&wrong_version).unwrap_err();
        assert!(err.contains("version"), "{err}");
        let mut torn_store = bytes.clone();
        torn_store[SNAPSHOT_HEADER_BYTES] ^= 0xff;
        assert!(MetricsCollector::from_snapshot_bytes(&torn_store).is_err());

        let dir = snapshot_dir("corrupt");
        let path = dir.join(SNAPSHOT_FILE);
        // Missing file: empty, and the path is armed for persisting.
        let missing = MetricsCollector::restore_from(path.clone());
        assert!(missing.top("node1", 5_000, 60_000).pods.is_empty());
        assert!(missing.top("node1", 5_000, 60_000).nodes[0].stale);
        // Corrupt file: same empty start, no panic.
        std::fs::write(&path, &bytes[..bytes.len() / 2]).unwrap();
        let mut recovered = MetricsCollector::restore_from(path.clone());
        assert!(recovered.top("node1", 5_000, 60_000).pods.is_empty());
        // The next persist replaces the bad file with a valid snapshot.
        recovered.collect(
            6_000,
            "node1",
            Resources::default(),
            &[sample("web-0", Some(0), Some(2_000))],
        );
        recovered.persist().unwrap();
        let reread = MetricsCollector::restore_from(path);
        assert_eq!(reread.top("node1", 6_000, 60_000).pods.len(), 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A snapshot file larger than the read cap starts empty
    /// without panic, even when its contents are a valid snapshot
    /// (fleetr#267): the bound is on the read, before any parsing,
    /// so a corrupt or replaced oversized file cannot make startup
    /// read unbounded bytes. A file exactly at the cap still
    /// restores, and a sparse file over the real
    /// [`MAX_SNAPSHOT_BYTES`] cap is rejected by its metadata
    /// length without being read.
    #[test]
    fn oversized_snapshot_starts_empty_without_panic() {
        let mut c = MetricsCollector::new();
        c.collect(
            1_000,
            "node1",
            Resources::default(),
            &[sample("web-0", Some(0), Some(1_000))],
        );
        let bytes = c.snapshot_bytes();
        let dir = snapshot_dir("oversized");
        let path = dir.join(SNAPSHOT_FILE);
        std::fs::write(&path, &bytes).unwrap();
        // One byte under the valid snapshot's size: rejected by the
        // cap alone, so this fails if the bound is removed or the
        // fixture fits under it.
        let capped = MetricsCollector::restore_from_capped(path.clone(), bytes.len() - 1);
        assert!(capped.top("node1", 1_000, 60_000).pods.is_empty());
        // Exactly at the cap: restores normally.
        let exact = MetricsCollector::restore_from_capped(path.clone(), bytes.len());
        assert_eq!(exact.top("node1", 1_000, 60_000).pods.len(), 1);
        // Over the real cap (sparse, so no large write): empty.
        let sparse = std::fs::File::create(&path).unwrap();
        sparse.set_len(MAX_SNAPSHOT_BYTES as u64 + 1).unwrap();
        drop(sparse);
        let oversized = MetricsCollector::restore_from(path);
        assert!(oversized.top("node1", 1_000, 60_000).pods.is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A FIFO at the snapshot path (fleetr#267 review): opening it
    /// for reading would block until a writer appears, so restore
    /// must reject it as non-regular without blocking startup. The
    /// restore runs on a thread with a bounded wait so a regression
    /// fails this test instead of hanging the suite.
    #[cfg(unix)]
    #[test]
    fn fifo_snapshot_starts_empty_without_blocking() {
        let dir = snapshot_dir("fifo");
        let path = dir.join(SNAPSHOT_FILE);
        let c_path = std::ffi::CString::new(path.as_os_str().as_encoded_bytes()).unwrap();
        // SAFETY: `mkfifo` reads the NUL-terminated path above and
        // creates the FIFO with mode 0o600; no other memory is touched.
        let rc = unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) };
        assert_eq!(rc, 0, "mkfifo: {}", std::io::Error::last_os_error());
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let restored = MetricsCollector::restore_from(path);
            let _ = tx.send(restored.top("node1", 1_000, 60_000).pods.is_empty());
        });
        let empty = rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("restore from a FIFO blocked instead of starting empty");
        assert!(empty);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A torn write (partial temp file, as a crash mid-persist leaves
    /// behind) does not destroy the previous good snapshot: restore
    /// still answers from it, and the next persist stages over the
    /// partial temp file and lands cleanly with no temp left behind.
    #[test]
    fn torn_write_keeps_the_previous_good_snapshot() {
        let dir = snapshot_dir("torn");
        let path = snapshot_path(&dir);
        let mut c = MetricsCollector::restore_from(path.clone());
        c.collect(
            1_000,
            "node1",
            Resources::default(),
            &[sample("web-0", Some(0), Some(1_000))],
        );
        c.persist().unwrap();
        let good = std::fs::read(&path).unwrap();
        // Crash mid-write of the next snapshot: partial temp file,
        // rename never happened.
        std::fs::write(snapshot_tmp_path(&path), &good[..good.len() / 3]).unwrap();
        let restored = MetricsCollector::restore_from(path.clone());
        let report = restored.top("node1", 1_000, 60_000);
        assert_eq!(report.pods.len(), 1, "{report:?}");
        assert_eq!(report.pods[0].memory_bytes, Some(1_000.0));
        // The next persist overwrites the partial temp file.
        let mut c = restored;
        c.collect(
            16_000,
            "node1",
            Resources::default(),
            &[sample("web-0", Some(0), Some(5_000))],
        );
        c.persist().unwrap();
        assert!(!snapshot_tmp_path(&path).exists(), "temp file left behind");
        let restored = MetricsCollector::restore_from(path);
        assert_eq!(
            restored.top("node1", 16_000, 60_000).pods[0].memory_bytes,
            Some(5_000.0)
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Persistence is tied to collection at a bounded cadence: the
    /// first collection snapshots, collections inside
    /// PERSIST_INTERVAL_MS do not rewrite the file, and the first
    /// collection past the interval does.
    #[test]
    fn persist_cadence_is_bounded_and_tied_to_collection() {
        let dir = snapshot_dir("cadence");
        let path = snapshot_path(&dir);
        let mut c = MetricsCollector::restore_from(path.clone());
        let capacity = Resources::default();
        c.collect_if_due(
            0,
            "node1",
            capacity,
            &[sample("web-0", Some(0), Some(1_000))],
        )
        .unwrap();
        let first = std::fs::read(&path).unwrap();
        c.collect_if_due(
            COLLECT_INTERVAL_MS,
            "node1",
            capacity,
            &[sample("web-0", Some(0), Some(2_000))],
        )
        .unwrap();
        assert_eq!(
            std::fs::read(&path).unwrap(),
            first,
            "snapshot rewritten inside the persist interval"
        );
        c.collect_if_due(
            PERSIST_INTERVAL_MS,
            "node1",
            capacity,
            &[sample("web-0", Some(0), Some(3_000))],
        )
        .unwrap();
        assert_ne!(std::fs::read(&path).unwrap(), first);
        let restored = MetricsCollector::restore_from(path);
        assert_eq!(
            restored.top("node1", PERSIST_INTERVAL_MS, 60_000).pods[0].memory_bytes,
            Some(3_000.0)
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
