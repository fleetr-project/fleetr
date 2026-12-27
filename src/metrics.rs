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
//! shortcut: the store is node-local and in-memory; nothing persists
//! it, so series die with the agent process and a restarted agent
//! reports gaps until it has collected for a window. Revisit when
//! metrics need to survive agent restarts (push to the server or an
//! on-disk store).

use fleetr_agent::ContainerStats;
use fleetr_api::http::{MetricsFetcher, MetricsQuery, MetricsReport, NodeUsage, PodUsage};
use fleetr_api::types::Resources;
use fleetr_metrics::{Config, Kind, Sample, SeriesKey, Store};
use rustls::ClientConfig;
use std::collections::BTreeMap;
use std::future::Future;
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

/// The agent's metrics state: the node-local TSDB plus collection
/// cadence and the cumulative rejection count.
#[derive(Debug)]
pub struct MetricsCollector {
    store: Store,
    last_collect_ms: Option<u64>,
    rejected_total: u64,
    containers: BTreeMap<(String, String), ContainerSeen>,
    node_seen: Option<NodeSeen>,
}

impl Default for MetricsCollector {
    fn default() -> Self {
        Self::new()
    }
}

impl MetricsCollector {
    pub fn new() -> Self {
        MetricsCollector {
            store: Store::new(Config {
                max_series: MAX_SERIES,
                max_labels: MAX_LABELS,
                ..Config::default()
            }),
            last_collect_ms: None,
            rejected_total: 0,
            containers: BTreeMap::new(),
            node_seen: None,
        }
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
        Some(self.collect(now_ms, node, capacity, samples))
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
}
