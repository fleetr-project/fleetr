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
//! shortcut: the store is node-local and in-memory; nothing pushes it
//! to the server or persists it yet, so series die with the agent
//! process and `ctl top` (fleetr#147) still needs a transport.
//! Revisit when fleetr#147 designs the query path; the collection
//! shape here (producer-timestamped samples, gaps not zeros) is what
//! that transport will carry.

use fleetr_agent::ContainerStats;
use fleetr_api::types::Resources;
use fleetr_metrics::{Config, Kind, Sample, SeriesKey, Store};

/// Nominal collection interval: the agent tick is far faster, so
/// collection is gated to this cadence (docs in fleetr-metrics).
pub const COLLECT_INTERVAL_MS: u64 = 15_000;
/// Hard cap on distinct series in the node-local store.
pub const MAX_SERIES: usize = 10_000;
/// Hard cap on labels per series (pod/container/node/deployment = 4).
pub const MAX_LABELS: usize = 8;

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

/// The agent's metrics state: the node-local TSDB plus collection
/// cadence and the cumulative rejection count.
#[derive(Debug)]
pub struct MetricsCollector {
    store: Store,
    last_collect_ms: Option<u64>,
    rejected_total: u64,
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
        self.store.compact(ts);
        report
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
}
