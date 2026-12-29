//! Application indicator series for rollout analysis (fleetr#236).
//!
//! Decision (recorded here, per the Issue): indicator series live as
//! cumulative counters on each agent, keyed by Deployment, and the
//! leader diffs periodic snapshots of them. The agent's Ingress is
//! the one place that sees every application request and its outcome
//! (backend status, or the 502/503 the Ingress itself answers), so
//! [`IndicatorTracker`] records there: `http_requests_total`,
//! `http_errors_total` (status >= 500) and a first-response-byte
//! latency histogram, per Deployment. A Deployment is identified by
//! the backend Service's selector matching the Deployment's selector
//! (the `app` label convention the metrics collector already uses is
//! the fallback); a request whose Deployment cannot be identified
//! records nothing rather than guessing.
//!
//! Transport reuses the agent log listener (see [`crate::logs`]):
//! the leader fetches every Node's cumulative snapshot at most every
//! [`REFRESH_INTERVAL_MS`] and ingests it into [`IngestedIndicators`],
//! which keeps a bounded ring of snapshots per (Node, Deployment)
//! and answers [`IndicatorSource::measure`] by diffing the snapshot
//! at the window start against the latest one, summed over Nodes.
//! Cumulative counters make a missed fetch harmless (the next diff
//! still covers the whole window) and an agent restart visible as a
//! counter reset, handled the way `fleetr-metrics` handles counter
//! resets: the post-reset value is the increase since the reset.
//!
//! Supported indicator names in `spec.rollout.analysis.indicator`:
//! `errorRatio` (errors / requests over the window), `latencyP50Ms`,
//! `latencyP95Ms` and `latencyP99Ms` (first-response-byte latency
//! quantile, interpolated inside its histogram bucket; a quantile in
//! the `+Inf` bucket reports the highest finite bound, a lower
//! bound). Any other name is a gap (`None`), never a fabricated
//! verdict. Samples are the requests observed in the window.
//!
//! Bounds: at most [`MAX_DEPLOYMENTS`] Deployments tracked per agent
//! (further ones are dropped and counted), snapshots retained for
//! [`RETENTION_MS`] on the leader (a rule window longer than that
//! measures only the retained part), and a Node whose snapshot is
//! older than [`STALE_AFTER_MS`] makes the measurement
//! insufficient-data rather than silently partial -- unless it has
//! been gone past retention, when its series is forgotten.
//!
//! shortcut: only Ingress traffic is measured; a Deployment reached
//! only through its Service cluster IP produces no series and its
//! rule stays a gap. Revisit when the Service proxy records
//! per-connection outcomes the same way.

use crate::controller::{IndicatorMeasurement, IndicatorSource};
use fleetr_api::types::AnalysisSpec;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, VecDeque};
use std::sync::Mutex;

/// Latency histogram bucket upper bounds in milliseconds; the final
/// bucket is `+Inf`.
pub const LATENCY_BOUNDS_MS: [u64; 11] =
    [5, 10, 25, 50, 100, 250, 500, 1_000, 2_500, 5_000, 10_000];
/// Hard cap on Deployments tracked per agent.
pub const MAX_DEPLOYMENTS: usize = 1_024;
/// How often the leader re-fetches agent snapshots at most.
pub const REFRESH_INTERVAL_MS: u64 = 15_000;
/// A Node snapshot older than this (three missed refreshes) is stale.
pub const STALE_AFTER_MS: u64 = 3 * REFRESH_INTERVAL_MS;
/// How long the leader retains snapshots per (Node, Deployment).
pub const RETENTION_MS: u64 = 2 * 60 * 60 * 1_000;
/// Hard cap on retained snapshots per (Node, Deployment): at the
/// refresh cadence retention needs 480; this leaves headroom while
/// still bounding memory if refreshes arrive faster.
pub const MAX_SNAPSHOTS: usize = 1_024;

/// One Deployment's cumulative counters on one agent, as transported
/// to the leader. `latency_buckets` has one count per
/// [`LATENCY_BOUNDS_MS`] bound plus a final `+Inf` count; their sum
/// is the number of requests with a measured latency (every recorded
/// request).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeploymentIndicators {
    pub deployment: String,
    pub requests_total: u64,
    pub errors_total: u64,
    pub latency_buckets: Vec<u64>,
}

impl DeploymentIndicators {
    fn zero(deployment: &str) -> Self {
        DeploymentIndicators {
            deployment: deployment.to_string(),
            requests_total: 0,
            errors_total: 0,
            latency_buckets: vec![0; LATENCY_BOUNDS_MS.len() + 1],
        }
    }
}

/// The agent side: cumulative per-Deployment counters recorded by the
/// Ingress, shared with the log listener that serves snapshots.
#[derive(Debug, Default)]
pub struct IndicatorTracker {
    inner: Mutex<TrackerInner>,
}

#[derive(Debug, Default)]
struct TrackerInner {
    by_deployment: BTreeMap<String, DeploymentIndicators>,
    /// Requests dropped because [`MAX_DEPLOYMENTS`] was reached.
    dropped: u64,
}

impl IndicatorTracker {
    pub fn new() -> Self {
        IndicatorTracker::default()
    }

    /// Record one completed Ingress request for `deployment`:
    /// `error` when the answered status was >= 500, `latency_ms` to
    /// the first response byte (or to the Ingress's own error
    /// answer). Returns false when the Deployment cap dropped it.
    pub fn record(&self, deployment: &str, error: bool, latency_ms: u64) -> bool {
        let mut inner = self.inner.lock().expect("indicator tracker lock poisoned");
        if !inner.by_deployment.contains_key(deployment)
            && inner.by_deployment.len() >= MAX_DEPLOYMENTS
        {
            inner.dropped += 1;
            return false;
        }
        let entry = inner
            .by_deployment
            .entry(deployment.to_string())
            .or_insert_with(|| DeploymentIndicators::zero(deployment));
        entry.requests_total += 1;
        if error {
            entry.errors_total += 1;
        }
        let bucket = LATENCY_BOUNDS_MS
            .iter()
            .position(|bound| latency_ms <= *bound)
            .unwrap_or(LATENCY_BOUNDS_MS.len());
        entry.latency_buckets[bucket] += 1;
        true
    }

    /// Every tracked Deployment's cumulative counters, sorted by name.
    pub fn snapshot(&self) -> Vec<DeploymentIndicators> {
        self.inner
            .lock()
            .expect("indicator tracker lock poisoned")
            .by_deployment
            .values()
            .cloned()
            .collect()
    }

    /// Requests dropped at the Deployment cap since the agent started.
    pub fn dropped(&self) -> u64 {
        self.inner
            .lock()
            .expect("indicator tracker lock poisoned")
            .dropped
    }
}

/// One (Node, Deployment) series on the leader: timestamped cumulative
/// snapshots plus when this Node last answered a fetch that included
/// the Deployment.
#[derive(Debug)]
struct NodeSeries {
    snapshots: VecDeque<(u64, DeploymentIndicators)>,
    last_seen_ms: u64,
}

/// The leader side: ingested agent snapshots answering rollout
/// analysis measurements. In-memory only, like the rollout tracker
/// it feeds; a new leader re-derives it from fresh fetches (the
/// first snapshot per series is a baseline, so a window measures
/// only from the second refresh on).
#[derive(Debug, Default)]
pub struct IngestedIndicators {
    series: BTreeMap<(String, String), NodeSeries>,
}

impl IngestedIndicators {
    pub fn new() -> Self {
        IngestedIndicators::default()
    }

    /// Forget everything; call when this server stops being leader.
    pub fn reset(&mut self) {
        self.series.clear();
    }

    /// Ingest one Node's snapshot fetched at `now_ms` (leader clock;
    /// agent clocks are never compared). Deployments absent from the
    /// snapshot keep their series but stop being fresh, so a Node
    /// that stops reporting a Deployment it once reported makes the
    /// measurement insufficient-data instead of silently partial.
    pub fn ingest(&mut self, node: &str, snapshot: &[DeploymentIndicators], now_ms: u64) {
        for entry in snapshot {
            // A malformed bucket vector from a buggy agent must not
            // poison diffs; normalize its length.
            let mut entry = entry.clone();
            entry.latency_buckets.resize(LATENCY_BOUNDS_MS.len() + 1, 0);
            let series = self
                .series
                .entry((node.to_string(), entry.deployment.clone()))
                .or_insert_with(|| NodeSeries {
                    snapshots: VecDeque::new(),
                    last_seen_ms: now_ms,
                });
            series.last_seen_ms = now_ms;
            // Same-timestamp re-ingest replaces, never duplicates.
            if let Some((ts, last)) = series.snapshots.back_mut() {
                if *ts == now_ms {
                    *last = entry;
                    continue;
                }
            }
            series.snapshots.push_back((now_ms, entry));
            while series.snapshots.len() > MAX_SNAPSHOTS {
                series.snapshots.pop_front();
            }
        }
        self.prune(now_ms);
    }

    /// Drop series unseen past retention and snapshots past it,
    /// keeping one snapshot at or before the retention edge as a
    /// diff baseline for windows reaching that far.
    fn prune(&mut self, now_ms: u64) {
        let edge = now_ms.saturating_sub(RETENTION_MS);
        self.series.retain(|_, series| {
            if series.last_seen_ms < edge {
                return false;
            }
            while series.snapshots.len() > 1
                && series.snapshots.get(1).is_some_and(|(ts, _)| *ts <= edge)
            {
                series.snapshots.pop_front();
            }
            true
        });
    }
}

/// Counter increase from `baseline` to `latest`, treating a drop as
/// a reset (agent restart): the post-reset value is the increase.
fn increase(baseline: u64, latest: u64) -> u64 {
    if latest >= baseline {
        latest - baseline
    } else {
        latest
    }
}

/// The window diff of one series: `(requests, errors, latency bucket
/// increases)`, or `None` when the series has no snapshot inside the
/// window to diff against a baseline. The baseline is the last
/// snapshot at or before the window start, else the first inside it
/// (so the measured span is the part of the window actually
/// observed, never extrapolated).
fn window_diff(series: &NodeSeries, start_ms: u64, now_ms: u64) -> Option<(u64, u64, Vec<u64>)> {
    let baseline = series
        .snapshots
        .iter()
        .rev()
        .find(|(ts, _)| *ts <= start_ms)
        .or_else(|| series.snapshots.iter().find(|(ts, _)| *ts <= now_ms))?;
    let latest = series
        .snapshots
        .iter()
        .rev()
        .find(|(ts, _)| *ts <= now_ms)?;
    if latest.0 < start_ms {
        return None; // nothing observed inside the window
    }
    let (base, last) = (&baseline.1, &latest.1);
    let buckets = base
        .latency_buckets
        .iter()
        .zip(&last.latency_buckets)
        .map(|(b, l)| increase(*b, *l))
        .collect();
    Some((
        increase(base.requests_total, last.requests_total),
        increase(base.errors_total, last.errors_total),
        buckets,
    ))
}

/// Quantile `q` of bucketed counts by linear interpolation inside
/// the containing bucket (the `fleetr-metrics` rule); the `+Inf`
/// bucket reports the highest finite bound. `None` when empty.
fn quantile(counts: &[u64], q: f64) -> Option<f64> {
    let total: u64 = counts.iter().sum();
    if total == 0 {
        return None;
    }
    let rank = q * total as f64;
    let mut cumulative = 0u64;
    for (i, count) in counts.iter().enumerate() {
        let before = cumulative;
        cumulative += count;
        if (cumulative as f64) >= rank && *count > 0 {
            if i >= LATENCY_BOUNDS_MS.len() {
                return LATENCY_BOUNDS_MS.last().map(|b| *b as f64);
            }
            let upper = LATENCY_BOUNDS_MS[i] as f64;
            let lower = if i == 0 {
                0.0
            } else {
                LATENCY_BOUNDS_MS[i - 1] as f64
            };
            let fraction = (rank - before as f64) / *count as f64;
            return Some(lower + fraction.clamp(0.0, 1.0) * (upper - lower));
        }
    }
    None
}

impl IndicatorSource for IngestedIndicators {
    fn measure(
        &self,
        deployment: &str,
        rule: &AnalysisSpec,
        now_ms: u64,
    ) -> Option<IndicatorMeasurement> {
        let quantile_q = match rule.indicator.as_str() {
            "errorRatio" => None,
            "latencyP50Ms" => Some(0.50),
            "latencyP95Ms" => Some(0.95),
            "latencyP99Ms" => Some(0.99),
            _ => return None, // unknown indicator: a gap, never a verdict
        };
        let window_ms = rule.window_ms.max(0) as u64;
        let start_ms = now_ms.saturating_sub(window_ms);
        let mut any_series = false;
        let mut requests = 0u64;
        let mut errors = 0u64;
        let mut buckets = vec![0u64; LATENCY_BOUNDS_MS.len() + 1];
        for ((_, name), series) in &self.series {
            if name != deployment {
                continue;
            }
            any_series = true;
            if now_ms.saturating_sub(series.last_seen_ms) > STALE_AFTER_MS {
                // A Node that reported this Deployment stopped
                // answering: the sum would be silently partial, so
                // verdict insufficient-data (parks the rollout)
                // instead of measuring a subset as the whole.
                return Some(IndicatorMeasurement {
                    value: None,
                    samples: 0,
                });
            }
            if let Some((req, err, diff)) = window_diff(series, start_ms, now_ms) {
                requests += req;
                errors += err;
                for (total, add) in buckets.iter_mut().zip(diff) {
                    *total += add;
                }
            }
        }
        if !any_series {
            return None; // no agent ever reported it: a gap
        }
        let value = match quantile_q {
            None => (requests > 0).then(|| errors as f64 / requests as f64),
            Some(q) => quantile(&buckets, q),
        };
        Some(IndicatorMeasurement {
            value,
            samples: requests,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rule(indicator: &str) -> AnalysisSpec {
        AnalysisSpec {
            indicator: indicator.into(),
            threshold: 0.05,
            window_ms: 60_000,
            min_samples: 100,
        }
    }

    fn entry(deployment: &str, requests: u64, errors: u64) -> DeploymentIndicators {
        let mut e = DeploymentIndicators::zero(deployment);
        e.requests_total = requests;
        e.errors_total = errors;
        e.latency_buckets[3] = requests; // all in the <=50ms bucket
        e
    }

    #[test]
    fn tracker_counts_errors_and_latency_buckets() {
        let tracker = IndicatorTracker::new();
        assert!(tracker.record("web", false, 3));
        assert!(tracker.record("web", true, 700));
        assert!(tracker.record("web", true, 60_000));
        let snapshot = tracker.snapshot();
        assert_eq!(snapshot.len(), 1);
        let web = &snapshot[0];
        assert_eq!((web.requests_total, web.errors_total), (3, 2));
        assert_eq!(web.latency_buckets[0], 1); // <=5ms
        assert_eq!(web.latency_buckets[7], 1); // <=1000ms
        assert_eq!(*web.latency_buckets.last().unwrap(), 1); // +Inf
        assert_eq!(tracker.dropped(), 0);
    }

    /// The measured error ratio is the window diff summed over
    /// Nodes, not the cumulative ratio: a healthy history before
    /// the window must not dilute a breaching window, and the
    /// sample count is the window's requests. Fails if the diff
    /// uses cumulative values or only one Node.
    #[test]
    fn error_ratio_diffs_the_window_across_nodes() {
        let mut source = IngestedIndicators::new();
        // Baseline at t=0: long healthy history on both Nodes.
        source.ingest("n1", &[entry("web", 10_000, 0)], 0);
        source.ingest("n2", &[entry("web", 10_000, 0)], 0);
        // Window (60s ending at 120s): n1 saw 100 requests, 50
        // errors; n2 saw 100 requests, 10 errors.
        source.ingest("n1", &[entry("web", 10_100, 50)], 120_000);
        source.ingest("n2", &[entry("web", 10_100, 10)], 120_000);
        let m = source.measure("web", &rule("errorRatio"), 120_000).unwrap();
        assert_eq!(m.samples, 200);
        assert!((m.value.unwrap() - 0.30).abs() < 1e-9, "{m:?}");
    }

    /// No series at all is a gap; a known series with no requests
    /// in the window is a measurement with no value and no samples
    /// (insufficient-data), and an unknown indicator name is a gap
    /// even when data exists.
    #[test]
    fn missing_series_and_unknown_indicator_are_gaps() {
        let mut source = IngestedIndicators::new();
        assert_eq!(source.measure("web", &rule("errorRatio"), 0), None);
        source.ingest("n1", &[entry("web", 10, 1)], 0);
        source.ingest("n1", &[entry("web", 10, 1)], 30_000);
        assert_eq!(
            source.measure("web", &rule("errorRatio"), 30_000),
            Some(IndicatorMeasurement {
                value: None,
                samples: 0
            })
        );
        assert_eq!(source.measure("web", &rule("cpuRatio"), 30_000), None);
        assert_eq!(source.measure("api", &rule("errorRatio"), 30_000), None);
    }

    /// An agent restart resets its counters: the increase is the
    /// post-reset value, not a wrapped or negative diff. A Node
    /// that stops reporting makes the measurement
    /// insufficient-data, never a partial sum.
    #[test]
    fn counter_reset_and_stale_node_are_handled() {
        let mut source = IngestedIndicators::new();
        source.ingest("n1", &[entry("web", 1_000, 900)], 0);
        // Restarted agent: counters restarted from zero, then saw
        // 100 requests with 5 errors.
        source.ingest("n1", &[entry("web", 100, 5)], 30_000);
        let m = source.measure("web", &rule("errorRatio"), 30_000).unwrap();
        assert_eq!(m.samples, 100);
        assert!((m.value.unwrap() - 0.05).abs() < 1e-9, "{m:?}");
        // Past the staleness bound with no fresh snapshot:
        // insufficient-data, not the last measured value.
        let stale_at = 30_000 + STALE_AFTER_MS + 1;
        assert_eq!(
            source.measure("web", &rule("errorRatio"), stale_at),
            Some(IndicatorMeasurement {
                value: None,
                samples: 0
            })
        );
    }

    /// Latency quantiles come from the window's bucket diff:
    /// 100 requests all in the <=50ms bucket put p99 inside it,
    /// and a slow tail moves p99 into the tail bucket. Fails if
    /// cumulative buckets (including pre-window history) are used.
    #[test]
    fn latency_quantile_uses_window_bucket_diff() {
        let mut source = IngestedIndicators::new();
        let mut base = entry("web", 1_000, 0);
        base.latency_buckets = vec![0; LATENCY_BOUNDS_MS.len() + 1];
        base.latency_buckets[0] = 1_000; // history: all fast
        source.ingest("n1", &[base], 0);
        let mut latest = entry("web", 1_100, 0);
        latest.latency_buckets = vec![0; LATENCY_BOUNDS_MS.len() + 1];
        latest.latency_buckets[0] = 1_000;
        latest.latency_buckets[8] = 100; // window: all in the <=2500ms bucket
        source.ingest("n1", &[latest], 30_000);
        let m = source
            .measure("web", &rule("latencyP99Ms"), 30_000)
            .unwrap();
        assert_eq!(m.samples, 100);
        let p99 = m.value.unwrap();
        assert!((1_000.0..=2_500.0).contains(&p99), "p99 {p99}");
    }
}
