//! Server-side ingest of API request counters into `fleetr-metrics`
//! (fleetr#302).
//!
//! `fleetr-api` counts every answered request by route *template* and
//! status class (`fleetr_api::request_metrics`, fleetr-api#147) but
//! deliberately serves no route for the counters and depends on no
//! metrics crate: the integration binary polls
//! `Server::request_metrics` and ingests the snapshot here. The
//! server tick task does that poll on the agent collection cadence
//! ([`crate::metrics::COLLECT_INTERVAL_MS`]); there was no existing
//! server-side metrics store to reuse (the agent collector's store
//! is node-local to the agent, and the leader's indicator source is
//! a different, rollout-specific series set), so this module owns
//! one.
//!
//! | series | kind | labels |
//! |---|---|---|
//! | `api_requests_total` | counter | node, route, status_class |
//! | `api_request_latency_seconds_total` | counter | node, route |
//! | `api_request_latency_bucket_total` | counter | node, route, le |
//!
//! `route` is the route template (or the single `unmatched` entry),
//! never a concrete path, and `status_class` is one of
//! `2xx`/`4xx`/`5xx`/`other`, so cardinality is bounded by the route
//! table: per route 4 status series, one latency-sum series, and one
//! series per latency bucket (the fixed bounds in `fleetr-api` plus
//! `+Inf`). Bucket values are cumulative counts of requests at or
//! under the `le` bound in seconds, summed from the snapshot's
//! per-bucket counts.
//!
//! Counters are cumulative for the life of the server process and
//! reset on restart. A snapshot value lower than the last ingested
//! value for a series is a reset: the new cumulative value is
//! ingested as-is (never a negative delta, never dropped), counted
//! in [`IngestReport::resets`], and `fleetr-metrics`' counter
//! increase/rate queries already correct for the drop. A sample the
//! store rejects (cardinality cap, ...) is counted in
//! [`RequestMetricsIngester::rejected_total`] and logged, and never
//! stops the remaining series or the server loop -- the same
//! rejection handling as the agent collector in [`crate::metrics`].
//!
//! The store is in-memory and queryable in-process through
//! [`RequestMetricsIngester::store`]; serving it over HTTP and
//! consuming it for alerting/rollback are out of scope here.

use fleetr_api::request_metrics::RequestMetrics;
use fleetr_metrics::{Config, Kind, Sample, SeriesKey, Store};
use std::collections::BTreeMap;

/// Hard cap on distinct series in the server-side store. The route
/// table bounds real cardinality far below this (see the module
/// docs); the cap is the backstop that keeps a producer bug from
/// growing the store without bound.
pub const MAX_SERIES: usize = 4_096;
/// Hard cap on labels per series (node/route/status_class or
/// node/route/le = 3).
pub const MAX_LABELS: usize = 8;

/// What one ingest pass did, for the caller's log and tests.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct IngestReport {
    /// Samples ingested into the store.
    pub ingested: usize,
    /// Samples the store rejected (caps); counted, never silent.
    pub rejected: usize,
    /// Series whose value decreased since the last ingest: a
    /// counter reset (process restart), ingested as-is.
    pub resets: usize,
}

/// The server's request-metrics state: the metrics store, the last
/// ingested value per series (for reset detection), the poll
/// cadence, and the cumulative rejection count.
#[derive(Debug)]
pub struct RequestMetricsIngester {
    node: String,
    store: Store,
    last_values: BTreeMap<SeriesKey, f64>,
    last_ingest_ms: Option<u64>,
    rejected_total: u64,
}

impl RequestMetricsIngester {
    pub fn new(node: impl Into<String>) -> Self {
        Self::with_config(
            node,
            Config {
                max_series: MAX_SERIES,
                max_labels: MAX_LABELS,
                ..Config::default()
            },
        )
    }

    fn with_config(node: impl Into<String>, config: Config) -> Self {
        RequestMetricsIngester {
            node: node.into(),
            store: Store::new(config),
            last_values: BTreeMap::new(),
            last_ingest_ms: None,
            rejected_total: 0,
        }
    }

    /// The underlying store, for queries and tests.
    pub fn store(&self) -> &Store {
        &self.store
    }

    /// Cumulative ingest rejections since the server started.
    pub fn rejected_total(&self) -> u64 {
        self.rejected_total
    }

    /// Whether the collection cadence has elapsed at `now_ms` (the
    /// first poll is always due), so the caller only takes a
    /// snapshot when one will actually be ingested.
    pub fn is_due(&self, now_ms: u64) -> bool {
        self.last_ingest_ms
            .is_none_or(|last| now_ms.saturating_sub(last) >= crate::metrics::COLLECT_INTERVAL_MS)
    }

    /// Ingest `snapshot` if the cadence has elapsed at `now_ms`.
    /// Returns `None` when gated by the cadence.
    pub fn ingest_if_due(
        &mut self,
        now_ms: u64,
        snapshot: &RequestMetrics,
    ) -> Option<IngestReport> {
        if !self.is_due(now_ms) {
            return None;
        }
        self.last_ingest_ms = Some(now_ms);
        Some(self.ingest(now_ms, snapshot))
    }

    /// Ingest one snapshot unconditionally (cadence lives in
    /// [`Self::ingest_if_due`]). Every series is attempted: one
    /// rejection never stops the others.
    pub fn ingest(&mut self, now_ms: u64, snapshot: &RequestMetrics) -> IngestReport {
        let mut report = IngestReport::default();
        let ts = now_ms as i64;
        for route in &snapshot.routes {
            for (status_class, count) in [
                ("2xx", route.status_2xx),
                ("4xx", route.status_4xx),
                ("5xx", route.status_5xx),
                ("other", route.status_other),
            ] {
                self.ingest_counter(
                    &mut report,
                    "api_requests_total",
                    vec![
                        ("node".to_string(), self.node.clone()),
                        ("route".to_string(), route.route.clone()),
                        ("status_class".to_string(), status_class.to_string()),
                    ],
                    ts,
                    count as f64,
                );
            }
            self.ingest_counter(
                &mut report,
                "api_request_latency_seconds_total",
                vec![
                    ("node".to_string(), self.node.clone()),
                    ("route".to_string(), route.route.clone()),
                ],
                ts,
                route.latency_sum.as_secs_f64(),
            );
            // The snapshot's bucket counts are per-bucket; the
            // series are cumulative at-or-under each bound.
            let mut cumulative = 0u64;
            for bucket in &route.latency_buckets {
                cumulative = cumulative.saturating_add(bucket.count);
                let le = match bucket.upper_bound {
                    Some(bound) => format!("{}", bound.as_secs_f64()),
                    None => "+Inf".to_string(),
                };
                self.ingest_counter(
                    &mut report,
                    "api_request_latency_bucket_total",
                    vec![
                        ("node".to_string(), self.node.clone()),
                        ("route".to_string(), route.route.clone()),
                        ("le".to_string(), le),
                    ],
                    ts,
                    cumulative as f64,
                );
            }
        }
        // Retention/downsampling on each ingest, as the agent
        // collector does, so the store stays within its caps.
        self.store.compact(ts);
        report
    }

    fn ingest_counter(
        &mut self,
        report: &mut IngestReport,
        name: &str,
        labels: Vec<(String, String)>,
        timestamp_ms: i64,
        value: f64,
    ) {
        let key = match SeriesKey::new(name, labels) {
            Ok(key) => key,
            Err(e) => {
                report.rejected += 1;
                self.rejected_total += 1;
                eprintln!("fleetr server: request metrics sample {name} rejected: {e}");
                return;
            }
        };
        let previous = self.last_values.get(&key).copied();
        match self.store.ingest(Sample {
            key: key.clone(),
            kind: Kind::Counter,
            timestamp_ms,
            value,
        }) {
            Ok(()) => {
                report.ingested += 1;
                if previous.is_some_and(|prev| value < prev) {
                    report.resets += 1;
                }
                self.last_values.insert(key, value);
            }
            Err(e) => {
                report.rejected += 1;
                self.rejected_total += 1;
                eprintln!("fleetr server: request metrics sample {name} rejected: {e}");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleetr_api::request_metrics::{LatencyBucket, RouteMetrics, UNMATCHED_ROUTE};
    use std::time::Duration;

    /// One route's counters with the fixed bucket shape `fleetr-api`
    /// snapshots carry: counts land in the 10 ms, 100 ms and +Inf
    /// buckets in proportion to `total` unless overridden.
    fn route(
        name: &str,
        status_2xx: u64,
        status_4xx: u64,
        status_5xx: u64,
        latency_sum_ms: u64,
    ) -> RouteMetrics {
        let total = status_2xx + status_4xx + status_5xx;
        let bounds = [
            Some(Duration::from_millis(1)),
            Some(Duration::from_millis(5)),
            Some(Duration::from_millis(10)),
            Some(Duration::from_millis(25)),
            Some(Duration::from_millis(50)),
            Some(Duration::from_millis(100)),
            Some(Duration::from_millis(250)),
            Some(Duration::from_millis(500)),
            Some(Duration::from_secs(1)),
            Some(Duration::from_secs(5)),
            None,
        ];
        RouteMetrics {
            route: name.to_string(),
            total,
            status_2xx,
            status_4xx,
            status_5xx,
            status_other: 0,
            latency_count: total,
            latency_sum: Duration::from_millis(latency_sum_ms),
            latency_buckets: bounds
                .into_iter()
                .map(|upper_bound| LatencyBucket {
                    upper_bound,
                    count: if upper_bound == Some(Duration::from_millis(10)) {
                        total
                    } else {
                        0
                    },
                })
                .collect(),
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

    fn requests_key(route: &str, status_class: &str) -> SeriesKey {
        key(
            "api_requests_total",
            &[
                ("node", "node-1"),
                ("route", route),
                ("status_class", status_class),
            ],
        )
    }

    #[test]
    fn successive_snapshots_update_the_same_series() {
        let mut ingester = RequestMetricsIngester::new("node-1");
        let first = RequestMetrics {
            routes: vec![route("GET /v1/{kind}/{name}", 10, 2, 1, 130)],
        };
        let report = ingester.ingest(1_000, &first);
        assert_eq!(report.rejected, 0);
        assert_eq!(report.resets, 0);
        let series_after_first = ingester.store().series_count();

        let second = RequestMetrics {
            routes: vec![route("GET /v1/{kind}/{name}", 25, 5, 1, 310)],
        };
        let report = ingester.ingest(16_000, &second);
        assert_eq!(report.rejected, 0);
        // No duplicate series per poll: the same series grew.
        assert_eq!(ingester.store().series_count(), series_after_first);
        let store = ingester.store();
        assert_eq!(
            store.increase(&requests_key("GET /v1/{kind}/{name}", "2xx"), 0, 20_000),
            Some(15.0)
        );
        assert_eq!(
            store.increase(&requests_key("GET /v1/{kind}/{name}", "4xx"), 0, 20_000),
            Some(3.0)
        );
        assert_eq!(
            store.increase(&requests_key("GET /v1/{kind}/{name}", "5xx"), 0, 20_000),
            Some(0.0)
        );
        // Latency sum and cumulative buckets are queryable too: all
        // 13 then 31 requests landed in the 10 ms bucket, so the
        // le=0.01 and le=+Inf series both track the total while
        // le=0.005 stays at zero.
        let bucket = |le: &str| {
            key(
                "api_request_latency_bucket_total",
                &[
                    ("node", "node-1"),
                    ("route", "GET /v1/{kind}/{name}"),
                    ("le", le),
                ],
            )
        };
        assert_eq!(store.increase(&bucket("0.01"), 0, 20_000), Some(18.0));
        assert_eq!(store.increase(&bucket("+Inf"), 0, 20_000), Some(18.0));
        assert_eq!(store.increase(&bucket("0.005"), 0, 20_000), Some(0.0));
        assert_eq!(
            store.increase(
                &key(
                    "api_request_latency_seconds_total",
                    &[("node", "node-1"), ("route", "GET /v1/{kind}/{name}")],
                ),
                0,
                20_000,
            ),
            Some(0.18)
        );
    }

    #[test]
    fn counter_decrease_is_a_reset_not_a_negative_delta() {
        let mut ingester = RequestMetricsIngester::new("node-1");
        ingester.ingest(
            1_000,
            &RequestMetrics {
                routes: vec![route("GET /healthz", 100, 0, 0, 100)],
            },
        );
        // Restart: every counter drops. The reset values are
        // ingested as-is and counted as resets, with no rejection.
        let report = ingester.ingest(
            16_000,
            &RequestMetrics {
                routes: vec![route("GET /healthz", 3, 1, 0, 4)],
            },
        );
        assert_eq!(report.rejected, 0);
        assert!(report.resets > 0, "decrease counted as reset: {report:?}");
        let report = ingester.ingest(
            31_000,
            &RequestMetrics {
                routes: vec![route("GET /healthz", 9, 1, 0, 10)],
            },
        );
        assert_eq!(report.resets, 0);
        // Increase over the window corrects for the reset: the
        // post-reset 3 plus the later 6, never negative.
        assert_eq!(
            ingester
                .store()
                .increase(&requests_key("GET /healthz", "2xx"), 0, 40_000),
            Some(9.0)
        );
    }

    #[test]
    fn unmatched_route_is_one_bounded_series_set() {
        let mut ingester = RequestMetricsIngester::new("node-1");
        // However many concrete unknown paths were hit, the
        // snapshot carries the single `unmatched` entry, and ingest
        // creates exactly one route's worth of series for it: 4
        // status classes + latency sum + 11 buckets.
        let report = ingester.ingest(
            1_000,
            &RequestMetrics {
                routes: vec![route(UNMATCHED_ROUTE, 0, 500, 0, 500)],
            },
        );
        assert_eq!(report.rejected, 0);
        assert_eq!(ingester.store().series_count(), 4 + 1 + 11);
        ingester.ingest(
            16_000,
            &RequestMetrics {
                routes: vec![route(UNMATCHED_ROUTE, 0, 900, 0, 900)],
            },
        );
        assert_eq!(ingester.store().series_count(), 4 + 1 + 11);
        assert_eq!(
            ingester
                .store()
                .increase(&requests_key(UNMATCHED_ROUTE, "4xx"), 0, 20_000),
            Some(400.0)
        );
    }

    #[test]
    fn rejected_series_do_not_stop_the_others() {
        // A store capped at 2 series: the first route's first two
        // status series land, everything else is rejected, and the
        // pass still attempts (and counts) every series. A later
        // poll still updates the series that fit.
        let mut ingester = RequestMetricsIngester::with_config(
            "node-1",
            Config {
                max_series: 2,
                max_labels: MAX_LABELS,
                ..Config::default()
            },
        );
        let snapshot = |n: u64| RequestMetrics {
            routes: vec![route("GET /healthz", n, n, 0, n)],
        };
        let report = ingester.ingest(1_000, &snapshot(10));
        assert_eq!(report.ingested, 2);
        assert!(report.rejected > 0);
        assert_eq!(ingester.rejected_total(), report.rejected as u64);
        let report = ingester.ingest(16_000, &snapshot(30));
        assert_eq!(report.ingested, 2);
        assert_eq!(
            ingester
                .store()
                .increase(&requests_key("GET /healthz", "2xx"), 0, 20_000),
            Some(20.0)
        );
    }

    #[test]
    fn ingest_if_due_gates_to_the_collection_interval() {
        let mut ingester = RequestMetricsIngester::new("node-1");
        let snapshot = RequestMetrics::default();
        assert!(ingester.is_due(0));
        assert!(ingester.ingest_if_due(0, &snapshot).is_some());
        assert!(!ingester.is_due(crate::metrics::COLLECT_INTERVAL_MS - 1));
        assert!(ingester
            .ingest_if_due(crate::metrics::COLLECT_INTERVAL_MS - 1, &snapshot)
            .is_none());
        assert!(ingester
            .ingest_if_due(crate::metrics::COLLECT_INTERVAL_MS, &snapshot)
            .is_some());
    }
}
