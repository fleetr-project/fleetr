//! Pod log serving: the agent's log listener and the server's fetcher for it.
//!
//! `ctl logs` goes through the API (`GET /v1/Pod/{name}/logs`); the API server
//! resolves Pod -> Node -> `status.logAddress` and calls the [`LogFetcher`]
//! installed here ([`AgentLogFetcher`]), which dials the agent. The agent
//! ([`serve`]) answers from its on-disk log segments
//! ([`fleetr_agent::PodLogs`] under the agent's `--log-dir`).
//!
//! The wire is the peer transport's shape: one length-prefixed frame each way
//! over mutual TLS. The request frame is a JSON [`Request`] (Pod name plus the
//! historical [`LogQuery`], fleetr#145; a bare Pod name from an older server
//! still parses as the empty query); the response frame is a JSON
//! [`Response`]. Only a server member certificate (`node-<id>`, as on the
//! peer port) may fetch: the API route is Admin-only, and the agent does not
//! serve logs to admin or agent identities directly, so authorization has one
//! door. The dialing side verifies the agent's certificate against the Node
//! name, so a stale `logAddress` pointing at another Node's agent fails the
//! handshake instead of returning the wrong Pod's logs.
//!
//! The same listener also serves the metrics top query (fleetr#147):
//! a `{"metrics": {...}}` request frame answers this Node's
//! [`MetricsReport`] from the agent's collector, under the same
//! member-certificate rule, so `ctl top` has the same one
//! authorization door (`GET /v1/metrics`) as `ctl logs`. It also
//! serves the leader's indicator snapshot fetch (fleetr#236): a
//! `{"indicators": {}}` request frame answers the agent's cumulative
//! per-Deployment counters ([`crate::indicators`]) under the same
//! member-certificate rule; only the leader dials it, for rollout
//! analysis.
//!
//! When the server runs the cluster log aggregator (fleetr#293), the
//! installed fetcher is [`AggregatorLogFetcher`] wrapping the agent
//! fetcher: an agent answer stands as-is, but a failed fetch — or, for
//! a historical query, an empty one, which is how a deleted Pod's
//! fan-out hears from Nodes that never held it — falls back to the
//! records agents shipped to the aggregator, so logs survive the loss
//! of the Node that ran the Pod (fleetr#296). The API route already
//! authorized the caller; the fallback adds no second door.
//!
//! shortcut: the fetch returns a whole capped snapshot (at most
//! [`MAX_LOG_BYTES`], keeping the tail), optionally cut further by the
//! request's `tail_bytes` limit (fleetr#261); `ctl logs -f` still polls
//! this snapshot from fleetr-ctl. What remains is a true streaming route
//! with the fleetr-logs platform, for when the polling cost (re-fetching
//! the capped snapshot) starts to matter.

use crate::agent::LOG_CAPS;
use crate::indicators::{DeploymentIndicators, IndicatorTracker};
use crate::log_aggregator::AggregatorStore;
use crate::log_store::LogStore;
use crate::metrics::MetricsCollector;
use crate::peer::{peer_node_id, read_frame, MAX_FRAME};
use fleetr_agent::{ContainerKey, PodLogs};
use fleetr_api::http::{LogFetcher, LogQuery, MetricsQuery, MetricsReport};
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, ServerConfig};
use serde::{Deserialize, Serialize};
use std::future::Future;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::{TlsAcceptor, TlsConnector};

/// Largest log body one fetch returns; older output beyond it is dropped and
/// the truncation is marked in the text. Per-container retention is already
/// capped (see `LOG_CAPS`), so this only binds multi-container Pods.
pub const MAX_LOG_BYTES: usize = 16 << 20;
/// Largest JSON-escaped log body one fetch returns. The response travels in
/// one peer frame capped at `MAX_FRAME`, and JSON escaping expands a control
/// character to `\u00XX` (6 bytes), so a raw-byte cap alone lets a
/// control-character-heavy body overflow the frame. The 64-byte reserve
/// covers the `{"Logs":{"logs":""}}` envelope around the escaped body.
const MAX_ESCAPED_LOG_BYTES: usize = MAX_FRAME - 64;
/// Marker prepended when older output is dropped; it counts against both caps.
const TRUNCATION_MARKER: &str = "[fleetr: older log output truncated]\n";
/// Bound on one fetch: connect, handshake, request and the whole response.
const FETCH_TIMEOUT: Duration = Duration::from_secs(10);
/// Bound on the agent side's TLS handshake and request frame.
const SERVE_TIMEOUT: Duration = Duration::from_secs(10);

/// One request frame to the agent's log listener: Pod logs, or the
/// metrics top query (fleetr#147). Untagged, so the logs shape is
/// byte-identical to before metrics existed.
#[derive(Debug, Serialize, Deserialize)]
#[serde(untagged)]
enum Request {
    Metrics {
        metrics: MetricsQuery,
    },
    Indicators {
        indicators: IndicatorQuery,
    },
    Logs {
        pod: String,
        #[serde(default)]
        query: LogQuery,
        /// At most this many trailing bytes of the capped log body
        /// (fleetr#261). Absent (older servers, and the current
        /// fetcher) means the whole capped body; serialization skips
        /// it when absent so the frame stays byte-identical.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tail_bytes: Option<usize>,
    },
}

/// The indicator snapshot request: no parameters, the whole
/// cumulative snapshot answers (fleetr#236).
#[derive(Debug, Serialize, Deserialize)]
struct IndicatorQuery {}

/// One response frame from the agent's log listener.
#[derive(Debug, Serialize, Deserialize)]
enum Response {
    Logs {
        logs: String,
    },
    Metrics {
        report: MetricsReport,
    },
    Indicators {
        indicators: Vec<DeploymentIndicators>,
    },
    Error {
        error: String,
    },
}

fn frame(body: &[u8]) -> Vec<u8> {
    let mut out = (body.len() as u32).to_be_bytes().to_vec();
    out.extend(body);
    out
}

/// The server side: dials the agent at the address its Node registered.
pub struct AgentLogFetcher {
    tls: Arc<ClientConfig>,
    timeout: Duration,
}

impl AgentLogFetcher {
    pub fn new(tls: Arc<ClientConfig>) -> AgentLogFetcher {
        AgentLogFetcher {
            tls,
            timeout: FETCH_TIMEOUT,
        }
    }

    /// A fetcher with a caller-chosen bound instead of [`FETCH_TIMEOUT`].
    /// Tests that move frame-cap-sized payloads use a generous bound so
    /// CPU contention from parallel test binaries cannot trip the
    /// production timeout (fleetr#226); production keeps the default.
    #[cfg(test)]
    fn with_timeout(tls: Arc<ClientConfig>, timeout: Duration) -> AgentLogFetcher {
        AgentLogFetcher { tls, timeout }
    }

    /// Fetch at most `tail_bytes` trailing bytes of `pod`'s capped
    /// log body from the agent (fleetr#261), bounded like [`LogFetcher::fetch`].
    /// This is an inherent method, not part of the fleetr-api
    /// `LogFetcher` trait, so the API route and `ctl logs` polling
    /// are unchanged until they grow a tail parameter of their own.
    pub async fn fetch_tail(
        &self,
        node: &str,
        address: &str,
        pod: &str,
        query: &LogQuery,
        tail_bytes: usize,
    ) -> Result<String, String> {
        tokio::time::timeout(
            self.timeout,
            self.fetch_inner(node, address, pod, query, Some(tail_bytes)),
        )
        .await
        .map_err(|_| format!("agent did not answer within {:?}", self.timeout))?
    }

    async fn fetch_inner(
        &self,
        node: &str,
        address: &str,
        pod: &str,
        query: &LogQuery,
        tail_bytes: Option<usize>,
    ) -> Result<String, String> {
        let request = Request::Logs {
            pod: pod.to_string(),
            query: query.clone(),
            tail_bytes,
        };
        match dial_agent(&self.tls, node, address, &request).await? {
            Response::Logs { logs } => Ok(logs),
            Response::Error { error } => Err(error),
            Response::Metrics { .. } => Err("agent answered a log request with metrics".into()),
            Response::Indicators { .. } => {
                Err("agent answered a log request with indicators".into())
            }
        }
    }
}

/// Dial one agent's listener, send one request frame, read the
/// response frame. The agent's certificate is verified against the
/// Node name (see module docs).
async fn dial_agent(
    tls: &Arc<ClientConfig>,
    node: &str,
    address: &str,
    request: &Request,
) -> Result<Response, String> {
    let addr: SocketAddr = address
        .parse()
        .map_err(|_| format!("registered log address {address:?} is not a socket address"))?;
    let name = ServerName::try_from(node.to_string())
        .map_err(|e| format!("Node name {node:?} is not a certificate identity: {e}"))?;
    let tcp = TcpStream::connect(addr)
        .await
        .map_err(|e| format!("agent unreachable: {e}"))?;
    let mut stream = TlsConnector::from(tls.clone())
        .connect(name, tcp)
        .await
        .map_err(|e| format!("agent TLS handshake failed: {e}"))?;
    let request = serde_json::to_vec(request).expect("request always serializes");
    stream
        .write_all(&frame(&request))
        .await
        .map_err(|e| format!("sending the request failed: {e}"))?;
    stream
        .flush()
        .await
        .map_err(|e| format!("sending the request failed: {e}"))?;
    let body = read_frame(&mut stream)
        .await
        .map_err(|e| format!("reading the agent's answer failed: {e}"))?
        .ok_or_else(|| "agent closed the connection without answering".to_string())?;
    serde_json::from_slice::<Response>(&body)
        .map_err(|e| format!("agent answered with a malformed frame: {e}"))
}

/// Fetch one Node's top report from its agent (fleetr#147), bounded
/// by [`FETCH_TIMEOUT`] like a log fetch.
pub(crate) async fn fetch_metrics(
    tls: &Arc<ClientConfig>,
    node: &str,
    address: &str,
    query: &MetricsQuery,
) -> Result<MetricsReport, String> {
    let request = Request::Metrics { metrics: *query };
    let response = tokio::time::timeout(FETCH_TIMEOUT, dial_agent(tls, node, address, &request))
        .await
        .map_err(|_| format!("agent did not answer within {FETCH_TIMEOUT:?}"))??;
    match response {
        Response::Metrics { report } => Ok(report),
        Response::Error { error } => Err(error),
        Response::Logs { .. } => Err("agent answered a metrics request with logs".into()),
        Response::Indicators { .. } => {
            Err("agent answered a metrics request with indicators".into())
        }
    }
}

/// Fetch one Node's cumulative indicator snapshot from its agent
/// (fleetr#236), bounded by [`FETCH_TIMEOUT`] like a log fetch.
pub(crate) async fn fetch_indicators(
    tls: &Arc<ClientConfig>,
    node: &str,
    address: &str,
) -> Result<Vec<DeploymentIndicators>, String> {
    let request = Request::Indicators {
        indicators: IndicatorQuery {},
    };
    let response = tokio::time::timeout(FETCH_TIMEOUT, dial_agent(tls, node, address, &request))
        .await
        .map_err(|_| format!("agent did not answer within {FETCH_TIMEOUT:?}"))??;
    match response {
        Response::Indicators { indicators } => Ok(indicators),
        Response::Error { error } => Err(error),
        Response::Logs { .. } | Response::Metrics { .. } => {
            Err("agent answered an indicators request with something else".into())
        }
    }
}

impl LogFetcher for AgentLogFetcher {
    fn fetch<'a>(
        &'a self,
        node: &'a str,
        address: &'a str,
        pod: &'a str,
        query: &'a LogQuery,
    ) -> Pin<Box<dyn Future<Output = Result<String, String>> + Send + 'a>> {
        Box::pin(async move {
            tokio::time::timeout(
                self.timeout,
                self.fetch_inner(node, address, pod, query, None),
            )
            .await
            .map_err(|_| format!("agent did not answer within {:?}", self.timeout))?
        })
    }
}

/// How long a served historical answer suppresses the same
/// (Pod, query) arriving through a different Node. The deleted-Pod
/// fan-out in fleetr-api asks every Node in turn and concatenates;
/// without this, each Node that cannot answer would append the
/// aggregator's copy again. The window slides on every suppressed
/// call, so a fan-out over many dead Nodes (one fetch timeout each)
/// stays suppressed; a repeat through the same Node always serves.
const FANOUT_SUPPRESS: Duration = Duration::from_secs(30);

/// The identity of one historical log request, for fan-out
/// suppression: Pod, window, and label selector.
type ServedKey = (String, Option<u64>, Option<u64>, Vec<(String, String)>);

/// A [`LogFetcher`] that falls back to the cluster log aggregator
/// (fleetr#296): the inner (agent) fetcher is asked first and its
/// non-empty answer is returned unchanged — never merged with shipped
/// records, which would duplicate them. Only when the agent fetch
/// fails, or a historical query answers empty (a deleted Pod, or one
/// whose Node store already reclaimed the records), are the shipped
/// records in `store` served, honouring the query's window and label
/// selector and the same tail cap as an agent answer. With nothing
/// shipped, the agent's own error (or the empty answer) stands, so
/// "unavailable" stays distinct from "served from the aggregator".
///
/// shortcut: the deleted-Pod fan-out reaches this fetcher once per
/// Node with no marker tying the calls together, so exactly-once
/// across the fan-out is approximated by [`FANOUT_SUPPRESS`]: the
/// aggregator fallback is served at most once per window, but a
/// non-empty agent answer always stands, so distinct per-Node logs
/// are never suppressed. Two identical historical queries racing
/// through different Nodes can still see the fallback served to
/// only one of them. Revisit when the fleetr-api log route can ask
/// the aggregator once, outside the fan-out.
pub struct AggregatorLogFetcher {
    inner: Arc<dyn LogFetcher>,
    store: Arc<AggregatorStore>,
    /// Last non-empty historical answer per request: the Node it was
    /// served through and when.
    served: Mutex<std::collections::BTreeMap<ServedKey, (String, std::time::Instant)>>,
}

impl AggregatorLogFetcher {
    pub fn new(inner: Arc<dyn LogFetcher>, store: Arc<AggregatorStore>) -> AggregatorLogFetcher {
        AggregatorLogFetcher {
            inner,
            store,
            served: Mutex::new(std::collections::BTreeMap::new()),
        }
    }

    /// The shipped records matching `query` for `pod`, concatenated
    /// in (container, sequence) order and tail-capped like an agent
    /// answer; `None` when the aggregator holds nothing matching.
    fn aggregator_logs(&self, pod: &str, query: &LogQuery) -> Result<Option<String>, String> {
        let records = self.store.query(&fleetr_logs::Query {
            pod: Some(pod.to_string()),
            labels: query.labels.clone(),
            from_ms: query.since_ms.unwrap_or(0),
            to_ms: query.until_ms.unwrap_or(u64::MAX),
        })?;
        if records.is_empty() {
            return Ok(None);
        }
        let mut out = Vec::new();
        for record in records {
            out.extend(record.payload);
        }
        Ok(Some(cap_tail(String::from_utf8_lossy(&out).into_owned())))
    }

    /// Whether this historical request was already served non-empty
    /// through a different Node inside the suppression window (the
    /// deleted-Pod fan-out reaching its next Node). A suppressed
    /// call slides the window; a call through the serving Node, or
    /// after the window, is not suppressed.
    fn fanout_suppressed(&self, node: &str, pod: &str, query: &LogQuery) -> bool {
        if query.is_empty() {
            return false;
        }
        let key: ServedKey = (
            pod.to_string(),
            query.since_ms,
            query.until_ms,
            query
                .labels
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
        );
        let mut served = self.served.lock().expect("served-log lock poisoned");
        match served.get_mut(&key) {
            Some((served_node, at)) if served_node != node && at.elapsed() < FANOUT_SUPPRESS => {
                *at = std::time::Instant::now();
                true
            }
            _ => false,
        }
    }

    /// Remember a non-empty historical answer so the rest of a
    /// deleted-Pod fan-out does not append a second copy. Stale
    /// entries are pruned here, bounding the map by recent queries.
    fn note_served(&self, node: &str, pod: &str, query: &LogQuery) {
        if query.is_empty() {
            return;
        }
        let key: ServedKey = (
            pod.to_string(),
            query.since_ms,
            query.until_ms,
            query
                .labels
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
        );
        let mut served = self.served.lock().expect("served-log lock poisoned");
        served.retain(|_, (_, at)| at.elapsed() < FANOUT_SUPPRESS);
        served.insert(key, (node.to_string(), std::time::Instant::now()));
    }
}

impl LogFetcher for AggregatorLogFetcher {
    fn fetch<'a>(
        &'a self,
        node: &'a str,
        address: &'a str,
        pod: &'a str,
        query: &'a LogQuery,
    ) -> Pin<Box<dyn Future<Output = Result<String, String>> + Send + 'a>> {
        Box::pin(async move {
            // The agent is always asked first: a non-empty answer
            // stands even mid-fan-out, because another Node may hold
            // distinct stored logs for the same Pod name. Suppression
            // below only stops re-serving the aggregator fallback.
            match self.inner.fetch(node, address, pod, query).await {
                Ok(logs) if !logs.is_empty() => {
                    self.note_served(node, pod, query);
                    Ok(logs)
                }
                // A live fetch answering empty is the agent's word
                // that the Pod produced nothing; only a historical
                // query falls back on empty.
                Ok(logs) if query.is_empty() => Ok(logs),
                // Already served non-empty through another Node: this
                // Node has nothing of its own, so neither append the
                // aggregator copy again nor fail the fan-out.
                Ok(_) if self.fanout_suppressed(node, pod, query) => Ok(String::new()),
                Ok(_) => match self.aggregator_logs(pod, query) {
                    Ok(Some(logs)) => {
                        self.note_served(node, pod, query);
                        Ok(logs)
                    }
                    Ok(None) => Ok(String::new()),
                    Err(e) => Err(format!(
                        "no Node held stored logs of Pod {pod}, and reading the \
                         log aggregator failed: {e}"
                    )),
                },
                Err(_) if self.fanout_suppressed(node, pod, query) => Ok(String::new()),
                Err(agent_error) => match self.aggregator_logs(pod, query) {
                    Ok(Some(logs)) => {
                        self.note_served(node, pod, query);
                        Ok(logs)
                    }
                    Ok(None) => Err(agent_error),
                    Err(e) => Err(format!(
                        "{agent_error}; the log aggregator fallback also failed: {e}"
                    )),
                },
            }
        })
    }
}

/// The agent side: serve Pod logs from `log_dir` and the metrics
/// top query from `metrics` (this Node is `node`) on `listener`
/// forever. Connections without a server member certificate are
/// dropped unanswered.
pub async fn serve(
    listener: TcpListener,
    tls: Arc<ServerConfig>,
    log_dir: PathBuf,
    node: String,
    metrics: Arc<Mutex<MetricsCollector>>,
    indicators: Arc<IndicatorTracker>,
) {
    let acceptor = TlsAcceptor::from(tls);
    loop {
        let Ok((tcp, _)) = listener.accept().await else {
            tokio::time::sleep(Duration::from_millis(50)).await;
            continue;
        };
        let (acceptor, log_dir, node, metrics, indicators) = (
            acceptor.clone(),
            log_dir.clone(),
            node.clone(),
            metrics.clone(),
            indicators.clone(),
        );
        tokio::spawn(async move {
            let Ok(Ok(mut stream)) =
                tokio::time::timeout(SERVE_TIMEOUT, acceptor.accept(tcp)).await
            else {
                return;
            };
            let member = stream
                .get_ref()
                .1
                .peer_certificates()
                .and_then(|certs| certs.first())
                .and_then(|leaf| peer_node_id(leaf.as_ref()));
            if member.is_none() {
                eprintln!("fleetr agent: dropping log connection without a member certificate");
                // Drain the request frame before closing: closing with unread
                // data resets the connection, and the fetcher then reports a
                // reset instead of a clean unanswered close.
                let _ = tokio::time::timeout(SERVE_TIMEOUT, read_frame(&mut stream)).await;
                let _ = stream.shutdown().await;
                return;
            }
            let request = tokio::time::timeout(SERVE_TIMEOUT, read_frame(&mut stream)).await;
            let Ok(Ok(Some(body))) = request else {
                return;
            };
            let request = if body.first() == Some(&b'{') {
                serde_json::from_slice::<Request>(&body)
                    .map_err(|e| format!("log request is malformed: {e}"))
            } else {
                // An older server sends the bare Pod name: the empty query.
                std::str::from_utf8(&body)
                    .map(|pod| Request::Logs {
                        pod: pod.to_string(),
                        query: LogQuery::default(),
                        tail_bytes: None,
                    })
                    .map_err(|_| "log request is not a UTF-8 Pod name".to_string())
            };
            let response = match request {
                Ok(Request::Logs {
                    pod,
                    query,
                    tail_bytes,
                }) => match read_pod_logs_query(&log_dir, &pod, &query) {
                    Ok(logs) => Response::Logs {
                        logs: apply_tail(logs, tail_bytes),
                    },
                    Err(error) => Response::Error { error },
                },
                Ok(Request::Metrics { metrics: query }) => match query.validate() {
                    Ok(()) => {
                        let report = metrics
                            .lock()
                            .expect("metrics collector lock poisoned")
                            .top(&node, crate::server::now_ms(), query.window_ms);
                        Response::Metrics { report }
                    }
                    Err(e) => Response::Error {
                        error: match e {
                            fleetr_api::http::ClientError::BadRequest(m) => m,
                            other => format!("{other:?}"),
                        },
                    },
                },
                Ok(Request::Indicators { .. }) => Response::Indicators {
                    indicators: indicators.snapshot(),
                },
                Err(error) => Response::Error { error },
            };
            let body = serde_json::to_vec(&response).expect("response always serializes");
            let _ = stream.write_all(&frame(&body)).await;
            let _ = stream.flush().await;
        });
    }
}

/// The whole captured output of `pod` under `log_dir`: every container's
/// segments concatenated in container-name order. When the source
/// segments are gone (reclaimed after the Pod left this Node), the
/// node-local log store ([`crate::log_store`], fleetr#144) answers
/// instead, until its retention drops them. A Pod in neither place was
/// never captured here, or its stored logs expired.
pub fn read_pod_logs(log_dir: &Path, pod: &str) -> Result<String, String> {
    if pod.is_empty() || pod == "." || pod == ".." || pod.contains(['/', '\0']) {
        return Err(format!("invalid Pod name {pod:?}"));
    }
    let pod_dir = log_dir.join(pod);
    let mut containers: Vec<String> = match std::fs::read_dir(&pod_dir) {
        Ok(entries) => entries
            .filter_map(|e| e.ok())
            .filter(|e| e.path().is_dir())
            .filter_map(|e| e.file_name().into_string().ok())
            .collect(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(e) => return Err(format!("reading the log directory failed: {e}")),
    };
    if containers.is_empty() {
        if let Some(stored) = LogStore::new(log_dir).read_pod(pod)? {
            return Ok(cap_tail(stored));
        }
        return Err(format!(
            "logs of Pod {pod} are no longer on this Node: reclaimed after the Pod \
             left it, or never captured"
        ));
    }
    containers.sort();
    let logs = PodLogs::new(log_dir, LOG_CAPS);
    let mut out = Vec::new();
    for container in &containers {
        // Logs are addressed by Pod name only (the fetch carries no
        // uid) and segment directories are keyed by Pod/container
        // name, so the uid is unknown here: empty.
        let key = ContainerKey {
            pod: pod.to_string(),
            uid: String::new(),
            container: container.clone(),
        };
        let records = logs
            .read(&key, 0)
            .map_err(|e| format!("reading logs of container {container} failed: {e:?}"))?;
        for (_, record) in records {
            out.extend(record);
        }
    }
    Ok(cap_tail(String::from_utf8_lossy(&out).into_owned()))
}

/// [`read_pod_logs`] with a historical query (fleetr#145). The empty query
/// is the plain live fetch. A non-empty query reads the node-local log
/// store — records whose capture timestamp is inside the inclusive window
/// and whose segment label snapshot carries every selector pair — plus,
/// per container in name order after that container's shipped records,
/// the not-yet-shipped source records past the shipper's persisted
/// offset (fleetr#275), so the newest lines are not hidden until the
/// next agent tick and each record appears exactly once across the
/// shipped/unshipped boundary. Nothing matching — including a Pod this
/// Node never held — is `Ok("")`, not an error, so the API's deleted-Pod
/// fan-out can ask every Node and concatenate.
///
/// Unshipped records carrying a capture timestamp (fleetr-agent#63)
/// are filtered by that timestamp exactly, so a window ending in the
/// past sees one captured inside it and not one captured after it.
/// shortcut: an untimed legacy/v1 unshipped record has no capture
/// timestamp, so it is treated as captured at query time — included
/// only when the window reaches the present (`since_ms` absent or not
/// after now, and `until_ms` absent or not before now). Their label
/// filtering uses the stream's current label snapshot, which is empty
/// until the first ship pass, so a selector can hide a never-shipped
/// stream. A crash between a ship pass's segment sync and its state
/// write can also surface that one batch twice (shipped and still
/// past the persisted offset), the same bound the store already
/// accepts for re-shipping.
pub fn read_pod_logs_query(log_dir: &Path, pod: &str, query: &LogQuery) -> Result<String, String> {
    read_pod_logs_query_at(log_dir, pod, query, crate::server::now_ms())
}

/// [`read_pod_logs_query`] with the query time injected, so the
/// unshipped-records window rule is testable without the wall clock.
fn read_pod_logs_query_at(
    log_dir: &Path,
    pod: &str,
    query: &LogQuery,
    now_ms: u64,
) -> Result<String, String> {
    if query.is_empty() {
        return read_pod_logs(log_dir, pod);
    }
    if pod.is_empty() || pod == "." || pod == ".." || pod.contains(['/', '\0']) {
        return Err(format!("invalid Pod name {pod:?}"));
    }
    if let (Some(since), Some(until)) = (query.since_ms, query.until_ms) {
        if since > until {
            return Err(format!(
                "log query since_ms {since} is after until_ms {until}"
            ));
        }
    }
    let store = LogStore::new(log_dir);
    let records = store.query(&fleetr_logs::Query {
        pod: Some(pod.to_string()),
        labels: query.labels.clone(),
        from_ms: query.since_ms.unwrap_or(0),
        to_ms: query.until_ms.unwrap_or(u64::MAX),
    })?;
    // Group by container (the store returns container-name order), then
    // append each container's unshipped tail after its shipped records.
    let mut by_container: std::collections::BTreeMap<String, Vec<u8>> =
        std::collections::BTreeMap::new();
    for record in records {
        by_container
            .entry(record.container)
            .or_default()
            .extend(record.payload);
    }
    for (container, payload) in store.unshipped(
        pod,
        &query.labels,
        query.since_ms.unwrap_or(0),
        query.until_ms.unwrap_or(u64::MAX),
        now_ms,
    )? {
        by_container.entry(container).or_default().extend(payload);
    }
    let mut out = Vec::new();
    for payload in by_container.into_values() {
        out.extend(payload);
    }
    Ok(cap_tail(String::from_utf8_lossy(&out).into_owned()))
}

/// Bytes `c` occupies inside a JSON string as serde_json writes it: quotes,
/// backslashes and the short escapes take 2, other control characters take
/// the 6-byte `\u00XX` form, everything else is its UTF-8 length.
fn escaped_len(c: char) -> usize {
    match c {
        '"' | '\\' | '\n' | '\r' | '\t' | '\u{8}' | '\u{c}' => 2,
        c if (c as u32) < 0x20 => 6,
        c => c.len_utf8(),
    }
}

/// Keep the newest output that fits both caps — at most [`MAX_LOG_BYTES`]
/// raw and at most [`MAX_ESCAPED_LOG_BYTES`] JSON-escaped, so the response
/// frame always stays under `MAX_FRAME` — dropping the head and marking the
/// truncation, on a char boundary. Output that fits both caps is unchanged.
fn cap_tail(logs: String) -> String {
    if logs.len() <= MAX_LOG_BYTES
        && logs.chars().map(escaped_len).sum::<usize>() <= MAX_ESCAPED_LOG_BYTES
    {
        return logs;
    }
    let raw_budget = MAX_LOG_BYTES - TRUNCATION_MARKER.len();
    let escaped_budget =
        MAX_ESCAPED_LOG_BYTES - TRUNCATION_MARKER.chars().map(escaped_len).sum::<usize>();
    let (mut raw, mut escaped, mut cut) = (0usize, 0usize, logs.len());
    for (i, c) in logs.char_indices().rev() {
        if raw + c.len_utf8() > raw_budget || escaped + escaped_len(c) > escaped_budget {
            break;
        }
        raw += c.len_utf8();
        escaped += escaped_len(c);
        cut = i;
    }
    format!("{TRUNCATION_MARKER}{}", &logs[cut..])
}

/// Cut the already-capped log body to at most `limit` trailing bytes
/// (fleetr#261), on a char boundary, so a multi-byte char straddling
/// the cut is dropped whole rather than split and the result may be
/// shorter than `limit`. No limit, or a limit at least the body
/// length, returns the body unchanged. When the cap already dropped
/// older output (the body starts with [`TRUNCATION_MARKER`]) and the
/// limit can hold the marker plus some output, the marker is kept
/// within the limit so the truncation stays marked; a plain tail cut
/// of an uncapped body adds no marker, the caller asked for the tail.
fn apply_tail(logs: String, tail_bytes: Option<usize>) -> String {
    let Some(limit) = tail_bytes else {
        return logs;
    };
    if logs.len() <= limit {
        return logs;
    }
    if limit == 0 {
        return String::new();
    }
    if let Some(rest) = logs.strip_prefix(TRUNCATION_MARKER) {
        if limit > TRUNCATION_MARKER.len() {
            let budget = limit - TRUNCATION_MARKER.len();
            return format!("{TRUNCATION_MARKER}{}", tail_slice(rest, budget));
        }
    }
    tail_slice(&logs, limit).to_string()
}

/// The longest suffix of `s` of at most `limit` bytes that starts on a
/// char boundary.
fn tail_slice(s: &str, limit: usize) -> &str {
    if s.len() <= limit {
        return s;
    }
    let mut cut = s.len() - limit;
    while !s.is_char_boundary(cut) {
        cut += 1;
    }
    &s[cut..]
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleetr_agent::sync::fake::FakeRuntime;
    use fleetr_agent::ContainerRuntime;

    fn tmp(name: &str) -> PathBuf {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let d = std::env::temp_dir().join(format!("fleetr-logs-{}-{name}-{n}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        d
    }

    /// Capture `output` as container `container` of Pod `pod` in real
    /// segments, stamped at 1_000 ms so window tests are deterministic.
    fn capture(root: &Path, pod: &str, container: &str, output: &[u8]) {
        capture_at(root, pod, container, output, 1_000);
    }

    fn capture_at(root: &Path, pod: &str, container: &str, output: &[u8], captured_ms: u64) {
        let mut rt = FakeRuntime::default();
        let key = ContainerKey {
            pod: pod.into(),
            uid: String::new(),
            container: container.into(),
        };
        let mut logs = PodLogs::new(root, LOG_CAPS);
        let spec = fleetr_api::types::Container {
            name: container.into(),
            image: "img".into(),
            ..Default::default()
        };
        rt.start(&key, &spec, true).unwrap();
        rt.emit(&key, output);
        assert!(logs.pump_at(&mut rt, captured_ms).is_empty());
    }

    #[test]
    fn read_pod_logs_concatenates_containers_in_name_order() {
        let root = tmp("order");
        capture(&root, "web-0", "sidecar", b"sidecar line\n");
        capture(&root, "web-0", "main", b"main line\n");
        let got = read_pod_logs(&root, "web-0").unwrap();
        // Each capture also records the fake runtime's "started img" line.
        assert_eq!(
            got, "started img\nmain line\nstarted img\nsidecar line\n",
            "main before sidecar, records in capture order"
        );
    }

    #[test]
    fn read_pod_logs_distinguishes_reclaimed_and_bad_names() {
        let root = tmp("gone");
        capture(&root, "web-0", "main", b"hi\n");
        let err = read_pod_logs(&root, "deleted-0").unwrap_err();
        assert!(err.contains("no longer on this Node"), "{err}");
        for bad in ["", ".", "..", "../web-0", "a/b"] {
            let err = read_pod_logs(&root, bad).unwrap_err();
            assert!(err.contains("invalid Pod name"), "{bad}: {err}");
        }
    }

    #[test]
    fn read_pod_logs_falls_back_to_the_store_after_reclaim() {
        let root = tmp("store");
        capture(&root, "web-0", "main", b"hello\n");
        let report = LogStore::new(&root).ship(&Default::default(), 1_000);
        assert!(report.errors.is_empty(), "{:?}", report.errors);
        // Source segments reclaimed with the deleted Pod; the store
        // still answers (fleetr#144 acceptance).
        std::fs::remove_dir_all(root.join("web-0")).unwrap();
        assert_eq!(
            read_pod_logs(&root, "web-0").unwrap(),
            "started img\nhello\n"
        );
    }

    #[test]
    fn query_over_deleted_pod_filters_by_time_and_labels() {
        let root = tmp("query");
        capture(&root, "web-0", "main", b"hello\n");
        let labels = std::collections::BTreeMap::from([(
            "web-0".to_string(),
            std::collections::BTreeMap::from([("app".to_string(), "web".to_string())]),
        )]);
        let report = LogStore::new(&root).ship(&labels, 1_000);
        assert!(report.errors.is_empty(), "{:?}", report.errors);
        // Deleted Pod: source segments reclaimed, only the store answers.
        std::fs::remove_dir_all(root.join("web-0")).unwrap();
        let query = |since, until, app: Option<&str>| LogQuery {
            since_ms: since,
            until_ms: until,
            labels: app
                .map(|v| std::collections::BTreeMap::from([("app".to_string(), v.to_string())]))
                .unwrap_or_default(),
        };
        // Inclusive bounds: shipped at 1000, both ends include it.
        assert_eq!(
            read_pod_logs_query(
                &root,
                "web-0",
                &query(Some(1_000), Some(1_000), Some("web"))
            )
            .unwrap(),
            "started img\nhello\n"
        );
        // Just outside the window on either side: empty, not an error.
        assert_eq!(
            read_pod_logs_query(&root, "web-0", &query(Some(1_001), None, None)).unwrap(),
            ""
        );
        assert_eq!(
            read_pod_logs_query(&root, "web-0", &query(None, Some(999), None)).unwrap(),
            ""
        );
        // Label mismatch and a Pod this Node never held: empty, not an error
        // (the API fan-out asks every Node).
        assert_eq!(
            read_pod_logs_query(&root, "web-0", &query(None, None, Some("db"))).unwrap(),
            ""
        );
        assert_eq!(
            read_pod_logs_query(&root, "gone-0", &query(Some(0), None, None)).unwrap(),
            ""
        );
        // Inverted window is a clear error, never a silent empty.
        let err = read_pod_logs_query(&root, "web-0", &query(Some(2_000), Some(1_000), None))
            .unwrap_err();
        assert!(err.contains("since_ms"), "{err}");
    }

    fn log_query(since: Option<u64>, until: Option<u64>, app: Option<&str>) -> LogQuery {
        LogQuery {
            since_ms: since,
            until_ms: until,
            labels: app
                .map(|v| std::collections::BTreeMap::from([("app".to_string(), v.to_string())]))
                .unwrap_or_default(),
        }
    }

    #[test]
    fn query_unshipped_records_filter_by_capture_time() {
        let root = tmp("query-unshipped");
        capture(&root, "web-0", "main", b"shipped\n");
        let labels = std::collections::BTreeMap::from([(
            "web-0".to_string(),
            std::collections::BTreeMap::from([("app".to_string(), "web".to_string())]),
        )]);
        let report = LogStore::new(&root).ship(&labels, 1_000);
        assert!(report.errors.is_empty(), "{:?}", report.errors);
        // Captured after the ship pass: not in the store yet.
        capture_at(&root, "web-0", "main", b"fresh\n", 1_500);
        let at = |since, until, app| {
            read_pod_logs_query_at(&root, "web-0", &log_query(since, until, app), 2_000).unwrap()
        };
        // Window reaching the present (until == now): shipped plus
        // unshipped, each record exactly once across the boundary.
        assert_eq!(
            at(Some(0), Some(2_000), None),
            "started img\nshipped\nstarted img\nfresh\n"
        );
        assert_eq!(
            at(Some(0), None, Some("web")),
            "started img\nshipped\nstarted img\nfresh\n",
            "matching selector keeps the unshipped tail"
        );
        // Window ending in the past but covering the unshipped
        // record's capture time: it is included, filtered by capture
        // time exactly (fleetr#280), not hidden until shipped.
        assert_eq!(
            at(Some(0), Some(1_500), None),
            "started img\nshipped\nstarted img\nfresh\n"
        );
        // Just before its capture time, and a window holding only the
        // unshipped record: exact on both bounds.
        assert_eq!(at(Some(0), Some(1_499), None), "started img\nshipped\n");
        assert_eq!(at(Some(1_500), Some(1_500), None), "started img\nfresh\n");
        assert_eq!(at(None, Some(1_000), None), "started img\nshipped\n");
        // Window starting after now: neither half matches.
        assert_eq!(at(Some(2_001), None, None), "");
        // A selector the stream does not carry excludes unshipped too.
        assert_eq!(at(Some(0), None, Some("db")), "");
        // A Pod this Node never held is still Ok(""), not an error.
        assert_eq!(
            read_pod_logs_query_at(&root, "gone-0", &log_query(Some(0), None, None), 2_000)
                .unwrap(),
            ""
        );
        // The public wrapper uses the wall clock as "now": an open
        // window reaches the present and sees the unshipped tail.
        assert_eq!(
            read_pod_logs_query(&root, "web-0", &log_query(Some(0), None, None)).unwrap(),
            "started img\nshipped\nstarted img\nfresh\n"
        );
    }

    #[test]
    fn query_untimed_unshipped_records_fall_back_to_query_time() {
        let root = tmp("query-unshipped-untimed");
        // A legacy/untimed source record: `append` stores no capture
        // time, so the window rule treats it as captured at query time.
        let dir = root.join("web-0").join("main");
        let mut writer = fleetr_agent::SegmentWriter::open(&dir, LOG_CAPS).unwrap();
        writer.append(b"untimed\n").unwrap();
        drop(writer);
        let at = |since, until| {
            read_pod_logs_query_at(&root, "web-0", &log_query(since, until, None), 2_000).unwrap()
        };
        // Window reaching the present sees it; a past window does not.
        assert_eq!(at(Some(0), Some(2_000)), "untimed\n");
        assert_eq!(at(Some(0), Some(1_999)), "");
        assert_eq!(at(Some(2_001), None), "");
    }

    #[test]
    fn query_unshipped_tail_follows_each_container_in_name_order() {
        let root = tmp("query-unshipped-order");
        capture(&root, "web-0", "sidecar", b"sidecar shipped\n");
        capture(&root, "web-0", "main", b"main shipped\n");
        let report = LogStore::new(&root).ship(&Default::default(), 1_000);
        assert!(report.errors.is_empty(), "{:?}", report.errors);
        capture(&root, "web-0", "sidecar", b"sidecar fresh\n");
        capture(&root, "web-0", "main", b"main fresh\n");
        // Each container's unshipped tail follows its own shipped
        // records, containers in name order, no duplicates.
        assert_eq!(
            read_pod_logs_query_at(&root, "web-0", &log_query(Some(0), None, None), 2_000).unwrap(),
            "started img\nmain shipped\nstarted img\nmain fresh\n\
             started img\nsidecar shipped\nstarted img\nsidecar fresh\n"
        );
    }

    #[test]
    fn query_unshipped_tail_of_recreated_pod_starts_from_its_first_record() {
        let root = tmp("query-unshipped-recreated");
        capture(&root, "web-0", "main", b"old incarnation\n");
        let store = LogStore::new(&root);
        assert!(store.ship(&Default::default(), 1_000).errors.is_empty());
        // Pod deleted (source reclaimed, absence marked), then recreated
        // under the same name: its source offsets restart at 0, below
        // the persisted shipper offset.
        std::fs::remove_dir_all(root.join("web-0")).unwrap();
        assert!(store.ship(&Default::default(), 1_500).errors.is_empty());
        capture(&root, "web-0", "main", b"new incarnation\n");
        assert_eq!(
            read_pod_logs_query_at(&root, "web-0", &log_query(Some(0), None, None), 2_000).unwrap(),
            "started img\nold incarnation\nstarted img\nnew incarnation\n"
        );
    }

    #[test]
    fn query_tail_cap_bounds_the_combined_shipped_and_unshipped_output() {
        let root = tmp("query-unshipped-cap");
        // Container "a" ships one 9 MiB record; container "b" holds a
        // 9 MiB record not yet shipped. Combined they exceed the cap.
        let write = |container: &str, fill: u8, end: &[u8]| {
            let dir = root.join("web-0").join(container);
            let mut writer = fleetr_agent::SegmentWriter::open(&dir, LOG_CAPS).unwrap();
            let mut payload = vec![fill; 9 << 20];
            payload.extend(end);
            writer.append(&payload).unwrap();
        };
        write("a", b'a', b"END-A\n");
        let report = LogStore::new(&root).ship(&Default::default(), 1_000);
        assert!(report.errors.is_empty(), "{:?}", report.errors);
        write("b", b'b', b"END-B\n");
        let got =
            read_pod_logs_query_at(&root, "web-0", &log_query(Some(0), None, None), 2_000).unwrap();
        assert!(got.len() <= MAX_LOG_BYTES, "len {}", got.len());
        assert!(got.starts_with(TRUNCATION_MARKER), "truncation marked");
        assert!(got.ends_with("END-B\n"), "newest (unshipped) tail kept");
        assert!(
            got.bytes().filter(|b| *b == b'a').count() < (9 << 20),
            "oldest shipped output dropped to fit the cap"
        );
        // The request tail limit cuts the combined body further.
        assert_eq!(apply_tail(got, Some(6)), "END-B\n");
    }

    #[test]
    fn apply_tail_cuts_to_the_trailing_bytes() {
        // Smaller than the body: exactly the tail, no marker added.
        assert_eq!(apply_tail("0123456789".into(), Some(4)), "6789");
        assert_eq!(apply_tail("0123456789".into(), Some(0)), "");
        // Larger than (or equal to) the body: the whole body.
        assert_eq!(apply_tail("short\n".into(), Some(100)), "short\n");
        assert_eq!(apply_tail("short\n".into(), Some(6)), "short\n");
        // Absent: byte-identical to today.
        assert_eq!(apply_tail("short\n".into(), None), "short\n");
        // A multi-byte char straddling the cut is dropped whole, never
        // split: "a\u{e9}bc" is 5 bytes, a 3-byte tail would start
        // inside the 2-byte \u{e9}.
        assert_eq!(apply_tail("a\u{e9}bc".into(), Some(3)), "bc");
        assert_eq!(apply_tail("a\u{e9}bc".into(), Some(4)), "\u{e9}bc");
        // A body the cap already truncated keeps its marker within
        // the limit instead of silently losing the truncation note.
        let capped = format!("{TRUNCATION_MARKER}0123456789");
        let limit = TRUNCATION_MARKER.len() + 4;
        let got = apply_tail(capped.clone(), Some(limit));
        assert_eq!(got, format!("{TRUNCATION_MARKER}6789"));
        assert_eq!(got.len(), limit);
        // A limit too small to hold the marker is still an exact tail.
        assert_eq!(apply_tail(capped, Some(4)), "6789");
    }

    #[test]
    fn log_request_frame_tail_bytes_is_optional_and_absent_by_default() {
        // The current JSON form (no tail_bytes) still parses, as absent.
        let current = br#"{"pod":"web-0","query":{"since_ms":null,"until_ms":null,"labels":{}}}"#;
        match serde_json::from_slice::<Request>(current).unwrap() {
            Request::Logs {
                pod, tail_bytes, ..
            } => {
                assert_eq!(pod, "web-0");
                assert_eq!(tail_bytes, None);
            }
            _ => panic!("current frame must parse as a log request"),
        }
        // The new field parses when present.
        let with_tail = br#"{"pod":"web-0","tail_bytes":5}"#;
        match serde_json::from_slice::<Request>(with_tail).unwrap() {
            Request::Logs { tail_bytes, .. } => assert_eq!(tail_bytes, Some(5)),
            _ => panic!("tail frame must parse as a log request"),
        }
        // Serializing without a tail is byte-identical to the frame
        // before fleetr#261: no tail_bytes key at all.
        let frame = serde_json::to_string(&Request::Logs {
            pod: "web-0".into(),
            query: LogQuery::default(),
            tail_bytes: None,
        })
        .unwrap();
        assert!(!frame.contains("tail_bytes"), "{frame}");
        let frame = serde_json::to_string(&Request::Logs {
            pod: "web-0".into(),
            query: LogQuery::default(),
            tail_bytes: Some(5),
        })
        .unwrap();
        assert!(frame.contains(r#""tail_bytes":5"#), "{frame}");
    }

    #[test]
    fn cap_tail_keeps_the_newest_bytes_and_marks_truncation() {
        assert_eq!(cap_tail("short\n".into()), "short\n");
        let big = format!("HEAD{}TAIL", "x".repeat(MAX_LOG_BYTES));
        let capped = cap_tail(big);
        assert!(capped.starts_with("[fleetr: older log output truncated]\n"),);
        assert!(capped.ends_with("TAIL"));
        assert!(!capped.contains("HEAD"));
    }

    #[test]
    fn cap_tail_bounds_the_json_frame_for_control_characters() {
        // A body at the raw cap, all control characters: unescaped it fits
        // MAX_LOG_BYTES, but its JSON form is ~6x larger and would overflow
        // the peer frame. The capped body must serialize under MAX_FRAME.
        let big = format!("HEAD{}TAIL", "\u{1}".repeat(MAX_LOG_BYTES));
        let capped = cap_tail(big);
        assert!(capped.starts_with(TRUNCATION_MARKER));
        assert!(capped.ends_with("TAIL"));
        assert!(!capped.contains("HEAD"));
        assert!(capped.len() <= MAX_LOG_BYTES);
        let frame = serde_json::to_vec(&Response::Logs { logs: capped }).unwrap();
        assert!(
            frame.len() <= MAX_FRAME,
            "JSON frame {} exceeds MAX_FRAME {MAX_FRAME}",
            frame.len()
        );
        // Escaping math matches serde_json for every escape class.
        for c in [
            '"', '\\', '\n', '\r', '\t', '\u{8}', '\u{c}', '\u{1}', '\u{1f}', 'a', 'é',
        ] {
            let json = serde_json::to_string(&c.to_string()).unwrap();
            assert_eq!(json.len() - 2, escaped_len(c), "escaped_len({c:?})");
        }
    }

    /// End to end: two containers whose combined control-character output
    /// (2 x 6 MiB raw, ~72 MiB JSON-escaped) exceeds the 64 MiB peer frame
    /// cap, so without the escaped cap the fetch would fail with a
    /// frame-too-large error; through the real listener and fetcher it
    /// returns the truncated tail instead. The payload is only as large
    /// as that proof needs, and the fetcher gets a generous test timeout:
    /// at 2 x 9 MiB under the production 10 s bound this timed out under
    /// parallel compile load (fleetr#226).
    #[tokio::test]
    async fn fetcher_returns_control_character_heavy_multi_container_logs() {
        use std::time::SystemTime;
        let root = tmp("ctrl");
        let chunk = vec![1u8; 6 << 20];
        capture(&root, "web-0", "main", &chunk);
        capture(&root, "web-0", "sidecar", &chunk);

        let now = SystemTime::now();
        let validity = Duration::from_secs(3600);
        let ca = fleetr_pki::Ca::generate("fleetr-ca", now, validity).unwrap();
        let agent_leaf = ca.issue("agent-a", now, validity).unwrap();
        let server_tls = Arc::new(fleetr_pki::server_config(ca.cert(), &agent_leaf).unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(serve(
            listener,
            server_tls,
            root,
            "agent-a".into(),
            Arc::new(Mutex::new(MetricsCollector::new())),
            Arc::new(IndicatorTracker::new()),
        ));
        let leaf = ca.issue("node-1", now, validity).unwrap();
        let fetcher = AgentLogFetcher::with_timeout(
            Arc::new(fleetr_pki::client_config(ca.cert(), &leaf).unwrap()),
            Duration::from_secs(120),
        );
        let got = fetcher
            .fetch("agent-a", &addr.to_string(), "web-0", &LogQuery::default())
            .await
            .unwrap();
        assert!(
            got.starts_with("[fleetr: older log output truncated]\n"),
            "truncation is marked"
        );
        assert!(got.len() <= MAX_LOG_BYTES);
        assert!(got.contains('\u{1}'), "control-character output survives");
    }

    /// Loopback over real mutual TLS: a `node-1` fetcher gets the segments; an
    /// `admin` identity is dropped unanswered; a dead address and a wrong Node
    /// name (certificate mismatch) are distinct errors.
    #[tokio::test]
    async fn fetcher_and_listener_over_mutual_tls() {
        use std::time::SystemTime;
        let root = tmp("tls");
        capture(&root, "web-0", "main", b"hello\n");

        let now = SystemTime::now();
        let validity = Duration::from_secs(3600);
        let ca = fleetr_pki::Ca::generate("fleetr-ca", now, validity).unwrap();
        let agent_leaf = ca.issue("agent-a", now, validity).unwrap();
        let server_tls = Arc::new(fleetr_pki::server_config(ca.cert(), &agent_leaf).unwrap());
        // Seed the collector so the metrics request has data to answer.
        let mut collector = MetricsCollector::new();
        let sample = crate::metrics::ContainerSample {
            pod: "web-0".into(),
            container: "main".into(),
            deployment: Some("web".into()),
            stats: fleetr_agent::ContainerStats {
                cpu_usage_usec: Some(1_500_000),
                memory_bytes: Some(2_048),
            },
            restarts: 1,
        };
        collector.collect(
            crate::server::now_ms(),
            "agent-a",
            fleetr_api::types::Resources {
                cpu_millis: 4_000,
                memory_bytes: 8_000_000,
            },
            &[sample],
        );
        // Seed the indicator tracker so the snapshot fetch has data.
        let tracker = Arc::new(IndicatorTracker::new());
        tracker.record("web", false, 12);
        tracker.record("web", true, 900);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(serve(
            listener,
            server_tls,
            root,
            "agent-a".into(),
            Arc::new(Mutex::new(collector)),
            tracker,
        ));

        let client = |identity: &str| {
            let leaf = ca.issue(identity, now, validity).unwrap();
            Arc::new(fleetr_pki::client_config(ca.cert(), &leaf).unwrap())
        };
        let fetcher = AgentLogFetcher::new(client("node-1"));
        assert_eq!(
            fetcher
                .fetch("agent-a", &addr.to_string(), "web-0", &LogQuery::default())
                .await
                .unwrap(),
            "started img\nhello\n"
        );
        // Tail limit over the same listener (fleetr#261): only the
        // trailing bytes come back.
        assert_eq!(
            fetcher
                .fetch_tail(
                    "agent-a",
                    &addr.to_string(),
                    "web-0",
                    &LogQuery::default(),
                    6
                )
                .await
                .unwrap(),
            "hello\n"
        );
        // Reclaimed Pod: the agent's own error, not a transport failure.
        let err = fetcher
            .fetch("agent-a", &addr.to_string(), "gone-0", &LogQuery::default())
            .await
            .unwrap_err();
        assert!(err.contains("no longer on this Node"), "{err}");
        // Wrong Node name: the certificate does not match, handshake fails.
        let err = fetcher
            .fetch("agent-b", &addr.to_string(), "web-0", &LogQuery::default())
            .await
            .unwrap_err();
        assert!(err.contains("TLS handshake"), "{err}");
        // Metrics top over the same listener (fleetr#147): seeded
        // Pod and Node rows come back; an invalid window is the
        // agent's error, not a report.
        let report = fetch_metrics(
            &client("node-1"),
            "agent-a",
            &addr.to_string(),
            &MetricsQuery::default(),
        )
        .await
        .unwrap();
        assert_eq!(report.pods.len(), 1);
        assert_eq!(report.pods[0].pod, "web-0");
        assert_eq!(report.pods[0].memory_bytes, Some(2_048.0));
        assert!(!report.pods[0].stale);
        assert_eq!(report.nodes[0].node, "agent-a");
        assert_eq!(report.nodes[0].cpu_capacity_millis, Some(4_000.0));
        let err = fetch_metrics(
            &client("node-1"),
            "agent-a",
            &addr.to_string(),
            &MetricsQuery { window_ms: 1 },
        )
        .await
        .unwrap_err();
        assert!(err.contains("window"), "{err}");
        // Indicator snapshot over the same listener (fleetr#236):
        // the seeded cumulative counters come back.
        let indicators = fetch_indicators(&client("node-1"), "agent-a", &addr.to_string())
            .await
            .unwrap();
        assert_eq!(indicators.len(), 1);
        assert_eq!(indicators[0].deployment, "web");
        assert_eq!(
            (indicators[0].requests_total, indicators[0].errors_total),
            (2, 1)
        );
        // Admin may not fetch directly from the agent.
        let admin = AgentLogFetcher::new(client("admin"));
        let err = admin
            .fetch("agent-a", &addr.to_string(), "web-0", &LogQuery::default())
            .await
            .unwrap_err();
        assert!(err.contains("without answering"), "{err}");
        // Dead address and malformed address are distinct.
        let dead = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dead_addr = dead.local_addr().unwrap();
        drop(dead);
        let err = fetcher
            .fetch(
                "agent-a",
                &dead_addr.to_string(),
                "web-0",
                &LogQuery::default(),
            )
            .await
            .unwrap_err();
        assert!(err.contains("agent unreachable"), "{err}");
        let err = fetcher
            .fetch("agent-a", "not-an-addr", "web-0", &LogQuery::default())
            .await
            .unwrap_err();
        assert!(err.contains("not a socket address"), "{err}");
    }

    /// The injected timeout is the bound that fires: against a listener
    /// that accepts and then never speaks, a 50 ms fetcher fails with the
    /// timeout error instead of hanging for the production bound. This
    /// fails if `with_timeout` is ignored and `FETCH_TIMEOUT` always used.
    #[tokio::test]
    async fn fetcher_honours_the_injected_timeout() {
        use std::time::SystemTime;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        // Accept and hold the connection open without a TLS hello.
        tokio::spawn(async move {
            let _held = listener.accept().await;
            tokio::time::sleep(Duration::from_secs(30)).await;
        });
        let now = SystemTime::now();
        let validity = Duration::from_secs(3600);
        let ca = fleetr_pki::Ca::generate("fleetr-ca", now, validity).unwrap();
        let leaf = ca.issue("node-1", now, validity).unwrap();
        let fetcher = AgentLogFetcher::with_timeout(
            Arc::new(fleetr_pki::client_config(ca.cert(), &leaf).unwrap()),
            Duration::from_millis(50),
        );
        let err = fetcher
            .fetch("agent-a", &addr.to_string(), "web-0", &LogQuery::default())
            .await
            .unwrap_err();
        assert!(err.contains("did not answer within 50ms"), "{err}");
        // Production construction keeps the production bound.
        assert_eq!(
            AgentLogFetcher::new(fetcher.tls.clone()).timeout,
            FETCH_TIMEOUT
        );
    }

    /// An inner fetcher answering per Node name, for the aggregator
    /// fallback tests (fleetr#296): no TLS, the wrapper's decision is
    /// what is under test.
    struct FakeFetcher(std::collections::BTreeMap<String, Result<String, String>>);

    impl LogFetcher for FakeFetcher {
        fn fetch<'a>(
            &'a self,
            node: &'a str,
            _address: &'a str,
            _pod: &'a str,
            _query: &'a LogQuery,
        ) -> Pin<Box<dyn Future<Output = Result<String, String>> + Send + 'a>> {
            let answer = self
                .0
                .get(node)
                .cloned()
                .unwrap_or_else(|| Err(format!("agent unreachable: no fake for {node}")));
            Box::pin(async move { answer })
        }
    }

    /// Ship `payloads` (one record each, stamped 1_000 ms apart
    /// starting at 1_000) for `web-0`/`main` into a fresh aggregator
    /// store under `root`, labelled `app=web`.
    fn shipped_store(root: &Path, payloads: &[&[u8]]) -> Arc<AggregatorStore> {
        use fleetr_logs::ship::{ShipBatch, ShipMessage};
        let store = Arc::new(AggregatorStore::new(
            root,
            crate::log_aggregator::DEFAULT_CAPS,
        ));
        let mut bytes = Vec::new();
        for (i, payload) in payloads.iter().enumerate() {
            bytes.extend(
                fleetr_logs::record::encode(&fleetr_logs::Record {
                    seq: i as u64,
                    ts_ms: 1_000 + i as u64,
                    stream: fleetr_logs::Stream::Stdout,
                    pod: "web-0".into(),
                    container: "main".into(),
                    payload: payload.to_vec(),
                })
                .unwrap(),
            );
        }
        let labels = std::collections::BTreeMap::from([("app".to_string(), "web".to_string())]);
        let response = store
            .receive(
                &ShipMessage::Batch(ShipBatch {
                    pod: "web-0".into(),
                    container: "main".into(),
                    base_seq: 0,
                    count: payloads.len(),
                    bytes,
                }),
                &labels,
                2_000,
            )
            .unwrap();
        assert!(
            matches!(response, fleetr_logs::ship::Response::Ack { .. }),
            "{response:?}"
        );
        store
    }

    fn fake_fetcher(
        answers: &[(&str, Result<&str, &str>)],
        store: Arc<AggregatorStore>,
    ) -> AggregatorLogFetcher {
        AggregatorLogFetcher::new(
            Arc::new(FakeFetcher(
                answers
                    .iter()
                    .map(|(node, answer)| {
                        (
                            node.to_string(),
                            answer.map(str::to_string).map_err(str::to_string),
                        )
                    })
                    .collect(),
            )),
            store,
        )
    }

    /// Agent down: the shipped records answer, in order, cut by the
    /// query window and label selector; a selector matching nothing
    /// shipped keeps the agent's unavailable error.
    #[tokio::test]
    async fn aggregator_fallback_serves_shipped_records_when_agent_down() {
        let root = tmp("agg-down");
        let store = shipped_store(&root, &[b"one\n", b"two\n", b"three\n"]);
        let fetcher = fake_fetcher(
            &[("agent-a", Err("agent unreachable: connection refused"))],
            store,
        );
        let query = LogQuery {
            since_ms: Some(1_001),
            until_ms: None,
            labels: std::collections::BTreeMap::from([("app".to_string(), "web".to_string())]),
        };
        assert_eq!(
            fetcher
                .fetch("agent-a", "127.0.0.1:1", "web-0", &query)
                .await
                .unwrap(),
            "two\nthree\n",
            "shipped records in order, window and labels honoured"
        );
        let wrong_label = LogQuery {
            labels: std::collections::BTreeMap::from([("app".to_string(), "db".to_string())]),
            ..query
        };
        let err = fetcher
            .fetch("agent-a", "127.0.0.1:1", "web-0", &wrong_label)
            .await
            .unwrap_err();
        assert_eq!(err, "agent unreachable: connection refused");
    }

    /// Deleted Pod: a historical query hearing empty (or the
    /// reclaimed error on a live fetch) is served from the
    /// aggregator, and the rest of the fan-out through other Nodes
    /// does not append a second copy.
    #[tokio::test]
    async fn aggregator_fallback_serves_deleted_pod_once_across_fanout() {
        let root = tmp("agg-deleted");
        let store = shipped_store(&root, &[b"gone but shipped\n"]);
        let fetcher = fake_fetcher(
            &[
                ("agent-a", Ok("")),
                ("agent-b", Err("agent unreachable: connection refused")),
            ],
            store,
        );
        let query = LogQuery {
            since_ms: Some(0),
            ..LogQuery::default()
        };
        assert_eq!(
            fetcher
                .fetch("agent-a", "127.0.0.1:1", "web-0", &query)
                .await
                .unwrap(),
            "gone but shipped\n"
        );
        assert_eq!(
            fetcher
                .fetch("agent-b", "127.0.0.1:2", "web-0", &query)
                .await
                .unwrap(),
            "",
            "fan-out does not duplicate the aggregator copy"
        );
        // A live fetch whose agent reports the Pod reclaimed falls
        // back the same way.
        let fetcher = fake_fetcher(
            &[(
                "agent-a",
                Err("logs of Pod web-0 are no longer on this Node"),
            )],
            shipped_store(&tmp("agg-deleted-live"), &[b"gone but shipped\n"]),
        );
        assert_eq!(
            fetcher
                .fetch("agent-a", "127.0.0.1:1", "web-0", &LogQuery::default())
                .await
                .unwrap(),
            "gone but shipped\n"
        );
    }

    /// Agent up: its answer stands alone, never merged with (and
    /// duplicating) the shipped copy; a live empty answer is also
    /// the agent's word, not a fallback trigger.
    #[tokio::test]
    async fn aggregator_fallback_never_merges_an_agent_answer() {
        let root = tmp("agg-up");
        let store = shipped_store(&root, &[b"agent line\n"]);
        let fetcher = fake_fetcher(&[("agent-a", Ok("agent line\n"))], store);
        assert_eq!(
            fetcher
                .fetch("agent-a", "127.0.0.1:1", "web-0", &LogQuery::default())
                .await
                .unwrap(),
            "agent line\n"
        );
        let fetcher = fake_fetcher(
            &[("agent-a", Ok(""))],
            shipped_store(&tmp("agg-up-empty"), &[b"old shipped\n"]),
        );
        assert_eq!(
            fetcher
                .fetch("agent-a", "127.0.0.1:1", "web-0", &LogQuery::default())
                .await
                .unwrap(),
            "",
            "live empty answer is not replaced by shipped records"
        );
    }

    /// Nothing shipped: the agent's distinct unavailable error (or
    /// the historical empty answer) is preserved, not masked.
    #[tokio::test]
    async fn aggregator_fallback_without_shipped_records_keeps_agent_error() {
        let root = tmp("agg-none");
        let store = Arc::new(AggregatorStore::new(
            &root,
            crate::log_aggregator::DEFAULT_CAPS,
        ));
        let fetcher = fake_fetcher(
            &[("agent-a", Err("agent unreachable: connection refused"))],
            store.clone(),
        );
        let err = fetcher
            .fetch("agent-a", "127.0.0.1:1", "web-0", &LogQuery::default())
            .await
            .unwrap_err();
        assert_eq!(err, "agent unreachable: connection refused");
        let fetcher = fake_fetcher(&[("agent-a", Ok(""))], store);
        let query = LogQuery {
            since_ms: Some(0),
            ..LogQuery::default()
        };
        assert_eq!(
            fetcher
                .fetch("agent-a", "127.0.0.1:1", "web-0", &query)
                .await
                .unwrap(),
            ""
        );
    }

    /// Fan-out with distinct per-Node logs: both agents answer
    /// non-empty for the same historical query (e.g. earlier
    /// incarnations on different Nodes); neither answer is
    /// suppressed by the other being served first.
    #[tokio::test]
    async fn aggregator_fallback_serves_distinct_agent_answers_across_fanout() {
        let root = tmp("agg-distinct");
        let store = shipped_store(&root, &[b"shipped\n"]);
        let fetcher = fake_fetcher(&[("agent-a", Ok("A\n")), ("agent-b", Ok("B\n"))], store);
        let query = LogQuery {
            since_ms: Some(0),
            ..LogQuery::default()
        };
        assert_eq!(
            fetcher
                .fetch("agent-a", "127.0.0.1:1", "web-0", &query)
                .await
                .unwrap(),
            "A\n"
        );
        assert_eq!(
            fetcher
                .fetch("agent-b", "127.0.0.1:2", "web-0", &query)
                .await
                .unwrap(),
            "B\n",
            "a later Node's distinct agent answer is not suppressed"
        );
    }

    /// Agent-served then empty/erroring Node: the later Node does
    /// not append the aggregator copy of what the first Node
    /// already served, and its error does not fail the fan-out.
    #[tokio::test]
    async fn aggregator_fallback_agent_served_then_empty_node_adds_nothing() {
        let root = tmp("agg-served-empty");
        let store = shipped_store(&root, &[b"agent line\n"]);
        let fetcher = fake_fetcher(
            &[
                ("agent-a", Ok("agent line\n")),
                ("agent-b", Ok("")),
                ("agent-c", Err("agent unreachable: connection refused")),
            ],
            store,
        );
        let query = LogQuery {
            since_ms: Some(0),
            ..LogQuery::default()
        };
        assert_eq!(
            fetcher
                .fetch("agent-a", "127.0.0.1:1", "web-0", &query)
                .await
                .unwrap(),
            "agent line\n"
        );
        assert_eq!(
            fetcher
                .fetch("agent-b", "127.0.0.1:2", "web-0", &query)
                .await
                .unwrap(),
            "",
            "empty Node does not append the aggregator copy"
        );
        assert_eq!(
            fetcher
                .fetch("agent-c", "127.0.0.1:3", "web-0", &query)
                .await
                .unwrap(),
            "",
            "erroring Node neither appends the copy nor fails the fan-out"
        );
    }
}
