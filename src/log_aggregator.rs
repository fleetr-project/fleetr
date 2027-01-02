//! The cluster log aggregator and the node-store shipper that feeds it
//! (fleetr#293, child 3 of `docs/log-platform.md` in fleetr-logs).
//!
//! Receiving side: [`serve`] is an mTLS listener (one length-prefixed
//! frame per message, the peer transport's shape) in front of
//! [`AggregatorStore`], which keeps one [`fleetr_logs::Aggregator`]
//! per (Pod, container) stream over per-stream segment files on disk:
//! `<dir>/<pod>/<container>/seg-<base>.log`, with the sparse index
//! entries and the permanent-gap ranges committed together in
//! `aggregator.json` beside them. Ack/gap/duplicate decisions are
//! exactly the protocol core's ([`Aggregator::receive`]); this shell
//! only persists what the core accepted, before the ack is sent:
//!
//! - Newly stored frames are appended verbatim to the segment files
//!   and synced, then `aggregator.json` (index entries + permanent
//!   gaps) is committed by tmp-file rename. The commit file is the
//!   truth on restart: segment bytes past the committed entry sizes
//!   (a crash mid-receive, before the ack) are truncated and segment
//!   files with no committed entry are removed, so the re-shipped
//!   batch is stored exactly once. Retention commits the pruned
//!   entries before deleting the segment file, so a crash there
//!   leaves only an orphan file for the same reconciliation.
//! - Restart recovery reloads the committed segments into a
//!   [`fleetr_logs::Ring`] and calls [`Aggregator::restore`] with the
//!   persisted gaps; contradictory state (a lost segment file, an
//!   unaccounted hole, a present but corrupt `aggregator.json`)
//!   refuses the stream with an error instead of acking sequences
//!   that were never stored or deleting acked segments as orphans.
//!   Only a missing commit means a fresh stream.
//! - Retention is size + age over sealed segments, prefix-only, the
//!   active segment kept, as in the node store; dropping a segment
//!   drops its index entry with it and rebuilds the in-memory
//!   aggregator from disk so memory follows the same bound.
//!
//! Authorization: the existing log/metrics listener accepts only
//! server member certificates (`node-<id>`) because servers dial it.
//! Here the dialing side is the agent shipper, whose certificate
//! identity is its Node name (for example `agent-a`), so a
//! member-only rule would refuse every real shipper. The rule here
//! is therefore member-or-agent: a single-SAN CA leaf that is not
//! `admin`. Admin is refused, so shipping has the same one door
//! shape as fetching, in the opposite direction.
//! On top of that, the assignment check (fleetr#298): a batch for a
//! Pod that exists bound to a different Node than the shipping
//! identity is refused and nothing is stored, so one agent cannot
//! forge another Node's Pod logs. The server shell supplies the
//! assignment lookup from live stored state. Residual, explicitly:
//! a Pod absent from the store (or present but unbound) is still
//! accepted from any agent identity, because agents ship the
//! backlog of deleted Pods and those logs are exactly what the
//! aggregator fallback (fleetr#296) exists to serve; a forged
//! stream for a nonexistent Pod name therefore cannot be told apart
//! from a deleted Pod's backlog. It can be bounded, though
//! (fleetr#316): one shipping identity may create at most
//! [`MAX_ABSENT_POD_STREAMS_PER_IDENTITY`] new absent-Pod streams
//! per [`ABSENT_POD_STREAM_WINDOW_MS`] window. Past the cap a new
//! absent-Pod stream is refused with an explicit error the shipper
//! surfaces and retries next pass (never a silent drop), while
//! Pods bound to the shipper and absent-Pod streams already
//! established in the store keep flowing.
//!
//! Shipping side: [`ship_once`] drives one bounded pass from the
//! node-local store ([`crate::log_store`]) to the configured
//! aggregator endpoints. Per stream it restores a
//! [`fleetr_logs::Shipper`] from the persisted `acked_seq`, sends at
//! most a caller-bounded number of batches over one mTLS connection,
//! and persists the advanced `acked_seq` after every ack, so a
//! disconnect or restart resumes without re-storing (duplicates ack
//! as duplicates). A range node retention dropped before it was
//! acked is reported as a permanent gap by the protocol core.
//! Shipping runs on its own task in the agent, never on the tick
//! that pumps container output, and every pass is bounded, so a
//! slow or dead aggregator cannot block container output; the node
//! store's retention is the backpressure, as designed.

use crate::log_store::LogStore;
use crate::peer::read_frame;
use fleetr_logs::ship::{DroppedRange, Response, ShipBatch, ShipMessage, Shipper};
use fleetr_logs::{
    Aggregator, Caps as RingCaps, IndexEntry, Query, Record, Ring, SegmentSummary, SparseIndex,
};
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, ServerConfig};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::{TlsAcceptor, TlsConnector};

/// Aggregator retention/rotation config for one stream.
#[derive(Debug, Clone, Copy)]
pub struct AggregatorCaps {
    /// Seal the active segment when the next record would exceed this.
    pub segment_bytes: usize,
    /// Per-stream retention cap over sealed + active segments.
    pub total_bytes: usize,
    /// Per-stream age retention: sealed segments whose newest record
    /// is older than this drop, oldest first.
    pub max_age_ms: u64,
}

/// 4 MiB segments, 256 MiB and 30 days per stream: the cluster tier
/// holds more than the node tier (`STORE_CAPS`, 64 MiB / 7 days) so
/// logs survive the Node that ran the Pod.
pub const DEFAULT_CAPS: AggregatorCaps = AggregatorCaps {
    segment_bytes: 4 << 20,
    total_bytes: 256 << 20,
    max_age_ms: 30 * 24 * 60 * 60 * 1000,
};

/// Bound on one connection's handshake and each frame exchange.
const IO_TIMEOUT: Duration = Duration::from_secs(10);

/// The persisted sparse-index entry for one segment file, as in the
/// node store: [`IndexEntry`] plus the file size the commit covers.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoredEntry {
    base_seq: u64,
    count: u64,
    bytes: u64,
    min_ts_ms: u64,
    max_ts_ms: u64,
    labels: BTreeMap<String, String>,
}

/// The per-stream commit file: index entries and permanent gaps,
/// written atomically after the segment appends it covers are synced.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct StreamCommit {
    entries: Vec<StoredEntry>,
    gaps: Vec<(u64, u64)>,
}

struct StreamAgg {
    agg: Aggregator,
    commit: StreamCommit,
}

/// The aggregator's on-disk store: per-stream rings persisted under
/// `root`, one in-memory [`Aggregator`] per stream loaded on demand.
pub struct AggregatorStore {
    root: PathBuf,
    caps: AggregatorCaps,
    streams: Mutex<BTreeMap<(String, String), StreamAgg>>,
}

impl AggregatorStore {
    pub fn new(root: impl Into<PathBuf>, caps: AggregatorCaps) -> AggregatorStore {
        AggregatorStore {
            root: root.into(),
            caps,
            streams: Mutex::new(BTreeMap::new()),
        }
    }

    fn stream_dir(&self, pod: &str, container: &str) -> PathBuf {
        self.root.join(pod).join(container)
    }

    /// Whether this stream is already established: loaded in memory
    /// (only a previously admitted receive loads it) or committed on
    /// disk by an earlier process. Established streams are exempt
    /// from the absent-Pod creation cap (fleetr#316).
    fn has_stream(&self, pod: &str, container: &str) -> bool {
        if validate_name("Pod", pod).is_err() || validate_name("container", container).is_err() {
            return false;
        }
        self.streams
            .lock()
            .expect("aggregator lock poisoned")
            .contains_key(&(pod.to_string(), container.to_string()))
            || self
                .stream_dir(pod, container)
                .join("aggregator.json")
                .exists()
    }

    /// Receive one shipped message with the stream's current Pod
    /// labels (snapshotted into new index entries). The response is
    /// the protocol core's; an `Ack` is returned only after the
    /// accepted frames and gaps are committed to disk. A persistence
    /// failure drops the in-memory stream (the next receive reloads
    /// the committed state) and returns `Err`, so nothing is acked
    /// that a restart would not see.
    pub fn receive(
        &self,
        message: &ShipMessage,
        labels: &BTreeMap<String, String>,
        now_ms: u64,
    ) -> Result<Response, String> {
        let (pod, container) = match message {
            ShipMessage::Batch(b) => (&b.pod, &b.container),
            ShipMessage::Dropped(d) => (&d.pod, &d.container),
        };
        validate_name("Pod", pod)?;
        validate_name("container", container)?;
        let key = (pod.clone(), container.clone());
        let mut streams = self.streams.lock().expect("aggregator lock poisoned");
        if !streams.contains_key(&key) {
            let loaded = self.load_stream(pod, container)?;
            streams.insert(key.clone(), loaded);
        }
        let stream = streams.get_mut(&key).unwrap();
        let expected_base = stream.agg.high_water().map_or(0, |hw| hw + 1);
        let response = stream.agg.receive(message);
        if !matches!(response, Response::Ack { .. }) {
            return Ok(response);
        }
        match self.persist(
            pod,
            container,
            stream,
            message,
            expected_base,
            labels,
            now_ms,
        ) {
            Ok(()) => Ok(response),
            Err(e) => {
                streams.remove(&key);
                Err(e)
            }
        }
    }

    /// Persist an accepted message: append newly stored frames,
    /// commit entries+gaps, then apply retention (commit, delete,
    /// rebuild). See the module docs for the crash ordering.
    #[allow(clippy::too_many_arguments)]
    fn persist(
        &self,
        pod: &str,
        container: &str,
        stream: &mut StreamAgg,
        message: &ShipMessage,
        expected_base: u64,
        labels: &BTreeMap<String, String>,
        now_ms: u64,
    ) -> Result<(), String> {
        let dir = self.stream_dir(pod, container);
        std::fs::create_dir_all(&dir)
            .map_err(|e| format!("creating aggregator stream directory failed: {e}"))?;
        if let ShipMessage::Batch(batch) = message {
            self.append_stored(&dir, stream, batch, expected_base, labels)?;
        }
        stream.commit.gaps = stream.agg.permanent_gaps().to_vec();
        save_commit(&dir, &stream.commit)?;
        if self.prune(&dir, stream, now_ms)? {
            // Memory must follow the disk bound: rebuild from the
            // committed state retention just left behind.
            *stream = self.load_stream(pod, container)?;
        }
        Ok(())
    }

    /// Append the frames the core just stored (valid frames at or
    /// above the pre-receive expected base) verbatim to the segment
    /// files, rotating at the segment cap and at sequence jumps.
    fn append_stored(
        &self,
        dir: &Path,
        stream: &mut StreamAgg,
        batch: &ShipBatch,
        expected_base: u64,
        labels: &BTreeMap<String, String>,
    ) -> Result<(), String> {
        let frames = fleetr_logs::record::frames(&batch.bytes);
        for (index, span) in frames.spans.iter().enumerate() {
            let seq = batch.base_seq + index as u64;
            if seq < expected_base {
                continue; // duplicate: already on disk
            }
            let frame = &batch.bytes[span.pos..span.pos + span.len];
            let decoded = fleetr_logs::record::decode(frame);
            let Some(record) = decoded
                .records
                .first()
                .filter(|r| r.seq == seq && r.pod == batch.pod && r.container == batch.container)
            else {
                continue; // corrupt/mismatched: a permanent gap, not stored
            };
            let ts_ms = record.ts_ms;
            let rotate = match stream.commit.entries.last() {
                Some(active) => {
                    active.count > 0
                        && (active.bytes as usize + frame.len() > self.caps.segment_bytes
                            || seq != active.base_seq + active.count)
                }
                None => false,
            };
            if rotate || stream.commit.entries.is_empty() {
                stream.commit.entries.push(StoredEntry {
                    base_seq: seq,
                    count: 0,
                    bytes: 0,
                    min_ts_ms: ts_ms,
                    max_ts_ms: ts_ms,
                    labels: labels.clone(),
                });
            }
            let active = stream.commit.entries.last_mut().unwrap();
            let path = dir.join(segment_name(active.base_seq));
            let mut file = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&path)
                .map_err(|e| format!("opening aggregator segment failed: {e}"))?;
            file.write_all(frame)
                .and_then(|()| file.sync_data())
                .map_err(|e| format!("appending aggregator segment failed: {e}"))?;
            active.count += 1;
            active.bytes += frame.len() as u64;
            active.min_ts_ms = active.min_ts_ms.min(ts_ms);
            active.max_ts_ms = active.max_ts_ms.max(ts_ms);
        }
        Ok(())
    }

    /// Size + age retention over sealed segments, prefix-only; the
    /// active segment is never dropped. Returns whether anything
    /// dropped. The pruned commit lands before the files are
    /// deleted, so a crash leaves orphans, never dangling entries.
    fn prune(&self, dir: &Path, stream: &mut StreamAgg, now_ms: u64) -> Result<bool, String> {
        let cutoff = now_ms.saturating_sub(self.caps.max_age_ms);
        let mut dropped: Vec<u64> = Vec::new();
        while stream.commit.entries.len() > 1 {
            let total: u64 = stream.commit.entries.iter().map(|e| e.bytes).sum();
            let oldest = &stream.commit.entries[0];
            if total as usize <= self.caps.total_bytes && oldest.max_ts_ms >= cutoff {
                break;
            }
            dropped.push(oldest.base_seq);
            stream.commit.entries.remove(0);
        }
        if dropped.is_empty() {
            return Ok(false);
        }
        save_commit(dir, &stream.commit)?;
        for base in dropped {
            match std::fs::remove_file(dir.join(segment_name(base))) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(format!("dropping aggregator segment failed: {e}")),
            }
        }
        Ok(true)
    }

    /// Load one stream from its committed state, reconciling segment
    /// files against the commit (see module docs), and restore the
    /// protocol core. Contradictory state is an error, never a guess.
    fn load_stream(&self, pod: &str, container: &str) -> Result<StreamAgg, String> {
        let dir = self.stream_dir(pod, container);
        let commit = load_commit(&dir, pod, container)?;
        // Reconcile: files with no committed entry are uncommitted
        // appends or retention orphans; committed files may carry an
        // uncommitted tail past the entry size.
        for (base, path) in segment_files(&dir) {
            match commit.entries.iter().find(|e| e.base_seq == base) {
                None => {
                    let _ = std::fs::remove_file(&path);
                }
                Some(entry) => {
                    let len = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
                    if len > entry.bytes {
                        let file = std::fs::OpenOptions::new()
                            .write(true)
                            .open(&path)
                            .map_err(|e| format!("truncating uncommitted segment failed: {e}"))?;
                        file.set_len(entry.bytes)
                            .map_err(|e| format!("truncating uncommitted segment failed: {e}"))?;
                    }
                }
            }
        }
        // The ring mirrors disk exactly; size retention is the disk
        // prune above plus a rebuild, so the ring itself never drops
        // a segment the commit still names.
        let mut ring = Ring::new(
            pod,
            container,
            RingCaps {
                segment_bytes: self.caps.segment_bytes,
                total_bytes: usize::MAX,
            },
        );
        for entry in &commit.entries {
            let path = dir.join(segment_name(entry.base_seq));
            let bytes = std::fs::read(&path).map_err(|e| {
                format!(
                    "aggregator segment {} for {pod}/{container} is unreadable: {e}",
                    path.display()
                )
            })?;
            if bytes.len() as u64 != entry.bytes {
                return Err(format!(
                    "aggregator segment for {pod}/{container} at seq {} has {} bytes, \
                     commit says {}",
                    entry.base_seq,
                    bytes.len(),
                    entry.bytes
                ));
            }
            let report = ring
                .load_segment_bytes(entry.base_seq, &bytes)
                .map_err(|e| format!("loading aggregator segment failed: {e:?}"))?;
            if report.records + report.skipped != entry.count as usize || report.tail_bytes > 0 {
                return Err(format!(
                    "aggregator segment for {pod}/{container} at seq {} does not match \
                     its index entry",
                    entry.base_seq
                ));
            }
        }
        let agg = Aggregator::restore(ring, commit.gaps.clone()).map_err(|e| {
            format!("aggregator state for {pod}/{container} is contradictory: {e:?}")
        })?;
        Ok(StreamAgg { agg, commit })
    }

    /// Records matching `query` from the persisted segments, via the
    /// sparse index, exactly as the node store answers. This is the
    /// read side the API log route serves from through
    /// [`crate::logs::AggregatorLogFetcher`] (fleetr#296).
    pub fn query(&self, query: &Query) -> Result<Vec<Record>, String> {
        let mut index = SparseIndex::new();
        for (pod, container) in scan_streams(&self.root) {
            if let Some(want) = &query.pod {
                if *want != pod {
                    continue;
                }
            }
            let commit = load_commit(&self.stream_dir(&pod, &container), &pod, &container)?;
            for entry in &commit.entries {
                index.add(IndexEntry {
                    pod: pod.clone(),
                    container: container.clone(),
                    labels: entry.labels.clone(),
                    summary: SegmentSummary {
                        base_seq: entry.base_seq,
                        count: entry.count,
                        bytes: entry.bytes as usize,
                        min_ts_ms: entry.min_ts_ms,
                        max_ts_ms: entry.max_ts_ms,
                    },
                });
            }
        }
        let mut out = Vec::new();
        for entry in index.query(query) {
            let path = self
                .stream_dir(&entry.pod, &entry.container)
                .join(segment_name(entry.summary.base_seq));
            let bytes = match std::fs::read(&path) {
                Ok(bytes) => bytes,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(format!("reading aggregator segment failed: {e}")),
            };
            for record in fleetr_logs::record::decode(&bytes).records {
                if record.ts_ms >= query.from_ms && record.ts_ms <= query.to_ms {
                    out.push(record);
                }
            }
        }
        out.sort_by(|a, b| (&a.pod, &a.container, a.seq).cmp(&(&b.pod, &b.container, b.seq)));
        Ok(out)
    }
}

fn validate_name(kind: &str, name: &str) -> Result<(), String> {
    if name.is_empty() || name == "." || name == ".." || name.contains(['/', '\0']) {
        return Err(format!("invalid {kind} name {name:?}"));
    }
    Ok(())
}

fn segment_name(base_seq: u64) -> String {
    format!("seg-{base_seq:020}.log")
}

fn segment_files(dir: &Path) -> Vec<(u64, PathBuf)> {
    let mut out = Vec::new();
    let Ok(entries) = std::fs::read_dir(dir) else {
        return out;
    };
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if let Some(base) = name
            .strip_prefix("seg-")
            .and_then(|rest| rest.strip_suffix(".log"))
            .and_then(|digits| digits.parse::<u64>().ok())
        {
            out.push((base, entry.path()));
        }
    }
    out
}

fn scan_streams(root: &Path) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for pod in subdirs(root) {
        for container in subdirs(&root.join(&pod)) {
            out.push((pod.clone(), container));
        }
    }
    out
}

fn subdirs(root: &Path) -> Vec<String> {
    let mut out = Vec::new();
    if let Ok(entries) = std::fs::read_dir(root) {
        for entry in entries.flatten() {
            if entry.file_type().is_ok_and(|t| t.is_dir()) {
                if let Ok(name) = entry.file_name().into_string() {
                    out.push(name);
                }
            }
        }
    }
    out.sort();
    out
}

/// Load the committed index/gaps for one stream. A missing commit is
/// a fresh stream (nothing acked yet, so any segment files are
/// uncommitted orphans for reconciliation). A present but unreadable
/// or unparseable commit is an error: defaulting it to empty would
/// delete the acked segments as orphans and re-ack stored sequences
/// as new, so the stream is refused and its files left untouched.
fn load_commit(dir: &Path, pod: &str, container: &str) -> Result<StreamCommit, String> {
    let path = dir.join("aggregator.json");
    match std::fs::read(&path) {
        Ok(bytes) => serde_json::from_slice(&bytes).map_err(|e| {
            format!(
                "aggregator commit {} for {pod}/{container} is corrupt: {e}",
                path.display()
            )
        }),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(StreamCommit::default()),
        Err(e) => Err(format!(
            "aggregator commit {} for {pod}/{container} is unreadable: {e}",
            path.display()
        )),
    }
}

/// Commit `aggregator.json` atomically: tmp file, sync, rename, so a
/// crash never leaves a half-written commit behind.
fn save_commit(dir: &Path, commit: &StreamCommit) -> Result<(), String> {
    let path = dir.join("aggregator.json");
    let tmp = dir.join("aggregator.json.tmp");
    let bytes = serde_json::to_vec(commit).map_err(|e| format!("serializing failed: {e}"))?;
    let mut file = std::fs::File::create(&tmp)
        .map_err(|e| format!("writing {} failed: {e}", tmp.display()))?;
    file.write_all(&bytes)
        .and_then(|()| file.sync_data())
        .map_err(|e| format!("writing {} failed: {e}", tmp.display()))?;
    drop(file);
    std::fs::rename(&tmp, &path).map_err(|e| format!("writing {} failed: {e}", path.display()))
}

/// One request frame's JSON header; a batch's framed records follow
/// the header's newline verbatim (no re-encoding, CRCs survive).
#[derive(Debug, Serialize, Deserialize)]
enum WireRequest {
    Batch {
        pod: String,
        container: String,
        base_seq: u64,
        count: usize,
        labels: BTreeMap<String, String>,
    },
    Dropped {
        pod: String,
        container: String,
        from_seq: u64,
        to_seq: u64,
        labels: BTreeMap<String, String>,
    },
}

/// One response frame: the protocol core's answer, or a shell error
/// (nothing was acked; the shipper retries next pass).
#[derive(Debug, Serialize, Deserialize)]
enum WireResponse {
    Ack {
        high_water: Option<u64>,
        stored: usize,
        duplicates: usize,
        skipped: Vec<(usize, String)>,
        tail_bytes: usize,
    },
    Gap {
        expected_base: u64,
    },
    WrongStream,
    Error {
        error: String,
    },
}

fn frame(body: &[u8]) -> Vec<u8> {
    let mut out = (body.len() as u32).to_be_bytes().to_vec();
    out.extend(body);
    out
}

fn encode_request(message: &ShipMessage, labels: &BTreeMap<String, String>) -> Vec<u8> {
    let (header, payload): (WireRequest, &[u8]) = match message {
        ShipMessage::Batch(b) => (
            WireRequest::Batch {
                pod: b.pod.clone(),
                container: b.container.clone(),
                base_seq: b.base_seq,
                count: b.count,
                labels: labels.clone(),
            },
            &b.bytes,
        ),
        ShipMessage::Dropped(d) => (
            WireRequest::Dropped {
                pod: d.pod.clone(),
                container: d.container.clone(),
                from_seq: d.from_seq,
                to_seq: d.to_seq,
                labels: labels.clone(),
            },
            &[],
        ),
    };
    let mut body = serde_json::to_vec(&header).expect("header always serializes");
    body.push(b'\n');
    body.extend_from_slice(payload);
    body
}

fn decode_request(body: &[u8]) -> Result<(ShipMessage, BTreeMap<String, String>), String> {
    let split = body
        .iter()
        .position(|b| *b == b'\n')
        .ok_or_else(|| "ship request has no header terminator".to_string())?;
    let header: WireRequest = serde_json::from_slice(&body[..split])
        .map_err(|e| format!("ship request header is malformed: {e}"))?;
    let payload = &body[split + 1..];
    match header {
        WireRequest::Batch {
            pod,
            container,
            base_seq,
            count,
            labels,
        } => Ok((
            ShipMessage::Batch(ShipBatch {
                pod,
                container,
                base_seq,
                count,
                bytes: payload.to_vec(),
            }),
            labels,
        )),
        WireRequest::Dropped {
            pod,
            container,
            from_seq,
            to_seq,
            labels,
        } => {
            if !payload.is_empty() {
                return Err("dropped-range request carries a payload".into());
            }
            Ok((
                ShipMessage::Dropped(DroppedRange {
                    pod,
                    container,
                    from_seq,
                    to_seq,
                }),
                labels,
            ))
        }
    }
}

fn encode_response(response: &Response) -> WireResponse {
    match response {
        Response::Ack {
            high_water,
            stored,
            duplicates,
            skipped,
            tail_bytes,
        } => WireResponse::Ack {
            high_water: *high_water,
            stored: *stored,
            duplicates: *duplicates,
            skipped: skipped
                .iter()
                .map(|s| (s.pos, format!("{:?}", s.reason)))
                .collect(),
            tail_bytes: *tail_bytes,
        },
        Response::Gap { expected_base } => WireResponse::Gap {
            expected_base: *expected_base,
        },
        Response::WrongStream => WireResponse::WrongStream,
    }
}

fn decode_response(wire: WireResponse) -> Result<Response, String> {
    match wire {
        WireResponse::Ack {
            high_water,
            stored,
            duplicates,
            skipped,
            tail_bytes,
        } => Ok(Response::Ack {
            high_water,
            stored,
            duplicates,
            skipped: skipped
                .into_iter()
                .map(|(pos, reason)| fleetr_logs::record::Skipped {
                    pos,
                    reason: if reason == "CrcMismatch" {
                        fleetr_logs::record::SkipReason::CrcMismatch
                    } else {
                        fleetr_logs::record::SkipReason::MalformedBody
                    },
                })
                .collect(),
            tail_bytes,
        }),
        WireResponse::Gap { expected_base } => Ok(Response::Gap { expected_base }),
        WireResponse::WrongStream => Ok(Response::WrongStream),
        WireResponse::Error { error } => Err(error),
    }
}

/// The identity a peer certificate speaks for: its sole DNS SAN.
/// `None` for no/multiple SANs; the caller applies the
/// member-or-agent rule (see module docs).
fn peer_identity(cert_der: &[u8]) -> Option<String> {
    use x509_parser::extensions::GeneralName;
    let (_, cert) = x509_parser::parse_x509_certificate(cert_der).ok()?;
    let san = cert.subject_alternative_name().ok()??;
    let mut names = san.value.general_names.iter();
    let (Some(GeneralName::DNSName(name)), None) = (names.next(), names.next()) else {
        return None;
    };
    Some(name.to_string())
}

/// Pod assignment lookup the server shell supplies: given a Pod
/// name, the Node it is currently bound to (`spec.node_name`), or
/// `None` when the Pod is absent from the store or unbound. Called
/// per batch, so it must read live assignments, not a startup
/// snapshot.
pub type AssignmentLookup = Arc<dyn Fn(&str) -> Option<String> + Send + Sync>;

/// The assignment check (fleetr#298): `Err` when `pod` exists bound
/// to a Node other than the shipping identity. `Ok(true)` when bound
/// to the shipper (exempt from the absent-Pod cap), `Ok(false)` when
/// absent or unbound (see module docs for the absent-Pod residual).
fn check_assignment(
    shipper: &str,
    pod: &str,
    assignment: &AssignmentLookup,
) -> Result<bool, String> {
    match assignment(pod) {
        Some(node) if node != shipper => Err(format!(
            "Pod {pod} is assigned to Node {node}, not to shipping identity {shipper}; \
             batch refused"
        )),
        Some(_) => Ok(true),
        None => Ok(false),
    }
}

/// Cap on new absent-Pod streams one shipping identity may create
/// per window (fleetr#316). 64 is the order of the existing
/// per-object caps (fleetr-api `MAX_CONTAINERS` / `MAX_MAP_ENTRIES`):
/// shipping is continuous while a Pod is bound, so the absent-Pod
/// tail a Node legitimately creates in one window is the Pods
/// deleted in that window whose backlog had not yet shipped, and a
/// refusal is a retryable error, so a legitimate excess drains in
/// the next window instead of being lost. Hypothesis: a Node
/// deleting more than 64 Pods per window with unshipped backlog is
/// rare enough that the delay is acceptable; verify against a real
/// churn workload before raising it.
pub const MAX_ABSENT_POD_STREAMS_PER_IDENTITY: usize = 64;

/// Fixed window for [`MAX_ABSENT_POD_STREAMS_PER_IDENTITY`], per
/// identity, starting at its first new absent-Pod stream.
pub const ABSENT_POD_STREAM_WINDOW_MS: u64 = 60 * 60 * 1000;

/// Per-identity budget of new absent-Pod streams created in the
/// current window. Admission reserves the stream in the budget
/// before it is stored, so concurrent connections of one identity
/// cannot race past the cap; a refused or failed receive may spend
/// budget without creating a stream, which only tightens the bound.
#[derive(Default)]
struct AbsentStreamBudget {
    /// identity -> (window start ms, streams created in the window)
    windows: BTreeMap<String, (u64, BTreeSet<(String, String)>)>,
}

impl AbsentStreamBudget {
    /// Admit one absent-Pod stream for `identity` at `now_ms`.
    /// `established` streams (already in the store) always pass and
    /// spend no budget; a stream already admitted in this window
    /// passes again. Past the cap, `Err` names the bound so the
    /// shipper's error report says why and that retrying later
    /// (next window) can succeed.
    fn admit(
        &mut self,
        identity: &str,
        pod: &str,
        container: &str,
        established: bool,
        now_ms: u64,
    ) -> Result<(), String> {
        if established {
            return Ok(());
        }
        // Drop expired windows so the map stays bounded by the
        // identities active in one window.
        self.windows
            .retain(|_, (start, _)| now_ms.saturating_sub(*start) < ABSENT_POD_STREAM_WINDOW_MS);
        let entry = self
            .windows
            .entry(identity.to_string())
            .or_insert_with(|| (now_ms, BTreeSet::new()));
        if now_ms.saturating_sub(entry.0) >= ABSENT_POD_STREAM_WINDOW_MS {
            *entry = (now_ms, BTreeSet::new());
        }
        let key = (pod.to_string(), container.to_string());
        if entry.1.contains(&key) {
            return Ok(());
        }
        if entry.1.len() >= MAX_ABSENT_POD_STREAMS_PER_IDENTITY {
            return Err(format!(
                "shipping identity {identity} already created \
                 {MAX_ABSENT_POD_STREAMS_PER_IDENTITY} absent-Pod streams in the current \
                 window; new absent-Pod stream {pod}/{container} refused, retry after \
                 the window"
            ));
        }
        entry.1.insert(key);
        Ok(())
    }
}

/// Serve shipped log batches on `listener` forever, answering each
/// frame with the protocol core's response. Connections without a
/// member-or-agent certificate are dropped unanswered. A batch
/// failing the assignment check (see [`check_assignment`]) is
/// answered with an error and nothing is stored.
pub async fn serve(
    listener: TcpListener,
    tls: Arc<ServerConfig>,
    store: Arc<AggregatorStore>,
    assignment: AssignmentLookup,
) {
    let acceptor = TlsAcceptor::from(tls);
    let absent_budget = Arc::new(Mutex::new(AbsentStreamBudget::default()));
    loop {
        let Ok((tcp, _)) = listener.accept().await else {
            tokio::time::sleep(Duration::from_millis(50)).await;
            continue;
        };
        let (acceptor, store, assignment, absent_budget) = (
            acceptor.clone(),
            store.clone(),
            assignment.clone(),
            absent_budget.clone(),
        );
        tokio::spawn(async move {
            let Ok(Ok(mut stream)) = tokio::time::timeout(IO_TIMEOUT, acceptor.accept(tcp)).await
            else {
                return;
            };
            let identity = stream
                .get_ref()
                .1
                .peer_certificates()
                .and_then(|certs| certs.first())
                .and_then(|leaf| peer_identity(leaf.as_ref()));
            let shipper = match identity.as_deref() {
                Some(name) if name != "admin" => name.to_string(),
                _ => {
                    eprintln!(
                        "fleetr aggregator: dropping ship connection without a \
                         member-or-agent certificate"
                    );
                    let _ = tokio::time::timeout(IO_TIMEOUT, read_frame(&mut stream)).await;
                    let _ = stream.shutdown().await;
                    return;
                }
            };
            loop {
                let body = tokio::time::timeout(IO_TIMEOUT, read_frame(&mut stream)).await;
                let Ok(Ok(Some(body))) = body else {
                    return;
                };
                let wire = match decode_request(&body) {
                    Ok((message, labels)) => {
                        let (pod, container) = match &message {
                            ShipMessage::Batch(b) => (&b.pod, &b.container),
                            ShipMessage::Dropped(d) => (&d.pod, &d.container),
                        };
                        // Assignment first (fleetr#298); then, only for
                        // a Pod absent from the store or unbound, the
                        // creation cap (fleetr#316). A Pod bound to
                        // the shipper is exempt and spends no budget.
                        let admitted =
                            check_assignment(&shipper, pod, &assignment).and_then(|bound| {
                                if bound {
                                    return Ok(());
                                }
                                let established = store.has_stream(pod, container);
                                absent_budget
                                    .lock()
                                    .expect("absent-stream budget lock poisoned")
                                    .admit(
                                        &shipper,
                                        pod,
                                        container,
                                        established,
                                        crate::server::now_ms(),
                                    )
                            });
                        match admitted {
                            Ok(()) => {
                                match store.receive(&message, &labels, crate::server::now_ms()) {
                                    Ok(response) => encode_response(&response),
                                    Err(error) => WireResponse::Error { error },
                                }
                            }
                            Err(error) => WireResponse::Error { error },
                        }
                    }
                    Err(error) => WireResponse::Error { error },
                };
                let body = serde_json::to_vec(&wire).expect("response always serializes");
                if stream.write_all(&frame(&body)).await.is_err() {
                    return;
                }
                if stream.flush().await.is_err() {
                    return;
                }
            }
        });
    }
}

/// Outcome of one [`ship_once`] pass.
#[derive(Debug, Default)]
pub struct ShipOnceReport {
    /// Batches/range reports sent and answered.
    pub messages: usize,
    /// Streams whose `acked_seq` advanced (and was persisted).
    pub streams_advanced: usize,
    /// Per-stream failures, as `<pod>/<container>: <error>`.
    pub errors: Vec<String>,
}

/// One bounded shipping pass from the node store at `log_dir` to the
/// first reachable aggregator endpoint (address, certificate
/// identity). At most `max_messages_per_stream` messages per stream,
/// so a backlog drains over passes and never stalls the caller.
pub async fn ship_once(
    log_dir: &Path,
    endpoints: &[(SocketAddr, String)],
    tls: &Arc<ClientConfig>,
    max_messages_per_stream: usize,
) -> ShipOnceReport {
    let mut report = ShipOnceReport::default();
    if endpoints.is_empty() || max_messages_per_stream == 0 {
        return report;
    }
    let store = LogStore::new(log_dir);
    for (pod, container) in store.streams() {
        match ship_stream(
            &store,
            &pod,
            &container,
            endpoints,
            tls,
            max_messages_per_stream,
        )
        .await
        {
            Ok((messages, advanced)) => {
                report.messages += messages;
                if advanced {
                    report.streams_advanced += 1;
                }
            }
            Err(e) => report.errors.push(format!("{pod}/{container}: {e}")),
        }
    }
    report
}

async fn ship_stream(
    store: &LogStore,
    pod: &str,
    container: &str,
    endpoints: &[(SocketAddr, String)],
    tls: &Arc<ClientConfig>,
    max_messages: usize,
) -> Result<(usize, bool), String> {
    if !store.aggregator_pending(pod, container) {
        return Ok((0, false));
    }
    let (ring, acked, labels) = store.load_ring(pod, container)?;
    let mut shipper = Shipper::with_acked(pod, container, acked);
    if shipper.next_message(&ring).is_none() {
        return Ok((0, false));
    }
    // One connection per stream per pass, to the first endpoint that
    // accepts; a mid-pass failure stops the stream until next pass,
    // resuming from the persisted acked_seq.
    let mut stream = None;
    let mut last_err = String::new();
    for (addr, identity) in endpoints {
        match dial(*addr, identity, tls).await {
            Ok(s) => {
                stream = Some(s);
                break;
            }
            Err(e) => last_err = e,
        }
    }
    let mut stream = stream.ok_or_else(|| format!("no aggregator reachable: {last_err}"))?;
    let mut messages = 0;
    let mut advanced = false;
    while messages < max_messages {
        let Some(message) = shipper.next_message(&ring) else {
            break;
        };
        let body = encode_request(&message, &labels);
        let exchange = async {
            stream
                .write_all(&frame(&body))
                .await
                .map_err(|e| format!("sending ship batch failed: {e}"))?;
            stream
                .flush()
                .await
                .map_err(|e| format!("sending ship batch failed: {e}"))?;
            let answer = read_frame(&mut stream)
                .await
                .map_err(|e| format!("reading aggregator answer failed: {e}"))?
                .ok_or_else(|| "aggregator closed without answering".to_string())?;
            let wire: WireResponse = serde_json::from_slice(&answer)
                .map_err(|e| format!("aggregator answered malformed frame: {e}"))?;
            decode_response(wire)
        };
        let response = tokio::time::timeout(IO_TIMEOUT, exchange)
            .await
            .map_err(|_| "aggregator did not answer in time".to_string())??;
        messages += 1;
        let before = shipper.acked_seq();
        shipper.on_response(&response);
        if shipper.acked_seq() != before {
            store.record_aggregator_ack(pod, container, shipper.acked_seq())?;
            advanced = true;
        }
        if matches!(response, Response::WrongStream) {
            return Err("aggregator answered WrongStream".into());
        }
    }
    Ok((messages, advanced))
}

async fn dial(
    addr: SocketAddr,
    identity: &str,
    tls: &Arc<ClientConfig>,
) -> Result<tokio_rustls::client::TlsStream<TcpStream>, String> {
    let name = ServerName::try_from(identity.to_string())
        .map_err(|e| format!("aggregator identity {identity:?} is not valid: {e}"))?;
    let connect = async {
        let tcp = TcpStream::connect(addr)
            .await
            .map_err(|e| format!("aggregator {addr} unreachable: {e}"))?;
        TlsConnector::from(tls.clone())
            .connect(name, tcp)
            .await
            .map_err(|e| format!("aggregator TLS handshake failed: {e}"))
    };
    tokio::time::timeout(IO_TIMEOUT, connect)
        .await
        .map_err(|_| format!("aggregator {addr} did not answer in time"))?
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleetr_logs::{Record, Stream};

    fn tmp(name: &str) -> PathBuf {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let d = std::env::temp_dir().join(format!(
            "fleetr-log-aggregator-{}-{name}-{n}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    fn batch(base_seq: u64, payloads: &[&[u8]], ts_ms: u64) -> ShipMessage {
        batch_for("web-0", base_seq, payloads, ts_ms)
    }

    fn batch_for(pod: &str, base_seq: u64, payloads: &[&[u8]], ts_ms: u64) -> ShipMessage {
        let mut bytes = Vec::new();
        for (i, payload) in payloads.iter().enumerate() {
            bytes.extend(
                fleetr_logs::record::encode(&Record {
                    seq: base_seq + i as u64,
                    ts_ms: ts_ms + i as u64,
                    stream: Stream::Stdout,
                    pod: pod.into(),
                    container: "main".into(),
                    payload: payload.to_vec(),
                })
                .unwrap(),
            );
        }
        ShipMessage::Batch(ShipBatch {
            pod: pod.into(),
            container: "main".into(),
            base_seq,
            count: payloads.len(),
            bytes,
        })
    }

    fn stored_payloads(store: &AggregatorStore) -> Vec<Vec<u8>> {
        stored_payloads_for(store, "web-0")
    }

    fn stored_payloads_for(store: &AggregatorStore, pod: &str) -> Vec<Vec<u8>> {
        store
            .query(&Query {
                pod: Some(pod.into()),
                ..Query::default()
            })
            .unwrap()
            .into_iter()
            .map(|r| r.payload)
            .collect()
    }

    #[test]
    fn batch_shipped_twice_stores_once_and_acks_duplicates() {
        let root = tmp("dup");
        let store = AggregatorStore::new(&root, DEFAULT_CAPS);
        let message = batch(0, &[b"one\n", b"two\n"], 1_000);
        let first = store.receive(&message, &BTreeMap::new(), 2_000).unwrap();
        assert!(matches!(
            first,
            Response::Ack {
                high_water: Some(1),
                stored: 2,
                duplicates: 0,
                ..
            }
        ));
        // The ack was lost; the shipper resends the identical batch.
        let second = store.receive(&message, &BTreeMap::new(), 3_000).unwrap();
        assert!(matches!(
            second,
            Response::Ack {
                high_water: Some(1),
                stored: 0,
                duplicates: 2,
                ..
            }
        ));
        assert_eq!(
            stored_payloads(&store),
            vec![b"one\n".to_vec(), b"two\n".to_vec()],
            "stored exactly once on disk"
        );
    }

    #[test]
    fn gap_is_reported_then_filled_and_dropped_range_persists() {
        let root = tmp("gap");
        let store = AggregatorStore::new(&root, DEFAULT_CAPS);
        // A batch starting at 2 while nothing is stored: gap, nothing stored.
        let late = batch(2, &[b"three\n"], 1_002);
        assert_eq!(
            store.receive(&late, &BTreeMap::new(), 2_000).unwrap(),
            Response::Gap { expected_base: 0 }
        );
        assert!(stored_payloads(&store).is_empty());
        // The shipper reports 0..=1 dropped by node retention, then
        // the late batch lands past the permanent gap.
        let dropped = ShipMessage::Dropped(DroppedRange {
            pod: "web-0".into(),
            container: "main".into(),
            from_seq: 0,
            to_seq: 1,
        });
        assert!(matches!(
            store.receive(&dropped, &BTreeMap::new(), 2_000).unwrap(),
            Response::Ack {
                high_water: Some(1),
                ..
            }
        ));
        assert!(matches!(
            store.receive(&late, &BTreeMap::new(), 2_000).unwrap(),
            Response::Ack {
                high_water: Some(2),
                stored: 1,
                ..
            }
        ));
        assert_eq!(stored_payloads(&store), vec![b"three\n".to_vec()]);
        // Restart: the persisted gap restores the high-water mark, so
        // re-delivery acks as duplicate instead of a spurious gap.
        let store = AggregatorStore::new(&root, DEFAULT_CAPS);
        assert!(matches!(
            store.receive(&late, &BTreeMap::new(), 3_000).unwrap(),
            Response::Ack {
                high_water: Some(2),
                stored: 0,
                duplicates: 1,
                ..
            }
        ));
        assert_eq!(stored_payloads(&store), vec![b"three\n".to_vec()]);
    }

    #[test]
    fn restart_over_persisted_rings_resumes_without_restoring() {
        let root = tmp("restart");
        let labels = BTreeMap::from([("app".to_string(), "web".to_string())]);
        {
            let store = AggregatorStore::new(&root, DEFAULT_CAPS);
            store
                .receive(&batch(0, &[b"one\n", b"two\n"], 1_000), &labels, 2_000)
                .unwrap();
        }
        // A fresh store over the same directory: duplicates ack as
        // duplicates, the next batch lands, labels answer from the
        // sparse index.
        let store = AggregatorStore::new(&root, DEFAULT_CAPS);
        assert!(matches!(
            store
                .receive(&batch(0, &[b"one\n", b"two\n"], 1_000), &labels, 3_000)
                .unwrap(),
            Response::Ack {
                stored: 0,
                duplicates: 2,
                ..
            }
        ));
        assert!(matches!(
            store
                .receive(&batch(2, &[b"three\n"], 1_002), &labels, 3_000)
                .unwrap(),
            Response::Ack {
                high_water: Some(2),
                stored: 1,
                ..
            }
        ));
        let by_label = store
            .query(&Query {
                labels: labels.clone(),
                ..Query::default()
            })
            .unwrap();
        assert_eq!(by_label.len(), 3);
        assert_eq!(
            stored_payloads(&store),
            vec![b"one\n".to_vec(), b"two\n".to_vec(), b"three\n".to_vec()]
        );
    }

    #[test]
    fn retention_drops_oldest_sealed_segments_by_size_and_age() {
        let root = tmp("retention");
        let caps = AggregatorCaps {
            segment_bytes: 128,
            total_bytes: 256,
            max_age_ms: 10_000,
        };
        let store = AggregatorStore::new(&root, caps);
        for i in 0..20u64 {
            let payload = format!("line {i:02}\n");
            store
                .receive(
                    &batch(i, &[payload.as_bytes()], 1_000 + i),
                    &BTreeMap::new(),
                    2_000,
                )
                .unwrap();
        }
        let records = store
            .query(&Query {
                pod: Some("web-0".into()),
                ..Query::default()
            })
            .unwrap();
        assert!(!records.is_empty());
        assert!(records.first().unwrap().seq > 0, "oldest dropped by size");
        assert_eq!(records.last().unwrap().payload, b"line 19\n");
        let seqs: Vec<u64> = records.iter().map(|r| r.seq).collect();
        assert!(
            seqs.windows(2).all(|w| w[1] == w[0] + 1),
            "retained range contiguous: {seqs:?}"
        );
        // Age: a fresh batch long after the old records seals the old
        // segments behind a new active one; they drop by age even
        // though the size cap is not reached. The in-memory core is
        // rebuilt, so the next seq still lands without a gap.
        store
            .receive(
                &batch(20, &[b"fresh\n"], 100_000),
                &BTreeMap::new(),
                100_000,
            )
            .unwrap();
        let records = store
            .query(&Query {
                pod: Some("web-0".into()),
                ..Query::default()
            })
            .unwrap();
        assert!(
            records.iter().all(|r| r.ts_ms >= 90_000 || r.seq == 20),
            "sealed segments older than the age cap dropped: {records:?}"
        );
        assert_eq!(records.last().unwrap().payload, b"fresh\n");
        assert!(matches!(
            store
                .receive(&batch(21, &[b"next\n"], 100_001), &BTreeMap::new(), 100_001)
                .unwrap(),
            Response::Ack {
                high_water: Some(21),
                stored: 1,
                ..
            }
        ));
    }

    #[test]
    fn uncommitted_tail_is_truncated_on_restart() {
        let root = tmp("uncommitted");
        {
            let store = AggregatorStore::new(&root, DEFAULT_CAPS);
            store
                .receive(&batch(0, &[b"one\n"], 1_000), &BTreeMap::new(), 2_000)
                .unwrap();
        }
        // Crash mid-receive of the next batch: its frame reached the
        // segment file but the commit (and ack) never landed.
        let dir = root.join("web-0").join("main");
        let seg = segment_files(&dir).into_iter().next().unwrap().1;
        let ShipMessage::Batch(next) = batch(1, &[b"two\n"], 1_001) else {
            unreachable!()
        };
        let mut file = std::fs::OpenOptions::new().append(true).open(&seg).unwrap();
        file.write_all(&next.bytes).unwrap();
        drop(file);
        // Restart reconciles to the commit; the re-shipped batch then
        // stores exactly once.
        let store = AggregatorStore::new(&root, DEFAULT_CAPS);
        assert!(matches!(
            store
                .receive(&batch(1, &[b"two\n"], 1_001), &BTreeMap::new(), 3_000)
                .unwrap(),
            Response::Ack {
                high_water: Some(1),
                stored: 1,
                ..
            }
        ));
        assert_eq!(
            stored_payloads(&store),
            vec![b"one\n".to_vec(), b"two\n".to_vec()]
        );
    }

    #[test]
    fn corrupt_commit_refuses_stream_and_keeps_segments() {
        let root = tmp("corrupt-commit");
        let message = batch(0, &[b"one\n", b"two\n"], 1_000);
        {
            let store = AggregatorStore::new(&root, DEFAULT_CAPS);
            store.receive(&message, &BTreeMap::new(), 2_000).unwrap();
        }
        let dir = root.join("web-0").join("main");
        let segments_before: Vec<(PathBuf, Vec<u8>)> = segment_files(&dir)
            .into_iter()
            .map(|(_, path)| {
                let bytes = std::fs::read(&path).unwrap();
                (path, bytes)
            })
            .collect();
        assert!(!segments_before.is_empty());
        // The commit file is present but no longer parses. Treating
        // it as an empty commit would delete the acked segments as
        // orphans and re-ack seq 0..=1 as newly stored.
        std::fs::write(dir.join("aggregator.json"), b"not json").unwrap();
        let store = AggregatorStore::new(&root, DEFAULT_CAPS);
        let err = store
            .receive(&message, &BTreeMap::new(), 3_000)
            .unwrap_err();
        assert!(err.contains("corrupt"), "unexpected error: {err}");
        // Query must refuse too, not silently answer with no records.
        let err = store
            .query(&Query {
                pod: Some("web-0".into()),
                ..Query::default()
            })
            .unwrap_err();
        assert!(err.contains("corrupt"), "unexpected error: {err}");
        for (path, bytes) in &segments_before {
            assert_eq!(
                &std::fs::read(path).unwrap(),
                bytes,
                "segment {} must survive a corrupt commit",
                path.display()
            );
        }
    }

    #[tokio::test]
    async fn assignment_check_refuses_other_nodes_pod_and_accepts_bound_and_absent() {
        use std::time::SystemTime;
        // web-0 is bound to agent-b, web-1 to the shipper agent-a,
        // and gone-0 is absent (deleted Pod backlog).
        let assignment: AssignmentLookup = Arc::new(|pod| match pod {
            "web-0" => Some("agent-b".to_string()),
            "web-1" => Some("agent-a".to_string()),
            _ => None,
        });
        let agg_root = tmp("assignment-agg");
        let now = SystemTime::now();
        let validity = Duration::from_secs(3600);
        let ca = fleetr_pki::Ca::generate("fleetr-ca", now, validity).unwrap();
        let server_leaf = ca.issue("node-1", now, validity).unwrap();
        let server_tls = Arc::new(fleetr_pki::server_config(ca.cert(), &server_leaf).unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let store = Arc::new(AggregatorStore::new(&agg_root, DEFAULT_CAPS));
        tokio::spawn(serve(listener, server_tls, store.clone(), assignment));

        let agent_leaf = ca.issue("agent-a", now, validity).unwrap();
        let agent_tls = Arc::new(fleetr_pki::client_config(ca.cert(), &agent_leaf).unwrap());
        let mut stream = dial(addr, "node-1", &agent_tls).await.unwrap();
        async fn ship(
            stream: &mut tokio_rustls::client::TlsStream<TcpStream>,
            message: ShipMessage,
        ) -> Result<Response, String> {
            let body = encode_request(&message, &BTreeMap::new());
            stream.write_all(&frame(&body)).await.unwrap();
            stream.flush().await.unwrap();
            let answer = read_frame(stream).await.unwrap().unwrap();
            let wire: WireResponse = serde_json::from_slice(&answer).unwrap();
            decode_response(wire)
        }

        // Bound to another Node: refused with an error, nothing stored.
        let refused = ship(&mut stream, batch_for("web-0", 0, &[b"forged\n"], 1_000)).await;
        let err = refused.unwrap_err();
        assert!(
            err.contains("assigned to Node agent-b"),
            "unexpected: {err}"
        );
        assert!(
            stored_payloads_for(&store, "web-0").is_empty(),
            "a refused batch must store nothing"
        );

        // Bound to the shipper: stored.
        let accepted = ship(&mut stream, batch_for("web-1", 0, &[b"mine\n"], 1_000)).await;
        assert!(
            matches!(accepted, Ok(Response::Ack { stored: 1, .. })),
            "bound Pod batch must be acked stored: {accepted:?}"
        );
        assert_eq!(
            stored_payloads_for(&store, "web-1"),
            vec![b"mine\n".to_vec()]
        );

        // Absent Pod (deleted backlog): stored, the documented residual.
        let absent = ship(&mut stream, batch_for("gone-0", 0, &[b"backlog\n"], 1_000)).await;
        assert!(
            matches!(absent, Ok(Response::Ack { stored: 1, .. })),
            "absent Pod batch must be acked stored: {absent:?}"
        );
        assert_eq!(
            stored_payloads_for(&store, "gone-0"),
            vec![b"backlog\n".to_vec()]
        );
    }

    #[tokio::test]
    async fn ship_once_over_mutual_tls_and_admin_refused() {
        use std::time::SystemTime;
        // Node store with two shipped records (fleetr#144 tier).
        let node_root = tmp("ship-node");
        {
            use fleetr_agent::{Caps, SegmentWriter};
            let dir = node_root.join("web-0").join("main");
            let mut writer = SegmentWriter::open(
                &dir,
                Caps {
                    segment_bytes: 1 << 20,
                    total_bytes: 10 << 20,
                },
            )
            .unwrap();
            writer.append(b"hello\n").unwrap();
            writer.append(b"world\n").unwrap();
        }
        let node_store = LogStore::new(&node_root);
        let labels = BTreeMap::from([(
            "web-0".to_string(),
            BTreeMap::from([("app".to_string(), "web".to_string())]),
        )]);
        node_store.ship(&labels, 1_000);

        let agg_root = tmp("ship-agg");
        let now = SystemTime::now();
        let validity = Duration::from_secs(3600);
        let ca = fleetr_pki::Ca::generate("fleetr-ca", now, validity).unwrap();
        let server_leaf = ca.issue("node-1", now, validity).unwrap();
        let server_tls = Arc::new(fleetr_pki::server_config(ca.cert(), &server_leaf).unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let store = Arc::new(AggregatorStore::new(&agg_root, DEFAULT_CAPS));
        tokio::spawn(serve(
            listener,
            server_tls,
            store.clone(),
            Arc::new(|_| None),
        ));

        // The agent identity ships; acked_seq persists in the node
        // store, so a second pass sends nothing.
        let agent_leaf = ca.issue("agent-a", now, validity).unwrap();
        let agent_tls = Arc::new(fleetr_pki::client_config(ca.cert(), &agent_leaf).unwrap());
        let endpoints = vec![(addr, "node-1".to_string())];
        let report = ship_once(&node_root, &endpoints, &agent_tls, 4).await;
        assert!(report.errors.is_empty(), "{:?}", report.errors);
        assert_eq!(report.messages, 1);
        assert_eq!(report.streams_advanced, 1);
        assert_eq!(
            stored_payloads(&store),
            vec![b"hello\n".to_vec(), b"world\n".to_vec()]
        );
        let report = ship_once(&node_root, &endpoints, &agent_tls, 4).await;
        assert_eq!(report.messages, 0, "acked work is not re-shipped");

        // Admin may not ship: the connection is dropped unanswered
        // and the pass reports the failure instead of acking.
        let admin_leaf = ca.issue("admin", now, validity).unwrap();
        let admin_tls = Arc::new(fleetr_pki::client_config(ca.cert(), &admin_leaf).unwrap());
        // Force un-acked work again by clearing the persisted ack.
        node_store
            .record_aggregator_ack("web-0", "main", None)
            .unwrap();
        let report = ship_once(&node_root, &endpoints, &admin_tls, 4).await;
        assert_eq!(report.messages, 0);
        assert!(!report.errors.is_empty(), "admin shipping must fail");
        assert_eq!(
            stored_payloads(&store).len(),
            2,
            "nothing extra stored by the refused connection"
        );
    }

    #[test]
    fn absent_stream_budget_caps_new_streams_per_identity_per_window() {
        let mut budget = AbsentStreamBudget::default();
        let t0 = 1_000_000;
        for i in 0..MAX_ABSENT_POD_STREAMS_PER_IDENTITY {
            budget
                .admit("agent-a", &format!("gone-{i}"), "main", false, t0)
                .unwrap();
        }
        // One past the cap: refused, naming the bound.
        let err = budget
            .admit("agent-a", "gone-over", "main", false, t0)
            .unwrap_err();
        assert!(err.contains("absent-Pod streams"), "unexpected: {err}");
        // A stream admitted in this window passes again, and an
        // established stream passes without spending budget.
        budget
            .admit("agent-a", "gone-0", "main", false, t0)
            .unwrap();
        budget.admit("agent-a", "old-0", "main", true, t0).unwrap();
        // Another identity's budget is unaffected.
        budget
            .admit("agent-b", "gone-over", "main", false, t0)
            .unwrap();
        // The next window admits new streams again.
        budget
            .admit(
                "agent-a",
                "gone-over",
                "main",
                false,
                t0 + ABSENT_POD_STREAM_WINDOW_MS,
            )
            .unwrap();
    }

    #[tokio::test]
    async fn absent_pod_stream_cap_refuses_forged_streams_but_not_bound_or_other_identity() {
        use std::time::SystemTime;
        // mine-0 is bound to the shipper agent-a; every gone-* Pod is
        // absent from the store.
        let assignment: AssignmentLookup = Arc::new(|pod| match pod {
            "mine-0" => Some("agent-a".to_string()),
            _ => None,
        });
        let agg_root = tmp("absent-cap-agg");
        let now = SystemTime::now();
        let validity = Duration::from_secs(3600);
        let ca = fleetr_pki::Ca::generate("fleetr-ca", now, validity).unwrap();
        let server_leaf = ca.issue("node-1", now, validity).unwrap();
        let server_tls = Arc::new(fleetr_pki::server_config(ca.cert(), &server_leaf).unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let store = Arc::new(AggregatorStore::new(&agg_root, DEFAULT_CAPS));
        tokio::spawn(serve(listener, server_tls, store.clone(), assignment));

        async fn ship(
            stream: &mut tokio_rustls::client::TlsStream<TcpStream>,
            message: ShipMessage,
        ) -> Result<Response, String> {
            let body = encode_request(&message, &BTreeMap::new());
            stream.write_all(&frame(&body)).await.unwrap();
            stream.flush().await.unwrap();
            let answer = read_frame(stream).await.unwrap().unwrap();
            let wire: WireResponse = serde_json::from_slice(&answer).unwrap();
            decode_response(wire)
        }

        let agent_leaf = ca.issue("agent-a", now, validity).unwrap();
        let agent_tls = Arc::new(fleetr_pki::client_config(ca.cert(), &agent_leaf).unwrap());
        let mut stream = dial(addr, "node-1", &agent_tls).await.unwrap();
        // Fill the absent-Pod budget with distinct forged streams.
        for i in 0..MAX_ABSENT_POD_STREAMS_PER_IDENTITY {
            let pod = format!("gone-{i}");
            let accepted = ship(&mut stream, batch_for(&pod, 0, &[b"x\n"], 1_000)).await;
            assert!(
                matches!(accepted, Ok(Response::Ack { stored: 1, .. })),
                "absent stream {i} within the cap must land: {accepted:?}"
            );
        }
        // The next new absent-Pod stream is refused explicitly and
        // stores nothing.
        let refused = ship(
            &mut stream,
            batch_for("gone-over", 0, &[b"forged\n"], 1_000),
        )
        .await;
        let err = refused.unwrap_err();
        assert!(err.contains("absent-Pod streams"), "unexpected: {err}");
        assert!(
            stored_payloads_for(&store, "gone-over").is_empty(),
            "a refused stream must store nothing"
        );
        // An established absent-Pod stream still flows.
        let established = ship(&mut stream, batch_for("gone-0", 1, &[b"more\n"], 1_001)).await;
        assert!(
            matches!(established, Ok(Response::Ack { stored: 1, .. })),
            "established absent stream must land: {established:?}"
        );
        // A Pod bound to the shipper is exempt past the cap.
        let bound = ship(&mut stream, batch_for("mine-0", 0, &[b"mine\n"], 1_000)).await;
        assert!(
            matches!(bound, Ok(Response::Ack { stored: 1, .. })),
            "bound Pod batch must land past the cap: {bound:?}"
        );
        assert_eq!(
            stored_payloads_for(&store, "mine-0"),
            vec![b"mine\n".to_vec()]
        );

        // Another identity's budget is unaffected: agent-b may still
        // create the stream agent-a was refused.
        let other_leaf = ca.issue("agent-b", now, validity).unwrap();
        let other_tls = Arc::new(fleetr_pki::client_config(ca.cert(), &other_leaf).unwrap());
        let mut other = dial(addr, "node-1", &other_tls).await.unwrap();
        let accepted = ship(
            &mut other,
            batch_for("gone-over", 0, &[b"backlog\n"], 1_000),
        )
        .await;
        assert!(
            matches!(accepted, Ok(Response::Ack { stored: 1, .. })),
            "other identity must not share the budget: {accepted:?}"
        );
    }
}
