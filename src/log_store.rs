//! The node-local log store and the shipper that feeds it (fleetr#144).
//!
//! Container output is first captured into the agent's per-Pod segments
//! ([`fleetr_agent::PodLogs`], raw payloads, reclaimed when the Pod leaves
//! the Node). Every agent tick, after the pump and before reclaim, the
//! shipper copies new source records into this store: per-(Pod, container)
//! segment files of versioned [`fleetr_logs`] records (timestamp, stream,
//! identity) under `<log_dir>/.fleetr-store/<pod>/<container>/`, with a
//! sparse time+label index (`index.json`, one entry per segment, the
//! [`fleetr_logs::SparseIndex`] shape) beside them. The store is not
//! reclaimed with the Pod, so a deleted Pod's logs stay queryable
//! ([`LogStore::query`], and the `ctl logs` fallback in [`crate::logs`])
//! until store retention drops them. This is the node tier of
//! `docs/log-platform.md` in the fleetr-logs repo; the shipper in
//! [`crate::log_aggregator`] forwards stored records onward to the
//! cluster aggregator (fleetr#293) when the agent is configured with
//! aggregator endpoints, tracking the aggregator's ack per stream in
//! the stream state so stored logs survive the Node that ran the Pod.
//!
//! Bounds and drop policy:
//!
//! - Shipping is bounded per stream per tick
//!   ([`StoreCaps::ship_bytes_per_tick`]) so a backlog cannot stall the
//!   agent tick. A Pod with unshipped backlog (or a shipping error) keeps
//!   its source directory: reclaim skips it until the backlog drains.
//! - The shipper never blocks container output. If the store cannot be
//!   written (disk full, permissions), shipping retries next tick while
//!   the source ring keeps rotating; records the source ring drops before
//!   they ship are lost (drop-oldest, the design's stated policy) and the
//!   gap is logged when shipping resumes past it.
//! - Store retention is per stream: oldest sealed segments drop while the
//!   stream exceeds [`StoreCaps::total_bytes`] or their newest record is
//!   older than [`StoreCaps::max_age_ms`] (prefix-only, active segment
//!   kept, as in [`fleetr_logs::Ring`]). A stream whose Pod is gone and
//!   whose newest record is older than the age cap is removed whole, so
//!   deleted Pods do not pin their last segment forever.
//! - Restart safety: the per-stream state (`state.json`: next source
//!   offset, labels, source-directory identity) is persisted after the
//!   segment append is synced, so a restart resumes without re-shipping.
//!   A crash between the segment sync and the state write re-ships at
//!   most one tick's batch for that stream (duplicates bounded by
//!   `ship_bytes_per_tick`); a torn segment tail from a crash mid-append
//!   is truncated on next open and its records re-shipped, so nothing is
//!   lost there. A Pod recreated under the same name restarts its source
//!   offsets at 0; the shipper detects the new incarnation (source
//!   directory absent for a tick, directory identity changed, or source
//!   offsets regressed) and ships it as a new generation appended after
//!   the old one, never deduplicated against it.
//!
//! A stored record's `ts_ms` is the source record's capture time
//! (`captured_ms`, fleetr-agent#63) when it carries one; untimed
//! legacy/v1 records fall back to ship time. The stream maps through
//! exactly, including `Merged` (what the agent pump records today,
//! because the runtime drain merges stdout/stderr), which is stored
//! as `fleetr_logs::Stream::Merged` rather than misattributed to
//! stdout. Only an untagged legacy/v1 record is stored as stdout,
//! because its stream is genuinely unknown.

use fleetr_logs::{IndexEntry, Query, Record, SegmentSummary, SparseIndex, Stream};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::path::{Path, PathBuf};

/// Store directory inside the agent's log dir. The leading dot keeps it
/// out of the Pod namespace; reclaim must exempt it (see
/// [`crate::agent`]).
pub const STORE_DIR: &str = ".fleetr-store";

/// Largest payload in one stored record. Source records are at most half
/// a source segment (512 KiB at [`crate::agent::LOG_CAPS`]); splitting at
/// this bound keeps every record under the format's 1 MiB body cap.
const MAX_PAYLOAD: usize = 256 << 10;

#[derive(Debug, Clone, Copy)]
pub struct StoreCaps {
    /// Seal the active segment when the next record would exceed this.
    pub segment_bytes: usize,
    /// Per-stream retention cap over sealed + active segments.
    pub total_bytes: usize,
    /// Per-stream age retention; see the module docs.
    pub max_age_ms: u64,
    /// Backpressure bound: source payload bytes shipped per stream per
    /// tick (at least one record always ships, so progress is certain).
    pub ship_bytes_per_tick: usize,
}

/// 1 MiB segments (as the source ring), 64 MiB and 7 days per stream,
/// 4 MiB shipped per stream per tick.
pub const STORE_CAPS: StoreCaps = StoreCaps {
    segment_bytes: 1 << 20,
    total_bytes: 64 << 20,
    max_age_ms: 7 * 24 * 60 * 60 * 1000,
    ship_bytes_per_tick: 4 << 20,
};

/// What [`LogStore::load_ring`] hands the aggregator shipper: the
/// stored ring, the persisted aggregator ack, and the last known
/// Pod labels.
pub type AggregatorSource = (fleetr_logs::Ring, Option<u64>, BTreeMap<String, String>);

/// Outcome of one [`LogStore::ship`] pass.
#[derive(Debug, Default)]
pub struct ShipReport {
    /// Pods whose source directory must survive reclaim this tick:
    /// unshipped backlog remains, or shipping them failed.
    pub backlog_pods: BTreeSet<String>,
    /// Records appended to the store in this pass.
    pub shipped_records: usize,
    /// Per-stream failures, as `<pod>/<container>: <error>`.
    pub errors: Vec<String>,
}

/// The persisted sparse-index entry for one segment file. Mirrors
/// [`IndexEntry`] plus the file size, so a stale index (crash between
/// segment append and index write) is detected and rebuilt.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoredEntry {
    base_seq: u64,
    count: u64,
    bytes: u64,
    min_ts_ms: u64,
    max_ts_ms: u64,
    labels: BTreeMap<String, String>,
}

/// Per-stream shipper state, persisted beside the segments.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct StreamState {
    /// Next source offset to ship for the current Pod incarnation.
    next_source_seq: u64,
    /// Pod incarnations shipped into this stream, from 0.
    generation: u64,
    /// The source directory was absent at the last ship pass.
    source_absent: bool,
    /// Identity (inode) of the source container directory, 0 if unknown.
    source_dir_id: u64,
    /// Last known Pod labels; index entries snapshot these at segment
    /// creation, so relabelling does not rewrite history.
    labels: BTreeMap<String, String>,
    /// Highest stored sequence the cluster aggregator has acked
    /// (fleetr#293), `None` until the first ack. The aggregator
    /// shipper resumes from here after a restart or disconnect.
    #[serde(default)]
    aggregator_acked_seq: Option<u64>,
}

#[derive(Debug)]
pub struct LogStore {
    log_dir: PathBuf,
    caps: StoreCaps,
}

impl LogStore {
    pub fn new(log_dir: impl Into<PathBuf>) -> LogStore {
        LogStore::with_caps(log_dir, STORE_CAPS)
    }

    pub fn with_caps(log_dir: impl Into<PathBuf>, caps: StoreCaps) -> LogStore {
        LogStore {
            log_dir: log_dir.into(),
            caps,
        }
    }

    fn root(&self) -> PathBuf {
        self.log_dir.join(STORE_DIR)
    }

    fn stream_dir(&self, pod: &str, container: &str) -> PathBuf {
        self.root().join(pod).join(container)
    }

    /// Ship every source stream's new records into the store, mark
    /// vanished streams absent, and apply retention. `labels` carries
    /// the current Pod labels by Pod name for the Pods the agent lists;
    /// streams without an entry keep their last known labels.
    pub fn ship(
        &self,
        labels: &BTreeMap<String, BTreeMap<String, String>>,
        now_ms: u64,
    ) -> ShipReport {
        let mut report = ShipReport::default();
        let present = scan_streams(&self.log_dir, true);
        let stored = scan_streams(&self.root(), false);
        for (pod, container) in &stored {
            if present.contains(&(pod.clone(), container.clone())) {
                continue;
            }
            if let Err(e) = self.mark_absent(pod, container, now_ms) {
                report.errors.push(format!("{pod}/{container}: {e}"));
            }
        }
        for (pod, container) in &present {
            match self.ship_stream(pod, container, labels.get(pod), now_ms) {
                Ok((shipped, backlog)) => {
                    report.shipped_records += shipped;
                    if backlog {
                        report.backlog_pods.insert(pod.clone());
                    }
                }
                Err(e) => {
                    report.backlog_pods.insert(pod.clone());
                    report.errors.push(format!("{pod}/{container}: {e}"));
                }
            }
        }
        report
    }

    /// A stored stream whose source is gone: remember the absence (a
    /// reappearing source is a new Pod incarnation) and expire the whole
    /// stream once its newest record is older than the age cap.
    fn mark_absent(&self, pod: &str, container: &str, now_ms: u64) -> Result<(), String> {
        let dir = self.stream_dir(pod, container);
        let mut state = load_state(&dir);
        let (entries, rebuilt) = self.load_index(pod, container, &state.labels)?;
        let newest = entries.iter().map(|e| e.max_ts_ms).max();
        if let Some(newest) = newest {
            if newest.saturating_add(self.caps.max_age_ms) < now_ms {
                std::fs::remove_dir_all(&dir)
                    .map_err(|e| format!("expiring stored stream failed: {e}"))?;
                return Ok(());
            }
        }
        if !state.source_absent {
            state.source_absent = true;
            save_json(&dir.join("state.json"), &state)?;
        }
        if rebuilt {
            save_json(&dir.join("index.json"), &entries)?;
        }
        Ok(())
    }

    /// Ship one stream; returns (records shipped, backlog remains).
    fn ship_stream(
        &self,
        pod: &str,
        container: &str,
        labels: Option<&BTreeMap<String, String>>,
        now_ms: u64,
    ) -> Result<(usize, bool), String> {
        let source_dir = self.log_dir.join(pod).join(container);
        let dir = self.stream_dir(pod, container);
        let mut state = load_state(&dir);
        let mut state_dirty = false;
        if let Some(labels) = labels {
            if state.labels != *labels {
                state.labels = labels.clone();
                state_dirty = true;
            }
        }
        let dir_id = dir_identity(&source_dir);
        let recreated = state.source_absent
            || (state.source_dir_id != 0 && dir_id != 0 && state.source_dir_id != dir_id);
        if recreated && state.next_source_seq > 0 {
            state.generation += 1;
            state.next_source_seq = 0;
            state_dirty = true;
        }
        if state.source_absent {
            state.source_absent = false;
            state_dirty = true;
        }
        if dir_id != 0 {
            state.source_dir_id = dir_id;
        }

        let mut records =
            fleetr_agent::logseg::read_records_from(&source_dir, state.next_source_seq)
                .map_err(|e| format!("reading source segments failed: {e:?}"))?;
        if records.is_empty() && state.next_source_seq > 0 {
            // Nothing at or after the cursor: either caught up, or the
            // Pod was recreated and its offsets restarted below the
            // cursor (the directory-identity check above usually catches
            // this first). Probe the record before the cursor.
            let probe =
                fleetr_agent::logseg::read_records_from(&source_dir, state.next_source_seq - 1)
                    .map_err(|e| format!("reading source segments failed: {e:?}"))?;
            if probe.is_empty() {
                state.generation += 1;
                state.next_source_seq = 0;
                state_dirty = true;
                records = fleetr_agent::logseg::read_records_from(&source_dir, 0)
                    .map_err(|e| format!("reading source segments failed: {e:?}"))?;
            }
        }
        if let Some(first) = records.first().map(|r| r.offset) {
            if first > state.next_source_seq {
                eprintln!(
                    "fleetr agent: log store gap for {pod}/{container}: source \
                     offsets {}..{first} were dropped by source retention \
                     before shipping",
                    state.next_source_seq
                );
            }
        }
        // Backpressure bound, but always ship at least one record.
        let mut budget = self.caps.ship_bytes_per_tick;
        let mut take = 0;
        for record in &records {
            if take > 0 && record.payload.len() > budget {
                break;
            }
            budget = budget.saturating_sub(record.payload.len());
            take += 1;
        }
        let backlog = take < records.len();
        records.truncate(take);

        let (mut entries, rebuilt) = self.load_index(pod, container, &state.labels)?;
        let mut shipped = 0;
        if !records.is_empty() {
            std::fs::create_dir_all(&dir)
                .map_err(|e| format!("creating store directory failed: {e}"))?;
            let mut next_seq = entries
                .iter()
                .map(|e| e.base_seq + e.count)
                .max()
                .unwrap_or(0);
            for source in &records {
                // Capture time when the source record carries one;
                // ship time only for untimed legacy/v1 records.
                let ts_ms = source.captured_ms.unwrap_or(now_ms);
                for chunk in source.payload.chunks(MAX_PAYLOAD) {
                    let record = Record {
                        seq: next_seq,
                        ts_ms,
                        stream: stored_stream(source.stream),
                        pod: pod.to_string(),
                        container: container.to_string(),
                        payload: chunk.to_vec(),
                    };
                    let framed = fleetr_logs::record::encode(&record)
                        .map_err(|e| format!("encoding stored record failed: {e:?}"))?;
                    let rotate = match entries.last() {
                        Some(active) => {
                            active.count > 0
                                && active.bytes as usize + framed.len() > self.caps.segment_bytes
                        }
                        None => false,
                    };
                    if rotate || entries.is_empty() {
                        entries.push(StoredEntry {
                            base_seq: next_seq,
                            count: 0,
                            bytes: 0,
                            min_ts_ms: ts_ms,
                            max_ts_ms: ts_ms,
                            labels: state.labels.clone(),
                        });
                    }
                    let active = entries.last_mut().unwrap();
                    let path = dir.join(segment_name(active.base_seq));
                    let mut file = std::fs::OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(&path)
                        .map_err(|e| format!("opening stored segment failed: {e}"))?;
                    file.write_all(&framed)
                        .and_then(|()| file.sync_data())
                        .map_err(|e| format!("appending stored segment failed: {e}"))?;
                    active.count += 1;
                    active.bytes += framed.len() as u64;
                    active.min_ts_ms = active.min_ts_ms.min(ts_ms);
                    active.max_ts_ms = active.max_ts_ms.max(ts_ms);
                    next_seq += 1;
                    shipped += 1;
                }
            }
            if let Some(last) = records.last() {
                state.next_source_seq = last.offset + 1;
            }
        }
        let pruned = self.prune(&dir, &mut entries, now_ms)?;
        // Persist only on change: an idle stream must not rewrite its
        // state and index every agent tick.
        let dirty = shipped > 0 || pruned > 0 || rebuilt || state_dirty;
        if dirty && (!entries.is_empty() || dir.exists()) {
            std::fs::create_dir_all(&dir)
                .map_err(|e| format!("creating store directory failed: {e}"))?;
            save_json(&dir.join("index.json"), &entries)?;
            save_json(&dir.join("state.json"), &state)?;
        }
        Ok((shipped, backlog))
    }

    /// Retention over one stream's segments: drop oldest sealed segments
    /// while over the size cap or entirely older than the age cap,
    /// prefix-only; the active (last) segment is never dropped here.
    fn prune(
        &self,
        dir: &Path,
        entries: &mut Vec<StoredEntry>,
        now_ms: u64,
    ) -> Result<usize, String> {
        let mut dropped = 0;
        let cutoff = now_ms.saturating_sub(self.caps.max_age_ms);
        while entries.len() > 1 {
            let total: u64 = entries.iter().map(|e| e.bytes).sum();
            let oldest = &entries[0];
            if total as usize <= self.caps.total_bytes && oldest.max_ts_ms >= cutoff {
                break;
            }
            let path = dir.join(segment_name(oldest.base_seq));
            match std::fs::remove_file(&path) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(format!("dropping stored segment failed: {e}")),
            }
            entries.remove(0);
            dropped += 1;
        }
        Ok(dropped)
    }

    /// Load a stream's index, rebuilding it from the segment files when
    /// it is missing, unreadable, or stale (a segment file whose size
    /// disagrees with its entry, e.g. a crash between append and index
    /// write). A torn segment tail is truncated during the rebuild.
    fn load_index(
        &self,
        pod: &str,
        container: &str,
        fallback_labels: &BTreeMap<String, String>,
    ) -> Result<(Vec<StoredEntry>, bool), String> {
        let dir = self.stream_dir(pod, container);
        let stored: Vec<StoredEntry> = std::fs::read(dir.join("index.json"))
            .ok()
            .and_then(|bytes| serde_json::from_slice(&bytes).ok())
            .unwrap_or_default();
        let mut files = segment_files(&dir);
        files.sort();
        let fresh = stored.len() == files.len()
            && stored.iter().zip(&files).all(|(entry, (base, path))| {
                entry.base_seq == *base
                    && std::fs::metadata(path).map(|m| m.len()).unwrap_or(0) == entry.bytes
            });
        if fresh {
            return Ok((stored, false));
        }
        let mut entries = Vec::new();
        for (base, path) in files {
            let bytes =
                std::fs::read(&path).map_err(|e| format!("reading stored segment failed: {e}"))?;
            let decoded = fleetr_logs::record::decode(&bytes);
            if decoded.tail_bytes > 0 {
                let keep = (bytes.len() - decoded.tail_bytes) as u64;
                let file = std::fs::OpenOptions::new()
                    .write(true)
                    .open(&path)
                    .map_err(|e| format!("truncating torn stored segment failed: {e}"))?;
                file.set_len(keep)
                    .map_err(|e| format!("truncating torn stored segment failed: {e}"))?;
            }
            if decoded.records.is_empty() {
                continue;
            }
            let labels = stored
                .iter()
                .find(|e| e.base_seq == base)
                .map(|e| e.labels.clone())
                .unwrap_or_else(|| fallback_labels.clone());
            entries.push(StoredEntry {
                base_seq: base,
                count: decoded.records.len() as u64,
                bytes: (bytes.len() - decoded.tail_bytes) as u64,
                min_ts_ms: decoded.records.iter().map(|r| r.ts_ms).min().unwrap_or(0),
                max_ts_ms: decoded.records.iter().map(|r| r.ts_ms).max().unwrap_or(0),
                labels,
            });
        }
        entries.sort_by_key(|e| e.base_seq);
        Ok((entries, true))
    }

    /// Records matching `query` (exact Pod, label subset, inclusive time
    /// window), via the sparse index: only segments whose entry matches
    /// are scanned, then records are filtered exactly. Sorted by
    /// (Pod, container, seq).
    pub fn query(&self, query: &Query) -> Result<Vec<Record>, String> {
        let mut index = SparseIndex::new();
        for (pod, container) in scan_streams(&self.root(), false) {
            if let Some(want) = &query.pod {
                if *want != pod {
                    continue;
                }
            }
            let state = load_state(&self.stream_dir(&pod, &container));
            let (entries, _) = self.load_index(&pod, &container, &state.labels)?;
            for entry in &entries {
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
                Err(e) => return Err(format!("reading stored segment failed: {e}")),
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

    /// The not-yet-shipped source output of one Pod, per container in
    /// name order: the source records past the shipper's persisted
    /// offset (`next_source_seq`), so a record appears in exactly one
    /// of the store and this tail. A recreated Pod incarnation (the
    /// same detection [`LogStore::ship`] uses) restarts the offset at
    /// 0, so its whole source is unshipped. Only streams whose current
    /// label snapshot carries every selector pair are returned; a
    /// stream never shipped has an empty snapshot, so a non-empty
    /// selector excludes it until the first ship pass records labels.
    /// Containers with nothing unshipped are omitted.
    ///
    /// Only records inside the inclusive `[from_ms, to_ms]` window are
    /// returned: a record carrying a capture time is filtered by that
    /// time exactly, so a window ending in the past still sees an
    /// unshipped record captured inside it. An untimed legacy/v1
    /// record has no capture time to filter by, so it keeps the old
    /// rule — treated as captured at `now_ms`, included only when the
    /// window reaches the present.
    pub fn unshipped(
        &self,
        pod: &str,
        labels: &BTreeMap<String, String>,
        from_ms: u64,
        to_ms: u64,
        now_ms: u64,
    ) -> Result<Vec<(String, Vec<u8>)>, String> {
        let mut out = Vec::new();
        for container in subdirs(&self.log_dir.join(pod)) {
            let state = load_state(&self.stream_dir(pod, &container));
            if !labels
                .iter()
                .all(|(key, value)| state.labels.get(key) == Some(value))
            {
                continue;
            }
            let source_dir = self.log_dir.join(pod).join(&container);
            let dir_id = dir_identity(&source_dir);
            let recreated = state.source_absent
                || (state.source_dir_id != 0 && dir_id != 0 && state.source_dir_id != dir_id);
            let mut start = state.next_source_seq;
            if recreated && start > 0 {
                start = 0;
            }
            let read = |from: u64| {
                fleetr_agent::logseg::read_records_from(&source_dir, from)
                    .map_err(|e| format!("reading source segments failed: {e:?}"))
            };
            let mut records = read(start)?;
            if records.is_empty() && start > 0 {
                // Caught up, or the Pod was recreated and its offsets
                // restarted below the cursor (as in `ship_stream`):
                // probe the record before the cursor.
                if read(start - 1)?.is_empty() {
                    records = read(0)?;
                }
            }
            let mut payload = Vec::new();
            for record in records {
                // Timed records filter by capture time; untimed ones
                // are treated as captured at query time.
                let ts_ms = record.captured_ms.unwrap_or(now_ms);
                if ts_ms >= from_ms && ts_ms <= to_ms {
                    payload.extend(record.payload);
                }
            }
            if payload.is_empty() {
                continue;
            }
            out.push((container, payload));
        }
        Ok(out)
    }

    /// Every stored `(pod, container)` stream, for the aggregator
    /// shipper ([`crate::log_aggregator::ship_once`]).
    pub fn streams(&self) -> Vec<(String, String)> {
        scan_streams(&self.root(), false).into_iter().collect()
    }

    /// Whether the aggregator still owes this stream an ack: the
    /// persisted index's newest sequence is past the persisted ack.
    /// Cheap (two small JSON reads, no segment scan) so the shipper
    /// can skip caught-up streams every pass; a missing or stale
    /// index answers `true` and the ring load decides exactly.
    pub fn aggregator_pending(&self, pod: &str, container: &str) -> bool {
        let dir = self.stream_dir(pod, container);
        let state = load_state(&dir);
        let entries: Vec<StoredEntry> = match std::fs::read(dir.join("index.json"))
            .ok()
            .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        {
            Some(entries) => entries,
            None => return true,
        };
        let newest = entries.iter().map(|e| e.base_seq + e.count).max();
        match (newest, state.aggregator_acked_seq) {
            (None, _) => false,
            (Some(next), None) => next > 0,
            (Some(next), Some(acked)) => acked + 1 < next,
        }
    }

    /// One stored stream as a [`fleetr_logs::Ring`] for the
    /// aggregator shipper, with the persisted aggregator ack and the
    /// stream's last known labels. Segment files load verbatim
    /// (corrupt frames keep their sequence position, so the
    /// aggregator records them as permanent gaps); a torn tail is
    /// left for the next ship pass to truncate and is not exported.
    /// The ring never drops on load: node retention already bounded
    /// what is on disk, and a dropped un-acked range must reach the
    /// shipper as a gap report, not vanish here.
    pub fn load_ring(&self, pod: &str, container: &str) -> Result<AggregatorSource, String> {
        let dir = self.stream_dir(pod, container);
        let state = load_state(&dir);
        let mut ring = fleetr_logs::Ring::new(
            pod,
            container,
            fleetr_logs::Caps {
                segment_bytes: self.caps.segment_bytes,
                total_bytes: usize::MAX,
            },
        );
        let mut files = segment_files(&dir);
        files.sort();
        for (base, path) in files {
            let bytes =
                std::fs::read(&path).map_err(|e| format!("reading stored segment failed: {e}"))?;
            ring.load_segment_bytes(base, &bytes)
                .map_err(|e| format!("loading stored segment failed: {e:?}"))?;
        }
        Ok((ring, state.aggregator_acked_seq, state.labels))
    }

    /// Persist the aggregator's ack for one stream (fleetr#293), so
    /// shipping resumes after it instead of re-sending acked records.
    pub fn record_aggregator_ack(
        &self,
        pod: &str,
        container: &str,
        acked_seq: Option<u64>,
    ) -> Result<(), String> {
        let dir = self.stream_dir(pod, container);
        std::fs::create_dir_all(&dir)
            .map_err(|e| format!("creating store directory failed: {e}"))?;
        let mut state = load_state(&dir);
        state.aggregator_acked_seq = acked_seq;
        save_json(&dir.join("state.json"), &state)
    }

    /// The stored output of one Pod, containers in name order, or `None`
    /// when the store holds nothing for it. This is what keeps
    /// `ctl logs` answering after the Pod (and its source segments) are
    /// gone.
    pub fn read_pod(&self, pod: &str) -> Result<Option<String>, String> {
        let records = self.query(&Query {
            pod: Some(pod.to_string()),
            ..Query::default()
        })?;
        if records.is_empty() {
            return Ok(None);
        }
        let mut out = Vec::new();
        for record in records {
            out.extend(record.payload);
        }
        Ok(Some(String::from_utf8_lossy(&out).into_owned()))
    }
}

/// The stored stream for a source record's stream tag. Stdout,
/// stderr and merged map through exactly; an untagged (legacy/v1)
/// record is stored as stdout because its stream is unknown.
fn stored_stream(stream: Option<fleetr_agent::logseg::Stream>) -> Stream {
    match stream {
        Some(fleetr_agent::logseg::Stream::Stderr) => Stream::Stderr,
        Some(fleetr_agent::logseg::Stream::Merged) => Stream::Merged,
        Some(fleetr_agent::logseg::Stream::Stdout) | None => Stream::Stdout,
    }
}

fn segment_name(base_seq: u64) -> String {
    format!("seg-{base_seq:020}.log")
}

/// `(base_seq, path)` for every segment file in a stream directory.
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

/// Every `(pod, container)` stream directory under `root`. With
/// `skip_store`, the store directory itself is not a Pod.
fn scan_streams(root: &Path, skip_store: bool) -> BTreeSet<(String, String)> {
    let mut out = BTreeSet::new();
    for pod in subdirs(root) {
        if skip_store && pod == STORE_DIR {
            continue;
        }
        for container in subdirs(&root.join(&pod)) {
            out.insert((pod.clone(), container));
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

fn load_state(dir: &Path) -> StreamState {
    std::fs::read(dir.join("state.json"))
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap_or_default()
}

/// Write JSON via a temporary file and rename, so a crash never leaves a
/// half-written state or index behind.
fn save_json<T: Serialize>(path: &Path, value: &T) -> Result<(), String> {
    let tmp = path.with_extension("json.tmp");
    let bytes = serde_json::to_vec(value).map_err(|e| format!("serializing failed: {e}"))?;
    std::fs::write(&tmp, bytes).map_err(|e| format!("writing {} failed: {e}", path.display()))?;
    std::fs::rename(&tmp, path).map_err(|e| format!("writing {} failed: {e}", path.display()))
}

/// Directory identity for Pod-incarnation detection; 0 where the
/// platform does not expose one (the absent/regression checks still
/// apply there).
fn dir_identity(path: &Path) -> u64 {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        std::fs::metadata(path).map(|m| m.ino()).unwrap_or(0)
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleetr_agent::{Caps, SegmentWriter};

    fn tmp(name: &str) -> PathBuf {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let d = std::env::temp_dir().join(format!(
            "fleetr-log-store-{}-{name}-{n}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    const SOURCE_CAPS: Caps = Caps {
        segment_bytes: 1 << 20,
        total_bytes: 10 << 20,
    };

    /// Append one source record, as the agent pump would.
    fn emit(root: &Path, pod: &str, container: &str, payload: &[u8]) {
        let dir = root.join(pod).join(container);
        let mut writer = SegmentWriter::open(&dir, SOURCE_CAPS).unwrap();
        writer.append(payload).unwrap();
    }

    /// Append one source record with a capture time and stream tag.
    fn emit_at(
        root: &Path,
        pod: &str,
        container: &str,
        payload: &[u8],
        captured_ms: u64,
        stream: fleetr_agent::logseg::Stream,
    ) {
        let dir = root.join(pod).join(container);
        let mut writer = SegmentWriter::open(&dir, SOURCE_CAPS).unwrap();
        writer.append_at(payload, captured_ms, stream).unwrap();
    }

    fn labels(pairs: &[(&str, &str)]) -> BTreeMap<String, BTreeMap<String, String>> {
        BTreeMap::from([(
            "web-0".to_string(),
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        )])
    }

    fn payloads(records: Vec<Record>) -> Vec<Vec<u8>> {
        records.into_iter().map(|r| r.payload).collect()
    }

    #[test]
    fn shipped_logs_stay_queryable_after_pod_deletion() {
        let root = tmp("delete");
        emit(&root, "web-0", "main", b"hello\n");
        emit(&root, "web-0", "main", b"world\n");
        let store = LogStore::new(&root);
        let report = store.ship(&labels(&[("app", "web")]), 1_000);
        assert!(report.errors.is_empty(), "{:?}", report.errors);
        assert_eq!(report.shipped_records, 2);
        // The Pod is deleted and its source segments reclaimed; a further
        // ship pass (which marks the stream absent) must not lose them.
        std::fs::remove_dir_all(root.join("web-0")).unwrap();
        let report = store.ship(&BTreeMap::new(), 2_000);
        assert!(report.errors.is_empty(), "{:?}", report.errors);
        assert_eq!(
            store.read_pod("web-0").unwrap().as_deref(),
            Some("hello\nworld\n")
        );
        let by_label = store
            .query(&Query {
                labels: BTreeMap::from([("app".to_string(), "web".to_string())]),
                ..Query::default()
            })
            .unwrap();
        assert_eq!(
            payloads(by_label),
            vec![b"hello\n".to_vec(), b"world\n".to_vec()]
        );
        // Time window filters exactly, not just by segment.
        let later = store
            .query(&Query {
                pod: Some("web-0".into()),
                from_ms: 1_001,
                ..Query::default()
            })
            .unwrap();
        assert!(later.is_empty());
        assert_eq!(store.read_pod("gone-0").unwrap(), None);
    }

    #[test]
    fn stored_stream_maps_each_tag() {
        use fleetr_agent::logseg::Stream as SourceStream;
        assert_eq!(stored_stream(Some(SourceStream::Stdout)), Stream::Stdout);
        assert_eq!(stored_stream(Some(SourceStream::Stderr)), Stream::Stderr);
        assert_eq!(stored_stream(Some(SourceStream::Merged)), Stream::Merged);
        // Untagged legacy/v1: stream genuinely unknown, stored as stdout.
        assert_eq!(stored_stream(None), Stream::Stdout);
    }

    #[test]
    fn shipped_records_keep_capture_time_and_stream() {
        use fleetr_agent::logseg::Stream as SourceStream;
        let root = tmp("capture-time");
        // Captured long before the ship pass at 10_000.
        emit_at(&root, "web-0", "main", b"err\n", 100, SourceStream::Stderr);
        emit_at(&root, "web-0", "main", b"out\n", 200, SourceStream::Stdout);
        emit_at(
            &root,
            "web-0",
            "main",
            b"merged\n",
            300,
            SourceStream::Merged,
        );
        // Untimed record via the plain append path: no capture time,
        // tagged Merged (the writer cannot tell the streams apart).
        emit(&root, "web-0", "main", b"legacy\n");
        let store = LogStore::new(&root);
        let report = store.ship(&BTreeMap::new(), 10_000);
        assert!(report.errors.is_empty(), "{:?}", report.errors);
        let records = store
            .query(&Query {
                pod: Some("web-0".into()),
                ..Query::default()
            })
            .unwrap();
        let got: Vec<(&[u8], u64, Stream)> = records
            .iter()
            .map(|r| (r.payload.as_slice(), r.ts_ms, r.stream))
            .collect();
        assert_eq!(
            got,
            vec![
                // Capture time, not ship time; stderr stays stderr.
                (b"err\n".as_slice(), 100, Stream::Stderr),
                (b"out\n".as_slice(), 200, Stream::Stdout),
                // Merged reads back as merged, not stdout.
                (b"merged\n".as_slice(), 300, Stream::Merged),
                // Untimed falls back to ship time; its Merged tag is
                // stored as merged, not stdout.
                (b"legacy\n".as_slice(), 10_000, Stream::Merged),
            ]
        );
        // A past window around one capture time returns only it, even
        // though everything shipped at 10_000.
        let window = store
            .query(&Query {
                pod: Some("web-0".into()),
                from_ms: 150,
                to_ms: 250,
                ..Query::default()
            })
            .unwrap();
        assert_eq!(payloads(window), vec![b"out\n".to_vec()]);
    }

    #[test]
    fn restart_resumes_without_duplicates() {
        let root = tmp("restart");
        emit(&root, "web-0", "main", b"one\n");
        LogStore::new(&root).ship(&BTreeMap::new(), 1_000);
        // Agent restart: a fresh store over the same directory ships
        // nothing again, then picks up only the new record.
        let store = LogStore::new(&root);
        let report = store.ship(&BTreeMap::new(), 2_000);
        assert_eq!(report.shipped_records, 0);
        emit(&root, "web-0", "main", b"two\n");
        let report = store.ship(&BTreeMap::new(), 3_000);
        assert_eq!(report.shipped_records, 1);
        assert_eq!(
            store.read_pod("web-0").unwrap().as_deref(),
            Some("one\ntwo\n")
        );
    }

    #[test]
    fn recreated_pod_same_name_ships_as_new_generation() {
        let root = tmp("recreate");
        emit(&root, "web-0", "main", b"old incarnation\n");
        let store = LogStore::new(&root);
        store.ship(&BTreeMap::new(), 1_000);
        std::fs::remove_dir_all(root.join("web-0")).unwrap();
        store.ship(&BTreeMap::new(), 2_000);
        // Recreated under the same name: source offsets restart at 0 and
        // must not be deduplicated against the old incarnation.
        emit(&root, "web-0", "main", b"new incarnation\n");
        let report = store.ship(&BTreeMap::new(), 3_000);
        assert_eq!(report.shipped_records, 1);
        assert_eq!(
            store.read_pod("web-0").unwrap().as_deref(),
            Some("old incarnation\nnew incarnation\n")
        );
    }

    #[test]
    fn backlog_is_bounded_per_tick_and_reported() {
        let root = tmp("backlog");
        for i in 0..5 {
            emit(&root, "web-0", "main", format!("line {i}\n").as_bytes());
        }
        let store = LogStore::with_caps(
            &root,
            StoreCaps {
                ship_bytes_per_tick: 12,
                ..STORE_CAPS
            },
        );
        let report = store.ship(&BTreeMap::new(), 1_000);
        assert!(report.backlog_pods.contains("web-0"), "backlog reported");
        assert!(report.shipped_records < 5);
        // Repeated ticks drain it; nothing is lost or duplicated.
        for t in 0..10 {
            let report = store.ship(&BTreeMap::new(), 2_000 + t);
            if report.backlog_pods.is_empty() {
                break;
            }
        }
        assert_eq!(
            store.read_pod("web-0").unwrap().as_deref(),
            Some("line 0\nline 1\nline 2\nline 3\nline 4\n")
        );
    }

    #[test]
    fn retention_drops_oldest_segments_and_expires_absent_streams() {
        let root = tmp("retention");
        let caps = StoreCaps {
            segment_bytes: 128,
            total_bytes: 256,
            max_age_ms: 10_000,
            ..STORE_CAPS
        };
        let store = LogStore::with_caps(&root, caps);
        for i in 0..20 {
            emit(&root, "web-0", "main", format!("line {i:02}\n").as_bytes());
            store.ship(&BTreeMap::new(), 1_000 + i);
        }
        let records = store
            .query(&Query {
                pod: Some("web-0".into()),
                ..Query::default()
            })
            .unwrap();
        assert!(!records.is_empty());
        assert!(
            records.first().unwrap().seq > 0,
            "oldest records dropped by size retention"
        );
        assert_eq!(records.last().unwrap().payload, b"line 19\n");
        let seqs: Vec<u64> = records.iter().map(|r| r.seq).collect();
        assert!(
            seqs.windows(2).all(|w| w[1] == w[0] + 1),
            "retained range is contiguous: {seqs:?}"
        );
        // Pod gone and newest record older than the age cap: the whole
        // stream expires instead of pinning its last segment.
        std::fs::remove_dir_all(root.join("web-0")).unwrap();
        store.ship(&BTreeMap::new(), 12_000);
        assert_eq!(store.read_pod("web-0").unwrap(), None);
    }

    #[test]
    fn torn_segment_tail_is_truncated_and_shipping_continues() {
        let root = tmp("torn");
        emit(&root, "web-0", "main", b"kept\n");
        let store = LogStore::new(&root);
        store.ship(&BTreeMap::new(), 1_000);
        // Crash mid-append: partial frame bytes after the last record,
        // index not updated.
        let seg = segment_files(&store.stream_dir("web-0", "main"))
            .into_iter()
            .next()
            .unwrap()
            .1;
        let mut file = std::fs::OpenOptions::new().append(true).open(&seg).unwrap();
        file.write_all(&[9, 0, 0]).unwrap();
        drop(file);
        emit(&root, "web-0", "main", b"after crash\n");
        let report = store.ship(&BTreeMap::new(), 2_000);
        assert!(report.errors.is_empty(), "{:?}", report.errors);
        assert_eq!(
            store.read_pod("web-0").unwrap().as_deref(),
            Some("kept\nafter crash\n")
        );
    }

    #[test]
    fn label_snapshot_is_per_segment() {
        let root = tmp("labels");
        let caps = StoreCaps {
            segment_bytes: 128,
            ..STORE_CAPS
        };
        let store = LogStore::with_caps(&root, caps);
        emit(
            &root,
            "web-0",
            "main",
            b"before relabel, padding padding padding\n",
        );
        store.ship(&labels(&[("app", "web")]), 1_000);
        emit(
            &root,
            "web-0",
            "main",
            b"after relabel, padding padding padding\n",
        );
        emit(
            &root,
            "web-0",
            "main",
            b"more after relabel, padding padding\n",
        );
        store.ship(&labels(&[("app", "renamed")]), 2_000);
        let old = store
            .query(&Query {
                labels: BTreeMap::from([("app".to_string(), "web".to_string())]),
                ..Query::default()
            })
            .unwrap();
        assert!(
            payloads(old).iter().all(|p| !p.starts_with(b"more")),
            "old label answers only for segments sealed under it"
        );
        let new = store
            .query(&Query {
                labels: BTreeMap::from([("app".to_string(), "renamed".to_string())]),
                ..Query::default()
            })
            .unwrap();
        assert!(
            payloads(new).iter().any(|p| p.starts_with(b"more")),
            "new label answers for segments created after the relabel"
        );
    }
}
