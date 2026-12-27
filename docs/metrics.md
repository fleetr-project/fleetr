# Metrics collection

Agent-side collection into the node-local `fleetr-metrics` TSDB
(fleetr#146). Every 15 s the agent tick samples each running
container's cgroup usage (`cpu.stat`/`memory.current` on cgroup v2,
`cpuacct.usage`/`memory.usage_in_bytes` on v1, via
`fleetr-runtime`'s `Layout::stats`) and ingests:

| series | kind | labels |
|---|---|---|
| `pod_cpu_seconds_total` | counter | pod, container, node, deployment (from the Pod's `app` label, when present) |
| `pod_memory_bytes` | gauge | pod, container, node, deployment? |
| `pod_restarts_total` | counter | pod, container, node, deployment? |
| `node_capacity_cpu_millis` | gauge | node |
| `node_capacity_memory_bytes` | gauge | node |
| `node_memory_bytes` | gauge | node |
| `node_pods_running` | gauge | node |

Rules:

- Missing data is a gap, never a zero: an unavailable cgroup file
  ingests nothing for that series, and `node_memory_bytes` (the sum
  over running containers) is published only when every running
  container reported memory.
- Bounds: at most 10,000 series and 8 labels per series; raw points
  6 h, downsampled to 5-minute buckets within 7 d retention
  (`fleetr-metrics` defaults). Compaction runs each collection, so
  churned Pods free cardinality budget. Ingest rejections are
  counted and logged by the agent, never silently dropped.
- CPU and restart counters reset on container/agent restart; rate
  queries correct resets (fleetr-metrics semantics).

## Query: `ctl top` (fleetr#147)

`fleetr ctl top [pods|nodes] [--window SECONDS]` (default pods,
60 s window, valid 1..=3600) reads `GET /v1/metrics?window_ms=N`
on the API. The server fans out to every Node's agent over the log
listener (same member-certificate rule as Pod logs, so authorization
has one door: Admin, or a Role granting the kindless `metrics`
verb), and each agent answers from its node-local store:

- Pod CPU is the `pod_cpu_seconds_total` rate over the window, in
  millicores; memory is the latest sample (instant) and the window
  mean (range); restarts is the latest counter. Values aggregate
  across the Pod's containers, all-or-none per field: a container
  without data makes the field a gap (`-` in ctl output), never a
  partial sum or a zero.
- A row whose newest sample is older than 30 s (two missed
  collections) is marked `STALE` with its age, never shown as
  current. Vanished containers stay in the report, stale, for 1 h.
- A Node with no registered address or an unreachable agent is
  listed as unavailable by name, never silently dropped or
  reported as zero usage.

Not yet: the store is node-local and in-memory; persistence is a
follow-up, so series die with the agent process and a restarted
agent reports gaps until it has collected for a window.
