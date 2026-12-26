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

Not yet: the store is node-local and in-memory. Pushing to the
server, persistence, and the query surface (`ctl top`, fleetr#147)
are follow-ups; series die with the agent process until then.
