# ROADMAP (traceability)

Every item in docs/PLAN.md maps to a repo and an Issue, or to a phase gate. Update this table when Issues are created or closed. `-` means not yet planned (the planner creates it when its phase opens).

Issue references: `r#n` = `fleetr-project/fleetr-raft#n`, etc. `f#n` = `fleetr-project/fleetr#n`.

## Phase 1
| Item | Repo | Issues |
|---|---|---|
| Workspace/binary skeleton, check script | fleetr | f#1 |
| KCL vs Nickel PoC | fleetr | f#3 |
| Runtime primitives PoC (ns, cgroup, overlay, veth) | fleetr-runtime | runtime#1 |
| Raft core, pre-vote, simulator, safety properties | fleetr-raft | raft#1 |
| Snapshots, ReadIndex, check-quorum, learner, single-server change | fleetr-raft | raft#2 |
| Simulation harness | fleetr-sim | sim#1 |
| Raft tests run on the harness | fleetr-raft | raft#3 |
| MVCC state machine, time travel by revision, compaction | fleetr-store | store#1 |
| Time travel by time, retention window | fleetr-store | store#3 |
| Audit records surviving compaction | fleetr-store | store#4 |
| Raft-backed replicated store, WAL, snapshot | fleetr-store | store#2 |
| Resource types, validation, dependsOn cycle check | fleetr-api | api#1 |
| CRUD, CAS, watch, audit metadata | fleetr-api | api#2 |
| HTTPS + mutual TLS | fleetr-api | api#3 |
| Leader forwarding, linearizable reads | fleetr-api | api#4 |
| KCL schema generation | fleetr-schema | schema#1 |
| Built-in CA, rotation | fleetr-pki | pki#1 |
| Deployment reconcile, lease expiry, dependsOn ordering | fleetr-ctrl | ctrl#1 |
| Dry-run diff | fleetr-ctrl | ctrl#2 |
| Scheduler filter/score/CAS bind | fleetr-sched | sched#1 |
| Pod sync planner, node lease | fleetr-agent | agent#1 |
| Container log capture (segment files) | fleetr-agent | agent#2 |
| Run a static binary isolated (ns, cgroup v1/v2, pivot_root, overlay) | fleetr-runtime | runtime#2 |
| OCI layout generator + static test workload | fleetr-runtime | runtime#3 |
| CLI apply/get/delete/logs/audit (JSON input) | fleetr-ctl | ctl#1 |
| KCL evaluation in apply, examples/shop.k evaluates (Pods actually starting: f#23) | fleetr-ctl | ctl#2 |
| server/agent wiring, peer transport, persistence | fleetr | f#7 |
| `fleetr dev` | fleetr | f#8 |
| End-to-end acceptance script | fleetr | f#5 |

Known gaps carried into Phase 2: examples/shop.k Pods actually starting (f#23). (`ctl logs -f` landed with f#99 as snapshot polling in fleetr-ctl; a true streaming route remains part of the fleetr-logs platform below.)

## Phase 2 (f#5 closed, phase open)
Repos `fleetr-volume`, `fleetr-logs`, `fleetr-migrate`, `fleetr-metrics` exist and have landed design plus first slices (sans-IO cores and planners); wiring them into the integration binary is tracked by the open `fleetr` Issues. Pod networking and the registry client are planned as epics in `fleetr-runtime` (runtime#14, runtime#15) for the planner to split.

| Item | Repo | Issues |
|---|---|---|
| CNI-like IPAM + bridge/veth (depends on runtime#1 result) | fleetr-runtime | runtime#14 |
| Service proxy, cluster DNS, Ingress | fleetr-runtime | runtime#14 |
| Metrics collection + TSDB | fleetr-metrics | metrics#1, metrics#3 |
| Volumes: extent store, chain replication | fleetr-volume | volume#1, volume#2 |
| Volumes: RWX share, locality score, Volume/VolumeClaim resources | fleetr-volume | volume#5, volume#12, api#36, f#41 |
| Logs: shipper, sparse time+label index, retention, `logs -f` | fleetr-logs | logs#1, f#27, f#36 |
| Live migration stages 1 and 2 | fleetr-migrate | migrate#1 |
| Raft self-healing | fleetr-raft | raft#24, f#195 |
| Automatic live evacuation | fleetr-ctrl | ctrl#35, api#98, agent#27, f#199 |
| Metrics-driven rollback | fleetr-ctrl | ctrl#36, ctrl#41, f#198 |
| Node auto-packing and sleep | fleetr-ctrl | ctrl#37 |
| Scale to zero | fleetr-ctrl | ctrl#15 |
| Joint consensus | fleetr-raft | raft#15 |
| RBAC | fleetr-api | api#44, api#48 |
| Registry client, OCI layout unpack | fleetr-runtime | runtime#15 |
| Packaging/templating, release distribution | fleetr | f#34 |
| Pod-to-Pod mTLS | fleetr-pki | pki#6, pki#7 |
| Shortcut follow-ups: Agent Pod-status scope, restart-budget reset, large-rollout planning, `ctl config` subcommands, per-image pull locks | fleetr-api/agent/ctrl/ctl/runtime | api#100, agent#31, ctrl#43, ctl#65, runtime#51 |
| Shortcut follow-ups: Ingress idle timeout, probes off the agent tick, streaming blob download | fleetr/agent/runtime | f#206, agent#33, runtime#53 |
| Shortcut follow-ups: poison log writer on failed truncate, percent-decoded Ingress path matching, accept-error backoff, linear log-overlap alignment, GNU.sparse 1.0 unpack | fleetr-agent/fleetr/fleetr-api/fleetr-ctl/fleetr-runtime | agent#35, f#210, api#102, ctl#67, runtime#55 |
| Shortcut follow-ups: token on chain Redirect, JSON-Pointer diff paths, log segment fsync per pump, typed client Timeout, snapshot resend suppression | fleetr-volume/fleetr-ctl/fleetr-agent/fleetr-api/fleetr-raft | volume#17, ctl#69, agent#37, api#104, raft#26 |
| Shortcut follow-ups: cache cap counts rootfs, pending-read expiry, statvfs disk sampling, oci-layout unpack cache | fleetr-runtime/fleetr-api/fleetr-agent/fleetr | runtime#57, api#106, agent#39, f#216 |
| Shortcut follow-ups: leaf hot-reload, snapshot image version, layer ownership/xattrs, log segment record magic, incremental membership refresh | fleetr/fleetr-store/fleetr-runtime/fleetr-agent/fleetr-raft | f#219, store#32, runtime#59, agent#41, raft#28 |
| Shortcut follow-ups (planner, queue empty) | fleetr, fleetr-api, fleetr-volume, fleetr-store, fleetr-pki | f#233, api#111, volume#21, store#34, pki#10 |
| Shortcut follow-ups (planner, queue empty) | fleetr-ctrl, fleetr-agent, fleetr-volume, fleetr-store, fleetr | ctrl#48, agent#45, volume#23, store#36, f#242 |
| Shortcut follow-ups (planner, queue empty) | fleetr-api, fleetr-volume, fleetr-metrics, fleetr, fleetr-ctl | api#115, volume#25, metrics#5, f#245, ctl#73 |
| Shortcut follow-ups (planner, queue empty) | fleetr, fleetr-runtime, fleetr-sim, fleetr-store, fleetr-api | f#248, runtime#61, sim#8, store#38, api#117 |
| Shortcut follow-ups (planner, queue empty) | fleetr-ctrl, fleetr-agent, fleetr-api, fleetr-volume, fleetr | ctrl#50, agent#47, api#120, volume#27, f#251 |
| Shortcut follow-ups (planner, queue empty) | fleetr, fleetr-api, fleetr-raft, fleetr-volume, fleetr-ctrl | f#256, api#125, raft#34, volume#31, ctrl#52 |
| Shortcut/sim follow-ups: per-probe timing in agent, accept-error observability, sched/ctrl sim chaos adapters, Stage1Config derivation | fleetr-agent, fleetr-api, fleetr-sched, fleetr-ctrl, fleetr-migrate | agent#51, api#127, sched#12, ctrl#54, migrate#5 |

## Phase 3 (needs human approval, see RUNNER.md)
| Item | Repo | Issues |
|---|---|---|
| seccomp generation (PoC: seccomp-notif vs ptrace) | fleetr-runtime | - |
| Process checkpoint/restore (PoC first; stages 1-2 are the fallback scope) | fleetr-migrate | - |
