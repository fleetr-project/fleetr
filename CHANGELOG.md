# Changelog

All notable changes to the `fleetr` binary are recorded here. Versions
follow [Semantic Versioning](https://semver.org/): the crate version in
`Cargo.toml` is the release version, `fleetr --version` reports it, and a
release is published by pushing the matching `vX.Y.Z` tag (see
`.github/workflows/release.yml`). The section for a version becomes its
GitHub Release notes, so write it for operators, not for the commit log.

## [Unreleased]

- NAT egress wiring (fleetr#157): the agent syncs the runtime NAT
  table (fleetr-runtime#39) every tick once its Pod slice is ensured
  and its lease is fresh, so Pods can reach LAN/internet addresses
  through masquerade on their Node. `fleetr agent --no-nat-egress`
  disables masquerade; the table is still synced, scoped to
  Pod-to-Pod with other forwarded Pod traffic dropped. A sync
  failure is logged every tick and does not flap Node readiness.
  Privileged Pod-to-external verification remains fleetr#134.

- Backup/restore and upgrade runbook (fleetr#153): `fleetr backup
  --data-dir <dir> --out <dir>` copies a stopped server's `raft.wal` +
  `audit.log` into a new directory with a `manifest.json` (format
  version, writing `fleetr` version, per-file size and SHA-256) after
  validating the copies the way server startup would open them;
  `fleetr restore --backup <dir> --data-dir <dir>` verifies the
  manifest and restores into a non-existent or empty data directory,
  never overwriting existing state. docs/upgrade-backup.md is the
  runbook: per-node backups, when not to restore (quorum intact),
  whole-cluster and single-surviving-backup restore, rolling upgrade
  order (servers one at a time, then agents, then `ctl`), version-skew
  limits, and downgrade via the pre-upgrade backup. A test backs up one
  node, wipes every data directory, restores, and checks state, audit
  history and new writes.

- Load harness (fleetr#152): `scripts/load.sh` runs API reads and Pod
  create-to-ready-to-delete churn against three in-process servers and
  a fake-runtime agent at stated rates, reporting latency percentiles
  and error rate; the gate is completion plus error rate, never
  absolute latency. Also runnable via the dispatch-only Load workflow.
  Baseline recorded in docs/load.md.

- Live migration E2E (fleetr#149): `tests/live_migration.rs` moves a
  stateful workload between two simulated Nodes using the real
  fleetr-migrate orchestration and CRIU checkpoint/restore, with
  state-continuity, no-duplicate-serving, endpoint-switch ordering,
  and downtime assertions; gated CI workflow
  `.github/workflows/live-migration-e2e.yml` (skip = failure). This
  verifies the components; operator-facing agent/ctl migration
  wiring does not exist yet (docs/live-migration.md).

- Metrics query: `fleetr ctl top [pods|nodes] [--window SECONDS]`
  shows current Pod/Node usage (CPU millicores over the window,
  instant and mean memory, restarts, capacity) served through the
  API's `GET /v1/metrics` route, which fans out to every Node's
  agent. Stale rows are marked `STALE` with their age, missing
  values are `-` (never 0), and unreachable Nodes are listed as
  unavailable. Access is Admin or a Role granting the new kindless
  `metrics` verb (docs/metrics.md, docs/rbac.md).

- Metrics: the agent now collects Pod CPU/memory/restart and Node
  capacity/usage series into a node-local `fleetr-metrics` store
  every 15 s (docs/metrics.md), with stated cardinality/retention
  bounds and missing data as gaps, not zeros. The store is
  in-memory and node-local for now; query/transport is fleetr#147.

- Log store: every agent tick ships Pod output into a node-local log
  store (`<log-dir>/.fleetr-store/`) of versioned segment records with a
  sparse time+label index, retained 64 MiB / 7 days per container, so a
  Pod's logs stay on its Node after the Pod is deleted and its source
  segments are reclaimed. Shipping is bounded per tick, resumes after an
  agent restart without re-shipping (a crash may duplicate at most one
  tick's batch), and never blocks container output.

- Ingress: an `Ingress` resource (`spec.rules`: host, path prefix,
  backend Service + port) routes external HTTP to Services. Every
  agent listens on `0.0.0.0:8080` (`fleetr agent --ingress-port`,
  default 8080, `0` disables; `fleetr dev --ingress-port` for the
  in-process agent) and routes by `Host` header and path prefix
  (exact host beats any-host, longest prefix wins, element-boundary
  matching) to the backend cluster IP through the local Service
  proxy, so the same-Node endpoint rule applies: an unmatched
  host/path answers `404`, a backend with no ready local endpoint
  `503`, a dead backend `502`, none of them a hang. Rule updates
  apply on the next request without restarting the listener. Plain
  HTTP only, no TLS termination yet (`examples/ingress.k`,
  docs/networking.md). `fleetr ctl get ing` lists Ingresses.

- Services: a `Service` resource (selector + TCP ports) gets a
  controller-allocated cluster IP from the new `fleetr server`/`fleetr
  dev --service-cidr` range (default `10.96.0.0/16`, must not overlap
  `--pod-cidr`), shown by `fleetr ctl get svc`; its status also lists
  the ready endpoint Pods. The agent now answers on the cluster IP: a
  userspace TCP proxy holds it as a `/32` on the Pod bridge and forwards
  each Service port round-robin to the ready endpoints on the same Node
  (no cross-Node routing yet; a Service with no ready local endpoint
  refuses connections promptly instead of hanging). Service names
  resolve inside Pods: the agent serves cluster DNS on the bridge
  gateway and each non-`hostNetwork` container's `/etc/resolv.conf` is
  injected at start pointing at it (`<name>` and
  `<name>.svc.cluster.local` answer the cluster IP, TTL 5s, unknown
  names NXDOMAIN, no upstream forwarding yet; docs/networking.md).

- Pod networking: Pods run in their own network namespace with an IP
  from their Node's slice of the cluster Pod CIDR instead of sharing
  the host network (`hostNetwork: true` in the Pod spec opts back into
  host networking). New flags: `fleetr server`/`fleetr dev`
  `--pod-cidr` (default `10.244.0.0/16`) and `--node-cidr-mask`
  (default 24), `fleetr agent --pod-mtu` (default 1500). A Node
  reports Ready only after its slice is assigned and ensured, probes
  dial the Pod IP, and the Pod IP is reported in Pod status. Pod IPs
  are reachable on the same Node only; there is no NAT egress yet
  (docs/networking.md).

- Release tarballs now cover Linux x86_64, aarch64 and riscv64
  only: x86_64/aarch64 glibc (2.17 floor) plus static musl builds
  for x86_64, aarch64 and riscv64gc, all cross-compiled on
  `ubuntu-latest`. powerpc64le and s390x tarballs are dropped; no
  macOS, Windows, or 32-bit (armv7/i686) binaries.

- Container image: `ghcr.io/fleetr-project/fleetr` for linux/amd64
  and linux/arm64, built `FROM scratch` around one static binary and
  published on release tags (`:X.Y.Z` and `:latest`) alongside the
  tarballs. Runs as a non-root UID by default; the OCI runtime agent
  needs `--user 0`.

## [0.1.0]

First public release.

- One binary with `server` / `agent` / `ctl` / `dev` / `pki`
  subcommands: Raft-replicated control plane with MVCC history
  (`ctl get --at-rev`), audit (`ctl audit`), mutual TLS, `dependsOn`,
  and `apply --dry-run`.
- `fleetr dev` runs a three-server cluster with an optional
  fake-runtime agent in one process for local development.
- Real containers run through the built-in OCI runtime
  (`fleetr agent --runtime oci`, Linux only, needs root); the fake
  runtime is bookkeeping only and runs nothing.
- Release tarballs for Linux (x86_64) with
  a `SHA256SUMS` checksums file; no crates.io or package-manager
  publishing.
