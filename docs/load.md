# Load harness

A repeatable load harness (fleetr#152): API read operations and Pod
create/delete churn at stated rates, with latency and error reporting
and a recorded baseline. It exists so a performance change can be
compared against numbers instead of impressions.

## What it runs

`tests/load.rs` starts three in-process servers (real Raft, real mTLS
API over loopback sockets) and one agent with the fake runtime, then:

1. **API phase** — `api_ops` reads (list Pods, get the Node, health,
   round-robin) spread over `workers` tasks, each paced at its share of
   `api_rate` ops/s, spread across all three servers.
2. **Pod churn phase** — `churn_cycles` cycles over `churn_workers`
   tasks; each cycle creates a Pod, waits until it is Running and
   ready, then deletes it. Create, create-to-ready, and delete
   latencies are reported separately.

The fake runtime means churn measures the API write path, scheduling,
and the agent reconcile loop — not OCI container start. Multi-Node
load is out of scope (it needs the multi-Node networking E2E,
fleetr#134).

## Running it

```bash
bash scripts/load.sh
```

That runs the `#[ignore]`d harness test (so `scripts/check.sh` stays
fast; the reporting math is unit-tested there instead) and writes the
report to `load-report.md` (override with `FLEETR_LOAD_REPORT`).

In CI, dispatch the **Load** workflow
(`.github/workflows/load.yml`, `workflow_dispatch` only, free
`ubuntu-latest`); the same parameters are workflow inputs and the
report lands in the run summary.

| Parameter | Env var | Default |
|---|---|---:|
| API read operations | `FLEETR_LOAD_API_OPS` | 300 |
| Target API rate (ops/s, 0 = unpaced) | `FLEETR_LOAD_API_RATE` | 100 |
| API worker tasks | `FLEETR_LOAD_WORKERS` | 8 |
| Pod churn cycles | `FLEETR_LOAD_CHURN_CYCLES` | 30 |
| Pod churn worker tasks | `FLEETR_LOAD_CHURN_WORKERS` | 4 |
| Error-rate gate (0..1) | `FLEETR_LOAD_MAX_ERROR_RATE` | 0.01 |

## The gate

The harness fails when it does not complete every requested operation,
when a phase's error rate exceeds the gate (default 1%), or when a
churn Pod is left behind. Absolute latencies are **reported, never
gated**: CI machine variance makes a fixed latency bound meaningless,
so compare runs on the same machine class instead. Errors count as
attempted operations but contribute no latency sample, so a fast
failure cannot flatter the percentiles. Percentiles are nearest-rank.

## Baseline

Recorded 2026-12-27 on the development VM at `ba99edf` (main before
this harness landed), default parameters, debug build (the harness
runs as a test binary):

- Machine: Linux 7.0.0-58-generic x86_64, 4 vCPU visible
  (Intel Xeon Platinum 8321HC @ 1.40 GHz), 8 GiB RAM, shared with other
  work (load average 2.07 at start) — treat the numbers as a floor for
  comparison on this VM, not as fleetr's ceiling.
- Toolchain: rustc 1.100.1.

| phase | ops | errors | error rate | ops/s | mean ms | p50 ms | p95 ms | p99 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| api-read | 300 | 0 | 0.00% | 99.0 | 52.5 | 50.8 | 63.3 | 89.1 |
| pod-create | 30 | 0 | 0.00% | 2.3 | 52.5 | 48.2 | 91.7 | 99.1 |
| pod-create-to-ready | 30 | 0 | 0.00% | 2.3 | 1555.6 | 1560.2 | 2023.5 | 2052.4 |
| pod-delete | 30 | 0 | 0.00% | 2.3 | 49.9 | 48.5 | 53.4 | 82.6 |

Reading the baseline: the API phase held its stated 100 ops/s with no
errors. The ~50 ms read/write latency floor and the ~1.6 s
create-to-ready time are dominated by tick intervals in this setup
(server tick 20 ms in the harness, agent tick 100 ms, controller and
lease cadences), not by raw request cost — hypothesis: raising the
rate until errors appear, or profiling a single request, would show
where the real ceiling is; that is performance work, out of scope for
the harness itself. Re-record this table (with machine spec and
commit) when a change is expected to move these numbers.
