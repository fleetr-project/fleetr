#!/usr/bin/env bash
# Load harness (fleetr#152): API reads + Pod create/delete churn against
# three in-process servers and one fake-runtime agent. See docs/load.md.
# Gate: the harness completes and its error rate stays under
# FLEETR_LOAD_MAX_ERROR_RATE (default 1%); absolute latencies are
# reported, never gated (CI variance).
set -euo pipefail
cd "$(dirname "$0")/.."
export FLEETR_LOAD_REPORT="${FLEETR_LOAD_REPORT:-$PWD/load-report.md}"
cargo test --test load load_harness -- --ignored --exact --nocapture
echo "--- load report: $FLEETR_LOAD_REPORT ---"
cat "$FLEETR_LOAD_REPORT"
