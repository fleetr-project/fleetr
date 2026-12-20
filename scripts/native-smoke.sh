#!/usr/bin/env bash
# Native (non-Linux) smoke test for fleetr#87: proves `fleetr dev
# --with-agent` and `fleetr ctl` build-and-run natively on the host OS
# (macOS in CI), and that `fleetr agent --runtime oci` off Linux exits
# immediately with the Linux-only error instead of starting. On Linux the
# dev/ctl half still runs; the oci half is skipped because oci is
# supported there. Usage: bash scripts/native-smoke.sh [path-to-fleetr]
set -euo pipefail
cd "$(dirname "$0")/.."
BIN=${1:-target/debug/fleetr}
[ -x "$BIN" ] || { echo "native-smoke: no executable at $BIN (run cargo build first)" >&2; exit 1; }
BIN=$(cd "$(dirname "$BIN")" && pwd)/$(basename "$BIN")

WORK=$(mktemp -d "${TMPDIR:-/tmp}/fleetr-native-smoke.XXXXXX")
DEV_PID=""
cleanup() {
  [ -n "$DEV_PID" ] && kill "$DEV_PID" 2>/dev/null || true
  [ -n "$DEV_PID" ] && wait "$DEV_PID" 2>/dev/null || true
  rm -rf "$WORK"
}
trap cleanup EXIT
fail() {
  echo "native-smoke FAIL: $*" >&2
  [ -f "$WORK/dev.log" ] && tail -n 20 "$WORK/dev.log" >&2
  exit 1
}

# Three consecutive API ports; derive the base from the PID to avoid
# colliding with a developer's own dev cluster on the default 7001.
PORT=$((20000 + $$ % 20000))
echo "== fleetr dev --with-agent (port $PORT)"
"$BIN" dev --with-agent --dir "$WORK/dev" --port "$PORT" >"$WORK/dev.log" 2>&1 &
DEV_PID=$!

ctl() {
  "$BIN" ctl --creds "$WORK/dev" \
    --server "127.0.0.1:$PORT=node-1" \
    --server "127.0.0.1:$((PORT + 1))=node-2" \
    --server "127.0.0.1:$((PORT + 2))=node-3" "$@"
}

echo "== fleetr ctl get node (poll until the agent registers)"
deadline=$((SECONDS + 60))
out=""
while :; do
  kill -0 "$DEV_PID" 2>/dev/null || fail "fleetr dev exited early"
  if out=$(ctl get node 2>&1) && printf '%s\n' "$out" | grep -q "agent-a"; then
    break
  fi
  [ "$SECONDS" -lt "$deadline" ] || fail "ctl get node never showed agent-a; last output: $out"
  sleep 0.5
done
printf '%s\n' "$out"

if [ "$(uname -s)" != "Linux" ]; then
  echo "== fleetr agent --runtime oci must refuse off Linux"
  if out=$("$BIN" agent --runtime oci --node agent-a --creds "$WORK/dev" \
      --server "127.0.0.1:$PORT=node-1" 2>&1); then
    fail "agent --runtime oci exited 0 off Linux: $out"
  fi
  printf '%s\n' "$out"
  printf '%s\n' "$out" | grep -q "only supported on Linux" \
    || fail "agent --runtime oci error does not name the Linux-only limit: $out"
else
  echo "== skipping oci refusal check on Linux (oci is supported here)"
fi

echo "native-smoke OK on $(uname -s) $(uname -m)"
