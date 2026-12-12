#!/usr/bin/env bash
# Phase 1 acceptance test (GOAL.md): 3 servers + 1 agent, Deployment replicas=2, then
#   1. kill -9 the leader -> a new leader within seconds and writes succeed;
#   2. Pods are maintained (a deleted Pod is replaced);
#   3. the stopped node restarts and catches up;
#   4. scripts/check.sh (fmt, clippy -D warnings, tests) passes.
# Environment limits are recorded in docs/e2e-notes.md. Set E2E_SKIP_CHECK=1 to skip step 4.
set -euo pipefail
cd "$(dirname "$0")/.."
ROOT=$PWD

WORK=$(mktemp -d "${TMPDIR:-/tmp}/fleetr-e2e.XXXXXX")
PIDS=()
cleanup() {
  for p in "${PIDS[@]:-}"; do [ -n "$p" ] && kill -9 "$p" 2>/dev/null || true; done
  wait 2>/dev/null || true
  if [ "${E2E_KEEP:-0}" = 1 ]; then echo "kept $WORK"; else rm -rf "$WORK"; fi
}
trap cleanup EXIT
fail() {
  echo "E2E FAIL: $*" >&2
  for k in node deployment pod; do echo "--- get $k" >&2; ctl get "$k" >&2 || true; done
  for f in "$WORK"/*.log; do echo "--- $f" >&2; tail -n 15 "$f" >&2; done
  exit 1
}
step() { echo "== $*"; }

# poll CMD... until it succeeds, for at most $TIMEOUT seconds
TIMEOUT=30
until_ok() {
  local end=$((SECONDS + TIMEOUT))
  while ! "$@" >/dev/null 2>&1; do
    [ $SECONDS -lt $end ] || return 1
    sleep 0.2
  done
}

step "build"
cargo build -q
BIN=$ROOT/target/debug/fleetr

# The static test workload from fleetr-runtime, built into a rootfs directory.
WORKLOAD_SRC=${WORKLOAD_SRC:-$(cargo metadata --format-version 1 \
  | jq -r '.packages[] | select(.name=="fleetr-runtime") | .manifest_path' \
  | sed 's|Cargo.toml$|testdata/workload.rs|')}
[ -f "$WORKLOAD_SRC" ] || fail "workload source not found: $WORKLOAD_SRC"
mkdir -p "$WORK/image"
rustc -O -C target-feature=+crt-static -o "$WORK/image/w" "$WORKLOAD_SRC"

# Container runtime: real namespaces need root; otherwise the fake runtime (docs/e2e-notes.md).
RUNTIME=${E2E_RUNTIME:-}
if [ -z "$RUNTIME" ]; then
  if [ "$(id -u)" = 0 ] && unshare --pid --mount --fork true 2>/dev/null; then RUNTIME=oci; else RUNTIME=fake; fi
fi
echo "container runtime: $RUNTIME"

step "credentials"
CREDS=$WORK/creds
"$BIN" pki init --dir "$CREDS" --identity node-1 --identity node-2 --identity node-3 \
  --identity agent-a --identity admin --validity-days 1

BASE=$((20000 + RANDOM % 20000))
api() { echo "127.0.0.1:$((BASE + $1))"; }
peer() { echo "127.0.0.1:$((BASE + 10 + $1))"; }
PEER_ARGS=(); for i in 1 2 3; do PEER_ARGS+=(--peer "$i=$(peer "$i")"); done

start_server() {
  local i=$1
  "$BIN" server --id "$i" --data-dir "$WORK/n$i" --creds "$CREDS" \
    --api-addr "$(api "$i")" --peer-addr "$(peer "$i")" "${PEER_ARGS[@]}" \
    >>"$WORK/server-$i.log" 2>&1 &
  SERVER_PID[$i]=$!
  PIDS+=("$!")
}
declare -A SERVER_PID

# ctl against the given server ids (default: all three, in order).
ctl() {
  local ids=(1 2 3) args=()
  if [ "${CTL_SERVERS:-}" ]; then read -ra ids <<<"$CTL_SERVERS"; fi
  for i in "${ids[@]}"; do args+=(--server "$(api "$i")=node-$i"); done
  "$BIN" ctl --creds "$CREDS" --as e2e "${args[@]}" "$@"
}

# The node whose log says it leads now: the last of its became-leader / lost-leadership lines.
leader() {
  local i last
  for i in 1 2 3; do
    last=$(grep -E 'became leader|lost leadership' "$WORK/server-$i.log" 2>/dev/null | tail -n 1 || true)
    if [[ $last == *"became leader" ]] && kill -0 "${SERVER_PID[$i]}" 2>/dev/null; then echo "$i"; return 0; fi
  done
  return 1
}

# Apply Deployment web with $1 replicas. The manifest is JSON on stdin: a KCL file that exists
# on disk currently evaluates to no objects (fleetr-project/fleetr-ctl, see docs/e2e-notes.md).
apply_web() {
  jq -n --argjson replicas "$1" --arg image "rootfs:$WORK/image" '{
    kind: "Deployment", metadata: {name: "web"},
    spec: {replicas: $replicas, selector: {app: "web"}, template: {labels: {app: "web"},
      spec: {containers: [{name: "w", image: $image, command: ["/w", "0"]}]}}}}' \
    | ctl apply -f - --reason "$2"
}

ready_pods() { ctl -o json get pod | jq '[.[] | select(.status.ready == true)] | length'; }
want_ready() { [ "$(ready_pods)" = "$1" ]; }

step "start 3 servers and 1 agent"
for i in 1 2 3; do start_server "$i"; done
until_ok leader || fail "no leader elected"
echo "leader: node-$(leader)"

AGENT_ARGS=(--node agent-a --creds "$CREDS" --runtime "$RUNTIME" --state-dir "$WORK/containers")
for i in 1 2 3; do AGENT_ARGS+=(--server "$(api "$i")=node-$i"); done
"$BIN" agent "${AGENT_ARGS[@]}" >"$WORK/agent.log" 2>&1 &
PIDS+=("$!")

step "apply Deployment web (replicas=2)"
until_ok apply_web 2 "e2e apply" || fail "apply"
TIMEOUT=60 until_ok want_ready 2 || fail "2 Pods did not become ready ($(ctl get pod 2>&1 | tr '\n' ' '))"
echo "2 Pods ready"

step "1. kill -9 the leader"
OLD=$(leader)
kill -9 "${SERVER_PID[$OLD]}"
T0=$SECONDS
new_leader() { local l; l=$(leader) && [ "$l" != "$OLD" ]; }
TIMEOUT=15 until_ok new_leader || fail "no new leader after killing node-$OLD"
echo "new leader node-$(leader) after $((SECONDS - T0)) s"
CTL_SERVERS=$(printf '%s ' $(for i in 1 2 3; do [ "$i" != "$OLD" ] && echo "$i"; done))
export CTL_SERVERS
TIMEOUT=15 until_ok apply_web 3 "e2e write after leader kill" \
  || fail "write after leader kill"
echo "write succeeded with node-$OLD down (replicas=3)"

step "2. Pods are maintained"
TIMEOUT=60 until_ok want_ready 3 || fail "3 Pods did not become ready after the scale-up"
VICTIM=$(ctl -o json get pod | jq -r '.[0].metadata.name')
VICTIM_RV=$(ctl -o json get pod "$VICTIM" | jq .metadata.resourceVersion)
ctl delete pod "$VICTIM" --reason "e2e delete a Pod"
# The Deployment names Pods by index, so the replacement may reuse the name; it is a new
# object (a newer resourceVersion), not the one we deleted.
replaced() {
  local rv
  rv=$(ctl -o json get pod "$VICTIM" 2>/dev/null | jq .metadata.resourceVersion) && [ "$rv" -gt "$VICTIM_RV" ]
}
TIMEOUT=60 until_ok replaced || fail "Deployment did not replace deleted Pod $VICTIM"
TIMEOUT=60 until_ok want_ready 3 || fail "3 Pods not ready after replacing $VICTIM"
echo "Pod $VICTIM replaced, 3 Pods ready"

step "3. restart node-$OLD and check it catches up"
# One more write while node-$OLD is still down, so it has something to catch up on.
TIMEOUT=15 until_ok apply_web 2 "e2e write while a node is down" || fail "write while node-$OLD is down"
start_server "$OLD"
unset CTL_SERVERS
caught_up() {
  local want got
  want=$(CTL_SERVERS="$(printf '%s ' $(for i in 1 2 3; do [ "$i" != "$OLD" ] && echo "$i"; done))" ctl -o json get deployment web | jq .metadata.resourceVersion)
  got=$(CTL_SERVERS=$OLD ctl -o json get deployment web | jq .metadata.resourceVersion)
  [ -n "$want" ] && [ "$want" = "$got" ]
}
TIMEOUT=30 until_ok caught_up || fail "node-$OLD did not catch up"
echo "node-$OLD serves the latest Deployment revision"
TIMEOUT=60 until_ok want_ready 2 || fail "Pods not back to 2 ready"
ctl audit | grep -q "e2e write while a node is down" || fail "audit lost the write reason"

step "4. scripts/check.sh"
if [ "${E2E_SKIP_CHECK:-0}" = 1 ]; then echo "skipped (E2E_SKIP_CHECK=1)"; else bash scripts/check.sh >"$WORK/check.log" 2>&1 || { tail -n 30 "$WORK/check.log" >&2; fail "scripts/check.sh"; }; fi
echo "E2E PASS (runtime: $RUNTIME)"
