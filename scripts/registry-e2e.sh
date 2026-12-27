#!/usr/bin/env bash
# Real-registry pull-and-run verification (fleetr#150): pull a named
# public image by digest from GHCR, run it as a Pod through the
# real OCI runtime, and assert an HTTP response through both the
# Service cluster IP and the Ingress listener.
#
# This is deliberately NOT part of the PR-gating CI job: it needs root,
# namespaces/bridge setup, and network access to a public registry, so
# registry or network flakiness must not make unrelated PRs red. It runs
# from .github/workflows/registry-e2e.yml on workflow_dispatch, on a
# weekly schedule, and on PRs that touch this script or that workflow.
#
# Usage (Linux, root): bash scripts/registry-e2e.sh
#   REGISTRY_E2E_IMAGE       image reference (default: nginx by digest)
#   REGISTRY_E2E_SKIP_BUILD  1 to reuse target/debug/fleetr as-is
#   REGISTRY_E2E_KEEP        1 to keep the temp work dir for debugging
set -euo pipefail
cd "$(dirname "$0")/.."
ROOT=$PWD

# nginx-unprivileged 1.27 from GHCR, pinned by its multi-arch index
# digest so the exact image bytes are verified on every run (tags can
# move). It serves the nginx welcome page on port 8080. To bump:
# resolve the new tag's Docker-Content-Digest from ghcr.io and update
# this line; the ci_config test checks the reference stays digest-pinned.
# GHCR, not Docker Hub: fleetr-runtime currently maps docker.io to
# https://docker.io, which redirects /v2/ to www.docker.com HTML
# instead of answering as a registry (the real API host is
# registry-1.docker.io) -- found by this script's first CI run,
# tracked in fleetr-runtime#49. Switch back to a docker.io reference
# once that is fixed and the lockfile bumped.
IMAGE=${REGISTRY_E2E_IMAGE:-ghcr.io/nginxinc/nginx-unprivileged@sha256:2ab8a5f2333e28ddb38819b0eb86fb71b959f5a481cec62cef574570f2d8c573}

[ "$(uname -s)" = Linux ] || { echo "registry-e2e: Linux only" >&2; exit 1; }
[ "$(id -u)" = 0 ] || { echo "registry-e2e: must run as root (real OCI runtime, bridge)" >&2; exit 1; }
command -v curl >/dev/null || { echo "registry-e2e: curl is required" >&2; exit 1; }
command -v jq >/dev/null || { echo "registry-e2e: jq is required" >&2; exit 1; }

WORK=$(mktemp -d "${TMPDIR:-/tmp}/fleetr-registry-e2e.XXXXXX")
PIDS=()
cleanup() {
  for p in "${PIDS[@]:-}"; do [ -n "$p" ] && kill -9 "$p" 2>/dev/null || true; done
  wait 2>/dev/null || true
  if [ "${REGISTRY_E2E_KEEP:-0}" = 1 ]; then echo "kept $WORK"; else rm -rf "$WORK"; fi
}
trap cleanup EXIT
step() { echo "== $*"; }
fail() {
  echo "registry-e2e FAIL: $*" >&2
  for k in node deployment pod svc ing; do echo "--- get $k" >&2; ctl get "$k" >&2 || true; done
  echo "--- logs web-0" >&2; ctl logs web-0 >&2 || true
  for f in "$WORK"/*.log; do echo "--- $f" >&2; tail -n 20 "$f" >&2; done
  exit 1
}
# poll CMD... until it succeeds, for at most $TIMEOUT seconds
TIMEOUT=60
until_ok() {
  local end=$((SECONDS + TIMEOUT))
  while ! "$@" >/dev/null 2>&1; do
    [ $SECONDS -lt $end ] || return 1
    sleep 0.5
  done
}

if [ "${REGISTRY_E2E_SKIP_BUILD:-0}" = 1 ]; then
  step "build skipped (REGISTRY_E2E_SKIP_BUILD=1)"
else
  step "build"
  cargo build -q
fi
BIN=$ROOT/target/debug/fleetr
[ -x "$BIN" ] || { echo "registry-e2e: no executable at $BIN" >&2; exit 1; }
echo "image: $IMAGE"

step "credentials"
CREDS=$WORK/creds
"$BIN" pki init --dir "$CREDS" --identity node-1 --identity node-2 --identity node-3 \
  --identity agent-a --identity admin --validity-days 1

BASE=$((20000 + RANDOM % 15000))
INGRESS_PORT=$((BASE + 100))
api() { echo "127.0.0.1:$((BASE + $1))"; }
peer() { echo "127.0.0.1:$((BASE + 10 + $1))"; }
PEER_ARGS=(); for i in 1 2 3; do PEER_ARGS+=(--peer "$i=$(peer "$i")"); done

ctl() {
  local args=()
  for i in 1 2 3; do args+=(--server "$(api "$i")=node-$i"); done
  "$BIN" ctl --creds "$CREDS" "${args[@]}" "$@"
}

step "start 3 servers and 1 agent (oci runtime, ingress port $INGRESS_PORT)"
for i in 1 2 3; do
  "$BIN" server --id "$i" --data-dir "$WORK/n$i" --creds "$CREDS" \
    --api-addr "$(api "$i")" --peer-addr "$(peer "$i")" "${PEER_ARGS[@]}" \
    >"$WORK/server-$i.log" 2>&1 &
  PIDS+=("$!")
done
AGENT_ARGS=(--node agent-a --creds "$CREDS" --runtime oci
  --state-dir "$WORK/containers" --ingress-port "$INGRESS_PORT")
for i in 1 2 3; do AGENT_ARGS+=(--server "$(api "$i")=node-$i"); done
# Fresh state dir, so the image cache starts empty: a Running Pod below
# proves a real pull happened in this run, not a cache hit.
FLEETR_IMAGE_PULL_POLICY=always "$BIN" agent "${AGENT_ARGS[@]}" >"$WORK/agent.log" 2>&1 &
PIDS+=("$!")

step "wait for the agent Node to become Ready (bridge ensured)"
node_ready() {
  [ "$(ctl -o json get node 2>/dev/null | jq '[.[] | select(.status.ready == true)] | length')" = 1 ]
}
# Fail fast here rather than in the 5-minute pull wait below: a Node
# that never becomes Ready means the bridge/namespaces are unavailable
# in this environment (e.g. no CAP_NET_ADMIN), not a registry problem.
TIMEOUT=90 until_ok node_ready || fail "agent Node never became Ready (bridge/namespaces unavailable?)"
ctl get node

cat >"$WORK/manifest.k" <<EOF
_labels = {app = "web"}

web = Deployment {
    metadata.name = "web"
    spec = {
        replicas = 1
        selector = _labels
        template = {
            labels = _labels
            spec.containers = [Container {
                name = "web"
                image = "$IMAGE"
                resources = {cpuMillis = 250, memoryBytes = 256 * 1024 * 1024}
                readiness = {tcp.port = 8080}
            }]
        }
    }
}

web_svc = Service {
    metadata.name = "web"
    spec = {
        selector = _labels
        ports = [{name = "http", port = 80, targetPort = 8080}]
    }
}

shop = Ingress {
    metadata.name = "shop"
    spec.rules = [
        {host = "shop.example.com", path = "/", backendService = "web", backendPort = 80},
    ]
}
EOF

step "apply Deployment + Service + Ingress"
apply_manifest() { ctl apply -f "$WORK/manifest.k" --reason "registry e2e (fleetr#150)"; }
TIMEOUT=60 until_ok apply_manifest || fail "apply never succeeded"
ctl get deployment; ctl get svc; ctl get ing

step "wait for the Pod to pull, run, and become Ready"
pod_ready() {
  [ "$(ctl -o json get pod 2>/dev/null | jq '[.[] | select(.status.ready == true)] | length')" = 1 ]
}
# Pulling a public image over the network is the slow step; allow 5 min.
TIMEOUT=300 until_ok pod_ready || fail "Pod did not become Ready (pull/run/probe)"
ctl get pod
ctl logs web-0 | head -n 20 || true
# The pull must have populated the agent's content-addressed cache.
[ -d "$WORK/containers/.image-cache" ] || fail "image cache missing: no pull happened?"
echo "image cache: $(du -sh "$WORK/containers/.image-cache" | cut -f1) under $WORK/containers/.image-cache"

step "assert HTTP through the Service cluster IP"
cluster_ip() { ctl -o json get svc web | jq -er '.status.clusterIp // empty'; }
TIMEOUT=60 until_ok cluster_ip || fail "Service never got a cluster IP"
CLUSTER_IP=$(cluster_ip)
echo "cluster IP: $CLUSTER_IP"
svc_http() { curl -fsS --max-time 5 "http://$CLUSTER_IP:80/" -o "$WORK/svc.html"; }
TIMEOUT=60 until_ok svc_http || fail "no HTTP response via Service cluster IP $CLUSTER_IP"
grep -q "Welcome to nginx" "$WORK/svc.html" \
  || fail "unexpected body via Service: $(head -c 200 "$WORK/svc.html")"
echo "Service path OK: $(grep -o '<title>[^<]*</title>' "$WORK/svc.html" | head -n 1)"

step "assert HTTP through the Ingress listener"
ingress_http() {
  curl -fsS --max-time 5 -H 'Host: shop.example.com' \
    "http://127.0.0.1:$INGRESS_PORT/" -o "$WORK/ingress.html"
}
TIMEOUT=60 until_ok ingress_http || fail "no HTTP response via Ingress port $INGRESS_PORT"
grep -q "Welcome to nginx" "$WORK/ingress.html" \
  || fail "unexpected body via Ingress: $(head -c 200 "$WORK/ingress.html")"
echo "Ingress path OK"

step "delete the Deployment"
ctl delete deployment web --reason "registry e2e done" || true

echo "REGISTRY E2E PASS (image: $IMAGE, cluster IP: $CLUSTER_IP, ingress port: $INGRESS_PORT)"
