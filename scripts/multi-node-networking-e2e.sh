#!/usr/bin/env bash
# Multi-Node networking E2E (fleetr#134): two real agents as two Nodes
# (one network namespace each, joined by a LAN bridge in the root
# namespace, docs/cross-node-networking.md "Verification on free CI"),
# one server, and a third namespace as an external LAN host. A `web`
# Pod is pinned to Node B and a `client` Pod to Node A (nodeSelector
# against pre-labelled Node objects), then each networking leg is
# asserted separately so a failure names the leg:
#
#   1. Pod IP:   client fetches web's Pod IP (and web fetches client's);
#                the observed peer is the other Pod's real IP, proving
#                cross-Node slice routes and no NAT on the Pod CIDR.
#   2. Service:  client fetches the web Service cluster IP; the local
#                proxy on Node A dials the only endpoint, on Node B.
#   3. DNS:      client resolves web.svc.cluster.local to the cluster
#                IP and fetches the bare name `web` end to end.
#   4. Ingress:  an external curl to Node A's Ingress listener with
#                Host: shop.example.com reaches web on Node B; an
#                unknown Host is the Ingress's own 404.
#   5. Egress:   client fetches the external host; it observes Node A's
#                host address as the peer, proving NAT masquerade (the
#                external namespace has no route to the Pod CIDR, so an
#                un-NATed packet could not be answered at all).
#
# Legs 1-3 and 5 originate inside the client Pod: the script curls the
# client Pod's /fetch and /resolve endpoints (testdata/netprobe.rs)
# from inside Node A's namespace, so the traffic under test is the
# Pod's, not the host's.
#
# Needs root (namespaces, bridges, nftables) and the real OCI runtime,
# so it is not part of the PR-gating CI job. It runs from
# .github/workflows/multi-node-networking-e2e.yml on workflow_dispatch,
# weekly, and on PRs that touch the networking paths. There is no skip
# path: a host that cannot do this fails here with the leg named,
# rather than passing green-with-skip.
#
# Usage (Linux, root): bash scripts/multi-node-networking-e2e.sh
#   MULTI_NODE_E2E_SKIP_BUILD  1 to reuse target/debug/fleetr as-is
#   MULTI_NODE_E2E_KEEP        1 to keep the temp work dir for debugging
#   MULTI_NODE_E2E_LAN         first three octets of the LAN /24
#                              (default 192.168.77; pick one that does
#                              not overlap the host's own routes)
set -euo pipefail
cd "$(dirname "$0")/.."
ROOT=$PWD

[ "$(uname -s)" = Linux ] || { echo "multi-node-networking-e2e: Linux only" >&2; exit 1; }
[ "$(id -u)" = 0 ] || { echo "multi-node-networking-e2e: must run as root (namespaces, bridges, nftables)" >&2; exit 1; }
for tool in ip curl jq rustc; do
  command -v "$tool" >/dev/null || { echo "multi-node-networking-e2e: $tool is required" >&2; exit 1; }
done

LAN=${MULTI_NODE_E2E_LAN:-192.168.77}
HOST_IP=$LAN.1        # root namespace: server + ctl
NODE_A_IP=$LAN.11
NODE_B_IP=$LAN.12
EXT_IP=$LAN.40        # external host namespace
INGRESS_PORT=8080
# Unique per run so a leftover from a killed run cannot collide with
# (or be mistaken for) this run's topology. Interface names cap at 15.
SUFFIX=$$
NS_A=f134a$SUFFIX
NS_B=f134b$SUFFIX
NS_EXT=f134x$SUFFIX
LAN_BR=flan$SUFFIX

WORK=$(mktemp -d "${TMPDIR:-/tmp}/fleetr-multi-node-e2e.XXXXXX")
PIDS=()
cleanup() {
  # Delete the workloads first so the agents stop the containers
  # themselves; killing an agent first would orphan Pod processes.
  ctl delete deployment web --reason "multi-node e2e cleanup" >/dev/null 2>&1 || true
  ctl delete deployment client --reason "multi-node e2e cleanup" >/dev/null 2>&1 || true
  for _ in $(seq 1 30); do
    [ "$(ctl -o json get pod 2>/dev/null | jq 'length' 2>/dev/null || echo 0)" = 0 ] && break
    sleep 0.5
  done
  for p in "${PIDS[@]:-}"; do [ -n "$p" ] && kill -9 "$p" 2>/dev/null || true; done
  wait 2>/dev/null || true
  for ns in "$NS_A" "$NS_B" "$NS_EXT"; do ip netns del "$ns" 2>/dev/null || true; done
  ip link del "$LAN_BR" 2>/dev/null || true
  if [ "${MULTI_NODE_E2E_KEEP:-0}" = 1 ]; then echo "kept $WORK"; else rm -rf "$WORK"; fi
}
trap cleanup EXIT
step() { echo "== $*"; }
fail() {
  echo "MULTI-NODE NETWORKING E2E FAIL: $*" >&2
  for k in node deployment pod svc ing; do echo "--- get $k" >&2; ctl get "$k" >&2 || true; done
  for ns in "$NS_A" "$NS_B"; do
    echo "--- ip route/addr in $ns" >&2
    ip netns exec "$ns" ip -br addr >&2 || true
    ip netns exec "$ns" ip route >&2 || true
    echo "--- nft ruleset in $ns" >&2
    ip netns exec "$ns" nft list ruleset >&2 || true
  done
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

if [ "${MULTI_NODE_E2E_SKIP_BUILD:-0}" = 1 ]; then
  step "build skipped (MULTI_NODE_E2E_SKIP_BUILD=1)"
else
  step "build"
  cargo build -q
fi
BIN=$ROOT/target/debug/fleetr
[ -x "$BIN" ] || { echo "multi-node-networking-e2e: no executable at $BIN" >&2; exit 1; }

step "build netprobe workload rootfs"
mkdir -p "$WORK/image"
rustc -O -C target-feature=+crt-static -o "$WORK/image/netprobe" testdata/netprobe.rs
cp "$WORK/image/netprobe" "$WORK/netprobe"

step "topology: LAN bridge $LAN_BR ($LAN.0/24), namespaces $NS_A/$NS_B/$NS_EXT"
ip link add "$LAN_BR" type bridge
ip addr add "$HOST_IP/24" dev "$LAN_BR"
ip link set "$LAN_BR" up
# join_ns <ns> <ip>: namespace with a veth onto the LAN bridge.
join_ns() {
  local ns=$1 addr=$2
  ip netns add "$ns"
  ip link add "v$ns" type veth peer name eth0 netns "$ns"
  ip link set "v$ns" master "$LAN_BR"
  ip link set "v$ns" up
  ip netns exec "$ns" ip link set lo up
  ip netns exec "$ns" ip addr add "$addr/24" dev eth0
  ip netns exec "$ns" ip link set eth0 up
}
join_ns "$NS_A" "$NODE_A_IP"
join_ns "$NS_B" "$NODE_B_IP"
join_ns "$NS_EXT" "$EXT_IP"
# The external host is a plain LAN host: no default route and no route
# to the Pod CIDR, exactly the assumption docs/cross-node-networking.md
# makes. Node namespaces get a default via the root namespace so Pod
# egress has somewhere to be masqueraded toward; the external address
# itself is on-link.
for ns in "$NS_A" "$NS_B"; do
  ip netns exec "$ns" ip route add default via "$HOST_IP"
done

step "credentials"
CREDS=$WORK/creds
"$BIN" pki init --dir "$CREDS" --identity node-1 \
  --identity agent-a --identity agent-b --identity admin --validity-days 1

BASE=$((20000 + RANDOM % 15000))
API_ADDR=$HOST_IP:$BASE
PEER_ADDR=$HOST_IP:$((BASE + 1))
ctl() { "$BIN" ctl --creds "$CREDS" --server "$API_ADDR=node-1" "$@"; }

step "start server on $API_ADDR"
"$BIN" server --id 1 --data-dir "$WORK/n1" --creds "$CREDS" \
  --api-addr "$API_ADDR" --peer-addr "$PEER_ADDR" --peer "1=$PEER_ADDR" \
  >"$WORK/server.log" 2>&1 &
PIDS+=("$!")

# Pre-label the Node objects so nodeSelector pins each Pod to its Node.
# The agent preserves labels on the object it registers/renews.
apply_node() {
  jq -n --arg name "$1" --arg zone "$2" '{
    kind: "Node", metadata: {name: $name, labels: {e2e: $zone}},
    spec: {capacity: {cpuMillis: 4000, memoryBytes: 4294967296}, unschedulable: false}}' \
    | ctl apply -f - --reason "multi-node e2e node $1 (fleetr#134)"
}
TIMEOUT=60 until_ok apply_node agent-a a || fail "apply Node agent-a"
TIMEOUT=60 until_ok apply_node agent-b b || fail "apply Node agent-b"

# Only agent-a is bound by the seeded RBAC policy (docs/rbac.md
# section 5); a second agent needs its own Binding to the `agent`
# Role, written by admin once the seed is visible -- the same step an
# operator performs for a real second Node.
apply_agent_b_binding() {
  ctl get role agent >/dev/null 2>&1 &&
  jq -n '{
    kind: "Binding", metadata: {name: "agent-b"},
    spec: {subject: "agent-b", roles: ["agent"]}}' \
    | ctl apply -f - --reason "multi-node e2e agent-b binding (fleetr#134)"
}
TIMEOUT=60 until_ok apply_agent_b_binding || fail "apply agent-b Binding"

start_agent() {
  local ns=$1 node=$2 addr=$3
  ip netns exec "$ns" "$BIN" agent --node "$node" --creds "$CREDS" \
    --runtime oci --state-dir "$WORK/containers-$node" \
    --log-dir "$WORK/logs-$node" --log-addr "$addr:0" \
    --node-address "$addr" --ingress-port "$INGRESS_PORT" \
    --server "$API_ADDR=node-1" >"$WORK/agent-$node.log" 2>&1 &
  PIDS+=("$!")
}
step "start agents agent-a ($NODE_A_IP) and agent-b ($NODE_B_IP)"
start_agent "$NS_A" agent-a "$NODE_A_IP"
start_agent "$NS_B" agent-b "$NODE_B_IP"

step "external host netprobe on $EXT_IP:8080"
ip netns exec "$NS_EXT" "$WORK/netprobe" external 8080 >"$WORK/external.log" 2>&1 &
PIDS+=("$!")

nodes_ready() {
  [ "$(ctl -o json get node 2>/dev/null | jq '[.[] | select(.status.ready == true)] | length')" = 2 ]
}
TIMEOUT=90 until_ok nodes_ready || fail "both Nodes never became Ready (bridge/namespaces unavailable?)"
ctl get node

apply_workloads() {
  jq -n --arg image "rootfs:$WORK/image" '{
    kind: "Deployment", metadata: {name: "web"},
    spec: {replicas: 1, selector: {app: "web"}, template: {labels: {app: "web"},
      spec: {nodeSelector: {e2e: "b"}, containers: [{name: "web", image: $image,
        command: ["/netprobe", "web", "8080"],
        resources: {cpuMillis: 250, memoryBytes: 268435456},
        readiness: {tcp: {port: 8080}}}]}}}}' \
    | ctl apply -f - --reason "multi-node e2e web on agent-b (fleetr#134)" &&
  jq -n --arg image "rootfs:$WORK/image" '{
    kind: "Deployment", metadata: {name: "client"},
    spec: {replicas: 1, selector: {app: "client"}, template: {labels: {app: "client"},
      spec: {nodeSelector: {e2e: "a"}, containers: [{name: "client", image: $image,
        command: ["/netprobe", "client", "8080"],
        resources: {cpuMillis: 250, memoryBytes: 268435456},
        readiness: {tcp: {port: 8080}}}]}}}}' \
    | ctl apply -f - --reason "multi-node e2e client on agent-a (fleetr#134)" &&
  jq -n '{
    kind: "Service", metadata: {name: "web"},
    spec: {selector: {app: "web"}, ports: [{name: "http", port: 80, targetPort: 8080}]}}' \
    | ctl apply -f - --reason "multi-node e2e web service (fleetr#134)" &&
  jq -n '{
    kind: "Ingress", metadata: {name: "shop"},
    spec: {rules: [{host: "shop.example.com", path: "/",
      backendService: "web", backendPort: 80}]}}' \
    | ctl apply -f - --reason "multi-node e2e ingress (fleetr#134)"
}
step "apply web (agent-b) + client (agent-a) + Service + Ingress"
TIMEOUT=60 until_ok apply_workloads || fail "apply workloads"

ready_count() {
  ctl -o json get pod 2>/dev/null \
    | jq '[.[] | select(.status.ready == true)] | length' 2>/dev/null || echo 0
}
# Poll with progress so a stuck Pod is visible in the log, not just
# at the end. (ctl is a shell function: wrapping it in `timeout`
# silently runs nothing, which is how the first CI runs reported
# 0/2 ready while both Pods were Ready -- do not re-add that.)
wait_pods_ready() {
  local end=$((SECONDS + 300)) n=0
  while :; do
    n=$(ready_count)
    [ "$n" = 2 ] && return 0
    [ $SECONDS -lt $end ] || return 1
    echo "waiting for Pods: $n/2 ready"
    sleep 10
  done
}
wait_pods_ready || fail "Pods did not become Ready"
ctl get pod; ctl get svc; ctl get ing

pod_field() { # <deployment> <jq-path>
  ctl -o json get pod | jq -er --arg d "$1" \
    ".[] | select(.metadata.name | startswith(\$d + \"-\")) | $2 // empty"
}
WEB_NODE=$(pod_field web .spec.nodeName)
CLIENT_NODE=$(pod_field client .spec.nodeName)
WEB_IP=$(pod_field web .status.podIp)
CLIENT_IP=$(pod_field client .status.podIp)
[ "$WEB_NODE" = agent-b ] || fail "web Pod landed on $WEB_NODE, want agent-b (nodeSelector)"
[ "$CLIENT_NODE" = agent-a ] || fail "client Pod landed on $CLIENT_NODE, want agent-a (nodeSelector)"
[ -n "$WEB_IP" ] && [ -n "$CLIENT_IP" ] || fail "Pod IPs missing (web=$WEB_IP client=$CLIENT_IP)"
cluster_ip() { ctl -o json get svc web | jq -er '.status.clusterIp // empty'; }
TIMEOUT=60 until_ok cluster_ip || fail "Service never got a cluster IP"
CLUSTER_IP=$(cluster_ip)
echo "web Pod $WEB_IP on agent-b, client Pod $CLIENT_IP on agent-a, cluster IP $CLUSTER_IP"

# Drive a leg from inside a Pod: curl its netprobe endpoint from the
# Pod's Node namespace (the host side of that Node's bridge).
from_client() { ip netns exec "$NS_A" curl -sS --max-time 10 "http://$CLIENT_IP:8080$1"; }
from_web() { ip netns exec "$NS_B" curl -sS --max-time 10 "http://$WEB_IP:8080$1"; }
# assert_leg <name> <body> <needle>...
assert_leg() {
  local leg=$1 body=$2; shift 2
  local needle
  for needle in "$@"; do
    case "$body" in
      *"$needle"*) ;;
      *) fail "leg $leg: expected '$needle' in: $body" ;;
    esac
  done
  echo "leg $leg OK: $(echo "$body" | tr '\n' ' ')"
}
# Legs can race route/proxy/DNS reconciliation on the agent tick, so
# poll each leg until it passes or the timeout names it.
leg_until() { # <name> <function> <path> <needle>...
  local leg=$1 fn=$2 path=$3; shift 3
  local end=$((SECONDS + TIMEOUT)) body=""
  while :; do
    body=$("$fn" "$path" 2>/dev/null || true)
    local ok=1 needle
    for needle in "$@"; do
      case "$body" in *"$needle"*) ;; *) ok=0 ;; esac
    done
    [ "$ok" = 1 ] && { assert_leg "$leg" "$body" "$@"; return 0; }
    [ $SECONDS -lt $end ] || fail "leg $leg: timed out, last body: $body"
    sleep 1
  done
}

step "leg 1: Pod IP cross-Node, both directions, source IP preserved"
leg_until "pod-ip client->web" from_client "/fetch/$WEB_IP:8080/" \
  "web peer=$CLIENT_IP:"
leg_until "pod-ip web->client" from_web "/fetch/$CLIENT_IP:8080/" \
  "client peer=$WEB_IP:"

step "leg 2: Service cluster IP from client Pod (proxy on A, endpoint on B)"
leg_until "service" from_client "/fetch/$CLUSTER_IP:80/" "web peer="

step "leg 3: cluster DNS from client Pod"
leg_until "dns resolve" from_client "/resolve/web.svc.cluster.local" \
  "resolve web.svc.cluster.local -> $CLUSTER_IP"
leg_until "dns fetch" from_client "/fetch/web:80/" "web peer="

step "leg 4: Ingress on Node A to web on Node B"
ingress_http() {
  curl -fsS --max-time 10 -H 'Host: shop.example.com' \
    "http://$NODE_A_IP:$INGRESS_PORT/" -o "$WORK/ingress.html"
}
TIMEOUT=60 until_ok ingress_http || fail "leg ingress: no HTTP response via Node A Ingress"
assert_leg "ingress" "$(cat "$WORK/ingress.html")" "web peer="
unknown_host_code() {
  [ "$(curl -s -o /dev/null -w '%{http_code}' --max-time 10 \
    -H 'Host: other.example.com' "http://$NODE_A_IP:$INGRESS_PORT/")" = 404 ]
}
TIMEOUT=30 until_ok unknown_host_code \
  || fail "leg ingress: unknown Host did not get the Ingress 404"
echo "leg ingress unknown-host 404 OK"

step "leg 5: NAT egress from client Pod to external host"
leg_until "egress" from_client "/fetch/$EXT_IP:8080/" \
  "external peer=$NODE_A_IP:"

echo "MULTI-NODE NETWORKING E2E PASS (web $WEB_IP@agent-b, client $CLIENT_IP@agent-a, cluster IP $CLUSTER_IP, external $EXT_IP)"
