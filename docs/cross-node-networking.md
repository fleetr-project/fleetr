# Cross-Node Pod networking design

Status: decided by fleetr#132. `docs/networking.md` (fleetr#120) made
Pod IPs reachable only on their own Node and named host routes as the
likely next step; this document takes that step and decides the
questions it deferred. The implementation children implement against
this document and do not re-decide what is decided here; a child that
finds a decision unworkable says so on its Issue instead of
improvising.

| Child | Scope |
|---|---|
| fleetr-runtime#38 | Per-Node Pod CIDR routes: install/withdraw/reconcile, `ip_forward`, Node address registration (fleetr-api companion) |
| fleetr-runtime#39 | NAT masquerade for Pod egress, forward-chain accepts, idempotent nftables table |
| fleetr#133 | Service proxy endpoints cluster-wide, local-endpoint preference |
| fleetr#134 | Multi-Node networking E2E in CI (Pod IP, Service, DNS, Ingress, egress) |

Terms: a Node's **slice** is its /24 of the cluster Pod CIDR
`10.244.0.0/16`, persisted as `NodeStatus.pod_cidr`
(`docs/networking.md`). A Node's **host address** is the routable
IPv4 address of the machine itself, as opposed to any Pod address.

## Decision: host routes, no overlay

Each Node installs one route per other Node:

```
<remote slice>/24 via <remote Node's host address>
```

in the main table, programmed by the agent through the runtime's
rtnetlink client (fleetr-runtime `netlink.rs`), and enables IPv4
forwarding so packets arriving on the LAN interface for a local Pod
are forwarded onto `fleetr0`, and vice versa. There is no
encapsulation: a Pod-to-Pod packet on the wire is an ordinary IP
packet with Pod source and destination addresses.

Assumption, stated plainly: **every Node's host address is on-link
from every other Node** — all Nodes share one LAN subnet (or a
segment where each host address is directly connected), and no NAT
or stateful firewall sits between them. This is a kernel
requirement, not a preference: a plain `RTM_NEWROUTE` whose gateway
is off-link is rejected (`Nexthop has invalid gateway`); the kernel
does not resolve the gateway recursively through a default route.
The `RTNH_F_ONLINK` escape only works if something on the segment
answers ARP for the remote host address (proxy ARP), which this
design does not assume. So Nodes routed to each other through
intermediate routers on different subnets, and Nodes behind
separate NATs, are out of scope until the WireGuard revisit
trigger below fires. The agent enforces the assumption instead of
failing obscurely in netlink: before installing a route it checks
the peer host address against its directly connected routes
(interface subnets from the same netlink dump that reads the route
table); an off-link peer address installs no route and logs the
peer, the address, and that on-link host addresses are required,
every tick until it is fixed. Its Pods are unreachable cross-Node
meanwhile — visible in the log, not a silent black hole. The CI
topology below (two namespaces on one LAN bridge) exercises exactly
this on-link case and no other.

Rejected alternatives:

- **VXLAN overlay.** Buys L2 adjacency between bridges, which
  nothing here needs (Pods address each other by IP through
  Services/DNS, never by broadcast or ARP across Nodes). Costs an
  encapsulation header and MTU subtraction, FDB population or flood
  handling for unknown destinations, and a second interface to
  reconcile. It would work where host routes cannot only if the
  underlay blocks Pod-addressed packets but passes UDP — a narrower
  win than it first appears, since the VTEP endpoints still need
  mutual IP reachability.
- **WireGuard mesh.** Buys encryption of Pod traffic on the LAN and
  NAT traversal. Costs key generation, distribution and rotation for
  every Node pair (or a hub), ~80 bytes of MTU overhead, and a peer
  reconciliation loop on top of the route reconciliation this design
  already needs. Pod traffic is plaintext on the LAN under host
  routes; that exposure is accepted for this phase (the control
  plane is already mTLS via fleetr-pki, and a workload needing
  confidentiality can terminate TLS itself). Revisit when Nodes span
  an untrusted network or separate NATs; the route-distribution
  design below carries over unchanged, only the next hop becomes a
  WireGuard interface.
- **BGP route distribution** (each Node advertising its slice to a
  LAN router or to peers). The control plane already knows every
  slice (below), so a routing protocol would distribute information
  fleetr already has, at the cost of either an external daemon
  (RULES.md #1 forbids depending on external orchestration binaries)
  or writing a BGP speaker. Revisit only if Pod CIDRs must be
  reachable from outside the cluster via the LAN's own routers
  rather than through a Node.

## How a Node learns other Nodes' slices

The control plane is the source of truth; there is no gossip and no
route advertisement between agents.

- `NodeStatus` gains `address: Option<String>`, the Node's host
  address, written by its own agent (fleetr-api companion in
  fleetr-runtime#38). The type follows the existing `log_address` /
  `pod_cidr` pattern in fleetr-api `types.rs` exactly:
  `Option<String>` with `#[serde(default)]`, serialized as `null`
  when absent so the KCL schema probe sees the field as omittable,
  and validated as an IPv4 address on write like `log_address` is
  validated as a socket address. It is deliberately not
  `Option<Ipv4Addr>`; the companion must not rediscover the
  schema-probe trap. The agent takes it from a `--node-address`
  flag when set; otherwise it registers the local address of its connection to
  the first API server (the address the server already sees it
  from). An unspecified or loopback address is never registered,
  exactly as `registered_log_address` already refuses to register
  one. Before registering, the agent verifies the address is
  assigned to a host interface (netlink address dump) and is outside
  the Pod and Service CIDRs; an address failing either check is not
  registered and the reason is logged, because a wrong next hop
  black-holes another Node's slice cluster-wide, which is worse
  than no route. The field is agent-owned status: clients cannot
  set it, and the controller never writes it.
- On every reconcile tick — the same tick that already reconciles
  the bridge, proxy listeners and DNS — the agent lists Nodes from
  the API and computes the **desired route set**: for every other
  Node with both `pod_cidr` and `address` set, one route
  `pod_cidr via address`. A Node missing either field contributes
  no route and a log line naming what is missing; its Pods are
  unreachable cross-Node until it registers, which is visible, not
  silent. The computation is a pure function of the Node list and
  the agent's own name (sans-IO, unit-tested without privileges);
  the on-link check above is a second pure filter over that set
  plus the host's connected subnets, so it is unit-tested the same
  way. Only applying the diff touches netlink.
- Applying the diff is reconcile, not event handling: dump the main
  table, compare against the desired set, add what is missing
  (replace semantics, so an address change for a slice is one atomic
  `RTM_NEWROUTE`), withdraw what is no longer desired. Agent restart
  therefore needs no special case — the first tick re-derives the
  same set and finds the kernel already matching, or repairs it.
  Routes are installed only once the agent's own slice is assigned
  and its bridge ensured (the existing `ready` gate), and a fenced
  agent (lease not provably fresh) neither installs nor withdraws:
  it may be partitioned from the control plane, and the routes it
  has are the last known good set.
- **Ownership marker.** Installed routes carry rtnetlink protocol
  `196` (unassigned in the kernel's `rt_prot` space; named
  `FLEETR` in the runtime) so reconciliation can tell its own
  routes from the operator's. Only protocol-196 routes whose
  destination lies inside the Pod CIDR are ever withdrawn. If a
  desired destination already has a route with a different protocol
  (an operator route, a leftover from another CNI), the agent does
  not overwrite or delete it: it logs the conflict and retries next
  tick. Silently replacing an operator's route would break whatever
  the operator put it there for; the fix is operator-side.
- **Duplicate slice.** The controller never assigns one slice to two
  Node objects (`docs/networking.md`), so observing it means store
  corruption or a manual edit. The pure function reports it, the
  agent logs it and installs no route for that slice (keeping any
  existing one), rather than flapping the next hop between two
  claimants every tick.

## Forwarding

- The agent sets `net.ipv4.ip_forward=1` (writing
  `/proc/sys/net/ipv4/ip_forward` directly, no `sysctl` shell-out)
  when it first ensures the bridge, and re-asserts it on the tick.
  It **never sets it back to 0**, including on shutdown: the sysctl
  is host-global, adopted Pods keep running across agent restarts,
  and another tenant of the host may depend on forwarding. Turning
  it off on a drained Node is an operator action, like deleting the
  bridge.
- `rp_filter` is not touched. Routing is symmetric by construction
  (every Node programs the mirror route), so strict reverse-path
  filtering passes once both directions are installed; during the
  convergence window after a Node joins, packets for its slice may
  be dropped until the peer's tick installs the return route —
  bounded by one tick and indistinguishable from the Node not
  having joined yet. Hypothesis: no target host sets
  `rp_filter` in a way that breaks the symmetric case; the CI
  topology below verifies the default, and a host where it breaks
  is an operator sysctl fix (`net.ipv4.conf.all.rp_filter=2`),
  documented rather than silently applied, because loosening
  reverse-path filtering host-wide is a security posture change the
  agent should not make unasked.
- Host firewall interaction: if the host's FORWARD policy drops
  (Docker and several distros arrange this), forwarded Pod traffic
  dies despite correct routes. The nftables table decided under NAT
  egress therefore also carries forward-chain accepts scoped to Pod
  traffic, so cross-Node reachability does not depend on the host's
  default policy. fleetr does not flush or reorder operator rules;
  an operator rule that explicitly drops Pod traffic before
  fleetr's chain still wins, which is the operator's prerogative.

## NAT egress

Pods may reach destinations outside the cluster (LAN hosts, the
internet) through masquerade on their own Node:

- **Mechanism**: nftables, programmed via nfnetlink from
  fleetr-runtime (RULES.md #1: no `iptables`/`nft` shell-outs; the
  same raw-netlink approach as `netlink.rs`). One table, `ip
  fleetr`, owned outright by fleetr, containing:
  - a `postrouting` NAT chain: `ip saddr <pod CIDR> ip daddr !=
    <pod CIDR> ip daddr != <service CIDR> masquerade`. The source
    becomes the egress interface's address (the Node's host address
    on the LAN), so the destination needs no route back to the Pod
    CIDR; conntrack carries the return path, including translating
    ICMP errors for the flow.
  - a `forward` filter chain accepting, in this order:
    established/related traffic; Pod-sourced traffic arriving from
    the bridge (`iifname fleetr0`, `ip saddr <pod CIDR>` — egress
    and cross-Node, both leave the host netns through some other
    interface); and traffic destined to the Pod CIDR leaving via
    the bridge (`oifname fleetr0`, `ip daddr <pod CIDR>` —
    cross-Node delivery and NAT return after conntrack
    translation). Directions are stated as `iifname`/`oifname`
    because in the host netns a packet from a Pod *arrives* on
    `fleetr0` and a packet to a local Pod *leaves* via `fleetr0`;
    the reverse spelling accepts neither initial flow. Nothing
    else is accepted by fleetr's chain (the `--no-nat-egress`
    variant below adds a drop).
- **Exclusions are the point.** Pod-to-Pod traffic (destination in
  the Pod CIDR) is never NATed, on either Node: the receiving Pod
  sees the real client Pod IP, which is what makes Pod IP usable
  for debugging and, later, policy. Cluster-IP traffic (destination
  in the Service CIDR) is never NATed either — it is delivered
  locally to the proxy via the `/32` on `fleetr0`
  (`docs/networking.md`) and never forwarded at all. A Pod dialing
  its own Node's host address is local delivery, not forwarding, so
  it is not masqueraded and the reply routes back over `fleetr0`
  directly.
- **Lifecycle**: the table is installed when the bridge is first
  ensured and reconciled on the tick by atomic whole-table replace
  (one nfnetlink batch: delete and recreate), so a rule can never be
  duplicated by a restart and a changed Pod CIDR cannot leave a
  stale rule behind. On agent shutdown the table is left in place,
  for the same reason the bridge is: adopted Pods keep running and
  keep their egress. Removing it is an operator action
  (`nft delete table ip fleetr`) on a drained Node.
- **Opt-out**: `--no-nat-egress` on the agent isolates Pods from
  the LAN, and the flag must actually deliver that, not merely
  skip masquerade. With it set, the table has no NAT chain, the
  Pod-sourced forward accept is scoped to Pod-to-Pod traffic
  (`iifname fleetr0 ip saddr <pod CIDR> ip daddr <pod CIDR>`), and
  a final forward rule drops the rest of the Pod-sourced traffic
  (`iifname fleetr0 ip saddr <pod CIDR> drop`). The explicit drop
  is required: an accept-only chain cannot isolate anything on a
  host whose FORWARD policy is ACCEPT, where un-NATed Pod packets
  would still be forwarded toward the LAN and only the return path
  would usually be missing. A drop verdict in fleetr's base chain
  is final regardless of other chains' accepts, so isolation holds
  under either host policy; cross-Node Pod-to-Pod traffic and its
  established/related return are accepted before the drop and keep
  working. Local delivery is unaffected (a Pod dialing its own
  Node's host address never enters the forward chain). Default is
  NAT on: a Pod that cannot reach the LAN is the surprising state,
  and `docs/networking.md` already promised NAT as the revisit
  item when a workload needs egress. There is no per-Pod or
  per-namespace egress policy in this phase.
- **DNS follows egress.** `docs/networking.md` deferred upstream
  forwarding to land together with NAT, because resolving names
  Pods cannot dial is useless. Decision: the agent DNS server
  forwards non-cluster names to the host's resolvers (read from
  `/etc/resolv.conf` at startup, overridable with
  `--upstream-dns`), and returns `SERVFAIL`, not `NXDOMAIN`, when
  the upstream cannot be reached, so a DNS outage is distinguishable
  from a nonexistent name. With `--no-nat-egress`, forwarding is
  disabled and external names return `NXDOMAIN` as today. The
  forwarding implementation itself is not in fleetr-runtime#39's
  acceptance criteria; it needs its own Issue filed when #39 lands,
  and until then external names still return `NXDOMAIN` even though
  the addresses would be reachable — recorded here so that gap is a
  known sequencing artifact, not a design disagreement.
- Conntrack capacity and timeouts are the kernel defaults; a Node
  exhausting conntrack under Pod churn is a measured-problem
  revisit, with the load test (fleetr#152) as the measurement.

## MTU and fragmentation

No encapsulation means no overhead to subtract: Pod MTU stays
`--pod-mtu` (default 1500, `docs/networking.md`) and a full-size Pod
packet is a full-size LAN packet. The remaining risks are path
properties, decided as follows:

- If the host interface toward other Nodes has a smaller MTU than
  the Pod MTU (a tunnelled or PPPoE uplink), the agent logs a
  warning at bridge-ensure time naming both MTUs; it does not
  silently lower the Pod MTU, because existing Pods' interfaces
  would disagree with new ones. The operator sets `--pod-mtu` to
  match the path.
- Path MTU discovery is relied on, not replaced: forwarded packets
  honour DF, ICMP fragmentation-needed is forwarded back to the
  sending Pod (and translated by conntrack for NATed flows), and
  there is **no TCP MSS clamping** in the forward chain. MSS
  clamping would mask a broken PMTUD path (filtered ICMP) instead of
  surfacing it; if a target network is found filtering
  fragmentation-needed, clamping is a one-rule addition to the
  fleetr table and gets its own Issue with that evidence.

## Failure behaviour

- **Node dies, object remains.** Its route stays installed on every
  peer. Traffic to its Pods is sent toward the dead host address
  and dropped there (neighbour resolution failure); nothing is
  misdelivered, because the slice is not reused while the Node
  object exists. Withdrawing routes on `ready=false` or lease
  expiry is explicitly rejected: a partitioned-but-alive Node's
  Pods would lose their return path and flap on every transient
  lease miss. Reachability to a dead Node's Pods is not the
  mechanism that protects clients — readiness is: the lease expiry
  drops its Pods from Service endpoints, and rescheduled Pods get
  fresh IPs in a live slice (`docs/networking.md`, Node loss).
- **Node object deleted.** Peers withdraw the route on their next
  tick. Only then may the controller reassign the slice; a new Node
  receiving it publishes a new host address, and peers replace the
  route's next hop atomically. The window where a peer still routes
  the slice to the old address is bounded by one tick plus the
  slice-reassignment order above, and packets in that window go to
  a decommissioned host, not to a wrong Pod.
- **Node address changes** (DHCP, re-cabling): the agent
  re-registers `address`, peers replace next hops on their next
  tick. In-flight connections to its Pods break; Pod IP is not a
  stable identity and clients reconnect through Services, the same
  contract as a Pod restart.
- **Control plane unreachable**: agents keep the last installed
  route set and NAT table. Existing Pod-to-Pod and egress traffic
  is unaffected; only joins, leaves and address changes wait for
  the control plane. This is the payoff of distributing routes
  through the store instead of a peer protocol: the data plane has
  no liveness dependency on the control plane.
- **Agent dies, host lives**: kernel state (bridge, routes, NAT
  table, `ip_forward`) persists and Pods keep networking. A
  restarted agent reconciles all of it idempotently; nothing in
  this design is held only in agent memory.

## Interaction with Services, DNS and Ingress

- **Service proxy** (fleetr#133): endpoint selection becomes
  cluster-wide — every ready endpoint, not only same-Node ones —
  with **same-Node preference**: if any ready endpoint is local,
  round-robin over the local ones only; remote endpoints are used
  only when no local endpoint is ready. Rationale: local traffic
  avoids the LAN and survives a network partition between Nodes,
  and a Service with a local replica degrading to remote-only is
  exactly the failure the preference should paper over, not the
  normal case. The known cost from `docs/networking.md` stands and
  widens slightly: the endpoint Pod sees the proxying Node's
  address as source (gateway address for a local endpoint, host
  address for a remote one, since the proxy socket's source is
  chosen by the route), never the client Pod. Zero ready endpoints
  anywhere keeps today's behaviour: listener bound, accept, close
  immediately, log the Service name. An endpoint on a dead Node
  leaves rotation when its readiness drops, as today; the proxy
  does not probe remote endpoints itself.
- **Cluster DNS** (fleetr#122): unchanged for cluster names — the
  answer is still the cluster IP, and reachability of endpoints
  behind it is the proxy's problem, now solved cluster-wide. TTL
  and `NXDOMAIN` for unknown cluster names are unchanged; external
  names change only via the upstream-forwarding decision above.
- **Ingress** (fleetr#123): unchanged in shape — every agent routes
  to the backend Service's cluster IP through its local proxy — but
  the `503` case narrows from "no ready endpoint on this Node" to
  "no ready endpoint anywhere". No Ingress change is needed beyond
  what fleetr#133 does to the proxy.
- **Probes** still dial local Pod IPs only; an agent never probes
  another Node's Pods.
- **`hostNetwork` Pods** gain reachability to remote Pod IPs for
  free (they share the host netns and its routes). That is the
  documented risk of the opt-in widening by one more network, not
  a new decision.
- **Exposure, stated plainly**: with routes installed, a Pod IP is
  reachable from any host that can route to the Pod CIDR — in
  practice, any LAN host whose operator adds a route via a Node, and
  every Pod in the cluster. There are no network policies in this
  phase, and NAT egress means Pods can initiate connections to LAN
  services. Both are accepted for this phase and revisited with
  NetworkPolicy when a multi-tenant workload exists
  (`docs/networking.md`).

## Verification on free CI

RULES.md #12: `ubuntu-latest` only. The existing bridge verification
(fleetr-runtime `.github/workflows/bridge-e2e.yml`, root, skip =
failure) is the template; cross-Node verification extends the same
pattern rather than inventing a new one:

- **Pure logic in normal CI**: desired-route computation (join,
  leave, address change, missing fields, duplicate slice, own Node
  excluded), the on-link peer filter, and NAT/forward rule
  construction (both the masquerade variant and the
  `--no-nat-egress` scoped-accept-plus-drop variant, with
  `iifname`/`oifname` directions asserted) are sans-IO and
  unit-tested unprivileged in `scripts/check.sh`. A wrong route set must fail
  there, not only in the privileged test.
- **Privileged topology test**, gated like the bridge test
  (`workflow_dispatch` until stable, skip = failure, sudo on
  `ubuntu-latest`): two network namespaces act as Nodes — each with
  its own `fleetr0` bridge, slice, one Pod netns on a veth, and a
  host veth onto a shared LAN bridge in the root namespace — plus a
  third namespace on the LAN as an external host. Assertions:
  Pod-to-Pod TCP both directions with the real Pod source IP
  preserved (proves no NAT on the Pod CIDR); Pod to external host
  with the external host observing the Node's host address as
  source, and replies returning (proves masquerade + conntrack);
  the same external dial under `--no-nat-egress` failing while
  Pod-to-Pod still passes, with the namespace FORWARD policy set
  to ACCEPT (proves the opt-out drop, not the host policy, is what
  isolates); a peer registered with an off-link host address
  installing no route and logging why;
  route withdrawal for a removed Node makes its slice unreachable
  while the other direction's other routes keep working; re-running
  reconciliation changes nothing (idempotence, no duplicate rules).
- Hypothesis, to be confirmed by the first dispatched run and
  recorded on fleetr-runtime#38: `ubuntu-latest` runners permit
  `ip_forward` toggling inside a namespace and have nftables
  (`nf_tables`, `nft_masq`) available to root. The workflow prints
  the relevant sysctls and `nft list ruleset` on failure so a
  runner change is diagnosed from the log, as the bridge workflow
  already does for namespace creation.
- The full multi-Node end-to-end (real agents, Service, DNS,
  Ingress, egress together) is fleetr#134:
  `scripts/multi-node-networking-e2e.sh` (workflow
  `.github/workflows/multi-node-networking-e2e.yml`, dispatch +
  weekly + path-gated PRs) runs two real agents in two namespaces on
  a LAN bridge plus an external-host namespace, pins a `web` Pod to
  one Node and a `client` Pod to the other, and asserts each leg
  separately (Pod IP both directions with the real peer IP, Service
  cluster IP, DNS, Ingress, NAT egress observed as the Node's host
  address). It builds on this topology test; it is not a substitute
  for it, because a failure there must be attributable to one layer.

## Out of scope, with revisit triggers

- IPv6 (fleetr#132): beside v4 when a target network requires it;
  nothing here precludes a v6 slice and v6 host routes later.
- NetworkPolicy / egress policy: with a multi-tenant workload.
- Encrypted or NAT-traversing overlay (WireGuard): when Nodes span
  an untrusted network, separate NATs, or routed subnets where
  host addresses are not on-link from each other (the assumption
  above); a recursive-nexthop / proxy-ARP variant is the cheaper
  revisit if only the routed-subnet case appears.
- Pod CIDR reachability from outside the cluster via LAN routers
  (BGP or static routes on the router): an operator can already add
  a static route via any Node; making fleetr program the router is
  revisited only if that becomes a supported deployment shape.
- Multiple slices per Node / slice resizing: a Node outgrowing its
  /24 revisits `--node-cidr-mask` (`docs/networking.md`), not this
  design; the route set already keys on the slice as published.
