//! The Service proxy: a userspace TCP proxy in the agent (fleetr#121,
//! design in docs/networking.md, "Service proxy").
//!
//! For every Service with an allocated cluster IP the agent holds that
//! address as a `/32` on the Pod bridge (through
//! [`ContainerRuntime::sync_service_addresses`], so Pod traffic to the
//! cluster IP is delivered locally) and listens on `clusterIP:port` for
//! each TCP Service port. A connection is forwarded to one ready endpoint
//! (`status.endpoints`, computed by the controller in fleetr-api#73),
//! round-robin per connection, with same-Node preference
//! (docs/cross-node-networking.md, fleetr#133): if any ready endpoint is
//! on this Node, rotation is over the local ones only -- local traffic
//! avoids the LAN and survives a partition between Nodes -- and remote
//! endpoints, dialled at their Pod IPs over the cross-Node routes
//! (fleetr-runtime#38), are used only when no local endpoint is ready.
//! With zero ready endpoints anywhere the listener stays bound, accepts,
//! and closes immediately: a prompt refusal, deterministic, instead of
//! ARP/route timing.
//!
//! [`ServiceProxy::reconcile`] runs on the agent tick with the live
//! Service list: endpoint updates take effect without dropping the
//! listener or connections already established to other endpoints (each
//! connection is its own task), a deleted Service's listener closes, and
//! a cluster IP the runtime had to re-add (the bridge was deleted and
//! recreated under the agent) gets its listeners closed and rebound, so
//! bridge recreation is a transient refusal, not a permanently dead
//! listener. Until the bridge is ensured the agent does not reconcile at
//! all and no listener is bound (see [`crate::agent`]).
//!
//! Known cost, accepted in the design: the endpoint Pod sees this
//! Node's address as the connection source (the gateway address for a
//! local endpoint, the host address for a remote one), not the client
//! Pod. There is no session affinity and no UDP (validation rejects
//! `protocol: Udp`).

use fleetr_agent::ContainerRuntime;
use fleetr_api::types::{Protocol, Service};
use std::collections::{BTreeMap, BTreeSet};
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

/// How long one endpoint connect may take before the next endpoint is
/// tried. A dead Pod IP on the bridge fails at ARP, which can take
/// seconds; bounding it keeps a stale endpoint from hanging clients
/// while the endpoint list catches up.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// One wanted listener: `clusterIP:port` of one Service port, with the
/// ready endpoints it may forward to (as `podIP:targetPort`, by Pod
/// name) after same-Node preference: the local ready endpoints when any
/// exist, otherwise every ready endpoint cluster-wide.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListenerSpec {
    pub service: String,
    pub endpoints: Vec<SocketAddr>,
}

/// The listeners this Node should hold for `services`, keyed by listen
/// address. Pure. A Service without a cluster IP yet (the controller
/// allocates asynchronously) or with an unparseable one is ignored, as
/// is a non-TCP or zero port (validation rejects both; this is the
/// defensive read side). Endpoints come from `status.endpoints`:
/// ready, selector-matching Pods with a Pod IP; same-Node preference
/// picks the local ones when any are ready, else all of them.
pub fn desired_listeners(node: &str, services: &[Service]) -> BTreeMap<SocketAddr, ListenerSpec> {
    let mut out = BTreeMap::new();
    for svc in services {
        let Some(cluster_ip) = svc
            .status
            .cluster_ip
            .as_deref()
            .and_then(|ip| ip.parse::<Ipv4Addr>().ok())
        else {
            continue;
        };
        for port in &svc.spec.ports {
            if port.protocol != Protocol::Tcp || port.port == 0 || port.target_port == 0 {
                continue;
            }
            let mut local: Vec<(&str, SocketAddr)> = Vec::new();
            let mut remote: Vec<(&str, SocketAddr)> = Vec::new();
            for endpoint in &svc.status.endpoints {
                if let Ok(ip) = endpoint.ip.parse::<Ipv4Addr>() {
                    let addr = SocketAddr::from((ip, port.target_port));
                    if endpoint.node.as_deref() == Some(node) {
                        local.push((&endpoint.pod, addr));
                    } else {
                        remote.push((&endpoint.pod, addr));
                    }
                }
            }
            // Same-Node preference (docs/cross-node-networking.md):
            // local endpoints only while any is ready, so a Service
            // with a local replica never depends on the LAN; remote
            // endpoints take over only when none is local.
            let mut selected = if local.is_empty() { remote } else { local };
            // Deterministic rotation order, independent of status order.
            selected.sort();
            selected.dedup();
            out.insert(
                SocketAddr::from((cluster_ip, port.port)),
                ListenerSpec {
                    service: svc.metadata.name.clone(),
                    endpoints: selected.into_iter().map(|(_, addr)| addr).collect(),
                },
            );
        }
    }
    out
}

/// The live state one listener's accept task reads per connection, so a
/// reconcile updates endpoints (and the Service name, when a cluster IP
/// is reused) without rebinding.
#[derive(Debug)]
struct ListenerState {
    spec: RwLock<ListenerSpec>,
    /// Round-robin cursor: the next connection starts at
    /// `next % endpoints.len()` and walks from there on connect failure.
    next: AtomicUsize,
}

struct Listener {
    state: Arc<ListenerState>,
    task: JoinHandle<()>,
}

/// The agent's Service proxy listeners. Owned by the agent loop;
/// reconciled every tick, cleared on lease fencing and shutdown.
#[derive(Default)]
pub struct ServiceProxy {
    listeners: BTreeMap<SocketAddr, Listener>,
    /// Last address-sync failure, logged on change only: the tick
    /// retries every few hundred milliseconds and one line per tick
    /// would bury the transition that matters.
    sync_error: Option<String>,
    /// Last bind failure per listen address, logged on change only.
    bind_errors: BTreeMap<SocketAddr, String>,
    /// Listen addresses currently refusing for lack of a ready endpoint,
    /// so entering/leaving that state is logged once, not per connection.
    refusing: BTreeSet<SocketAddr>,
}

impl ServiceProxy {
    pub fn new() -> Self {
        Self::default()
    }

    /// Close every listener (lease fenced, network lost, shutdown).
    /// Established connections are separate tasks and finish on their
    /// own; new connections are refused by the kernel. The cluster-IP
    /// `/32`s are left on the bridge: the next reconcile re-syncs them,
    /// and removing them here would need the runtime this type does not
    /// hold.
    pub fn clear(&mut self) {
        for (_, listener) in std::mem::take(&mut self.listeners) {
            listener.task.abort();
        }
        self.bind_errors.clear();
        self.refusing.clear();
    }

    /// One reconcile pass over the live Service list: sync the cluster
    /// IPs onto the bridge through `rt`, then make the bound listeners
    /// exactly the wanted set. Never fails the agent tick: every failure
    /// is logged (on change) and retried next tick, because Pods must
    /// keep running while the proxy is broken.
    pub async fn reconcile<R: ContainerRuntime>(
        &mut self,
        node: &str,
        services: &[Service],
        rt: &mut R,
    ) {
        let desired = desired_listeners(node, services);
        let cluster_ips: BTreeSet<Ipv4Addr> = desired
            .keys()
            .filter_map(|addr| match addr.ip() {
                std::net::IpAddr::V4(ip) => Some(ip),
                std::net::IpAddr::V6(_) => None,
            })
            .collect();
        let readded = match rt.sync_service_addresses(&cluster_ips) {
            Ok(readded) => {
                if self.sync_error.take().is_some() {
                    eprintln!("fleetr agent: Service cluster IPs synced onto the bridge");
                }
                Some(readded)
            }
            Err(e) => {
                // No bridge (or netlink refused): do not bind new
                // listeners onto an address that is not local, but
                // existing listeners still get live endpoint updates
                // and deleted Services still close -- a broken address
                // sync must not freeze the rotation on stale endpoints.
                // The re-add signal on a later tick rebinds listeners
                // whose address vanished meanwhile.
                let message = format!("{e:?}");
                if self.sync_error.as_deref() != Some(&message) {
                    eprintln!(
                        "fleetr agent: syncing Service cluster IPs failed: {message}; \
                         new proxy listeners are not bound until it succeeds"
                    );
                    self.sync_error = Some(message);
                }
                None
            }
        };
        // Close listeners that are no longer wanted, and those whose
        // cluster IP had to be re-added: their socket may predate the
        // address vanishing with a recreated bridge, so it is rebound
        // below instead of trusted.
        let stale: Vec<SocketAddr> = self
            .listeners
            .keys()
            .filter(|addr| {
                !desired.contains_key(addr)
                    || matches!((addr.ip(), &readded), (std::net::IpAddr::V4(ip), Some(readded)) if readded.contains(&ip))
            })
            .copied()
            .collect();
        for addr in stale {
            if let Some(listener) = self.listeners.remove(&addr) {
                // Await the abort: the accept task owns the socket, and
                // rebinding the same address below (the re-added cluster
                // IP case) would fail with EADDRINUSE while the old
                // listener still exists.
                listener.task.abort();
                let _ = listener.task.await;
            }
            self.refusing.remove(&addr);
        }
        self.bind_errors
            .retain(|addr, _| desired.contains_key(addr));
        for (addr, spec) in desired {
            self.note_refusal(addr, &spec);
            if let Some(listener) = self.listeners.get(&addr) {
                // Live endpoint update: same socket, new rotation.
                *listener.state.spec.write().unwrap() = spec;
                continue;
            }
            if readded.is_none() {
                continue; // address not synced local; bind next tick
            }
            match TcpListener::bind(addr).await {
                Ok(socket) => {
                    self.bind_errors.remove(&addr);
                    let state = Arc::new(ListenerState {
                        spec: RwLock::new(spec),
                        next: AtomicUsize::new(0),
                    });
                    let task = tokio::spawn(accept_loop(socket, state.clone()));
                    self.listeners.insert(addr, Listener { state, task });
                }
                Err(e) => {
                    let message = e.to_string();
                    if self.bind_errors.get(&addr) != Some(&message) {
                        eprintln!(
                            "fleetr agent: Service {} proxy cannot bind {addr}: {message}; \
                             retrying on the next tick",
                            spec.service
                        );
                        self.bind_errors.insert(addr, message);
                    }
                }
            }
        }
    }

    /// Log entering/leaving the zero-ready-endpoint state (the design's
    /// "refuses visibly, and the agent logs the Service name"), once per
    /// transition rather than per refused connection.
    fn note_refusal(&mut self, addr: SocketAddr, spec: &ListenerSpec) {
        if spec.endpoints.is_empty() {
            if self.refusing.insert(addr) {
                eprintln!(
                    "fleetr agent: Service {} on {addr} has no ready endpoints; \
                     refusing connections until one is ready",
                    spec.service
                );
            }
        } else if self.refusing.remove(&addr) {
            eprintln!(
                "fleetr agent: Service {} on {addr} has {} ready endpoint(s) in \
                 rotation; forwarding again",
                spec.service,
                spec.endpoints.len()
            );
        }
    }
}

/// Accept connections forever, forwarding each in its own task so a slow
/// endpoint connect never blocks the next accept and established
/// connections survive endpoint updates and listener rebinds.
async fn accept_loop(socket: TcpListener, state: Arc<ListenerState>) {
    loop {
        match socket.accept().await {
            Ok((client, _peer)) => {
                let state = state.clone();
                tokio::spawn(async move { forward(client, &state).await });
            }
            Err(e) => {
                // Transient (e.g. EMFILE under a connection burst): keep
                // the listener, back off briefly instead of spinning.
                eprintln!("fleetr agent: Service proxy accept failed: {e}");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
}

/// Forward one accepted connection: pick the next endpoint round-robin,
/// walk the rest on connect failure (a Pod that died before the endpoint
/// list caught up must not fail connections the survivor could serve),
/// and close immediately when there is no ready endpoint at all -- the
/// prompt refusal the design promises instead of a hang.
async fn forward(mut client: TcpStream, state: &ListenerState) {
    let spec = state.spec.read().unwrap().clone();
    if spec.endpoints.is_empty() {
        return; // drop: accept-and-close
    }
    let start = state.next.fetch_add(1, Ordering::Relaxed) % spec.endpoints.len();
    for offset in 0..spec.endpoints.len() {
        let endpoint = spec.endpoints[(start + offset) % spec.endpoints.len()];
        match tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(endpoint)).await {
            Ok(Ok(mut upstream)) => {
                let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
                return;
            }
            Ok(Err(e)) => {
                eprintln!(
                    "fleetr agent: Service {} endpoint {endpoint} connect failed: {e}",
                    spec.service
                );
            }
            Err(_) => {
                eprintln!(
                    "fleetr agent: Service {} endpoint {endpoint} connect timed out",
                    spec.service
                );
            }
        }
    }
    // Every endpoint refused: close, so the client fails promptly.
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleetr_agent::sync::fake::FakeRuntime;
    use fleetr_api::types::{Endpoint, ObjectMeta, ServicePort, ServiceSpec, ServiceStatus};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    const NODE: &str = "n1";

    fn service(
        name: &str,
        cluster_ip: Option<&str>,
        ports: Vec<ServicePort>,
        endpoints: Vec<Endpoint>,
    ) -> Service {
        Service {
            metadata: ObjectMeta {
                name: name.into(),
                ..Default::default()
            },
            spec: ServiceSpec {
                selector: [("app".into(), name.into())].into_iter().collect(),
                ports,
            },
            status: ServiceStatus {
                cluster_ip: cluster_ip.map(String::from),
                endpoints,
            },
        }
    }

    fn port(port: u16, target_port: u16) -> ServicePort {
        ServicePort {
            name: "http".into(),
            port,
            target_port,
            protocol: Protocol::Tcp,
        }
    }

    fn endpoint(pod: &str, ip: &str, node: Option<&str>) -> Endpoint {
        Endpoint {
            pod: pod.into(),
            ip: ip.into(),
            node: node.map(String::from),
        }
    }

    #[test]
    fn desired_listeners_prefer_local_ready_endpoints() {
        let services = vec![
            service(
                "web",
                Some("10.96.0.1"),
                vec![port(80, 8080), port(443, 8443)],
                vec![
                    endpoint("web-1", "10.244.0.3", Some(NODE)),
                    endpoint("web-0", "10.244.0.2", Some(NODE)),
                    endpoint("web-2", "10.244.1.2", Some("n2")),
                    endpoint("web-3", "not-an-ip", Some(NODE)),
                ],
            ),
            // No cluster IP yet: ignored until the controller allocates.
            service("pending", None, vec![port(80, 80)], vec![]),
            // UDP is rejected by validation; the read side skips it too
            // rather than silently proxying TCP for it.
            service(
                "dns",
                Some("10.96.0.2"),
                vec![ServicePort {
                    protocol: Protocol::Udp,
                    ..port(53, 53)
                }],
                vec![endpoint("dns-0", "10.244.0.4", Some(NODE))],
            ),
        ];
        let desired = desired_listeners(NODE, &services);
        assert_eq!(desired.len(), 2, "{desired:?}");
        let http = &desired[&"10.96.0.1:80".parse::<SocketAddr>().unwrap()];
        assert_eq!(http.service, "web");
        // Same-Node preference: while local endpoints are ready the
        // remote one is not in rotation; the unparseable one is dropped.
        assert_eq!(
            http.endpoints,
            vec![
                "10.244.0.2:8080".parse::<SocketAddr>().unwrap(),
                "10.244.0.3:8080".parse::<SocketAddr>().unwrap(),
            ]
        );
        let https = &desired[&"10.96.0.1:443".parse::<SocketAddr>().unwrap()];
        assert_eq!(
            https.endpoints,
            vec![
                "10.244.0.2:8443".parse::<SocketAddr>().unwrap(),
                "10.244.0.3:8443".parse::<SocketAddr>().unwrap(),
            ]
        );
    }

    /// A backend that answers every connection with `name` and then
    /// echoes, so a test can tell which endpoint served it and keep the
    /// connection open across reconciles. `port` 0 picks a free one;
    /// two backends that must share a target port bind different
    /// loopback addresses (127.0.0.2 / 127.0.0.3) at the same port.
    async fn backend(ip: &str, port: u16, name: &'static str) -> SocketAddr {
        let listener = TcpListener::bind((ip, port)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    return;
                };
                tokio::spawn(async move {
                    let _ = stream.write_all(name.as_bytes()).await;
                    let mut buf = [0u8; 64];
                    while let Ok(n) = stream.read(&mut buf).await {
                        if n == 0 || stream.write_all(&buf[..n]).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        addr
    }

    /// A free loopback port to stand in for a cluster IP:port (the proxy
    /// binds 127.0.0.1 in tests; on a Node the /32 makes the cluster IP
    /// equally local).
    async fn free_port() -> u16 {
        TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    }

    fn web_service(listen_port: u16, endpoints: Vec<Endpoint>) -> Service {
        service(
            "web",
            Some("127.0.0.1"),
            vec![port(listen_port, 0)],
            endpoints,
        )
    }

    /// A Service on 127.0.0.1:`listen_port` whose endpoints are the
    /// given backends, all on this Node. A Service has one targetPort,
    /// so backends in one test share it by construction (different
    /// loopback addresses).
    fn service_to(listen_port: u16, backends: &[(&str, SocketAddr)]) -> Service {
        let on_node: Vec<(&str, SocketAddr, &str)> = backends
            .iter()
            .map(|(pod, addr)| (*pod, *addr, NODE))
            .collect();
        service_to_nodes(listen_port, &on_node)
    }

    /// Like [`service_to`], with each backend's Node named, for the
    /// cross-Node endpoint tests (fleetr#133).
    fn service_to_nodes(listen_port: u16, backends: &[(&str, SocketAddr, &str)]) -> Service {
        let target = backends
            .first()
            .map(|(_, addr, _)| addr.port())
            .unwrap_or(1);
        let endpoints = backends
            .iter()
            .map(|(pod, addr, node)| endpoint(pod, &addr.ip().to_string(), Some(node)))
            .collect();
        let mut svc = web_service(listen_port, endpoints);
        svc.spec.ports[0].target_port = target;
        svc
    }

    async fn fetch(addr: SocketAddr) -> String {
        let mut stream = tokio::time::timeout(Duration::from_secs(5), TcpStream::connect(addr))
            .await
            .expect("connect must not hang")
            .unwrap();
        let mut buf = [0u8; 16];
        let n = tokio::time::timeout(Duration::from_secs(5), stream.read(&mut buf))
            .await
            .expect("read must not hang")
            .unwrap();
        String::from_utf8_lossy(&buf[..n]).into_owned()
    }

    #[tokio::test]
    async fn round_robin_over_ready_endpoints_and_live_removal() {
        // Two backends on the same target port is impossible on one
        // loopback address, so bind them on 127.0.0.2 / 127.0.0.3.
        let a = backend("127.0.0.2", 0, "a").await;
        let b = backend("127.0.0.3", a.port(), "b").await;
        assert_eq!(a.port(), b.port(), "same target port by construction");
        let listen = free_port().await;
        let addr = SocketAddr::from(([127, 0, 0, 1], listen));
        let mut proxy = ServiceProxy::new();
        let mut rt = FakeRuntime::default();
        let both = service_to(listen, &[("web-0", a), ("web-1", b)]);
        proxy.reconcile(NODE, &[both], &mut rt).await;
        // Repeated connections alternate between the two endpoints.
        let mut seen = Vec::new();
        for _ in 0..4 {
            seen.push(fetch(addr).await);
        }
        assert_eq!(seen, vec!["a", "b", "a", "b"]);
        // Pod web-1 dies: the endpoint list shrinks, the listener stays,
        // and every connection now lands on the survivor.
        let survivor = service_to(listen, &[("web-0", a)]);
        proxy.reconcile(NODE, &[survivor], &mut rt).await;
        for _ in 0..3 {
            assert_eq!(fetch(addr).await, "a");
        }
        // Both gone: accept-and-close, a prompt EOF, never a hang.
        let empty = service_to(listen, &[]);
        proxy.reconcile(NODE, &[empty], &mut rt).await;
        assert_eq!(fetch(addr).await, "");
        // Service deleted: the listener closes and connects are refused.
        proxy.reconcile(NODE, &[], &mut rt).await;
        assert!(TcpStream::connect(addr).await.is_err());
        assert!(rt.service_addresses().is_empty());
    }

    #[test]
    fn desired_listeners_fall_back_to_remote_endpoints() {
        // No local endpoint ready: every ready endpoint cluster-wide is
        // in rotation, by Pod name, at the target port; an unparseable
        // remote IP is dropped, not dialled.
        let services = vec![service(
            "web",
            Some("10.96.0.1"),
            vec![port(80, 8080)],
            vec![
                endpoint("web-1", "10.244.1.3", Some("n2")),
                endpoint("web-0", "10.244.1.2", Some("n2")),
                endpoint("web-2", "10.244.2.2", Some("n3")),
                endpoint("web-3", "not-an-ip", Some("n2")),
            ],
        )];
        let desired = desired_listeners(NODE, &services);
        let http = &desired[&"10.96.0.1:80".parse::<SocketAddr>().unwrap()];
        assert_eq!(
            http.endpoints,
            vec![
                "10.244.1.2:8080".parse::<SocketAddr>().unwrap(),
                "10.244.1.3:8080".parse::<SocketAddr>().unwrap(),
                "10.244.2.2:8080".parse::<SocketAddr>().unwrap(),
            ]
        );
        // The same Service seen from n2 prefers its local endpoints.
        let desired = desired_listeners("n2", &services);
        let http = &desired[&"10.96.0.1:80".parse::<SocketAddr>().unwrap()];
        assert_eq!(
            http.endpoints,
            vec![
                "10.244.1.2:8080".parse::<SocketAddr>().unwrap(),
                "10.244.1.3:8080".parse::<SocketAddr>().unwrap(),
            ]
        );
    }

    #[tokio::test]
    async fn remote_endpoints_serve_when_none_is_local() {
        // Endpoints on two Nodes (fleetr#133 acceptance): each Node's
        // proxy prefers its local endpoint, so both Nodes' endpoints
        // receive traffic; when this Node's endpoint leaves readiness
        // (its Node died and the lease expired), the remote endpoint
        // takes over instead of connections being refused; when the
        // remote endpoint also leaves, refusal is prompt again.
        let a = backend("127.0.0.2", 0, "a").await;
        let b = backend("127.0.0.3", a.port(), "b").await;
        let both =
            |listen: u16| service_to_nodes(listen, &[("web-0", a, NODE), ("web-1", b, "n2")]);
        // This Node's proxy: local preference, every connection to a.
        let listen = free_port().await;
        let addr = SocketAddr::from(([127, 0, 0, 1], listen));
        let mut proxy = ServiceProxy::new();
        let mut rt = FakeRuntime::default();
        proxy.reconcile(NODE, &[both(listen)], &mut rt).await;
        for _ in 0..3 {
            assert_eq!(fetch(addr).await, "a");
        }
        // The other Node's proxy over the same Service prefers b, so
        // both endpoints serve. (A second cluster IP stands in for the
        // second Node's bridge /32.)
        let listen2 = free_port().await;
        let addr2 = SocketAddr::from(([127, 0, 0, 1], listen2));
        let mut proxy2 = ServiceProxy::new();
        let mut rt2 = FakeRuntime::default();
        proxy2.reconcile("n2", &[both(listen2)], &mut rt2).await;
        for _ in 0..3 {
            assert_eq!(fetch(addr2).await, "b");
        }
        // This Node's endpoint drops out of readiness: the remote
        // endpoint serves this Node's clients now.
        let remote_only = service_to_nodes(listen, &[("web-1", b, "n2")]);
        proxy.reconcile(NODE, &[remote_only], &mut rt).await;
        for _ in 0..3 {
            assert_eq!(fetch(addr).await, "b");
        }
        // The dead-Node endpoint leaving readiness stops its traffic:
        // with no ready endpoint anywhere, accept-and-close.
        let empty = service_to_nodes(listen, &[]);
        proxy.reconcile(NODE, &[empty], &mut rt).await;
        assert_eq!(fetch(addr).await, "");
    }

    #[tokio::test]
    async fn established_connection_survives_endpoint_removal() {
        let a = backend("127.0.0.1", 0, "a").await;
        let listen = free_port().await;
        let addr = SocketAddr::from(([127, 0, 0, 1], listen));
        let mut proxy = ServiceProxy::new();
        let mut rt = FakeRuntime::default();
        proxy
            .reconcile(NODE, &[service_to(listen, &[("web-0", a)])], &mut rt)
            .await;
        let mut stream = TcpStream::connect(addr).await.unwrap();
        let mut buf = [0u8; 16];
        let n = stream.read(&mut buf).await.unwrap();
        assert_eq!(&buf[..n], b"a");
        // The endpoint leaves rotation mid-connection: the established
        // connection keeps echoing, new ones are refused promptly.
        proxy
            .reconcile(NODE, &[service_to(listen, &[])], &mut rt)
            .await;
        stream.write_all(b"ping").await.unwrap();
        let n = tokio::time::timeout(Duration::from_secs(5), stream.read(&mut buf))
            .await
            .expect("established connection must not hang")
            .unwrap();
        assert_eq!(&buf[..n], b"ping");
        assert_eq!(fetch(addr).await, "");
    }

    #[tokio::test]
    async fn dead_endpoint_falls_through_to_the_survivor() {
        // web-0's Pod IP answers nothing (nothing listens on the target
        // port at 127.0.0.4); every connection must still reach web-1
        // instead of failing on the round-robin pick.
        let b = backend("127.0.0.5", 0, "b").await;
        let dead = SocketAddr::from(([127, 0, 0, 4], b.port()));
        let listen = free_port().await;
        let addr = SocketAddr::from(([127, 0, 0, 1], listen));
        let mut proxy = ServiceProxy::new();
        let mut rt = FakeRuntime::default();
        proxy
            .reconcile(
                NODE,
                &[service_to(listen, &[("web-0", dead), ("web-1", b)])],
                &mut rt,
            )
            .await;
        for _ in 0..4 {
            assert_eq!(fetch(addr).await, "b");
        }
    }

    #[tokio::test]
    async fn readded_cluster_ip_rebinds_the_listener() {
        let a = backend("127.0.0.1", 0, "a").await;
        let listen = free_port().await;
        let addr = SocketAddr::from(([127, 0, 0, 1], listen));
        let mut proxy = ServiceProxy::new();
        let mut rt = FakeRuntime::default();
        let svc = service_to(listen, &[("web-0", a)]);
        proxy
            .reconcile(NODE, std::slice::from_ref(&svc), &mut rt)
            .await;
        assert_eq!(fetch(addr).await, "a");
        let first_task = proxy.listeners[&addr].task.id();
        // Steady state: no rebind on an ordinary tick.
        proxy
            .reconcile(NODE, std::slice::from_ref(&svc), &mut rt)
            .await;
        assert_eq!(proxy.listeners[&addr].task.id(), first_task);
        // The bridge was recreated: the runtime reports the cluster IP
        // re-added, and the listener is closed and rebound, then serves.
        rt.sync_service_addresses(&BTreeSet::new()).unwrap();
        proxy.reconcile(NODE, &[svc], &mut rt).await;
        assert_ne!(proxy.listeners[&addr].task.id(), first_task);
        assert_eq!(fetch(addr).await, "a");
    }

    #[tokio::test]
    async fn bind_failure_is_retried_next_tick_not_fatal() {
        let a = backend("127.0.0.1", 0, "a").await;
        // Occupy the listen port so the proxy's bind fails.
        let occupier = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let listen = occupier.local_addr().unwrap().port();
        let addr = SocketAddr::from(([127, 0, 0, 1], listen));
        let mut proxy = ServiceProxy::new();
        let mut rt = FakeRuntime::default();
        let svc = service_to(listen, &[("web-0", a)]);
        proxy
            .reconcile(NODE, std::slice::from_ref(&svc), &mut rt)
            .await;
        assert!(!proxy.listeners.contains_key(&addr));
        // The port frees up: the next tick binds and serves.
        drop(occupier);
        proxy.reconcile(NODE, &[svc], &mut rt).await;
        assert_eq!(fetch(addr).await, "a");
    }

    /// A runtime whose address sync can be made to fail, as when the
    /// bridge is missing.
    #[derive(Default)]
    struct FailSyncRuntime {
        inner: FakeRuntime,
        fail: bool,
    }

    impl ContainerRuntime for FailSyncRuntime {
        fn sync_service_addresses(
            &mut self,
            cluster_ips: &BTreeSet<Ipv4Addr>,
        ) -> Result<BTreeSet<Ipv4Addr>, fleetr_agent::sync::RuntimeError> {
            if self.fail {
                Err(fleetr_agent::sync::RuntimeError::Other(
                    "bridge fleetr0 does not exist".into(),
                ))
            } else {
                self.inner.sync_service_addresses(cluster_ips)
            }
        }
        fn start(
            &mut self,
            key: &fleetr_agent::ContainerKey,
            spec: &fleetr_api::types::Container,
            host_network: bool,
        ) -> Result<(), fleetr_agent::sync::RuntimeError> {
            self.inner.start(key, spec, host_network)
        }
        fn stop(
            &mut self,
            key: &fleetr_agent::ContainerKey,
        ) -> Result<(), fleetr_agent::sync::RuntimeError> {
            self.inner.stop(key)
        }
        fn list(&self) -> Vec<fleetr_agent::RunningContainer> {
            self.inner.list()
        }
        fn take_output(
            &mut self,
            key: &fleetr_agent::ContainerKey,
        ) -> Result<Vec<u8>, fleetr_agent::sync::RuntimeError> {
            self.inner.take_output(key)
        }
    }

    #[tokio::test]
    async fn address_sync_failure_updates_endpoints_but_binds_nothing_new() {
        let a = backend("127.0.0.1", 0, "a").await;
        let listen = free_port().await;
        let addr = SocketAddr::from(([127, 0, 0, 1], listen));
        let mut proxy = ServiceProxy::new();
        let mut rt = FailSyncRuntime::default();
        proxy
            .reconcile(NODE, &[service_to(listen, &[("web-0", a)])], &mut rt)
            .await;
        assert_eq!(fetch(addr).await, "a");
        // Sync starts failing (bridge deleted): the endpoint removal
        // still lands on the existing listener, so clients are refused
        // promptly instead of forwarded to the dead Pod.
        rt.fail = true;
        proxy
            .reconcile(NODE, &[service_to(listen, &[])], &mut rt)
            .await;
        assert_eq!(fetch(addr).await, "");
        // A deleted Service's listener closes even while sync fails.
        proxy.reconcile(NODE, &[], &mut rt).await;
        assert!(TcpStream::connect(addr).await.is_err());
        // And nothing new binds until the sync succeeds again.
        proxy
            .reconcile(NODE, &[service_to(listen, &[("web-0", a)])], &mut rt)
            .await;
        assert!(TcpStream::connect(addr).await.is_err());
        rt.fail = false;
        proxy
            .reconcile(NODE, &[service_to(listen, &[("web-0", a)])], &mut rt)
            .await;
        assert_eq!(fetch(addr).await, "a");
    }
}
