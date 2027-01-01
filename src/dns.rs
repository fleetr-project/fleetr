//! The cluster DNS server: agent-local, bound to the bridge gateway
//! (fleetr#122, design in docs/networking.md, "DNS").
//!
//! Pods get `/etc/resolv.conf` injected at start pointing at the gateway
//! (`<slice>.1`, written by fleetr-runtime), with `search
//! svc.cluster.local`, so a bare Service name and
//! `<name>.svc.cluster.local` both resolve here to the Service's cluster
//! IP. The zone is the agent's live Service set, replaced on every tick
//! by [`ClusterDns::reconcile`]: a created Service resolves and a deleted
//! one stops resolving (NXDOMAIN) without restarting the listener. TTL
//! is 5 seconds, so a deleted Service also stops resolving from client
//! caches quickly.
//!
//! There is no upstream forwarding in this phase: external names get
//! NXDOMAIN too, because Pods have no NAT egress to dial them with.
//! A known name asked for a non-`A` type gets NOERROR with no answers
//! (NODATA), so a dual-stack resolver falls back to the `A` record
//! instead of treating the name as nonexistent. IPv4 only, like the
//! rest of Pod networking in this phase.
//!
//! The listener binds UDP and TCP on `gateway:53`, only once the agent
//! has ensured the bridge (the gateway address exists only then); while
//! the network is not ready or the lease is fenced the agent clears it,
//! and the next ready tick rebinds. Hypothesis: a UDP/TCP socket bound
//! to the gateway address receives again after the bridge is deleted and
//! recreated with the same address, so no rebind signal like the proxy's
//! cluster-IP re-add is needed; verify on a bridge-capable Node by
//! deleting `fleetr0` under a running agent and querying from a Pod
//! after the tick re-ensures it.

use fleetr_api::types::Service;
use std::collections::BTreeMap;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::{Arc, RwLock};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::task::JoinHandle;

/// Answer TTL: short, so a deleted Service stops resolving quickly even
/// from a client that caches (docs/networking.md).
const TTL_SECS: u32 = 5;

const TYPE_A: u16 = 1;
const TYPE_ANY: u16 = 255;
const CLASS_IN: u16 = 1;
const CLASS_ANY: u16 = 255;

const RCODE_NOERROR: u16 = 0;
const RCODE_FORMERR: u16 = 1;
const RCODE_NXDOMAIN: u16 = 3;
const RCODE_REFUSED: u16 = 5;

/// The zone this Node serves for `services`: Service name to cluster IP.
/// Pure. A Service without a cluster IP yet (the controller allocates
/// asynchronously) or with an unparseable one is absent, exactly as the
/// proxy ignores it: DNS must not hand out an address nothing listens on.
pub fn zone(services: &[Service]) -> BTreeMap<String, Ipv4Addr> {
    services
        .iter()
        .filter_map(|svc| {
            let ip = svc
                .status
                .cluster_ip
                .as_deref()
                .and_then(|ip| ip.parse::<Ipv4Addr>().ok())?;
            Some((svc.metadata.name.to_ascii_lowercase(), ip))
        })
        .collect()
}

/// The cluster IP for a queried name, or `None` for NXDOMAIN. Pure.
/// `<name>` and `<name>.svc.cluster.local` resolve (there are no
/// namespaces in the API today, so there is no `<name>.<namespace>`
/// form); case and a trailing dot are ignored, as DNS requires.
pub fn lookup(zone: &BTreeMap<String, Ipv4Addr>, name: &str) -> Option<Ipv4Addr> {
    let name = name.trim_end_matches('.').to_ascii_lowercase();
    let service = name.strip_suffix(".svc.cluster.local").unwrap_or(&name);
    if service.is_empty() || service.contains('.') {
        return None;
    }
    zone.get(service).copied()
}

/// Answer one DNS query message, or `None` to drop it (too short to
/// trust, a response rather than a query, a compressed or truncated
/// question: answering those would need guessing). Pure, so the wire
/// format is unit-tested without sockets.
pub fn respond(zone: &BTreeMap<String, Ipv4Addr>, query: &[u8]) -> Option<Vec<u8>> {
    if query.len() < 12 {
        return None;
    }
    let id = u16::from_be_bytes([query[0], query[1]]);
    let flags = u16::from_be_bytes([query[2], query[3]]);
    if flags & 0x8000 != 0 {
        return None; // QR set: this is a response, not a query.
    }
    let opcode = flags & 0x7800;
    let recursion_desired = flags & 0x0100;
    let header = |rcode: u16, questions: u16, answers: u16| {
        let mut out = Vec::with_capacity(12);
        out.extend_from_slice(&id.to_be_bytes());
        // QR + AA, opcode and RD copied, RA clear (no recursion here).
        out.extend_from_slice(
            &(0x8000 | 0x0400 | opcode | recursion_desired | rcode).to_be_bytes(),
        );
        out.extend_from_slice(&questions.to_be_bytes());
        out.extend_from_slice(&answers.to_be_bytes());
        out.extend_from_slice(&0u16.to_be_bytes()); // authority
        out.extend_from_slice(&0u16.to_be_bytes()); // additional
        out
    };
    if opcode != 0 {
        return Some(header(RCODE_FORMERR, 0, 0));
    }
    let qdcount = u16::from_be_bytes([query[4], query[5]]);
    if qdcount != 1 {
        return Some(header(RCODE_FORMERR, 0, 0));
    }
    // Parse the one question: labels, then qtype/qclass. Compression
    // pointers never appear in a question; one here is malformed.
    let mut labels: Vec<&[u8]> = Vec::new();
    let mut at = 12;
    loop {
        let len = *query.get(at)? as usize;
        if len == 0 {
            at += 1;
            break;
        }
        if len > 63 {
            return None;
        }
        let label = query.get(at + 1..at + 1 + len)?;
        labels.push(label);
        at += 1 + len;
        if at > 12 + 255 {
            return None;
        }
    }
    let qtype = u16::from_be_bytes([*query.get(at)?, *query.get(at + 1)?]);
    let qclass = u16::from_be_bytes([*query.get(at + 2)?, *query.get(at + 3)?]);
    let question_end = at + 4;
    if qclass != CLASS_IN && qclass != CLASS_ANY {
        let mut out = header(RCODE_REFUSED, 1, 0);
        out.extend_from_slice(&query[12..question_end]);
        return Some(out);
    }
    let name = labels
        .iter()
        .map(|label| std::str::from_utf8(label).unwrap_or(""))
        .collect::<Vec<_>>()
        .join(".");
    let found = lookup(zone, &name);
    let answer = match found {
        Some(ip) if qtype == TYPE_A || qtype == TYPE_ANY => Some(ip),
        _ => None,
    };
    let rcode = if found.is_some() {
        RCODE_NOERROR
    } else {
        RCODE_NXDOMAIN
    };
    let mut out = header(rcode, 1, u16::from(answer.is_some()));
    out.extend_from_slice(&query[12..question_end]);
    if let Some(ip) = answer {
        out.extend_from_slice(&[0xc0, 0x0c]); // name: pointer to the question
        out.extend_from_slice(&TYPE_A.to_be_bytes());
        out.extend_from_slice(&CLASS_IN.to_be_bytes());
        out.extend_from_slice(&TTL_SECS.to_be_bytes());
        out.extend_from_slice(&4u16.to_be_bytes());
        out.extend_from_slice(&ip.octets());
    }
    Some(out)
}

/// The agent's cluster DNS listener. Owned by the agent loop; reconciled
/// every tick with the live Service list, cleared on lease fencing,
/// network loss, and shutdown.
#[derive(Default)]
pub struct ClusterDns {
    zone: Arc<RwLock<BTreeMap<String, Ipv4Addr>>>,
    /// The address the caller last asked for (`gateway:53` in the
    /// agent; port 0 in tests) and the tasks serving it. A different
    /// requested address (a new slice) rebinds.
    bound: Option<(SocketAddr, SocketAddr, Vec<JoinHandle<()>>)>,
    /// Last bind failure (address and message), logged on change
    /// only, like the proxy's: the tick retries every few hundred
    /// milliseconds. Kept across `clear()` so a repeated identical
    /// failure stays one line until the error changes or a bind
    /// succeeds (fleetr#287).
    bind_error: Option<(SocketAddr, String)>,
}

impl ClusterDns {
    pub fn new() -> Self {
        Self::default()
    }

    /// The address actually bound (the requested port resolved), for
    /// tests and logs. `None` while unbound.
    pub fn bound_addr(&self) -> Option<SocketAddr> {
        self.bound.as_ref().map(|(_, actual, _)| *actual)
    }

    /// Close the listener (lease fenced, network lost, shutdown).
    /// Queries then time out or are refused by the kernel instead of
    /// being answered from stale Service state.
    pub fn clear(&mut self) {
        if let Some((_, _, tasks)) = self.bound.take() {
            for task in tasks {
                task.abort();
            }
        }
        // `bind_error` deliberately survives: `reconcile` clears
        // before every rebind attempt, and resetting it here made
        // the identical failure log again every tick (fleetr#287).
    }

    /// Record a bind failure; true when it should be logged (first
    /// failure, or the address/message changed since the last one).
    fn note_bind_failure(&mut self, addr: SocketAddr, message: String) -> bool {
        if self.bind_error.as_ref() == Some(&(addr, message.clone())) {
            return false;
        }
        self.bind_error = Some((addr, message));
        true
    }

    /// One reconcile pass: replace the zone with the live Service set
    /// (so creates and deletes take effect on the bound listener), then
    /// make the bound address exactly `addr` (`None` unbinds). Never
    /// fails the agent tick: a bind failure is logged on change and
    /// retried next tick, because Pods must keep running while DNS is
    /// broken.
    pub async fn reconcile(&mut self, addr: Option<SocketAddr>, services: &[Service]) {
        *self.zone.write().unwrap() = zone(services);
        let Some(addr) = addr else {
            self.clear();
            return;
        };
        if self
            .bound
            .as_ref()
            .is_some_and(|(asked, _, _)| *asked == addr)
        {
            return;
        }
        self.clear();
        match bind(addr, self.zone.clone()).await {
            Ok((actual, tasks)) => {
                if self.bind_error.take().is_some() {
                    eprintln!("fleetr agent: cluster DNS bound on {actual}");
                }
                self.bound = Some((addr, actual, tasks));
            }
            Err(e) => {
                let message = e.to_string();
                if self.note_bind_failure(addr, message.clone()) {
                    eprintln!(
                        "fleetr agent: cluster DNS cannot bind {addr}: {message}; \
                         retrying on the next tick"
                    );
                }
            }
        }
    }
}

/// Bind UDP and TCP on the same address and spawn both serve loops.
/// UDP first, so a requested port 0 resolves to one port both use; if
/// TCP then fails, the UDP socket drops with the error and the next
/// tick retries the pair, never half a DNS server.
async fn bind(
    addr: SocketAddr,
    zone: Arc<RwLock<BTreeMap<String, Ipv4Addr>>>,
) -> std::io::Result<(SocketAddr, Vec<JoinHandle<()>>)> {
    let udp = Arc::new(UdpSocket::bind(addr).await?);
    let actual = udp.local_addr()?;
    let tcp = TcpListener::bind(actual).await?;
    let tasks = vec![
        tokio::spawn(serve_udp(udp, zone.clone())),
        tokio::spawn(serve_tcp(tcp, zone)),
    ];
    Ok((actual, tasks))
}

async fn serve_udp(socket: Arc<UdpSocket>, zone: Arc<RwLock<BTreeMap<String, Ipv4Addr>>>) {
    let mut buf = vec![0u8; 4096];
    loop {
        match socket.recv_from(&mut buf).await {
            Ok((len, peer)) => {
                let answer = respond(&zone.read().unwrap(), &buf[..len]);
                if let Some(answer) = answer {
                    let socket = socket.clone();
                    tokio::spawn(async move {
                        let _ = socket.send_to(&answer, peer).await;
                    });
                }
            }
            Err(e) => {
                eprintln!("fleetr agent: cluster DNS UDP receive failed: {e}");
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
        }
    }
}

async fn serve_tcp(listener: TcpListener, zone: Arc<RwLock<BTreeMap<String, Ipv4Addr>>>) {
    loop {
        match listener.accept().await {
            Ok((stream, _peer)) => {
                tokio::spawn(serve_tcp_conn(stream, zone.clone()));
            }
            Err(e) => {
                eprintln!("fleetr agent: cluster DNS TCP accept failed: {e}");
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
        }
    }
}

/// One TCP connection: length-prefixed queries until the client closes.
/// A malformed message closes the connection; there is no resync in
/// DNS-over-TCP framing worth guessing at.
async fn serve_tcp_conn(mut stream: TcpStream, zone: Arc<RwLock<BTreeMap<String, Ipv4Addr>>>) {
    loop {
        let mut len = [0u8; 2];
        if stream.read_exact(&mut len).await.is_err() {
            return;
        }
        let mut query = vec![0u8; u16::from_be_bytes(len) as usize];
        if stream.read_exact(&mut query).await.is_err() {
            return;
        }
        let Some(answer) = respond(&zone.read().unwrap(), &query) else {
            return;
        };
        let Ok(answer_len) = u16::try_from(answer.len()) else {
            return;
        };
        if stream.write_all(&answer_len.to_be_bytes()).await.is_err()
            || stream.write_all(&answer).await.is_err()
        {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleetr_api::types::{ObjectMeta, ServiceSpec, ServiceStatus};

    fn service(name: &str, cluster_ip: Option<&str>) -> Service {
        Service {
            metadata: ObjectMeta {
                name: name.into(),
                ..Default::default()
            },
            spec: ServiceSpec::default(),
            status: ServiceStatus {
                cluster_ip: cluster_ip.map(String::from),
                endpoints: Vec::new(),
            },
        }
    }

    fn test_zone() -> BTreeMap<String, Ipv4Addr> {
        zone(&[
            service("web", Some("10.96.0.1")),
            service("db", Some("10.96.0.2")),
            // No cluster IP yet, and an unparseable one: both absent.
            service("pending", None),
            service("broken", Some("not-an-ip")),
        ])
    }

    #[test]
    fn lookup_resolves_bare_and_qualified_service_names_only() {
        let zone = test_zone();
        let web: Ipv4Addr = "10.96.0.1".parse().unwrap();
        assert_eq!(lookup(&zone, "web"), Some(web));
        assert_eq!(lookup(&zone, "web.svc.cluster.local"), Some(web));
        assert_eq!(lookup(&zone, "WEB.SVC.CLUSTER.LOCAL."), Some(web));
        assert_eq!(lookup(&zone, "db"), Some("10.96.0.2".parse().unwrap()));
        // Unknown, pending, external, and namespace-shaped names: none.
        assert_eq!(lookup(&zone, "nope"), None);
        assert_eq!(lookup(&zone, "pending"), None);
        assert_eq!(lookup(&zone, "example.com"), None);
        assert_eq!(lookup(&zone, "web.default"), None);
        assert_eq!(lookup(&zone, "web.svc"), None);
        assert_eq!(lookup(&zone, ""), None);
        assert_eq!(lookup(&zone, "svc.cluster.local"), None);
    }

    /// Build a one-question query like a stub resolver sends (RD set).
    fn query(id: u16, name: &str, qtype: u16) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&id.to_be_bytes());
        out.extend_from_slice(&0x0100u16.to_be_bytes()); // RD
        out.extend_from_slice(&1u16.to_be_bytes());
        out.extend_from_slice(&[0; 6]);
        for label in name.trim_end_matches('.').split('.') {
            out.push(label.len() as u8);
            out.extend_from_slice(label.as_bytes());
        }
        out.push(0);
        out.extend_from_slice(&qtype.to_be_bytes());
        out.extend_from_slice(&CLASS_IN.to_be_bytes());
        out
    }

    fn rcode(answer: &[u8]) -> u16 {
        u16::from_be_bytes([answer[2], answer[3]]) & 0x000f
    }

    fn answer_count(answer: &[u8]) -> u16 {
        u16::from_be_bytes([answer[6], answer[7]])
    }

    #[test]
    fn respond_answers_a_records_and_nxdomain() {
        let zone = test_zone();
        let answer = respond(&zone, &query(0x1234, "web.svc.cluster.local", TYPE_A)).unwrap();
        assert_eq!(&answer[0..2], &0x1234u16.to_be_bytes(), "id copied");
        assert_eq!(rcode(&answer), RCODE_NOERROR);
        assert_eq!(answer_count(&answer), 1);
        // Answer RR: name pointer, A, IN, TTL 5, 10.96.0.1.
        let rr = &answer[answer.len() - 16..];
        assert_eq!(&rr[0..2], &[0xc0, 0x0c]);
        assert_eq!(u16::from_be_bytes([rr[2], rr[3]]), TYPE_A);
        assert_eq!(u32::from_be_bytes([rr[6], rr[7], rr[8], rr[9]]), TTL_SECS);
        assert_eq!(&rr[12..16], &[10, 96, 0, 1]);
        // Bare name resolves the same (search domain is a client concern;
        // the server answers both forms).
        let bare = respond(&zone, &query(1, "web", TYPE_A)).unwrap();
        assert_eq!(answer_count(&bare), 1);
        // Unknown and external names: NXDOMAIN, no answers, fast.
        for name in ["nope", "example.com", "pending"] {
            let answer = respond(&zone, &query(2, name, TYPE_A)).unwrap();
            assert_eq!(rcode(&answer), RCODE_NXDOMAIN, "{name}");
            assert_eq!(answer_count(&answer), 0, "{name}");
        }
        // Known name, AAAA: NODATA (NOERROR, no answers), never NXDOMAIN,
        // so dual-stack resolvers use the A record.
        let aaaa = respond(&zone, &query(3, "web", 28)).unwrap();
        assert_eq!(rcode(&aaaa), RCODE_NOERROR);
        assert_eq!(answer_count(&aaaa), 0);
        // Malformed input is dropped, not answered with a guess.
        assert_eq!(respond(&zone, &[]), None);
        assert_eq!(respond(&zone, &query(4, "web", TYPE_A)[..14]), None);
        let mut response = query(5, "web", TYPE_A);
        response[2] |= 0x80; // QR: a response, not a query
        assert_eq!(respond(&zone, &response), None);
    }

    /// Whether unconnected UDP works in this environment at all. The
    /// dev VM's firewall rejects unconnected UDP sendto with EPERM
    /// (connected sockets pass), so a DNS server's replies cannot be
    /// exercised there; CI and real Nodes allow it. The wire format
    /// and TCP path are covered unconditionally, and this probe keeps
    /// the UDP assertions from silently passing where they cannot run:
    /// they run wherever the probe succeeds.
    async fn udp_available() -> bool {
        let Ok(a) = UdpSocket::bind("127.0.0.1:0").await else {
            return false;
        };
        let Ok(b) = UdpSocket::bind("127.0.0.1:0").await else {
            return false;
        };
        let Ok(addr) = a.local_addr() else {
            return false;
        };
        b.send_to(b"probe", addr).await.is_ok()
    }

    async fn udp_query(addr: SocketAddr, name: &str) -> Vec<u8> {
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        socket.send_to(&query(7, name, TYPE_A), addr).await.unwrap();
        let mut buf = vec![0u8; 2048];
        let (len, _) = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            socket.recv_from(&mut buf),
        )
        .await
        .expect("DNS answer must not hang")
        .unwrap();
        buf.truncate(len);
        buf
    }

    #[tokio::test]
    async fn server_answers_live_updates_and_deletes_over_udp_and_tcp() {
        let mut dns = ClusterDns::new();
        let asked: SocketAddr = "127.0.0.1:0".parse().unwrap();
        dns.reconcile(Some(asked), &[service("web", Some("10.96.0.1"))])
            .await;
        let addr = dns.bound_addr().expect("bound");
        let udp = udp_available().await;
        if udp {
            let answer = udp_query(addr, "web").await;
            assert_eq!(rcode(&answer), RCODE_NOERROR);
            assert_eq!(&answer[answer.len() - 4..], &[10, 96, 0, 1]);
        }
        // TCP on the same port answers too (truncated-UDP fallback path
        // real resolvers use).
        let mut stream = TcpStream::connect(addr).await.unwrap();
        let q = query(9, "web.svc.cluster.local", TYPE_A);
        stream
            .write_all(&(q.len() as u16).to_be_bytes())
            .await
            .unwrap();
        stream.write_all(&q).await.unwrap();
        let mut len = [0u8; 2];
        stream.read_exact(&mut len).await.unwrap();
        let mut answer = vec![0u8; u16::from_be_bytes(len) as usize];
        stream.read_exact(&mut answer).await.unwrap();
        assert_eq!(&answer[answer.len() - 4..], &[10, 96, 0, 1]);
        drop(stream);
        // Live update: web deleted, db created; same listener, new zone.
        dns.reconcile(Some(asked), &[service("db", Some("10.96.0.2"))])
            .await;
        assert_eq!(dns.bound_addr(), Some(addr), "no rebind on zone update");
        if udp {
            assert_eq!(rcode(&udp_query(addr, "web").await), RCODE_NXDOMAIN);
            let answer = udp_query(addr, "db").await;
            assert_eq!(&answer[answer.len() - 4..], &[10, 96, 0, 2]);
        }
        // Cleared (fenced / network lost): queries get no answer.
        dns.clear();
        assert_eq!(dns.bound_addr(), None);
        if udp {
            let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
            socket.send_to(&query(7, "db", TYPE_A), addr).await.unwrap();
            let mut buf = vec![0u8; 2048];
            assert!(
                tokio::time::timeout(
                    std::time::Duration::from_millis(300),
                    socket.recv_from(&mut buf)
                )
                .await
                .is_err(),
                "cleared DNS must not answer"
            );
        }
        // TCP refuses too once cleared.
        assert!(TcpStream::connect(addr).await.is_err());
    }

    #[tokio::test]
    async fn bind_failure_is_retried_next_tick_not_fatal() {
        // Occupy a UDP port so the DNS bind fails, free it, and check
        // the next tick binds and answers. The freed ephemeral port
        // is not reserved for us, though: parallel tests bind
        // ephemeral UDP and TCP ports throughout the suite, and
        // `bind` needs the same port for both protocols, so another
        // test can legitimately take the UDP port after the drop --
        // or the TCP port while the UDP occupier is still held --
        // and the retry bind then fails for a reason unrelated to
        // the retry logic (fleetr#174: 2 failures in 25 full-suite
        // runs). Retry the whole sequence on a fresh port when that
        // happens; a reconcile that never retries still fails every
        // attempt and trips the final assertion.
        let mut dns = ClusterDns::new();
        let mut bound = None;
        for _ in 0..50 {
            let occupier = UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let addr = occupier.local_addr().unwrap();
            dns.reconcile(Some(addr), &[service("web", Some("10.96.0.1"))])
                .await;
            assert_eq!(dns.bound_addr(), None, "occupied port must not bind");
            drop(occupier);
            dns.reconcile(Some(addr), &[service("web", Some("10.96.0.1"))])
                .await;
            if dns.bound_addr() == Some(addr) {
                bound = Some(addr);
                break;
            }
            assert_eq!(dns.bound_addr(), None, "failed retry stays unbound");
        }
        let addr = bound.expect("a retry on a fresh port must eventually bind");
        if udp_available().await {
            assert_eq!(rcode(&udp_query(addr, "web").await), RCODE_NOERROR);
        }
        dns.clear();
    }

    /// fleetr#287: a repeated identical bind failure logs once, even
    /// though `reconcile` clears before every attempt; a changed
    /// address or message logs again, and a successful bind (which
    /// takes `bind_error`) re-arms the log.
    #[test]
    fn repeated_identical_bind_failure_logs_once_across_clear() {
        let mut dns = ClusterDns::new();
        let addr: SocketAddr = "10.244.0.1:53".parse().unwrap();
        let msg = "Can't assign requested address (os error 49)".to_string();
        assert!(
            dns.note_bind_failure(addr, msg.clone()),
            "first failure logs"
        );
        dns.clear();
        assert!(
            !dns.note_bind_failure(addr, msg.clone()),
            "identical failure after clear stays quiet"
        );
        assert!(
            dns.note_bind_failure("10.244.1.1:53".parse().unwrap(), msg.clone()),
            "a new slice gateway is a new failure"
        );
        assert!(
            dns.note_bind_failure(
                "10.244.1.1:53".parse().unwrap(),
                "Permission denied (os error 13)".into()
            ),
            "a changed error logs again"
        );
        // A successful bind takes the error, so the next failure logs.
        assert!(dns.bind_error.take().is_some());
        assert!(dns.note_bind_failure(addr, msg));
    }
}
