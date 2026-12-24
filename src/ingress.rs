//! The Ingress controller: HTTP host/path routing to Services, in every
//! agent (fleetr#123, design in docs/networking.md, "Ingress").
//!
//! The agent listens on `0.0.0.0:--ingress-port` (default 8080, `0`
//! disables) and routes each request by `Host` header and path prefix to
//! the backend Service's cluster IP -- through the local Service proxy
//! ([`crate::proxy`]), so the same-Node endpoint rule applies: a backend
//! with no ready endpoint on this Node answers `503`, an unmatched
//! host/path `404`, and a backend that refuses or drops the connection
//! before answering `502`; none of them hangs. HTTP only: no TLS
//! termination, HTTP/2, or websockets beyond plain proxying in this phase.
//!
//! [`IngressController::reconcile`] runs on the agent tick with the live
//! Ingress and Service lists and swaps the routing snapshot in place, so
//! rule updates take effect on the next request without rebinding the
//! listener or dropping established connections (each connection is its
//! own task). While the lease is fenced or the Pod network is not ready
//! the agent clears the controller, like the proxy and DNS, so a
//! partitioned or unaddressed Node stops answering from stale state.
//!
//! shortcut: request paths are matched raw, without percent-decoding, and
//! a rule path is a literal prefix; revisit if a workload routes on
//! encoded paths. shortcut: the proxied connection has no idle timeout,
//! so a backend that neither answers nor closes after the first byte
//! holds the client until one side gives up; the connect and
//! first-response waits are bounded, which covers the dead-backend cases
//! the design names.

use fleetr_api::types::{Ingress, IngressRule, Protocol, Service};
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

/// Largest request head (request line + headers) accepted; a larger head
/// is answered `431` instead of buffering without bound.
const MAX_HEAD: usize = 64 * 1024;
/// How long a client may take to send its request head.
const HEAD_TIMEOUT: Duration = Duration::from_secs(10);
/// How long one backend connect may take (the proxy's bound, for the
/// same stale-endpoint reason).
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// How long the backend may take to produce its first response byte
/// before the client is answered `502` instead of hanging.
const FIRST_BYTE_TIMEOUT: Duration = Duration::from_secs(10);

/// The live routing state one connection reads, swapped whole by each
/// reconcile so a request never sees half an update.
#[derive(Debug, Default, Clone)]
struct Snapshot {
    node: String,
    ingresses: Vec<Ingress>,
    services: Vec<Service>,
}

/// The agent's Ingress listener. Owned by the agent loop; reconciled
/// every tick, cleared on lease fencing, network loss, and shutdown.
pub struct IngressController {
    /// Address to bind, or `None` when disabled (`--ingress-port 0`).
    bind: Option<SocketAddr>,
    state: Arc<RwLock<Snapshot>>,
    task: Option<JoinHandle<()>>,
    bound: Option<SocketAddr>,
    /// Last bind failure, logged on change only (the tick retries).
    bind_error: Option<String>,
}

impl IngressController {
    /// A controller binding `bind` (`None` disables Ingress entirely).
    pub fn new(bind: Option<SocketAddr>) -> Self {
        IngressController {
            bind,
            state: Arc::new(RwLock::new(Snapshot::default())),
            task: None,
            bound: None,
            bind_error: None,
        }
    }

    /// The address the listener is bound to, once bound.
    pub fn bound_addr(&self) -> Option<SocketAddr> {
        self.bound
    }

    /// Close the listener and forget the routing snapshot (lease fenced,
    /// network lost, shutdown). Established connections are separate
    /// tasks and finish on their own; new connections are refused by the
    /// kernel. The next reconcile rebinds.
    pub fn clear(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
        self.bound = None;
        *self.state.write().unwrap() = Snapshot::default();
    }

    /// One reconcile pass over the live Ingress and Service lists: swap
    /// the snapshot, and bind the listener if it is not bound yet. Never
    /// fails the agent tick: a bind failure is logged on change and
    /// retried next tick, because Pods must keep running while the
    /// Ingress port is taken.
    pub async fn reconcile(&mut self, node: &str, ingresses: &[Ingress], services: &[Service]) {
        *self.state.write().unwrap() = Snapshot {
            node: node.to_string(),
            ingresses: ingresses.to_vec(),
            services: services.to_vec(),
        };
        let Some(bind) = self.bind else {
            return;
        };
        if self.task.is_some() {
            return;
        }
        match TcpListener::bind(bind).await {
            Ok(listener) => {
                self.bound = listener.local_addr().ok();
                if self.bind_error.take().is_some() {
                    eprintln!("fleetr agent: Ingress listener bound on {bind}");
                }
                let state = self.state.clone();
                self.task = Some(tokio::spawn(accept_loop(listener, state)));
            }
            Err(e) => {
                let message = e.to_string();
                if self.bind_error.as_deref() != Some(&message) {
                    eprintln!(
                        "fleetr agent: Ingress cannot bind {bind}: {message}; \
                         retrying on the next tick"
                    );
                    self.bind_error = Some(message);
                }
            }
        }
    }
}

/// The best rule for `host` + `path` across every Ingress: an exact host
/// beats an any-host (empty) rule, then the longest path prefix wins.
/// Ties break by Ingress name, then rule order, so routing is
/// deterministic whatever order the lists arrived in. Pure.
pub fn route<'a>(
    ingresses: &'a [Ingress],
    host: &str,
    path: &str,
) -> Option<(&'a Ingress, &'a IngressRule)> {
    let mut best: Option<((bool, usize), &Ingress, &IngressRule)> = None;
    for ing in ingresses {
        for rule in &ing.spec.rules {
            if !rule.matches(host, path) {
                continue;
            }
            let score = (!rule.host.is_empty(), rule.path.len());
            let better = match &best {
                None => true,
                Some((best_score, best_ing, _)) => {
                    score > *best_score
                        || (score == *best_score && ing.metadata.name < best_ing.metadata.name)
                }
            };
            if better {
                best = Some((score, ing, rule));
            }
        }
    }
    best.map(|(_, ing, rule)| (ing, rule))
}

/// Where a matched rule dials: the backend Service's cluster IP and the
/// rule's backend port (through the local proxy), or why it cannot --
/// every `Err` is a visible `503`, never a hang. The endpoint check
/// mirrors the proxy's same-Node rule so the common dead-backend case
/// (Pod killed, endpoint removed) answers `503` deterministically
/// instead of depending on how the proxy closes. Pure.
pub fn backend(node: &str, services: &[Service], rule: &IngressRule) -> Result<SocketAddr, String> {
    let svc = services
        .iter()
        .find(|s| s.metadata.name == rule.backend_service)
        .ok_or_else(|| format!("backend Service {} does not exist", rule.backend_service))?;
    let cluster_ip = svc
        .status
        .cluster_ip
        .as_deref()
        .and_then(|ip| ip.parse::<Ipv4Addr>().ok())
        .ok_or_else(|| {
            format!(
                "backend Service {} has no cluster IP yet",
                rule.backend_service
            )
        })?;
    if !svc
        .spec
        .ports
        .iter()
        .any(|p| p.protocol == Protocol::Tcp && p.port == rule.backend_port)
    {
        return Err(format!(
            "backend Service {} does not serve TCP port {}",
            rule.backend_service, rule.backend_port
        ));
    }
    if !svc
        .status
        .endpoints
        .iter()
        .any(|ep| ep.node.as_deref() == Some(node))
    {
        return Err(format!(
            "backend Service {} has no ready endpoint on this Node",
            rule.backend_service
        ));
    }
    Ok(SocketAddr::from((cluster_ip, rule.backend_port)))
}

/// Accept connections forever, handling each in its own task so a slow
/// backend never blocks the next accept and established connections
/// survive rule updates and listener clears.
async fn accept_loop(listener: TcpListener, state: Arc<RwLock<Snapshot>>) {
    loop {
        match listener.accept().await {
            Ok((client, _peer)) => {
                let state = state.clone();
                tokio::spawn(async move { handle(client, &state).await });
            }
            Err(e) => {
                // Transient (e.g. EMFILE under a connection burst): keep
                // the listener, back off briefly instead of spinning.
                eprintln!("fleetr agent: Ingress accept failed: {e}");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
}

/// A parsed request head: everything routing and forwarding need.
struct Request {
    /// Request line as sent, e.g. `GET /api HTTP/1.1`.
    line: String,
    /// Header lines as sent, without the request line or final blank.
    headers: Vec<String>,
    /// `Host` header without any port (empty when absent).
    host: String,
    /// Path without query string.
    path: String,
}

/// Whether `head` contains a bare CR or bare LF (one not part of a
/// CRLF pair). Such a head is rejected outright: a backend that splits
/// on bare LF would see headers (e.g. a second `Host`) the router
/// never saw, so the forwarded head must parse identically there.
/// A trailing CR is not bare yet -- its LF may arrive in the next read.
fn has_bare_cr_or_lf(head: &[u8]) -> bool {
    head.iter().enumerate().any(|(i, &b)| match b {
        b'\n' => i == 0 || head[i - 1] != b'\r',
        b'\r' => i + 1 < head.len() && head[i + 1] != b'\n',
        _ => false,
    })
}

/// RFC 9110 `token`: a header name must be non-empty and consist only
/// of `tchar`s, so `Host : x` (space before the colon) is malformed
/// rather than a header a lenient backend might still read as `Host`.
fn is_token(name: &str) -> bool {
    !name.is_empty()
        && name.bytes().all(|b| {
            b.is_ascii_alphanumeric()
                || matches!(
                    b,
                    b'!' | b'#'
                        | b'$'
                        | b'%'
                        | b'&'
                        | b'\''
                        | b'*'
                        | b'+'
                        | b'-'
                        | b'.'
                        | b'^'
                        | b'_'
                        | b'`'
                        | b'|'
                        | b'~'
                )
        })
}

/// Parse a request head (ending at the blank line). `Err(status)` is the
/// HTTP status to answer: 400 for a malformed request.
fn parse_head(head: &[u8]) -> Result<Request, u16> {
    if has_bare_cr_or_lf(head) {
        return Err(400);
    }
    let text = std::str::from_utf8(head).map_err(|_| 400u16)?;
    let mut lines = text.split("\r\n");
    let line = lines.next().ok_or(400u16)?.to_string();
    let mut parts = line.split(' ');
    let method = parts.next().filter(|m| is_token(m)).ok_or(400u16)?;
    let target = parts.next().filter(|t| !t.is_empty()).ok_or(400u16)?;
    let version = parts.next().ok_or(400u16)?;
    if parts.next().is_some() || !version.starts_with("HTTP/") {
        return Err(400);
    }
    // Origin-form (`/path?query`) or absolute-form (`http://host/path`);
    // asterisk-form (`*`) has no path to route. An absolute-form target
    // is rewritten to origin-form for forwarding, and its authority
    // must agree with the `Host` header (checked below), so routing
    // and the backend can never disagree about the authority.
    let absolute = ["http://", "https://"].into_iter().find_map(|scheme| {
        target
            .get(..scheme.len())
            .filter(|prefix| prefix.eq_ignore_ascii_case(scheme))
            .map(|_| &target[scheme.len()..])
    });
    let (authority, origin_target) = match absolute {
        Some(rest) => {
            let end = rest.find(['/', '?']).unwrap_or(rest.len());
            let authority = &rest[..end];
            // Drop any userinfo; what remains is host[:port].
            let authority = authority.rsplit('@').next().unwrap_or("");
            if authority.is_empty() {
                return Err(400);
            }
            let origin = if end < rest.len() && rest.as_bytes()[end] == b'/' {
                rest[end..].to_string()
            } else if end < rest.len() {
                // `http://host?query`: origin-form is `/?query`.
                format!("/{}", &rest[end..])
            } else {
                "/".to_string()
            };
            (Some(authority.to_string()), origin)
        }
        None if target.starts_with('/') => (None, target.to_string()),
        None => return Err(400),
    };
    parse_head_rewritten(method, &origin_target, version, lines, authority.as_deref())
}

/// The header half of [`parse_head`], once the request target is in
/// origin-form. `authority` is the absolute-form authority, if any.
fn parse_head_rewritten<'a>(
    method: &str,
    origin_target: &str,
    version: &str,
    lines: impl Iterator<Item = &'a str>,
    authority: Option<&str>,
) -> Result<Request, u16> {
    let path = origin_target.split('?').next().unwrap_or("/").to_string();
    let mut headers = Vec::new();
    let mut host: Option<String> = None;
    for header in lines {
        if header.is_empty() {
            break;
        }
        let (name, value) = header.split_once(':').ok_or(400u16)?;
        if !is_token(name) {
            return Err(400);
        }
        // No control bytes in a header value (HTAB and obs-text aside):
        // they are exactly what a backend might parse differently.
        if value.bytes().any(|b| (b < 0x20 && b != b'\t') || b == 0x7f) {
            return Err(400);
        }
        if name.eq_ignore_ascii_case("host") {
            // RFC 9112: a server MUST reject a request with more than
            // one Host header, rather than routing by one and
            // forwarding both.
            if host.is_some() {
                return Err(400);
            }
            let value = value.trim();
            if value.is_empty() || value.bytes().any(|b| b.is_ascii_whitespace()) {
                return Err(400);
            }
            host = Some(strip_port(value));
        }
        headers.push(header.to_string());
    }
    let host = host.unwrap_or_default();
    if let Some(authority) = authority {
        if !host.is_empty() && !strip_port(authority).eq_ignore_ascii_case(&host) {
            return Err(400);
        }
    }
    Ok(Request {
        line: format!("{method} {origin_target} {version}"),
        headers,
        host,
        path,
    })
}

/// `example.com:8080` -> `example.com`; a bracketed IPv6 literal keeps
/// its brackets (it matches no hostname rule, only any-host rules).
fn strip_port(host: &str) -> String {
    if let Some(rest) = host.strip_prefix('[') {
        return match rest.split_once(']') {
            Some((addr, _)) => format!("[{addr}]"),
            None => host.to_string(),
        };
    }
    match host.rsplit_once(':') {
        Some((name, port)) if !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit()) => {
            name.to_string()
        }
        _ => host.to_string(),
    }
}

/// Answer a plain-text error; the caller closes the connection.
async fn respond_error(
    client: &mut (impl AsyncWriteExt + Unpin),
    status: u16,
    reason: &str,
    detail: &str,
) {
    let body = format!("{status} {reason}: {detail}\n");
    let response = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: text/plain\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = client.write_all(response.as_bytes()).await;
}

/// Handle one connection: read the head, route it, and proxy to the
/// backend cluster IP. The request head is forwarded with
/// `Connection: close` (hop-by-hop headers dropped) and the rest of the
/// connection is a byte copy both ways, so bodies -- Content-Length or
/// chunked -- and `Expect: 100-continue` pass through untouched.
async fn handle(mut client: TcpStream, state: &RwLock<Snapshot>) {
    // Read until the blank line ending the head, keeping any body bytes
    // that arrived with it for forwarding.
    let mut buf = Vec::new();
    let head_end = loop {
        if let Some(i) = find(&buf, b"\r\n\r\n") {
            break i + 4;
        }
        if buf.len() > MAX_HEAD {
            respond_error(
                &mut client,
                431,
                "Request Header Fields Too Large",
                "head too large",
            )
            .await;
            return;
        }
        // No CRLFCRLF yet, so everything buffered is head: a bare CR
        // or LF in it is malformed now, not after the head timeout
        // (an LF-only head would otherwise never terminate).
        if has_bare_cr_or_lf(&buf) {
            respond_error(&mut client, 400, "Bad Request", "malformed request head").await;
            return;
        }
        let mut chunk = [0u8; 4096];
        match tokio::time::timeout(HEAD_TIMEOUT, client.read(&mut chunk)).await {
            Ok(Ok(0)) => return, // client went away mid-head
            Ok(Ok(n)) => buf.extend_from_slice(&chunk[..n]),
            Ok(Err(_)) | Err(_) => return,
        }
    };
    let request = match parse_head(&buf[..head_end]) {
        Ok(r) => r,
        Err(status) => {
            respond_error(&mut client, status, "Bad Request", "malformed request head").await;
            return;
        }
    };
    let snapshot = state.read().unwrap().clone();
    let Some((ingress, rule)) = route(&snapshot.ingresses, &request.host, &request.path) else {
        respond_error(
            &mut client,
            404,
            "Not Found",
            &format!(
                "no Ingress rule for host {:?} path {:?}",
                request.host, request.path
            ),
        )
        .await;
        return;
    };
    let addr = match backend(&snapshot.node, &snapshot.services, rule) {
        Ok(addr) => addr,
        Err(why) => {
            eprintln!(
                "fleetr agent: Ingress {} rule {}{} -> {}:{}: {why}",
                ingress.metadata.name,
                rule.host,
                rule.path,
                rule.backend_service,
                rule.backend_port
            );
            respond_error(&mut client, 503, "Service Unavailable", &why).await;
            return;
        }
    };
    let mut upstream = match tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(addr)).await {
        Ok(Ok(stream)) => stream,
        Ok(Err(e)) => {
            respond_error(
                &mut client,
                502,
                "Bad Gateway",
                &format!("backend {} at {addr} refused: {e}", rule.backend_service),
            )
            .await;
            return;
        }
        Err(_) => {
            respond_error(
                &mut client,
                502,
                "Bad Gateway",
                &format!(
                    "backend {} at {addr} connect timed out",
                    rule.backend_service
                ),
            )
            .await;
            return;
        }
    };
    // Forward the head: original request line and headers minus the
    // hop-by-hop ones, plus Connection: close so the backend ends the
    // response by closing and the copy below terminates.
    let mut head = format!("{}\r\n", request.line);
    for header in &request.headers {
        let name = header.split(':').next().unwrap_or("");
        if name.eq_ignore_ascii_case("connection")
            || name.eq_ignore_ascii_case("proxy-connection")
            || name.eq_ignore_ascii_case("keep-alive")
        {
            continue;
        }
        head.push_str(header);
        head.push_str("\r\n");
    }
    head.push_str("Connection: close\r\n\r\n");
    if upstream.write_all(head.as_bytes()).await.is_err()
        || upstream.write_all(&buf[head_end..]).await.is_err()
    {
        respond_error(
            &mut client,
            502,
            "Bad Gateway",
            "backend dropped the request",
        )
        .await;
        return;
    }
    // Stream the rest both ways. The client-to-backend direction runs in
    // its own task so the first backend byte can be awaited here: a
    // backend that accepts (through the proxy) and then drops without
    // answering -- a Pod that died before its endpoint was removed --
    // is a visible 502, not an empty reply.
    let (mut client_read, mut client_write) = client.into_split();
    let (mut upstream_read, mut upstream_write) = upstream.into_split();
    let upload = tokio::spawn(async move {
        let _ = tokio::io::copy(&mut client_read, &mut upstream_write).await;
        let _ = upstream_write.shutdown().await;
    });
    let mut first = [0u8; 8192];
    match tokio::time::timeout(FIRST_BYTE_TIMEOUT, upstream_read.read(&mut first)).await {
        Ok(Ok(n)) if n > 0 => {
            if client_write.write_all(&first[..n]).await.is_ok() {
                let _ = tokio::io::copy(&mut upstream_read, &mut client_write).await;
            }
        }
        _ => {
            respond_error(
                &mut client_write,
                502,
                "Bad Gateway",
                &format!("backend {} closed without answering", rule.backend_service),
            )
            .await;
            let _ = client_write.shutdown().await;
            upload.abort();
            return;
        }
    }
    let _ = client_write.shutdown().await;
    upload.abort();
}

/// First index of `needle` in `haystack`.
fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleetr_api::types::{
        Endpoint, IngressSpec, ObjectMeta, ServicePort, ServiceSpec, ServiceStatus,
    };

    const NODE: &str = "n1";

    fn rule(host: &str, path: &str, backend: &str, port: u16) -> IngressRule {
        IngressRule {
            host: host.into(),
            path: path.into(),
            backend_service: backend.into(),
            backend_port: port,
        }
    }

    fn ingress(name: &str, rules: Vec<IngressRule>) -> Ingress {
        Ingress {
            metadata: ObjectMeta {
                name: name.into(),
                ..Default::default()
            },
            spec: IngressSpec { rules },
        }
    }

    fn service(
        name: &str,
        cluster_ip: Option<&str>,
        port: u16,
        endpoints: Vec<Endpoint>,
    ) -> Service {
        Service {
            metadata: ObjectMeta {
                name: name.into(),
                ..Default::default()
            },
            spec: ServiceSpec {
                selector: [("app".into(), name.into())].into_iter().collect(),
                ports: vec![ServicePort {
                    name: "http".into(),
                    port,
                    target_port: 8080,
                    protocol: Protocol::Tcp,
                }],
            },
            status: ServiceStatus {
                cluster_ip: cluster_ip.map(String::from),
                endpoints,
            },
        }
    }

    fn endpoint(pod: &str, node: Option<&str>) -> Endpoint {
        Endpoint {
            pod: pod.into(),
            ip: "10.244.0.2".into(),
            node: node.map(String::from),
        }
    }

    #[test]
    fn route_prefers_exact_host_then_longest_path() {
        let ingresses = vec![
            ingress("any", vec![rule("", "/", "any-backend", 80)]),
            ingress(
                "shop",
                vec![
                    rule("shop.example.com", "/", "web", 80),
                    rule("shop.example.com", "/api", "api", 8080),
                ],
            ),
        ];
        let backend_of = |host: &str, path: &str| {
            route(&ingresses, host, path).map(|(_, r)| r.backend_service.as_str())
        };
        assert_eq!(backend_of("shop.example.com", "/"), Some("web"));
        assert_eq!(backend_of("shop.example.com", "/api/users"), Some("api"));
        // Element boundary, and an unknown host falls to the any-host rule.
        assert_eq!(backend_of("shop.example.com", "/apix"), Some("web"));
        assert_eq!(backend_of("other.example.com", "/api"), Some("any-backend"));
        assert_eq!(backend_of("", "/"), Some("any-backend"));
        // Without the any-host rule an unknown host matches nothing (404).
        assert_eq!(route(&ingresses[1..], "other.example.com", "/"), None);
        // Exact host wins over any-host even with a shorter path.
        let ingresses = vec![
            ingress("any", vec![rule("", "/api", "any-backend", 80)]),
            ingress("shop", vec![rule("shop.example.com", "/", "web", 80)]),
        ];
        assert_eq!(
            route(&ingresses, "shop.example.com", "/api").map(|(_, r)| r.backend_service.as_str()),
            Some("web")
        );
    }

    #[test]
    fn backend_resolution_names_each_503_cause() {
        let rule = rule("shop.example.com", "/", "web", 80);
        let ready = service(
            "web",
            Some("10.96.0.1"),
            80,
            vec![endpoint("web-0", Some(NODE))],
        );
        assert_eq!(
            backend(NODE, std::slice::from_ref(&ready), &rule).unwrap(),
            "10.96.0.1:80".parse::<SocketAddr>().unwrap()
        );
        assert!(backend(NODE, &[], &rule)
            .unwrap_err()
            .contains("does not exist"));
        let pending = service("web", None, 80, vec![endpoint("web-0", Some(NODE))]);
        assert!(backend(NODE, &[pending], &rule)
            .unwrap_err()
            .contains("no cluster IP"));
        let wrong_port = service(
            "web",
            Some("10.96.0.1"),
            443,
            vec![endpoint("web-0", Some(NODE))],
        );
        assert!(backend(NODE, &[wrong_port], &rule)
            .unwrap_err()
            .contains("does not serve TCP port 80"));
        // Ready endpoints only on another Node: the same-Node rule.
        let remote = service(
            "web",
            Some("10.96.0.1"),
            80,
            vec![endpoint("web-0", Some("n2"))],
        );
        assert!(backend(NODE, &[remote], &rule)
            .unwrap_err()
            .contains("no ready endpoint on this Node"));
        let none = service("web", Some("10.96.0.1"), 80, vec![]);
        assert!(backend(NODE, &[none], &rule)
            .unwrap_err()
            .contains("no ready endpoint"));
    }

    #[test]
    fn parse_head_extracts_host_and_path() {
        let req = parse_head(
            b"GET /api/users?active=1 HTTP/1.1\r\nHost: Shop.Example.com:8080\r\nAccept: */*\r\n\r\n",
        )
        .unwrap();
        assert_eq!(req.host, "Shop.Example.com");
        assert_eq!(req.path, "/api/users");
        let req = parse_head(b"GET http://shop.example.com/api HTTP/1.1\r\n\r\n").unwrap();
        assert_eq!(req.path, "/api");
        assert_eq!(req.host, "");
        // Absolute-form is forwarded rewritten to origin-form.
        assert_eq!(req.line, "GET /api HTTP/1.1");
        assert_eq!(parse_head(b"garbage\r\n\r\n").err(), Some(400));
        assert_eq!(parse_head(b"OPTIONS * HTTP/1.1\r\n\r\n").err(), Some(400));
        assert_eq!(strip_port("[::1]:8080"), "[::1]");
        assert_eq!(strip_port("example.com"), "example.com");
    }

    #[test]
    fn parse_head_rejects_smuggling_shaped_heads() {
        // Duplicate Host: routed by one, both forwarded, before the fix.
        assert_eq!(
            parse_head(
                b"GET / HTTP/1.1\r\nHost: shop.example.com\r\nHost: other.example.com\r\n\r\n"
            )
            .err(),
            Some(400)
        );
        // Bare LF inside a header value: a backend splitting on LF
        // would see a second Host the router never saw.
        assert_eq!(
            parse_head(b"GET / HTTP/1.1\r\nHost: shop.example.com\r\nX-Test: a\nHost: other.example.com\r\n\r\n")
                .err(),
            Some(400)
        );
        // Bare CR, and an LF-only head.
        assert_eq!(
            parse_head(b"GET / HTTP/1.1\r\nHost: shop.example.com\rX-Test: a\r\n\r\n").err(),
            Some(400)
        );
        assert_eq!(
            parse_head(b"GET / HTTP/1.1\nHost: shop.example.com\n\n").err(),
            Some(400)
        );
        // Space before the colon, obs-fold, and other non-token names
        // must be 400, not forwarded for a lenient backend to read.
        for head in [
            &b"GET / HTTP/1.1\r\nHost : shop.example.com\r\n\r\n"[..],
            b"GET / HTTP/1.1\r\nHost: shop.example.com\r\n folded\r\n\r\n",
            b"GET / HTTP/1.1\r\nHo st: shop.example.com\r\n\r\n",
            b"GET / HTTP/1.1\r\n: shop.example.com\r\n\r\n",
            b"GET / HTTP/1.1\r\nHost:\r\n\r\n",
            b"GET / HTTP/1.1\r\nHost: shop example.com\r\n\r\n",
        ] {
            assert_eq!(parse_head(head).err(), Some(400), "{head:?}");
        }
        // Absolute-form authority disagreeing with Host: reject, so
        // routing and the backend cannot disagree about the authority.
        assert_eq!(
            parse_head(
                b"GET http://other.example.com/api HTTP/1.1\r\nHost: shop.example.com\r\n\r\n"
            )
            .err(),
            Some(400)
        );
        // Agreeing authority (port and case aside) routes, and the
        // forwarded line is origin-form.
        let req = parse_head(
            b"GET http://Shop.Example.com:8080/api?x=1 HTTP/1.1\r\nHost: shop.example.com\r\n\r\n",
        )
        .unwrap();
        assert_eq!(req.line, "GET /api?x=1 HTTP/1.1");
        assert_eq!(req.path, "/api");
        assert_eq!(req.host, "shop.example.com");
        // A well-formed head with token punctuation still parses.
        let req = parse_head(b"GET / HTTP/1.1\r\nHost: shop.example.com\r\nX-Test_1: a\tb\r\n\r\n")
            .unwrap();
        assert_eq!(req.headers.len(), 2);
    }

    /// A one-shot HTTP backend answering `body` and echoing the request
    /// path and body it received, so forwarding is observable.
    async fn backend_server(name: &'static str) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    return;
                };
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut chunk = [0u8; 4096];
                    // Read the head, then any Content-Length body.
                    let head_end = loop {
                        if let Some(i) = find(&buf, b"\r\n\r\n") {
                            break i + 4;
                        }
                        match stream.read(&mut chunk).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&chunk[..n]),
                        }
                    };
                    let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
                    let content_length: usize = head
                        .lines()
                        .find_map(|l| {
                            l.to_ascii_lowercase()
                                .strip_prefix("content-length:")
                                .and_then(|v| v.trim().parse().ok())
                        })
                        .unwrap_or(0);
                    while buf.len() - head_end < content_length {
                        match stream.read(&mut chunk).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&chunk[..n]),
                        }
                    }
                    let path = head.split_whitespace().nth(1).unwrap_or("?").to_string();
                    let request_body =
                        String::from_utf8_lossy(&buf[head_end..head_end + content_length])
                            .to_string();
                    let body = format!("{name} {path} {request_body}");
                    let response = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = stream.write_all(response.as_bytes()).await;
                    let _ = stream.shutdown().await;
                });
            }
        });
        addr
    }

    async fn request(addr: SocketAddr, raw: &str) -> String {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(raw.as_bytes()).await.unwrap();
        let mut out = String::new();
        tokio::time::timeout(Duration::from_secs(5), stream.read_to_string(&mut out))
            .await
            .expect("response must not hang")
            .unwrap();
        out
    }

    #[tokio::test]
    async fn two_services_behind_one_ingress_route_by_host_and_path() {
        let web_addr = backend_server("web").await;
        let api_addr = backend_server("api").await;
        // The cluster IPs are loopback here; in a cluster the proxy
        // listens on them. Backend ports are the Services' ports.
        let services = vec![
            service(
                "web",
                Some("127.0.0.1"),
                web_addr.port(),
                vec![endpoint("web-0", Some(NODE))],
            ),
            service(
                "api",
                Some("127.0.0.1"),
                api_addr.port(),
                vec![endpoint("api-0", Some(NODE))],
            ),
        ];
        let ingresses = vec![ingress(
            "shop",
            vec![
                rule("shop.example.com", "/", "web", web_addr.port()),
                rule("shop.example.com", "/api", "api", api_addr.port()),
            ],
        )];
        let mut controller = IngressController::new(Some("127.0.0.1:0".parse().unwrap()));
        controller.reconcile(NODE, &ingresses, &services).await;
        let addr = controller.bound_addr().expect("listener bound");

        let out = request(
            addr,
            "GET / HTTP/1.1\r\nHost: shop.example.com\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(out.contains("200 OK") && out.contains("web / "), "{out}");
        let out = request(
            addr,
            "GET /api/users HTTP/1.1\r\nHost: shop.example.com:8080\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(out.contains("api /api/users"), "{out}");
        // A POST body is forwarded untouched.
        let out = request(
            addr,
            "POST /api/echo HTTP/1.1\r\nHost: shop.example.com\r\nContent-Length: 5\r\nConnection: close\r\n\r\nhello",
        )
        .await;
        assert!(out.contains("api /api/echo hello"), "{out}");
        // Unmatched host: 404, not a hang or a wrong backend.
        let out = request(
            addr,
            "GET / HTTP/1.1\r\nHost: other.example.com\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(out.contains("404 Not Found"), "{out}");

        // Backend Pod killed: endpoints empty on the next reconcile, and
        // the same listener (no rebind) answers 503, not a hang.
        let mut services = services.clone();
        services[0].status.endpoints.clear();
        controller.reconcile(NODE, &ingresses, &services).await;
        assert_eq!(controller.bound_addr(), Some(addr), "no listener restart");
        let out = request(
            addr,
            "GET / HTTP/1.1\r\nHost: shop.example.com\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(out.contains("503 Service Unavailable"), "{out}");
        // The other backend still routes.
        let out = request(
            addr,
            "GET /api HTTP/1.1\r\nHost: shop.example.com\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(out.contains("api /api"), "{out}");

        // Live rule update: point / at the api Service; next request
        // follows it on the same listener.
        let ingresses = vec![ingress(
            "shop",
            vec![rule("shop.example.com", "/", "api", api_addr.port())],
        )];
        controller.reconcile(NODE, &ingresses, &services).await;
        assert_eq!(controller.bound_addr(), Some(addr));
        let out = request(
            addr,
            "GET / HTTP/1.1\r\nHost: shop.example.com\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(out.contains("api / "), "{out}");
        controller.clear();
    }

    #[tokio::test]
    async fn malformed_heads_are_400_and_never_reach_the_backend() {
        let web_addr = backend_server("web").await;
        let services = vec![service(
            "web",
            Some("127.0.0.1"),
            web_addr.port(),
            vec![endpoint("web-0", Some(NODE))],
        )];
        // An any-host rule too, so a head the router cannot read a
        // Host from would still route (and reach the backend) if it
        // were forwarded instead of rejected.
        let ingresses = vec![ingress(
            "shop",
            vec![
                rule("shop.example.com", "/", "web", web_addr.port()),
                rule("", "/", "web", web_addr.port()),
            ],
        )];
        let mut controller = IngressController::new(Some("127.0.0.1:0".parse().unwrap()));
        controller.reconcile(NODE, &ingresses, &services).await;
        let addr = controller.bound_addr().unwrap();
        for raw in [
            // Duplicate Host.
            "GET / HTTP/1.1\r\nHost: shop.example.com\r\nHost: other.example.com\r\n\r\n",
            // Bare LF smuggling a second Host past the router.
            "GET / HTTP/1.1\r\nHost: shop.example.com\r\nX-Test: a\nHost: other.example.com\r\n\r\n",
            // Space before the colon.
            "GET / HTTP/1.1\r\nHost : shop.example.com\r\n\r\n",
            // Absolute-form authority disagreeing with Host.
            "GET http://other.example.com/ HTTP/1.1\r\nHost: shop.example.com\r\n\r\n",
            // LF-only head: answered 400, not left to time out.
            "GET / HTTP/1.1\nHost: shop.example.com\n\n",
        ] {
            let out = request(addr, raw).await;
            assert!(out.contains("400 Bad Request"), "{raw:?} -> {out}");
            assert!(!out.contains("web /"), "backend reached: {out}");
        }
        // Agreeing absolute-form still routes, forwarded origin-form
        // (the backend echoes the path it received).
        let out = request(
            addr,
            "GET http://shop.example.com/api HTTP/1.1\r\nHost: shop.example.com\r\n\r\n",
        )
        .await;
        assert!(out.contains("200 OK") && out.contains("web /api"), "{out}");
        controller.clear();
    }

    #[tokio::test]
    async fn dead_backend_is_502_not_a_hang() {
        // A Service whose cluster IP:port refuses (nothing listens): the
        // endpoint list is stale, the connect fails, the client gets 502.
        let dead = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dead_port = dead.local_addr().unwrap().port();
        drop(dead);
        let services = vec![service(
            "web",
            Some("127.0.0.1"),
            dead_port,
            vec![endpoint("web-0", Some(NODE))],
        )];
        let ingresses = vec![ingress(
            "shop",
            vec![rule("shop.example.com", "/", "web", dead_port)],
        )];
        let mut controller = IngressController::new(Some("127.0.0.1:0".parse().unwrap()));
        controller.reconcile(NODE, &ingresses, &services).await;
        let addr = controller.bound_addr().unwrap();
        let out = request(
            addr,
            "GET / HTTP/1.1\r\nHost: shop.example.com\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(out.contains("502 Bad Gateway"), "{out}");
        controller.clear();
    }
}
