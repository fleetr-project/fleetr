//! The Ingress controller: HTTP host/path routing to Services, in every
//! agent (fleetr#123, design in docs/networking.md, "Ingress").
//!
//! The agent listens on `0.0.0.0:--ingress-port` (default 8080, `0`
//! disables) and routes each request by `Host` header and path prefix to
//! the backend Service's cluster IP -- through the local Service proxy
//! ([`crate::proxy`]), whose endpoint selection is cluster-wide with
//! same-Node preference (fleetr#133): a backend with no ready endpoint
//! anywhere answers `503`, an unmatched
//! host/path `404`, and a backend that refuses or drops the connection
//! before answering `502`; none of them hangs.
//!
//! TLS termination (fleetr#135, design in docs/networking.md, "Ingress"):
//! with one or more `--ingress-tls-cert HOST=CERT_PEM,KEY_PEM` the agent
//! also listens on `0.0.0.0:--ingress-tls-port` (default 8443, `0`
//! disables the TLS listener) and terminates HTTPS there, selecting the
//! certificate by SNI host; the backend stays plain HTTP to the Service.
//! Certificates are PEM files on the agent host, like the `fleetr pki`
//! credentials: there is no Secret-like resource kind, and a private key
//! does not belong in the replicated store. An absent or unknown SNI
//! fails the handshake cleanly (no default certificate is presented),
//! and a `Host` header disagreeing with the SNI is `421`. Plain HTTP
//! keeps serving alongside HTTPS -- no redirect -- so existing clients
//! and health checks do not break when a certificate appears; the
//! operator (or a load balancer in front) decides when HTTP closes.
//! Rotation (fleetr#136): each reconcile re-reads the PEM files and, when
//! their contents changed, swaps the certificate set atomically behind
//! the live listener -- new handshakes present the new certificate,
//! established connections finish on the old one, and an invalid
//! replacement (garbage PEM, mismatched key, wrong-host leaf, a file
//! briefly missing mid-rotation) keeps serving the old certificate and
//! logs the error on change until a valid set appears.
//! No HTTP/2 (ALPN offers only `http/1.1`) or websockets beyond plain
//! proxying in this phase.
//!
//! [`IngressController::reconcile`] runs on the agent tick with the live
//! Ingress and Service lists and swaps the routing snapshot in place, so
//! rule updates take effect on the next request without rebinding the
//! listener or dropping established connections (each connection is its
//! own task). While the lease is fenced or the Pod network is not ready
//! the agent clears the controller, like the proxy and DNS, so a
//! partitioned or unaddressed Node stops answering from stale state.
//!
//! Activity (fleetr#141, docs/scale-to-zero.md section 2): a request
//! that matches a rule is recorded as activity for its backend
//! Service in the shared [`crate::proxy::ActivityTracker`], whether
//! it is served, or refused `503` because the backend has no ready
//! endpoint (an asleep backend's wake signal must not depend on the
//! proxy seeing a connection the Ingress never dialled). Unmatched
//! requests (`404`) are activity for nothing.
//!
//! Wake-up hold (fleetr#142, docs/scale-to-zero.md section 3): a
//! request whose backend Service has zero ready endpoints but an
//! asleep or waking scale-to-zero backend is dialled through the
//! proxy anyway -- the proxy holds that connection -- and the
//! first-response wait extends past the hold cap, so
//! asleep-but-waking is not an error within the cap; only when the
//! hold expires without an endpoint is the request answered
//! `503`. Every other zero-endpoint backend keeps the prompt
//! `503` above.
//!
//! Request paths are percent-decoded for rule matching only
//! (fleetr#210), so an encoded path routes by the same rule as its
//! decoded form; the request forwarded to the backend is unchanged,
//! and a rule path stays a literal prefix. After the first response
//! byte the proxied connection is bounded by an idle timeout
//! (activity in either direction resets
//! it), so a backend or client that stalls mid-transfer cannot hold
//! the other side indefinitely.
//!
//! Indicators (fleetr#236, fleetr#245): a request that matches a
//! rule is also recorded into the shared
//! [`crate::indicators::IndicatorTracker`] under its backend
//! Deployment -- outcome (answered status >= 500, including the
//! `502`/`503` answered here) and first-response-byte latency --
//! which the leader fetches for rollout analysis. The backend
//! connection goes through the Service proxy, which records
//! direct cluster-IP connections the same way; to keep an Ingress
//! request counted exactly once, the dial below marks the
//! connection in the tracker first and the proxy skips it (see
//! [`crate::indicators`]). Unmatched requests record nothing, like
//! activity.

use crate::indicators::{deployment_for_service, IndicatorTracker};
use crate::proxy::{now_ms, wake_hold_services, ActivityTracker, WAKE_HOLD_CAP};
use fleetr_api::types::{Deployment, Ingress, IngressRule, Protocol, Service};
use rustls::server::{ClientHello, ResolvesServerCert};
use rustls::sign::CertifiedKey;
use rustls::ServerConfig;
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer};
use std::fmt;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio_rustls::TlsAcceptor;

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
/// How long a client may take to finish the TLS handshake.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
/// How long a proxied connection may sit with no bytes moving in
/// either direction, once the backend has produced its first byte,
/// before both sides are closed. Generous next to the 10 s head and
/// first-byte bounds -- a slow but progressing transfer resets the
/// clock on every chunk and is never cut -- while still bounding how
/// long a stalled backend or client can hold the other side (and the
/// connection's task and sockets) hostage.
const IDLE_TIMEOUT: Duration = Duration::from_secs(60);

/// One `--ingress-tls-cert HOST=CERT_PEM,KEY_PEM`: the SNI host (exact,
/// or `*.example.com` for one label under a domain) and the PEM files
/// holding its certificate chain and private key on the agent host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsCertSpec {
    pub host: String,
    pub cert_path: PathBuf,
    pub key_path: PathBuf,
}

/// Whether `host` is a usable SNI host pattern: a hostname, optionally
/// prefixed with `*.` (one wildcard label, as in a wildcard certificate).
fn valid_tls_host(host: &str) -> bool {
    fleetr_api::types::is_hostname(host.strip_prefix("*.").unwrap_or(host))
}

/// Parse one `--ingress-tls-cert` value. The certificate path may not
/// contain a comma (the separator); the key path is the rest, commas
/// included.
pub fn parse_tls_cert_spec(value: &str) -> Result<TlsCertSpec, String> {
    let (host, paths) = value
        .split_once('=')
        .ok_or_else(|| format!("{value:?}: expected HOST=CERT_PEM,KEY_PEM"))?;
    let (cert_path, key_path) = paths
        .split_once(',')
        .ok_or_else(|| format!("{value:?}: expected HOST=CERT_PEM,KEY_PEM"))?;
    if !valid_tls_host(host) {
        return Err(format!(
            "{value:?}: {host:?} is not a hostname or *.hostname"
        ));
    }
    if cert_path.is_empty() || key_path.is_empty() {
        return Err(format!(
            "{value:?}: certificate and key paths must not be empty"
        ));
    }
    Ok(TlsCertSpec {
        host: host.to_ascii_lowercase(),
        cert_path: PathBuf::from(cert_path),
        key_path: PathBuf::from(key_path),
    })
}

/// Whether SNI host `sni` matches configured pattern `pattern` (exact,
/// or `*.domain` covering exactly one label). Case-insensitive. Pure.
pub fn tls_host_matches(pattern: &str, sni: &str) -> bool {
    let pattern = pattern.to_ascii_lowercase();
    let sni = sni.to_ascii_lowercase();
    match pattern.strip_prefix("*.") {
        None => pattern == sni,
        Some(domain) => match sni.strip_suffix(domain).and_then(|p| p.strip_suffix('.')) {
            Some(label) => !label.is_empty() && !label.contains('.'),
            None => false,
        },
    }
}

/// Whether a certificate SAN covers the configured host pattern: the
/// SAN is the pattern itself, or a wildcard SAN covering an exact
/// configured host. Pure.
fn san_covers(san: &str, host_pattern: &str) -> bool {
    san.eq_ignore_ascii_case(host_pattern) || tls_host_matches(san, host_pattern)
}

/// The certificate for `sni` among `certs`: an exact host beats a
/// wildcard; absent or unknown SNI selects nothing, so the handshake
/// fails instead of presenting a certificate for the wrong host. Pure.
fn select_cert<'a, T>(certs: &'a [(String, T)], sni: Option<&str>) -> Option<&'a T> {
    let sni = sni?;
    certs
        .iter()
        .find(|(host, _)| !host.starts_with("*.") && tls_host_matches(host, sni))
        .or_else(|| certs.iter().find(|(host, _)| tls_host_matches(host, sni)))
        .map(|(_, cert)| cert)
}

/// SNI certificate selection for the TLS listener (see [`select_cert`]).
struct SniResolver {
    /// Shared with [`TlsListener`] so rotation swaps the set behind the
    /// live listener; a handshake clones the selected key out, so a swap
    /// never disturbs a connection already established.
    certs: Arc<RwLock<CertSet>>,
}

impl fmt::Debug for SniResolver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SniResolver")
            .field(
                "hosts",
                &self
                    .certs
                    .read()
                    .unwrap()
                    .iter()
                    .map(|(h, _)| h)
                    .collect::<Vec<_>>(),
            )
            .finish()
    }
}

impl ResolvesServerCert for SniResolver {
    fn resolve(&self, hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        let certs = self.certs.read().unwrap();
        select_cert(&certs, hello.server_name()).cloned()
    }
}

/// The PEM file contents behind one spec set, in spec order:
/// `(certificate chain, private key)` per spec. Rotation compares these
/// bytes, so a rewrite with identical contents is not a reload and a
/// same-size replacement within one mtime tick still is.
type CertFiles = Vec<(Vec<u8>, Vec<u8>)>;

/// One validated certificate set: `(host pattern, certificate)` per
/// spec, swapped whole on rotation.
type CertSet = Vec<(String, Arc<CertifiedKey>)>;

/// Read every spec's PEM files. Every failure names the host and file.
fn read_cert_files(specs: &[TlsCertSpec]) -> Result<CertFiles, String> {
    specs
        .iter()
        .map(|spec| {
            let cert_pem = std::fs::read(&spec.cert_path).map_err(|e| {
                format!(
                    "Ingress TLS {}: cannot read {}: {e}",
                    spec.host,
                    spec.cert_path.display()
                )
            })?;
            let key_pem = std::fs::read(&spec.key_path).map_err(|e| {
                format!(
                    "Ingress TLS {}: cannot read {}: {e}",
                    spec.host,
                    spec.key_path.display()
                )
            })?;
            Ok((cert_pem, key_pem))
        })
        .collect()
}

/// Parse and validate one spec set's PEM contents. The leaf's SANs must
/// cover the configured host: pairing a host with another host's
/// certificate is exactly the mistake this catches, at startup and on
/// every rotation alike.
fn parse_certs(specs: &[TlsCertSpec], files: &CertFiles) -> Result<CertSet, String> {
    let provider = rustls::crypto::aws_lc_rs::default_provider();
    let mut certs: CertSet = Vec::new();
    for (spec, (cert_pem, key_pem)) in specs.iter().zip(files) {
        if certs.iter().any(|(host, _)| host == &spec.host) {
            return Err(format!(
                "duplicate --ingress-tls-cert for host {}",
                spec.host
            ));
        }
        let chain: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(cert_pem)
            .collect::<Result<_, _>>()
            .map_err(|e| {
                format!(
                    "Ingress TLS {}: {} is not a PEM certificate chain: {e}",
                    spec.host,
                    spec.cert_path.display()
                )
            })?;
        let Some(leaf) = chain.first() else {
            return Err(format!(
                "Ingress TLS {}: {} holds no certificate",
                spec.host,
                spec.cert_path.display()
            ));
        };
        let (_, parsed) = x509_parser::parse_x509_certificate(leaf).map_err(|e| {
            format!(
                "Ingress TLS {}: {} leaf does not parse: {e}",
                spec.host,
                spec.cert_path.display()
            )
        })?;
        let sans: Vec<String> = parsed
            .subject_alternative_name()
            .ok()
            .flatten()
            .map(|san| {
                san.value
                    .general_names
                    .iter()
                    .filter_map(|name| match name {
                        x509_parser::extensions::GeneralName::DNSName(dns) => Some(dns.to_string()),
                        _ => None,
                    })
                    .collect()
            })
            .unwrap_or_default();
        if !sans.iter().any(|san| san_covers(san, &spec.host)) {
            return Err(format!(
                "Ingress TLS {}: certificate in {} does not cover that host \
                 (DNS SANs: {})",
                spec.host,
                spec.cert_path.display(),
                if sans.is_empty() {
                    "none".to_string()
                } else {
                    sans.join(", ")
                }
            ));
        }
        let key = PrivateKeyDer::from_pem_slice(key_pem).map_err(|e| {
            format!(
                "Ingress TLS {}: {} is not a PEM private key: {e}",
                spec.host,
                spec.key_path.display()
            )
        })?;
        let signing = provider
            .key_provider
            .load_private_key(key)
            .map_err(|e| format!("Ingress TLS {}: unusable private key: {e}", spec.host))?;
        let certified = CertifiedKey::new(chain, signing);
        certified.keys_match().map_err(|e| {
            format!(
                "Ingress TLS {}: key does not match certificate: {e}",
                spec.host
            )
        })?;
        certs.push((spec.host.clone(), Arc::new(certified)));
    }
    Ok(certs)
}

/// One rustls server config over a shared, swappable certificate set
/// (rustls defaults: TLS 1.2 and 1.3, ALPN `http/1.1` only).
fn server_config(certs: Arc<RwLock<CertSet>>) -> Result<Arc<ServerConfig>, String> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut config = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| format!("Ingress TLS: {e}"))?
        .with_no_client_auth()
        .with_cert_resolver(Arc::new(SniResolver { certs }));
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(Arc::new(config))
}

/// Load every spec's PEM files into one rustls server config. `Ok(None)`
/// when no certificate is configured. Every failure names the host and
/// file, so a typo is a startup error, not a silently missing HTTPS
/// listener. The agent itself uses [`TlsListener::load`], which keeps
/// the specs for rotation; this stays as the CLI's startup validation.
pub fn load_tls(specs: &[TlsCertSpec]) -> Result<Option<Arc<ServerConfig>>, String> {
    if specs.is_empty() {
        return Ok(None);
    }
    let files = read_cert_files(specs)?;
    let certs = parse_certs(specs, &files)?;
    Ok(Some(server_config(Arc::new(RwLock::new(certs)))?))
}

/// What one rotation check did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reload {
    /// File contents identical to the loaded set; nothing swapped.
    Unchanged,
    /// A changed, valid set replaced the old one atomically.
    Reloaded,
    /// A changed set failed validation (or a file could not be read);
    /// the old certificate keeps serving. See
    /// [`IngressController::tls_reload_error`].
    Rejected,
}

/// The TLS listener the controller binds alongside the HTTP one, with
/// the specs it was loaded from so each reconcile can rotate the
/// certificate set behind the live listener (fleetr#136).
pub struct TlsListener {
    pub bind: SocketAddr,
    config: Arc<ServerConfig>,
    specs: Vec<TlsCertSpec>,
    /// The live set, shared with the config's SNI resolver.
    certs: Arc<RwLock<CertSet>>,
    /// File contents the live set was parsed from.
    loaded: CertFiles,
    /// Last rejected rotation's error, logged on change only.
    reload_error: Option<String>,
}

impl TlsListener {
    /// Load the specs' PEM files for a listener on `bind`. `Ok(None)`
    /// when no certificate is configured; failures name host and file,
    /// exactly as [`load_tls`].
    pub fn load(bind: SocketAddr, specs: &[TlsCertSpec]) -> Result<Option<TlsListener>, String> {
        if specs.is_empty() {
            return Ok(None);
        }
        let loaded = read_cert_files(specs)?;
        let certs = Arc::new(RwLock::new(parse_certs(specs, &loaded)?));
        Ok(Some(TlsListener {
            bind,
            config: server_config(certs.clone())?,
            specs: specs.to_vec(),
            certs,
            loaded,
            reload_error: None,
        }))
    }

    /// One rotation check: re-read the PEM files and, when their
    /// contents changed, validate the whole new set and swap it in
    /// atomically -- the listener, its address and established
    /// connections are untouched, and new handshakes present the new
    /// certificate. An invalid or unreadable replacement keeps the old
    /// set serving and records the error (logged on change, retried
    /// next reconcile), so a half-finished rotation -- certificate
    /// replaced, key not yet -- never takes HTTPS down.
    pub fn reload_if_changed(&mut self) -> Reload {
        let files = match read_cert_files(&self.specs) {
            Ok(files) => files,
            Err(e) => return self.reject(e),
        };
        if files == self.loaded {
            if self.reload_error.take().is_some() {
                eprintln!(
                    "fleetr agent: Ingress TLS certificate files match the \
                     loaded set again; serving it"
                );
            }
            return Reload::Unchanged;
        }
        match parse_certs(&self.specs, &files) {
            Ok(certs) => {
                *self.certs.write().unwrap() = certs;
                self.loaded = files;
                self.reload_error = None;
                let hosts: Vec<&str> = self.specs.iter().map(|s| s.host.as_str()).collect();
                eprintln!(
                    "fleetr agent: Ingress TLS certificate reloaded for {}",
                    hosts.join(", ")
                );
                Reload::Reloaded
            }
            Err(e) => self.reject(e),
        }
    }

    fn reject(&mut self, error: String) -> Reload {
        if self.reload_error.as_deref() != Some(&error) {
            eprintln!(
                "fleetr agent: {error}; keeping the previous Ingress TLS \
                 certificate and retrying on the next tick"
            );
            self.reload_error = Some(error);
        }
        Reload::Rejected
    }
}

/// The live routing state one connection reads, swapped whole by each
/// reconcile so a request never sees half an update.
#[derive(Debug, Default, Clone)]
struct Snapshot {
    ingresses: Vec<Ingress>,
    services: Vec<Service>,
    /// For the wake-up hold predicate: which backend Services are
    /// asleep or waking (fleetr#142).
    deployments: Vec<Deployment>,
    /// The proxy's wake-up hold cap, so the first-response wait
    /// can extend past it; a field so tests can shrink it.
    wake_hold_cap: Duration,
    /// Idle bound for a proxied connection after the first byte;
    /// a field so tests can shrink it.
    idle_timeout: Duration,
    /// Shared with the Service proxy; survives snapshot swaps and
    /// clears (the proxy owns forgetting activity on a fence).
    activity: Arc<ActivityTracker>,
    /// Shared with the log listener; survives snapshot swaps and
    /// clears like `activity` (counters are cumulative).
    indicators: Arc<IndicatorTracker>,
}

/// The agent's Ingress listener. Owned by the agent loop; reconciled
/// every tick, cleared on lease fencing, network loss, and shutdown.
pub struct IngressController {
    /// HTTP address to bind, or `None` when disabled (`--ingress-port 0`).
    bind: Option<SocketAddr>,
    /// TLS listener, or `None` when no certificate is configured (or
    /// `--ingress-tls-port 0`).
    tls: Option<TlsListener>,
    state: Arc<RwLock<Snapshot>>,
    task: Option<JoinHandle<()>>,
    tls_task: Option<JoinHandle<()>>,
    bound: Option<SocketAddr>,
    tls_bound: Option<SocketAddr>,
    /// Last bind failures, logged on change only (the tick retries).
    bind_error: Option<String>,
    tls_bind_error: Option<String>,
    wake_hold_cap: Duration,
    idle_timeout: Duration,
}

impl IngressController {
    /// A controller binding the HTTP `bind` and the TLS listener, each
    /// independently optional.
    pub fn new(bind: Option<SocketAddr>, tls: Option<TlsListener>) -> Self {
        Self::with_activity(bind, tls, Arc::new(ActivityTracker::new()))
    }

    /// A controller recording routed-request activity into the
    /// shared `activity` tracker (the agent shares one with the
    /// Service proxy).
    pub fn with_activity(
        bind: Option<SocketAddr>,
        tls: Option<TlsListener>,
        activity: Arc<ActivityTracker>,
    ) -> Self {
        Self::with_shared(bind, tls, activity, Arc::new(IndicatorTracker::new()))
    }

    /// A controller recording routed-request activity and indicator
    /// outcomes into the shared trackers (the agent shares both:
    /// activity with the Service proxy, indicators with the log
    /// listener the leader fetches snapshots from).
    pub fn with_shared(
        bind: Option<SocketAddr>,
        tls: Option<TlsListener>,
        activity: Arc<ActivityTracker>,
        indicators: Arc<IndicatorTracker>,
    ) -> Self {
        IngressController {
            bind,
            tls,
            state: Arc::new(RwLock::new(Snapshot {
                activity,
                indicators,
                wake_hold_cap: WAKE_HOLD_CAP,
                idle_timeout: IDLE_TIMEOUT,
                ..Snapshot::default()
            })),
            task: None,
            tls_task: None,
            bound: None,
            tls_bound: None,
            bind_error: None,
            tls_bind_error: None,
            wake_hold_cap: WAKE_HOLD_CAP,
            idle_timeout: IDLE_TIMEOUT,
        }
    }

    /// The address the HTTP listener is bound to, once bound.
    pub fn bound_addr(&self) -> Option<SocketAddr> {
        self.bound
    }

    /// The address the TLS listener is bound to, once bound.
    pub fn tls_bound_addr(&self) -> Option<SocketAddr> {
        self.tls_bound
    }

    /// The last rejected certificate rotation's error, if the files on
    /// disk currently hold a set that failed validation while the
    /// previous certificate keeps serving (fleetr#136).
    pub fn tls_reload_error(&self) -> Option<&str> {
        self.tls
            .as_ref()
            .and_then(|tls| tls.reload_error.as_deref())
    }

    /// Close the listeners and forget the routing snapshot (lease
    /// fenced, network lost, shutdown). Established connections are
    /// separate tasks and finish on their own; new connections are
    /// refused by the kernel. The next reconcile rebinds.
    pub fn clear(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
        if let Some(task) = self.tls_task.take() {
            task.abort();
        }
        self.bound = None;
        self.tls_bound = None;
        let mut state = self.state.write().unwrap();
        let activity = state.activity.clone();
        let indicators = state.indicators.clone();
        *state = Snapshot {
            activity,
            indicators,
            wake_hold_cap: self.wake_hold_cap,
            idle_timeout: self.idle_timeout,
            ..Snapshot::default()
        };
    }

    /// One reconcile pass over the live Ingress, Service and
    /// Deployment lists: swap
    /// the snapshot, and bind each listener if it is not bound yet.
    /// Never fails the agent tick: a bind failure is logged on change
    /// and retried next tick, because Pods must keep running while an
    /// Ingress port is taken.
    pub async fn reconcile(
        &mut self,
        ingresses: &[Ingress],
        services: &[Service],
        deployments: &[Deployment],
    ) {
        // Certificate rotation first, so a reconcile that also binds
        // the listener binds it with the current files (fleetr#136).
        if let Some(tls) = &mut self.tls {
            tls.reload_if_changed();
        }
        {
            let mut state = self.state.write().unwrap();
            let activity = state.activity.clone();
            let indicators = state.indicators.clone();
            *state = Snapshot {
                ingresses: ingresses.to_vec(),
                services: services.to_vec(),
                deployments: deployments.to_vec(),
                wake_hold_cap: self.wake_hold_cap,
                idle_timeout: self.idle_timeout,
                activity,
                indicators,
            };
        }
        if self.task.is_none() {
            if let Some(bind) = self.bind {
                if let Some(listener) = try_bind(bind, "Ingress", &mut self.bind_error).await {
                    self.bound = listener.local_addr().ok();
                    let state = self.state.clone();
                    self.task = Some(tokio::spawn(accept_loop(listener, state, None)));
                }
            }
        }
        if self.tls_task.is_none() {
            if let Some(tls) = &self.tls {
                let bind = tls.bind;
                let config = tls.config.clone();
                if let Some(listener) =
                    try_bind(bind, "Ingress TLS", &mut self.tls_bind_error).await
                {
                    self.tls_bound = listener.local_addr().ok();
                    let state = self.state.clone();
                    self.tls_task = Some(tokio::spawn(accept_loop(
                        listener,
                        state,
                        Some(TlsAcceptor::from(config)),
                    )));
                }
            }
        }
    }
}

/// Bind `bind`, logging a failure (or a recovery after one) on change
/// only; `None` means retry next tick.
async fn try_bind(
    bind: SocketAddr,
    label: &str,
    bind_error: &mut Option<String>,
) -> Option<TcpListener> {
    match TcpListener::bind(bind).await {
        Ok(listener) => {
            if bind_error.take().is_some() {
                eprintln!("fleetr agent: {label} listener bound on {bind}");
            }
            Some(listener)
        }
        Err(e) => {
            let message = e.to_string();
            if bind_error.as_deref() != Some(&message) {
                eprintln!(
                    "fleetr agent: {label} cannot bind {bind}: {message}; \
                     retrying on the next tick"
                );
                *bind_error = Some(message);
            }
            None
        }
    }
}

/// Percent-decode `path` for rule matching: a valid `%XX` hex escape
/// becomes its byte; an invalid or truncated escape stays literal, so
/// it can neither hide a path element nor invent one. `+` is a literal
/// plus (that is form encoding, not path encoding). Pure.
fn percent_decode_path(path: &str) -> Vec<u8> {
    let bytes = path.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let hex = |b: u8| (b as char).to_digit(16).map(|d| d as u8);
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(hi), Some(lo)) = (hex(bytes[i + 1]), hex(bytes[i + 2])) {
                decoded.push(hi * 16 + lo);
                i += 3;
                continue;
            }
        }
        decoded.push(bytes[i]);
        i += 1;
    }
    decoded
}

/// [`fleetr_api::types::path_prefix_matches`] on bytes: a decoded path
/// need not be UTF-8 (`%FF`), so matching cannot go through `&str`.
/// Same element-boundary rule: `/` matches every absolute path, `/api`
/// matches `/api` and `/api/...` but not `/apix`, and a prefix with a
/// trailing slash matches only below it. Pure.
fn path_prefix_matches_bytes(prefix: &[u8], path: &[u8]) -> bool {
    if prefix == b"/" {
        return path.starts_with(b"/");
    }
    path == prefix
        || path
            .strip_prefix(prefix)
            .is_some_and(|rest| prefix.ends_with(b"/") || rest.starts_with(b"/"))
}

/// The best rule for `host` + `path` across every Ingress: an exact host
/// beats an any-host (empty) rule, then the longest path prefix wins.
/// Ties break by Ingress name, then rule order, so routing is
/// deterministic whatever order the lists arrived in. The path is
/// percent-decoded for matching only; the caller forwards the request
/// exactly as sent. Pure.
pub fn route<'a>(
    ingresses: &'a [Ingress],
    host: &str,
    path: &str,
) -> Option<(&'a Ingress, &'a IngressRule)> {
    let decoded = percent_decode_path(path);
    let mut best: Option<((bool, usize), &Ingress, &IngressRule)> = None;
    for ing in ingresses {
        for rule in &ing.spec.rules {
            let host_matches = rule.host.is_empty() || rule.host.eq_ignore_ascii_case(host);
            if !host_matches || !path_prefix_matches_bytes(rule.path.as_bytes(), &decoded) {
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
/// mirrors the proxy's cluster-wide rule (fleetr#133: any ready
/// endpoint, local or remote, can serve) so the common dead-backend
/// case (Pod killed, endpoint removed) answers `503` deterministically
/// instead of depending on how the proxy closes. The one exception
/// is an asleep or waking scale-to-zero backend (fleetr#142): zero
/// endpoints then dials anyway and the returned flag tells the
/// caller the proxy is holding the connection for wake-up, so the
/// request is held up to the cap and only then answered `503`.
/// Pure.
pub fn backend(
    services: &[Service],
    deployments: &[Deployment],
    rule: &IngressRule,
) -> Result<(SocketAddr, bool), String> {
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
    let wake_hold = svc.status.endpoints.is_empty()
        && wake_hold_services(services, deployments).contains(&svc.metadata.name);
    if svc.status.endpoints.is_empty() && !wake_hold {
        return Err(format!(
            "backend Service {} has no ready endpoint",
            rule.backend_service
        ));
    }
    Ok((SocketAddr::from((cluster_ip, rule.backend_port)), wake_hold))
}

/// Accept connections forever, handling each in its own task so a slow
/// backend never blocks the next accept and established connections
/// survive rule updates and listener clears.
async fn accept_loop(
    listener: TcpListener,
    state: Arc<RwLock<Snapshot>>,
    tls: Option<TlsAcceptor>,
) {
    loop {
        match listener.accept().await {
            Ok((client, _peer)) => {
                let state = state.clone();
                let tls = tls.clone();
                tokio::spawn(async move {
                    match tls {
                        None => handle(client, &state, None).await,
                        Some(acceptor) => {
                            // A failed handshake (absent/unknown SNI, a
                            // client that is not speaking TLS) closes
                            // cleanly and is not logged per connection:
                            // port scans would otherwise flood the log.
                            if let Ok(Ok(stream)) =
                                tokio::time::timeout(HANDSHAKE_TIMEOUT, acceptor.accept(client))
                                    .await
                            {
                                let sni = stream.get_ref().1.server_name().map(str::to_string);
                                handle(stream, &state, sni.as_deref()).await;
                            }
                        }
                    }
                });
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

/// Answer a plain-text error and shut the write side down; the caller
/// then drops the connection. The shutdown matters on the TLS
/// listener: dropping the stream without it closes TCP with no
/// `close_notify`, which clients report as a truncated response.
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
    let _ = client.shutdown().await;
}

/// The status code of a complete status line
/// (`HTTP/1.1 503 ...`), or `None` when it is malformed. Pure.
fn status_line_code(line: &[u8]) -> Option<u16> {
    let line = line.strip_suffix(b"\r").unwrap_or(line);
    let mut parts = line.split(|b| *b == b' ');
    let version = parts.next()?;
    if !version.starts_with(b"HTTP/") || version.len() == 5 {
        return None;
    }
    let code = parts.next()?;
    if code.len() != 3 || !code.iter().all(|b| b.is_ascii_digit()) {
        return None;
    }
    std::str::from_utf8(code).ok()?.parse().ok()
}

/// Whether a partial status line (no newline yet) could still grow
/// into a valid one, so a split status line waits for more bytes
/// while garbage is decided at once. Pure.
fn status_line_prefix_possible(partial: &[u8]) -> bool {
    const PREFIX: &[u8] = b"HTTP/";
    if partial.len() <= PREFIX.len() {
        return PREFIX.starts_with(partial);
    }
    if !partial.starts_with(PREFIX) {
        return false;
    }
    let rest = &partial[PREFIX.len()..];
    let Some(space) = rest.iter().position(|b| *b == b' ') else {
        return rest.iter().all(|b| b.is_ascii_digit() || *b == b'.');
    };
    if space == 0
        || !rest[..space]
            .iter()
            .all(|b| b.is_ascii_digit() || *b == b'.')
    {
        return false;
    }
    let code = &rest[space + 1..];
    match code.len() {
        0..=3 => code.iter().all(|b| b.is_ascii_digit()),
        _ => code[..3].iter().all(|b| b.is_ascii_digit()) && (code[3] == b' ' || code[3] == b'\r'),
    }
}

/// The final status of the response bytes accumulated so far: the
/// outer `None` means more bytes are needed (a status line split
/// across reads, or an interim 1xx head whose final response has
/// not arrived), `Some(None)` a malformed final status line, and
/// `Some(Some(code))` the final status. Interim 1xx heads (100,
/// 103, ...) are skipped whole; 101 is final. Pure.
fn final_response_status(buf: &[u8]) -> Option<Option<u16>> {
    let mut offset = 0;
    loop {
        let rest = &buf[offset..];
        let Some(newline) = rest.iter().position(|b| *b == b'\n') else {
            return if status_line_prefix_possible(rest) {
                None
            } else {
                Some(None)
            };
        };
        let Some(code) = status_line_code(&rest[..newline]) else {
            return Some(None);
        };
        if !(100..200).contains(&code) || code == 101 {
            return Some(Some(code));
        }
        // Skip the interim head: header lines up to the blank line.
        let mut pos = offset + newline + 1;
        loop {
            let rest = &buf[pos..];
            let newline = rest.iter().position(|b| *b == b'\n')?;
            let line = &rest[..newline];
            pos += newline + 1;
            if line.is_empty() || line == b"\r" {
                offset = pos;
                break;
            }
        }
    }
}

/// Dial the backend cluster IP through the Service proxy, marking
/// the connection in the indicator tracker first so the proxy does
/// not also record it (fleetr#245): the socket is bound to an
/// ephemeral source port, the mark is keyed by that port (the
/// proxy's peer port), and only then is the connect started, so
/// the mark exists before the proxy can accept. A dial that never
/// reaches the proxy withdraws its mark. `Err` is the client-facing
/// detail for the `502`/`503` answer.
async fn dial_backend(
    snapshot: &Snapshot,
    service: &str,
    addr: SocketAddr,
) -> Result<TcpStream, String> {
    let socket = tokio::net::TcpSocket::new_v4()
        .and_then(|socket| {
            socket.bind(SocketAddr::from(([0, 0, 0, 0], 0)))?;
            Ok(socket)
        })
        .map_err(|e| format!("backend {service} at {addr} refused: {e}"))?;
    let source_port = socket
        .local_addr()
        .map(|local| local.port())
        .map_err(|e| format!("backend {service} at {addr} refused: {e}"))?;
    snapshot
        .indicators
        .mark_ingress_connection(service, source_port);
    match tokio::time::timeout(CONNECT_TIMEOUT, socket.connect(addr)).await {
        Ok(Ok(stream)) => Ok(stream),
        Ok(Err(e)) => {
            snapshot
                .indicators
                .cancel_ingress_mark(service, source_port);
            Err(format!("backend {service} at {addr} refused: {e}"))
        }
        Err(_) => {
            snapshot
                .indicators
                .cancel_ingress_mark(service, source_port);
            Err(format!("backend {service} at {addr} connect timed out"))
        }
    }
}

/// Handle one connection (plain HTTP, or HTTPS after TLS termination;
/// `sni` is the handshake's server name on the TLS listener): read the
/// head, route it, and proxy to the backend cluster IP. The request
/// head is forwarded with `Connection: close` (hop-by-hop headers
/// dropped) and the rest of the connection is a byte copy both ways,
/// so bodies -- Content-Length or chunked -- and
/// `Expect: 100-continue` pass through untouched. The backend always
/// sees plain HTTP.
async fn handle<S>(mut client: S, state: &RwLock<Snapshot>, sni: Option<&str>)
where
    S: AsyncReadExt + AsyncWriteExt + Unpin + Send + 'static,
{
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
    let mut request = match parse_head(&buf[..head_end]) {
        Ok(r) => r,
        Err(status) => {
            respond_error(&mut client, status, "Bad Request", "malformed request head").await;
            return;
        }
    };
    if let Some(sni) = sni {
        // The certificate was selected for the SNI host; a Host header
        // naming another host is a misdirected request (RFC 9110
        // 421), never routed under a certificate it did not ask for.
        // No Host at all (HTTP/1.0) routes by the SNI host.
        if request.host.is_empty() {
            request.host = sni.to_string();
        } else if !request.host.eq_ignore_ascii_case(sni) {
            respond_error(
                &mut client,
                421,
                "Misdirected Request",
                &format!(
                    "Host {:?} does not match the TLS server name {sni:?}",
                    request.host
                ),
            )
            .await;
            return;
        }
    }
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
    // Activity before the backend check: a request refused because
    // the backend has no ready endpoint still counts (and is the
    // wake signal when the backend is asleep).
    snapshot
        .activity
        .record_connection(&rule.backend_service, now_ms());
    // Indicator recording (fleetr#236) starts at the matched rule;
    // every exit below records exactly one outcome.
    let indicator_deployment = deployment_for_service(
        &snapshot.services,
        &snapshot.deployments,
        &rule.backend_service,
    );
    let indicator_start = std::time::Instant::now();
    let record_indicator_at = |error: bool, latency_ms: u64| {
        if let Some(deployment) = &indicator_deployment {
            snapshot.indicators.record(deployment, error, latency_ms);
        }
    };
    let record_indicator = |error: bool| {
        record_indicator_at(error, indicator_start.elapsed().as_millis() as u64);
    };
    let (addr, wake_hold) = match backend(&snapshot.services, &snapshot.deployments, rule) {
        Ok(backend) => backend,
        Err(why) => {
            eprintln!(
                "fleetr agent: Ingress {} rule {}{} -> {}:{}: {why}",
                ingress.metadata.name,
                rule.host,
                rule.path,
                rule.backend_service,
                rule.backend_port
            );
            record_indicator(true);
            respond_error(&mut client, 503, "Service Unavailable", &why).await;
            return;
        }
    };
    if wake_hold {
        // The recorded activity is the wake signal; publish it
        // out of tick (the proxy connection below raises the same
        // signal, but the wake must not depend on that dial).
        snapshot.activity.notify_wake();
    }
    // A wake-hold backend that cannot even be dialled (proxy
    // listener not bound) is unavailable, not a bad gateway: the
    // client-visible answer for an asleep backend that does not
    // come up is 503 either way.
    let (fail_status, fail_reason) = if wake_hold {
        (503, "Service Unavailable")
    } else {
        (502, "Bad Gateway")
    };
    let mut upstream = match dial_backend(&snapshot, &rule.backend_service, addr).await {
        Ok(stream) => stream,
        Err(detail) => {
            record_indicator(true);
            respond_error(&mut client, fail_status, fail_reason, &detail).await;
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
        record_indicator(true);
        respond_error(
            &mut client,
            fail_status,
            fail_reason,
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
    let (mut client_read, mut client_write) = tokio::io::split(client);
    let (mut upstream_read, mut upstream_write) = upstream.into_split();
    // One idle clock for both directions, armed by the first backend
    // byte below: before that, the first-byte wait (extended past
    // the wake-up hold) is the bound, and a client that has sent its
    // request and is simply waiting must not be cut. After arming,
    // bytes moving in either direction reset the clock, so only a
    // connection idle both ways expires.
    let last_activity: LastActivity = Arc::new(Mutex::new(None));
    let idle_timeout = snapshot.idle_timeout;
    let upload_activity = last_activity.clone();
    let upload = tokio::spawn(async move {
        copy_idle(
            &mut client_read,
            &mut upstream_write,
            idle_timeout,
            &upload_activity,
        )
        .await;
        let _ = upstream_write.shutdown().await;
    });
    // While the proxy holds the connection for wake-up, the first
    // byte can legitimately take the whole hold cap plus the
    // backend's own first-response time; a close before any byte
    // then means the cap expired with no endpoint, answered 503
    // (docs/scale-to-zero.md section 3), not 502.
    let first_byte_timeout = if wake_hold {
        snapshot.wake_hold_cap + FIRST_BYTE_TIMEOUT
    } else {
        FIRST_BYTE_TIMEOUT
    };
    let mut first = [0u8; 8192];
    match tokio::time::timeout(first_byte_timeout, upstream_read.read(&mut first)).await {
        Ok(Ok(n)) if n > 0 => {
            // Latency stays time to first byte even when the final
            // status line arrives later (split across reads, or
            // after interim 1xx heads).
            let first_byte_latency_ms = indicator_start.elapsed().as_millis() as u64;
            *last_activity.lock().unwrap() = Some(tokio::time::Instant::now());
            // Forward each chunk at once while accumulating the
            // response head (bounded by MAX_HEAD) until the final
            // status is known; only then record, exactly once. A
            // malformed or over-long head, or the stream ending or
            // going idle before a final status, counts as an error:
            // the backend answered, but not with a usable response.
            let mut head = Vec::new();
            let mut outcome: Option<bool> = None;
            let mut chunk = first[..n].to_vec();
            let mut stream_open = true;
            loop {
                if outcome.is_none() {
                    head.extend_from_slice(&chunk);
                    outcome = if head.len() > MAX_HEAD {
                        Some(true)
                    } else {
                        final_response_status(&head)
                            .map(|status| status.is_none_or(|code| code >= 500))
                    };
                }
                // Chunks are written under the idle bound: a client
                // that never reads must not pin the connection
                // before the copy loop (which enforces it) starts.
                let written = tokio::time::timeout(idle_timeout, client_write.write_all(&chunk))
                    .await
                    .is_ok_and(|written| written.is_ok());
                if !written {
                    stream_open = false;
                    record_indicator_at(outcome.unwrap_or(true), first_byte_latency_ms);
                    break;
                }
                touch(&last_activity);
                if let Some(error) = outcome {
                    record_indicator_at(error, first_byte_latency_ms);
                    break;
                }
                // Await the next chunk under the shared idle clock,
                // like the copy loop: expiry tears the connection
                // down and the unresolved outcome is an error.
                let mut next = [0u8; 8192];
                let read = loop {
                    let Some(wait) = idle_wait(&last_activity, idle_timeout) else {
                        break None;
                    };
                    match tokio::time::timeout(wait, upstream_read.read(&mut next)).await {
                        Err(_) => continue,
                        Ok(Ok(0)) | Ok(Err(_)) => break None,
                        Ok(Ok(m)) => break Some(m),
                    }
                };
                match read {
                    Some(m) => {
                        touch(&last_activity);
                        chunk = next[..m].to_vec();
                    }
                    None => {
                        stream_open = false;
                        record_indicator_at(true, first_byte_latency_ms);
                        break;
                    }
                }
            }
            if stream_open {
                copy_idle(
                    &mut upstream_read,
                    &mut client_write,
                    idle_timeout,
                    &last_activity,
                )
                .await;
            }
        }
        _ => {
            let detail = if wake_hold {
                format!(
                    "backend {} did not become ready within the wake-up hold",
                    rule.backend_service
                )
            } else {
                format!("backend {} closed without answering", rule.backend_service)
            };
            record_indicator(true);
            respond_error(&mut client_write, fail_status, fail_reason, &detail).await;
            let _ = client_write.shutdown().await;
            upload.abort();
            return;
        }
    }
    let _ = client_write.shutdown().await;
    upload.abort();
}

/// When bytes last moved on a proxied connection, in either
/// direction; `None` until the backend's first byte arms the idle
/// clock (see `handle`).
type LastActivity = Arc<Mutex<Option<tokio::time::Instant>>>;

/// How long one direction of a proxied connection may wait for its
/// next byte or write before re-checking the shared idle clock:
/// `None` when the connection has been idle both ways for the whole
/// bound and must be torn down. Before the clock is armed the wait
/// is one bound long, purely to re-check for arming; an unarmed
/// connection never expires here.
fn idle_wait(last_activity: &LastActivity, idle_timeout: Duration) -> Option<Duration> {
    let last = *last_activity.lock().unwrap();
    match last {
        None => Some(idle_timeout),
        Some(last) => idle_timeout.checked_sub(last.elapsed()),
    }
}

/// Record activity on the shared idle clock. A no-op before the
/// clock is armed, so request-body bytes sent while the first
/// response byte is still awaited (including a wake-up hold) do not
/// start the idle bound early.
fn touch(last_activity: &LastActivity) {
    let mut last = last_activity.lock().unwrap();
    if last.is_some() {
        *last = Some(tokio::time::Instant::now());
    }
}

/// Copy one direction of a proxied connection until EOF, an error,
/// or the shared idle clock expires (no bytes in either direction
/// for `idle_timeout` once armed). Every chunk read or written
/// resets the clock, so a slow-but-active transfer is never cut.
/// Returning drops this direction's halves; the caller closes the
/// other side, so expiry tears the whole connection down promptly.
async fn copy_idle<R, W>(
    reader: &mut R,
    writer: &mut W,
    idle_timeout: Duration,
    last_activity: &LastActivity,
) where
    R: AsyncReadExt + Unpin,
    W: AsyncWriteExt + Unpin,
{
    let mut buf = [0u8; 8192];
    loop {
        let Some(wait) = idle_wait(last_activity, idle_timeout) else {
            return;
        };
        let n = match tokio::time::timeout(wait, reader.read(&mut buf)).await {
            // Timed out: either the clock just expired (the next
            // loop's `idle_wait` says so) or the other direction
            // moved bytes meanwhile and pushed the deadline out.
            Err(_) => continue,
            Ok(Ok(0)) | Ok(Err(_)) => return,
            Ok(Ok(n)) => n,
        };
        touch(last_activity);
        let mut written = 0;
        while written < n {
            let Some(wait) = idle_wait(last_activity, idle_timeout) else {
                return;
            };
            match tokio::time::timeout(wait, writer.write(&buf[written..n])).await {
                Err(_) => continue,
                Ok(Ok(0)) | Ok(Err(_)) => return,
                Ok(Ok(m)) => {
                    written += m;
                    touch(last_activity);
                }
            }
        }
    }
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
        DeploymentSpec, DeploymentStatus, Endpoint, IngressSpec, ObjectMeta, PodTemplate,
        ScaleToZero, ServicePort, ServiceSpec, ServiceStatus,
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

    /// Indicator attribution (fleetr#236): a Service identifies its
    /// Deployment by equal selector, falling back to the `app`
    /// label naming an existing Deployment; ambiguous or unknown
    /// attribution records nothing. The status parser reads the
    /// code and rejects malformed status lines.
    #[test]
    fn deployment_for_service_and_response_status() {
        let deployment = |name: &str, app: &str| Deployment {
            metadata: ObjectMeta {
                name: name.into(),
                ..Default::default()
            },
            spec: DeploymentSpec {
                selector: [("app".into(), app.into())].into_iter().collect(),
                ..Default::default()
            },
            status: DeploymentStatus::default(),
        };
        let services = vec![service("web-svc", Some("10.96.0.1"), 80, vec![])];
        // Equal selector wins even though the name differs.
        let deployments = vec![deployment("web", "web-svc")];
        assert_eq!(
            deployment_for_service(&services, &deployments, "web-svc").as_deref(),
            Some("web")
        );
        // Selector matches nothing, but `app` names a Deployment.
        let deployments = vec![deployment("web-svc", "other")];
        assert_eq!(
            deployment_for_service(&services, &deployments, "web-svc").as_deref(),
            Some("web-svc")
        );
        // Neither: no attribution, and a missing Service neither.
        let deployments = vec![deployment("api", "api")];
        assert_eq!(
            deployment_for_service(&services, &deployments, "web-svc"),
            None
        );
        assert_eq!(
            deployment_for_service(&services, &deployments, "nope"),
            None
        );

        assert_eq!(
            final_response_status(b"HTTP/1.1 200 OK\r\n\r\n"),
            Some(Some(200))
        );
        assert_eq!(
            final_response_status(b"HTTP/1.0 503 Service Unavailable\r\n"),
            Some(Some(503))
        );
        assert_eq!(final_response_status(b"garbage\r\n"), Some(None));
        assert_eq!(final_response_status(b"garbage"), Some(None));
        assert_eq!(final_response_status(b"HTTP/1.1 20\r\n"), Some(None));
        // A status line split across reads waits for more bytes.
        assert_eq!(final_response_status(b""), None);
        assert_eq!(final_response_status(b"HTTP/1.1 "), None);
        assert_eq!(final_response_status(b"HTTP/1.1 20"), None);
        // Interim 1xx heads are skipped; 101 is final.
        assert_eq!(
            final_response_status(b"HTTP/1.1 103 Early Hints\r\nLink: </a>\r\n\r\n"),
            None
        );
        assert_eq!(
            final_response_status(
                b"HTTP/1.1 103 Early Hints\r\n\r\nHTTP/1.1 500 Internal Server Error\r\n"
            ),
            Some(Some(500))
        );
        assert_eq!(
            final_response_status(b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\n"),
            Some(Some(200))
        );
        assert_eq!(
            final_response_status(b"HTTP/1.1 101 Switching Protocols\r\n"),
            Some(Some(101))
        );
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
    fn route_matches_the_percent_decoded_path() {
        let ingresses = vec![ingress(
            "shop",
            vec![
                rule("shop.example.com", "/", "web", 80),
                rule("shop.example.com", "/api", "api", 8080),
            ],
        )];
        let backend_of = |path: &str| {
            route(&ingresses, "shop.example.com", path).map(|(_, r)| r.backend_service.as_str())
        };
        // A plain path matches exactly as before.
        assert_eq!(backend_of("/api/users"), Some("api"));
        assert_eq!(backend_of("/apix"), Some("web"));
        // Encoded forms route by their decoded form, including an
        // encoded slash making the element boundary and a decoded
        // byte that is not UTF-8.
        assert_eq!(backend_of("/api%2Fv1/items"), Some("api"));
        assert_eq!(backend_of("/%61pi/items"), Some("api"));
        assert_eq!(backend_of("/api%2f%FF"), Some("api"));
        // An invalid or truncated escape stays literal: `/api%zz`
        // would match `/api` if the escape were dropped, and must not.
        assert_eq!(backend_of("/api%zz"), Some("web"));
        assert_eq!(backend_of("/api%2"), Some("web"));
        assert_eq!(backend_of("/api%"), Some("web"));
        assert_eq!(percent_decode_path("/a%2G+b"), b"/a%2G+b");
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
            backend(std::slice::from_ref(&ready), &[], &rule).unwrap().0,
            "10.96.0.1:80".parse::<SocketAddr>().unwrap()
        );
        assert!(backend(&[], &[], &rule)
            .unwrap_err()
            .contains("does not exist"));
        let pending = service("web", None, 80, vec![endpoint("web-0", Some(NODE))]);
        assert!(backend(&[pending], &[], &rule)
            .unwrap_err()
            .contains("no cluster IP"));
        let wrong_port = service(
            "web",
            Some("10.96.0.1"),
            443,
            vec![endpoint("web-0", Some(NODE))],
        );
        assert!(backend(&[wrong_port], &[], &rule)
            .unwrap_err()
            .contains("does not serve TCP port 80"));
        // Ready endpoints only on another Node still serve: the proxy
        // dials remote Pod IPs cluster-wide (fleetr#133), so this is
        // not a 503.
        let remote = service(
            "web",
            Some("10.96.0.1"),
            80,
            vec![endpoint("web-0", Some("n2"))],
        );
        assert_eq!(
            backend(&[remote], &[], &rule).unwrap().0,
            "10.96.0.1:80".parse::<SocketAddr>().unwrap()
        );
        let none = service("web", Some("10.96.0.1"), 80, vec![]);
        assert!(backend(&[none], &[], &rule)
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

    /// Indicator recording (fleetr#236) through real requests: a
    /// served request counts as a request, the Ingress's own 503
    /// counts as an error, and an unmatched 404 records nothing.
    /// Fails if recording is dropped from any exit path.
    #[tokio::test]
    async fn routed_requests_record_indicator_outcomes() {
        let web_addr = backend_server("web").await;
        let mut services = vec![service(
            "web",
            Some("127.0.0.1"),
            web_addr.port(),
            vec![endpoint("web-0", Some(NODE))],
        )];
        let ingresses = vec![ingress(
            "shop",
            vec![rule("shop.example.com", "/", "web", web_addr.port())],
        )];
        let deployments = vec![Deployment {
            metadata: ObjectMeta {
                name: "web".into(),
                ..Default::default()
            },
            spec: DeploymentSpec {
                selector: [("app".into(), "web".into())].into_iter().collect(),
                ..Default::default()
            },
            status: DeploymentStatus::default(),
        }];
        let indicators = Arc::new(IndicatorTracker::new());
        let mut controller = IngressController::with_shared(
            Some("127.0.0.1:0".parse().unwrap()),
            None,
            Arc::new(ActivityTracker::new()),
            indicators.clone(),
        );
        controller
            .reconcile(&ingresses, &services, &deployments)
            .await;
        let addr = controller.bound_addr().expect("listener bound");
        let get = |host: &str| {
            let raw = format!("GET / HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n");
            async move { request(addr, &raw).await }
        };
        assert!(get("shop.example.com").await.contains("200 OK"));
        assert!(get("other.example.com").await.contains("404"));
        services[0].status.endpoints.clear();
        controller
            .reconcile(&ingresses, &services, &deployments)
            .await;
        assert!(get("shop.example.com").await.contains("503"));
        let snapshot = indicators.snapshot();
        assert_eq!(snapshot.len(), 1, "{snapshot:?}");
        assert_eq!(snapshot[0].deployment, "web");
        assert_eq!(
            (snapshot[0].requests_total, snapshot[0].errors_total),
            (2, 1),
            "{snapshot:?}"
        );
    }

    /// Indicator recording through both layers (fleetr#245): a
    /// request through Ingress, which dials the Service cluster IP
    /// through the real Service proxy, is counted exactly once --
    /// with the backend's 500 as the error, not the proxy's
    /// successful TCP connect -- and a direct cluster-IP connection
    /// afterwards is counted once by the proxy. Fails if both
    /// layers record the Ingress request (double count), if only
    /// the proxy records it (the 500 becomes a success), or if the
    /// Ingress mark swallows the direct connection.
    #[tokio::test]
    async fn ingress_request_through_proxy_counts_exactly_once() {
        // Backend answering 500 to every request.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend_addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    return;
                };
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let _ = stream.read(&mut buf).await;
                    let _ = stream
                        .write_all(
                            b"HTTP/1.1 500 Internal Server Error\r\n\
                              Content-Length: 3\r\nConnection: close\r\n\r\nbad",
                        )
                        .await;
                    let _ = stream.shutdown().await;
                });
            }
        });
        // The Service proxy listens on the cluster IP (loopback
        // here) and forwards to the backend endpoint.
        let proxy_port = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let mut svc = service(
            "web",
            Some("127.0.0.1"),
            proxy_port,
            vec![Endpoint {
                pod: "web-0".into(),
                ip: "127.0.0.1".into(),
                node: Some(NODE.into()),
            }],
        );
        svc.spec.ports[0].target_port = backend_addr.port();
        let services = vec![svc];
        let deployments = vec![Deployment {
            metadata: ObjectMeta {
                name: "web".into(),
                ..Default::default()
            },
            spec: DeploymentSpec {
                selector: [("app".into(), "web".into())].into_iter().collect(),
                ..Default::default()
            },
            status: DeploymentStatus::default(),
        }];
        let indicators = Arc::new(IndicatorTracker::new());
        let activity = Arc::new(ActivityTracker::new());
        let mut proxy =
            crate::proxy::ServiceProxy::with_shared(activity.clone(), indicators.clone());
        let mut rt = fleetr_agent::sync::fake::FakeRuntime::default();
        proxy
            .reconcile(NODE, &services, &deployments, &mut rt)
            .await;
        let ingresses = vec![ingress(
            "shop",
            vec![rule("shop.example.com", "/", "web", proxy_port)],
        )];
        let mut controller = IngressController::with_shared(
            Some("127.0.0.1:0".parse().unwrap()),
            None,
            activity,
            indicators.clone(),
        );
        controller
            .reconcile(&ingresses, &services, &deployments)
            .await;
        let addr = controller.bound_addr().expect("listener bound");
        let totals = |indicators: &IndicatorTracker| {
            let snapshot = indicators.snapshot();
            assert_eq!(snapshot.len(), 1, "{snapshot:?}");
            (snapshot[0].requests_total, snapshot[0].errors_total)
        };
        // Through Ingress and the proxy: one request, one error
        // (the backend 500), not two requests or a success.
        let out = request(
            addr,
            "GET / HTTP/1.1\r\nHost: shop.example.com\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(out.contains("500"), "{out}");
        assert_eq!(totals(&indicators), (1, 1));
        // Directly to the cluster IP: the proxy counts it once, as
        // a served connection (it cannot see the 500).
        let cluster_addr = SocketAddr::from(([127, 0, 0, 1], proxy_port));
        let out = request(
            cluster_addr,
            "GET / HTTP/1.1\r\nHost: web\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(out.contains("500"), "{out}");
        assert_eq!(totals(&indicators), (2, 1));
    }

    /// Indicator recording (fleetr#236) when the final status is
    /// not in the first TCP chunk: a status line split across
    /// writes still records the healthy 200, and an interim 103
    /// head before a final 500 records the error. Fails if only
    /// the first chunk is parsed.
    #[tokio::test]
    async fn split_and_interim_status_lines_record_final_outcome() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend_addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    return;
                };
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut chunk = [0u8; 4096];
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
                    let path = head.split_whitespace().nth(1).unwrap_or("?");
                    if path == "/split" {
                        let _ = stream.write_all(b"HTTP/1.1 ").await;
                        tokio::time::sleep(Duration::from_millis(200)).await;
                        let _ = stream
                            .write_all(
                                b"200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
                            )
                            .await;
                    } else {
                        let _ = stream
                            .write_all(
                                b"HTTP/1.1 103 Early Hints\r\nLink: </style.css>; rel=preload\r\n",
                            )
                            .await;
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        let _ = stream
                            .write_all(
                                b"\r\nHTTP/1.1 500 Internal Server Error\r\nContent-Length: 3\r\nConnection: close\r\n\r\nbad",
                            )
                            .await;
                    }
                });
            }
        });
        let services = vec![service(
            "web",
            Some("127.0.0.1"),
            backend_addr.port(),
            vec![endpoint("web-0", Some(NODE))],
        )];
        let ingresses = vec![ingress(
            "shop",
            vec![rule("shop.example.com", "/", "web", backend_addr.port())],
        )];
        let deployments = vec![Deployment {
            metadata: ObjectMeta {
                name: "web".into(),
                ..Default::default()
            },
            spec: DeploymentSpec {
                selector: [("app".into(), "web".into())].into_iter().collect(),
                ..Default::default()
            },
            status: DeploymentStatus::default(),
        }];
        let indicators = Arc::new(IndicatorTracker::new());
        let mut controller = IngressController::with_shared(
            Some("127.0.0.1:0".parse().unwrap()),
            None,
            Arc::new(ActivityTracker::new()),
            indicators.clone(),
        );
        controller
            .reconcile(&ingresses, &services, &deployments)
            .await;
        let addr = controller.bound_addr().expect("listener bound");
        let get = |path: &str| {
            let raw = format!(
                "GET {path} HTTP/1.1\r\nHost: shop.example.com\r\nConnection: close\r\n\r\n"
            );
            async move { request(addr, &raw).await }
        };
        let totals = |indicators: &IndicatorTracker| {
            let snapshot = indicators.snapshot();
            assert_eq!(snapshot.len(), 1, "{snapshot:?}");
            (snapshot[0].requests_total, snapshot[0].errors_total)
        };
        assert!(get("/split").await.contains("200 OK"));
        assert_eq!(totals(&indicators), (1, 0));
        let interim = get("/interim").await;
        assert!(interim.contains("103 Early Hints"), "{interim}");
        assert!(interim.contains("500 Internal Server Error"), "{interim}");
        assert_eq!(totals(&indicators), (2, 1));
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
        let mut controller = IngressController::new(Some("127.0.0.1:0".parse().unwrap()), None);
        controller.reconcile(&ingresses, &services, &[]).await;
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
        // An encoded path routes by its decoded form but is forwarded
        // byte-identical: the backend sees the escape, not `/api/users`.
        let out = request(
            addr,
            "GET /api%2Fusers HTTP/1.1\r\nHost: shop.example.com\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(out.contains("api /api%2Fusers"), "{out}");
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
        controller.reconcile(&ingresses, &services, &[]).await;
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
        controller.reconcile(&ingresses, &services, &[]).await;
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
        let mut controller = IngressController::new(Some("127.0.0.1:0".parse().unwrap()), None);
        controller.reconcile(&ingresses, &services, &[]).await;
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
        let mut controller = IngressController::new(Some("127.0.0.1:0".parse().unwrap()), None);
        controller.reconcile(&ingresses, &services, &[]).await;
        let addr = controller.bound_addr().unwrap();
        let out = request(
            addr,
            "GET / HTTP/1.1\r\nHost: shop.example.com\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(out.contains("502 Bad Gateway"), "{out}");
        controller.clear();
    }

    #[test]
    fn tls_spec_parse_and_host_matching() {
        let spec =
            parse_tls_cert_spec("Shop.Example.com=/etc/fleetr/shop.crt,/etc/fleetr/shop.key")
                .unwrap();
        assert_eq!(spec.host, "shop.example.com");
        assert_eq!(spec.cert_path, PathBuf::from("/etc/fleetr/shop.crt"));
        assert_eq!(spec.key_path, PathBuf::from("/etc/fleetr/shop.key"));
        assert!(parse_tls_cert_spec("*.example.com=c.pem,k.pem").is_ok());
        for bad in [
            "shop.example.com",
            "shop.example.com=only-cert.pem",
            "=c.pem,k.pem",
            "not a host=c.pem,k.pem",
            "*.=c.pem,k.pem",
            "shop.example.com=,k.pem",
            "shop.example.com=c.pem,",
        ] {
            assert!(parse_tls_cert_spec(bad).is_err(), "{bad}");
        }
        assert!(tls_host_matches("shop.example.com", "SHOP.example.com"));
        assert!(!tls_host_matches("shop.example.com", "other.example.com"));
        assert!(tls_host_matches("*.example.com", "shop.example.com"));
        // One label only, and the bare domain is not covered.
        assert!(!tls_host_matches("*.example.com", "a.b.example.com"));
        assert!(!tls_host_matches("*.example.com", "example.com"));
        assert!(san_covers("*.example.com", "shop.example.com"));
        assert!(san_covers("*.example.com", "*.example.com"));
        assert!(!san_covers("shop.example.com", "*.example.com"));
        // Exact beats wildcard; absent/unknown SNI selects nothing.
        let certs = vec![
            ("*.example.com".to_string(), "wild"),
            ("shop.example.com".to_string(), "exact"),
        ];
        assert_eq!(
            select_cert(&certs, Some("shop.example.com")),
            Some(&"exact")
        );
        assert_eq!(select_cert(&certs, Some("api.example.com")), Some(&"wild"));
        assert_eq!(select_cert(&certs, Some("example.com")), None);
        assert_eq!(select_cert(&certs, None), None);
    }

    /// A spec whose PEM files hold a fresh leaf for `host` from `ca`,
    /// written under a per-test temp directory.
    fn tls_spec(dir_name: &str, ca: &fleetr_pki::Ca, host: &str) -> TlsCertSpec {
        let dir = std::env::temp_dir().join(format!(
            "fleetr-ingress-tls-{}-{dir_name}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let leaf = ca
            .issue_with(
                host,
                fleetr_pki::Usage::Server,
                std::time::SystemTime::now(),
                Duration::from_secs(3600),
            )
            .unwrap();
        let pem = leaf.to_pem();
        let split = pem.find("-----BEGIN PRIVATE KEY-----").unwrap();
        let cert_path = dir.join(format!("{host}.crt"));
        let key_path = dir.join(format!("{host}.key"));
        std::fs::write(&cert_path, &pem[..split]).unwrap();
        std::fs::write(&key_path, &pem[split..]).unwrap();
        TlsCertSpec {
            host: host.into(),
            cert_path,
            key_path,
        }
    }

    fn test_ca() -> fleetr_pki::Ca {
        fleetr_pki::Ca::generate(
            "ingress-test-ca",
            std::time::SystemTime::now(),
            Duration::from_secs(3600),
        )
        .unwrap()
    }

    #[test]
    fn load_tls_rejects_bad_specs_by_name() {
        assert!(load_tls(&[]).unwrap().is_none());
        let ca = test_ca();
        let good = tls_spec("load", &ca, "shop.example.com");
        assert!(load_tls(std::slice::from_ref(&good)).unwrap().is_some());
        // Duplicate host.
        let err = load_tls(&[good.clone(), good.clone()]).unwrap_err();
        assert!(err.contains("duplicate"), "{err}");
        // Missing file names the host and path.
        let mut missing = good.clone();
        missing.cert_path = PathBuf::from("/nonexistent/shop.crt");
        let err = load_tls(&[missing]).unwrap_err();
        assert!(
            err.contains("shop.example.com") && err.contains("shop.crt"),
            "{err}"
        );
        // Garbage PEM.
        let dir = good.cert_path.parent().unwrap().to_path_buf();
        std::fs::write(dir.join("garbage.crt"), "not a pem\n").unwrap();
        let mut garbage = good.clone();
        garbage.cert_path = dir.join("garbage.crt");
        assert!(load_tls(&[garbage]).is_err());
        // A certificate for another host paired with this host.
        let other = tls_spec("load", &ca, "other.example.com");
        let mut mismatched = good.clone();
        mismatched.cert_path = other.cert_path.clone();
        mismatched.key_path = other.key_path.clone();
        let err = load_tls(&[mismatched]).unwrap_err();
        assert!(err.contains("does not cover"), "{err}");
        // Right certificate, wrong key.
        let mut wrong_key = good.clone();
        wrong_key.key_path = other.key_path;
        let err = load_tls(&[wrong_key]).unwrap_err();
        assert!(err.contains("does not match"), "{err}");
        // A wildcard host needs a wildcard (or exact-pattern) SAN; a
        // single-host certificate does not cover it.
        let mut wild = good;
        wild.host = "*.example.com".into();
        assert!(load_tls(&[wild]).is_err());
    }

    fn tls_client(ca: &fleetr_pki::Ca) -> tokio_rustls::TlsConnector {
        let mut roots = rustls::RootCertStore::empty();
        roots.add(ca.cert().clone()).unwrap();
        let mut config = rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
        config.alpn_protocols = vec![b"http/1.1".to_vec()];
        tokio_rustls::TlsConnector::from(Arc::new(config))
    }

    async fn https_request(
        addr: SocketAddr,
        connector: &tokio_rustls::TlsConnector,
        server_name: rustls_pki_types::ServerName<'static>,
        raw: &str,
    ) -> Result<String, String> {
        let tcp = TcpStream::connect(addr).await.map_err(|e| e.to_string())?;
        let mut stream =
            tokio::time::timeout(Duration::from_secs(5), connector.connect(server_name, tcp))
                .await
                .map_err(|_| "handshake timed out".to_string())?
                .map_err(|e| e.to_string())?;
        stream
            .write_all(raw.as_bytes())
            .await
            .map_err(|e| e.to_string())?;
        let mut out = String::new();
        tokio::time::timeout(Duration::from_secs(5), stream.read_to_string(&mut out))
            .await
            .map_err(|_| "response timed out".to_string())?
            .map_err(|e| e.to_string())?;
        Ok(out)
    }

    #[tokio::test]
    async fn https_terminates_by_sni_and_http_keeps_serving() {
        let web_addr = backend_server("web").await;
        let services = vec![service(
            "web",
            Some("127.0.0.1"),
            web_addr.port(),
            vec![endpoint("web-0", Some(NODE))],
        )];
        let ingresses = vec![ingress(
            "shop",
            vec![rule("shop.example.com", "/", "web", web_addr.port())],
        )];
        let ca = test_ca();
        let spec = tls_spec("e2e", &ca, "shop.example.com");
        let tls = TlsListener::load("127.0.0.1:0".parse().unwrap(), &[spec])
            .unwrap()
            .expect("TLS configured");
        let mut controller =
            IngressController::new(Some("127.0.0.1:0".parse().unwrap()), Some(tls));
        controller.reconcile(&ingresses, &services, &[]).await;
        let http_addr = controller.bound_addr().unwrap();
        let tls_addr = controller.tls_bound_addr().expect("TLS listener bound");
        let connector = tls_client(&ca);
        let shop: rustls_pki_types::ServerName<'static> = "shop.example.com".try_into().unwrap();

        // HTTPS with matching SNI and Host reaches the plain-HTTP backend.
        let out = https_request(
            tls_addr,
            &connector,
            shop.clone(),
            "GET / HTTP/1.1\r\nHost: shop.example.com\r\nConnection: close\r\n\r\n",
        )
        .await
        .unwrap();
        assert!(out.contains("200 OK") && out.contains("web / "), "{out}");
        // No Host header: routes by the SNI host.
        let out = https_request(tls_addr, &connector, shop.clone(), "GET / HTTP/1.0\r\n\r\n")
            .await
            .unwrap();
        assert!(out.contains("200 OK") && out.contains("web / "), "{out}");
        // Host disagreeing with SNI: 421, backend never reached.
        let out = https_request(
            tls_addr,
            &connector,
            shop,
            "GET / HTTP/1.1\r\nHost: other.example.com\r\nConnection: close\r\n\r\n",
        )
        .await
        .unwrap();
        assert!(out.contains("421 Misdirected Request"), "{out}");
        assert!(!out.contains("web /"), "backend reached: {out}");
        // Wrong SNI: the handshake fails cleanly, no certificate for
        // another host is presented.
        let other: rustls_pki_types::ServerName<'static> = "other.example.com".try_into().unwrap();
        assert!(
            https_request(tls_addr, &connector, other, "GET / HTTP/1.1\r\n\r\n")
                .await
                .is_err(),
            "unknown SNI must fail the handshake"
        );
        // Absent SNI (an IP server name sends none): also fails.
        let ip: rustls_pki_types::ServerName<'static> =
            std::net::IpAddr::from([127, 0, 0, 1]).into();
        assert!(
            https_request(tls_addr, &connector, ip, "GET / HTTP/1.1\r\n\r\n")
                .await
                .is_err(),
            "absent SNI must fail the handshake"
        );
        // Plain HTTP keeps serving alongside HTTPS (no redirect), and
        // plain HTTP spoken to the TLS port gets no HTTP answer.
        let out = request(
            http_addr,
            "GET / HTTP/1.1\r\nHost: shop.example.com\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(out.contains("200 OK") && out.contains("web / "), "{out}");
        let mut raw = TcpStream::connect(tls_addr).await.unwrap();
        raw.write_all(b"GET / HTTP/1.1\r\nHost: shop.example.com\r\n\r\n")
            .await
            .unwrap();
        // The only answer is a TLS alert, then the connection closes:
        // no HTTP response is ever spoken on the TLS port.
        let mut buf = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), raw.read_to_end(&mut buf))
            .await
            .expect("TLS port must close, not hang")
            .unwrap();
        assert!(
            !String::from_utf8_lossy(&buf).contains("HTTP"),
            "plain HTTP on the TLS port got an HTTP answer: {buf:?}"
        );
        // Clearing closes the TLS listener too (lease fenced).
        controller.clear();
        assert_eq!(controller.tls_bound_addr(), None);
        assert!(TcpStream::connect(tls_addr).await.is_err());
    }

    /// Replace the PEM files behind `spec` with a fresh leaf for its
    /// host from `ca` -- an operator rotating the certificate.
    fn rotate_leaf(spec: &TlsCertSpec, ca: &fleetr_pki::Ca) {
        let leaf = ca
            .issue_with(
                &spec.host,
                fleetr_pki::Usage::Server,
                std::time::SystemTime::now(),
                Duration::from_secs(3600),
            )
            .unwrap();
        let pem = leaf.to_pem();
        let split = pem.find("-----BEGIN PRIVATE KEY-----").unwrap();
        std::fs::write(&spec.cert_path, &pem[..split]).unwrap();
        std::fs::write(&spec.key_path, &pem[split..]).unwrap();
    }

    #[tokio::test]
    async fn tls_certificate_rotation_reloads_without_dropping_the_listener() {
        let web_addr = backend_server("web").await;
        let services = vec![service(
            "web",
            Some("127.0.0.1"),
            web_addr.port(),
            vec![endpoint("web-0", Some(NODE))],
        )];
        let ingresses = vec![ingress(
            "shop",
            vec![rule("shop.example.com", "/", "web", web_addr.port())],
        )];
        // Two CAs, so which certificate is presented is observable by
        // which client can verify it -- not by trusting a log line.
        let ca_old = test_ca();
        let ca_new = test_ca();
        let spec = tls_spec("rotate", &ca_old, "shop.example.com");
        let tls = TlsListener::load("127.0.0.1:0".parse().unwrap(), std::slice::from_ref(&spec))
            .unwrap()
            .expect("TLS configured");
        let mut controller = IngressController::new(None, Some(tls));
        controller.reconcile(&ingresses, &services, &[]).await;
        let tls_addr = controller.tls_bound_addr().expect("TLS listener bound");
        let shop: rustls_pki_types::ServerName<'static> = "shop.example.com".try_into().unwrap();
        let get = "GET / HTTP/1.1\r\nHost: shop.example.com\r\nConnection: close\r\n\r\n";
        let out = https_request(tls_addr, &tls_client(&ca_old), shop.clone(), get)
            .await
            .unwrap();
        assert!(out.contains("200 OK") && out.contains("web / "), "{out}");
        assert_eq!(controller.tls_reload_error(), None);

        // An established connection, opened on the old certificate and
        // held across the rotation, still finishes its request.
        let tcp = TcpStream::connect(tls_addr).await.unwrap();
        let mut inflight = tls_client(&ca_old)
            .connect(shop.clone(), tcp)
            .await
            .unwrap();

        // Rotate to a certificate from the other CA: the next reconcile
        // presents it on the same listener address, and the old CA no
        // longer verifies what is presented.
        rotate_leaf(&spec, &ca_new);
        controller.reconcile(&ingresses, &services, &[]).await;
        assert_eq!(controller.tls_bound_addr(), Some(tls_addr));
        assert_eq!(controller.tls_reload_error(), None);
        let out = https_request(tls_addr, &tls_client(&ca_new), shop.clone(), get)
            .await
            .unwrap();
        assert!(out.contains("200 OK") && out.contains("web / "), "{out}");
        assert!(
            https_request(tls_addr, &tls_client(&ca_old), shop.clone(), get)
                .await
                .is_err(),
            "the old certificate must no longer be presented"
        );
        inflight.write_all(get.as_bytes()).await.unwrap();
        let mut out = String::new();
        tokio::time::timeout(Duration::from_secs(5), inflight.read_to_string(&mut out))
            .await
            .expect("in-flight connection must not hang")
            .unwrap();
        assert!(out.contains("200 OK") && out.contains("web / "), "{out}");

        // A reconcile with unchanged files swaps nothing.
        controller.reconcile(&ingresses, &services, &[]).await;
        assert_eq!(controller.tls_reload_error(), None);
        assert!(
            https_request(tls_addr, &tls_client(&ca_new), shop.clone(), get)
                .await
                .is_ok()
        );

        // An invalid replacement is rejected and the current
        // certificate keeps serving, with the error surfaced.
        std::fs::write(&spec.cert_path, "not a pem\n").unwrap();
        controller.reconcile(&ingresses, &services, &[]).await;
        let err = controller
            .tls_reload_error()
            .expect("rejected rotation surfaces its error");
        assert!(err.contains("shop.example.com"), "{err}");
        let out = https_request(tls_addr, &tls_client(&ca_new), shop.clone(), get)
            .await
            .unwrap();
        assert!(out.contains("200 OK") && out.contains("web / "), "{out}");

        // A half-finished rotation (new certificate, stale key) is
        // rejected the same way.
        rotate_leaf(&spec, &ca_old);
        std::fs::write(&spec.key_path, "not a pem\n").unwrap();
        controller.reconcile(&ingresses, &services, &[]).await;
        assert!(controller.tls_reload_error().is_some());
        assert!(
            https_request(tls_addr, &tls_client(&ca_new), shop.clone(), get)
                .await
                .is_ok()
        );

        // Completing the rotation recovers: error cleared, the new
        // certificate presented, still the same listener.
        rotate_leaf(&spec, &ca_old);
        controller.reconcile(&ingresses, &services, &[]).await;
        assert_eq!(controller.tls_bound_addr(), Some(tls_addr));
        assert_eq!(controller.tls_reload_error(), None);
        let out = https_request(tls_addr, &tls_client(&ca_old), shop, get)
            .await
            .unwrap();
        assert!(out.contains("200 OK") && out.contains("web / "), "{out}");
    }

    /// A routed request is activity for its backend Service even
    /// when refused `503` for lack of a ready endpoint (the asleep
    /// wake signal, fleetr#141); an unmatched request records
    /// nothing.
    #[tokio::test]
    async fn routed_request_is_activity_even_when_backend_has_no_endpoint() {
        let services = vec![service("web", Some("127.0.0.1"), 8080, vec![])];
        let ingresses = vec![ingress(
            "shop",
            vec![rule("shop.example.com", "/", "web", 8080)],
        )];
        let activity = Arc::new(ActivityTracker::new());
        let mut controller = IngressController::with_activity(
            Some("127.0.0.1:0".parse().unwrap()),
            None,
            activity.clone(),
        );
        controller.reconcile(&ingresses, &services, &[]).await;
        let addr = controller.bound_addr().expect("listener bound");
        let out = request(
            addr,
            "GET / HTTP/1.1\r\nHost: other.example.com\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(out.contains("404 Not Found"), "{out}");
        assert!(
            activity.report(now_ms()).0.services.is_empty(),
            "unmatched request is activity for nothing"
        );
        let out = request(
            addr,
            "GET / HTTP/1.1\r\nHost: shop.example.com\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(out.contains("503 Service Unavailable"), "{out}");
        let report = activity.report(now_ms()).0;
        assert!(
            report.services["web"].last_connection_ms > 0,
            "refused routed request must be recorded: {report:?}"
        );
    }

    /// An asleep scale-to-zero Deployment matching the test
    /// Service `web`'s selector (`app=web`).
    fn asleep_web() -> Deployment {
        let labels: std::collections::BTreeMap<String, String> =
            [("app".into(), "web".into())].into_iter().collect();
        Deployment {
            metadata: ObjectMeta {
                name: "web".into(),
                ..Default::default()
            },
            spec: DeploymentSpec {
                replicas: 1,
                selector: labels.clone(),
                template: PodTemplate {
                    labels,
                    ..Default::default()
                },
                scale_to_zero: Some(ScaleToZero {
                    idle_after_seconds: 60,
                    wake_replicas: 1,
                }),
                rollout: None,
            },
            status: DeploymentStatus {
                scaled_to_zero: true,
                scaled_to_zero_since_ms: 1_000,
                ..Default::default()
            },
        }
    }

    /// Wake-up hold through Ingress (fleetr#142): a request to an
    /// asleep backend with zero endpoints is not answered 503 at
    /// once; it is dialled through the proxy (here a stand-in
    /// listener that answers only after a delay, as the proxy
    /// does once the woken Pod is ready) and served. Fails if the
    /// zero-endpoint check 503s an asleep backend or the
    /// first-response wait does not extend past the hold.
    #[tokio::test]
    async fn asleep_backend_request_is_held_and_then_served() {
        // Stand-in for the proxy holding the connection: accept,
        // wait, then answer like the woken backend.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_millis(500)).await;
            let _ = stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
                .await;
            let _ = stream.shutdown().await;
        });
        let services = vec![service("web", Some("127.0.0.1"), proxy_addr.port(), vec![])];
        let ingresses = vec![ingress(
            "shop",
            vec![rule("shop.example.com", "/", "web", proxy_addr.port())],
        )];
        let mut controller = IngressController::new(Some("127.0.0.1:0".parse().unwrap()), None);
        controller
            .reconcile(&ingresses, &services, &[asleep_web()])
            .await;
        let addr = controller.bound_addr().expect("listener bound");
        let started = std::time::Instant::now();
        let out = request(
            addr,
            "GET / HTTP/1.1\r\nHost: shop.example.com\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(out.contains("200 OK") && out.contains("ok"), "{out}");
        assert!(
            started.elapsed() >= Duration::from_millis(500),
            "request must be held for the wake, answered after {:?}",
            started.elapsed()
        );
        controller.clear();
    }

    /// Wake-up hold expiry through Ingress (fleetr#142): when the
    /// held connection closes without an answer (the proxy's cap
    /// expired with no endpoint), the request is answered 503 --
    /// not 502, and not before the hold. The cap is shrunk for
    /// the test; the production cap is 60 s.
    #[tokio::test]
    async fn asleep_backend_hold_expiry_is_503_not_502() {
        // Stand-in proxy: hold briefly, then close unanswered.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_millis(400)).await;
            drop(stream);
        });
        let services = vec![service("web", Some("127.0.0.1"), proxy_addr.port(), vec![])];
        let ingresses = vec![ingress(
            "shop",
            vec![rule("shop.example.com", "/", "web", proxy_addr.port())],
        )];
        let mut controller = IngressController::new(Some("127.0.0.1:0".parse().unwrap()), None);
        controller.wake_hold_cap = Duration::from_millis(400);
        controller
            .reconcile(&ingresses, &services, &[asleep_web()])
            .await;
        let addr = controller.bound_addr().expect("listener bound");
        let started = std::time::Instant::now();
        let out = request(
            addr,
            "GET / HTTP/1.1\r\nHost: shop.example.com\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(out.contains("503 Service Unavailable"), "{out}");
        assert!(
            started.elapsed() >= Duration::from_millis(400),
            "503 must come only after the hold, came after {:?}",
            started.elapsed()
        );
        controller.clear();
    }
    /// A controller routing shop.example.com to a backend at
    /// `backend_port`, with the idle bound shrunk for tests.
    async fn idle_controller(backend_port: u16, idle: Duration) -> (IngressController, SocketAddr) {
        let services = vec![service(
            "web",
            Some("127.0.0.1"),
            backend_port,
            vec![endpoint("web-0", Some(NODE))],
        )];
        let ingresses = vec![ingress(
            "shop",
            vec![rule("shop.example.com", "/", "web", backend_port)],
        )];
        let mut controller = IngressController::new(Some("127.0.0.1:0".parse().unwrap()), None);
        controller.idle_timeout = idle;
        controller.reconcile(&ingresses, &services, &[]).await;
        let addr = controller.bound_addr().expect("listener bound");
        (controller, addr)
    }

    /// Idle timeout (fleetr#206): a backend that sends part of a
    /// response and then stalls -- neither sending nor closing --
    /// is disconnected within a bounded multiple of the idle limit
    /// instead of holding the client. Without the timeout this
    /// hangs until the read deadline below fires.
    #[tokio::test]
    async fn stalled_backend_is_disconnected_after_idle_timeout() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend_port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut chunk = [0u8; 4096];
            let _ = stream.read(&mut chunk).await;
            let _ = stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nab")
                .await;
            // Stall: hold the socket open, send nothing more.
            tokio::time::sleep(Duration::from_secs(30)).await;
        });
        let idle = Duration::from_millis(200);
        let (mut controller, addr) = idle_controller(backend_port, idle).await;
        let started = std::time::Instant::now();
        let out = request(addr, "GET / HTTP/1.1\r\nHost: shop.example.com\r\n\r\n").await;
        assert!(out.contains("200 OK") && out.ends_with("ab"), "{out:?}");
        assert!(
            started.elapsed() < idle * 10,
            "stalled backend must be cut near the idle bound, took {:?}",
            started.elapsed()
        );
        controller.clear();
    }

    /// Idle timeout, other direction (fleetr#206): a client that
    /// stops sending mid-body after the backend's first byte (here
    /// a 100-continue) is disconnected within a bounded multiple
    /// of the idle limit instead of holding the backend.
    #[tokio::test]
    async fn stalled_client_is_disconnected_after_idle_timeout() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend_port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut chunk = [0u8; 4096];
            let _ = stream.read(&mut chunk).await;
            let _ = stream.write_all(b"HTTP/1.1 100 Continue\r\n\r\n").await;
            // Wait for the rest of the body, which never comes.
            let mut sink = Vec::new();
            let _ = stream.read_to_end(&mut sink).await;
        });
        let idle = Duration::from_millis(200);
        let (mut controller, addr) = idle_controller(backend_port, idle).await;
        let mut client = TcpStream::connect(addr).await.unwrap();
        client
            .write_all(
                b"POST / HTTP/1.1\r\nHost: shop.example.com\r\n\
                  Content-Length: 10\r\nExpect: 100-continue\r\n\r\nabc",
            )
            .await
            .unwrap();
        let started = std::time::Instant::now();
        let mut out = String::new();
        tokio::time::timeout(Duration::from_secs(5), client.read_to_string(&mut out))
            .await
            .expect("stalled client connection must be closed, not hang")
            .unwrap();
        assert!(out.contains("100 Continue"), "{out:?}");
        assert!(
            started.elapsed() < idle * 10,
            "stalled client must be cut near the idle bound, took {:?}",
            started.elapsed()
        );
        controller.clear();
    }

    /// Idle timeout is not a total-duration cap (fleetr#206): a
    /// backend trickling one byte well inside the idle limit, for
    /// several times the limit in total, delivers its whole
    /// response. Fails if activity does not reset the clock.
    #[tokio::test]
    async fn trickling_backend_is_not_cut_by_idle_timeout() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend_port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut chunk = [0u8; 4096];
            let _ = stream.read(&mut chunk).await;
            let _ = stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\nConnection: close\r\n\r\n")
                .await;
            for _ in 0..10 {
                tokio::time::sleep(Duration::from_millis(100)).await;
                if stream.write_all(b"x").await.is_err() {
                    return;
                }
            }
            let _ = stream.shutdown().await;
        });
        let idle = Duration::from_millis(300);
        let (mut controller, addr) = idle_controller(backend_port, idle).await;
        let started = std::time::Instant::now();
        let out = request(addr, "GET / HTTP/1.1\r\nHost: shop.example.com\r\n\r\n").await;
        assert!(out.ends_with("xxxxxxxxxx"), "{out:?}");
        assert!(
            started.elapsed() > idle * 3,
            "transfer must outlast several idle limits, took {:?}",
            started.elapsed()
        );
        controller.clear();
    }
}
