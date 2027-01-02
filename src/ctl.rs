//! `fleetr ctl`: the [`fleetr_ctl::Client`] trait over the mutual-TLS API client.
//!
//! The ctl library is synchronous and the API client async, so every call blocks on a
//! tokio [`Handle`]; call [`dispatch`] from a thread that is not a runtime worker (for
//! example inside `spawn_blocking`). Streaming commands (`get -w`, `describe -w`, `audit --follow`, `logs -f`)
//! go through [`fleetr_ctl::stream`]: each chunk is written and flushed as it arrives,
//! a closed stdout (`| head`) ends the stream cleanly, and [`wait_idle`] paces the
//! polls and stops on Ctrl-C or a closed stdout.
//!
//! `logs` is served through the API (`GET /v1/Pod/{name}/logs`), which fetches
//! the output from the agent of the Node the Pod is bound to.

use fleetr_api::api::{Audit, Error as ApiError, Event, EventType};
use fleetr_api::http::{
    At, AuditEntry, AuditFilter, Client as Http, ClientError, LogQuery, MetricsQuery, MetricsReport,
};
use fleetr_api::types::{
    Binding, Deployment, Ingress, Kind, Lease, Node, Pod, Role, Service, Volume, VolumeClaim,
};
use fleetr_ctl::{Client, Error, Flow};
use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::Value;
use std::io::{self, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::runtime::Handle;

/// How long one `events_after` poll collects watch events before returning its batch.
const COLLECT: Duration = Duration::from_millis(200);
/// Largest batch one `events_after` poll returns; the next poll resumes the cursor.
const MAX_BATCH: usize = 512;

pub struct NetClient {
    handle: Handle,
    servers: Vec<Http>,
}

impl NetClient {
    pub fn new(handle: Handle, servers: Vec<Http>) -> NetClient {
        NetClient { handle, servers }
    }

    /// Try each server in order until one answers; a refusal by the API is an answer.
    fn try_each<T, F, Fut>(&self, f: F) -> Result<T, Error>
    where
        F: Fn(Http) -> Fut,
        Fut: std::future::Future<Output = Result<T, ClientError>>,
    {
        let mut last = ClientError::Transport("no API server configured".into());
        for c in &self.servers {
            match self.handle.block_on(f(c.clone())) {
                Err(e) if fails_over(&e) => last = e,
                Err(e) => return Err(convert(e)),
                Ok(v) => return Ok(v),
            }
        }
        Err(convert(last))
    }
}

/// Whether a failed call should fail over to the next server: the server
/// never answered (`Transport`, `Timeout`) or could not serve it
/// (`Unavailable`). An API refusal is an answer and does not fail over.
/// `Timeout` used to arrive as `Transport` (fleetr-api#104), so it must
/// fail over to keep the pre-#104 behavior.
fn fails_over(e: &ClientError) -> bool {
    matches!(
        e,
        ClientError::Transport(_) | ClientError::Unavailable(_) | ClientError::Timeout(_)
    )
}

/// Whether the server never answered at all (`Transport`, `Timeout`).
/// `logs` and `top` fail over only then: an `Unavailable` there is the
/// route's answer, not a reason to retry the next server.
fn no_answer(e: &ClientError) -> bool {
    matches!(e, ClientError::Transport(_) | ClientError::Timeout(_))
}

fn convert(e: ClientError) -> Error {
    match e {
        ClientError::Api(e) => Error::Api(e),
        ClientError::BadRequest(m) => Error::Manifest(format!("bad request: {m}")),
        ClientError::Transport(m) => Error::Manifest(format!("cannot reach a server: {m}")),
        ClientError::Timeout(d) => Error::Manifest(format!("request timed out after {d:?}")),
        ClientError::Unavailable(m) => Error::Manifest(format!("cluster unavailable: {m}")),
        // A 429 (fleetr-api#155: the Pod incarnation already holds the
        // maximum unexpired leaves) is the server's answer, not a
        // transport failure, so `fails_over` stays false for it.
        ClientError::TooManyRequests(m) => Error::Manifest(format!("too many requests: {m}")),
        ClientError::Forbidden(m) => Error::Manifest(match denial_hint(&m) {
            Some(hint) => format!("permission denied: {m}\n{hint}"),
            None => format!("permission denied: {m}"),
        }),
    }
}

/// The grant that would allow a denied request, as one hint line
/// (docs/rbac.md section 4): ctl surfaces the 403 verbatim plus this line.
/// It does not read current bindings to explain further: the denied
/// identity usually cannot read policy either. `None` for a message that
/// is not the stable RBAC denial shape, and for the transient
/// snapshot-not-ready denial.
fn denial_hint(message: &str) -> Option<String> {
    let rest = message.strip_prefix("forbidden: identity ")?;
    // The identity is a JSON-quoted string; parse it as one.
    let mut stream = serde_json::Deserializer::from_str(rest).into_iter::<String>();
    let identity = stream.next()?.ok()?;
    let rest = rest[stream.byte_offset()..].strip_prefix(" may not ")?;
    if rest.contains("(policy snapshot not ready)") || !rest.contains("(no matching rule") {
        return None;
    }
    let (verb, rest) = rest.split_once(' ')?;
    let grant = if let Some(missing) = rest
        .strip_prefix("all kinds (no matching rule; missing watch on ")
        .and_then(|r| r.strip_suffix(')'))
    {
        // Watch-all names the first missing kind.
        format!("watch on {missing}")
    } else if rest.starts_with('(') {
        // Kindless verb (plan, audit).
        verb.to_string()
    } else {
        let target = rest.split_whitespace().next()?;
        let kind = target.split('/').next()?;
        // Only a real kind name earns a hint; anything else is not the
        // stable shape (e.g. the escalation guard's message).
        fleetr_ctl::parse_kind(kind).ok()?;
        format!("{verb} {kind}")
    };
    Some(format!(
        "hint: a Binding for identity {identity:?} to a Role granting {grant} would allow this"
    ))
}

/// Run one ctl command, writing its output to `out` (flushed per chunk when streaming).
/// A closed stdout ends either form cleanly, so `fleetr ctl get pod -w | head -1`
/// exits 0 instead of panicking on `EPIPE` or polling forever.
pub fn dispatch(
    cli: fleetr_ctl::Cli,
    client: &mut dyn Client,
    read: &mut dyn FnMut(&str) -> io::Result<String>,
    out: &mut dyn Write,
    idle: &mut dyn FnMut() -> Flow,
) -> Result<(), Error> {
    let mut write_error = None;
    if fleetr_ctl::is_streaming(&cli) {
        fleetr_ctl::stream(
            cli,
            client,
            &mut |chunk| emit(out, chunk, &mut write_error),
            idle,
        )?;
    } else {
        let text = fleetr_ctl::run(cli, client, read)?;
        emit(out, &text, &mut write_error);
    }
    match write_error {
        Some(e) => Err(Error::Manifest(format!("writing output: {e}"))),
        None => Ok(()),
    }
}

/// Write one chunk and flush it. `BrokenPipe` is a clean stop; any other write error
/// also stops the stream but is recorded in `write_error` for [`dispatch`] to report.
fn emit(out: &mut dyn Write, chunk: &str, write_error: &mut Option<io::Error>) -> Flow {
    match out.write_all(chunk.as_bytes()).and_then(|()| out.flush()) {
        Ok(()) => Flow::Continue,
        Err(e) if e.kind() == io::ErrorKind::BrokenPipe => Flow::Stop,
        Err(e) => {
            *write_error = Some(e);
            Flow::Stop
        }
    }
}

/// Pace one streaming poll: sleep up to `interval`, stopping early once Ctrl-C was
/// seen (`interrupted`, set by the binary's signal handler) or stdout was closed.
/// The stdout check matters when the initial chunk fit in the pipe buffer before
/// `head` exited: no later write would fail, so without it the stream would poll on.
pub fn wait_idle(interrupted: &AtomicBool, interval: Duration) -> Flow {
    let step = Duration::from_millis(25);
    let mut waited = Duration::ZERO;
    loop {
        if interrupted.load(Ordering::Relaxed) || stdout_closed() {
            return Flow::Stop;
        }
        if waited >= interval {
            return Flow::Continue;
        }
        std::thread::sleep(step.min(interval - waited));
        waited += step;
    }
}

/// Whether stdout's reader is gone (a pipe whose read end closed). Regular files and
/// terminals never report this; a write to them fails through [`emit`] instead.
#[cfg(unix)]
fn stdout_closed() -> bool {
    let mut pfd = libc::pollfd {
        fd: libc::STDOUT_FILENO,
        events: 0,
        revents: 0,
    };
    // SAFETY: `poll` reads and writes the single `pollfd` above; the timeout is 0, so
    // it only reports the current state of stdout and touches no other memory.
    let ready = unsafe { libc::poll(&mut pfd, 1, 0) };
    ready > 0 && pfd.revents & (libc::POLLERR | libc::POLLHUP) != 0
}

#[cfg(not(unix))]
fn stdout_closed() -> bool {
    false
}

/// Collect one batch from the server's watch stream: every event after `after` that
/// arrives within [`COLLECT`], plus the cursor to resume from. The stream is reopened
/// on every poll, so an event lost to the collect timeout is redelivered by the next
/// poll (the cursor only advances past delivered events). With `after: None` the
/// watch starts at the oldest retained revision, like the in-process client: a
/// `TooOld` answer names that revision and the watch retries from it. An explicit
/// cursor that was compacted away stays a `TooOld` error, never a silent resync.
async fn collect_watch(
    client: Http,
    kind: Option<Kind>,
    after: Option<u64>,
) -> Result<(Vec<Event>, u64), ClientError> {
    let mut from = after.unwrap_or(0);
    let mut watch = loop {
        match client.watch(kind, from).await {
            Err(ClientError::Api(ApiError::TooOld { compacted }))
                if after.is_none() && compacted > from =>
            {
                from = compacted;
            }
            result => break result?,
        }
    };
    let deadline = tokio::time::Instant::now() + COLLECT;
    let mut events = Vec::new();
    while events.len() < MAX_BATCH {
        match tokio::time::timeout_at(deadline, watch.next()).await {
            // The batch is complete for now, or the server closed the stream; the
            // next poll reopens it from the cursor either way.
            Err(_) | Ok(None) => break,
            Ok(Some(Ok(event))) => events.push(event),
            // Deliver what arrived; a persistent error surfaces on the next poll,
            // whose cursor has not advanced past it.
            Ok(Some(Err(_))) if !events.is_empty() => break,
            Ok(Some(Err(e))) => return Err(e),
        }
    }
    Ok((events, watch.last))
}

/// An audit record as the ctl library prints it.
fn event_of(e: AuditEntry) -> Result<Event, Error> {
    let corrupt = |m: String| Error::Api(ApiError::Corrupt(m));
    if let Some(denial) = e.denial {
        // A denial record (fleetr#139): kindless denials have no kind.
        return Ok(Event {
            rev: e.revision,
            kind: denial
                .kind
                .as_deref()
                .map(fleetr_ctl::parse_kind)
                .transpose()
                .map_err(corrupt)?,
            name: denial.name.clone().unwrap_or_default(),
            event_type: EventType::Denied,
            object: None,
            audit: Audit {
                actor: e.actor,
                reason: e.reason,
            },
            denial: Some(denial),
        });
    }
    let (kind, name) = e
        .key
        .split_once('/')
        .ok_or_else(|| corrupt(format!("audit key {:?}", e.key)))?;
    Ok(Event {
        rev: e.revision,
        kind: Some(fleetr_ctl::parse_kind(kind).map_err(corrupt)?),
        name: name.to_string(),
        event_type: if e.delete {
            EventType::Delete
        } else {
            EventType::Put
        },
        object: None,
        audit: Audit {
            actor: e.actor,
            reason: e.reason,
        },
        denial: None,
    })
}

fn parse<T: DeserializeOwned>(v: Value) -> Result<T, Error> {
    serde_json::from_value(v).map_err(|e| Error::Manifest(e.to_string()))
}

fn json<T: Serialize>(v: &T) -> Value {
    serde_json::to_value(v).expect("resource types always serialize")
}

fn at(rev: Option<u64>) -> At {
    rev.map_or(At::Latest, At::Revision)
}

/// Run `$body` with `$t` bound to the Rust type of `$kind`.
macro_rules! by_kind {
    ($kind:expr, $t:ident => $body:expr) => {
        match $kind {
            Kind::Node => {
                type $t = Node;
                $body
            }
            Kind::Pod => {
                type $t = Pod;
                $body
            }
            Kind::Deployment => {
                type $t = Deployment;
                $body
            }
            Kind::Service => {
                type $t = Service;
                $body
            }
            Kind::Ingress => {
                type $t = Ingress;
                $body
            }
            Kind::Lease => {
                type $t = Lease;
                $body
            }
            Kind::Volume => {
                type $t = Volume;
                $body
            }
            Kind::VolumeClaim => {
                type $t = VolumeClaim;
                $body
            }
            Kind::Role => {
                type $t = Role;
                $body
            }
            Kind::Binding => {
                type $t = Binding;
                $body
            }
        }
    };
}

impl Client for NetClient {
    fn get(&self, kind: Kind, name: &str, rev: Option<u64>) -> Result<Value, Error> {
        by_kind!(kind, T => self.try_each(|c| {
            let name = name.to_string();
            async move { c.get::<T>(&name, at(rev)).await }
        }).map(|o| json(&o)))
    }

    fn list(&self, kind: Kind, rev: Option<u64>) -> Result<Vec<Value>, Error> {
        by_kind!(kind, T => self.try_each(|c| async move { c.list::<T>(at(rev)).await })
            .map(|(items, _)| items.iter().map(json).collect()))
    }

    fn create(&mut self, kind: Kind, obj: Value, audit: Audit) -> Result<Value, Error> {
        by_kind!(kind, T => {
            let obj: T = parse(obj)?;
            self.try_each(|c| {
                let (obj, reason) = (obj.clone(), audit.reason.clone());
                async move { c.create(&obj, reason.as_deref()).await }
            }).map(|o| json(&o))
        })
    }

    fn update(&mut self, kind: Kind, obj: Value, audit: Audit) -> Result<Value, Error> {
        by_kind!(kind, T => {
            let obj: T = parse(obj)?;
            self.try_each(|c| {
                let (obj, reason) = (obj.clone(), audit.reason.clone());
                async move { c.update(&obj, reason.as_deref()).await }
            }).map(|o| json(&o))
        })
    }

    fn delete(&mut self, kind: Kind, name: &str, audit: Audit) -> Result<u64, Error> {
        by_kind!(kind, T => self.try_each(|c| {
            let (name, reason) = (name.to_string(), audit.reason.clone());
            async move { c.delete::<T>(&name, None, reason.as_deref()).await }
        }))
    }

    fn revision_at_time(&self, at_ms: u64) -> Result<u64, Error> {
        // The API client has no dedicated call; a list read at `?time=` resolves the
        // time server-side and reports the revision it read at, which is exactly the
        // revision current at `at_ms`. Nodes are listed only as the vehicle.
        self.try_each(|c| async move { c.list::<Node>(At::TimeMs(at_ms)).await })
            .map(|(_, revision)| revision)
    }

    fn audit(&self, from: Option<u64>) -> Result<Vec<Event>, Error> {
        let filter = AuditFilter {
            from_rev: from,
            ..Default::default()
        };
        let entries = self.try_each(|c| {
            let filter = filter.clone();
            async move { c.audit(&filter).await }
        })?;
        entries.into_iter().map(event_of).collect()
    }

    fn logs(&self, pod: &str, query: &LogQuery) -> Result<String, Error> {
        // Not `try_each`: an `Unavailable` here is the route's answer (Pod not
        // scheduled, agent unreachable, logs reclaimed), and retrying it on the
        // next server would only repeat the same agent fetch. Only a
        // no-answer failure (transport or timeout: this server never
        // answered) fails over.
        let mut last = ClientError::Transport("no API server configured".into());
        for c in &self.servers {
            let pod = pod.to_string();
            let query = query.clone();
            match self
                .handle
                .block_on(async move { c.pod_logs_query(&pod, &query).await })
            {
                Err(e) if no_answer(&e) => last = e,
                Err(e) => return Err(convert(e)),
                Ok(v) => return Ok(v),
            }
        }
        Err(convert(last))
    }

    fn top(&self, query: &MetricsQuery) -> Result<MetricsReport, Error> {
        // Like logs: an Unavailable is the route's answer (no fetcher
        // installed), not a reason to retry the next server.
        let mut last = ClientError::Transport("no API server configured".into());
        for c in &self.servers {
            let query = *query;
            match self.handle.block_on(async move { c.metrics(&query).await }) {
                Err(e) if no_answer(&e) => last = e,
                Err(e) => return Err(convert(e)),
                Ok(v) => return Ok(v),
            }
        }
        Err(convert(last))
    }

    fn list_with_rev(&self, kind: Kind) -> Result<(Vec<Value>, u64), Error> {
        by_kind!(kind, T => self
            .try_each(|c| async move { c.list::<T>(At::Latest).await })
            .map(|(items, revision)| (items.iter().map(json).collect(), revision)))
    }

    fn events_after(
        &self,
        kind: Option<Kind>,
        after: Option<u64>,
    ) -> Result<(Vec<Event>, u64), Error> {
        // `try_each` cannot express the `after: None` retry inside `collect_watch`,
        // so the failover loop is spelled out here with the same rule: a transport
        // failure tries the next server, an API refusal is the answer.
        let mut last = ClientError::Transport("no API server configured".into());
        for c in &self.servers {
            match self.handle.block_on(collect_watch(c.clone(), kind, after)) {
                Err(e) if fails_over(&e) => last = e,
                Err(e) => return Err(convert(e)),
                Ok(v) => return Ok(v),
            }
        }
        Err(convert(last))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(key: &str, delete: bool) -> AuditEntry {
        AuditEntry {
            revision: 7,
            key: key.into(),
            delete,
            actor: "alice".into(),
            reason: Some("why".into()),
            time_ms: 0,
            denial: None,
        }
    }

    #[test]
    fn audit_entries_become_events_with_kind_name_and_type() {
        let put = event_of(entry("Pod/web-0", false)).unwrap();
        assert_eq!(
            (put.rev, put.kind, put.name.as_str()),
            (7, Some(Kind::Pod), "web-0")
        );
        assert_eq!(put.event_type, EventType::Put);
        assert_eq!(put.audit, Audit::new("alice", Some("why")));
        let vol = event_of(entry("Volume/data", false)).unwrap();
        assert_eq!((vol.kind, vol.name.as_str()), (Some(Kind::Volume), "data"));
        let claim = event_of(entry("VolumeClaim/data", true)).unwrap();
        assert_eq!(
            (claim.kind, claim.name.as_str(), claim.event_type),
            (Some(Kind::VolumeClaim), "data", EventType::Delete)
        );
        let del = event_of(entry("Deployment/web", true)).unwrap();
        assert_eq!(
            (del.kind, del.event_type),
            (Some(Kind::Deployment), EventType::Delete)
        );
    }

    #[test]
    fn malformed_audit_keys_are_errors() {
        assert!(event_of(entry("nokind", false)).is_err());
        assert!(event_of(entry("Secret/x", false)).is_err());
    }

    /// `create` parses the object as the kind's own type before any transport, so a
    /// field only the other kind accepts is a parse error, while a well-formed object
    /// reaches the (absent) server. This fails if the Volume and VolumeClaim arms of
    /// `by_kind!` are swapped: `replicas` exists only on Volume, `volumeName` only on
    /// VolumeClaim, and both specs deny unknown fields.
    #[test]
    fn create_parses_volume_and_claim_as_their_own_types() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let mut c = NetClient::new(rt.handle().clone(), Vec::new());
        let audit = || Audit::new("alice", Some("why"));
        let volume = |extra: Value| {
            let mut spec = serde_json::json!({"sizeBytes": 1, "accessMode": "ReadWriteOnce"});
            spec.as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            serde_json::json!({"metadata": {"name": "v"}, "spec": spec})
        };

        let err = c
            .create(
                Kind::Volume,
                volume(serde_json::json!({"replicas": 2})),
                audit(),
            )
            .unwrap_err();
        assert!(err.to_string().contains("cannot reach a server"), "{err}");
        let err = c
            .create(
                Kind::Volume,
                volume(serde_json::json!({"volumeName": "x"})),
                audit(),
            )
            .unwrap_err();
        assert!(
            err.to_string().contains("unknown field `volumeName`"),
            "{err}"
        );

        let err = c
            .create(
                Kind::VolumeClaim,
                volume(serde_json::json!({"volumeName": "x"})),
                audit(),
            )
            .unwrap_err();
        assert!(err.to_string().contains("cannot reach a server"), "{err}");
        let err = c
            .create(
                Kind::VolumeClaim,
                volume(serde_json::json!({"replicas": 2})),
                audit(),
            )
            .unwrap_err();
        assert!(
            err.to_string().contains("unknown field `replicas`"),
            "{err}"
        );
    }

    /// Loopback: two writes stamped 1000ms and 2000ms, so the revision current at
    /// 1500ms is the first write's and before both it is 0. Fails if `at_ms` is not
    /// forwarded (a latest read would answer the second revision for every time).
    #[test]
    fn revision_at_time_resolves_the_time_on_the_server() {
        use fleetr_api::api::Api;
        use fleetr_api::http::Server;
        use std::sync::Arc;
        use std::time::{Duration, SystemTime};

        let mut api = Api::new();
        let node = |name: &str| {
            let mut n = Node::default();
            n.metadata.name = name.into();
            n
        };
        api.set_time(1_000);
        let first = api
            .create(node("a"), Audit::new("alice", None))
            .unwrap()
            .metadata
            .resource_version;
        api.set_time(2_000);
        let second = api
            .create(node("b"), Audit::new("alice", None))
            .unwrap()
            .metadata
            .resource_version;
        assert!(first < second);

        let now = SystemTime::now();
        let validity = Duration::from_secs(3600);
        let ca = fleetr_pki::Ca::generate("fleetr-ca", now, validity).unwrap();
        let server_leaf = ca.issue("node-1", now, validity).unwrap();
        let client_leaf = ca.issue("admin", now, validity).unwrap();
        let server_tls = Arc::new(fleetr_pki::server_config(ca.cert(), &server_leaf).unwrap());
        let client_tls = Arc::new(fleetr_pki::client_config(ca.cert(), &client_leaf).unwrap());

        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let listener = rt
            .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
            .unwrap();
        let addr = listener.local_addr().unwrap();
        rt.spawn(Server::new(api).serve(listener, server_tls));

        let c = NetClient::new(
            rt.handle().clone(),
            vec![Http::new(addr, "node-1", client_tls).unwrap()],
        );
        assert_eq!(c.revision_at_time(500).unwrap(), 0);
        assert_eq!(c.revision_at_time(1_500).unwrap(), first);
        assert_eq!(c.revision_at_time(2_000).unwrap(), second);
        assert_eq!(c.revision_at_time(9_999).unwrap(), second);
    }

    #[test]
    fn no_server_is_a_transport_error() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let c = NetClient::new(rt.handle().clone(), Vec::new());
        for kind in [Kind::Pod, Kind::Volume, Kind::VolumeClaim] {
            let err = c.get(kind, "a", None).unwrap_err();
            assert!(err.to_string().contains("cannot reach a server"), "{err}");
        }
    }

    /// A `Client` that streams one Pod and then one event per poll, counting polls.
    struct FakeStream {
        polls: std::cell::Cell<usize>,
    }

    impl Client for FakeStream {
        fn get(&self, _kind: Kind, _name: &str, _rev: Option<u64>) -> Result<Value, Error> {
            unimplemented!()
        }
        fn list(&self, _kind: Kind, _rev: Option<u64>) -> Result<Vec<Value>, Error> {
            unimplemented!()
        }
        fn create(&mut self, _kind: Kind, _obj: Value, _audit: Audit) -> Result<Value, Error> {
            unimplemented!()
        }
        fn update(&mut self, _kind: Kind, _obj: Value, _audit: Audit) -> Result<Value, Error> {
            unimplemented!()
        }
        fn delete(&mut self, _kind: Kind, _name: &str, _audit: Audit) -> Result<u64, Error> {
            unimplemented!()
        }
        fn revision_at_time(&self, _at_ms: u64) -> Result<u64, Error> {
            unimplemented!()
        }
        fn audit(&self, _from: Option<u64>) -> Result<Vec<Event>, Error> {
            unimplemented!()
        }
        fn logs(&self, _pod: &str, _query: &LogQuery) -> Result<String, Error> {
            unimplemented!()
        }
        fn top(&self, _query: &MetricsQuery) -> Result<MetricsReport, Error> {
            unimplemented!()
        }
        fn list_with_rev(&self, _kind: Kind) -> Result<(Vec<Value>, u64), Error> {
            let pod = serde_json::json!({
                "metadata": {"name": "web-0", "resourceVersion": 5},
                "spec": {},
                "status": {},
            });
            Ok((vec![pod], 5))
        }
        fn events_after(
            &self,
            _kind: Option<Kind>,
            after: Option<u64>,
        ) -> Result<(Vec<Event>, u64), Error> {
            self.polls.set(self.polls.get() + 1);
            let rev = after.unwrap_or(5) + 1;
            Ok((
                vec![Event {
                    rev,
                    kind: Some(Kind::Pod),
                    name: "web-0".into(),
                    event_type: EventType::Put,
                    object: Some(
                        serde_json::json!({
                            "metadata": {"name": "web-0", "resourceVersion": rev},
                            "spec": {},
                            "status": {},
                        })
                        .to_string(),
                    ),
                    audit: Audit::new("alice", None),
                    denial: None,
                }],
                rev,
            ))
        }
    }

    /// A writer whose pipe closes after `writes_left` successful writes.
    struct ClosingWriter {
        writes_left: usize,
        written: String,
        flushes: usize,
    }

    impl Write for ClosingWriter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            if self.writes_left == 0 {
                return Err(io::Error::from(io::ErrorKind::BrokenPipe));
            }
            self.writes_left -= 1;
            self.written.push_str(&String::from_utf8_lossy(buf));
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            self.flushes += 1;
            Ok(())
        }
    }

    /// `get pod -w | head`: the initial table is written and flushed, the first
    /// change line hits the closed pipe, and the stream ends `Ok` with no further
    /// polls. Fails if `emit` propagates `BrokenPipe` as an error or keeps polling.
    #[test]
    fn closed_stdout_ends_get_watch_cleanly_without_further_polls() {
        use clap::Parser;
        let cli = fleetr_ctl::Cli::try_parse_from(["ctl", "get", "pod", "-w"]).unwrap();
        let mut client = FakeStream {
            polls: std::cell::Cell::new(0),
        };
        let mut read = |_: &str| -> io::Result<String> { unimplemented!() };
        let mut out = ClosingWriter {
            writes_left: 1,
            written: String::new(),
            flushes: 0,
        };
        let mut idle = || Flow::Continue;
        dispatch(cli, &mut client, &mut read, &mut out, &mut idle).unwrap();
        assert!(out.written.contains("web-0"), "{}", out.written);
        assert_eq!(out.flushes, 1, "the initial chunk is flushed as it arrives");
        assert_eq!(client.polls.get(), 1, "no poll after the pipe closed");
    }

    #[test]
    fn wait_idle_stops_on_ctrl_c_and_otherwise_paces_the_poll() {
        let interrupted = AtomicBool::new(true);
        assert_eq!(
            wait_idle(&interrupted, Duration::from_secs(60)),
            Flow::Stop,
            "Ctrl-C stops without waiting out the interval"
        );
        let interrupted = AtomicBool::new(false);
        assert_eq!(
            wait_idle(&interrupted, Duration::from_millis(1)),
            Flow::Continue
        );
    }

    /// Loopback: `list_with_rev` reports the read revision, `events_after` delivers
    /// writes after the cursor with their objects, an explicit compacted cursor is
    /// `TooOld`, and `after: None` starts at the oldest retained revision instead.
    /// Fails if the watch is opened from the wrong revision or the cursor repeats.
    #[test]
    fn net_client_streams_list_and_events_after_over_the_watch_route() {
        use fleetr_api::api::Api;
        use fleetr_api::http::Server;
        use std::sync::Arc;
        use std::time::SystemTime;

        let mut api = Api::new();
        let node = |name: &str| {
            let mut n = Node::default();
            n.metadata.name = name.into();
            n
        };
        let first = api
            .create(node("a"), Audit::new("alice", None))
            .unwrap()
            .metadata
            .resource_version;
        let second = api
            .create(node("b"), Audit::new("alice", None))
            .unwrap()
            .metadata
            .resource_version;
        api.compact(first).unwrap();

        let now = SystemTime::now();
        let validity = Duration::from_secs(3600);
        let ca = fleetr_pki::Ca::generate("fleetr-ca", now, validity).unwrap();
        let server_leaf = ca.issue("node-1", now, validity).unwrap();
        let client_leaf = ca.issue("admin", now, validity).unwrap();
        let server_tls = Arc::new(fleetr_pki::server_config(ca.cert(), &server_leaf).unwrap());
        let client_tls = Arc::new(fleetr_pki::client_config(ca.cert(), &client_leaf).unwrap());

        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let listener = rt
            .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
            .unwrap();
        let addr = listener.local_addr().unwrap();
        rt.spawn(Server::new(api).serve(listener, server_tls));

        let mut c = NetClient::new(
            rt.handle().clone(),
            vec![Http::new(addr, "node-1", client_tls).unwrap()],
        );
        let (items, rev) = c.list_with_rev(Kind::Node).unwrap();
        assert_eq!((items.len(), rev), (2, second));

        // `after: None` retries from the compacted revision: only `b` is retained.
        let (events, cursor) = c.events_after(None, None).unwrap();
        assert_eq!(cursor, second);
        assert_eq!(events.len(), 1);
        assert_eq!((events[0].rev, events[0].name.as_str()), (second, "b"));
        assert!(
            events[0]
                .object
                .as_deref()
                .is_some_and(|o| o.contains("\"b\"")),
            "the event carries its object: {:?}",
            events[0].object
        );

        // An explicit cursor below the compaction point is refused, not resynced.
        let err = c.events_after(Some(Kind::Node), Some(0)).unwrap_err();
        assert!(
            matches!(err, Error::Api(ApiError::TooOld { compacted }) if compacted == first),
            "{err}"
        );

        // Nothing new: an empty batch at the same cursor, then the next write.
        let (events, cursor) = c.events_after(Some(Kind::Node), Some(second)).unwrap();
        assert!(events.is_empty());
        assert_eq!(cursor, second);
        c.create(Kind::Node, json(&node("c")), Audit::new("alice", None))
            .unwrap();
        let (events, cursor) = c.events_after(Some(Kind::Node), Some(second)).unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].name, "c");
        assert_eq!(cursor, events[0].rev);
        // The kind filter is the server's: no Pod was ever written.
        let (events, _) = c.events_after(Some(Kind::Pod), Some(second)).unwrap();
        assert!(events.is_empty());
    }

    /// Loopback against a server enforcing identity authorization (fleetr#49):
    /// an agent identity deleting a Deployment through the ctl `NetClient`
    /// surfaces the server's denial as `permission denied: ...`, and the
    /// Deployment is still there. Fails if `ClientError::Forbidden` is mapped
    /// to any other message, or if the delete goes through.
    #[test]
    fn agent_delete_deployment_surfaces_forbidden_with_the_denial() {
        use fleetr_api::api::Api;
        use fleetr_api::http::Server;
        use std::sync::Arc;
        use std::time::SystemTime;

        let mut api = Api::new();
        let deployment: Deployment = serde_json::from_value(serde_json::json!({
            "metadata": {"name": "web"},
            "spec": {
                "replicas": 1,
                "selector": {"app": "web"},
                "template": {
                    "labels": {"app": "web"},
                    "spec": {"containers": [{"name": "c", "image": "img"}]},
                },
            },
        }))
        .unwrap();
        api.create(deployment, Audit::new("admin", None)).unwrap();

        let now = SystemTime::now();
        let validity = Duration::from_secs(3600);
        let ca = fleetr_pki::Ca::generate("fleetr-ca", now, validity).unwrap();
        let server_leaf = ca.issue("node-1", now, validity).unwrap();
        let agent_leaf = ca.issue("agent-a", now, validity).unwrap();
        let server_tls = Arc::new(fleetr_pki::server_config(ca.cert(), &server_leaf).unwrap());
        let agent_tls = Arc::new(fleetr_pki::client_config(ca.cert(), &agent_leaf).unwrap());

        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let listener = rt
            .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
            .unwrap();
        let addr = listener.local_addr().unwrap();
        rt.spawn(Server::new(api).serve(listener, server_tls));

        let mut c = NetClient::new(
            rt.handle().clone(),
            vec![Http::new(addr, "node-1", agent_tls).unwrap()],
        );
        let err = c
            .delete(Kind::Deployment, "web", Audit::new("agent-a", Some("test")))
            .unwrap_err();
        assert!(
            err.to_string().contains(
                "permission denied: Agent identity \"agent-a\" may not DELETE Deployment web"
            ),
            "{err}"
        );
        // The denied delete wrote nothing: an agent may still read it back.
        assert!(c.get(Kind::Deployment, "web", None).is_ok());
    }

    /// ctl surfaces a 403 verbatim plus one hint line naming the grant that
    /// would allow it (docs/rbac.md section 4, fleetr#139). Exact text for
    /// kinded, kindless, logs, and watch-all denials; no hint for the
    /// transient snapshot-not-ready denial or a non-RBAC message.
    #[test]
    fn forbidden_surfaces_hint_naming_the_required_grant() {
        let cases = [
            (
                "forbidden: identity \"alice\" may not get Pod/web (no matching rule)",
                "permission denied: forbidden: identity \"alice\" may not get Pod/web (no matching rule)\n\
                 hint: a Binding for identity \"alice\" to a Role granting get Pod would allow this",
            ),
            (
                "forbidden: identity \"alice\" may not list Pod (no matching rule)",
                "permission denied: forbidden: identity \"alice\" may not list Pod (no matching rule)\n\
                 hint: a Binding for identity \"alice\" to a Role granting list Pod would allow this",
            ),
            (
                "forbidden: identity \"alice\" may not logs Pod/web (no matching rule)",
                "permission denied: forbidden: identity \"alice\" may not logs Pod/web (no matching rule)\n\
                 hint: a Binding for identity \"alice\" to a Role granting logs Pod would allow this",
            ),
            (
                "forbidden: identity \"alice\" may not plan (no matching rule)",
                "permission denied: forbidden: identity \"alice\" may not plan (no matching rule)\n\
                 hint: a Binding for identity \"alice\" to a Role granting plan would allow this",
            ),
            (
                "forbidden: identity \"alice\" may not watch all kinds (no matching rule; missing watch on Lease)",
                "permission denied: forbidden: identity \"alice\" may not watch all kinds (no matching rule; missing watch on Lease)\n\
                 hint: a Binding for identity \"alice\" to a Role granting watch on Lease would allow this",
            ),
            (
                "forbidden: identity \"alice\" may not get Pod/web (policy snapshot not ready)",
                "permission denied: forbidden: identity \"alice\" may not get Pod/web (policy snapshot not ready)",
            ),
            (
                "Agent identity \"agent-a\" may not DELETE Deployment web",
                "permission denied: Agent identity \"agent-a\" may not DELETE Deployment web",
            ),
        ];
        for (message, want) in cases {
            let err = convert(ClientError::Forbidden(message.to_string()));
            assert_eq!(
                err.to_string(),
                format!("manifest: {want}"),
                "message: {message}"
            );
        }
    }

    /// A request timeout fails over like the transport error it used to
    /// be (fleetr-api#104): at the general sites and at the no-answer-only
    /// `logs`/`top` sites, while an `Unavailable` still does not fail
    /// over at the latter and an API refusal never does. `convert` names
    /// the timeout duration. Fails if `Timeout` is dropped from either
    /// predicate or mapped to a message without the duration.
    #[test]
    fn timeout_fails_over_and_convert_names_the_duration() {
        let timeout = ClientError::Timeout(Duration::from_secs(5));
        assert!(fails_over(&timeout));
        assert!(no_answer(&timeout));
        assert!(fails_over(&ClientError::Transport("x".into())));
        assert!(no_answer(&ClientError::Transport("x".into())));
        assert!(fails_over(&ClientError::Unavailable("x".into())));
        assert!(!no_answer(&ClientError::Unavailable("x".into())));
        assert!(!fails_over(&ClientError::Forbidden("x".into())));
        assert!(!no_answer(&ClientError::BadRequest("x".into())));
        let err = convert(timeout);
        assert_eq!(err.to_string(), "manifest: request timed out after 5s");
    }

    #[test]
    fn denial_audit_entries_become_denied_events() {
        let mut e = entry("", false);
        e.denial = Some(fleetr_api::api::DenialInfo {
            verb: "audit".into(),
            kind: None,
            name: None,
            reason: "no matching rule".into(),
            policy_revision: Some(9),
            count: 2,
        });
        let ev = event_of(e).unwrap();
        assert_eq!(ev.event_type, EventType::Denied);
        assert_eq!(ev.kind, None);
        assert_eq!(ev.denial.as_ref().unwrap().count, 2);
    }
}
