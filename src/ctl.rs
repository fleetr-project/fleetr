//! `fleetr ctl`: the [`fleetr_ctl::Client`] trait over the mutual-TLS API client.
//!
//! The ctl library is synchronous and the API client async, so every call blocks on a
//! tokio [`Handle`]; call [`run`] from a thread that is not a runtime worker (for
//! example inside `spawn_blocking`).
//!
//! shortcut: `logs` is not served over the network yet (the API has no log route; Pod
//! logs live in the agent's segments). Add the route and wire it here with the Issue
//! that first needs `ctl logs` against a real cluster.

use fleetr_api::api::{Audit, Error as ApiError, Event, EventType};
use fleetr_api::http::{At, AuditEntry, AuditFilter, Client as Http, ClientError};
use fleetr_api::types::{Deployment, Kind, Lease, Node, Pod, Volume, VolumeClaim};
use fleetr_ctl::{Client, Error};
use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::Value;
use tokio::runtime::Handle;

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
                Err(e @ (ClientError::Transport(_) | ClientError::Unavailable(_))) => last = e,
                Err(e) => return Err(convert(e)),
                Ok(v) => return Ok(v),
            }
        }
        Err(convert(last))
    }
}

fn convert(e: ClientError) -> Error {
    match e {
        ClientError::Api(e) => Error::Api(e),
        ClientError::BadRequest(m) => Error::Manifest(format!("bad request: {m}")),
        ClientError::Transport(m) => Error::Manifest(format!("cannot reach a server: {m}")),
        ClientError::Unavailable(m) => Error::Manifest(format!("cluster unavailable: {m}")),
    }
}

/// An audit record as the ctl library prints it.
fn event_of(e: AuditEntry) -> Result<Event, Error> {
    let corrupt = |m: String| Error::Api(ApiError::Corrupt(m));
    let (kind, name) = e
        .key
        .split_once('/')
        .ok_or_else(|| corrupt(format!("audit key {:?}", e.key)))?;
    Ok(Event {
        rev: e.revision,
        kind: fleetr_ctl::parse_kind(kind).map_err(corrupt)?,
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

    fn logs(&self, _pod: &str) -> Result<String, Error> {
        Err(Error::Manifest(
            "logs: the API does not serve Pod logs yet".into(),
        ))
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
        }
    }

    #[test]
    fn audit_entries_become_events_with_kind_name_and_type() {
        let put = event_of(entry("Pod/web-0", false)).unwrap();
        assert_eq!(
            (put.rev, put.kind, put.name.as_str()),
            (7, Kind::Pod, "web-0")
        );
        assert_eq!(put.event_type, EventType::Put);
        assert_eq!(put.audit, Audit::new("alice", Some("why")));
        let vol = event_of(entry("Volume/data", false)).unwrap();
        assert_eq!((vol.kind, vol.name.as_str()), (Kind::Volume, "data"));
        let claim = event_of(entry("VolumeClaim/data", true)).unwrap();
        assert_eq!(
            (claim.kind, claim.name.as_str(), claim.event_type),
            (Kind::VolumeClaim, "data", EventType::Delete)
        );
        let del = event_of(entry("Deployment/web", true)).unwrap();
        assert_eq!(
            (del.kind, del.event_type),
            (Kind::Deployment, EventType::Delete)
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
}
