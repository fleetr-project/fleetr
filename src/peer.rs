//! Envelope transport between servers: length-prefixed frames over mutual TLS.
//!
//! A frame is a `u32` big-endian length and an [`Envelope::encode`] body. Delivery is
//! best effort: a full queue, a failed connect or a failed write drops the message, which
//! Raft and the write-forwarding retry tolerate by design.
//!
//! The accepting side authenticates the sender: the peer certificate must name exactly
//! one member (`node-<id>`, as fleetr-pki issues it), and a frame is delivered only when
//! its `from` — and, for Raft bodies, the inner message's `from`, which is what Raft
//! trusts — equals that id. A holder of any other CA-issued certificate (an admin or
//! agent leaf, say) cannot speak as a member. The dialing side only writes and never
//! reads frames, so there is nothing to authenticate there; the server it dials is
//! already verified against `node-<to>` by rustls.

use fleetr_api::cluster::{Body, Envelope};
use fleetr_api::http::Server;
use fleetr_raft::NodeId;
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, ServerConfig};
use std::collections::BTreeMap;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio_rustls::{TlsAcceptor, TlsConnector};

/// Largest accepted frame; a Raft snapshot of the whole store travels in one.
pub(crate) const MAX_FRAME: usize = 64 << 20;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(1);
const QUEUE: usize = 1024;

/// The TLS identity a member presents and expects: its certificate names `node-<id>`.
pub fn node_identity(id: NodeId) -> String {
    format!("node-{id}")
}

pub fn frame(env: &Envelope) -> Vec<u8> {
    let body = env.encode();
    let mut out = (body.len() as u32).to_be_bytes().to_vec();
    out.extend(body);
    out
}

/// Read one frame body; `Ok(None)` on a clean end of stream.
pub async fn read_frame<R: AsyncReadExt + Unpin>(r: &mut R) -> io::Result<Option<Vec<u8>>> {
    let mut len = [0u8; 4];
    match r.read_exact(&mut len).await {
        Ok(_) => {}
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e),
    }
    let len = u32::from_be_bytes(len) as usize;
    if len > MAX_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "frame too large",
        ));
    }
    let mut body = vec![0u8; len];
    r.read_exact(&mut body).await?;
    Ok(Some(body))
}

/// The member a peer certificate speaks for: its sole DNS SAN must be the canonical
/// `node-<id>` fleetr-pki issues. Anything else — no SAN, several names, a non-member
/// identity like `admin`, a non-canonical `node-01` — speaks for nobody.
pub(crate) fn peer_node_id(cert_der: &[u8]) -> Option<NodeId> {
    use x509_parser::extensions::GeneralName;
    let (_, cert) = x509_parser::parse_x509_certificate(cert_der).ok()?;
    let san = cert.subject_alternative_name().ok()??;
    let mut names = san.value.general_names.iter();
    let (Some(GeneralName::DNSName(name)), None) = (names.next(), names.next()) else {
        return None;
    };
    let id: NodeId = name.strip_prefix("node-")?.parse().ok()?;
    (node_identity(id) == *name).then_some(id)
}

/// Whether `peer` (the authenticated certificate identity) may send `env`: the
/// envelope's `from` must be the peer, and a Raft body's inner `from` — the value the
/// Raft layer acts on — must be the peer too, not merely agree with the envelope.
fn authorized(peer: NodeId, env: &Envelope) -> bool {
    env.from == peer
        && match &env.body {
            Body::Raft(m) => m.from == peer,
            _ => true,
        }
}

/// Read frames from one authenticated peer connection and hand the authorized ones to
/// `deliver`. A frame claiming another member is dropped and logged; the connection
/// stays up, keeping the best-effort delivery semantics above.
async fn handle<R: AsyncReadExt + Unpin>(
    stream: &mut R,
    peer: NodeId,
    mut deliver: impl FnMut(Envelope) -> io::Result<()>,
) {
    while let Ok(Some(body)) = read_frame(stream).await {
        let Ok(env) = Envelope::decode(&body) else {
            return; // a peer that sends garbage is disconnected
        };
        if !authorized(peer, &env) {
            eprintln!(
                "fleetr: dropping peer frame from {} claiming to be {}",
                node_identity(peer),
                node_identity(env.from)
            );
            continue;
        }
        if let Err(e) = deliver(env) {
            // The member failed (disk error, or the node was stopped): hang up so
            // senders reconnect, to this node's successor if it restarts.
            eprintln!("fleetr: delivering a peer message failed: {e}");
            return;
        }
    }
}

/// Accept peer connections forever and hand every authorized envelope to `server`.
pub async fn serve(
    listener: TcpListener,
    tls: Arc<ServerConfig>,
    server: Arc<Server>,
) -> io::Result<()> {
    let acceptor = TlsAcceptor::from(tls);
    loop {
        let (tcp, _) = listener.accept().await?;
        let (acceptor, server) = (acceptor.clone(), server.clone());
        tokio::spawn(async move {
            // A failed handshake (no or foreign certificate) just drops the connection.
            let Ok(mut stream) = acceptor.accept(tcp).await else {
                return;
            };
            // The leaf the handshake verified decides who this connection speaks for;
            // a non-member certificate gets no peer channel at all.
            let peer = stream
                .get_ref()
                .1
                .peer_certificates()
                .and_then(|certs| certs.first())
                .and_then(|leaf| peer_node_id(leaf.as_ref()));
            let Some(peer) = peer else {
                eprintln!("fleetr: dropping peer connection without a member certificate");
                return;
            };
            handle(&mut stream, peer, |env| server.deliver(env)).await;
        });
    }
}

/// Send every envelope from `outbox` to its member. One task and one connection per peer,
/// so a slow or dead peer delays nobody else.
pub async fn pump(
    mut outbox: mpsc::UnboundedReceiver<Envelope>,
    peers: BTreeMap<NodeId, SocketAddr>,
    tls: Arc<ClientConfig>,
) {
    let mut senders: BTreeMap<NodeId, mpsc::Sender<Vec<u8>>> = BTreeMap::new();
    while let Some(env) = outbox.recv().await {
        let Some(&addr) = peers.get(&env.to) else {
            continue;
        };
        let tx = senders.entry(env.to).or_insert_with(|| {
            let (tx, rx) = mpsc::channel(QUEUE);
            tokio::spawn(send_loop(addr, node_identity(env.to), tls.clone(), rx));
            tx
        });
        let _ = tx.try_send(frame(&env)); // full queue: drop, the protocol retries
    }
}

async fn connect(
    addr: SocketAddr,
    name: &ServerName<'static>,
    tls: &TlsConnector,
) -> Option<tokio_rustls::client::TlsStream<TcpStream>> {
    let tcp = tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(addr))
        .await
        .ok()?
        .ok()?;
    tokio::time::timeout(CONNECT_TIMEOUT, tls.connect(name.clone(), tcp))
        .await
        .ok()?
        .ok()
}

async fn send_loop(
    addr: SocketAddr,
    identity: String,
    tls: Arc<ClientConfig>,
    mut rx: mpsc::Receiver<Vec<u8>>,
) {
    let Ok(name) = ServerName::try_from(identity) else {
        return;
    };
    let tls = TlsConnector::from(tls);
    let mut conn = None;
    while let Some(bytes) = rx.recv().await {
        if conn.is_none() {
            conn = connect(addr, &name, &tls).await;
        }
        if let Some(c) = conn.as_mut() {
            if c.write_all(&bytes).await.is_err() || c.flush().await.is_err() {
                conn = None; // the message is lost; the next one reconnects
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleetr_api::cluster::Body;
    use fleetr_raft::{Body as RaftBody, Message};

    fn env() -> Envelope {
        Envelope {
            from: 1,
            to: 2,
            body: Body::Raft(Message {
                from: 1,
                to: 2,
                term: 3,
                body: RaftBody::Vote {
                    last_index: 4,
                    last_term: 5,
                },
            }),
        }
    }

    #[tokio::test]
    async fn frames_round_trip_and_reject_oversize_and_truncation() {
        let bytes = frame(&env());
        let mut two = bytes.clone();
        two.extend(&bytes);
        let mut r = &two[..];
        for _ in 0..2 {
            let body = read_frame(&mut r).await.unwrap().unwrap();
            assert_eq!(Envelope::decode(&body).unwrap(), env());
        }
        assert!(read_frame(&mut r).await.unwrap().is_none(), "clean EOF");

        let huge = ((MAX_FRAME + 1) as u32).to_be_bytes();
        assert!(read_frame(&mut &huge[..]).await.is_err());
        let cut = &bytes[..bytes.len() - 1];
        assert!(read_frame(&mut &cut[..]).await.is_err(), "torn frame");
    }

    #[test]
    fn only_a_canonical_member_leaf_speaks_for_a_node() {
        use std::time::SystemTime;
        let now = SystemTime::now();
        let ca = fleetr_pki::Ca::generate("t", now, Duration::from_secs(3600)).unwrap();
        let id_of = |identity: &str| {
            let leaf = ca.issue(identity, now, Duration::from_secs(600)).unwrap();
            peer_node_id(leaf.cert.as_ref())
        };
        assert_eq!(id_of("node-1"), Some(1));
        assert_eq!(id_of("node-42"), Some(42));
        // Non-member CA-issued identities speak for nobody on the peer port.
        assert_eq!(id_of("admin"), None);
        assert_eq!(id_of("agent-1"), None);
        // Non-canonical spellings must not alias a member.
        assert_eq!(id_of("node-01"), None);
        assert_eq!(id_of("node-"), None);
        assert_eq!(peer_node_id(b"not a certificate"), None);
    }

    #[tokio::test]
    async fn frames_claiming_another_member_are_not_delivered() {
        let legit = env(); // from node 1, inner Raft from node 1
        let mut envelope_spoof = env();
        envelope_spoof.from = 2;
        if let Body::Raft(m) = &mut envelope_spoof.body {
            m.from = 2;
        }
        // Envelope agrees with the certificate but the Raft body speaks as node 2:
        // the inner value is what Raft trusts, so this must drop too.
        let mut inner_spoof = env();
        if let Body::Raft(m) = &mut inner_spoof.body {
            m.from = 2;
        }

        let (mut client, mut server) = tokio::io::duplex(64 << 10);
        for e in [&envelope_spoof, &inner_spoof, &legit] {
            client.write_all(&frame(e)).await.unwrap();
        }
        drop(client); // clean EOF after the three frames

        let delivered = std::sync::Mutex::new(Vec::new());
        handle(&mut server, 1, |e| {
            delivered.lock().unwrap().push(e);
            Ok(())
        })
        .await;
        assert_eq!(
            delivered.into_inner().unwrap(),
            vec![legit],
            "only the frame matching the certificate identity is delivered"
        );
    }
}
