//! Envelope transport between servers: length-prefixed frames over mutual TLS.
//!
//! A frame is a `u32` big-endian length and an [`Envelope::encode`] body. Delivery is
//! best effort: a full queue, a failed connect or a failed write drops the message, which
//! Raft and the write-forwarding retry tolerate by design.
//!
//! shortcut: a frame's `from` is not checked against the peer certificate's identity, so
//! any holder of a CA-issued certificate can speak as any member. Check the certificate
//! subject against `from` before the cluster leaves a trusted network.

use fleetr_api::cluster::Envelope;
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
const MAX_FRAME: usize = 64 << 20;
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

/// Accept peer connections forever and hand every envelope to `server`.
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
            while let Ok(Some(body)) = read_frame(&mut stream).await {
                let Ok(env) = Envelope::decode(&body) else {
                    return; // a peer that sends garbage is disconnected
                };
                if let Err(e) = server.deliver(env) {
                    // The member failed (disk error, or the node was stopped): hang up so
                    // senders reconnect, to this node's successor if it restarts.
                    eprintln!("fleetr: delivering a peer message failed: {e}");
                    return;
                }
            }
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
}
