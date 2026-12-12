//! Credential files.
//!
//! `fleetr pki init` generates the built-in CA in memory, issues one leaf per identity,
//! writes the CA certificate (`ca.der`) and one bundle per identity (`<identity>.leaf`),
//! and drops the CA key.
//!
//! shortcut: the CA key is never stored (fleetr-pki cannot load a CA from disk), so leaves
//! cannot be renewed or added later; re-run `pki init` and restart every process instead.
//! Revisit when fleetr-pki can persist a CA.

use fleetr_pki::{Ca, Leaf};
use rustls::pki_types::{CertificateDer, PrivatePkcs8KeyDer};
use std::io;
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn bad(msg: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.to_string())
}

/// Serialize a leaf as: not_after unix seconds (u64 BE), then length-prefixed identity,
/// certificate and key.
pub fn encode_leaf(leaf: &Leaf) -> Vec<u8> {
    let secs = leaf
        .not_after
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let mut out = secs.to_be_bytes().to_vec();
    for part in [
        leaf.identity.as_bytes(),
        leaf.cert.as_ref(),
        leaf.key.secret_pkcs8_der(),
    ] {
        out.extend((part.len() as u32).to_be_bytes());
        out.extend(part);
    }
    out
}

pub fn decode_leaf(b: &[u8]) -> io::Result<Leaf> {
    let secs = u64::from_be_bytes(
        b.get(..8)
            .ok_or_else(|| bad("truncated leaf"))?
            .try_into()
            .expect("8 bytes"),
    );
    let mut rest = &b[8..];
    let mut take = || -> io::Result<Vec<u8>> {
        let len = u32::from_be_bytes(
            rest.get(..4)
                .ok_or_else(|| bad("truncated leaf"))?
                .try_into()
                .expect("4 bytes"),
        ) as usize;
        let part = rest
            .get(4..4 + len)
            .ok_or_else(|| bad("truncated leaf"))?
            .to_vec();
        rest = &rest[4 + len..];
        Ok(part)
    };
    let identity = String::from_utf8(take()?).map_err(|_| bad("identity is not UTF-8"))?;
    let cert = take()?;
    let key = take()?;
    if !rest.is_empty() {
        return Err(bad("trailing bytes after leaf"));
    }
    Ok(Leaf {
        identity,
        cert: CertificateDer::from(cert),
        key: PrivatePkcs8KeyDer::from(key),
        not_after: UNIX_EPOCH + Duration::from_secs(secs),
    })
}

pub fn read_ca(dir: &Path) -> io::Result<CertificateDer<'static>> {
    Ok(CertificateDer::from(std::fs::read(dir.join("ca.der"))?))
}

pub fn read_leaf(dir: &Path, identity: &str) -> io::Result<Leaf> {
    decode_leaf(&std::fs::read(dir.join(format!("{identity}.leaf")))?)
}

/// Write a file only its owner can read: it holds a private key.
fn write_private(path: &Path, bytes: &[u8]) -> io::Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let mut f = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(path)?;
    f.write_all(bytes)
}

/// Create `dir` with a fresh CA certificate and one leaf per identity.
pub fn init(dir: &Path, identities: &[String], validity: Duration) -> io::Result<()> {
    let other = |e: fleetr_pki::Error| io::Error::other(e.to_string());
    let now = SystemTime::now();
    let ca = Ca::generate("fleetr-ca", now, validity).map_err(other)?;
    std::fs::create_dir_all(dir)?;
    std::fs::write(dir.join("ca.der"), ca.cert().as_ref())?;
    for id in identities {
        let leaf = ca.issue(id, now, validity).map_err(other)?;
        write_private(&dir.join(format!("{id}.leaf")), &encode_leaf(&leaf))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn leaf_round_trips_and_rejects_truncation_and_trailing_bytes() {
        let now = SystemTime::now();
        let ca = Ca::generate("t", now, Duration::from_secs(3600)).unwrap();
        let leaf = ca.issue("node-1", now, Duration::from_secs(600)).unwrap();
        let bytes = encode_leaf(&leaf);
        let back = decode_leaf(&bytes).unwrap();
        assert_eq!(back.identity, "node-1");
        assert_eq!(back.cert, leaf.cert);
        assert_eq!(back.key.secret_pkcs8_der(), leaf.key.secret_pkcs8_der());
        let secs = |t: SystemTime| t.duration_since(UNIX_EPOCH).unwrap().as_secs();
        assert_eq!(secs(back.not_after), secs(leaf.not_after));
        for cut in 0..bytes.len() {
            assert!(decode_leaf(&bytes[..cut]).is_err(), "cut at {cut}");
        }
        let mut long = bytes.clone();
        long.push(0);
        assert!(decode_leaf(&long).is_err());
    }

    #[test]
    fn init_writes_leaves_that_chain_to_the_written_ca() {
        let dir = std::env::temp_dir().join(format!("fleetr-creds-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        init(
            &dir,
            &["node-1".into(), "node-2".into()],
            Duration::from_secs(3600),
        )
        .unwrap();
        let ca = read_ca(&dir).unwrap();
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(dir.join("node-1.leaf"))
                .unwrap()
                .permissions()
                .mode();
            assert_eq!(mode & 0o777, 0o600, "private keys are owner-only");
        }
        for id in ["node-1", "node-2"] {
            let leaf = read_leaf(&dir, id).unwrap();
            fleetr_pki::verify_client(&ca, &leaf.cert, SystemTime::now()).unwrap();
        }
        // A leaf from another init does not chain to this CA.
        let other = std::env::temp_dir().join(format!("fleetr-creds-o-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&other);
        init(&other, &["node-1".into()], Duration::from_secs(3600)).unwrap();
        let foreign = read_leaf(&other, "node-1").unwrap();
        assert!(fleetr_pki::verify_client(&ca, &foreign.cert, SystemTime::now()).is_err());
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&other);
    }
}
