//! Credential files.
//!
//! `fleetr pki init` generates the built-in CA, persists it as `ca.pem`
//! ([`Ca::to_pem`]: certificate plus signing key, mode 0600) next to the public
//! certificate `ca.der`, and writes one leaf per identity (`<identity>.leaf`,
//! [`Leaf::to_pem`], mode 0600). Because the CA is stored, `fleetr pki issue`
//! can add or renew a leaf later from `ca.pem` without touching existing leaves
//! or restarting every process; a running process picks a renewed leaf up
//! through its [`fleetr_pki::LeafResolver`] (see `server::Tls`).
//!
//! The CA key at rest is unencrypted (the decision documented on
//! [`fleetr_pki::Ca`]): keep `ca.pem` on a trusted host only, and do not copy
//! it to nodes that only need their own leaf and `ca.der`.

use fleetr_pki::{Ca, Leaf, Usage};
use rustls::pki_types::{CertificateDer, PrivatePkcs8KeyDer};
use std::io;
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn bad(msg: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.to_string())
}

fn other(e: fleetr_pki::Error) -> io::Error {
    io::Error::other(e.to_string())
}

/// Reject an identity that would escape the credential directory when turned
/// into the leaf path `<identity>.leaf`: empty, `.` / `..`, or containing a
/// path separator (`/` or `\`, the latter so a directory written on one OS
/// cannot traverse on another). The rule is deliberately minimal — other
/// characters such as spaces and `:` stay allowed here; whether such an
/// identity makes a usable certificate is `fleetr-pki`'s call at issuance.
/// `fleetr-pki` itself does not reject separators, so every entry point that
/// builds a leaf path (`init`, `issue`, `read_leaf`) guards it here.
fn validate_identity(identity: &str) -> io::Result<()> {
    if identity.is_empty() || identity == "." || identity == ".." || identity.contains(['/', '\\'])
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid credential identity {identity:?}: must be a single file name"),
        ));
    }
    Ok(())
}

/// The leaf path for `identity` inside `dir`, after [`validate_identity`].
fn leaf_path(dir: &Path, identity: &str) -> io::Result<std::path::PathBuf> {
    validate_identity(identity)?;
    Ok(dir.join(format!("{identity}.leaf")))
}

/// Serialize a leaf in the pre-PEM bundle format: not_after unix seconds
/// (u64 BE), then length-prefixed identity, certificate and key.
///
/// shortcut: only kept so credential directories written before the PEM format
/// still load through [`read_leaf`]; nothing writes this format any more.
/// Revisit (delete) once no deployed directory predates the PEM format.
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

/// Decode the pre-PEM bundle format written by [`encode_leaf`]. The format
/// stored no serial or usage; a decoded leaf reports serial 0 and
/// [`Usage::Peer`], which is what `pki init` issued when it wrote bundles.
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
        serial: 0,
        usage: Usage::Peer,
        cert: CertificateDer::from(cert),
        key: PrivatePkcs8KeyDer::from(key),
        not_after: UNIX_EPOCH + Duration::from_secs(secs),
    })
}

pub fn read_ca(dir: &Path) -> io::Result<CertificateDer<'static>> {
    Ok(CertificateDer::from(std::fs::read(dir.join("ca.der"))?))
}

/// Load the stored CA (certificate plus signing key) from `ca.pem`.
pub fn read_ca_key(dir: &Path) -> io::Result<Ca> {
    let text = std::fs::read_to_string(dir.join("ca.pem"))?;
    Ca::from_pem(&text).map_err(other)
}

pub fn read_leaf(dir: &Path, identity: &str) -> io::Result<Leaf> {
    let bytes = std::fs::read(leaf_path(dir, identity)?)?;
    // Current format is PEM text; fall back to the pre-PEM binary bundle so
    // older credential directories keep working (see `encode_leaf`).
    if let Ok(text) = std::str::from_utf8(&bytes) {
        if let Ok(leaf) = Leaf::from_pem(text) {
            return Ok(leaf);
        }
    }
    decode_leaf(&bytes)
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
    // `mode` only applies when the file is created; tighten an existing file too.
    use std::os::unix::fs::PermissionsExt;
    f.set_permissions(std::fs::Permissions::from_mode(0o600))?;
    f.write_all(bytes)
}

/// Create `dir` with a fresh CA and one [`Usage::Peer`] leaf per identity.
/// The CA is persisted (`ca.pem`, mode 0600) so leaves can be added or
/// renewed later with [`issue`]; `ca.der` is the public certificate peers trust.
pub fn init(dir: &Path, identities: &[String], validity: Duration) -> io::Result<()> {
    // Validate every identity before writing anything, so a rejected
    // identity leaves no half-initialized directory behind.
    for id in identities {
        validate_identity(id)?;
    }
    let now = SystemTime::now();
    let ca = Ca::generate("fleetr-ca", now, validity).map_err(other)?;
    std::fs::create_dir_all(dir)?;
    write_private(&dir.join("ca.pem"), ca.to_pem().as_bytes())?;
    std::fs::write(dir.join("ca.der"), ca.cert().as_ref())?;
    for id in identities {
        let leaf = ca.issue(id, now, validity).map_err(other)?;
        write_private(&leaf_path(dir, id)?, leaf.to_pem().as_bytes())?;
    }
    Ok(())
}

/// Issue a new leaf for `identity` from the CA stored in `dir`, writing
/// `<identity>.leaf` (mode 0600) and leaving every other file untouched.
/// Re-issuing an existing identity replaces its leaf, which is how a leaf is
/// renewed; the old certificate stays valid until it expires or is revoked.
pub fn issue(dir: &Path, identity: &str, usage: Usage, validity: Duration) -> io::Result<Leaf> {
    let path = leaf_path(dir, identity)?;
    let ca = read_ca_key(dir)?;
    let leaf = ca
        .issue_with(identity, usage, SystemTime::now(), validity)
        .map_err(other)?;
    write_private(&path, leaf.to_pem().as_bytes())?;
    Ok(leaf)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir(tag: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("fleetr-creds-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    #[cfg(unix)]
    fn mode(path: &Path) -> u32 {
        use std::os::unix::fs::PermissionsExt;
        std::fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    #[test]
    fn legacy_leaf_bundle_round_trips_and_rejects_truncation_and_trailing_bytes() {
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
        let dir = temp_dir("init");
        init(
            &dir,
            &["node-1".into(), "node-2".into()],
            Duration::from_secs(3600),
        )
        .unwrap();
        let ca = read_ca(&dir).unwrap();
        #[cfg(unix)]
        {
            assert_eq!(mode(&dir.join("ca.pem")), 0o600, "CA key is owner-only");
            assert_eq!(
                mode(&dir.join("node-1.leaf")),
                0o600,
                "private keys are owner-only"
            );
        }
        for id in ["node-1", "node-2"] {
            let leaf = read_leaf(&dir, id).unwrap();
            assert_eq!(leaf.identity, id);
            assert_eq!(leaf.usage, Usage::Peer);
            assert_ne!(leaf.serial, 0, "PEM leaves carry their real serial");
            fleetr_pki::verify_client(&ca, &leaf.cert, SystemTime::now()).unwrap();
        }
        // A leaf from another init does not chain to this CA.
        let other = temp_dir("init-o");
        init(&other, &["node-1".into()], Duration::from_secs(3600)).unwrap();
        let foreign = read_leaf(&other, "node-1").unwrap();
        assert!(fleetr_pki::verify_client(&ca, &foreign.cert, SystemTime::now()).is_err());
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&other);
    }

    #[test]
    fn stored_ca_reloads_and_issues_a_leaf_the_original_trust_accepts() {
        let dir = temp_dir("reload");
        init(&dir, &["node-1".into()], Duration::from_secs(3600)).unwrap();
        let trust = fleetr_pki::Trust::new(&[read_ca(&dir).unwrap()]).unwrap();
        let before = std::fs::read(dir.join("node-1.leaf")).unwrap();

        // A leaf issued later, from the reloaded CA, verifies against the
        // trust bundle built from the original `ca.der`.
        let issued = issue(&dir, "node-2", Usage::Server, Duration::from_secs(600)).unwrap();
        trust
            .verify_server(&issued.cert, "node-2", SystemTime::now())
            .unwrap();
        // Existing leaves are untouched, and the new leaf round-trips from disk.
        assert_eq!(std::fs::read(dir.join("node-1.leaf")).unwrap(), before);
        let back = read_leaf(&dir, "node-2").unwrap();
        assert_eq!(back.identity, "node-2");
        assert_eq!(back.usage, Usage::Server);
        assert_eq!(back.serial, issued.serial);
        assert_eq!(back.cert, issued.cert);
        assert_eq!(back.key.secret_pkcs8_der(), issued.key.secret_pkcs8_der());
        #[cfg(unix)]
        assert_eq!(mode(&dir.join("node-2.leaf")), 0o600);

        // Renewing replaces the leaf with a fresh serial that still verifies.
        let renewed = issue(&dir, "node-1", Usage::Peer, Duration::from_secs(600)).unwrap();
        assert_ne!(
            std::fs::read(dir.join("node-1.leaf")).unwrap(),
            before,
            "renewal rewrites the leaf"
        );
        trust
            .verify_client(&renewed.cert, SystemTime::now())
            .unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn read_leaf_still_loads_a_pre_pem_bundle() {
        let dir = temp_dir("legacy");
        std::fs::create_dir_all(&dir).unwrap();
        let now = SystemTime::now();
        let ca = Ca::generate("t", now, Duration::from_secs(3600)).unwrap();
        let leaf = ca.issue("node-1", now, Duration::from_secs(600)).unwrap();
        std::fs::write(dir.join("node-1.leaf"), encode_leaf(&leaf)).unwrap();
        let back = read_leaf(&dir, "node-1").unwrap();
        assert_eq!(back.identity, "node-1");
        assert_eq!(back.cert, leaf.cert);
        assert_eq!(back.key.secret_pkcs8_der(), leaf.key.secret_pkcs8_der());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn issue_without_a_stored_ca_fails() {
        let dir = temp_dir("noca");
        std::fs::create_dir_all(&dir).unwrap();
        assert!(issue(&dir, "node-1", Usage::Peer, Duration::from_secs(600)).is_err());
        assert!(!dir.join("node-1.leaf").exists(), "no leaf is written");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn identities_that_escape_the_credential_directory_are_rejected() {
        // The rule is minimal: only what can traverse a path is refused.
        for ok in ["node-1", "node 1", "node:1", ".hidden", "a..b"] {
            assert!(validate_identity(ok).is_ok(), "{ok:?} stays allowed");
        }
        for bad_id in ["", ".", "..", "../escape", "a/b", "a\\b", "/abs"] {
            let err = validate_identity(bad_id).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidInput, "{bad_id:?}");
            assert!(
                err.to_string().contains(&format!("{bad_id:?}")),
                "error names the identity: {err}"
            );
        }

        let base = temp_dir("escape");
        let dir = base.join("creds");
        // init refuses before writing anything, inside or outside `dir`,
        // even when a valid identity precedes the escaping one.
        let err = init(
            &dir,
            &["node-1".into(), "../escape".into()],
            Duration::from_secs(3600),
        )
        .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        assert!(!base.join("escape.leaf").exists(), "nothing outside dir");
        assert!(!dir.exists(), "no half-initialized directory");

        init(&dir, &["node-1".into()], Duration::from_secs(3600)).unwrap();
        // issue refuses and writes nothing outside `dir`.
        let err = issue(&dir, "../escape", Usage::Peer, Duration::from_secs(600)).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        assert!(!base.join("escape.leaf").exists(), "nothing outside dir");

        // read_leaf refuses even when a readable leaf sits at the traversed
        // path, while a normal identity still round-trips.
        std::fs::copy(dir.join("node-1.leaf"), base.join("escape.leaf")).unwrap();
        let err = read_leaf(&dir, "../escape").unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(read_leaf(&dir, "node-1").unwrap().identity, "node-1");
        let _ = std::fs::remove_dir_all(&base);
    }
}
