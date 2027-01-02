//! Credential files.
//!
//! `fleetr pki init` generates the built-in CA, persists it as `ca.pem`
//! ([`Ca::to_pem`]: certificate plus signing key, mode 0600) next to the public
//! certificate `ca.der`, and writes one leaf per identity (`<identity>.leaf`,
//! [`Leaf::to_pem`], mode 0600). Because the CA is stored, `fleetr pki issue`
//! can add or renew a leaf later from `ca.pem` without touching existing leaves
//! or restarting every process; a running server or agent polls its own leaf
//! file ([`LeafReloader`], every [`LEAF_RELOAD_INTERVAL`]) and hot-swaps a
//! renewed leaf into its live TLS configs through
//! [`fleetr_pki::LeafResolver`] (see `server::Tls`). Renewal stays an
//! operator action that writes the file: nothing here re-issues from the CA,
//! so a node holding only its leaf and `ca.der` keeps working.
//!
//! The CA key at rest is plaintext unless a passphrase is configured (see
//! [`ca_passphrase`]): with one, `pki init` writes the passphrase-encrypted
//! PKCS#8 form ([`Ca::to_pem_encrypted`]) and `pki issue` needs the same
//! passphrase to load it. Either way keep `ca.pem` on a trusted host only,
//! and do not copy it to nodes that only need their own leaf and `ca.der`.
//! On a server, `ca.pem` in its credentials directory is also what enables
//! Pod and Service leaf issuance there (fleetr#306, fleetr#308, see
//! [`crate::pod_csr`] and [`crate::service_csr`]): a server that should
//! not sign leaves must not hold it.

use fleetr_pki::{Ca, Leaf, Usage};
use rustls::pki_types::{CertificateDer, PrivatePkcs8KeyDer};
use sha2::{Digest, Sha256};
use std::io;
use std::path::{Path, PathBuf};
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

/// Decode the pre-PEM bundle format: not_after unix seconds (u64 BE), then
/// length-prefixed (u32 BE) identity, certificate and key. The format stored
/// no serial or usage; a decoded leaf reports serial 0 and [`Usage::Peer`],
/// which is what `pki init` issued when it wrote bundles.
///
/// shortcut: decode-only. Nothing writes this format any more and there is
/// deliberately no encoder, so no caller can start writing it again; this
/// decoder exists only so credential directories written before the PEM
/// format still load through [`read_leaf`]. Delete it (and the `read_leaf`
/// fallback) once no deployed directory predates the PEM format.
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

/// Environment variable holding the CA passphrase itself.
pub const CA_PASSPHRASE_ENV: &str = "FLEETR_CA_PASSPHRASE";
/// Environment variable holding the path of a file whose contents are the
/// CA passphrase (one trailing newline is stripped, as editors and secret
/// mounts add one). Takes precedence over [`CA_PASSPHRASE_ENV`].
pub const CA_PASSPHRASE_FILE_ENV: &str = "FLEETR_CA_PASSPHRASE_FILE";

/// Source the configured CA passphrase, if any (fleetr#238). The passphrase
/// is never a CLI argument (visible in `ps`) and never logged; the file form
/// keeps it out of the process environment too. An empty configured
/// passphrase is an error rather than "no passphrase", so a misconfigured
/// deployment cannot silently write a plaintext CA.
pub fn ca_passphrase() -> io::Result<Option<Vec<u8>>> {
    resolve_passphrase(
        std::env::var_os(CA_PASSPHRASE_FILE_ENV),
        std::env::var_os(CA_PASSPHRASE_ENV),
    )
}

fn resolve_passphrase(
    file: Option<std::ffi::OsString>,
    env: Option<std::ffi::OsString>,
) -> io::Result<Option<Vec<u8>>> {
    let (source, mut bytes) = if let Some(path) = file {
        let bytes = std::fs::read(&path).map_err(|e| {
            io::Error::new(
                e.kind(),
                format!(
                    "{CA_PASSPHRASE_FILE_ENV}={}: {e}",
                    Path::new(&path).display()
                ),
            )
        })?;
        (CA_PASSPHRASE_FILE_ENV, bytes)
    } else if let Some(value) = env {
        let value = value.into_string().map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("{CA_PASSPHRASE_ENV} is not valid UTF-8"),
            )
        })?;
        (CA_PASSPHRASE_ENV, value.into_bytes())
    } else {
        return Ok(None);
    };
    if source == CA_PASSPHRASE_FILE_ENV && bytes.ends_with(b"\n") {
        bytes.pop();
        if bytes.ends_with(b"\r") {
            bytes.pop();
        }
    }
    if bytes.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{source} configures an empty CA passphrase"),
        ));
    }
    Ok(Some(bytes))
}

/// Load the stored CA (certificate plus signing key) from `ca.pem`, with no
/// passphrase: a plaintext CA loads, an encrypted one fails with the
/// distinct `fleetr-pki` passphrase-required error.
pub fn read_ca_key(dir: &Path) -> io::Result<Ca> {
    read_ca_key_with(dir, None)
}

/// Load the stored CA from `ca.pem`, decrypting it with `passphrase` when
/// the stored key is passphrase-encrypted. A plaintext CA loads unchanged
/// whether or not a passphrase is configured; an encrypted CA with a
/// missing or wrong passphrase fails distinctly and is never regenerated.
pub fn read_ca_key_with(dir: &Path, passphrase: Option<&[u8]>) -> io::Result<Ca> {
    let text = std::fs::read_to_string(dir.join("ca.pem"))?;
    Ca::from_pem_with_passphrase(&text, passphrase).map_err(other)
}

fn parse_leaf(bytes: &[u8]) -> io::Result<Leaf> {
    // Current format is PEM text; fall back to the decode-only pre-PEM
    // binary bundle so older credential directories keep working.
    if let Ok(text) = std::str::from_utf8(bytes) {
        if let Ok(leaf) = Leaf::from_pem(text) {
            return Ok(leaf);
        }
    }
    decode_leaf(bytes)
}

pub fn read_leaf(dir: &Path, identity: &str) -> io::Result<Leaf> {
    parse_leaf(&std::fs::read(leaf_path(dir, identity)?)?)
}

/// How often a long-running process re-reads its leaf file for a renewal
/// written by `fleetr pki issue`. Renewal is an operator action taken well
/// before expiry, so a coarse poll is plenty; the file is small.
pub const LEAF_RELOAD_INTERVAL: Duration = Duration::from_secs(30);

/// Outcome of one [`LeafReloader::poll`].
#[derive(Debug, PartialEq, Eq)]
pub enum LeafReload {
    /// The file still holds the leaf already in use; nothing was swapped.
    Unchanged,
    /// A renewed leaf was swapped in; carries its serial.
    Swapped { serial: u128 },
    /// The file changed but was not usable (unreadable, unparsable, wrong
    /// identity, expired, not chaining to the process CA, or the swap
    /// itself failed). The current leaf
    /// stays in use. Returned once per distinct bad content, so the caller
    /// can log it without spamming once per poll.
    Rejected(String),
    /// The same bad content as the previous poll; already reported.
    AlreadyRejected,
}

/// What was last rejected, so an identical failure is reported once.
/// Unreadable is keyed by the error kind: a file that stays missing is one
/// failure, while a later permission error is a new one.
#[derive(PartialEq, Eq)]
enum Rejected {
    Unreadable(io::ErrorKind),
    Content([u8; 32]),
}

/// Polls `<identity>.leaf` in a credentials directory and swaps a renewed
/// leaf into the caller's live TLS configs (fleetr#219). Change detection
/// compares a SHA-256 of the file content, not mtime, so a same-mtime
/// rewrite is still picked up. A bad replacement never takes TLS down: the
/// current leaf keeps being presented and the next distinct content is
/// retried.
pub struct LeafReloader {
    dir: PathBuf,
    identity: String,
    /// Hash of the content currently in use, seeded from the file at
    /// construction. Callers must construct the reloader *before*
    /// loading the startup leaf, so a renewal written during startup
    /// differs from this seed and is swapped in on the first poll
    /// instead of being mistaken for the leaf already in use.
    in_use: Option<[u8; 32]>,
    rejected: Option<Rejected>,
}

impl LeafReloader {
    pub fn new(dir: &Path, identity: &str) -> LeafReloader {
        let in_use = leaf_path(dir, identity)
            .and_then(std::fs::read)
            .ok()
            .map(|bytes| Sha256::digest(&bytes).into());
        LeafReloader {
            dir: dir.to_path_buf(),
            identity: identity.to_string(),
            in_use,
            rejected: None,
        }
    }

    /// Re-read the leaf file once. On a usable change, `swap` installs the
    /// new leaf (in production `server::Tls::swap_leaf`); only a successful
    /// swap marks the content in use.
    pub fn poll<E: std::fmt::Display>(
        &mut self,
        now: SystemTime,
        swap: impl FnOnce(&Leaf) -> Result<(), E>,
    ) -> LeafReload {
        let bytes = match leaf_path(&self.dir, &self.identity).and_then(std::fs::read) {
            Ok(bytes) => bytes,
            Err(e) => return self.reject(Rejected::Unreadable(e.kind()), e.to_string()),
        };
        let hash: [u8; 32] = Sha256::digest(&bytes).into();
        if self.in_use == Some(hash) {
            // Back to (or still on) the leaf in use: a later bad write,
            // even one identical to an earlier rejection, reports afresh.
            self.rejected = None;
            return LeafReload::Unchanged;
        }
        let leaf = match parse_leaf(&bytes) {
            Ok(leaf) => leaf,
            Err(e) => return self.reject(Rejected::Content(hash), e.to_string()),
        };
        if leaf.identity != self.identity {
            return self.reject(
                Rejected::Content(hash),
                format!(
                    "leaf is for identity {:?}, not {:?}",
                    leaf.identity, self.identity
                ),
            );
        }
        if leaf.not_after <= now {
            return self.reject(
                Rejected::Content(hash),
                format!("leaf for {:?} is already expired", self.identity),
            );
        }
        match swap(&leaf) {
            Ok(()) => {
                self.in_use = Some(hash);
                self.rejected = None;
                LeafReload::Swapped {
                    serial: leaf.serial,
                }
            }
            Err(e) => self.reject(Rejected::Content(hash), e.to_string()),
        }
    }

    fn reject(&mut self, key: Rejected, why: String) -> LeafReload {
        if self.rejected.as_ref() == Some(&key) {
            LeafReload::AlreadyRejected
        } else {
            self.rejected = Some(key);
            LeafReload::Rejected(why)
        }
    }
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
    init_with_passphrase(dir, identities, validity, None)
}

/// [`init`], writing `ca.pem` passphrase-encrypted when `passphrase` is
/// configured and plaintext otherwise.
pub fn init_with_passphrase(
    dir: &Path,
    identities: &[String],
    validity: Duration,
    passphrase: Option<&[u8]>,
) -> io::Result<()> {
    // Validate every identity before writing anything, so a rejected
    // identity leaves no half-initialized directory behind.
    for id in identities {
        validate_identity(id)?;
    }
    let now = SystemTime::now();
    let ca = Ca::generate("fleetr-ca", now, validity).map_err(other)?;
    // Serialize (and encrypt) before writing anything, so a rejected
    // passphrase leaves no half-initialized directory behind either.
    let ca_pem = match passphrase {
        Some(passphrase) => ca.to_pem_encrypted(passphrase).map_err(other)?,
        None => ca.to_pem(),
    };
    std::fs::create_dir_all(dir)?;
    write_private(&dir.join("ca.pem"), ca_pem.as_bytes())?;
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
    issue_with_passphrase(dir, identity, usage, validity, None)
}

/// [`issue`], loading an encrypted stored CA with `passphrase`. The stored
/// `ca.pem` is never rewritten here, so a plaintext CA stays plaintext (and
/// an encrypted one stays encrypted) until the operator re-runs `init`.
pub fn issue_with_passphrase(
    dir: &Path,
    identity: &str,
    usage: Usage,
    validity: Duration,
    passphrase: Option<&[u8]>,
) -> io::Result<Leaf> {
    let path = leaf_path(dir, identity)?;
    let ca = read_ca_key_with(dir, passphrase)?;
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

    /// A pre-PEM leaf bundle as literal bytes, written out by hand from the
    /// documented layout (not produced by any encoder — there is none), so
    /// the decoder's contract with already-deployed directories is pinned
    /// independently: not_after 1893456000 (u64 BE), then length-prefixed
    /// identity "node-1", certificate bytes and key bytes.
    const LEGACY_LEAF: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x70, 0xdb, 0xd8, 0x80, // not_after secs
        0x00, 0x00, 0x00, 0x06, b'n', b'o', b'd', b'e', b'-', b'1', // identity
        0x00, 0x00, 0x00, 0x05, 0x30, 0x03, 0x02, 0x01, 0x05, // certificate
        0x00, 0x00, 0x00, 0x04, 0x01, 0x02, 0x03, 0x04, // key
    ];

    #[test]
    fn legacy_leaf_bundle_decodes_the_literal_fixture_and_rejects_bad_lengths() {
        let back = decode_leaf(LEGACY_LEAF).unwrap();
        assert_eq!(back.identity, "node-1");
        assert_eq!(back.serial, 0, "the bundle stored no serial");
        assert_eq!(back.usage, Usage::Peer, "the bundle stored no usage");
        assert_eq!(back.cert.as_ref(), &[0x30, 0x03, 0x02, 0x01, 0x05]);
        assert_eq!(back.key.secret_pkcs8_der(), &[0x01, 0x02, 0x03, 0x04]);
        assert_eq!(
            back.not_after.duration_since(UNIX_EPOCH).unwrap().as_secs(),
            1_893_456_000
        );
        for cut in 0..LEGACY_LEAF.len() {
            assert!(decode_leaf(&LEGACY_LEAF[..cut]).is_err(), "cut at {cut}");
        }
        let mut long = LEGACY_LEAF.to_vec();
        long.push(0);
        assert!(decode_leaf(&long).is_err(), "trailing bytes are rejected");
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
        std::fs::write(dir.join("node-1.leaf"), LEGACY_LEAF).unwrap();
        let back = read_leaf(&dir, "node-1").unwrap();
        assert_eq!(back.identity, "node-1");
        assert_eq!(back.serial, 0);
        assert_eq!(back.usage, Usage::Peer);
        assert_eq!(back.cert.as_ref(), &[0x30, 0x03, 0x02, 0x01, 0x05]);
        assert_eq!(back.key.secret_pkcs8_der(), &[0x01, 0x02, 0x03, 0x04]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A reloader wired to a real `Tls` the way `main` wires it, recording
    /// every serial actually swapped in. If the poll/reload wiring stopped
    /// calling the swap, `swapped` would stay empty and these tests fail.
    struct Harness {
        dir: std::path::PathBuf,
        tls: crate::server::Tls,
        reloader: LeafReloader,
        swapped: Vec<u128>,
    }

    impl Harness {
        fn new(tag: &str) -> Harness {
            let dir = temp_dir(tag);
            init(
                &dir,
                &["node-1".into(), "node-2".into()],
                Duration::from_secs(3600),
            )
            .unwrap();
            let reloader = LeafReloader::new(&dir, "node-1");
            let leaf = read_leaf(&dir, "node-1").unwrap();
            let tls = crate::server::Tls::new(&read_ca(&dir).unwrap(), &leaf).unwrap();
            Harness {
                dir,
                tls,
                reloader,
                swapped: Vec::new(),
            }
        }

        fn poll(&mut self) -> LeafReload {
            let tls = &self.tls;
            let swapped = &mut self.swapped;
            self.reloader.poll(SystemTime::now(), |leaf| {
                tls.swap_leaf(leaf)?;
                swapped.push(leaf.serial);
                Ok::<(), fleetr_pki::Error>(())
            })
        }
    }

    impl Drop for Harness {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    #[test]
    fn reloader_swaps_a_renewed_leaf_and_ignores_an_unchanged_file() {
        let mut h = Harness::new("reload-swap");
        // Unchanged since startup: no swap.
        assert_eq!(h.poll(), LeafReload::Unchanged);
        assert!(h.swapped.is_empty());

        let renewed = issue(&h.dir, "node-1", Usage::Peer, Duration::from_secs(600)).unwrap();
        assert_eq!(
            h.poll(),
            LeafReload::Swapped {
                serial: renewed.serial
            }
        );
        assert_eq!(h.swapped, [renewed.serial], "new leaf presented");
        // The same content again does not re-swap.
        assert_eq!(h.poll(), LeafReload::Unchanged);
        assert_eq!(h.swapped, [renewed.serial]);
    }

    #[test]
    fn reloader_constructed_before_startup_load_does_not_drop_a_renewal() {
        // Startup race (review of PR #221): the reloader seeds from the
        // file at construction, so it must be constructed before the
        // startup leaf is loaded. A renewal landing in between is then
        // either the leaf loaded at startup or swapped in on the first
        // poll -- here it is loaded at startup, and the poll must still
        // report `Swapped` (a harmless re-swap), never `Unchanged`,
        // which would mean the renewal was recorded as in use while
        // `Tls` might still present the old leaf.
        let dir = temp_dir("reload-startup-race");
        init(&dir, &["node-1".into()], Duration::from_secs(3600)).unwrap();
        let mut reloader = LeafReloader::new(&dir, "node-1");
        let renewed = issue(&dir, "node-1", Usage::Peer, Duration::from_secs(600)).unwrap();
        let leaf = read_leaf(&dir, "node-1").unwrap();
        assert_eq!(leaf.serial, renewed.serial, "renewal loaded at startup");
        let tls = crate::server::Tls::new(&read_ca(&dir).unwrap(), &leaf).unwrap();
        let mut swapped = Vec::new();
        let outcome = reloader.poll(SystemTime::now(), |leaf| {
            tls.swap_leaf(leaf)?;
            swapped.push(leaf.serial);
            Ok::<(), fleetr_pki::Error>(())
        });
        assert_eq!(
            outcome,
            LeafReload::Swapped {
                serial: renewed.serial
            }
        );
        assert_eq!(swapped, [renewed.serial]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn reloader_keeps_the_old_leaf_on_an_invalid_replacement_and_reports_it_once() {
        let mut h = Harness::new("reload-invalid");
        std::fs::write(h.dir.join("node-1.leaf"), b"truncated write").unwrap();
        assert!(
            matches!(h.poll(), LeafReload::Rejected(_)),
            "invalid leaf rejected, loop not errored"
        );
        assert!(h.swapped.is_empty(), "old leaf stays in use");
        assert_eq!(h.poll(), LeafReload::AlreadyRejected, "logged once");
        // Different bad content is a new report.
        std::fs::write(h.dir.join("node-1.leaf"), b"still bad, differently").unwrap();
        assert!(matches!(h.poll(), LeafReload::Rejected(_)));
        // A later valid renewal is picked up.
        let renewed = issue(&h.dir, "node-1", Usage::Peer, Duration::from_secs(600)).unwrap();
        assert_eq!(
            h.poll(),
            LeafReload::Swapped {
                serial: renewed.serial
            }
        );
    }

    #[test]
    fn reloader_rejects_wrong_identity_expired_and_missing_leaves() {
        let mut h = Harness::new("reload-reject");
        // Another identity's leaf in this process's file.
        std::fs::copy(h.dir.join("node-2.leaf"), h.dir.join("node-1.leaf")).unwrap();
        match h.poll() {
            LeafReload::Rejected(why) => assert!(why.contains("node-2"), "{why}"),
            other => panic!("wrong identity must be rejected, got {other:?}"),
        }
        // An already-expired leaf for the right identity.
        let ca = read_ca_key(&h.dir).unwrap();
        let past = SystemTime::now() - Duration::from_secs(7200);
        let expired = ca.issue("node-1", past, Duration::from_secs(3600)).unwrap();
        std::fs::write(h.dir.join("node-1.leaf"), expired.to_pem()).unwrap();
        match h.poll() {
            LeafReload::Rejected(why) => assert!(why.contains("expired"), "{why}"),
            other => panic!("expired leaf must be rejected, got {other:?}"),
        }
        // Missing file: reported once, then quiet, and recovery swaps.
        std::fs::remove_file(h.dir.join("node-1.leaf")).unwrap();
        assert!(matches!(h.poll(), LeafReload::Rejected(_)));
        assert_eq!(h.poll(), LeafReload::AlreadyRejected);
        assert!(h.swapped.is_empty(), "old leaf kept throughout");
        let renewed = issue(&h.dir, "node-1", Usage::Peer, Duration::from_secs(600)).unwrap();
        assert_eq!(
            h.poll(),
            LeafReload::Swapped {
                serial: renewed.serial
            }
        );
    }

    #[test]
    fn reloader_rejects_a_same_identity_leaf_from_a_foreign_ca() {
        // fleetr#222: a leaf for the right identity issued by a different
        // CA parses and is unexpired, but swapping it in would make every
        // handshake fail at the peer. It must be rejected like any other
        // bad replacement, with the current leaf kept.
        let mut h = Harness::new("reload-foreign-ca");
        let other = temp_dir("reload-foreign-ca-o");
        init(&other, &["node-1".into()], Duration::from_secs(3600)).unwrap();
        std::fs::copy(other.join("node-1.leaf"), h.dir.join("node-1.leaf")).unwrap();
        assert!(
            matches!(h.poll(), LeafReload::Rejected(_)),
            "foreign-CA leaf rejected"
        );
        assert!(h.swapped.is_empty(), "old leaf stays in use");
        assert_eq!(h.poll(), LeafReload::AlreadyRejected, "logged once");
        // A renewal from this process's own CA still swaps in.
        let renewed = issue(&h.dir, "node-1", Usage::Peer, Duration::from_secs(600)).unwrap();
        assert_eq!(
            h.poll(),
            LeafReload::Swapped {
                serial: renewed.serial
            }
        );
        let _ = std::fs::remove_dir_all(&other);
    }

    #[test]
    fn tls_new_rejects_a_startup_leaf_from_a_foreign_ca() {
        // The startup path has the same check as the reload path
        // (fleetr#222): fail fast instead of presenting a leaf no peer
        // will accept.
        let dir = temp_dir("startup-foreign-ca");
        init(&dir, &["node-1".into()], Duration::from_secs(3600)).unwrap();
        let other = temp_dir("startup-foreign-ca-o");
        init(&other, &["node-1".into()], Duration::from_secs(3600)).unwrap();
        let foreign = read_leaf(&other, "node-1").unwrap();
        assert!(
            crate::server::Tls::new(&read_ca(&dir).unwrap(), &foreign).is_err(),
            "foreign-CA startup leaf refused"
        );
        let own = read_leaf(&dir, "node-1").unwrap();
        crate::server::Tls::new(&read_ca(&dir).unwrap(), &own).unwrap();
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&other);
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
    fn encrypted_ca_loads_with_the_configured_passphrase_and_issues() {
        let dir = temp_dir("encrypted-ca");
        init_with_passphrase(
            &dir,
            &["node-1".into()],
            Duration::from_secs(3600),
            Some(b"correct horse"),
        )
        .unwrap();
        let stored = std::fs::read_to_string(dir.join("ca.pem")).unwrap();
        assert!(
            stored.contains("ENCRYPTED PRIVATE KEY"),
            "stored CA key is the encrypted form: {stored}"
        );
        assert!(
            !stored.lines().any(|l| l == "-----BEGIN PRIVATE KEY-----"),
            "no plaintext private key block is stored"
        );
        #[cfg(unix)]
        assert_eq!(mode(&dir.join("ca.pem")), 0o600, "CA key is owner-only");

        // The configured passphrase loads the same CA: a leaf issued from
        // it verifies against the trust from the written `ca.der`.
        let trust = fleetr_pki::Trust::new(&[read_ca(&dir).unwrap()]).unwrap();
        let issued = issue_with_passphrase(
            &dir,
            "node-2",
            Usage::Peer,
            Duration::from_secs(600),
            Some(b"correct horse"),
        )
        .unwrap();
        trust
            .verify_client(&issued.cert, SystemTime::now())
            .unwrap();
        assert_eq!(
            std::fs::read_to_string(dir.join("ca.pem")).unwrap(),
            stored,
            "issue never rewrites the stored CA"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn encrypted_ca_with_missing_or_wrong_passphrase_fails_distinctly() {
        let dir = temp_dir("encrypted-ca-bad-pass");
        init_with_passphrase(
            &dir,
            &["node-1".into()],
            Duration::from_secs(3600),
            Some(b"correct horse"),
        )
        .unwrap();
        let stored = std::fs::read(dir.join("ca.pem")).unwrap();

        let missing = issue(&dir, "node-2", Usage::Peer, Duration::from_secs(600)).unwrap_err();
        assert!(
            missing.to_string().contains("passphrase is required"),
            "missing passphrase is distinct: {missing}"
        );
        let wrong = issue_with_passphrase(
            &dir,
            "node-2",
            Usage::Peer,
            Duration::from_secs(600),
            Some(b"wrong"),
        )
        .unwrap_err();
        assert!(
            wrong.to_string().contains("does not decrypt"),
            "wrong passphrase is distinct: {wrong}"
        );
        assert!(!dir.join("node-2.leaf").exists(), "no leaf is written");
        assert_eq!(
            std::fs::read(dir.join("ca.pem")).unwrap(),
            stored,
            "the CA is never regenerated on a passphrase failure"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn plaintext_ca_still_loads_with_and_without_a_passphrase() {
        let dir = temp_dir("plaintext-ca");
        init(&dir, &["node-1".into()], Duration::from_secs(3600)).unwrap();
        let stored = std::fs::read_to_string(dir.join("ca.pem")).unwrap();
        assert!(
            stored.lines().any(|l| l == "-----BEGIN PRIVATE KEY-----"),
            "no passphrase configured writes the plaintext form"
        );
        read_ca_key(&dir).unwrap();
        // A passphrase configured against a plaintext CA is ignored on load
        // (existing directories keep working), and issue does not rewrite
        // the stored CA into the encrypted form.
        issue_with_passphrase(
            &dir,
            "node-2",
            Usage::Peer,
            Duration::from_secs(600),
            Some(b"configured but unused"),
        )
        .unwrap();
        assert_eq!(std::fs::read_to_string(dir.join("ca.pem")).unwrap(), stored);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn passphrase_sourcing_prefers_the_file_and_rejects_empty() {
        let dir = temp_dir("passphrase-source");
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("passphrase");
        std::fs::write(&file, b"from file\r\n").unwrap();
        assert_eq!(
            resolve_passphrase(Some(file.clone().into()), Some("from env".into()))
                .unwrap()
                .as_deref(),
            Some(b"from file".as_slice()),
            "file wins and one trailing newline is stripped"
        );
        assert_eq!(
            resolve_passphrase(None, Some("from env".into()))
                .unwrap()
                .as_deref(),
            Some(b"from env".as_slice())
        );
        assert_eq!(resolve_passphrase(None, None).unwrap(), None);
        // Empty configured values fail instead of silently meaning plaintext.
        assert!(resolve_passphrase(None, Some("".into())).is_err());
        std::fs::write(&file, b"\n").unwrap();
        assert!(resolve_passphrase(Some(file.clone().into()), None).is_err());
        // A missing passphrase file names the path, never a passphrase.
        let err = resolve_passphrase(Some(dir.join("missing").into()), None).unwrap_err();
        assert!(err.to_string().contains("missing"), "{err}");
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
