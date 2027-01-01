//! Checkpoint-image transfer between hosts (fleetr#286).
//!
//! The live-migration E2E (fleetr#149) copied the CRIU image between
//! two directories on one host, which proved nothing about moving an
//! image between machines. This module is the network leg: it streams
//! every regular file of a checkpoint image directory over a
//! caller-provided byte stream, so the image bytes cross a socket
//! instead of a shared filesystem.
//!
//! The stream is generic over `Read + Write` on purpose: production
//! wiring must pass the agents' mTLS channel (a checkpoint image is
//! process memory, see docs/live-migration.md "Security"), never a
//! plaintext socket. The two-host harness
//! (`examples/checkpoint-transfer.rs`) uses a plain TCP stream and is
//! for a trusted network only.
//!
//! Wire format (all integers big-endian):
//! `magic "FLCKPT01"`, `u32` file count, then per file: `u16` name
//! length, name bytes, `u64` content length, 32-byte SHA-256 of the
//! content, then the content. The receiver answers one byte: `K`
//! after the verified image is in place, or `E` plus a `u16` length
//! and a message. The sender only reports success on `K`, so a
//! completed transfer means the target holds a verified image, not
//! merely that bytes were written to a socket.
//!
//! Receiver safety: files land in a sibling staging directory first
//! and move into the destination only after every file's SHA-256
//! verifies. Any failure (truncation, corruption, a name that is not
//! a plain file name, a duplicate) removes the staging directory and
//! leaves the destination untouched, so a partial or corrupt image
//! is never visible where restore would look for it. The destination
//! must be empty, so a stale image can never mix with the new one,
//! and received files are owner-only (`0600` on Unix) because a
//! checkpoint image is process memory. The sender likewise refuses
//! an empty image and any entry that is not a regular file, so an
//! incomplete image is never acknowledged as verified.
//!
//! `fleetr_runtime`'s `ImageDir` marks a directory it owns with a
//! `.fleetr-checkpoint-image` file. That marker is ownership
//! metadata, not image data: the sender never transfers it, the
//! receiver accepts a destination holding only its own marker (and
//! keeps that marker), and an incoming file with the marker's name
//! is refused so a sender can never overwrite the target's marker.

use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::fs;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

const MAGIC: &[u8; 8] = b"FLCKPT01";
/// Ownership marker `fleetr_runtime::checkpoint::ImageDir::create`
/// writes into every image directory it creates. It is not image
/// data and is never transferred (see module docs).
pub const IMAGE_MARKER: &str = ".fleetr-checkpoint-image";
const MAX_FILES: u32 = 10_000;
const MAX_NAME_LEN: usize = 255;
/// Sanity ceiling for one image file; a checkpoint larger than this
/// is a bug or an attack, not a Pod. Hypothesis: 64 GiB is far above
/// any Pod memory this orchestrator targets; revisit if a real
/// workload's image approaches it.
const MAX_FILE_LEN: u64 = 64 * 1024 * 1024 * 1024;
const CHUNK: usize = 64 * 1024;

/// What a completed transfer moved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TransferReport {
    pub files: usize,
    pub bytes: u64,
}

fn invalid(message: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

/// A transferable name is a plain file name: no separators, no `.` or
/// `..`, no NUL. Anything else could write outside the image dir.
fn validate_name(name: &str) -> io::Result<()> {
    if name.is_empty()
        || name.len() > MAX_NAME_LEN
        || name == "."
        || name == ".."
        || name.contains('/')
        || name.contains('\\')
        || name.contains('\0')
    {
        return Err(invalid(format!("invalid checkpoint file name {name:?}")));
    }
    Ok(())
}

fn sha256_file(path: &Path) -> io::Result<[u8; 32]> {
    let mut file = fs::File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; CHUNK];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hasher.finalize().into())
}

/// Send every regular file in `dir` over `stream` and wait for the
/// receiver's verified acknowledgement.
///
/// The directory must be quiescent (a frozen source's image): each
/// file is hashed, then streamed, and a file that changes size
/// between the two passes fails the transfer instead of sending a
/// torn image.
pub fn send_image_dir<S: Read + Write>(stream: &mut S, dir: &Path) -> io::Result<TransferReport> {
    let mut names: Vec<String> = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry
            .file_name()
            .into_string()
            .map_err(|_| invalid("checkpoint file name is not UTF-8".into()))?;
        // `DirEntry::metadata` does not follow symlinks, so a symlink
        // (like a subdirectory or device) is not a regular file here.
        // Skipping such an entry would acknowledge an incomplete
        // image as verified and only fail at restore on the target.
        if !entry.metadata()?.is_file() {
            return Err(invalid(format!(
                "checkpoint image entry {name} is not a regular file; \
                 refusing to send an incomplete image"
            )));
        }
        validate_name(&name)?;
        if name == IMAGE_MARKER {
            // Ownership metadata of the source directory, not image
            // data; the target keeps its own marker.
            continue;
        }
        names.push(name);
    }
    if names.is_empty() {
        return Err(invalid(
            "checkpoint image is empty; refusing to send it".into(),
        ));
    }
    names.sort();
    if names.len() > MAX_FILES as usize {
        return Err(invalid(format!(
            "checkpoint image has {} files, over the {MAX_FILES} limit",
            names.len()
        )));
    }

    stream.write_all(MAGIC)?;
    stream.write_all(&(names.len() as u32).to_be_bytes())?;
    let mut total: u64 = 0;
    for name in &names {
        let path = dir.join(name);
        let len = fs::metadata(&path)?.len();
        if len > MAX_FILE_LEN {
            return Err(invalid(format!(
                "checkpoint file {name} is {len} bytes, over the {MAX_FILE_LEN} limit"
            )));
        }
        let digest = sha256_file(&path)?;
        stream.write_all(&(name.len() as u16).to_be_bytes())?;
        stream.write_all(name.as_bytes())?;
        stream.write_all(&len.to_be_bytes())?;
        stream.write_all(&digest)?;
        let mut file = fs::File::open(&path)?;
        let sent = io::copy(&mut file, stream)?;
        if sent != len {
            return Err(invalid(format!(
                "checkpoint file {name} changed size while sending ({len} -> {sent})"
            )));
        }
        total += len;
    }
    stream.flush()?;

    let mut ack = [0u8; 1];
    stream.read_exact(&mut ack)?;
    match ack[0] {
        b'K' => Ok(TransferReport {
            files: names.len(),
            bytes: total,
        }),
        b'E' => {
            let mut len = [0u8; 2];
            stream.read_exact(&mut len)?;
            let mut msg = vec![0u8; u16::from_be_bytes(len) as usize];
            stream.read_exact(&mut msg)?;
            Err(invalid(format!(
                "receiver rejected the checkpoint image: {}",
                String::from_utf8_lossy(&msg)
            )))
        }
        other => Err(invalid(format!("unknown transfer acknowledgement {other}"))),
    }
}

fn receive_inner<S: Read + Write>(stream: &mut S, staging: &Path) -> io::Result<Vec<String>> {
    let mut magic = [0u8; 8];
    stream.read_exact(&mut magic)?;
    if &magic != MAGIC {
        return Err(invalid("not a checkpoint transfer stream".into()));
    }
    let mut count = [0u8; 4];
    stream.read_exact(&mut count)?;
    let count = u32::from_be_bytes(count);
    if count == 0 {
        return Err(invalid(
            "checkpoint image is empty (zero files); refusing it".into(),
        ));
    }
    if count > MAX_FILES {
        return Err(invalid(format!(
            "checkpoint image claims {count} files, over the {MAX_FILES} limit"
        )));
    }
    let mut seen: HashSet<String> = HashSet::new();
    let mut names = Vec::new();
    for _ in 0..count {
        let mut name_len = [0u8; 2];
        stream.read_exact(&mut name_len)?;
        let name_len = u16::from_be_bytes(name_len) as usize;
        if name_len == 0 || name_len > MAX_NAME_LEN {
            return Err(invalid(format!(
                "invalid checkpoint name length {name_len}"
            )));
        }
        let mut name_bytes = vec![0u8; name_len];
        stream.read_exact(&mut name_bytes)?;
        let name = String::from_utf8(name_bytes)
            .map_err(|_| invalid("checkpoint file name is not UTF-8".into()))?;
        validate_name(&name)?;
        if name == IMAGE_MARKER {
            return Err(invalid(format!(
                "checkpoint image must not contain the {IMAGE_MARKER}                  ownership marker; it is never transferred"
            )));
        }
        if !seen.insert(name.clone()) {
            return Err(invalid(format!("duplicate checkpoint file {name}")));
        }
        let mut len = [0u8; 8];
        stream.read_exact(&mut len)?;
        let len = u64::from_be_bytes(len);
        if len > MAX_FILE_LEN {
            return Err(invalid(format!(
                "checkpoint file {name} claims {len} bytes, over the {MAX_FILE_LEN} limit"
            )));
        }
        let mut expected = [0u8; 32];
        stream.read_exact(&mut expected)?;

        // Owner-only from creation: the staging dir is 0700, but the
        // file mode is what survives the rename into the destination,
        // and a checkpoint image is process memory.
        let mut options = fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(staging.join(&name))?;
        let mut hasher = Sha256::new();
        let mut remaining = len;
        let mut buf = vec![0u8; CHUNK];
        while remaining > 0 {
            let want = remaining.min(CHUNK as u64) as usize;
            stream.read_exact(&mut buf[..want])?;
            hasher.update(&buf[..want]);
            file.write_all(&buf[..want])?;
            remaining -= want as u64;
        }
        file.sync_all()?;
        let actual: [u8; 32] = hasher.finalize().into();
        if actual != expected {
            return Err(invalid(format!(
                "checkpoint file {name} failed SHA-256 verification"
            )));
        }
        names.push(name);
    }
    Ok(names)
}

fn send_ack<S: Write>(stream: &mut S, result: &io::Result<TransferReport>) -> io::Result<()> {
    match result {
        Ok(_) => {
            stream.write_all(b"K")?;
            stream.flush()
        }
        Err(e) => {
            // Best effort: tell the sender why, but the local error
            // is the one that matters if the stream is already gone.
            let msg = e.to_string();
            let msg = &msg.as_bytes()[..msg.len().min(u16::MAX as usize)];
            let _ = stream.write_all(b"E");
            let _ = stream.write_all(&(msg.len() as u16).to_be_bytes());
            let _ = stream.write_all(msg);
            let _ = stream.flush();
            Ok(())
        }
    }
}

/// Receive an image into `dst`, which must already exist and hold no
/// image files yet (the caller owns creating it, e.g.
/// `fleetr_runtime`'s `ImageDir::create`, whose ownership marker is
/// the one entry allowed and is kept). A destination with any other
/// entry is refused before
/// anything is read, so stale files from an earlier image can never
/// mix into the received one. Files are staged beside `dst` and
/// moved in only after the whole image verifies; on failure `dst`
/// is left exactly as it was.
pub fn receive_image_dir<S: Read + Write>(
    stream: &mut S,
    dst: &Path,
) -> io::Result<TransferReport> {
    if !dst.is_dir() {
        let result = Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!(
                "checkpoint destination {} is not a directory",
                dst.display()
            ),
        ));
        let _ = send_ack(stream, &result);
        return result;
    }
    // The destination must hold no image files yet. The one allowed
    // entry is the `ImageDir` ownership marker: `ImageDir::create`
    // writes it into the fresh destination before the transfer, so
    // refusing it would break the normal path. Anything else (or a
    // marker that is not a regular file) is a stale image.
    let existing = fs::read_dir(dst).and_then(|entries| {
        let mut stale: Option<String> = None;
        for entry in entries {
            let entry = entry?;
            let name = entry.file_name().to_string_lossy().into_owned();
            if name != IMAGE_MARKER || !entry.metadata()?.is_file() {
                stale = Some(name);
                break;
            }
        }
        Ok(stale)
    });
    match existing {
        Ok(Some(name)) => {
            let result = Err(invalid(format!(
                "checkpoint destination {} is not empty (found {name}); \
                 refusing to mix a received image with existing files",
                dst.display()
            )));
            let _ = send_ack(stream, &result);
            return result;
        }
        Ok(None) => {}
        Err(e) => {
            let result = Err(e);
            let _ = send_ack(stream, &result);
            return result;
        }
    }
    let staging = staging_path(dst);
    let _ = fs::remove_dir_all(&staging);
    fs::create_dir(&staging)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        // A checkpoint image is process memory; keep the staging dir
        // owner-only like the image dir itself.
        let _ = fs::set_permissions(&staging, fs::Permissions::from_mode(0o700));
    }

    let result = receive_inner(stream, &staging).and_then(|names| {
        let mut bytes: u64 = 0;
        for name in &names {
            bytes += fs::metadata(staging.join(name))?.len();
            fs::rename(staging.join(name), dst.join(name))?;
        }
        Ok(TransferReport {
            files: names.len(),
            bytes,
        })
    });
    let _ = fs::remove_dir_all(&staging);

    send_ack(stream, &result)?;
    result
}

fn staging_path(dst: &Path) -> PathBuf {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let name = dst
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| "image".into());
    dst.with_file_name(format!(
        ".{name}.partial-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{TcpListener, TcpStream};

    fn temp_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "fleetr-checkpoint-transfer-{tag}-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("temp dir");
        dir
    }

    /// Run a receiver on a real loopback socket in its own thread and
    /// return its address plus the join handle. This is the CI shape
    /// of the cross-host leg: image bytes cross a socket, the sender
    /// never touches the destination directory.
    fn spawn_receiver(
        dst: PathBuf,
    ) -> (
        std::net::SocketAddr,
        std::thread::JoinHandle<io::Result<TransferReport>>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind receiver");
        let addr = listener.local_addr().expect("receiver addr");
        let handle = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept()?;
            receive_image_dir(&mut stream, &dst)
        });
        (addr, handle)
    }

    fn assert_no_staging_left(root: &Path) {
        for entry in fs::read_dir(root).unwrap() {
            let name = entry.unwrap().file_name().to_string_lossy().into_owned();
            assert!(
                !name.contains(".partial-"),
                "staging dir {name} must not survive the transfer"
            );
        }
    }

    #[test]
    fn image_crosses_a_socket_byte_identical() {
        let root = temp_dir("roundtrip");
        let src = root.join("node-a-image");
        let dst = root.join("node-b-image");
        fs::create_dir_all(&src).unwrap();
        fs::create_dir_all(&dst).unwrap();
        fs::write(src.join("core-1.img"), vec![7u8; 200_000]).unwrap();
        fs::write(src.join("pages-1.img"), b"page data".repeat(1000)).unwrap();
        fs::write(src.join("empty.img"), b"").unwrap();

        let (addr, receiver) = spawn_receiver(dst.clone());
        let mut stream = TcpStream::connect(addr).expect("connect receiver");
        let sent = send_image_dir(&mut stream, &src).expect("send image");
        let received = receiver.join().expect("receiver thread").expect("receive");
        assert_eq!(sent, received);
        assert_eq!(sent.files, 3);
        for name in ["core-1.img", "pages-1.img", "empty.img"] {
            assert_eq!(
                fs::read(src.join(name)).unwrap(),
                fs::read(dst.join(name)).unwrap(),
                "{name} must arrive byte-identical"
            );
        }
        assert_no_staging_left(&root);
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn corrupt_image_is_rejected_and_destination_untouched() {
        let root = temp_dir("corrupt");
        let dst = root.join("node-b-image");
        fs::create_dir_all(&dst).unwrap();

        let (addr, receiver) = spawn_receiver(dst.clone());
        let mut stream = TcpStream::connect(addr).expect("connect receiver");
        // Hand-craft one file whose bytes do not match its digest:
        // a receiver that skipped verification would install it.
        let content = b"tampered memory";
        stream.write_all(MAGIC).unwrap();
        stream.write_all(&1u32.to_be_bytes()).unwrap();
        stream.write_all(&8u16.to_be_bytes()).unwrap();
        stream.write_all(b"core.img").unwrap();
        stream
            .write_all(&(content.len() as u64).to_be_bytes())
            .unwrap();
        stream.write_all(&[0u8; 32]).unwrap();
        stream.write_all(content).unwrap();
        stream.flush().unwrap();

        let err = receiver
            .join()
            .expect("receiver thread")
            .expect_err("corrupt image must be rejected");
        assert!(
            err.to_string().contains("SHA-256"),
            "error must name the verification failure: {err}"
        );
        assert_eq!(fs::read_dir(&dst).unwrap().count(), 0);
        assert!(
            !dst.join("core.img").exists(),
            "no part of a corrupt image may reach the destination"
        );
        assert_no_staging_left(&root);
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn traversal_name_is_rejected() {
        let root = temp_dir("traversal");
        let dst = root.join("node-b-image");
        fs::create_dir_all(&dst).unwrap();

        let (addr, receiver) = spawn_receiver(dst.clone());
        let mut stream = TcpStream::connect(addr).expect("connect receiver");
        stream.write_all(MAGIC).unwrap();
        stream.write_all(&1u32.to_be_bytes()).unwrap();
        stream.write_all(&9u16.to_be_bytes()).unwrap();
        stream.write_all(b"../escape").unwrap();
        stream.flush().unwrap();

        receiver
            .join()
            .expect("receiver thread")
            .expect_err("traversal name must be rejected");
        assert!(!root.join("escape").exists());
        assert_eq!(fs::read_dir(&dst).unwrap().count(), 0);
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn truncated_stream_leaves_destination_empty() {
        let root = temp_dir("truncated");
        let src = root.join("node-a-image");
        let dst = root.join("node-b-image");
        fs::create_dir_all(&src).unwrap();
        fs::create_dir_all(&dst).unwrap();
        fs::write(src.join("core.img"), vec![1u8; 100_000]).unwrap();

        // Sender that dies mid-file: the receiver must not install a
        // partial image (rollback on the source depends on the target
        // never holding a half image it might restore).
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let dst2 = dst.clone();
        let receiver = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept()?;
            receive_image_dir(&mut stream, &dst2)
        });
        {
            let mut stream = TcpStream::connect(addr).unwrap();
            stream.write_all(MAGIC).unwrap();
            stream.write_all(&1u32.to_be_bytes()).unwrap();
            stream.write_all(&8u16.to_be_bytes()).unwrap();
            stream.write_all(b"core.img").unwrap();
            stream.write_all(&100_000u64.to_be_bytes()).unwrap();
            stream.write_all(&[0u8; 32]).unwrap();
            stream.write_all(&[1u8; 10]).unwrap();
            stream.flush().unwrap();
        } // socket closes mid-file
        receiver
            .join()
            .expect("receiver thread")
            .expect_err("truncated image must be rejected");
        assert_eq!(fs::read_dir(&dst).unwrap().count(), 0);
        assert_no_staging_left(&root);
        let _ = fs::remove_dir_all(&root);
    }
    #[test]
    fn sender_rejects_non_regular_entries_and_empty_image() {
        // Review probe (fleetr#286): a subdirectory and a symlink were
        // silently skipped and the incomplete image acked as verified.
        let root = temp_dir("sender-rejects");
        let mut sink = io::Cursor::new(Vec::new());

        let empty = root.join("empty");
        fs::create_dir_all(&empty).unwrap();
        let err = send_image_dir(&mut sink, &empty).expect_err("empty image must be refused");
        assert!(err.to_string().contains("empty"), "{err}");

        let with_subdir = root.join("with-subdir");
        fs::create_dir_all(with_subdir.join("nested")).unwrap();
        fs::write(with_subdir.join("core.img"), b"core").unwrap();
        fs::write(with_subdir.join("nested").join("pages.img"), b"pages").unwrap();
        let err = send_image_dir(&mut sink, &with_subdir)
            .expect_err("subdirectory must not be silently skipped");
        assert!(err.to_string().contains("nested"), "{err}");
        assert!(err.to_string().contains("not a regular file"), "{err}");

        #[cfg(unix)]
        {
            let with_link = root.join("with-link");
            fs::create_dir_all(&with_link).unwrap();
            fs::write(with_link.join("core.img"), b"core").unwrap();
            std::os::unix::fs::symlink("core.img", with_link.join("link.img")).unwrap();
            let err = send_image_dir(&mut sink, &with_link)
                .expect_err("symlink must not be silently skipped");
            assert!(err.to_string().contains("link.img"), "{err}");
        }
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn receiver_rejects_zero_file_count() {
        let root = temp_dir("zero-count");
        let dst = root.join("node-b-image");
        fs::create_dir_all(&dst).unwrap();
        let (addr, receiver) = spawn_receiver(dst.clone());
        let mut stream = TcpStream::connect(addr).expect("connect receiver");
        stream.write_all(MAGIC).unwrap();
        stream.write_all(&0u32.to_be_bytes()).unwrap();
        stream.flush().unwrap();
        let err = receiver
            .join()
            .expect("receiver thread")
            .expect_err("zero-file image must be rejected, not acked");
        assert!(err.to_string().contains("empty"), "{err}");
        assert_eq!(fs::read_dir(&dst).unwrap().count(), 0);
        let _ = fs::remove_dir_all(&root);
    }

    #[cfg(unix)]
    #[test]
    fn received_files_are_owner_only() {
        use std::os::unix::fs::PermissionsExt;
        let root = temp_dir("owner-only");
        let src = root.join("node-a-image");
        let dst = root.join("node-b-image");
        fs::create_dir_all(&src).unwrap();
        fs::create_dir_all(&dst).unwrap();
        fs::write(src.join("core.img"), b"process memory").unwrap();
        let (addr, receiver) = spawn_receiver(dst.clone());
        let mut stream = TcpStream::connect(addr).expect("connect receiver");
        send_image_dir(&mut stream, &src).expect("send image");
        receiver.join().expect("receiver thread").expect("receive");
        let mode = fs::metadata(dst.join("core.img"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(
            mode, 0o600,
            "checkpoint file must not be group/world-readable"
        );
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn non_empty_destination_is_refused_and_left_untouched() {
        // Review probe (fleetr#286): a stale file in the destination
        // survived a successful receive and would mix into restore.
        let root = temp_dir("non-empty-dst");
        let src = root.join("node-a-image");
        let dst = root.join("node-b-image");
        fs::create_dir_all(&src).unwrap();
        fs::create_dir_all(&dst).unwrap();
        fs::write(src.join("core.img"), b"new image").unwrap();
        fs::write(dst.join("stale-old.img"), b"old image").unwrap();
        let (addr, receiver) = spawn_receiver(dst.clone());
        let mut stream = TcpStream::connect(addr).expect("connect receiver");
        let send_err = send_image_dir(&mut stream, &src)
            .expect_err("sender must learn the destination was refused");
        // The refusal ack is best-effort: the receiver closes without
        // draining image bytes the sender already wrote, so the
        // sender may see a reset instead of the reason. Either way it
        // must not report success.
        assert!(
            send_err.to_string().contains("not empty")
                || send_err.kind() == io::ErrorKind::ConnectionReset
                || send_err.kind() == io::ErrorKind::BrokenPipe,
            "{send_err}"
        );
        let err = receiver
            .join()
            .expect("receiver thread")
            .expect_err("non-empty destination must be refused");
        assert!(err.to_string().contains("not empty"), "{err}");
        assert_eq!(fs::read(dst.join("stale-old.img")).unwrap(), b"old image");
        assert!(
            !dst.join("core.img").exists(),
            "no new file may be installed"
        );
        assert_no_staging_left(&root);
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn image_dir_marker_on_both_sides_transfers() {
        // Regression (fleetr#286 review): `ImageDir::create` writes
        // the ownership marker into both the source image and the
        // fresh destination, so the non-empty refusal fired on the
        // normal path and the gated E2E sender saw ConnectionReset.
        let root = temp_dir("marker-both-sides");
        let src = root.join("node-a-image");
        let dst = root.join("node-b-image");
        fs::create_dir_all(&src).unwrap();
        fs::create_dir_all(&dst).unwrap();
        fs::write(src.join(IMAGE_MARKER), b"source marker").unwrap();
        fs::write(src.join("core.img"), b"process memory").unwrap();
        fs::write(dst.join(IMAGE_MARKER), b"target marker").unwrap();

        let (addr, receiver) = spawn_receiver(dst.clone());
        let mut stream = TcpStream::connect(addr).expect("connect receiver");
        let sent = send_image_dir(&mut stream, &src).expect("send image");
        let received = receiver.join().expect("receiver thread").expect("receive");
        assert_eq!(sent, received);
        assert_eq!(sent.files, 1, "the marker is not transferred");
        assert_eq!(fs::read(dst.join("core.img")).unwrap(), b"process memory");
        assert_eq!(
            fs::read(dst.join(IMAGE_MARKER)).unwrap(),
            b"target marker",
            "the target keeps its own ownership marker"
        );
        assert_no_staging_left(&root);
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn marker_only_source_is_empty_and_stale_beside_marker_is_refused() {
        let root = temp_dir("marker-only");
        let src = root.join("node-a-image");
        fs::create_dir_all(&src).unwrap();
        fs::write(src.join(IMAGE_MARKER), b"source marker").unwrap();
        let mut sink = io::Cursor::new(Vec::new());
        let err = send_image_dir(&mut sink, &src).expect_err("a marker alone is not an image");
        assert!(err.to_string().contains("empty"), "{err}");

        // A stale file next to the destination marker is still a
        // stale image, not a fresh ImageDir.
        fs::write(src.join("core.img"), b"new image").unwrap();
        let dst = root.join("node-b-image");
        fs::create_dir_all(&dst).unwrap();
        fs::write(dst.join(IMAGE_MARKER), b"target marker").unwrap();
        fs::write(dst.join("stale-old.img"), b"old image").unwrap();
        let (addr, receiver) = spawn_receiver(dst.clone());
        let mut stream = TcpStream::connect(addr).expect("connect receiver");
        send_image_dir(&mut stream, &src)
            .expect_err("sender must learn the destination was refused");
        let err = receiver
            .join()
            .expect("receiver thread")
            .expect_err("stale file beside the marker must be refused");
        assert!(err.to_string().contains("stale-old.img"), "{err}");
        assert!(!dst.join("core.img").exists());
        assert_eq!(fs::read(dst.join(IMAGE_MARKER)).unwrap(), b"target marker");
        let _ = fs::remove_dir_all(&root);
    }
}
