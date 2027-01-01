//! Two-host checkpoint-image transfer harness (fleetr#286).
//!
//! Run the receiver on host B, then the sender on host A:
//!
//! ```text
//! # host B
//! cargo run --example checkpoint-transfer -- recv 0.0.0.0:9711 /var/lib/fleetr/image-b
//! # host A
//! cargo run --example checkpoint-transfer -- send <host-b>:9711 /var/lib/fleetr/image-a
//! ```
//!
//! Both sides print files, bytes, and elapsed time; the receiver
//! verifies every file's SHA-256 before acknowledging, so a sender
//! exit code of 0 means host B holds a byte-identical image.
//!
//! WARNING: this harness speaks plaintext TCP. A checkpoint image is
//! process memory (secrets included), so run it only on a trusted
//! network or inside an encrypted tunnel. Production agent wiring
//! must carry the same protocol over the agents' mTLS channel
//! (docs/live-migration.md "Security"); this example exists to prove
//! the cross-host leg by hand until that wiring lands.

use fleetr::checkpoint_transfer::{receive_image_dir, send_image_dir, IMAGE_MARKER};
use std::io;
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::time::Instant;

fn main() -> io::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    match args.get(1).map(String::as_str) {
        Some("recv") => {
            let (addr, dir) = (arg(&args, 2, "listen address"), arg(&args, 3, "image dir"));
            std::fs::create_dir_all(dir)?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                // A checkpoint image is process memory; the destination
                // directory is owner-only, like the received files.
                std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))?;
            }
            // Refuse a non-empty destination before listening, so the
            // operator hears about stale files immediately instead of
            // after the sender has streamed an image at a closed
            // socket. `receive_image_dir` enforces the same rule.
            // A destination holding only the `ImageDir` ownership
            // marker is fresh, not stale (see `receive_image_dir`).
            let stale = std::fs::read_dir(dir)?
                .any(|entry| entry.map(|e| e.file_name() != IMAGE_MARKER).unwrap_or(true));
            if stale {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "checkpoint destination {dir} is not empty; refusing to mix \
                         a received image with existing files"
                    ),
                ));
            }
            let listener = TcpListener::bind(addr)?;
            eprintln!(
                "checkpoint-transfer: listening on {addr} for one image into {dir} \
                 (plaintext, trusted network only)"
            );
            let (mut stream, peer) = listener.accept()?;
            let started = Instant::now();
            let report = receive_image_dir(&mut stream, Path::new(dir))?;
            println!(
                "received {} files, {} bytes from {peer} in {} ms; SHA-256 verified",
                report.files,
                report.bytes,
                started.elapsed().as_millis()
            );
            Ok(())
        }
        Some("send") => {
            let (addr, dir) = (
                arg(&args, 2, "receiver address"),
                arg(&args, 3, "image dir"),
            );
            let mut stream = TcpStream::connect(addr)?;
            let started = Instant::now();
            let report = send_image_dir(&mut stream, Path::new(dir))?;
            println!(
                "sent {} files, {} bytes to {addr} in {} ms; receiver acknowledged \
                 a verified image",
                report.files,
                report.bytes,
                started.elapsed().as_millis()
            );
            Ok(())
        }
        _ => {
            eprintln!(
                "usage:\n  checkpoint-transfer recv <listen-addr> <image-dir>\n  \
                 checkpoint-transfer send <receiver-addr> <image-dir>"
            );
            std::process::exit(2);
        }
    }
}

fn arg<'a>(args: &'a [String], index: usize, what: &str) -> &'a str {
    args.get(index).map(String::as_str).unwrap_or_else(|| {
        eprintln!("missing {what}");
        std::process::exit(2);
    })
}
