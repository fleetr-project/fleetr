//! Workload for the multi-Node networking E2E (fleetr#134): a tiny HTTP
//! server whose responses name the serving copy and the peer address it
//! observed, plus two client verbs the E2E drives through it so every
//! leg originates inside a real Pod network namespace:
//!
//!   GET /                       -> "<name> peer=<ip>:<port>"
//!   GET /fetch/<host>:<port>/.. -> fetch that URL, relay status + body
//!   GET /resolve/<name>         -> "<name> -> <ip>, ..." via DNS
//!
//! Name resolution is a hand-rolled UDP A query against the nameserver
//! and search domains in /etc/resolv.conf (what the runtime injects
//! into the Pod), not getaddrinfo: this binary is statically linked
//! into a bare rootfs with no NSS modules, where glibc's resolver
//! cannot be relied on, and an explicit query proves the cluster DNS
//! server answered rather than some local cache.
//!
//! Built by scripts/multi-node-networking-e2e.sh with plain `rustc`,
//! std only, statically linked so it runs in a bare rootfs.

use std::io::{Read, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::time::Duration;

const TIMEOUT: Duration = Duration::from_secs(5);

fn main() {
    let mut args = std::env::args().skip(1);
    let name = args.next().expect("usage: netprobe <name> <port>");
    let port: u16 = args
        .next()
        .expect("usage: netprobe <name> <port>")
        .parse()
        .expect("port must be a number");
    let listener = TcpListener::bind(("0.0.0.0", port)).expect("bind");
    println!("netprobe {name} listening on {port}");
    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                let name = name.clone();
                std::thread::spawn(move || handle(stream, &name));
            }
            Err(e) => eprintln!("accept: {e}"),
        }
    }
}

fn handle(mut stream: TcpStream, name: &str) {
    let peer = stream
        .peer_addr()
        .map(|a| a.to_string())
        .unwrap_or_else(|_| "unknown".into());
    let _ = stream.set_read_timeout(Some(TIMEOUT));
    let mut buf = [0u8; 4096];
    let n = match stream.read(&mut buf) {
        Ok(n) => n,
        Err(_) => return,
    };
    let request = String::from_utf8_lossy(&buf[..n]);
    let path = request
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .unwrap_or("/")
        .to_string();
    let (status, body) = route(name, &peer, &path);
    let response = format!(
        "HTTP/1.1 {status}\r\ncontent-type: text/plain\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(response.as_bytes());
}

fn route(name: &str, peer: &str, path: &str) -> (&'static str, String) {
    if path == "/" {
        return ("200 OK", format!("{name} peer={peer}\n"));
    }
    if let Some(rest) = path.strip_prefix("/fetch/") {
        // rest is <host>:<port>[/<path>]; the host may be a DNS name, a
        // Pod IP, a cluster IP, or an external address -- the E2E picks
        // which leg it is proving by what it puts here.
        let (authority, target_path) = match rest.split_once('/') {
            Some((authority, tail)) => (authority, format!("/{tail}")),
            None => (rest, "/".to_string()),
        };
        return match fetch(authority, &target_path) {
            Ok((status, body)) => (
                "200 OK",
                format!("fetch {authority}{target_path} -> {status}\n{body}"),
            ),
            Err(e) => (
                "502 Bad Gateway",
                format!("fetch {authority}{target_path} failed: {e}\n"),
            ),
        };
    }
    if let Some(host) = path.strip_prefix("/resolve/") {
        return match resolve(host) {
            Ok(ips) if !ips.is_empty() => {
                let ips: Vec<String> = ips.iter().map(|ip| ip.to_string()).collect();
                ("200 OK", format!("resolve {host} -> {}\n", ips.join(",")))
            }
            Ok(_) => ("502 Bad Gateway", format!("resolve {host} -> no addresses\n")),
            Err(e) => ("502 Bad Gateway", format!("resolve {host} failed: {e}\n")),
        };
    }
    ("404 Not Found", format!("{name}: no such path {path}\n"))
}

fn fetch(authority: &str, path: &str) -> std::io::Result<(String, String)> {
    let (host, port) = authority
        .rsplit_once(':')
        .ok_or_else(|| invalid("authority must be host:port"))?;
    let port: u16 = port.parse().map_err(|_| invalid("bad port"))?;
    let ip = match host.parse::<Ipv4Addr>() {
        Ok(ip) => ip,
        Err(_) => resolve(host)?
            .into_iter()
            .next()
            .ok_or_else(|| invalid("name resolved to no addresses"))?,
    };
    let mut stream = TcpStream::connect_timeout(&SocketAddr::from((ip, port)), TIMEOUT)?;
    stream.set_read_timeout(Some(TIMEOUT))?;
    // Host carries the authority as given, so a DNS-name fetch also
    // proves the name survived to the wire, not just the resolver.
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nhost: {authority}\r\nconnection: close\r\n\r\n"
    )?;
    let mut raw = String::new();
    stream.read_to_string(&mut raw)?;
    let (head, body) = raw.split_once("\r\n\r\n").unwrap_or((&raw, ""));
    let status = head.lines().next().unwrap_or("").to_string();
    Ok((status, body.to_string()))
}

fn invalid(message: &str) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidInput, message)
}

/// Nameserver and search domains from /etc/resolv.conf.
fn resolv_conf() -> (Option<Ipv4Addr>, Vec<String>) {
    let mut nameserver = None;
    let mut search = Vec::new();
    if let Ok(text) = std::fs::read_to_string("/etc/resolv.conf") {
        for line in text.lines() {
            let mut fields = line.split_whitespace();
            match fields.next() {
                Some("nameserver") => {
                    if nameserver.is_none() {
                        nameserver = fields.next().and_then(|s| s.parse().ok());
                    }
                }
                Some("search") => search = fields.map(str::to_string).collect(),
                _ => {}
            }
        }
    }
    (nameserver, search)
}

/// Resolve `host` to IPv4 addresses through the resolv.conf
/// nameserver, applying search domains the way the injected
/// `options ndots:1` does: a name with a dot is tried as-is first, a
/// bare name goes through the search domains first.
fn resolve(host: &str) -> std::io::Result<Vec<Ipv4Addr>> {
    if let Ok(ip) = host.parse::<Ipv4Addr>() {
        return Ok(vec![ip]);
    }
    let (nameserver, search) = resolv_conf();
    let nameserver = nameserver.ok_or_else(|| invalid("no nameserver in /etc/resolv.conf"))?;
    let mut candidates: Vec<String> = search.iter().map(|d| format!("{host}.{d}")).collect();
    if host.contains('.') {
        candidates.insert(0, host.to_string());
    } else {
        candidates.push(host.to_string());
    }
    let mut last_err = invalid("no candidate names");
    for candidate in candidates {
        match query_a(nameserver, &candidate) {
            Ok(ips) if !ips.is_empty() => return Ok(ips),
            Ok(_) => last_err = invalid("NXDOMAIN or no A record"),
            Err(e) => last_err = e,
        }
    }
    Err(last_err)
}

/// One UDP A query; returns the answer addresses (empty on NXDOMAIN /
/// NODATA). Compression pointers in answer names are skipped, not
/// followed: only the fixed fields after the name are read.
fn query_a(nameserver: Ipv4Addr, name: &str) -> std::io::Result<Vec<Ipv4Addr>> {
    let id = (std::process::id() as u16) ^ 0x134;
    let mut query = Vec::new();
    query.extend_from_slice(&id.to_be_bytes());
    query.extend_from_slice(&0x0100u16.to_be_bytes()); // RD
    query.extend_from_slice(&1u16.to_be_bytes()); // QDCOUNT
    query.extend_from_slice(&[0; 6]); // AN/NS/AR counts
    for label in name.trim_end_matches('.').split('.') {
        query.push(label.len() as u8);
        query.extend_from_slice(label.as_bytes());
    }
    query.push(0);
    query.extend_from_slice(&1u16.to_be_bytes()); // QTYPE A
    query.extend_from_slice(&1u16.to_be_bytes()); // QCLASS IN

    let socket = UdpSocket::bind(("0.0.0.0", 0))?;
    socket.set_read_timeout(Some(TIMEOUT))?;
    socket.connect(SocketAddr::from((nameserver, 53)))?;
    socket.send(&query)?;
    let mut buf = [0u8; 2048];
    let n = socket.recv(&mut buf)?;
    let msg = &buf[..n];
    if msg.len() < 12 || u16::from_be_bytes([msg[0], msg[1]]) != id {
        return Err(invalid("malformed DNS response"));
    }
    let rcode = msg[3] & 0x0f;
    if rcode == 3 {
        return Ok(Vec::new()); // NXDOMAIN: try the next candidate.
    }
    if rcode != 0 {
        return Err(invalid("DNS error response"));
    }
    let questions = u16::from_be_bytes([msg[4], msg[5]]) as usize;
    let answers = u16::from_be_bytes([msg[6], msg[7]]) as usize;
    let mut pos = 12;
    for _ in 0..questions {
        pos = skip_name(msg, pos)? + 4; // QTYPE + QCLASS
    }
    let mut ips = Vec::new();
    for _ in 0..answers {
        pos = skip_name(msg, pos)?;
        if pos + 10 > msg.len() {
            return Err(invalid("truncated DNS answer"));
        }
        let rtype = u16::from_be_bytes([msg[pos], msg[pos + 1]]);
        let rdlen = u16::from_be_bytes([msg[pos + 8], msg[pos + 9]]) as usize;
        let rdata = pos + 10;
        if rdata + rdlen > msg.len() {
            return Err(invalid("truncated DNS rdata"));
        }
        if rtype == 1 && rdlen == 4 {
            ips.push(Ipv4Addr::new(
                msg[rdata],
                msg[rdata + 1],
                msg[rdata + 2],
                msg[rdata + 3],
            ));
        }
        pos = rdata + rdlen;
    }
    Ok(ips)
}

/// Offset just past the (possibly compressed) name at `pos`.
fn skip_name(msg: &[u8], mut pos: usize) -> std::io::Result<usize> {
    loop {
        let len = *msg.get(pos).ok_or_else(|| invalid("truncated DNS name"))?;
        if len == 0 {
            return Ok(pos + 1);
        }
        if len & 0xc0 == 0xc0 {
            return Ok(pos + 2); // compression pointer ends the name
        }
        pos += 1 + len as usize;
    }
}
