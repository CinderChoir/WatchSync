//! Egress guard: the only way ffmpeg reaches the network.
//!
//! Checking the pasted URL is not enough. A playlist names further addresses,
//! servers redirect, and a hostname can resolve differently a second later;
//! ffmpeg follows all of it by itself. So ffmpeg is pointed at this small HTTP
//! proxy (`http_proxy`, see `stream.rs`), which resolves every host it asks
//! for, refuses private and internal addresses, and connects to exactly the
//! addresses it checked.
//!
//! It listens on loopback only. HTTPS is tunnelled (`CONNECT`), so streams stay
//! encrypted end to end and this never sees their content.

use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

use tokio::io::{copy_bidirectional, AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;
use url::Url;

/// Upper bound on a request head. Media URLs go up to 8 KB, cookies come on top.
const MAX_HEAD: usize = 32 * 1024;
const HEAD_TIMEOUT: Duration = Duration::from_secs(10);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Decides whether an address may be contacted.
type AddressRule = fn(IpAddr) -> bool;

/// Start the guard on a free loopback port and return its address.
pub async fn start() -> std::io::Result<SocketAddr> {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
    let addr = listener.local_addr()?;
    tokio::spawn(serve(listener, crate::media::ip_is_public));
    tracing::info!("ffmpeg egress guard on {addr}");
    Ok(addr)
}

async fn serve(listener: TcpListener, allowed: AddressRule) {
    loop {
        match listener.accept().await {
            Ok((client, _)) => {
                tokio::spawn(relay(client, allowed));
            }
            Err(e) => {
                // Out of file descriptors, most likely; do not spin on it.
                tracing::warn!("egress guard: accept failed: {e}");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
}

/// Serve one connection: check where it wants to go, then pass bytes through.
async fn relay(mut client: TcpStream, allowed: AddressRule) {
    let Ok(Some((head, rest))) = timeout(HEAD_TIMEOUT, read_head(&mut client)).await else {
        return;
    };
    let Some(request) = Request::parse(&head) else {
        return refuse(&mut client, "400 Bad Request").await;
    };
    let Some(addrs) = crate::media::resolve_checked(&request.host, request.port, allowed).await else {
        tracing::warn!("egress guard: refused {} (private or unresolvable address)", request.host);
        return refuse(&mut client, "403 Forbidden").await;
    };
    // To the addresses just checked, not to the name: resolving it again could
    // give a different answer.
    let Ok(Ok(mut origin)) = timeout(CONNECT_TIMEOUT, TcpStream::connect(&addrs[..])).await else {
        return refuse(&mut client, "502 Bad Gateway").await;
    };
    let opened = match &request.forward {
        None => client.write_all(b"HTTP/1.1 200 Connection established\r\n\r\n").await,
        Some(head) => origin.write_all(head.as_bytes()).await,
    };
    if opened.is_ok() && origin.write_all(&rest).await.is_ok() {
        let _ = copy_bidirectional(&mut client, &mut origin).await;
    }
}

async fn refuse(client: &mut TcpStream, status: &str) {
    let reply = format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
    let _ = client.write_all(reply.as_bytes()).await;
}

/// Read up to the blank line ending the request head. Returns the head and
/// whatever arrived after it.
async fn read_head(client: &mut TcpStream) -> Option<(String, Vec<u8>)> {
    let mut buf = Vec::with_capacity(2048);
    let mut chunk = [0u8; 2048];
    loop {
        let n = client.read(&mut chunk).await.ok()?;
        if n == 0 {
            return None;
        }
        // The blank line may straddle two reads.
        let from = buf.len().saturating_sub(3);
        buf.extend_from_slice(&chunk[..n]);
        if let Some(at) = buf[from..].windows(4).position(|w| w == b"\r\n\r\n") {
            let rest = buf.split_off(from + at + 4);
            return Some((String::from_utf8(buf).ok()?, rest));
        }
        if buf.len() > MAX_HEAD {
            return None;
        }
    }
}

struct Request {
    host: String,
    port: u16,
    /// The head to send to the origin; `None` for a `CONNECT` tunnel.
    forward: Option<String>,
}

impl Request {
    fn parse(head: &str) -> Option<Request> {
        let mut lines = head.split("\r\n");
        let mut start = lines.next()?.split(' ');
        let (method, target, version) = (start.next()?, start.next()?, start.next()?);
        if start.next().is_some() || !version.starts_with("HTTP/1.") {
            return None;
        }
        if method == "CONNECT" {
            let url = Url::parse(&format!("http://{target}/")).ok()?;
            return Some(Request {
                host: url.host_str()?.to_string(),
                port: url.port_or_known_default()?,
                forward: None,
            });
        }
        let url = Url::parse(target).ok()?;
        if url.scheme() != "http" {
            return None;
        }
        // Path and query exactly as sent: `Url` normalizes, and a signed CDN
        // link would no longer match its signature.
        let after_scheme = target.split_once("://")?.1;
        let path = after_scheme.find(['/', '?']).map_or("/", |at| &after_scheme[at..]);
        let slash = if path.starts_with('/') { "" } else { "/" };
        let mut forward = format!("{method} {slash}{path} {version}\r\n");
        for line in lines.take_while(|l| !l.is_empty()) {
            let name = line.split(':').next().unwrap_or("").trim().to_ascii_lowercase();
            if name == "connection" || name == "keep-alive" || name.starts_with("proxy-") {
                continue;
            }
            forward.push_str(line);
            forward.push_str("\r\n");
        }
        // One request per connection: a reused one could name another host,
        // which would then not have been checked.
        forward.push_str("Connection: close\r\n\r\n");
        Some(Request {
            host: url.host_str()?.to_string(),
            port: url.port_or_known_default()?,
            forward: Some(forward),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn guard(allowed: AddressRule) -> SocketAddr {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(serve(listener, allowed));
        addr
    }

    /// An origin answering one request with "hello"; yields the head it got.
    async fn origin() -> (SocketAddr, tokio::task::JoinHandle<String>) {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let (head, _) = read_head(&mut socket).await.unwrap();
            socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello").await.unwrap();
            head
        });
        (addr, task)
    }

    async fn ask(guard: SocketAddr, request: String) -> String {
        let mut socket = TcpStream::connect(guard).await.unwrap();
        socket.write_all(request.as_bytes()).await.unwrap();
        let mut reply = String::new();
        let mut buf = [0u8; 1024];
        while !reply.ends_with("hello") && !reply.ends_with("\r\n\r\n") {
            let n = socket.read(&mut buf).await.unwrap();
            if n == 0 {
                break;
            }
            reply.push_str(std::str::from_utf8(&buf[..n]).unwrap());
        }
        reply
    }

    #[tokio::test]
    async fn private_addresses_are_refused_however_they_are_asked_for() {
        let guard = guard(crate::media::ip_is_public).await;
        let (addr, untouched) = origin().await;
        for request in [
            format!("GET http://{addr}/x.ts HTTP/1.1\r\nHost: {addr}\r\n\r\n"),
            format!("GET http://localhost:{}/x.ts HTTP/1.1\r\nHost: localhost\r\n\r\n", addr.port()),
            format!("CONNECT {addr} HTTP/1.1\r\nHost: {addr}\r\n\r\n"),
            // 127.0.0.1 spelled as one number.
            format!("CONNECT 2130706433:{} HTTP/1.1\r\n\r\n", addr.port()),
            "CONNECT 169.254.169.254:80 HTTP/1.1\r\n\r\n".to_string(),
        ] {
            let reply = ask(guard, request.clone()).await;
            assert!(reply.starts_with("HTTP/1.1 403"), "{request:?} -> {reply:?}");
        }
        assert!(!untouched.is_finished(), "the origin was never contacted");
    }

    #[tokio::test]
    async fn plain_requests_are_forwarded_one_per_connection() {
        let guard = guard(|_| true).await;
        let (addr, seen) = origin().await;
        let reply = ask(
            guard,
            format!(
                "GET http://{addr}/a%7Cb/../x.ts?sig=A%2FB HTTP/1.1\r\nHost: {addr}\r\nCookie: a=1\r\n\
                 Connection: keep-alive\r\nProxy-Connection: keep-alive\r\n\r\n"
            ),
        )
        .await;
        assert!(reply.ends_with("hello"), "{reply:?}");
        let head = seen.await.unwrap();
        assert!(head.starts_with("GET /a%7Cb/../x.ts?sig=A%2FB HTTP/1.1\r\n"), "{head}");
        assert!(head.contains("Cookie: a=1\r\n") && head.ends_with("Connection: close\r\n\r\n"));
        assert!(!head.to_lowercase().contains("keep-alive"), "{head}");
    }

    #[tokio::test]
    async fn https_is_tunnelled_untouched() {
        let guard = guard(|_| true).await;
        let (addr, seen) = origin().await;
        let mut socket = TcpStream::connect(guard).await.unwrap();
        socket.write_all(format!("CONNECT {addr} HTTP/1.1\r\n\r\n").as_bytes()).await.unwrap();
        let (opened, _) = read_head(&mut socket).await.unwrap();
        assert!(opened.starts_with("HTTP/1.1 200"), "{opened}");
        socket.write_all(b"raw bytes\r\n\r\n").await.unwrap();
        assert_eq!(seen.await.unwrap(), "raw bytes\r\n\r\n");
    }

    #[test]
    fn only_http_requests_are_understood() {
        for head in ["", "GET", "GET /x HTTP/1.1\r\n\r\n", "GET ftp://a.example/x HTTP/1.1\r\n\r\n",
                     "GET file:///etc/passwd HTTP/1.1\r\n\r\n", "GET http://a.example/ SPDY/3\r\n\r\n"] {
            assert!(Request::parse(head).is_none(), "{head:?}");
        }
        let bare = Request::parse("GET http://a.example?x=1 HTTP/1.0\r\n\r\n").unwrap();
        assert!(bare.forward.unwrap().starts_with("GET /?x=1 HTTP/1.0\r\n"));
        assert_eq!((bare.host.as_str(), bare.port), ("a.example", 80));
    }
}
