//! How peer connections are made: directly, through a SOCKS5 or HTTP CONNECT
//! proxy (sbr's `mixed` inbound speaks both), or over a command's stdin and
//! stdout (`ssh -W host:port`), optionally wrapped in pinned TLS.

use std::fmt;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::process::Stdio;
use std::str::FromStr;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use base64::Engine as _;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader, ReadBuf};
use tokio::net::TcpStream;
use tokio::process::{Child, ChildStdin, ChildStdout, Command};

use crate::tls::Pinned;

pub trait Stream: AsyncRead + AsyncWrite + Unpin + Send + 'static {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send + 'static> Stream for T {}

pub type PeerStream = Box<dyn Stream>;

/// Where a peer can be reached. Host names are kept as names so a proxy can
/// resolve them, which lets sbr route by domain.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum PeerAddr {
    Ip(SocketAddr),
    Host(String, u16),
}

impl PeerAddr {
    pub fn port(&self) -> u16 {
        match self {
            PeerAddr::Ip(a) => a.port(),
            PeerAddr::Host(_, p) => *p,
        }
    }

    pub fn host(&self) -> String {
        match self {
            PeerAddr::Ip(a) => a.ip().to_string(),
            PeerAddr::Host(h, _) => h.clone(),
        }
    }
}

impl fmt::Display for PeerAddr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PeerAddr::Ip(a) => write!(f, "{a}"),
            PeerAddr::Host(h, p) if h.contains(':') => write!(f, "[{h}]:{p}"),
            PeerAddr::Host(h, p) => write!(f, "{h}:{p}"),
        }
    }
}

impl FromStr for PeerAddr {
    type Err = io::Error;

    fn from_str(s: &str) -> io::Result<PeerAddr> {
        if let Ok(a) = s.parse::<SocketAddr>() {
            return Ok(PeerAddr::Ip(a));
        }
        let bad = || io::Error::new(io::ErrorKind::InvalidInput, format!("not a host:port address: {s}"));
        let (host, port) = s.rsplit_once(':').ok_or_else(bad)?;
        let port: u16 = port.parse().map_err(|_| bad())?;
        let host = host.trim_start_matches('[').trim_end_matches(']');
        if host.is_empty() {
            return Err(bad());
        }
        Ok(match host.parse::<IpAddr>() {
            Ok(ip) => PeerAddr::Ip(SocketAddr::new(ip, port)),
            Err(_) => PeerAddr::Host(host.to_string(), port),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Proxy {
    Socks5 {
        addr: String,
        auth: Option<(String, String)>,
    },
    Http {
        addr: String,
        auth: Option<(String, String)>,
    },
}

impl Proxy {
    /// Parses `socks5://[user:pass@]host:port`, `socks5h://…` or
    /// `http://[user:pass@]host:port`. Both SOCKS forms send host names to
    /// the proxy to resolve.
    pub fn parse(url: &str) -> io::Result<Proxy> {
        let bad = |m: &str| io::Error::new(io::ErrorKind::InvalidInput, format!("proxy {url:?}: {m}"));
        let (scheme, rest) = url
            .split_once("://")
            .ok_or_else(|| bad("expected scheme://host:port"))?;
        let rest = rest.trim_end_matches('/');
        let (auth, addr) = match rest.rsplit_once('@') {
            Some((a, h)) => {
                let (u, p) = a.split_once(':').unwrap_or((a, ""));
                (Some((percent_decode(u), percent_decode(p))), h)
            }
            None => (None, rest),
        };
        if !addr.contains(':') {
            return Err(bad("missing port"));
        }
        let addr = addr.to_string();
        match scheme.to_ascii_lowercase().as_str() {
            "socks5" | "socks5h" | "socks" => Ok(Proxy::Socks5 { addr, auth }),
            "http" => Ok(Proxy::Http { addr, auth }),
            other => Err(bad(&format!("unsupported scheme {other}"))),
        }
    }
}

fn percent_decode(s: &str) -> String {
    let mut out = Vec::new();
    let b = s.as_bytes();
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%'
            && i + 2 < b.len()
            && let Ok(v) = u8::from_str_radix(&s[i + 1..i + 3], 16)
        {
            out.push(v);
            i += 3;
            continue;
        }
        out.push(b[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[derive(Debug, Clone, Default)]
pub enum Route {
    #[default]
    Direct,
    Proxy(Proxy),
    /// A command whose stdin and stdout carry the connection. `{host}` and
    /// `{port}` in its arguments are replaced with the peer's.
    Command(Vec<String>),
    /// `first`, given `patience` to connect, and `then` when it cannot: each
    /// connection tries afresh, so a peer that moves behind a NAT, or out
    /// from behind one, is still reached.
    Fallback {
        first: Box<Route>,
        patience: Duration,
        then: Box<Route>,
    },
}

/// How a connection reached its peer, for showing to people.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Via {
    #[default]
    Direct,
    Socks5,
    Http,
    /// A command's stdio, such as `ssh -W`.
    Command,
    /// The peer connected to us.
    Incoming,
}

impl Via {
    pub fn as_str(self) -> &'static str {
        match self {
            Via::Direct => "direct",
            Via::Socks5 => "socks5",
            Via::Http => "http",
            Via::Command => "command",
            Via::Incoming => "incoming",
        }
    }
}

impl fmt::Display for Via {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// What a connection went through: its route and whether it is TLS.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Link {
    pub via: Via,
    pub tls: bool,
}

#[derive(Clone)]
pub struct Connector {
    pub route: Route,
    pub tls: Option<Arc<rustls::ClientConfig>>,
    pub timeout: Duration,
}

impl Default for Connector {
    fn default() -> Self {
        Connector {
            route: Route::Direct,
            tls: None,
            timeout: Duration::from_secs(20),
        }
    }
}

impl Connector {
    pub async fn connect(&self, addr: &PeerAddr) -> io::Result<PeerStream> {
        Ok(self.connect_link(addr).await?.0)
    }

    /// Connects as [`Connector::connect`] does, also saying which route was
    /// taken: with a fallback, the one that worked.
    pub async fn connect_link(&self, addr: &PeerAddr) -> io::Result<(PeerStream, Link)> {
        tokio::time::timeout(self.timeout, self.via(&self.route, addr))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, format!("connecting to {addr} timed out")))?
    }

    /// Connects over `route`, TLS included, so a fallback also covers a path
    /// that lets TCP through but nothing after it.
    fn via<'a>(
        &'a self,
        route: &'a Route,
        addr: &'a PeerAddr,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = io::Result<(PeerStream, Link)>> + Send + 'a>> {
        Box::pin(async move {
            if let Route::Fallback { first, patience, then } = route {
                return match tokio::time::timeout(*patience, self.via(first, addr)).await {
                    Ok(Ok(s)) => Ok(s),
                    _ => self.via(then, addr).await,
                };
            }
            let raw = raw(route, addr).await?;
            let via = match route {
                Route::Proxy(Proxy::Socks5 { .. }) => Via::Socks5,
                Route::Proxy(Proxy::Http { .. }) => Via::Http,
                Route::Command(_) => Via::Command,
                Route::Direct | Route::Fallback { .. } => Via::Direct,
            };
            match &self.tls {
                None => Ok((raw, Link { via, tls: false })),
                Some(cfg) => {
                    let s = tokio_rustls::TlsConnector::from(cfg.clone())
                        .connect(Pinned::server_name(), raw)
                        .await?;
                    Ok((Box::new(s) as PeerStream, Link { via, tls: true }))
                }
            }
        })
    }
}

fn raw<'a>(
    route: &'a Route,
    addr: &'a PeerAddr,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = io::Result<PeerStream>> + Send + 'a>> {
    Box::pin(async move {
        match route {
            Route::Direct => {
                let s = match addr {
                    PeerAddr::Ip(a) => TcpStream::connect(a).await?,
                    PeerAddr::Host(h, p) => TcpStream::connect((h.as_str(), *p)).await?,
                };
                tune(&s);
                Ok(Box::new(s) as PeerStream)
            }
            Route::Proxy(Proxy::Socks5 { addr: proxy, auth }) => {
                let mut s = TcpStream::connect(proxy.as_str()).await?;
                tune(&s);
                socks5_connect(&mut s, addr, auth.as_ref()).await?;
                Ok(Box::new(s) as PeerStream)
            }
            Route::Proxy(Proxy::Http { addr: proxy, auth }) => {
                let s = TcpStream::connect(proxy.as_str()).await?;
                tune(&s);
                Ok(Box::new(http_connect(s, addr, auth.as_ref()).await?) as PeerStream)
            }
            Route::Command(argv) => Ok(Box::new(command_stream(argv, addr)?) as PeerStream),
            Route::Fallback { .. } => Err(io::Error::other("a fallback route is taken by Connector::via")),
        }
    })
}

fn tune(s: &TcpStream) {
    let _ = s.set_nodelay(true);
}

fn proxy_err(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::ConnectionRefused, msg.into())
}

async fn socks5_connect(s: &mut TcpStream, target: &PeerAddr, auth: Option<&(String, String)>) -> io::Result<()> {
    let methods: &[u8] = if auth.is_some() { &[0x00, 0x02] } else { &[0x00] };
    let mut hello = vec![5, methods.len() as u8];
    hello.extend_from_slice(methods);
    s.write_all(&hello).await?;
    let mut reply = [0u8; 2];
    s.read_exact(&mut reply).await?;
    if reply[0] != 5 {
        return Err(proxy_err("SOCKS proxy replied with the wrong version"));
    }
    match (reply[1], auth) {
        (0x00, _) => {}
        (0x02, Some((user, pass))) => {
            let mut req = vec![1, user.len() as u8];
            req.extend_from_slice(user.as_bytes());
            req.push(pass.len() as u8);
            req.extend_from_slice(pass.as_bytes());
            s.write_all(&req).await?;
            let mut r = [0u8; 2];
            s.read_exact(&mut r).await?;
            if r[1] != 0 {
                return Err(proxy_err("SOCKS proxy refused the username and password"));
            }
        }
        _ => return Err(proxy_err("SOCKS proxy offered no usable authentication method")),
    }

    let mut req = vec![5, 1, 0];
    match target {
        PeerAddr::Ip(SocketAddr::V4(a)) => {
            req.push(1);
            req.extend_from_slice(&a.ip().octets());
        }
        PeerAddr::Ip(SocketAddr::V6(a)) => {
            req.push(4);
            req.extend_from_slice(&a.ip().octets());
        }
        PeerAddr::Host(h, _) => {
            if h.len() > 255 {
                return Err(proxy_err("host name too long for SOCKS"));
            }
            req.push(3);
            req.push(h.len() as u8);
            req.extend_from_slice(h.as_bytes());
        }
    }
    req.extend_from_slice(&target.port().to_be_bytes());
    s.write_all(&req).await?;

    let mut head = [0u8; 4];
    s.read_exact(&mut head).await?;
    if head[1] != 0 {
        let why = match head[1] {
            1 => "general failure",
            2 => "not allowed by ruleset",
            3 => "network unreachable",
            4 => "host unreachable",
            5 => "connection refused",
            6 => "TTL expired",
            7 => "command not supported",
            8 => "address type not supported",
            _ => "unknown error",
        };
        return Err(proxy_err(format!("SOCKS proxy could not reach {target}: {why}")));
    }
    let skip = match head[3] {
        1 => 4,
        4 => 16,
        3 => s.read_u8().await? as usize,
        _ => return Err(proxy_err("SOCKS proxy sent an unknown address type")),
    };
    let mut rest = vec![0u8; skip + 2];
    s.read_exact(&mut rest).await?;
    Ok(())
}

async fn http_connect(
    s: TcpStream,
    target: &PeerAddr,
    auth: Option<&(String, String)>,
) -> io::Result<BufReader<TcpStream>> {
    let mut s = BufReader::new(s);
    let mut req = format!("CONNECT {target} HTTP/1.1\r\nHost: {target}\r\n");
    if let Some((u, p)) = auth {
        let token = base64::engine::general_purpose::STANDARD.encode(format!("{u}:{p}"));
        req.push_str(&format!("Proxy-Authorization: Basic {token}\r\n"));
    }
    req.push_str("\r\n");
    s.get_mut().write_all(req.as_bytes()).await?;

    let mut status = String::new();
    s.read_line(&mut status).await?;
    let code = status.split_whitespace().nth(1).unwrap_or("");
    if code != "200" {
        return Err(proxy_err(format!(
            "HTTP proxy refused CONNECT to {target}: {}",
            status.trim()
        )));
    }
    loop {
        let mut line = String::new();
        if s.read_line(&mut line).await? == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        if line == "\r\n" || line == "\n" {
            break;
        }
    }
    Ok(s)
}

/// A child process's stdout and stdin as one stream. The process is killed
/// when the stream is dropped.
pub struct ChildStream {
    _child: Child,
    stdin: ChildStdin,
    stdout: ChildStdout,
}

fn command_stream(argv: &[String], addr: &PeerAddr) -> io::Result<ChildStream> {
    let host = addr.host();
    let port = addr.port().to_string();
    let args: Vec<String> = argv
        .iter()
        .map(|a| a.replace("{host}", &host).replace("{port}", &port))
        .collect();
    let (prog, rest) = args
        .split_first()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "empty connect command"))?;
    let mut child = Command::new(prog)
        .args(rest)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()?;
    let stdin = child.stdin.take().expect("piped stdin");
    let stdout = child.stdout.take().expect("piped stdout");
    Ok(ChildStream {
        _child: child,
        stdin,
        stdout,
    })
}

impl AsyncRead for ChildStream {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stdout).poll_read(cx, buf)
    }
}

impl AsyncWrite for ChildStream {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stdin).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stdin).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stdin).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use tokio::net::TcpListener;

    use super::*;

    #[test]
    fn parses_addresses_and_proxies() {
        assert_eq!(
            "1.2.3.4:5".parse::<PeerAddr>().unwrap(),
            PeerAddr::Ip("1.2.3.4:5".parse().unwrap())
        );
        assert_eq!(
            "example.com:80".parse::<PeerAddr>().unwrap(),
            PeerAddr::Host("example.com".into(), 80)
        );
        assert_eq!("[::1]:9".parse::<PeerAddr>().unwrap().port(), 9);
        assert!("nope".parse::<PeerAddr>().is_err());
        assert_eq!(
            Proxy::parse("socks5h://u:p%40ss@127.0.0.1:1080").unwrap(),
            Proxy::Socks5 {
                addr: "127.0.0.1:1080".into(),
                auth: Some(("u".into(), "p@ss".into()))
            }
        );
        assert!(matches!(
            Proxy::parse("http://proxy:3128/").unwrap(),
            Proxy::Http { .. }
        ));
        assert!(Proxy::parse("ftp://x:1").is_err());
        assert!(Proxy::parse("socks5://nohost").is_err());
    }

    /// A one-shot SOCKS5 server that checks the request names `want` and
    /// then echoes.
    async fn fake_socks(want: &'static [u8]) -> SocketAddr {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut s, _) = l.accept().await.unwrap();
            let mut hello = [0u8; 3];
            s.read_exact(&mut hello).await.unwrap();
            s.write_all(&[5, 0]).await.unwrap();
            let mut req = vec![0u8; 4 + 1 + want.len() + 2];
            s.read_exact(&mut req).await.unwrap();
            assert_eq!(&req[5..5 + want.len()], want);
            s.write_all(&[5, 0, 0, 1, 0, 0, 0, 0, 0, 0]).await.unwrap();
            let mut buf = [0u8; 4];
            s.read_exact(&mut buf).await.unwrap();
            s.write_all(&buf).await.unwrap();
        });
        addr
    }

    #[tokio::test]
    async fn connects_through_socks5_by_name() {
        let proxy = fake_socks(b"peer.example").await;
        let c = Connector {
            route: Route::Proxy(Proxy::Socks5 {
                addr: proxy.to_string(),
                auth: None,
            }),
            ..Connector::default()
        };
        let mut s = c.connect(&PeerAddr::Host("peer.example".into(), 6881)).await.unwrap();
        s.write_all(b"ping").await.unwrap();
        let mut buf = [0u8; 4];
        s.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"ping");
    }

    #[tokio::test]
    async fn connects_through_http_connect() {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy = l.local_addr().unwrap();
        tokio::spawn(async move {
            let (s, _) = l.accept().await.unwrap();
            let mut s = BufReader::new(s);
            let mut line = String::new();
            s.read_line(&mut line).await.unwrap();
            assert_eq!(line, "CONNECT peer.example:6881 HTTP/1.1\r\n");
            loop {
                line.clear();
                s.read_line(&mut line).await.unwrap();
                if line == "\r\n" {
                    break;
                }
            }
            s.get_mut()
                .write_all(b"HTTP/1.1 200 Connection established\r\nVia: test\r\n\r\nhi")
                .await
                .unwrap();
        });
        let c = Connector {
            route: Route::Proxy(Proxy::Http {
                addr: proxy.to_string(),
                auth: None,
            }),
            ..Connector::default()
        };
        let mut s = c.connect(&PeerAddr::Host("peer.example".into(), 6881)).await.unwrap();
        let mut buf = [0u8; 2];
        s.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"hi");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn command_route_substitutes_host_and_port() {
        let c = Connector {
            route: Route::Command(vec!["sh".into(), "-c".into(), "echo {host}-{port}; cat".into()]),
            ..Connector::default()
        };
        let mut s = c.connect(&PeerAddr::Host("box".into(), 42)).await.unwrap();
        let mut buf = [0u8; 7];
        s.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"box-42\n");
    }
}
