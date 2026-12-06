//! Turning a [`Net`] request into an engine session.

use std::net::SocketAddr;
use std::time::Duration;

use anyhow::Context;
use muzamana_engine::tls::Pinned;
use muzamana_engine::{Connector, PeerAddr, Proxy, Route, Session, SessionConfig};

use crate::proto::{Net, RouteSpec};

pub struct Setup {
    pub session: Session,
    /// The peer to connect to, and how many connections to keep to it.
    pub dial: Option<(PeerAddr, usize)>,
    pub port: Option<u16>,
}

pub fn route(spec: &RouteSpec) -> anyhow::Result<Route> {
    Ok(match spec {
        RouteSpec::Direct => Route::Direct,
        RouteSpec::Proxy { url } => Route::Proxy(Proxy::parse(url)?),
        RouteSpec::Command { argv } => Route::Command(argv.clone()),
        RouteSpec::Fallback {
            first,
            patience_ms,
            then,
        } => Route::Fallback {
            first: Box::new(route(first)?),
            patience: Duration::from_millis(*patience_ms),
            then: Box::new(route(then)?),
        },
    })
}

/// Starts a session accepting peers at `config.listen`. A host without IPv6
/// cannot bind `[::]`, so that falls back to IPv4 alone.
pub async fn listen(config: SessionConfig) -> anyhow::Result<Session> {
    let addr = config.listen.context("no address to listen on")?;
    match Session::new(config.clone()).await {
        Err(_) if addr.ip().is_unspecified() && addr.is_ipv6() => {
            Session::new(SessionConfig {
                listen: Some(SocketAddr::from(([0, 0, 0, 0], addr.port()))),
                ..config
            })
            .await
        }
        other => other,
    }
    .with_context(|| format!("listening on {addr}"))
}

/// A session that listens or dials as `net` says, in `tls` if given.
pub async fn session(net: &Net, tls: Option<&Pinned>) -> anyhow::Result<Setup> {
    let client = format!("mza {}", env!("CARGO_PKG_VERSION"));
    match net {
        Net::Listen { bind } => {
            let addr: SocketAddr = bind.parse().with_context(|| format!("bad listen address {bind}"))?;
            let session = listen(SessionConfig {
                listen: Some(addr),
                tls_server: tls.map(|p| p.server.clone()),
                client,
                ..SessionConfig::default()
            })
            .await?;
            let port = session.local_addr().map(|a| a.port());
            Ok(Setup {
                session,
                dial: None,
                port,
            })
        }
        Net::Dial {
            addr,
            route: spec,
            connections,
        } => {
            let connector = Connector {
                route: route(spec)?,
                tls: tls.map(|p| p.client.clone()),
                timeout: Duration::from_secs(20),
            };
            let session = Session::new(SessionConfig {
                connector,
                client,
                ..SessionConfig::default()
            })
            .await?;
            let peer: PeerAddr = addr.parse()?;
            Ok(Setup {
                session,
                dial: Some((peer, (*connections).max(1))),
                port: None,
            })
        }
    }
}
