use std::io;
use std::net::{IpAddr, SocketAddr};
use std::sync::OnceLock;
use std::time::Duration;

use hickory_resolver::config::ResolverConfig;
use hickory_resolver::name_server::TokioConnectionProvider;
use hickory_resolver::{Resolver, TokioResolver};
use tokio::net::TcpStream;
use tokio::task::JoinSet;
use tracing::warn;

/// Process-wide resolver built from the host's DNS configuration
/// (/etc/resolv.conf and /etc/hosts on Linux). Its cache expires entries
/// by record TTL, so a changed DNS answer takes effect once the old TTL
/// runs out — no restart needed.
fn resolver() -> &'static TokioResolver {
    static RESOLVER: OnceLock<TokioResolver> = OnceLock::new();
    RESOLVER.get_or_init(|| {
        Resolver::builder_tokio()
            .unwrap_or_else(|e| {
                warn!("cannot read system DNS config, using fallback resolver: {e}");
                Resolver::builder_with_config(
                    ResolverConfig::default(),
                    TokioConnectionProvider::default(),
                )
            })
            .build()
    })
}

/// Resolves a `host:port` target to its socket addresses. IP literals
/// (including bracketed IPv6 like `[::1]:80`) pass through without touching
/// DNS.
pub async fn resolve(target: &str) -> io::Result<Vec<SocketAddr>> {
    if let Ok(addr) = target.parse() {
        return Ok(vec![addr]);
    }
    let (host, port) = split_target(target).map_err(io::Error::other)?;
    if let Ok(ip) = host.parse::<IpAddr>() {
        return Ok(vec![SocketAddr::new(ip, port)]);
    }
    let addrs: Vec<SocketAddr> = resolver()
        .lookup_ip(host)
        .await
        .map_err(|e| io::Error::other(format!("cannot resolve {host}: {e}")))?
        .iter()
        .map(|ip| SocketAddr::new(ip, port))
        .collect();
    if addrs.is_empty() {
        return Err(io::Error::other(format!("no addresses for {host}")));
    }
    Ok(addrs)
}

pub async fn connect_tcp(target: &str, budget: Duration) -> io::Result<TcpStream> {
    let deadline = tokio::time::Instant::now() + budget;
    if let Ok(addr) = target.parse::<SocketAddr>() {
        return tokio::time::timeout_at(deadline, TcpStream::connect(addr)).await?;
    }
    let addrs = tokio::time::timeout_at(deadline, resolve(target))
        .await
        .map_err(|_| io::Error::other(format!("DNS resolution timed out for {target}")))??;
    tokio::time::timeout_at(deadline, connect_addrs(addrs, TcpStream::connect)).await?
}

async fn connect_addrs<F>(
    mut addrs: Vec<SocketAddr>,
    connect: impl Fn(SocketAddr) -> F,
) -> io::Result<TcpStream>
where
    F: Future<Output = io::Result<TcpStream>> + Send + 'static,
{
    let first = *addrs
        .first()
        .ok_or_else(|| io::Error::other("no addresses"))?;
    if addrs.len() == 1 {
        return connect(first).await;
    }
    if let Some(i) = addrs.iter().position(|a| a.is_ipv4() != first.is_ipv4()) {
        addrs[1..=i].rotate_right(1);
    }
    let mut pending = JoinSet::new();
    let mut addrs = addrs.into_iter();
    loop {
        if let Some(addr) = addrs.next() {
            pending.spawn(connect(addr));
        }
        tokio::select! {
            biased;
            Some(result) = pending.join_next() => {
                match result.map_err(io::Error::other)? {
                    Ok(stream) => return Ok(stream),
                    Err(e) if pending.is_empty() && addrs.len() == 0 => return Err(e),
                    Err(_) => {}
                }
            }
            _ = tokio::time::sleep(Duration::from_millis(250)), if addrs.len() > 0 => {}
        }
    }
}

/// Splits a `host:port` target. Only validates shape, not resolvability, so
/// config loading can reject malformed targets up front.
pub fn split_target(target: &str) -> Result<(&str, u16), String> {
    let (host, port) = target
        .rsplit_once(':')
        .ok_or_else(|| format!("target {target:?} is missing a port"))?;
    let port = port
        .parse()
        .map_err(|_| format!("target {target:?} has an invalid port"))?;
    if host.is_empty() {
        return Err(format!("target {target:?} has an empty host"));
    }
    Ok((host, port))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn ip_literals_skip_dns() {
        assert_eq!(
            resolve("10.0.0.2:80").await.unwrap(),
            vec!["10.0.0.2:80".parse::<SocketAddr>().unwrap()],
        );
        assert_eq!(
            resolve("[::1]:80").await.unwrap(),
            vec!["[::1]:80".parse::<SocketAddr>().unwrap()],
        );
    }

    #[tokio::test]
    async fn stalled_address_does_not_block_another_family() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let reachable = listener.local_addr().unwrap();
        let stalled = "[::1]:1".parse().unwrap();
        let attempts = connect_addrs(vec![stalled, stalled, reachable], |addr| async move {
            if addr.is_ipv6() {
                std::future::pending().await
            } else {
                TcpStream::connect(addr).await
            }
        });
        let stream = tokio::time::timeout(std::time::Duration::from_secs(2), attempts)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stream.peer_addr().unwrap(), reachable);
    }

    #[tokio::test]
    async fn localhost_resolves_via_hosts() {
        let addrs = resolve("localhost:8080").await.unwrap();
        assert!(!addrs.is_empty());
        for addr in addrs {
            assert_eq!(addr.port(), 8080);
            assert!(addr.ip().is_loopback());
        }
    }

    #[test]
    fn split_target_validates_shape() {
        assert_eq!(split_target("example.com:80").unwrap(), ("example.com", 80));
        assert_eq!(split_target("10.0.0.2:443").unwrap(), ("10.0.0.2", 443));
        assert!(split_target("example.com").is_err());
        assert!(split_target("example.com:99999").is_err());
        assert!(split_target("example.com:http").is_err());
        assert!(split_target(":80").is_err());
    }
}
