use std::io;
use std::sync::Arc;
use std::time::Duration;

use socket2::{SockRef, TcpKeepalive};
use tokio::io::{AsyncReadExt, AsyncWriteExt, Interest};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::time::timeout;
use tracing::{debug, info, warn};

use crate::pipe::Pipe;
use crate::pool::{CONNECT_TIMEOUT, TargetPool};
use crate::quota::{Direction, UserQuota, exhausted};
use crate::runtime::stopped;

const COPY_BUF: usize = 64 * 1024;
const ACCEPT_BACKOFF: Duration = Duration::from_secs(1);
// Probe after 60s of silence, then every 10s; the kernel's default retry
// count reaps dead peers in roughly two minutes without touching
// legitimately idle connections.
const KEEPALIVE_TIME: Duration = Duration::from_secs(60);
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);

fn set_keepalive(stream: &TcpStream) {
    let ka = TcpKeepalive::new()
        .with_time(KEEPALIVE_TIME)
        .with_interval(KEEPALIVE_INTERVAL);
    let _ = SockRef::from(stream).set_tcp_keepalive(&ka);
}

pub async fn serve(
    listener: Arc<TcpListener>,
    pool: Arc<TargetPool>,
    quota: Arc<UserQuota>,
    stop: watch::Receiver<()>,
) {
    let shutdown = stopped(stop.clone());
    tokio::pin!(shutdown);
    loop {
        let accepted = tokio::select! {
            biased;
            _ = &mut shutdown => return,
            accepted = listener.accept() => accepted,
        };
        let (client, peer) = match accepted {
            Ok(conn) => conn,
            Err(e) if is_connection_error(&e) => {
                debug!(user = %quota.name, "tcp accept failed: {e}");
                continue;
            }
            Err(e) => {
                warn!(user = %quota.name, "tcp accept failed, backing off: {e}");
                tokio::time::sleep(ACCEPT_BACKOFF).await;
                continue;
            }
        };
        if quota.is_exhausted() {
            debug!(user = %quota.name, %peer, "quota exhausted, rejecting tcp connection");
            continue; // dropping the stream closes it
        }
        let pool = pool.clone();
        let quota = quota.clone();
        let stop = stop.clone();
        tokio::spawn(async move {
            if let Err(e) = handle(client, &pool, &quota, stop).await {
                debug!(user = %quota.name, %peer, "tcp connection closed: {e}");
            }
        });
    }
}

fn is_connection_error(e: &io::Error) -> bool {
    matches!(
        e.kind(),
        io::ErrorKind::ConnectionRefused
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionReset
    )
}

/// Connects to the pool's active target, falling through the priority list
/// on failure. Gives up once the active index stops moving (all down).
async fn connect_active(pool: &Arc<TargetPool>) -> io::Result<TcpStream> {
    connect_with(pool, |target| async move {
        crate::dns::connect_tcp(&target, CONNECT_TIMEOUT).await
    })
    .await
}

async fn connect_with<F>(
    pool: &Arc<TargetPool>,
    connect: impl Fn(Arc<str>) -> F,
) -> io::Result<TcpStream>
where
    F: Future<Output = io::Result<TcpStream>> + Send + 'static,
{
    if pool.len() > 1 && pool.all_down() {
        let mut active = pool.subscribe();
        let recovered = active.wait_for(|&i| pool.is_healthy(i));
        if let Ok(mut last) = pool.retry.try_lock()
            && last.is_none_or(|t| t.elapsed() >= Duration::from_secs(1))
        {
            *last = Some(tokio::time::Instant::now());
            let attempt = pool.attempt(0);
            tokio::select! {
                biased;
                _ = recovered => {}
                result = connect(pool.targets()[0].clone()) => match result {
                    Ok(stream) => {
                        pool.connected(0, attempt);
                        return Ok(stream);
                    }
                    Err(error) => {
                        pool.failed(0, attempt, &error);
                        if pool.all_down() {
                            return Err(error);
                        }
                    }
                }
            }
        } else {
            timeout(CONNECT_TIMEOUT, recovered)
                .await
                .map_err(|_| io::ErrorKind::TimedOut)?
                .map_err(|_| io::ErrorKind::Interrupted)?;
        }
    }
    let mut candidates = (0..pool.len())
        .filter(|&i| pool.len() == 1 || pool.is_healthy(i))
        .peekable();
    let delay = pool
        .options
        .race_delay_ms
        .map(|ms| Duration::from_millis(ms.get().into()));
    let mut pending = tokio::task::JoinSet::new();
    let mut last_err = None;
    loop {
        let next = candidates.next();
        let mut ready = None;
        if let Some(i) = next {
            let attempt = pool.attempt(i);
            let target = pool.targets()[i].clone();
            let dial = connect(target.clone());
            let task = async move {
                // The timeout covers DNS resolution plus the connect itself.
                let result = dial.await;
                (i, attempt, target, result)
            };
            if pending.is_empty() && (delay.is_none() || candidates.peek().is_none()) {
                ready = Some(task.await);
            } else {
                pending.spawn(task);
            }
        }
        let (i, attempt, target, result) = if let Some(result) = ready {
            result
        } else if pending.is_empty() {
            break;
        } else {
            tokio::select! {
                biased;
                Some(joined) = pending.join_next() => joined.map_err(io::Error::other)?,
                _ = tokio::time::sleep(delay.unwrap_or_default()), if candidates.peek().is_some() => continue,
            }
        };
        match result {
            Ok(stream) => {
                pool.connected(i, attempt);
                return Ok(stream);
            }
            Err(error) => {
                pool.failed(i, attempt, &error);
                last_err = Some(io::Error::new(
                    error.kind(),
                    format!("connect to {target} failed: {error}"),
                ));
            }
        }
    }
    Err(last_err.unwrap_or_else(|| io::Error::other("no targets")))
}

async fn handle(
    client: TcpStream,
    pool: &Arc<TargetPool>,
    quota: &UserQuota,
    stop: watch::Receiver<()>,
) -> io::Result<()> {
    let upstream = tokio::select! {
        upstream = connect_active(pool) => upstream?,
        _ = stopped(stop.clone()) => return Ok(()),
    };
    let _ = client.set_nodelay(true);
    let _ = upstream.set_nodelay(true);
    set_keepalive(&client);
    set_keepalive(&upstream);

    let (client_r, client_w) = client.into_split();
    let (upstream_r, upstream_w) = upstream.into_split();

    tokio::select! {
        r = async {
            tokio::try_join!(
                copy_counted(client_r, upstream_w, quota, Direction::Upload),
                copy_counted(upstream_r, client_w, quota, Direction::Download),
            )
        } => r.map(|_| ()),
        // Kill in-flight connections the moment the quota runs out.
        _ = exhausted(quota.subscribe()) => {
            info!(user = %quota.name, "quota exhausted, dropping tcp connection");
            Ok(())
        }
        _ = stopped(stop) => {
            debug!(user = %quota.name, "rule removed, dropping tcp connection");
            Ok(())
        }
    }
}

#[derive(Default)]
struct Lease {
    pipe: Option<Pipe>,
    buffered: usize,
}

impl Lease {
    fn give_back(&mut self) {
        if let Some(pipe) = self.pipe.take()
            && self.buffered == 0
        {
            pipe.release();
        }
        self.buffered = 0;
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.give_back();
    }
}

async fn copy_counted(
    mut reader: OwnedReadHalf,
    mut writer: OwnedWriteHalf,
    quota: &UserQuota,
    direction: Direction,
) -> io::Result<()> {
    let mut lease = Lease::default();
    let mut can_splice = true;
    let mut buf = Vec::new();
    loop {
        reader.as_ref().readable().await?;
        if lease.pipe.is_none() && can_splice {
            lease.pipe = Pipe::acquire();
            can_splice = lease.pipe.is_some();
        }
        let n = match &mut lease.pipe {
            Some(p) => {
                let src = reader.as_ref();
                match src.try_io(Interest::READABLE, || p.fill_from(src)) {
                    Ok(n) => {
                        lease.buffered = n;
                        n
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                        lease.give_back();
                        continue;
                    }
                    Err(e) => return Err(e),
                }
            }
            None => {
                if buf.is_empty() {
                    buf = vec![0u8; COPY_BUF];
                }
                reader.read(&mut buf).await?
            }
        };
        if n == 0 {
            // Propagate EOF as a half-close and let the other direction run on.
            let _ = writer.shutdown().await;
            return Ok(());
        }
        if !quota.try_consume(n as u64, direction) {
            return Err(io::Error::other("quota exhausted"));
        }
        match &lease.pipe {
            Some(p) => {
                let dst = writer.as_ref();
                while lease.buffered > 0 {
                    let left = lease.buffered;
                    let sent = dst
                        .async_io(Interest::WRITABLE, || p.drain_to(dst, left))
                        .await?;
                    if sent == 0 {
                        return Err(io::ErrorKind::WriteZero.into());
                    }
                    lease.buffered -= sent;
                }
            }
            None => writer.write_all(&buf[..n]).await?,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Metering;
    use crate::quota::SavedUsage;
    use crate::runtime::never_stop;

    async fn echo_server() -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                tokio::spawn(async move {
                    let (mut r, mut w) = stream.split();
                    let _ = tokio::io::copy(&mut r, &mut w).await;
                });
            }
        });
        addr
    }

    async fn forwarder(targets: Vec<String>, quota: Arc<UserQuota>) -> std::net::SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let pool = TargetPool::new("a".into(), targets, None);
        tokio::spawn(serve(Arc::new(listener), pool, quota, never_stop()));
        addr
    }

    async fn roundtrip(stream: &mut TcpStream, payload: &[u8]) {
        stream.write_all(payload).await.unwrap();
        let mut buf = vec![0u8; payload.len()];
        timeout(Duration::from_secs(5), stream.read_exact(&mut buf))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(buf, payload);
    }

    #[tokio::test]
    async fn forwards_and_counts_both_directions() {
        let quota = Arc::new(UserQuota::new(
            "a".into(),
            None,
            SavedUsage::default(),
            Metering::Max,
        ));
        let addr = forwarder(vec![echo_server().await], quota.clone()).await;
        let mut stream = TcpStream::connect(addr).await.unwrap();

        roundtrip(&mut stream, b"hello").await;

        assert_eq!((quota.upload(), quota.download()), (5, 5));
    }

    #[tokio::test]
    async fn forwards_bulk_data_intact() {
        let quota = Arc::new(UserQuota::new(
            "a".into(),
            None,
            SavedUsage::default(),
            Metering::Max,
        ));
        let addr = forwarder(vec![echo_server().await], quota.clone()).await;
        let stream = TcpStream::connect(addr).await.unwrap();
        let payload: Vec<u8> = (0..8 * 1024 * 1024u32).map(|i| (i % 251) as u8).collect();
        let (mut r, mut w) = stream.into_split();

        let sent = payload.clone();
        let writer = tokio::spawn(async move {
            w.write_all(&sent).await.unwrap();
            w.shutdown().await.unwrap();
        });
        let mut received = Vec::new();
        timeout(Duration::from_secs(30), r.read_to_end(&mut received))
            .await
            .unwrap()
            .unwrap();
        writer.await.unwrap();

        assert!(received == payload);
        let len = payload.len() as u64;
        assert_eq!((quota.upload(), quota.download()), (len, len));
    }

    #[tokio::test]
    async fn half_close_keeps_other_direction_open() {
        let quota = Arc::new(UserQuota::new(
            "a".into(),
            None,
            SavedUsage::default(),
            Metering::Max,
        ));
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target = upstream.local_addr().unwrap().to_string();
        let server = tokio::spawn(async move {
            let (mut stream, _) = upstream.accept().await.unwrap();
            let mut request = Vec::new();
            stream.read_to_end(&mut request).await.unwrap();
            stream.write_all(&request).await.unwrap();
            stream.write_all(b" done").await.unwrap();
        });
        let addr = forwarder(vec![target], quota).await;
        let mut stream = TcpStream::connect(addr).await.unwrap();

        stream.write_all(b"request").await.unwrap();
        stream.shutdown().await.unwrap();
        let mut reply = Vec::new();
        timeout(Duration::from_secs(5), stream.read_to_end(&mut reply))
            .await
            .unwrap()
            .unwrap();

        assert_eq!(reply, b"request done");
        server.await.unwrap();
    }

    #[tokio::test]
    async fn delayed_fallback_cancels_slow_primary_without_marking_it_down() {
        let backup = echo_server().await;
        let options = crate::config::FallbackOptions {
            race_delay_ms: std::num::NonZeroU16::new(30),
            ..Default::default()
        };
        let pool = TargetPool::configured("a".into(), vec!["slow".into(), backup], None, options);
        let started = tokio::time::Instant::now();
        let stream = connect_with(&pool, |target| async move {
            if &*target == "slow" {
                std::future::pending().await
            } else {
                crate::dns::connect_tcp(&target, CONNECT_TIMEOUT).await
            }
        });
        let mut stream = timeout(Duration::from_secs(2), stream)
            .await
            .unwrap()
            .unwrap();
        assert!(started.elapsed() >= Duration::from_millis(30));
        assert!(pool.is_healthy(0));
        assert_eq!(pool.pick().0, 0);
        roundtrip(&mut stream, b"ping").await;
    }

    #[tokio::test]
    async fn fails_over_to_fallback_target() {
        let quota = Arc::new(UserQuota::new(
            "a".into(),
            None,
            SavedUsage::default(),
            Metering::Max,
        ));
        let dead = {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            listener.local_addr().unwrap().to_string()
        };
        let addr = forwarder(vec![dead, echo_server().await], quota).await;
        let mut stream = TcpStream::connect(addr).await.unwrap();

        roundtrip(&mut stream, b"ping").await;
    }

    #[tokio::test]
    async fn exhaustion_drops_live_and_new_connections() {
        let quota = Arc::new(UserQuota::new(
            "a".into(),
            Some(10),
            SavedUsage::default(),
            Metering::Max,
        ));
        let addr = forwarder(vec![echo_server().await], quota.clone()).await;
        let mut stream = TcpStream::connect(addr).await.unwrap();
        roundtrip(&mut stream, b"12345").await;

        stream.write_all(&[0u8; 20]).await.unwrap();
        let mut buf = [0u8; 64];
        let read = timeout(Duration::from_secs(5), stream.read(&mut buf))
            .await
            .unwrap();
        assert!(matches!(read, Ok(0) | Err(_)), "{read:?}");
        assert!(quota.is_exhausted());

        let mut stream = TcpStream::connect(addr).await.unwrap();
        let read = timeout(Duration::from_secs(5), stream.read(&mut buf))
            .await
            .unwrap();
        assert!(matches!(read, Ok(0) | Err(_)), "{read:?}");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn lease_returns_only_empty_pipes() {
        assert_eq!(Pipe::idle_count(), 0);
        drop(Lease {
            pipe: Pipe::acquire(),
            buffered: 0,
        });
        assert_eq!(Pipe::idle_count(), 1);

        drop(Lease {
            pipe: Pipe::acquire(),
            buffered: 5,
        });
        assert_eq!(Pipe::idle_count(), 0);
    }

    #[tokio::test]
    async fn keepalive_is_enabled_on_stream() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accept = tokio::spawn(async move {
            let _ = listener.accept().await.unwrap();
        });
        let stream = TcpStream::connect(addr).await.unwrap();
        assert!(!SockRef::from(&stream).keepalive().unwrap());

        set_keepalive(&stream);

        assert!(SockRef::from(&stream).keepalive().unwrap());
        accept.await.unwrap();
    }

    #[tokio::test]
    async fn clients_share_recovery_when_all_targets_are_down() {
        let backup = echo_server().await;
        let pool = TargetPool::new("a".into(), vec!["slow".into(), backup], None);
        pool.mark_down(0);
        pool.mark_down(1);
        let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut clients = tokio::task::JoinSet::new();
        for _ in 0..16 {
            let pool = pool.clone();
            let count = count.clone();
            clients.spawn(async move {
                connect_with(&pool, |target| {
                    let count = count.clone();
                    async move {
                        if &*target == "slow" {
                            count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            std::future::pending().await
                        } else {
                            crate::dns::connect_tcp(&target, CONNECT_TIMEOUT).await
                        }
                    }
                })
                .await
            });
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(count.load(std::sync::atomic::Ordering::Relaxed), 1);
        pool.confirm(1);
        timeout(Duration::from_secs(2), async {
            while let Some(stream) = clients.join_next().await {
                let mut stream = stream.unwrap().unwrap();
                roundtrip(&mut stream, b"recovered").await;
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn connect_success_recovers_pinned_primary() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let primary = listener.local_addr().unwrap().to_string();
        let accept = tokio::spawn(async move {
            let _ = listener.accept().await.unwrap();
        });
        let pool = TargetPool::new("a".into(), vec![primary, "127.0.0.1:1".into()], None);
        // All targets down pins the active index to the primary; a real
        // connection succeeding must mark it healthy again.
        pool.mark_down(0);
        pool.mark_down(1);
        assert_eq!(pool.pick().0, 0);
        assert!(!pool.is_healthy(0));

        let stream = connect_active(&pool).await.unwrap();

        assert_eq!(pool.pick().0, 0);
        assert!(pool.is_healthy(0));
        drop(stream);
        accept.await.unwrap();
    }
}
