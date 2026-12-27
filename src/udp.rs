use std::cell::RefCell;
use std::collections::hash_map::Entry;
use std::collections::{HashMap, VecDeque};
use std::io::{self, IoSliceMut};
use std::net::SocketAddr;
use std::num::NonZero;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use quinn_udp::{RecvMeta, Transmit, UdpSocketState};
use socket2::SockRef;
use tokio::io::Interest;
use tokio::net::UdpSocket;
use tokio::sync::{Notify, watch};
use tokio::task::JoinSet;
use tokio::time::{Instant, timeout};
use tracing::{debug, warn};

use crate::pool::{CONNECT_TIMEOUT, TargetPool};
use crate::quota::{Direction, UserQuota, clock, exhausted};
use crate::runtime::stopped;

const RECV_BUF: usize = 64 * 1024;
const RECV_BATCH: usize = 16;
const SOCKET_BUF: usize = 4 * 1024 * 1024;
const MAX_SHARDS: usize = 8;
const IDLE_TIMEOUT: Duration = Duration::from_secs(60);
const MAX_SESSIONS: usize = 4096;
const MAX_PENDING_PACKETS: usize = 32;

thread_local! {
    static BATCH: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
    static REPLY: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

pub struct Endpoint {
    socket: UdpSocket,
    state: UdpSocketState,
    connected: bool,
}

impl Endpoint {
    fn new(socket: UdpSocket, connected: bool) -> io::Result<Self> {
        let state = fragmentation::preserve(&socket, || UdpSocketState::new((&socket).into()))?;
        let sock = SockRef::from(&socket);
        let _ = sock.set_recv_buffer_size(SOCKET_BUF);
        let _ = sock.set_send_buffer_size(SOCKET_BUF);
        Ok(Self {
            socket,
            state,
            connected,
        })
    }

    async fn recv_one(&self) -> io::Result<(Vec<u8>, RecvMeta)> {
        self.socket
            .async_io(Interest::READABLE | Interest::ERROR, || {
                REPLY.with_borrow_mut(|storage| {
                    storage.resize(RECV_BUF, 0);
                    let mut meta = [RecvMeta::default()];
                    let mut bufs = [IoSliceMut::new(storage)];
                    self.state
                        .recv((&self.socket).into(), &mut bufs, &mut meta)?;
                    Ok((std::mem::take(storage), meta[0]))
                })
            })
            .await
    }

    fn try_send(&self, destination: SocketAddr, data: &[u8], stride: usize) -> io::Result<bool> {
        if stride != 0 && data.len() > stride {
            if data.len() > stride * self.state.max_gso_segments() {
                return Ok(false);
            }
            return Ok(self
                .socket
                .try_io(Interest::WRITABLE, || {
                    self.transmit(destination, data, stride)
                })
                .is_ok());
        }
        match self.socket.try_send(data) {
            Ok(_) => Ok(true),
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => Ok(false),
            Err(e) => Err(e),
        }
    }

    async fn send(&self, destination: SocketAddr, data: &[u8], stride: usize) -> io::Result<()> {
        if stride == 0 || data.len() <= stride {
            return self.send_one(destination, data).await;
        }
        let batch = stride * self.state.max_gso_segments().max(1);
        for chunk in data.chunks(batch) {
            if chunk.len() <= stride {
                self.send_one(destination, chunk).await?;
            } else if self
                .send_segmented(destination, chunk, stride)
                .await
                .is_err()
            {
                for segment in chunk.chunks(stride) {
                    self.send_one(destination, segment).await?;
                }
            }
        }
        Ok(())
    }

    async fn send_one(&self, destination: SocketAddr, data: &[u8]) -> io::Result<()> {
        if self.connected {
            self.socket.send(data).await?;
        } else {
            self.socket.send_to(data, destination).await?;
        }
        Ok(())
    }

    async fn send_segmented(
        &self,
        destination: SocketAddr,
        contents: &[u8],
        stride: usize,
    ) -> io::Result<()> {
        self.socket
            .async_io(Interest::WRITABLE, || {
                self.transmit(destination, contents, stride)
            })
            .await
    }

    fn transmit(&self, destination: SocketAddr, contents: &[u8], stride: usize) -> io::Result<()> {
        let transmit = Transmit {
            destination,
            ecn: None,
            contents,
            segment_size: Some(stride),
            src_ip: None,
        };
        self.state.try_send((&self.socket).into(), &transmit)
    }
}

#[cfg(target_os = "linux")]
mod fragmentation {
    use std::os::fd::AsRawFd;

    use libc::{c_int, socklen_t};

    const OPTIONS: [(c_int, c_int); 3] = [
        (libc::IPPROTO_IP, libc::IP_MTU_DISCOVER),
        (libc::IPPROTO_IPV6, libc::IPV6_MTU_DISCOVER),
        (libc::IPPROTO_IPV6, libc::IPV6_DONTFRAG),
    ];

    pub fn preserve<R>(socket: &impl AsRawFd, f: impl FnOnce() -> R) -> R {
        let fd = socket.as_raw_fd();
        let saved = OPTIONS.map(|(level, name)| {
            let mut value: c_int = 0;
            let mut len = size_of::<c_int>() as socklen_t;
            let ok =
                unsafe { libc::getsockopt(fd, level, name, (&raw mut value).cast(), &mut len) }
                    == 0;
            ok.then_some(value)
        });
        let result = f();
        for ((level, name), value) in OPTIONS.into_iter().zip(saved) {
            if let Some(value) = value {
                unsafe {
                    libc::setsockopt(
                        fd,
                        level,
                        name,
                        (&raw const value).cast(),
                        size_of::<c_int>() as socklen_t,
                    );
                }
            }
        }
        result
    }
}

#[cfg(not(target_os = "linux"))]
mod fragmentation {
    pub fn preserve<T, R>(_socket: &T, f: impl FnOnce() -> R) -> R {
        f()
    }
}

pub fn bind(addr: SocketAddr) -> io::Result<Vec<Arc<Endpoint>>> {
    let shards = std::thread::available_parallelism()
        .map_or(1, NonZero::get)
        .min(MAX_SHARDS);
    bind_shards(addr, shards)
}

fn bind_shards(addr: SocketAddr, shards: usize) -> io::Result<Vec<Arc<Endpoint>>> {
    bind_sockets(addr, shards)?
        .into_iter()
        .map(|socket| Endpoint::new(socket, false).map(Arc::new))
        .collect()
}

#[cfg(target_os = "linux")]
fn bind_sockets(mut addr: SocketAddr, shards: usize) -> io::Result<Vec<UdpSocket>> {
    use socket2::{Domain, Protocol, Socket, Type};

    let mut sockets = Vec::with_capacity(shards);
    for _ in 0..shards.max(1) {
        let socket = Socket::new(Domain::for_address(addr), Type::DGRAM, Some(Protocol::UDP))?;
        if shards > 1 {
            socket.set_reuse_port(true)?;
        }
        socket.set_nonblocking(true)?;
        socket.bind(&addr.into())?;
        if addr.port() == 0 {
            addr = socket
                .local_addr()?
                .as_socket()
                .ok_or_else(|| io::Error::other("bound socket has no inet address"))?;
        }
        sockets.push(UdpSocket::from_std(socket.into())?);
    }
    Ok(sockets)
}

#[cfg(not(target_os = "linux"))]
fn bind_sockets(addr: SocketAddr, _shards: usize) -> io::Result<Vec<UdpSocket>> {
    let socket = std::net::UdpSocket::bind(addr)?;
    socket.set_nonblocking(true)?;
    Ok(vec![UdpSocket::from_std(socket)?])
}

/// One NAT-style session: a dedicated upstream socket per client address.
struct Session {
    upstream: Endpoint,
    target: SocketAddr,
    alternatives: Vec<SocketAddr>,
    trial: Option<Instant>,
    /// Which pool target this session is connected to; the session ends
    /// when that target stops being the active one.
    target_index: usize,
    /// Milliseconds since the relay's `epoch` of the last packet in either
    /// direction; used for idle collection.
    last_active: AtomicU64,
    writable: Notify,
}

struct Pending {
    data: Box<[u8]>,
    stride: usize,
    charged: bool,
}

enum Slot {
    Opening(VecDeque<Pending>),
    Open {
        session: Arc<Session>,
        queue: Option<VecDeque<Pending>>,
    },
}

struct Relay {
    endpoint: Arc<Endpoint>,
    sessions: Mutex<HashMap<SocketAddr, Slot>>,
    epoch: Instant,
    pool: Arc<TargetPool>,
    quota: Arc<UserQuota>,
    max_sessions: usize,
    idle_timeout: Duration,
    stop: watch::Receiver<()>,
}

impl Relay {
    fn failed(&self, session: &Session, error: &io::Error) {
        self.pool.udp_failed(
            session.target_index,
            session.target,
            &session.alternatives,
            session.last_active.load(Ordering::Relaxed),
            error,
        );
    }

    fn now_ms(&self) -> u64 {
        self.epoch.elapsed().as_millis() as u64
    }

    fn idle_deadline(&self, session: &Session) -> Instant {
        self.epoch
            + Duration::from_millis(session.last_active.load(Ordering::Relaxed))
            + self.idle_timeout
    }

    fn dispatch(self: &Arc<Self>, bufs: &[IoSliceMut<'_>], meta: &[RecvMeta]) {
        if self.quota.is_exhausted() {
            return;
        }
        let now = self.now_ms();
        let hour = clock::hour_at(now);
        let mut map = self.sessions.lock().unwrap();
        for (buf, meta) in bufs.iter().zip(meta) {
            let peer = meta.addr;
            let data = &buf[..meta.len];
            let stride = meta.stride;
            let packet = |charged| Pending {
                data: data.into(),
                stride,
                charged,
            };
            let len = map.len();
            match map.entry(peer) {
                Entry::Occupied(mut slot) => match slot.get_mut() {
                    Slot::Opening(pending)
                    | Slot::Open {
                        queue: Some(pending),
                        ..
                    } => {
                        if pending.len() < MAX_PENDING_PACKETS {
                            pending.push_back(packet(false));
                        }
                    }
                    Slot::Open { session, queue } => {
                        if !self
                            .quota
                            .try_consume_at(data.len() as u64, Direction::Upload, hour)
                        {
                            break;
                        }
                        session.last_active.store(now, Ordering::Relaxed);
                        match session.upstream.try_send(session.target, data, stride) {
                            Ok(true) => {}
                            Ok(false) => {
                                *queue = Some(VecDeque::from([packet(true)]));
                                session.writable.notify_one();
                            }
                            Err(e) => {
                                debug!(user = %self.quota.name, %peer, "udp send failed: {e}");
                                self.failed(session, &e);
                                session.writable.notify_one();
                                slot.remove();
                            }
                        }
                    }
                },
                Entry::Vacant(slot) => {
                    if len >= self.max_sessions {
                        debug!(user = %self.quota.name, %peer, "udp session limit reached, dropping packet");
                    } else {
                        slot.insert(Slot::Opening(VecDeque::from([packet(false)])));
                        tokio::spawn(open_session(self.clone(), peer));
                    }
                }
            }
        }
    }

    async fn send_pending(&self, session: &Arc<Session>, peer: SocketAddr) -> io::Result<()> {
        loop {
            session.writable.notified().await;
            loop {
                let packet = {
                    let mut map = self.sessions.lock().unwrap();
                    let Some(Slot::Open {
                        session: current,
                        queue,
                    }) = map.get_mut(&peer)
                    else {
                        return Ok(());
                    };
                    if !Arc::ptr_eq(current, session) {
                        return Ok(());
                    }
                    let Some(packet) = queue.as_mut().and_then(VecDeque::pop_front) else {
                        *queue = None;
                        break;
                    };
                    packet
                };
                if !packet.charged
                    && !self
                        .quota
                        .try_consume(packet.data.len() as u64, Direction::Upload)
                {
                    return Ok(());
                }
                session.last_active.store(self.now_ms(), Ordering::Relaxed);
                if let Err(e) = session
                    .upstream
                    .send(session.target, &packet.data, packet.stride)
                    .await
                {
                    // An ICMP unreachable surfaces here on connected sockets: treat
                    // it as the target being down and shed the session so the next
                    // packet reopens against the new active target.
                    self.failed(session, &e);
                    return Err(e);
                }
            }
        }
    }
}

pub async fn serve(
    endpoints: Vec<Arc<Endpoint>>,
    pool: Arc<TargetPool>,
    quota: Arc<UserQuota>,
    stop: watch::Receiver<()>,
) {
    serve_with_limit(endpoints, pool, quota, stop, MAX_SESSIONS, IDLE_TIMEOUT).await
}

async fn serve_with_limit(
    endpoints: Vec<Arc<Endpoint>>,
    pool: Arc<TargetPool>,
    quota: Arc<UserQuota>,
    stop: watch::Receiver<()>,
    max_sessions: usize,
    idle_timeout: Duration,
) {
    let per_shard = max_sessions.div_ceil(endpoints.len().max(1));
    let mut shards = JoinSet::new();
    for endpoint in endpoints {
        shards.spawn(serve_shard(Arc::new(Relay {
            endpoint,
            sessions: Mutex::default(),
            epoch: clock::epoch().into(),
            pool: pool.clone(),
            quota: quota.clone(),
            max_sessions: per_shard,
            idle_timeout,
            stop: stop.clone(),
        })));
    }
    while shards.join_next().await.is_some() {}
}

async fn serve_shard(relay: Arc<Relay>) {
    let shutdown = stopped(relay.stop.clone());
    tokio::pin!(shutdown);
    let mut batch = 1;
    let mut meta = [RecvMeta::default(); RECV_BATCH];
    loop {
        let received = tokio::select! {
            biased;
            _ = &mut shutdown => return,
            received = relay.endpoint.socket.async_io(Interest::READABLE, || {
                BATCH.with_borrow_mut(|storage| {
                    if storage.len() < batch * RECV_BUF {
                        storage.resize(batch * RECV_BUF, 0);
                    }
                    let mut bufs: [_; RECV_BATCH] = std::array::from_fn(|_| IoSliceMut::new(&mut []));
                    for (buf, chunk) in bufs.iter_mut().take(batch).zip(storage.chunks_mut(RECV_BUF)) {
                        *buf = IoSliceMut::new(chunk);
                    }
                    let count = relay.endpoint.state.recv(
                        (&relay.endpoint.socket).into(), &mut bufs[..batch], &mut meta[..batch]
                    )?;
                    relay.dispatch(&bufs[..count], &meta[..count]);
                    Ok(count)
                })
            }) => received,
        };
        match received {
            Ok(count) if count == batch => {
                batch = (batch * 2).min(RECV_BATCH).min(quinn_udp::BATCH_SIZE)
            }
            Ok(count) if count * 4 < batch => batch = (batch / 2).max(1),
            Ok(_) => {}
            Err(e) => warn!(user = %relay.quota.name, "udp recv failed: {e}"),
        }
    }
}

async fn open_session(relay: Arc<Relay>, peer: SocketAddr) {
    let mut opened = None;
    let run = async {
        let session = match connect_active(&relay).await {
            Ok(session) => opened.insert(Arc::new(session)),
            Err(e) => {
                debug!(user = %relay.quota.name, %peer, "udp session failed: {e}");
                return;
            }
        };
        {
            let mut map = relay.sessions.lock().unwrap();
            let Some(slot) = map.get_mut(&peer) else {
                return;
            };
            let Slot::Opening(pending) = slot else { return };
            let queue = Some(std::mem::take(pending));
            *slot = Slot::Open {
                session: session.clone(),
                queue,
            };
        }
        session.writable.notify_one();
        let mut active = relay.pool.subscribe();
        tokio::select! {
            biased;
            _ = active_moved(&mut active, &relay.pool, session) => {
                debug!(user = %relay.quota.name, %peer, "udp session ended: active target changed");
            }
            _ = relay_idle(&relay, session) => {}
            result = relay.send_pending(session, peer) => {
                if let Err(e) = result {
                    debug!(user = %relay.quota.name, %peer, "udp send failed: {e}");
                }
            }
            _ = relay_downstream(&relay, session, peer) => {}
        }
    };
    tokio::select! {
        biased;
        _ = stopped(relay.stop.clone()) => {}
        _ = exhausted(relay.quota.subscribe()) => {}
        _ = run => {}
    }
    // Only remove our own entry: the main loop may already have replaced it.
    let mut map = relay.sessions.lock().unwrap();
    if opened.is_none_or(|old| {
        matches!(map.get(&peer), Some(Slot::Open { session, .. })
        if Arc::ptr_eq(session, &old))
    }) {
        map.remove(&peer);
    }
}

async fn relay_idle(relay: &Relay, session: &Session) {
    let idle = tokio::time::sleep_until(relay.idle_deadline(session));
    tokio::pin!(idle);
    loop {
        idle.as_mut().await;
        let deadline = relay.idle_deadline(session);
        if deadline <= Instant::now() {
            return;
        }
        idle.as_mut().reset(deadline);
    }
}

/// Opens a session to the pool's active target, falling through the
/// priority list on failure, same as the TCP side.
async fn connect_active(relay: &Relay) -> io::Result<Session> {
    let pool = &relay.pool;
    let mut last_err = None;
    let (selected, trial) = pool.udp_candidate();
    let candidates = std::iter::once(selected)
        .chain((0..pool.len()).filter(|&i| i != selected && pool.is_healthy(i)));
    for i in candidates {
        let target = &pool.targets()[i];
        let attempt = pool.attempt(i);
        let result = timeout(CONNECT_TIMEOUT, connect_upstream(pool, i))
            .await
            .unwrap_or_else(|_| Err(io::Error::other("session setup timed out")));
        match result {
            Ok((upstream, target, alternatives)) => {
                return Ok(Session {
                    upstream,
                    target,
                    alternatives,
                    trial: trial.filter(|_| i == selected),
                    target_index: i,
                    last_active: AtomicU64::new(relay.now_ms()),
                    writable: Notify::new(),
                });
            }
            Err(error) => {
                pool.failed(i, attempt, &error);
                last_err = Some(io::Error::new(
                    error.kind(),
                    format!("session to {target} failed: {error}"),
                ));
            }
        }
    }
    Err(last_err.unwrap_or_else(|| io::Error::other("no targets")))
}

async fn connect_upstream(
    pool: &TargetPool,
    i: usize,
) -> io::Result<(Endpoint, SocketAddr, Vec<SocketAddr>)> {
    let mut addresses = crate::dns::resolve(&pool.targets()[i]).await?;
    pool.udp_addresses(i, &mut addresses);
    let mut last_err = None;
    for (offset, target) in addresses.iter().copied().enumerate() {
        let local = if target.is_ipv6() {
            "[::]:0"
        } else {
            "0.0.0.0:0"
        };
        let result = async {
            let upstream = UdpSocket::bind(local).await?;
            upstream.connect(target).await?;
            Endpoint::new(upstream, true)
        }
        .await;
        match result {
            Ok(upstream) => {
                addresses.drain(..=offset);
                if addresses.is_empty() {
                    addresses = Vec::new();
                }
                return Ok((upstream, target, addresses));
            }
            Err(e) => last_err = Some(e),
        }
    }
    Err(last_err.unwrap_or_else(|| io::Error::other("no addresses")))
}

/// Copies upstream replies back to the client, counting them as download
/// traffic, until the session idles out, the quota is exhausted, or the
/// pool's active target moves away (failover or failback): ending the
/// session then makes the client's next packet reopen on the right target.
async fn relay_downstream(relay: &Relay, session: &Session, peer: SocketAddr) {
    let quota = &relay.quota;
    loop {
        match session.upstream.recv_one().await {
            Err(e) => {
                debug!(user = %quota.name, %peer, "udp session closed: {e}");
                relay.failed(session, &e);
                break;
            }
            Ok((storage, RecvMeta { len, stride, .. })) => {
                // A reply from upstream is proof the target is alive: the
                // strongest health signal UDP can produce.
                let now = relay.now_ms();
                relay.pool.confirm_at(
                    session.target_index,
                    now,
                    session.trial.is_some_and(|end| end > Instant::now()),
                );
                if !quota.try_consume_at(len as u64, Direction::Download, clock::hour_at(now)) {
                    break;
                }
                session.last_active.store(now, Ordering::Relaxed);
                let result = relay.endpoint.send(peer, &storage[..len], stride).await;
                REPLY.with_borrow_mut(|buf| *buf = storage);
                if result.is_err() {
                    break;
                }
            }
        }
    }
}

/// Resolves once the pool's active target differs from `index`; pends
/// forever otherwise. Cancel-safe: it compares values, not change events.
async fn active_moved(rx: &mut watch::Receiver<usize>, pool: &TargetPool, session: &Session) {
    let index = session.target_index;
    let mut trial = session.trial;
    let mut initial = true;
    loop {
        let active = *rx.borrow_and_update();
        if pool.is_healthy(index) {
            trial = None;
        }
        if active != index
            && trial.is_none()
            && !(pool.is_healthy(index)
                && (initial || pool.options.keep_udp_sessions && active < index))
        {
            return;
        }
        initial = false;
        let changed = if let Some(end) = trial {
            let Ok(changed) = tokio::time::timeout_at(end, rx.changed()).await else {
                return;
            };
            changed
        } else {
            rx.changed().await
        };
        if changed.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Metering;
    use crate::quota::SavedUsage;
    use crate::runtime::never_stop;

    async fn tagged_echo(tag: &'static [u8]) -> String {
        limited_echo(tag, usize::MAX).await
    }

    async fn limited_echo(tag: &'static [u8], max_replies: usize) -> String {
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = socket.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            let mut buf = [0u8; 1500];
            for _ in 0..max_replies {
                let Ok((n, peer)) = socket.recv_from(&mut buf).await else {
                    continue;
                };
                let reply = [tag, &buf[..n]].concat();
                let _ = socket.send_to(&reply, peer).await;
            }
            std::future::pending::<()>().await;
        });
        addr
    }

    async fn forwarder(
        pool: Arc<TargetPool>,
        quota: Arc<UserQuota>,
        max_sessions: usize,
    ) -> SocketAddr {
        sharded_forwarder(pool, quota, max_sessions, 1, IDLE_TIMEOUT).await
    }

    async fn sharded_forwarder(
        pool: Arc<TargetPool>,
        quota: Arc<UserQuota>,
        max_sessions: usize,
        shards: usize,
        idle_timeout: Duration,
    ) -> SocketAddr {
        let endpoints = bind_shards("127.0.0.1:0".parse().unwrap(), shards).unwrap();
        let addr = endpoints[0].socket.local_addr().unwrap();
        tokio::spawn(serve_with_limit(
            endpoints,
            pool,
            quota,
            never_stop(),
            max_sessions,
            idle_timeout,
        ));
        addr
    }

    async fn client(forwarder: SocketAddr) -> UdpSocket {
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        socket.connect(forwarder).await.unwrap();
        socket
    }

    async fn recv(socket: &UdpSocket) -> Option<Vec<u8>> {
        let mut buf = [0u8; 1500];
        let n = timeout(Duration::from_millis(500), socket.recv(&mut buf))
            .await
            .ok()?
            .ok()?;
        Some(buf[..n].to_vec())
    }

    fn unlimited() -> Arc<UserQuota> {
        Arc::new(UserQuota::new(
            "a".into(),
            None,
            SavedUsage::default(),
            Metering::Max,
        ))
    }

    #[tokio::test]
    async fn forwards_and_counts_both_directions() {
        let quota = unlimited();
        let pool = TargetPool::new("a".into(), vec![tagged_echo(b"").await], None);
        let client = client(forwarder(pool, quota.clone(), MAX_SESSIONS).await).await;

        client.send(b"ping").await.unwrap();

        assert_eq!(recv(&client).await.as_deref(), Some(&b"ping"[..]));
        assert_eq!((quota.upload(), quota.download()), (4, 4));
    }

    fn test_relay(upstream: &UdpSocket, stop: watch::Receiver<()>) -> Arc<Relay> {
        let target = upstream.local_addr().unwrap().to_string();
        Arc::new(Relay {
            endpoint: bind_shards("127.0.0.1:0".parse().unwrap(), 1)
                .unwrap()
                .pop()
                .unwrap(),
            sessions: Mutex::default(),
            epoch: clock::epoch().into(),
            pool: TargetPool::new("a".into(), vec![target], None),
            quota: unlimited(),
            max_sessions: 2,
            idle_timeout: IDLE_TIMEOUT,
            stop,
        })
    }

    #[tokio::test]
    async fn stopped_rule_discards_packets_still_opening() {
        let upstream = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let (tx, stop) = watch::channel(());
        let relay = test_relay(&upstream, stop);
        let quota = relay.quota.clone();
        let mut meta = RecvMeta::default();
        meta.addr = "127.0.0.1:9000".parse().unwrap();
        meta.len = 1;
        relay.dispatch(&[IoSliceMut::new(&mut [1])], &[meta]);
        drop(tx);
        drop(relay);
        let mut buf = [0u8; 1];
        assert!(
            timeout(Duration::from_millis(100), upstream.recv_from(&mut buf))
                .await
                .is_err()
        );
        assert_eq!(quota.upload(), 0);
    }

    #[tokio::test]
    #[cfg(target_os = "linux")]
    async fn deferred_segments_keep_order_and_charge_once_without_blocking_other_peers() {
        let upstream = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let relay = test_relay(&upstream, never_stop());
        let dispatch = |port, payload: &mut [u8]| {
            let mut meta = RecvMeta::default();
            meta.addr = SocketAddr::from(([127, 0, 0, 1], port));
            meta.len = payload.len();
            meta.stride = 1;
            relay.dispatch(&[IoSliceMut::new(payload)], &[meta]);
        };
        for port in [9000, 9001] {
            dispatch(port, &mut [0]);
            assert_eq!(recv(&upstream).await, Some(vec![0]));
        }
        dispatch(9000, &mut [1; 65]);
        for i in 2..=33 {
            dispatch(9000, &mut [i]);
        }
        dispatch(9001, &mut [99]);
        assert_eq!(recv(&upstream).await, Some(vec![99]));
        for _ in 0..65 {
            assert_eq!(recv(&upstream).await, Some(vec![1]));
        }
        for i in 2..=32 {
            assert_eq!(recv(&upstream).await, Some(vec![i]));
        }
        assert_eq!(relay.quota.upload(), 99);
    }

    #[tokio::test]
    async fn reused_buffers_preserve_large_and_empty_datagrams() {
        let upstream = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let target = upstream.local_addr().unwrap().to_string();
        let pool = TargetPool::new("a".into(), vec![target], None);
        let quota = unlimited();
        let client = client(forwarder(pool, quota.clone(), MAX_SESSIONS).await).await;
        let mut buf = vec![0; RECV_BUF];
        for size in [4, 60000, 0, 9000, 1] {
            let payload = vec![size as u8; size];
            client.send(&payload).await.unwrap();
            let (n, peer) = timeout(Duration::from_secs(2), upstream.recv_from(&mut buf))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(&buf[..n], payload);
            upstream.send_to(&payload, peer).await.unwrap();
            let n = timeout(Duration::from_secs(2), client.recv(&mut buf))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(&buf[..n], payload);
        }
        assert_eq!((quota.upload(), quota.download()), (69005, 69005));
    }

    #[tokio::test]
    async fn sharded_listener_serves_every_client() {
        let quota = unlimited();
        let pool = TargetPool::new("a".into(), vec![tagged_echo(b"").await], None);
        let addr = sharded_forwarder(pool, quota.clone(), MAX_SESSIONS, 4, IDLE_TIMEOUT).await;
        let mut clients = Vec::new();
        for _ in 0..16 {
            clients.push(client(addr).await);
        }

        for (i, client) in clients.iter().enumerate() {
            let payload = [i as u8; 8];
            client.send(&payload).await.unwrap();
            assert_eq!(recv(client).await, Some(payload.to_vec()));
        }
        assert_eq!((quota.upload(), quota.download()), (128, 128));
    }

    #[tokio::test]
    async fn segmented_send_keeps_datagram_boundaries() {
        let quota = unlimited();
        let pool = TargetPool::new("a".into(), vec![tagged_echo(b"").await], None);
        let addr = forwarder(pool, quota.clone(), MAX_SESSIONS).await;
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        socket.connect(addr).await.unwrap();
        let sender = Endpoint::new(socket, true).unwrap();
        let data: Vec<u8> = (0..10u8).flat_map(|i| [i; 1000]).collect();

        sender.send(addr, &data, 1000).await.unwrap();

        let mut replies = Vec::new();
        while let Some(reply) = recv(&sender.socket).await {
            replies.push(reply);
            if replies.len() == 10 {
                break;
            }
        }
        replies.sort();
        let expected: Vec<Vec<u8>> = (0..10u8).map(|i| vec![i; 1000]).collect();
        assert_eq!(replies, expected);
        assert_eq!((quota.upload(), quota.download()), (10_000, 10_000));
    }

    #[tokio::test]
    async fn packets_queued_while_opening_arrive_in_order() {
        let pool = TargetPool::new("a".into(), vec![tagged_echo(b"").await], None);
        let client = client(forwarder(pool, unlimited(), MAX_SESSIONS).await).await;

        for i in 0..5u8 {
            client.send(&[i]).await.unwrap();
        }

        for i in 0..5u8 {
            assert_eq!(recv(&client).await, Some(vec![i]));
        }
    }

    #[tokio::test]
    async fn trial_recovers_primary_without_moving_existing_backup_sessions() {
        let options = crate::config::FallbackOptions {
            udp_trial: true,
            keep_udp_sessions: true,
            ..Default::default()
        };
        let pool = TargetPool::configured(
            "a".into(),
            vec![tagged_echo(b"a").await, tagged_echo(b"b").await],
            Some(Duration::from_millis(200)),
            options,
        );
        let addr = forwarder(pool.clone(), unlimited(), MAX_SESSIONS).await;
        pool.mark_down(0);
        let first = client(addr).await;
        first.send(b"1").await.unwrap();
        assert_eq!(recv(&first).await.as_deref(), Some(&b"b1"[..]));
        tokio::time::sleep(Duration::from_millis(250)).await;
        assert_eq!(pool.pick().0, 1);
        let trial = client(addr).await;
        trial.send(b"2").await.unwrap();
        assert_eq!(recv(&trial).await.as_deref(), Some(&b"a2"[..]));
        assert_eq!(pool.pick().0, 0);
        first.send(b"3").await.unwrap();
        assert_eq!(recv(&first).await.as_deref(), Some(&b"b3"[..]));
    }

    #[tokio::test]
    async fn failover_reopens_session_on_new_target() {
        let pool = TargetPool::new(
            "a".into(),
            vec![limited_echo(b"a", 1).await, tagged_echo(b"b").await],
            None,
        );
        let client = client(forwarder(pool.clone(), unlimited(), MAX_SESSIONS).await).await;
        client.send(b"1").await.unwrap();
        assert_eq!(recv(&client).await.as_deref(), Some(&b"a1"[..]));

        pool.mark_down(0);

        let mut reply = None;
        for _ in 0..20 {
            client.send(b"2").await.unwrap();
            reply = recv(&client).await;
            if reply.is_some() {
                break;
            }
        }
        assert_eq!(reply.as_deref(), Some(&b"b2"[..]));
    }

    #[tokio::test]
    #[cfg(target_os = "linux")]
    async fn refused_reply_switches_to_fallback() {
        let backup = tagged_echo(b"b").await;
        let closed = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let pool = TargetPool::new(
            "a".into(),
            vec![closed.local_addr().unwrap().to_string(), backup],
            None,
        );
        let client = client(forwarder(pool.clone(), unlimited(), MAX_SESSIONS).await).await;
        let mut active = pool.subscribe();
        drop(closed);
        client.send(b"1").await.unwrap();
        timeout(Duration::from_secs(2), active.changed())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(pool.pick().0, 1);
        client.send(b"2").await.unwrap();
        assert_eq!(recv(&client).await.as_deref(), Some(&b"b2"[..]));
    }

    #[tokio::test]
    async fn session_limit_drops_new_clients() {
        let pool = TargetPool::new("a".into(), vec![tagged_echo(b"").await], None);
        let addr = forwarder(pool, unlimited(), 1).await;
        let first = client(addr).await;
        first.send(b"x").await.unwrap();
        assert!(recv(&first).await.is_some());

        let second = client(addr).await;
        second.send(b"y").await.unwrap();
        assert!(recv(&second).await.is_none());

        first.send(b"z").await.unwrap();
        assert_eq!(recv(&first).await.as_deref(), Some(&b"z"[..]));
    }

    #[tokio::test]
    async fn idle_session_is_reclaimed() {
        let pool = TargetPool::new("a".into(), vec![tagged_echo(b"").await], None);
        let addr = sharded_forwarder(pool, unlimited(), 1, 1, Duration::from_millis(200)).await;
        let first = client(addr).await;
        first.send(b"x").await.unwrap();
        assert!(recv(&first).await.is_some());

        let second = client(addr).await;
        second.send(b"y").await.unwrap();
        assert!(recv(&second).await.is_none());

        second.send(b"z").await.unwrap();
        assert_eq!(recv(&second).await.as_deref(), Some(&b"z"[..]));
    }

    #[tokio::test]
    async fn client_traffic_keeps_session_open() {
        let pool = TargetPool::new("a".into(), vec![limited_echo(b"", 1).await], None);
        let addr = sharded_forwarder(pool, unlimited(), 1, 1, Duration::from_millis(300)).await;
        let first = client(addr).await;
        first.send(b"x").await.unwrap();
        assert!(recv(&first).await.is_some());

        for _ in 0..10 {
            first.send(b"x").await.unwrap();
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        let second = client(addr).await;
        second.send(b"y").await.unwrap();
        assert!(recv(&second).await.is_none());
    }

    #[tokio::test]
    async fn exhausted_quota_drops_packets() {
        let quota = Arc::new(UserQuota::new(
            "a".into(),
            Some(3),
            SavedUsage::default(),
            Metering::Max,
        ));
        let pool = TargetPool::new("a".into(), vec![tagged_echo(b"").await], None);
        let client = client(forwarder(pool, quota.clone(), MAX_SESSIONS).await).await;

        client.send(b"four").await.unwrap();
        assert!(recv(&client).await.is_none());
        assert!(quota.is_exhausted());

        client.send(b"more").await.unwrap();
        assert!(recv(&client).await.is_none());
        assert_eq!(quota.upload(), 4);
    }
}
