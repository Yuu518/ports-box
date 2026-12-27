use std::collections::HashMap;
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use tokio::sync::{Notify, Semaphore, watch};
use tokio::task::JoinSet;
use tokio::time::Instant;
use tracing::{info, warn};

use crate::config::FallbackOptions;
use crate::quota::clock;
use crate::runtime::stopped;

pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const PROBE_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Default)]
struct Health {
    version: u64,
    failures: u32,
    successes: u8,
    latency_ms: Option<u64>,
    last_error: Option<String>,
    next: Option<Instant>,
    recovered: Option<Instant>,
    flaps: u8,
    last_check: Option<Instant>,
    rejected: HashMap<SocketAddr, Instant>,
}

#[derive(Clone, Copy)]
pub struct Attempt {
    version: u64,
    confirmed: u64,
    start: Instant,
}

#[derive(serde::Serialize)]
pub struct HealthStatus {
    pub latency_ms: Option<u64>,
    pub last_success: Option<i64>,
    pub last_error: Option<String>,
    pub failures: u32,
    pub next_check_ms: Option<u64>,
}

pub fn unreachable(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::ConnectionRefused
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::HostUnreachable
            | io::ErrorKind::NetworkUnreachable
            | io::ErrorKind::TimedOut
    )
}

/// Prioritized targets for one rule, shared by its TCP and UDP sides.
///
/// The active target is the highest-priority healthy one; changes are
/// broadcast over a watch channel. Real traffic is the primary health
/// signal: a delivery confirmed by `confirm` marks the target up, a
/// connection failure marks it down. For rules with fallbacks, a shared
/// probe task backstops targets traffic cannot vouch for — downed ones
/// and ones without a recent confirmation — while UDP-only rules, which
/// cannot be probed, re-arm a downed target after `cooldown` instead.
pub struct TargetPool {
    user: String,
    targets: Vec<Arc<str>>,
    healthy: Vec<AtomicBool>,
    health_lock: Mutex<Vec<Health>>,
    wake: Vec<Notify>,
    switches: AtomicU64,
    pub options: FallbackOptions,
    pub retry: tokio::sync::Mutex<Option<Instant>>,
    active: watch::Sender<usize>,
    cooldown: Option<Duration>,
    created: u64,
    /// Milliseconds since `epoch` of each target's last confirmed delivery;
    /// pool creation counts as the initial confirmation.
    confirmed: Vec<AtomicU64>,
}

impl TargetPool {
    #[cfg(test)]
    pub fn new(user: String, targets: Vec<String>, cooldown: Option<Duration>) -> Arc<Self> {
        Self::configured(user, targets, cooldown, FallbackOptions::default())
    }

    pub fn configured(
        user: String,
        targets: Vec<String>,
        cooldown: Option<Duration>,
        options: FallbackOptions,
    ) -> Arc<Self> {
        assert!(!targets.is_empty());
        let healthy = targets.iter().map(|_| AtomicBool::new(true)).collect();
        let (active, _) = watch::channel(0);
        let confirmed = targets.iter().map(|_| AtomicU64::new(0)).collect();
        Arc::new(Self {
            user,
            wake: targets.iter().map(|_| Notify::new()).collect(),
            health_lock: Mutex::new(targets.iter().map(|_| Health::default()).collect()),
            switches: AtomicU64::new(0),
            retry: tokio::sync::Mutex::new(None),
            options,
            created: clock::now_ms(),
            targets: targets.into_iter().map(Into::into).collect(),
            healthy,
            active,
            cooldown,
            confirmed,
        })
    }

    pub fn len(&self) -> usize {
        self.targets.len()
    }

    /// The current active target: highest-priority healthy, or the primary
    /// when everything is down (keep hammering the front door).
    pub fn pick(&self) -> (usize, Arc<str>) {
        let i = *self.active.borrow();
        (i, self.targets[i].clone())
    }

    pub fn subscribe(&self) -> watch::Receiver<usize> {
        self.active.subscribe()
    }

    pub fn attempt(&self, i: usize) -> Attempt {
        Attempt {
            version: self.health_lock.lock().unwrap()[i].version,
            confirmed: self.confirmed[i].load(Ordering::Relaxed),
            start: Instant::now(),
        }
    }

    pub fn status(&self, i: usize) -> HealthStatus {
        let states = self.health_lock.lock().unwrap();
        let state = &states[i];
        let last = self.confirmed[i].load(Ordering::Relaxed);
        HealthStatus {
            latency_ms: state.latency_ms,
            last_success: last.checked_sub(1).map(|ms| {
                chrono::Utc::now().timestamp() - (clock::now_ms().saturating_sub(ms) / 1000) as i64
            }),
            last_error: state.last_error.clone(),
            failures: state.failures,
            next_check_ms: state
                .next
                .map(|t| t.saturating_duration_since(Instant::now()).as_millis() as u64),
        }
    }

    pub fn switches(&self) -> u64 {
        self.switches.load(Ordering::Relaxed)
    }

    pub fn all_down(&self) -> bool {
        self.healthy.iter().all(|h| !h.load(Ordering::Relaxed))
    }

    pub fn failed(self: &Arc<Self>, i: usize, attempt: Attempt, error: &io::Error) {
        if !unreachable(error) {
            return;
        }
        let mut states = self.health_lock.lock().unwrap();
        let state = &mut states[i];
        if state.version != attempt.version
            || self.confirmed[i].load(Ordering::Relaxed) != attempt.confirmed
        {
            return;
        }
        let now = Instant::now();
        let changed = self.healthy[i].swap(false, Ordering::Relaxed);
        if !changed && self.cooldown.is_some() && !self.options.udp_trial {
            return;
        }
        if changed {
            state.flaps = if state
                .recovered
                .is_some_and(|t| now.duration_since(t) < Duration::from_secs(30))
            {
                state.flaps.saturating_add(1).min(4)
            } else {
                0
            };
        }
        state.version += 1;
        state.last_check = Some(now);
        state.failures = state.failures.saturating_add(1);
        state.last_error = Some(error.to_string());
        state.successes = 0;
        if let Some(cooldown) = self.cooldown {
            let deadline = now + cooldown;
            state.next = Some(deadline);
            if !self.options.udp_trial {
                let version = state.version;
                let pool = Arc::downgrade(self);
                tokio::spawn(async move {
                    tokio::time::sleep_until(deadline).await;
                    if let Some(pool) = pool.upgrade() {
                        let mut states = pool.health_lock.lock().unwrap();
                        if states[i].version == version {
                            pool.restore(i, &mut states[i]);
                        }
                    }
                });
            }
        }
        if changed {
            self.update_active();
            if self.options.keep_udp_sessions || self.options.udp_trial {
                self.active.send_modify(|_| {});
            }
            if self.cooldown.is_none() {
                if self.all_down() {
                    for (state, wake) in states.iter_mut().zip(&self.wake) {
                        state.next = Some(now);
                        wake.notify_one();
                    }
                } else {
                    state.next = None;
                    self.wake[i].notify_one();
                }
            }
        }
    }

    fn restore(&self, i: usize, state: &mut Health) {
        state.version += 1;
        state.successes = 0;
        if !self.healthy[i].swap(true, Ordering::Relaxed) {
            state.next = None;
            state.recovered = Some(Instant::now());
            let already_active = *self.active.borrow() == i;
            self.update_active();
            if already_active {
                self.active.send_replace(i);
            }
        }
    }

    #[cfg(test)]
    pub fn mark_down(self: &Arc<Self>, i: usize) {
        self.failed(i, self.attempt(i), &io::ErrorKind::ConnectionRefused.into());
    }

    #[cfg(test)]
    pub fn mark_up(&self, i: usize) {
        self.restore(i, &mut self.health_lock.lock().unwrap()[i]);
    }

    pub fn udp_candidate(&self) -> (usize, Option<Instant>) {
        let active = self.pick().0;
        if self.options.udp_trial
            && let Some(cooldown) = self.cooldown
        {
            let mut states = self.health_lock.lock().unwrap();
            let now = Instant::now();
            let eligible = if self.all_down() {
                states.len()
            } else {
                active
            };
            for (i, state) in states.iter_mut().enumerate().take(eligible) {
                if !self.is_healthy(i) && state.next.is_some_and(|t| t <= now) {
                    state.next = Some(now + cooldown);
                    return (i, state.next);
                }
            }
        }
        (active, None)
    }

    pub fn udp_addresses(&self, i: usize, addresses: &mut Vec<SocketAddr>) {
        if addresses.len() < 2 {
            return;
        }
        let mut states = self.health_lock.lock().unwrap();
        let rejected = &mut states[i].rejected;
        let now = Instant::now();
        rejected.retain(|_, deadline| *deadline > now);
        if addresses.iter().all(|addr| rejected.contains_key(addr)) {
            rejected.clear();
        }
        addresses.retain(|addr| !rejected.contains_key(addr));
    }

    pub fn udp_failed(
        self: &Arc<Self>,
        i: usize,
        address: SocketAddr,
        alternatives: &[SocketAddr],
        sent: u64,
        error: &io::Error,
    ) {
        if !unreachable(error) {
            return;
        }
        let attempt = self.attempt(i);
        if attempt.confirmed > sent.saturating_add(1) {
            return;
        }
        if !alternatives.is_empty() {
            let mut states = self.health_lock.lock().unwrap();
            let rejected = &mut states[i].rejected;
            let now = Instant::now();
            rejected.retain(|_, deadline| *deadline > now);
            rejected.insert(
                address,
                now + self.cooldown.unwrap_or(Duration::from_secs(10)),
            );
            if alternatives.iter().any(|a| !rejected.contains_key(a)) {
                return;
            }
        }
        self.failed(i, attempt, error);
    }

    /// Records a confirmed delivery to target `i` — real traffic reached it
    /// (TCP connect succeeded, UDP reply came back) or a probe did. This is
    /// the primary health signal; a fresh confirmation also exempts the
    /// target from probing.
    #[cfg(test)]
    pub fn confirm(&self, i: usize) {
        self.connected(i, self.attempt(i));
    }

    pub fn connected(&self, i: usize, attempt: Attempt) {
        self.record_connection(i, attempt, attempt.start.elapsed());
    }

    fn record_connection(&self, i: usize, attempt: Attempt, elapsed: Duration) {
        let mut states = self.health_lock.lock().unwrap();
        let state = &mut states[i];
        if state.version != attempt.version {
            return;
        }
        state.latency_ms = Some(elapsed.as_millis() as u64);
        self.success(i, state, clock::now_ms());
    }

    fn success(&self, i: usize, state: &mut Health, now: u64) {
        state.last_check = Some(Instant::now());
        self.confirmed[i].fetch_max(now + 1, Ordering::Relaxed);
        state.failures = 0;
        state.successes = state.successes.saturating_add(1);
        let required = self
            .options
            .recovery_successes
            .map_or(if state.flaps > 0 { 2 } else { 1 }, |n| n.get());
        if self.is_healthy(i) || state.successes >= required || self.all_down() {
            self.restore(i, state);
        } else {
            state.version += 1;
        }
    }

    pub fn confirm_at(&self, i: usize, now: u64, trial: bool) {
        if self.is_healthy(i) {
            if now + 1 > self.confirmed[i].load(Ordering::Relaxed) {
                self.confirmed[i].fetch_max(now + 1, Ordering::Relaxed);
            }
        } else if trial || self.all_down() {
            self.success(i, &mut self.health_lock.lock().unwrap()[i], now);
        }
    }

    /// Whether traffic can't vouch for target `i`: it is down (waiting for
    /// recovery) or hasn't had a confirmed delivery within `interval`.
    fn needs_probe(&self, i: usize, interval: Duration) -> bool {
        if !self.healthy[i].load(Ordering::Relaxed) {
            return true;
        }
        let last = self.confirmed[i]
            .load(Ordering::Relaxed)
            .checked_sub(1)
            .unwrap_or(self.created);
        let elapsed = clock::now_ms().saturating_sub(last);
        elapsed >= interval.as_millis() as u64
    }

    pub fn targets(&self) -> &[Arc<str>] {
        &self.targets
    }

    pub fn is_healthy(&self, i: usize) -> bool {
        self.healthy[i].load(Ordering::Relaxed)
    }

    /// Recomputes the active index while holding the health lock, so
    /// concurrent flips serialize and the watch value never goes stale.
    fn update_active(&self) {
        let next = self
            .healthy
            .iter()
            .position(|h| h.load(Ordering::Relaxed))
            .unwrap_or(0);
        let prev = *self.active.borrow();
        if next == prev {
            return;
        }
        self.switches.fetch_add(1, Ordering::Relaxed);
        self.active.send_replace(next);
        if !self.healthy[next].load(Ordering::Relaxed) {
            warn!(
                user = %self.user,
                "all targets down, retrying primary {}",
                self.targets[next],
            );
        } else if next > prev {
            warn!(
                user = %self.user,
                "target {} down, switching to {}",
                self.targets[prev], self.targets[next],
            );
        } else {
            info!(
                user = %self.user,
                "target {} recovered, switching back from {}",
                self.targets[next], self.targets[prev],
            );
        }
    }
}

/// Backstop prober shared by every rule with fallbacks: when a pool's
/// interval elapses, TCP-connects to the targets its traffic cannot vouch
/// for — downed ones (so the active target recovers) and idle ones (so a
/// dead target is noticed even with nothing flowing).
struct Sample {
    start: Instant,
    finished: Instant,
    result: io::Result<()>,
}

type SharedProbe = tokio::sync::Mutex<Option<Sample>>;

pub struct Probes {
    permits: Semaphore,
    idle: Semaphore,
    targets: Mutex<HashMap<Arc<str>, Weak<SharedProbe>>>,
}

pub fn probe_permits() -> Arc<Probes> {
    let limit =
        std::thread::available_parallelism().map_or(16, |cpus| (cpus.get() * 4).clamp(16, 64));
    Arc::new(Probes {
        permits: Semaphore::new(limit),
        idle: Semaphore::new(limit * 3 / 4),
        targets: Mutex::default(),
    })
}

impl Probes {
    fn shared(&self, target: &Arc<str>) -> Arc<SharedProbe> {
        let mut targets = self.targets.lock().unwrap();
        if let Some(probe) = targets.get(target).and_then(Weak::upgrade) {
            return probe;
        }
        if targets.len() > 128 && targets.len().is_multiple_of(128) {
            targets.retain(|_, probe| probe.strong_count() != 0);
        }
        let probe = Arc::new(SharedProbe::default());
        targets.insert(target.clone(), Arc::downgrade(&probe));
        probe
    }

    async fn check(
        &self,
        pool: &Arc<TargetPool>,
        i: usize,
        interval: Duration,
        shared: &SharedProbe,
    ) {
        if !pool.needs_probe(i, interval) {
            return;
        }
        let mut cached = shared.lock().await;
        let _idle = if pool.is_healthy(i) {
            self.idle.acquire().await.ok()
        } else {
            None
        };
        let Ok(_permit) = self.permits.acquire().await else {
            return;
        };
        let attempt = pool.attempt(i);
        if !pool.needs_probe(i, interval) {
            return;
        }
        let window = interval.min(Duration::from_millis(250)) / 2;
        let previous = pool.health_lock.lock().unwrap()[i].last_check;
        if cached.as_ref().is_none_or(|sample| {
            sample.finished.elapsed() >= window || previous.is_some_and(|last| sample.start <= last)
        }) {
            let start = Instant::now();
            let result = crate::dns::connect_tcp(&pool.targets[i], PROBE_TIMEOUT)
                .await
                .map(drop);
            *cached = Some(Sample {
                start,
                finished: Instant::now(),
                result,
            });
        }
        let sample = cached.as_ref().unwrap();
        match &sample.result {
            Ok(()) => {
                pool.record_connection(i, attempt, sample.finished.duration_since(sample.start))
            }
            Err(error) => pool.failed(i, attempt, error),
        }
    }
}

pub async fn probe(
    pool: Arc<TargetPool>,
    interval: Duration,
    permits: Arc<Probes>,
    stop: watch::Receiver<()>,
) {
    let mut probes = JoinSet::new();
    for i in 0..pool.len() {
        let pool = pool.clone();
        let permits = permits.clone();
        probes.spawn(async move {
            let shared = permits.shared(&pool.targets[i]);
            let jitter = Duration::from_millis(
                pool.targets[i]
                    .bytes()
                    .fold(0u64, |h, byte| h.wrapping_mul(31).wrapping_add(byte.into()))
                    % (interval.as_millis() as u64 / 10 + 1).min(1001),
            );
            loop {
                let deadline = {
                    let mut states = pool.health_lock.lock().unwrap();
                    let state = &mut states[i];
                    let delay = if pool.is_healthy(i) {
                        interval.saturating_add(jitter)
                    } else {
                        let shift =
                            (state.failures.saturating_sub(1) + u32::from(state.flaps)).min(10);
                        Duration::from_secs(1 << shift).min(interval)
                    };
                    *state.next.get_or_insert_with(|| Instant::now() + delay)
                };
                tokio::select! {
                    _ = tokio::time::sleep_until(deadline) => {}
                    _ = pool.wake[i].notified() => continue,
                }
                pool.health_lock.lock().unwrap()[i].next = None;
                permits.check(&pool, i, interval, &shared).await;
            }
        });
    }
    tokio::select! {
        _ = stopped(stop) => {}
        _ = async { while probes.join_next().await.is_some() {} } => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::never_stop;
    use tokio::time::timeout;

    fn pool(cooldown: Option<Duration>) -> Arc<TargetPool> {
        TargetPool::new(
            "a".into(),
            vec!["p:1".into(), "f1:1".into(), "f2:1".into()],
            cooldown,
        )
    }

    #[tokio::test]
    async fn old_failures_do_not_override_success_or_restart_cooldown() {
        let pool = pool(None);
        let old = pool.attempt(0);
        pool.confirm(0);
        pool.failed(0, old, &io::ErrorKind::TimedOut.into());
        assert!(pool.is_healthy(0));
        let current = pool.attempt(0);
        pool.failed(0, current, &io::ErrorKind::AddrNotAvailable.into());
        assert_eq!(pool.pick().0, 0);
        pool.failed(0, current, &io::ErrorKind::ConnectionRefused.into());
        assert_eq!(pool.pick().0, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn obsolete_cooldown_cannot_restore_failed_target() {
        let pool = pool(Some(Duration::from_secs(10)));
        pool.mark_down(0);
        tokio::time::sleep(Duration::from_secs(6)).await;
        pool.confirm(0);
        pool.mark_down(0);
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(pool.pick().0, 1);
        tokio::time::sleep(Duration::from_secs(6)).await;
        assert_eq!(pool.pick().0, 0);
    }

    #[tokio::test]
    async fn recovery_requires_consecutive_successes() {
        let options = FallbackOptions {
            recovery_successes: std::num::NonZeroU8::new(2),
            ..Default::default()
        };
        let pool =
            TargetPool::configured("a".into(), vec!["a:1".into(), "b:1".into()], None, options);
        pool.mark_down(0);
        pool.confirm(0);
        assert_eq!(pool.pick().0, 1);
        pool.mark_down(0);
        pool.confirm(0);
        assert_eq!(pool.pick().0, 1);
        pool.confirm(0);
        assert_eq!(pool.pick().0, 0);
        assert_eq!(pool.switches(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn udp_trials_include_backups_when_all_targets_are_down() {
        let pool = TargetPool::configured(
            "a".into(),
            vec!["a:1".into(), "b:1".into()],
            Some(Duration::from_secs(5)),
            FallbackOptions {
                udp_trial: true,
                ..Default::default()
            },
        );
        pool.mark_down(0);
        pool.mark_down(1);
        tokio::time::sleep(Duration::from_secs(6)).await;
        assert_eq!(pool.udp_candidate().0, 0);
        assert_eq!(pool.udp_candidate().0, 1);
    }

    #[tokio::test]
    async fn failed_udp_address_leaves_other_addresses_eligible() {
        let pool = pool(None);
        let first = "127.0.0.1:1".parse().unwrap();
        let second = "127.0.0.2:1".parse().unwrap();
        let error = io::ErrorKind::ConnectionRefused.into();
        pool.udp_failed(0, first, &[second], 0, &error);
        let mut addresses = vec![first, second];
        pool.udp_addresses(0, &mut addresses);
        assert_eq!(addresses, [second]);
        assert_eq!(pool.pick().0, 0);
        pool.udp_failed(0, second, &[], 0, &error);
        assert_eq!(pool.pick().0, 1);
    }

    #[tokio::test]
    async fn shared_probes_recover_multiple_rules_with_one_connection() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target = listener.local_addr().unwrap().to_string();
        let permits = probe_permits();
        let a = TargetPool::new("a".into(), vec![target.clone()], None);
        let b = TargetPool::new("b".into(), vec![target], None);
        a.mark_down(0);
        b.mark_down(0);
        let interval = Duration::from_secs(10);
        let first = permits.shared(&a.targets[0]);
        let second = permits.shared(&b.targets[0]);
        tokio::join!(
            permits.check(&a, 0, interval, &first),
            permits.check(&b, 0, interval, &second)
        );
        assert!(a.is_healthy(0) && b.is_healthy(0));
        listener.accept().await.unwrap();
        assert!(
            timeout(Duration::from_millis(50), listener.accept())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn all_down_triggers_immediate_backup_check() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let pool = TargetPool::new(
            "a".into(),
            vec![
                "127.0.0.1:1".into(),
                listener.local_addr().unwrap().to_string(),
            ],
            None,
        );
        let mut active = pool.subscribe();
        let task = tokio::spawn(probe(
            pool.clone(),
            Duration::from_secs(60),
            probe_permits(),
            never_stop(),
        ));
        pool.mark_down(0);
        pool.mark_down(1);
        timeout(Duration::from_secs(2), active.wait_for(|&i| i == 1))
            .await
            .unwrap()
            .unwrap();
        assert!(pool.is_healthy(1));
        task.abort();
    }

    #[tokio::test]
    async fn failover_and_failback_follow_priority() {
        let pool = pool(None);
        assert_eq!(pool.pick().0, 0);

        pool.mark_down(0);
        assert_eq!(&*pool.pick().1, "f1:1");
        pool.mark_down(1);
        assert_eq!(&*pool.pick().1, "f2:1");

        // A lower-priority recovery doesn't move the active target back up.
        pool.mark_up(1);
        assert_eq!(&*pool.pick().1, "f1:1");
        // The primary recovering does.
        pool.mark_up(0);
        assert_eq!(&*pool.pick().1, "p:1");
    }

    #[tokio::test]
    async fn all_down_falls_back_to_primary() {
        let pool = pool(None);
        for i in 0..pool.len() {
            pool.mark_down(i);
        }
        assert_eq!(pool.pick().0, 0);
    }

    #[tokio::test]
    async fn watch_broadcasts_changes() {
        let pool = pool(None);
        let mut rx = pool.subscribe();
        pool.mark_down(0);
        rx.changed().await.unwrap();
        assert_eq!(*rx.borrow_and_update(), 1);
        // Marking an already-down target again doesn't re-notify.
        pool.mark_down(0);
        assert!(!rx.has_changed().unwrap());
    }

    #[tokio::test(start_paused = true)]
    async fn cooldown_rearms_downed_target() {
        let pool = pool(Some(Duration::from_secs(30)));
        pool.mark_down(0);
        assert_eq!(pool.pick().0, 1);
        tokio::time::sleep(Duration::from_secs(31)).await;
        assert_eq!(pool.pick().0, 0);
    }

    #[test]
    fn confirm_freshness_gates_probing() {
        let pool = pool(None);
        let interval = Duration::from_millis(50);
        // Pool creation counts as the initial confirmation.
        assert!(!pool.needs_probe(0, interval));
        std::thread::sleep(Duration::from_millis(60));
        assert!(pool.needs_probe(0, interval));
        pool.confirm(0);
        assert!(!pool.needs_probe(0, interval));
        // A downed target always needs probing, however fresh.
        pool.mark_down(0);
        assert!(pool.needs_probe(0, interval));
    }

    #[tokio::test]
    async fn probe_recovers_downed_target() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let primary = listener.local_addr().unwrap().to_string();
        let pool = TargetPool::new("a".into(), vec![primary, "127.0.0.1:1".into()], None);
        let mut rx = pool.subscribe();
        pool.mark_down(0);
        assert_eq!(pool.pick().0, 1);

        let probe = tokio::spawn(probe(
            pool.clone(),
            Duration::from_millis(50),
            probe_permits(),
            never_stop(),
        ));
        timeout(Duration::from_secs(5), async {
            while pool.pick().0 != 0 {
                rx.changed().await.unwrap();
            }
        })
        .await
        .unwrap();

        assert!(pool.is_healthy(0));
        probe.abort();
    }

    #[tokio::test]
    async fn probe_marks_idle_unreachable_target_down() {
        // No traffic ever confirms this dead target, so the prober is the
        // only thing that can notice it.
        let pool = TargetPool::new("a".into(), vec!["127.0.0.1:1".into()], None);
        let probe = tokio::spawn(probe(
            pool.clone(),
            Duration::from_millis(50),
            probe_permits(),
            never_stop(),
        ));
        timeout(Duration::from_secs(5), async {
            while pool.is_healthy(0) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        probe.abort();
    }

    #[tokio::test]
    async fn fresh_traffic_confirmation_skips_probe() {
        // The target is unreachable, but traffic keeps confirming it, so
        // the prober must leave it alone.
        let pool = TargetPool::new("a".into(), vec!["127.0.0.1:1".into()], None);
        let probe = tokio::spawn(probe(
            pool.clone(),
            Duration::from_millis(100),
            probe_permits(),
            never_stop(),
        ));
        for _ in 0..15 {
            pool.confirm(0);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(pool.is_healthy(0));
        probe.abort();
    }
}
