use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::{Semaphore, watch};
use tokio::task::JoinSet;
use tokio::time::{MissedTickBehavior, timeout};
use tracing::{info, warn};

use crate::quota::clock;
use crate::runtime::stopped;

pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const PROBE_CONCURRENCY: usize = 16;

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
    health_lock: Mutex<()>,
    active: watch::Sender<usize>,
    cooldown: Option<Duration>,
    /// Milliseconds since `epoch` of each target's last confirmed delivery;
    /// pool creation counts as the initial confirmation.
    confirmed: Vec<AtomicU64>,
}

impl TargetPool {
    pub fn new(user: String, targets: Vec<String>, cooldown: Option<Duration>) -> Arc<Self> {
        assert!(!targets.is_empty());
        let healthy = targets.iter().map(|_| AtomicBool::new(true)).collect();
        let (active, _) = watch::channel(0);
        let now = clock::now_ms();
        let confirmed = targets.iter().map(|_| AtomicU64::new(now)).collect();
        Arc::new(Self {
            user,
            targets: targets.into_iter().map(Into::into).collect(),
            healthy,
            health_lock: Mutex::new(()),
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

    pub fn mark_down(self: &Arc<Self>, i: usize) {
        {
            let _guard = self.health_lock.lock().unwrap();
            if !self.healthy[i].swap(false, Ordering::Relaxed) {
                return;
            }
            self.update_active();
        }
        if let Some(cooldown) = self.cooldown {
            let pool = self.clone();
            tokio::spawn(async move {
                tokio::time::sleep(cooldown).await;
                pool.mark_up(i);
            });
        }
    }

    pub fn mark_up(&self, i: usize) {
        if self.healthy[i].load(Ordering::Relaxed) {
            return;
        }
        let _guard = self.health_lock.lock().unwrap();
        if self.healthy[i].swap(true, Ordering::Relaxed) {
            return;
        }
        self.update_active();
    }

    /// Records a confirmed delivery to target `i` — real traffic reached it
    /// (TCP connect succeeded, UDP reply came back) or a probe did. This is
    /// the primary health signal; a fresh confirmation also exempts the
    /// target from probing.
    pub fn confirm(&self, i: usize) {
        self.confirm_at(i, clock::now_ms());
    }

    pub fn confirm_at(&self, i: usize, now: u64) {
        let last = self.confirmed[i].load(Ordering::Relaxed);
        if now > last {
            self.confirmed[i].fetch_max(now, Ordering::Relaxed);
        }
        self.mark_up(i);
    }

    /// Whether traffic can't vouch for target `i`: it is down (waiting for
    /// recovery) or hasn't had a confirmed delivery within `interval`.
    fn needs_probe(&self, i: usize, interval: Duration) -> bool {
        if !self.healthy[i].load(Ordering::Relaxed) {
            return true;
        }
        let elapsed = clock::now_ms().saturating_sub(self.confirmed[i].load(Ordering::Relaxed));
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
pub fn probe_permits() -> Arc<Semaphore> {
    Arc::new(Semaphore::new(PROBE_CONCURRENCY))
}

pub async fn probe(
    pool: Arc<TargetPool>,
    interval: Duration,
    permits: Arc<Semaphore>,
    stop: watch::Receiver<()>,
) {
    tokio::select! {
        _ = stopped(stop) => {}
        _ = probe_pool(pool, interval, permits) => {}
    }
}

async fn probe_pool(pool: Arc<TargetPool>, interval: Duration, permits: Arc<Semaphore>) {
    let mut ticker = tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        ticker.tick().await;
        let mut probes = JoinSet::new();
        for i in 0..pool.len() {
            if !pool.needs_probe(i, interval) {
                continue;
            }
            let pool = pool.clone();
            let permits = permits.clone();
            probes.spawn(async move {
                let Ok(_permit) = permits.acquire_owned().await else {
                    return;
                };
                match timeout(CONNECT_TIMEOUT, crate::dns::connect_tcp(&pool.targets[i])).await {
                    Ok(Ok(_)) => pool.confirm(i),
                    _ => pool.mark_down(i),
                }
            });
        }
        while probes.join_next().await.is_some() {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::never_stop;

    fn pool(cooldown: Option<Duration>) -> Arc<TargetPool> {
        TargetPool::new(
            "a".into(),
            vec!["p:1".into(), "f1:1".into(), "f2:1".into()],
            cooldown,
        )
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
