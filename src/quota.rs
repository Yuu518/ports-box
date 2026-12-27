use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU8, AtomicU64, Ordering};

use tokio::sync::watch;

use crate::config::Metering;

#[derive(Debug, Clone, Copy)]
pub enum Direction {
    Upload,
    Download,
}

/// Local wall-clock time used for billing-period boundaries.
pub(crate) mod clock {
    use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
    use std::sync::{Once, OnceLock};
    use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

    /// Local-timezone offset in seconds, cached so the hot path never asks
    /// the OS for it. Refreshed at startup and on every hourly settlement,
    /// which bounds DST drift to a single transition hour.
    static TZ_OFFSET_SECS: AtomicI64 = AtomicI64::new(0);
    static INIT: Once = Once::new();
    static EPOCH: OnceLock<Instant> = OnceLock::new();
    static HOUR: AtomicI64 = AtomicI64::new(0);
    static VALID_UNTIL: AtomicU64 = AtomicU64::new(0);

    pub(crate) fn epoch() -> Instant {
        *EPOCH.get_or_init(Instant::now)
    }

    pub(crate) fn now_ms() -> u64 {
        epoch().elapsed().as_millis() as u64
    }

    pub(crate) fn hour_at(ms: u64) -> i64 {
        if ms < VALID_UNTIL.load(Ordering::Acquire) {
            HOUR.load(Ordering::Relaxed)
        } else {
            current_hour_id()
        }
    }

    pub(crate) async fn run() {
        loop {
            let start = now_ms();
            INIT.call_once(refresh_offset);
            let unix = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default();
            let local = unix.as_secs() as i64 + TZ_OFFSET_SECS.load(Ordering::Relaxed);
            let left = (3600 - local.rem_euclid(3600)) as u64 * 1000 - unix.subsec_millis() as u64;
            HOUR.store(local.div_euclid(3600), Ordering::Relaxed);
            VALID_UNTIL.store(start + left.min(2000) - 1, Ordering::Release);
            tokio::time::sleep(Duration::from_millis(left.min(1000))).await;
        }
    }

    pub(super) fn refresh_offset() {
        let offset = chrono::Local::now().offset().local_minus_utc();
        TZ_OFFSET_SECS.store(offset as i64, Ordering::Relaxed);
    }

    fn local_now() -> i64 {
        let unix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64;
        INIT.call_once(refresh_offset);
        unix + TZ_OFFSET_SECS.load(Ordering::Relaxed)
    }

    /// Hour number of the local wall clock since the epoch; the billing
    /// bucket key.
    pub(crate) fn current_hour_id() -> i64 {
        local_now().div_euclid(3600)
    }

    /// Seconds until the next local hour boundary (at least 1).
    pub(crate) fn secs_until_next_hour() -> u64 {
        (3600 - local_now().rem_euclid(3600)).max(1) as u64
    }
}

/// Point-in-time snapshot of every persisted counter, shared between the
/// in-memory quota and the SQLite state file.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SavedUsage {
    pub upload: u64,
    pub download: u64,
    pub settled: u64,
    pub hour_upload: u64,
    pub hour_download: u64,
    pub hour_id: i64,
}

const NO_LIMIT: u64 = u64::MAX;

#[repr(align(64))]
struct Counters {
    /// Lifetime totals, reported raw by the /sub endpoint.
    total: AtomicU64,
    /// Bytes moved during the hour identified by `bucket_hour`.
    hour: AtomicU64,
}

impl Counters {
    fn new(total: u64, hour: u64) -> Self {
        Self {
            total: AtomicU64::new(total),
            hour: AtomicU64::new(hour),
        }
    }
}

/// Per-user traffic quota, shared by every rule of that user.
///
/// Billing follows the carrier model: each local wall-clock hour is one
/// billing period, charged the larger of its two directions (入出取大);
/// `used()` is the sum over settled hours plus the current hour's max.
///
/// The hot path only touches relaxed atomics; the hourly rollover takes
/// `settle_lock` at most once per user per hour. The `exhausted` watch
/// channel broadcasts to all live connections the moment the quota runs
/// out.
pub struct UserQuota {
    pub name: String,
    /// `NO_LIMIT` means unlimited: usage is still tracked, never enforced.
    limit: AtomicU64,
    upload: Counters,
    download: Counters,
    /// Sum of max(upload, download) over all completed hours.
    settled: AtomicU64,
    bucket_hour: AtomicI64,
    metering: AtomicU8,
    /// Serializes rollover and snapshotting; never held across an await.
    settle_lock: Mutex<()>,
    exhausted_flag: AtomicBool,
    exhausted: watch::Sender<bool>,
}

fn metering_code(metering: Metering) -> u8 {
    match metering {
        Metering::Max => 0,
        Metering::Sum => 1,
        Metering::Download => 2,
    }
}

fn metering_from(code: u8) -> Metering {
    match code {
        1 => Metering::Sum,
        2 => Metering::Download,
        _ => Metering::Max,
    }
}

impl UserQuota {
    pub fn new(name: String, limit: Option<u64>, saved: SavedUsage, metering: Metering) -> Self {
        Self::new_metered_at(name, limit, saved, metering, clock::current_hour_id())
    }

    /// `new` with the hour injected; pub(crate) so tests control time.
    #[cfg(test)]
    pub(crate) fn new_at(
        name: String,
        limit: Option<u64>,
        saved: SavedUsage,
        now_hour: i64,
    ) -> Self {
        Self::new_metered_at(name, limit, saved, Metering::Max, now_hour)
    }

    pub(crate) fn new_metered_at(
        name: String,
        limit: Option<u64>,
        saved: SavedUsage,
        metering: Metering,
        now_hour: i64,
    ) -> Self {
        // A snapshot from an earlier hour settles before use; one from the
        // current hour resumes its bucket so a quick restart loses nothing.
        let (settled, hour_up, hour_down) = if saved.hour_id == now_hour {
            (saved.settled, saved.hour_upload, saved.hour_download)
        } else {
            (
                saved.settled + metering.bill(saved.hour_upload, saved.hour_download),
                0,
                0,
            )
        };
        let used = settled + metering.bill(hour_up, hour_down);
        let exhausted_now = limit.is_some_and(|l| used >= l);
        let (exhausted, _) = watch::channel(exhausted_now);
        Self {
            name,
            limit: AtomicU64::new(limit.unwrap_or(NO_LIMIT)),
            upload: Counters::new(saved.upload, hour_up),
            download: Counters::new(saved.download, hour_down),
            settled: AtomicU64::new(settled),
            bucket_hour: AtomicI64::new(now_hour),
            metering: AtomicU8::new(metering_code(metering)),
            settle_lock: Mutex::new(()),
            exhausted_flag: AtomicBool::new(exhausted_now),
            exhausted,
        }
    }

    /// Records `n` transferred bytes. Returns `false` if the quota is (now)
    /// exhausted, in which case all of this user's traffic must stop.
    pub fn try_consume(&self, n: u64, direction: Direction) -> bool {
        self.try_consume_at(n, direction, clock::hour_at(clock::now_ms()))
    }

    /// `try_consume` with the hour injected; pub(crate) so tests control
    /// time.
    pub(crate) fn try_consume_at(&self, n: u64, direction: Direction, now_hour: i64) -> bool {
        if self.is_exhausted() {
            return false;
        }
        self.roll_over_at(now_hour);
        let counters = match direction {
            Direction::Upload => &self.upload,
            Direction::Download => &self.download,
        };
        counters.total.fetch_add(n, Ordering::Relaxed);
        counters.hour.fetch_add(n, Ordering::SeqCst);
        if let Some(limit) = self.limit()
            && self.used() >= limit
        {
            let _guard = self.settle_lock.lock().unwrap();
            return !self.refresh_exhaustion();
        }
        true
    }

    pub(crate) fn roll_over_at(&self, now_hour: i64) {
        if self.bucket_hour.load(Ordering::Relaxed) != now_hour {
            self.settle_to(now_hour);
        }
    }

    /// Folds the finished hour's bucket into `settled`. `used()` reads the
    /// same value before and after, so correctness never depends on how
    /// promptly the rollover happens.
    fn settle_to(&self, now_hour: i64) {
        let _guard = self.settle_lock.lock().unwrap();
        let current = self.bucket_hour.load(Ordering::Relaxed);
        if current == now_hour || (now_hour < current && clock::current_hour_id() != now_hour) {
            return; // another task already rolled over
        }
        // Empty the buckets before bumping `settled` so a `used()` that
        // sees the new sum (Acquire) cannot also see the old buckets and
        // double-count. Writes racing with the swaps migrate at most one
        // buffer into the new hour; bytes are never lost.
        let up = self.upload.hour.swap(0, Ordering::Relaxed);
        let down = self.download.hour.swap(0, Ordering::Relaxed);
        self.settled
            .fetch_add(self.metering().bill(up, down), Ordering::Release);
        self.bucket_hour.store(now_hour, Ordering::Relaxed);
        clock::refresh_offset();
    }

    pub fn limit(&self) -> Option<u64> {
        Some(self.limit.load(Ordering::SeqCst)).filter(|&l| l != NO_LIMIT)
    }

    pub fn metering(&self) -> Metering {
        metering_from(self.metering.load(Ordering::SeqCst))
    }

    pub fn set_metering(&self, metering: Metering) {
        let _guard = self.settle_lock.lock().unwrap();
        self.metering
            .store(metering_code(metering), Ordering::SeqCst);
        self.refresh_exhaustion();
    }

    pub fn set_limit(&self, limit: Option<u64>) {
        let _guard = self.settle_lock.lock().unwrap();
        self.limit
            .store(limit.unwrap_or(NO_LIMIT), Ordering::SeqCst);
        self.refresh_exhaustion();
    }

    fn refresh_exhaustion(&self) -> bool {
        let exhausted = self.limit().is_some_and(|l| self.used() >= l);
        self.exhausted_flag.store(exhausted, Ordering::Relaxed);
        self.exhausted.send_if_modified(|current| {
            let changed = *current != exhausted;
            *current = exhausted;
            changed
        });
        exhausted
    }

    pub fn is_exhausted(&self) -> bool {
        self.exhausted_flag.load(Ordering::Relaxed)
    }

    pub fn subscribe(&self) -> watch::Receiver<bool> {
        self.exhausted.subscribe()
    }

    pub fn upload(&self) -> u64 {
        self.upload.total.load(Ordering::Relaxed)
    }

    pub fn download(&self) -> u64 {
        self.download.total.load(Ordering::Relaxed)
    }

    pub fn hour_used(&self) -> u64 {
        self.metering().bill(
            self.upload.hour.load(Ordering::SeqCst),
            self.download.hour.load(Ordering::SeqCst),
        )
    }

    /// Billed usage: every settled hour's larger direction summed, plus
    /// the current hour's (入出取大 per billing period).
    pub fn used(&self) -> u64 {
        // Acquire pairs with the Release in `settle_to`: seeing the
        // post-rollover sum implies the buckets read next are already
        // empty, so an hour is never counted twice.
        self.settled.load(Ordering::Acquire) + self.hour_used()
    }

    /// Remaining bytes before the limit; `None` when unlimited.
    pub fn remaining(&self) -> Option<u64> {
        self.limit().map(|l| l.saturating_sub(self.used()))
    }

    /// Consistent snapshot for persistence. Holding `settle_lock` keeps a
    /// concurrent rollover from splitting the bucket across two hours,
    /// which a crash restore would then double-count.
    pub fn snapshot(&self) -> SavedUsage {
        let _guard = self.settle_lock.lock().unwrap();
        SavedUsage {
            upload: self.upload(),
            download: self.download(),
            settled: self.settled.load(Ordering::Acquire),
            hour_upload: self.upload.hour.load(Ordering::Relaxed),
            hour_download: self.download.hour.load(Ordering::Relaxed),
            hour_id: self.bucket_hour.load(Ordering::Relaxed),
        }
    }
}

/// Resolves once the user's quota is exhausted; pends forever otherwise.
pub async fn exhausted(mut rx: watch::Receiver<bool>) {
    loop {
        if *rx.borrow_and_update() {
            return;
        }
        if rx.changed().await.is_err() {
            // Sender dropped (shutdown); pend forever and let siblings win.
            std::future::pending::<()>().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Arbitrary but fixed hour id so tests never straddle a real boundary.
    const H: i64 = 500_000;

    fn quota(limit: Option<u64>) -> UserQuota {
        UserQuota::new_at("a".into(), limit, SavedUsage::default(), H)
    }

    #[test]
    fn usage_is_max_of_directions() {
        let quota = quota(Some(100));
        assert!(quota.try_consume_at(60, Direction::Upload, H));
        // Download up to the upload level doesn't add billed usage.
        assert!(quota.try_consume_at(60, Direction::Download, H));
        assert_eq!(quota.used(), 60);
        assert_eq!(quota.remaining(), Some(40));
    }

    #[test]
    fn consume_until_exhausted() {
        let quota = quota(Some(100));
        assert!(quota.try_consume_at(60, Direction::Download, H));
        assert!(!quota.is_exhausted());
        // Download reaches the limit: exhausted, upload level irrelevant.
        assert!(!quota.try_consume_at(40, Direction::Download, H));
        assert!(quota.is_exhausted());
        assert_eq!(quota.used(), 100);
        assert_eq!(quota.remaining(), Some(0));
        // Once exhausted nothing more is counted.
        assert!(!quota.try_consume_at(1, Direction::Upload, H));
        assert_eq!(quota.used(), 100);
    }

    #[test]
    fn starts_exhausted_when_restored_over_limit() {
        let saved = SavedUsage {
            upload: 120,
            download: 30,
            settled: 120,
            ..Default::default()
        };
        let quota = UserQuota::new_at("a".into(), Some(100), saved, H);
        assert!(quota.is_exhausted());
        assert_eq!(quota.remaining(), Some(0));
    }

    #[test]
    fn raised_limit_reenables() {
        // Simulates a config edit + restart: same usage, bigger limit.
        let saved = SavedUsage {
            upload: 80,
            download: 30,
            settled: 80,
            ..Default::default()
        };
        let quota = UserQuota::new_at("a".into(), Some(200), saved, H);
        assert!(!quota.is_exhausted());
        assert!(quota.try_consume_at(10, Direction::Upload, H));
        assert_eq!(quota.used(), 90);
        assert_eq!(quota.remaining(), Some(110));
    }

    #[test]
    fn unlimited_tracks_but_never_exhausts() {
        let saved = SavedUsage {
            upload: u64::MAX / 2,
            settled: u64::MAX / 2,
            ..Default::default()
        };
        let quota = UserQuota::new_at("a".into(), None, saved, H);
        assert!(!quota.is_exhausted());
        assert!(quota.try_consume_at(1 << 40, Direction::Download, H));
        assert!(!quota.is_exhausted());
        assert_eq!(quota.used(), u64::MAX / 2 + (1 << 40));
        assert_eq!(quota.remaining(), None);
    }

    #[test]
    fn rollover_settles_hourly_max() {
        let quota = quota(None);
        assert!(quota.try_consume_at(60, Direction::Upload, H));
        assert!(quota.try_consume_at(40, Direction::Download, H));
        assert_eq!(quota.used(), 60);
        // Next hour: the previous bucket settles at its max, the new one
        // accumulates independently.
        assert!(quota.try_consume_at(10, Direction::Upload, H + 1));
        assert!(quota.try_consume_at(30, Direction::Download, H + 1));
        assert_eq!(quota.hour_used(), 30);
        assert_eq!(quota.used(), 90); // 60 settled + 30 current
        // Lifetime totals are unaffected by settlement.
        assert_eq!((quota.upload(), quota.download()), (70, 70));
    }

    #[test]
    fn delayed_batch_does_not_reopen_a_settled_hour() {
        let quota = quota(None);
        quota.try_consume_at(50, Direction::Upload, H + 1);
        quota.try_consume_at(20, Direction::Download, H);
        quota.try_consume_at(30, Direction::Download, H + 1);
        assert_eq!(quota.used(), 50);
        assert_eq!(quota.hour_used(), 50);
    }

    #[test]
    fn raising_limit_while_consuming_keeps_notifications_consistent() {
        let quota = quota(None);
        let barrier = std::sync::Barrier::new(2);
        let rx = quota.subscribe();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                for _ in 0..1000 {
                    barrier.wait();
                    quota.try_consume_at(1, Direction::Upload, H);
                    barrier.wait();
                }
            });
            let mut consistent = true;
            for _ in 0..1000 {
                quota.set_limit(Some(quota.used() + 1));
                barrier.wait();
                quota.set_limit(None);
                barrier.wait();
                consistent &= !quota.is_exhausted() && !*rx.borrow();
            }
            assert!(consistent);
        });
    }

    #[test]
    fn rollover_never_decreases_used() {
        let quota = quota(Some(100));
        assert!(quota.try_consume_at(70, Direction::Download, H));
        let before = quota.used();
        // A zero-byte consume in the next hour forces the rollover.
        assert!(quota.try_consume_at(0, Direction::Upload, H + 1));
        assert_eq!(quota.used(), before);
        assert_eq!(quota.hour_used(), 0);
        // Exhaustion carries across hours: settled only ever grows.
        assert!(!quota.try_consume_at(30, Direction::Upload, H + 1));
        assert!(quota.is_exhausted());
        assert!(!quota.try_consume_at(1, Direction::Upload, H + 2));
    }

    #[test]
    fn roll_over_without_traffic_resets_hour() {
        let quota = quota(Some(1000));
        assert!(quota.try_consume_at(70, Direction::Upload, H));
        quota.roll_over_at(H);
        assert_eq!(quota.hour_used(), 70);
        quota.roll_over_at(H + 1);
        assert_eq!(quota.hour_used(), 0);
        assert_eq!(quota.used(), 70);
    }

    #[test]
    fn restore_same_hour_resumes_bucket() {
        let saved = SavedUsage {
            upload: 100,
            download: 40,
            settled: 60,
            hour_upload: 40,
            hour_download: 20,
            hour_id: H,
        };
        let quota = UserQuota::new_at("a".into(), Some(1000), saved, H);
        assert_eq!(quota.used(), 100); // 60 settled + max(40, 20)
        assert_eq!(quota.hour_used(), 40);
        assert_eq!(quota.snapshot(), saved);
    }

    #[test]
    fn restore_cross_hour_settles() {
        let saved = SavedUsage {
            upload: 100,
            download: 40,
            settled: 60,
            hour_upload: 40,
            hour_download: 20,
            hour_id: H - 3,
        };
        let quota = UserQuota::new_at("a".into(), Some(1000), saved, H);
        assert_eq!(quota.used(), 100); // identical value, now fully settled
        assert_eq!(quota.hour_used(), 0);
        assert_eq!(quota.snapshot().hour_id, H);
    }

    #[test]
    fn set_limit_lifts_and_imposes_exhaustion() {
        let quota = quota(Some(100));
        assert!(!quota.try_consume_at(100, Direction::Upload, H));
        assert!(quota.is_exhausted());

        quota.set_limit(Some(150));
        assert!(!quota.is_exhausted());
        assert_eq!(quota.limit(), Some(150));
        assert!(quota.try_consume_at(10, Direction::Upload, H));
        assert_eq!(quota.remaining(), Some(40));

        quota.set_limit(Some(50));
        assert!(quota.is_exhausted());

        quota.set_limit(None);
        assert!(!quota.is_exhausted());
        assert_eq!(quota.limit(), None);
        assert_eq!(quota.remaining(), None);
        assert!(quota.try_consume_at(1 << 30, Direction::Download, H));
    }

    #[test]
    fn metering_shapes_hourly_and_settled_usage() {
        let quota =
            UserQuota::new_metered_at("a".into(), None, SavedUsage::default(), Metering::Sum, H);
        assert!(quota.try_consume_at(60, Direction::Upload, H));
        assert!(quota.try_consume_at(40, Direction::Download, H));
        assert_eq!(quota.hour_used(), 100);
        assert!(quota.try_consume_at(5, Direction::Upload, H + 1));
        assert_eq!(quota.used(), 105);

        quota.set_metering(Metering::Download);
        assert_eq!(quota.hour_used(), 0);
        assert!(quota.try_consume_at(7, Direction::Download, H + 2));
        assert_eq!(quota.used(), 107);
    }

    #[test]
    fn restore_settles_with_metering() {
        let saved = SavedUsage {
            upload: 40,
            download: 20,
            settled: 0,
            hour_upload: 40,
            hour_download: 20,
            hour_id: H - 1,
        };
        let quota = UserQuota::new_metered_at("a".into(), None, saved, Metering::Download, H);
        assert_eq!(quota.used(), 20);
    }

    #[test]
    fn metering_change_reevaluates_exhaustion() {
        let quota = UserQuota::new_metered_at(
            "a".into(),
            Some(100),
            SavedUsage::default(),
            Metering::Max,
            H,
        );
        assert!(quota.try_consume_at(60, Direction::Upload, H));
        assert!(quota.try_consume_at(60, Direction::Download, H));
        assert!(!quota.is_exhausted());

        quota.set_metering(Metering::Sum);

        assert!(quota.is_exhausted());
    }

    #[tokio::test]
    async fn exhausted_future_resolves() {
        let quota = UserQuota::new("a".into(), Some(10), SavedUsage::default(), Metering::Max);
        let rx = quota.subscribe();
        let waiter = tokio::spawn(exhausted(rx));
        assert!(!waiter.is_finished());
        quota.try_consume(20, Direction::Upload);
        tokio::time::timeout(std::time::Duration::from_secs(1), waiter)
            .await
            .expect("exhausted future should resolve")
            .unwrap();
    }
}
