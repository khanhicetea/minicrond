//! Runtime profiles selected by `MINICROND_PROFILE`.
//!
//! `Profile::Default` preserves standalone-server defaults unchanged.
//! `Profile::Minimal` (`MINICROND_PROFILE=minimal`) optimizes per-instance
//! private RAM, OS thread / PID count, idle wakeups, warm-start fsyncs, and
//! bounded container shutdowns for high-density sidecar deployments where many
//! `minicrond` daemons share a single host.

use std::time::Duration;

/// Environment variable selecting the daemon runtime profile.
pub const PROFILE_ENV: &str = "MINICROND_PROFILE";

/// Runtime tuning profile for `minicrond`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Profile {
    /// Standalone host defaults (unchanged).
    #[default]
    Default,
    /// High-density per-container sidecar profile (`MINICROND_PROFILE=minimal`).
    Minimal,
}

impl Profile {
    /// Reads and validates `MINICROND_PROFILE` from the process environment.
    pub fn from_env() -> Result<Self, String> {
        let raw = std::env::var(PROFILE_ENV).ok();
        Self::parse(raw.as_deref())
    }

    /// Parses an optional profile string (`""`/`"default"` or `"minimal"`,
    /// ASCII case-insensitive). Unknown values fail fast.
    pub fn parse(raw: Option<&str>) -> Result<Self, String> {
        let Some(raw) = raw else {
            return Ok(Profile::Default);
        };
        let normalized = raw.trim().to_ascii_lowercase();
        match normalized.as_str() {
            "" | "default" => Ok(Profile::Default),
            "minimal" => Ok(Profile::Minimal),
            _ => Err(format!(
                "{PROFILE_ENV}: unknown profile {raw:?} (expected \"default\" or \"minimal\")"
            )),
        }
    }

    /// Reports whether the minimal profile is active.
    #[inline]
    pub const fn is_minimal(self) -> bool {
        matches!(self, Profile::Minimal)
    }

    /// Canonical lowercase profile name.
    pub const fn as_str(self) -> &'static str {
        match self {
            Profile::Default => "default",
            Profile::Minimal => "minimal",
        }
    }

    // ------------------------------------------------------------------------
    // Tokio runtime & thread sizing
    // ------------------------------------------------------------------------

    /// Forces Tokio's `current_thread` runtime regardless of visible CPUs.
    #[inline]
    pub const fn force_current_thread(self) -> bool {
        self.is_minimal()
    }

    #[inline]
    pub const fn main_max_blocking_threads(self, cpus: usize) -> usize {
        match self {
            Profile::Default => {
                if cpus <= 1 {
                    6
                } else {
                    8
                }
            }
            Profile::Minimal => 4,
        }
    }

    #[inline]
    pub const fn main_thread_keep_alive(self, cpus: usize) -> Duration {
        match self {
            Profile::Default => {
                if cpus <= 1 {
                    Duration::from_secs(10)
                } else {
                    Duration::from_secs(15)
                }
            }
            Profile::Minimal => Duration::from_secs(5),
        }
    }

    #[inline]
    pub const fn thread_stack_size(self) -> usize {
        match self {
            Profile::Default => 2 * 1024 * 1024,
            Profile::Minimal => 512 * 1024,
        }
    }

    #[inline]
    pub const fn logio_max_blocking_threads(self) -> usize {
        match self {
            Profile::Default => 8,
            Profile::Minimal => 4,
        }
    }

    // ------------------------------------------------------------------------
    // SQLite connection pool & page cache bounds
    // ------------------------------------------------------------------------

    /// Optional SQLite `PRAGMA cache_size` in KiB (emitted negated) for writer connections.
    #[inline]
    pub const fn sqlite_writer_cache_kib(self) -> Option<i64> {
        match self {
            Profile::Default => None,
            Profile::Minimal => Some(512),
        }
    }

    /// Optional SQLite `PRAGMA cache_size` in KiB (emitted negated) for reader connections.
    #[inline]
    pub const fn sqlite_reader_cache_kib(self) -> Option<i64> {
        match self {
            Profile::Default => None,
            Profile::Minimal => Some(256),
        }
    }

    /// Optional SQLite `PRAGMA wal_autocheckpoint` threshold in pages.
    #[inline]
    pub const fn sqlite_wal_autocheckpoint(self) -> Option<i64> {
        match self {
            Profile::Default => None,
            Profile::Minimal => Some(250),
        }
    }

    /// SQLite `PRAGMA journal_size_limit` in bytes.
    #[inline]
    pub const fn sqlite_journal_size_limit(self) -> i64 {
        match self {
            Profile::Default => 64 << 20,
            Profile::Minimal => 4 << 20,
        }
    }

    /// Prepared statement cache capacity per SQLite connection.
    #[inline]
    pub const fn sqlite_stmt_cache_capacity(self) -> usize {
        match self {
            Profile::Default => 64,
            Profile::Minimal => 24,
        }
    }

    /// Maximum connections per read-only `ReaderPool`.
    #[inline]
    pub const fn sqlite_reader_max_conns(self) -> usize {
        match self {
            Profile::Default => 4,
            Profile::Minimal => 2,
        }
    }

    /// Opens reader connections lazily on first read instead of eagerly at boot.
    #[inline]
    pub const fn sqlite_reader_lazy_open(self) -> bool {
        self.is_minimal()
    }

    /// Closes idle reader connections after this duration when `Some`.
    #[inline]
    pub const fn sqlite_reader_idle_timeout(self) -> Option<Duration> {
        match self {
            Profile::Default => None,
            Profile::Minimal => Some(Duration::from_secs(30)),
        }
    }

    /// Releases unused SQLite page-cache memory when writers go idle.
    #[inline]
    pub const fn sqlite_shrink_on_idle(self) -> bool {
        self.is_minimal()
    }

    // ------------------------------------------------------------------------
    // Log archive & sync threads
    // ------------------------------------------------------------------------

    /// Opens `minicrond-logs.db` lazily on first archive/read/prune instead of at boot.
    #[inline]
    pub const fn lazy_logdb(self) -> bool {
        self.is_minimal()
    }

    /// Maximum concurrent background archive workers.
    #[inline]
    pub const fn archive_workers(self) -> usize {
        match self {
            Profile::Default => 2,
            Profile::Minimal => 1,
        }
    }

    /// Spawns the single archiver worker on demand and exits it when idle.
    #[inline]
    pub const fn lazy_idle_archiver(self) -> bool {
        self.is_minimal()
    }

    /// Idle timeout after which the minimal archiver worker exits and releases
    /// pooled compressors / log-DB caches.
    #[inline]
    pub const fn archiver_idle_exit(self) -> Duration {
        Duration::from_secs(10)
    }

    /// Idle timeout after which `minicrond-log-sync` exits when no dirty writers
    /// or deferred seals remain (`None` keeps the thread parked).
    #[inline]
    pub const fn sync_timer_idle_exit(self) -> Option<Duration> {
        match self {
            Profile::Default => None,
            Profile::Minimal => Some(Duration::from_secs(10)),
        }
    }

    /// Cap on in-memory plain chunk images handed to the archiver.
    #[inline]
    pub const fn max_sealed_images(self) -> i64 {
        match self {
            Profile::Default => 8 << 20,
            Profile::Minimal => 1 << 20,
        }
    }

    // ------------------------------------------------------------------------
    // Config defaults (only applied when omitted in minicrond.toml)
    // ------------------------------------------------------------------------

    #[inline]
    pub const fn default_max_concurrent_runs(self) -> i64 {
        match self {
            Profile::Default => 32,
            Profile::Minimal => 8,
        }
    }

    #[inline]
    pub const fn default_shutdown_grace(self) -> i64 {
        match self {
            Profile::Default => 0,
            Profile::Minimal => 5,
        }
    }

    #[inline]
    pub const fn default_reads_slots(self) -> i64 {
        match self {
            Profile::Default => 4,
            Profile::Minimal => 2,
        }
    }

    #[inline]
    pub const fn default_reads_budget(self) -> i64 {
        match self {
            Profile::Default => 32,
            Profile::Minimal => 8,
        }
    }

    #[inline]
    pub const fn default_queue_max_items(self) -> i64 {
        match self {
            Profile::Default => 100,
            Profile::Minimal => 32,
        }
    }

    #[inline]
    pub const fn default_queue_max_per_job(self) -> i64 {
        match self {
            Profile::Default => 25,
            Profile::Minimal => 8,
        }
    }

    #[inline]
    pub const fn default_queue_max_pending_retries(self) -> i64 {
        match self {
            Profile::Default => 500,
            Profile::Minimal => 64,
        }
    }

    // ------------------------------------------------------------------------
    // Startup, scheduling, execution & shutdown tuning
    // ------------------------------------------------------------------------

    /// Uses Linux `timerfd(CLOCK_REALTIME, TFD_TIMER_ABSTIME | TFD_TIMER_CANCEL_ON_SET)`
    /// to sleep with zero periodic wakeups until the exact fire instant or clock step.
    #[inline]
    pub const fn use_realtime_timerfd(self) -> bool {
        self.is_minimal()
    }

    /// Skips `fsync` on the diagnostic PID write inside `minicrond.lock`
    /// (`flock` itself enforces mutual exclusion).
    #[inline]
    pub const fn skip_lock_fsync(self) -> bool {
        self.is_minimal()
    }

    /// Defers startup orphan/archive/retention/disk sweeps until after the
    /// Unix socket is listening and `/readyz` reports ready.
    #[inline]
    pub const fn defer_startup_sweeps(self) -> bool {
        self.is_minimal()
    }

    /// Snapshots filtered inherited process environment once at executor start
    /// instead of re-scanning `std::env::vars_os()` on every `env_base = "inherit"` spawn.
    #[inline]
    pub const fn cache_inherited_env(self) -> bool {
        self.is_minimal()
    }

    #[inline]
    pub const fn shutdown_budget(self) -> Duration {
        match self {
            Profile::Default => Duration::from_secs(45),
            Profile::Minimal => Duration::from_secs(7),
        }
    }

    #[inline]
    pub const fn executor_shutdown_budget(self) -> Duration {
        match self {
            Profile::Default => Duration::from_secs(15),
            // 500 ms past `default_shutdown_grace()` (5 s) so a worker killed
            // by SIGKILL at the grace boundary can be reaped and sealed cleanly
            // without tripping a spurious executor shutdown timeout.
            Profile::Minimal => Duration::from_millis(5500),
        }
    }

    #[inline]
    pub const fn stage_shutdown_cap(self) -> Duration {
        match self {
            Profile::Default => Duration::from_secs(5),
            Profile::Minimal => Duration::from_secs(1),
        }
    }

    #[inline]
    pub const fn maintenance_join_budget(self) -> Duration {
        match self {
            Profile::Default => Duration::from_secs(10),
            Profile::Minimal => Duration::from_secs(1),
        }
    }

    #[inline]
    pub const fn alert_drain_bounds(self) -> (Duration, Duration) {
        match self {
            Profile::Default => (Duration::from_secs(5), Duration::from_secs(20)),
            Profile::Minimal => (Duration::from_millis(500), Duration::from_millis(1500)),
        }
    }

    #[inline]
    pub const fn archiver_stop_bounds(self) -> (Duration, Duration) {
        match self {
            Profile::Default => (Duration::from_secs(2), Duration::from_secs(10)),
            Profile::Minimal => (Duration::from_millis(500), Duration::from_millis(1500)),
        }
    }

    #[inline]
    pub const fn archiver_stop_slack(self) -> Duration {
        match self {
            Profile::Default => Duration::from_secs(2),
            Profile::Minimal => Duration::from_millis(500),
        }
    }

    #[inline]
    pub const fn store_close_budget(self) -> Duration {
        match self {
            Profile::Default => Duration::from_secs(10),
            Profile::Minimal => Duration::from_millis(1500),
        }
    }

    #[inline]
    pub const fn runtime_shutdown_timeout(self) -> Duration {
        match self {
            Profile::Default => Duration::from_secs(1),
            Profile::Minimal => Duration::from_millis(500),
        }
    }

    /// Returns freed allocator pages to the OS after idle cache/pool cleanup
    /// under `Profile::Minimal` (glibc `malloc_trim(0)` on Linux). Never called
    /// on hot paths — only when idle readers, archiver, or meta-writer retire.
    pub fn maybe_trim_allocator(self) {
        if !self.is_minimal() {
            return;
        }
        #[cfg(all(target_os = "linux", target_env = "gnu"))]
        {
            extern "C" {
                fn malloc_trim(pad: libc::size_t) -> libc::c_int;
            }
            // SAFETY: `malloc_trim(0)` is thread-safe in glibc and releases
            // free top/arena pages back to the kernel without invalidating live
            // allocations.
            let _ = unsafe { malloc_trim(0) };
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_accepts_default_minimal_and_rejects_unknown() {
        assert_eq!(Profile::parse(None).unwrap(), Profile::Default);
        assert_eq!(Profile::parse(Some("")).unwrap(), Profile::Default);
        assert_eq!(Profile::parse(Some("   ")).unwrap(), Profile::Default);
        assert_eq!(Profile::parse(Some("default")).unwrap(), Profile::Default);
        assert_eq!(Profile::parse(Some("DEFAULT")).unwrap(), Profile::Default);
        assert_eq!(Profile::parse(Some("minimal")).unwrap(), Profile::Minimal);
        assert_eq!(Profile::parse(Some(" MINIMAL ")).unwrap(), Profile::Minimal);

        let err = Profile::parse(Some("bento")).unwrap_err();
        assert!(err.contains(PROFILE_ENV));
        assert!(err.contains("minimal"));
    }

    #[test]
    fn minimal_shutdown_budgets_fit_inside_eight_seconds() {
        let p = Profile::Minimal;
        assert!(p.shutdown_budget() < Duration::from_secs(8));
        assert!(p.executor_shutdown_budget() < p.shutdown_budget());
        assert_eq!(p.default_shutdown_grace(), 5);
    }
}
