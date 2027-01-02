//! Strict TOML configuration, validation, defaults merging, and import/export.
//!
//! Ported from Go's `internal/config/config.go` and the restart-required diff /
//! TOML export helpers in `internal/daemon/daemon.go` and `internal/api/api.go`.

use std::collections::{BTreeMap, HashSet};
use std::ffi::CString;
use std::net::IpAddr;
use std::path::Path;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::cron;
use crate::model::{self, Definition, KIND_JOB, KIND_WORKER, SOURCE_CONFIG};
use crate::profile::Profile;
use crate::trustedpath;

/// Default filesystem free-space headroom (in MiB) kept when `logs.disk_min_free`
/// is omitted: room for the archive WAL, a compaction, and a few busy runs.
pub const DEFAULT_DISK_MIN_FREE_MIB: i64 = 512;

/// Largest accepted `logs.db_max_size`, `logs.disk_budget`, `logs.disk_min_free`,
/// and `logs.quarantine_max_size` (1 PiB in MiB), small enough that shifting to
/// bytes cannot overflow `i64`.
pub const MAX_DB_MAX_SIZE_MIB: i64 = 1 << 30;

const NS_PER_SECOND: i64 = 1_000_000_000;
const NS_PER_MINUTE: i64 = 60 * NS_PER_SECOND;
const NS_PER_DAY: i64 = 24 * 60 * NS_PER_MINUTE;

fn is_zero_i64(v: &i64) -> bool {
    *v == 0
}

fn is_false(v: &bool) -> bool {
    !*v
}

fn is_opt_vec_empty<T>(v: &Option<Vec<T>>) -> bool {
    v.as_ref().is_none_or(Vec::is_empty)
}

fn is_opt_map_empty<K, V>(v: &Option<BTreeMap<K, V>>) -> bool {
    v.as_ref().is_none_or(BTreeMap::is_empty)
}

fn deserialize_null_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    T: Default + Deserialize<'de>,
    D: Deserializer<'de>,
{
    let opt = Option::<T>::deserialize(deserializer)?;
    Ok(opt.unwrap_or_default())
}

fn mebibytes(v: i64) -> i64 {
    if v <= 0 {
        return 0;
    }
    if v > (i64::MAX >> 20) {
        return i64::MAX;
    }
    v << 20
}

fn or_str(dst: &mut String, fallback: &str) {
    if dst.is_empty() && !fallback.is_empty() {
        *dst = fallback.to_string();
    }
}

fn or_i64(dst: &mut i64, fallback: i64) {
    if *dst == 0 {
        *dst = fallback;
    }
}

/// Top-level daemon configuration parsed from `minicrond.toml`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct Config {
    pub server: ServerConfig,
    pub scheduler: SchedulerConfig,
    pub queue: QueueConfig,
    pub storage: StorageConfig,
    pub logs: LogConfig,
    pub reads: ReadConfig,
    #[serde(skip_serializing)]
    pub defaults: Definition,
    #[serde(skip_serializing)]
    pub init: Vec<Definition>,
    #[serde(skip_serializing)]
    pub jobs: Vec<Definition>,
    #[serde(skip_serializing)]
    pub workers: Vec<Definition>,
}

/// HTTP and Unix-socket server settings (`[server]`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerConfig {
    #[serde(default)]
    pub bind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tcp_enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unix_socket: Option<bool>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub allow_insecure_remote: bool,
}

impl ServerConfig {
    /// Returns whether the TCP listener is enabled (`None` defaults to `true`).
    pub fn tcp_on(&self) -> bool {
        self.tcp_enabled.unwrap_or(true)
    }

    /// Returns whether the Unix-domain socket listener is enabled (`None` defaults to `true`).
    pub fn unix_on(&self) -> bool {
        self.unix_socket.unwrap_or(true)
    }
}

/// Scheduler and process-control settings (`[scheduler]`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SchedulerConfig {
    #[serde(default, skip_serializing_if = "is_opt_vec_empty")]
    pub trusted_path: Option<Vec<String>>,
    #[serde(default)]
    pub timezone: String,
    #[serde(default)]
    pub max_concurrent_runs: i64,
    /// Measured in seconds: at daemon shutdown each run's grace is capped at
    /// this value. 0 (the default) keeps every definition's own grace.
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub shutdown_grace: i64,
}

/// Bounded durable execution queue and pending-retry budget (`[queue]`, ADR-9).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueueConfig {
    /// `Some(false)` restores pre-queue behavior: triggers when
    /// `max_concurrent_runs` is full are recorded `skipped/queue_full`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    #[serde(default)]
    pub max_items: i64,
    #[serde(default)]
    pub max_per_job: i64,
    /// Measured in KiB of persisted queue payload.
    #[serde(default)]
    pub max_bytes: i64,
    /// Measured in seconds a run may wait for capacity.
    #[serde(default)]
    pub max_age: i64,
    /// Maximum number of startup-backlog queued runs started per second.
    #[serde(default)]
    pub drain_rate: i64,
    /// Caps retries waiting for their `retry_delay`.
    #[serde(default)]
    pub max_pending_retries: i64,
}

impl QueueConfig {
    /// Returns whether the durable execution queue is enabled (`None` defaults to `true`).
    pub fn on(&self) -> bool {
        self.enabled.unwrap_or(true)
    }

    /// Converts `max_bytes` (KiB) to bytes.
    pub fn max_bytes_bytes(&self) -> i64 {
        if self.max_bytes <= 0 {
            0
        } else {
            self.max_bytes.saturating_mul(1024)
        }
    }
}

/// Metadata database retention and durability settings (`[storage]`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StorageConfig {
    #[serde(default)]
    pub keep_runs_default: i64,
    /// Measured in days.
    #[serde(default)]
    pub keep_for_default: i64,
    #[serde(default)]
    pub audit_keep: i64,
    /// SQLite synchronous mode for both databases: `"full"` (default) or `"normal"`.
    #[serde(default)]
    pub synchronous: String,
}

/// Log capture, durability, archive retention, and disk-budget settings (`[logs]`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LogConfig {
    #[serde(default)]
    pub backend: String,
    /// Measured in KiB.
    #[serde(default)]
    pub max_line: i64,
    /// Measured in minutes.
    #[serde(default)]
    pub worker_flush_interval: i64,
    /// Measured in days.
    #[serde(default)]
    pub db_keep_for: i64,
    /// Daily local time (`"HH:MM"`) the prune sweep runs.
    #[serde(default)]
    pub db_prune_at: String,
    /// Measured in MiB; 0 disables the archive size budget.
    #[serde(default)]
    pub db_max_size: i64,
    /// `"batch"` (default) or `"frame"`.
    #[serde(default)]
    pub durability: String,
    /// Measured in milliseconds (ignored when `durability == "frame"`). 0 -> 2000.
    #[serde(default)]
    pub sync_interval: i64,
    /// Measured in KiB (ignored when `durability == "frame"`). 0 -> 1024.
    #[serde(default)]
    pub sync_max_dirty: i64,
    /// Measured in MiB; 0 disables the byte budget.
    #[serde(default)]
    pub disk_budget: i64,
    /// Measured in MiB. Omitted selects default (512); explicit `Some(0)` disables headroom.
    #[serde(default)]
    pub disk_min_free: Option<i64>,
    /// Measured in days; 0 keeps quarantined data forever.
    #[serde(default)]
    pub quarantine_keep_for: i64,
    /// Measured in MiB; 0 disables the quarantine byte cap.
    #[serde(default)]
    pub quarantine_max_size: i64,
}

impl LogConfig {
    /// Converts `db_max_size` (MiB) to bytes, saturating on overflow; 0 disables the budget.
    pub fn max_size_bytes(&self) -> i64 {
        mebibytes(self.db_max_size)
    }

    /// Converts `disk_budget` (MiB) to bytes; 0 means no byte budget.
    pub fn disk_budget_bytes(&self) -> i64 {
        mebibytes(self.disk_budget)
    }

    /// Converts `disk_min_free` (MiB) to bytes: the default when omitted (`None`),
    /// 0 when explicitly disabled (`Some(0)`).
    pub fn disk_min_free_bytes(&self) -> i64 {
        match self.disk_min_free {
            None => mebibytes(DEFAULT_DISK_MIN_FREE_MIB),
            Some(v) => mebibytes(v),
        }
    }

    /// Converts `quarantine_max_size` (MiB) to bytes; 0 means no cap.
    pub fn quarantine_max_bytes(&self) -> i64 {
        mebibytes(self.quarantine_max_size)
    }

    /// Converts `quarantine_keep_for` (days) to a `Duration`; 0 keeps forever.
    pub fn quarantine_keep_duration(&self) -> Duration {
        let days = self.quarantine_keep_for.max(0) as u64;
        Duration::from_secs(days.saturating_mul(86_400))
    }
}

/// Diagnostic read admission limits (`[reads]`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReadConfig {
    /// Maximum concurrent expensive reads.
    #[serde(default)]
    pub slots: i64,
    /// Measured in MiB: summed estimated working set of concurrent reads.
    #[serde(default)]
    pub budget: i64,
    /// Measured in seconds: per-request read/aggregation work deadline.
    #[serde(default)]
    pub work_timeout: i64,
}

impl ReadConfig {
    /// Converts `budget` (MiB) to bytes.
    pub fn budget_bytes(&self) -> i64 {
        mebibytes(self.budget)
    }
}

/// Records which numeric settings were explicitly supplied by the user, so an
/// explicit `0` (no timeout / no retries) overrides a nonzero default instead
/// of being treated as omitted.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ExplicitFlags {
    pub timeout: bool,
    pub retries: bool,
}

/// Decoded form of a definition supplied through the JSON API or returned by
/// `GET /api/v1/jobs/{name}` and `GET /api/v1/export?format=json`.
///
/// `timeout` and `retries` shadow the corresponding fields on `definition` with
/// `Option<i64>` so an omitted key (inherit defaults) is distinguishable from
/// an explicit `0` (no timeout / no retries).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DefinitionInput {
    pub definition: Definition,
    pub timeout: Option<i64>,
    pub retries: Option<i64>,
}

impl DefinitionInput {
    /// Returns the runtime [`Definition`] carrying any explicitly supplied values.
    pub fn resolve(&self) -> Definition {
        let mut d = self.definition.clone();
        if let Some(timeout) = self.timeout {
            d.timeout = timeout;
        }
        if let Some(retries) = self.retries {
            d.retries = retries;
        }
        d
    }

    /// Returns which presence-aware numeric fields were explicitly supplied.
    pub fn explicit(&self) -> ExplicitFlags {
        ExplicitFlags {
            timeout: self.timeout.is_some(),
            retries: self.retries.is_some(),
        }
    }
}

/// Flat JSON representation of [`DefinitionInput`] supporting strict
/// `deny_unknown_fields` decoding and exact Go-compatible serialization without
/// using `#[serde(flatten)]`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct FlatDefinitionInput {
    #[serde(
        rename = "definition_id",
        default,
        deserialize_with = "deserialize_null_default",
        skip_serializing_if = "is_zero_i64"
    )]
    id: i64,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    name: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    kind: String,
    #[serde(
        default,
        deserialize_with = "deserialize_null_default",
        skip_serializing_if = "is_zero_i64"
    )]
    revision: i64,
    #[serde(
        default,
        deserialize_with = "deserialize_null_default",
        skip_serializing_if = "String::is_empty"
    )]
    source: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    enabled: Option<bool>,
    #[serde(
        default,
        deserialize_with = "deserialize_null_default",
        skip_serializing_if = "String::is_empty"
    )]
    command: String,
    #[serde(default, skip_serializing_if = "is_opt_vec_empty")]
    argv: Option<Vec<String>>,
    #[serde(
        default,
        deserialize_with = "deserialize_null_default",
        skip_serializing_if = "String::is_empty"
    )]
    shell: String,
    #[serde(
        default,
        deserialize_with = "deserialize_null_default",
        skip_serializing_if = "String::is_empty"
    )]
    schedule: String,
    #[serde(
        default,
        deserialize_with = "deserialize_null_default",
        skip_serializing_if = "String::is_empty"
    )]
    timezone: String,
    #[serde(
        default,
        deserialize_with = "deserialize_null_default",
        skip_serializing_if = "String::is_empty"
    )]
    catch_up: String,
    #[serde(
        default,
        deserialize_with = "deserialize_null_default",
        skip_serializing_if = "String::is_empty"
    )]
    on_overlap: String,
    #[serde(
        default,
        deserialize_with = "deserialize_null_default",
        skip_serializing_if = "String::is_empty"
    )]
    on_history_unavailable: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retries: Option<i64>,
    #[serde(
        default,
        deserialize_with = "deserialize_null_default",
        skip_serializing_if = "is_zero_i64"
    )]
    retry_delay: i64,
    #[serde(
        default,
        deserialize_with = "deserialize_null_default",
        skip_serializing_if = "is_false"
    )]
    run_on_start: bool,
    #[serde(
        default,
        deserialize_with = "deserialize_null_default",
        skip_serializing_if = "String::is_empty"
    )]
    run_as: String,
    #[serde(
        default,
        deserialize_with = "deserialize_null_default",
        skip_serializing_if = "String::is_empty"
    )]
    working_dir: String,
    #[serde(
        default,
        deserialize_with = "deserialize_null_default",
        skip_serializing_if = "String::is_empty"
    )]
    env_base: String,
    #[serde(default, skip_serializing_if = "is_opt_map_empty")]
    env: Option<BTreeMap<String, String>>,
    #[serde(default, skip_serializing_if = "is_opt_map_empty")]
    secret_env: Option<BTreeMap<String, String>>,
    #[serde(
        default,
        deserialize_with = "deserialize_null_default",
        skip_serializing_if = "String::is_empty"
    )]
    env_file: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    timeout: Option<i64>,
    #[serde(
        default,
        deserialize_with = "deserialize_null_default",
        skip_serializing_if = "is_zero_i64"
    )]
    grace: i64,
    #[serde(
        default,
        deserialize_with = "deserialize_null_default",
        skip_serializing_if = "String::is_empty"
    )]
    stop_signal: String,
    #[serde(default, skip_serializing_if = "is_opt_vec_empty")]
    success_codes: Option<Vec<i32>>,
    #[serde(
        default,
        deserialize_with = "deserialize_null_default",
        skip_serializing_if = "is_zero_i64"
    )]
    keep_runs: i64,
    #[serde(
        default,
        deserialize_with = "deserialize_null_default",
        skip_serializing_if = "is_zero_i64"
    )]
    keep_for: i64,
    #[serde(
        default,
        deserialize_with = "deserialize_null_default",
        skip_serializing_if = "is_zero_i64"
    )]
    log_max: i64,
    #[serde(
        default,
        deserialize_with = "deserialize_null_default",
        skip_serializing_if = "String::is_empty"
    )]
    log_on_full: String,
    #[serde(default, skip_serializing_if = "is_opt_map_empty")]
    labels: Option<BTreeMap<String, String>>,
    #[serde(default, skip_serializing_if = "is_opt_vec_empty")]
    alerts: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    autostart: Option<bool>,
    #[serde(
        default,
        deserialize_with = "deserialize_null_default",
        skip_serializing_if = "String::is_empty"
    )]
    restart: String,
    #[serde(
        default,
        deserialize_with = "deserialize_null_default",
        skip_serializing_if = "is_zero_i64"
    )]
    restart_delay: i64,
    #[serde(
        default,
        deserialize_with = "deserialize_null_default",
        skip_serializing_if = "is_zero_i64"
    )]
    max_restart_attempts: i64,
    #[serde(
        default,
        deserialize_with = "deserialize_null_default",
        skip_serializing_if = "is_zero_i64"
    )]
    restart_backoff_max: i64,
    #[serde(
        default,
        deserialize_with = "deserialize_null_default",
        skip_serializing_if = "is_zero_i64"
    )]
    healthy_after: i64,
    #[serde(
        default,
        deserialize_with = "deserialize_null_default",
        skip_serializing_if = "is_zero_i64"
    )]
    priority: i64,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "model::opt_rfc3339_nano"
    )]
    next_fire_at: Option<DateTime<Utc>>,
}

impl Serialize for DefinitionInput {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let d = &self.definition;
        let flat = FlatDefinitionInput {
            id: d.id,
            name: d.name.clone(),
            kind: d.kind.clone(),
            revision: d.revision,
            source: d.source.clone(),
            enabled: d.enabled,
            command: d.command.clone(),
            argv: d.argv.clone(),
            shell: d.shell.clone(),
            schedule: d.schedule.clone(),
            timezone: d.timezone.clone(),
            catch_up: d.catch_up.clone(),
            on_overlap: d.on_overlap.clone(),
            on_history_unavailable: d.on_history_unavailable.clone(),
            retries: self.retries,
            retry_delay: d.retry_delay,
            run_on_start: d.run_on_start,
            run_as: d.run_as.clone(),
            working_dir: d.working_dir.clone(),
            env_base: d.env_base.clone(),
            env: d.env.clone(),
            secret_env: d.secret_env.clone(),
            env_file: d.env_file.clone(),
            timeout: self.timeout,
            grace: d.grace,
            stop_signal: d.stop_signal.clone(),
            success_codes: d.success_codes.clone(),
            keep_runs: d.keep_runs,
            keep_for: d.keep_for,
            log_max: d.log_max,
            log_on_full: d.log_on_full.clone(),
            labels: d.labels.clone(),
            alerts: d.alerts.clone(),
            autostart: d.autostart,
            restart: d.restart.clone(),
            restart_delay: d.restart_delay,
            max_restart_attempts: d.max_restart_attempts,
            restart_backoff_max: d.restart_backoff_max,
            healthy_after: d.healthy_after,
            priority: d.priority,
            next_fire_at: d.next_fire_at,
        };
        flat.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for DefinitionInput {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let flat = FlatDefinitionInput::deserialize(deserializer)?;
        Ok(Self {
            definition: Definition {
                id: flat.id,
                name: flat.name,
                kind: flat.kind,
                revision: flat.revision,
                source: flat.source,
                enabled: flat.enabled,
                command: flat.command,
                argv: flat.argv,
                shell: flat.shell,
                schedule: flat.schedule,
                timezone: flat.timezone,
                catch_up: flat.catch_up,
                on_overlap: flat.on_overlap,
                on_history_unavailable: flat.on_history_unavailable,
                retries: 0,
                retry_delay: flat.retry_delay,
                run_on_start: flat.run_on_start,
                run_as: flat.run_as,
                working_dir: flat.working_dir,
                env_base: flat.env_base,
                env: flat.env,
                secret_env: flat.secret_env,
                env_file: flat.env_file,
                timeout: 0,
                grace: flat.grace,
                stop_signal: flat.stop_signal,
                success_codes: flat.success_codes,
                keep_runs: flat.keep_runs,
                keep_for: flat.keep_for,
                log_max: flat.log_max,
                log_on_full: flat.log_on_full,
                labels: flat.labels,
                alerts: flat.alerts,
                autostart: flat.autostart,
                restart: flat.restart,
                restart_delay: flat.restart_delay,
                max_restart_attempts: flat.max_restart_attempts,
                restart_backoff_max: flat.restart_backoff_max,
                healthy_after: flat.healthy_after,
                priority: flat.priority,
                next_fire_at: flat.next_fire_at,
            },
            timeout: flat.timeout,
            retries: flat.retries,
        })
    }
}

/// Strict TOML definition struct matching Go's `model.Definition` `toml` tags
/// (excludes `definition_id`, `kind`, `revision`, `source`, `next_fire_at` which
/// are `toml:"-"` in Go) with presence-aware `timeout` and `retries`.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawTomlDefinition {
    #[serde(default)]
    name: String,
    #[serde(default)]
    enabled: Option<bool>,
    #[serde(default)]
    command: String,
    #[serde(default)]
    argv: Option<Vec<String>>,
    #[serde(default)]
    shell: String,
    #[serde(default)]
    schedule: String,
    #[serde(default)]
    timezone: String,
    #[serde(default)]
    catch_up: String,
    #[serde(default)]
    on_overlap: String,
    #[serde(default)]
    on_history_unavailable: String,
    #[serde(default)]
    retries: Option<i64>,
    #[serde(default)]
    retry_delay: i64,
    #[serde(default)]
    run_on_start: bool,
    #[serde(default)]
    run_as: String,
    #[serde(default)]
    working_dir: String,
    #[serde(default)]
    env_base: String,
    #[serde(default)]
    env: Option<BTreeMap<String, String>>,
    #[serde(default)]
    secret_env: Option<BTreeMap<String, String>>,
    #[serde(default)]
    env_file: String,
    #[serde(default)]
    timeout: Option<i64>,
    #[serde(default)]
    grace: i64,
    #[serde(default)]
    stop_signal: String,
    #[serde(default)]
    success_codes: Option<Vec<i32>>,
    #[serde(default)]
    keep_runs: i64,
    #[serde(default)]
    keep_for: i64,
    #[serde(default)]
    log_max: i64,
    #[serde(default)]
    log_on_full: String,
    #[serde(default)]
    labels: Option<BTreeMap<String, String>>,
    #[serde(default)]
    alerts: Option<Vec<String>>,
    #[serde(default)]
    autostart: Option<bool>,
    #[serde(default)]
    restart: String,
    #[serde(default)]
    restart_delay: i64,
    #[serde(default)]
    max_restart_attempts: i64,
    #[serde(default)]
    restart_backoff_max: i64,
    #[serde(default)]
    healthy_after: i64,
    #[serde(default)]
    priority: i64,
}

impl RawTomlDefinition {
    fn into_definition_and_explicit(self) -> (Definition, ExplicitFlags) {
        let ex = ExplicitFlags {
            timeout: self.timeout.is_some(),
            retries: self.retries.is_some(),
        };
        let def = Definition {
            id: 0,
            name: self.name,
            kind: String::new(),
            revision: 0,
            source: String::new(),
            enabled: self.enabled,
            command: self.command,
            argv: self.argv,
            shell: self.shell,
            schedule: self.schedule,
            timezone: self.timezone,
            catch_up: self.catch_up,
            on_overlap: self.on_overlap,
            on_history_unavailable: self.on_history_unavailable,
            retries: self.retries.unwrap_or(0),
            retry_delay: self.retry_delay,
            run_on_start: self.run_on_start,
            run_as: self.run_as,
            working_dir: self.working_dir,
            env_base: self.env_base,
            env: self.env,
            secret_env: self.secret_env,
            env_file: self.env_file,
            timeout: self.timeout.unwrap_or(0),
            grace: self.grace,
            stop_signal: self.stop_signal,
            success_codes: self.success_codes,
            keep_runs: self.keep_runs,
            keep_for: self.keep_for,
            log_max: self.log_max,
            log_on_full: self.log_on_full,
            labels: self.labels,
            alerts: self.alerts,
            autostart: self.autostart,
            restart: self.restart,
            restart_delay: self.restart_delay,
            max_restart_attempts: self.max_restart_attempts,
            restart_backoff_max: self.restart_backoff_max,
            healthy_after: self.healthy_after,
            priority: self.priority,
            next_fire_at: None,
        };
        (def, ex)
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawSchedulerConfig {
    #[serde(default)]
    trusted_path: Option<Vec<String>>,
    #[serde(default)]
    timezone: String,
    #[serde(default)]
    max_concurrent_runs: i64,
    #[serde(default)]
    shutdown_grace: Option<i64>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawConfig {
    #[serde(default)]
    server: ServerConfig,
    #[serde(default)]
    scheduler: RawSchedulerConfig,
    #[serde(default)]
    queue: QueueConfig,
    #[serde(default)]
    storage: StorageConfig,
    #[serde(default)]
    logs: LogConfig,
    #[serde(default)]
    reads: ReadConfig,
    #[serde(default)]
    defaults: RawTomlDefinition,
    #[serde(default)]
    init: Vec<RawTomlDefinition>,
    #[serde(default, rename = "job")]
    jobs: Vec<RawTomlDefinition>,
    #[serde(default, rename = "worker")]
    workers: Vec<RawTomlDefinition>,
}

/// Strict TOML import bundle (`[defaults]`, `[[job]]`, `[[worker]]`).
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct ImportBundle {
    #[serde(default)]
    defaults: RawTomlDefinition,
    #[serde(default, rename = "job")]
    jobs: Vec<RawTomlDefinition>,
    #[serde(default, rename = "worker")]
    workers: Vec<RawTomlDefinition>,
}

/// TOML export representation of a single definition.
///
/// Table-valued fields (`env`, `secret_env`, `labels`) are placed last so the
/// `toml` serializer never emits scalar values after a subtable.
#[derive(Debug, Serialize)]
struct ExportTomlDefinition {
    name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    enabled: Option<bool>,
    #[serde(skip_serializing_if = "String::is_empty")]
    command: String,
    #[serde(skip_serializing_if = "is_opt_vec_empty")]
    argv: Option<Vec<String>>,
    #[serde(skip_serializing_if = "String::is_empty")]
    shell: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    schedule: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    timezone: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    catch_up: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    on_overlap: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    on_history_unavailable: String,
    /// Always emitted for jobs (including `0`) so re-importing into a daemon
    /// with nonzero `[defaults].retries` preserves an explicit zero override.
    #[serde(skip_serializing_if = "Option::is_none")]
    retries: Option<i64>,
    #[serde(skip_serializing_if = "is_zero_i64")]
    retry_delay: i64,
    #[serde(skip_serializing_if = "is_false")]
    run_on_start: bool,
    #[serde(skip_serializing_if = "String::is_empty")]
    run_as: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    working_dir: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    env_base: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    env_file: String,
    /// Always emitted (including `0`) so re-importing into a daemon with
    /// nonzero `[defaults].timeout` preserves an explicit zero override.
    timeout: i64,
    #[serde(skip_serializing_if = "is_zero_i64")]
    grace: i64,
    #[serde(skip_serializing_if = "String::is_empty")]
    stop_signal: String,
    #[serde(skip_serializing_if = "is_opt_vec_empty")]
    success_codes: Option<Vec<i32>>,
    #[serde(skip_serializing_if = "is_zero_i64")]
    keep_runs: i64,
    #[serde(skip_serializing_if = "is_zero_i64")]
    keep_for: i64,
    #[serde(skip_serializing_if = "is_zero_i64")]
    log_max: i64,
    #[serde(skip_serializing_if = "String::is_empty")]
    log_on_full: String,
    #[serde(skip_serializing_if = "is_opt_vec_empty")]
    alerts: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    autostart: Option<bool>,
    #[serde(skip_serializing_if = "String::is_empty")]
    restart: String,
    #[serde(skip_serializing_if = "is_zero_i64")]
    restart_delay: i64,
    #[serde(skip_serializing_if = "is_zero_i64")]
    max_restart_attempts: i64,
    #[serde(skip_serializing_if = "is_zero_i64")]
    restart_backoff_max: i64,
    #[serde(skip_serializing_if = "is_zero_i64")]
    healthy_after: i64,
    #[serde(skip_serializing_if = "is_zero_i64")]
    priority: i64,
    #[serde(skip_serializing_if = "is_opt_map_empty")]
    env: Option<BTreeMap<String, String>>,
    #[serde(skip_serializing_if = "is_opt_map_empty")]
    secret_env: Option<BTreeMap<String, String>>,
    #[serde(skip_serializing_if = "is_opt_map_empty")]
    labels: Option<BTreeMap<String, String>>,
}

impl ExportTomlDefinition {
    fn from_definition(d: &Definition) -> Self {
        let is_worker = d.kind == KIND_WORKER;
        Self {
            name: d.name.clone(),
            enabled: d.enabled,
            command: d.command.clone(),
            argv: d.argv.clone(),
            shell: d.shell.clone(),
            schedule: if is_worker {
                String::new()
            } else {
                d.schedule.clone()
            },
            timezone: d.timezone.clone(),
            catch_up: d.catch_up.clone(),
            on_overlap: d.on_overlap.clone(),
            on_history_unavailable: if is_worker {
                String::new()
            } else {
                d.on_history_unavailable.clone()
            },
            retries: if is_worker { None } else { Some(d.retries) },
            retry_delay: if is_worker { 0 } else { d.retry_delay },
            run_on_start: d.run_on_start,
            run_as: d.run_as.clone(),
            working_dir: d.working_dir.clone(),
            env_base: d.env_base.clone(),
            env_file: d.env_file.clone(),
            timeout: d.timeout,
            grace: d.grace,
            stop_signal: d.stop_signal.clone(),
            success_codes: d.success_codes.clone(),
            keep_runs: d.keep_runs,
            keep_for: d.keep_for,
            log_max: d.log_max,
            log_on_full: d.log_on_full.clone(),
            alerts: d.alerts.clone(),
            autostart: d.autostart,
            restart: d.restart.clone(),
            restart_delay: d.restart_delay,
            max_restart_attempts: d.max_restart_attempts,
            restart_backoff_max: d.restart_backoff_max,
            healthy_after: d.healthy_after,
            priority: d.priority,
            env: d.env.clone(),
            secret_env: d.secret_env.clone(),
            labels: d.labels.clone(),
        }
    }
}

#[derive(Debug, Default, Serialize)]
struct ExportTomlBundle {
    #[serde(rename = "job", skip_serializing_if = "Vec::is_empty")]
    jobs: Vec<ExportTomlDefinition>,
    #[serde(rename = "worker", skip_serializing_if = "Vec::is_empty")]
    workers: Vec<ExportTomlDefinition>,
}

impl Config {
    /// Returns a `Config` with all built-in defaults applied.
    pub fn with_defaults() -> Self {
        Self::with_defaults_for_profile(Profile::Default)
    }

    /// Returns a `Config` with built-in defaults for `profile` applied.
    pub fn with_defaults_for_profile(profile: Profile) -> Self {
        let mut cfg = Self::default();
        apply_config_defaults(&mut cfg, profile, false);
        cfg
    }

    /// Reads, strictly decodes, applies defaults to, and validates a TOML
    /// configuration file at `path`.
    pub fn load(path: &Path) -> Result<Config, String> {
        Self::load_with_profile(path, Profile::Default)
    }

    /// Reads, strictly decodes, applies `profile` defaults (where omitted) to,
    /// and validates a TOML configuration file at `path`.
    pub fn load_with_profile(path: &Path, profile: Profile) -> Result<Config, String> {
        let raw = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
        Self::parse_toml_inner(&raw, Some(&path.display().to_string()), profile)
    }

    /// Strictly decodes, applies defaults to, and validates a TOML configuration
    /// document.
    pub fn parse_toml(text: &str) -> Result<Config, String> {
        Self::parse_toml_inner(text, None, Profile::Default)
    }

    /// Strictly decodes, applies `profile` defaults (where omitted) to, and
    /// validates a TOML configuration document.
    pub fn parse_toml_with_profile(text: &str, profile: Profile) -> Result<Config, String> {
        Self::parse_toml_inner(text, None, profile)
    }

    fn parse_toml_inner(
        text: &str,
        source_path: Option<&str>,
        profile: Profile,
    ) -> Result<Config, String> {
        let raw: RawConfig = toml::from_str(text).map_err(|e| match source_path {
            Some(path) => format!("{path}: {e}"),
            None => e.to_string(),
        })?;

        let explicit_shutdown_grace = raw.scheduler.shutdown_grace.is_some();
        let scheduler = SchedulerConfig {
            trusted_path: raw.scheduler.trusted_path,
            timezone: raw.scheduler.timezone,
            max_concurrent_runs: raw.scheduler.max_concurrent_runs,
            shutdown_grace: raw.scheduler.shutdown_grace.unwrap_or(0),
        };

        let (defaults, _) = raw.defaults.into_definition_and_explicit();
        let mut init_pairs = Vec::with_capacity(raw.init.len());
        for item in raw.init {
            init_pairs.push(item.into_definition_and_explicit());
        }
        let mut job_pairs = Vec::with_capacity(raw.jobs.len());
        for item in raw.jobs {
            job_pairs.push(item.into_definition_and_explicit());
        }
        let mut worker_pairs = Vec::with_capacity(raw.workers.len());
        for item in raw.workers {
            worker_pairs.push(item.into_definition_and_explicit());
        }

        let mut cfg = Config {
            server: raw.server,
            scheduler,
            queue: raw.queue,
            storage: raw.storage,
            logs: raw.logs,
            reads: raw.reads,
            defaults,
            init: Vec::with_capacity(init_pairs.len()),
            jobs: Vec::with_capacity(job_pairs.len()),
            workers: Vec::with_capacity(worker_pairs.len()),
        };

        apply_config_defaults(&mut cfg, profile, explicit_shutdown_grace);
        validate_config(&cfg)?;

        for (mut d, ex) in init_pairs {
            if !d.schedule.is_empty() {
                return Err(format!("init {} cannot have schedule", d.name));
            }
            if d.retries != 0 {
                return Err(format!("init {} cannot have retries", d.name));
            }
            d.kind = KIND_JOB.to_string();
            d.source = SOURCE_CONFIG.to_string();
            d.run_on_start = true;
            apply_definition_defaults(&mut d, &cfg.defaults, ex);
            d.retries = 0;
            cfg.init.push(d);
        }

        for (mut d, ex) in job_pairs {
            if d.run_on_start {
                return Err(format!(
                    "job {}: use [[init]] for startup tasks",
                    d.name
                ));
            }
            if d.schedule.is_empty() {
                return Err(format!(
                    "job {}: schedule is required for config-owned jobs",
                    d.name
                ));
            }
            d.kind = KIND_JOB.to_string();
            d.source = SOURCE_CONFIG.to_string();
            apply_definition_defaults(&mut d, &cfg.defaults, ex);
            cfg.jobs.push(d);
        }

        for (mut d, ex) in worker_pairs {
            d.kind = KIND_WORKER.to_string();
            d.source = SOURCE_CONFIG.to_string();
            apply_definition_defaults(&mut d, &cfg.defaults, ex);
            cfg.workers.push(d);
        }

        let mut defs = cfg.definitions();
        validate_definitions(&mut defs, &cfg.scheduler.timezone)
            .map_err(|e| format!("config definitions: {e}"))?;

        let init_len = cfg.init.len();
        let jobs_len = cfg.jobs.len();
        cfg.init = defs[..init_len].to_vec();
        cfg.jobs = defs[init_len..init_len + jobs_len].to_vec();
        cfg.workers = defs[init_len + jobs_len..].to_vec();

        Ok(cfg)
    }

    /// Returns independent clones of all config-owned definitions (`init`,
    /// `jobs`, and `workers`, in that order).
    pub fn definitions(&self) -> Vec<Definition> {
        let mut defs = Vec::with_capacity(self.init.len() + self.jobs.len() + self.workers.len());
        defs.extend(self.init.iter().cloned());
        defs.extend(self.jobs.iter().cloned());
        defs.extend(self.workers.iter().cloned());
        defs
    }

    /// Returns the `[defaults]` block for definitions created at runtime (API
    /// saves and imports), with `timezone` resolved like config definitions:
    /// `[defaults].timezone`, else `scheduler.timezone`, else `"UTC"`.
    pub fn effective_job_defaults(&self) -> Definition {
        let mut d = self.defaults.clone();
        if d.timezone.is_empty() {
            d.timezone = if !self.scheduler.timezone.is_empty() {
                self.scheduler.timezone.clone()
            } else {
                "UTC".to_string()
            };
        }
        d
    }

    /// Compares `self` against `other` and returns the first reload-incompatible
    /// difference message requiring a daemon restart, or `None` when a live
    /// reload is safe.
    pub fn restart_required_diff(&self, other: &Config) -> Option<String> {
        if self.server.bind != other.server.bind
            || self.server.unix_on() != other.server.unix_on()
            || self.server.tcp_on() != other.server.tcp_on()
        {
            return Some(
                "server.bind, server.tcp_enabled, and server.unix_socket require daemon restart"
                    .to_string(),
            );
        }
        if self.scheduler.max_concurrent_runs != other.scheduler.max_concurrent_runs
            || self.logs.max_line != other.logs.max_line
        {
            return Some(
                "scheduler.max_concurrent_runs and logs.max_line require daemon restart"
                    .to_string(),
            );
        }
        if self.scheduler.trusted_path != other.scheduler.trusted_path {
            return Some("scheduler.trusted_path requires daemon restart".to_string());
        }
        if !queue_equal(&self.queue, &other.queue) {
            return Some("[queue] settings require daemon restart".to_string());
        }
        if self.storage.synchronous != other.storage.synchronous {
            return Some("storage.synchronous requires daemon restart".to_string());
        }
        if self.reads != other.reads {
            return Some("the [reads] limits require daemon restart".to_string());
        }
        None
    }
}

fn queue_equal(a: &QueueConfig, b: &QueueConfig) -> bool {
    a.on() == b.on()
        && a.max_items == b.max_items
        && a.max_per_job == b.max_per_job
        && a.max_bytes == b.max_bytes
        && a.max_age == b.max_age
        && a.drain_rate == b.drain_rate
        && a.max_pending_retries == b.max_pending_retries
}

/// Strictly decodes and validates a TOML import bundle (`[defaults]`, `[[job]]`,
/// `[[worker]]`).
pub fn parse_import(
    content: &str,
    job_defaults: Option<&Definition>,
) -> Result<Vec<Definition>, String> {
    let part: ImportBundle = toml::from_str(content).map_err(|e| e.to_string())?;
    let (bundle_defaults, _) = part.defaults.into_definition_and_explicit();

    let mut definitions = Vec::with_capacity(part.jobs.len() + part.workers.len());
    for raw in part.jobs {
        let (mut d, ex) = raw.into_definition_and_explicit();
        d.kind = KIND_JOB.to_string();
        if let Some(global) = job_defaults {
            merge_definition_defaults(&mut d, &bundle_defaults, ex);
            apply_definition_defaults(&mut d, global, ex);
        } else {
            apply_definition_defaults(&mut d, &bundle_defaults, ex);
        }
        definitions.push(d);
    }
    for raw in part.workers {
        let (mut d, ex) = raw.into_definition_and_explicit();
        d.kind = KIND_WORKER.to_string();
        if let Some(global) = job_defaults {
            merge_definition_defaults(&mut d, &bundle_defaults, ex);
            apply_definition_defaults(&mut d, global, ex);
        } else {
            apply_definition_defaults(&mut d, &bundle_defaults, ex);
        }
        definitions.push(d);
    }

    validate_definitions(&mut definitions, "UTC")?;
    Ok(definitions)
}

/// Normalizes and validates a decoded API [`DefinitionInput`]. An explicit
/// `timeout` or `retries` of `0` overrides nonzero defaults.
pub fn validate_definition_input(
    input: DefinitionInput,
    job_defaults: Option<&Definition>,
) -> Result<Definition, String> {
    let ex = input.explicit();
    let mut d = input.resolve();
    validate_definition_inner(&mut d, ex, job_defaults)?;
    Ok(d)
}

/// Normalizes and validates a [`Definition`] without explicit-zero presence
/// tracking (zero `timeout`/`retries` inherit defaults).
pub fn validate_definition(
    d: &mut Definition,
    job_defaults: Option<&Definition>,
) -> Result<(), String> {
    validate_definition_inner(d, ExplicitFlags::default(), job_defaults)
}

fn validate_definition_inner(
    d: &mut Definition,
    ex: ExplicitFlags,
    job_defaults: Option<&Definition>,
) -> Result<(), String> {
    if d.kind.is_empty() {
        d.kind = KIND_JOB.to_string();
    }
    let empty_defaults = Definition::default();
    let defaults = job_defaults.unwrap_or(&empty_defaults);
    apply_definition_defaults(d, defaults, ex);
    validate_definitions(std::slice::from_mut(d), "UTC")
}

/// Returns the editable API representation of `d`. Spells out `timeout` and
/// `retries` whenever `0` would otherwise be re-read as inheriting a nonzero
/// default, so a `GET` followed by a `PUT` preserves the definition.
pub fn editable_input(d: &Definition, job_defaults: Option<&Definition>) -> DefinitionInput {
    let mut def = d.clone();
    let default_timeout = job_defaults.map_or(0, |j| j.timeout);
    let default_retries = job_defaults.map_or(0, |j| j.retries);

    let timeout = if d.timeout != 0 || default_timeout != 0 {
        Some(d.timeout)
    } else {
        None
    };
    let retries = if d.kind == KIND_JOB && (d.retries != 0 || default_retries != 0) {
        Some(d.retries)
    } else {
        None
    };

    def.timeout = 0;
    def.retries = 0;
    DefinitionInput {
        definition: def,
        timeout,
        retries,
    }
}

/// Exports registry-owned definitions (`source != "config"`) as a `[[job]]` /
/// `[[worker]]` TOML bundle that round-trips cleanly back through [`parse_import`].
pub fn export_toml(defs: &[Definition]) -> Result<String, String> {
    let mut bundle = ExportTomlBundle::default();
    for d in defs {
        if d.is_config_owned() {
            continue;
        }
        let item = ExportTomlDefinition::from_definition(d);
        if d.kind == KIND_WORKER {
            bundle.workers.push(item);
        } else {
            bundle.jobs.push(item);
        }
    }
    toml::to_string(&bundle).map_err(|e| e.to_string())
}

/// Canonical JSON encoding and lowercase SHA-256 `spec_hash` for `d`.
pub fn canonical(d: &Definition) -> Result<(Vec<u8>, String), serde_json::Error> {
    model::canonical_definition(d)
}

fn apply_config_defaults(c: &mut Config, profile: Profile, explicit_shutdown_grace: bool) {
    if c.server.bind.is_empty() {
        c.server.bind = "127.0.0.1:7423".to_string();
    }
    if c.scheduler.timezone.is_empty() {
        c.scheduler.timezone = "UTC".to_string();
    }
    if c.scheduler.max_concurrent_runs == 0 {
        c.scheduler.max_concurrent_runs = profile.default_max_concurrent_runs();
    }
    if !explicit_shutdown_grace && c.scheduler.shutdown_grace == 0 {
        c.scheduler.shutdown_grace = profile.default_shutdown_grace();
    }
    if c.queue.max_items == 0 {
        c.queue.max_items = profile.default_queue_max_items();
    }
    if c.queue.max_per_job == 0 {
        c.queue.max_per_job = profile
            .default_queue_max_per_job()
            .min(c.queue.max_items);
    }
    if c.queue.max_bytes == 0 {
        c.queue.max_bytes = 256;
    }
    if c.queue.max_age == 0 {
        c.queue.max_age = 900;
    }
    if c.queue.drain_rate == 0 {
        c.queue.drain_rate = 5;
    }
    if c.queue.max_pending_retries == 0 {
        c.queue.max_pending_retries = profile.default_queue_max_pending_retries();
    }
    if c.storage.keep_runs_default == 0 {
        c.storage.keep_runs_default = 10000;
    }
    if c.storage.audit_keep == 0 {
        c.storage.audit_keep = 10000;
    }
    if c.storage.keep_for_default == 0 {
        c.storage.keep_for_default = 7;
    }
    if c.logs.backend.is_empty() {
        c.logs.backend = "file".to_string();
    }
    if c.logs.max_line == 0 {
        c.logs.max_line = 256;
    }
    if c.logs.worker_flush_interval == 0 {
        c.logs.worker_flush_interval = 15;
    }
    if c.logs.db_keep_for == 0 {
        c.logs.db_keep_for = 30;
    }
    if c.logs.db_prune_at.is_empty() {
        c.logs.db_prune_at = "03:30".to_string();
    }
    if c.logs.durability.is_empty() {
        c.logs.durability = "batch".to_string();
    }
    if c.logs.sync_interval == 0 {
        c.logs.sync_interval = 2000;
    }
    if c.logs.sync_max_dirty == 0 {
        c.logs.sync_max_dirty = 1024;
    }
    if c.logs.disk_min_free.is_none() {
        c.logs.disk_min_free = Some(DEFAULT_DISK_MIN_FREE_MIB);
    }
    if c.reads.slots == 0 {
        c.reads.slots = profile.default_reads_slots();
    }
    if c.reads.budget == 0 {
        c.reads.budget = profile.default_reads_budget();
    }
    if c.reads.work_timeout == 0 {
        c.reads.work_timeout = 20;
    }
    if c.storage.synchronous.is_empty() {
        c.storage.synchronous = "full".to_string();
    }
}

fn apply_definition_defaults(d: &mut Definition, defaults: &Definition, ex: ExplicitFlags) {
    merge_definition_defaults(d, defaults, ex);
    // Built-in defaults apply last.
    or_str(&mut d.shell, "/bin/sh");
    or_str(&mut d.catch_up, "none");
    or_str(&mut d.on_overlap, "skip");
    if d.kind == KIND_JOB {
        or_i64(&mut d.retry_delay, 5);
    }
    or_str(&mut d.env_base, "clean");
    or_i64(&mut d.grace, 10);
    or_str(&mut d.stop_signal, "SIGTERM");
    or_str(&mut d.restart, "always");
    or_i64(&mut d.restart_delay, 5);
    or_i64(&mut d.healthy_after, 30);
    or_str(&mut d.log_on_full, "drop_old");
    if d.success_codes.as_ref().is_none_or(Vec::is_empty) {
        d.success_codes = Some(vec![0]);
    }
    or_i64(&mut d.max_restart_attempts, 5);
}

fn merge_definition_defaults(d: &mut Definition, defaults: &Definition, ex: ExplicitFlags) {
    or_str(&mut d.shell, &defaults.shell);
    or_str(&mut d.timezone, &defaults.timezone);
    or_str(&mut d.catch_up, &defaults.catch_up);
    or_str(&mut d.on_overlap, &defaults.on_overlap);
    if d.kind == KIND_JOB {
        if !ex.retries {
            or_i64(&mut d.retries, defaults.retries);
        }
        or_i64(&mut d.retry_delay, defaults.retry_delay);
        or_str(&mut d.on_history_unavailable, &defaults.on_history_unavailable);
    }
    or_str(&mut d.run_as, &defaults.run_as);
    or_str(&mut d.working_dir, &defaults.working_dir);
    or_str(&mut d.env_base, &defaults.env_base);
    if d.env.is_none() {
        d.env = defaults.env.clone();
    }
    if d.secret_env.is_none() {
        d.secret_env = defaults.secret_env.clone();
    }
    or_str(&mut d.env_file, &defaults.env_file);
    if !ex.timeout {
        or_i64(&mut d.timeout, defaults.timeout);
    }
    or_i64(&mut d.grace, defaults.grace);
    or_str(&mut d.stop_signal, &defaults.stop_signal);
    if d.success_codes.is_none() {
        d.success_codes = defaults.success_codes.clone();
    }
    or_i64(&mut d.keep_runs, defaults.keep_runs);
    or_i64(&mut d.keep_for, defaults.keep_for);
    or_i64(&mut d.log_max, defaults.log_max);
    or_str(&mut d.log_on_full, &defaults.log_on_full);
    if d.labels.is_none() {
        d.labels = defaults.labels.clone();
    }
    if d.alerts.is_none() {
        d.alerts = defaults.alerts.clone();
    }
    if d.enabled.is_none() {
        d.enabled = defaults.enabled;
    }
    if d.kind == KIND_WORKER {
        if d.autostart.is_none() {
            d.autostart = defaults.autostart;
        }
        or_str(&mut d.restart, &defaults.restart);
        or_i64(&mut d.restart_delay, defaults.restart_delay);
        or_i64(&mut d.healthy_after, defaults.healthy_after);
        or_i64(&mut d.max_restart_attempts, defaults.max_restart_attempts);
        or_i64(&mut d.restart_backoff_max, defaults.restart_backoff_max);
    }
}

fn validate_config(c: &Config) -> Result<(), String> {
    trustedpath::validate(c.scheduler.trusted_path.as_deref())
        .map_err(|e| format!("scheduler.trusted_path: {e}"))?;

    if !c.server.tcp_on() && !c.server.unix_on() {
        return Err("server: tcp_enabled and unix_socket cannot both be false".to_string());
    }
    if c.server.tcp_on() {
        let (host, port_str) =
            split_host_port(&c.server.bind).map_err(|e| format!("server.bind: {e}"))?;
        let port = port_str
            .parse::<i64>()
            .ok()
            .filter(|&p| (1..=65535).contains(&p));
        if port.is_none() {
            return Err(format!(
                "server.bind: invalid port {port_str:?} (must be 1-65535)"
            ));
        }
        let is_loopback_ip = host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback());
        if !c.server.allow_insecure_remote && host != "localhost" && !is_loopback_ip {
            return Err(
                "server.bind: non-loopback plaintext HTTP requires allow_insecure_remote=true"
                    .to_string(),
            );
        }
    }

    if c.scheduler.max_concurrent_runs < 1 || c.scheduler.max_concurrent_runs > 1024 {
        return Err("scheduler.max_concurrent_runs: must be between 1 and 1024".to_string());
    }
    if c.scheduler.shutdown_grace < 0 || c.scheduler.shutdown_grace > 3600 {
        return Err("scheduler.shutdown_grace: must be between 0 and 3600".to_string());
    }

    if c.queue.max_items < 1 || c.queue.max_items > 10000 {
        return Err("queue.max_items: must be between 1 and 10000".to_string());
    }
    if c.queue.max_per_job < 1 || c.queue.max_per_job > c.queue.max_items {
        return Err("queue.max_per_job: must be between 1 and queue.max_items".to_string());
    }
    if c.queue.max_bytes < 1 || c.queue.max_bytes > 65536 {
        return Err("queue.max_bytes: must be between 1 and 65536 KiB".to_string());
    }
    if c.queue.max_age < 1 || c.queue.max_age > 7 * 24 * 3600 {
        return Err("queue.max_age: must be between 1 and 604800 seconds".to_string());
    }
    if c.queue.drain_rate < 1 || c.queue.drain_rate > 1000 {
        return Err("queue.drain_rate: must be between 1 and 1000 per second".to_string());
    }
    if c.queue.max_pending_retries < 1 || c.queue.max_pending_retries > 100000 {
        return Err("queue.max_pending_retries: must be between 1 and 100000".to_string());
    }

    if c.storage.keep_runs_default < 1 || c.storage.audit_keep < 1 {
        return Err("storage retention counts must be positive".to_string());
    }
    if c.storage.keep_for_default < 1 {
        return Err("storage.keep_for_default: must be a positive number of days".to_string());
    }
    validate_duration(
        "storage.keep_for_default",
        c.storage.keep_for_default,
        NS_PER_DAY,
    )?;

    cron::parse_timezone(&c.scheduler.timezone)
        .map_err(|e| format!("scheduler.timezone: {e}"))?;

    if c.logs.backend != "file" {
        return Err("logs.backend: only file is supported in v0.1".to_string());
    }
    if c.logs.max_line < 1 || c.logs.max_line > (16 << 10) {
        return Err("logs.max_line: must be between 1 and 16384 KiB".to_string());
    }
    if c.logs.worker_flush_interval < 1 {
        return Err(
            "logs.worker_flush_interval: must be a positive number of minutes".to_string(),
        );
    }
    validate_duration(
        "logs.worker_flush_interval",
        c.logs.worker_flush_interval,
        NS_PER_MINUTE,
    )?;
    if c.logs.db_keep_for < 1 {
        return Err("logs.db_keep_for: must be a positive number of days".to_string());
    }
    validate_duration("logs.db_keep_for", c.logs.db_keep_for, NS_PER_DAY)?;
    validate_clock(&c.logs.db_prune_at).map_err(|e| format!("logs.db_prune_at: {e}"))?;
    if c.logs.db_max_size < 0 || c.logs.db_max_size > MAX_DB_MAX_SIZE_MIB {
        return Err(format!(
            "logs.db_max_size: must be zero (no size budget) or between 1 and {MAX_DB_MAX_SIZE_MIB} MiB"
        ));
    }
    if c.logs.durability != "batch" && c.logs.durability != "frame" {
        return Err(r#"logs.durability: must be "batch" or "frame""#.to_string());
    }
    if c.logs.sync_interval < 100 || c.logs.sync_interval > 60000 {
        return Err("logs.sync_interval: must be between 100 and 60000 milliseconds".to_string());
    }
    if c.logs.sync_max_dirty < 1 || c.logs.sync_max_dirty > 65536 {
        return Err("logs.sync_max_dirty: must be between 1 and 65536 KiB".to_string());
    }
    for (name, value) in [
        ("logs.disk_budget", c.logs.disk_budget),
        ("logs.quarantine_max_size", c.logs.quarantine_max_size),
    ] {
        if value < 0 || value > MAX_DB_MAX_SIZE_MIB {
            return Err(format!(
                "{name}: must be zero (disabled) or between 1 and {MAX_DB_MAX_SIZE_MIB} MiB"
            ));
        }
    }
    if let Some(min_free) = c.logs.disk_min_free {
        if min_free < 0 || min_free > MAX_DB_MAX_SIZE_MIB {
            return Err(format!(
                "logs.disk_min_free: must be zero (disabled) or between 1 and {MAX_DB_MAX_SIZE_MIB} MiB"
            ));
        }
    }
    if c.logs.quarantine_keep_for < 0 {
        return Err(
            "logs.quarantine_keep_for: must be zero (keep forever) or a positive number of days"
                .to_string(),
        );
    }
    validate_duration(
        "logs.quarantine_keep_for",
        c.logs.quarantine_keep_for,
        NS_PER_DAY,
    )?;

    if c.reads.slots < 1 || c.reads.slots > 64 {
        return Err("reads.slots: must be between 1 and 64".to_string());
    }
    if c.reads.budget < 8 || c.reads.budget > 4096 {
        return Err("reads.budget: must be between 8 and 4096 MiB".to_string());
    }
    if c.reads.work_timeout < 1 || c.reads.work_timeout > 300 {
        return Err("reads.work_timeout: must be between 1 and 300 seconds".to_string());
    }
    if c.storage.synchronous != "full" && c.storage.synchronous != "normal" {
        return Err(r#"storage.synchronous: must be "full" or "normal""#.to_string());
    }

    if !c.defaults.name.is_empty()
        || !c.defaults.command.is_empty()
        || c.defaults.argv.as_ref().is_some_and(|v| !v.is_empty())
        || !c.defaults.schedule.is_empty()
        || c.defaults.autostart.is_some()
        || !c.defaults.restart.is_empty()
        || c.defaults.restart_delay != 0
        || c.defaults.healthy_after != 0
        || c.defaults.max_restart_attempts != 0
        || c.defaults.restart_backoff_max != 0
    {
        return Err("defaults: only common job settings are allowed".to_string());
    }

    let mut probe = Definition {
        name: "defaults".to_string(),
        kind: KIND_JOB.to_string(),
        command: "true".to_string(),
        ..Default::default()
    };
    apply_definition_defaults(&mut probe, &c.defaults, ExplicitFlags::default());
    validate_definitions(std::slice::from_mut(&mut probe), &c.scheduler.timezone)
        .map_err(|e| format!("defaults: {e}"))?;

    Ok(())
}

/// Checks before converting configuration units to signed 64-bit nanoseconds
/// (Go `time.Duration` range).
fn validate_duration(field: &str, value: i64, unit_ns: i64) -> Result<(), String> {
    if value > i64::MAX / unit_ns {
        return Err(format!("{field}: duration exceeds supported range"));
    }
    Ok(())
}

/// Splits a `host:port` or `[ipv6]:port` address matching Go's `net.SplitHostPort`.
fn split_host_port(addr: &str) -> Result<(&str, &str), String> {
    let Some(colon) = addr.rfind(':') else {
        return Err(format!("address {addr}: missing port in address"));
    };

    let (host, port) = if let Some(rest) = addr.strip_prefix('[') {
        let Some(end) = rest.find(']') else {
            return Err(format!("address {addr}: missing ']' in address"));
        };
        let host = &rest[..end];
        let after = &rest[end + 1..];
        let Some(port) = after.strip_prefix(':') else {
            return Err(format!("address {addr}: missing port in address"));
        };
        if host.contains('[') || host.contains(']') {
            return Err(format!("address {addr}: unexpected '[' or ']' in address"));
        }
        (host, port)
    } else {
        let host = &addr[..colon];
        let port = &addr[colon + 1..];
        if host.contains(':') {
            return Err(format!("address {addr}: too many colons in address"));
        }
        if host.contains('[') || host.contains(']') {
            return Err(format!("address {addr}: unexpected '[' or ']' in address"));
        }
        (host, port)
    };

    if port.contains(':') || port.contains('[') || port.contains(']') {
        return Err(format!("address {addr}: invalid port syntax"));
    }
    Ok((host, port))
}

/// Validates all 29 definition invariants from Go's `internal/config/config.go`
/// and fills empty `timezone` fields from `scheduler_timezone`.
pub fn validate_definitions(
    definitions: &mut [Definition],
    scheduler_timezone: &str,
) -> Result<(), String> {
    let mut seen = HashSet::with_capacity(definitions.len());

    for d in definitions.iter_mut() {
        // 1. Name pattern.
        if !model::validate_name(&d.name) {
            return Err(format!("invalid definition name {:?}", d.name));
        }
        // 2. Uniqueness.
        if !seen.insert(d.name.clone()) {
            return Err(format!("duplicate definition {:?}", d.name));
        }
        // 3. Kind.
        if d.kind != KIND_JOB && d.kind != KIND_WORKER {
            return Err(format!("{}.kind must be job or worker", d.name));
        }
        // 4. Command XOR argv.
        let has_command = !d.command.is_empty();
        let has_argv = d.argv.as_ref().is_some_and(|v| !v.is_empty());
        if has_command == has_argv {
            return Err(format!(
                "{}: exactly one of command or argv is required",
                d.name
            ));
        }
        // 5. Non-empty argv[0].
        if let Some(argv) = &d.argv {
            if !argv.is_empty() && argv[0].is_empty() {
                return Err(format!("{}.argv[0]: executable cannot be empty", d.name));
            }
        }
        // 6. Duration bounds and overflow checks.
        for (field, value) in [
            ("timeout", d.timeout),
            ("grace", d.grace),
            ("restart_delay", d.restart_delay),
            ("healthy_after", d.healthy_after),
        ] {
            if value < 0 || (field != "timeout" && value == 0) {
                return Err(format!(
                    "{}.{field}: must be positive seconds (timeout may be zero)",
                    d.name
                ));
            }
            validate_duration(&format!("{}.{field}", d.name), value, NS_PER_SECOND)?;
        }
        // 7. env_base.
        if d.env_base != "clean" && d.env_base != "inherit" {
            return Err(format!("{}.env_base must be clean or inherit", d.name));
        }
        // 8. restart policy.
        if d.restart != "always" && d.restart != "on-failure" && d.restart != "never" {
            return Err(format!(
                "{}.restart must be always, on-failure, or never",
                d.name
            ));
        }
        // 9. retries bounds.
        if d.retries < 0 || d.retries > 1000 {
            return Err(format!("{}.retries must be between 0 and 1000", d.name));
        }
        // 10. job retry_delay bounds.
        if d.kind == KIND_JOB && (d.retry_delay < 1 || d.retry_delay > 86400) {
            return Err(format!(
                "{}.retry_delay must be between 1 and 86400 seconds",
                d.name
            ));
        }
        // 11. worker cannot have retries.
        if d.kind == KIND_WORKER && d.retries != 0 {
            return Err(format!("worker {} cannot have retries", d.name));
        }
        // 12. worker cannot have retry_delay.
        if d.kind == KIND_WORKER && d.retry_delay != 0 {
            return Err(format!("worker {} cannot have retry_delay", d.name));
        }
        // 13. max_restart_attempts.
        if d.max_restart_attempts < 1 || d.max_restart_attempts > 1000 {
            return Err(format!(
                "{}.max_restart_attempts must be between 1 and 1000",
                d.name
            ));
        }
        // 14. restart_backoff_max.
        if d.restart_backoff_max != 0
            && (d.restart_backoff_max < d.restart_delay || d.restart_backoff_max > 86400)
        {
            return Err(format!(
                "{}.restart_backoff_max must be 0 or between restart_delay and 86400 seconds",
                d.name
            ));
        }
        // 15. success_codes.
        if let Some(codes) = &d.success_codes {
            for &code in codes {
                if !(0..=255).contains(&code) {
                    return Err(format!(
                        "{}.success_codes values must be between 0 and 255",
                        d.name
                    ));
                }
            }
        }
        // 16. keep_runs.
        if d.keep_runs < 0 {
            return Err(format!("{}.keep_runs must be nonnegative", d.name));
        }
        // 17. priority unsupported.
        if d.priority != 0 {
            return Err(format!("{}.priority is not supported", d.name));
        }
        // 18. run_on_start restricted to config-owned unscheduled jobs ([[init]]).
        if d.run_on_start
            && (d.source != SOURCE_CONFIG || d.kind != KIND_JOB || !d.schedule.is_empty())
        {
            return Err(format!("{}.run_on_start is not supported", d.name));
        }
        // 19. job schedule.
        if d.kind == KIND_JOB && !d.schedule.is_empty() {
            validate_schedule(&d.schedule)
                .map_err(|e| format!("{}.schedule: {e}", d.name))?;
        }
        // 20. timezone fallback & validation.
        if d.timezone.is_empty() {
            d.timezone = scheduler_timezone.to_string();
        }
        cron::parse_timezone(&d.timezone).map_err(|e| format!("{}.timezone: {e}", d.name))?;
        // 21. catch_up.
        if d.catch_up != "none" && d.catch_up != "latest" {
            return Err(format!("{}.catch_up must be none or latest", d.name));
        }
        // 22. on_overlap.
        if d.on_overlap != "skip" && d.on_overlap != "parallel" {
            return Err(format!("{}.on_overlap must be skip or parallel", d.name));
        }
        // 23. on_history_unavailable.
        if d.kind == KIND_WORKER && !d.on_history_unavailable.is_empty() {
            return Err(format!(
                "worker {} cannot have on_history_unavailable",
                d.name
            ));
        }
        if !d.on_history_unavailable.is_empty()
            && d.on_history_unavailable != "run"
            && d.on_history_unavailable != "skip"
        {
            return Err(format!(
                "{}.on_history_unavailable must be run or skip",
                d.name
            ));
        }
        // 24. log_on_full.
        if d.log_on_full != "drop_old" && d.log_on_full != "drop_new" {
            return Err(format!(
                "{}.log_on_full must be drop_old or drop_new",
                d.name
            ));
        }
        // 25. stop_signal (validated without mutating original string).
        if !valid_signal(&d.stop_signal) {
            return Err(format!(
                "{}.stop_signal must be one of INT, HUP, QUIT, USR1, USR2, TERM, KILL",
                d.name
            ));
        }
        // 26. keep_for.
        if d.keep_for < 0 {
            return Err(format!(
                "{}.keep_for must be a nonnegative number of days",
                d.name
            ));
        }
        validate_duration(&format!("{}.keep_for", d.name), d.keep_for, NS_PER_DAY)?;
        // 27. log_max.
        if d.log_max < 0 || d.log_max > (1 << 20) {
            return Err(format!(
                "{}.log_max must be between 0 and 1048576 MiB (0 uses default)",
                d.name
            ));
        }
        // 28. env_file absolute path.
        if !d.env_file.is_empty() && !Path::new(&d.env_file).is_absolute() {
            return Err(format!("{}.env_file must be an absolute path", d.name));
        }
        // 29. env keys, secret_env refs, worker schedule, and run_as.
        if let Some(env) = &d.env {
            for key in env.keys() {
                if !valid_env_key(key) {
                    return Err(format!("{}.env: invalid variable name {:?}", d.name, key));
                }
            }
        }
        if let Some(secret_env) = &d.secret_env {
            for (key, ref_val) in secret_env {
                if !valid_env_key(key) || !valid_secret_ref(ref_val) {
                    return Err(format!(
                        "{}.secret_env.{} must be env:NAME or file:/absolute/path",
                        d.name, key
                    ));
                }
            }
        }
        if d.kind == KIND_WORKER && !d.schedule.is_empty() {
            return Err(format!("worker {} cannot have schedule", d.name));
        }
        validate_run_as(&d.run_as).map_err(|e| format!("{}.run_as: {e}", d.name))?;
    }

    Ok(())
}

/// Reports whether `stop_signal` names a signal the executor can send.
/// Values may omit the `"SIG"` prefix; the original string is not mutated.
pub fn valid_signal(value: &str) -> bool {
    matches!(
        value.strip_prefix("SIG").unwrap_or(value),
        "INT" | "HUP" | "QUIT" | "USR1" | "USR2" | "TERM" | "KILL"
    )
}

/// Validates a daily local time of the form `"HH:MM"` (`00:00`–`23:59`).
pub fn validate_clock(value: &str) -> Result<(), String> {
    let b = value.as_bytes();
    let ok = b.len() == 5
        && b[2] == b':'
        && ((matches!(b[0], b'0'..=b'1') && b[1].is_ascii_digit())
            || (b[0] == b'2' && matches!(b[1], b'0'..=b'3')))
        && matches!(b[3], b'0'..=b'5')
        && b[4].is_ascii_digit();
    if !ok {
        return Err("must be HH:MM (00:00-23:59)".to_string());
    }
    Ok(())
}

/// Validates a cron schedule, descriptor, or `@every <dur>` expression.
pub fn validate_schedule(value: &str) -> Result<(), String> {
    cron::validate_schedule(value)
}

fn valid_env_key(key: &str) -> bool {
    !key.is_empty() && !key.contains('=') && !key.contains('\0')
}

fn valid_secret_ref(ref_val: &str) -> bool {
    if let Some(name) = ref_val.strip_prefix("env:") {
        return valid_env_key(name);
    }
    if let Some(path) = ref_val.strip_prefix("file:") {
        return Path::new(path).is_absolute();
    }
    false
}

/// Validates a `run_as` specification (`user` or `user:group`, by name or numeric
/// ID) against the current process's effective UID and system passwd/group DB.
pub fn validate_run_as(value: &str) -> Result<(), String> {
    let euid = unsafe { libc::geteuid() };
    validate_run_as_for_euid(value, euid)
}

fn validate_run_as_for_euid(value: &str, euid: u32) -> Result<(), String> {
    validate_run_as_privilege(value, euid)?;
    if value.is_empty() {
        return Ok(());
    }
    let (name, group) = match value.split_once(':') {
        Some((n, g)) => (n, Some(g)),
        None => (value, None),
    };
    if name.is_empty() {
        return Err("user is required".to_string());
    }
    if let Ok(uid_i64) = name.parse::<i64>() {
        let uid = u32::try_from(uid_i64)
            .map_err(|_| format!("user: unknown userid {name}"))?;
        if !lookup_uid(uid) {
            return Err(format!("user: unknown userid {name}"));
        }
    } else if !lookup_user(name) {
        return Err(format!("user: unknown user {name}"));
    }

    let Some(group) = group else {
        return Ok(());
    };
    if group.is_empty() {
        return Err("group cannot be empty after ':'".to_string());
    }
    if !lookup_group(group) {
        let by_gid = group
            .parse::<i64>()
            .ok()
            .and_then(|g| u32::try_from(g).ok())
            .is_some_and(lookup_gid);
        if !by_gid {
            return Err(format!("group: unknown group {group}"));
        }
    }
    Ok(())
}

fn validate_run_as_privilege(value: &str, euid: u32) -> Result<(), String> {
    if !value.is_empty() && euid != 0 {
        return Err("requires a root daemon".to_string());
    }
    Ok(())
}

fn lookup_user(name: &str) -> bool {
    let Ok(c_name) = CString::new(name) else {
        return false;
    };
    let mut pwd = std::mem::MaybeUninit::<libc::passwd>::uninit();
    let mut buf_len = 1024usize;
    loop {
        let mut buf = vec![0 as libc::c_char; buf_len];
        let mut result: *mut libc::passwd = std::ptr::null_mut();
        let rc = unsafe {
            libc::getpwnam_r(
                c_name.as_ptr(),
                pwd.as_mut_ptr(),
                buf.as_mut_ptr(),
                buf.len(),
                &mut result,
            )
        };
        if rc == libc::ERANGE && buf_len < (1 << 20) {
            buf_len *= 2;
            continue;
        }
        return rc == 0 && !result.is_null();
    }
}

fn lookup_uid(uid: u32) -> bool {
    let mut pwd = std::mem::MaybeUninit::<libc::passwd>::uninit();
    let mut buf_len = 1024usize;
    loop {
        let mut buf = vec![0 as libc::c_char; buf_len];
        let mut result: *mut libc::passwd = std::ptr::null_mut();
        let rc = unsafe {
            libc::getpwuid_r(
                uid as libc::uid_t,
                pwd.as_mut_ptr(),
                buf.as_mut_ptr(),
                buf.len(),
                &mut result,
            )
        };
        if rc == libc::ERANGE && buf_len < (1 << 20) {
            buf_len *= 2;
            continue;
        }
        return rc == 0 && !result.is_null();
    }
}

fn lookup_group(name: &str) -> bool {
    let Ok(c_name) = CString::new(name) else {
        return false;
    };
    let mut grp = std::mem::MaybeUninit::<libc::group>::uninit();
    let mut buf_len = 1024usize;
    loop {
        let mut buf = vec![0 as libc::c_char; buf_len];
        let mut result: *mut libc::group = std::ptr::null_mut();
        let rc = unsafe {
            libc::getgrnam_r(
                c_name.as_ptr(),
                grp.as_mut_ptr(),
                buf.as_mut_ptr(),
                buf.len(),
                &mut result,
            )
        };
        if rc == libc::ERANGE && buf_len < (1 << 20) {
            buf_len *= 2;
            continue;
        }
        return rc == 0 && !result.is_null();
    }
}

fn lookup_gid(gid: u32) -> bool {
    let mut grp = std::mem::MaybeUninit::<libc::group>::uninit();
    let mut buf_len = 1024usize;
    loop {
        let mut buf = vec![0 as libc::c_char; buf_len];
        let mut result: *mut libc::group = std::ptr::null_mut();
        let rc = unsafe {
            libc::getgrgid_r(
                gid as libc::gid_t,
                grp.as_mut_ptr(),
                buf.as_mut_ptr(),
                buf.len(),
                &mut result,
            )
        };
        if rc == libc::ERANGE && buf_len < (1 << 20) {
            buf_len *= 2;
            continue;
        }
        return rc == 0 && !result.is_null();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::CStr;

    fn load_str(content: &str) -> Result<Config, String> {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("minicrond.toml");
        std::fs::write(&path, content).expect("write config");
        Config::load(&path)
    }

    #[test]
    fn load_settings_only_and_defaults() {
        let cfg = load_str("[server]\nbind='127.0.0.1:9000'\n[scheduler]\ntimezone='UTC'\n")
            .expect("valid settings");
        assert_eq!(cfg.server.bind, "127.0.0.1:9000");
        assert!(cfg.server.tcp_on());
        assert!(cfg.server.unix_on());
        assert_eq!(cfg.scheduler.max_concurrent_runs, 32);
        assert_eq!(cfg.scheduler.shutdown_grace, 0);
        assert_eq!(cfg.storage.keep_runs_default, 10000);
        assert_eq!(cfg.storage.keep_for_default, 7);
        assert_eq!(cfg.storage.audit_keep, 10000);
        assert_eq!(cfg.storage.synchronous, "full");
        assert_eq!(cfg.logs.backend, "file");
        assert_eq!(cfg.logs.max_line, 256);
        assert_eq!(cfg.logs.worker_flush_interval, 15);
        assert_eq!(cfg.logs.db_keep_for, 30);
        assert_eq!(cfg.logs.db_prune_at, "03:30");
        assert_eq!(cfg.logs.db_max_size, 0);
        assert_eq!(cfg.logs.durability, "batch");
        assert_eq!(cfg.logs.sync_interval, 2000);
        assert_eq!(cfg.logs.sync_max_dirty, 1024);
        assert_eq!(cfg.logs.disk_budget, 0);
        assert_eq!(cfg.logs.disk_min_free, Some(DEFAULT_DISK_MIN_FREE_MIB));
        assert_eq!(cfg.logs.disk_min_free_bytes(), 512 << 20);
        assert_eq!(cfg.logs.quarantine_keep_for, 0);
        assert_eq!(cfg.logs.quarantine_max_size, 0);
        assert_eq!(cfg.reads.slots, 4);
        assert_eq!(cfg.reads.budget, 32);
        assert_eq!(cfg.reads.budget_bytes(), 32 << 20);
        assert_eq!(cfg.reads.work_timeout, 20);
    }

    #[test]
    fn unix_only_config_requires_socket_and_ignores_unused_bind() {
        let cfg = load_str("[server]\ntcp_enabled=false\nbind='not a TCP address'\n")
            .expect("unix-only config should succeed");
        assert!(!cfg.server.tcp_on());
        assert!(cfg.server.unix_on());

        let err = load_str("[server]\ntcp_enabled=false\nunix_socket=false\n")
            .expect_err("both disabled must fail");
        assert!(err.contains("cannot both be false"), "err={err}");

        let err = load_str("[server]\ntcp_enabled=true\nbind='not a TCP address'\n")
            .expect_err("invalid TCP bind must fail");
        assert!(err.contains("server.bind"), "err={err}");
    }

    #[test]
    fn validate_server_bind_ports_and_loopback() {
        for (bind, want_err) in [
            ("127.0.0.1:7423", false),
            ("127.0.0.1:1", false),
            ("127.0.0.1:65535", false),
            ("localhost:8080", false),
            ("[::1]:7423", false),
            ("127.0.0.1:0", true),
            ("127.0.0.1:-1", true),
            ("127.0.0.1:65536", true),
            ("127.0.0.1:99999", true),
            ("127.0.0.1:abc", true),
            ("127.0.0.1:", true),
            ("0.0.0.0:7423", true),
            ("[::]:7423", true),
            (":7423", true),
            ("::1:7423", true),
        ] {
            let res = Config::parse_toml(&format!("[server]\nbind = {bind:?}\n"));
            assert_eq!(res.is_err(), want_err, "bind={bind:?} res={res:?}");
            if let Err(err) = res {
                assert!(err.contains("server.bind"), "bind={bind:?} err={err}");
            }
        }

        // Non-loopback allowed when allow_insecure_remote = true.
        let cfg = Config::parse_toml(
            "[server]\nbind = '0.0.0.0:7423'\nallow_insecure_remote = true\n",
        )
        .expect("allow_insecure_remote should permit non-loopback");
        assert!(cfg.server.allow_insecure_remote);
    }

    #[test]
    fn load_config_definitions_and_reject_removed_sections() {
        let cfg = Config::parse_toml(
            r#"
[defaults]
shell = '/bin/bash'

[[init]]
name = 'prepare'
command = 'true'

[[job]]
name = 'tick'
command = 'true'
schedule = '@every 1m'

[[worker]]
name = 'serve'
command = 'sleep 60'
"#,
        )
        .expect("valid config definitions");

        assert_eq!(cfg.definitions().len(), 3);
        assert!(cfg.init[0].run_on_start);
        assert_eq!(cfg.init[0].schedule, "");
        assert_eq!(cfg.init[0].source, SOURCE_CONFIG);
        assert_eq!(cfg.init[0].kind, KIND_JOB);
        assert_eq!(cfg.jobs[0].shell, "/bin/bash");
        assert_eq!(cfg.workers[0].kind, KIND_WORKER);

        for invalid in [
            "[include]\npaths=['jobs/*.toml']\n",
            "[[alert_channel]]\nname='ops'\ntype='telegram'\nbot_token='env:BOT_TOKEN'\nchat_id='123'\n",
            "[[init]]\nname='same'\ncommand='true'\n[[job]]\nname='same'\ncommand='true'\nschedule='@daily'\n",
            "[[init]]\nname='bad'\ncommand='true'\nschedule='@daily'\n",
            "[[init]]\nname='bad'\ncommand='true'\nretries=1\n",
            "[[job]]\nname='bad'\ncommand='true'\nrun_on_start=true\nschedule='@daily'\n",
            "[[job]]\nname='bad'\ncommand='true'\n",
            "[[job]]\nname='bad'\nkind='job'\ncommand='true'\nschedule='@daily'\n",
            "[[job]]\nname='bad'\nsource='config'\ncommand='true'\nschedule='@daily'\n",
            "[[job]]\nname='bad'\ndefinition_id=1\ncommand='true'\nschedule='@daily'\n",
        ] {
            assert!(
                Config::parse_toml(invalid).is_err(),
                "accepted invalid config: {invalid:?}"
            );
        }
    }

    #[test]
    fn defaults_forbidden_keys_and_isolation() {
        let cfg = Config::parse_toml(
            r#"
[defaults]
shell = '/bin/bash'
retries = 3
retry_delay = 12
[defaults.env]
FOO = 'bar'
"#,
        )
        .expect("valid defaults");

        let mut job = Definition {
            name: "job".into(),
            command: "true".into(),
            ..Default::default()
        };
        validate_definition(&mut job, Some(&cfg.defaults)).expect("valid job");
        assert_eq!(job.shell, "/bin/bash");
        assert_eq!(job.retries, 3);
        assert_eq!(job.retry_delay, 12);
        assert_eq!(
            job.env.as_ref().and_then(|e| e.get("FOO")).map(String::as_str),
            Some("bar")
        );

        let mut worker = Definition {
            name: "worker".into(),
            kind: KIND_WORKER.into(),
            command: "true".into(),
            ..Default::default()
        };
        validate_definition(&mut worker, Some(&cfg.defaults)).expect("valid worker");
        assert_eq!(worker.shell, "/bin/bash");
        assert_eq!(worker.retries, 0);
        assert_eq!(worker.retry_delay, 0);

        for invalid in [
            "[defaults]\nretries=-1\n",
            "[defaults]\nname='x'\n",
            "[defaults]\ncommand='true'\n",
            "[defaults]\nargv=['true']\n",
            "[defaults]\nschedule='@daily'\n",
            "[defaults]\nautostart=false\n",
            "[defaults]\nrestart='never'\n",
            "[defaults]\nrestart_delay=5\n",
            "[defaults]\nhealthy_after=10\n",
            "[defaults]\nmax_restart_attempts=3\n",
            "[defaults]\nrestart_backoff_max=60\n",
            "[defaults]\nunknown=1\n",
        ] {
            assert!(
                Config::parse_toml(invalid).is_err(),
                "expected invalid defaults: {invalid}"
            );
        }
    }

    #[test]
    fn explicit_zero_overrides_defaults_in_load_import_and_api() {
        let cfg = Config::parse_toml(
            r#"
[defaults]
timeout = 60
retries = 3

[[init]]
name = "prepare"
command = "true"
timeout = 0

[[init]]
name = "prepare-default"
command = "true"

[[job]]
name = "explicit"
command = "true"
schedule = "@every 1m"
timeout = 0
retries = 0

[[job]]
name = "omitted"
command = "true"
schedule = "@every 1m"
"#,
        )
        .expect("load explicit zero");
        assert_eq!(cfg.init[0].timeout, 0);
        assert_eq!(cfg.init[1].timeout, 60);
        assert_eq!(cfg.init[1].retries, 0);
        assert_eq!(cfg.jobs[0].timeout, 0);
        assert_eq!(cfg.jobs[0].retries, 0);
        assert_eq!(cfg.jobs[1].timeout, 60);
        assert_eq!(cfg.jobs[1].retries, 3);

        // ParseImport with global defaults.
        let global = Definition {
            timeout: 60,
            retries: 3,
            ..Default::default()
        };
        let defs = parse_import(
            r#"
[[job]]
name = "explicit"
command = "true"
timeout = 0
retries = 0

[[job]]
name = "omitted"
command = "true"

[[job]]
name = "set"
command = "true"
timeout = 5
retries = 1
"#,
            Some(&global),
        )
        .expect("parse import");
        assert_eq!((defs[0].timeout, defs[0].retries), (0, 0));
        assert_eq!((defs[1].timeout, defs[1].retries), (60, 3));
        assert_eq!((defs[2].timeout, defs[2].retries), (5, 1));

        // Bundle defaults vs explicit zero and global defaults.
        let bundle = r#"
[defaults]
timeout = 30
retries = 2

[[job]]
name = "explicit"
command = "true"
timeout = 0
retries = 0

[[job]]
name = "omitted"
command = "true"

[[worker]]
name = "w-explicit"
command = "true"
timeout = 0

[[worker]]
name = "w-omitted"
command = "true"
"#;
        for g in [None, Some(&global)] {
            let defs = parse_import(bundle, g).expect("bundle import");
            assert_eq!((defs[0].timeout, defs[0].retries), (0, 0));
            assert_eq!((defs[1].timeout, defs[1].retries), (30, 2));
            assert_eq!(defs[2].timeout, 0);
            assert_eq!(defs[3].timeout, 30);
        }

        // JSON API DefinitionInput decode & EditableInput round-trip.
        let in_zero: DefinitionInput =
            serde_json::from_str(r#"{"name":"a","command":"true","timeout":0,"retries":0}"#)
                .expect("decode explicit zero");
        let saved = validate_definition_input(in_zero, Some(&global)).expect("validate");
        assert_eq!((saved.timeout, saved.retries), (0, 0));

        let in_omitted: DefinitionInput =
            serde_json::from_str(r#"{"name":"a","command":"true"}"#).expect("decode omitted");
        let inherited = validate_definition_input(in_omitted, Some(&global)).expect("validate");
        assert_eq!((inherited.timeout, inherited.retries), (60, 3));

        // Unknown JSON field rejected.
        assert!(
            serde_json::from_str::<DefinitionInput>(
                r#"{"name":"a","command":"true","bogus":1}"#
            )
            .is_err()
        );

        // EditableInput preserves explicit zeros when defaults are nonzero.
        let edit_json = serde_json::to_string(&editable_input(&saved, Some(&global)))
            .expect("serialize editable");
        assert!(edit_json.contains(r#""timeout":0"#), "json={edit_json}");
        assert!(edit_json.contains(r#""retries":0"#), "json={edit_json}");

        let back: DefinitionInput = serde_json::from_str(&edit_json).expect("decode editable");
        let again = validate_definition_input(back, Some(&global)).expect("revalidate");
        assert_eq!((again.timeout, again.retries), (0, 0));

        // Without nonzero defaults, zeros are omitted.
        let plain = editable_input(
            &Definition {
                name: "a".into(),
                command: "true".into(),
                kind: KIND_JOB.into(),
                ..Default::default()
            },
            None,
        );
        assert_eq!(plain.timeout, None);
        assert_eq!(plain.retries, None);
        let plain_json = serde_json::to_string(&plain).expect("serialize plain");
        assert!(!plain_json.contains(r#""timeout""#));
        assert!(!plain_json.contains(r#""retries""#));
    }

    #[test]
    fn export_toml_round_trips_through_parse_import() {
        let defaults = Definition {
            timeout: 60,
            retries: 3,
            timezone: "Asia/Ho_Chi_Minh".into(),
            ..Default::default()
        };

        let mut env = BTreeMap::new();
        env.insert("FOO".into(), "bar".into());
        let mut secret_env = BTreeMap::new();
        secret_env.insert("TOK".into(), "env:SECRET_TOK".into());
        let mut labels = BTreeMap::new();
        labels.insert("team".into(), "ops".into());

        let job_explicit_zero = validate_definition_input(
            DefinitionInput {
                definition: Definition {
                    name: "explicit".into(),
                    kind: KIND_JOB.into(),
                    source: "api".into(),
                    command: "echo hi".into(),
                    schedule: "@every 1h".into(),
                    on_history_unavailable: "skip".into(),
                    env: Some(env.clone()),
                    secret_env: Some(secret_env),
                    labels: Some(labels),
                    alerts: Some(vec!["ops".into()]),
                    ..Default::default()
                },
                timeout: Some(0),
                retries: Some(0),
            },
            Some(&defaults),
        )
        .expect("valid job");

        let job_inherited = validate_definition_input(
            DefinitionInput {
                definition: Definition {
                    name: "omitted".into(),
                    kind: KIND_JOB.into(),
                    source: "api".into(),
                    command: "true".into(),
                    schedule: "@every 1h".into(),
                    ..Default::default()
                },
                timeout: None,
                retries: None,
            },
            Some(&defaults),
        )
        .expect("valid job 2");

        let worker_explicit_zero = validate_definition_input(
            DefinitionInput {
                definition: Definition {
                    name: "worker-a".into(),
                    kind: KIND_WORKER.into(),
                    source: "api".into(),
                    argv: Some(vec!["/bin/sleep".into(), "60".into()]),
                    env: Some(env),
                    autostart: Some(false),
                    restart: "on-failure".into(),
                    restart_backoff_max: 60,
                    ..Default::default()
                },
                timeout: Some(0),
                retries: None,
            },
            Some(&defaults),
        )
        .expect("valid worker");

        let config_init = Definition {
            name: "init-cfg".into(),
            kind: KIND_JOB.into(),
            source: SOURCE_CONFIG.into(),
            command: "true".into(),
            run_on_start: true,
            ..Default::default()
        };

        let toml_out = export_toml(&[
            job_explicit_zero.clone(),
            job_inherited.clone(),
            worker_explicit_zero.clone(),
            config_init,
        ])
        .expect("export toml");

        // Config-owned definitions are excluded.
        assert!(!toml_out.contains("init-cfg"), "toml=\n{toml_out}");

        // Re-import with nonzero defaults preserves explicit zeros and all fields.
        let imported = parse_import(&toml_out, Some(&defaults))
            .unwrap_or_else(|e| panic!("re-import failed: {e}\n{toml_out}"));
        assert_eq!(imported.len(), 3);

        let by_name: BTreeMap<String, Definition> = imported
            .into_iter()
            .map(|d| (d.name.clone(), d))
            .collect();
        assert_eq!(by_name["explicit"].timeout, 0);
        assert_eq!(by_name["explicit"].retries, 0);
        assert_eq!(by_name["explicit"].on_history_unavailable, "skip");
        assert_eq!(by_name["omitted"].timeout, 60);
        assert_eq!(by_name["omitted"].retries, 3);
        assert_eq!(by_name["worker-a"].timeout, 0);
        assert_eq!(by_name["worker-a"].retries, 0);
        assert_eq!(by_name["worker-a"].autostart, Some(false));
        assert_eq!(by_name["worker-a"].restart, "on-failure");
        assert_eq!(by_name["worker-a"].restart_backoff_max, 60);

        // Empty export round-trips cleanly.
        let empty = export_toml(&[]).expect("empty export");
        assert!(parse_import(&empty, None).expect("empty import").is_empty());
    }

    #[test]
    fn disk_budget_and_min_free_explicit_zero_vs_omitted() {
        // Omitted -> default 512 MiB.
        let cfg = Config::parse_toml("").expect("empty config");
        assert_eq!(cfg.logs.disk_budget_bytes(), 0);
        assert_eq!(cfg.logs.disk_min_free, Some(512));
        assert_eq!(cfg.logs.disk_min_free_bytes(), 512 << 20);
        assert_eq!(cfg.logs.quarantine_max_bytes(), 0);
        assert_eq!(cfg.logs.quarantine_keep_duration(), Duration::ZERO);

        // Explicit 0 disables headroom.
        let cfg = Config::parse_toml("[logs]\ndisk_min_free = 0\n").expect("explicit zero");
        assert_eq!(cfg.logs.disk_min_free, Some(0));
        assert_eq!(cfg.logs.disk_min_free_bytes(), 0);

        // Explicit settings.
        let cfg = Config::parse_toml(
            "[logs]\ndisk_budget=2048\ndisk_min_free=1024\nquarantine_keep_for=14\nquarantine_max_size=256\n",
        )
        .expect("explicit disk budget");
        assert_eq!(cfg.logs.disk_budget_bytes(), 2048 << 20);
        assert_eq!(cfg.logs.disk_min_free_bytes(), 1024 << 20);
        assert_eq!(cfg.logs.quarantine_max_bytes(), 256 << 20);
        assert_eq!(
            cfg.logs.quarantine_keep_duration(),
            Duration::from_secs(14 * 86_400)
        );

        // Maximum values and saturation.
        let cfg = Config::parse_toml(
            "[logs]\ndb_max_size=1073741824\ndisk_budget=1073741824\ndisk_min_free=1073741824\nquarantine_max_size=1073741824\n",
        )
        .expect("max values");
        assert_eq!(cfg.logs.max_size_bytes(), 1i64 << 50);
        assert_eq!(cfg.logs.disk_budget_bytes(), 1i64 << 50);
        assert_eq!(cfg.logs.disk_min_free_bytes(), 1i64 << 50);
        assert_eq!(cfg.logs.quarantine_max_bytes(), 1i64 << 50);

        assert_eq!(
            LogConfig {
                db_max_size: i64::MAX,
                ..Default::default()
            }
            .max_size_bytes(),
            i64::MAX
        );
        assert_eq!(
            LogConfig {
                db_max_size: (i64::MAX >> 20) + 1,
                ..Default::default()
            }
            .max_size_bytes(),
            i64::MAX
        );
        assert_eq!(
            LogConfig {
                db_max_size: -1,
                ..Default::default()
            }
            .max_size_bytes(),
            0
        );

        // Invalid values rejected.
        for bad in [
            "db_max_size=-1",
            "db_max_size=1073741825",
            "db_max_size=17592186044416", // 1<<44
            "disk_budget=-1",
            "disk_budget=1073741825",
            "disk_budget='5GiB'",
            "disk_min_free=-1",
            "disk_min_free=1073741825",
            "disk_min_free='512MiB'",
            "quarantine_keep_for=-1",
            "quarantine_keep_for='30d'",
            "quarantine_keep_for=9223372036854775807",
            "quarantine_max_size=-1",
            "quarantine_max_size=1073741825",
            "durability='always'",
            "sync_interval=99",
            "sync_interval=60001",
            "sync_max_dirty=-1",
            "sync_max_dirty=65537",
            "max_line=-1",
            "max_line=16385",
            "db_prune_at='25:00'",
            "db_prune_at='3:30'",
            "backend='sqlite'",
        ] {
            assert!(
                Config::parse_toml(&format!("[logs]\n{bad}\n")).is_err(),
                "expected invalid logs config for {bad}"
            );
        }
    }

    #[test]
    fn queue_and_reads_defaults_and_validation() {
        let cfg = Config::parse_toml("").expect("defaults");
        assert!(cfg.queue.on());
        assert_eq!(cfg.queue.max_items, 100);
        assert_eq!(cfg.queue.max_per_job, 25);
        assert_eq!(cfg.queue.max_bytes, 256);
        assert_eq!(cfg.queue.max_age, 900);
        assert_eq!(cfg.queue.drain_rate, 5);
        assert_eq!(cfg.queue.max_pending_retries, 500);

        let cfg = Config::parse_toml("[queue]\nenabled=false\nmax_items=10\nmax_age=60\n")
            .expect("custom queue");
        assert!(!cfg.queue.on());
        assert_eq!(cfg.queue.max_items, 10);
        assert_eq!(cfg.queue.max_per_job, 10);
        assert_eq!(cfg.queue.max_age, 60);

        for bad in [
            "max_items=-1",
            "max_items=10001",
            "max_items=10\nmax_per_job=11",
            "max_per_job=-1",
            "max_bytes=-1",
            "max_bytes=65537",
            "max_age=-1",
            "max_age=604801",
            "max_age='15m'",
            "drain_rate=-1",
            "drain_rate=1001",
            "max_pending_retries=-1",
            "max_pending_retries=100001",
            "unknown=1",
        ] {
            assert!(
                Config::parse_toml(&format!("[queue]\n{bad}\n")).is_err(),
                "expected invalid queue config for {bad}"
            );
        }

        let cfg = Config::parse_toml("[reads]\nslots=8\nbudget=128\nwork_timeout=60\n")
            .expect("explicit reads");
        assert_eq!(
            cfg.reads,
            ReadConfig {
                slots: 8,
                budget: 128,
                work_timeout: 60
            }
        );

        for bad in [
            "slots=-1",
            "slots=65",
            "budget=7",
            "budget=4097",
            "work_timeout=-1",
            "work_timeout=301",
            "slots='4'",
            "unknown=1",
        ] {
            assert!(
                Config::parse_toml(&format!("[reads]\n{bad}\n")).is_err(),
                "expected invalid reads config for {bad}"
            );
        }
    }

    #[test]
    fn duration_overflow_guards() {
        let max_seconds = i64::MAX / NS_PER_SECOND;
        let max_minutes = i64::MAX / NS_PER_MINUTE;
        let max_days = i64::MAX / NS_PER_DAY;

        for (field, limit) in [
            ("timeout", max_seconds),
            ("grace", max_seconds),
            ("restart_delay", max_seconds),
            ("healthy_after", max_seconds),
            ("keep_for", max_days),
        ] {
            let ok = parse_import(
                &format!("[[job]]\nname='bounded'\ncommand='true'\n{field}={limit}\n"),
                None,
            );
            assert!(ok.is_ok(), "{field}={limit} rejected: {ok:?}");

            let err = parse_import(
                &format!(
                    "[[job]]\nname='bounded'\ncommand='true'\n{field}={}\n",
                    limit + 1
                ),
                None,
            )
            .expect_err("overflow must be rejected");
            assert!(err.contains(field), "{field} overflow err={err}");
        }

        for (section, field, limit) in [
            ("storage", "keep_for_default", max_days),
            ("logs", "worker_flush_interval", max_minutes),
            ("logs", "db_keep_for", max_days),
        ] {
            let ok = Config::parse_toml(&format!("[{section}]\n{field}={limit}\n"));
            assert!(ok.is_ok(), "{section}.{field}={limit} rejected: {ok:?}");

            let err = Config::parse_toml(&format!("[{section}]\n{field}={}\n", limit + 1))
                .expect_err("overflow must be rejected");
            assert!(err.contains(field), "{section}.{field} overflow err={err}");
        }
    }

    #[test]
    fn effective_job_defaults_timezone_and_import() {
        assert_eq!(
            Config::parse_toml("[scheduler]\ntimezone='Asia/Ho_Chi_Minh'\n")
                .unwrap()
                .effective_job_defaults()
                .timezone,
            "Asia/Ho_Chi_Minh"
        );
        assert_eq!(
            Config::parse_toml(
                "[scheduler]\ntimezone='Asia/Ho_Chi_Minh'\n[defaults]\ntimezone='Europe/Berlin'\n"
            )
            .unwrap()
            .effective_job_defaults()
            .timezone,
            "Europe/Berlin"
        );
        assert_eq!(
            Config::parse_toml("[server]\nunix_socket=true\n")
                .unwrap()
                .effective_job_defaults()
                .timezone,
            "UTC"
        );

        let defaults = Config::parse_toml("[scheduler]\ntimezone='Asia/Ho_Chi_Minh'\n")
            .unwrap()
            .effective_job_defaults();
        let defs = parse_import(
            "[[job]]\nname='plain'\ncommand='true'\nschedule='0 9 * * *'\n\
             [[job]]\nname='own'\ncommand='true'\nschedule='0 9 * * *'\ntimezone='America/New_York'\n\
             [[worker]]\nname='w'\nargv=['sleep','10']\n",
            Some(&defaults),
        )
        .expect("import with tz defaults");
        assert_eq!(defs[0].timezone, "Asia/Ho_Chi_Minh");
        assert_eq!(defs[1].timezone, "America/New_York");
        assert_eq!(defs[2].timezone, "Asia/Ho_Chi_Minh");

        // Bundle defaults beat global scheduler timezone.
        let defs = parse_import(
            "[defaults]\ntimezone='Europe/Berlin'\n[[job]]\nname='plain'\ncommand='true'\nschedule='0 9 * * *'\n",
            Some(&defaults),
        )
        .expect("bundle tz");
        assert_eq!(defs[0].timezone, "Europe/Berlin");
    }

    #[test]
    fn on_history_unavailable_and_worker_rules() {
        let defs = parse_import(
            "[[job]]\nname='billing'\ncommand='true'\nschedule='@every 1m'\n",
            None,
        )
        .unwrap();
        assert_eq!(defs[0].on_history_unavailable, "");

        for val in ["run", "skip"] {
            let defs = parse_import(
                &format!(
                    "[[job]]\nname='billing'\ncommand='true'\nschedule='@every 1m'\non_history_unavailable='{val}'\n"
                ),
                None,
            )
            .unwrap();
            assert_eq!(defs[0].on_history_unavailable, val);
        }
        assert!(parse_import(
            "[[job]]\nname='billing'\ncommand='true'\non_history_unavailable='never'\n",
            None
        )
        .is_err());
        assert!(parse_import(
            "[[worker]]\nname='w'\ncommand='true'\non_history_unavailable='skip'\n",
            None
        )
        .is_err());
        assert!(parse_import(
            "[[worker]]\nname='w'\ncommand='true'\nschedule='@every 1m'\n",
            None
        )
        .is_err());
        assert!(parse_import(
            "[[worker]]\nname='w'\ncommand='true'\nretries=1\n",
            None
        )
        .is_err());
        assert!(parse_import(
            "[[worker]]\nname='w'\ncommand='true'\nretry_delay=5\n",
            None
        )
        .is_err());

        // Job defaults apply to jobs only.
        let defaults = Definition {
            on_history_unavailable: "skip".into(),
            ..Default::default()
        };
        let defs = parse_import(
            "[[job]]\nname='billing'\ncommand='true'\n\
             [[job]]\nname='cleanup'\ncommand='true'\non_history_unavailable='run'\n\
             [[worker]]\nname='w'\ncommand='true'\n",
            Some(&defaults),
        )
        .unwrap();
        assert_eq!(defs[0].on_history_unavailable, "skip");
        assert_eq!(defs[1].on_history_unavailable, "run");
        assert_eq!(defs[2].on_history_unavailable, "");
    }

    #[test]
    fn definition_validation_edge_cases() {
        // stop_signal is validated without mutating the original string.
        for sig in ["TERM", "SIGTERM", "INT", "SIGINT", "HUP", "QUIT", "USR1", "USR2", "KILL", "SIGKILL"] {
            let defs = parse_import(
                &format!("[[job]]\nname='sig'\ncommand='true'\nstop_signal='{sig}'\n"),
                None,
            )
            .expect("valid signal");
            assert_eq!(defs[0].stop_signal, sig);
        }
        assert!(parse_import(
            "[[job]]\nname='sig'\ncommand='true'\nstop_signal='SIGALRM'\n",
            None
        )
        .is_err());

        // argv[0] empty vs empty later arg.
        assert!(parse_import("[[job]]\nname='e'\nargv=['/bin/echo','']\n", None).is_ok());
        assert!(parse_import("[[job]]\nname='e'\nargv=['']\n", None).is_err());
        assert!(parse_import("[[job]]\nname='e'\nargv=['','arg']\n", None).is_err());

        // env and secret_env validation.
        for bad_key in ["", "BAD=KEY", "BAD\0KEY"] {
            let mut env = BTreeMap::new();
            env.insert(bad_key.to_string(), "v".to_string());
            let mut d = Definition {
                name: "envjob".into(),
                command: "true".into(),
                env: Some(env),
                ..Default::default()
            };
            assert!(validate_definition(&mut d, None).is_err());

            let mut sec = BTreeMap::new();
            sec.insert(bad_key.to_string(), "env:OK".to_string());
            let mut d = Definition {
                name: "secjob".into(),
                command: "true".into(),
                secret_env: Some(sec),
                ..Default::default()
            };
            assert!(validate_definition(&mut d, None).is_err());
        }

        // secret_env ref formats.
        for (ref_val, ok) in [
            ("env:MY_SECRET", true),
            ("file:/run/secrets/tok", true),
            ("env:", false),
            ("env:BAD=NAME", false),
            ("file:relative/path", false),
            ("file:", false),
            ("literal-value", false),
        ] {
            let mut sec = BTreeMap::new();
            sec.insert("S".to_string(), ref_val.to_string());
            let mut d = Definition {
                name: "sec".into(),
                command: "true".into(),
                secret_env: Some(sec),
                ..Default::default()
            };
            assert_eq!(validate_definition(&mut d, None).is_ok(), ok, "ref={ref_val:?}");
        }

        // env_file must be absolute.
        assert!(parse_import("[[job]]\nname='a'\ncommand='true'\nenv_file='/etc/app.env'\n", None).is_ok());
        assert!(parse_import("[[job]]\nname='a'\ncommand='true'\nenv_file='app.env'\n", None).is_err());

        // success_codes bounds.
        assert!(parse_import("[[job]]\nname='a'\ncommand='true'\nsuccess_codes=[0, 255]\n", None).is_ok());
        assert!(parse_import("[[job]]\nname='a'\ncommand='true'\nsuccess_codes=[-1]\n", None).is_err());
        assert!(parse_import("[[job]]\nname='a'\ncommand='true'\nsuccess_codes=[256]\n", None).is_err());

        // priority rejected.
        assert!(parse_import("[[job]]\nname='a'\ncommand='true'\npriority=1\n", None).is_err());

        // restart_backoff_max must be 0 or between restart_delay and 86400.
        assert!(parse_import("[[worker]]\nname='w'\ncommand='true'\nrestart_delay=10\nrestart_backoff_max=10\n", None).is_ok());
        assert!(parse_import("[[worker]]\nname='w'\ncommand='true'\nrestart_delay=10\nrestart_backoff_max=9\n", None).is_err());
        assert!(parse_import("[[worker]]\nname='w'\ncommand='true'\nrestart_delay=10\nrestart_backoff_max=86401\n", None).is_err());

        // log_max bounds.
        assert!(parse_import("[[job]]\nname='a'\ncommand='true'\nlog_max=1048576\n", None).is_ok());
        assert!(parse_import("[[job]]\nname='a'\ncommand='true'\nlog_max=1048577\n", None).is_err());
        assert!(parse_import("[[job]]\nname='a'\ncommand='true'\nlog_max=-1\n", None).is_err());
    }

    #[test]
    fn trusted_path_bootstrap_validation() {
        for (input, valid) in [
            ("", true),
            ("[scheduler]\ntrusted_path=['/bin','/usr/bin']\n", true),
            ("[scheduler]\ntrusted_path=[]\n", false),
            ("[scheduler]\ntrusted_path=['bin']\n", false),
            ("[scheduler]\ntrusted_path=['/tmp']\n", false),
            ("[scheduler]\ntrusted_path=['/minicrond-missing-directory']\n", false),
        ] {
            let res = Config::parse_toml(input);
            assert_eq!(res.is_ok(), valid, "input={input:?} res={res:?}");
            if let Err(err) = res {
                assert!(err.contains("scheduler.trusted_path"), "err={err}");
            }
        }
    }

    #[test]
    fn validate_run_as_user_and_group() {
        // Resolve current user/group via libc for portable test values.
        let uid = unsafe { libc::geteuid() };
        let gid = unsafe { libc::getegid() };
        let (username, groupname) = unsafe {
            let pwd = libc::getpwuid(uid);
            assert!(!pwd.is_null(), "current uid must resolve");
            let uname = CStr::from_ptr((*pwd).pw_name).to_string_lossy().into_owned();
            let grp = libc::getgrgid(gid);
            assert!(!grp.is_null(), "current gid must resolve");
            let gname = CStr::from_ptr((*grp).gr_name).to_string_lossy().into_owned();
            (uname, gname)
        };
        let uid_s = uid.to_string();
        let gid_s = gid.to_string();

        for (value, euid, want_err) in [
            ("".to_string(), 1000, false),
            (username.clone(), 1000, true),
            (username.clone(), 0, false),
            (uid_s.clone(), 0, false),
            (format!("{username}:{groupname}"), 0, false),
            (format!("{username}:{gid_s}"), 0, false),
            (format!("{uid_s}:{gid_s}"), 0, false),
            (format!("{username}:"), 0, true),
            (format!(":{groupname}"), 0, true),
            (":".to_string(), 0, true),
            ("definitely-not-a-user-xyz".to_string(), 0, true),
            (format!("{username}:definitely-not-a-group-xyz"), 0, true),
            (format!("{username}:99999999"), 0, true),
        ] {
            let res = validate_run_as_for_euid(&value, euid);
            assert_eq!(
                res.is_err(),
                want_err,
                "validate_run_as_for_euid({value:?}, {euid}) = {res:?}"
            );
        }
    }

    #[test]
    fn restart_required_diff_checks_exact_fields() {
        let base = Config::parse_toml("").expect("base");
        assert_eq!(base.restart_required_diff(&base), None);

        // Reloadable settings produce None.
        let reloadable = Config::parse_toml(
            r#"
[scheduler]
timezone = "Europe/Berlin"
shutdown_grace = 30
[storage]
keep_runs_default = 500
keep_for_default = 14
audit_keep = 500
[logs]
worker_flush_interval = 5
db_keep_for = 14
db_prune_at = "04:00"
db_max_size = 512
durability = "frame"
disk_budget = 1024
disk_min_free = 0
"#,
        )
        .expect("reloadable");
        assert_eq!(base.restart_required_diff(&reloadable), None);

        // Explicit true equals omitted (default true) for listeners and queue.
        let same_bools = Config::parse_toml(
            "[server]\ntcp_enabled=true\nunix_socket=true\n[queue]\nenabled=true\n",
        )
        .expect("same bools");
        assert_eq!(base.restart_required_diff(&same_bools), None);

        // Restart-required changes return exact Go messages.
        for (toml_str, want_substr) in [
            (
                "[server]\nbind='127.0.0.1:9999'\n",
                "server.bind, server.tcp_enabled, and server.unix_socket require daemon restart",
            ),
            (
                "[server]\ntcp_enabled=false\n",
                "server.bind, server.tcp_enabled, and server.unix_socket require daemon restart",
            ),
            (
                "[server]\nunix_socket=false\n",
                "server.bind, server.tcp_enabled, and server.unix_socket require daemon restart",
            ),
            (
                "[scheduler]\nmax_concurrent_runs=16\n",
                "scheduler.max_concurrent_runs and logs.max_line require daemon restart",
            ),
            (
                "[logs]\nmax_line=512\n",
                "scheduler.max_concurrent_runs and logs.max_line require daemon restart",
            ),
            (
                "[scheduler]\ntrusted_path=['/bin']\n",
                "scheduler.trusted_path requires daemon restart",
            ),
            (
                "[queue]\nenabled=false\n",
                "[queue] settings require daemon restart",
            ),
            (
                "[queue]\nmax_items=50\n",
                "[queue] settings require daemon restart",
            ),
            (
                "[storage]\nsynchronous='normal'\n",
                "storage.synchronous requires daemon restart",
            ),
            (
                "[reads]\nslots=8\n",
                "the [reads] limits require daemon restart",
            ),
            (
                "[reads]\nbudget=64\n",
                "the [reads] limits require daemon restart",
            ),
            (
                "[reads]\nwork_timeout=30\n",
                "the [reads] limits require daemon restart",
            ),
        ] {
            let changed = Config::parse_toml(toml_str).expect("valid changed");
            let diff = base
                .restart_required_diff(&changed)
                .unwrap_or_else(|| panic!("expected restart diff for {toml_str}"));
            assert_eq!(diff, want_substr);
        }
    }

    #[test]
    fn worker_defaults_precedence_and_json_null_and_kind_validation() {
        // Mirrors worker_defaults_test.go.
        let defaults = Definition {
            env_base: "inherit".into(),
            working_dir: "~/app".into(),
            timeout: 60,
            retries: 3,
            ..Default::default()
        };
        let defs = parse_import(
            "[[worker]]\nname='queue'\ncommand='true'\ntimeout=0\n",
            Some(&defaults),
        )
        .expect("worker import");
        assert_eq!(defs[0].env_base, "inherit");
        assert_eq!(defs[0].working_dir, "~/app");
        assert_eq!(defs[0].timeout, 0);
        assert_eq!(defs[0].retries, 0);

        let round = validate_definition_input(editable_input(&defs[0], Some(&defaults)), Some(&defaults))
            .expect("worker round trip");
        assert_eq!(round.timeout, 0);
        assert_eq!(round.retries, 0);

        let defs = parse_import(
            "[defaults]\nworking_dir='/bundle'\n[[worker]]\nname='queue'\ncommand='true'\nenv_base='clean'\n",
            Some(&defaults),
        )
        .expect("bundle precedence");
        assert_eq!(defs[0].env_base, "clean");
        assert_eq!(defs[0].working_dir, "/bundle");

        // Strict parse_import rejections.
        for bad in [
            "unknown=true\n",
            "[[init]]\nname='a'\ncommand='true'\n",
            "[[job]]\nname='same'\ncommand='true'\n[[worker]]\nname='same'\ncommand='true'\n",
            "[[job]]\nname='bad name'\ncommand='true'\n",
            "[[job]]\nname='legacy'\ncommand='true'\ntimeout='10s'\n",
        ] {
            assert!(parse_import(bad, None).is_err(), "accepted {bad:?}");
        }

        // JSON null fields behave like omitted fields while wrong types fail.
        let null_in: DefinitionInput = serde_json::from_str(
            r#"{"name":"a","command":"true","timeout":null,"retries":null,"grace":null,"env":null,"argv":null}"#,
        )
        .expect("null JSON fields");
        let resolved = validate_definition_input(null_in, Some(&defaults)).expect("validate nulls");
        assert_eq!(resolved.timeout, 60);
        assert_eq!(resolved.retries, 3);
        assert_eq!(resolved.grace, 10);

        // Kind validation.
        for (kind, want_err) in [
            ("", false),
            (KIND_JOB, false),
            (KIND_WORKER, false),
            ("bogus", true),
            ("JOB", true),
        ] {
            let mut d = Definition {
                name: "example".into(),
                kind: kind.into(),
                command: "true".into(),
                ..Default::default()
            };
            let res = validate_definition(&mut d, None);
            assert_eq!(res.is_err(), want_err, "kind={kind:?} res={res:?}");
            if let Err(err) = res {
                assert!(err.contains(".kind"), "err={err}");
            }
        }
    }

    #[test]
    fn minimal_profile_defaults_and_explicit_toml_overrides() {
        // Omitted fields adopt Profile::Minimal container-sized defaults while
        // keeping disk_budget=0, db_max_size=0, and disk_min_free=512 unchanged.
        let cfg = Config::parse_toml_with_profile("", crate::profile::Profile::Minimal).unwrap();
        assert_eq!(cfg.scheduler.shutdown_grace, 5);
        assert_eq!(cfg.scheduler.max_concurrent_runs, 8);
        assert_eq!(cfg.reads.slots, 2);
        assert_eq!(cfg.reads.budget, 8);
        assert_eq!(cfg.queue.max_items, 32);
        assert_eq!(cfg.queue.max_per_job, 8);
        assert_eq!(cfg.queue.max_pending_retries, 64);
        assert_eq!(cfg.logs.disk_budget, 0);
        assert_eq!(cfg.logs.db_max_size, 0);
        assert_eq!(cfg.logs.disk_min_free, Some(512));

        // Explicit shutdown_grace = 0 and explicit overrides in TOML always win.
        let toml = r#"
[scheduler]
shutdown_grace = 0
max_concurrent_runs = 16

[reads]
slots = 4
budget = 16

[queue]
max_items = 64
max_per_job = 12
max_pending_retries = 128
"#;
        let overridden =
            Config::parse_toml_with_profile(toml, crate::profile::Profile::Minimal).unwrap();
        assert_eq!(overridden.scheduler.shutdown_grace, 0);
        assert_eq!(overridden.scheduler.max_concurrent_runs, 16);
        assert_eq!(overridden.reads.slots, 4);
        assert_eq!(overridden.reads.budget, 16);
        assert_eq!(overridden.queue.max_items, 64);
        assert_eq!(overridden.queue.max_per_job, 12);
        assert_eq!(overridden.queue.max_pending_retries, 128);
    }
}
