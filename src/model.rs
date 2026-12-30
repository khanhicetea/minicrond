//! Core domain models, canonical Go-compatible JSON serialization, and validation helpers.
//!
//! Ported from Go's `internal/model/` (`model.go`, `worker.go`, `alert_channel.go`)
//! and `internal/config/config.go` (`Canonical`).

use std::collections::BTreeMap;
use std::io;

use chrono::{DateTime, NaiveDate, Utc};
use serde::{Deserialize, Deserializer, Serialize};
use sha2::{Digest, Sha256};

/// Definition kind for scheduled and one-shot jobs.
pub const KIND_JOB: &str = "job";

/// Definition kind for supervised long-running workers.
pub const KIND_WORKER: &str = "worker";

/// Definition source value marking config-owned definitions.
pub const SOURCE_CONFIG: &str = "config";

/// Final run statuses. Run transitions themselves are enforced by the store's
/// guarded UPDATE statements.
pub const TERMINAL_STATUSES: &[&str] = &[
    "succeeded",
    "failed",
    "timeout",
    "stopped",
    "interrupted",
    "skipped",
    "missed",
];

/// Run statuses an alert channel can deliver, in canonical display order.
/// `exhausted` is a worker that stopped restarting.
pub const ALERT_STATUSES: &[&str] = &[
    "succeeded",
    "failed",
    "timeout",
    "skipped",
    "missed",
    "exhausted",
];

/// Default status set for an alert channel that does not choose one.
pub const DEFAULT_NOTIFY_ON: &[&str] = &["failed", "timeout", "exhausted"];

/// Maximum number of configured alert channels.
pub const MAX_ALERT_CHANNELS: usize = 100;

/// Reports whether a run status is terminal.
pub fn is_terminal(status: &str) -> bool {
    TERMINAL_STATUSES.contains(&status)
}

/// Validates a definition or alert channel name against `^[a-z0-9][a-z0-9_.-]{0,99}$`.
pub fn validate_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    if bytes.is_empty() || bytes.len() > 100 {
        return false;
    }
    if !matches!(bytes[0], b'a'..=b'z' | b'0'..=b'9') {
        return false;
    }
    bytes[1..]
        .iter()
        .all(|&b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'_' | b'.' | b'-'))
}

/// Encodes bytes as lowercase hexadecimal.
pub fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

/// Computes the lowercase hex-encoded SHA-256 digest of `data`.
pub fn sha256_hex(data: &[u8]) -> String {
    let digest = Sha256::digest(data);
    hex_encode(&digest)
}

/// Go's zero `time.Time{}` (`0001-01-01T00:00:00Z`).
pub fn zero_utc() -> DateTime<Utc> {
    let naive = NaiveDate::from_ymd_opt(1, 1, 1)
        .expect("valid Go zero date")
        .and_hms_opt(0, 0, 0)
        .expect("valid Go zero time");
    DateTime::<Utc>::from_naive_utc_and_offset(naive, Utc)
}

/// Formats a UTC timestamp identically to Go's `time.RFC3339Nano`:
/// `YYYY-MM-DDTHH:MM:SS[.frac]Z` with all trailing fractional zeros trimmed.
pub fn format_rfc3339_nano(dt: &DateTime<Utc>) -> String {
    let base = dt.format("%Y-%m-%dT%H:%M:%S");
    let nanos = dt.timestamp_subsec_nanos() % 1_000_000_000;
    if nanos == 0 {
        format!("{base}Z")
    } else {
        let frac = format!("{nanos:09}");
        let trimmed = frac.trim_end_matches('0');
        format!("{base}.{trimmed}Z")
    }
}

/// Parses any RFC3339 timestamp into `DateTime<Utc>`.
pub fn parse_rfc3339(s: &str) -> Result<DateTime<Utc>, chrono::ParseError> {
    DateTime::parse_from_rfc3339(s).map(|dt| dt.with_timezone(&Utc))
}

/// Serde module for `DateTime<Utc>` using Go's `time.RFC3339Nano` format.
pub mod rfc3339_nano {
    use chrono::{DateTime, Utc};
    use serde::{self, Deserialize, Deserializer, Serializer};

    use super::{format_rfc3339_nano, parse_rfc3339};

    pub fn serialize<S>(dt: &DateTime<Utc>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&format_rfc3339_nano(dt))
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<DateTime<Utc>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        parse_rfc3339(&s).map_err(serde::de::Error::custom)
    }
}

/// Serde module for `Option<DateTime<Utc>>` using Go's `time.RFC3339Nano` format.
pub mod opt_rfc3339_nano {
    use chrono::{DateTime, Utc};
    use serde::{self, Deserialize, Deserializer, Serializer};

    use super::{format_rfc3339_nano, parse_rfc3339};

    pub fn serialize<S>(dt: &Option<DateTime<Utc>>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match dt {
            Some(dt) => serializer.serialize_str(&format_rfc3339_nano(dt)),
            None => serializer.serialize_none(),
        }
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Option<DateTime<Utc>>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let opt = Option::<String>::deserialize(deserializer)?;
        match opt {
            Some(s) => parse_rfc3339(&s)
                .map(Some)
                .map_err(serde::de::Error::custom),
            None => Ok(None),
        }
    }
}

/// Compact JSON formatter matching Go `encoding/json`'s `SetEscapeHTML(true)`
/// escaping (`<`, `>`, `&`, U+2028, U+2029).
#[derive(Clone, Copy, Debug, Default)]
pub struct GoJsonFormatter;

impl serde_json::ser::Formatter for GoJsonFormatter {
    #[inline]
    fn write_string_fragment<W>(&mut self, writer: &mut W, fragment: &str) -> io::Result<()>
    where
        W: ?Sized + io::Write,
    {
        let bytes = fragment.as_bytes();
        let mut start = 0;
        let mut i = 0;
        while i < bytes.len() {
            let esc: Option<(&[u8], usize)> = match bytes[i] {
                b'<' => Some((b"\\u003c", 1)),
                b'>' => Some((b"\\u003e", 1)),
                b'&' => Some((b"\\u0026", 1)),
                0xE2 if i + 2 < bytes.len() && bytes[i + 1] == 0x80 && bytes[i + 2] == 0xA8 => {
                    Some((b"\\u2028", 3))
                }
                0xE2 if i + 2 < bytes.len() && bytes[i + 1] == 0x80 && bytes[i + 2] == 0xA9 => {
                    Some((b"\\u2029", 3))
                }
                _ => None,
            };
            if let Some((replacement, step)) = esc {
                if start < i {
                    writer.write_all(&bytes[start..i])?;
                }
                writer.write_all(replacement)?;
                i += step;
                start = i;
            } else {
                i += 1;
            }
        }
        if start < bytes.len() {
            writer.write_all(&bytes[start..])?;
        }
        Ok(())
    }
}

/// Serializes `v` to compact JSON bytes matching Go `encoding/json.Marshal`
/// (including HTML/JS escaping of `<`, `>`, `&`, U+2028, and U+2029).
pub fn to_go_json<T: Serialize>(v: &T) -> Result<Vec<u8>, serde_json::Error> {
    let mut buf = Vec::new();
    let mut ser = serde_json::Serializer::with_formatter(&mut buf, GoJsonFormatter);
    v.serialize(&mut ser)?;
    Ok(buf)
}

/// Serializes `v` to a compact JSON string matching Go `encoding/json.Marshal`.
pub fn to_go_json_string<T: Serialize>(v: &T) -> Result<String, serde_json::Error> {
    let bytes = to_go_json(v)?;
    // SAFETY: serde_json + GoJsonFormatter only emits valid UTF-8.
    Ok(String::from_utf8(bytes).expect("Go JSON output is valid UTF-8"))
}

fn is_zero_i64(v: &i64) -> bool {
    *v == 0
}

fn is_zero_i32(v: &i32) -> bool {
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

/// Job or worker definition.
///
/// Field declaration order and `skip_serializing_if` rules strictly match Go's
/// `model.Definition` so canonical JSON and `spec_hash` are byte-for-byte
/// identical to the Go daemon.
///
/// Collection fields (`argv`, `env`, `secret_env`, `success_codes`, `labels`,
/// `alerts`) are wrapped in `Option` so callers such as config merging can
/// distinguish omitted (`None`, inherits defaults) from explicit empty
/// (`Some(empty)`), while still omitting empty collections on JSON
/// serialization just like Go `omitempty`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Definition {
    #[serde(rename = "definition_id", default, skip_serializing_if = "is_zero_i64")]
    pub id: i64,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub kind: String,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub revision: i64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub source: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub command: String,
    #[serde(default, skip_serializing_if = "is_opt_vec_empty")]
    pub argv: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub shell: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub schedule: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub timezone: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub catch_up: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub on_overlap: String,
    /// Decides whether a job starts when its run row cannot be stored:
    /// `"run"` (empty means run) or `"skip"`. Jobs only.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub on_history_unavailable: String,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub retries: i64,
    /// Measured in seconds.
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub retry_delay: i64,
    #[serde(default, skip_serializing_if = "is_false")]
    pub run_on_start: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub run_as: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub working_dir: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub env_base: String,
    #[serde(default, skip_serializing_if = "is_opt_map_empty")]
    pub env: Option<BTreeMap<String, String>>,
    #[serde(default, skip_serializing_if = "is_opt_map_empty")]
    pub secret_env: Option<BTreeMap<String, String>>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub env_file: String,
    /// Measured in seconds.
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub timeout: i64,
    /// Measured in seconds.
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub grace: i64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub stop_signal: String,
    #[serde(default, skip_serializing_if = "is_opt_vec_empty")]
    pub success_codes: Option<Vec<i32>>,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub keep_runs: i64,
    /// Measured in days. Zero uses the storage default.
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub keep_for: i64,
    /// Measured in MiB. Zero uses the default 100 MiB.
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub log_max: i64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub log_on_full: String,
    #[serde(default, skip_serializing_if = "is_opt_map_empty")]
    pub labels: Option<BTreeMap<String, String>>,
    #[serde(default, skip_serializing_if = "is_opt_vec_empty")]
    pub alerts: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub autostart: Option<bool>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub restart: String,
    /// Measured in seconds.
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub restart_delay: i64,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub max_restart_attempts: i64,
    /// When positive (in seconds), replaces retirement after
    /// `max_restart_attempts`: consecutive unhealthy exits double
    /// `restart_delay` up to this cap and the worker keeps restarting.
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub restart_backoff_max: i64,
    /// Measured in seconds.
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub healthy_after: i64,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub priority: i64,
    /// Populated by the scheduler for API responses only.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "opt_rfc3339_nano"
    )]
    pub next_fire_at: Option<DateTime<Utc>>,
}

impl Definition {
    /// Returns whether the definition is enabled (`None` defaults to `true`).
    pub fn is_enabled(&self) -> bool {
        self.enabled.unwrap_or(true)
    }

    /// Returns whether a worker autostart is enabled (`None` defaults to `true`).
    pub fn does_autostart(&self) -> bool {
        self.autostart.unwrap_or(true)
    }

    /// Returns whether this definition is owned by the config file (`source == "config"`).
    pub fn is_config_owned(&self) -> bool {
        self.source == SOURCE_CONFIG
    }
}

/// Produces the canonical Go-compatible JSON encoding and lowercase hex SHA-256
/// `spec_hash` for `d`, matching Go's `config.Canonical`.
///
/// Zeroes `id` (`definition_id`) and `revision` (leaving `source` intact) before
/// serializing via [`to_go_json`].
pub fn canonical_definition(d: &Definition) -> Result<(Vec<u8>, String), serde_json::Error> {
    let mut copy = d.clone();
    copy.id = 0;
    copy.revision = 0;
    let bytes = to_go_json(&copy)?;
    let hash = sha256_hex(&bytes);
    Ok((bytes, hash))
}

/// Kernel exit accounting, not a whole-process-tree total.
/// CPU times are microseconds; peak RSS is bytes (not a combined tree peak).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceUsage {
    #[serde(default)]
    pub user_cpu_us: i64,
    #[serde(default)]
    pub system_cpu_us: i64,
    #[serde(default)]
    pub peak_rss_bytes: i64,
}

/// Execution run record.
///
/// Preserves the exact 26-field Go declaration order and `omitempty`/`omitzero`
/// semantics (`log_bytes` and `log_truncated` are always serialized).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Run {
    #[serde(rename = "run_id", default)]
    pub id: String,
    #[serde(default)]
    pub definition_id: i64,
    #[serde(default)]
    pub job: String,
    #[serde(default)]
    pub kind: String,
    #[serde(default)]
    pub revision: i64,
    #[serde(default)]
    pub definition_hash: String,
    #[serde(default)]
    pub status: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub end_reason: String,
    #[serde(default)]
    pub trigger: String,
    #[serde(default)]
    pub attempt: i64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub parent_run_id: String,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "opt_rfc3339_nano"
    )]
    pub scheduled_for: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub missed_count: i64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub boot_id: String,
    #[serde(default, skip_serializing_if = "is_zero_i32")]
    pub pid: i32,
    #[serde(default, skip_serializing_if = "is_zero_i32")]
    pub pgid: i32,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub process_start_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub signal: String,
    #[serde(default = "zero_utc", with = "rfc3339_nano")]
    pub queued_at: DateTime<Utc>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "opt_rfc3339_nano"
    )]
    pub started_at: Option<DateTime<Utc>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "opt_rfc3339_nano"
    )]
    pub ended_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub log_ref: String,
    #[serde(default)]
    pub log_bytes: i64,
    #[serde(default)]
    pub log_truncated: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource_usage: Option<ResourceUsage>,
}

impl Default for Run {
    fn default() -> Self {
        Self {
            id: String::new(),
            definition_id: 0,
            job: String::new(),
            kind: String::new(),
            revision: 0,
            definition_hash: String::new(),
            status: String::new(),
            end_reason: String::new(),
            trigger: String::new(),
            attempt: 0,
            parent_run_id: String::new(),
            scheduled_for: None,
            missed_count: 0,
            boot_id: String::new(),
            pid: 0,
            pgid: 0,
            process_start_id: String::new(),
            exit_code: None,
            signal: String::new(),
            queued_at: zero_utc(),
            started_at: None,
            ended_at: None,
            log_ref: String::new(),
            log_bytes: 0,
            log_truncated: false,
            resource_usage: None,
        }
    }
}

/// Supervision outcome when a worker stops restarting.
/// `last_run_id` may be empty when admission failed before a run could be created.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerExhaustion {
    #[serde(default)]
    pub reason: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub last_run_id: String,
    #[serde(default)]
    pub attempts: i64,
    #[serde(default)]
    pub revision: i64,
    #[serde(default = "zero_utc", with = "rfc3339_nano")]
    pub at: DateTime<Utc>,
}

impl Default for WorkerExhaustion {
    fn default() -> Self {
        Self {
            reason: String::new(),
            last_run_id: String::new(),
            attempts: 0,
            revision: 0,
            at: zero_utc(),
        }
    }
}

/// Error returned when an [`AlertChannel`] fails validation.
/// Never echoes credentials.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid alert channel: {0}")]
pub struct InvalidAlertChannelError(pub String);

/// Alert channel registry entry.
///
/// `bot_token` is a literal credential, never a secret reference.
/// Public responses (including audit data) must use [`AlertChannel::redacted`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AlertChannel {
    #[serde(default)]
    pub name: String,
    #[serde(rename = "type", default)]
    pub channel_type: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub bot_token: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub has_bot_token: bool,
    #[serde(default)]
    pub chat_id: String,
    #[serde(default)]
    pub disable_notification: bool,
    #[serde(default)]
    pub batch_window: i64,
    /// Run statuses this channel delivers, in [`ALERT_STATUSES`] order.
    /// Empty selects [`DEFAULT_NOTIFY_ON`].
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub notify_on: Vec<String>,
}

impl AlertChannel {
    /// Returns a copy with `bot_token` stripped and `has_bot_token` reflecting
    /// whether a token was present.
    pub fn redacted(&self) -> Self {
        let mut out = self.clone();
        out.has_bot_token = !out.bot_token.is_empty();
        out.bot_token.clear();
        out
    }

    /// Validates and normalizes bounded channel settings without echoing
    /// credentials in errors.
    pub fn normalize(&mut self) -> Result<(), InvalidAlertChannelError> {
        if !validate_name(&self.name) {
            return Err(InvalidAlertChannelError("invalid name".into()));
        }
        if self.channel_type != "telegram" {
            return Err(InvalidAlertChannelError("unsupported type".into()));
        }
        if self.batch_window == 0 {
            self.batch_window = 10;
        }
        if self.notify_on.is_empty() {
            self.notify_on = DEFAULT_NOTIFY_ON.iter().map(|s| (*s).to_string()).collect();
        }
        let mut notify = Vec::with_capacity(self.notify_on.len());
        for &status in ALERT_STATUSES {
            if self.notify_on.iter().any(|s| s == status) {
                notify.push(status.to_string());
            }
        }
        for status in &self.notify_on {
            if !ALERT_STATUSES.contains(&status.as_str()) {
                return Err(InvalidAlertChannelError(format!(
                    "notify_on values must be {}",
                    ALERT_STATUSES.join(", ")
                )));
            }
        }
        self.notify_on = notify;
        if self.batch_window < 1 || self.batch_window > 3600 {
            return Err(InvalidAlertChannelError(
                "batch_window must be between 1 and 3600 seconds".into(),
            ));
        }
        if self.chat_id.is_empty()
            || self.chat_id.len() > 256
            || self.chat_id.contains(['\r', '\n'])
        {
            return Err(InvalidAlertChannelError(
                "chat_id is required and must be at most 256 characters".into(),
            ));
        }
        // Telegram credentials use digits, a colon, and an opaque URL-safe suffix.
        // Reject secret references and URL/control characters without echoing tokens.
        let Some((id, secret)) = self.bot_token.split_once(':') else {
            return Err(InvalidAlertChannelError(
                "a literal Telegram bot_token is required".into(),
            ));
        };
        if id.is_empty() || secret.is_empty() || self.bot_token.len() > 256 {
            return Err(InvalidAlertChannelError(
                "a literal Telegram bot_token is required".into(),
            ));
        }
        if !id.bytes().all(|b| b.is_ascii_digit()) {
            return Err(InvalidAlertChannelError(
                "invalid Telegram bot_token".into(),
            ));
        }
        if !secret
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
            return Err(InvalidAlertChannelError(
                "invalid Telegram bot_token".into(),
            ));
        }
        self.has_bot_token = false;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{TimeZone, Timelike};

    #[test]
    fn test_terminal_statuses() {
        for status in [
            "succeeded",
            "failed",
            "timeout",
            "stopped",
            "interrupted",
            "skipped",
            "missed",
        ] {
            assert!(is_terminal(status), "expected {status} to be terminal");
        }
        for status in ["pending", "running", "", "exhausted"] {
            assert!(!is_terminal(status), "expected {status} to be non-terminal");
        }
    }

    #[test]
    fn test_validate_name() {
        assert!(validate_name("a"));
        assert!(validate_name("0"));
        assert!(validate_name("nightly_backup-1.0"));
        assert!(validate_name(&format!("a{}", "b".repeat(99))));

        assert!(!validate_name(""));
        assert!(!validate_name(&format!("a{}", "b".repeat(100))));
        assert!(!validate_name("A"));
        assert!(!validate_name("-bad"));
        assert!(!validate_name(".bad"));
        assert!(!validate_name("_bad"));
        assert!(!validate_name("bad/name"));
        assert!(!validate_name("bad name"));
        assert!(!validate_name("bad\n"));
        assert!(!validate_name("café"));
    }

    #[test]
    fn test_rfc3339_nano_formatting_and_parsing() {
        let zero = zero_utc();
        assert_eq!(format_rfc3339_nano(&zero), "0001-01-01T00:00:00Z");

        let exact = Utc.with_ymd_and_hms(2026, 11, 15, 12, 34, 56).unwrap();
        assert_eq!(format_rfc3339_nano(&exact), "2026-11-15T12:34:56Z");

        let half = Utc
            .with_ymd_and_hms(2026, 11, 15, 12, 34, 56)
            .unwrap()
            .with_nanosecond(500_000_000)
            .unwrap();
        assert_eq!(format_rfc3339_nano(&half), "2026-11-15T12:34:56.5Z");

        let one_ns = Utc
            .with_ymd_and_hms(2026, 11, 15, 12, 34, 56)
            .unwrap()
            .with_nanosecond(1)
            .unwrap();
        assert_eq!(
            format_rfc3339_nano(&one_ns),
            "2026-11-15T12:34:56.000000001Z"
        );

        let mid = Utc
            .with_ymd_and_hms(2026, 11, 15, 12, 34, 56)
            .unwrap()
            .with_nanosecond(123_400_000)
            .unwrap();
        assert_eq!(format_rfc3339_nano(&mid), "2026-11-15T12:34:56.1234Z");

        // Parsing non-UTC offset normalizes to UTC.
        let parsed = parse_rfc3339("2026-11-15T14:34:56.5+02:00").unwrap();
        assert_eq!(parsed, half);
    }

    #[test]
    fn test_to_go_json_html_and_line_separator_escaping() {
        let s = "a<b && c>d\u{2028}e\u{2029}f\"g\\h\n\r\t\x08\x0c\x00\x1f";
        let got = to_go_json_string(&s).unwrap();
        assert_eq!(
            got,
            r#""a\u003cb \u0026\u0026 c\u003ed\u2028e\u2029f\"g\\h\n\r\t\b\f\u0000\u001f""#
        );

        // Verify map keys are also HTML/separator escaped.
        let mut map = BTreeMap::new();
        map.insert("k<1>&\u{2028}".to_string(), "v>2\u{2029}".to_string());
        let map_json = to_go_json_string(&map).unwrap();
        assert_eq!(map_json, r#"{"k\u003c1\u003e\u0026\u2028":"v\u003e2\u2029"}"#);
    }

    #[test]
    fn test_canonical_definition_matches_go_exact_json_and_sha256() {
        let ts = Utc
            .with_ymd_and_hms(2026, 11, 15, 12, 34, 56)
            .unwrap()
            .with_nanosecond(500_000_000)
            .unwrap();

        let mut env = BTreeMap::new();
        env.insert("Z".into(), "last".into());
        env.insert("A".into(), "first&1".into());
        env.insert("M".into(), "mid<2>".into());

        let mut labels = BTreeMap::new();
        labels.insert("team".into(), "ops".into());
        labels.insert("env".into(), "prod".into());

        let d = Definition {
            id: 42,
            name: "nightly-backup".into(),
            kind: KIND_JOB.into(),
            revision: 7,
            source: SOURCE_CONFIG.into(),
            enabled: Some(false),
            command: "echo a < b && c > d".into(),
            shell: "/bin/sh".into(),
            schedule: "0 3 * * *".into(),
            timezone: "UTC".into(),
            catch_up: "none".into(),
            on_overlap: "skip".into(),
            on_history_unavailable: "skip".into(),
            retries: 2,
            retry_delay: 5,
            run_on_start: true,
            env_base: "clean".into(),
            env: Some(env),
            secret_env: Some(BTreeMap::new()),
            timeout: 60,
            grace: 10,
            stop_signal: "SIGTERM".into(),
            success_codes: Some(vec![0, 2]),
            keep_runs: 100,
            keep_for: 7,
            log_max: 50,
            log_on_full: "drop_old".into(),
            labels: Some(labels),
            alerts: Some(vec!["telegram-ops".into()]),
            autostart: Some(true),
            restart: "always".into(),
            restart_delay: 5,
            max_restart_attempts: 5,
            restart_backoff_max: 60,
            healthy_after: 30,
            next_fire_at: Some(ts),
            ..Definition::default()
        };

        let (bytes, hash) = canonical_definition(&d).unwrap();
        let expected_json = r#"{"name":"nightly-backup","kind":"job","source":"config","enabled":false,"command":"echo a \u003c b \u0026\u0026 c \u003e d","shell":"/bin/sh","schedule":"0 3 * * *","timezone":"UTC","catch_up":"none","on_overlap":"skip","on_history_unavailable":"skip","retries":2,"retry_delay":5,"run_on_start":true,"env_base":"clean","env":{"A":"first\u00261","M":"mid\u003c2\u003e","Z":"last"},"timeout":60,"grace":10,"stop_signal":"SIGTERM","success_codes":[0,2],"keep_runs":100,"keep_for":7,"log_max":50,"log_on_full":"drop_old","labels":{"env":"prod","team":"ops"},"alerts":["telegram-ops"],"autostart":true,"restart":"always","restart_delay":5,"max_restart_attempts":5,"restart_backoff_max":60,"healthy_after":30,"next_fire_at":"2026-11-15T12:34:56.5Z"}"#;
        let expected_hash = "78a6208f4558af209515ce63a145a0e662b69d13900fcda03a85a32ce60fde34";

        assert_eq!(String::from_utf8(bytes).unwrap(), expected_json);
        assert_eq!(hash, expected_hash);

        // Minimal definition: empty Some(...) collections are omitted, Some(false) is emitted.
        let d2 = Definition {
            name: "minimal".into(),
            kind: KIND_WORKER.into(),
            autostart: Some(false),
            argv: Some(vec![]),
            env: Some(BTreeMap::new()),
            labels: Some(BTreeMap::new()),
            alerts: Some(vec![]),
            success_codes: Some(vec![]),
            ..Definition::default()
        };
        let (bytes2, hash2) = canonical_definition(&d2).unwrap();
        assert_eq!(
            String::from_utf8(bytes2).unwrap(),
            r#"{"name":"minimal","kind":"worker","autostart":false}"#
        );
        assert_eq!(
            hash2,
            "876c7b2e3babd88d9b3da427ef6c82080808d78742be94e8ff42701c296108a5"
        );
    }

    #[test]
    fn test_definition_helpers_and_option_distinction() {
        let mut d = Definition::default();
        assert!(d.is_enabled());
        assert!(d.does_autostart());
        assert!(!d.is_config_owned());

        d.enabled = Some(false);
        d.autostart = Some(false);
        d.source = SOURCE_CONFIG.into();
        assert!(!d.is_enabled());
        assert!(!d.does_autostart());
        assert!(d.is_config_owned());

        // Deserializing distinguishes missing/null vs explicit empty collections.
        let from_missing: Definition =
            serde_json::from_str(r#"{"name":"a","kind":"job"}"#).unwrap();
        assert_eq!(from_missing.env, None);
        assert_eq!(from_missing.secret_env, None);
        assert_eq!(from_missing.success_codes, None);
        assert_eq!(from_missing.labels, None);
        assert_eq!(from_missing.alerts, None);
        assert_eq!(from_missing.argv, None);

        let from_empty: Definition = serde_json::from_str(
            r#"{"name":"a","kind":"job","argv":[],"env":{},"secret_env":{},"success_codes":[],"labels":{},"alerts":[]}"#,
        )
        .unwrap();
        assert_eq!(from_empty.argv, Some(vec![]));
        assert_eq!(from_empty.env, Some(BTreeMap::new()));
        assert_eq!(from_empty.secret_env, Some(BTreeMap::new()));
        assert_eq!(from_empty.success_codes, Some(vec![]));
        assert_eq!(from_empty.labels, Some(BTreeMap::new()));
        assert_eq!(from_empty.alerts, Some(vec![]));
    }

    #[test]
    fn test_run_json_matches_go() {
        let ts = Utc
            .with_ymd_and_hms(2026, 11, 15, 12, 34, 56)
            .unwrap()
            .with_nanosecond(500_000_000)
            .unwrap();
        let run = Run {
            id: "run-1".into(),
            definition_id: 1,
            job: "nightly-backup".into(),
            kind: KIND_JOB.into(),
            revision: 3,
            definition_hash: "78a6208f4558af209515ce63a145a0e662b69d13900fcda03a85a32ce60fde34"
                .into(),
            status: "succeeded".into(),
            trigger: "schedule".into(),
            attempt: 1,
            exit_code: Some(0),
            queued_at: ts,
            started_at: Some(ts),
            ended_at: Some(ts),
            log_bytes: 0,
            log_truncated: false,
            resource_usage: Some(ResourceUsage {
                user_cpu_us: 10,
                system_cpu_us: 20,
                peak_rss_bytes: 4096,
            }),
            ..Run::default()
        };

        let got = to_go_json_string(&run).unwrap();
        let expected = r#"{"run_id":"run-1","definition_id":1,"job":"nightly-backup","kind":"job","revision":3,"definition_hash":"78a6208f4558af209515ce63a145a0e662b69d13900fcda03a85a32ce60fde34","status":"succeeded","trigger":"schedule","attempt":1,"exit_code":0,"queued_at":"2026-11-15T12:34:56.5Z","started_at":"2026-11-15T12:34:56.5Z","ended_at":"2026-11-15T12:34:56.5Z","log_bytes":0,"log_truncated":false,"resource_usage":{"user_cpu_us":10,"system_cpu_us":20,"peak_rss_bytes":4096}}"#;
        assert_eq!(got, expected);

        let roundtrip: Run = serde_json::from_str(&got).unwrap();
        assert_eq!(roundtrip, run);
    }

    #[test]
    fn test_worker_exhaustion_json() {
        let ts = Utc.with_ymd_and_hms(2026, 12, 1, 0, 0, 0).unwrap();
        let ex = WorkerExhaustion {
            reason: "max_restart_attempts".into(),
            last_run_id: String::new(),
            attempts: 5,
            revision: 2,
            at: ts,
        };
        assert_eq!(
            to_go_json_string(&ex).unwrap(),
            r#"{"reason":"max_restart_attempts","attempts":5,"revision":2,"at":"2026-12-01T00:00:00Z"}"#
        );

        let ex2 = WorkerExhaustion {
            last_run_id: "r-9".into(),
            ..ex
        };
        assert_eq!(
            to_go_json_string(&ex2).unwrap(),
            r#"{"reason":"max_restart_attempts","last_run_id":"r-9","attempts":5,"revision":2,"at":"2026-12-01T00:00:00Z"}"#
        );
    }

    #[test]
    fn test_alert_channel_normalize_and_redacted() {
        let mut c = AlertChannel {
            name: "ops".into(),
            channel_type: "telegram".into(),
            bot_token: "123456:ABCdef_0123-xyz".into(),
            has_bot_token: true,
            chat_id: "-1001".into(),
            ..AlertChannel::default()
        };
        c.normalize().unwrap();
        assert_eq!(c.batch_window, 10);
        assert_eq!(c.notify_on, vec!["failed", "timeout", "exhausted"]);
        assert!(!c.has_bot_token);

        let redacted = c.redacted();
        assert_eq!(redacted.bot_token, "");
        assert!(redacted.has_bot_token);
        assert_eq!(
            to_go_json_string(&redacted).unwrap(),
            r#"{"name":"ops","type":"telegram","has_bot_token":true,"chat_id":"-1001","disable_notification":false,"batch_window":10,"notify_on":["failed","timeout","exhausted"]}"#
        );

        // Redacting an empty token sets has_bot_token to false.
        let redacted_again = redacted.redacted();
        assert!(!redacted_again.has_bot_token);

        // Canonicalization and deduplication of notify_on.
        c.notify_on = vec!["skipped".into(), "succeeded".into(), "skipped".into()];
        c.normalize().unwrap();
        assert_eq!(c.notify_on, vec!["succeeded", "skipped"]);

        // Invalid status rejected and never overwrites notify_on.
        c.notify_on = vec!["stopped".into()];
        let err = c.normalize().unwrap_err();
        assert!(err.to_string().contains("notify_on values must be"));
        assert_eq!(c.notify_on, vec!["stopped"]);

        // Null notify_on deserializes to empty Vec and normalizes to default.
        let mut from_null: AlertChannel = serde_json::from_str(
            r#"{"name":"ops","type":"telegram","bot_token":"123:tok","chat_id":"1","notify_on":null}"#,
        )
        .unwrap();
        assert!(from_null.notify_on.is_empty());
        from_null.normalize().unwrap();
        assert_eq!(from_null.notify_on, vec!["failed", "timeout", "exhausted"]);
    }

    #[test]
    fn test_alert_channel_rejects_invalid_and_never_echoes_token() {
        for bad_token in [
            "",
            "no-colon",
            ":secret",
            "123:",
            "env:TOKEN",
            "file:/tmp/token",
            "123:token/with/slash",
            "123:token\n",
            "123:a:b",
            &format!("123:{}", "a".repeat(253)),
        ] {
            let mut c = AlertChannel {
                name: "bad".into(),
                channel_type: "telegram".into(),
                chat_id: "123".into(),
                bot_token: bad_token.into(),
                ..AlertChannel::default()
            };
            let err = c.normalize().unwrap_err();
            let msg = err.to_string();
            assert!(msg.starts_with("invalid alert channel:"));
            if !bad_token.is_empty() {
                assert!(
                    !msg.contains(bad_token),
                    "error leaked token {bad_token:?}: {msg}"
                );
            }
        }

        // Invalid batch_window bounds.
        for bw in [-1, 3601] {
            let mut c = AlertChannel {
                name: "ops".into(),
                channel_type: "telegram".into(),
                chat_id: "123".into(),
                bot_token: "123:abc".into(),
                batch_window: bw,
                ..AlertChannel::default()
            };
            assert!(c.normalize().is_err());
        }

        // Invalid chat_id.
        for chat_id in ["", "123\n456", "123\r456", &"1".repeat(257)] {
            let mut c = AlertChannel {
                name: "ops".into(),
                channel_type: "telegram".into(),
                chat_id: chat_id.into(),
                bot_token: "123:abc".into(),
                ..AlertChannel::default()
            };
            assert!(c.normalize().is_err());
        }

        // Invalid type and name.
        let mut bad_type = AlertChannel {
            name: "ops".into(),
            channel_type: "slack".into(),
            chat_id: "123".into(),
            bot_token: "123:abc".into(),
            ..AlertChannel::default()
        };
        assert_eq!(
            bad_type.normalize().unwrap_err().to_string(),
            "invalid alert channel: unsupported type"
        );

        let mut bad_name = AlertChannel {
            name: "BAD".into(),
            channel_type: "telegram".into(),
            chat_id: "123".into(),
            bot_token: "123:abc".into(),
            ..AlertChannel::default()
        };
        assert_eq!(
            bad_name.normalize().unwrap_err().to_string(),
            "invalid alert channel: invalid name"
        );
    }

    #[test]
    fn test_clone_independence() {
        let ts = Utc.with_ymd_and_hms(2026, 11, 15, 0, 0, 0).unwrap();
        let mut env = BTreeMap::new();
        env.insert("MODE".into(), "original".into());
        let orig = Definition {
            name: "worker".into(),
            enabled: Some(true),
            autostart: Some(true),
            next_fire_at: Some(ts),
            argv: Some(vec!["echo".into(), "original".into()]),
            success_codes: Some(vec![0]),
            alerts: Some(vec!["ops".into()]),
            env: Some(env),
            ..Definition::default()
        };
        let mut cloned = orig.clone();
        cloned.argv.as_mut().unwrap()[1] = "changed".into();
        cloned.env.as_mut().unwrap().insert("MODE".into(), "changed".into());
        cloned.enabled = Some(false);
        assert_eq!(orig.argv.as_ref().unwrap()[1], "original");
        assert_eq!(orig.env.as_ref().unwrap()["MODE"], "original");
        assert_eq!(orig.enabled, Some(true));
    }

    #[test]
    fn test_all_definition_and_run_field_order() {
        let ts = Utc.with_ymd_and_hms(2026, 1, 2, 3, 4, 5).unwrap();
        let mut m = BTreeMap::new();
        m.insert("k".into(), "v".into());

        let def = Definition {
            id: 1,
            name: "n".into(),
            kind: KIND_JOB.into(),
            revision: 2,
            source: "api".into(),
            enabled: Some(true),
            command: "c".into(),
            argv: Some(vec!["a".into()]),
            shell: "/bin/sh".into(),
            schedule: "* * * * *".into(),
            timezone: "UTC".into(),
            catch_up: "none".into(),
            on_overlap: "skip".into(),
            on_history_unavailable: "run".into(),
            retries: 1,
            retry_delay: 5,
            run_on_start: true,
            run_as: "root".into(),
            working_dir: "/tmp".into(),
            env_base: "clean".into(),
            env: Some(m.clone()),
            secret_env: Some(m.clone()),
            env_file: "/etc/env".into(),
            timeout: 10,
            grace: 10,
            stop_signal: "SIGTERM".into(),
            success_codes: Some(vec![0]),
            keep_runs: 10,
            keep_for: 7,
            log_max: 100,
            log_on_full: "drop_old".into(),
            labels: Some(m),
            alerts: Some(vec!["ops".into()]),
            autostart: Some(true),
            restart: "always".into(),
            restart_delay: 5,
            max_restart_attempts: 5,
            restart_backoff_max: 60,
            healthy_after: 30,
            priority: 1,
            next_fire_at: Some(ts),
        };
        let def_json = to_go_json_string(&def).unwrap();
        let expected_def_keys = [
            "definition_id",
            "name",
            "kind",
            "revision",
            "source",
            "enabled",
            "command",
            "argv",
            "shell",
            "schedule",
            "timezone",
            "catch_up",
            "on_overlap",
            "on_history_unavailable",
            "retries",
            "retry_delay",
            "run_on_start",
            "run_as",
            "working_dir",
            "env_base",
            "env",
            "secret_env",
            "env_file",
            "timeout",
            "grace",
            "stop_signal",
            "success_codes",
            "keep_runs",
            "keep_for",
            "log_max",
            "log_on_full",
            "labels",
            "alerts",
            "autostart",
            "restart",
            "restart_delay",
            "max_restart_attempts",
            "restart_backoff_max",
            "healthy_after",
            "priority",
            "next_fire_at",
        ];
        assert_eq!(expected_def_keys.len(), 41);
        let mut last_pos = 0;
        for key in expected_def_keys {
            let needle = format!(r#""{key}":"#);
            let pos = def_json[last_pos..]
                .find(&needle)
                .unwrap_or_else(|| panic!("missing or out-of-order key {key} in {def_json}"));
            last_pos += pos + needle.len();
        }

        let run = Run {
            id: "r1".into(),
            definition_id: 1,
            job: "n".into(),
            kind: KIND_JOB.into(),
            revision: 2,
            definition_hash: "h".into(),
            status: "failed".into(),
            end_reason: "exit_nonzero".into(),
            trigger: "manual".into(),
            attempt: 1,
            parent_run_id: "r0".into(),
            scheduled_for: Some(ts),
            missed_count: 3,
            boot_id: "b1".into(),
            pid: 123,
            pgid: 123,
            process_start_id: "p1".into(),
            exit_code: Some(1),
            signal: "SIGTERM".into(),
            queued_at: ts,
            started_at: Some(ts),
            ended_at: Some(ts),
            log_ref: "file:r1".into(),
            log_bytes: 42,
            log_truncated: true,
            resource_usage: Some(ResourceUsage::default()),
        };
        let run_json = to_go_json_string(&run).unwrap();
        let expected_run_keys = [
            "run_id",
            "definition_id",
            "job",
            "kind",
            "revision",
            "definition_hash",
            "status",
            "end_reason",
            "trigger",
            "attempt",
            "parent_run_id",
            "scheduled_for",
            "missed_count",
            "boot_id",
            "pid",
            "pgid",
            "process_start_id",
            "exit_code",
            "signal",
            "queued_at",
            "started_at",
            "ended_at",
            "log_ref",
            "log_bytes",
            "log_truncated",
            "resource_usage",
        ];
        assert_eq!(expected_run_keys.len(), 26);
        let mut last_pos = 0;
        for key in expected_run_keys {
            let needle = format!(r#""{key}":"#);
            let pos = run_json[last_pos..]
                .find(&needle)
                .unwrap_or_else(|| panic!("missing or out-of-order key {key} in {run_json}"));
            last_pos += pos + needle.len();
        }
    }

    #[test]
    fn test_hex_and_sha256() {
        assert_eq!(hex_encode(&[0x00, 0x0a, 0xff]), "000aff");
        assert_eq!(
            sha256_hex(b""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
    }
}
