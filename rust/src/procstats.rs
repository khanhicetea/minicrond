//! On-demand direct-process statistics from Linux procfs.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// Whether live process stats are supported on the current platform.
pub const SUPPORTED: bool = cfg!(target_os = "linux");

/// Linux procfs exposes CPU ticks in `USER_HZ` (100 on supported Linux
/// amd64/arm64), independent of the kernel's scheduler `HZ` configuration.
#[cfg(target_os = "linux")]
const TICK_US: i64 = 10_000;

#[cfg(target_os = "linux")]
const MAX_STAT_BYTES: usize = 4096;

/// Point-in-time CPU and RSS sample for a running process.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Sample {
    #[serde(with = "rfc3339_nano_utc")]
    pub sampled_at: DateTime<Utc>,
    #[serde(rename = "process_start_id")]
    pub start_id: String,
    pub cpu_us: i64,
    pub rss_bytes: i64,
}

mod rfc3339_nano_utc {
    use chrono::{DateTime, Utc};
    use serde::{self, Deserialize, Deserializer, Serializer};

    pub fn serialize<S>(dt: &DateTime<Utc>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let utc = dt.with_timezone(&Utc);
        let base = utc.format("%Y-%m-%dT%H:%M:%S");
        let nanos = utc.timestamp_subsec_nanos() % 1_000_000_000;
        let formatted = if nanos == 0 {
            format!("{base}Z")
        } else {
            let frac = format!("{nanos:09}");
            let trimmed = frac.trim_end_matches('0');
            format!("{base}.{trimmed}Z")
        };
        serializer.serialize_str(&formatted)
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<DateTime<Utc>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        DateTime::parse_from_rfc3339(&s)
            .map(|dt| dt.with_timezone(&Utc))
            .map_err(serde::de::Error::custom)
    }
}

/// Reads a live CPU/RSS sample for `pid`, optionally verifying its start
/// identity (`starttime` field 22 of `/proc/<pid>/stat`) against
/// `expected_start_id`.
#[cfg(target_os = "linux")]
pub fn read(pid: i32, expected_start_id: &str) -> Result<Sample, String> {
    let stat = read_stat_file(pid)?;
    let mut sample = parse_stat(&stat, page_size())?;
    if !expected_start_id.is_empty() && sample.start_id != expected_start_id {
        return Err("process identity changed".to_string());
    }
    sample.sampled_at = Utc::now();
    Ok(sample)
}

#[cfg(not(target_os = "linux"))]
pub fn read(_pid: i32, _expected_start_id: &str) -> Result<Sample, String> {
    Err("live process stats require Linux procfs".to_string())
}

/// Reads field 22 (`starttime`) from `/proc/<pid>/stat` to capture a process's
/// start identity. Unlike [`read`], this accepts exited/zombie processes so
/// callers can capture the identity of a fast-exiting child before it is reaped.
#[cfg(target_os = "linux")]
pub fn read_start_id(pid: i32) -> Result<String, String> {
    let stat = read_stat_file(pid)?;
    parse_start_id(&stat)
}

#[cfg(not(target_os = "linux"))]
pub fn read_start_id(_pid: i32) -> Result<String, String> {
    Err("live process stats require Linux procfs".to_string())
}

#[cfg(target_os = "linux")]
fn read_stat_file(pid: i32) -> Result<String, String> {
    use std::fs::File;
    use std::io::Read;

    if pid <= 0 {
        return Err("process not started".to_string());
    }
    let file =
        File::open(format!("/proc/{pid}/stat")).map_err(|err| format!("open process stats: {err}"))?;
    let mut buf = Vec::with_capacity(512);
    file.take((MAX_STAT_BYTES + 1) as u64)
        .read_to_end(&mut buf)
        .map_err(|err| format!("read process stats: {err}"))?;
    if buf.len() > MAX_STAT_BYTES {
        return Err("process stats exceed limit".to_string());
    }
    Ok(String::from_utf8_lossy(&buf).into_owned())
}

#[cfg(target_os = "linux")]
fn page_size() -> i64 {
    // SAFETY: sysconf(_SC_PAGESIZE) is a standard POSIX query with no pointer
    // arguments or side effects.
    unsafe { libc::sysconf(libc::_SC_PAGESIZE) as i64 }
}

#[cfg(target_os = "linux")]
fn parse_stat(stat: &str, page_bytes: i64) -> Result<Sample, String> {
    let (_, rest) = stat
        .rsplit_once(')')
        .ok_or_else(|| "invalid process stats".to_string())?;
    let fields: Vec<&str> = rest.split_whitespace().collect();
    if fields.len() < 22 {
        return Err("invalid process stats".to_string());
    }
    if fields[0] == "Z" || fields[0] == "X" {
        return Err("process exited".to_string());
    }
    let user: i64 = fields[11]
        .parse()
        .map_err(|err| format!("parse user CPU: {err}"))?; // field 14
    let system: i64 = fields[12]
        .parse()
        .map_err(|err| format!("parse system CPU: {err}"))?; // field 15
    let rss: i64 = fields[21]
        .parse()
        .map_err(|err| format!("parse RSS: {err}"))?; // field 24

    // Reject malformed/overflowing counters rather than wrapping them.
    let max_ticks = i64::MAX / TICK_US;
    if user < 0
        || system < 0
        || system > max_ticks
        || user > max_ticks - system
        || rss < 0
        || page_bytes <= 0
        || rss > i64::MAX / page_bytes
    {
        return Err("invalid process counters".to_string());
    }
    fields[19]
        .parse::<u64>()
        .map_err(|err| format!("parse process identity: {err}"))?; // field 22

    Ok(Sample {
        sampled_at: DateTime::<Utc>::UNIX_EPOCH,
        start_id: fields[19].to_string(),
        cpu_us: (user + system) * TICK_US,
        rss_bytes: rss * page_bytes,
    })
}

#[cfg(target_os = "linux")]
fn parse_start_id(stat: &str) -> Result<String, String> {
    let (_, rest) = stat
        .rsplit_once(')')
        .ok_or_else(|| "invalid process stats".to_string())?;
    let fields: Vec<&str> = rest.split_whitespace().collect();
    if fields.len() <= 19 {
        return Err("invalid process stats".to_string());
    }
    fields[19]
        .parse::<u64>()
        .map_err(|err| format!("parse process identity: {err}"))?;
    Ok(fields[19].to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn sample_json_format_matches_go_rfc3339_nano() {
        let cases = [
            (
                Utc.with_ymd_and_hms(2026, 10, 6, 12, 34, 56).unwrap(),
                "2026-10-06T12:34:56Z",
            ),
            (
                DateTime::<Utc>::from_timestamp(1_791_290_096, 500_000_000).unwrap(),
                "2026-10-06T12:34:56.5Z",
            ),
            (
                DateTime::<Utc>::from_timestamp(1_791_290_096, 123_000_000).unwrap(),
                "2026-10-06T12:34:56.123Z",
            ),
            (
                DateTime::<Utc>::from_timestamp(1_791_290_096, 1).unwrap(),
                "2026-10-06T12:34:56.000000001Z",
            ),
            (
                DateTime::<Utc>::from_timestamp(1_791_290_096, 123_456_789).unwrap(),
                "2026-10-06T12:34:56.123456789Z",
            ),
        ];

        for (ts, want_ts) in cases {
            let sample = Sample {
                sampled_at: ts,
                start_id: "999".to_string(),
                cpu_us: 1_680_000,
                rss_bytes: 409_600,
            };
            let json = serde_json::to_string(&sample).expect("serialize sample");
            let want = format!(
                r#"{{"sampled_at":"{want_ts}","process_start_id":"999","cpu_us":1680000,"rss_bytes":409600}}"#
            );
            assert_eq!(json, want);
            let roundtrip: Sample = serde_json::from_str(&json).expect("deserialize sample");
            assert_eq!(roundtrip, sample);
        }
    }

    #[cfg(target_os = "linux")]
    fn stat_fixture() -> Vec<String> {
        let mut fields = vec!["0".to_string(); 22];
        fields[0] = "S".to_string();
        fields[11] = "123".to_string();
        fields[12] = "45".to_string();
        fields[19] = "999".to_string();
        fields[21] = "100".to_string();
        fields
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn parse_stat_cases() {
        let cases: Vec<(&str, Box<dyn Fn(&mut [String])>, bool)> = vec![
            ("valid with tricky command", Box::new(|_| {}), false),
            ("zombie", Box::new(|f| f[0] = "Z".to_string()), true),
            ("dead", Box::new(|f| f[0] = "X".to_string()), true),
            ("invalid user CPU", Box::new(|f| f[11] = "no".to_string()), true),
            (
                "invalid system CPU",
                Box::new(|f| f[12] = "no".to_string()),
                true,
            ),
            (
                "negative user CPU",
                Box::new(|f| f[11] = "-1".to_string()),
                true,
            ),
            (
                "negative system CPU",
                Box::new(|f| f[12] = "-1".to_string()),
                true,
            ),
            ("negative RSS", Box::new(|f| f[21] = "-1".to_string()), true),
            (
                "overflow system CPU",
                Box::new(|f| f[12] = i64::MAX.to_string()),
                true,
            ),
            (
                "overflow user CPU",
                Box::new(|f| f[11] = i64::MAX.to_string()),
                true,
            ),
            (
                "overflow combined CPU",
                Box::new(|f| {
                    let half = (i64::MAX / TICK_US) / 2 + 1;
                    f[11] = half.to_string();
                    f[12] = half.to_string();
                }),
                true,
            ),
            (
                "overflow RSS",
                Box::new(|f| f[21] = i64::MAX.to_string()),
                true,
            ),
            (
                "invalid identity",
                Box::new(|f| f[19] = "no".to_string()),
                true,
            ),
            (
                "negative identity",
                Box::new(|f| f[19] = "-5".to_string()),
                true,
            ),
        ];

        for (name, modify, want_err) in cases {
            let mut fields = stat_fixture();
            modify(&mut fields);
            let line = format!("123 (name ) with ( spaces)) {}", fields.join(" "));
            let res = parse_stat(&line, 4096);
            assert_eq!(res.is_err(), want_err, "case {name}: res={res:?}");
            if !want_err {
                let got = res.unwrap();
                assert_eq!(got.cpu_us, 1_680_000);
                assert_eq!(got.rss_bytes, 409_600);
                assert_eq!(got.start_id, "999");
            }
        }

        // Invalid page size rejected.
        let line = format!("123 (ok) {}", stat_fixture().join(" "));
        assert!(parse_stat(&line, 0).is_err());
        assert!(parse_stat(&line, -4096).is_err());

        // Malformed lines rejected.
        for bad in ["", "123 (x) S 1", "123 x S"] {
            assert!(parse_stat(bad, 4096).is_err(), "accepted {bad:?}");
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn parse_start_id_accepts_zombie_and_tricky_comm() {
        let mut fields = stat_fixture();
        fields[0] = "Z".to_string();
        fields[19] = "987654".to_string();
        let line = format!("123 (name ) with ( spaces)) {}", fields.join(" "));
        assert_eq!(parse_start_id(&line).unwrap(), "987654");

        for bad in ["", "123 (x) S 1", "123 x S"] {
            assert!(parse_start_id(bad).is_err(), "accepted {bad:?}");
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn read_self_checks_identity() {
        assert!(SUPPORTED);
        let pid = std::process::id() as i32;
        let got = read(pid, "").expect("read self");
        assert!(got.sampled_at > DateTime::<Utc>::UNIX_EPOCH);
        assert!(got.rss_bytes > 0);
        assert!(got.cpu_us >= 0);

        let start_id = read_start_id(pid).expect("read_start_id self");
        assert_eq!(start_id, got.start_id);

        read(pid, &got.start_id).expect("read self with matching start_id");

        let start: u64 = got.start_id.parse().expect("u64 start_id");
        assert!(
            read(pid, &(start + 1).to_string()).is_err(),
            "accepted reused PID"
        );
        assert!(read(0, "").is_err(), "accepted zero PID");
        assert!(read(-1, "").is_err(), "accepted negative PID");
        assert!(read_start_id(0).is_err(), "accepted zero PID in start_id");
    }
}
