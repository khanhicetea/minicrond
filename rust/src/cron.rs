//! 5-field cron expression parser, `@every` Go duration parser, and DST-safe
//! schedule evaluator ported from Go (`internal/config/config.go`,
//! `internal/scheduler/scheduler.go`, and `robfig/cron/v3`).

use std::str::FromStr;

use chrono::{
    DateTime, Datelike, Duration, FixedOffset, LocalResult, NaiveDate, NaiveDateTime, NaiveTime,
    Offset, TimeZone, Timelike, Utc,
};
use chrono_tz::{GapInfo, Tz, TzOffset};

/// Top bit set in a field bitmask when the field contains an unstepped wildcard
/// (`*`, `?`, or `*/1`), matching `robfig/cron/v3`'s `starBit`.
const STAR_BIT: u64 = 1u64 << 63;

/// Maximum nanoseconds representable in Go's `time.Duration` (`math.MaxInt64`).
const MAX_GO_DURATION_NS: u128 = i64::MAX as u128;

/// Maximum years searched ahead for the next cron occurrence (matches `robfig/cron/v3`).
const CRON_YEAR_LIMIT: i32 = 5;

/// Parses a Go `time.ParseDuration` string into a `std::time::Duration`.
///
/// Supports `ns`, `us`, `µs` (U+00B5), `μs` (U+03BC), `ms`, `s`, `m`, `h`,
/// fractional numbers (e.g. `1.5h`, `.5s`, `5.s`), compound strings (e.g.
/// `1h30m15s`), and an optional leading `+`. Rejects empty strings, negative
/// values, unknown/missing units, whitespace, and values overflowing Go's
/// signed 64-bit nanosecond `time.Duration`.
pub fn parse_go_duration(s: &str) -> Result<std::time::Duration, String> {
    let orig = s;
    if s.is_empty() {
        return Err(format!("time: invalid duration {orig:?}"));
    }

    let mut rest = s;
    if let Some(after_plus) = rest.strip_prefix('+') {
        rest = after_plus;
    } else if rest.starts_with('-') {
        return Err(format!("time: negative duration not allowed {orig:?}"));
    }

    if rest.is_empty() {
        return Err(format!("time: invalid duration {orig:?}"));
    }
    if rest == "0" {
        return Ok(std::time::Duration::ZERO);
    }

    let mut total_ns: u128 = 0;

    while !rest.is_empty() {
        let bytes = rest.as_bytes();
        if !(bytes[0].is_ascii_digit() || bytes[0] == b'.') {
            return Err(format!("time: invalid duration {orig:?}"));
        }

        // Parse integer part.
        let mut int_part: u128 = 0;
        let mut has_int_digits = false;
        let mut int_overflow = false;
        let mut idx = 0;
        while idx < bytes.len() && bytes[idx].is_ascii_digit() {
            has_int_digits = true;
            let digit = u128::from(bytes[idx] - b'0');
            if !int_overflow {
                match int_part
                    .checked_mul(10)
                    .and_then(|v| v.checked_add(digit))
                {
                    Some(v) if v <= MAX_GO_DURATION_NS => int_part = v,
                    _ => int_overflow = true,
                }
            }
            idx += 1;
        }

        // Parse optional fractional part.
        let mut frac_val: u128 = 0;
        let mut frac_scale: u128 = 1;
        let mut has_frac_digits = false;
        if idx < bytes.len() && bytes[idx] == b'.' {
            idx += 1;
            while idx < bytes.len() && bytes[idx].is_ascii_digit() {
                has_frac_digits = true;
                let digit = u128::from(bytes[idx] - b'0');
                // 1e18 exceeds the largest unit (3.6e12 ns/h) by 5+ orders of
                // magnitude, so additional digits cannot affect nanoseconds
                // and `frac_val * unit_ns` stays far below `u128::MAX`.
                if frac_scale < 1_000_000_000_000_000_000 {
                    frac_val = frac_val * 10 + digit;
                    frac_scale *= 10;
                }
                idx += 1;
            }
        }

        if !has_int_digits && !has_frac_digits {
            return Err(format!("time: invalid duration {orig:?}"));
        }

        rest = &rest[idx..];

        // Scan unit (non-digit, non-'.' characters).
        let unit_end = rest
            .char_indices()
            .find(|&(_, ch)| ch.is_ascii_digit() || ch == '.')
            .map(|(i, _)| i)
            .unwrap_or(rest.len());

        if unit_end == 0 {
            return Err(format!("time: missing unit in duration {orig:?}"));
        }

        let unit_str = &rest[..unit_end];
        rest = &rest[unit_end..];

        let unit_ns: u128 = match unit_str {
            "ns" => 1,
            "us" | "µs" | "μs" => 1_000,
            "ms" => 1_000_000,
            "s" => 1_000_000_000,
            "m" => 60 * 1_000_000_000,
            "h" => 3_600 * 1_000_000_000,
            _ => {
                return Err(format!(
                    "time: unknown unit {unit_str:?} in duration {orig:?}"
                ));
            }
        };

        if int_overflow {
            return Err(format!("time: invalid duration {orig:?} (overflow)"));
        }

        let int_ns = int_part
            .checked_mul(unit_ns)
            .ok_or_else(|| format!("time: invalid duration {orig:?} (overflow)"))?;
        if int_ns > MAX_GO_DURATION_NS {
            return Err(format!("time: invalid duration {orig:?} (overflow)"));
        }

        let frac_ns = if has_frac_digits && frac_val > 0 {
            (frac_val * unit_ns) / frac_scale
        } else {
            0
        };

        total_ns = total_ns
            .checked_add(int_ns)
            .and_then(|v| v.checked_add(frac_ns))
            .ok_or_else(|| format!("time: invalid duration {orig:?} (overflow)"))?;
        if total_ns > MAX_GO_DURATION_NS {
            return Err(format!("time: invalid duration {orig:?} (overflow)"));
        }
    }

    Ok(std::time::Duration::from_nanos(total_ns as u64))
}

/// Parses an IANA timezone name into a [`chrono_tz::Tz`].
///
/// Matches Go's `time.LoadLocation`: accepts `""` and `"UTC"` as [`Tz::UTC`],
/// `"Local"` by inspecting the system's local timezone configuration, and all
/// standard case-sensitive IANA timezone names (e.g. `"Etc/UTC"`,
/// `"America/New_York"`, `"Europe/Berlin"`, `"Australia/Lord_Howe"`).
pub fn parse_timezone(tz: &str) -> Result<Tz, String> {
    if tz.is_empty() || tz == "UTC" {
        return Ok(Tz::UTC);
    }
    if tz == "Local" {
        return resolve_local_timezone();
    }
    Tz::from_str(tz).map_err(|_| format!("unknown time zone {tz}"))
}

fn resolve_local_timezone() -> Result<Tz, String> {
    // 1. Check TZ environment variable.
    if let Ok(env_tz) = std::env::var("TZ") {
        let trimmed = env_tz.strip_prefix(':').unwrap_or(&env_tz);
        if !trimmed.is_empty() {
            if let Ok(parsed) = Tz::from_str(trimmed) {
                return Ok(parsed);
            }
        }
    }

    // 2. Check /etc/localtime symlink target (e.g. /usr/share/zoneinfo/America/New_York).
    if let Ok(target) = std::fs::read_link("/etc/localtime") {
        if let Some(target_str) = target.to_str() {
            if let Some((_, name)) = target_str.rsplit_once("zoneinfo/") {
                if let Ok(parsed) = Tz::from_str(name) {
                    return Ok(parsed);
                }
            }
        }
    }

    // 3. Check /etc/timezone (Debian/Ubuntu).
    if let Ok(contents) = std::fs::read_to_string("/etc/timezone") {
        let name = contents.trim();
        if !name.is_empty() {
            if let Ok(parsed) = Tz::from_str(name) {
                return Ok(parsed);
            }
        }
    }

    // 4. Fallback to UTC when local timezone is unidentifiable (e.g. minimal container).
    Ok(Tz::UTC)
}

/// Validates a schedule expression (`@every <dur>`, descriptor, or 5-field cron).
///
/// Matches Go's `config.ValidateSchedule`:
/// - `@every <dur>` requires a valid Go duration `>= 1s`.
/// - Descriptors: `@yearly`, `@annually`, `@monthly`, `@weekly`, `@daily`,
///   `@midnight`, `@hourly`.
/// - Standard 5-field cron: `minute hour dom month dow`.
pub fn validate_schedule(schedule: &str) -> Result<(), String> {
    if let Some(rest) = schedule.strip_prefix("@every ") {
        let dur = parse_go_duration(rest)?;
        if dur < std::time::Duration::from_secs(1) {
            return Err("minimum @every interval is 1s".to_string());
        }
        return Ok(());
    }
    let _ = parse_cron_spec(schedule)?;
    Ok(())
}

#[derive(Debug, Clone, Copy)]
struct FieldBounds {
    min: u32,
    max: u32,
    is_dow: bool,
    names: &'static [(&'static str, u32)],
}

const MINUTE_BOUNDS: FieldBounds = FieldBounds {
    min: 0,
    max: 59,
    is_dow: false,
    names: &[],
};

const HOUR_BOUNDS: FieldBounds = FieldBounds {
    min: 0,
    max: 23,
    is_dow: false,
    names: &[],
};

const DOM_BOUNDS: FieldBounds = FieldBounds {
    min: 1,
    max: 31,
    is_dow: false,
    names: &[],
};

const MONTH_BOUNDS: FieldBounds = FieldBounds {
    min: 1,
    max: 12,
    is_dow: false,
    names: &[
        ("jan", 1),
        ("feb", 2),
        ("mar", 3),
        ("apr", 4),
        ("may", 5),
        ("jun", 6),
        ("jul", 7),
        ("aug", 8),
        ("sep", 9),
        ("oct", 10),
        ("nov", 11),
        ("dec", 12),
    ],
};

const DOW_BOUNDS: FieldBounds = FieldBounds {
    min: 0,
    max: 6,
    is_dow: true,
    names: &[
        ("sun", 0),
        ("mon", 1),
        ("tue", 2),
        ("wed", 3),
        ("thu", 4),
        ("fri", 5),
        ("sat", 6),
    ],
};

fn get_bits(min: u32, max: u32, step: u32) -> u64 {
    let mut bits = 0u64;
    let mut i = min;
    while i <= max {
        bits |= 1u64 << i;
        match i.checked_add(step) {
            Some(next) => i = next,
            None => break,
        }
    }
    bits
}

fn all_bits(b: FieldBounds) -> u64 {
    get_bits(b.min, b.max, 1) | STAR_BIT
}

fn parse_uint(expr: &str) -> Result<u32, String> {
    if expr.is_empty() {
        return Err(format!("failed to parse int from {expr:?}"));
    }
    let val = expr
        .parse::<i64>()
        .map_err(|_| format!("failed to parse int from {expr}"))?;
    if val < 0 {
        return Err(format!("negative number ({val}) not allowed: {expr}"));
    }
    u32::try_from(val).map_err(|_| format!("integer overflow in {expr}"))
}

fn parse_int_or_name(expr: &str, b: FieldBounds) -> Result<u32, String> {
    if !b.names.is_empty() {
        let lower = expr.to_ascii_lowercase();
        for &(name, val) in b.names {
            if lower == name {
                return Ok(val);
            }
        }
    }
    parse_uint(expr)
}

fn parse_range(expr: &str, b: FieldBounds) -> Result<u64, String> {
    if expr.is_empty() {
        return Err("empty range expression".to_string());
    }

    let range_and_step: Vec<&str> = expr.split('/').collect();
    if range_and_step.len() > 2 {
        return Err(format!("too many slashes: {expr}"));
    }

    let low_and_high: Vec<&str> = range_and_step[0].split('-').collect();
    let single_digit = low_and_high.len() == 1;

    let mut extra = 0u64;
    let start: u32;
    let mut end: u32;
    let parse_max = if b.is_dow { 7 } else { b.max };

    if low_and_high[0] == "*" || low_and_high[0] == "?" {
        if low_and_high.len() != 1 {
            return Err(format!("invalid wildcard range: {expr}"));
        }
        start = b.min;
        end = b.max;
        extra = STAR_BIT;
    } else {
        start = parse_int_or_name(low_and_high[0], b)?;
        match low_and_high.len() {
            1 => end = start,
            2 => end = parse_int_or_name(low_and_high[1], b)?,
            _ => return Err(format!("too many hyphens: {expr}")),
        }
    }

    let step = match range_and_step.len() {
        1 => 1,
        2 => {
            let s = parse_uint(range_and_step[1])?;
            // Special handling per robfig/cron v3: "N/step" means "N-max/step".
            if single_digit {
                end = if b.is_dow && start == 7 { 7 } else { b.max };
            }
            if s > 1 {
                extra = 0;
            }
            s
        }
        _ => unreachable!(),
    };

    if start < b.min {
        return Err(format!(
            "beginning of range ({start}) below minimum ({}): {expr}",
            b.min
        ));
    }
    if end > parse_max {
        return Err(format!(
            "end of range ({end}) above maximum ({parse_max}): {expr}"
        ));
    }
    if start > end {
        return Err(format!(
            "beginning of range ({start}) beyond end of range ({end}): {expr}"
        ));
    }
    if step == 0 {
        return Err(format!("step of range should be a positive number: {expr}"));
    }

    let mut bits = get_bits(start, end, step);
    if b.is_dow && (bits & (1u64 << 7)) != 0 {
        bits = (bits & !(1u64 << 7)) | (1u64 << 0);
    }
    Ok(bits | extra)
}

fn parse_field(field: &str, b: FieldBounds) -> Result<u64, String> {
    if field.is_empty() {
        return Err("empty cron field".to_string());
    }
    let mut bits = 0u64;
    for part in field.split(',') {
        bits |= parse_range(part, b)?;
    }
    if (bits & !STAR_BIT) == 0 {
        return Err(format!("cron field matched no values: {field}"));
    }
    Ok(bits)
}

#[derive(Debug, Clone, Copy)]
struct CronSpec {
    minute: u64,
    hour: u64,
    dom: u64,
    month: u64,
    dow: u64,
    tz_override: Option<Tz>,
}

fn parse_cron_spec(raw: &str) -> Result<CronSpec, String> {
    if raw.is_empty() {
        return Err("empty spec string".to_string());
    }

    let mut spec = raw;
    let mut tz_override = None;

    if spec.starts_with("TZ=") || spec.starts_with("CRON_TZ=") {
        let eq = spec.find('=').unwrap();
        let ws = spec
            .find(char::is_whitespace)
            .ok_or_else(|| format!("missing schedule after timezone prefix: {raw}"))?;
        let tz_name = &spec[eq + 1..ws];
        tz_override = Some(parse_timezone(tz_name)?);
        spec = spec[ws..].trim_start();
        if spec.is_empty() {
            return Err("empty spec string".to_string());
        }
    }

    if spec.starts_with('@') {
        let mut parsed = match spec {
            "@yearly" | "@annually" => CronSpec {
                minute: 1u64 << 0,
                hour: 1u64 << 0,
                dom: 1u64 << 1,
                month: 1u64 << 1,
                dow: all_bits(DOW_BOUNDS),
                tz_override,
            },
            "@monthly" => CronSpec {
                minute: 1u64 << 0,
                hour: 1u64 << 0,
                dom: 1u64 << 1,
                month: all_bits(MONTH_BOUNDS),
                dow: all_bits(DOW_BOUNDS),
                tz_override,
            },
            "@weekly" => CronSpec {
                minute: 1u64 << 0,
                hour: 1u64 << 0,
                dom: all_bits(DOM_BOUNDS),
                month: all_bits(MONTH_BOUNDS),
                dow: 1u64 << 0,
                tz_override,
            },
            "@daily" | "@midnight" => CronSpec {
                minute: 1u64 << 0,
                hour: 1u64 << 0,
                dom: all_bits(DOM_BOUNDS),
                month: all_bits(MONTH_BOUNDS),
                dow: all_bits(DOW_BOUNDS),
                tz_override,
            },
            "@hourly" => CronSpec {
                minute: 1u64 << 0,
                hour: all_bits(HOUR_BOUNDS),
                dom: all_bits(DOM_BOUNDS),
                month: all_bits(MONTH_BOUNDS),
                dow: all_bits(DOW_BOUNDS),
                tz_override,
            },
            _ => return Err(format!("unrecognized descriptor: {spec}")),
        };
        parsed.tz_override = tz_override;
        return Ok(parsed);
    }

    let fields: Vec<&str> = spec.split_whitespace().collect();
    if fields.len() != 5 {
        return Err(format!(
            "expected exactly 5 fields, found {}: {fields:?}",
            fields.len()
        ));
    }

    let minute = parse_field(fields[0], MINUTE_BOUNDS)?;
    let hour = parse_field(fields[1], HOUR_BOUNDS)?;
    let dom = parse_field(fields[2], DOM_BOUNDS)?;
    let month = parse_field(fields[3], MONTH_BOUNDS)?;
    let dow = parse_field(fields[4], DOW_BOUNDS)?;

    Ok(CronSpec {
        minute,
        hour,
        dom,
        month,
        dow,
        tz_override,
    })
}

impl CronSpec {
    fn day_matches<Z: TimeZone>(&self, dt: &DateTime<Z>) -> bool {
        let dom_match = (self.dom & (1u64 << dt.day())) != 0;
        let dow_match = (self.dow & (1u64 << dt.weekday().num_days_from_sunday())) != 0;
        if (self.dom & STAR_BIT) != 0 || (self.dow & STAR_BIT) != 0 {
            dom_match && dow_match
        } else {
            dom_match || dow_match
        }
    }

    /// Evaluates the next matching instant strictly after `after` in an IANA
    /// timezone `tz`, matching `robfig/cron/v3`'s `SpecSchedule.Next` semantics
    /// (5-year search cap, nonexistent wall times skipped).
    fn next_in_tz(&self, after: DateTime<Tz>) -> Option<DateTime<Tz>> {
        let tz = after.timezone();
        let nanos = after.timestamp_subsec_nanos().min(999_999_999);
        let mut t = after + Duration::nanoseconds(1_000_000_000 - i64::from(nanos));
        let mut added = false;
        let year_limit = t.year() + CRON_YEAR_LIMIT;

        'wrap: loop {
            if t.year() > year_limit {
                return None;
            }

            // Month
            while (self.month & (1u64 << t.month())) == 0 {
                if !added {
                    added = true;
                    t = make_local_tz(tz, t.year(), t.month(), 1, 0, 0, 0)?;
                }
                let (ny, nm) = if t.month() == 12 {
                    (t.year() + 1, 1)
                } else {
                    (t.year(), t.month() + 1)
                };
                t = make_local_tz(tz, ny, nm, 1, 0, 0, 0)?;
                if t.month() == 1 {
                    continue 'wrap;
                }
            }

            // Day (DOM/DOW)
            while !self.day_matches(&t) {
                if !added {
                    added = true;
                    t = make_local_tz(tz, t.year(), t.month(), t.day(), 0, 0, 0)?;
                }
                let next_date = t.date_naive().succ_opt()?;
                t = make_local_tz(tz, next_date.year(), next_date.month(), next_date.day(), 0, 0, 0)?;
                if t.day() == 1 {
                    continue 'wrap;
                }
            }

            // Hour
            while (self.hour & (1u64 << t.hour())) == 0 {
                if !added {
                    added = true;
                    t -= Duration::seconds(i64::from(t.minute()) * 60 + i64::from(t.second()));
                }
                let prev_t = t;
                let prev_date = t.date_naive();
                let prev_hour = t.hour();
                t += Duration::hours(1);

                // On a non-hour fall-back fold (e.g. Australia/Lord_Howe 30m shift),
                // advancing 1 hour from 01:30+10:30 lands on 02:30+10:30, skipping
                // valid 02:00..02:29. Snap back to HH:00:00 if that wall time exists
                // and is strictly after prev_t.
                if t.hour() != prev_hour && t.minute() != 0 {
                    if let Some(hour_start) =
                        make_local_tz_exact(tz, t.year(), t.month(), t.day(), t.hour(), 0, 0)
                    {
                        if hour_start > prev_t {
                            t = hour_start;
                        }
                    }
                }

                if t.hour() == 0 || t.date_naive() != prev_date {
                    continue 'wrap;
                }
            }

            // Minute
            while (self.minute & (1u64 << t.minute())) == 0 {
                if !added {
                    added = true;
                    t -= Duration::seconds(i64::from(t.second()));
                }
                let prev_hour = t.hour();
                t += Duration::minutes(1);
                if t.minute() == 0 || t.hour() != prev_hour {
                    continue 'wrap;
                }
            }

            // Second (5-field cron only matches second == 0)
            if t.second() != 0 {
                added = true;
                t += Duration::seconds(60 - i64::from(t.second()));
                continue 'wrap;
            }

            return Some(t);
        }
    }

    /// Evaluates the next matching instant strictly after `after` in a fixed
    /// UTC offset (no DST transitions), used to check whether any scheduled
    /// wall minute falls inside a spring-forward gap.
    fn next_in_fixed(&self, after: DateTime<FixedOffset>) -> Option<DateTime<FixedOffset>> {
        let fixed = *after.offset();
        let nanos = after.timestamp_subsec_nanos().min(999_999_999);
        let mut t = after + Duration::nanoseconds(1_000_000_000 - i64::from(nanos));
        let mut added = false;
        let year_limit = t.year() + CRON_YEAR_LIMIT;

        'wrap: loop {
            if t.year() > year_limit {
                return None;
            }

            // Month
            while (self.month & (1u64 << t.month())) == 0 {
                if !added {
                    added = true;
                    t = make_local_fixed(fixed, t.year(), t.month(), 1, 0, 0, 0)?;
                }
                let (ny, nm) = if t.month() == 12 {
                    (t.year() + 1, 1)
                } else {
                    (t.year(), t.month() + 1)
                };
                t = make_local_fixed(fixed, ny, nm, 1, 0, 0, 0)?;
                if t.month() == 1 {
                    continue 'wrap;
                }
            }

            // Day
            while !self.day_matches(&t) {
                if !added {
                    added = true;
                    t = make_local_fixed(fixed, t.year(), t.month(), t.day(), 0, 0, 0)?;
                }
                let next_date = t.date_naive().succ_opt()?;
                t = make_local_fixed(
                    fixed,
                    next_date.year(),
                    next_date.month(),
                    next_date.day(),
                    0,
                    0,
                    0,
                )?;
                if t.day() == 1 {
                    continue 'wrap;
                }
            }

            // Hour
            while (self.hour & (1u64 << t.hour())) == 0 {
                if !added {
                    added = true;
                    t = make_local_fixed(fixed, t.year(), t.month(), t.day(), t.hour(), 0, 0)?;
                }
                t += Duration::hours(1);
                if t.hour() == 0 {
                    continue 'wrap;
                }
            }

            // Minute
            while (self.minute & (1u64 << t.minute())) == 0 {
                if !added {
                    added = true;
                    t -= Duration::seconds(i64::from(t.second()));
                }
                t += Duration::minutes(1);
                if t.minute() == 0 {
                    continue 'wrap;
                }
            }

            // Second (5-field cron only matches second == 0)
            if t.second() != 0 {
                added = true;
                t += Duration::seconds(60 - i64::from(t.second()));
                continue 'wrap;
            }

            return Some(t);
        }
    }
}

/// Constructs a local `DateTime<Tz>`, matching Go's `time.Date` semantics:
/// - Unique local time -> `Single`.
/// - Ambiguous (fall-back) -> earliest (first) occurrence.
/// - Nonexistent (spring-forward gap) -> applies pre-transition offset (lands
///   at the gap end shifted by the offset delta).
fn make_local_tz(
    tz: Tz,
    year: i32,
    month: u32,
    day: u32,
    hour: u32,
    minute: u32,
    second: u32,
) -> Option<DateTime<Tz>> {
    let date = NaiveDate::from_ymd_opt(year, month, day)?;
    let time = NaiveTime::from_hms_opt(hour, minute, second)?;
    let naive = NaiveDateTime::new(date, time);
    match tz.from_local_datetime(&naive) {
        LocalResult::Single(dt) => Some(dt),
        LocalResult::Ambiguous(earliest, _) => Some(earliest),
        LocalResult::None => {
            if let Some(gap) = GapInfo::new(&naive, &tz) {
                if let Some((_, pre_offset)) = gap.begin {
                    let pre_secs = i64::from(pre_offset.fix().local_minus_utc());
                    let utc = naive.and_utc() - Duration::seconds(pre_secs);
                    return Some(utc.with_timezone(&tz));
                }
                if let Some(end) = gap.end {
                    return Some(end);
                }
            }
            None
        }
    }
}

/// Constructs a local `DateTime<Tz>` only when that wall clock time actually
/// exists (unique or ambiguous, never inside a spring-forward gap).
fn make_local_tz_exact(
    tz: Tz,
    year: i32,
    month: u32,
    day: u32,
    hour: u32,
    minute: u32,
    second: u32,
) -> Option<DateTime<Tz>> {
    let date = NaiveDate::from_ymd_opt(year, month, day)?;
    let time = NaiveTime::from_hms_opt(hour, minute, second)?;
    let naive = NaiveDateTime::new(date, time);
    match tz.from_local_datetime(&naive) {
        LocalResult::Single(dt) => Some(dt),
        LocalResult::Ambiguous(earliest, _) => Some(earliest),
        LocalResult::None => None,
    }
}

fn make_local_fixed(
    fixed: FixedOffset,
    year: i32,
    month: u32,
    day: u32,
    hour: u32,
    minute: u32,
    second: u32,
) -> Option<DateTime<FixedOffset>> {
    let date = NaiveDate::from_ymd_opt(year, month, day)?;
    let time = NaiveTime::from_hms_opt(hour, minute, second)?;
    let naive = NaiveDateTime::new(date, time);
    fixed.from_local_datetime(&naive).single()
}

fn offset_at_ts(tz: Tz, ts: i64) -> Option<TzOffset> {
    DateTime::<Utc>::from_timestamp(ts, 0).map(|u| tz.offset_from_utc_datetime(&u.naive_utc()))
}

fn offset_secs_at_ts(tz: Tz, ts: i64) -> Option<i32> {
    offset_at_ts(tz, ts).map(|o| o.fix().local_minus_utc())
}

fn is_fixed_utc_zone(tz: Tz) -> bool {
    matches!(
        tz,
        Tz::UTC | Tz::Etc__UTC | Tz::GMT | Tz::Etc__GMT | Tz::Etc__GMT0 | Tz::Etc__Universal | Tz::Etc__Zulu | Tz::Universal | Tz::Zulu
    )
}

/// Returns the `(start, end)` UTC bounds of the timezone offset span in effect
/// at `dt`, matching Go's `time.Time.ZoneBounds()`:
/// - `start`: exact UTC instant when `dt`'s current zone span began (`offset(start) == cur`
///   and `offset(start - 1s) != cur`), or `None` if it extends back indefinitely.
/// - `end`: exact UTC instant when the next zone span begins (`offset(end - 1s) == cur`
///   and `offset(end) != cur`), or `None` if it extends forward indefinitely.
pub fn zone_bounds(dt: DateTime<Tz>) -> (Option<DateTime<Utc>>, Option<DateTime<Utc>>) {
    let tz = dt.timezone();
    if is_fixed_utc_zone(tz) {
        return (None, None);
    }

    let ts = dt.timestamp();
    let cur = *dt.offset();

    let start = find_prev_zone_bound(tz, ts, cur);
    let end = find_next_zone_bound(tz, ts, cur);
    (start, end)
}

fn find_prev_zone_bound(tz: Tz, ts: i64, cur: TzOffset) -> Option<DateTime<Utc>> {
    const DAY: i64 = 86_400;
    const WEEK: i64 = 7 * DAY;
    const MONTH: i64 = 30 * DAY;
    const YEAR: i64 = 365 * DAY;

    let mut hi = ts;
    let mut prev_probe = ts;

    // 1. Check 1 day back first (catches recent transitions / folds in 1 lookup).
    // 2. Step back by 7 days for 2 years (catches all active DST regimes including
    //    short ~29-day Ramadan shifts such as Africa/Casablanca).
    // 3. Step back by 30 days up to 20 years, then by 365 days up to 200 years
    //    for historical fixed-era transitions.
    let phases: &[(i64, i64)] = &[
        (DAY, DAY),
        (WEEK, 2 * YEAR),
        (MONTH, 20 * YEAR),
        (YEAR, 200 * YEAR),
    ];

    let mut lo: Option<i64> = None;
    'outer: for &(step, horizon) in phases {
        let min_ts = ts.saturating_sub(horizon);
        while prev_probe > min_ts {
            let probe = prev_probe.saturating_sub(step).max(min_ts);
            match offset_at_ts(tz, probe) {
                Some(off) if off != cur => {
                    lo = Some(probe);
                    hi = prev_probe;
                    break 'outer;
                }
                Some(_) => {
                    prev_probe = probe;
                }
                None => break 'outer,
            }
        }
    }

    let mut lo = lo?;
    // Invariant: offset(lo) != cur, offset(hi) == cur, lo < hi.
    while hi - lo > 1 {
        let mid = lo + (hi - lo) / 2;
        if offset_at_ts(tz, mid) == Some(cur) {
            hi = mid;
        } else {
            lo = mid;
        }
    }
    DateTime::<Utc>::from_timestamp(hi, 0)
}

fn find_next_zone_bound(tz: Tz, ts: i64, cur: TzOffset) -> Option<DateTime<Utc>> {
    const DAY: i64 = 86_400;
    const WEEK: i64 = 7 * DAY;
    const MONTH: i64 = 30 * DAY;
    const YEAR: i64 = 365 * DAY;

    let mut lo = ts;
    let mut prev_probe = ts;

    let phases: &[(i64, i64)] = &[
        (DAY, DAY),
        (WEEK, 2 * YEAR),
        (MONTH, 20 * YEAR),
        (YEAR, 200 * YEAR),
    ];

    let mut hi: Option<i64> = None;
    'outer: for &(step, horizon) in phases {
        let max_ts = ts.saturating_add(horizon);
        while prev_probe < max_ts {
            let probe = prev_probe.saturating_add(step).min(max_ts);
            match offset_at_ts(tz, probe) {
                Some(off) if off != cur => {
                    lo = prev_probe;
                    hi = Some(probe);
                    break 'outer;
                }
                Some(_) => {
                    prev_probe = probe;
                }
                None => break 'outer,
            }
        }
    }

    let mut hi = hi?;
    // Invariant: offset(lo) == cur, offset(hi) != cur, lo < hi.
    while hi - lo > 1 {
        let mid = lo + (hi - lo) / 2;
        if offset_at_ts(tz, mid) == Some(cur) {
            lo = mid;
        } else {
            hi = mid;
        }
    }
    DateTime::<Utc>::from_timestamp(hi, 0)
}

/// Reports whether `dt` lies in the second copy of a wall-clock interval
/// repeated by a backward offset transition (a DST "fall back" of any size,
/// including 30-minute folds like `Australia/Lord_Howe`) and returns the exact
/// UTC instant that second copy ends.
fn second_fold_end(dt: DateTime<Tz>) -> Option<DateTime<Utc>> {
    let tz = dt.timezone();
    if is_fixed_utc_zone(tz) {
        return None;
    }

    // Fast path: a timestamp lies in a fold's second copy iff its local wall
    // time is ambiguous AND `dt` carries the later (smaller) UTC offset.
    let (earliest, latest) = match tz.offset_from_local_datetime(&dt.naive_local()) {
        LocalResult::Ambiguous(e, l) => (e, l),
        _ => return None,
    };

    if *dt.offset() != latest {
        return None;
    }

    let prev_secs = earliest.fix().local_minus_utc();
    let cur_secs = latest.fix().local_minus_utc();
    if prev_secs <= cur_secs {
        return None;
    }

    let delta = i64::from(prev_secs - cur_secs);
    let ts = dt.timestamp();

    // The transition instant T satisfies `ts - delta < T <= ts`, so `ts - delta`
    // is guaranteed to precede T. Binary search `[lo, hi]` for the exact second T
    // where the offset switches to `latest`.
    let mut lo = ts - delta;
    let mut hi = ts;
    if offset_secs_at_ts(tz, lo) == Some(cur_secs) {
        // Fallback to full zone_bounds if a synthetic/degenerate span existed.
        let (start, _) = zone_bounds(dt);
        let start = start?;
        let before = offset_secs_at_ts(tz, start.timestamp() - 1)?;
        if before <= cur_secs {
            return None;
        }
        let end = start + Duration::seconds(i64::from(before - cur_secs));
        return if dt.with_timezone(&Utc) < end {
            Some(end)
        } else {
            None
        };
    }

    while hi - lo > 1 {
        let mid = lo + (hi - lo) / 2;
        if offset_secs_at_ts(tz, mid) == Some(cur_secs) {
            hi = mid;
        } else {
            lo = mid;
        }
    }

    let start = DateTime::<Utc>::from_timestamp(hi, 0)?;
    let before = offset_secs_at_ts(tz, hi - 1)?;
    if before <= cur_secs {
        return None;
    }
    let end = start + Duration::seconds(i64::from(before - cur_secs));
    if dt.with_timezone(&Utc) < end {
        Some(end)
    } else {
        None
    }
}

/// Searches `(start, end]` for the first forward offset transition ("spring
/// forward") in `tz`, returning `(transition_utc, old_offset_secs, new_offset_secs)`.
fn forward_transition(start: DateTime<Utc>, end: DateTime<Utc>, tz: Tz) -> Option<(DateTime<Utc>, i32, i32)> {
    if end <= start || is_fixed_utc_zone(tz) {
        return None;
    }

    const STEP: i64 = 7 * 86_400; // 7 days: strictly shorter than any IANA DST regime (incl. Morocco Ramadan ~29d)

    let mut cursor_ts = start.timestamp();
    let end_ts = end.timestamp();
    let mut prev_secs = offset_secs_at_ts(tz, cursor_ts)?;

    while cursor_ts < end_ts {
        let next_ts = cursor_ts.saturating_add(STEP).min(end_ts);
        let probe_secs = offset_secs_at_ts(tz, next_ts)?;
        if probe_secs != prev_secs {
            // Binary search (cursor_ts, next_ts] for the exact transition second.
            let mut lo = cursor_ts;
            let mut hi = next_ts;
            while hi - lo > 1 {
                let mid = lo + (hi - lo) / 2;
                if offset_secs_at_ts(tz, mid)? == prev_secs {
                    lo = mid;
                } else {
                    hi = mid;
                }
            }
            let transition = DateTime::<Utc>::from_timestamp(hi, 0)?;
            let new_secs = offset_secs_at_ts(tz, hi)?;
            // Ensure transition is strictly after `start` and at or before `end`.
            if transition > start && transition <= end && new_secs > prev_secs {
                return Some((transition, prev_secs, new_secs));
            }
            prev_secs = new_secs;
            cursor_ts = hi;
        } else {
            cursor_ts = next_ts;
        }
    }

    None
}

fn truncate_to_minute_fixed(dt: DateTime<FixedOffset>) -> DateTime<FixedOffset> {
    dt - Duration::seconds(i64::from(dt.second()))
        - Duration::nanoseconds(i64::from(dt.timestamp_subsec_nanos().min(999_999_999)))
}

/// Compiled schedule supporting either `@every <duration>` intervals or
/// timezone-aware 5-field cron / descriptor schedules with DST-safe evaluation.
#[derive(Debug, Clone)]
pub struct CompiledSchedule {
    raw: String,
    interval: Option<Duration>,
    tz: Tz,
    cron: Option<CronSpec>,
}

impl CompiledSchedule {
    /// Compiles a schedule string and timezone name into a [`CompiledSchedule`].
    pub fn compile(schedule: &str, timezone: &str) -> Result<Self, String> {
        if let Some(raw_dur) = schedule.strip_prefix("@every ") {
            let std_dur = parse_go_duration(raw_dur)?;
            if std_dur.is_zero() {
                return Err(format!("schedule interval must be positive: {raw_dur:?}"));
            }
            let chrono_dur = Duration::from_std(std_dur)
                .map_err(|_| format!("schedule interval exceeds supported range: {raw_dur:?}"))?;
            return Ok(Self {
                raw: schedule.to_string(),
                interval: Some(chrono_dur),
                tz: Tz::UTC,
                cron: None,
            });
        }

        let tz = parse_timezone(timezone)?;
        let spec = parse_cron_spec(schedule)?;
        let effective_tz = spec.tz_override.unwrap_or(tz);
        Ok(Self {
            raw: schedule.to_string(),
            interval: None,
            tz: effective_tz,
            cron: Some(spec),
        })
    }

    /// Parses an IANA timezone name into a [`chrono_tz::Tz`].
    pub fn parse_timezone(tz: &str) -> Result<Tz, String> {
        parse_timezone(tz)
    }

    /// Returns `true` if this schedule is an `@every` interval schedule.
    pub fn is_every(&self) -> bool {
        self.interval.is_some()
    }

    /// Returns the interval duration if this is an `@every` schedule.
    pub fn interval(&self) -> Option<Duration> {
        self.interval
    }

    /// Returns the effective timezone for this schedule.
    pub fn timezone(&self) -> Tz {
        self.tz
    }

    /// Returns the raw schedule string.
    pub fn raw(&self) -> &str {
        &self.raw
    }

    /// Computes the next scheduled fire instant strictly after `after`
    /// (anchored to `anchor` for `@every` schedules).
    ///
    /// DST guarantees (matching Go's `compiledSchedule.nextFire`):
    /// - Fall-back folds: every wall minute inside a fold fires on its first
    ///   occurrence only; the repeated second copy is suppressed.
    /// - Spring-forward gaps: any scheduled wall minute(s) inside a nonexistent
    ///   forward gap coalesce to a single fire at the exact transition instant.
    /// - Impossible dates (e.g. Feb 31): returns `None` after the 5-year search cap.
    pub fn next_fire(&self, after: DateTime<Utc>, anchor: DateTime<Utc>) -> Option<DateTime<Utc>> {
        if let Some(interval) = self.interval {
            let interval_ns = interval.num_nanoseconds()?;
            if interval_ns <= 0 {
                return None;
            }
            if after < anchor {
                return anchor.checked_add_signed(interval);
            }
            let diff_ns = after.signed_duration_since(anchor).num_nanoseconds()?;
            let periods = diff_ns / interval_ns;
            if periods >= i64::MAX / interval_ns {
                return None;
            }
            let total_ns = (periods + 1).checked_mul(interval_ns)?;
            let candidate = anchor.checked_add_signed(Duration::nanoseconds(total_ns))?;
            if candidate <= after {
                return None;
            }
            return Some(candidate);
        }

        let spec = self.cron?;

        // Inside the second copy of a fold, every candidate before its end is
        // suppressed, so resume the search from 1 second before the fold ends.
        let mut from = after.with_timezone(&self.tz);
        if let Some(fold_end) = second_fold_end(from) {
            from = (fold_end - Duration::seconds(1)).with_timezone(&self.tz);
        }

        let mut candidate = spec.next_in_tz(from)?.with_timezone(&Utc);

        // Suppress every candidate landing in the second copy of a repeated
        // DST-fold interval: each wall minute fires on its first occurrence only.
        for _ in 0..4 {
            let Some(fold_end) = second_fold_end(candidate.with_timezone(&self.tz)) else {
                break;
            };
            let resume = (fold_end - Duration::seconds(1)).with_timezone(&self.tz);
            candidate = spec.next_in_tz(resume)?.with_timezone(&Utc);
        }

        // Coalesce any matching wall minute inside a nonexistent spring-forward
        // gap to a single fire at the exact transition instant.
        if let Some((transition, old_offset, new_offset)) =
            forward_transition(after, candidate, self.tz)
        {
            if let Some(fixed) = FixedOffset::east_opt(old_offset) {
                let gap_start = truncate_to_minute_fixed(transition.with_timezone(&fixed));
                let gap_end = gap_start + Duration::seconds(i64::from(new_offset - old_offset));
                if let Some(first_in_gap) = spec.next_in_fixed(gap_start - Duration::minutes(1)) {
                    if first_in_gap < gap_end {
                        return Some(transition);
                    }
                }
            }
        }

        Some(candidate)
    }

    /// Computes the next fire strictly after `after`, additionally skipping a
    /// candidate that shares the exact same local wall-clock minute as `last`
    /// (for cron schedules).
    pub fn next_fire_distinct(
        &self,
        after: DateTime<Utc>,
        anchor: DateTime<Utc>,
        last: Option<DateTime<Utc>>,
    ) -> Option<DateTime<Utc>> {
        let candidate = self.next_fire(after, anchor)?;
        if self.interval.is_some() {
            return Some(candidate);
        }
        if let Some(last_dt) = last {
            if self.same_wall_minute(last_dt, candidate) {
                return self.next_fire(candidate, anchor);
            }
        }
        Some(candidate)
    }

    /// Reports whether `a` and `b` fall on the same local wall-clock minute in
    /// this schedule's timezone.
    pub fn same_wall_minute(&self, a: DateTime<Utc>, b: DateTime<Utc>) -> bool {
        let al = a.with_timezone(&self.tz);
        let bl = b.with_timezone(&self.tz);
        al.year() == bl.year()
            && al.month() == bl.month()
            && al.day() == bl.day()
            && al.hour() == bl.hour()
            && al.minute() == bl.minute()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn utc(y: i32, m: u32, d: u32, h: u32, min: u32, s: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(y, m, d, h, min, s).unwrap()
    }

    fn local(tz: Tz, y: i32, m: u32, d: u32, h: u32, min: u32, s: u32) -> DateTime<Utc> {
        make_local_tz(tz, y, m, d, h, min, s)
            .unwrap()
            .with_timezone(&Utc)
    }

    // -------------------------------------------------------------------------
    // Go duration parser tests
    // -------------------------------------------------------------------------

    #[test]
    fn parse_go_duration_valid() {
        let cases = [
            ("0", 0u64),
            ("+0", 0),
            ("0s", 0),
            ("0m0s", 0),
            ("1ns", 1),
            ("1us", 1_000),
            ("1\u{00b5}s", 1_000), // MICRO SIGN µs
            ("1\u{03bc}s", 1_000), // GREEK SMALL LETTER MU μs
            ("1ms", 1_000_000),
            ("1s", 1_000_000_000),
            ("1m", 60_000_000_000),
            ("1h", 3_600_000_000_000),
            ("+1h30m15s", 5_415_000_000_000),
            ("1.5h", 5_400_000_000_000),
            (".5s", 500_000_000),
            ("5.s", 5_000_000_000),
            ("1h30m15.25s500ms", 5_415_750_000_000),
            ("0.000000001s", 1),
            ("0.0000000001s", 0),
            ("1.500000000000000000000000s", 1_500_000_000),
            ("9223372036854775807ns", i64::MAX as u64),
            ("2562047h47m16.854775807s", i64::MAX as u64),
        ];
        for (input, want_ns) in cases {
            let got = parse_go_duration(input).unwrap_or_else(|e| panic!("{input:?}: {e}"));
            assert_eq!(got, std::time::Duration::from_nanos(want_ns), "input={input:?}");
        }
    }

    #[test]
    fn parse_go_duration_invalid() {
        let invalid = [
            "",
            "+",
            "-",
            "-0",
            "-1s",
            "-500ms",
            ".",
            ".s",
            "10",
            "00",
            "0.5",
            "1d",
            "1w",
            "1y",
            " 1s",
            "1s ",
            "1h 30m",
            "1h-30m",
            "1h+30m",
            "1.2.3s",
            "abc",
            "9223372036854775808ns",
            "2562047h47m16.854775808s",
            "3000000h",
            "999999999999999999999999999s",
        ];
        for input in invalid {
            assert!(
                parse_go_duration(input).is_err(),
                "expected error for invalid duration {input:?}"
            );
        }
    }

    // -------------------------------------------------------------------------
    // Schedule validation & syntax tests
    // -------------------------------------------------------------------------

    #[test]
    fn validate_schedule_accepts_valid() {
        let valid = [
            "@every 1s",
            "@every 5m",
            "@every 1h30m15s",
            "@every 1.5s",
            "@yearly",
            "@annually",
            "@monthly",
            "@weekly",
            "@daily",
            "@midnight",
            "@hourly",
            "* * * * *",
            "0 0 * * *",
            "*/15 * * * *",
            "5/15 * * * *",
            "0-30/5 9-17 * * 1-5",
            "0 8 ? JUL SUN",
            "30 08 15 Jul ?",
            "0 0 * JAN-DEC MON-FRI",
            "0 0 * jan,jun,dec sun,wed,7",
            "0 0 * * 7",
            "0 0 * * 5-7",
            "0 0 * * 5-7/2",
            "0 0 * * 0-7",
            "0 0 * * 1-7",
            "0 0 */2 * 1",
            "TZ=America/New_York 0 2 * * *",
            "CRON_TZ=UTC @daily",
        ];
        for expr in valid {
            validate_schedule(expr).unwrap_or_else(|e| panic!("expected valid {expr:?}: {e}"));
        }
    }

    #[test]
    fn validate_schedule_rejects_invalid() {
        let invalid = [
            "",
            "   ",
            "@every",
            "@every 0s",
            "@every 500ms",
            "@every 999ms",
            "@every -5s",
            "@every 1d",
            "@every Xm",
            "@unknown",
            "* * * *",
            "* * * * * *",
            "60 * * * *",
            "* 24 * * *",
            "* * 0 * *",
            "* * 32 * *",
            "* * * 0 *",
            "* * * 13 *",
            "* * * * 8",
            "* * * * XYZ",
            "*/0 * * * *",
            "15/0 * * * *",
            "5-3 * * * *",
            "7-2 * * * *",
            "5--5 * * * *",
            "*//2 * * * *",
            "*/-2 * * * *",
            "*-5 * * * *",
            ", * * * *",
            "1,,2 * * * *",
            "1, * * * *",
            "TZ=Invalid/Zone * * * * *",
            "TZ=UTC",
        ];
        for expr in invalid {
            assert!(
                validate_schedule(expr).is_err(),
                "expected error for invalid schedule {expr:?}"
            );
        }
    }

    #[test]
    fn parse_timezone_cases() {
        assert_eq!(parse_timezone("").unwrap(), Tz::UTC);
        assert_eq!(parse_timezone("UTC").unwrap(), Tz::UTC);
        assert_eq!(parse_timezone("Etc/UTC").unwrap(), Tz::Etc__UTC);
        assert_eq!(
            CompiledSchedule::parse_timezone("America/New_York").unwrap(),
            Tz::America__New_York
        );
        assert_eq!(
            parse_timezone("Australia/Lord_Howe").unwrap(),
            Tz::Australia__Lord_Howe
        );
        assert!(parse_timezone("Local").is_ok());
        assert!(parse_timezone("Invalid/Zone").is_err());
        assert!(parse_timezone("utc").is_err());
    }

    #[test]
    fn dow_seven_is_sunday_and_ranges_work() {
        // 2026-03-08 is a Sunday (7 -> 0).
        let c7 = CompiledSchedule::compile("0 12 * * 7", "UTC").unwrap();
        let c0 = CompiledSchedule::compile("0 12 * * 0", "UTC").unwrap();
        let csun = CompiledSchedule::compile("0 12 * * SUN", "UTC").unwrap();
        let after = utc(2026, 3, 7, 12, 0, 0);
        let want = utc(2026, 3, 8, 12, 0, 0);
        assert_eq!(c7.next_fire(after, after), Some(want));
        assert_eq!(c0.next_fire(after, after), Some(want));
        assert_eq!(csun.next_fire(after, after), Some(want));

        // 5-7 means Fri (2026-03-06), Sat (2026-03-07), Sun (2026-03-08).
        let c57 = CompiledSchedule::compile("0 12 * * 5-7", "UTC").unwrap();
        let t0 = utc(2026, 3, 5, 12, 0, 0); // Thu
        let t1 = c57.next_fire(t0, t0).unwrap();
        let t2 = c57.next_fire(t1, t0).unwrap();
        let t3 = c57.next_fire(t2, t0).unwrap();
        let t4 = c57.next_fire(t3, t0).unwrap();
        assert_eq!(t1, utc(2026, 3, 6, 12, 0, 0)); // Fri
        assert_eq!(t2, utc(2026, 3, 7, 12, 0, 0)); // Sat
        assert_eq!(t3, utc(2026, 3, 8, 12, 0, 0)); // Sun
        assert_eq!(t4, utc(2026, 3, 13, 12, 0, 0)); // Next Fri

        // 5-7/2 means Fri (5) and Sun (7 -> 0), skipping Sat (6).
        let c57_2 = CompiledSchedule::compile("0 12 * * 5-7/2", "UTC").unwrap();
        let s1 = c57_2.next_fire(t0, t0).unwrap();
        let s2 = c57_2.next_fire(s1, t0).unwrap();
        assert_eq!(s1, utc(2026, 3, 6, 12, 0, 0)); // Fri
        assert_eq!(s2, utc(2026, 3, 8, 12, 0, 0)); // Sun
    }

    #[test]
    fn vixie_dom_dow_or_vs_and() {
        // Both restricted: DOM=1,15 OR DOW=Sun.
        let both = CompiledSchedule::compile("0 0 1,15 * Sun", "UTC").unwrap();
        // 2012-07-15 is Sun (both match)
        assert_eq!(
            both.next_fire(utc(2012, 7, 14, 23, 59, 0), utc(2012, 7, 1, 0, 0, 0)),
            Some(utc(2012, 7, 15, 0, 0, 0))
        );
        // 2012-06-15 is Fri (only DOM matches -> OR succeeds)
        assert_eq!(
            both.next_fire(utc(2012, 6, 14, 23, 59, 0), utc(2012, 6, 1, 0, 0, 0)),
            Some(utc(2012, 6, 15, 0, 0, 0))
        );
        // 2012-07-08 is Sun (only DOW matches -> OR succeeds)
        assert_eq!(
            both.next_fire(utc(2012, 7, 7, 23, 59, 0), utc(2012, 7, 1, 0, 0, 0)),
            Some(utc(2012, 7, 8, 0, 0, 0))
        );

        // Stepped wildcard `*/10` clears STAR_BIT (per robfig/cron v3 #70), so
        // `* * */10 * Sun` uses OR: 2012-07-15 (Sun, DOM=15 not in 1,11,21,31) matches!
        let stepped = CompiledSchedule::compile("0 0 */10 * Sun", "UTC").unwrap();
        assert_eq!(
            stepped.next_fire(utc(2012, 7, 14, 23, 59, 0), utc(2012, 7, 1, 0, 0, 0)),
            Some(utc(2012, 7, 15, 0, 0, 0))
        );

        // Wildcard `*` or `?` or `*/1` keeps STAR_BIT -> AND semantics.
        for expr in ["0 0 * * Mon", "0 0 ? * Mon", "0 0 */1 * Mon"] {
            let c = CompiledSchedule::compile(expr, "UTC").unwrap();
            // 2012-07-15 is Sun -> must skip to Mon 2012-07-16.
            assert_eq!(
                c.next_fire(utc(2012, 7, 14, 23, 59, 0), utc(2012, 7, 1, 0, 0, 0)),
                Some(utc(2012, 7, 16, 0, 0, 0)),
                "expr={expr}"
            );
        }

        // `0 0 1,15 * *`: DOW has STAR_BIT -> AND -> 2012-07-09 (Mon) skipped to 2012-07-15.
        let dom_only = CompiledSchedule::compile("0 0 1,15 * *", "UTC").unwrap();
        assert_eq!(
            dom_only.next_fire(utc(2012, 7, 8, 23, 59, 0), utc(2012, 7, 1, 0, 0, 0)),
            Some(utc(2012, 7, 15, 0, 0, 0))
        );
    }

    #[test]
    fn descriptors_and_n_slash_step() {
        let anchor = utc(2026, 1, 1, 0, 0, 0);

        let hourly = CompiledSchedule::compile("@hourly", "UTC").unwrap();
        assert_eq!(hourly.next_fire(utc(2026, 1, 1, 14, 5, 0), anchor), Some(utc(2026, 1, 1, 15, 0, 0)));

        let daily = CompiledSchedule::compile("@daily", "UTC").unwrap();
        let midnight = CompiledSchedule::compile("@midnight", "UTC").unwrap();
        assert_eq!(daily.next_fire(utc(2026, 1, 1, 0, 0, 0), anchor), Some(utc(2026, 1, 2, 0, 0, 0)));
        assert_eq!(midnight.next_fire(utc(2026, 1, 1, 0, 0, 0), anchor), Some(utc(2026, 1, 2, 0, 0, 0)));

        let weekly = CompiledSchedule::compile("@weekly", "UTC").unwrap();
        // 2026-01-01 is Thu -> next Sun is 2026-01-04.
        assert_eq!(weekly.next_fire(utc(2026, 1, 1, 0, 0, 0), anchor), Some(utc(2026, 1, 4, 0, 0, 0)));

        let monthly = CompiledSchedule::compile("@monthly", "UTC").unwrap();
        assert_eq!(monthly.next_fire(utc(2026, 1, 1, 0, 0, 0), anchor), Some(utc(2026, 2, 1, 0, 0, 0)));

        let yearly = CompiledSchedule::compile("@yearly", "UTC").unwrap();
        let annually = CompiledSchedule::compile("@annually", "UTC").unwrap();
        assert_eq!(yearly.next_fire(utc(2026, 1, 1, 0, 0, 0), anchor), Some(utc(2027, 1, 1, 0, 0, 0)));
        assert_eq!(annually.next_fire(utc(2026, 1, 1, 0, 0, 0), anchor), Some(utc(2027, 1, 1, 0, 0, 0)));

        // `5/15` means 5-59/15 -> 5, 20, 35, 50.
        let step = CompiledSchedule::compile("5/15 * * * *", "UTC").unwrap();
        let mut t = utc(2026, 1, 1, 10, 0, 0);
        for want_min in [5, 20, 35, 50] {
            t = step.next_fire(t, anchor).unwrap();
            assert_eq!(t, utc(2026, 1, 1, 10, want_min, 0));
        }
        assert_eq!(step.next_fire(t, anchor), Some(utc(2026, 1, 1, 11, 5, 0)));
    }

    #[test]
    fn leap_year_and_impossible_dates() {
        let anchor = utc(2025, 1, 1, 0, 0, 0);
        let feb29 = CompiledSchedule::compile("0 0 29 2 *", "UTC").unwrap();
        assert_eq!(
            feb29.next_fire(utc(2025, 1, 1, 0, 0, 0), anchor),
            Some(utc(2028, 2, 29, 0, 0, 0))
        );
        assert_eq!(
            feb29.next_fire(utc(2028, 2, 29, 0, 0, 0), anchor),
            Some(utc(2032, 2, 29, 0, 0, 0))
        );

        let feb31 = CompiledSchedule::compile("0 0 31 2 *", "UTC").unwrap();
        assert_eq!(feb31.next_fire(utc(2026, 1, 1, 0, 0, 0), anchor), None);

        let apr31 = CompiledSchedule::compile("0 0 31 4 *", "UTC").unwrap();
        assert_eq!(apr31.next_fire(utc(2026, 1, 1, 0, 0, 0), anchor), None);
    }

    // -------------------------------------------------------------------------
    // @every anchoring & overflow tests (matching scheduler_test.go & safety_test.go)
    // -------------------------------------------------------------------------

    #[test]
    fn every_interval_anchors_and_rejects_overflow() {
        let anchor = utc(2026, 1, 1, 10, 0, 0);
        let c = CompiledSchedule::compile("@every 30m", "UTC").unwrap();
        assert!(c.is_every());
        assert_eq!(c.interval(), Some(Duration::minutes(30)));

        let cases = [
            (utc(2026, 1, 1, 9, 50, 0), utc(2026, 1, 1, 10, 30, 0)),
            (anchor, utc(2026, 1, 1, 10, 30, 0)),
            (utc(2026, 1, 1, 10, 41, 0), utc(2026, 1, 1, 11, 0, 0)),
            (utc(2026, 1, 2, 9, 59, 0), utc(2026, 1, 2, 10, 0, 0)),
        ];
        for (after, want) in cases {
            assert_eq!(c.next_fire(after, anchor), Some(want));
        }

        // Overflow safety (matches safety_test.go TestIntervalNextFireRejectsOverflow).
        let anchor0 = utc(2026, 1, 1, 0, 0, 0);
        for interval_ns in [1i64, i64::MAX / 2, i64::MAX] {
            let s = CompiledSchedule {
                raw: format!("@every {interval_ns}ns"),
                interval: Some(Duration::nanoseconds(interval_ns)),
                tz: Tz::UTC,
                cron: None,
            };
            assert_eq!(
                s.next_fire(anchor0, anchor0),
                Some(anchor0 + Duration::nanoseconds(interval_ns))
            );
            assert_eq!(
                s.next_fire(anchor0 + Duration::nanoseconds(i64::MAX), anchor0),
                None
            );
            assert_eq!(s.next_fire(utc(2526, 1, 1, 0, 0, 0), anchor0), None);
        }
    }

    // -------------------------------------------------------------------------
    // zone_bounds & forward_transition verification against sampled search
    // -------------------------------------------------------------------------

    fn sampled_forward_transition(
        start: DateTime<Utc>,
        end: DateTime<Utc>,
        tz: Tz,
    ) -> Option<(DateTime<Utc>, i32, i32)> {
        if end <= start {
            return None;
        }
        let mut cursor = start;
        let mut prev = cursor.with_timezone(&tz).offset().fix().local_minus_utc();
        while cursor < end {
            let next = (cursor + Duration::hours(6)).min(end);
            let off = next.with_timezone(&tz).offset().fix().local_minus_utc();
            if off != prev {
                let mut low = cursor;
                let mut high = next;
                while high - low > Duration::seconds(1) {
                    let mid = low + (high - low) / 2;
                    let at_mid = mid.with_timezone(&tz).offset().fix().local_minus_utc();
                    if at_mid == prev {
                        low = mid;
                    } else {
                        high = mid;
                    }
                }
                let transition = DateTime::<Utc>::from_timestamp(high.timestamp(), 0).unwrap();
                if off > prev {
                    return Some((transition, prev, off));
                }
                prev = off;
            }
            cursor = next;
        }
        None
    }

    #[test]
    fn forward_transition_matches_sampled_search() {
        let zones = [
            Tz::UTC,
            Tz::America__New_York,
            Tz::Europe__Berlin,
            Tz::Australia__Lord_Howe,
            Tz::Africa__Casablanca,
            Tz::Pacific__Apia,
        ];
        for tz in zones {
            for year in 2023..=2027 {
                for month in [1, 4, 7, 10] {
                    let start = utc(year, month, 5, 12, 0, 0);
                    let end = start + Duration::days(370);
                    let got = forward_transition(start, end, tz);
                    let want = sampled_forward_transition(start, end, tz);
                    assert_eq!(got, want, "zone={tz} start={start}");
                }
            }
        }
    }

    #[test]
    fn zone_bounds_exact_on_dst_zones() {
        // UTC has unbounded (None, None).
        let (s, e) = zone_bounds(utc(2026, 6, 1, 0, 0, 0).with_timezone(&Tz::UTC));
        assert_eq!((s, e), (None, None));

        // America/New_York summer 2026: EDT starts 2026-03-08T07:00Z, ends 2026-11-01T06:00Z.
        let mid_summer = utc(2026, 7, 1, 12, 0, 0).with_timezone(&Tz::America__New_York);
        let (s, e) = zone_bounds(mid_summer);
        assert_eq!(s, Some(utc(2026, 3, 8, 7, 0, 0)));
        assert_eq!(e, Some(utc(2026, 11, 1, 6, 0, 0)));

        // Exact transition boundary: at 2026-11-01T06:00:00Z (EST starts).
        let at_fall = utc(2026, 11, 1, 6, 0, 0).with_timezone(&Tz::America__New_York);
        let (s, e) = zone_bounds(at_fall);
        assert_eq!(s, Some(utc(2026, 11, 1, 6, 0, 0)));
        assert_eq!(e, Some(utc(2027, 3, 14, 7, 0, 0)));

        // Australia/Lord_Howe 30-min DST fold on 2026-04-05 (15:00Z on Apr 4).
        let lh = utc(2026, 4, 4, 15, 10, 0).with_timezone(&Tz::Australia__Lord_Howe);
        let (s, e) = zone_bounds(lh);
        assert_eq!(s, Some(utc(2026, 4, 4, 15, 0, 0)));
        assert_eq!(e, Some(utc(2026, 10, 3, 15, 30, 0)));
    }

    // -------------------------------------------------------------------------
    // DST spring-forward gap & fall-back fold tests (NY, Berlin, Lord Howe)
    // -------------------------------------------------------------------------

    #[test]
    fn dst_spring_forward_gap_coalesces_once_at_transition() {
        // America/New_York: 2026-03-08 02:00..02:59 does not exist -> transition 07:00Z (03:00 EDT).
        let ny = Tz::America__New_York;
        let after = local(ny, 2026, 3, 7, 12, 0, 0);

        let c_0200 = CompiledSchedule::compile("0 2 * * *", "America/New_York").unwrap();
        let want_ny = utc(2026, 3, 8, 7, 0, 0); // 03:00 EDT
        assert_eq!(c_0200.next_fire(after, after), Some(want_ny));
        // Next fire after the coalesced transition is the next day at 02:00 EDT (06:00Z).
        assert_eq!(
            c_0200.next_fire_distinct(want_ny, after, Some(want_ny)),
            Some(local(ny, 2026, 3, 9, 2, 0, 0))
        );

        // Multiple scheduled minutes inside the gap coalesce to a single fire at 07:00Z.
        let c_gap_multi = CompiledSchedule::compile("15,45 2 * * *", "America/New_York").unwrap();
        assert_eq!(c_gap_multi.next_fire(after, after), Some(want_ny));
        assert_eq!(
            c_gap_multi.next_fire_distinct(want_ny, after, Some(want_ny)),
            Some(local(ny, 2026, 3, 9, 2, 15, 0))
        );

        // Unmatched schedule (04:00) is left alone.
        let c_0400 = CompiledSchedule::compile("0 4 * * *", "America/New_York").unwrap();
        assert_eq!(
            c_0400.next_fire(after, after),
            Some(local(ny, 2026, 3, 8, 4, 0, 0))
        );

        // Europe/Berlin: 2026-03-29 02:00..02:59 does not exist -> transition 01:00Z (03:00 CEST).
        let berlin = Tz::Europe__Berlin;
        let after_b = local(berlin, 2026, 3, 28, 12, 0, 0);
        let cb = CompiledSchedule::compile("30 2 * * *", "Europe/Berlin").unwrap();
        let want_b = utc(2026, 3, 29, 1, 0, 0); // 03:00 CEST
        assert_eq!(cb.next_fire(after_b, after_b), Some(want_b));
        assert_eq!(
            cb.next_fire_distinct(want_b, after_b, Some(want_b)),
            Some(local(berlin, 2026, 3, 30, 2, 30, 0))
        );

        // Australia/Lord_Howe (Southern Hemisphere, 30-min spring forward):
        // 2026-10-04 02:00..02:29 does not exist -> transition 2026-10-03T15:30Z (02:30 +11:00).
        let lh = Tz::Australia__Lord_Howe;
        let after_lh = local(lh, 2026, 10, 3, 12, 0, 0);
        let want_lh = utc(2026, 10, 3, 15, 30, 0); // 2026-10-04 02:30 +11:00
        let clh_15 = CompiledSchedule::compile("15 2 * * *", "Australia/Lord_Howe").unwrap();
        assert_eq!(clh_15.next_fire(after_lh, after_lh), Some(want_lh));
        assert_eq!(
            clh_15.next_fire_distinct(want_lh, after_lh, Some(want_lh)),
            Some(local(lh, 2026, 10, 5, 2, 15, 0))
        );
        // 02:30 exists on Lord Howe spring-forward day (exact gap end).
        let clh_30 = CompiledSchedule::compile("30 2 * * *", "Australia/Lord_Howe").unwrap();
        assert_eq!(clh_30.next_fire(after_lh, after_lh), Some(want_lh));
        assert_eq!(
            clh_30.next_fire_distinct(want_lh, after_lh, Some(want_lh)),
            Some(local(lh, 2026, 10, 5, 2, 30, 0))
        );
        // 02:45 exists and is unaffected.
        let clh_45 = CompiledSchedule::compile("45 2 * * *", "Australia/Lord_Howe").unwrap();
        assert_eq!(
            clh_45.next_fire(after_lh, after_lh),
            Some(local(lh, 2026, 10, 4, 2, 45, 0))
        );

        // Midnight DST spring-forward: America/Havana on 2026-03-08 (00:00 CST -> 01:00 CDT at 05:00Z).
        let havana = Tz::America__Havana;
        let after_hav = local(havana, 2026, 3, 7, 12, 0, 0);
        let want_hav = utc(2026, 3, 8, 5, 0, 0); // 2026-03-08 01:00 CDT
        let chav = CompiledSchedule::compile("0 0 * * *", "America/Havana").unwrap();
        assert_eq!(chav.next_fire(after_hav, after_hav), Some(want_hav));
        assert_eq!(
            chav.next_fire_distinct(want_hav, after_hav, Some(want_hav)),
            Some(local(havana, 2026, 3, 9, 0, 0, 0))
        );

        // Historical midnight DST: America/Sao_Paulo 2018-11-04 (00:00 -03 -> 01:00 -02).
        let sp = CompiledSchedule::compile("0 9 10 * ?", "America/Sao_Paulo").unwrap();
        let after_sp = utc(2018, 10, 17, 9, 0, 0);
        assert_eq!(
            sp.next_fire(after_sp, after_sp),
            Some(utc(2018, 11, 10, 11, 0, 0))
        );
    }

    #[test]
    fn second_fold_end_exact_boundaries() {
        // America/New_York fall-back: 2026-11-01T06:00:00Z..07:00:00Z (1h fold).
        let ny = Tz::America__New_York;
        assert_eq!(
            second_fold_end(utc(2026, 11, 1, 5, 59, 59).with_timezone(&ny)),
            None
        );
        assert_eq!(
            second_fold_end(utc(2026, 11, 1, 6, 0, 0).with_timezone(&ny)),
            Some(utc(2026, 11, 1, 7, 0, 0))
        );
        assert_eq!(
            second_fold_end(utc(2026, 11, 1, 6, 59, 59).with_timezone(&ny)),
            Some(utc(2026, 11, 1, 7, 0, 0))
        );
        assert_eq!(
            second_fold_end(utc(2026, 11, 1, 7, 0, 0).with_timezone(&ny)),
            None
        );

        // Australia/Lord_Howe fall-back: 2026-04-04T15:00:00Z..15:30:00Z (30m fold).
        let lh = Tz::Australia__Lord_Howe;
        assert_eq!(
            second_fold_end(utc(2026, 4, 4, 14, 59, 59).with_timezone(&lh)),
            None
        );
        assert_eq!(
            second_fold_end(utc(2026, 4, 4, 15, 0, 0).with_timezone(&lh)),
            Some(utc(2026, 4, 4, 15, 30, 0))
        );
        assert_eq!(
            second_fold_end(utc(2026, 4, 4, 15, 29, 59).with_timezone(&lh)),
            Some(utc(2026, 4, 4, 15, 30, 0))
        );
        assert_eq!(
            second_fold_end(utc(2026, 4, 4, 15, 30, 0).with_timezone(&lh)),
            None
        );
    }

    fn walk_fires(c: &CompiledSchedule, from: DateTime<Utc>, to: DateTime<Utc>) -> Vec<DateTime<Utc>> {
        let mut out = Vec::new();
        let mut last = None;
        let mut after = from - Duration::nanoseconds(1);
        for _ in 0..100_000 {
            let next = c.next_fire_distinct(after, from, last).unwrap();
            if next >= to {
                return out;
            }
            if let Some(&prev) = out.last() {
                assert!(next > prev, "fire {next} did not advance past {prev}");
            }
            out.push(next);
            last = Some(next);
            after = next;
        }
        panic!("too many fires");
    }

    fn assert_once_per_wall_minute(fires: &[DateTime<Utc>], tz: Tz) {
        let mut seen: HashMap<String, DateTime<Utc>> = HashMap::new();
        for &f in fires {
            let key = f.with_timezone(&tz).format("%Y-%m-%d %H:%M").to_string();
            if let Some(&prev) = seen.get(&key) {
                panic!("wall minute {key} fired twice: {prev} and {f}");
            }
            seen.insert(key, f);
        }
    }

    struct FoldCase {
        zone: &'static str,
        tz: Tz,
        day: (i32, u32, u32),
        size_mins: i64,
    }

    const FOLD_CASES: [FoldCase; 3] = [
        FoldCase {
            zone: "America/New_York",
            tz: Tz::America__New_York,
            day: (2026, 11, 1),
            size_mins: 60,
        },
        FoldCase {
            zone: "Europe/Berlin",
            tz: Tz::Europe__Berlin,
            day: (2026, 10, 25),
            size_mins: 60,
        },
        FoldCase {
            zone: "Australia/Lord_Howe",
            tz: Tz::Australia__Lord_Howe,
            day: (2026, 4, 5),
            size_mins: 30,
        },
    ];

    impl FoldCase {
        fn bounds(&self) -> (DateTime<Utc>, DateTime<Utc>) {
            let (y, m, d) = self.day;
            let from = local(self.tz, y, m, d, 0, 0, 0);
            let next_day = NaiveDate::from_ymd_opt(y, m, d).unwrap().succ_opt().unwrap();
            let to = local(self.tz, next_day.year(), next_day.month(), next_day.day(), 0, 0, 0);
            assert_eq!(to - from, Duration::hours(24) + Duration::minutes(self.size_mins));
            (from, to)
        }
    }

    #[test]
    fn fold_every_minute_fires_each_wall_minute_once() {
        for fc in &FOLD_CASES {
            let (from, to) = fc.bounds();
            let c = CompiledSchedule::compile("* * * * *", fc.zone).unwrap();
            let got = walk_fires(&c, from, to);
            assert_once_per_wall_minute(&got, fc.tz);
            assert_eq!(got.len(), 24 * 60, "zone={}", fc.zone);
        }
    }

    #[test]
    fn fold_multi_fire_schedule_does_not_repeat() {
        let ny = Tz::America__New_York;
        let c = CompiledSchedule::compile("*/15 1 * * *", "America/New_York").unwrap();
        let last = utc(2026, 11, 1, 5, 45, 0); // 01:45 EDT
        let want = local(ny, 2026, 11, 2, 1, 0, 0);
        for anchor in [last - Duration::hours(24), last] {
            assert_eq!(c.next_fire_distinct(last, anchor, Some(last)), Some(want));
        }

        for fc in &FOLD_CASES {
            let (from, to) = fc.bounds();
            let c = CompiledSchedule::compile("*/15 1 * * *", fc.zone).unwrap();
            let got = walk_fires(&c, from, to);
            assert_once_per_wall_minute(&got, fc.tz);
            assert_eq!(got.len(), 4, "zone={}", fc.zone);
        }
    }

    #[test]
    fn fold_daily_schedule_fires_once_per_day_including_post_fold_hour() {
        for fc in &FOLD_CASES {
            let (from, to) = fc.bounds();
            let start = from - Duration::days(2);
            let end = to + Duration::days(2);
            for expr in ["0 1 * * *", "30 1 * * *", "45 1 * * *", "59 1 * * *", "0 2 * * *"] {
                let c = CompiledSchedule::compile(expr, fc.zone).unwrap();
                let got = walk_fires(&c, start, end);
                assert_once_per_wall_minute(&got, fc.tz);
                assert_eq!(got.len(), 5, "zone={} expr={expr}: got={got:?}", fc.zone);
            }
        }
    }

    #[test]
    fn fold_preserved_across_restart_in_second_copy() {
        let ny = Tz::America__New_York;
        let second_copy = utc(2026, 11, 1, 6, 10, 0); // 01:10 EST
        let last = utc(2026, 11, 1, 5, 45, 0); // 01:45 EDT

        for (expr, want) in [
            ("* * * * *", local(ny, 2026, 11, 1, 2, 0, 0)),
            ("*/15 1 * * *", local(ny, 2026, 11, 2, 1, 0, 0)),
            ("30 1 * * *", local(ny, 2026, 11, 2, 1, 30, 0)),
        ] {
            let c = CompiledSchedule::compile(expr, "America/New_York").unwrap();
            let got = c.next_fire_distinct(
                last.max(second_copy),
                second_copy - Duration::hours(72),
                Some(last),
            );
            assert_eq!(got, Some(want), "expr={expr}");
        }
    }

    #[test]
    fn same_wall_minute_deduplicates_across_fold() {
        let c = CompiledSchedule::compile("0 1 * * *", "America/New_York").unwrap();
        let first_0100 = utc(2026, 11, 1, 5, 0, 0); // 01:00 EDT
        let second_0100 = utc(2026, 11, 1, 6, 0, 0); // 01:00 EST
        let next_0101 = utc(2026, 11, 1, 5, 1, 0); // 01:01 EDT
        assert!(c.same_wall_minute(first_0100, second_0100));
        assert!(!c.same_wall_minute(first_0100, next_0101));
    }

    #[test]
    fn next_fire_matches_sampled_gap_search_across_timezones() {
        let zones = [
            ("UTC", Tz::UTC),
            ("America/New_York", Tz::America__New_York),
            ("Europe/Berlin", Tz::Europe__Berlin),
            ("Australia/Lord_Howe", Tz::Australia__Lord_Howe),
            ("Africa/Casablanca", Tz::Africa__Casablanca),
        ];
        let exprs = [
            "0 2 * * *",
            "30 1 * * *",
            "0 4 * * *",
            "*/15 * * * *",
            "0 0 1 1 *",
            "0 3 * * 1",
        ];
        for (zone_name, tz) in zones {
            for expr in exprs {
                let c = CompiledSchedule::compile(expr, zone_name).unwrap();
                let spec = c.cron.unwrap();
                for year in 2025..=2027 {
                    for (m, d) in [(1, 2), (3, 7), (3, 29), (10, 24), (11, 1)] {
                        let after = local(tz, year, m, d, 0, 0, 0);
                        let got = c.next_fire(after, after).unwrap();

                        // Independent sampled check (matching scheduler_test.go).
                        let mut cand = spec.next_in_tz(after.with_timezone(&tz)).unwrap().with_timezone(&Utc);
                        if c.same_wall_minute(after, cand) {
                            cand = spec.next_in_tz(cand.with_timezone(&tz)).unwrap().with_timezone(&Utc);
                        }
                        let mut want = cand;
                        if let Some((trans, old_off, new_off)) = sampled_forward_transition(after, cand, tz) {
                            let fixed = FixedOffset::east_opt(old_off).unwrap();
                            let gap_start = truncate_to_minute_fixed(trans.with_timezone(&fixed));
                            let gap_end = gap_start + Duration::seconds(i64::from(new_off - old_off));
                            let mut minute = gap_start;
                            while minute < gap_end {
                                if spec.next_in_fixed(minute - Duration::minutes(1)) == Some(minute) {
                                    want = trans;
                                    break;
                                }
                                minute += Duration::minutes(1);
                            }
                        }

                        assert_eq!(got, want, "zone={zone_name} expr={expr} after={after}");
                    }
                }
            }
        }
    }
}
