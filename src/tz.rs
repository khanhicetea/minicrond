//! Time zone rules, read the way Go's `time.LoadLocation` reads them: the
//! system's zoneinfo first, the rules compiled into the binary (`chrono-tz`)
//! only when the host has none.
//!
//! Governments change their rules several times a year. A host gets the new
//! ones with its `tzdata` package; the compiled copy stays as old as the build.

use std::collections::HashMap;
use std::fmt;
use std::fs::File;
use std::io::Read;
use std::path::Path;
use std::str::FromStr;

use chrono::{
    Datelike, DateTime, FixedOffset, LocalResult, NaiveDate, NaiveDateTime, Offset, TimeZone, Utc,
};
use chrono_tz::{GapInfo, OffsetComponents, Tz};
use parking_lot::Mutex;

/// Directories searched for a zone name (Go's `platformZoneSources`).
const ZONE_DIRS: [&str; 4] = [
    "/usr/share/zoneinfo",
    "/usr/share/lib/zoneinfo",
    "/usr/lib/locale/TZ",
    "/etc/zoneinfo",
];

/// Largest zone file accepted; real ones are below 4 KiB.
const MAX_ZONE_FILE: u64 = 1 << 20;

/// Last year for which a file's closing rule is expanded into transitions
/// (the horizon of the compiled tables).
const LAST_RULE_YEAR: i32 = 2100;

/// No zone is further than this from UTC, so a local time's candidate spans are
/// all within this distance.
const MAX_OFFSET_SECS: i64 = 26 * 3600;

const DAY_SECS: i64 = 86_400;

/// A time zone. `Copy`, so `DateTime<Zone>` is too.
#[derive(Clone, Copy)]
pub enum Zone {
    /// Rules compiled into the binary.
    Compiled(Tz),
    /// Rules read from a zoneinfo file, kept for the life of the process.
    System(&'static Rules),
}

/// The rules of one zoneinfo file as a list of spans.
pub struct Rules {
    name: String,
    /// File contents, to notice an updated file.
    data: Vec<u8>,
    /// Sorted by start; the first one starts at `i64::MIN`.
    spans: Vec<Span>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Span {
    start: i64,
    secs: i32,
    dst: bool,
}

/// The UTC offset in effect at some instant of a [`Zone`].
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct ZoneOffset {
    zone: Zone,
    secs: i32,
    dst: bool,
}

impl Zone {
    pub const UTC: Zone = Zone::Compiled(Tz::UTC);

    /// Loads an IANA zone by name.
    pub fn load(name: &str) -> Option<Zone> {
        if name.is_empty() || name == "UTC" {
            return Some(Zone::UTC);
        }
        // Loaded zones are never freed: accept one spelling per file.
        if name.split('/').any(|part| matches!(part, "" | "." | "..")) {
            return None;
        }
        ZONE_DIRS
            .iter()
            .find_map(|dir| Self::from_file(name, &Path::new(dir).join(name)))
            .or_else(|| Tz::from_str(name).ok().map(Zone::Compiled))
    }

    /// The host's zone, as Go's `time.Local`: `$TZ` when set (empty or unknown
    /// means UTC), else the contents of `/etc/localtime`, else UTC.
    pub fn local() -> Zone {
        Self::local_from(std::env::var("TZ").ok().as_deref())
    }

    fn local_from(tz: Option<&str>) -> Zone {
        let zone = match tz.map(|v| v.strip_prefix(':').unwrap_or(v)) {
            None => Self::from_file("/etc/localtime", Path::new("/etc/localtime")),
            Some(path) if path.starts_with('/') => Self::from_file(path, Path::new(path)),
            Some(name) => Self::load(name),
        };
        zone.unwrap_or(Zone::UTC)
    }

    /// The name to store for "the zone of this shell" in a definition that
    /// another process will read: `Local` unless `$TZ` selects a zone.
    pub fn local_name() -> String {
        Self::local_name_from(std::env::var("TZ").ok().as_deref())
    }

    fn local_name_from(tz: Option<&str>) -> String {
        let Some(tz) = tz else {
            return "Local".to_string();
        };
        let name = tz.strip_prefix(':').unwrap_or(tz);
        if name.starts_with('/') {
            // A path is no zone name; use the name it stands for if it has one.
            return match name.rsplit_once("zoneinfo/") {
                Some((_, rest)) if Self::load(rest).is_some() => rest.to_string(),
                _ => "Local".to_string(),
            };
        }
        if name.is_empty() || Self::load(name).is_none() {
            return "UTC".to_string();
        }
        name.to_string()
    }

    /// Reads a zone file. Zones are interned: an unchanged file gives the same
    /// zone again, so only a `tzdata` update adds an entry.
    fn from_file(key: &str, path: &Path) -> Option<Zone> {
        static LOADED: Mutex<Option<HashMap<String, &'static Rules>>> = Mutex::new(None);

        let mut data = Vec::new();
        File::open(path)
            .ok()?
            .take(MAX_ZONE_FILE)
            .read_to_end(&mut data)
            .ok()?;
        let mut guard = LOADED.lock();
        let loaded = guard.get_or_insert_with(HashMap::new);
        if let Some(rules) = loaded.get(key).filter(|r| r.data == data) {
            return Some(Zone::System(rules));
        }
        let spans = parse_tzif(&data)?;
        let rules: &'static Rules = Box::leak(Box::new(Rules {
            name: key.to_string(),
            data,
            spans,
        }));
        loaded.insert(key.to_string(), rules);
        Some(Zone::System(rules))
    }

    /// Reports whether the zone is UTC at all times.
    pub fn is_fixed_utc(self) -> bool {
        match self {
            Zone::Compiled(tz) => matches!(
                tz,
                Tz::UTC
                    | Tz::Etc__UTC
                    | Tz::GMT
                    | Tz::Etc__GMT
                    | Tz::Etc__GMT0
                    | Tz::Etc__Universal
                    | Tz::Etc__Zulu
                    | Tz::Universal
                    | Tz::Zulu
            ),
            Zone::System(r) => r.spans.len() == 1 && r.spans[0].secs == 0,
        }
    }

    /// The offset in effect right before the forward transition that skips the
    /// local time `naive`, or `None` when that time exists.
    pub fn offset_before_gap(self, naive: &NaiveDateTime) -> Option<FixedOffset> {
        match self {
            Zone::Compiled(tz) => GapInfo::new(naive, &tz)?.begin.map(|(_, off)| off.fix()),
            Zone::System(r) => {
                let local = naive.and_utc().timestamp();
                let near = r.near(local);
                near.windows(2)
                    .find(|w| {
                        local - i64::from(w[0].secs) >= w[1].start
                            && local - i64::from(w[1].secs) < w[1].start
                    })
                    .and_then(|w| FixedOffset::east_opt(w[0].secs))
            }
        }
    }
}

impl Rules {
    fn index_at(&self, ts: i64) -> usize {
        self.spans.partition_point(|s| s.start <= ts).max(1) - 1
    }

    /// The spans that can contain the local time `local`.
    fn near(&self, local: i64) -> &[Span] {
        let from = self.index_at(local.saturating_sub(MAX_OFFSET_SECS));
        let to = self.index_at(local.saturating_add(MAX_OFFSET_SECS));
        &self.spans[from..=to]
    }
}

impl PartialEq for Zone {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Zone::Compiled(a), Zone::Compiled(b)) => a == b,
            (Zone::System(a), Zone::System(b)) => std::ptr::eq(*a, *b),
            _ => false,
        }
    }
}

impl Eq for Zone {}

impl fmt::Display for Zone {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Zone::Compiled(tz) => tz.name(),
            Zone::System(r) => &r.name,
        })
    }
}

impl fmt::Debug for Zone {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

impl TimeZone for Zone {
    type Offset = ZoneOffset;

    fn from_offset(offset: &ZoneOffset) -> Self {
        offset.zone
    }

    #[allow(deprecated)]
    fn offset_from_local_date(&self, local: &NaiveDate) -> LocalResult<ZoneOffset> {
        self.offset_from_local_datetime(&local.and_time(chrono::NaiveTime::MIN))
    }

    fn offset_from_local_datetime(&self, local: &NaiveDateTime) -> LocalResult<ZoneOffset> {
        match self {
            Zone::Compiled(tz) => tz
                .offset_from_local_datetime(local)
                .map(|off| ZoneOffset::compiled(*tz, off)),
            Zone::System(r) => {
                let ts = local.and_utc().timestamp();
                let near = r.near(ts);
                let mut found = near.iter().enumerate().filter(|(i, s)| {
                    let utc = ts - i64::from(s.secs);
                    s.start <= utc && near.get(i + 1).is_none_or(|next| utc < next.start)
                });
                let at = |(_, s): (usize, &Span)| ZoneOffset::system(*self, s);
                match (found.next(), found.next_back()) {
                    (None, _) => LocalResult::None,
                    (Some(only), None) => LocalResult::Single(at(only)),
                    (Some(first), Some(last)) => LocalResult::Ambiguous(at(first), at(last)),
                }
            }
        }
    }

    #[allow(deprecated)]
    fn offset_from_utc_date(&self, utc: &NaiveDate) -> ZoneOffset {
        self.offset_from_utc_datetime(&utc.and_time(chrono::NaiveTime::MIN))
    }

    fn offset_from_utc_datetime(&self, utc: &NaiveDateTime) -> ZoneOffset {
        match self {
            Zone::Compiled(tz) => ZoneOffset::compiled(*tz, tz.offset_from_utc_datetime(utc)),
            Zone::System(r) => {
                ZoneOffset::system(*self, &r.spans[r.index_at(utc.and_utc().timestamp())])
            }
        }
    }
}

impl ZoneOffset {
    fn compiled(tz: Tz, off: chrono_tz::TzOffset) -> Self {
        ZoneOffset {
            zone: Zone::Compiled(tz),
            secs: off.fix().local_minus_utc(),
            dst: !off.dst_offset().is_zero(),
        }
    }

    fn system(zone: Zone, span: &Span) -> Self {
        ZoneOffset {
            zone,
            secs: span.secs,
            dst: span.dst,
        }
    }
}

impl Offset for ZoneOffset {
    fn fix(&self) -> FixedOffset {
        // `parse_tzif` accepts only offsets below 24 hours.
        FixedOffset::east_opt(self.secs).expect("offset below 24 hours")
    }
}

impl fmt::Display for ZoneOffset {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.fix(), f)
    }
}

impl fmt::Debug for ZoneOffset {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.fix(), f)
    }
}

// ----------------------------------------------------------------------------
// TZif files (RFC 9636)
// ----------------------------------------------------------------------------

/// Parses a TZif file into spans. Leap seconds are ignored, as in Go.
fn parse_tzif(data: &[u8]) -> Option<Vec<Span>> {
    const HEADER: usize = 44;

    struct Counts {
        isut: usize,
        isstd: usize,
        leap: usize,
        time: usize,
        types: usize,
        chars: usize,
    }
    fn header(data: &[u8]) -> Option<(u8, Counts)> {
        if data.len() < HEADER || !data.starts_with(b"TZif") {
            return None;
        }
        let n = |i: usize| be_u32(&data[20 + 4 * i..]).map(|v| v as usize);
        let counts = Counts {
            isut: n(0)?,
            isstd: n(1)?,
            leap: n(2)?,
            time: n(3)?,
            types: n(4)?,
            chars: n(5)?,
        };
        // Every count is a number of items in this file.
        let sane = [counts.isut, counts.isstd, counts.leap, counts.time, counts.types, counts.chars]
            .iter()
            .all(|&c| c <= data.len());
        sane.then_some((data[4], counts))
    }
    fn block_len(c: &Counts, time_size: usize) -> usize {
        c.time * (time_size + 1)
            + c.types * 6
            + c.chars
            + c.leap * (time_size + 4)
            + c.isstd
            + c.isut
    }

    let (version, mut counts) = header(data)?;
    let mut body = &data[HEADER..];
    let mut time_size = 4;
    if version >= b'2' {
        // Skip the 32-bit copy.
        let second = body.get(block_len(&counts, 4)..)?;
        counts = header(second)?.1;
        body = &second[HEADER..];
        time_size = 8;
    }
    let block = body.get(..block_len(&counts, time_size))?;
    let footer = &body[block.len()..];

    let (times, rest) = block.split_at(counts.time * time_size);
    let (indexes, rest) = rest.split_at(counts.time);
    let types: Vec<(i32, bool)> = rest[..counts.types * 6]
        .chunks_exact(6)
        .map(|t| Some((be_u32(t)? as i32, t[4] != 0)))
        .collect::<Option<_>>()?;
    if types.iter().any(|t| i64::from(t.0).abs() >= DAY_SECS) {
        return None;
    }

    let first = types.first()?;
    let mut spans = vec![Span {
        start: i64::MIN,
        secs: first.0,
        dst: first.1,
    }];
    let mut push = |start: i64, secs: i32, dst: bool| {
        if spans.last().is_none_or(|s| (s.secs, s.dst) != (secs, dst)) {
            spans.push(Span { start, secs, dst });
        }
    };
    let mut last_start = i64::MIN;
    for (time, &index) in times.chunks_exact(time_size).zip(indexes) {
        let start = if time_size == 8 {
            i64::from_be_bytes(time.try_into().ok()?)
        } else {
            i64::from(be_u32(time)? as i32)
        };
        let &(secs, dst) = types.get(usize::from(index))?;
        if start < last_start {
            return None;
        }
        push(start, secs, dst);
        last_start = start;
    }

    // The footer gives the rule after the last transition.
    if let [b'\n', rule @ .., b'\n'] = footer {
        if let Some(rule) = std::str::from_utf8(rule).ok().and_then(PosixTz::parse) {
            for (start, secs, dst) in rule.transitions(last_start) {
                push(start, secs, dst);
            }
        }
    }
    Some(spans)
}

fn be_u32(b: &[u8]) -> Option<u32> {
    Some(u32::from_be_bytes(b.get(..4)?.try_into().ok()?))
}

/// A POSIX `TZ` string such as `EST5EDT,M3.2.0,M11.1.0`.
struct PosixTz {
    std: i32,
    dst: Option<(i32, Rule, Rule)>,
}

struct Rule {
    day: RuleDay,
    /// Local seconds after midnight; may be negative or beyond one day.
    time: i64,
}

enum RuleDay {
    /// `Jn`: day 1..=365, February 29 is never counted.
    Julian(i64),
    /// `n`: day 0..=365, February 29 is counted.
    Ordinal(i64),
    /// `Mm.w.d`: weekday `d` of week `w` (5 = last) of month `m`.
    Weekday { month: u32, week: u32, day: u32 },
}

impl PosixTz {
    fn parse(s: &str) -> Option<PosixTz> {
        let (std, s) = posix_offset(posix_name(s)?)?;
        // POSIX offsets count west of UTC.
        let std = -i32::try_from(std).ok()?;
        if s.is_empty() {
            return Some(PosixTz { std, dst: None });
        }
        let s = posix_name(s)?;
        let (dst, s) = if s.is_empty() || s.starts_with(',') {
            (std + 3600, s)
        } else {
            let (off, s) = posix_offset(s)?;
            (-i32::try_from(off).ok()?, s)
        };
        let s = if s.is_empty() { ",M3.2.0,M11.1.0" } else { s };
        let (begin, s) = Rule::parse(s.strip_prefix(',')?)?;
        let (end, s) = Rule::parse(s.strip_prefix(',')?)?;
        let sane = [std, dst].iter().all(|&o| i64::from(o).abs() < DAY_SECS);
        (s.is_empty() && sane).then_some(PosixTz {
            std,
            dst: Some((dst, begin, end)),
        })
    }

    /// Transitions after `from`, through [`LAST_RULE_YEAR`].
    fn transitions(&self, from: i64) -> Vec<(i64, i32, bool)> {
        let Some((dst, begin, end)) = &self.dst else {
            // From `from` on there is one offset.
            return vec![(from, self.std, false)];
        };
        let first_year = DateTime::<Utc>::from_timestamp(from, 0).map_or(1970, |t| t.year());
        let mut out: Vec<(i64, i32, bool)> = (first_year..=LAST_RULE_YEAR)
            .flat_map(|year| {
                [
                    begin.local_secs(year).map(|t| (t - i64::from(self.std), *dst, true)),
                    end.local_secs(year).map(|t| (t - i64::from(*dst), self.std, false)),
                ]
            })
            .flatten()
            .filter(|t| t.0 > from)
            .collect();
        out.sort_by_key(|t| t.0);
        out
    }
}

impl Rule {
    fn parse(s: &str) -> Option<(Rule, &str)> {
        let (day, s) = if let Some(s) = s.strip_prefix('J') {
            let (n, s) = posix_number(s, 1, 365)?;
            (RuleDay::Julian(n), s)
        } else if let Some(s) = s.strip_prefix('M') {
            let (month, s) = posix_number(s, 1, 12)?;
            let (week, s) = posix_number(s.strip_prefix('.')?, 1, 5)?;
            let (day, s) = posix_number(s.strip_prefix('.')?, 0, 6)?;
            let day = RuleDay::Weekday {
                month: month as u32,
                week: week as u32,
                day: day as u32,
            };
            (day, s)
        } else {
            let (n, s) = posix_number(s, 0, 365)?;
            (RuleDay::Ordinal(n), s)
        };
        let (time, s) = match s.strip_prefix('/') {
            Some(s) => posix_offset(s)?,
            None => (2 * 3600, s),
        };
        Some((Rule { day, time }, s))
    }

    /// The rule's instant in `year` as seconds of local time.
    fn local_secs(&self, year: i32) -> Option<i64> {
        let jan1 = NaiveDate::from_ymd_opt(year, 1, 1)?;
        let day = match self.day {
            RuleDay::Julian(n) => n - 1 + i64::from(jan1.leap_year() && n >= 60),
            RuleDay::Ordinal(n) => n,
            RuleDay::Weekday { month, week, day } => {
                let first = NaiveDate::from_ymd_opt(year, month, 1)?;
                let skip = (7 + day - first.weekday().num_days_from_sunday()) % 7;
                let date = (1..=week)
                    .rev()
                    .find_map(|w| NaiveDate::from_ymd_opt(year, month, 1 + skip + 7 * (w - 1)))?;
                i64::from(date.ordinal0())
            }
        };
        let midnight = jan1.and_time(chrono::NaiveTime::MIN).and_utc().timestamp();
        Some(midnight + day * DAY_SECS + self.time)
    }
}

/// Skips a zone abbreviation: `<...>` or at least three letters.
fn posix_name(s: &str) -> Option<&str> {
    if let Some(quoted) = s.strip_prefix('<') {
        return quoted.split_once('>').map(|(_, rest)| rest);
    }
    let end = s.find(|c: char| !c.is_ascii_alphabetic()).unwrap_or(s.len());
    (end >= 3).then(|| &s[end..])
}

/// Reads `[+-]hh[:mm[:ss]]` as seconds.
fn posix_offset(s: &str) -> Option<(i64, &str)> {
    let (sign, s) = match s.strip_prefix('-') {
        Some(s) => (-1, s),
        None => (1, s.strip_prefix('+').unwrap_or(s)),
    };
    let (hours, mut s) = posix_number(s, 0, 24 * 7)?;
    let mut secs = hours * 3600;
    for unit in [60, 1] {
        let Some(rest) = s.strip_prefix(':') else {
            break;
        };
        let (n, rest) = posix_number(rest, 0, 59)?;
        secs += n * unit;
        s = rest;
    }
    Some((sign * secs, s))
}

fn posix_number(s: &str, min: i64, max: i64) -> Option<(i64, &str)> {
    let end = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    let n = s[..end].parse().ok()?;
    (min..=max).contains(&n).then(|| (n, &s[end..]))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn secs(y: i32, m: u32, d: u32, h: u32, min: u32) -> i64 {
        Utc.with_ymd_and_hms(y, m, d, h, min, 0).unwrap().timestamp()
    }

    /// Builds a version 2 file: an empty 32-bit block, then the real one.
    fn tzif(types: &[(i32, bool)], transitions: &[(i64, u8)], footer: &str) -> Vec<u8> {
        let header = |time: usize, types: usize| {
            let mut h = b"TZif2".to_vec();
            h.resize(20, 0);
            for n in [0, 0, 0, time, types, 1] {
                h.extend((n as u32).to_be_bytes());
            }
            h
        };
        let mut out = header(0, 1);
        out.extend([0u8; 7]);
        out.extend(header(transitions.len(), types.len()));
        transitions.iter().for_each(|t| out.extend(t.0.to_be_bytes()));
        out.extend(transitions.iter().map(|t| t.1));
        for (off, dst) in types {
            out.extend(off.to_be_bytes());
            out.extend([u8::from(*dst), 0]);
        }
        out.push(0);
        out.extend(format!("\n{footer}\n").bytes());
        out
    }

    fn offset_at(zone: Zone, ts: i64) -> i32 {
        let at = DateTime::<Utc>::from_timestamp(ts, 0).unwrap();
        at.with_timezone(&zone).offset().fix().local_minus_utc()
    }

    /// A zone whose rules changed after this binary was built follows the file.
    #[test]
    fn zone_file_is_read_and_reread() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("Zone");
        let key = path.to_str().unwrap();
        let types = [(-8 * 3600, false), (-7 * 3600, true), (-7 * 3600, false)];
        let start = secs(2026, 3, 8, 10, 0);
        let end = secs(2026, 11, 1, 9, 0);

        std::fs::write(&path, tzif(&types, &[(start, 1)], "PST8PDT,M3.2.0,M11.1.0")).unwrap();
        let old = Zone::from_file(key, &path).unwrap();
        assert_eq!(offset_at(old, start - 1), -8 * 3600);
        assert_eq!(offset_at(old, end - 1), -7 * 3600);
        assert_eq!(offset_at(old, end), -8 * 3600);
        assert_eq!(Zone::from_file(key, &path), Some(old), "unchanged file");

        // An update makes summer time permanent.
        std::fs::write(&path, tzif(&types, &[(start, 1), (end, 2)], "MST7")).unwrap();
        let new = Zone::from_file(key, &path).unwrap();
        assert_ne!(new, old);
        assert_eq!(offset_at(new, end), -7 * 3600);
        assert_eq!(offset_at(new, secs(2040, 1, 1, 0, 0)), -7 * 3600);
        assert_eq!(offset_at(old, end), -8 * 3600, "schedules in use keep their rules");
    }

    #[test]
    fn local_times_in_folds_and_gaps() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("Zone");
        let types = [(3600, false), (7200, true)];
        std::fs::write(&path, tzif(&types, &[], "CET-1CEST,M3.5.0,M10.5.0/3")).unwrap();
        let zone = Zone::from_file(path.to_str().unwrap(), &path).unwrap();
        let naive = |m, d, h, min| {
            NaiveDate::from_ymd_opt(2026, m, d)
                .unwrap()
                .and_hms_opt(h, min, 0)
                .unwrap()
        };
        let utc = |dt: DateTime<Zone>| dt.timestamp();

        let single = zone.from_local_datetime(&naive(7, 1, 12, 0)).unwrap();
        assert_eq!(utc(single), secs(2026, 7, 1, 10, 0));
        match zone.from_local_datetime(&naive(10, 25, 2, 30)) {
            LocalResult::Ambiguous(a, b) => {
                assert_eq!(utc(a), secs(2026, 10, 25, 0, 30));
                assert_eq!(utc(b), secs(2026, 10, 25, 1, 30));
            }
            other => panic!("{other:?}"),
        }
        let gap = naive(3, 29, 2, 30);
        assert!(matches!(zone.from_local_datetime(&gap), LocalResult::None));
        assert_eq!(zone.offset_before_gap(&gap), FixedOffset::east_opt(3600));
        assert_eq!(zone.offset_before_gap(&naive(3, 29, 3, 0)), None);
    }

    #[test]
    fn posix_rules() {
        let at = |rule: &str, year: i32| -> Vec<(i64, i32, bool)> {
            PosixTz::parse(rule)
                .unwrap()
                .transitions(secs(year, 1, 1, 0, 0) - 1)
                .into_iter()
                .filter(|t| t.0 < secs(year + 1, 1, 1, 0, 0))
                .collect()
        };
        // Negative time of day, and "summer time" that is below standard time.
        assert_eq!(
            at("<-02>2<-01>,M3.5.0/-1,M10.5.0/0", 2026),
            [
                (secs(2026, 3, 29, 1, 0), -3600, true),
                (secs(2026, 10, 25, 1, 0), -7200, false)
            ]
        );
        assert_eq!(
            at("IST-1GMT0,M10.5.0,M3.5.0/1", 2026),
            [
                (secs(2026, 3, 29, 1, 0), 3600, false),
                (secs(2026, 10, 25, 1, 0), 0, true)
            ]
        );
        // Lord Howe moves its clock by 30 minutes.
        assert_eq!(
            at("<+1030>-10:30<+11>-11,M10.1.0,M4.1.0", 2026),
            [
                (secs(2026, 4, 4, 15, 0), 37800, false),
                (secs(2026, 10, 3, 15, 30), 39600, true)
            ]
        );
        // Day numbers: `J60` is always March 1, `59` is February 29 in a leap year.
        assert_eq!(at("AAA0BBB,J60/0,59/0", 2028)[0].0, secs(2028, 2, 28, 23, 0));
        assert_eq!(at("AAA0BBB,J60/0,59/0", 2028)[1].0, secs(2028, 3, 1, 0, 0));
        for bad in ["", "A5", "EST", "EST5EDT,M13.1.0,M11.1.0", "EST5EDT,M3.2.0", "EST200"] {
            assert!(PosixTz::parse(bad).is_none(), "{bad}");
        }
    }

    #[test]
    fn damaged_files_are_rejected() {
        let good = tzif(&[(0, false), (3600, true)], &[(5, 1), (9, 0)], "UTC0");
        assert!(parse_tzif(&good).is_some());
        for len in 0..good.len() - "\nUTC0\n".len() {
            assert!(parse_tzif(&good[..len]).is_none(), "len={len}");
        }
        assert!(parse_tzif(&tzif(&[(0, false)], &[(9, 0), (5, 0)], "UTC0")).is_none());
        assert!(parse_tzif(&tzif(&[(0, false)], &[(5, 1)], "UTC0")).is_none());
        assert!(parse_tzif(&tzif(&[(DAY_SECS as i32, false)], &[], "")).is_none());
    }

    #[test]
    fn names_and_the_local_zone() {
        for bad in ["/etc/localtime", "../localtime", "Europe//Berlin", "Europe/./Berlin", "utc", "a\0b"] {
            assert!(Zone::load(bad).is_none(), "{bad:?}");
        }
        assert_eq!(Zone::local_from(Some("")), Zone::UTC);
        assert_eq!(Zone::local_from(Some("No/Such_Zone")), Zone::UTC);
        assert_eq!(Zone::local_from(Some(":Europe/Berlin")), Zone::load("Europe/Berlin").unwrap());

        // A zone file at a path of its own, as with a mounted /etc/localtime.
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("mounted");
        std::fs::write(&path, tzif(&[(-18000, false)], &[], "EST5")).unwrap();
        let zone = Zone::local_from(path.to_str());
        assert_eq!(offset_at(zone, 0), -18000);

        assert_eq!(Zone::local_name_from(None), "Local");
        assert_eq!(Zone::local_name_from(Some("Asia/Tokyo")), "Asia/Tokyo");
        assert_eq!(Zone::local_name_from(Some("")), "UTC");
        assert_eq!(Zone::local_name_from(Some("No/Such_Zone")), "UTC");
        assert_eq!(Zone::local_name_from(Some("/etc/localtime")), "Local");
        assert_eq!(
            Zone::local_name_from(Some("/usr/share/zoneinfo/Asia/Tokyo")),
            "Asia/Tokyo"
        );
    }

    /// Both sources agree about the past. (Not for every zone: `tzdata` also
    /// corrects old transitions.)
    #[test]
    fn system_rules_match_compiled_ones_for_past_years() {
        for tz in [
            Tz::America__New_York,
            Tz::America__St_Johns,
            Tz::America__Sao_Paulo,
            Tz::Europe__Dublin,
            Tz::Asia__Ho_Chi_Minh,
            Tz::Australia__Lord_Howe,
            Tz::Pacific__Apia,
        ] {
            let zone = Zone::load(tz.name()).unwrap();
            let mut ts = secs(1990, 1, 1, 0, 0);
            while ts < secs(2024, 1, 1, 0, 0) {
                assert_eq!(offset_at(zone, ts), offset_at(Zone::Compiled(tz), ts), "{tz} at {ts}");
                ts += 6 * DAY_SECS + 3571;
            }
        }
    }
}
