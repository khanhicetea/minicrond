//! Lightweight slog-compatible structured text logger writing to stderr.
//! Emits `time=<RFC3339> level=INFO|WARN|ERROR msg="..." key=val` so existing
//! operational log parsers and `scripts/bench-5a/analyze.py` work identically.

use chrono::Utc;
use std::fmt::Write as _;
use std::io::Write;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Level {
    Info,
    Warn,
    Error,
}

impl Level {
    fn as_str(self) -> &'static str {
        match self {
            Level::Info => "INFO",
            Level::Warn => "WARN",
            Level::Error => "ERROR",
        }
    }
}

pub fn emit(level: Level, msg: &str, kvs: &[(&str, &dyn std::fmt::Display)]) {
    let now = Utc::now().format("%Y-%m-%dT%H:%M:%S%.3fZ");
    let mut line = String::with_capacity(128);
    let _ = write!(line, "time={now} level={} msg=", level.as_str());
    append_value(&mut line, msg);
    for (k, v) in kvs {
        line.push(' ');
        line.push_str(k);
        line.push('=');
        let s = v.to_string();
        append_value(&mut line, &s);
    }
    line.push('\n');
    let mut stderr = std::io::stderr().lock();
    let _ = stderr.write_all(line.as_bytes());
}

fn append_value(dst: &mut String, s: &str) {
    let needs_quote = s.is_empty()
        || s.bytes()
            .any(|b| b <= b' ' || b == b'"' || b == b'=' || b == b'\\' || b >= 0x7f);
    if !needs_quote {
        dst.push_str(s);
        return;
    }
    dst.push('"');
    for ch in s.chars() {
        match ch {
            '"' => dst.push_str("\\\""),
            '\\' => dst.push_str("\\\\"),
            '\n' => dst.push_str("\\n"),
            '\r' => dst.push_str("\\r"),
            '\t' => dst.push_str("\\t"),
            // Includes the 8-bit forms of terminal escape sequences (U+0080..).
            c if c.is_control() || matches!(c, '\u{2028}' | '\u{2029}') => {
                let _ = if c.is_ascii() {
                    write!(dst, "\\x{:02x}", c as u32)
                } else {
                    write!(dst, "\\u{:04x}", c as u32)
                };
            }
            c => dst.push(c),
        }
    }
    dst.push('"');
}

#[macro_export]
macro_rules! log_info {
    ($msg:expr $(, $k:expr => $v:expr)* $(,)?) => {
        $crate::log::emit($crate::log::Level::Info, $msg, &[ $( ($k, &$v as &dyn std::fmt::Display) ),* ])
    };
}

#[macro_export]
macro_rules! log_warn {
    ($msg:expr $(, $k:expr => $v:expr)* $(,)?) => {
        $crate::log::emit($crate::log::Level::Warn, $msg, &[ $( ($k, &$v as &dyn std::fmt::Display) ),* ])
    };
}

#[macro_export]
macro_rules! log_error {
    ($msg:expr $(, $k:expr => $v:expr)* $(,)?) => {
        $crate::log::emit($crate::log::Level::Error, $msg, &[ $( ($k, &$v as &dyn std::fmt::Display) ),* ])
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values_cannot_carry_terminal_control_characters() {
        let quoted = |s: &str| {
            let mut out = String::new();
            append_value(&mut out, s);
            out
        };
        assert_eq!(quoted("plain"), "plain");
        assert_eq!(quoted("tiếng Việt"), "\"tiếng Việt\"");
        assert_eq!(quoted("a\x1b[31m\x7f"), "\"a\\x1b[31m\\x7f\"");
        assert_eq!(quoted("a\u{9b}31m\u{85}\u{2028}"), "\"a\\u009b31m\\u0085\\u2028\"");
    }
}
