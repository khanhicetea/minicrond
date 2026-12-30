//! Interactive crontab migration (`minicrond crontab [--user NAME]`).
//!
//! Ported from Go's `cmd/minicrond/crontab.go`.

use std::collections::BTreeMap;
use std::io::{self, BufRead, BufReader, Write};
use std::process::{Command, Stdio};
use std::sync::OnceLock;

use regex_lite::Regex;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{write_out, Client};
use crate::model::{self, Definition, KIND_JOB};
use crate::tz::Zone;

#[derive(Debug, Clone)]
pub(crate) struct CronEntry {
    pub(crate) line: usize,
    pub(crate) text: String,
    pub(crate) job: Definition,
}

#[derive(Debug, Serialize)]
struct CrontabBundle {
    #[serde(rename = "job")]
    jobs: Vec<CrontabTomlJob>,
}

/// TOML import representation of a migrated cron job.
///
/// Matches Go's `model.Definition` TOML output (omitting `kind`, zero scalar
/// defaults, and placing the `env` table last so the `toml` serializer never
/// emits scalar values after a subtable).
#[derive(Debug, Serialize)]
struct CrontabTomlJob {
    name: String,
    schedule: String,
    command: String,
    shell: String,
    timezone: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    run_as: String,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    env: BTreeMap<String, String>,
}

impl From<&Definition> for CrontabTomlJob {
    fn from(d: &Definition) -> Self {
        Self {
            name: d.name.clone(),
            schedule: d.schedule.clone(),
            command: d.command.clone(),
            shell: d.shell.clone(),
            timezone: d.timezone.clone(),
            run_as: d.run_as.clone(),
            env: d.env.clone().unwrap_or_default(),
        }
    }
}

fn cron_assignment_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"^([A-Za-z_][A-Za-z_0-9]*)\s*=\s*(.*)$").expect("valid assignment regex")
    })
}

fn user_name_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"^[a-zA-Z0-9_][a-zA-Z0-9_.-]*\$?$").expect("valid username regex")
    })
}

fn validate_user_name(name: &str) -> Result<(), String> {
    if !user_name_regex().is_match(name) {
        return Err(format!("invalid user name {name:?}"));
    }
    Ok(())
}

fn parse_crontab_args(args: &[String]) -> Result<String, String> {
    let mut user_name = String::new();
    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        if arg == "--" {
            if i + 1 < args.len() {
                return Err("usage: minicrond crontab [--user NAME]".to_string());
            }
            break;
        }
        if !arg.starts_with('-') || arg == "-" {
            return Err("usage: minicrond crontab [--user NAME]".to_string());
        }
        let trimmed = arg.trim_start_matches('-');
        let (name, inline_val) = match trimmed.split_once('=') {
            Some((k, v)) => (k, Some(v)),
            None => (trimmed, None),
        };
        match name {
            "user" => {
                let val = match inline_val {
                    Some(v) => v,
                    None => {
                        i += 1;
                        if i >= args.len() {
                            return Err(format!("flag needs an argument: {arg}"));
                        }
                        args[i].as_str()
                    }
                };
                user_name = val.to_string();
            }
            _ => return Err(format!("flag provided but not defined: {arg}")),
        }
        i += 1;
    }
    Ok(user_name)
}

fn stdin_is_tty() -> bool {
    let mut termios: libc::termios = unsafe { std::mem::zeroed() };
    unsafe { libc::ioctl(libc::STDIN_FILENO, libc::TCGETS, &mut termios) == 0 }
}

/// Entry point for `minicrond crontab [--user NAME]`.
pub fn run_crontab(args: &[String]) -> Result<(), String> {
    let user_name = parse_crontab_args(args)?;
    if !user_name.is_empty() {
        if unsafe { libc::geteuid() } != 0 {
            return Err("--user requires running the CLI as root".to_string());
        }
        validate_user_name(&user_name)?;
        if user_name == "root" {
            return Err("omit --user to migrate root's own crontab".to_string());
        }
    }
    if std::env::var("MINICROND_URL").is_ok_and(|v| !v.is_empty()) {
        return Err("crontab import requires a local daemon (unset MINICROND_URL)".to_string());
    }
    if !stdin_is_tty() {
        return Err(
            "crontab import requires an interactive terminal for confirmation".to_string(),
        );
    }

    let client = Client::from_env()?;
    let mut stdout = io::stdout();
    let mut stdin = BufReader::new(io::stdin());

    run_crontab_flow(
        &client,
        &user_name,
        &mut stdin,
        &mut stdout,
        || read_crontab(&user_name),
        |updated| write_crontab(&user_name, updated),
    )
}

fn run_crontab_flow<R, W, ReadFn, WriteFn>(
    client: &Client,
    user_name: &str,
    stdin: &mut R,
    stdout: &mut W,
    mut read_fn: ReadFn,
    mut write_fn: WriteFn,
) -> Result<(), String>
where
    R: BufRead,
    W: Write,
    ReadFn: FnMut() -> Result<Vec<u8>, String>,
    WriteFn: FnMut(&[u8]) -> Result<(), String>,
{
    if !user_name.is_empty() {
        #[derive(Deserialize)]
        struct DaemonInfo {
            #[serde(default)]
            capabilities: Option<Vec<String>>,
        }
        let info: DaemonInfo = client
            .request_json("GET", "/api/v1/daemon", None)
            .map_err(String::from)?;
        let caps = info.capabilities.unwrap_or_default();
        if !caps.iter().any(|c| c == "run-as") {
            return Err("--user requires a root daemon with run-as support".to_string());
        }
    }

    let original = read_fn()?;
    let mut entries = parse_crontab(&original)?;
    for entry in &mut entries {
        entry.job.run_as = user_name.to_string();
    }
    if entries.is_empty() {
        return write_out(stdout, b"no active cron jobs to import\n");
    }

    // A generated name must never silently replace an existing definition.
    #[derive(Deserialize)]
    struct JobListing {
        #[serde(default)]
        items: Option<Vec<JobName>>,
    }
    #[derive(Deserialize)]
    struct JobName {
        name: String,
    }
    let listing: JobListing = client
        .request_json("GET", "/api/v1/jobs", None)
        .map_err(String::from)?;
    for existing in listing.items.unwrap_or_default() {
        for entry in &entries {
            if existing.name == entry.job.name {
                return Err(format!(
                    "job {:?} already exists in minicrond; resolve the conflict before importing",
                    existing.name
                ));
            }
        }
    }

    let content = serialize_crontab_bundle(&entries)?;

    #[derive(Deserialize)]
    struct PreviewResp {
        content_hash: String,
    }
    let preview_req = serde_json::json!({ "content": content });
    let preview: PreviewResp = client
        .request_json("POST", "/api/v1/import/preview", Some(&preview_req))
        .map_err(String::from)?;

    write_out(
        stdout,
        format!(
            "The following jobs will be imported into the selected daemon and commented out in {}'s crontab:\n",
            cron_owner(user_name)
        )
        .as_bytes(),
    )?;
    for entry in &entries {
        write_out(
            stdout,
            format!("  line {} -> {}: {}\n", entry.line, entry.job.name, entry.text).as_bytes(),
        )?;
    }
    write_out(
        stdout,
        b"Press Enter to import, or type anything to cancel: ",
    )?;

    let mut answer = String::new();
    let n = stdin
        .read_line(&mut answer)
        .map_err(|e| format!("confirmation: {e}"))?;
    if n == 0 {
        return Err("confirmation: unexpected EOF".to_string());
    }
    if !answer.trim().is_empty() {
        return write_out(stdout, b"cancelled; crontab unchanged\n");
    }

    // Abort if another editor changed the crontab during the preview.
    let current = read_fn()?;
    if current != original {
        return Err("crontab changed since preview; nothing imported".to_string());
    }

    #[derive(Deserialize)]
    struct ApplyResp {
        applied: usize,
    }
    let apply_req = serde_json::json!({
        "content": content,
        "hash": preview.content_hash,
    });
    let result: ApplyResp = client
        .request_json("POST", "/api/v1/import/apply", Some(&apply_req))
        .map_err(String::from)?;
    if result.applied != entries.len() {
        return Err(format!(
            "daemon reported {} imported jobs, expected {}; crontab left unchanged",
            result.applied,
            entries.len()
        ));
    }

    let current = read_fn().map_err(|e| {
        format!(
            "imported {} jobs, but crontab could not be re-read; comment out the original entries manually: {e}",
            result.applied
        )
    })?;
    if current != original {
        return Err(format!(
            "imported {} jobs, but crontab changed; comment out the original entries manually",
            result.applied
        ));
    }

    let updated = comment_crontab(&original, &entries);
    if let Err(err) = write_fn(&updated) {
        return Err(format!(
            "imported {} jobs, but failed to comment out crontab (jobs may run twice); edit it manually: {err}",
            result.applied
        ));
    }

    write_out(
        stdout,
        format!(
            "imported {} jobs and commented out their crontab entries\n",
            result.applied
        )
        .as_bytes(),
    )
}

pub(crate) fn serialize_crontab_bundle(entries: &[CronEntry]) -> Result<String, String> {
    let bundle = CrontabBundle {
        jobs: entries.iter().map(|e| CrontabTomlJob::from(&e.job)).collect(),
    };
    toml::to_string(&bundle).map_err(|e| e.to_string())
}

fn cron_owner(user_name: &str) -> &str {
    if !user_name.is_empty() {
        user_name
    } else {
        "current user"
    }
}

pub(crate) fn crontab_command_args(user_name: &str, operation: &str) -> Vec<String> {
    if !user_name.is_empty() {
        vec![
            "crontab".to_string(),
            "-u".to_string(),
            user_name.to_string(),
            operation.to_string(),
        ]
    } else {
        vec!["crontab".to_string(), operation.to_string()]
    }
}

fn crontab_command(user_name: &str, operation: &str) -> Command {
    let args = crontab_command_args(user_name, operation);
    let mut cmd = Command::new(&args[0]);
    cmd.args(&args[1..]);
    cmd
}

fn read_crontab(user_name: &str) -> Result<Vec<u8>, String> {
    let output = crontab_command(user_name, "-l")
        .output()
        .map_err(|e| format!("reading {}'s crontab: {e}", cron_owner(user_name)))?;
    if !output.status.success() {
        return Err(format!(
            "reading {}'s crontab: exit status {}",
            cron_owner(user_name),
            output.status
        ));
    }
    Ok(output.stdout)
}

fn write_crontab(user_name: &str, updated: &[u8]) -> Result<(), String> {
    let mut child = crontab_command(user_name, "-")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| e.to_string())?;
    if let Some(mut stdin) = child.stdin.take() {
        stdin.write_all(updated).map_err(|e| e.to_string())?;
    }
    let output = child.wait_with_output().map_err(|e| e.to_string())?;
    if !output.status.success() {
        let mut combined = String::new();
        combined.push_str(&String::from_utf8_lossy(&output.stdout));
        combined.push_str(&String::from_utf8_lossy(&output.stderr));
        return Err(format!(
            "exit status {}: {}",
            output.status,
            combined.trim()
        ));
    }
    Ok(())
}

/// Parses a crontab file into scheduled job definitions.
///
/// Mirrors Go's `parseCrontab` line-for-line: tracks `SHELL` and environment
/// assignments, rejects `CRON_TZ`, `TZ`, `@reboot`, and `%` stdin syntax,
/// preserves command whitespace, and derives deterministic `crontab-<16hex>`
/// names from `sha256("<line>:<raw>")`.
pub(crate) fn parse_crontab(content: &[u8]) -> Result<Vec<CronEntry>, String> {
    let text = String::from_utf8_lossy(content);
    let trimmed_text = text.strip_suffix('\n').unwrap_or(&text);

    let mut entries = Vec::new();
    let mut env: BTreeMap<String, String> = BTreeMap::new();
    let mut shell = "/bin/sh".to_string();
    let timezone = Zone::local_name();

    for (i, raw) in trimmed_text.split('\n').enumerate() {
        let line_no = i + 1;
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if let Some(caps) = cron_assignment_regex().captures(line) {
            let key = caps.get(1).map_or("", |m| m.as_str());
            let mut value = caps.get(2).map_or("", |m| m.as_str());
            if value.len() >= 2
                && ((value.starts_with('"') && value.ends_with('"'))
                    || (value.starts_with('\'') && value.ends_with('\'')))
            {
                value = &value[1..value.len() - 1];
            }
            if key == "CRON_TZ" || key == "TZ" {
                return Err(format!(
                    "crontab line {line_no}: timezone variables need manual migration"
                ));
            }
            if key == "SHELL" {
                if !value.starts_with('/') {
                    return Err(format!(
                        "crontab line {line_no}: SHELL must be an absolute path"
                    ));
                }
                shell = value.to_string();
            } else {
                env.insert(key.to_string(), value.to_string());
            }
            continue;
        }

        let (schedule, command) = if line.starts_with('@') {
            let parts: Vec<&str> = line.split_whitespace().collect();
            if parts.len() < 2 || parts[0] == "@reboot" {
                return Err(format!(
                    "crontab line {line_no}: unsupported cron directive"
                ));
            }
            let sched = parts[0].to_string();
            let cmd = line
                .strip_prefix(&sched)
                .unwrap_or("")
                .trim()
                .to_string();
            (sched, cmd)
        } else {
            let parts: Vec<&str> = line.split_whitespace().collect();
            if parts.len() < 6 {
                return Err(format!(
                    "crontab line {line_no}: expected five fields and a command"
                ));
            }
            let sched = parts[..5].join(" ");
            // Preserve all command whitespace and quoting after the fifth field.
            let mut rest = line;
            for _ in 0..5 {
                rest = rest.trim_start();
                let tok_len = rest.split_whitespace().next().map_or(0, str::len);
                rest = &rest[tok_len..];
            }
            (sched, rest.trim().to_string())
        };

        if command.contains('%') {
            return Err(format!(
                "crontab line {line_no}: % stdin syntax is not supported; crontab unchanged"
            ));
        }

        // Line number distinguishes identical entries while retaining a stable name on retries.
        let sum = Sha256::digest(format!("{line_no}:{raw}").as_bytes());
        let name = format!("crontab-{}", model::hex_encode(&sum[..8]));
        let job = Definition {
            name,
            kind: KIND_JOB.to_string(),
            schedule,
            command,
            shell: shell.clone(),
            timezone: timezone.clone(),
            env: if env.is_empty() {
                None
            } else {
                Some(env.clone())
            },
            ..Definition::default()
        };
        entries.push(CronEntry {
            line: line_no,
            text: raw.to_string(),
            job,
        });
    }
    Ok(entries)
}

/// Comments out every imported line in `original` by prefixing
/// `# minicrond imported: `, preserving all other lines and newlines verbatim.
pub(crate) fn comment_crontab(original: &[u8], entries: &[CronEntry]) -> Vec<u8> {
    let mut lines: Vec<&[u8]> = Vec::new();
    let mut start = 0;
    for (idx, &b) in original.iter().enumerate() {
        if b == b'\n' {
            lines.push(&original[start..=idx]);
            start = idx + 1;
        }
    }
    if start < original.len() {
        lines.push(&original[start..]);
    }

    let mut mark = vec![false; lines.len()];
    for entry in entries {
        if entry.line >= 1 && entry.line <= lines.len() {
            mark[entry.line - 1] = true;
        }
    }

    let mut out = Vec::with_capacity(original.len() + entries.len() * 22);
    for (idx, line) in lines.iter().enumerate() {
        if mark[idx] {
            out.extend_from_slice(b"# minicrond imported: ");
        }
        out.extend_from_slice(line);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::thread;
    use std::time::Duration;

    use crate::config;

    #[test]
    fn parse_crontab_roundtrip_and_comment_rewriting() {
        let original = b"# keep\nPATH=/custom/bin\nSHELL=/bin/bash\n0 2 * * * echo hello  world\n\n@daily /bin/date\n";
        let entries = parse_crontab(original).expect("parse_crontab");
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].line, 4);
        assert_eq!(entries[1].line, 6);
        assert_eq!(entries[0].job.schedule, "0 2 * * *");
        assert_eq!(entries[0].job.command, "echo hello  world");
        assert_eq!(entries[0].job.shell, "/bin/bash");
        assert_eq!(entries[0].job.timezone, Zone::local_name());
        assert_eq!(
            entries[0]
                .job
                .env
                .as_ref()
                .and_then(|m| m.get("PATH"))
                .map(String::as_str),
            Some("/custom/bin")
        );
        assert_eq!(entries[1].job.schedule, "@daily");
        assert_eq!(entries[1].job.command, "/bin/date");
        assert_ne!(entries[0].job.name, entries[1].job.name);
        assert!(entries[0].job.name.starts_with("crontab-"));
        assert_eq!(entries[0].job.name.len(), "crontab-".len() + 16);

        // Verify exact SHA-256 naming matches Go's sha256("<line>:<raw>")[:8].
        let expected_hash = Sha256::digest(b"4:0 2 * * * echo hello  world");
        assert_eq!(
            entries[0].job.name,
            format!("crontab-{}", model::hex_encode(&expected_hash[..8]))
        );

        // Serialized TOML bundle must pass strict config::parse_import!
        let toml_bundle = serialize_crontab_bundle(&entries).expect("serialize bundle");
        let defs = config::parse_import(&toml_bundle, None).expect("parse_import must accept");
        assert_eq!(defs.len(), 2);
        assert_eq!(defs[0].command, "echo hello  world");
        assert_eq!(defs[1].schedule, "@daily");

        // Comment rewriting matches Go byte-for-byte.
        let updated = comment_crontab(original, &entries);
        let want = b"# keep\nPATH=/custom/bin\nSHELL=/bin/bash\n# minicrond imported: 0 2 * * * echo hello  world\n\n# minicrond imported: @daily /bin/date\n";
        assert_eq!(updated, want);

        // Re-parsing commented crontab yields zero active jobs.
        let again = parse_crontab(&updated).expect("re-parse commented");
        assert!(again.is_empty());
    }

    #[test]
    fn parse_crontab_handles_quotes_and_rejects_unsafe_entries() {
        let quoted = b"FOO=\"bar baz\"\nBAR='qux'\n* * * * * echo ok\n";
        let entries = parse_crontab(quoted).unwrap();
        assert_eq!(entries.len(), 1);
        let env = entries[0].job.env.as_ref().unwrap();
        assert_eq!(env.get("FOO").map(String::as_str), Some("bar baz"));
        assert_eq!(env.get("BAR").map(String::as_str), Some("qux"));

        for bad in [
            "@reboot echo hi\n",
            "@daily\n",
            "* * * * * echo foo%bar\n",
            "CRON_TZ=Europe/Berlin\n0 1 * * * date\n",
            "TZ=UTC\n0 1 * * * date\n",
            "SHELL=sh\n0 1 * * * date\n",
            "bad entry\n",
        ] {
            assert!(
                parse_crontab(bad.as_bytes()).is_err(),
                "expected error for {bad:?}"
            );
        }
    }

    #[test]
    fn crontab_command_targets_user() {
        assert_eq!(
            crontab_command_args("alice", "-l"),
            vec!["crontab", "-u", "alice", "-l"]
        );
        assert_eq!(
            crontab_command_args("alice", "-"),
            vec!["crontab", "-u", "alice", "-"]
        );
        assert_eq!(crontab_command_args("", "-l"), vec!["crontab", "-l"]);
    }

    #[test]
    fn parse_crontab_args_and_username_validation() {
        assert_eq!(parse_crontab_args(&[]).unwrap(), "");
        assert_eq!(
            parse_crontab_args(&["--user".into(), "alice".into()]).unwrap(),
            "alice"
        );
        assert_eq!(parse_crontab_args(&["-user=bob".into()]).unwrap(), "bob");
        assert!(parse_crontab_args(&["extra".into()]).is_err());
        assert!(parse_crontab_args(&["--bogus".into()]).is_err());
        assert!(parse_crontab_args(&["--user".into()]).is_err());

        assert!(validate_user_name("alice").is_ok());
        assert!(validate_user_name("svc_user-1.0$").is_ok());
        assert!(validate_user_name("../root").is_err());
        assert!(validate_user_name("").is_err());
    }

    #[test]
    fn interactive_crontab_flow_import_cancel_and_concurrent_edit() {
        // Minimal single-use HTTP server for testing crontab flow end-to-end.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let handle = thread::spawn(move || {
            while !stop_bg.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                        let mut reader = BufReader::new(stream);
                        loop {
                            let mut line = String::new();
                            if reader.read_line(&mut line).unwrap_or(0) == 0 {
                                break;
                            }
                            let mut parts = line.split_whitespace();
                            let method = parts.next().unwrap_or("").to_string();
                            let target = parts.next().unwrap_or("").to_string();
                            let mut content_len = 0usize;
                            loop {
                                let mut h = String::new();
                                if reader.read_line(&mut h).unwrap_or(0) == 0 {
                                    break;
                                }
                                let trimmed = h.trim();
                                if trimmed.is_empty() {
                                    break;
                                }
                                if let Some((k, v)) = trimmed.split_once(':') {
                                    if k.eq_ignore_ascii_case("content-length") {
                                        content_len = v.trim().parse().unwrap_or(0);
                                    }
                                }
                            }
                            if content_len > 0 {
                                let mut body = vec![0u8; content_len];
                                let _ = io::Read::read_exact(&mut reader, &mut body);
                            }
                            let body = match (method.as_str(), target.as_str()) {
                                ("GET", "/api/v1/daemon") => r#"{"capabilities":["run-as"]}"#,
                                ("GET", "/api/v1/jobs") => r#"{"items":[]}"#,
                                ("POST", "/api/v1/import/preview") => r#"{"content_hash":"h1"}"#,
                                ("POST", "/api/v1/import/apply") => r#"{"applied":1}"#,
                                _ => r#"{}"#,
                            };
                            let resp = format!(
                                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                                body.len()
                            );
                            if reader.get_mut().write_all(resp.as_bytes()).is_err() {
                                break;
                            }
                            let _ = reader.get_mut().flush();
                        }
                    }
                    Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        });

        let client = Client::for_http(format!("http://{addr}"), None);
        let original = b"0 2 * * * echo hi\n".to_vec();

        // 1. Cancel path leaves crontab untouched.
        let mut stdin = Cursor::new(b"no\n".as_slice());
        let mut stdout = Vec::new();
        let mut wrote = false;
        run_crontab_flow(
            &client,
            "",
            &mut stdin,
            &mut stdout,
            || Ok(original.clone()),
            |_| {
                wrote = true;
                Ok(())
            },
        )
        .unwrap();
        assert!(!wrote);
        assert!(String::from_utf8(stdout)
            .unwrap()
            .contains("cancelled; crontab unchanged"));

        // 2. Concurrent edit detected after confirmation aborts before apply.
        let mut read_count = 0;
        let mut stdin = Cursor::new(b"\n".as_slice());
        let err = run_crontab_flow(
            &client,
            "",
            &mut stdin,
            &mut Vec::new(),
            || {
                read_count += 1;
                if read_count == 1 {
                    Ok(original.clone())
                } else {
                    Ok(b"0 3 * * * echo changed\n".to_vec())
                }
            },
            |_| panic!("must not write crontab after concurrent edit"),
        )
        .unwrap_err();
        assert!(err.contains("crontab changed since preview"), "err={err}");

        // 3. Happy path imports and comments out the entry (with --user & run-as).
        let mut stdin = Cursor::new(b"\n".as_slice());
        let mut stdout = Vec::new();
        let mut written = Vec::new();
        run_crontab_flow(
            &client,
            "alice",
            &mut stdin,
            &mut stdout,
            || Ok(original.clone()),
            |bytes| {
                written = bytes.to_vec();
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(written, b"# minicrond imported: 0 2 * * * echo hi\n");
        let out_s = String::from_utf8(stdout).unwrap();
        assert!(out_s.contains("imported 1 jobs and commented out their crontab entries"));

        // 4. Empty / comments-only crontab reports no active cron jobs.
        let mut stdout = Vec::new();
        run_crontab_flow(
            &client,
            "",
            &mut Cursor::new(b"".as_slice()),
            &mut stdout,
            || Ok(b"# only comments\n\n".to_vec()),
            |_| panic!("must not write crontab when empty"),
        )
        .unwrap();
        assert_eq!(
            String::from_utf8(stdout).unwrap(),
            "no active cron jobs to import\n"
        );

        stop.store(true, Ordering::Relaxed);
        let _ = handle.join();
    }

    #[test]
    fn crontab_flow_rejects_name_collision_and_missing_run_as_capability() {
        let original = b"0 2 * * * echo hi\n".to_vec();
        let colliding_name = parse_crontab(&original).unwrap()[0].job.name.clone();

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let handle = thread::spawn(move || {
            while !stop_bg.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                        let mut reader = BufReader::new(stream);
                        loop {
                            let mut line = String::new();
                            if reader.read_line(&mut line).unwrap_or(0) == 0 {
                                break;
                            }
                            let mut parts = line.split_whitespace();
                            let method = parts.next().unwrap_or("").to_string();
                            let target = parts.next().unwrap_or("").to_string();
                            loop {
                                let mut h = String::new();
                                if reader.read_line(&mut h).unwrap_or(0) == 0 || h.trim().is_empty()
                                {
                                    break;
                                }
                            }
                            let body = match (method.as_str(), target.as_str()) {
                                ("GET", "/api/v1/daemon") => r#"{"capabilities":[]}"#.to_string(),
                                ("GET", "/api/v1/jobs") => {
                                    format!(r#"{{"items":[{{"name":"{colliding_name}"}}]}}"#)
                                }
                                _ => "{}".to_string(),
                            };
                            let resp = format!(
                                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                                body.len()
                            );
                            if reader.get_mut().write_all(resp.as_bytes()).is_err() {
                                break;
                            }
                            let _ = reader.get_mut().flush();
                        }
                    }
                    Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        });

        let client = Client::for_http(format!("http://{addr}"), None);

        // Missing run-as capability rejects --user.
        let err = run_crontab_flow(
            &client,
            "alice",
            &mut Cursor::new(b"\n".as_slice()),
            &mut Vec::new(),
            || Ok(original.clone()),
            |_| panic!("must not write"),
        )
        .unwrap_err();
        assert!(err.contains("run-as support"), "err={err}");

        // Existing job with same generated name rejects import.
        let err = run_crontab_flow(
            &client,
            "",
            &mut Cursor::new(b"\n".as_slice()),
            &mut Vec::new(),
            || Ok(original.clone()),
            |_| panic!("must not write"),
        )
        .unwrap_err();
        assert!(err.contains("already exists in minicrond"), "err={err}");

        stop.store(true, Ordering::Relaxed);
        let _ = handle.join();
    }
}
