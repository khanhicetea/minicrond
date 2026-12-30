//! Systemd service install and uninstall (`minicrond service install|uninstall`).
//!
//! Ported from `cmd/minicrond/service.go` and `cmd/minicrond/service_fs.go`.
//!
//! Provisions the default config file and systemd unit for either:
//! - Root daemon: `/etc/minicrond/config.toml`, unit `minicrond` (default port 7423).
//! - Per-user daemon: `~USER/.minicrond/config.toml`, unit `minicrond@USER`
//!   (`--port` required so every daemon on the host binds a unique TCP port).
//!
//! All filesystem operations beneath a target user's home directory use
//! descriptor-relative `openat`/`mkdirat`/`fstat`/`fchmod`/`fchown`/`unlinkat`
//! with `O_NOFOLLOW` so a concurrently swapped symlink cannot redirect writes or
//! ownership changes outside the validated directory chain.

use std::collections::HashMap;
use std::ffi::{CStr, CString, OsStr, OsString};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::net::TcpListener;
use std::os::fd::{AsRawFd, IntoRawFd, OwnedFd, RawFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Component, Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::OnceLock;

use regex_lite::Regex;

const SERVICE_UNIT_HEADER: &str = "# managed by minicrond service install";

const SYSTEM_UNIT_NAME: &str = "minicrond";
const SYSTEM_CONFIG_PATH: &str = "/etc/minicrond/config.toml";
const SYSTEM_DATA_DIR: &str = "/var/lib/minicrond";
const SYSTEM_UNIT_DIR: &str = "/etc/systemd/system";
const DEFAULT_API_PORT: u16 = 7423;

/// Bounds how much of an existing user-owned config the root installer reads
/// to learn its configured bind port.
const MAX_SERVICE_CONFIG_READ: usize = 1 << 20;

#[derive(Debug, Clone)]
struct UserInfo {
    username: String,
    uid: u32,
    gid: u32,
    home_dir: PathBuf,
}

#[derive(Debug, Clone)]
struct ServicePlan {
    unit_name: String,
    config_path: PathBuf,
    data_dir: PathBuf,
    port: u16,
    run_as: Option<UserInfo>,
}

/// Renders the default `minicrond` TOML configuration binding `127.0.0.1:<port>`.
///
/// Reused by `minicrond init` (port `7423`) and `minicrond service install`.
pub fn default_config_toml(port: u16) -> String {
    default_config_toml_bind(&format!("127.0.0.1:{port}"))
}

fn default_config_toml_bind(bind: &str) -> String {
    format!(
        "[server]\nbind = \"{bind}\"\ntcp_enabled = true\nunix_socket = true\n\n\
         [scheduler]\ntimezone = \"UTC\"\nmax_concurrent_runs = 32\n\n\
         [logs]\nbackend = \"file\"\nworker_flush_interval = 15 # minutes\n\
         db_prune_at = \"03:30\"\ndb_keep_for = 30 # days\n"
    )
}

/// Entry point for `minicrond service install|uninstall ...`.
pub fn run_service(args: &[String]) -> Result<(), String> {
    if args.is_empty() {
        return Err(
            "usage: minicrond service install|uninstall [--user NAME] [--port N] [--force]"
                .to_string(),
        );
    }
    if unsafe { libc::geteuid() } != 0 {
        return Err("the service command must be run as root".to_string());
    }
    match args[0].as_str() {
        "install" => service_install(&args[1..]),
        "uninstall" => service_uninstall(&args[1..]),
        other => Err(format!(
            "unknown service command {other:?} (expected install or uninstall)"
        )),
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
struct InstallArgs {
    user: String,
    port: i64,
    force: bool,
}

fn parse_install_args(args: &[String]) -> Result<InstallArgs, String> {
    let mut parsed = InstallArgs::default();
    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        if arg == "--" {
            if i + 1 < args.len() {
                return Err(format!("unexpected argument {:?}", args[i + 1]));
            }
            break;
        }
        if !arg.starts_with('-') || arg == "-" {
            return Err(format!("unexpected argument {arg:?}"));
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
                parsed.user = val.to_string();
            }
            "port" => {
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
                parsed.port = val
                    .parse::<i64>()
                    .map_err(|_| format!("invalid value {val:?} for flag --port"))?;
            }
            "force" => {
                parsed.force = match inline_val {
                    Some(v) => parse_bool_flag(v)
                        .ok_or_else(|| format!("invalid boolean value {v:?} for --force"))?,
                    None => true,
                };
            }
            _ => return Err(format!("flag provided but not defined: {arg}")),
        }
        i += 1;
    }
    Ok(parsed)
}

#[derive(Debug, Default, PartialEq, Eq)]
struct UninstallArgs {
    user: String,
}

fn parse_uninstall_args(args: &[String]) -> Result<UninstallArgs, String> {
    let mut parsed = UninstallArgs::default();
    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        if arg == "--" {
            if i + 1 < args.len() {
                return Err(format!("unexpected argument {:?}", args[i + 1]));
            }
            break;
        }
        if !arg.starts_with('-') || arg == "-" {
            return Err(format!("unexpected argument {arg:?}"));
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
                parsed.user = val.to_string();
            }
            _ => return Err(format!("flag provided but not defined: {arg}")),
        }
        i += 1;
    }
    Ok(parsed)
}

fn parse_bool_flag(s: &str) -> Option<bool> {
    match s {
        "1" | "t" | "T" | "true" | "TRUE" | "True" => Some(true),
        "0" | "f" | "F" | "false" | "FALSE" | "False" => Some(false),
        _ => None,
    }
}

fn service_install(args: &[String]) -> Result<(), String> {
    let parsed = parse_install_args(args)?;
    let exec_path = current_binary()?;
    let plan = new_service_plan(&parsed.user, parsed.port)?;
    check_port_conflicts(&plan)?;
    write_service_config(&plan)?;

    let unit_path = Path::new(SYSTEM_UNIT_DIR).join(format!("{}.service", plan.unit_name));
    write_unit_file(&unit_path, &plan.unit(&exec_path), parsed.force)?;
    systemctl(&["daemon-reload"])?;
    systemctl(&["enable", "--now", &plan.unit_name])?;

    println!("installed {}", unit_path.display());
    println!(
        "config {} (bind 127.0.0.1:{}), data {}",
        plan.config_path.display(),
        plan.port,
        plan.data_dir.display()
    );
    match &plan.run_as {
        None => println!(
            "CLI note: local commands need MINICROND_DATA={SYSTEM_DATA_DIR} (or MINICROND_URL/MINICROND_TOKEN over HTTP)"
        ),
        Some(u) => println!(
            "the daemon runs as {}; run CLI commands as that user",
            u.username
        ),
    }
    Ok(())
}

fn service_uninstall(args: &[String]) -> Result<(), String> {
    let parsed = parse_uninstall_args(args)?;
    let (unit_name, config_path, data_dir) = if parsed.user.is_empty() {
        (
            SYSTEM_UNIT_NAME.to_string(),
            PathBuf::from(SYSTEM_CONFIG_PATH),
            PathBuf::from(SYSTEM_DATA_DIR),
        )
    } else {
        validate_user_name(&parsed.user)?;
        let u = lookup_user(&parsed.user)?;
        (
            format!("{SYSTEM_UNIT_NAME}@{}", u.username),
            u.home_dir.join(".minicrond").join("config.toml"),
            u.home_dir.join(".local").join("share").join("minicrond"),
        )
    };

    let unit_path = Path::new(SYSTEM_UNIT_DIR).join(format!("{unit_name}.service"));
    if fs::metadata(&unit_path).is_err() {
        return Err(format!("no unit file at {}", unit_path.display()));
    }
    systemctl(&["disable", "--now", &unit_name])
        .map_err(|e| format!("disable and stop service {unit_name} before removing unit: {e}"))?;
    fs::remove_file(&unit_path).map_err(|e| e.to_string())?;
    systemctl(&["daemon-reload"])?;

    // Best effort; the unit no longer exists, so discard systemctl's noise.
    let _ = Command::new("systemctl")
        .args(["reset-failed", &unit_name])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();

    println!("removed {}", unit_path.display());
    println!(
        "kept config {} and data {}; delete them manually to purge",
        config_path.display(),
        data_dir.display()
    );
    Ok(())
}

fn new_service_plan(user_name: &str, port: i64) -> Result<ServicePlan, String> {
    if user_name.is_empty() {
        let port = if port == 0 {
            i64::from(DEFAULT_API_PORT)
        } else {
            port
        };
        let port = validate_port(port)?;
        return Ok(ServicePlan {
            unit_name: SYSTEM_UNIT_NAME.to_string(),
            config_path: PathBuf::from(SYSTEM_CONFIG_PATH),
            data_dir: PathBuf::from(SYSTEM_DATA_DIR),
            port,
            run_as: None,
        });
    }

    validate_user_name(user_name)?;
    let u = lookup_user(user_name)?;
    if u.uid == 0 {
        return Err(
            "--user must name a non-root user; install the root daemon without --user".to_string(),
        );
    }
    if port == 0 {
        return Err(
            "--port is required for a user daemon so each daemon binds a unique TCP port"
                .to_string(),
        );
    }
    let port = validate_port(port)?;
    if u.home_dir.as_os_str().is_empty() || !u.home_dir.is_absolute() {
        return Err(format!("user {user_name:?} has no absolute home directory"));
    }
    Ok(ServicePlan {
        unit_name: format!("{SYSTEM_UNIT_NAME}@{}", u.username),
        config_path: u.home_dir.join(".minicrond").join("config.toml"),
        data_dir: u.home_dir.join(".local").join("share").join("minicrond"),
        port,
        run_as: Some(u),
    })
}

impl ServicePlan {
    /// Renders the systemd unit file for the plan.
    fn unit(&self, exec_path: &Path) -> String {
        let mut out = String::new();
        out.push_str(SERVICE_UNIT_HEADER);
        out.push_str("\n[Unit]\n");
        match &self.run_as {
            None => out.push_str("Description=minicrond job scheduler (system)\n"),
            Some(u) => {
                out.push_str(&format!(
                    "Description=minicrond job scheduler (user {})\n",
                    u.username
                ));
            }
        }
        out.push_str("After=network.target\n\n[Service]\nType=simple\n");
        if let Some(u) = &self.run_as {
            out.push_str(&format!("User={}\nGroup={}\n", u.username, u.gid));
        }
        out.push_str(&format!(
            "ExecStart={} daemon --config {} --data-dir {}\n",
            exec_path.display(),
            self.config_path.display(),
            self.data_dir.display()
        ));
        out.push_str(
            "ExecReload=/bin/kill -HUP $MAINPID\n\
             KillMode=mixed\n\
             Restart=on-failure\n\
             RestartSec=5s\n\n\
             [Install]\n\
             WantedBy=multi-user.target\n",
        );
        out
    }
}

/// Creates the default config with the planned bind port. An existing config is
/// kept as-is, provided its configured bind port matches the plan.
fn write_service_config(plan: &ServicePlan) -> Result<(), String> {
    let content = default_config_toml(plan.port);
    if let Some(run_as) = &plan.run_as {
        return write_user_service_config(plan, run_as, &content);
    }

    // Root daemon: /etc/minicrond is root-controlled, so path-based calls are fine.
    if fs::metadata(&plan.config_path).is_ok() {
        let existing = config_bind_port(&plan.config_path);
        if existing != 0 && existing != plan.port {
            return Err(format!(
                "config {} already binds port {} but {} was requested; edit or remove the config, or retry with --port {}",
                plan.config_path.display(),
                existing,
                plan.port,
                existing
            ));
        }
        println!("config {} already exists; keeping it", plan.config_path.display());
        return Ok(());
    }
    if let Some(parent) = plan.config_path.parent() {
        fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    }
    let mut f = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&plan.config_path)
        .map_err(|e| e.to_string())?;
    f.write_all(content.as_bytes()).map_err(|e| e.to_string())?;
    println!("created {}", plan.config_path.display());
    Ok(())
}

/// Installs a per-user config beneath the target user's home using
/// descriptor-relative `O_NOFOLLOW` operations.
fn write_user_service_config(
    plan: &ServicePlan,
    run_as: &UserInfo,
    content: &str,
) -> Result<(), String> {
    let (existing, created) = install_user_config(
        &run_as.home_dir,
        &plan.config_path,
        run_as.uid,
        run_as.gid,
        content,
    )?;
    if !created {
        if existing != 0 && existing != plan.port {
            return Err(format!(
                "config {} already binds port {} but {} was requested; edit or remove the config, or retry with --port {}",
                plan.config_path.display(),
                existing,
                plan.port,
                existing
            ));
        }
        println!("config {} already exists; keeping it", plan.config_path.display());
        return Ok(());
    }
    println!("created {}", plan.config_path.display());
    Ok(())
}

fn write_unit_file(path: &Path, content: &str, force: bool) -> Result<(), String> {
    if let Ok(existing) = fs::read_to_string(path) {
        if existing == content {
            println!("unit {} already up to date", path.display());
            return Ok(());
        }
        if !force {
            return Err(format!(
                "{} already exists with different content; use --force to replace it",
                path.display()
            ));
        }
    }
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    }
    let mut f = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o644)
        .open(path)
        .map_err(|e| e.to_string())?;
    f.write_all(content.as_bytes()).map_err(|e| e.to_string())?;
    Ok(())
}

/// Rejects a plan whose port is already claimed by another installed minicrond
/// daemon or by an unrelated listener on `127.0.0.1`. Reinstalling the same
/// (running) unit is allowed.
fn check_port_conflicts(plan: &ServicePlan) -> Result<(), String> {
    let claimed = installed_daemon_ports_in(Path::new(SYSTEM_UNIT_DIR), &plan.unit_name)?;
    for (unit, port) in claimed {
        if port == plan.port {
            return Err(format!(
                "port {} is already used by the {} daemon; pass a different --port",
                plan.port, unit
            ));
        }
    }
    if unit_is_active(&plan.unit_name) {
        return Ok(()); // reinstalling over our own running daemon
    }
    let ln = TcpListener::bind(("127.0.0.1", plan.port)).map_err(|_| {
        format!(
            "port {} is already in use on 127.0.0.1; pass a different --port",
            plan.port
        )
    })?;
    drop(ln);
    Ok(())
}

/// Scans installed `minicrond*.service` files in `unit_dir` and returns the API
/// port claimed by each daemon, read from the config referenced in `ExecStart`.
/// Units named `exclude_unit` are skipped.
fn installed_daemon_ports_in(
    unit_dir: &Path,
    exclude_unit: &str,
) -> Result<HashMap<String, u16>, String> {
    let mut ports = HashMap::new();
    let entries = match fs::read_dir(unit_dir) {
        Ok(rd) => rd,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(ports),
        Err(e) => return Err(e.to_string()),
    };
    for entry in entries {
        let entry = entry.map_err(|e| e.to_string())?;
        let file_name = entry.file_name();
        let Some(name_str) = file_name.to_str() else {
            continue;
        };
        if !name_str.starts_with("minicrond") || !name_str.ends_with(".service") {
            continue;
        }
        let unit = name_str.trim_end_matches(".service");
        if unit == exclude_unit {
            continue;
        }
        let Some(config_path) = unit_config_path(&entry.path()) else {
            continue;
        };
        let port = config_bind_port(&config_path);
        if port > 0 {
            ports.insert(unit.to_string(), port);
        }
    }
    Ok(ports)
}

/// Extracts the `--config` path from a managed unit's `ExecStart` line.
fn unit_config_path(unit_path: &Path) -> Option<PathBuf> {
    let content = fs::read_to_string(unit_path).ok()?;
    if !content.contains(SERVICE_UNIT_HEADER) {
        return None;
    }
    for line in content.lines() {
        let Some(value) = line.trim().strip_prefix("ExecStart=") else {
            continue;
        };
        let mut fields = value.split_whitespace();
        while let Some(field) = fields.next() {
            if field == "--config" {
                if let Some(cfg) = fields.next() {
                    return Some(PathBuf::from(cfg));
                }
            }
        }
    }
    None
}

fn bind_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r#"(?m)^\s*bind\s*=\s*"([^"]+)""#).expect("valid bind regex"))
}

fn user_name_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"^[a-zA-Z0-9_][a-zA-Z0-9_.-]*\$?$").expect("valid username regex")
    })
}

/// Reads `server.bind` from a config file and returns its port (`0` when the
/// file is missing, unsafe, oversized, or has no usable bind).
fn config_bind_port(config_path: &Path) -> u16 {
    read_config_bind_port(config_path)
}

fn validate_user_name(name: &str) -> Result<(), String> {
    if !user_name_regex().is_match(name) {
        return Err(format!("invalid user name {name:?}"));
    }
    Ok(())
}

fn validate_port(port: i64) -> Result<u16, String> {
    if !(1..=65535).contains(&port) {
        return Err(format!("port {port} is out of range (1-65535)"));
    }
    Ok(port as u16)
}

fn systemctl(args: &[&str]) -> Result<(), String> {
    let status = Command::new("systemctl")
        .args(args)
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .status()
        .map_err(|e| format!("systemctl {}: {e}", args.join(" ")))?;
    if !status.success() {
        return Err(format!("systemctl {}: exit status {status}", args.join(" ")));
    }
    Ok(())
}

fn unit_is_active(unit_name: &str) -> bool {
    match Command::new("systemctl")
        .args(["is-active", unit_name])
        .output()
    {
        Ok(out) => {
            out.status.success()
                && String::from_utf8_lossy(&out.stdout)
                    .trim()
                    .eq_ignore_ascii_case("active")
        }
        Err(_) => false,
    }
}

fn current_binary() -> Result<PathBuf, String> {
    let path = std::env::current_exe().map_err(|e| e.to_string())?;
    let path = fs::canonicalize(&path).unwrap_or(path);
    if path.is_absolute() {
        Ok(path)
    } else {
        std::env::current_dir()
            .map(|cwd| cwd.join(path))
            .map_err(|e| e.to_string())
    }
}

fn lookup_user(name: &str) -> Result<UserInfo, String> {
    let c_name = CString::new(name).map_err(|_| format!("invalid user name {name:?}"))?;
    let init_size = unsafe { libc::sysconf(libc::_SC_GETPW_R_SIZE_MAX) };
    let mut buf_len = if init_size > 0 {
        init_size as usize
    } else {
        16384
    };
    let mut buf = vec![0u8; buf_len];

    loop {
        let mut pwd: libc::passwd = unsafe { std::mem::zeroed() };
        let mut result: *mut libc::passwd = std::ptr::null_mut();
        let rc = unsafe {
            libc::getpwnam_r(
                c_name.as_ptr(),
                &mut pwd,
                buf.as_mut_ptr() as *mut libc::c_char,
                buf.len(),
                &mut result,
            )
        };
        if rc == libc::ERANGE {
            buf_len = buf_len.saturating_mul(2).min(1 << 20);
            if buf_len == buf.len() {
                return Err(format!("unknown user {name:?}"));
            }
            buf.resize(buf_len, 0);
            continue;
        }
        if rc != 0 || result.is_null() {
            return Err(format!("unknown user {name:?}"));
        }
        let username = unsafe { CStr::from_ptr(pwd.pw_name) }
            .to_string_lossy()
            .into_owned();
        let home_dir = PathBuf::from(OsStr::from_bytes(
            unsafe { CStr::from_ptr(pwd.pw_dir) }.to_bytes(),
        ));
        return Ok(UserInfo {
            username,
            uid: pwd.pw_uid,
            gid: pwd.pw_gid,
            home_dir,
        });
    }
}

// ============================================================================
// Safe descriptor-relative filesystem helpers (ported from service_fs.go)
// ============================================================================

#[cfg(test)]
thread_local! {
    static SERVICE_FS_HOOK: std::cell::RefCell<Option<Box<dyn FnMut(&str)>>> =
        const { std::cell::RefCell::new(None) };
}

#[inline]
fn fs_hook(_stage: &str) {
    #[cfg(test)]
    SERVICE_FS_HOOK.with(|cell| {
        if let Some(hook) = cell.borrow_mut().as_mut() {
            hook(_stage);
        }
    });
}

fn retry_eintr<T, F>(mut f: F) -> io::Result<T>
where
    F: FnMut() -> io::Result<T>,
{
    loop {
        match f() {
            Err(e) if e.raw_os_error() == Some(libc::EINTR) => continue,
            other => return other,
        }
    }
}

fn os_to_cstring(s: &OsStr) -> Result<CString, String> {
    CString::new(s.as_bytes())
        .map_err(|_| format!("path contains NUL byte: {}", Path::new(s).display()))
}

fn openat(
    dirfd: RawFd,
    name: &CStr,
    flags: libc::c_int,
    mode: libc::mode_t,
) -> io::Result<OwnedFd> {
    let fd = retry_eintr(|| {
        let rc = unsafe { libc::openat(dirfd, name.as_ptr(), flags | libc::O_CLOEXEC, mode) };
        if rc < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(rc)
        }
    })?;
    // SAFETY: `openat` returned a valid newly opened file descriptor owned by us.
    Ok(unsafe { std::os::fd::FromRawFd::from_raw_fd(fd) })
}

fn fstat(fd: RawFd) -> io::Result<libc::stat> {
    retry_eintr(|| {
        let mut st: libc::stat = unsafe { std::mem::zeroed() };
        if unsafe { libc::fstat(fd, &mut st) } < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(st)
        }
    })
}

/// Converts the errno produced by `O_NOFOLLOW` on a symlink (`ELOOP`, or
/// `ENOTDIR` together with `O_DIRECTORY`) into an explicit refusal.
fn no_follow_error(path: &Path, err: io::Error) -> String {
    match err.raw_os_error() {
        Some(libc::ELOOP) | Some(libc::ENOTDIR) => format!(
            "refusing {}: it is a symlink or not a directory/regular file",
            path.display()
        ),
        _ => format!("open {}: {err}", path.display()),
    }
}

/// Opens the user's home directory as the trust anchor. The path itself comes
/// from the system user database so it may traverse administrator-made symlinks;
/// everything below it may not. The home must belong to `uid` or `root`.
fn open_home_dir(home: &Path, uid: u32) -> Result<OwnedFd, String> {
    let c_home = os_to_cstring(home.as_os_str())?;
    let fd = openat(
        libc::AT_FDCWD,
        &c_home,
        libc::O_RDONLY | libc::O_DIRECTORY,
        0,
    )
    .map_err(|e| format!("open home directory {}: {e}", home.display()))?;

    let st = fstat(fd.as_raw_fd())
        .map_err(|e| format!("stat home directory {}: {e}", home.display()))?;
    if st.st_uid != uid && st.st_uid != 0 {
        return Err(format!(
            "home directory {} is owned by uid {}, expected {} or root",
            home.display(),
            st.st_uid,
            uid
        ));
    }
    Ok(fd)
}

/// Opens (creating if missing) the directory `name` below `parent` without
/// following symlinks. An existing directory must be owned by `uid` and is
/// never chowned. A newly created empty private directory is chowned to
/// `uid:gid` through its open descriptor.
fn open_user_dir(
    parent: RawFd,
    name: &OsStr,
    display: &Path,
    uid: u32,
    gid: u32,
) -> Result<OwnedFd, String> {
    const FLAGS: libc::c_int = libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW;
    let c_name = os_to_cstring(name)?;
    let mut created = false;

    let fd = match openat(parent, &c_name, FLAGS, 0) {
        Ok(fd) => fd,
        Err(e) if e.raw_os_error() == Some(libc::ENOENT) => {
            let mk_res = retry_eintr(|| {
                if unsafe { libc::mkdirat(parent, c_name.as_ptr(), 0o700) } < 0 {
                    Err(io::Error::last_os_error())
                } else {
                    Ok(())
                }
            });
            match mk_res {
                Ok(()) => created = true,
                Err(e) if e.raw_os_error() == Some(libc::EEXIST) => created = false,
                Err(e) => return Err(format!("create directory {}: {e}", display.display())),
            }
            openat(parent, &c_name, FLAGS, 0).map_err(|e| no_follow_error(display, e))?
        }
        Err(e) => return Err(no_follow_error(display, e)),
    };

    let st = fstat(fd.as_raw_fd()).map_err(|e| format!("stat {}: {e}", display.display()))?;
    if (st.st_mode & libc::S_IFMT) != libc::S_IFDIR {
        return Err(format!("refusing {}: not a directory", display.display()));
    }

    if !created {
        if st.st_uid != uid {
            return Err(format!(
                "refusing {}: owned by uid {}, expected {}",
                display.display(),
                st.st_uid,
                uid
            ));
        }
        return Ok(fd);
    }

    // We made this directory a moment ago; if the name was swapped for some
    // other directory in between, it will not be ours, 0700 and empty.
    if st.st_uid != unsafe { libc::geteuid() } || (st.st_mode & 0o7077) != 0 {
        return Err(format!(
            "refusing {}: directory changed while it was being created",
            display.display()
        ));
    }

    match dir_is_empty(fd.as_raw_fd()) {
        Ok(true) => {}
        Ok(false) => {
            return Err(format!(
                "refusing {}: directory changed while it was being created",
                display.display()
            ));
        }
        Err(e) => return Err(format!("inspect {}: {e}", display.display())),
    }

    retry_eintr(|| {
        if unsafe { libc::fchmod(fd.as_raw_fd(), 0o700) } < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    })
    .map_err(|e| format!("chmod {}: {e}", display.display()))?;

    retry_eintr(|| {
        if unsafe { libc::fchown(fd.as_raw_fd(), uid, gid) } < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    })
    .map_err(|e| format!("chown {}: {e}", display.display()))?;

    Ok(fd)
}

fn dir_is_empty(fd: RawFd) -> io::Result<bool> {
    let dup = unsafe { libc::fcntl(fd, libc::F_DUPFD_CLOEXEC, 0) };
    if dup < 0 {
        return Err(io::Error::last_os_error());
    }
    let dir = unsafe { libc::fdopendir(dup) };
    if dir.is_null() {
        let err = io::Error::last_os_error();
        unsafe {
            libc::close(dup);
        }
        return Err(err);
    }

    unsafe {
        libc::rewinddir(dir);
    }

    let mut is_empty = true;
    let mut read_err: Option<io::Error> = None;
    loop {
        // Clear errno before readdir to distinguish EOF from errors.
        unsafe {
            *libc::__errno_location() = 0;
        }
        let entry = unsafe { libc::readdir(dir) };
        if entry.is_null() {
            let err = io::Error::last_os_error();
            if err.raw_os_error() != Some(0) {
                read_err = Some(err);
            }
            break;
        }
        let name = unsafe { CStr::from_ptr((*entry).d_name.as_ptr()) };
        if name.to_bytes() != b"." && name.to_bytes() != b".." {
            is_empty = false;
            break;
        }
    }

    unsafe {
        libc::closedir(dir); // also closes `dup`
    }

    if let Some(err) = read_err {
        return Err(err);
    }
    Ok(is_empty)
}

fn clean_lexical(path: &Path) -> PathBuf {
    let mut is_abs = false;
    let mut stack: Vec<&OsStr> = Vec::new();
    for comp in path.components() {
        match comp {
            Component::RootDir => {
                is_abs = true;
                stack.clear();
            }
            Component::CurDir => {}
            Component::ParentDir => {
                if let Some(last) = stack.last() {
                    if *last != OsStr::new("..") {
                        stack.pop();
                        continue;
                    }
                }
                if !is_abs {
                    stack.push(OsStr::new(".."));
                }
            }
            Component::Normal(p) => stack.push(p),
            Component::Prefix(_) => {}
        }
    }
    let mut out = PathBuf::new();
    if is_abs {
        out.push(Component::RootDir.as_os_str());
    }
    for p in stack {
        out.push(p);
    }
    out
}

/// Creates the user's config at `config_path` (which must lie lexically inside
/// `home`) with `content`, unless one already exists. Returns `(existing_port,
/// created)`. Nothing outside the opened directory chain is created, written,
/// or chowned.
fn install_user_config(
    home: &Path,
    config_path: &Path,
    uid: u32,
    gid: u32,
    content: &str,
) -> Result<(u16, bool), String> {
    let clean_home = clean_lexical(home);
    let clean_cfg = clean_lexical(config_path);
    let outside_err = || {
        format!(
            "config path {} is not inside home directory {}",
            config_path.display(),
            home.display()
        )
    };
    let rel = clean_cfg.strip_prefix(&clean_home).map_err(|_| outside_err())?;
    let parts: Vec<OsString> = rel
        .components()
        .map(|c| match c {
            Component::Normal(s) => Ok(s.to_os_string()),
            _ => Err(outside_err()),
        })
        .collect::<Result<Vec<_>, _>>()?;
    if parts.is_empty() {
        return Err(outside_err());
    }

    let mut dirfd = open_home_dir(home, uid)?;
    let mut display = home.to_path_buf();
    for part in &parts[..parts.len() - 1] {
        display.push(part);
        let next = open_user_dir(dirfd.as_raw_fd(), part, &display, uid, gid)?;
        dirfd = next;
    }

    let name = &parts[parts.len() - 1];
    let c_name = os_to_cstring(name)?;

    fs_hook("before-open-config");
    match openat(
        dirfd.as_raw_fd(),
        &c_name,
        libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_NONBLOCK,
        0,
    ) {
        Ok(fd) => {
            let port = read_existing_config_port(fd, config_path, uid)?;
            return Ok((port, false));
        }
        Err(e) if e.raw_os_error() != Some(libc::ENOENT) => {
            return Err(no_follow_error(config_path, e));
        }
        Err(_) => {}
    }

    fs_hook("before-create-config");
    let fd = match openat(
        dirfd.as_raw_fd(),
        &c_name,
        libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL | libc::O_NOFOLLOW,
        0o600,
    ) {
        Ok(fd) => fd,
        Err(e) if e.raw_os_error() == Some(libc::EEXIST) => {
            return Err(format!(
                "{} appeared while installing; retry",
                config_path.display()
            ));
        }
        Err(e) => return Err(format!("create {}: {e}", config_path.display())),
    };

    let raw_fd = fd.as_raw_fd();
    let mut file = File::from(fd);

    if let Err(e) = file.write_all(content.as_bytes()) {
        drop(file);
        unsafe {
            libc::unlinkat(dirfd.as_raw_fd(), c_name.as_ptr(), 0);
        }
        return Err(format!("write {}: {e}", config_path.display()));
    }

    if let Err(e) = retry_eintr(|| {
        if unsafe { libc::fchown(raw_fd, uid, gid) } < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    }) {
        drop(file);
        unsafe {
            libc::unlinkat(dirfd.as_raw_fd(), c_name.as_ptr(), 0);
        }
        return Err(format!("chown {}: {e}", config_path.display()));
    }

    // Explicitly check close(2) errors matching Go's `f.Close()`.
    let close_fd = file.into_raw_fd();
    if unsafe { libc::close(close_fd) } < 0 {
        let err = io::Error::last_os_error();
        unsafe {
            libc::unlinkat(dirfd.as_raw_fd(), c_name.as_ptr(), 0);
        }
        return Err(format!("close {}: {err}", config_path.display()));
    }

    Ok((0, true))
}

/// Validates an already-open existing config (regular file owned by `uid`) and
/// returns its bind port. Takes ownership of `fd`.
fn read_existing_config_port(fd: OwnedFd, path: &Path, uid: u32) -> Result<u16, String> {
    let st = fstat(fd.as_raw_fd()).map_err(|e| format!("stat {}: {e}", path.display()))?;
    if (st.st_mode & libc::S_IFMT) != libc::S_IFREG {
        return Err(format!("refusing {}: not a regular file", path.display()));
    }
    if st.st_uid != uid {
        return Err(format!(
            "refusing {}: owned by uid {}, expected {}",
            path.display(),
            st.st_uid,
            uid
        ));
    }
    let file = File::from(fd);
    let mut buf = Vec::new();
    file.take(MAX_SERVICE_CONFIG_READ as u64)
        .read_to_end(&mut buf)
        .map_err(|e| format!("read {}: {e}", path.display()))?;
    Ok(bind_port_from_content(&buf))
}

/// Opens `config_path` without following symlinks or blocking on FIFOs,
/// verifies it is a regular file within [`MAX_SERVICE_CONFIG_READ`], and
/// returns its configured bind port (`0` when missing, rejected, or unusable).
fn read_config_bind_port(config_path: &Path) -> u16 {
    let Ok(c_path) = os_to_cstring(config_path.as_os_str()) else {
        return 0;
    };
    let Ok(fd) = openat(
        libc::AT_FDCWD,
        &c_path,
        libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_NONBLOCK,
        0,
    ) else {
        return 0;
    };
    let Ok(st) = fstat(fd.as_raw_fd()) else {
        return 0;
    };
    if (st.st_mode & libc::S_IFMT) != libc::S_IFREG
        || st.st_size < 0
        || (st.st_size as usize) > MAX_SERVICE_CONFIG_READ
    {
        return 0;
    }
    let file = File::from(fd);
    let mut buf = Vec::new();
    if file
        .take((MAX_SERVICE_CONFIG_READ + 1) as u64)
        .read_to_end(&mut buf)
        .is_err()
        || buf.len() > MAX_SERVICE_CONFIG_READ
    {
        return 0;
    }
    bind_port_from_content(&buf)
}

fn bind_port_from_content(bytes: &[u8]) -> u16 {
    let text = String::from_utf8_lossy(bytes);
    let Some(caps) = bind_regex().captures(&text) else {
        return 0;
    };
    let Some(addr) = caps.get(1).map(|m| m.as_str()) else {
        return 0;
    };
    let Some((_, port_str)) = split_host_port(addr) else {
        return 0;
    };
    port_str.parse::<u16>().unwrap_or(0)
}

/// Splits `host:port` or `[ipv6]:port` identically to Go's `net.SplitHostPort`.
fn split_host_port(addr: &str) -> Option<(&str, &str)> {
    if let Some(rest) = addr.strip_prefix('[') {
        let (host, after) = rest.split_once(']')?;
        let port = after.strip_prefix(':')?;
        if port.contains(':') || port.contains('[') || port.contains(']') {
            return None;
        }
        Some((host, port))
    } else {
        let (host, port) = addr.rsplit_once(':')?;
        if host.contains(':') || host.contains('[') || host.contains(']') {
            return None;
        }
        if port.contains('[') || port.contains(']') {
            return None;
        }
        Some((host, port))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::{symlink, MetadataExt, PermissionsExt};
    use tempfile::TempDir;

    fn current_user() -> UserInfo {
        let uid = unsafe { libc::geteuid() };
        let init_size = unsafe { libc::sysconf(libc::_SC_GETPW_R_SIZE_MAX) };
        let mut buf_len = if init_size > 0 {
            init_size as usize
        } else {
            16384
        };
        let mut buf = vec![0u8; buf_len];
        loop {
            let mut pwd: libc::passwd = unsafe { std::mem::zeroed() };
            let mut result: *mut libc::passwd = std::ptr::null_mut();
            let rc = unsafe {
                libc::getpwuid_r(
                    uid,
                    &mut pwd,
                    buf.as_mut_ptr() as *mut libc::c_char,
                    buf.len(),
                    &mut result,
                )
            };
            if rc == libc::ERANGE {
                buf_len *= 2;
                buf.resize(buf_len, 0);
                continue;
            }
            assert!(rc == 0 && !result.is_null(), "getpwuid_r failed for {uid}");
            let username = unsafe { CStr::from_ptr(pwd.pw_name) }
                .to_string_lossy()
                .into_owned();
            let home_dir = PathBuf::from(OsStr::from_bytes(
                unsafe { CStr::from_ptr(pwd.pw_dir) }.to_bytes(),
            ));
            return UserInfo {
                username,
                uid: pwd.pw_uid,
                gid: pwd.pw_gid,
                home_dir,
            };
        }
    }

    fn user_plan(port: u16) -> (ServicePlan, TempDir) {
        let tmp = TempDir::new().expect("tempdir");
        let mut u = current_user();
        u.home_dir = tmp.path().to_path_buf();
        let plan = ServicePlan {
            unit_name: format!("minicrond@{}", u.username),
            config_path: tmp.path().join(".minicrond").join("config.toml"),
            data_dir: tmp.path().join(".local").join("share").join("minicrond"),
            port,
            run_as: Some(u),
        };
        (plan, tmp)
    }

    struct HookGuard;

    impl Drop for HookGuard {
        fn drop(&mut self) {
            SERVICE_FS_HOOK.with(|cell| {
                *cell.borrow_mut() = None;
            });
        }
    }

    fn set_service_hook<F: FnMut(&str) + 'static>(hook: F) -> HookGuard {
        SERVICE_FS_HOOK.with(|cell| {
            *cell.borrow_mut() = Some(Box::new(hook));
        });
        HookGuard
    }

    #[derive(Debug, PartialEq, Eq)]
    struct DirState {
        mode: u32,
        uid: u32,
        gid: u32,
        n: usize,
    }

    fn snapshot_dir(dir: &Path) -> DirState {
        let meta = fs::symlink_metadata(dir).expect("lstat");
        let n = fs::read_dir(dir).expect("readdir").count();
        DirState {
            mode: meta.mode(),
            uid: meta.uid(),
            gid: meta.gid(),
            n,
        }
    }

    #[test]
    fn default_config_toml_uses_bind() {
        let got = default_config_toml(7500);
        assert!(
            got.contains("bind = \"127.0.0.1:7500\""),
            "bind not rendered: {got}"
        );
        for want in [
            "tcp_enabled = true",
            "unix_socket = true",
            "[scheduler]",
            "timezone = \"UTC\"",
            "max_concurrent_runs = 32",
            "[logs]",
            "backend = \"file\"",
            "worker_flush_interval = 15 # minutes",
            "db_prune_at = \"03:30\"",
            "db_keep_for = 30 # days",
        ] {
            assert!(got.contains(want), "template missing {want:?}");
        }
    }

    #[test]
    fn new_service_plan_system_defaults() {
        let plan = new_service_plan("", 0).expect("system plan");
        assert_eq!(plan.unit_name, "minicrond");
        assert_eq!(plan.config_path, PathBuf::from(SYSTEM_CONFIG_PATH));
        assert_eq!(plan.data_dir, PathBuf::from(SYSTEM_DATA_DIR));
        assert_eq!(plan.port, DEFAULT_API_PORT);
        assert!(plan.run_as.is_none());
    }

    #[test]
    fn new_service_plan_port_validation() {
        assert!(new_service_plan("", 0).is_ok());
        let err = new_service_plan("", 70000).unwrap_err();
        assert!(err.contains("out of range"), "got: {err}");
        let err = new_service_plan("", -1).unwrap_err();
        assert!(err.contains("out of range"), "got: {err}");
    }

    #[test]
    fn new_service_plan_user_rules() {
        let err = new_service_plan("definitely-not-a-user-xyz", 7500).unwrap_err();
        assert!(err.contains("unknown user"), "got: {err}");

        let err = new_service_plan("root", 7500).unwrap_err();
        assert!(err.contains("non-root"), "got: {err}");

        let me = current_user();
        if me.uid != 0 {
            let err = new_service_plan(&me.username, 0).unwrap_err();
            assert!(err.contains("--port is required"), "got: {err}");
        }

        assert!(validate_user_name("bad name!").is_err());
        assert!(validate_user_name("-leadingdash").is_err());
        assert!(validate_user_name("alice").is_ok());
        assert!(validate_user_name("_svc.user-1$").is_ok());
    }

    #[test]
    fn unit_content_system_and_user() {
        let system = ServicePlan {
            unit_name: "minicrond".to_string(),
            config_path: PathBuf::from("/etc/minicrond/config.toml"),
            data_dir: PathBuf::from("/var/lib/minicrond"),
            port: 7423,
            run_as: None,
        };
        let got = system.unit(Path::new("/usr/local/bin/minicrond"));
        for want in [
            SERVICE_UNIT_HEADER,
            "Description=minicrond job scheduler (system)",
            "ExecStart=/usr/local/bin/minicrond daemon --config /etc/minicrond/config.toml --data-dir /var/lib/minicrond",
            "ExecReload=/bin/kill -HUP $MAINPID",
            "KillMode=mixed",
            "Restart=on-failure",
            "RestartSec=5s",
            "WantedBy=multi-user.target",
        ] {
            assert!(got.contains(want), "system unit missing {want:?}:\n{got}");
        }
        assert!(
            !got.contains("User="),
            "system unit must not pin a user:\n{got}"
        );

        let as_user = ServicePlan {
            unit_name: "minicrond@alice".to_string(),
            config_path: PathBuf::from("/home/alice/.minicrond/config.toml"),
            data_dir: PathBuf::from("/home/alice/.local/share/minicrond"),
            port: 7500,
            run_as: Some(UserInfo {
                username: "alice".to_string(),
                uid: 1000,
                gid: 1000,
                home_dir: PathBuf::from("/home/alice"),
            }),
        };
        let got = as_user.unit(Path::new("/usr/local/bin/minicrond"));
        for want in [
            SERVICE_UNIT_HEADER,
            "Description=minicrond job scheduler (user alice)",
            "User=alice",
            "Group=1000",
            "ExecStart=/usr/local/bin/minicrond daemon --config /home/alice/.minicrond/config.toml --data-dir /home/alice/.local/share/minicrond",
            "ExecReload=/bin/kill -HUP $MAINPID",
            "KillMode=mixed",
        ] {
            assert!(got.contains(want), "user unit missing {want:?}:\n{got}");
        }
    }

    #[test]
    fn write_unit_file_force_guard() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("minicrond.service");
        write_unit_file(&path, "v1\n", false).unwrap();
        assert_eq!(fs::read_to_string(&path).unwrap(), "v1\n");

        // Same content without --force succeeds.
        write_unit_file(&path, "v1\n", false).unwrap();

        // Different content without --force fails.
        let err = write_unit_file(&path, "v2\n", false).unwrap_err();
        assert!(err.contains("--force"), "got: {err}");
        assert_eq!(fs::read_to_string(&path).unwrap(), "v1\n");

        // Different content with --force replaces it.
        write_unit_file(&path, "v2\n", true).unwrap();
        assert_eq!(fs::read_to_string(&path).unwrap(), "v2\n");
    }

    #[test]
    fn config_bind_port_and_unsafe_inputs() {
        let dir = TempDir::new().unwrap();
        let valid = dir.path().join("valid.toml");
        fs::write(&valid, default_config_toml(7555)).unwrap();
        assert_eq!(config_bind_port(&valid), 7555);

        let ipv6 = dir.path().join("ipv6.toml");
        fs::write(&ipv6, "[server]\nbind = \"[::1]:7556\"\n").unwrap();
        assert_eq!(config_bind_port(&ipv6), 7556);

        assert_eq!(config_bind_port(&dir.path().join("missing.toml")), 0);

        let link = dir.path().join("link.toml");
        symlink(&valid, &link).unwrap();
        assert_eq!(config_bind_port(&link), 0);

        let fifo = dir.path().join("fifo.toml");
        let c_fifo = os_to_cstring(fifo.as_os_str()).unwrap();
        assert_eq!(unsafe { libc::mkfifo(c_fifo.as_ptr(), 0o600) }, 0);
        assert_eq!(config_bind_port(&fifo), 0);

        let oversized = dir.path().join("oversized.toml");
        let mut buf = Vec::from(&b"[server]\nbind = \"127.0.0.1:7511\"\n# "[..]);
        buf.extend(std::iter::repeat_n(b'a', MAX_SERVICE_CONFIG_READ));
        fs::write(&oversized, buf).unwrap();
        assert_eq!(config_bind_port(&oversized), 0);
    }

    #[test]
    fn unit_config_path_and_installed_daemon_ports() {
        let dir = TempDir::new().unwrap();
        let cfg_alice = dir.path().join("alice.toml");
        fs::write(&cfg_alice, default_config_toml(7500)).unwrap();

        let unit_alice = dir.path().join("minicrond@alice.service");
        let plan_alice = ServicePlan {
            unit_name: "minicrond@alice".to_string(),
            config_path: cfg_alice.clone(),
            data_dir: dir.path().join("data-alice"),
            port: 7500,
            run_as: Some(UserInfo {
                username: "alice".to_string(),
                uid: 1000,
                gid: 1000,
                home_dir: dir.path().to_path_buf(),
            }),
        };
        fs::write(
            &unit_alice,
            plan_alice.unit(Path::new("/usr/local/bin/minicrond")),
        )
        .unwrap();

        assert_eq!(unit_config_path(&unit_alice), Some(cfg_alice));

        // Unmanaged unit must be ignored.
        let unmanaged = dir.path().join("minicrond@bob.service");
        fs::write(
            &unmanaged,
            "[Service]\nExecStart=/bin/minicrond daemon --config /x\n",
        )
        .unwrap();
        assert_eq!(unit_config_path(&unmanaged), None);

        let ports = installed_daemon_ports_in(dir.path(), "minicrond").unwrap();
        assert_eq!(ports.get("minicrond@alice"), Some(&7500));
        assert!(!ports.contains_key("minicrond@bob"));

        let excluded = installed_daemon_ports_in(dir.path(), "minicrond@alice").unwrap();
        assert!(excluded.is_empty());
    }

    #[test]
    fn write_user_service_config_creates_private_dir_and_file() {
        let (plan, _tmp) = user_plan(7501);
        write_service_config(&plan).unwrap();

        let dir_meta = fs::symlink_metadata(plan.config_path.parent().unwrap()).unwrap();
        assert!(dir_meta.is_dir());
        assert_eq!(dir_meta.permissions().mode() & 0o777, 0o700);

        let file_meta = fs::symlink_metadata(&plan.config_path).unwrap();
        assert!(file_meta.file_type().is_file());
        assert_eq!(file_meta.permissions().mode() & 0o777, 0o600);

        assert_eq!(config_bind_port(&plan.config_path), 7501);
    }

    #[test]
    fn write_user_service_config_keeps_existing_and_checks_port() {
        let (plan, _tmp) = user_plan(7502);
        write_service_config(&plan).unwrap();
        write_service_config(&plan).unwrap();

        let mut other = plan.clone();
        other.port = 7599;
        let err = write_service_config(&other).unwrap_err();
        assert!(err.contains("already binds port 7502"), "got: {err}");
    }

    #[test]
    fn write_user_service_config_allows_admin_symlinked_home() {
        let (mut plan, tmp) = user_plan(7503);
        let link_dir = TempDir::new().unwrap();
        let link = link_dir.path().join("homelink");
        symlink(tmp.path(), &link).unwrap();

        plan.run_as.as_mut().unwrap().home_dir = link.clone();
        plan.config_path = link.join(".minicrond").join("config.toml");

        write_service_config(&plan).unwrap();
        assert!(tmp.path().join(".minicrond").join("config.toml").is_file());
    }

    #[test]
    fn write_user_service_config_rejects_symlinked_config_dir() {
        let (plan, tmp) = user_plan(7504);
        let target = TempDir::new().unwrap();
        fs::set_permissions(target.path(), fs::Permissions::from_mode(0o750)).unwrap();
        let before = snapshot_dir(target.path());

        symlink(target.path(), tmp.path().join(".minicrond")).unwrap();

        let err = write_service_config(&plan).unwrap_err();
        assert!(err.contains("refusing"), "got: {err}");
        assert_eq!(snapshot_dir(target.path()), before);
    }

    #[test]
    fn write_user_service_config_rejects_symlinked_config_file() {
        let (plan, _tmp) = user_plan(7505);
        fs::create_dir(plan.config_path.parent().unwrap()).unwrap();
        fs::set_permissions(
            plan.config_path.parent().unwrap(),
            fs::Permissions::from_mode(0o700),
        )
        .unwrap();

        let victim_dir = TempDir::new().unwrap();
        let victim = victim_dir.path().join("victim");
        fs::write(&victim, "keep").unwrap();
        fs::set_permissions(&victim, fs::Permissions::from_mode(0o640)).unwrap();
        symlink(&victim, &plan.config_path).unwrap();

        let err = write_service_config(&plan).unwrap_err();
        assert!(err.contains("refusing"), "got: {err}");

        // Dangling link must not be followed on creation either.
        let missing = victim_dir.path().join("missing");
        fs::remove_file(&plan.config_path).unwrap();
        symlink(&missing, &plan.config_path).unwrap();
        assert!(write_service_config(&plan).is_err());
        assert!(fs::symlink_metadata(&missing).is_err());

        assert_eq!(fs::read_to_string(&victim).unwrap(), "keep");
        assert_eq!(
            fs::metadata(&victim).unwrap().permissions().mode() & 0o777,
            0o640
        );
    }

    #[test]
    fn write_user_service_config_rejects_non_directory_config_dir() {
        let (plan, tmp) = user_plan(7506);
        fs::write(tmp.path().join(".minicrond"), b"").unwrap();
        assert!(write_service_config(&plan).is_err());
    }

    #[test]
    fn write_user_service_config_rejects_wrong_owner() {
        let (plan, tmp) = user_plan(7512);
        let dir = tmp.path().join(".minicrond");
        fs::create_dir(&dir).unwrap();
        let u = plan.run_as.as_ref().unwrap();
        let wrong_uid = u.uid.wrapping_add(1);

        // Existing dir owned by current user fails when expected uid differs.
        let err = install_user_config(
            tmp.path(),
            &plan.config_path,
            wrong_uid,
            u.gid,
            &default_config_toml(7512),
        )
        .unwrap_err();
        assert!(
            err.contains("owned by uid"),
            "expected wrong-owner refusal, got: {err}"
        );

        // Existing config file owned by current user fails when read with mismatched uid.
        let cfg = dir.join("config.toml");
        fs::write(&cfg, default_config_toml(7512)).unwrap();
        let c_cfg = os_to_cstring(cfg.as_os_str()).unwrap();
        let fd = openat(
            libc::AT_FDCWD,
            &c_cfg,
            libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_NONBLOCK,
            0,
        )
        .unwrap();
        let err = read_existing_config_port(fd, &cfg, wrong_uid).unwrap_err();
        assert!(err.contains("owned by uid"), "got: {err}");
    }

    #[test]
    fn write_user_service_config_dir_replaced_by_race() {
        let (plan, tmp) = user_plan(7507);
        let target = TempDir::new().unwrap();
        let before = snapshot_dir(target.path());
        let home = tmp.path().to_path_buf();
        let target_path = target.path().to_path_buf();
        let moved = home.join(".minicrond.moved");
        let moved_clone = moved.clone();

        let _guard = set_service_hook(move |stage| {
            if stage != "before-open-config" {
                return;
            }
            fs::rename(home.join(".minicrond"), &moved_clone).unwrap();
            symlink(&target_path, home.join(".minicrond")).unwrap();
        });

        write_service_config(&plan).unwrap();
        assert_eq!(snapshot_dir(target.path()), before);
        assert!(moved.join("config.toml").is_file());
    }

    #[test]
    fn write_user_service_config_file_replaced_by_race() {
        let (plan, _tmp) = user_plan(7508);
        let victim_dir = TempDir::new().unwrap();
        let victim = victim_dir.path().join("victim");
        let victim_clone = victim.clone();
        let cfg_path = plan.config_path.clone();

        let _guard = set_service_hook(move |stage| {
            if stage != "before-create-config" {
                return;
            }
            symlink(&victim_clone, &cfg_path).unwrap();
        });

        assert!(write_service_config(&plan).is_err());
        assert!(fs::symlink_metadata(&victim).is_err());
    }

    #[test]
    fn write_user_service_config_rejects_path_outside_home() {
        let (mut plan, _tmp) = user_plan(7509);
        let elsewhere = TempDir::new().unwrap();
        plan.config_path = elsewhere.path().join("elsewhere").join("config.toml");
        let err = write_service_config(&plan).unwrap_err();
        assert!(err.contains("not inside home"), "got: {err}");
    }

    #[test]
    fn flag_parsing_install_and_uninstall() {
        let args: Vec<String> = ["--user", "alice", "--port=7500", "--force"]
            .into_iter()
            .map(String::from)
            .collect();
        assert_eq!(
            parse_install_args(&args).unwrap(),
            InstallArgs {
                user: "alice".to_string(),
                port: 7500,
                force: true,
            }
        );

        let args_false: Vec<String> = ["-user=bob", "-port", "7600", "--force=false"]
            .into_iter()
            .map(String::from)
            .collect();
        assert_eq!(
            parse_install_args(&args_false).unwrap(),
            InstallArgs {
                user: "bob".to_string(),
                port: 7600,
                force: false,
            }
        );

        assert!(parse_install_args(&["--unknown".to_string()]).is_err());
        assert!(parse_install_args(&["extra".to_string()]).is_err());
        assert!(parse_install_args(&["--port".to_string()]).is_err());

        assert_eq!(
            parse_uninstall_args(&["--user".to_string(), "alice".to_string()]).unwrap(),
            UninstallArgs {
                user: "alice".to_string(),
            }
        );
        assert!(parse_uninstall_args(&["--force".to_string()]).is_err());
    }

    #[test]
    fn run_service_requires_args_and_root() {
        let err = run_service(&[]).unwrap_err();
        assert!(err.contains("usage:"), "got: {err}");

        if unsafe { libc::geteuid() } != 0 {
            let err = run_service(&["install".to_string()]).unwrap_err();
            assert!(err.contains("must be run as root"), "got: {err}");
        }
    }
}
