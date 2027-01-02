//! Command-line interface, HTTP/Unix-socket API client, and subcommand dispatch.
//!
//! Ported from Go's `cmd/minicrond/main.go` and `cmd/minicrond/workers.go`.

pub mod crontab;
pub mod pid1;
pub mod service;

use std::fmt;
use std::fs::{self, DirBuilder, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use base64::Engine as _;
use parking_lot::Mutex;
use serde::de::DeserializeOwned;
use serde::Deserialize;

use crate::api::assets;
use crate::config::Config;
use crate::logstore;
use crate::model;
use crate::profile::Profile;

/// Default CLI HTTP timeout (matches Go's `5 * time.Minute`).
const DEFAULT_HTTP_TIMEOUT: Duration = Duration::from_secs(5 * 60);

/// Healthcheck probe timeout (matches Go's `3 * time.Second`).
const HEALTHCHECK_TIMEOUT: Duration = Duration::from_secs(3);

/// Pause between follow polls and `--wait` polls (1–3 s display lag per ADR-8).
const FOLLOW_POLL_INTERVAL: Duration = Duration::from_secs(2);

/// Maximum error response body bytes read before truncating.
const MAX_ERROR_BODY_BYTES: u64 = 64 << 10;

/// Maximum unread response bytes drained on close so a keep-alive connection
/// can be reused.
const MAX_DRAIN_BYTES: u64 = 64 << 10;

/// Maximum single HTTP header / status line length accepted over Unix sockets.
const MAX_HEADER_LINE_BYTES: usize = 64 << 10;

/// Bounds on honoring `Retry-After` from 503 `read_busy`/`read_timeout`.
const MIN_BUSY_RETRY: Duration = Duration::from_secs(1);
const MAX_BUSY_RETRY: Duration = Duration::from_secs(10);

/// Maximum consecutive 503 busy refusals of a single log page when not
/// following. Follow mode retries indefinitely.
const MAX_BUSY_ATTEMPTS: usize = 5;

/// Restores the default `SIGCHLD` disposition. An ignored one is inherited
/// across `exec` and makes the kernel reap children itself, so every run would
/// be recorded as `start_error` whatever its exit code. Go's runtime overrides
/// it the same way.
fn reset_child_signal() {
    // SAFETY: called at process start, before any thread or child exists.
    unsafe {
        libc::signal(libc::SIGCHLD, libc::SIG_DFL);
    }
}

/// Process entry point called from `src/main.rs`.
pub fn run_main() -> i32 {
    reset_child_signal();
    let args: Vec<String> = std::env::args().skip(1).collect();
    if pid1::want_pid1_init(&args) {
        return pid1::run_pid1_init(&args);
    }
    match dispatch(&args) {
        Ok(()) => 0,
        Err(err) => {
            crate::log_error!("command failed", "error" => err);
            1
        }
    }
}

/// Dispatches CLI subcommands using process stdio and environment variables.
pub fn dispatch(args: &[String]) -> Result<(), String> {
    if args.is_empty() {
        return run_daemon(&[]);
    }
    let mut stdout = io::stdout();
    let mut stderr = io::stderr();
    match args[0].as_str() {
        "daemon" => run_daemon(&args[1..]),
        "init" => init_config(&args[1..], &mut stdout),
        "validate" => validate(&args[1..], &mut stdout),
        "list" => {
            let client = Client::from_env()?;
            request_print(&client, "GET", "/api/v1/jobs", None, &mut stdout)
        }
        "status" => {
            let client = Client::from_env()?;
            request_print(&client, "GET", "/api/v1/daemon", None, &mut stdout)
        }
        "reload" => {
            let client = Client::from_env()?;
            request_print(&client, "POST", "/api/v1/daemon/reload", None, &mut stdout)
        }
        "run" => {
            let client = Client::from_env()?;
            trigger_with(&client, &args[1..], &mut stdout, &mut stderr, sleep_for)
        }
        "start" | "stop" | "restart" | "delete" => {
            let client = Client::from_env()?;
            definition_action_with(&client, &args[0], &args[1..], &mut stdout)
        }
        "runs" => {
            let client = Client::from_env()?;
            recent_runs_with(&client, &args[1..], &mut stdout)
        }
        "logs" => {
            let client = Client::from_env()?;
            logs_with(&client, &args[1..], &mut stdout, sleep_for)
        }
        "export" => {
            let client = Client::from_env()?;
            export_config_with(&client, &args[1..], &mut stdout)
        }
        "import" => {
            let client = Client::from_env()?;
            import_config_with(&client, &args[1..], &mut stdout)
        }
        "crontab" => crontab::run_crontab(&args[1..]),
        "token" => {
            let client = Client::from_env()?;
            token_with(&client, &args[1..], &mut stdout)
        }
        "service" => service::run_service(&args[1..]),
        "healthcheck" => {
            let client = Client::from_env()?;
            healthcheck_with(&client)
        }
        "schema" => write_schema(&mut stdout),
        "version" => write_version(&mut stdout),
        "help" | "--help" | "-h" => write_usage(&mut stdout),
        other => {
            let usage_res = write_usage(&mut stdout);
            let unknown = format!("unknown command {other:?}");
            match usage_res {
                Ok(()) => Err(unknown),
                Err(io_err) => Err(format!("{unknown}\n{io_err}")),
            }
        }
    }
}

// ============================================================================
// Environment & URL Helpers
// ============================================================================

fn env_or(key: &str, fallback: &str) -> String {
    match std::env::var(key) {
        Ok(v) if !v.is_empty() => v,
        _ => fallback.to_string(),
    }
}

/// Returns the default data directory: `<HOME>/.local/share/minicrond`, or
/// `/var/lib/minicrond` when `HOME` is unset, empty, or not an absolute path.
pub fn default_data_dir() -> PathBuf {
    default_data_dir_from(std::env::var_os("HOME").as_deref())
}

fn default_data_dir_from(home: Option<&std::ffi::OsStr>) -> PathBuf {
    if let Some(home) = home {
        let p = Path::new(home);
        if !home.is_empty() && p.is_absolute() {
            return p.join(".local").join("share").join("minicrond");
        }
    }
    PathBuf::from("/var/lib/minicrond")
}

/// Computes the effective API base URL (matching Go's `apiBaseURL()`).
pub fn api_base_url() -> String {
    api_base_url_from(
        std::env::var("MINICROND_URL").ok().as_deref(),
        std::env::var("MINICROND_BASE_PATH").ok().as_deref(),
    )
}

fn api_base_url_from(minicrond_url: Option<&str>, base_path: Option<&str>) -> String {
    if let Some(url) = minicrond_url {
        if !url.is_empty() {
            return url.trim_end_matches('/').to_string();
        }
    }
    let prefix = base_path.unwrap_or("").trim_end_matches('/');
    format!("http://minicrond{prefix}")
}

/// Escapes a single URL path segment identically to Go's `url.PathEscape`.
pub(crate) fn path_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for &b in s.as_bytes() {
        let safe = b.is_ascii_alphanumeric()
            || matches!(
                b,
                b'-' | b'_' | b'.' | b'~' | b'$' | b'&' | b'+' | b':' | b'=' | b'@'
            );
        if safe {
            out.push(b as char);
        } else {
            out.push('%');
            out.push(HEX_UPPER[(b >> 4) as usize] as char);
            out.push(HEX_UPPER[(b & 0x0f) as usize] as char);
        }
    }
    out
}

/// Escapes a URL query component identically to Go's `url.QueryEscape`.
pub(crate) fn query_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for &b in s.as_bytes() {
        if b == b' ' {
            out.push('+');
        } else if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push('%');
            out.push(HEX_UPPER[(b >> 4) as usize] as char);
            out.push(HEX_UPPER[(b & 0x0f) as usize] as char);
        }
    }
    out
}

const HEX_UPPER: &[u8; 16] = b"0123456789ABCDEF";

fn parse_go_bool(s: &str) -> Option<bool> {
    match s {
        "1" | "t" | "T" | "true" | "TRUE" | "True" => Some(true),
        "0" | "f" | "F" | "false" | "FALSE" | "False" => Some(false),
        _ => None,
    }
}

fn sleep_for(d: Duration) -> Result<(), String> {
    std::thread::sleep(d);
    Ok(())
}

// ============================================================================
// HTTP / Unix-Socket Client
// ============================================================================

/// Retryable refusal from the daemon's read-admission limiter
/// (`HTTP 503` with `error.code == "read_busy"` or `"read_timeout"`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BusyError {
    pub message: String,
    pub retry_after: Duration,
}

impl fmt::Display for BusyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

/// Error returned by [`Client`] requests.
#[derive(Debug)]
pub enum ClientError {
    Busy(BusyError),
    Other(String),
}

impl fmt::Display for ClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ClientError::Busy(b) => f.write_str(&b.message),
            ClientError::Other(msg) => f.write_str(msg),
        }
    }
}

impl From<ClientError> for String {
    fn from(err: ClientError) -> Self {
        err.to_string()
    }
}

fn busy_retry_delay(header: Option<&str>) -> Duration {
    let Some(raw) = header else {
        return MIN_BUSY_RETRY;
    };
    match raw.trim().parse::<i64>() {
        Ok(secs) => {
            let clamped = secs.clamp(
                MIN_BUSY_RETRY.as_secs() as i64,
                MAX_BUSY_RETRY.as_secs() as i64,
            );
            Duration::from_secs(clamped as u64)
        }
        Err(_) => MIN_BUSY_RETRY,
    }
}

enum ClientTransport {
    Http {
        base_url: String,
        agent: ureq::Agent,
    },
    Unix {
        socket_path: PathBuf,
        base_path: String,
        conn: Arc<Mutex<Option<UnixConn>>>,
    },
}

/// CLI HTTP client supporting both HTTP/HTTPS (`ureq`) and persistent
/// keep-alive HTTP/1.1 over the daemon's local Unix domain socket.
pub struct Client {
    transport: ClientTransport,
    token: Option<String>,
    default_timeout: Duration,
}

impl Client {
    /// Constructs a client from `MINICROND_URL`, `MINICROND_DATA`,
    /// `MINICROND_BASE_PATH`, and `MINICROND_TOKEN`.
    pub fn from_env() -> Result<Self, String> {
        let token = std::env::var("MINICROND_TOKEN")
            .ok()
            .filter(|v| !v.is_empty());
        if let Ok(url) = std::env::var("MINICROND_URL") {
            if !url.is_empty() {
                return Ok(Self::for_http(url, token));
            }
        }
        let data_dir = match std::env::var("MINICROND_DATA") {
            Ok(v) if !v.is_empty() => PathBuf::from(v),
            _ => default_data_dir(),
        };
        let raw_base_path = std::env::var("MINICROND_BASE_PATH").unwrap_or_default();
        let base_path = assets::validate_base_path(&raw_base_path)?;
        Ok(Self::for_unix(
            data_dir.join("minicrond.sock"),
            base_path,
            token,
        ))
    }

    /// Constructs an HTTP/HTTPS client pointing at `base_url`.
    pub fn for_http(base_url: impl Into<String>, token: Option<String>) -> Self {
        let base_url = base_url.into().trim_end_matches('/').to_string();
        let agent: ureq::Agent = ureq::Agent::config_builder()
            .timeout_global(Some(DEFAULT_HTTP_TIMEOUT))
            .http_status_as_error(false)
            .build()
            .into();
        Self {
            transport: ClientTransport::Http { base_url, agent },
            token: token.filter(|t| !t.is_empty()),
            default_timeout: DEFAULT_HTTP_TIMEOUT,
        }
    }

    /// Constructs a Unix-domain-socket HTTP/1.1 client with persistent
    /// connection reuse.
    pub fn for_unix(
        socket_path: impl Into<PathBuf>,
        base_path: impl Into<String>,
        token: Option<String>,
    ) -> Self {
        let base_path = base_path.into().trim_end_matches('/').to_string();
        Self {
            transport: ClientTransport::Unix {
                socket_path: socket_path.into(),
                base_path,
                conn: Arc::new(Mutex::new(None)),
            },
            token: token.filter(|t| !t.is_empty()),
            default_timeout: DEFAULT_HTTP_TIMEOUT,
        }
    }

    /// Drops any pooled idle Unix connection immediately.
    pub fn close(&self) {
        if let ClientTransport::Unix { conn, .. } = &self.transport {
            *conn.lock() = None;
        }
    }

    /// Sends a JSON API request and decodes the JSON response into `T`.
    pub fn request_json<T: DeserializeOwned>(
        &self,
        method: &str,
        path: &str,
        body: Option<&serde_json::Value>,
    ) -> Result<T, ClientError> {
        let encoded = match body {
            Some(v) => Some(
                serde_json::to_vec(v)
                    .map_err(|e| ClientError::Other(format!("encode request body: {e}")))?,
            ),
            None => None,
        };
        let mut resp = self
            .send(method, path, encoded.as_deref(), true, self.default_timeout)
            .map_err(|e| ClientError::Other(format!("send {method} request: {e}")))?;
        if resp.status >= 300 {
            return Err(response_error(&mut resp));
        }
        serde_json::from_reader(&mut resp.body)
            .map_err(|e| ClientError::Other(format!("decode response: {e}")))
    }

    /// Sends an arbitrary request and returns the streaming HTTP response.
    fn send(
        &self,
        method: &str,
        path: &str,
        json_body: Option<&[u8]>,
        send_auth: bool,
        timeout: Duration,
    ) -> Result<HttpResponse, String> {
        match &self.transport {
            ClientTransport::Http { base_url, agent } => {
                let url = format!("{base_url}{path}");
                let custom_agent;
                let active_agent = if timeout == self.default_timeout {
                    agent
                } else {
                    custom_agent = ureq::Agent::config_builder()
                        .timeout_global(Some(timeout))
                        .http_status_as_error(false)
                        .build()
                        .into();
                    &custom_agent
                };
                send_ureq(
                    active_agent,
                    method,
                    &url,
                    json_body,
                    if send_auth { self.token.as_deref() } else { None },
                )
            }
            ClientTransport::Unix {
                socket_path,
                base_path,
                conn,
            } => {
                let target = format!("{base_path}{path}");
                send_unix(
                    socket_path,
                    conn,
                    method,
                    &target,
                    json_body,
                    if send_auth { self.token.as_deref() } else { None },
                    timeout,
                )
            }
        }
    }
}

struct HttpResponse {
    status: u16,
    status_text: String,
    retry_after: Option<String>,
    body: ResponseBody,
}

enum ResponseBody {
    Ureq(Box<dyn Read + Send>),
    Unix(UnixBodyReader),
}

impl Read for ResponseBody {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            ResponseBody::Ureq(r) => r.read(buf),
            ResponseBody::Unix(r) => r.read(buf),
        }
    }
}

impl Drop for ResponseBody {
    fn drop(&mut self) {
        if let ResponseBody::Ureq(r) = self {
            // Drain up to 64 KiB so ureq can reuse the pooled TCP connection.
            let mut sink = io::sink();
            let _ = io::copy(&mut r.by_ref().take(MAX_DRAIN_BYTES), &mut sink);
        }
        // UnixBodyReader implements its own Drop that drains and returns the
        // connection to the pool.
    }
}

fn send_ureq(
    agent: &ureq::Agent,
    method: &str,
    url: &str,
    json_body: Option<&[u8]>,
    token: Option<&str>,
) -> Result<HttpResponse, String> {
    let auth = token.map(|t| format!("Bearer {t}"));
    let resp = match method {
        "GET" => {
            let mut req = agent.get(url);
            if let Some(ref a) = auth {
                req = req.header("Authorization", a);
            }
            req.call()
        }
        "DELETE" => {
            let mut req = agent.delete(url);
            if let Some(ref a) = auth {
                req = req.header("Authorization", a);
            }
            req.call()
        }
        "POST" => {
            let mut req = agent.post(url);
            if let Some(ref a) = auth {
                req = req.header("Authorization", a);
            }
            if let Some(body) = json_body {
                req = req.header("Content-Type", "application/json");
                req.send(body)
            } else {
                req.send(&[] as &[u8])
            }
        }
        other => return Err(format!("unsupported HTTP method {other}")),
    }
    .map_err(|e| e.to_string())?;

    let status_code = resp.status();
    let status = status_code.as_u16();
    let status_text = status_code.to_string();
    let retry_after = resp
        .headers()
        .get("retry-after")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let reader: Box<dyn Read + Send> = Box::new(resp.into_body().into_reader());
    Ok(HttpResponse {
        status,
        status_text,
        retry_after,
        body: ResponseBody::Ureq(reader),
    })
}

fn response_error(resp: &mut HttpResponse) -> ClientError {
    let mut body = Vec::new();
    let read_err = resp
        .body
        .by_ref()
        .take(MAX_ERROR_BODY_BYTES)
        .read_to_end(&mut body)
        .err();
    let body_str = String::from_utf8_lossy(&body);
    let status_msg = format!("HTTP {}: {}", resp.status_text, body_str);

    if read_err.is_none() && resp.status == 503 {
        #[derive(Deserialize)]
        struct Envelope {
            error: Detail,
        }
        #[derive(Deserialize)]
        struct Detail {
            code: String,
        }
        if let Ok(env) = serde_json::from_slice::<Envelope>(&body) {
            if env.error.code == "read_busy" || env.error.code == "read_timeout" {
                return ClientError::Busy(BusyError {
                    message: status_msg,
                    retry_after: busy_retry_delay(resp.retry_after.as_deref()),
                });
            }
        }
    }

    if let Some(err) = read_err {
        return ClientError::Other(format!("{status_msg}\nread error response body: {err}"));
    }
    ClientError::Other(status_msg)
}

// ============================================================================
// Persistent HTTP/1.1 Client over Unix Domain Socket
// ============================================================================

struct UnixConn {
    reader: BufReader<UnixStream>,
}

impl UnixConn {
    fn connect(socket_path: &Path, timeout: Duration) -> io::Result<Self> {
        let stream = UnixStream::connect(socket_path)?;
        stream.set_read_timeout(Some(timeout))?;
        stream.set_write_timeout(Some(timeout))?;
        Ok(Self {
            reader: BufReader::new(stream),
        })
    }

    fn set_timeout(&mut self, timeout: Duration) -> io::Result<()> {
        let stream = self.reader.get_mut();
        stream.set_read_timeout(Some(timeout))?;
        stream.set_write_timeout(Some(timeout))
    }

    fn write_all_and_flush(&mut self, data: &[u8]) -> io::Result<()> {
        let stream = self.reader.get_mut();
        stream.write_all(data)?;
        stream.flush()
    }
}

fn send_unix(
    socket_path: &Path,
    pool: &Arc<Mutex<Option<UnixConn>>>,
    method: &str,
    target: &str,
    json_body: Option<&[u8]>,
    token: Option<&str>,
    timeout: Duration,
) -> Result<HttpResponse, String> {
    if target.contains('\r') || target.contains('\n') {
        return Err("invalid request path".to_string());
    }
    let deadline = Instant::now() + timeout;
    let request_bytes = build_http1_request(method, target, json_body, token);

    let pooled = pool.lock().take();
    let (mut conn, mut reused) = match pooled {
        Some(mut c) => {
            if c.set_timeout(timeout).is_ok() {
                (c, true)
            } else {
                let fresh = UnixConn::connect(socket_path, timeout)
                    .map_err(|e| format!("dial unix {}: {e}", socket_path.display()))?;
                (fresh, false)
            }
        }
        None => {
            let fresh = UnixConn::connect(socket_path, timeout)
                .map_err(|e| format!("dial unix {}: {e}", socket_path.display()))?;
            (fresh, false)
        }
    };

    loop {
        match round_trip_unix(&mut conn, &request_bytes, method, deadline) {
            Ok((status, status_text, retry_after, keep_alive, framing)) => {
                let reader = UnixBodyReader {
                    conn: Some(conn),
                    pool: Arc::clone(pool),
                    keep_alive,
                    state: framing,
                    eof: false,
                    deadline,
                };
                return Ok(HttpResponse {
                    status,
                    status_text,
                    retry_after,
                    body: ResponseBody::Unix(reader),
                });
            }
            Err(err) if reused && is_stale_conn_error(&err) => {
                let remaining = deadline
                    .checked_duration_since(Instant::now())
                    .filter(|d| !d.is_zero())
                    .ok_or_else(|| "request timed out".to_string())?;
                conn = UnixConn::connect(socket_path, remaining)
                    .map_err(|e| format!("dial unix {}: {e}", socket_path.display()))?;
                reused = false;
            }
            Err(err) => return Err(err.to_string()),
        }
    }
}

fn build_http1_request(
    method: &str,
    target: &str,
    json_body: Option<&[u8]>,
    token: Option<&str>,
) -> Vec<u8> {
    let mut buf = Vec::with_capacity(256 + json_body.map_or(0, <[u8]>::len));
    let _ = write!(
        buf,
        "{method} {target} HTTP/1.1\r\nHost: minicrond\r\nUser-Agent: minicrond-cli\r\nConnection: keep-alive\r\n"
    );
    if let Some(tok) = token {
        if !tok.contains('\r') && !tok.contains('\n') {
            let _ = write!(buf, "Authorization: Bearer {tok}\r\n");
        }
    }
    if let Some(body) = json_body {
        let _ = write!(
            buf,
            "Content-Type: application/json\r\nContent-Length: {}\r\n\r\n",
            body.len()
        );
        buf.extend_from_slice(body);
    } else if method == "POST" {
        buf.extend_from_slice(b"Content-Length: 0\r\n\r\n");
    } else {
        buf.extend_from_slice(b"\r\n");
    }
    buf
}

fn is_stale_conn_error(err: &io::Error) -> bool {
    matches!(
        err.kind(),
        io::ErrorKind::UnexpectedEof
            | io::ErrorKind::BrokenPipe
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted
    )
}

enum UnixBodyFraming {
    Empty,
    Fixed(u64),
    Chunked(ChunkedState),
    UntilEof,
}

enum ChunkedState {
    ReadSize,
    ReadData(usize),
    ReadDataCrLf,
    Done,
}

fn round_trip_unix(
    conn: &mut UnixConn,
    request_bytes: &[u8],
    method: &str,
    deadline: Instant,
) -> io::Result<(u16, String, Option<String>, bool, UnixBodyFraming)> {
    refresh_timeout(conn, deadline)?;
    conn.write_all_and_flush(request_bytes)?;

    // Read status line + headers, skipping any interim 1xx responses.
    loop {
        refresh_timeout(conn, deadline)?;
        let status_line = read_bounded_line(&mut conn.reader)?;
        if status_line.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "server closed connection before response",
            ));
        }
        let trimmed = status_line.trim_end_matches(['\r', '\n']);
        let (version, rest) = trimmed.split_once(' ').ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("malformed HTTP status line: {trimmed:?}"),
            )
        })?;
        let (code_str, reason) = match rest.split_once(' ') {
            Some((c, r)) => (c, r.trim()),
            None => (rest, ""),
        };
        let status: u16 = code_str.parse().map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid HTTP status code: {code_str:?}"),
            )
        })?;
        let status_text = if reason.is_empty() {
            http::StatusCode::from_u16(status)
                .map(|s| s.to_string())
                .unwrap_or_else(|_| status.to_string())
        } else {
            format!("{status} {reason}")
        };

        let mut content_length: Option<u64> = None;
        let mut is_chunked = false;
        let mut conn_close = false;
        let mut conn_keep_alive = false;
        let mut retry_after: Option<String> = None;

        loop {
            refresh_timeout(conn, deadline)?;
            let line = read_bounded_line(&mut conn.reader)?;
            if line.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "unexpected EOF while reading response headers",
                ));
            }
            let h = line.trim_end_matches(['\r', '\n']);
            if h.is_empty() {
                break;
            }
            if let Some((name, val)) = h.split_once(':') {
                let name_lower = name.trim().to_ascii_lowercase();
                let val_trimmed = val.trim();
                match name_lower.as_str() {
                    "content-length" => {
                        content_length = Some(val_trimmed.parse::<u64>().map_err(|_| {
                            io::Error::new(
                                io::ErrorKind::InvalidData,
                                format!("invalid Content-Length: {val_trimmed:?}"),
                            )
                        })?);
                    }
                    "transfer-encoding" => {
                        if val_trimmed
                            .split(',')
                            .any(|t| t.trim().eq_ignore_ascii_case("chunked"))
                        {
                            is_chunked = true;
                        }
                    }
                    "connection" => {
                        for tok in val_trimmed.split(',') {
                            let tok = tok.trim();
                            if tok.eq_ignore_ascii_case("close") {
                                conn_close = true;
                            } else if tok.eq_ignore_ascii_case("keep-alive") {
                                conn_keep_alive = true;
                            }
                        }
                    }
                    "retry-after" => {
                        retry_after = Some(val_trimmed.to_string());
                    }
                    _ => {}
                }
            }
        }

        if (100..200).contains(&status) && status != 101 {
            continue;
        }

        let http11 = version.eq_ignore_ascii_case("HTTP/1.1");
        let mut keep_alive = if conn_close {
            false
        } else if http11 {
            true
        } else {
            conn_keep_alive
        };

        let framing = if method.eq_ignore_ascii_case("HEAD")
            || status == 204
            || status == 304
            || (100..200).contains(&status)
        {
            UnixBodyFraming::Empty
        } else if is_chunked {
            UnixBodyFraming::Chunked(ChunkedState::ReadSize)
        } else if let Some(len) = content_length {
            UnixBodyFraming::Fixed(len)
        } else {
            keep_alive = false;
            UnixBodyFraming::UntilEof
        };

        return Ok((status, status_text, retry_after, keep_alive, framing));
    }
}

fn refresh_timeout(conn: &mut UnixConn, deadline: Instant) -> io::Result<()> {
    let remaining = deadline
        .checked_duration_since(Instant::now())
        .filter(|d| !d.is_zero())
        .ok_or_else(|| io::Error::new(io::ErrorKind::TimedOut, "request timed out"))?;
    conn.set_timeout(remaining)
}

fn read_bounded_line<R: BufRead>(reader: &mut R) -> io::Result<String> {
    let mut buf = Vec::new();
    loop {
        let available = reader.fill_buf()?;
        if available.is_empty() {
            break;
        }
        if let Some(pos) = available.iter().position(|&b| b == b'\n') {
            if buf.len() + pos + 1 > MAX_HEADER_LINE_BYTES {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "HTTP line exceeds 64 KiB limit",
                ));
            }
            buf.extend_from_slice(&available[..=pos]);
            reader.consume(pos + 1);
            break;
        }
        let len = available.len();
        if buf.len() + len > MAX_HEADER_LINE_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "HTTP line exceeds 64 KiB limit",
            ));
        }
        buf.extend_from_slice(available);
        reader.consume(len);
    }
    String::from_utf8(buf).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "non-UTF-8 bytes in HTTP header line",
        )
    })
}

struct UnixBodyReader {
    conn: Option<UnixConn>,
    pool: Arc<Mutex<Option<UnixConn>>>,
    keep_alive: bool,
    state: UnixBodyFraming,
    eof: bool,
    deadline: Instant,
}

impl UnixBodyReader {
    fn finish_clean(&mut self) {
        self.eof = true;
        if self.keep_alive {
            if let Some(conn) = self.conn.take() {
                *self.pool.lock() = Some(conn);
            }
        } else {
            self.conn = None;
        }
    }

    fn discard_conn(&mut self) {
        self.keep_alive = false;
        self.conn = None;
    }
}

impl Read for UnixBodyReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.eof || buf.is_empty() {
            return Ok(0);
        }
        loop {
            match &mut self.state {
                UnixBodyFraming::Empty => {
                    self.finish_clean();
                    return Ok(0);
                }
                UnixBodyFraming::Fixed(rem) => {
                    if *rem == 0 {
                        self.finish_clean();
                        return Ok(0);
                    }
                    let want = (*rem).min(buf.len() as u64) as usize;
                    let conn = self.conn.as_mut().ok_or_else(|| {
                        io::Error::new(io::ErrorKind::UnexpectedEof, "connection closed")
                    })?;
                    if let Err(e) = refresh_timeout(conn, self.deadline) {
                        self.discard_conn();
                        return Err(e);
                    }
                    match conn.reader.read(&mut buf[..want]) {
                        Ok(0) => {
                            self.discard_conn();
                            return Err(io::Error::new(
                                io::ErrorKind::UnexpectedEof,
                                "unexpected EOF in response body",
                            ));
                        }
                        Ok(n) => {
                            *rem -= n as u64;
                            if *rem == 0 {
                                self.finish_clean();
                            }
                            return Ok(n);
                        }
                        Err(e) => {
                            self.discard_conn();
                            return Err(e);
                        }
                    }
                }
                UnixBodyFraming::Chunked(cstate) => match cstate {
                    ChunkedState::Done => {
                        self.finish_clean();
                        return Ok(0);
                    }
                    ChunkedState::ReadSize => {
                        let conn = self.conn.as_mut().ok_or_else(|| {
                            io::Error::new(io::ErrorKind::UnexpectedEof, "connection closed")
                        })?;
                        if let Err(e) = refresh_timeout(conn, self.deadline) {
                            self.discard_conn();
                            return Err(e);
                        }
                        let line = match read_bounded_line(&mut conn.reader) {
                            Ok(l) if !l.is_empty() => l,
                            Ok(_) => {
                                self.discard_conn();
                                return Err(io::Error::new(
                                    io::ErrorKind::UnexpectedEof,
                                    "unexpected EOF reading chunk size",
                                ));
                            }
                            Err(e) => {
                                self.discard_conn();
                                return Err(e);
                            }
                        };
                        let hex = line
                            .trim_end_matches(['\r', '\n'])
                            .split(';')
                            .next()
                            .unwrap_or("")
                            .trim();
                        let size = match usize::from_str_radix(hex, 16) {
                            Ok(s) => s,
                            Err(_) => {
                                self.discard_conn();
                                return Err(io::Error::new(
                                    io::ErrorKind::InvalidData,
                                    format!("invalid chunk size: {hex:?}"),
                                ));
                            }
                        };
                        if size == 0 {
                            // Consume trailer headers until empty line.
                            loop {
                                if let Err(e) = refresh_timeout(conn, self.deadline) {
                                    self.discard_conn();
                                    return Err(e);
                                }
                                let trailer = match read_bounded_line(&mut conn.reader) {
                                    Ok(l) if !l.is_empty() => l,
                                    Ok(_) => {
                                        self.discard_conn();
                                        return Err(io::Error::new(
                                            io::ErrorKind::UnexpectedEof,
                                            "unexpected EOF reading chunk trailers",
                                        ));
                                    }
                                    Err(e) => {
                                        self.discard_conn();
                                        return Err(e);
                                    }
                                };
                                if trailer == "\r\n" || trailer == "\n" {
                                    break;
                                }
                            }
                            *cstate = ChunkedState::Done;
                            self.finish_clean();
                            return Ok(0);
                        }
                        *cstate = ChunkedState::ReadData(size);
                    }
                    ChunkedState::ReadData(rem) => {
                        let want = (*rem).min(buf.len());
                        let conn = self.conn.as_mut().ok_or_else(|| {
                            io::Error::new(io::ErrorKind::UnexpectedEof, "connection closed")
                        })?;
                        if let Err(e) = refresh_timeout(conn, self.deadline) {
                            self.discard_conn();
                            return Err(e);
                        }
                        match conn.reader.read(&mut buf[..want]) {
                            Ok(0) => {
                                self.discard_conn();
                                return Err(io::Error::new(
                                    io::ErrorKind::UnexpectedEof,
                                    "unexpected EOF in chunk payload",
                                ));
                            }
                            Ok(n) => {
                                *rem -= n;
                                if *rem == 0 {
                                    *cstate = ChunkedState::ReadDataCrLf;
                                }
                                return Ok(n);
                            }
                            Err(e) => {
                                self.discard_conn();
                                return Err(e);
                            }
                        }
                    }
                    ChunkedState::ReadDataCrLf => {
                        let conn = self.conn.as_mut().ok_or_else(|| {
                            io::Error::new(io::ErrorKind::UnexpectedEof, "connection closed")
                        })?;
                        if let Err(e) = refresh_timeout(conn, self.deadline) {
                            self.discard_conn();
                            return Err(e);
                        }
                        match read_bounded_line(&mut conn.reader) {
                            Ok(line) if line == "\r\n" || line == "\n" => {
                                *cstate = ChunkedState::ReadSize;
                            }
                            Ok(_) => {
                                self.discard_conn();
                                return Err(io::Error::new(
                                    io::ErrorKind::InvalidData,
                                    "missing CRLF after chunk payload",
                                ));
                            }
                            Err(e) => {
                                self.discard_conn();
                                return Err(e);
                            }
                        }
                    }
                },
                UnixBodyFraming::UntilEof => {
                    let conn = self.conn.as_mut().ok_or_else(|| {
                        io::Error::new(io::ErrorKind::UnexpectedEof, "connection closed")
                    })?;
                    if let Err(e) = refresh_timeout(conn, self.deadline) {
                        self.discard_conn();
                        return Err(e);
                    }
                    match conn.reader.read(buf) {
                        Ok(0) => {
                            self.finish_clean();
                            return Ok(0);
                        }
                        Ok(n) => return Ok(n),
                        Err(e) => {
                            self.discard_conn();
                            return Err(e);
                        }
                    }
                }
            }
        }
    }
}

impl Drop for UnixBodyReader {
    fn drop(&mut self) {
        if !self.eof && self.keep_alive && self.conn.is_some() {
            let mut sink = io::sink();
            let _ = io::copy(&mut self.by_ref().take(MAX_DRAIN_BYTES), &mut sink);
        }
        if !self.eof {
            self.conn = None;
        }
    }
}

// ============================================================================
// Subcommands
// ============================================================================

#[derive(Debug, PartialEq, Eq)]
struct DaemonArgs {
    config_path: PathBuf,
    data_dir: PathBuf,
}

fn parse_daemon_args(args: &[String]) -> Result<DaemonArgs, String> {
    let mut config_path = env_or("MINICROND_CONFIG", "minicrond.toml");
    let mut data_dir = match std::env::var("MINICROND_DATA") {
        Ok(v) if !v.is_empty() => v,
        _ => default_data_dir().to_string_lossy().into_owned(),
    };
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
            "config" => {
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
                config_path = val.to_string();
            }
            "data-dir" => {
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
                data_dir = val.to_string();
            }
            _ => return Err(format!("flag provided but not defined: {arg}")),
        }
        i += 1;
    }
    Ok(DaemonArgs {
        config_path: PathBuf::from(config_path),
        data_dir: PathBuf::from(data_dir),
    })
}

fn run_daemon(args: &[String]) -> Result<(), String> {
    let parsed = parse_daemon_args(args)?;
    crate::daemon::run_daemon_cli(parsed.config_path, parsed.data_dir)
}

fn init_config<W: Write>(args: &[String], out: &mut W) -> Result<(), String> {
    let mut path = env_or("MINICROND_CONFIG", "minicrond.toml");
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
            "config" => {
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
                path = val.to_string();
            }
            _ => return Err(format!("flag provided but not defined: {arg}")),
        }
        i += 1;
    }

    let p = Path::new(&path);
    if let Some(parent) = p.parent() {
        if !parent.as_os_str().is_empty() && parent != Path::new(".") {
            DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(parent)
                .map_err(|e| e.to_string())?;
        }
    }

    let content = service::default_config_toml(7423);
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(p)
        .map_err(|e| e.to_string())?;

    let write_res = file
        .write_all(content.as_bytes())
        .and_then(|()| file.sync_all());
    drop(file);
    if let Err(err) = write_res {
        let _ = fs::remove_file(p);
        return Err(format!("write initial config: {err}"));
    }

    write_out(out, format!("created {path}\n").as_bytes())
}

fn validate<W: Write>(args: &[String], out: &mut W) -> Result<(), String> {
    let profile = Profile::from_env()?;
    let path = if !args.is_empty() {
        args[0].clone()
    } else {
        env_or("MINICROND_CONFIG", "minicrond.toml")
    };
    Config::load_with_profile(Path::new(&path), profile)?;
    write_out(out, b"valid configuration\n")
}

fn trigger_with<W, E, F>(
    client: &Client,
    args: &[String],
    out: &mut W,
    err_out: &mut E,
    mut wait_fn: F,
) -> Result<(), String>
where
    W: Write,
    E: Write,
    F: FnMut(Duration) -> Result<(), String>,
{
    let mut name: Option<String> = None;
    let mut wait = false;
    for a in args {
        if a == "--wait" || a == "-wait" {
            wait = true;
        } else if let Some(val) = a
            .strip_prefix("--wait=")
            .or_else(|| a.strip_prefix("-wait="))
        {
            wait = parse_go_bool(val)
                .ok_or_else(|| format!("invalid boolean value {val:?} for --wait"))?;
        } else if a.starts_with('-') {
            return Err(format!(
                "unknown flag {a:?} (usage: minicrond run NAME [--wait])"
            ));
        } else if name.is_none() {
            name = Some(a.clone());
        } else {
            return Err(format!(
                "unexpected argument {a:?} (usage: minicrond run NAME [--wait])"
            ));
        }
    }
    let Some(name) = name else {
        return Err("usage: minicrond run NAME [--wait]".to_string());
    };
    let path = format!("/api/v1/jobs/{}/trigger", path_escape(&name));
    if !wait {
        return request_print(client, "POST", &path, None, out);
    }

    let mut run: serde_json::Value = client
        .request_json("POST", &format!("{path}?wait=true"), None)
        .map_err(String::from)?;

    while run_active(&run) {
        let id = run
            .get("run_id")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("");
        if id.is_empty() {
            break;
        }
        let status = run
            .get("status")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("");
        let _ = writeln!(err_out, "run {id} is {status}; waiting for it to finish");
        wait_fn(FOLLOW_POLL_INTERVAL)?;
        run = client
            .request_json("GET", &format!("/api/v1/runs/{}", path_escape(id)), None)
            .map_err(String::from)?;
    }

    write_pretty_json(&run, out)
}

fn run_active(run: &serde_json::Value) -> bool {
    matches!(
        run.get("status").and_then(serde_json::Value::as_str),
        Some("queued" | "pending" | "running")
    )
}

fn definition_action_with<W: Write>(
    client: &Client,
    action: &str,
    args: &[String],
    out: &mut W,
) -> Result<(), String> {
    if args.len() != 1 || !model::validate_name(&args[0]) {
        return Err(format!("usage: minicrond {action} NAME"));
    }
    let escaped = path_escape(&args[0]);
    if action == "delete" {
        return request_print(client, "DELETE", &format!("/api/v1/jobs/{escaped}"), None, out);
    }
    request_print(
        client,
        "POST",
        &format!("/api/v1/workers/{escaped}/{action}"),
        None,
        out,
    )
}

fn recent_runs_with<W: Write>(
    client: &Client,
    args: &[String],
    out: &mut W,
) -> Result<(), String> {
    let mut name: Option<String> = None;
    let mut limit: i64 = 50;
    let mut i = 0;
    while i < args.len() {
        let a = &args[i];
        if a == "--limit" || a == "-limit" {
            i += 1;
            if i >= args.len() {
                return Err("usage: minicrond runs NAME [--limit N]".to_string());
            }
            limit = args[i]
                .parse::<i64>()
                .map_err(|_| "limit must be between 1 and 1000".to_string())?;
            if !(1..=1000).contains(&limit) {
                return Err("limit must be between 1 and 1000".to_string());
            }
        } else if let Some(val) = a
            .strip_prefix("--limit=")
            .or_else(|| a.strip_prefix("-limit="))
        {
            limit = val
                .parse::<i64>()
                .map_err(|_| "limit must be between 1 and 1000".to_string())?;
            if !(1..=1000).contains(&limit) {
                return Err("limit must be between 1 and 1000".to_string());
            }
        } else if a.starts_with('-') {
            return Err("usage: minicrond runs NAME [--limit N]".to_string());
        } else if name.is_none() {
            name = Some(a.clone());
        } else {
            return Err("usage: minicrond runs NAME [--limit N]".to_string());
        }
        i += 1;
    }

    let Some(name) = name else {
        return Err("usage: minicrond runs NAME [--limit N]".to_string());
    };
    if !model::validate_name(&name) {
        return Err("usage: minicrond runs NAME [--limit N]".to_string());
    }

    let path = format!("/api/v1/runs?job={}&limit={limit}", query_escape(&name));
    request_print(client, "GET", &path, None, out)
}

fn logs_with<W, F>(
    client: &Client,
    args: &[String],
    out: &mut W,
    wait_fn: F,
) -> Result<(), String>
where
    W: Write,
    F: FnMut(Duration) -> Result<(), String>,
{
    let mut run_id: Option<String> = None;
    let mut follow = false;
    for a in args {
        if a == "--follow" || a == "-follow" || a == "-f" {
            follow = true;
        } else if let Some(val) = a
            .strip_prefix("--follow=")
            .or_else(|| a.strip_prefix("-follow="))
            .or_else(|| a.strip_prefix("-f="))
        {
            follow = parse_go_bool(val)
                .ok_or_else(|| format!("invalid boolean value {val:?} for --follow"))?;
        } else if a.starts_with('-') {
            return Err(format!(
                "unknown flag {a:?} (usage: minicrond logs RUN_ID [--follow])"
            ));
        } else if run_id.is_none() {
            run_id = Some(a.clone());
        } else {
            return Err(format!(
                "unexpected argument {a:?} (usage: minicrond logs RUN_ID [--follow])"
            ));
        }
    }
    let Some(run_id) = run_id else {
        return Err("usage: minicrond logs RUN_ID [--follow]".to_string());
    };
    follow_logs(client, &run_id, follow, out, wait_fn)
}

fn follow_logs<W, F>(
    client: &Client,
    run_id: &str,
    follow: bool,
    out: &mut W,
    mut wait_fn: F,
) -> Result<(), String>
where
    W: Write,
    F: FnMut(Duration) -> Result<(), String>,
{
    #[derive(Deserialize)]
    struct LogResponse {
        #[serde(default)]
        items: Option<Vec<LogItem>>,
    }
    #[derive(Deserialize)]
    struct LogItem {
        sequence: u64,
        stream: logstore::Stream,
        payload: String,
    }

    let escaped_id = path_escape(run_id);
    let mut after: u64 = 0;
    let mut busy_attempts: usize = 0;

    loop {
        let path = format!("/api/v1/runs/{escaped_id}/log?after={after}&limit=1000");
        let response: LogResponse = match client.request_json("GET", &path, None) {
            Ok(r) => r,
            Err(ClientError::Busy(busy)) => {
                if !follow && busy_attempts >= MAX_BUSY_ATTEMPTS {
                    return Err(busy.message);
                }
                busy_attempts += 1;
                wait_fn(busy.retry_after)?;
                continue;
            }
            Err(ClientError::Other(msg)) => return Err(msg),
        };
        busy_attempts = 0;

        let items = response.items.unwrap_or_default();
        for f in &items {
            let decoded = base64::engine::general_purpose::STANDARD
                .decode(&f.payload)
                .map_err(|e| format!("decode log frame {}: {e}", f.sequence))?;
            let prefix: &[u8] = match f.stream {
                logstore::STDERR => b"[err] ",
                logstore::SYSTEM => b"[minicrond] ",
                _ => b"",
            };
            if !prefix.is_empty() {
                write_out(out, prefix)?;
            }
            write_out(out, &decoded)?;
            write_out(out, b"\n")?;
            after = f.sequence;
        }
        if !items.is_empty() {
            continue;
        }
        if !follow {
            return Ok(());
        }
        wait_fn(FOLLOW_POLL_INTERVAL)?;
    }
}

fn export_config_with<W: Write>(
    client: &Client,
    args: &[String],
    out: &mut W,
) -> Result<(), String> {
    let mut format = "toml".to_string();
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
            "format" => {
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
                format = val.to_string();
            }
            _ => return Err(format!("flag provided but not defined: {arg}")),
        }
        i += 1;
    }

    let path = format!("/api/v1/export?format={}", query_escape(&format));
    let mut resp = client
        .send("GET", &path, None, true, client.default_timeout)
        .map_err(|e| format!("send export request: {e}"))?;
    if resp.status >= 300 {
        return Err(response_error(&mut resp).to_string());
    }
    io::copy(&mut resp.body, out).map_err(|e| format!("write exported configuration: {e}"))?;
    out.flush()
        .map_err(|e| format!("write exported configuration: {e}"))
}

fn import_config_with<W: Write>(
    client: &Client,
    args: &[String],
    out: &mut W,
) -> Result<(), String> {
    if args.len() != 1 {
        return Err("usage: minicrond import PATH".to_string());
    }
    let bytes = fs::read(&args[0]).map_err(|e| e.to_string())?;
    let content = String::from_utf8_lossy(&bytes).into_owned();

    #[derive(Deserialize)]
    struct PreviewResp {
        content_hash: String,
    }
    let preview_req = serde_json::json!({ "content": content });
    let preview: PreviewResp = client
        .request_json("POST", "/api/v1/import/preview", Some(&preview_req))
        .map_err(String::from)?;

    #[derive(Deserialize)]
    struct ApplyResp {
        applied: i64,
    }
    let apply_req = serde_json::json!({
        "content": content,
        "hash": preview.content_hash,
    });
    let result: ApplyResp = client
        .request_json("POST", "/api/v1/import/apply", Some(&apply_req))
        .map_err(String::from)?;

    write_out(out, format!("imported {} definitions\n", result.applied).as_bytes())
}

fn token_with<W: Write>(client: &Client, args: &[String], out: &mut W) -> Result<(), String> {
    if args.is_empty() || args[0] != "--rotate" {
        return Err(
            "the current token cannot be recovered; use minicrond token --rotate".to_string(),
        );
    }
    request_print(client, "POST", "/api/v1/token/rotate", None, out)
}

fn healthcheck_with(client: &Client) -> Result<(), String> {
    let resp = client
        .send("GET", "/readyz", None, false, HEALTHCHECK_TIMEOUT)
        .map_err(|e| format!("daemon not reachable: {e}"))?;
    if resp.status != 200 {
        return Err(format!("daemon not ready: HTTP {}", resp.status_text));
    }
    Ok(())
}

fn write_schema<W: Write>(out: &mut W) -> Result<(), String> {
    write_out(out, assets::SCHEMA_JSON)?;
    write_out(out, b"\n")
}

/// Maps Rust's `std::env::consts::OS` to Go's `runtime.GOOS`.
fn go_os() -> &'static str {
    match std::env::consts::OS {
        "macos" => "darwin",
        other => other,
    }
}

/// Maps Rust's `std::env::consts::ARCH` to Go's `runtime.GOARCH`.
fn go_arch() -> &'static str {
    match std::env::consts::ARCH {
        "x86_64" => "amd64",
        "aarch64" => "arm64",
        "x86" => "386",
        "powerpc64" => {
            if cfg!(target_endian = "little") {
                "ppc64le"
            } else {
                "ppc64"
            }
        }
        other => other,
    }
}

fn format_version() -> String {
    format!(
        "minicrond {} ({}) {}/{}\n",
        crate::VERSION,
        crate::COMMIT,
        go_os(),
        go_arch()
    )
}

fn write_version<W: Write>(out: &mut W) -> Result<(), String> {
    write_out(out, format_version().as_bytes())
}

const USAGE_TEXT: &str = "minicrond: trustworthy local job scheduler\n\
commands: daemon init validate list run start stop restart runs logs delete reload import crontab export status healthcheck token service version\n\
service: install/uninstall systemd units (root daemon or per-user daemons; run as root)\n";

fn write_usage<W: Write>(out: &mut W) -> Result<(), String> {
    write_out(out, USAGE_TEXT.as_bytes())
}

fn request_print<W: Write>(
    client: &Client,
    method: &str,
    path: &str,
    body: Option<&serde_json::Value>,
    out: &mut W,
) -> Result<(), String> {
    let value: serde_json::Value = client
        .request_json(method, path, body)
        .map_err(String::from)?;
    write_pretty_json(&value, out)
}

fn write_pretty_json<W: Write>(value: &serde_json::Value, out: &mut W) -> Result<(), String> {
    let rendered =
        serde_json::to_string_pretty(value).map_err(|e| format!("format response: {e}"))?;
    write_out(out, rendered.as_bytes())?;
    write_out(out, b"\n")
}

pub(crate) fn write_out<W: Write>(out: &mut W, bytes: &[u8]) -> Result<(), String> {
    out.write_all(bytes)
        .and_then(|()| out.flush())
        .map_err(|e| format!("write command output: {e}"))
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::OsStr;
    use std::net::TcpListener;
    use std::os::unix::net::UnixListener;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::thread;

    use tempfile::TempDir;

    fn vec_s(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| (*s).to_string()).collect()
    }

    struct RawRequest {
        method: String,
        target: String,
        headers: Vec<(String, String)>,
        body: Vec<u8>,
    }

    fn read_raw_http_request<R: BufRead>(reader: &mut R) -> io::Result<Option<RawRequest>> {
        let mut line = String::new();
        let n = reader.read_line(&mut line)?;
        if n == 0 {
            return Ok(None);
        }
        let mut parts = line.trim_end_matches(['\r', '\n']).split_whitespace();
        let method = parts.next().unwrap_or("").to_string();
        let target = parts.next().unwrap_or("").to_string();
        let mut headers = Vec::new();
        let mut content_len = 0usize;
        loop {
            let mut hline = String::new();
            let hn = reader.read_line(&mut hline)?;
            if hn == 0 {
                break;
            }
            let h = hline.trim_end_matches(['\r', '\n']);
            if h.is_empty() {
                break;
            }
            if let Some((k, v)) = h.split_once(':') {
                let k_low = k.trim().to_ascii_lowercase();
                let v_trim = v.trim().to_string();
                if k_low == "content-length" {
                    content_len = v_trim.parse().unwrap_or(0);
                }
                headers.push((k_low, v_trim));
            }
        }
        let mut body = vec![0u8; content_len];
        if content_len > 0 {
            reader.read_exact(&mut body)?;
        }
        Ok(Some(RawRequest {
            method,
            target,
            headers,
            body,
        }))
    }

    struct MockTcpServer {
        url: String,
        stop: Arc<AtomicBool>,
        handle: Option<thread::JoinHandle<()>>,
    }

    impl MockTcpServer {
        fn start<F>(handler: F) -> Self
        where
            F: Fn(&RawRequest) -> Vec<u8> + Send + Sync + 'static,
        {
            let listener = TcpListener::bind("127.0.0.1:0").expect("bind tcp");
            let addr = listener.local_addr().unwrap();
            listener.set_nonblocking(true).unwrap();
            let stop = Arc::new(AtomicBool::new(false));
            let stop_bg = Arc::clone(&stop);
            let handler = Arc::new(handler);
            let handle = thread::spawn(move || {
                while !stop_bg.load(Ordering::Relaxed) {
                    match listener.accept() {
                        Ok((stream, _)) => {
                            let h = Arc::clone(&handler);
                            thread::spawn(move || {
                                let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                                let mut reader = BufReader::new(stream);
                                while let Ok(Some(req)) = read_raw_http_request(&mut reader) {
                                    let resp = h(&req);
                                    if reader.get_mut().write_all(&resp).is_err() {
                                        break;
                                    }
                                    let _ = reader.get_mut().flush();
                                    // Close if handler sent Connection: close or truncated response.
                                    if resp
                                        .windows(17)
                                        .any(|w| w.eq_ignore_ascii_case(b"connection: close"))
                                    {
                                        break;
                                    }
                                }
                            });
                        }
                        Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
                            thread::sleep(Duration::from_millis(5));
                        }
                        Err(_) => break,
                    }
                }
            });
            Self {
                url: format!("http://{addr}"),
                stop,
                handle: Some(handle),
            }
        }
    }

    impl Drop for MockTcpServer {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::Relaxed);
            if let Some(h) = self.handle.take() {
                let _ = h.join();
            }
        }
    }

    fn http_json(status: &str, extra_headers: &str, body: &str) -> Vec<u8> {
        format!(
            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\n{extra_headers}Content-Length: {}\r\n\r\n{body}",
            body.len()
        )
        .into_bytes()
    }

    #[test]
    fn api_base_url_and_default_data_dir() {
        assert_eq!(api_base_url_from(None, None), "http://minicrond");
        assert_eq!(api_base_url_from(Some(""), Some("")), "http://minicrond");
        assert_eq!(
            api_base_url_from(Some(""), Some("/new/")),
            "http://minicrond/new"
        );
        assert_eq!(
            api_base_url_from(Some("http://example.com/prefix/"), Some("/ignored")),
            "http://example.com/prefix"
        );

        assert_eq!(
            default_data_dir_from(None),
            PathBuf::from("/var/lib/minicrond")
        );
        assert_eq!(
            default_data_dir_from(Some(OsStr::new(""))),
            PathBuf::from("/var/lib/minicrond")
        );
        assert_eq!(
            default_data_dir_from(Some(OsStr::new("relative/home"))),
            PathBuf::from("/var/lib/minicrond")
        );
        assert_eq!(
            default_data_dir_from(Some(OsStr::new("/home/alice"))),
            PathBuf::from("/home/alice/.local/share/minicrond")
        );
    }

    #[test]
    fn url_escaping_matches_go() {
        assert_eq!(path_escape("a/b?c=1"), "a%2Fb%3Fc=1");
        assert_eq!(path_escape("r/1?x=2"), "r%2F1%3Fx=2");
        assert_eq!(path_escape("run/1?inject=1"), "run%2F1%3Finject=1");
        assert_eq!(query_escape("json&evil=1"), "json%26evil%3D1");
        assert_eq!(query_escape("hello world"), "hello+world");
    }

    #[test]
    fn unix_socket_reuses_single_keepalive_connection_and_supports_chunked() {
        let dir = TempDir::new().unwrap();
        let sock_path = dir.path().join("minicrond.sock");
        let listener = UnixListener::bind(&sock_path).unwrap();
        listener.set_nonblocking(true).unwrap();

        let accepted = Arc::new(AtomicUsize::new(0));
        let accepted_bg = Arc::clone(&accepted);
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);

        let handle = thread::spawn(move || {
            while !stop_bg.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        accepted_bg.fetch_add(1, Ordering::SeqCst);
                        let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                        let mut reader = BufReader::new(stream);
                        while let Ok(Some(req)) = read_raw_http_request(&mut reader) {
                            let host = req
                                .headers
                                .iter()
                                .find(|(k, _)| k == "host")
                                .map(|(_, v)| v.as_str())
                                .unwrap_or("");
                            let auth = req
                                .headers
                                .iter()
                                .find(|(k, _)| k == "authorization")
                                .map(|(_, v)| v.as_str())
                                .unwrap_or("");
                            let resp = if req.target == "/prefix/chunked" {
                                // Chunked response with chunk extension and trailer.
                                b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n\
                                  7;ext=1\r\n{\"host\"\r\n\
                                  11\r\n:\"minicrond\",\"ok\"\r\n\
                                  6\r\n:true}\r\n\
                                  0\r\nX-Trailer: ignored\r\n\r\n"
                                    .to_vec()
                            } else {
                                let body = format!(
                                    r#"{{"target":"{}","host":"{}","auth":"{}"}}"#,
                                    req.target, host, auth
                                );
                                http_json("200 OK", "", &body)
                            };
                            if reader.get_mut().write_all(&resp).is_err() {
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

        let client = Client::for_unix(&sock_path, "/prefix/", Some("secret-tok".to_string()));
        for _ in 0..50 {
            let v: serde_json::Value = client
                .request_json("GET", "/api/v1/daemon", None)
                .expect("unix request");
            assert_eq!(v["target"], "/prefix/api/v1/daemon");
            assert_eq!(v["host"], "minicrond");
            assert_eq!(v["auth"], "Bearer secret-tok");
        }
        let chunked: serde_json::Value = client
            .request_json("GET", "/chunked", None)
            .expect("chunked request");
        assert_eq!(chunked["host"], "minicrond");
        assert_eq!(chunked["ok"], true);

        // One more request after chunked proves keep-alive survived chunked framing!
        let v: serde_json::Value = client
            .request_json("GET", "/api/v1/daemon", None)
            .expect("post-chunked request");
        assert_eq!(v["target"], "/prefix/api/v1/daemon");

        assert_eq!(
            accepted.load(Ordering::SeqCst),
            1,
            "all 52 requests must reuse ONE Unix socket connection"
        );

        client.close();
        stop.store(true, Ordering::Relaxed);
        let _ = handle.join();
    }

    #[test]
    fn unix_socket_recovers_from_stale_closed_connection() {
        let dir = TempDir::new().unwrap();
        let sock_path = dir.path().join("minicrond.sock");
        let listener = UnixListener::bind(&sock_path).unwrap();
        let count = Arc::new(AtomicUsize::new(0));
        let count_bg = Arc::clone(&count);

        let handle = thread::spawn(move || {
            for _ in 0..2 {
                let (stream, _) = listener.accept().unwrap();
                let n = count_bg.fetch_add(1, Ordering::SeqCst) + 1;
                let mut reader = BufReader::new(stream);
                if let Ok(Some(_)) = read_raw_http_request(&mut reader) {
                    let body = format!(r#"{{"conn":{n}}}"#);
                    // Send HTTP/1.1 without Connection: close, then close immediately
                    // so the client caches a connection that goes stale before request 2.
                    let resp = http_json("200 OK", "", &body);
                    let _ = reader.get_mut().write_all(&resp);
                    let _ = reader.get_mut().flush();
                }
            }
        });

        let client = Client::for_unix(&sock_path, "", None);
        let r1: serde_json::Value = client.request_json("GET", "/1", None).unwrap();
        assert_eq!(r1["conn"], 1);
        // Brief pause so server's close reaches the kernel before request 2.
        thread::sleep(Duration::from_millis(20));
        let r2: serde_json::Value = client.request_json("GET", "/2", None).unwrap();
        assert_eq!(r2["conn"], 2);
        let _ = handle.join();
    }

    #[test]
    fn init_and_validate_config_round_trip() {
        let dir = TempDir::new().unwrap();
        let cfg = dir.path().join("sub").join("minicrond.toml");
        let cfg_str = cfg.to_string_lossy().into_owned();

        let mut out = Vec::new();
        init_config(&vec_s(&["--config", &cfg_str]), &mut out).unwrap();
        assert_eq!(String::from_utf8(out).unwrap(), format!("created {cfg_str}\n"));

        // Second init refuses to overwrite existing file (O_EXCL).
        let mut out2 = Vec::new();
        assert!(init_config(&vec_s(&["--config", &cfg_str]), &mut out2).is_err());

        // Validate succeeds on generated config.
        let mut val_out = Vec::new();
        validate(&vec_s(&[&cfg_str]), &mut val_out).unwrap();
        assert_eq!(String::from_utf8(val_out).unwrap(), "valid configuration\n");

        // Rejects extra positional args before creating file.
        let bad_cfg = dir.path().join("should-not-exist.toml");
        let bad_str = bad_cfg.to_string_lossy().into_owned();
        let err = init_config(&vec_s(&["--config", &bad_str, "extra"]), &mut Vec::new())
            .unwrap_err();
        assert!(err.contains("unexpected argument"), "err={err}");
        assert!(!bad_cfg.exists());

        // Daemon args reject extra positional args.
        let err = parse_daemon_args(&vec_s(&["--config", &cfg_str, "extra"])).unwrap_err();
        assert!(err.contains("unexpected argument"), "err={err}");
    }

    #[test]
    fn follow_logs_stream_prefixes_and_base64_validation() {
        let b64 = |s: &str| base64::engine::general_purpose::STANDARD.encode(s.as_bytes());
        let page0 = format!(
            r#"{{"items":[{{"sequence":1,"stream":1,"payload":"{}"}},{{"sequence":2,"stream":2,"payload":"{}"}},{{"sequence":3,"stream":3,"payload":"{}"}}]}}"#,
            b64("out line"),
            b64("err line"),
            b64("sys line")
        );
        let srv = MockTcpServer::start(move |req| {
            if req.target.contains("after=0") {
                http_json("200 OK", "", &page0)
            } else {
                http_json("200 OK", "", r#"{"items":[]}"#)
            }
        });
        let client = Client::for_http(&srv.url, None);
        let mut out = Vec::new();
        follow_logs(&client, "run-1", false, &mut out, |_| {
            panic!("should not poll when follow=false")
        })
        .unwrap();
        assert_eq!(
            String::from_utf8(out).unwrap(),
            "out line\n[err] err line\n[minicrond] sys line\n"
        );

        // Invalid base64 payload returns decode error with frame sequence.
        let bad_srv = MockTcpServer::start(|_| {
            http_json(
                "200 OK",
                "",
                r#"{"items":[{"sequence":7,"stream":1,"payload":"invalid base64!!!"}]}"#,
            )
        });
        let bad_client = Client::for_http(&bad_srv.url, None);
        let err = logs_with(&bad_client, &vec_s(&["run"]), &mut Vec::new(), |_| Ok(()))
            .unwrap_err();
        assert!(err.contains("decode log frame 7"), "err={err}");
    }

    #[test]
    fn follow_logs_503_busy_retry_clamp_and_bounds() {
        // 1. Retries read_busy at same cursor using clamped Retry-After.
        let calls = Arc::new(AtomicUsize::new(0));
        let targets = Arc::new(Mutex::new(Vec::new()));
        let calls_bg = Arc::clone(&calls);
        let targets_bg = Arc::clone(&targets);
        let srv = MockTcpServer::start(move |req| {
            let n = calls_bg.fetch_add(1, Ordering::SeqCst) + 1;
            targets_bg.lock().push(req.target.clone());
            if n <= 2 {
                return http_json(
                    "503 Service Unavailable",
                    "Retry-After: 3\r\n",
                    r#"{"error":{"code":"read_busy","message":"busy"}}"#,
                );
            }
            if req.target.contains("after=0") {
                http_json(
                    "200 OK",
                    "",
                    r#"{"items":[{"sequence":1,"stream":1,"payload":"aGk="}]}"#,
                )
            } else {
                http_json("200 OK", "", r#"{"items":[]}"#)
            }
        });
        let client = Client::for_http(&srv.url, None);
        let mut waits = Vec::new();
        let mut out = Vec::new();
        follow_logs(&client, "r1", false, &mut out, |d| {
            waits.push(d);
            Ok(())
        })
        .unwrap();
        assert_eq!(waits, vec![Duration::from_secs(3), Duration::from_secs(3)]);
        assert_eq!(String::from_utf8(out).unwrap(), "hi\n");
        let got_targets = targets.lock().clone();
        assert_eq!(got_targets.len(), 4);
        assert!(got_targets[0].contains("after=0"));
        assert!(got_targets[1].contains("after=0"));
        assert!(got_targets[2].contains("after=0"));
        assert!(got_targets[3].contains("after=1"));

        // 2. Retry-After clamping.
        assert_eq!(busy_retry_delay(None), Duration::from_secs(1));
        assert_eq!(busy_retry_delay(Some("")), Duration::from_secs(1));
        assert_eq!(busy_retry_delay(Some("0")), Duration::from_secs(1));
        assert_eq!(busy_retry_delay(Some("-5")), Duration::from_secs(1));
        assert_eq!(busy_retry_delay(Some("junk")), Duration::from_secs(1));
        assert_eq!(busy_retry_delay(Some("4")), Duration::from_secs(4));
        assert_eq!(busy_retry_delay(Some("3600")), Duration::from_secs(10));

        // 3. Gives up after MAX_BUSY_ATTEMPTS when follow=false.
        let busy_calls = Arc::new(AtomicUsize::new(0));
        let busy_calls_bg = Arc::clone(&busy_calls);
        let always_busy = MockTcpServer::start(move |_| {
            busy_calls_bg.fetch_add(1, Ordering::SeqCst);
            http_json(
                "503 Service Unavailable",
                "Retry-After: 1\r\n",
                r#"{"error":{"code":"read_timeout","message":"timed out"}}"#,
            )
        });
        let c = Client::for_http(&always_busy.url, None);
        let mut wait_count = 0;
        let err = follow_logs(&c, "r1", false, &mut Vec::new(), |_| {
            wait_count += 1;
            Ok(())
        })
        .unwrap_err();
        assert!(err.contains("HTTP 503"), "err={err}");
        assert!(err.contains("read_timeout"), "err={err}");
        assert_eq!(wait_count, MAX_BUSY_ATTEMPTS);
        assert_eq!(busy_calls.load(Ordering::SeqCst), MAX_BUSY_ATTEMPTS + 1);

        // 4. Keeps retrying beyond MAX_BUSY_ATTEMPTS when follow=true.
        let mut follow_waits = 0;
        let err = follow_logs(&c, "r1", true, &mut Vec::new(), |_| {
            follow_waits += 1;
            if follow_waits == MAX_BUSY_ATTEMPTS + 3 {
                return Err("stop".to_string());
            }
            Ok(())
        })
        .unwrap_err();
        assert_eq!(err, "stop");
        assert_eq!(follow_waits, MAX_BUSY_ATTEMPTS + 3);

        // 5. Does NOT retry non-read-admission 503 (e.g. not_ready).
        let nr_calls = Arc::new(AtomicUsize::new(0));
        let nr_calls_bg = Arc::clone(&nr_calls);
        let not_ready = MockTcpServer::start(move |_| {
            nr_calls_bg.fetch_add(1, Ordering::SeqCst);
            http_json(
                "503 Service Unavailable",
                "Retry-After: 1\r\n",
                r#"{"error":{"code":"not_ready","message":"shutting down"}}"#,
            )
        });
        let c2 = Client::for_http(&not_ready.url, None);
        let err = follow_logs(&c2, "r1", true, &mut Vec::new(), |_| {
            panic!("must not retry not_ready")
        })
        .unwrap_err();
        assert!(err.contains("HTTP 503"), "err={err}");
        assert_eq!(nr_calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn trigger_wait_polls_until_terminal_and_writes_waiting_to_stderr() {
        let gets = Arc::new(AtomicUsize::new(0));
        let gets_bg = Arc::clone(&gets);
        let seen = Arc::new(Mutex::new(Vec::new()));
        let seen_bg = Arc::clone(&seen);
        let srv = MockTcpServer::start(move |req| {
            seen_bg
                .lock()
                .push(format!("{} {}", req.method, req.target));
            if req.method == "POST" {
                return http_json(
                    "202 Accepted",
                    "",
                    r#"{"run_id":"r/1?x=2","status":"queued"}"#,
                );
            }
            let n = gets_bg.fetch_add(1, Ordering::SeqCst) + 1;
            let status = match n {
                1 => "queued",
                2 => "running",
                _ => "succeeded",
            };
            http_json(
                "200 OK",
                "",
                &format!(r#"{{"run_id":"r/1?x=2","status":"{status}"}}"#),
            )
        });
        let client = Client::for_http(&srv.url, None);
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let mut sleeps = 0;

        // Flag before name also works.
        trigger_with(
            &client,
            &vec_s(&["--wait", "a/b?c=1"]),
            &mut stdout,
            &mut stderr,
            |d| {
                assert_eq!(d, FOLLOW_POLL_INTERVAL);
                sleeps += 1;
                Ok(())
            },
        )
        .unwrap();

        let out_s = String::from_utf8(stdout).unwrap();
        let err_s = String::from_utf8(stderr).unwrap();
        assert!(out_s.contains(r#""status": "succeeded""#), "out={out_s}");
        assert!(err_s.contains("run r/1?x=2 is queued; waiting for it to finish"));
        assert!(err_s.contains("run r/1?x=2 is running; waiting for it to finish"));
        assert_eq!(sleeps, 3);
        let reqs = seen.lock().clone();
        assert_eq!(reqs[0], "POST /api/v1/jobs/a%2Fb%3Fc=1/trigger?wait=true");
        assert_eq!(reqs[1], "GET /api/v1/runs/r%2F1%3Fx=2");
    }

    #[test]
    fn worker_actions_runs_export_import_token_and_healthcheck() {
        let last = Arc::new(Mutex::new(String::new()));
        let last_bg = Arc::clone(&last);
        let srv = MockTcpServer::start(move |req| {
            *last_bg.lock() = format!("{} {}", req.method, req.target);
            match (req.method.as_str(), req.target.as_str()) {
                ("GET", "/readyz") => http_json("200 OK", "", r#"{"status":"ready"}"#),
                ("GET", t) if t.starts_with("/api/v1/export") => {
                    b"HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\nexported\n".to_vec()
                }
                ("POST", "/api/v1/import/preview") => {
                    http_json("200 OK", "", r#"{"content_hash":"abc123"}"#)
                }
                ("POST", "/api/v1/import/apply") => {
                    let body: serde_json::Value = serde_json::from_slice(&req.body).unwrap();
                    assert_eq!(body["hash"], "abc123");
                    http_json("200 OK", "", r#"{"applied":2}"#)
                }
                _ => http_json("200 OK", "", r#"{"ok":true}"#),
            }
        });
        let client = Client::for_http(&srv.url, None);

        for action in ["start", "stop", "restart", "delete"] {
            let mut out = Vec::new();
            definition_action_with(&client, action, &vec_s(&["queue"]), &mut out).unwrap();
            let expected = if action == "delete" {
                "DELETE /api/v1/jobs/queue".to_string()
            } else {
                format!("POST /api/v1/workers/queue/{action}")
            };
            assert_eq!(*last.lock(), expected);
        }

        // runs: flag after or before name, default limit, validation.
        recent_runs_with(&client, &vec_s(&["queue", "--limit", "7"]), &mut Vec::new()).unwrap();
        assert_eq!(*last.lock(), "GET /api/v1/runs?job=queue&limit=7");
        recent_runs_with(&client, &vec_s(&["-limit=12", "queue"]), &mut Vec::new()).unwrap();
        assert_eq!(*last.lock(), "GET /api/v1/runs?job=queue&limit=12");
        recent_runs_with(&client, &vec_s(&["queue"]), &mut Vec::new()).unwrap();
        assert_eq!(*last.lock(), "GET /api/v1/runs?job=queue&limit=50");

        for bad in [
            vec_s(&[]),
            vec_s(&["queue", "--limit", "0"]),
            vec_s(&["queue", "--limit", "1001"]),
            vec_s(&["queue", "--limit", "bad"]),
            vec_s(&["../queue"]),
        ] {
            assert!(recent_runs_with(&client, &bad, &mut Vec::new()).is_err());
        }

        // export
        let mut exp = Vec::new();
        export_config_with(&client, &vec_s(&["--format", "json&evil=1"]), &mut exp).unwrap();
        assert_eq!(String::from_utf8(exp).unwrap(), "exported\n");
        assert_eq!(*last.lock(), "GET /api/v1/export?format=json%26evil%3D1");

        // import
        let dir = TempDir::new().unwrap();
        let bundle_path = dir.path().join("jobs.toml");
        fs::write(&bundle_path, "[[job]]\nname=\"a\"\n").unwrap();
        let mut imp = Vec::new();
        import_config_with(
            &client,
            &vec_s(&[&bundle_path.to_string_lossy()]),
            &mut imp,
        )
        .unwrap();
        assert_eq!(String::from_utf8(imp).unwrap(), "imported 2 definitions\n");

        // token
        assert!(token_with(&client, &[], &mut Vec::new()).is_err());
        token_with(&client, &vec_s(&["--rotate"]), &mut Vec::new()).unwrap();
        assert_eq!(*last.lock(), "POST /api/v1/token/rotate");

        // healthcheck
        healthcheck_with(&client).unwrap();
        assert_eq!(*last.lock(), "GET /readyz");
    }

    #[test]
    fn truncated_error_body_preserves_http_status_and_read_error() {
        let srv = MockTcpServer::start(|_| {
            // Advertise Content-Length: 100, send only 5 bytes, close connection.
            b"HTTP/1.1 500 Internal Server Error\r\nConnection: close\r\nContent-Length: 100\r\n\r\nerror"
                .to_vec()
        });
        let client = Client::for_http(&srv.url, None);
        let err = client
            .request_json::<serde_json::Value>("GET", "/test", None)
            .unwrap_err()
            .to_string();
        assert!(err.contains("HTTP 500"), "err={err}");
        assert!(err.contains("error"), "err={err}");
        assert!(err.contains("read error response body"), "err={err}");
    }

    #[test]
    fn version_and_schema_output_formats() {
        let mut ver = Vec::new();
        write_version(&mut ver).unwrap();
        let ver_s = String::from_utf8(ver).unwrap();
        assert!(ver_s.starts_with(&format!("minicrond {} ({}) ", crate::VERSION, crate::COMMIT)));
        assert!(ver_s.ends_with('\n'));
        if cfg!(target_os = "linux") && cfg!(target_arch = "x86_64") {
            assert!(ver_s.contains("linux/amd64\n"), "ver={ver_s}");
        }
        if cfg!(target_os = "linux") && cfg!(target_arch = "aarch64") {
            assert!(ver_s.contains("linux/arm64\n"), "ver={ver_s}");
        }

        let mut schema = Vec::new();
        write_schema(&mut schema).unwrap();
        assert_eq!(schema.len(), assets::SCHEMA_JSON.len() + 1);
        assert_eq!(&schema[..assets::SCHEMA_JSON.len()], assets::SCHEMA_JSON);
        assert_eq!(schema[schema.len() - 1], b'\n');
    }

    #[test]
    fn flag_parsing_rejects_invalid_and_reports_write_errors() {
        let srv = MockTcpServer::start(|_| http_json("200 OK", "", r#"{"items":[]}"#));
        let client = Client::for_http(&srv.url, None);

        for bad in [
            vec_s(&[]),
            vec_s(&["--wait"]),
            vec_s(&["job", "--wat"]),
            vec_s(&["--wat", "job"]),
            vec_s(&["job", "extra"]),
            vec_s(&["job", "--wait=maybe"]),
        ] {
            assert!(
                trigger_with(&client, &bad, &mut Vec::new(), &mut Vec::new(), |_| Ok(())).is_err(),
                "trigger({bad:?}) should fail"
            );
        }

        for bad in [
            vec_s(&[]),
            vec_s(&["--follow"]),
            vec_s(&["-f"]),
            vec_s(&["run-1", "--bogus"]),
            vec_s(&["--bogus", "run-1"]),
            vec_s(&["run-1", "extra"]),
            vec_s(&["run-1", "--follow=maybe"]),
        ] {
            assert!(
                logs_with(&client, &bad, &mut Vec::new(), |_| Ok(())).is_err(),
                "logs({bad:?}) should fail"
            );
        }

        for bad in [
            vec_s(&["--bogus"]),
            vec_s(&["extra"]),
            vec_s(&["--format", "json", "extra"]),
            vec_s(&["--format"]),
        ] {
            assert!(
                export_config_with(&client, &bad, &mut Vec::new()).is_err(),
                "export({bad:?}) should fail"
            );
        }

        // Write failure reporting (e.g. broken pipe / closed stdout).
        struct FailingWriter;
        impl Write for FailingWriter {
            fn write(&mut self, _buf: &[u8]) -> io::Result<usize> {
                Err(io::Error::new(io::ErrorKind::BrokenPipe, "closed"))
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        assert!(write_schema(&mut FailingWriter).is_err());
        assert!(write_version(&mut FailingWriter).is_err());
        assert!(write_usage(&mut FailingWriter).is_err());
    }

    #[test]
    fn unix_socket_503_busy_and_healthcheck_non_200() {
        let dir = TempDir::new().unwrap();
        let sock_path = dir.path().join("minicrond.sock");
        let listener = UnixListener::bind(&sock_path).unwrap();
        listener.set_nonblocking(true).unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);

        let handle = thread::spawn(move || {
            while !stop_bg.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                        let mut reader = BufReader::new(stream);
                        while let Ok(Some(req)) = read_raw_http_request(&mut reader) {
                            let resp = match req.target.as_str() {
                                "/readyz" => http_json(
                                    "503 Service Unavailable",
                                    "",
                                    r#"{"status":"not_ready"}"#,
                                ),
                                _ => http_json(
                                    "503 Service Unavailable",
                                    "Retry-After: 4\r\n",
                                    r#"{"error":{"code":"read_busy","message":"busy"}}"#,
                                ),
                            };
                            if reader.get_mut().write_all(&resp).is_err() {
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

        let client = Client::for_unix(&sock_path, "", None);
        let hc_err = healthcheck_with(&client).unwrap_err();
        assert!(hc_err.contains("daemon not ready: HTTP 503"), "err={hc_err}");

        match client.request_json::<serde_json::Value>("GET", "/api/v1/runs/r1/log", None) {
            Err(ClientError::Busy(b)) => {
                assert_eq!(b.retry_after, Duration::from_secs(4));
                assert!(b.message.contains("HTTP 503"));
            }
            other => panic!("expected ClientError::Busy, got {other:?}"),
        }

        client.close();
        stop.store(true, Ordering::Relaxed);
        let _ = handle.join();
    }
}
