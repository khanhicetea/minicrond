//! HTTP API route handlers, response envelopes, strict JSON decoding,
//! SSE/raw log streaming, and on-demand monitor/metrics endpoints.
//!
//! Ported from Go's `internal/api/` (`api.go`, `alert_channels.go`, `monitor.go`,
//! `readlimit.go`).

use std::collections::HashSet;
use std::io;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::extract::{Extension, Path, State};
use axum::http::header::{
    ACCEPT_ENCODING, CACHE_CONTROL, CONTENT_DISPOSITION, CONTENT_ENCODING, CONTENT_TYPE, ETAG,
    IF_MATCH, IF_NONE_MATCH, RETRY_AFTER, VARY,
};
use axum::http::{HeaderMap, HeaderValue, Request, StatusCode, Uri};
use axum::response::Response;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use http_body_util::{BodyExt, Limited};
use percent_encoding::percent_decode_str;
use serde::{Deserialize, Serialize};
use subtle::ConstantTimeEq;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;

use crate::api::assets;
use crate::api::readlimit::{
    ReadGateError, ReadPermit, LOG_PAGE_COST, METRICS_COST, MONITOR_COST, MONITOR_LIMIT, RAW_PAGE_COST,
    READ_ADMIT_WAIT, READ_RETRY_AFTER_SECS,
};
use crate::api::{
    AlertMutationError, AlertTestError, ClientGone, LocalPeer, ReadFailure, Server,
    REQUEST_BODY_TIMEOUT,
};
use crate::config::{self, DefinitionInput};
use crate::executor::ExecutorError;
use crate::logstore::{Frame, LogStoreError, Store as LogStore, StreamReader, STDERR, SYSTEM};
use crate::model::{
    self, rfc3339_nano, sha256_hex, to_go_json, AlertChannel, Definition, Run, KIND_JOB,
    KIND_WORKER, SOURCE_CONFIG,
};
use crate::procstats;
use crate::sqlite::PoolStats;
use crate::store::{self, Idempotency, StoreError};
use crate::supervisor;
use crate::{log_error, log_warn};

/// Maximum HTTP request body size (1 MiB, matching Go's `http.MaxBytesReader`).
pub(crate) const MAX_REQUEST_BODY_BYTES: usize = 1 << 20;

/// Post-commit reconciliation attempts (matching Go's `reconcileAttempts`).
const RECONCILE_ATTEMPTS: usize = 4;

/// SSE heartbeat interval.
const STREAM_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(15);

/// Per-frame page size for raw downloads and SSE log streaming.
const STREAM_PAGE_LIMIT: usize = 5000;

// ============================================================================
// Response Envelopes & Helpers
// ============================================================================

#[derive(Serialize)]
struct ErrorEnvelope<'a> {
    error: ApiError<'a>,
}

#[derive(Serialize)]
struct ApiError<'a> {
    code: &'a str,
    message: &'a str,
}

#[derive(Serialize)]
struct JobListItem {
    #[serde(flatten)]
    definition: Definition,
    #[serde(skip_serializing_if = "Option::is_none")]
    worker_state: Option<supervisor::State>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ImportRequest {
    #[serde(default)]
    content: String,
    #[serde(default)]
    hash: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct AlertChannelInput {
    #[serde(rename = "type", default)]
    channel_type: String,
    #[serde(default)]
    bot_token: String,
    #[serde(default)]
    chat_id: String,
    #[serde(default)]
    disable_notification: bool,
    #[serde(default)]
    batch_window: i64,
    #[serde(default, deserialize_with = "deserialize_null_vec")]
    notify_on: Vec<String>,
}

fn deserialize_null_vec<'de, D, T>(deserializer: D) -> Result<Vec<T>, D::Error>
where
    T: Deserialize<'de>,
    D: serde::Deserializer<'de>,
{
    let opt = Option::<Vec<T>>::deserialize(deserializer)?;
    Ok(opt.unwrap_or_default())
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct MonitoredRun {
    #[serde(flatten)]
    pub target: crate::executor::ProcessTarget,
    pub stats: Option<procstats::Sample>,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct MonitorSnapshot {
    pub supported: bool,
    #[serde(with = "rfc3339_nano")]
    pub sampled_at: DateTime<Utc>,
    pub daemon: Option<procstats::Sample>,
    pub daemon_pid: i32,
    pub heap_bytes: u64,
    pub goroutines: usize,
    pub items: Vec<MonitoredRun>,
    pub active: usize,
    pub truncated: bool,
}

#[derive(Serialize)]
struct PoolPair {
    writer: PoolStats,
    reader: PoolStats,
}

pub(crate) fn json_response<T: Serialize>(status: StatusCode, value: &T) -> Response<Body> {
    let mut body = match to_go_json(value) {
        Ok(b) => b,
        Err(err) => {
            log_error!("encode JSON response failed", "error" => err);
            b"{\"error\":{\"code\":\"internal_error\",\"message\":\"internal server error\"}}"
                .to_vec()
        }
    };
    body.push(b'\n');
    let mut resp = Response::new(Body::from(body));
    *resp.status_mut() = status;
    let headers = resp.headers_mut();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    resp
}

pub(crate) fn error_response(status: StatusCode, code: &str, message: &str) -> Response<Body> {
    json_response(
        status,
        &ErrorEnvelope {
            error: ApiError { code, message },
        },
    )
}

pub(crate) fn busy_response(code: &str, message: &str, retry_after_secs: u64) -> Response<Body> {
    let mut resp = error_response(StatusCode::SERVICE_UNAVAILABLE, code, message);
    let secs = retry_after_secs.max(1);
    if let Ok(val) = HeaderValue::from_str(&secs.to_string()) {
        resp.headers_mut().insert(RETRY_AFTER, val);
    }
    resp
}

pub(crate) fn internal_error(method: &str, path: &str, err: impl std::fmt::Display) -> Response<Body> {
    log_error!(
        "HTTP request failed",
        "method" => method,
        "path" => path,
        "error" => err
    );
    error_response(
        StatusCode::INTERNAL_SERVER_ERROR,
        "internal_error",
        "internal server error",
    )
}

pub(crate) fn plain_response(status: StatusCode, body: impl Into<Body>) -> Response<Body> {
    let mut resp = Response::new(body.into());
    *resp.status_mut() = status;
    resp.headers_mut().insert(
        CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    resp
}

fn read_failure_response(method: &str, path: &str, err: ReadFailure) -> Response<Body> {
    match err {
        ReadFailure::Busy => busy_response(
            "read_busy",
            "too many expensive reads in progress; retry shortly",
            READ_RETRY_AFTER_SECS,
        ),
        ReadFailure::Timeout => busy_response(
            "read_timeout",
            "read did not finish within its work budget; retry later or narrow the request",
            READ_RETRY_AFTER_SECS,
        ),
        ReadFailure::LeaderCanceled => busy_response(
            "read_busy",
            "too many expensive reads in progress; retry shortly",
            READ_RETRY_AFTER_SECS,
        ),
        ReadFailure::Internal(msg) => internal_error(method, path, msg),
    }
}

/// Decodes a request body with the 1 MiB limit matching Go's `http.MaxBytesReader`
/// and strict JSON decoding (no unknown fields, no trailing JSON values).
async fn decode_json_body<T: serde::de::DeserializeOwned>(body: Body) -> Result<T, String> {
    let limited = Limited::new(body, MAX_REQUEST_BODY_BYTES);
    let collected = tokio::time::timeout(REQUEST_BODY_TIMEOUT, limited.collect())
        .await
        .map_err(|_| "http: request body was not received in time".to_string())?
        .map_err(|err| format!("http: request body too large or unreadable: {err}"))?;
    let bytes = collected.to_bytes();
    if bytes.is_empty() {
        return Err("EOF".to_string());
    }
    serde_json::from_slice(&bytes).map_err(|err| err.to_string())
}

/// Simple query-string reader matching Go's `r.URL.Query().Get(key)`.
struct QueryParams {
    pairs: Vec<(String, String)>,
}

impl QueryParams {
    fn from_uri(uri: &Uri) -> Self {
        let mut pairs = Vec::new();
        if let Some(q) = uri.query() {
            for part in q.split('&') {
                if part.is_empty() {
                    continue;
                }
                let (k, v) = match part.split_once('=') {
                    Some((k, v)) => (k, v),
                    None => (part, ""),
                };
                let decode = |s: &str| {
                    let plus_decoded = s.replace('+', " ");
                    percent_decode_str(&plus_decoded)
                        .decode_utf8_lossy()
                        .into_owned()
                };
                pairs.push((decode(k), decode(v)));
            }
        }
        Self { pairs }
    }

    fn get(&self, key: &str) -> &str {
        for (k, v) in &self.pairs {
            if k == key {
                return v.as_str();
            }
        }
        ""
    }
}

fn header_str<'a>(headers: &'a HeaderMap, name: &axum::http::HeaderName) -> &'a str {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
}

pub(crate) fn fingerprint(hash: &str) -> String {
    if hash.len() < 12 {
        hash.to_string()
    } else {
        hash[..12].to_string()
    }
}

fn timeout_seconds(raw: &str) -> u64 {
    let n = raw.parse::<i64>().unwrap_or(0);
    let clamped = if n <= 0 { 120 } else { n.min(240) };
    clamped as u64
}

fn canonical_uuid(id: &str) -> bool {
    match uuid::Uuid::parse_str(id) {
        Ok(parsed) => parsed.to_string() == id.to_ascii_lowercase(),
        Err(_) => false,
    }
}

/// Validates that `id` is a canonical UUID and exists in the metadata store.
async fn require_run(
    s: &Server,
    method: &str,
    path: &str,
    id: &str,
) -> Result<(), Response<Body>> {
    if !canonical_uuid(id) {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            "invalid_run_id",
            "run ID must be a canonical UUID",
        ));
    }
    let st = Arc::clone(&s.store);
    let id_owned = id.to_string();
    match tokio::task::spawn_blocking(move || st.read_run(&id_owned)).await {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(StoreError::NotFound)) => Err(error_response(
            StatusCode::NOT_FOUND,
            "not_found",
            "run not found",
        )),
        Ok(Err(err)) => Err(internal_error(method, path, err)),
        Err(err) => Err(internal_error(method, path, err)),
    }
}

/// Runs post-commit reconciliation detached from caller cancellation, with
/// bounded retries and exponential backoff matching Go's `reconcileCommitted`.
pub(crate) async fn reconcile_committed(s: Arc<Server>) -> Result<(), String> {
    let handle = tokio::spawn(async move {
        let Some(reconcile) = s.hooks.reconcile.clone() else {
            return Ok(());
        };
        let backoff = s.reconcile_backoff();
        let mut last_err = String::new();
        for attempt in 0..RECONCILE_ATTEMPTS {
            if attempt > 0 {
                if s.is_closing() {
                    break;
                }
                let delay = backoff
                    .checked_mul(1u32 << (attempt - 1))
                    .unwrap_or(backoff);
                tokio::time::sleep(delay).await;
            }
            // The hook bounds its own preparation. Once it has started to replace
            // workers it may wait out their grace period, and must not be
            // dropped there: the stopped workers would stay down.
            match (reconcile)().await {
                Ok(()) => return Ok(()),
                Err(err) => {
                    log_warn!(
                        "post-commit reconcile failed",
                        "attempt" => attempt + 1,
                        "error" => &err
                    );
                    last_err = err;
                }
            }
        }
        Err(last_err)
    });
    match handle.await {
        Ok(res) => res,
        Err(err) => Err(format!("reconcile task failed: {err}")),
    }
}

fn validate_alerts(s: &Server, defs: &[Definition]) -> Result<(), String> {
    let Some(list_fn) = s.hooks.alert_channels.as_ref() else {
        return Ok(());
    };
    let available: HashSet<String> = (list_fn)().into_iter().map(|ch| ch.name).collect();
    for def in defs {
        let Some(alerts) = def.alerts.as_ref() else {
            continue;
        };
        let mut seen = HashSet::with_capacity(alerts.len());
        for name in alerts {
            if !available.contains(name) {
                return Err(format!("{}.alerts: unknown channel {:?}", def.name, name));
            }
            if !seen.insert(name.as_str()) {
                return Err(format!("{}.alerts: duplicate channel {:?}", def.name, name));
            }
        }
    }
    Ok(())
}

// ============================================================================
// Health, Readiness, OpenAPI & Daemon Metadata
// ============================================================================

pub(crate) async fn healthz() -> Response<Body> {
    plain_response(StatusCode::OK, "ok\n")
}

pub(crate) async fn readyz(State(s): State<Arc<Server>>) -> Response<Body> {
    if !s.is_ready() {
        return error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "not_ready",
            "daemon is not ready",
        );
    }
    plain_response(StatusCode::OK, "ready\n")
}

pub(crate) async fn openapi(State(s): State<Arc<Server>>) -> Response<Body> {
    let body = s.openapi_bytes();
    let mut resp = Response::new(Body::from(body));
    *resp.status_mut() = StatusCode::OK;
    resp.headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    resp
}

pub(crate) async fn daemon(State(s): State<Arc<Server>>) -> Response<Body> {
    let mut capabilities = vec!["local", "file-logs", "sqlite-log-archive"];
    // SAFETY: geteuid has no preconditions or side effects.
    if unsafe { libc::geteuid() } == 0 {
        capabilities.push("run-as");
    }

    let tcp_enabled = s.tcp_enabled();
    let token_fp = if tcp_enabled {
        let fp = fingerprint(&s.current_token_hash());
        if fp.is_empty() { None } else { Some(fp) }
    } else {
        None
    };
    let tz = s.current_timezone();

    let (meta_writer, meta_reader) = s.store.pool_stats();
    let mut databases = serde_json::Map::new();
    databases.insert(
        "metadata".to_string(),
        serde_json::to_value(PoolPair {
            writer: meta_writer,
            reader: meta_reader,
        })
        .unwrap_or(serde_json::Value::Null),
    );
    if let Some((lw, lr)) = s.logs.archive_pool_stats() {
        databases.insert(
            "logs".to_string(),
            serde_json::to_value(PoolPair {
                writer: lw,
                reader: lr,
            })
            .unwrap_or(serde_json::Value::Null),
        );
    }

    let logs = Arc::clone(&s.logs);
    let exec = Arc::clone(&s.exec);
    let store = Arc::clone(&s.store);
    let read_only = store.read_only();

    let diag_result = tokio::task::spawn_blocking(move || {
        let log_backlog = logs.archive_backlog();
        let log_archive = logs.archive_stats();
        let log_storage = logs.diagnostics(None);
        let persistence = exec.persistence_lag();
        let pending = exec.diagnostics();
        let exhaustions = store.worker_exhaustions();
        (
            log_backlog,
            log_archive,
            log_storage,
            persistence,
            pending,
            exhaustions,
        )
    })
    .await;

    let (log_backlog, log_archive, log_storage, persistence, pending, exhaustions) =
        match diag_result {
            Ok(v) => v,
            Err(err) => return internal_error("GET", "/api/v1/daemon", err),
        };

    let mut diagnostics = serde_json::Map::new();
    diagnostics.insert("databases".to_string(), serde_json::Value::Object(databases));
    diagnostics.insert(
        "log_archive_backlog".to_string(),
        serde_json::json!(log_backlog),
    );
    diagnostics.insert(
        "log_archive".to_string(),
        serde_json::to_value(log_archive).unwrap_or(serde_json::Value::Null),
    );
    diagnostics.insert(
        "log_storage".to_string(),
        serde_json::to_value(log_storage).unwrap_or(serde_json::Value::Null),
    );
    diagnostics.insert(
        "terminal_persistence".to_string(),
        serde_json::to_value(persistence).unwrap_or(serde_json::Value::Null),
    );
    diagnostics.insert(
        "execution_queue".to_string(),
        serde_json::to_value(pending.execution_queue).unwrap_or(serde_json::Value::Null),
    );
    diagnostics.insert(
        "pending_retries".to_string(),
        serde_json::json!({
            "count": pending.pending_retries,
            "max": pending.max_pending_retries,
            "dropped": pending.retries_dropped,
        }),
    );
    diagnostics.insert(
        "finalizers".to_string(),
        serde_json::json!({
            "background": pending.finalizers,
            "inline": pending.inline_finalizers,
            "max": pending.max_finalizers,
        }),
    );
    diagnostics.insert(
        "run_history".to_string(),
        serde_json::json!({
            "storage_degraded": pending.storage_degraded || read_only,
            "read_only": read_only,
            "deferred": pending.history_deferred,
            "dropped": pending.history_dropped,
            "pending": pending.finalizers,
        }),
    );

    let mut info = serde_json::Map::new();
    info.insert(
        "version".to_string(),
        serde_json::Value::String(s.version.clone()),
    );
    info.insert(
        "schema_version".to_string(),
        serde_json::json!(store::SCHEMA_VERSION),
    );
    info.insert(
        "uptime_s".to_string(),
        serde_json::json!(s.started.elapsed().as_secs() as i64),
    );
    info.insert("capabilities".to_string(), serde_json::json!(capabilities));
    info.insert("tcp_enabled".to_string(), serde_json::json!(tcp_enabled));
    if let Some(fp) = token_fp {
        info.insert(
            "token_fingerprint".to_string(),
            serde_json::Value::String(fp),
        );
    }
    if let Some(zone) = tz {
        info.insert("timezone".to_string(), serde_json::Value::String(zone));
    }
    match exhaustions {
        Ok(map) => {
            info.insert(
                "worker_exhaustions".to_string(),
                serde_json::to_value(map).unwrap_or(serde_json::Value::Null),
            );
        }
        Err(err) => {
            info.insert(
                "worker_exhaustions_error".to_string(),
                serde_json::Value::String(err.to_string()),
            );
        }
    }
    info.insert(
        "diagnostics".to_string(),
        serde_json::Value::Object(diagnostics),
    );

    json_response(StatusCode::OK, &serde_json::Value::Object(info))
}

pub(crate) async fn reload_handler(State(s): State<Arc<Server>>) -> Response<Body> {
    if let Some(reload) = s.hooks.reload.as_ref() {
        if let Err(err) = (reload)().await {
            return error_response(StatusCode::UNPROCESSABLE_ENTITY, "validation_failed", &err);
        }
    }
    json_response(StatusCode::OK, &serde_json::json!({ "reloaded": true }))
}

// ============================================================================
// Jobs & Definitions CRUD
// ============================================================================

#[derive(Serialize)]
struct ItemsEnvelope<'a, T: Serialize> {
    items: &'a [T],
}

#[derive(Serialize)]
struct RunsEnvelope<'a> {
    items: &'a [Run],
    next_before: &'a str,
}

pub(crate) async fn list_jobs(State(s): State<Arc<Server>>) -> Response<Body> {
    let st = Arc::clone(&s.store);
    let loaded = tokio::task::spawn_blocking(move || {
        let defs = st.read_definitions()?;
        let next = st.schedule_next_batch()?;
        Ok::<_, StoreError>((defs, next))
    })
    .await;

    let (defs, next_by_def) = match loaded {
        Ok(Ok(v)) => v,
        Ok(Err(err)) => return internal_error("GET", "/api/v1/jobs", err),
        Err(err) => return internal_error("GET", "/api/v1/jobs", err),
    };

    let worker_names: Vec<String> = defs
        .iter()
        .filter(|d| d.kind == KIND_WORKER)
        .map(|d| d.name.clone())
        .collect();

    let states = match s.superv.read_states(&worker_names).await {
        Ok(st) => st,
        Err(err) => return internal_error("GET", "/api/v1/jobs", err),
    };

    let mut items = Vec::with_capacity(defs.len());
    for mut d in defs {
        let worker_state = states.get(&d.name).cloned();
        if d.kind == KIND_JOB && d.is_enabled() && !d.schedule.is_empty() {
            d.next_fire_at = next_by_def.get(&d.id).copied();
        } else {
            d.next_fire_at = None;
        }
        items.push(JobListItem {
            definition: d,
            worker_state,
        });
    }

    json_response(StatusCode::OK, &ItemsEnvelope { items: &items })
}

pub(crate) async fn get_job(
    State(s): State<Arc<Server>>,
    Path(name): Path<String>,
) -> Response<Body> {
    let path_str = format!("/api/v1/jobs/{name}");
    let st = Arc::clone(&s.store);
    let name_q = name.clone();
    let res = tokio::task::spawn_blocking(move || st.read_definition(&name_q)).await;

    let (d, hash) = match res {
        Ok(Ok(v)) => v,
        Ok(Err(StoreError::NotFound)) => {
            return error_response(StatusCode::NOT_FOUND, "not_found", "definition not found");
        }
        Ok(Err(err)) => return internal_error("GET", &path_str, err),
        Err(err) => return internal_error("GET", &path_str, err),
    };

    let defaults = s.current_job_defaults();
    let editable = config::editable_input(&d, Some(&defaults));
    let active_runs = s.exec.active_count(&d.name);

    let mut body = serde_json::Map::new();
    body.insert(
        "definition".to_string(),
        serde_json::to_value(editable).unwrap_or(serde_json::Value::Null),
    );
    body.insert("hash".to_string(), serde_json::Value::String(hash));
    body.insert("active_runs".to_string(), serde_json::json!(active_runs));

    if d.kind == KIND_JOB && d.is_enabled() && !d.schedule.is_empty() {
        let st = Arc::clone(&s.store);
        let def_id = d.id;
        let next_res = tokio::task::spawn_blocking(move || st.schedule_next(def_id)).await;
        match next_res {
            Ok(Ok(Some(next))) => {
                body.insert(
                    "next_fire_at".to_string(),
                    serde_json::Value::String(model::format_rfc3339_nano(&next)),
                );
            }
            Ok(Ok(None)) | Ok(Err(StoreError::NotFound)) => {}
            Ok(Err(err)) => {
                return internal_error(
                    "GET",
                    &path_str,
                    format!("read definition {} next fire: {err}", d.name),
                );
            }
            Err(err) => return internal_error("GET", &path_str, err),
        }
    }

    if d.kind == KIND_WORKER {
        match s.superv.read_states(std::slice::from_ref(&d.name)).await {
            Ok(states) => {
                let st = states.get(&d.name).cloned().unwrap_or_default();
                body.insert(
                    "worker_state".to_string(),
                    serde_json::to_value(st).unwrap_or(serde_json::Value::Null),
                );
            }
            Err(err) => return internal_error("GET", &path_str, err),
        }
    }

    let mut resp = json_response(StatusCode::OK, &serde_json::Value::Object(body));
    if let Ok(etag) = HeaderValue::from_str(&d.revision.to_string()) {
        resp.headers_mut().insert(ETAG, etag);
    }
    resp
}

pub(crate) async fn post_job(State(s): State<Arc<Server>>, req: Request<Body>) -> Response<Body> {
    put_job_inner(s, None, req).await
}

pub(crate) async fn put_job(
    State(s): State<Arc<Server>>,
    Path(name): Path<String>,
    req: Request<Body>,
) -> Response<Body> {
    put_job_inner(s, Some(name), req).await
}

async fn put_job_inner(
    s: Arc<Server>,
    path_name: Option<String>,
    req: Request<Body>,
) -> Response<Body> {
    let method = req.method().as_str().to_string();
    let path_str = req.uri().path().to_string();
    let headers = req.headers().clone();

    let mut input: DefinitionInput = match decode_json_body(req.into_body()).await {
        Ok(v) => v,
        Err(err) => {
            return error_response(StatusCode::UNPROCESSABLE_ENTITY, "validation_failed", &err);
        }
    };

    if let Some(name) = path_name {
        if !name.is_empty() {
            input.definition.name = name;
        }
    }
    if input.definition.kind.is_empty() {
        input.definition.kind = KIND_JOB.to_string();
    }
    input.definition.source.clear();

    let defaults = s.current_job_defaults();
    let d = match config::validate_definition_input(input, Some(&defaults)) {
        Ok(d) => d,
        Err(err) => {
            return error_response(StatusCode::UNPROCESSABLE_ENTITY, "validation_failed", &err);
        }
    };

    if let Err(err) = validate_alerts(&s, std::slice::from_ref(&d)) {
        return error_response(StatusCode::UNPROCESSABLE_ENTITY, "validation_failed", &err);
    }

    let if_none_match = header_str(&headers, &IF_NONE_MATCH);
    let if_match = header_str(&headers, &IF_MATCH);
    let create_only = !if_none_match.is_empty();
    if create_only && if_none_match != "*" {
        return error_response(
            StatusCode::BAD_REQUEST,
            "invalid_precondition",
            "If-None-Match must be *",
        );
    }
    if create_only && !if_match.is_empty() {
        return error_response(
            StatusCode::BAD_REQUEST,
            "invalid_precondition",
            "If-Match and If-None-Match cannot be combined",
        );
    }

    let mut expected = 0i64;
    if !if_match.is_empty() {
        let trimmed = if_match.trim_matches('"');
        match trimmed.parse::<i64>() {
            Ok(v) if v > 0 => expected = v,
            _ => {
                return error_response(
                    StatusCode::BAD_REQUEST,
                    "invalid_precondition",
                    "If-Match must be a positive revision",
                );
            }
        }
    }

    let def_name = d.name.clone();
    let st = Arc::clone(&s.store);
    let saved_res = tokio::task::spawn_blocking(move || {
        if create_only {
            st.create_definition(d, "api")
        } else {
            st.put_definition(d, expected, "api")
        }
    })
    .await;

    let saved = match saved_res {
        Ok(Ok(saved)) => saved,
        Ok(Err(StoreError::ReadOnly)) => {
            return error_response(
                StatusCode::FORBIDDEN,
                "read_only",
                &StoreError::ReadOnly.to_string(),
            );
        }
        Ok(Err(err @ StoreError::UnknownAlertChannel(_))) => {
            return error_response(
                StatusCode::UNPROCESSABLE_ENTITY,
                "validation_failed",
                &err.to_string(),
            );
        }
        Ok(Err(StoreError::RevisionConflict)) => {
            return error_response(
                StatusCode::PRECONDITION_FAILED,
                "revision_conflict",
                &StoreError::RevisionConflict.to_string(),
            );
        }
        Ok(Err(err)) => {
            return internal_error(&method, &path_str, format!("save definition {def_name}: {err}"));
        }
        Err(err) => return internal_error(&method, &path_str, err),
    };

    if let Err(err) = reconcile_committed(Arc::clone(&s)).await {
        return internal_error(
            &method,
            &path_str,
            format!("reconcile saved definition {def_name}: {err}"),
        );
    }

    json_response(StatusCode::OK, &saved)
}

pub(crate) async fn delete_job(
    State(s): State<Arc<Server>>,
    Path(name): Path<String>,
) -> Response<Body> {
    let path_str = format!("/api/v1/jobs/{name}");
    let st = Arc::clone(&s.store);
    let name_q = name.clone();
    let res = tokio::task::spawn_blocking(move || st.delete_definition(&name_q, "api")).await;

    match res {
        Ok(Ok(())) => {}
        Ok(Err(StoreError::ReadOnly)) => {
            return error_response(
                StatusCode::FORBIDDEN,
                "read_only",
                &StoreError::ReadOnly.to_string(),
            );
        }
        Ok(Err(StoreError::NotFound)) => {
            return error_response(StatusCode::NOT_FOUND, "not_found", "definition not found");
        }
        Ok(Err(err)) => {
            return internal_error("DELETE", &path_str, format!("delete definition {name}: {err}"));
        }
        Err(err) => return internal_error("DELETE", &path_str, err),
    }

    if let Err(err) = reconcile_committed(Arc::clone(&s)).await {
        return internal_error("DELETE", &path_str, err);
    }

    json_response(StatusCode::OK, &serde_json::json!({ "deleted": true }))
}

pub(crate) async fn enable_job(
    State(s): State<Arc<Server>>,
    Path(name): Path<String>,
) -> Response<Body> {
    set_job_enabled(s, name, true).await
}

pub(crate) async fn disable_job(
    State(s): State<Arc<Server>>,
    Path(name): Path<String>,
) -> Response<Body> {
    set_job_enabled(s, name, false).await
}

async fn set_job_enabled(s: Arc<Server>, name: String, enabled: bool) -> Response<Body> {
    let action = if enabled { "enable" } else { "disable" };
    let path_str = format!("/api/v1/jobs/{name}/{action}");
    let st = Arc::clone(&s.store);
    let name_q = name.clone();
    let res = tokio::task::spawn_blocking(move || st.set_enabled(&name_q, enabled)).await;

    match res {
        Ok(Ok(())) => {}
        Ok(Err(StoreError::ReadOnly)) => {
            return error_response(
                StatusCode::FORBIDDEN,
                "read_only",
                &StoreError::ReadOnly.to_string(),
            );
        }
        Ok(Err(StoreError::NotFound)) => {
            return error_response(StatusCode::NOT_FOUND, "not_found", "definition not found");
        }
        Ok(Err(err)) => {
            return internal_error(
                "POST",
                &path_str,
                format!("set definition {name} enabled={enabled}: {err}"),
            );
        }
        Err(err) => return internal_error("POST", &path_str, err),
    }

    if let Err(err) = reconcile_committed(Arc::clone(&s)).await {
        return internal_error("POST", &path_str, err);
    }

    json_response(StatusCode::OK, &serde_json::json!({ "enabled": enabled }))
}

// ============================================================================
// Job Trigger (Idempotency + Wait)
// ============================================================================

struct TriggerHttpError {
    status: StatusCode,
    code: &'static str,
    msg: String,
    cause: Option<String>,
    retry_after: Option<u64>,
}

async fn begin_trigger(
    s: &Server,
    name: &str,
    key: &str,
    request_hash: &str,
) -> Result<(Run, bool), TriggerHttpError> {
    let _idem_guard = s.idem_mu.lock().await;

    if !key.is_empty() {
        let st = Arc::clone(&s.store);
        let key_s = key.to_string();
        let hash_s = request_hash.to_string();
        let existing_id = tokio::task::spawn_blocking(move || {
            st.idempotent_run("admin", "trigger", &key_s, &hash_s)
        })
        .await;

        match existing_id {
            Ok(Ok(id)) => {
                let st2 = Arc::clone(&s.store);
                let id_s = id.clone();
                match tokio::task::spawn_blocking(move || st2.run(&id_s)).await {
                    Ok(Ok(existing)) => return Ok((existing, true)),
                    Ok(Err(err)) => {
                        return Err(TriggerHttpError {
                            status: StatusCode::INTERNAL_SERVER_ERROR,
                            code: "internal_error",
                            msg: "internal server error".to_string(),
                            cause: Some(format!("read replayed run {id}: {err}")),
                            retry_after: None,
                        });
                    }
                    Err(err) => {
                        return Err(TriggerHttpError {
                            status: StatusCode::INTERNAL_SERVER_ERROR,
                            code: "internal_error",
                            msg: "internal server error".to_string(),
                            cause: Some(format!("read replayed run {id}: {err}")),
                            retry_after: None,
                        });
                    }
                }
            }
            Ok(Err(err @ (StoreError::IdempotencyConflict | StoreError::IdempotencyKeyExists))) => {
                return Err(TriggerHttpError {
                    status: StatusCode::CONFLICT,
                    code: "idempotency_conflict",
                    msg: err.to_string(),
                    cause: None,
                    retry_after: None,
                });
            }
            Ok(Err(StoreError::NotFound)) => {}
            Ok(Err(err)) => {
                return Err(TriggerHttpError {
                    status: StatusCode::INTERNAL_SERVER_ERROR,
                    code: "internal_error",
                    msg: "internal server error".to_string(),
                    cause: Some(format!("read trigger idempotency key: {err}")),
                    retry_after: None,
                });
            }
            Err(err) => {
                return Err(TriggerHttpError {
                    status: StatusCode::INTERNAL_SERVER_ERROR,
                    code: "internal_error",
                    msg: "internal server error".to_string(),
                    cause: Some(format!("read trigger idempotency key: {err}")),
                    retry_after: None,
                });
            }
        }
    }

    let st = Arc::clone(&s.store);
    let name_s = name.to_string();
    let def_res = tokio::task::spawn_blocking(move || st.definition(&name_s)).await;
    let (d, hash) = match def_res {
        Ok(Ok(v)) => v,
        Ok(Err(StoreError::NotFound)) => {
            return Err(TriggerHttpError {
                status: StatusCode::NOT_FOUND,
                code: "not_found",
                msg: "definition not found".to_string(),
                cause: None,
                retry_after: None,
            });
        }
        Ok(Err(err)) => {
            return Err(TriggerHttpError {
                status: StatusCode::INTERNAL_SERVER_ERROR,
                code: "internal_error",
                msg: "internal server error".to_string(),
                cause: Some(format!("read triggered definition {name}: {err}")),
                retry_after: None,
            });
        }
        Err(err) => {
            return Err(TriggerHttpError {
                status: StatusCode::INTERNAL_SERVER_ERROR,
                code: "internal_error",
                msg: "internal server error".to_string(),
                cause: Some(format!("read triggered definition {name}: {err}")),
                retry_after: None,
            });
        }
    };

    if d.source == SOURCE_CONFIG {
        return Err(TriggerHttpError {
            status: StatusCode::FORBIDDEN,
            code: "read_only",
            msg: "config-owned definition is view only".to_string(),
            cause: None,
            retry_after: None,
        });
    }
    if d.kind == KIND_WORKER {
        return Err(TriggerHttpError {
            status: StatusCode::CONFLICT,
            code: "trigger_rejected",
            msg: "workers must be controlled through worker lifecycle endpoints".to_string(),
            cause: None,
            retry_after: None,
        });
    }

    let triggered = if !key.is_empty() {
        let idem = Idempotency {
            principal: "admin".to_string(),
            operation: "trigger".to_string(),
            key: key.to_string(),
            request_hash: request_hash.to_string(),
        };
        s.exec
            .trigger_idempotent(d, hash, "manual", None, Some(idem))
            .await
    } else {
        s.exec
            .trigger(d, hash, "manual", None)
            .await
            .map(|r| (r, false))
    };

    match triggered {
        Ok(pair) => Ok(pair),
        Err(
            err @ (ExecutorError::IdempotencyConflict
            | ExecutorError::Store(
                StoreError::IdempotencyConflict | StoreError::IdempotencyKeyExists,
            )),
        ) => Err(TriggerHttpError {
            status: StatusCode::CONFLICT,
            code: "idempotency_conflict",
            msg: err.to_string(),
            cause: None,
            retry_after: None,
        }),
        Err(err @ ExecutorError::Disabled) => Err(TriggerHttpError {
            status: StatusCode::CONFLICT,
            code: "trigger_rejected",
            msg: err.to_string(),
            cause: None,
            retry_after: None,
        }),
        Err(ExecutorError::Shutdown) => Err(TriggerHttpError {
            status: StatusCode::SERVICE_UNAVAILABLE,
            code: "not_ready",
            msg: "daemon is shutting down".to_string(),
            cause: None,
            retry_after: None,
        }),
        Err(err @ ExecutorError::QueueFull) => Err(TriggerHttpError {
            status: StatusCode::TOO_MANY_REQUESTS,
            code: "queue_full",
            msg: err.to_string(),
            cause: None,
            retry_after: Some(30),
        }),
        Err(ExecutorError::QueueUnavailable) => Err(TriggerHttpError {
            status: StatusCode::SERVICE_UNAVAILABLE,
            code: "queue_unavailable",
            msg: "execution queue storage is unavailable".to_string(),
            cause: None,
            retry_after: Some(5),
        }),
        Err(err) => Err(TriggerHttpError {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            code: "internal_error",
            msg: "internal server error".to_string(),
            cause: Some(format!("trigger definition {name}: {err}")),
            retry_after: None,
        }),
    }
}

pub(crate) async fn trigger_job(
    State(s): State<Arc<Server>>,
    Extension(ClientGone(gone)): Extension<ClientGone>,
    Path(name): Path<String>,
    headers: HeaderMap,
    uri: Uri,
) -> Response<Body> {
    let path_str = format!("/api/v1/jobs/{name}/trigger");
    let key = headers.get("Idempotency-Key").map_or(&b""[..], |v| v.as_bytes());
    let Ok(key) = std::str::from_utf8(key) else {
        // Never fall back to "no key": the caller relies on it to run once.
        return error_response(
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid_idempotency_key",
            "Idempotency-Key must be valid UTF-8",
        );
    };
    let request_hash = sha256_hex(name.as_bytes());

    let (mut run, replayed) = match begin_trigger(&s, &name, key, &request_hash).await {
        Ok(v) => v,
        Err(herr) => {
            if let Some(cause) = herr.cause {
                return internal_error("POST", &path_str, cause);
            }
            let mut resp = error_response(herr.status, herr.code, &herr.msg);
            if let Some(secs) = herr.retry_after {
                if let Ok(val) = HeaderValue::from_str(&secs.to_string()) {
                    resp.headers_mut().insert(RETRY_AFTER, val);
                }
            }
            return resp;
        }
    };

    if replayed {
        return json_response(StatusCode::OK, &run);
    }

    let query = QueryParams::from_uri(&uri);
    if query.get("wait") == "true" {
        let timeout = Duration::from_secs(timeout_seconds(query.get("timeout")));
        run = wait_for_run(&s, &gone, run, timeout).await;
        if model::is_terminal(&run.status) {
            return json_response(StatusCode::OK, &run);
        }
    }

    json_response(StatusCode::ACCEPTED, &run)
}

async fn wait_for_run(
    s: &Server,
    gone: &CancellationToken,
    mut run: Run,
    timeout: Duration,
) -> Run {
    let deadline = tokio::time::Instant::now() + timeout;
    let poll_interval = s.queued_wait_poll();
    loop {
        if s.is_closing() {
            return run;
        }
        let maybe_rx = s.exec.wait(&run.id);
        let waited = maybe_rx.is_some();
        if let Some(mut rx) = maybe_rx {
            let wait_done = async {
                loop {
                    if *rx.borrow_and_update() {
                        break;
                    }
                    if rx.changed().await.is_err() {
                        break;
                    }
                }
            };
            tokio::select! {
                _ = wait_done => {}
                _ = s.shutdown_token().cancelled() => return run,
                _ = gone.cancelled() => return run,
                _ = tokio::time::sleep_until(deadline) => return run,
            }
        }

        let st = Arc::clone(&s.store);
        let id_s = run.id.clone();
        let current = match tokio::task::spawn_blocking(move || st.read_run(&id_s)).await {
            Ok(Ok(cur)) => cur,
            Ok(Err(err)) => {
                log_error!("read completed trigger run failed", "run" => &run.id, "error" => err);
                return run;
            }
            Err(err) => {
                log_error!("read completed trigger run failed", "run" => &run.id, "error" => err);
                return run;
            }
        };

        if model::is_terminal(&current.status) {
            return current;
        }

        if !waited && current.status == "running" {
            run = current;
            if s.exec.wait(&run.id).is_some() {
                continue;
            }
            let st2 = Arc::clone(&s.store);
            let id2 = run.id.clone();
            if let Ok(Ok(latest)) =
                tokio::task::spawn_blocking(move || st2.read_run(&id2)).await
            {
                if model::is_terminal(&latest.status) {
                    return latest;
                }
            }
            return run;
        }

        if current.status != "queued" && current.status != "pending" {
            return current;
        }
        run = current;

        tokio::select! {
            _ = tokio::time::sleep(poll_interval) => {}
            _ = s.shutdown_token().cancelled() => return run,
            _ = gone.cancelled() => return run,
            _ = tokio::time::sleep_until(deadline) => return run,
        }
    }
}

// ============================================================================
// Worker Lifecycle & States
// ============================================================================

pub(crate) async fn worker_states(State(s): State<Arc<Server>>) -> Response<Body> {
    let st = Arc::clone(&s.store);
    let defs = match tokio::task::spawn_blocking(move || st.read_definitions()).await {
        Ok(Ok(defs)) => defs,
        Ok(Err(err)) => return internal_error("GET", "/api/v1/workers/states", err),
        Err(err) => return internal_error("GET", "/api/v1/workers/states", err),
    };

    let names: Vec<String> = defs
        .into_iter()
        .filter(|d| d.kind == KIND_WORKER)
        .map(|d| d.name)
        .collect();

    match s.superv.read_states(&names).await {
        Ok(states) => json_response(StatusCode::OK, &serde_json::json!({ "items": states })),
        Err(err) => internal_error("GET", "/api/v1/workers/states", err),
    }
}

async fn load_worker_definition(
    s: &Server,
    method: &str,
    path: &str,
    name: &str,
) -> Result<Definition, Response<Body>> {
    let st = Arc::clone(&s.store);
    let name_s = name.to_string();
    match tokio::task::spawn_blocking(move || st.definition(&name_s)).await {
        Ok(Ok((d, _))) if d.kind == KIND_WORKER => Ok(d),
        Ok(Ok(_)) | Ok(Err(StoreError::NotFound)) => {
            Err(error_response(StatusCode::NOT_FOUND, "not_found", "worker not found"))
        }
        Ok(Err(err)) => Err(internal_error(
            method,
            path,
            format!("read worker definition {name}: {err}"),
        )),
        Err(err) => Err(internal_error(method, path, err)),
    }
}

pub(crate) async fn worker_start(
    State(s): State<Arc<Server>>,
    Path(name): Path<String>,
) -> Response<Body> {
    let path = format!("/api/v1/workers/{name}/start");
    let d = match load_worker_definition(&s, "POST", &path, &name).await {
        Ok(d) => d,
        Err(resp) => return resp,
    };
    if let Err(err) = s.superv.start_definition(d).await {
        return internal_error("POST", &path, err);
    }
    json_response(StatusCode::ACCEPTED, &serde_json::json!({ "starting": true }))
}

pub(crate) async fn worker_stop(
    State(s): State<Arc<Server>>,
    Path(name): Path<String>,
) -> Response<Body> {
    let path = format!("/api/v1/workers/{name}/stop");
    if let Err(resp) = load_worker_definition(&s, "POST", &path, &name).await {
        return resp;
    }
    match s.superv.stop(&name).await {
        Ok(()) | Err(ExecutorError::NotFound) => {}
        Err(err) => return internal_error("POST", &path, err),
    }
    json_response(StatusCode::ACCEPTED, &serde_json::json!({ "held": true }))
}

pub(crate) async fn worker_restart(
    State(s): State<Arc<Server>>,
    Path(name): Path<String>,
) -> Response<Body> {
    let path = format!("/api/v1/workers/{name}/restart");
    let d = match load_worker_definition(&s, "POST", &path, &name).await {
        Ok(d) => d,
        Err(resp) => return resp,
    };
    if let Err(err) = s.superv.restart(d).await {
        return internal_error("POST", &path, err);
    }
    json_response(
        StatusCode::ACCEPTED,
        &serde_json::json!({ "restarting": true }),
    )
}

// ============================================================================
// Monitor & Metrics
// ============================================================================

pub(crate) async fn monitor(State(s): State<Arc<Server>>) -> Response<Body> {
    let gate = s.read_gate();
    let permit = match gate.acquire(MONITOR_COST, Duration::ZERO, false).await {
        Ok(p) => p,
        Err(ReadGateError::Busy) => {
            return read_failure_response("GET", "/api/v1/monitor", ReadFailure::Busy);
        }
    };

    let result = s
        .monitoring
        .get(&s.exec, Duration::from_secs(2))
        .await;
    drop(permit); // Slow response writers must not hold collection capacity.

    match result {
        Ok(snapshot) => json_response(StatusCode::OK, &snapshot),
        Err(err) => read_failure_response("GET", "/api/v1/monitor", err),
    }
}

pub(crate) fn collect_monitor_snapshot(
    exec: &crate::executor::Service,
    cancel: &CancellationToken,
) -> Result<MonitorSnapshot, ReadFailure> {
    if cancel.is_cancelled() {
        return Err(ReadFailure::Timeout);
    }
    let now = Utc::now();
    let (targets, total) = exec.monitor_targets(MONITOR_LIMIT);
    let daemon_pid = std::process::id() as i32;
    let daemon = procstats::read(daemon_pid, "").ok();
    let (heap_bytes, goroutines) = self_runtime_stats();

    let mut items = Vec::with_capacity(targets.len());
    for target in targets {
        if cancel.is_cancelled() {
            return Err(ReadFailure::Timeout);
        }
        let stats = if target.pid > 0 && !target.start_id.is_empty() {
            procstats::read(target.pid, &target.start_id).ok()
        } else {
            None
        };
        items.push(MonitoredRun { target, stats });
    }

    items.sort_by(|a, b| {
        a.target
            .job
            .cmp(&b.target.job)
            .then_with(|| a.target.run_id.cmp(&b.target.run_id))
    });

    if cancel.is_cancelled() {
        return Err(ReadFailure::Timeout);
    }

    Ok(MonitorSnapshot {
        supported: procstats::SUPPORTED,
        sampled_at: now,
        daemon,
        daemon_pid,
        heap_bytes,
        goroutines,
        truncated: total > items.len(),
        active: total,
        items,
    })
}

#[cfg(target_os = "linux")]
fn self_runtime_stats() -> (u64, usize) {
    let mut heap_bytes = 0u64;
    let mut threads = 0usize;
    if let Ok(s) = std::fs::read_to_string("/proc/self/status") {
        for line in s.lines() {
            if let Some(rest) = line.strip_prefix("RssAnon:") {
                if let Some(kb) = rest.split_whitespace().next().and_then(|v| v.parse::<u64>().ok()) {
                    heap_bytes = kb.saturating_mul(1024);
                }
            } else if let Some(rest) = line.strip_prefix("Threads:") {
                if let Ok(t) = rest.trim().parse::<usize>() {
                    threads = t;
                }
            }
        }
    }
    (heap_bytes, threads)
}

#[cfg(not(target_os = "linux"))]
fn self_runtime_stats() -> (u64, usize) {
    (0, 0)
}

pub(crate) async fn run_metrics(State(s): State<Arc<Server>>, uri: Uri) -> Response<Body> {
    let query = QueryParams::from_uri(&uri);
    let window = match query.get("range") {
        "15m" => Duration::from_secs(15 * 60),
        "1h" => Duration::from_secs(3600),
        "24h" => Duration::from_secs(24 * 3600),
        "7d" => Duration::from_secs(7 * 24 * 3600),
        "30d" => Duration::from_secs(30 * 24 * 3600),
        _ => Duration::from_secs(3600),
    };
    let raw_buckets = query.get("buckets").parse::<i64>().unwrap_or(0);
    let buckets = if raw_buckets == 0 {
        48usize
    } else {
        raw_buckets.clamp(1, 288) as usize
    };

    let key = (window.as_secs(), buckets);
    let srv = Arc::clone(&s);
    let res = s
        .metrics
        .get(key, move || {
            let srv = Arc::clone(&srv);
            async move {
                let gate = srv.read_gate();
                let _permit = gate
                    .acquire(METRICS_COST, READ_ADMIT_WAIT, false)
                    .await
                    .map_err(|_| ReadFailure::Busy)?;
                let work_timeout = gate.work_timeout();
                let st = Arc::clone(&srv.store);
                let now = Utc::now();
                let since = now - chrono::Duration::seconds(window.as_secs() as i64);
                match tokio::time::timeout(
                    work_timeout,
                    tokio::task::spawn_blocking(move || st.run_metrics(since, now, buckets)),
                )
                .await
                {
                    Ok(Ok(Ok(stats))) => Ok(stats),
                    Ok(Ok(Err(err))) => Err(ReadFailure::Internal(err.to_string())),
                    Ok(Err(err)) => Err(ReadFailure::Internal(err.to_string())),
                    Err(_) => Err(ReadFailure::Timeout),
                }
            }
        })
        .await;

    match res {
        Ok(stats) => json_response(StatusCode::OK, &stats),
        Err(err) => read_failure_response("GET", "/api/v1/metrics/runs", err),
    }
}

pub(crate) async fn alert_metrics(State(s): State<Arc<Server>>) -> Response<Body> {
    let st = Arc::clone(&s.store);
    let counts = match tokio::task::spawn_blocking(move || st.alert_metrics()).await {
        Ok(Ok(c)) => c,
        Ok(Err(err)) => return internal_error("GET", "/api/v1/metrics/alerts", err),
        Err(err) => return internal_error("GET", "/api/v1/metrics/alerts", err),
    };
    let depth = s
        .hooks
        .alert_queue_depth
        .as_ref()
        .map(|f| (f)())
        .unwrap_or(0);
    json_response(
        StatusCode::OK,
        &serde_json::json!({ "counts": counts, "queue_depth": depth }),
    )
}

// ============================================================================
// Alert Channels
// ============================================================================

pub(crate) async fn list_alert_channels(State(s): State<Arc<Server>>) -> Response<Body> {
    let items: Vec<AlertChannel> = s
        .hooks
        .alert_channels
        .as_ref()
        .map(|f| (f)().into_iter().map(|ch| ch.redacted()).collect())
        .unwrap_or_default();
    json_response(StatusCode::OK, &ItemsEnvelope { items: &items })
}

pub(crate) async fn put_alert_channel(
    State(s): State<Arc<Server>>,
    Path(name): Path<String>,
    req: Request<Body>,
) -> Response<Body> {
    let path_str = format!("/api/v1/alert-channels/{name}");
    let input: AlertChannelInput = match decode_json_body(req.into_body()).await {
        Ok(v) => v,
        Err(_) => {
            // Decoder errors can quote malformed input; never echo credentials.
            return error_response(
                StatusCode::UNPROCESSABLE_ENTITY,
                "validation_failed",
                "invalid alert channel JSON",
            );
        }
    };

    let mut channel = AlertChannel {
        name: name.clone(),
        channel_type: input.channel_type,
        bot_token: input.bot_token,
        has_bot_token: false,
        chat_id: input.chat_id,
        disable_notification: input.disable_notification,
        batch_window: input.batch_window,
        notify_on: input.notify_on,
    };

    let mut check = channel.clone();
    if check.bot_token.is_empty() {
        if let Some(list_fn) = s.hooks.alert_channels.as_ref() {
            for existing in (list_fn)() {
                if existing.name == channel.name {
                    check.bot_token = existing.bot_token;
                    break;
                }
            }
        }
    }

    if let Err(err) = check.normalize() {
        return error_response(
            StatusCode::UNPROCESSABLE_ENTITY,
            "validation_failed",
            &err.to_string(),
        );
    }

    channel.batch_window = check.batch_window;
    channel.notify_on = check.notify_on.clone();

    let Some(save_fn) = s.hooks.save_alert_channel.as_ref() else {
        return error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "unavailable",
            "alert registry is unavailable",
        );
    };

    match (save_fn)(channel).await {
        Ok(saved) => {
            let mut out = saved.redacted();
            if !check.bot_token.is_empty() {
                out.has_bot_token = true;
            }
            json_response(StatusCode::OK, &out)
        }
        Err(AlertMutationError::Invalid(msg)) => {
            error_response(StatusCode::UNPROCESSABLE_ENTITY, "validation_failed", &msg)
        }
        Err(AlertMutationError::Limit(msg)) => {
            error_response(StatusCode::CONFLICT, "channel_limit", &msg)
        }
        Err(AlertMutationError::ReadOnly(msg)) => {
            error_response(StatusCode::FORBIDDEN, "read_only", &msg)
        }
        Err(err) => internal_error("PUT", &path_str, err),
    }
}

pub(crate) async fn delete_alert_channel(
    State(s): State<Arc<Server>>,
    Path(name): Path<String>,
    uri: Uri,
) -> Response<Body> {
    let path_str = format!("/api/v1/alert-channels/{name}");
    let query = QueryParams::from_uri(&uri);
    let raw = query.get("remove_from_definitions");
    if !raw.is_empty() && raw != "true" && raw != "false" {
        return error_response(
            StatusCode::UNPROCESSABLE_ENTITY,
            "validation_failed",
            "remove_from_definitions must be true or false",
        );
    }

    let Some(delete_fn) = s.hooks.delete_alert_channel.as_ref() else {
        return error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "unavailable",
            "alert registry is unavailable",
        );
    };

    match (delete_fn)(name, raw == "true").await {
        Ok(()) => json_response(StatusCode::OK, &serde_json::json!({ "deleted": true })),
        Err(AlertMutationError::NotFound(_)) => error_response(
            StatusCode::NOT_FOUND,
            "not_found",
            "alert channel not found",
        ),
        Err(AlertMutationError::Referenced(msg)) => {
            error_response(StatusCode::CONFLICT, "channel_referenced", &msg)
        }
        Err(AlertMutationError::ReadOnly(msg)) => {
            // Go returns 409 read_only for config-owned references on DELETE.
            error_response(StatusCode::CONFLICT, "read_only", &msg)
        }
        Err(err) => internal_error("DELETE", &path_str, err),
    }
}

pub(crate) async fn test_alert_channel(
    State(s): State<Arc<Server>>,
    Path(name): Path<String>,
) -> Response<Body> {
    let path_str = format!("/api/v1/alert-channels/{name}/test");
    let found = s
        .hooks
        .alert_channels
        .as_ref()
        .is_some_and(|list_fn| (list_fn)().iter().any(|c| c.name == name));

    let Some(test_fn) = s.hooks.test_alert_channel.as_ref() else {
        return error_response(
            StatusCode::NOT_FOUND,
            "not_found",
            "alert channel not found",
        );
    };

    if !found {
        return error_response(
            StatusCode::NOT_FOUND,
            "not_found",
            "alert channel not found",
        );
    }

    match (test_fn)(name.clone()).await {
        Ok(()) => json_response(StatusCode::OK, &serde_json::json!({ "sent": true })),
        Err(AlertTestError::NotFound(_)) => error_response(
            StatusCode::NOT_FOUND,
            "not_found",
            "alert channel not found",
        ),
        Err(AlertTestError::DeliveryFailed(err)) => {
            log_error!(
                "HTTP request failed",
                "method" => "POST",
                "path" => &path_str,
                "error" => format!("send test alert to channel {name}: {err}")
            );
            error_response(
                StatusCode::BAD_GATEWAY,
                "delivery_failed",
                "alert delivery failed",
            )
        }
    }
}

// ============================================================================
// Runs, Run Alerts, Stop
// ============================================================================

pub(crate) async fn list_runs(State(s): State<Arc<Server>>, uri: Uri) -> Response<Body> {
    let query = QueryParams::from_uri(&uri);
    let raw_limit = query.get("limit").parse::<i64>().unwrap_or(0);
    let limit = if raw_limit == 0 {
        50usize
    } else {
        raw_limit.clamp(1, 500) as usize
    };
    let filter = query.get("filter").to_string();
    match filter.as_str() {
        "" | "failed" | "scheduled" | "manual" | "active" => {}
        _ => {
            return error_response(
                StatusCode::BAD_REQUEST,
                "invalid_filter",
                "unknown run filter",
            );
        }
    }
    let job = query.get("job").to_string();
    let before = query.get("before").to_string();

    let st = Arc::clone(&s.store);
    let res = tokio::task::spawn_blocking(move || {
        st.runs_page(&job, limit + 1, &before, &filter)
    })
    .await;

    let mut runs = match res {
        Ok(Ok(runs)) => runs,
        Ok(Err(StoreError::NotFound)) => {
            return error_response(
                StatusCode::NOT_FOUND,
                "not_found",
                "run cursor not found",
            );
        }
        Ok(Err(err)) => return internal_error("GET", "/api/v1/runs", err),
        Err(err) => return internal_error("GET", "/api/v1/runs", err),
    };

    let mut next_before = String::new();
    if runs.len() > limit {
        runs.truncate(limit);
        if let Some(last) = runs.last() {
            next_before = last.id.clone();
        }
    }

    json_response(
        StatusCode::OK,
        &RunsEnvelope {
            items: &runs,
            next_before: &next_before,
        },
    )
}

pub(crate) async fn get_run(
    State(s): State<Arc<Server>>,
    Path(id): Path<String>,
) -> Response<Body> {
    let path_str = format!("/api/v1/runs/{id}");
    let st = Arc::clone(&s.store);
    let id_q = id.clone();
    match tokio::task::spawn_blocking(move || st.read_run(&id_q)).await {
        Ok(Ok(run)) => json_response(StatusCode::OK, &run),
        Ok(Err(StoreError::NotFound)) => {
            error_response(StatusCode::NOT_FOUND, "not_found", "run not found")
        }
        Ok(Err(err)) => internal_error("GET", &path_str, err),
        Err(err) => internal_error("GET", &path_str, err),
    }
}

pub(crate) async fn run_alerts(
    State(s): State<Arc<Server>>,
    Path(id): Path<String>,
) -> Response<Body> {
    let path_str = format!("/api/v1/runs/{id}/alerts");
    let st = Arc::clone(&s.store);
    let id_q = id.clone();
    let res = tokio::task::spawn_blocking(move || {
        st.read_run(&id_q)?;
        st.run_alerts(&id_q)
    })
    .await;

    match res {
        Ok(Ok(items)) => json_response(StatusCode::OK, &ItemsEnvelope { items: &items }),
        Ok(Err(StoreError::NotFound)) => {
            error_response(StatusCode::NOT_FOUND, "not_found", "run not found")
        }
        Ok(Err(err)) => internal_error("GET", &path_str, err),
        Err(err) => internal_error("GET", &path_str, err),
    }
}

pub(crate) async fn stop_run(
    State(s): State<Arc<Server>>,
    Path(id): Path<String>,
) -> Response<Body> {
    if s.exec.stop(&id).await.is_err() {
        return error_response(StatusCode::NOT_FOUND, "not_found", "active run not found");
    }
    json_response(
        StatusCode::ACCEPTED,
        &serde_json::json!({ "stopping": true }),
    )
}

// ============================================================================
// Run Logs: JSON Page, Raw Streaming Download, SSE Stream
// ============================================================================

pub(crate) async fn run_log(
    State(s): State<Arc<Server>>,
    Path(id): Path<String>,
    uri: Uri,
) -> Response<Body> {
    let path_str = format!("/api/v1/runs/{id}/log");
    if let Err(resp) = require_run(&s, "GET", &path_str, &id).await {
        return resp;
    }

    let query = QueryParams::from_uri(&uri);
    let after = query.get("after").parse::<u64>().unwrap_or(0);
    let raw_limit = query.get("limit").parse::<i64>().unwrap_or(0);
    let limit = if raw_limit <= 0 {
        1000usize
    } else {
        raw_limit as usize
    };

    let gate = s.read_gate();
    let permit = match gate.acquire(LOG_PAGE_COST, READ_ADMIT_WAIT, false).await {
        Ok(p) => p,
        Err(ReadGateError::Busy) => {
            return read_failure_response("GET", &path_str, ReadFailure::Busy);
        }
    };

    let work_timeout = gate.work_timeout();
    let work_cancel = CancellationToken::new();
    let cancel_clone = work_cancel.clone();
    let logs = Arc::clone(&s.logs);
    let id_q = id.clone();

    let res = tokio::time::timeout(
        work_timeout,
        s.logs.io().spawn_blocking(move || {
            // Held by the read itself: one stuck in a stalled disk keeps its slot.
            let _permit = permit;
            logs.read_stream(&id_q, after, limit, Some(&cancel_clone))
        }),
    )
    .await;

    match res {
        Ok(Ok(Ok(frames))) => json_response(StatusCode::OK, &serde_json::json!({ "items": frames })),
        Ok(Ok(Err(err))) if err.is_canceled() => {
            read_failure_response("GET", &path_str, ReadFailure::Timeout)
        }
        Ok(Ok(Err(err))) => internal_error("GET", &path_str, err),
        Ok(Err(err)) => internal_error("GET", &path_str, err),
        Err(_) => {
            work_cancel.cancel();
            read_failure_response("GET", &path_str, ReadFailure::Timeout)
        }
    }
}

fn format_raw_frames(frames: &[Frame]) -> Vec<u8> {
    let mut cap = 0usize;
    for f in frames {
        cap += f.payload.len() + 13;
    }
    let mut buf = Vec::with_capacity(cap);
    for f in frames {
        match f.stream {
            STDERR => buf.extend_from_slice(b"[err] "),
            SYSTEM => buf.extend_from_slice(b"[minicrond] "),
            _ => {}
        }
        buf.extend_from_slice(&f.payload);
        buf.push(b'\n');
    }
    buf
}

async fn read_page_with_timeout(
    logs: &LogStore,
    permit: &Arc<ReadPermit>,
    mut reader: StreamReader,
    after: u64,
    work_timeout: Duration,
) -> (Option<StreamReader>, Result<Vec<Frame>, ReadFailure>) {
    let work_cancel = CancellationToken::new();
    let cancel_clone = work_cancel.clone();
    let permit = Arc::clone(permit);
    let res = tokio::time::timeout(
        work_timeout,
        logs.io().spawn_blocking(move || {
            // Held by the read itself: one stuck in a stalled disk keeps its slot.
            let _permit = permit;
            let out = reader.read(after, STREAM_PAGE_LIMIT, Some(&cancel_clone));
            (reader, out)
        }),
    )
    .await;

    match res {
        Ok(Ok((reader, Ok(frames)))) => (Some(reader), Ok(frames)),
        Ok(Ok((reader, Err(err)))) if err.is_canceled() => (Some(reader), Err(ReadFailure::Timeout)),
        Ok(Ok((reader, Err(err)))) => (Some(reader), Err(ReadFailure::Internal(err.to_string()))),
        Ok(Err(err)) => (None, Err(ReadFailure::Internal(err.to_string()))),
        Err(_) => {
            work_cancel.cancel();
            (None, Err(ReadFailure::Timeout))
        }
    }
}

pub(crate) async fn run_log_raw(
    State(s): State<Arc<Server>>,
    Path(id): Path<String>,
) -> Response<Body> {
    let path_str = format!("/api/v1/runs/{id}/log/raw");
    if let Err(resp) = require_run(&s, "GET", &path_str, &id).await {
        return resp;
    }

    let gate = s.read_gate();
    let permit = match gate.acquire(RAW_PAGE_COST, READ_ADMIT_WAIT, true).await {
        Ok(p) => Arc::new(p),
        Err(ReadGateError::Busy) => {
            return read_failure_response("GET", &path_str, ReadFailure::Busy);
        }
    };
    let work_timeout = gate.work_timeout();
    let reader = s.logs.new_stream_reader(&id);

    // Read the first page before sending response headers so any pre-output
    // failure (timeout, I/O error) still returns a normal JSON error response.
    let (maybe_reader, first_res) = read_page_with_timeout(&s.logs, &permit, reader, 0, work_timeout).await;
    let first_frames = match first_res {
        Ok(frames) => frames,
        Err(err) => {
            drop(permit);
            return read_failure_response("GET", &path_str, err);
        }
    };

    let (tx, rx) = mpsc::channel::<Result<Bytes, io::Error>>(2);

    if first_frames.is_empty() {
        drop(permit);
        drop(tx);
    } else {
        let first_chunk = Bytes::from(format_raw_frames(&first_frames));
        let mut after = first_frames.last().map_or(0, |f| f.sequence);
        let run_id = id.clone();
        let logs = Arc::clone(&s.logs);

        tokio::spawn(async move {
            if tx.send(Ok(first_chunk)).await.is_err() {
                return;
            }
            let Some(mut reader) = maybe_reader else {
                return;
            };
            loop {
                let (next_reader, res) =
                    read_page_with_timeout(&logs, &permit, reader, after, work_timeout).await;
                match res {
                    Ok(frames) => {
                        if frames.is_empty() {
                            return;
                        }
                        after = frames.last().map_or(after, |f| f.sequence);
                        let chunk = Bytes::from(format_raw_frames(&frames));
                        if tx.send(Ok(chunk)).await.is_err() {
                            return;
                        }
                        match next_reader {
                            Some(r) => reader = r,
                            None => return,
                        }
                    }
                    Err(err) => {
                        log_error!(
                            "raw log response failed",
                            "run" => &run_id,
                            "error" => format!("{err:?}")
                        );
                        // Abort the HTTP/1.1 chunked body abnormally so the
                        // client cannot mistake it for a complete download.
                        let _ = tx.send(Err(io::Error::other("raw log read failed"))).await;
                        return;
                    }
                }
            }
        });
    }

    let mut resp = Response::new(Body::from_stream(ReceiverStream::new(rx)));
    *resp.status_mut() = StatusCode::OK;
    let headers = resp.headers_mut();
    headers.insert(
        CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    if let Ok(disp) = HeaderValue::from_str(&format!(r#"attachment; filename="{id}.log""#)) {
        headers.insert(CONTENT_DISPOSITION, disp);
    }
    resp
}

const SSE_CHUNK_FLUSH_BYTES: usize = 64 << 10;

fn append_sse_event<T: Serialize>(
    buf: &mut Vec<u8>,
    event: &str,
    id: u64,
    value: &T,
) -> Result<(), serde_json::Error> {
    use std::io::Write as _;
    let data = to_go_json(value)?;
    let _ = write!(buf, "id: {id}\nevent: {event}\ndata: ");
    buf.extend_from_slice(&data);
    buf.extend_from_slice(b"\n\n");
    Ok(())
}

async fn send_sse_frames(
    tx: &mpsc::Sender<Result<Bytes, io::Error>>,
    after: &mut u64,
    frames: Vec<Frame>,
) -> bool {
    if frames.is_empty() {
        return true;
    }
    let mut buf = Vec::with_capacity(SSE_CHUNK_FLUSH_BYTES + 1024);
    if *after > 0 && frames[0].sequence > *after + 1 {
        let gap = serde_json::json!({
            "after": *after,
            "first": frames[0].sequence,
        });
        let _ = append_sse_event(&mut buf, "gap", frames[0].sequence - 1, &gap);
    }
    for f in frames {
        let seq = f.sequence;
        let _ = append_sse_event(&mut buf, "line", seq, &f);
        *after = seq;
        if buf.len() >= SSE_CHUNK_FLUSH_BYTES {
            let chunk = Bytes::from(std::mem::take(&mut buf));
            if tx.send(Ok(chunk)).await.is_err() {
                return false;
            }
            buf.reserve(SSE_CHUNK_FLUSH_BYTES + 1024);
        }
    }
    if !buf.is_empty() && tx.send(Ok(Bytes::from(buf))).await.is_err() {
        return false;
    }
    true
}

async fn awaiting_start(store: &Arc<store::Store>, id: &str) -> bool {
    let st = Arc::clone(store);
    let id_s = id.to_string();
    match tokio::task::spawn_blocking(move || st.read_run(&id_s)).await {
        Ok(Ok(run)) => run.status == "queued" || run.status == "pending",
        _ => false,
    }
}

async fn read_stream_page(
    s: &Server,
    mut reader: StreamReader,
    after: u64,
) -> Result<(StreamReader, Vec<Frame>), LogStoreError> {
    let permit = Arc::clone(&s.sse_read_slots)
        .acquire_owned()
        .await
        .map_err(|err| LogStoreError::Other(err.to_string()))?;
    s.logs.io().spawn_blocking(move || {
        // Held by the read itself, also after the viewer is gone.
        let _permit = permit;
        let frames = reader.read(after, STREAM_PAGE_LIMIT, None)?;
        Ok::<_, LogStoreError>((reader, frames))
    })
    .await
    .map_err(|err| LogStoreError::Other(err.to_string()))?
}

pub(crate) async fn run_log_stream(
    State(s): State<Arc<Server>>,
    Path(id): Path<String>,
    headers: HeaderMap,
    uri: Uri,
) -> Response<Body> {
    let path_str = format!("/api/v1/runs/{id}/log/stream");
    if let Err(resp) = require_run(&s, "GET", &path_str, &id).await {
        return resp;
    }

    let permit = match Arc::clone(&s.stream_slots).try_acquire_owned() {
        Ok(p) => p,
        Err(_) => {
            return error_response(
                StatusCode::SERVICE_UNAVAILABLE,
                "stream_capacity",
                "too many active log streams",
            );
        }
    };

    let mut after = headers
        .get("Last-Event-ID")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0);
    let query = QueryParams::from_uri(&uri);
    if let Ok(q) = query.get("after").parse::<u64>() {
        if q > after {
            after = q;
        }
    }

    // Perform the initial check/first-page read before sending SSE headers so
    // an immediate read failure still answers with JSON 500 (matching Go's
    // `!started` guard).
    let initial_active = s.logs.active(&id);
    let mut initial_frames: Vec<Frame> = Vec::new();
    let mut reader_opt: Option<StreamReader> = None;

    if initial_active.is_none() || initial_active.as_ref().is_some_and(|w| w.sequence() > after) {
        let reader = s.logs.new_stream_reader(&id);
        match read_stream_page(&s, reader, after).await {
            Ok((reader, frames)) => {
                if !frames.is_empty() {
                    initial_frames = frames;
                    reader_opt = Some(reader);
                } else {
                    drop(reader);
                }
            }
            Err(err) => {
                drop(permit);
                return internal_error("GET", &path_str, err);
            }
        }
    }

    // Capacity 1 provides strict per-stream backpressure so slow or concurrent
    // viewers never accumulate multi-megabyte formatted pages in RAM.
    let (tx, rx) = mpsc::channel::<Result<Bytes, io::Error>>(1);
    let srv = Arc::clone(&s);
    let run_id = id.clone();

    tokio::spawn(async move {
        let _permit = permit;
        let mut last_write = Instant::now();
        let mut backlog_done = false;
        let poll_interval = srv.stream_poll_interval();

        if !initial_frames.is_empty() {
            if !send_sse_frames(&tx, &mut after, initial_frames).await {
                return;
            }
            last_write = Instant::now();
        }

        // Finish draining any remaining initial backlog pages before emitting backlog_done.
        if let Some(mut reader) = reader_opt.take() {
            loop {
                match read_stream_page(&srv, reader, after).await {
                    Ok((next_reader, frames)) => {
                        if frames.is_empty() {
                            drop(next_reader);
                            break;
                        }
                        if !send_sse_frames(&tx, &mut after, frames).await {
                            return;
                        }
                        last_write = Instant::now();
                        reader = next_reader;
                    }
                    Err(_) => return,
                }
            }
        }

        let mut active = initial_active;

        loop {
            if !backlog_done {
                backlog_done = true;
                if tx
                    .send(Ok(Bytes::from_static(b"event: backlog_done\ndata: {}\n\n")))
                    .await
                    .is_err()
                {
                    return;
                }
                last_write = Instant::now();
            }

            if active.is_none() && !awaiting_start(&srv.store, &run_id).await {
                let _ = tx
                    .send(Ok(Bytes::from_static(b"event: done\ndata: {}\n\n")))
                    .await;
                return;
            }

            if last_write.elapsed() >= STREAM_HEARTBEAT_INTERVAL {
                if tx
                    .send(Ok(Bytes::from_static(b": heartbeat\n\n")))
                    .await
                    .is_err()
                {
                    return;
                }
                last_write = Instant::now();
            }

            if srv.is_closing() {
                return;
            }

            tokio::select! {
                _ = tx.closed() => return,
                _ = srv.shutdown_token().cancelled() => return,
                _ = tokio::time::sleep(poll_interval) => {}
            }

            // Look at the writer before reading (exact Go ordering invariant).
            active = srv.logs.active(&run_id);
            if active.is_none() || active.as_ref().is_some_and(|w| w.sequence() > after) {
                let mut reader = srv.logs.new_stream_reader(&run_id);
                loop {
                    match read_stream_page(&srv, reader, after).await {
                        Ok((next_reader, frames)) => {
                            if frames.is_empty() {
                                // Free the zstd decoder while waiting; next poll rebuilds on demand.
                                drop(next_reader);
                                break;
                            }
                            if !send_sse_frames(&tx, &mut after, frames).await {
                                return;
                            }
                            last_write = Instant::now();
                            reader = next_reader;
                        }
                        Err(_) => return,
                    }
                }
            }
        }
    });

    let mut resp = Response::new(Body::from_stream(ReceiverStream::new(rx)));
    *resp.status_mut() = StatusCode::OK;
    let headers = resp.headers_mut();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("text/event-stream"));
    headers.insert(
        CACHE_CONTROL,
        HeaderValue::from_static("no-cache, no-store"),
    );
    resp
}

// ============================================================================
// Token Rotation
// ============================================================================

pub(crate) async fn rotate_token(
    State(s): State<Arc<Server>>,
    Extension(local): Extension<LocalPeer>,
) -> Response<Body> {
    if !s.tcp_enabled() {
        return error_response(
            StatusCode::NOT_FOUND,
            "not_available",
            "bearer tokens are disabled while TCP is disabled",
        );
    }
    if !local.0 {
        return error_response(
            StatusCode::FORBIDDEN,
            "local_only",
            "token rotation requires the Unix socket",
        );
    }
    let srv = Arc::clone(&s);
    match tokio::task::spawn_blocking(move || srv.rotate_token()).await {
        Ok(Ok(token)) => {
            let fp = fingerprint(&s.current_token_hash());
            json_response(
                StatusCode::OK,
                &serde_json::json!({ "token": token, "fingerprint": fp }),
            )
        }
        Ok(Err(err)) => internal_error("POST", "/api/v1/token/rotate", err),
        Err(err) => internal_error("POST", "/api/v1/token/rotate", err),
    }
}

// ============================================================================
// Export & Import
// ============================================================================

pub(crate) async fn export_definitions(State(s): State<Arc<Server>>, uri: Uri) -> Response<Body> {
    let st = Arc::clone(&s.store);
    let defs = match tokio::task::spawn_blocking(move || st.read_definitions()).await {
        Ok(Ok(defs)) => defs,
        Ok(Err(err)) => return internal_error("GET", "/api/v1/export", err),
        Err(err) => return internal_error("GET", "/api/v1/export", err),
    };

    let editable: Vec<Definition> = defs
        .into_iter()
        .filter(|d| d.source != SOURCE_CONFIG)
        .collect();

    let query = QueryParams::from_uri(&uri);
    if query.get("format") == "json" {
        let defaults = s.current_job_defaults();
        let inputs: Vec<DefinitionInput> = editable
            .iter()
            .map(|d| config::editable_input(d, Some(&defaults)))
            .collect();
        return json_response(
            StatusCode::OK,
            &serde_json::json!({ "definitions": inputs }),
        );
    }

    match config::export_toml(&editable) {
        Ok(body) => {
            let mut resp = Response::new(Body::from(body));
            *resp.status_mut() = StatusCode::OK;
            let headers = resp.headers_mut();
            headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/toml"));
            headers.insert(
                CONTENT_DISPOSITION,
                HeaderValue::from_static(r#"attachment; filename="minicrond-export.toml""#),
            );
            resp
        }
        Err(err) => internal_error("GET", "/api/v1/export", err),
    }
}

pub(crate) async fn import_preview(
    State(s): State<Arc<Server>>,
    req: Request<Body>,
) -> Response<Body> {
    let request: ImportRequest = match decode_json_body(req.into_body()).await {
        Ok(r) => r,
        Err(err) => {
            return error_response(StatusCode::UNPROCESSABLE_ENTITY, "validation_failed", &err);
        }
    };

    let defaults = s.current_job_defaults();
    let defs = match config::parse_import(&request.content, Some(&defaults)) {
        Ok(defs) => defs,
        Err(err) => {
            return error_response(StatusCode::UNPROCESSABLE_ENTITY, "validation_failed", &err);
        }
    };

    if let Err(err) = validate_alerts(&s, &defs) {
        return error_response(StatusCode::UNPROCESSABLE_ENTITY, "validation_failed", &err);
    }

    let content_hash = sha256_hex(request.content.as_bytes());
    json_response(
        StatusCode::OK,
        &serde_json::json!({ "content_hash": content_hash, "definitions": defs }),
    )
}

pub(crate) async fn import_apply(
    State(s): State<Arc<Server>>,
    req: Request<Body>,
) -> Response<Body> {
    let request: ImportRequest = match decode_json_body(req.into_body()).await {
        Ok(r) => r,
        Err(err) => {
            return error_response(StatusCode::UNPROCESSABLE_ENTITY, "validation_failed", &err);
        }
    };

    let actual = sha256_hex(request.content.as_bytes());
    let matched = !request.hash.is_empty()
        && actual.len() == request.hash.len()
        && bool::from(actual.as_bytes().ct_eq(request.hash.as_bytes()));
    if !matched {
        return error_response(
            StatusCode::CONFLICT,
            "content_hash_mismatch",
            "apply content does not match preview",
        );
    }

    let defaults = s.current_job_defaults();
    let defs = match config::parse_import(&request.content, Some(&defaults)) {
        Ok(defs) => defs,
        Err(err) => {
            return error_response(StatusCode::UNPROCESSABLE_ENTITY, "validation_failed", &err);
        }
    };

    if let Err(err) = validate_alerts(&s, &defs) {
        return error_response(StatusCode::UNPROCESSABLE_ENTITY, "validation_failed", &err);
    }

    let applied = defs.len();
    let st = Arc::clone(&s.store);
    let import_res =
        tokio::task::spawn_blocking(move || st.import_definitions(&defs, "api:import")).await;

    match import_res {
        Ok(Ok(())) => {}
        Ok(Err(err @ StoreError::UnknownAlertChannel(_))) => {
            return error_response(
                StatusCode::UNPROCESSABLE_ENTITY,
                "validation_failed",
                &err.to_string(),
            );
        }
        Ok(Err(StoreError::ReadOnly)) => {
            return error_response(
                StatusCode::FORBIDDEN,
                "read_only",
                &StoreError::ReadOnly.to_string(),
            );
        }
        Ok(Err(err)) => return internal_error("POST", "/api/v1/import/apply", err),
        Err(err) => return internal_error("POST", "/api/v1/import/apply", err),
    }

    if let Err(err) = reconcile_committed(Arc::clone(&s)).await {
        return internal_error(
            "POST",
            "/api/v1/import/apply",
            format!("reconcile imported definitions: {err}"),
        );
    }

    json_response(
        StatusCode::OK,
        &serde_json::json!({ "content_hash": actual, "applied": applied }),
    )
}

// ============================================================================
// Embedded Static Assets & SPA Fallback
// ============================================================================

pub(crate) async fn serve_asset(
    Path(name): Path<String>,
    headers: HeaderMap,
) -> Response<Body> {
    let Some(asset) = assets::lookup_asset(&name) else {
        return plain_response(StatusCode::NOT_FOUND, "404 page not found\n");
    };

    let accept_encoding = headers.get(ACCEPT_ENCODING).and_then(|v| v.to_str().ok());
    let (body, etag, is_gzip) = asset.select(accept_encoding);

    let mut resp = Response::new(Body::empty());
    let resp_headers = resp.headers_mut();
    resp_headers.insert(CONTENT_TYPE, HeaderValue::from_static(asset.content_type));
    resp_headers.insert(
        CACHE_CONTROL,
        HeaderValue::from_static(assets::ASSET_CACHE_CONTROL),
    );
    resp_headers.insert(VARY, HeaderValue::from_static("Accept-Encoding"));
    if is_gzip {
        resp_headers.insert(CONTENT_ENCODING, HeaderValue::from_static("gzip"));
    }
    if let Ok(val) = HeaderValue::from_str(etag) {
        resp_headers.insert(ETAG, val);
    }

    if headers
        .get(IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok())
        == Some(etag)
    {
        *resp.status_mut() = StatusCode::NOT_MODIFIED;
        return resp;
    }

    *resp.status_mut() = StatusCode::OK;
    *resp.body_mut() = Body::from(body);
    resp
}

pub(crate) async fn ui(State(s): State<Arc<Server>>, uri: Uri) -> Response<Body> {
    if uri.path().starts_with("/api/") {
        return error_response(StatusCode::NOT_FOUND, "not_found", "unknown API endpoint");
    }
    let page = assets::rewrite_index_html(&s.base_path());
    let mut resp = Response::new(Body::from(page));
    *resp.status_mut() = StatusCode::OK;
    let headers = resp.headers_mut();
    headers.insert(
        CONTENT_TYPE,
        HeaderValue::from_static("text/html; charset=utf-8"),
    );
    headers.insert(
        CACHE_CONTROL,
        HeaderValue::from_static(assets::UI_CACHE_CONTROL),
    );
    resp
}

pub(crate) async fn fallback_not_found(uri: Uri) -> Response<Body> {
    if uri.path().starts_with("/api/") {
        return error_response(StatusCode::NOT_FOUND, "not_found", "unknown API endpoint");
    }
    plain_response(StatusCode::NOT_FOUND, "404 page not found\n")
}

