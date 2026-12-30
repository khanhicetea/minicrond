//! Embedded SPA, OpenAPI, and schema assets, plus security header,
//! `MINICROND_BASE_PATH`, and `MINICROND_ALLOW_IFRAME` helpers.
//!
//! Gzip compression and ETag computation for `.js`/`.css` assets are deferred
//! lazily via `OnceLock` so daemon cold starts with zero browser viewers spend
//! 0 ms on gzip and allocate 0 bytes.

use std::io::Write;
use std::sync::OnceLock;

use flate2::write::GzEncoder;
use flate2::Compression;

use crate::model::sha256_hex;

/// Checked-in JSON Schema for `minicrond.toml`.
pub const SCHEMA_JSON: &[u8] = include_bytes!("../../../cmd/minicrond/minicrond.schema.json");

/// Checked-in OpenAPI 3.1 contract.
pub const OPENAPI_JSON: &[u8] = include_bytes!("../../../cmd/minicrond/openapi.json");

/// Checked-in SPA shell HTML (`internal/api/assets/index.html`).
pub const INDEX_HTML: &str = include_str!("../../../internal/api/assets/index.html");

/// Content-hashed JavaScript bundle filename.
pub const APP_JS_NAME: &str = "app-CSnE2LGD.js";

/// Embedded JavaScript bundle bytes.
pub const APP_JS: &[u8] = include_bytes!("../../../internal/api/assets/app-CSnE2LGD.js");

/// Content-hashed CSS stylesheet filename.
pub const STYLE_CSS_NAME: &str = "style-DdS6WqDP.css";

/// Embedded CSS stylesheet bytes.
pub const STYLE_CSS: &[u8] = include_bytes!("../../../internal/api/assets/style-DdS6WqDP.css");

/// Cache-Control header for content-hashed Vite assets.
pub const ASSET_CACHE_CONTROL: &str = "public, max-age=31536000, immutable";

/// Cache-Control header for the SPA `index.html` shell.
pub const UI_CACHE_CONTROL: &str = "no-cache";

/// Default Content-Security-Policy header (disallows framing).
pub const CONTENT_SECURITY_POLICY: &str =
    "default-src 'self'; script-src 'self'; script-src-attr 'none'; \
     style-src 'self'; style-src-attr 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; \
     base-uri 'self'; object-src 'none'; frame-src 'none'; frame-ancestors 'none'; \
     form-action 'none'; worker-src 'none'";

/// Content-Security-Policy header when `MINICROND_ALLOW_IFRAME` is enabled
/// (`"frame-ancestors 'none'; "` removed once).
const CONTENT_SECURITY_POLICY_ALLOW_IFRAME: &str =
    "default-src 'self'; script-src 'self'; script-src-attr 'none'; \
     style-src 'self'; style-src-attr 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; \
     base-uri 'self'; object-src 'none'; frame-src 'none'; \
     form-action 'none'; worker-src 'none'";

struct CachedStaticAsset {
    gzip: Vec<u8>,
    etag: String,
    gzip_etag: String,
}

static APP_JS_CACHE: OnceLock<CachedStaticAsset> = OnceLock::new();
static STYLE_CSS_CACHE: OnceLock<CachedStaticAsset> = OnceLock::new();

fn build_cached_asset(raw: &[u8]) -> CachedStaticAsset {
    let prefix = &sha256_hex(raw)[..16];
    let etag = format!("\"{prefix}\"");
    let gzip_etag = format!("\"{prefix}-gzip\"");

    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    let gzip = if encoder.write_all(raw).is_ok() {
        encoder.finish().unwrap_or_default()
    } else {
        Vec::new()
    };

    CachedStaticAsset {
        gzip,
        etag,
        gzip_etag,
    }
}

/// Borrowed reference to a static `.js` or `.css` asset with lazily-computed
/// gzip payload and ETags.
#[derive(Debug, Clone, Copy)]
pub struct StaticAssetRef {
    pub name: &'static str,
    pub content_type: &'static str,
    pub body: &'static [u8],
    pub gzip: &'static [u8],
    pub etag: &'static str,
    pub gzip_etag: &'static str,
}

impl StaticAssetRef {
    /// Selects either the gzipped or identity representation based on the
    /// request's `Accept-Encoding` header.
    ///
    /// Returns `(body, etag, is_gzip)`.
    pub fn select(&self, accept_encoding: Option<&str>) -> (&'static [u8], &'static str, bool) {
        if !self.gzip.is_empty() && accepts_gzip(accept_encoding) {
            (self.gzip, self.gzip_etag, true)
        } else {
            (self.body, self.etag, false)
        }
    }
}

/// Looks up a bundled static asset by filename.
///
/// Serves only the embedded `.js` (`text/javascript; charset=utf-8`) and
/// `.css` (`text/css; charset=utf-8`) assets. Compression and ETag hashing are
/// computed lazily on first request.
pub fn lookup_asset(name: &str) -> Option<StaticAssetRef> {
    if name == APP_JS_NAME {
        let cached = APP_JS_CACHE.get_or_init(|| build_cached_asset(APP_JS));
        return Some(StaticAssetRef {
            name: APP_JS_NAME,
            content_type: "text/javascript; charset=utf-8",
            body: APP_JS,
            gzip: &cached.gzip,
            etag: &cached.etag,
            gzip_etag: &cached.gzip_etag,
        });
    }
    if name == STYLE_CSS_NAME {
        let cached = STYLE_CSS_CACHE.get_or_init(|| build_cached_asset(STYLE_CSS));
        return Some(StaticAssetRef {
            name: STYLE_CSS_NAME,
            content_type: "text/css; charset=utf-8",
            body: STYLE_CSS,
            gzip: &cached.gzip,
            etag: &cached.etag,
            gzip_etag: &cached.gzip_etag,
        });
    }
    None
}

/// Parses an HTTP `Accept-Encoding` header value for gzip support, matching
/// Go's `acceptsGzip` byte-for-byte.
///
/// Returns `true` if a comma-separated `"gzip"` coding is present with either
/// no `q=` parameter or a finite/positive `q > 0`.
pub fn accepts_gzip(accept_encoding: Option<&str>) -> bool {
    let Some(header) = accept_encoding else {
        return false;
    };
    for encoding in header.split(',') {
        let mut parts = encoding.trim().split(';');
        let Some(name) = parts.next() else {
            continue;
        };
        if name.trim() != "gzip" {
            continue;
        }
        for parameter in parts {
            if let Some((key, value)) = parameter.trim().split_once('=') {
                if key == "q" {
                    return value.parse::<f64>().is_ok_and(|q| q > 0.0);
                }
            }
        }
        return true;
    }
    false
}

/// Applies the exact literal rewrites from `docs/embedding-ui.md` to
/// `INDEX_HTML` for the validated `base_path` (empty string at root, or
/// `/prefix` without a trailing slash).
pub fn rewrite_index_html(base_path: &str) -> String {
    let base_tag = format!(r#"<base href="{base_path}/" />"#);
    let page = INDEX_HTML.replacen(r#"<base href="/" />"#, &base_tag, 1);
    page.replace(r#"src="./"#, r#"src="assets/"#)
        .replace(r#"href="./"#, r#"href="assets/"#)
}

/// Validates and normalizes `MINICROND_BASE_PATH`, matching Go's
/// `Server.SetBasePath`.
///
/// Trims a single trailing `/`. Empty (including `"/"`) is valid and returns
/// `Ok("")`. Non-empty values must start with `/`, contain no `//`, contain no
/// empty/`.`/`..` segments, and contain only RFC 3986 unreserved characters
/// `[A-Za-z0-9._~-]` in each segment.
pub fn validate_base_path(raw: &str) -> Result<String, String> {
    let value = raw.strip_suffix('/').unwrap_or(raw);
    if value.is_empty() {
        return Ok(String::new());
    }
    if !value.starts_with('/') || value.contains("//") {
        return Err("MINICROND_BASE_PATH must be an absolute URL path".to_string());
    }
    for segment in value[1..].split('/') {
        if segment.is_empty() || segment == "." || segment == ".." {
            return Err("MINICROND_BASE_PATH must not contain dot segments".to_string());
        }
        for ch in segment.chars() {
            let valid = ch.is_ascii_alphanumeric() || matches!(ch, '-' | '.' | '_' | '~');
            if !valid {
                return Err(format!(
                    "MINICROND_BASE_PATH contains an invalid URL path character {ch:?}"
                ));
            }
        }
    }
    Ok(value.to_string())
}

/// Parses `MINICROND_ALLOW_IFRAME` identically to Go's middleware.
///
/// Returns `false` for `None`, empty/whitespace, `"0"`, `"false"`, `"f"`,
/// `"no"`, `"n"`, or `"off"` (ASCII case-insensitive), and `true` for any
/// other non-empty value.
pub fn parse_allow_iframe(raw: Option<&str>) -> bool {
    let Some(value) = raw else {
        return false;
    };
    let normalized = value.trim().to_ascii_lowercase();
    !matches!(
        normalized.as_str(),
        "" | "0" | "false" | "f" | "no" | "n" | "off"
    )
}

/// Returns the Content-Security-Policy header value for the given iframe
/// setting.
pub fn csp_header(allow_iframe: bool) -> &'static str {
    if allow_iframe {
        CONTENT_SECURITY_POLICY_ALLOW_IFRAME
    } else {
        CONTENT_SECURITY_POLICY
    }
}

#[cfg(test)]
mod tests {
    use std::io::Read;

    use flate2::read::GzDecoder;

    use super::*;

    #[test]
    fn embedded_assets_and_contracts_are_present() {
        assert!(!SCHEMA_JSON.is_empty());
        assert!(!OPENAPI_JSON.is_empty());
        let schema: serde_json::Value =
            serde_json::from_slice(SCHEMA_JSON).expect("SCHEMA_JSON must be valid JSON");
        assert!(schema.is_object());
        let openapi: serde_json::Value =
            serde_json::from_slice(OPENAPI_JSON).expect("OPENAPI_JSON must be valid JSON");
        assert_eq!(openapi["openapi"], "3.1.0");

        // Vendored UI bundle contract (docs/embedding-ui.md)
        assert_eq!(INDEX_HTML.matches(r#"<base href="/" />"#).count(), 1);
        assert!(INDEX_HTML.contains(&format!(r#"src="./{APP_JS_NAME}""#)));
        assert!(INDEX_HTML.contains(&format!(r#"href="./{STYLE_CSS_NAME}""#)));
        assert!(!INDEX_HTML.to_ascii_lowercase().contains("<style"));
        assert!(!APP_JS.is_empty());
        assert!(!STYLE_CSS.is_empty());

        // SPA bundle must not hardcode absolute /assets/ or non-API daemon routes
        let js_str = std::str::from_utf8(APP_JS).expect("APP_JS must be UTF-8");
        assert!(!js_str.contains("/assets/"));
        for forbidden in ["/healthz", "/readyz", "/openapi.json"] {
            assert!(
                !js_str.contains(forbidden),
                "SPA bundle references non-API route {forbidden}"
            );
        }
    }

    #[test]
    fn lookup_asset_serves_only_js_and_css_with_valid_gzip_and_etags() {
        assert!(lookup_asset("index.html").is_none());
        assert!(lookup_asset("missing.js").is_none());
        assert!(lookup_asset("../index.html").is_none());
        assert!(lookup_asset("").is_none());

        for (name, expected_ct, expected_raw) in [
            (APP_JS_NAME, "text/javascript; charset=utf-8", APP_JS),
            (STYLE_CSS_NAME, "text/css; charset=utf-8", STYLE_CSS),
        ] {
            let asset = lookup_asset(name).expect("bundled asset must exist");
            assert_eq!(asset.name, name);
            assert_eq!(asset.content_type, expected_ct);
            assert_eq!(asset.body, expected_raw);

            let expected_hash_prefix = &sha256_hex(expected_raw)[..16];
            let expected_etag = format!("\"{expected_hash_prefix}\"");
            let expected_gzip_etag = format!("\"{expected_hash_prefix}-gzip\"");
            assert_eq!(asset.etag, expected_etag);
            assert_eq!(asset.gzip_etag, expected_gzip_etag);
            assert_eq!(asset.etag.len(), 18); // 2 quotes + 16 hex chars
            assert!(asset.etag[1..17]
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)));

            // Verify gzip decompresses back to exact raw bytes
            assert!(!asset.gzip.is_empty());
            let mut decoder = GzDecoder::new(asset.gzip);
            let mut decoded = Vec::new();
            decoder
                .read_to_end(&mut decoded)
                .expect("gzip payload must decompress cleanly");
            assert_eq!(decoded, expected_raw);

            // Selection helper
            let (body, etag, is_gz) = asset.select(Some("br, gzip"));
            assert!(is_gz);
            assert_eq!(body, asset.gzip);
            assert_eq!(etag, asset.gzip_etag);

            let (body, etag, is_gz) = asset.select(Some("gzip;q=0"));
            assert!(!is_gz);
            assert_eq!(body, asset.body);
            assert_eq!(etag, asset.etag);

            let (body, etag, is_gz) = asset.select(None);
            assert!(!is_gz);
            assert_eq!(body, asset.body);
            assert_eq!(etag, asset.etag);
        }
    }

    #[test]
    fn accepts_gzip_quality_parsing() {
        assert!(!accepts_gzip(None));
        assert!(!accepts_gzip(Some("")));
        assert!(!accepts_gzip(Some("br, deflate")));
        assert!(!accepts_gzip(Some("x-gzip")));
        assert!(!accepts_gzip(Some("GZIP"))); // Go's acceptsGzip is exact match on "gzip"
        assert!(accepts_gzip(Some("gzip")));
        assert!(accepts_gzip(Some("deflate, gzip, br")));
        assert!(accepts_gzip(Some("  gzip  ")));
        assert!(accepts_gzip(Some("gzip;q=1")));
        assert!(accepts_gzip(Some("gzip;q=0.5")));
        assert!(accepts_gzip(Some("gzip; q=0.001")));
        assert!(accepts_gzip(Some("br;q=1.0, gzip;q=0.8")));
        assert!(!accepts_gzip(Some("gzip;q=0")));
        assert!(!accepts_gzip(Some("gzip;q=0.0")));
        assert!(!accepts_gzip(Some("gzip;q=0.000")));
        assert!(!accepts_gzip(Some("gzip;q=-0.5")));
        assert!(!accepts_gzip(Some("gzip;q=invalid")));
        assert!(!accepts_gzip(Some("gzip;q=NaN")));
        // Non-q parameter leaves gzip accepted
        assert!(accepts_gzip(Some("gzip;level=5")));
        // First gzip entry with q=0 wins (matches Go's early return)
        assert!(!accepts_gzip(Some("gzip;q=0, gzip;q=1")));
    }

    #[test]
    fn rewrite_index_html_root_and_prefixed() {
        let root = rewrite_index_html("");
        assert!(root.contains(r#"<base href="/" />"#));
        assert!(root.contains(&format!(r#"src="assets/{APP_JS_NAME}""#)));
        assert!(root.contains(&format!(r#"href="assets/{STYLE_CSS_NAME}""#)));
        assert!(!root.contains(r#"src="./"#));
        assert!(!root.contains(r#"href="./"#));

        let prefixed = rewrite_index_html("/tools/minicrond");
        assert!(prefixed.contains(r#"<base href="/tools/minicrond/" />"#));
        assert!(!prefixed.contains(r#"<base href="/" />"#));
        assert!(prefixed.contains(&format!(r#"src="assets/{APP_JS_NAME}""#)));
        assert!(prefixed.contains(&format!(r#"href="assets/{STYLE_CSS_NAME}""#)));
    }

    #[test]
    fn validate_base_path_accepts_valid_and_rejects_invalid() {
        assert_eq!(validate_base_path("").unwrap(), "");
        assert_eq!(validate_base_path("/").unwrap(), "");
        assert_eq!(
            validate_base_path("/tools/minicrond").unwrap(),
            "/tools/minicrond"
        );
        assert_eq!(
            validate_base_path("/tools/minicrond/").unwrap(),
            "/tools/minicrond"
        );
        assert_eq!(
            validate_base_path("/a-Z_0.9~test").unwrap(),
            "/a-Z_0.9~test"
        );

        for invalid in [
            "minicrond",
            "//",
            "/bad//path",
            "/bad//",
            "/../bad",
            "/./bad",
            "/bad/.",
            "/bad/..",
            "/bad?query",
            r#"/bad"><script>alert(1)</script>"#,
            "/bad&quote;",
            "/bad%22",
            "/bad\npath",
            "/bad space",
            "/bad/ü",
        ] {
            assert!(
                validate_base_path(invalid).is_err(),
                "expected invalid MINICROND_BASE_PATH {invalid:?} to fail"
            );
        }
    }

    #[test]
    fn parse_allow_iframe_and_csp_header() {
        assert!(!parse_allow_iframe(None));
        for falsy in [
            "", "0", "false", "f", "no", "n", "off", " FALSE ", " Off ", " \t ",
        ] {
            assert!(
                !parse_allow_iframe(Some(falsy)),
                "expected {falsy:?} to be false"
            );
        }
        for truthy in ["1", "true", "yes", "on", " TRUE ", "enabled"] {
            assert!(
                parse_allow_iframe(Some(truthy)),
                "expected {truthy:?} to be true"
            );
        }

        let denied = csp_header(false);
        assert_eq!(denied, CONTENT_SECURITY_POLICY);
        assert!(denied.contains("frame-ancestors 'none'; "));
        assert!(denied.contains("img-src 'self' data:"));
        assert!(denied.contains("style-src-attr 'unsafe-inline'"));
        assert!(denied.contains("worker-src 'none'"));

        let allowed = csp_header(true);
        assert_eq!(
            allowed,
            CONTENT_SECURITY_POLICY.replacen("frame-ancestors 'none'; ", "", 1)
        );
        assert!(!allowed.contains("frame-ancestors"));
        // Other directives remain intact
        assert!(allowed.contains("frame-src 'none'"));
        assert!(allowed.contains("form-action 'none'"));
    }
}
