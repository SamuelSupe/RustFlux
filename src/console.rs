use std::collections::HashMap;
use std::path::{Component, Path as FsPath, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant, SystemTime};

use axum::{
    Router,
    extract::{Path, Request, State},
    http::{HeaderMap, HeaderValue, Method, StatusCode, header},
    middleware::Next,
    response::{IntoResponse, Response},
    routing::get,
};
use bytes::Bytes;

mod embedded {
    include!(concat!(env!("OUT_DIR"), "/console_assets.rs"));
}

#[cfg(test)]
#[path = "console_tests.rs"]
mod tests;

const CSP: &str = "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; font-src 'self'; connect-src 'self' http: https:; base-uri 'self'; frame-ancestors 'none'";

const UNBUILT_HTML: &str = "<!doctype html><html lang=\"en\"><head><meta charset=\"utf-8\"/><title>RustFlux Console Unavailable</title><style>body{margin:0;font-family:system-ui,sans-serif;background:#11141a;color:#faf7f3;display:grid;place-items:center;min-height:100vh}main{max-width:560px;padding:32px;border:1px solid #39404e;border-radius:14px;background:#181c23}h1{margin:0 0 12px;font-size:20px;color:#ffb68a}pre{padding:12px;background:#11141a;border:1px solid #2d3442;border-radius:8px;color:#a4bff8}</style></head><body><main><h1>RustFlux Console assets are not bundled</h1><p>Build <code>console/dist</code> and rebuild RustFlux, or set <code>RUSTFLUX_CONSOLE_DIR</code>:</p><pre>cd console &amp;&amp; npm ci &amp;&amp; npm run build\ncd .. &amp;&amp; cargo build --release --locked</pre></main></body></html>";

const DIR_REVALIDATE_TTL: Duration = Duration::from_secs(1);

#[derive(Clone)]
struct CachedDirAsset {
    checked_at: Instant,
    modified: Option<SystemTime>,
    len: u64,
    mime: &'static str,
    etag_raw: HeaderValue,
    etag_gzip: HeaderValue,
    raw: Bytes,
    gzip: Option<Bytes>,
}

#[derive(Clone)]
struct ConsoleState {
    dir: Option<PathBuf>,
    cache: Arc<RwLock<HashMap<String, CachedDirAsset>>>,
}

pub fn router() -> Router {
    router_with_dir(std::env::var_os("RUSTFLUX_CONSOLE_DIR").map(PathBuf::from))
}

pub fn router_with_dir(dir: Option<PathBuf>) -> Router {
    Router::new()
        .route("/console", get(serve_index))
        .route("/console/", get(serve_index))
        .route("/console/{*path}", get(serve_path))
        .with_state(ConsoleState {
            dir,
            cache: Arc::new(RwLock::new(HashMap::new())),
        })
}

async fn serve_index(State(state): State<ConsoleState>, headers: HeaderMap) -> Response {
    serve_asset(&state, "index.html", &headers).await
}

async fn serve_path(
    State(state): State<ConsoleState>,
    Path(path): Path<String>,
    headers: HeaderMap,
) -> Response {
    let rel = path.trim_start_matches('/');
    if rel.is_empty() {
        return serve_asset(&state, "index.html", &headers).await;
    }
    if !is_safe_rel_path(rel) {
        return with_security_headers(StatusCode::NOT_FOUND.into_response());
    }
    // Known SPA routes always resolve to index.html, even when a stream name ends with .js/.css.
    if is_spa_route(rel) {
        return serve_asset(&state, "index.html", &headers).await;
    }
    if let Some(response) = try_load_asset(&state, rel, &headers).await {
        return response;
    }
    if is_static_asset_path(rel) {
        return with_security_headers(StatusCode::NOT_FOUND.into_response());
    }
    serve_asset(&state, "index.html", &headers).await
}

async fn serve_asset(state: &ConsoleState, rel: &str, headers: &HeaderMap) -> Response {
    if let Some(response) = try_load_asset(state, rel, headers).await {
        return response;
    }
    with_security_headers(
        (
            StatusCode::SERVICE_UNAVAILABLE,
            [
                (header::CONTENT_TYPE, "text/html; charset=utf-8"),
                (header::CACHE_CONTROL, "no-store"),
            ],
            UNBUILT_HTML,
        )
            .into_response(),
    )
}

async fn try_load_asset(
    state: &ConsoleState,
    rel: &str,
    req_headers: &HeaderMap,
) -> Option<Response> {
    let wants_gzip = accepts_gzip(req_headers);
    let cache_hdr = if rel.starts_with("assets/") {
        "public, max-age=31536000, immutable"
    } else {
        "no-cache"
    };

    if let Some(root) = &state.dir {
        let asset = load_dir_cached(root, rel, &state.cache).await?;
        let use_gzip = wants_gzip && asset.gzip.is_some();
        let etag = if use_gzip {
            &asset.etag_gzip
        } else {
            &asset.etag_raw
        };
        if etag_matches(req_headers, etag.to_str().unwrap_or_default()) {
            return Some(not_modified_response(etag.clone(), cache_hdr));
        }
        let body = if use_gzip {
            asset.gzip.clone().unwrap()
        } else {
            asset.raw.clone()
        };
        return Some(asset_response(
            asset.mime,
            cache_hdr,
            etag.clone(),
            use_gzip,
            body,
        ));
    }

    let idx = embedded::ASSETS
        .binary_search_by_key(&rel, |e| e.path)
        .ok()?;
    let asset = &embedded::ASSETS[idx];
    let use_gzip = wants_gzip && asset.gzip.is_some();
    let etag_str = if use_gzip {
        asset.etag_gzip
    } else {
        asset.etag_raw
    };
    let etag = HeaderValue::from_static(etag_str);
    if etag_matches(req_headers, etag_str) {
        return Some(not_modified_response(etag, cache_hdr));
    }
    let body = if use_gzip {
        asset.gzip.unwrap()
    } else {
        asset.raw
    };
    Some(asset_response(asset.mime, cache_hdr, etag, use_gzip, body))
}

async fn load_dir_cached(
    root: &FsPath,
    rel: &str,
    cache: &Arc<RwLock<HashMap<String, CachedDirAsset>>>,
) -> Option<CachedDirAsset> {
    let cached = cache.read().ok().and_then(|m| m.get(rel).cloned());
    if let Some(mut entry) = cached {
        if entry.checked_at.elapsed() < DIR_REVALIDATE_TTL {
            return Some(entry);
        }
        // Revalidate via symlink_metadata so a swapped external symlink cannot bypass canonicalize.
        if let Ok(meta) = tokio::fs::symlink_metadata(root.join(rel)).await
            && meta.file_type().is_file()
            && meta.len() == entry.len
            && meta.modified().ok() == entry.modified
        {
            entry.checked_at = Instant::now();
            if let Ok(mut guard) = cache.write() {
                guard.insert(rel.to_owned(), entry.clone());
            }
            return Some(entry);
        }
    }
    let root = root.to_path_buf();
    let rel_owned = rel.to_owned();
    let fresh = tokio::task::spawn_blocking(move || {
        let canon_root = std::fs::canonicalize(&root).ok()?;
        let canon_target = std::fs::canonicalize(canon_root.join(&rel_owned)).ok()?;
        if !canon_target.starts_with(&canon_root) || !canon_target.is_file() {
            return None;
        }
        let meta = std::fs::metadata(&canon_target).ok()?;
        let raw = std::fs::read(&canon_target).ok()?;
        let hash = fnv1a_64(&raw);
        let etag_raw = HeaderValue::from_str(&format!("\"{hash:016x}\"")).ok()?;
        let etag_gzip = HeaderValue::from_str(&format!("\"{hash:016x}-gz\"")).ok()?;
        let gzip = std::fs::canonicalize(canon_root.join(format!("{rel_owned}.gz")))
            .ok()
            .filter(|p| p.starts_with(&canon_root) && p.is_file())
            .and_then(|p| std::fs::read(p).ok())
            .map(Bytes::from);
        Some(CachedDirAsset {
            checked_at: Instant::now(),
            modified: meta.modified().ok(),
            len: meta.len(),
            mime: content_type(&rel_owned),
            etag_raw,
            etag_gzip,
            raw: Bytes::from(raw),
            gzip,
        })
    })
    .await
    .ok()??;
    if let Ok(mut guard) = cache.write() {
        if guard.len() >= 256 {
            guard.clear();
        }
        guard.insert(rel.to_owned(), fresh.clone());
    }
    Some(fresh)
}

fn not_modified_response(etag: HeaderValue, cache: &'static str) -> Response {
    let mut resp = StatusCode::NOT_MODIFIED.into_response();
    let h = resp.headers_mut();
    h.insert(header::ETAG, etag);
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static(cache));
    h.insert(header::VARY, HeaderValue::from_static("Accept-Encoding"));
    with_security_headers(resp)
}

fn asset_response(
    mime: &'static str,
    cache: &'static str,
    etag: HeaderValue,
    gzip: bool,
    body: impl IntoResponse,
) -> Response {
    let mut resp = (StatusCode::OK, body).into_response();
    let h = resp.headers_mut();
    h.insert(header::CONTENT_TYPE, HeaderValue::from_static(mime));
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static(cache));
    h.insert(header::VARY, HeaderValue::from_static("Accept-Encoding"));
    h.insert(header::ETAG, etag);
    if gzip {
        h.insert(header::CONTENT_ENCODING, HeaderValue::from_static("gzip"));
    }
    with_security_headers(resp)
}

pub(crate) fn accepts_gzip(headers: &HeaderMap) -> bool {
    let Some(raw) = headers
        .get(header::ACCEPT_ENCODING)
        .and_then(|v| v.to_str().ok())
    else {
        return false;
    };
    raw.split(',').any(|entry| {
        let mut parts = entry.split(';').map(str::trim);
        if !parts.next().is_some_and(|c| c.eq_ignore_ascii_case("gzip")) {
            return false;
        }
        parts.all(|param| match param.split_once('=') {
            Some((k, v)) if k.trim().eq_ignore_ascii_case("q") => v
                .trim()
                .parse::<f32>()
                .is_ok_and(|q| q.is_finite() && q > 0.0 && q <= 1.0),
            _ => true,
        })
    })
}

pub(crate) fn etag_matches(headers: &HeaderMap, etag: &str) -> bool {
    let Some(raw) = headers
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok())
    else {
        return false;
    };
    let trimmed = raw.trim();
    trimmed == "*"
        || trimmed.split(',').any(|tag| {
            let t = tag.trim();
            t.strip_prefix("W/").unwrap_or(t) == etag
        })
}

pub(crate) fn fnv1a_64(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf29ce484222325u64, |h, &b| {
        (h ^ u64::from(b)).wrapping_mul(0x100000001b3)
    })
}

pub(crate) fn is_safe_rel_path(rel: &str) -> bool {
    !rel.contains('\\')
        && !rel.contains('\0')
        && FsPath::new(rel)
            .components()
            .all(|c| matches!(c, Component::Normal(_)))
}

pub(crate) fn is_spa_route(rel: &str) -> bool {
    matches!(
        rel,
        "cluster" | "streams" | "pipelines" | "failures" | "restore"
    ) || rel.starts_with("streams/")
        || rel.starts_with("pipelines/")
}

fn is_static_asset_path(rel: &str) -> bool {
    rel.starts_with("assets/")
        || matches!(
            rel.rsplit('/')
                .next()
                .unwrap_or(rel)
                .rsplit_once('.')
                .map(|(_, e)| e.to_ascii_lowercase())
                .as_deref(),
            Some(
                "js" | "mjs"
                    | "css"
                    | "map"
                    | "svg"
                    | "png"
                    | "jpg"
                    | "jpeg"
                    | "webp"
                    | "ico"
                    | "woff"
                    | "woff2"
                    | "ttf"
                    | "wasm"
            )
        )
}

fn content_type(path: &str) -> &'static str {
    match path
        .rsplit_once('.')
        .map(|(_, e)| e.to_ascii_lowercase())
        .as_deref()
    {
        Some("html") => "text/html; charset=utf-8",
        Some("js" | "mjs") => "application/javascript; charset=utf-8",
        Some("css") => "text/css; charset=utf-8",
        Some("json" | "map") => "application/json; charset=utf-8",
        Some("svg") => "image/svg+xml",
        Some("png") => "image/png",
        Some("jpg" | "jpeg") => "image/jpeg",
        Some("webp") => "image/webp",
        Some("ico") => "image/x-icon",
        Some("woff2") => "font/woff2",
        Some("woff") => "font/woff",
        Some("ttf") => "font/ttf",
        Some("wasm") => "application/wasm",
        Some("txt") => "text/plain; charset=utf-8",
        _ => "application/octet-stream",
    }
}

fn with_security_headers(mut response: Response) -> Response {
    let h = response.headers_mut();
    h.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    h.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    h.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    h.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(CSP),
    );
    response
}

fn canonical_origin(raw: &str) -> Option<String> {
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.is_empty() || trimmed == "*" {
        return None;
    }
    let url = reqwest::Url::parse(trimmed).ok()?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || (url.path() != "/" && !url.path().is_empty())
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return None;
    }
    Some(url.origin().ascii_serialization())
}

#[derive(Clone, Default)]
pub struct CorsAllowlist {
    origins: Arc<Vec<(String, HeaderValue)>>,
}

impl CorsAllowlist {
    pub fn from_env() -> Self {
        let raw = std::env::var("RUSTFLUX_CONSOLE_CORS_ORIGIN").unwrap_or_default();
        Self::from_iter(raw.split(','))
    }

    pub fn from_iter<'a>(items: impl IntoIterator<Item = &'a str>) -> Self {
        let origins = items
            .into_iter()
            .filter_map(canonical_origin)
            .filter_map(|c| HeaderValue::from_str(&c).ok().map(|hv| (c, hv)))
            .collect();
        Self {
            origins: Arc::new(origins),
        }
    }

    #[cfg(test)]
    pub fn new(origins: Vec<String>) -> Self {
        Self::from_iter(origins.iter().map(String::as_str))
    }

    pub fn is_empty(&self) -> bool {
        self.origins.is_empty()
    }

    pub(crate) fn allowed_origin(&self, origin: &str) -> Option<HeaderValue> {
        let norm = canonical_origin(origin)?;
        self.origins
            .iter()
            .find(|(a, _)| *a == norm)
            .map(|(_, hv)| hv.clone())
    }
}

pub async fn cors_middleware(
    State(cors): State<CorsAllowlist>,
    req: Request,
    next: Next,
) -> Response {
    let matched = req
        .headers()
        .get(header::ORIGIN)
        .and_then(|v| v.to_str().ok())
        .and_then(|o| cors.allowed_origin(o));

    if req.method() == Method::OPTIONS {
        let Some(origin) = matched else {
            return StatusCode::FORBIDDEN.into_response();
        };
        let mut resp = StatusCode::NO_CONTENT.into_response();
        let h = resp.headers_mut();
        h.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, origin);
        h.append(header::VARY, HeaderValue::from_static("Origin"));
        h.insert(
            header::ACCESS_CONTROL_ALLOW_METHODS,
            HeaderValue::from_static("GET, POST, PUT, DELETE, OPTIONS"),
        );
        h.insert(
            header::ACCESS_CONTROL_ALLOW_HEADERS,
            HeaderValue::from_static("Authorization, Content-Type, If-None-Match, Cache-Control"),
        );
        h.insert(
            header::ACCESS_CONTROL_MAX_AGE,
            HeaderValue::from_static("600"),
        );
        return resp;
    }

    let mut resp = next.run(req).await;
    if let Some(origin) = matched {
        let h = resp.headers_mut();
        h.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, origin);
        h.insert(
            header::ACCESS_CONTROL_EXPOSE_HEADERS,
            HeaderValue::from_static("ETag, Retry-After"),
        );
        h.append(header::VARY, HeaderValue::from_static("Origin"));
    }
    resp
}
