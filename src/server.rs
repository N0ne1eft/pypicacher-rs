use std::collections::{BTreeMap, HashMap};
use std::io::SeekFrom;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, Uri, header};
use axum::response::{IntoResponse, Redirect, Response};
use axum::routing::get;
use bytes::Bytes;
use futures_util::StreamExt;
use parking_lot::Mutex;
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio::sync::watch;
use tokio_util::io::ReaderStream;
use tower_http::compression::CompressionLayer;
use tracing::{debug, warn};
use url::Url;

use crate::cache::DiskCache;
use crate::cache::index_cache::{CachedIndex, IndexCache, IndexCacheKey, IndexLookup};
use crate::config::{Config, IndexConfig, redact_url, validate_index_name};
use crate::downloader::{DownloadManager, DownloadOutcome};
use crate::metrics::{IndexInfo, Metrics, RuntimeStats};
use crate::range::{RangeParseResult, parse_range_header};
use crate::rewrite::{
    RewriteError, SimpleFormat, UrlMapper, negotiate_simple_format, normalize_project_name,
    rewrite_simple_html, rewrite_simple_json,
};
use crate::upstream::UpstreamClients;

const CACHE_STREAM_BUF_SIZE: usize = 256 * 1024; // 256 KiB
const HEADER_X_CACHE: HeaderName = HeaderName::from_static("x-cache");
const HEADER_X_PYPI_LAST_SERIAL: HeaderName = HeaderName::from_static("x-pypi-last-serial");
pub const DEFAULT_INDEX_NAME: &str = "default";

#[derive(Clone)]
enum IndexFetchPhase {
    Fetching,
    Ready {
        entry: Arc<CachedIndex>,
        revalidated: bool,
    },
    UpstreamNonOk {
        status: StatusCode,
        content_type: Option<String>,
        body: Bytes,
    },
    Failed(String),
}

/// Runtime resources for a single mounted PyPI Simple Repository index.
pub struct IndexRuntime {
    pub name: String,
    /// `""` for the default `/simple/` index, or `"/<name>"` for named indexes.
    pub route_prefix: String,
    pub packages_prefix: String,
    pub proxy_prefix: String,
    pub config: IndexConfig,
    pub mapper: Arc<UrlMapper>,
    pub upstream: UpstreamClients,
}

impl IndexRuntime {
    fn new(
        name: String,
        route_prefix: String,
        config: IndexConfig,
        upstream: UpstreamClients,
    ) -> Self {
        let mapper = Arc::new(UrlMapper::with_route_prefix(
            &route_prefix,
            &config.upstream,
            config.upstream_packages_url.clone(),
            &config.allowed_upstream_hosts,
        ));
        let packages_prefix = format!("{route_prefix}/packages/");
        let proxy_prefix = format!("{route_prefix}/proxy/");
        Self {
            name,
            route_prefix,
            packages_prefix,
            proxy_prefix,
            config,
            mapper,
            upstream,
        }
    }

    pub fn simple_endpoint(&self) -> String {
        format!("{}/simple/", self.route_prefix)
    }
}

#[derive(Clone)]
struct IndexHandlerState {
    app: Arc<AppState>,
    index: Arc<IndexRuntime>,
}

pub struct AppState {
    pub config: Config,
    pub cache: Arc<DiskCache>,
    pub index_cache: Arc<IndexCache>,
    pub default_index: Arc<IndexRuntime>,
    pub indexes: BTreeMap<String, Arc<IndexRuntime>>,
    pub downloader: Arc<DownloadManager>,
    pub metrics: Arc<Metrics>,
    in_flight_index: Mutex<HashMap<IndexCacheKey, watch::Receiver<IndexFetchPhase>>>,
}

impl AppState {
    pub async fn build(config: Config) -> anyhow::Result<Arc<Self>> {
        for name in config.indexes.keys() {
            validate_index_name(name)?;
        }

        let metrics = Arc::new(Metrics::default());
        let cache = DiskCache::open(
            &config.cache_dir,
            config.max_cache_size,
            config.evict_high_watermark,
            config.evict_low_watermark,
            Arc::clone(&metrics),
        )
        .await?;

        let index_cache = Arc::new(IndexCache::new(
            config.index_cache_max_bytes,
            config.index_ttl,
        ));

        let default_cfg = config.default_index_config();
        let default_upstream = UpstreamClients::from_index_config(&default_cfg, DEFAULT_INDEX_NAME)?;
        let default_index = Arc::new(IndexRuntime::new(
            DEFAULT_INDEX_NAME.to_string(),
            String::new(),
            default_cfg.clone(),
            default_upstream.clone(),
        ));

        let mut indexes = BTreeMap::new();
        for (name, idx_cfg) in &config.indexes {
            let idx_upstream = if idx_cfg.has_same_http_client_settings(&default_cfg) {
                default_upstream.clone()
            } else {
                UpstreamClients::from_index_config(idx_cfg, name)?
            };
            let runtime = Arc::new(IndexRuntime::new(
                name.clone(),
                format!("/{name}"),
                idx_cfg.clone(),
                idx_upstream,
            ));
            indexes.insert(name.clone(), runtime);
        }

        let downloader = DownloadManager::new(Arc::clone(&cache), Arc::clone(&metrics));

        Ok(Arc::new(Self {
            config,
            cache,
            index_cache,
            default_index,
            indexes,
            downloader,
            metrics,
            in_flight_index: Mutex::new(HashMap::new()),
        }))
    }
}

pub fn build_router(state: Arc<AppState>) -> Router {
    let mut router: Router = Router::new()
        .route("/", get(handle_home))
        .route("/healthz", get(handle_healthz))
        .route("/stats", get(handle_stats))
        .with_state(Arc::clone(&state))
        .merge(build_index_router(
            Arc::clone(&state),
            Arc::clone(&state.default_index),
        ));

    for index in state.indexes.values() {
        router = router.merge(build_index_router(Arc::clone(&state), Arc::clone(index)));
    }

    router
}

fn build_index_router(app: Arc<AppState>, index: Arc<IndexRuntime>) -> Router {
    let prefix = index.route_prefix.clone();
    let ctx = IndexHandlerState { app, index };

    // Enable gzip/brotli compression strictly for Simple API HTML/JSON routes,
    // leaving already-compressed binary package streams (.whl, .tar.gz) untouched.
    let simple_routes = Router::new()
        .route(
            &format!("{prefix}/simple"),
            get(redirect_simple_root).head(redirect_simple_root),
        )
        .route(
            &format!("{prefix}/simple/"),
            get(handle_simple_root).head(handle_simple_root),
        )
        .route(
            &format!("{prefix}/simple/{{project}}"),
            get(redirect_simple_project).head(redirect_simple_project),
        )
        .route(
            &format!("{prefix}/simple/{{project}}/"),
            get(handle_simple_project).head(handle_simple_project),
        )
        .layer(CompressionLayer::new());

    Router::new()
        .merge(simple_routes)
        .route(
            &format!("{prefix}/packages/{{*path}}"),
            get(handle_packages).head(handle_packages),
        )
        .route(
            &format!("{prefix}/proxy/{{scheme}}/{{authority}}/{{*path}}"),
            get(handle_proxy).head(handle_proxy),
        )
        .with_state(ctx)
}

async fn handle_home(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let (count, bytes) = state.cache.stats();
    let max = state.cache.max_size();

    let mut indexes_listing = format!(
        "- {}: {} -> {}\n",
        state.default_index.name,
        state.default_index.simple_endpoint(),
        redact_url(&state.default_index.config.upstream)
    );
    for idx in state.indexes.values() {
        indexes_listing.push_str(&format!(
            "- {}: {} -> {}\n",
            idx.name,
            idx.simple_endpoint(),
            redact_url(&idx.config.upstream)
        ));
    }

    let body = format!(
        "pypicacher-rs {}\n\
         \n\
         Indexes:\n\
         {indexes_listing}\
         \n\
         Cache: {} packages ({} / {} bytes)\n\
         \n\
         Usage:\n\
         - uv:  uv pip install --default-index http://<host>:<port>/simple/ <package>\n\
         - pip: pip install --index-url http://<host>:<port>/simple/ --trusted-host <host> <package>\n\
         - Additional indexes: http://<host>:<port>/<name>/simple/\n\
         \n\
         Endpoints:\n\
         - /simple/         Default PyPI Simple Repository API (PEP 503 & PEP 691)\n\
         - /<name>/simple/  Named index Simple Repository API\n\
         - /stats           JSON cache and traffic metrics\n\
         - /healthz         Health check\n",
        env!("CARGO_PKG_VERSION"),
        count,
        bytes,
        max
    );
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
        body,
    )
}

async fn handle_healthz() -> impl IntoResponse {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        r#"{"status":"ok"}"#,
    )
}

async fn handle_stats(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let (cached_packages, cache_bytes_used) = state.cache.stats();
    let (index_entries, index_bytes) = state.index_cache.stats();

    let mut indexes = Vec::with_capacity(1 + state.indexes.len());
    indexes.push(IndexInfo {
        name: state.default_index.name.clone(),
        endpoint: state.default_index.simple_endpoint(),
        upstream: redact_url(&state.default_index.config.upstream),
    });
    for idx in state.indexes.values() {
        indexes.push(IndexInfo {
            name: idx.name.clone(),
            endpoint: idx.simple_endpoint(),
            upstream: redact_url(&idx.config.upstream),
        });
    }

    let snapshot = state.metrics.snapshot(RuntimeStats {
        cached_packages,
        cache_bytes_used,
        cache_max_bytes: state.cache.max_size(),
        in_flight_downloads: state.downloader.in_flight_count(),
        index_cache_entries: index_entries,
        index_cache_bytes: index_bytes,
        indexes,
    });
    axum::Json(snapshot)
}

async fn redirect_simple_root(State(ctx): State<IndexHandlerState>) -> Redirect {
    Redirect::permanent(&ctx.index.simple_endpoint())
}

async fn redirect_simple_project(
    State(ctx): State<IndexHandlerState>,
    Path(project): Path<String>,
) -> Response {
    match normalize_project_name(&project) {
        Ok(normalized) => Redirect::permanent(&format!(
            "{}/simple/{normalized}/",
            ctx.index.route_prefix
        ))
        .into_response(),
        Err(err) => (StatusCode::BAD_REQUEST, err.to_string()).into_response(),
    }
}

/// Streams the upstream root Simple index directly without buffering tens of megabytes in RAM.
async fn handle_simple_root(
    State(ctx): State<IndexHandlerState>,
    method: Method,
    headers: HeaderMap,
) -> Response {
    let format = negotiate_simple_format(
        headers
            .get(header::ACCEPT)
            .and_then(|v| v.to_str().ok()),
    );

    let req = if method == Method::HEAD {
        ctx.index
            .upstream
            .index_client
            .head(ctx.index.config.upstream.clone())
    } else {
        ctx.index
            .upstream
            .index_client
            .get(ctx.index.config.upstream.clone())
    }
    .header(header::ACCEPT, format.upstream_accept_header());

    let resp = match req.send().await {
        Ok(r) => r,
        Err(err) => {
            warn!(index = %ctx.index.name, error = %err, "failed to fetch upstream root simple index");
            return (StatusCode::BAD_GATEWAY, format!("upstream error: {err}")).into_response();
        }
    };

    let status = resp.status();
    let mut builder = Response::builder().status(status);
    if let Some(ct) = resp.headers().get(header::CONTENT_TYPE) {
        builder = builder.header(header::CONTENT_TYPE, ct);
    }
    if let Some(etag) = resp.headers().get(header::ETAG) {
        builder = builder.header(header::ETAG, etag);
    }
    if let Some(serial) = resp.headers().get(&HEADER_X_PYPI_LAST_SERIAL) {
        builder = builder.header(HEADER_X_PYPI_LAST_SERIAL, serial);
    }
    builder = builder.header(header::VARY, "Accept, Accept-Encoding");

    let body = if method == Method::HEAD {
        Body::empty()
    } else {
        Body::from_stream(
            resp.bytes_stream()
                .map(|res| res.map_err(std::io::Error::other)),
        )
    };

    builder
        .body(body)
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

async fn handle_simple_project(
    State(ctx): State<IndexHandlerState>,
    method: Method,
    Path(project): Path<String>,
    headers: HeaderMap,
) -> Response {
    let normalized = match normalize_project_name(&project) {
        Ok(n) => n,
        Err(err) => return (StatusCode::BAD_REQUEST, err.to_string()).into_response(),
    };

    let format = negotiate_simple_format(
        headers
            .get(header::ACCEPT)
            .and_then(|v| v.to_str().ok()),
    );
    let key = IndexCacheKey {
        index: ctx.index.name.clone(),
        project: normalized,
        format,
    };

    // pip sends `Cache-Control: max-age=0` on every index lookup; let `--index-ttl`
    // govern normal freshness and only force upstream revalidation on explicit `no-cache`
    // (such as `uv --refresh`).
    let client_no_cache = headers
        .get(header::CACHE_CONTROL)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|cc| cc.to_ascii_lowercase().contains("no-cache"));

    let client_if_none_match = headers
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok());

    let index_ttl = ctx.index.config.index_ttl;
    let stale_prev = match ctx.app.index_cache.lookup_with_ttl(&key, index_ttl) {
        IndexLookup::Fresh(entry) if !client_no_cache => {
            ctx.app.metrics.index_hits.fetch_add(1, Ordering::Relaxed);
            return build_index_response(&entry, method, client_if_none_match, "HIT", index_ttl);
        }
        IndexLookup::Fresh(entry) | IndexLookup::Stale(entry) => Some(entry),
        IndexLookup::Miss => None,
    };

    // Singleflight fetch/revalidation against upstream Simple API.
    let mut rx = acquire_or_spawn_index_fetch(ctx, key, stale_prev);
    let result = loop {
        let current = rx.borrow_and_update().clone();
        match current {
            IndexFetchPhase::Fetching => {
                if rx.changed().await.is_err() {
                    return (StatusCode::BAD_GATEWAY, "upstream index fetch interrupted")
                        .into_response();
                }
            }
            other => break other,
        }
    };

    match result {
        IndexFetchPhase::Ready { entry, revalidated } => {
            let x_cache = if revalidated { "REVALIDATED" } else { "MISS" };
            build_index_response(&entry, method, client_if_none_match, x_cache, index_ttl)
        }
        IndexFetchPhase::UpstreamNonOk {
            status,
            content_type,
            body,
        } => {
            let mut builder = Response::builder()
                .status(status)
                .header(HEADER_X_CACHE, "MISS");
            if let Some(ct) = content_type {
                builder = builder.header(header::CONTENT_TYPE, ct);
            }
            let body = if method == Method::HEAD {
                Body::empty()
            } else {
                Body::from(body)
            };
            builder
                .body(body)
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
        }
        IndexFetchPhase::Failed(msg) => (StatusCode::BAD_GATEWAY, msg).into_response(),
        IndexFetchPhase::Fetching => unreachable!(),
    }
}

fn acquire_or_spawn_index_fetch(
    ctx: IndexHandlerState,
    key: IndexCacheKey,
    stale_prev: Option<Arc<CachedIndex>>,
) -> watch::Receiver<IndexFetchPhase> {
    let mut map = ctx.app.in_flight_index.lock();
    if let Some(existing) = map.get(&key) {
        return existing.clone();
    }

    let (tx, rx) = watch::channel(IndexFetchPhase::Fetching);
    map.insert(key.clone(), rx.clone());
    drop(map);

    tokio::spawn(async move {
        let phase = fetch_and_rewrite_index(&ctx, &key, stale_prev).await;
        let _ = tx.send(phase);
        ctx.app.in_flight_index.lock().remove(&key);
    });

    rx
}

async fn fetch_and_rewrite_index(
    ctx: &IndexHandlerState,
    key: &IndexCacheKey,
    stale_prev: Option<Arc<CachedIndex>>,
) -> IndexFetchPhase {
    let upstream_url = match ctx.index.config.upstream.join(&format!("{}/", key.project)) {
        Ok(u) => u,
        Err(err) => return IndexFetchPhase::Failed(format!("invalid upstream project URL: {err}")),
    };

    let mut req = ctx
        .index
        .upstream
        .index_client
        .get(upstream_url)
        .header(header::ACCEPT, key.format.upstream_accept_header());

    if let Some(ref prev) = stale_prev
        && let Some(ref etag) = prev.upstream_etag
    {
        req = req.header(header::IF_NONE_MATCH, etag);
    }

    let resp = match req.send().await {
        Ok(r) => r,
        Err(err) => {
            warn!(index = %key.index, project = %key.project, error = %err, "upstream index fetch failed");
            return IndexFetchPhase::Failed(format!("upstream index fetch failed: {err}"));
        }
    };

    if resp.status() == StatusCode::NOT_MODIFIED
        && let Some(prev) = stale_prev
    {
        ctx.app
            .metrics
            .index_revalidated
            .fetch_add(1, Ordering::Relaxed);
        let entry = ctx
            .app
            .index_cache
            .mark_revalidated(key)
            .unwrap_or(prev);
        return IndexFetchPhase::Ready {
            entry,
            revalidated: true,
        };
    }

    if resp.status() != StatusCode::OK {
        let status = resp.status();
        let content_type = resp
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let body = resp.bytes().await.unwrap_or_default();
        return IndexFetchPhase::UpstreamNonOk {
            status,
            content_type,
            body,
        };
    }

    ctx.app.metrics.index_misses.fetch_add(1, Ordering::Relaxed);

    let final_url = resp.url().clone();
    let content_type = resp
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or(match key.format {
            SimpleFormat::Json => "application/vnd.pypi.simple.v1+json",
            SimpleFormat::Html => "text/html; charset=utf-8",
        })
        .to_string();
    let upstream_etag = resp
        .headers()
        .get(header::ETAG)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let last_serial = resp
        .headers()
        .get(&HEADER_X_PYPI_LAST_SERIAL)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);

    let raw_bytes = match resp.bytes().await {
        Ok(b) => b,
        Err(err) => {
            warn!(index = %key.index, project = %key.project, error = %err, "failed to read upstream index body");
            return IndexFetchPhase::Failed(format!("failed to read upstream index body: {err}"));
        }
    };

    let rewritten_bytes = if content_type.to_ascii_lowercase().contains("json") {
        match rewrite_simple_json(&raw_bytes, &final_url, &ctx.index.mapper) {
            Ok(b) => Bytes::from(b),
            Err(err) => {
                warn!(index = %key.index, project = %key.project, error = %err, "failed to rewrite Simple JSON");
                return IndexFetchPhase::Failed(format!("invalid upstream Simple JSON: {err}"));
            }
        }
    } else {
        let html = String::from_utf8_lossy(&raw_bytes);
        Bytes::from(rewrite_simple_html(&html, &final_url, &ctx.index.mapper).into_bytes())
    };

    let proxy_etag = compute_weak_etag(&rewritten_bytes);
    let cached = CachedIndex {
        body: rewritten_bytes,
        content_type,
        proxy_etag,
        upstream_etag,
        last_serial,
        fetched_at: Instant::now(),
    };

    let entry = ctx.app.index_cache.insert(key.clone(), cached);
    IndexFetchPhase::Ready {
        entry,
        revalidated: false,
    }
}

fn build_index_response(
    entry: &CachedIndex,
    method: Method,
    client_if_none_match: Option<&str>,
    x_cache: &'static str,
    index_ttl: Duration,
) -> Response {
    let ttl_secs = index_ttl.as_secs();
    let cache_control = if ttl_secs > 0 {
        format!("public, max-age={ttl_secs}")
    } else {
        "no-cache".to_string()
    };

    if let Some(inm) = client_if_none_match
        && etag_matches(inm, &entry.proxy_etag)
    {
        let mut builder = Response::builder()
            .status(StatusCode::NOT_MODIFIED)
            .header(header::ETAG, &entry.proxy_etag)
            .header(header::CACHE_CONTROL, cache_control)
            .header(header::VARY, "Accept, Accept-Encoding")
            .header(HEADER_X_CACHE, x_cache);
        if let Some(ref serial) = entry.last_serial {
            builder = builder.header(HEADER_X_PYPI_LAST_SERIAL, serial);
        }
        return builder
            .body(Body::empty())
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
    }

    let mut builder = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, &entry.content_type)
        .header(header::ETAG, &entry.proxy_etag)
        .header(header::CACHE_CONTROL, cache_control)
        .header(header::VARY, "Accept, Accept-Encoding")
        .header(HEADER_X_CACHE, x_cache);

    if let Some(ref serial) = entry.last_serial {
        builder = builder.header(HEADER_X_PYPI_LAST_SERIAL, serial);
    }

    let body = if method == Method::HEAD {
        builder = builder.header(header::CONTENT_LENGTH, entry.body.len());
        Body::empty()
    } else {
        Body::from(entry.body.clone())
    };

    builder
        .body(body)
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

async fn handle_packages(
    State(ctx): State<IndexHandlerState>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    let Some(raw_path) = uri.path().strip_prefix(&ctx.index.packages_prefix) else {
        return rewrite_error_response(RewriteError::InvalidPath);
    };
    match ctx
        .index
        .mapper
        .resolve_packages_path(raw_path, uri.query())
    {
        Ok(upstream_url) => serve_package(ctx, method, upstream_url, headers).await,
        Err(err) => rewrite_error_response(err),
    }
}

async fn handle_proxy(
    State(ctx): State<IndexHandlerState>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    let Some(rest) = uri.path().strip_prefix(&ctx.index.proxy_prefix) else {
        return rewrite_error_response(RewriteError::InvalidPath);
    };
    let Some((scheme, after_scheme)) = rest.split_once('/') else {
        return rewrite_error_response(RewriteError::InvalidPath);
    };
    let Some((encoded_authority, raw_path)) = after_scheme.split_once('/') else {
        return rewrite_error_response(RewriteError::InvalidPath);
    };
    match ctx
        .index
        .mapper
        .resolve_proxy_path(scheme, encoded_authority, raw_path, uri.query())
    {
        Ok(upstream_url) => serve_package(ctx, method, upstream_url, headers).await,
        Err(err) => rewrite_error_response(err),
    }
}

fn rewrite_error_response(err: RewriteError) -> Response {
    let status = match err {
        RewriteError::ForbiddenHost(_) => StatusCode::FORBIDDEN,
        RewriteError::PackagesBaseNotConfigured => StatusCode::NOT_FOUND,
        _ => StatusCode::BAD_REQUEST,
    };
    (status, err.to_string()).into_response()
}

async fn serve_package(
    ctx: IndexHandlerState,
    method: Method,
    upstream_url: Url,
    req_headers: HeaderMap,
) -> Response {
    let cache_key = upstream_url.as_str().to_string();
    let filename = upstream_url
        .path_segments()
        .and_then(|mut s| s.next_back())
        .filter(|s| !s.is_empty())
        .unwrap_or("package")
        .to_string();

    // 1. Handle HEAD requests without triggering a full package download on miss.
    if method == Method::HEAD {
        if let Some(pkg) = ctx.app.cache.peek(&cache_key) {
            let mut builder = Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, &pkg.meta.content_type)
                .header(header::CONTENT_LENGTH, pkg.meta.size)
                .header(header::ACCEPT_RANGES, "bytes")
                .header(
                    header::CACHE_CONTROL,
                    "public, max-age=31536000, immutable",
                )
                .header(HEADER_X_CACHE, "HIT");
            if let Some(ref etag) = pkg.meta.etag {
                builder = builder.header(header::ETAG, etag);
            }
            if let Some(ref lm) = pkg.meta.last_modified {
                builder = builder.header(header::LAST_MODIFIED, lm);
            }
            return builder
                .body(Body::empty())
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
        }
        return proxy_head_request(&ctx, upstream_url).await;
    }

    // 2. Check disk cache (and touch LRU access time on hit).
    if let Some(pkg) = ctx.app.cache.get_and_touch(&cache_key) {
        if let Some(inm) = req_headers
            .get(header::IF_NONE_MATCH)
            .and_then(|v| v.to_str().ok())
            && let Some(ref etag) = pkg.meta.etag
            && etag_matches(inm, etag)
        {
            ctx.app.metrics.package_hits.fetch_add(1, Ordering::Relaxed);
            return Response::builder()
                .status(StatusCode::NOT_MODIFIED)
                .header(header::ETAG, etag)
                .header(HEADER_X_CACHE, "HIT")
                .body(Body::empty())
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
        }

        match tokio::fs::File::open(&pkg.data_path).await {
            Ok(mut file) => {
                let total_size = pkg.meta.size;

                // Handle Range requests directly from disk cache (crucial for uv!).
                if let Some(range_str) = req_headers
                    .get(header::RANGE)
                    .and_then(|v| v.to_str().ok())
                {
                    match parse_range_header(range_str, total_size) {
                        RangeParseResult::Unsatisfiable => {
                            return Response::builder()
                                .status(StatusCode::RANGE_NOT_SATISFIABLE)
                                .header(header::CONTENT_RANGE, format!("bytes */{total_size}"))
                                .header(HEADER_X_CACHE, "HIT")
                                .body(Body::empty())
                                .unwrap_or_else(|_| {
                                    StatusCode::INTERNAL_SERVER_ERROR.into_response()
                                });
                        }
                        RangeParseResult::Satisfiable(range) => {
                            if let Err(err) = file.seek(SeekFrom::Start(range.start)).await {
                                warn!(path = %pkg.data_path.display(), error = %err, "seek failed on cached file");
                                return (StatusCode::INTERNAL_SERVER_ERROR, "cache read error")
                                    .into_response();
                            }
                            let len = range.len();
                            let limited = file.take(len);
                            let stream = ReaderStream::with_capacity(limited, CACHE_STREAM_BUF_SIZE);

                            ctx.app.metrics.package_hits.fetch_add(1, Ordering::Relaxed);
                            ctx.app
                                .metrics
                                .bytes_served_from_cache
                                .fetch_add(len, Ordering::Relaxed);

                            let mut builder = Response::builder()
                                .status(StatusCode::PARTIAL_CONTENT)
                                .header(header::CONTENT_TYPE, &pkg.meta.content_type)
                                .header(header::CONTENT_LENGTH, len)
                                .header(
                                    header::CONTENT_RANGE,
                                    range.content_range_header(total_size),
                                )
                                .header(header::ACCEPT_RANGES, "bytes")
                                .header(
                                    header::CACHE_CONTROL,
                                    "public, max-age=31536000, immutable",
                                )
                                .header(HEADER_X_CACHE, "HIT");
                            if let Some(ref etag) = pkg.meta.etag {
                                builder = builder.header(header::ETAG, etag);
                            }
                            if let Some(ref lm) = pkg.meta.last_modified {
                                builder = builder.header(header::LAST_MODIFIED, lm);
                            }
                            return builder
                                .body(Body::from_stream(stream))
                                .unwrap_or_else(|_| {
                                    StatusCode::INTERNAL_SERVER_ERROR.into_response()
                                });
                        }
                        RangeParseResult::Ignore => {
                            // Fall through to full 200 OK per RFC 9110.
                        }
                    }
                }

                let stream = ReaderStream::with_capacity(file, CACHE_STREAM_BUF_SIZE);
                ctx.app.metrics.package_hits.fetch_add(1, Ordering::Relaxed);
                ctx.app
                    .metrics
                    .bytes_served_from_cache
                    .fetch_add(total_size, Ordering::Relaxed);

                debug!(index = %ctx.index.name, filename = %pkg.meta.filename, size = total_size, "cache HIT");

                let mut builder = Response::builder()
                    .status(StatusCode::OK)
                    .header(header::CONTENT_TYPE, &pkg.meta.content_type)
                    .header(header::CONTENT_LENGTH, total_size)
                    .header(header::ACCEPT_RANGES, "bytes")
                    .header(
                        header::CACHE_CONTROL,
                        "public, max-age=31536000, immutable",
                    )
                    .header(HEADER_X_CACHE, "HIT");
                if let Some(ref etag) = pkg.meta.etag {
                    builder = builder.header(header::ETAG, etag);
                }
                if let Some(ref lm) = pkg.meta.last_modified {
                    builder = builder.header(header::LAST_MODIFIED, lm);
                }
                return builder
                    .body(Body::from_stream(stream))
                    .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                // Rare race with concurrent eviction; seamlessly fall through to upstream fetch.
                debug!(path = %pkg.data_path.display(), "cached file removed concurrently, refetching");
            }
            Err(err) => {
                warn!(path = %pkg.data_path.display(), error = %err, "failed to open cached package");
            }
        }
    }

    // 3. Cache MISS with a Range header (e.g. uv peeking wheel ZIP metadata): pass through directly.
    if let Some(range_hdr) = req_headers.get(header::RANGE).cloned() {
        ctx.app
            .metrics
            .package_range_bypasses
            .fetch_add(1, Ordering::Relaxed);
        return proxy_range_request(&ctx, upstream_url, range_hdr).await;
    }

    // 4. Cache MISS (full GET): download from upstream and stream to downstream concurrently!
    match ctx
        .app
        .downloader
        .fetch_and_stream(
            cache_key,
            upstream_url,
            filename,
            ctx.index.upstream.clone(),
        )
        .await
    {
        DownloadOutcome::Stream {
            meta,
            body,
            coalesced,
            cache_bypass,
        } => {
            let x_cache = if cache_bypass {
                ctx.app
                    .metrics
                    .package_misses
                    .fetch_add(1, Ordering::Relaxed);
                "BYPASS"
            } else if coalesced {
                ctx.app
                    .metrics
                    .package_coalesced
                    .fetch_add(1, Ordering::Relaxed);
                "COALESCED"
            } else {
                ctx.app
                    .metrics
                    .package_misses
                    .fetch_add(1, Ordering::Relaxed);
                "MISS"
            };

            let mut builder = Response::builder()
                .status(meta.status)
                .header(header::CONTENT_TYPE, meta.content_type)
                .header(header::ACCEPT_RANGES, "bytes")
                .header(
                    header::CACHE_CONTROL,
                    "public, max-age=31536000, immutable",
                )
                .header(HEADER_X_CACHE, x_cache);

            if let Some(len) = meta.content_length {
                builder = builder.header(header::CONTENT_LENGTH, len);
            }
            if let Some(etag) = meta.etag {
                builder = builder.header(header::ETAG, etag);
            }
            if let Some(lm) = meta.last_modified {
                builder = builder.header(header::LAST_MODIFIED, lm);
            }

            builder
                .body(Body::from_stream(body))
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
        }
        DownloadOutcome::UpstreamNonOk {
            status,
            content_type,
            body,
        } => {
            let mut builder = Response::builder()
                .status(status)
                .header(HEADER_X_CACHE, "MISS");
            if let Some(ct) = content_type {
                builder = builder.header(header::CONTENT_TYPE, ct);
            }
            builder
                .body(Body::from(body))
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
        }
        DownloadOutcome::Error(msg) => (StatusCode::BAD_GATEWAY, msg).into_response(),
    }
}

async fn proxy_head_request(ctx: &IndexHandlerState, upstream_url: Url) -> Response {
    let resp = match ctx
        .index
        .upstream
        .package_client
        .head(upstream_url)
        .send()
        .await
    {
        Ok(r) => r,
        Err(err) => {
            return (StatusCode::BAD_GATEWAY, format!("upstream HEAD failed: {err}"))
                .into_response();
        }
    };

    let builder = copy_passthrough_headers(
        resp.headers(),
        Response::builder()
            .status(resp.status())
            .header(HEADER_X_CACHE, "MISS"),
    );
    builder
        .body(Body::empty())
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

async fn proxy_range_request(
    ctx: &IndexHandlerState,
    upstream_url: Url,
    range_hdr: HeaderValue,
) -> Response {
    let resp = match ctx
        .index
        .upstream
        .package_client
        .get(upstream_url)
        .header(header::RANGE, range_hdr)
        .send()
        .await
    {
        Ok(r) => r,
        Err(err) => {
            return (
                StatusCode::BAD_GATEWAY,
                format!("upstream Range request failed: {err}"),
            )
                .into_response();
        }
    };

    let builder = copy_passthrough_headers(
        resp.headers(),
        Response::builder()
            .status(resp.status())
            .header(HEADER_X_CACHE, "BYPASS"),
    );

    let metrics = Arc::clone(&ctx.app.metrics);
    let stream = resp.bytes_stream().map(move |res| match res {
        Ok(chunk) => {
            metrics
                .bytes_downloaded_from_upstream
                .fetch_add(chunk.len() as u64, Ordering::Relaxed);
            Ok(chunk)
        }
        Err(err) => Err(std::io::Error::other(err)),
    });

    builder
        .body(Body::from_stream(stream))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

fn copy_passthrough_headers(
    src: &HeaderMap,
    mut dst: axum::http::response::Builder,
) -> axum::http::response::Builder {
    for name in [
        header::CONTENT_TYPE,
        header::CONTENT_LENGTH,
        header::CONTENT_RANGE,
        header::ACCEPT_RANGES,
        header::ETAG,
        header::LAST_MODIFIED,
        header::CACHE_CONTROL,
    ] {
        if let Some(val) = src.get(&name) {
            dst = dst.header(name, val);
        }
    }
    dst
}

fn compute_weak_etag(body: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(body);
    let digest = hex::encode(hasher.finalize());
    format!("W/\"{}\"", &digest[..32])
}

/// Weak ETag comparison per RFC 9110 Section 8.8.3.2.
fn etag_matches(if_none_match: &str, current: &str) -> bool {
    fn strip_weak(s: &str) -> &str {
        let s = s.trim();
        s.strip_prefix("W/")
            .or_else(|| s.strip_prefix("w/"))
            .unwrap_or(s)
            .trim()
    }
    let target = strip_weak(current);
    for candidate in if_none_match.split(',') {
        let c = candidate.trim();
        if c == "*" || strip_weak(c) == target {
            return true;
        }
    }
    false
}
