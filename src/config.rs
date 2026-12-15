use std::collections::{BTreeMap, HashSet};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use clap::Parser;
use serde::Deserialize;
use url::Url;

pub const DEFAULT_LISTEN: &str = "0.0.0.0:8080";
pub const DEFAULT_CACHE_DIR: &str = "./cache";
pub const DEFAULT_MAX_CACHE_SIZE: u64 = 10 * 1024 * 1024 * 1024; // 10 GiB
pub const DEFAULT_EVICT_HIGH_WATERMARK: f64 = 0.95;
pub const DEFAULT_EVICT_LOW_WATERMARK: f64 = 0.85;
pub const DEFAULT_UPSTREAM: &str = "https://pypi.org/simple/";
pub const DEFAULT_INDEX_TTL_SECS: u64 = 60;
pub const DEFAULT_INDEX_CACHE_MAX_BYTES: u64 = 128 * 1024 * 1024; // 128 MiB
pub const DEFAULT_CONNECT_TIMEOUT_SECS: u64 = 30;
pub const DEFAULT_READ_TIMEOUT_SECS: u64 = 60;

/// Built-in route names that cannot be used as named index identifiers.
pub const RESERVED_INDEX_NAMES: &[&str] = &[
    "default",
    "simple",
    "packages",
    "proxy",
    "stats",
    "healthz",
];

#[derive(Debug, Parser)]
#[command(
    name = "pypicacher-rs",
    version,
    about = "High-performance PyPI caching proxy for uv and pip"
)]
pub struct CliArgs {
    /// Path to optional TOML configuration file
    #[arg(long, env = "PYPICACHER_CONFIG")]
    pub config: Option<PathBuf>,

    /// Address and port to listen on (e.g. 0.0.0.0:8080)
    #[arg(short = 'l', long, env = "PYPICACHER_LISTEN")]
    pub listen: Option<SocketAddr>,

    /// Directory to store cached package files on disk
    #[arg(short = 'c', long, env = "PYPICACHER_CACHE_DIR")]
    pub cache_dir: Option<PathBuf>,

    /// Maximum disk cache size (e.g. 10GiB, 500M, 20GB, or raw bytes)
    #[arg(short = 'm', long, env = "PYPICACHER_MAX_CACHE_SIZE")]
    pub max_cache_size: Option<String>,

    /// Start proactive LRU pruning when cache usage exceeds this fraction of max size (0.0..=1.0)
    #[arg(long, env = "PYPICACHER_EVICT_HIGH_WATERMARK")]
    pub evict_high_watermark: Option<f64>,

    /// Target fraction of max cache size after LRU pruning (0.0..=evict_high_watermark)
    #[arg(long, env = "PYPICACHER_EVICT_LOW_WATERMARK")]
    pub evict_low_watermark: Option<f64>,

    /// Upstream PyPI Simple index URL (default: https://pypi.org/simple/)
    #[arg(short = 'u', long, env = "PYPICACHER_UPSTREAM")]
    pub upstream: Option<String>,

    /// Optional upstream packages base URL mapped to /packages/ (auto-detected for pypi.org)
    #[arg(long, env = "PYPICACHER_UPSTREAM_PACKAGES_URL")]
    pub upstream_packages_url: Option<String>,

    /// Additional named indexes in `name=url` format, mounted at `/<name>/simple/` (repeatable or comma-separated)
    #[arg(short = 'i', long = "index", env = "PYPICACHER_INDEXES", value_delimiter = ',')]
    pub indexes: Vec<String>,

    /// Additional allowed upstream hosts for proxied package links (comma-separated)
    #[arg(long, env = "PYPICACHER_ALLOWED_UPSTREAM_HOSTS", value_delimiter = ',')]
    pub allowed_upstream_hosts: Option<Vec<String>>,

    /// Upstream HTTP/HTTPS/SOCKS5 proxy URL (e.g. http://proxy.lan:3128 or http://user:pass@proxy:3128)
    #[arg(short = 'p', long, env = "PYPICACHER_UPSTREAM_PROXY")]
    pub upstream_proxy: Option<String>,

    /// Comma-separated host list to bypass the upstream proxy
    #[arg(long, env = "PYPICACHER_NO_PROXY")]
    pub no_proxy: Option<String>,

    /// Disable reading system HTTP_PROXY / HTTPS_PROXY environment variables
    #[arg(long, env = "PYPICACHER_NO_SYSTEM_PROXY")]
    pub no_system_proxy: bool,

    /// Optional custom PEM CA certificate file for upstream / HTTPS proxy connections
    #[arg(long, env = "PYPICACHER_CA_CERT")]
    pub ca_cert: Option<PathBuf>,

    /// Accept invalid TLS certificates when connecting upstream (INSECURE - testing only)
    #[arg(long, env = "PYPICACHER_DANGER_ACCEPT_INVALID_CERTS")]
    pub danger_accept_invalid_certs: bool,

    /// TTL for cached /simple/<project>/ index pages (e.g. 60s, 5m, 0s)
    #[arg(long, env = "PYPICACHER_INDEX_TTL")]
    pub index_ttl: Option<String>,

    /// Maximum memory used by the in-memory /simple/ index cache (e.g. 128MiB)
    #[arg(long, env = "PYPICACHER_INDEX_CACHE_MAX_BYTES")]
    pub index_cache_max_bytes: Option<String>,

    /// Upstream TCP/TLS connect timeout (e.g. 30s)
    #[arg(long, env = "PYPICACHER_CONNECT_TIMEOUT")]
    pub connect_timeout: Option<String>,

    /// Upstream per-chunk read timeout (e.g. 60s)
    #[arg(long, env = "PYPICACHER_READ_TIMEOUT")]
    pub read_timeout: Option<String>,

    /// Log filter directive (e.g. info, debug, pypicacher_rs=debug)
    #[arg(long, env = "PYPICACHER_LOG_LEVEL")]
    pub log_level: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct FileIndexConfig {
    upstream: Option<String>,
    upstream_packages_url: Option<String>,
    allowed_upstream_hosts: Option<Vec<String>>,
    upstream_proxy: Option<String>,
    no_proxy: Option<String>,
    no_system_proxy: Option<bool>,
    ca_cert: Option<PathBuf>,
    danger_accept_invalid_certs: Option<bool>,
    index_ttl: Option<String>,
    connect_timeout: Option<String>,
    read_timeout: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct FileConfig {
    listen: Option<SocketAddr>,
    cache_dir: Option<PathBuf>,
    max_cache_size: Option<String>,
    evict_high_watermark: Option<f64>,
    evict_low_watermark: Option<f64>,
    upstream: Option<String>,
    upstream_packages_url: Option<String>,
    allowed_upstream_hosts: Option<Vec<String>>,
    upstream_proxy: Option<String>,
    no_proxy: Option<String>,
    no_system_proxy: Option<bool>,
    ca_cert: Option<PathBuf>,
    danger_accept_invalid_certs: Option<bool>,
    index_ttl: Option<String>,
    index_cache_max_bytes: Option<String>,
    connect_timeout: Option<String>,
    read_timeout: Option<String>,
    log_level: Option<String>,
    indexes: BTreeMap<String, FileIndexConfig>,
}

/// Fully resolved configuration for a single PyPI Simple Repository index.
#[derive(Debug, Clone)]
pub struct IndexConfig {
    pub upstream: Url,
    pub upstream_packages_url: Option<Url>,
    pub allowed_upstream_hosts: Vec<String>,
    pub upstream_proxy: Option<String>,
    pub no_proxy: Option<String>,
    pub no_system_proxy: bool,
    pub ca_cert: Option<PathBuf>,
    pub danger_accept_invalid_certs: bool,
    pub index_ttl: Duration,
    pub connect_timeout: Duration,
    pub read_timeout: Duration,
}

impl IndexConfig {
    /// Returns true if two index configs share identical HTTP client settings and can
    /// safely share the same `reqwest::Client` connection pool.
    pub fn has_same_http_client_settings(&self, other: &Self) -> bool {
        self.upstream_proxy == other.upstream_proxy
            && self.no_proxy == other.no_proxy
            && self.no_system_proxy == other.no_system_proxy
            && self.ca_cert == other.ca_cert
            && self.danger_accept_invalid_certs == other.danger_accept_invalid_certs
            && self.connect_timeout == other.connect_timeout
            && self.read_timeout == other.read_timeout
    }
}

#[derive(Debug, Clone)]
pub struct Config {
    pub listen: SocketAddr,
    pub cache_dir: PathBuf,
    pub max_cache_size: u64,
    pub evict_high_watermark: f64,
    pub evict_low_watermark: f64,
    pub upstream: Url,
    pub upstream_packages_url: Option<Url>,
    pub allowed_upstream_hosts: Vec<String>,
    pub upstream_proxy: Option<String>,
    pub no_proxy: Option<String>,
    pub no_system_proxy: bool,
    pub ca_cert: Option<PathBuf>,
    pub danger_accept_invalid_certs: bool,
    pub index_ttl: Duration,
    pub index_cache_max_bytes: u64,
    pub connect_timeout: Duration,
    pub read_timeout: Duration,
    pub log_level: String,
    /// Additional named indexes mounted at `/<name>/simple/`.
    pub indexes: BTreeMap<String, IndexConfig>,
}

impl Config {
    pub fn from_cli(args: CliArgs) -> Result<Self> {
        let file_cfg = match &args.config {
            Some(path) => load_toml_config(path)?,
            None => FileConfig::default(),
        };
        Self::from_cli_and_file(args, file_cfg)
    }

    pub fn default_index_config(&self) -> IndexConfig {
        IndexConfig {
            upstream: self.upstream.clone(),
            upstream_packages_url: self.upstream_packages_url.clone(),
            allowed_upstream_hosts: self.allowed_upstream_hosts.clone(),
            upstream_proxy: self.upstream_proxy.clone(),
            no_proxy: self.no_proxy.clone(),
            no_system_proxy: self.no_system_proxy,
            ca_cert: self.ca_cert.clone(),
            danger_accept_invalid_certs: self.danger_accept_invalid_certs,
            index_ttl: self.index_ttl,
            connect_timeout: self.connect_timeout,
            read_timeout: self.read_timeout,
        }
    }

    fn from_cli_and_file(args: CliArgs, file_cfg: FileConfig) -> Result<Self> {
        let listen = args
            .listen
            .or(file_cfg.listen)
            .unwrap_or_else(|| DEFAULT_LISTEN.parse().expect("valid default listen addr"));

        let cache_dir = args
            .cache_dir
            .or(file_cfg.cache_dir)
            .unwrap_or_else(|| PathBuf::from(DEFAULT_CACHE_DIR));

        let max_cache_size = match args.max_cache_size.or(file_cfg.max_cache_size) {
            Some(s) => parse_byte_size(&s)
                .with_context(|| format!("invalid max_cache_size '{s}'"))?,
            None => DEFAULT_MAX_CACHE_SIZE,
        };
        if max_cache_size == 0 {
            bail!("max_cache_size must be greater than 0");
        }

        let evict_high_watermark = args
            .evict_high_watermark
            .or(file_cfg.evict_high_watermark)
            .unwrap_or(DEFAULT_EVICT_HIGH_WATERMARK);
        let evict_low_watermark = args
            .evict_low_watermark
            .or(file_cfg.evict_low_watermark)
            .unwrap_or(DEFAULT_EVICT_LOW_WATERMARK);

        if !(evict_high_watermark > 0.0 && evict_high_watermark <= 1.0) {
            bail!("evict_high_watermark must be in (0.0, 1.0], got {evict_high_watermark}");
        }
        if !(evict_low_watermark > 0.0 && evict_low_watermark <= evict_high_watermark) {
            bail!(
                "evict_low_watermark ({evict_low_watermark}) must be in (0.0, evict_high_watermark ({evict_high_watermark})]"
            );
        }

        let upstream_raw = args
            .upstream
            .or(file_cfg.upstream)
            .unwrap_or_else(|| DEFAULT_UPSTREAM.to_string());
        let upstream = normalize_base_url(&upstream_raw)
            .with_context(|| format!("invalid upstream URL '{upstream_raw}'"))?;

        let upstream_packages_url = match args
            .upstream_packages_url
            .or(file_cfg.upstream_packages_url)
        {
            Some(raw) if !raw.trim().is_empty() => Some(
                normalize_base_url(&raw)
                    .with_context(|| format!("invalid upstream_packages_url '{raw}'"))?,
            ),
            _ => default_packages_url(&upstream),
        };

        let allowed_upstream_hosts: Vec<String> = args
            .allowed_upstream_hosts
            .or(file_cfg.allowed_upstream_hosts)
            .unwrap_or_default()
            .into_iter()
            .map(|h| h.trim().to_ascii_lowercase())
            .filter(|h| !h.is_empty())
            .collect();

        let upstream_proxy = args
            .upstream_proxy
            .or(file_cfg.upstream_proxy)
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());

        let no_proxy = args
            .no_proxy
            .or(file_cfg.no_proxy)
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());

        let no_system_proxy = args.no_system_proxy || file_cfg.no_system_proxy.unwrap_or(false);
        let ca_cert = args.ca_cert.or(file_cfg.ca_cert);
        let danger_accept_invalid_certs = args.danger_accept_invalid_certs
            || file_cfg.danger_accept_invalid_certs.unwrap_or(false);

        let index_ttl = match args.index_ttl.or(file_cfg.index_ttl) {
            Some(s) => humantime::parse_duration(&s)
                .with_context(|| format!("invalid index_ttl '{s}'"))?,
            None => Duration::from_secs(DEFAULT_INDEX_TTL_SECS),
        };

        let index_cache_max_bytes = match args
            .index_cache_max_bytes
            .or(file_cfg.index_cache_max_bytes)
        {
            Some(s) => parse_byte_size(&s)
                .with_context(|| format!("invalid index_cache_max_bytes '{s}'"))?,
            None => DEFAULT_INDEX_CACHE_MAX_BYTES,
        };

        let connect_timeout = match args.connect_timeout.or(file_cfg.connect_timeout) {
            Some(s) => humantime::parse_duration(&s)
                .with_context(|| format!("invalid connect_timeout '{s}'"))?,
            None => Duration::from_secs(DEFAULT_CONNECT_TIMEOUT_SECS),
        };

        let read_timeout = match args.read_timeout.or(file_cfg.read_timeout) {
            Some(s) => humantime::parse_duration(&s)
                .with_context(|| format!("invalid read_timeout '{s}'"))?,
            None => Duration::from_secs(DEFAULT_READ_TIMEOUT_SECS),
        };

        let log_level = args
            .log_level
            .or(file_cfg.log_level)
            .unwrap_or_else(|| "info".to_string());

        // Merge TOML [indexes.<name>] entries with CLI `--index name=url` / PYPICACHER_INDEXES overrides.
        let mut raw_indexes = file_cfg.indexes;
        let mut seen_cli_indexes = HashSet::new();
        for spec in args.indexes {
            if spec.trim().is_empty() {
                continue;
            }
            let (name, url_raw) = parse_index_spec(&spec)?;
            if !seen_cli_indexes.insert(name.clone()) {
                bail!("duplicate --index entry for '{name}'");
            }
            raw_indexes.entry(name).or_default().upstream = Some(url_raw);
        }

        let mut indexes = BTreeMap::new();
        for (name, file_idx) in raw_indexes {
            validate_index_name(&name)?;

            let idx_upstream_raw = file_idx.upstream.ok_or_else(|| {
                anyhow::anyhow!("index '{name}' is missing required 'upstream' URL")
            })?;
            let idx_upstream = normalize_base_url(&idx_upstream_raw)
                .with_context(|| format!("invalid upstream URL for index '{name}': '{idx_upstream_raw}'"))?;

            let idx_packages_url = match file_idx.upstream_packages_url {
                Some(raw) if !raw.trim().is_empty() => Some(
                    normalize_base_url(&raw).with_context(|| {
                        format!("invalid upstream_packages_url for index '{name}': '{raw}'")
                    })?,
                ),
                Some(_) => None,
                None => default_packages_url(&idx_upstream),
            };

            let idx_allowed_hosts = match file_idx.allowed_upstream_hosts {
                Some(hosts) => hosts
                    .into_iter()
                    .map(|h| h.trim().to_ascii_lowercase())
                    .filter(|h| !h.is_empty())
                    .collect(),
                None => allowed_upstream_hosts.clone(),
            };

            let idx_upstream_proxy = match file_idx.upstream_proxy {
                Some(raw) => {
                    let trimmed = raw.trim().to_string();
                    if trimmed.is_empty() {
                        None
                    } else {
                        Some(trimmed)
                    }
                }
                None => upstream_proxy.clone(),
            };

            let idx_no_proxy = match file_idx.no_proxy {
                Some(raw) => {
                    let trimmed = raw.trim().to_string();
                    if trimmed.is_empty() {
                        None
                    } else {
                        Some(trimmed)
                    }
                }
                None => no_proxy.clone(),
            };

            let idx_no_system_proxy = file_idx.no_system_proxy.unwrap_or(no_system_proxy);

            let idx_ca_cert = match file_idx.ca_cert {
                Some(path) if path.as_os_str().is_empty() => None,
                Some(path) => Some(path),
                None => ca_cert.clone(),
            };

            let idx_danger_accept_invalid_certs = file_idx
                .danger_accept_invalid_certs
                .unwrap_or(danger_accept_invalid_certs);

            let idx_ttl = match file_idx.index_ttl {
                Some(s) => humantime::parse_duration(&s)
                    .with_context(|| format!("invalid index_ttl for index '{name}': '{s}'"))?,
                None => index_ttl,
            };

            let idx_connect_timeout = match file_idx.connect_timeout {
                Some(s) => humantime::parse_duration(&s).with_context(|| {
                    format!("invalid connect_timeout for index '{name}': '{s}'")
                })?,
                None => connect_timeout,
            };

            let idx_read_timeout = match file_idx.read_timeout {
                Some(s) => humantime::parse_duration(&s)
                    .with_context(|| format!("invalid read_timeout for index '{name}': '{s}'"))?,
                None => read_timeout,
            };

            indexes.insert(
                name,
                IndexConfig {
                    upstream: idx_upstream,
                    upstream_packages_url: idx_packages_url,
                    allowed_upstream_hosts: idx_allowed_hosts,
                    upstream_proxy: idx_upstream_proxy,
                    no_proxy: idx_no_proxy,
                    no_system_proxy: idx_no_system_proxy,
                    ca_cert: idx_ca_cert,
                    danger_accept_invalid_certs: idx_danger_accept_invalid_certs,
                    index_ttl: idx_ttl,
                    connect_timeout: idx_connect_timeout,
                    read_timeout: idx_read_timeout,
                },
            );
        }

        Ok(Self {
            listen,
            cache_dir,
            max_cache_size,
            evict_high_watermark,
            evict_low_watermark,
            upstream,
            upstream_packages_url,
            allowed_upstream_hosts,
            upstream_proxy,
            no_proxy,
            no_system_proxy,
            ca_cert,
            danger_accept_invalid_certs,
            index_ttl,
            index_cache_max_bytes,
            connect_timeout,
            read_timeout,
            log_level,
            indexes,
        })
    }
}

fn load_toml_config(path: &Path) -> Result<FileConfig> {
    let raw = std::fs::read_to_string(path)
        .with_context(|| format!("failed to read config file {}", path.display()))?;
    toml::from_str(&raw)
        .with_context(|| format!("failed to parse TOML config file {}", path.display()))
}

/// Parses a CLI/env `--index` specification in `name=url` format.
pub fn parse_index_spec(spec: &str) -> Result<(String, String)> {
    let Some((raw_name, raw_url)) = spec.split_once('=') else {
        bail!("invalid --index specification '{spec}': expected 'name=url' format");
    };
    let name = raw_name.trim();
    let url = raw_url.trim();
    validate_index_name(name)?;
    if url.is_empty() {
        bail!("invalid --index specification '{spec}': missing URL after '='");
    }
    Ok((name.to_string(), url.to_string()))
}

/// Validates a named index identifier used as the first URL path segment (`/<name>/simple/`).
pub fn validate_index_name(name: &str) -> Result<()> {
    if name.is_empty() || name.len() > 64 {
        bail!("invalid index name '{name}': must be between 1 and 64 characters");
    }
    let bytes = name.as_bytes();
    if !bytes[0].is_ascii_lowercase() && !bytes[0].is_ascii_digit() {
        bail!(
            "invalid index name '{name}': must start with a lowercase ASCII letter or digit"
        );
    }
    if name.ends_with('.') || name.contains("..") {
        bail!("invalid index name '{name}': must not end with '.' or contain '..'");
    }
    if !bytes.iter().all(|b| {
        b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'_' | b'.')
    }) {
        bail!(
            "invalid index name '{name}': only lowercase ASCII letters, digits, '-', '_', and '.' are allowed"
        );
    }
    if RESERVED_INDEX_NAMES.contains(&name) {
        if name == "default" {
            bail!(
                "index name 'default' is reserved; configure the default /simple/ index with top-level 'upstream'"
            );
        }
        bail!(
            "index name '{name}' is reserved because it conflicts with built-in route '/{name}'"
        );
    }
    Ok(())
}

/// Returns a display-safe URL string with any embedded password replaced by `***`.
pub fn redact_url(url: &Url) -> String {
    let mut redacted = url.clone();
    if redacted.password().is_some() {
        let _ = redacted.set_password(Some("***"));
    }
    redacted.to_string()
}

pub fn normalize_base_url(raw: &str) -> Result<Url> {
    let mut url = Url::parse(raw.trim())?;
    match url.scheme() {
        "http" | "https" => {}
        other => bail!("unsupported URL scheme '{other}', expected http or https"),
    }
    if !url.path().ends_with('/') {
        let new_path = format!("{}/", url.path());
        url.set_path(&new_path);
    }
    Ok(url)
}

fn default_packages_url(upstream: &Url) -> Option<Url> {
    match upstream.host_str()?.to_ascii_lowercase().as_str() {
        "pypi.org" => Url::parse("https://files.pythonhosted.org/packages/").ok(),
        "test.pypi.org" => Url::parse("https://test-files.pythonhosted.org/packages/").ok(),
        _ => None,
    }
}

/// Parses human-readable byte sizes such as `10GiB`, `500M`, `20GB`, `1024KiB`, or `1048576`.
pub fn parse_byte_size(input: &str) -> Result<u64> {
    let cleaned: String = input
        .trim()
        .chars()
        .filter(|c| !c.is_whitespace() && *c != '_')
        .collect();
    if cleaned.is_empty() {
        bail!("empty byte size");
    }

    let split_idx = cleaned
        .find(|c: char| !c.is_ascii_digit() && c != '.')
        .unwrap_or(cleaned.len());
    let (num_str, unit_str) = cleaned.split_at(split_idx);

    if num_str.is_empty() {
        bail!("missing numeric value in '{input}'");
    }

    let multiplier: u128 = match unit_str.to_ascii_lowercase().as_str() {
        "" | "b" => 1,
        "k" | "kib" => 1024,
        "kb" => 1_000,
        "m" | "mib" => 1024_u128.pow(2),
        "mb" => 1_000_u128.pow(2),
        "g" | "gib" => 1024_u128.pow(3),
        "gb" => 1_000_u128.pow(3),
        "t" | "tib" => 1024_u128.pow(4),
        "tb" => 1_000_u128.pow(4),
        other => bail!("unknown size unit '{other}' in '{input}'"),
    };

    if num_str.contains('.') {
        let val: f64 = num_str
            .parse()
            .with_context(|| format!("invalid number '{num_str}'"))?;
        if !val.is_finite() || val < 0.0 {
            bail!("invalid byte size '{input}'");
        }
        let bytes = val * (multiplier as f64);
        if bytes > u64::MAX as f64 {
            bail!("byte size overflow in '{input}'");
        }
        Ok(bytes.round() as u64)
    } else {
        let val: u128 = num_str
            .parse()
            .with_context(|| format!("invalid integer '{num_str}'"))?;
        let bytes = val
            .checked_mul(multiplier)
            .ok_or_else(|| anyhow::anyhow!("byte size overflow in '{input}'"))?;
        u64::try_from(bytes).map_err(|_| anyhow::anyhow!("byte size overflow in '{input}'"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_byte_size() {
        assert_eq!(parse_byte_size("1024").unwrap(), 1024);
        assert_eq!(parse_byte_size("512B").unwrap(), 512);
        assert_eq!(parse_byte_size("1K").unwrap(), 1024);
        assert_eq!(parse_byte_size("1KiB").unwrap(), 1024);
        assert_eq!(parse_byte_size("1KB").unwrap(), 1000);
        assert_eq!(parse_byte_size("10M").unwrap(), 10 * 1024 * 1024);
        assert_eq!(parse_byte_size("10MB").unwrap(), 10_000_000);
        assert_eq!(parse_byte_size("1.5GiB").unwrap(), 1_610_612_736);
        assert_eq!(parse_byte_size("2 G").unwrap(), 2 * 1024 * 1024 * 1024);
        assert!(parse_byte_size("").is_err());
        assert!(parse_byte_size("10XB").is_err());
    }

    #[test]
    fn test_normalize_base_url() {
        assert_eq!(
            normalize_base_url("https://pypi.org/simple").unwrap().as_str(),
            "https://pypi.org/simple/"
        );
        assert_eq!(
            normalize_base_url("https://pypi.org/simple/").unwrap().as_str(),
            "https://pypi.org/simple/"
        );
        assert!(normalize_base_url("ftp://pypi.org/simple/").is_err());
    }

    #[test]
    fn test_validate_index_name() {
        assert!(validate_index_name("pytorch").is_ok());
        assert!(validate_index_name("pytorch-cu124").is_ok());
        assert!(validate_index_name("corp_internal").is_ok());
        assert!(validate_index_name("cuda12.4").is_ok());

        assert!(validate_index_name("").is_err());
        assert!(validate_index_name("PyTorch").is_err());
        assert!(validate_index_name("-leading").is_err());
        assert!(validate_index_name(".leading").is_err());
        assert!(validate_index_name("trailing.").is_err());
        assert!(validate_index_name("bad..dot").is_err());
        assert!(validate_index_name("bad/slash").is_err());
        for reserved in RESERVED_INDEX_NAMES {
            assert!(validate_index_name(reserved).is_err());
        }
    }

    #[test]
    fn test_parse_index_spec() {
        let (name, url) =
            parse_index_spec("pytorch=https://download.pytorch.org/whl/cu124/").unwrap();
        assert_eq!(name, "pytorch");
        assert_eq!(url, "https://download.pytorch.org/whl/cu124/");

        // Query string containing '=' is preserved intact.
        let (name, url) =
            parse_index_spec("corp=https://pypi.corp.lan/simple/?token=abc=def").unwrap();
        assert_eq!(name, "corp");
        assert_eq!(url, "https://pypi.corp.lan/simple/?token=abc=def");

        assert!(parse_index_spec("missing-equals").is_err());
        assert!(parse_index_spec("pytorch=").is_err());
        assert!(parse_index_spec("simple=https://example.com/simple/").is_err());
    }

    #[test]
    fn test_toml_and_cli_multi_index_inheritance_and_overrides() {
        let toml_str = r#"
upstream = "https://pypi.org/simple/"
allowed_upstream_hosts = ["global-mirror.lan"]
upstream_proxy = "http://global-proxy:3128"
no_proxy = "localhost"
index_ttl = "60s"
connect_timeout = "15s"
read_timeout = "45s"

[indexes.pytorch]
upstream = "https://download.pytorch.org/whl/cu121/"
index_ttl = "5m"

[indexes.internal]
upstream = "https://pypi.corp.lan/simple"
upstream_packages_url = "https://files.corp.lan/pkgs"
allowed_upstream_hosts = ["cdn.corp.lan:8443"]
upstream_proxy = "none"
ca_cert = "/etc/ssl/corp.pem"
danger_accept_invalid_certs = true
connect_timeout = "10s"

[indexes.testpypi]
upstream = "https://test.pypi.org/simple/"
"#;

        let file_cfg: FileConfig = toml::from_str(toml_str).unwrap();
        let args = CliArgs::parse_from([
            "pypicacher-rs",
            "--index",
            "pytorch=https://download.pytorch.org/whl/cu124/",
            "--index",
            "extra=https://extra.example.com/simple",
        ]);
        let cfg = Config::from_cli_and_file(args, file_cfg).unwrap();

        assert_eq!(cfg.indexes.len(), 4);

        // CLI overrides pytorch's upstream URL while preserving its TOML index_ttl and inheriting global proxy.
        let pytorch = &cfg.indexes["pytorch"];
        assert_eq!(
            pytorch.upstream.as_str(),
            "https://download.pytorch.org/whl/cu124/"
        );
        assert!(pytorch.upstream_packages_url.is_none());
        assert_eq!(pytorch.index_ttl, Duration::from_secs(300));
        assert_eq!(
            pytorch.upstream_proxy.as_deref(),
            Some("http://global-proxy:3128")
        );
        assert_eq!(pytorch.allowed_upstream_hosts, vec!["global-mirror.lan"]);
        assert!(pytorch.has_same_http_client_settings(&cfg.default_index_config()));

        // internal overrides proxy/TLS/hosts/packages_url.
        let internal = &cfg.indexes["internal"];
        assert_eq!(internal.upstream.as_str(), "https://pypi.corp.lan/simple/");
        assert_eq!(
            internal.upstream_packages_url.as_ref().unwrap().as_str(),
            "https://files.corp.lan/pkgs/"
        );
        assert_eq!(internal.allowed_upstream_hosts, vec!["cdn.corp.lan:8443"]);
        assert_eq!(internal.upstream_proxy.as_deref(), Some("none"));
        assert_eq!(internal.ca_cert, Some(PathBuf::from("/etc/ssl/corp.pem")));
        assert!(internal.danger_accept_invalid_certs);
        assert_eq!(internal.connect_timeout, Duration::from_secs(10));
        assert_eq!(internal.read_timeout, Duration::from_secs(45));
        assert!(!internal.has_same_http_client_settings(&cfg.default_index_config()));

        // testpypi auto-detects test-files.pythonhosted.org.
        let testpypi = &cfg.indexes["testpypi"];
        assert_eq!(
            testpypi.upstream_packages_url.as_ref().unwrap().as_str(),
            "https://test-files.pythonhosted.org/packages/"
        );

        // extra added via CLI inherits global defaults.
        let extra = &cfg.indexes["extra"];
        assert_eq!(extra.upstream.as_str(), "https://extra.example.com/simple/");
        assert_eq!(extra.index_ttl, Duration::from_secs(60));
    }

    #[test]
    fn test_duplicate_cli_index_rejected() {
        let args = CliArgs::parse_from([
            "pypicacher-rs",
            "--index",
            "foo=https://a.example.com/simple/",
            "--index",
            "foo=https://b.example.com/simple/",
        ]);
        assert!(Config::from_cli_and_file(args, FileConfig::default()).is_err());
    }

    #[test]
    fn test_redact_url() {
        let u = Url::parse("https://alice:secret@pypi.corp.lan/simple/").unwrap();
        assert_eq!(redact_url(&u), "https://alice:***@pypi.corp.lan/simple/");
        let u2 = Url::parse("https://pypi.org/simple/").unwrap();
        assert_eq!(redact_url(&u2), "https://pypi.org/simple/");
    }
}
