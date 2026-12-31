//! Daemon configuration: defaults → TOML → env → CLI.

use std::env;
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::Duration;

use aa_link::{
    AOA_DEFAULT_PATH, AOA_INTER_CHUNK_DELAY_MS, AOA_MAX_CHUNK, TTY_BAUD, TTY_DEFAULT_PATH,
};
use aa_registers::UnitId;
use anyhow::{Context, Result, bail};
use clap::{Parser, ValueEnum};
use serde::Deserialize;
use tracing_subscriber::EnvFilter;

/// Default bind address (local-only, architecture default).
pub(crate) const DEFAULT_BIND: &str = "127.0.0.1:2026";

/// Default AOA chunk size ([`aa_link::AOA_MAX_CHUNK`]).
pub(crate) const DEFAULT_AOA_CHUNK_SIZE: usize = AOA_MAX_CHUNK;

/// Default inter-chunk delay in milliseconds ([`aa_link::AOA_INTER_CHUNK_DELAY_MS`]).
pub(crate) const DEFAULT_AOA_CHUNK_DELAY_MS: u64 = AOA_INTER_CHUNK_DELAY_MS;

/// Default TTY baud rate ([`aa_link::TTY_BAUD`]).
pub(crate) const DEFAULT_TTY_BAUD: u32 = TTY_BAUD;

/// Default tracing level when `RUST_LOG` is unset.
pub(crate) const DEFAULT_LOG_LEVEL: &str = "info";

/// Default idle failsafe timeout: the failsafe is disabled by default; set
/// `ws_idle_timeout_minutes` to a positive value (in minutes) to enable
/// powering off AIRCON units after that long with zero connected WebSocket
/// clients.
pub(crate) const DEFAULT_WS_IDLE_TIMEOUT: Duration = Duration::ZERO;

/// Default minimum interval between consecutive idle-failsafe power-off
/// writes (cross-episode rate limit).
pub(crate) const DEFAULT_WS_IDLE_RETRY_INTERVAL: Duration = Duration::from_mins(1);

/// Upper bound on the idle failsafe timeout (1 year): beyond this the
/// deadline arithmetic could overflow `Instant` inside the watchdog task,
/// panicking it and silently disabling the failsafe.
pub(crate) const MAX_WS_IDLE_TIMEOUT: Duration = Duration::from_hours(8760);

/// Default interval between daemon-initiated WebSocket keepalive pings.
pub(crate) const DEFAULT_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(30);

/// Default grace period after a keepalive ping for any inbound frame (pong).
pub(crate) const DEFAULT_KEEPALIVE_PONG_TIMEOUT: Duration = Duration::from_secs(75);

/// Default timeout waiting for a fresh engine snapshot after connect.
pub(crate) const DEFAULT_SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(15);

/// Upper bound on keepalive / snapshot durations (1 year): same
/// `Instant` overflow rationale as [`MAX_WS_IDLE_TIMEOUT`].
pub(crate) const MAX_KEEPALIVE_SNAPSHOT_TIMEOUT: Duration = Duration::from_hours(8760);

/// Default file for saved sensor pairings.
pub(crate) const DEFAULT_SENSOR_RECOVERY_PATH: &str = "/var/lib/cb-daemon/sensor-pairings.json";

/// Default number of recovery attempts before giving up.
pub(crate) const DEFAULT_SENSOR_RECOVERY_MAX_ATTEMPTS: u32 = 3;

/// Most recovery attempts that can be configured.
pub(crate) const MAX_SENSOR_RECOVERY_MAX_ATTEMPTS: u32 = 10;

/// Default wait between recovery attempts.
pub(crate) const DEFAULT_SENSOR_RECOVERY_RETRY_INTERVAL: Duration = Duration::from_mins(3);

/// Shortest wait between recovery attempts that can be configured.
pub(crate) const MIN_SENSOR_RECOVERY_RETRY_INTERVAL: Duration = Duration::from_mins(2);

/// Longest wait between recovery attempts (1 year).
pub(crate) const MAX_SENSOR_RECOVERY_RETRY_INTERVAL: Duration = Duration::from_hours(8760);

const ETC_CONFIG: &str = "/etc/cb-daemon/config.toml";
const CWD_CONFIG: &str = "./config.toml";

/// Link backend selection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum Backend {
    /// In-memory [`aa_link::MockLink`] + negotiate/dump feeder (never opens accessory).
    Mock,
    /// Raw `/dev/usb_accessory` ([`aa_link::AoaLink`]).
    Aoa,
    /// USB-serial / USB-RS485 TTY ([`aa_link::TtyLink`]).
    Tty,
}

impl FromStr for Backend {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        parse_backend(s)
    }
}

impl Backend {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Mock => "mock",
            Self::Aoa => "aoa",
            Self::Tty => "tty",
        }
    }
}

fn parse_backend(s: &str) -> Result<Backend> {
    match s.trim().to_ascii_lowercase().as_str() {
        "mock" => Ok(Backend::Mock),
        "aoa" => Ok(Backend::Aoa),
        "tty" => Ok(Backend::Tty),
        other => bail!("unknown backend `{other}`; expected mock, aoa, or tty"),
    }
}

/// Merged runtime configuration for `cb-daemon`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    /// Byte-link backend.
    pub backend: Backend,
    /// Device path for `aoa` / `tty` (crate defaults when omitted).
    pub device: Option<PathBuf>,
    /// HTTP / WebSocket bind address.
    pub bind: SocketAddr,
    /// Optional 20-bit unit id hint (logged at startup; unused by engine in D9).
    pub unit_id_hint: Option<UnitId>,
    /// Tracing filter level when `RUST_LOG` is unset.
    pub log_level: String,
    /// AOA max payload chunk size (≥ 1).
    pub aoa_chunk_size: usize,
    /// AOA inter-chunk delay in milliseconds.
    pub aoa_chunk_delay_ms: u64,
    /// TTY baud rate (> 0).
    pub tty_baud: u32,
    /// Idle failsafe: power off AIRCON units after this long with zero
    /// connected WebSocket clients (`0` = failsafe disabled).
    pub ws_idle_timeout: Duration,
    /// Minimum interval between consecutive idle-failsafe power-off writes
    /// across idle episodes (≥ 1 s). The failsafe fires once per episode; this
    /// only rate-limits a flapping client from causing a fire/log storm.
    pub ws_idle_retry_interval: Duration,
    /// Daemon-initiated WebSocket keepalive ping interval (≥ 1 s).
    pub keepalive_interval: Duration,
    /// Grace period after a keepalive ping for any inbound frame (≥ `keepalive_interval`).
    pub keepalive_pong_timeout: Duration,
    /// Timeout waiting for a fresh engine snapshot after connect (> 0).
    pub snapshot_timeout: Duration,
    /// Save sensor pairings and restore them if the CB loses them.
    pub sensor_recovery_enabled: bool,
    /// File for saved sensor pairings (absolute).
    pub sensor_recovery_path: PathBuf,
    /// Recovery attempts before giving up (1-10).
    pub sensor_recovery_max_attempts: u32,
    /// Wait between recovery attempts (120 s to 1 year).
    pub sensor_recovery_retry_interval: Duration,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            backend: Backend::Mock,
            device: None,
            bind: default_bind(),
            unit_id_hint: None,
            log_level: DEFAULT_LOG_LEVEL.to_owned(),
            aoa_chunk_size: DEFAULT_AOA_CHUNK_SIZE,
            aoa_chunk_delay_ms: DEFAULT_AOA_CHUNK_DELAY_MS,
            tty_baud: DEFAULT_TTY_BAUD,
            ws_idle_timeout: DEFAULT_WS_IDLE_TIMEOUT,
            ws_idle_retry_interval: DEFAULT_WS_IDLE_RETRY_INTERVAL,
            keepalive_interval: DEFAULT_KEEPALIVE_INTERVAL,
            keepalive_pong_timeout: DEFAULT_KEEPALIVE_PONG_TIMEOUT,
            snapshot_timeout: DEFAULT_SNAPSHOT_TIMEOUT,
            sensor_recovery_enabled: false,
            sensor_recovery_path: PathBuf::from(DEFAULT_SENSOR_RECOVERY_PATH),
            sensor_recovery_max_attempts: DEFAULT_SENSOR_RECOVERY_MAX_ATTEMPTS,
            sensor_recovery_retry_interval: DEFAULT_SENSOR_RECOVERY_RETRY_INTERVAL,
        }
    }
}

fn default_bind() -> SocketAddr {
    DEFAULT_BIND
        .parse()
        .unwrap_or_else(|_| SocketAddr::from(([127, 0, 0, 1], 2026)))
}

/// Optional fields from a TOML config file.
#[derive(Debug, Clone, Default, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct FileConfig {
    /// `mock` | `aoa` | `tty`.
    pub backend: Option<String>,
    /// Device path override.
    pub device: Option<PathBuf>,
    /// Bind address string (e.g. `127.0.0.1:2026`).
    pub bind: Option<String>,
    /// Five-hex unit id hint.
    pub unit_id_hint: Option<String>,
    /// Tracing level.
    pub log_level: Option<String>,
    /// AOA chunk size.
    pub aoa_chunk_size: Option<usize>,
    /// AOA inter-chunk delay (ms).
    pub aoa_chunk_delay_ms: Option<u64>,
    /// TTY baud.
    pub tty_baud: Option<u32>,
    /// Idle failsafe timeout in minutes (`0` disables).
    pub ws_idle_timeout_minutes: Option<u64>,
    /// Idle failsafe minimum interval between fires (seconds).
    pub ws_idle_retry_seconds: Option<u64>,
    /// Keepalive ping interval in seconds.
    pub keepalive_interval_seconds: Option<u64>,
    /// Keepalive pong grace period in seconds.
    pub keepalive_pong_timeout_seconds: Option<u64>,
    /// Snapshot-wait timeout in seconds.
    pub snapshot_timeout_seconds: Option<u64>,
    /// Turn sensor-pairing recovery on or off.
    pub sensor_recovery_enabled: Option<bool>,
    /// File for saved sensor pairings.
    pub sensor_recovery_path: Option<PathBuf>,
    /// Recovery attempts before giving up.
    pub sensor_recovery_max_attempts: Option<u32>,
    /// Wait between recovery attempts (seconds).
    pub sensor_recovery_retry_seconds: Option<u64>,
}

/// CLI flags (only applied when present).
#[derive(Debug, Clone, Default, Parser, PartialEq, Eq)]
#[command(name = "cb-daemon", about = "Control Box mailbox sync daemon")]
pub struct CliArgs {
    /// Path to TOML config (`CB_DAEMON_CONFIG` when omitted).
    #[arg(long)]
    pub config: Option<PathBuf>,

    /// Byte-link backend.
    #[arg(long, value_enum)]
    pub backend: Option<Backend>,

    /// Device path for `aoa` / `tty`.
    #[arg(long)]
    pub device: Option<PathBuf>,

    /// HTTP / WebSocket bind address.
    #[arg(long)]
    pub bind: Option<SocketAddr>,

    /// Tracing level (`error`/`warn`/`info`/`debug`/`trace`).
    #[arg(long)]
    pub log_level: Option<String>,

    /// Optional 5-hex unit id hint.
    #[arg(long)]
    pub unit_id_hint: Option<String>,

    /// AOA max chunk size.
    #[arg(long)]
    pub aoa_chunk_size: Option<usize>,

    /// AOA inter-chunk delay in milliseconds.
    #[arg(long)]
    pub aoa_chunk_delay_ms: Option<u64>,

    /// TTY baud rate.
    #[arg(long)]
    pub tty_baud: Option<u32>,

    /// Idle failsafe timeout in minutes (0 disables the failsafe).
    #[arg(long)]
    pub ws_idle_timeout_minutes: Option<u64>,

    /// Idle failsafe minimum interval between fires (seconds).
    #[arg(long)]
    pub ws_idle_retry_seconds: Option<u64>,

    /// Daemon-initiated keepalive ping interval in seconds.
    #[arg(long)]
    pub keepalive_interval_seconds: Option<u64>,

    /// Keepalive pong grace period in seconds.
    #[arg(long)]
    pub keepalive_pong_timeout_seconds: Option<u64>,

    /// Snapshot-wait timeout in seconds.
    #[arg(long)]
    pub snapshot_timeout_seconds: Option<u64>,

    /// Turn sensor-pairing recovery on or off (`true` or `false`).
    #[arg(long)]
    pub sensor_recovery_enabled: Option<bool>,

    /// File for saved sensor pairings.
    #[arg(long)]
    pub sensor_recovery_path: Option<PathBuf>,

    /// Recovery attempts before giving up (1-10).
    #[arg(long)]
    pub sensor_recovery_max_attempts: Option<u32>,

    /// Wait between recovery attempts (seconds).
    #[arg(long)]
    pub sensor_recovery_retry_seconds: Option<u64>,
}

/// Environment overlay (manual; clear precedence over clap env feature).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EnvOverrides {
    /// `CB_DAEMON_CONFIG`
    pub config: Option<PathBuf>,
    /// `CB_DAEMON_BACKEND`
    pub backend: Option<String>,
    /// `CB_DAEMON_DEVICE`
    pub device: Option<PathBuf>,
    /// `CB_DAEMON_BIND`
    pub bind: Option<String>,
    /// `CB_DAEMON_LOG_LEVEL`
    pub log_level: Option<String>,
    /// `CB_DAEMON_UNIT_ID_HINT`
    pub unit_id_hint: Option<String>,
    /// `CB_DAEMON_AOA_CHUNK_SIZE`
    pub aoa_chunk_size: Option<String>,
    /// `CB_DAEMON_AOA_CHUNK_DELAY_MS`
    pub aoa_chunk_delay_ms: Option<String>,
    /// `CB_DAEMON_TTY_BAUD`
    pub tty_baud: Option<String>,
    /// `CB_DAEMON_WS_IDLE_TIMEOUT_MINUTES`
    pub ws_idle_timeout_minutes: Option<String>,
    /// `CB_DAEMON_WS_IDLE_RETRY_SECONDS`
    pub ws_idle_retry_seconds: Option<String>,
    /// `CB_DAEMON_KEEPALIVE_INTERVAL_SECONDS`
    pub keepalive_interval_seconds: Option<String>,
    /// `CB_DAEMON_KEEPALIVE_PONG_TIMEOUT_SECONDS`
    pub keepalive_pong_timeout_seconds: Option<String>,
    /// `CB_DAEMON_SNAPSHOT_TIMEOUT_SECONDS`
    pub snapshot_timeout_seconds: Option<String>,
    /// `CB_DAEMON_SENSOR_RECOVERY_ENABLED`
    pub sensor_recovery_enabled: Option<String>,
    /// `CB_DAEMON_SENSOR_RECOVERY_PATH`
    pub sensor_recovery_path: Option<PathBuf>,
    /// `CB_DAEMON_SENSOR_RECOVERY_MAX_ATTEMPTS`
    pub sensor_recovery_max_attempts: Option<String>,
    /// `CB_DAEMON_SENSOR_RECOVERY_RETRY_SECONDS`
    pub sensor_recovery_retry_seconds: Option<String>,
}

impl EnvOverrides {
    /// Read overlay values from the process environment.
    #[must_use]
    pub fn from_os() -> Self {
        Self {
            config: env::var_os("CB_DAEMON_CONFIG").map(PathBuf::from),
            backend: env::var("CB_DAEMON_BACKEND").ok(),
            device: env::var_os("CB_DAEMON_DEVICE").map(PathBuf::from),
            bind: env::var("CB_DAEMON_BIND").ok(),
            log_level: env::var("CB_DAEMON_LOG_LEVEL").ok(),
            unit_id_hint: env::var("CB_DAEMON_UNIT_ID_HINT").ok(),
            aoa_chunk_size: env::var("CB_DAEMON_AOA_CHUNK_SIZE").ok(),
            aoa_chunk_delay_ms: env::var("CB_DAEMON_AOA_CHUNK_DELAY_MS").ok(),
            tty_baud: env::var("CB_DAEMON_TTY_BAUD").ok(),
            ws_idle_timeout_minutes: env::var("CB_DAEMON_WS_IDLE_TIMEOUT_MINUTES").ok(),
            ws_idle_retry_seconds: env::var("CB_DAEMON_WS_IDLE_RETRY_SECONDS").ok(),
            keepalive_interval_seconds: env::var("CB_DAEMON_KEEPALIVE_INTERVAL_SECONDS").ok(),
            keepalive_pong_timeout_seconds: env::var("CB_DAEMON_KEEPALIVE_PONG_TIMEOUT_SECONDS")
                .ok(),
            snapshot_timeout_seconds: env::var("CB_DAEMON_SNAPSHOT_TIMEOUT_SECONDS").ok(),
            sensor_recovery_enabled: env::var("CB_DAEMON_SENSOR_RECOVERY_ENABLED").ok(),
            sensor_recovery_path: env::var_os("CB_DAEMON_SENSOR_RECOVERY_PATH").map(PathBuf::from),
            sensor_recovery_max_attempts: env::var("CB_DAEMON_SENSOR_RECOVERY_MAX_ATTEMPTS").ok(),
            sensor_recovery_retry_seconds: env::var("CB_DAEMON_SENSOR_RECOVERY_RETRY_SECONDS").ok(),
        }
    }
}

/// Parse CLI + load/merge config from file, env, and CLI (CLI wins).
///
/// # Errors
///
/// Returns an error on missing explicit config path, TOML/parse failures, or
/// validation failures.
pub fn load_config() -> Result<Config> {
    let cli = CliArgs::parse();
    load_config_from(&cli, &EnvOverrides::from_os())
}

/// Load/merge with explicit CLI and env overlays (tests + binary).
///
/// # Errors
///
/// Same as [`load_config`].
pub fn load_config_from(cli: &CliArgs, env: &EnvOverrides) -> Result<Config> {
    let path = resolve_config_path(cli.config.as_deref(), env.config.as_deref())?;
    let file = match path {
        Some(ref p) => Some(load_file_config(p)?),
        None => None,
    };
    let mut cfg = Config::default();
    if let Some(ref file) = file {
        apply_file(&mut cfg, file)?;
    }
    apply_env(&mut cfg, env)?;
    apply_cli(&mut cfg, cli)?;
    validate(&cfg)?;
    Ok(cfg)
}

/// Resolve config file path per search rules.
///
/// - Explicit (`--config` or `CB_DAEMON_CONFIG`): must exist.
/// - Else first existing of `/etc/cb-daemon/config.toml` then `./config.toml`.
/// - Neither → `Ok(None)` (defaults only).
///
/// # Errors
///
/// Explicit path missing → error.
pub fn resolve_config_path(
    cli_config: Option<&Path>,
    env_config: Option<&Path>,
) -> Result<Option<PathBuf>> {
    resolve_config_path_with(cli_config, env_config, Path::is_file)
}

/// Resolve config path using injectable existence checks (unit tests).
fn resolve_config_path_with<F>(
    cli_config: Option<&Path>,
    env_config: Option<&Path>,
    exists: F,
) -> Result<Option<PathBuf>>
where
    F: Fn(&Path) -> bool,
{
    if let Some(path) = cli_config.or(env_config) {
        if exists(path) {
            return Ok(Some(path.to_path_buf()));
        }
        bail!(
            "config file not found: {} (set via --config or CB_DAEMON_CONFIG)",
            path.display()
        );
    }
    for candidate in [ETC_CONFIG, CWD_CONFIG] {
        let path = Path::new(candidate);
        if exists(path) {
            return Ok(Some(path.to_path_buf()));
        }
    }
    Ok(None)
}

fn load_file_config(path: &Path) -> Result<FileConfig> {
    let text =
        fs::read_to_string(path).with_context(|| format!("read config {}", path.display()))?;
    toml::from_str(&text).with_context(|| format!("parse config TOML {}", path.display()))
}

fn apply_file(cfg: &mut Config, file: &FileConfig) -> Result<()> {
    if let Some(ref backend) = file.backend {
        cfg.backend =
            parse_backend(backend).with_context(|| format!("config file backend `{backend}`"))?;
    }
    if let Some(ref device) = file.device {
        cfg.device = Some(device.clone());
    }
    if let Some(ref bind) = file.bind {
        cfg.bind = bind
            .parse()
            .with_context(|| format!("config file bind `{bind}`"))?;
    }
    if let Some(ref hint) = file.unit_id_hint {
        cfg.unit_id_hint = Some(parse_unit_id_hint(hint).context("config file unit_id_hint")?);
    }
    if let Some(ref level) = file.log_level {
        cfg.log_level.clone_from(level);
    }
    if let Some(size) = file.aoa_chunk_size {
        cfg.aoa_chunk_size = size;
    }
    if let Some(delay) = file.aoa_chunk_delay_ms {
        cfg.aoa_chunk_delay_ms = delay;
    }
    if let Some(baud) = file.tty_baud {
        cfg.tty_baud = baud;
    }
    if let Some(minutes) = file.ws_idle_timeout_minutes {
        cfg.ws_idle_timeout = Duration::from_secs(minutes.saturating_mul(60));
    }
    if let Some(seconds) = file.ws_idle_retry_seconds {
        cfg.ws_idle_retry_interval = Duration::from_secs(seconds);
    }
    if let Some(seconds) = file.keepalive_interval_seconds {
        cfg.keepalive_interval = Duration::from_secs(seconds);
    }
    if let Some(seconds) = file.keepalive_pong_timeout_seconds {
        cfg.keepalive_pong_timeout = Duration::from_secs(seconds);
    }
    if let Some(seconds) = file.snapshot_timeout_seconds {
        cfg.snapshot_timeout = Duration::from_secs(seconds);
    }
    if let Some(enabled) = file.sensor_recovery_enabled {
        cfg.sensor_recovery_enabled = enabled;
    }
    if let Some(ref path) = file.sensor_recovery_path {
        cfg.sensor_recovery_path.clone_from(path);
    }
    if let Some(attempts) = file.sensor_recovery_max_attempts {
        cfg.sensor_recovery_max_attempts = attempts;
    }
    if let Some(seconds) = file.sensor_recovery_retry_seconds {
        cfg.sensor_recovery_retry_interval = Duration::from_secs(seconds);
    }
    Ok(())
}

fn apply_env(cfg: &mut Config, env: &EnvOverrides) -> Result<()> {
    if let Some(ref backend) = env.backend {
        cfg.backend =
            parse_backend(backend).with_context(|| format!("CB_DAEMON_BACKEND `{backend}`"))?;
    }
    if let Some(ref device) = env.device {
        cfg.device = Some(device.clone());
    }
    if let Some(ref bind) = env.bind {
        cfg.bind = bind
            .parse()
            .with_context(|| format!("CB_DAEMON_BIND `{bind}`"))?;
    }
    if let Some(ref hint) = env.unit_id_hint {
        cfg.unit_id_hint = Some(parse_unit_id_hint(hint).context("CB_DAEMON_UNIT_ID_HINT")?);
    }
    if let Some(ref level) = env.log_level {
        cfg.log_level.clone_from(level);
    }
    if let Some(ref raw) = env.aoa_chunk_size {
        cfg.aoa_chunk_size = raw
            .parse()
            .with_context(|| format!("CB_DAEMON_AOA_CHUNK_SIZE `{raw}`"))?;
    }
    if let Some(ref raw) = env.aoa_chunk_delay_ms {
        cfg.aoa_chunk_delay_ms = raw
            .parse()
            .with_context(|| format!("CB_DAEMON_AOA_CHUNK_DELAY_MS `{raw}`"))?;
    }
    if let Some(ref raw) = env.tty_baud {
        cfg.tty_baud = raw
            .parse()
            .with_context(|| format!("CB_DAEMON_TTY_BAUD `{raw}`"))?;
    }
    if let Some(ref raw) = env.ws_idle_timeout_minutes {
        let minutes: u64 = raw
            .parse()
            .with_context(|| format!("CB_DAEMON_WS_IDLE_TIMEOUT_MINUTES `{raw}`"))?;
        cfg.ws_idle_timeout = Duration::from_secs(minutes.saturating_mul(60));
    }
    if let Some(ref raw) = env.ws_idle_retry_seconds {
        let seconds: u64 = raw
            .parse()
            .with_context(|| format!("CB_DAEMON_WS_IDLE_RETRY_SECONDS `{raw}`"))?;
        cfg.ws_idle_retry_interval = Duration::from_secs(seconds);
    }
    if let Some(ref raw) = env.keepalive_interval_seconds {
        let seconds: u64 = raw
            .parse()
            .with_context(|| format!("CB_DAEMON_KEEPALIVE_INTERVAL_SECONDS `{raw}`"))?;
        cfg.keepalive_interval = Duration::from_secs(seconds);
    }
    if let Some(ref raw) = env.keepalive_pong_timeout_seconds {
        let seconds: u64 = raw
            .parse()
            .with_context(|| format!("CB_DAEMON_KEEPALIVE_PONG_TIMEOUT_SECONDS `{raw}`"))?;
        cfg.keepalive_pong_timeout = Duration::from_secs(seconds);
    }
    if let Some(ref raw) = env.snapshot_timeout_seconds {
        let seconds: u64 = raw
            .parse()
            .with_context(|| format!("CB_DAEMON_SNAPSHOT_TIMEOUT_SECONDS `{raw}`"))?;
        cfg.snapshot_timeout = Duration::from_secs(seconds);
    }
    if let Some(ref raw) = env.sensor_recovery_enabled {
        cfg.sensor_recovery_enabled = raw
            .parse()
            .with_context(|| format!("CB_DAEMON_SENSOR_RECOVERY_ENABLED `{raw}`"))?;
    }
    if let Some(ref path) = env.sensor_recovery_path {
        cfg.sensor_recovery_path.clone_from(path);
    }
    if let Some(ref raw) = env.sensor_recovery_max_attempts {
        cfg.sensor_recovery_max_attempts = raw
            .parse()
            .with_context(|| format!("CB_DAEMON_SENSOR_RECOVERY_MAX_ATTEMPTS `{raw}`"))?;
    }
    if let Some(ref raw) = env.sensor_recovery_retry_seconds {
        let seconds: u64 = raw
            .parse()
            .with_context(|| format!("CB_DAEMON_SENSOR_RECOVERY_RETRY_SECONDS `{raw}`"))?;
        cfg.sensor_recovery_retry_interval = Duration::from_secs(seconds);
    }
    Ok(())
}

fn apply_cli(cfg: &mut Config, cli: &CliArgs) -> Result<()> {
    if let Some(backend) = cli.backend {
        cfg.backend = backend;
    }
    if let Some(ref device) = cli.device {
        cfg.device = Some(device.clone());
    }
    if let Some(bind) = cli.bind {
        cfg.bind = bind;
    }
    if let Some(ref hint) = cli.unit_id_hint {
        cfg.unit_id_hint = Some(parse_unit_id_hint(hint).context("--unit-id-hint")?);
    }
    if let Some(ref level) = cli.log_level {
        cfg.log_level.clone_from(level);
    }
    if let Some(size) = cli.aoa_chunk_size {
        cfg.aoa_chunk_size = size;
    }
    if let Some(delay) = cli.aoa_chunk_delay_ms {
        cfg.aoa_chunk_delay_ms = delay;
    }
    if let Some(baud) = cli.tty_baud {
        cfg.tty_baud = baud;
    }
    if let Some(minutes) = cli.ws_idle_timeout_minutes {
        cfg.ws_idle_timeout = Duration::from_secs(minutes.saturating_mul(60));
    }
    if let Some(seconds) = cli.ws_idle_retry_seconds {
        cfg.ws_idle_retry_interval = Duration::from_secs(seconds);
    }
    if let Some(seconds) = cli.keepalive_interval_seconds {
        cfg.keepalive_interval = Duration::from_secs(seconds);
    }
    if let Some(seconds) = cli.keepalive_pong_timeout_seconds {
        cfg.keepalive_pong_timeout = Duration::from_secs(seconds);
    }
    if let Some(seconds) = cli.snapshot_timeout_seconds {
        cfg.snapshot_timeout = Duration::from_secs(seconds);
    }
    if let Some(enabled) = cli.sensor_recovery_enabled {
        cfg.sensor_recovery_enabled = enabled;
    }
    if let Some(ref path) = cli.sensor_recovery_path {
        cfg.sensor_recovery_path.clone_from(path);
    }
    if let Some(attempts) = cli.sensor_recovery_max_attempts {
        cfg.sensor_recovery_max_attempts = attempts;
    }
    if let Some(seconds) = cli.sensor_recovery_retry_seconds {
        cfg.sensor_recovery_retry_interval = Duration::from_secs(seconds);
    }
    Ok(())
}

fn parse_unit_id_hint(raw: &str) -> Result<UnitId> {
    UnitId::from_hex(raw.trim()).map_err(|err| {
        anyhow::anyhow!(
            "unit_id_hint `{raw}` must be exactly 5 hex digits (aa-registers UnitId): {err:?}"
        )
    })
}

fn validate(cfg: &Config) -> Result<()> {
    if let Some(ref device) = cfg.device
        && !device.is_absolute()
    {
        bail!(
            "device path must be absolute, got `{}` (backend {})",
            device.display(),
            cfg.backend.as_str()
        );
    }

    match cfg.backend {
        Backend::Aoa | Backend::Tty => {
            let effective = effective_device_path(cfg);
            if !effective.is_absolute() {
                bail!(
                    "effective device path for backend {} must be absolute, got `{}`",
                    cfg.backend.as_str(),
                    effective.display()
                );
            }
        }
        Backend::Mock => {}
    }

    if cfg.aoa_chunk_size < 1 {
        bail!("aoa_chunk_size must be >= 1, got {}", cfg.aoa_chunk_size);
    }
    if cfg.tty_baud == 0 {
        bail!("tty_baud must be > 0");
    }
    // ws_idle_timeout_minutes of 0 is valid (failsafe disabled); only the
    // retry interval has a floor so a misconfigured retry cannot hot-loop
    // the bus. The timeout has a ceiling: `Instant::now() + timeout` panics
    // on overflow, which would kill the watchdog task mid-run (failsafe
    // silently off) instead of failing startup with a clear message.
    if cfg.ws_idle_timeout > MAX_WS_IDLE_TIMEOUT {
        bail!(
            "ws_idle_timeout_minutes must be <= {} minutes (1 year), got {} minutes",
            MAX_WS_IDLE_TIMEOUT.as_secs() / 60,
            cfg.ws_idle_timeout.as_secs() / 60
        );
    }
    if cfg.ws_idle_retry_interval < Duration::from_secs(1) {
        bail!(
            "ws_idle_retry_seconds must be >= 1 second, got {}",
            cfg.ws_idle_retry_interval.as_secs()
        );
    }
    if cfg.keepalive_interval < Duration::from_secs(1) {
        bail!(
            "keepalive_interval_seconds must be >= 1 second, got {}",
            cfg.keepalive_interval.as_secs()
        );
    }
    if cfg.keepalive_pong_timeout == Duration::ZERO {
        bail!("keepalive_pong_timeout_seconds must be > 0");
    }
    if cfg.keepalive_pong_timeout < cfg.keepalive_interval {
        bail!(
            "keepalive_pong_timeout_seconds must be >= keepalive_interval_seconds, got {} < {}",
            cfg.keepalive_pong_timeout.as_secs(),
            cfg.keepalive_interval.as_secs()
        );
    }
    if cfg.snapshot_timeout == Duration::ZERO {
        bail!("snapshot_timeout_seconds must be > 0");
    }
    for (name, value) in [
        ("keepalive_interval_seconds", cfg.keepalive_interval),
        ("keepalive_pong_timeout_seconds", cfg.keepalive_pong_timeout),
        ("snapshot_timeout_seconds", cfg.snapshot_timeout),
    ] {
        if value > MAX_KEEPALIVE_SNAPSHOT_TIMEOUT {
            bail!(
                "{name} must be <= {} seconds (1 year), got {}",
                MAX_KEEPALIVE_SNAPSHOT_TIMEOUT.as_secs(),
                value.as_secs()
            );
        }
    }
    // Checked even when recovery is off, so a bad value fails at startup.
    if !cfg.sensor_recovery_path.is_absolute() {
        bail!(
            "sensor_recovery_path must be absolute, got `{}`",
            cfg.sensor_recovery_path.display()
        );
    }
    if !(1..=MAX_SENSOR_RECOVERY_MAX_ATTEMPTS).contains(&cfg.sensor_recovery_max_attempts) {
        bail!(
            "sensor_recovery_max_attempts must be 1 to {MAX_SENSOR_RECOVERY_MAX_ATTEMPTS}, got {}",
            cfg.sensor_recovery_max_attempts
        );
    }
    if !(MIN_SENSOR_RECOVERY_RETRY_INTERVAL..=MAX_SENSOR_RECOVERY_RETRY_INTERVAL)
        .contains(&cfg.sensor_recovery_retry_interval)
    {
        bail!(
            "sensor_recovery_retry_seconds must be {} to {} seconds, got {}",
            MIN_SENSOR_RECOVERY_RETRY_INTERVAL.as_secs(),
            MAX_SENSOR_RECOVERY_RETRY_INTERVAL.as_secs(),
            cfg.sensor_recovery_retry_interval.as_secs()
        );
    }
    Ok(())
}

fn effective_device_path(cfg: &Config) -> PathBuf {
    if let Some(ref device) = cfg.device {
        return device.clone();
    }
    match cfg.backend {
        Backend::Aoa => PathBuf::from(AOA_DEFAULT_PATH),
        Backend::Tty => PathBuf::from(TTY_DEFAULT_PATH),
        Backend::Mock => PathBuf::new(),
    }
}

/// Build a tracing [`EnvFilter`] from merged `log_level`.
///
/// When `RUST_LOG` is set, uses that directive string instead of `log_level`.
///
/// # Errors
///
/// Returns an error if the filter directive is invalid.
pub fn build_env_filter(log_level: &str) -> Result<EnvFilter> {
    env::var("RUST_LOG").map_or_else(
        |_| build_env_filter_inner(log_level, None),
        |directives| build_env_filter_inner(log_level, Some(directives.as_str())),
    )
}

fn build_env_filter_inner(log_level: &str, rust_log: Option<&str>) -> Result<EnvFilter> {
    rust_log.map_or_else(
        || {
            EnvFilter::try_new(log_level)
                .with_context(|| format!("invalid log_level `{log_level}`"))
        },
        |directives| EnvFilter::try_new(directives).context("parse RUST_LOG"),
    )
}

/// Initialise the global tracing subscriber from merged config.
///
/// # Errors
///
/// Returns an error if the filter cannot be built.
pub fn init_tracing(log_level: &str) -> Result<()> {
    let filter = build_env_filter(log_level)?;
    // LineWriter so Magisk `control.sh` redirects to cb-daemon.log flush per line
    // (stderr is fully buffered when not a TTY).
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(|| std::io::LineWriter::new(std::io::stderr()))
        .init();
    Ok(())
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use std::io::Write;

    fn write_temp_toml(body: &str) -> PathBuf {
        let mut path = env::temp_dir();
        path.push(format!(
            "cb-daemon-config-test-{}-{}.toml",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let mut f = fs::File::create(&path).unwrap();
        f.write_all(body.as_bytes()).unwrap();
        path
    }

    #[test]
    fn defaults_are_mock_and_local_bind() {
        let cfg = Config::default();
        assert_eq!(cfg.backend, Backend::Mock);
        assert_eq!(cfg.bind, "127.0.0.1:2026".parse().unwrap());
        assert!(cfg.device.is_none());
        assert!(cfg.unit_id_hint.is_none());
        assert_eq!(cfg.log_level, DEFAULT_LOG_LEVEL);
        assert_eq!(cfg.aoa_chunk_size, DEFAULT_AOA_CHUNK_SIZE);
        assert_eq!(cfg.aoa_chunk_delay_ms, DEFAULT_AOA_CHUNK_DELAY_MS);
        assert_eq!(cfg.tty_baud, DEFAULT_TTY_BAUD);
        assert_eq!(cfg.ws_idle_timeout, DEFAULT_WS_IDLE_TIMEOUT);
        assert_eq!(cfg.ws_idle_retry_interval, DEFAULT_WS_IDLE_RETRY_INTERVAL);
        assert_eq!(cfg.keepalive_interval, DEFAULT_KEEPALIVE_INTERVAL);
        assert_eq!(cfg.keepalive_pong_timeout, DEFAULT_KEEPALIVE_PONG_TIMEOUT);
        assert_eq!(cfg.snapshot_timeout, DEFAULT_SNAPSHOT_TIMEOUT);
        assert_eq!(DEFAULT_AOA_CHUNK_SIZE, AOA_MAX_CHUNK);
        assert_eq!(DEFAULT_AOA_CHUNK_DELAY_MS, AOA_INTER_CHUNK_DELAY_MS);
        assert_eq!(DEFAULT_TTY_BAUD, TTY_BAUD);
        assert_eq!(DEFAULT_WS_IDLE_TIMEOUT, Duration::ZERO);
        assert_eq!(DEFAULT_WS_IDLE_RETRY_INTERVAL, Duration::from_mins(1));
        assert_eq!(DEFAULT_KEEPALIVE_INTERVAL, Duration::from_secs(30));
        assert_eq!(DEFAULT_KEEPALIVE_PONG_TIMEOUT, Duration::from_secs(75));
        assert_eq!(DEFAULT_SNAPSHOT_TIMEOUT, Duration::from_secs(15));
        assert!(!cfg.sensor_recovery_enabled);
        assert_eq!(
            cfg.sensor_recovery_path,
            Path::new("/var/lib/cb-daemon/sensor-pairings.json")
        );
        assert_eq!(cfg.sensor_recovery_max_attempts, 3);
        assert_eq!(cfg.sensor_recovery_retry_interval, Duration::from_mins(3));
    }

    #[test]
    fn mock_is_not_aoa_backend() {
        assert_ne!(Backend::Mock, Backend::Aoa);
        assert_ne!(Backend::Mock, Backend::Tty);
    }

    #[test]
    fn merge_precedence_file_env_cli() {
        let path = write_temp_toml(
            r#"
backend = "aoa"
device = "/dev/from-file"
bind = "127.0.0.1:1111"
log_level = "warn"
aoa_chunk_size = 10
aoa_chunk_delay_ms = 2
tty_baud = 9600
unit_id_hint = "abcde"
ws_idle_timeout_minutes = 30
ws_idle_retry_seconds = 120
"#,
        );
        let file = load_file_config(&path).unwrap();
        let mut cfg = Config::default();
        apply_file(&mut cfg, &file).unwrap();

        let env = EnvOverrides {
            backend: Some("tty".into()),
            device: Some(PathBuf::from("/dev/from-env")),
            bind: Some("127.0.0.1:2222".into()),
            log_level: Some("debug".into()),
            unit_id_hint: Some("00001".into()),
            aoa_chunk_size: Some("20".into()),
            aoa_chunk_delay_ms: Some("3".into()),
            tty_baud: Some("19200".into()),
            ws_idle_timeout_minutes: Some("45".into()),
            ws_idle_retry_seconds: Some("180".into()),
            keepalive_interval_seconds: Some("40".into()),
            keepalive_pong_timeout_seconds: Some("90".into()),
            snapshot_timeout_seconds: Some("20".into()),
            sensor_recovery_enabled: None,
            sensor_recovery_path: None,
            sensor_recovery_max_attempts: None,
            sensor_recovery_retry_seconds: None,
            config: None,
        };
        apply_env(&mut cfg, &env).unwrap();

        let cli = CliArgs {
            backend: Some(Backend::Mock),
            device: Some(PathBuf::from("/dev/from-cli")),
            bind: Some("127.0.0.1:3333".parse().unwrap()),
            log_level: Some("trace".into()),
            unit_id_hint: Some("fffff".into()),
            aoa_chunk_size: Some(30),
            aoa_chunk_delay_ms: Some(4),
            tty_baud: Some(38400),
            ws_idle_timeout_minutes: Some(60),
            ws_idle_retry_seconds: Some(240),
            keepalive_interval_seconds: Some(50),
            keepalive_pong_timeout_seconds: Some(100),
            snapshot_timeout_seconds: Some(25),
            sensor_recovery_enabled: None,
            sensor_recovery_path: None,
            sensor_recovery_max_attempts: None,
            sensor_recovery_retry_seconds: None,
            config: None,
        };
        apply_cli(&mut cfg, &cli).unwrap();
        validate(&cfg).unwrap();

        assert_eq!(cfg.backend, Backend::Mock);
        assert_eq!(cfg.device.as_deref(), Some(Path::new("/dev/from-cli")));
        assert_eq!(cfg.bind, "127.0.0.1:3333".parse().unwrap());
        assert_eq!(cfg.log_level, "trace");
        assert_eq!(cfg.unit_id_hint, Some(UnitId::from_hex("fffff").unwrap()));
        assert_eq!(cfg.aoa_chunk_size, 30);
        assert_eq!(cfg.aoa_chunk_delay_ms, 4);
        assert_eq!(cfg.tty_baud, 38400);
        assert_eq!(cfg.ws_idle_timeout, Duration::from_hours(1));
        assert_eq!(cfg.ws_idle_retry_interval, Duration::from_mins(4));
        assert_eq!(cfg.keepalive_interval, Duration::from_secs(50));
        assert_eq!(cfg.keepalive_pong_timeout, Duration::from_secs(100));
        assert_eq!(cfg.snapshot_timeout, Duration::from_secs(25));

        let _ = fs::remove_file(path);
    }

    #[test]
    fn optional_search_miss_uses_defaults() {
        let path = resolve_config_path_with(None, None, |_| false).unwrap();
        assert!(path.is_none());
        let cfg = load_config_from(&CliArgs::default(), &EnvOverrides::default()).unwrap();
        assert_eq!(cfg, Config::default());
    }

    #[test]
    fn explicit_missing_config_errors() {
        let missing = PathBuf::from("/no/such/cb-daemon-config-xyz.toml");
        let err = resolve_config_path(Some(&missing), None).unwrap_err();
        assert!(
            err.to_string().contains("config file not found"),
            "unexpected: {err}"
        );
    }

    #[test]
    fn search_prefers_etc_then_cwd() {
        let etc = Path::new(ETC_CONFIG);
        let cwd = Path::new(CWD_CONFIG);
        let chosen = resolve_config_path_with(None, None, |p| p == etc).unwrap();
        assert_eq!(chosen.as_deref(), Some(etc));

        let chosen = resolve_config_path_with(None, None, |p| p == cwd).unwrap();
        assert_eq!(chosen.as_deref(), Some(cwd));

        let chosen = resolve_config_path_with(None, None, |p| p == etc || p == cwd).unwrap();
        assert_eq!(chosen.as_deref(), Some(etc));
    }

    #[test]
    fn unknown_backend_from_file_fails() {
        let mut cfg = Config::default();
        let file = FileConfig {
            backend: Some("usb".into()),
            ..FileConfig::default()
        };
        let err = apply_file(&mut cfg, &file).unwrap_err();
        let full = format!("{err:#}");
        assert!(
            full.contains("unknown backend") || full.contains("usb"),
            "{full}"
        );
    }

    #[test]
    fn relative_device_for_aoa_fails() {
        let cfg = Config {
            backend: Backend::Aoa,
            device: Some(PathBuf::from("relative/dev")),
            ..Config::default()
        };
        let err = validate(&cfg).unwrap_err();
        assert!(err.to_string().contains("absolute"), "{err}");
    }

    #[test]
    fn bad_unit_id_hint_fails() {
        let err = parse_unit_id_hint("abcd").unwrap_err();
        assert!(err.to_string().contains("5 hex"), "{err}");
    }

    #[test]
    fn zero_chunk_size_fails() {
        let cfg = Config {
            aoa_chunk_size: 0,
            ..Config::default()
        };
        let err = validate(&cfg).unwrap_err();
        assert!(err.to_string().contains("aoa_chunk_size"), "{err}");
    }

    #[test]
    fn zero_tty_baud_fails() {
        let cfg = Config {
            tty_baud: 0,
            ..Config::default()
        };
        let err = validate(&cfg).unwrap_err();
        assert!(err.to_string().contains("tty_baud"), "{err}");
    }

    #[test]
    fn aoa_default_device_path_is_absolute() {
        let cfg = Config {
            backend: Backend::Aoa,
            device: None,
            ..Config::default()
        };
        validate(&cfg).unwrap();
    }

    #[test]
    fn load_from_explicit_toml_file() {
        let path = write_temp_toml(
            r#"
backend = "mock"
bind = "127.0.0.1:4040"
log_level = "debug"
"#,
        );
        let cli = CliArgs {
            config: Some(path.clone()),
            ..CliArgs::default()
        };
        let cfg = load_config_from(&cli, &EnvOverrides::default()).unwrap();
        assert_eq!(cfg.bind, "127.0.0.1:4040".parse().unwrap());
        assert_eq!(cfg.log_level, "debug");
        let _ = fs::remove_file(path);
    }

    #[test]
    fn rust_log_overrides_log_level_filter() {
        let from_rust = build_env_filter_inner("info", Some("cb_daemon=trace")).unwrap();
        let rendered = from_rust.to_string();
        assert!(
            rendered.contains("trace") || rendered.contains("cb_daemon"),
            "expected RUST_LOG-driven filter, got {rendered}"
        );

        let from_level = build_env_filter_inner("warn", None).unwrap();
        let rendered = from_level.to_string();
        assert!(
            rendered.contains("warn"),
            "expected log_level warn when RUST_LOG unset, got {rendered}"
        );
    }

    #[test]
    fn cli_absent_leaves_file_value() {
        let mut cfg = Config::default();
        apply_file(
            &mut cfg,
            &FileConfig {
                log_level: Some("debug".into()),
                backend: Some("aoa".into()),
                device: Some(PathBuf::from("/dev/usb_accessory")),
                ..FileConfig::default()
            },
        )
        .unwrap();
        apply_cli(&mut cfg, &CliArgs::default()).unwrap();
        validate(&cfg).unwrap();
        assert_eq!(cfg.log_level, "debug");
        assert_eq!(cfg.backend, Backend::Aoa);
    }

    #[test]
    fn ws_idle_timeout_zero_passes_validation() {
        let cfg = Config {
            ws_idle_timeout: Duration::ZERO,
            ..Config::default()
        };
        validate(&cfg).unwrap();
    }

    #[test]
    fn ws_idle_retry_zero_rejected_by_validation() {
        let cfg = Config {
            ws_idle_retry_interval: Duration::ZERO,
            ..Config::default()
        };
        let err = validate(&cfg).unwrap_err();
        assert!(
            err.to_string()
                .contains("ws_idle_retry_seconds must be >= 1 second, got 0"),
            "{err}"
        );
    }

    #[test]
    fn ws_idle_timeout_over_one_year_rejected_by_validation() {
        let cfg = Config {
            ws_idle_timeout: MAX_WS_IDLE_TIMEOUT + Duration::from_mins(1),
            ..Config::default()
        };
        let err = validate(&cfg).unwrap_err();
        assert!(
            err.to_string()
                .contains("ws_idle_timeout_minutes must be <= 525600 minutes"),
            "{err}"
        );
    }

    #[test]
    fn ws_idle_timeout_at_one_year_passes_validation() {
        let cfg = Config {
            ws_idle_timeout: MAX_WS_IDLE_TIMEOUT,
            ..Config::default()
        };
        validate(&cfg).unwrap();
    }

    #[test]
    fn ws_idle_env_values_apply_and_bad_values_error() {
        let env = EnvOverrides {
            ws_idle_timeout_minutes: Some("7".into()),
            ws_idle_retry_seconds: Some("15".into()),
            ..EnvOverrides::default()
        };
        let mut cfg = Config::default();
        apply_env(&mut cfg, &env).unwrap();
        assert_eq!(cfg.ws_idle_timeout, Duration::from_mins(7));
        assert_eq!(cfg.ws_idle_retry_interval, Duration::from_secs(15));

        let env = EnvOverrides {
            ws_idle_timeout_minutes: Some("abc".into()),
            ..EnvOverrides::default()
        };
        let mut cfg = Config::default();
        let err = apply_env(&mut cfg, &env).unwrap_err();
        let full = format!("{err:#}");
        assert!(full.contains("CB_DAEMON_WS_IDLE_TIMEOUT_MINUTES"), "{full}");

        let env = EnvOverrides {
            ws_idle_retry_seconds: Some("nope".into()),
            ..EnvOverrides::default()
        };
        let mut cfg = Config::default();
        let err = apply_env(&mut cfg, &env).unwrap_err();
        let full = format!("{err:#}");
        assert!(full.contains("CB_DAEMON_WS_IDLE_RETRY_SECONDS"), "{full}");
    }

    #[test]
    fn ws_idle_cli_absent_leaves_file_value() {
        let mut cfg = Config::default();
        apply_file(
            &mut cfg,
            &FileConfig {
                ws_idle_timeout_minutes: Some(20),
                ws_idle_retry_seconds: Some(90),
                ..FileConfig::default()
            },
        )
        .unwrap();
        apply_cli(&mut cfg, &CliArgs::default()).unwrap();
        validate(&cfg).unwrap();
        assert_eq!(cfg.ws_idle_timeout, Duration::from_mins(20));
        assert_eq!(cfg.ws_idle_retry_interval, Duration::from_secs(90));
    }

    #[test]
    fn keepalive_snapshot_file_layer_override() {
        let mut cfg = Config::default();
        apply_file(
            &mut cfg,
            &FileConfig {
                keepalive_interval_seconds: Some(45),
                keepalive_pong_timeout_seconds: Some(120),
                snapshot_timeout_seconds: Some(22),
                ..FileConfig::default()
            },
        )
        .unwrap();
        validate(&cfg).unwrap();
        assert_eq!(cfg.keepalive_interval, Duration::from_secs(45));
        assert_eq!(cfg.keepalive_pong_timeout, Duration::from_mins(2));
        assert_eq!(cfg.snapshot_timeout, Duration::from_secs(22));
    }

    #[test]
    fn keepalive_snapshot_env_beats_file() {
        let mut cfg = Config::default();
        apply_file(
            &mut cfg,
            &FileConfig {
                keepalive_interval_seconds: Some(45),
                keepalive_pong_timeout_seconds: Some(120),
                snapshot_timeout_seconds: Some(22),
                ..FileConfig::default()
            },
        )
        .unwrap();
        let env = EnvOverrides {
            keepalive_interval_seconds: Some("60".into()),
            keepalive_pong_timeout_seconds: Some("150".into()),
            snapshot_timeout_seconds: Some("30".into()),
            ..EnvOverrides::default()
        };
        apply_env(&mut cfg, &env).unwrap();
        validate(&cfg).unwrap();
        assert_eq!(cfg.keepalive_interval, Duration::from_mins(1));
        assert_eq!(cfg.keepalive_pong_timeout, Duration::from_secs(150));
        assert_eq!(cfg.snapshot_timeout, Duration::from_secs(30));
    }

    #[test]
    fn keepalive_snapshot_cli_beats_env() {
        let mut cfg = Config::default();
        let env = EnvOverrides {
            keepalive_interval_seconds: Some("60".into()),
            keepalive_pong_timeout_seconds: Some("150".into()),
            snapshot_timeout_seconds: Some("30".into()),
            ..EnvOverrides::default()
        };
        apply_env(&mut cfg, &env).unwrap();
        let cli = CliArgs {
            keepalive_interval_seconds: Some(75),
            keepalive_pong_timeout_seconds: Some(180),
            snapshot_timeout_seconds: Some(40),
            ..CliArgs::default()
        };
        apply_cli(&mut cfg, &cli).unwrap();
        validate(&cfg).unwrap();
        assert_eq!(cfg.keepalive_interval, Duration::from_secs(75));
        assert_eq!(cfg.keepalive_pong_timeout, Duration::from_mins(3));
        assert_eq!(cfg.snapshot_timeout, Duration::from_secs(40));
    }

    #[test]
    fn keepalive_snapshot_cli_absent_leaves_env_value() {
        let mut cfg = Config::default();
        let env = EnvOverrides {
            keepalive_interval_seconds: Some("60".into()),
            keepalive_pong_timeout_seconds: Some("150".into()),
            snapshot_timeout_seconds: Some("30".into()),
            ..EnvOverrides::default()
        };
        apply_env(&mut cfg, &env).unwrap();
        apply_cli(&mut cfg, &CliArgs::default()).unwrap();
        validate(&cfg).unwrap();
        assert_eq!(cfg.keepalive_interval, Duration::from_mins(1));
        assert_eq!(cfg.keepalive_pong_timeout, Duration::from_secs(150));
        assert_eq!(cfg.snapshot_timeout, Duration::from_secs(30));
    }

    #[test]
    fn keepalive_interval_zero_rejected_by_validation() {
        let cfg = Config {
            keepalive_interval: Duration::ZERO,
            ..Config::default()
        };
        let err = validate(&cfg).unwrap_err();
        assert!(
            err.to_string()
                .contains("keepalive_interval_seconds must be >= 1 second, got 0"),
            "{err}"
        );
    }

    #[test]
    fn keepalive_pong_timeout_zero_rejected_by_validation() {
        let cfg = Config {
            keepalive_pong_timeout: Duration::ZERO,
            ..Config::default()
        };
        let err = validate(&cfg).unwrap_err();
        assert!(
            err.to_string()
                .contains("keepalive_pong_timeout_seconds must be > 0"),
            "{err}"
        );
    }

    #[test]
    fn keepalive_pong_timeout_below_interval_rejected_by_validation() {
        let cfg = Config {
            keepalive_interval: Duration::from_secs(30),
            keepalive_pong_timeout: Duration::from_secs(10),
            ..Config::default()
        };
        let err = validate(&cfg).unwrap_err();
        assert!(
            err.to_string().contains(
                "keepalive_pong_timeout_seconds must be >= keepalive_interval_seconds, got 10 < 30"
            ),
            "{err}"
        );
    }

    #[test]
    fn snapshot_timeout_zero_rejected_by_validation() {
        let cfg = Config {
            snapshot_timeout: Duration::ZERO,
            ..Config::default()
        };
        let err = validate(&cfg).unwrap_err();
        assert!(
            err.to_string()
                .contains("snapshot_timeout_seconds must be > 0"),
            "{err}"
        );
    }

    #[test]
    fn keepalive_snapshot_over_one_year_rejected_by_validation() {
        let over = MAX_KEEPALIVE_SNAPSHOT_TIMEOUT + Duration::from_secs(1);
        for cfg in [
            Config {
                keepalive_interval: over,
                keepalive_pong_timeout: over,
                ..Config::default()
            },
            Config {
                keepalive_interval: Duration::from_hours(1),
                keepalive_pong_timeout: over,
                ..Config::default()
            },
            Config {
                snapshot_timeout: over,
                ..Config::default()
            },
        ] {
            let err = validate(&cfg).unwrap_err();
            let full = err.to_string();
            assert!(
                full.contains("must be <= 31536000 seconds (1 year)"),
                "{full}"
            );
        }
    }

    #[test]
    fn keepalive_snapshot_at_one_year_passes_validation() {
        let cfg = Config {
            keepalive_interval: MAX_KEEPALIVE_SNAPSHOT_TIMEOUT,
            keepalive_pong_timeout: MAX_KEEPALIVE_SNAPSHOT_TIMEOUT,
            snapshot_timeout: MAX_KEEPALIVE_SNAPSHOT_TIMEOUT,
            ..Config::default()
        };
        validate(&cfg).unwrap();
    }

    #[test]
    fn keepalive_snapshot_env_bad_values_error() {
        let env = EnvOverrides {
            keepalive_interval_seconds: Some("abc".into()),
            ..EnvOverrides::default()
        };
        let mut cfg = Config::default();
        let err = apply_env(&mut cfg, &env).unwrap_err();
        let full = format!("{err:#}");
        assert!(
            full.contains("CB_DAEMON_KEEPALIVE_INTERVAL_SECONDS"),
            "{full}"
        );

        let env = EnvOverrides {
            keepalive_pong_timeout_seconds: Some("nope".into()),
            ..EnvOverrides::default()
        };
        let mut cfg = Config::default();
        let err = apply_env(&mut cfg, &env).unwrap_err();
        let full = format!("{err:#}");
        assert!(
            full.contains("CB_DAEMON_KEEPALIVE_PONG_TIMEOUT_SECONDS"),
            "{full}"
        );

        let env = EnvOverrides {
            snapshot_timeout_seconds: Some("bad".into()),
            ..EnvOverrides::default()
        };
        let mut cfg = Config::default();
        let err = apply_env(&mut cfg, &env).unwrap_err();
        let full = format!("{err:#}");
        assert!(
            full.contains("CB_DAEMON_SNAPSHOT_TIMEOUT_SECONDS"),
            "{full}"
        );
    }

    #[test]
    fn keepalive_interval_at_one_second_passes_validation() {
        let cfg = Config {
            keepalive_interval: Duration::from_secs(1),
            keepalive_pong_timeout: Duration::from_secs(1),
            ..Config::default()
        };
        validate(&cfg).unwrap();
    }

    #[test]
    fn keepalive_pong_timeout_equals_interval_passes_validation() {
        let cfg = Config {
            keepalive_interval: Duration::from_secs(30),
            keepalive_pong_timeout: Duration::from_secs(30),
            ..Config::default()
        };
        validate(&cfg).unwrap();
    }

    fn sensor_recovery_file() -> FileConfig {
        toml::from_str(
            r#"
sensor_recovery_enabled = true
sensor_recovery_path = "/srv/file.json"
sensor_recovery_max_attempts = 4
sensor_recovery_retry_seconds = 200
"#,
        )
        .unwrap()
    }

    fn sensor_recovery_env() -> EnvOverrides {
        EnvOverrides {
            sensor_recovery_enabled: Some("false".into()),
            sensor_recovery_path: Some(PathBuf::from("/srv/env.json")),
            sensor_recovery_max_attempts: Some("5".into()),
            sensor_recovery_retry_seconds: Some("300".into()),
            ..EnvOverrides::default()
        }
    }

    #[test]
    fn sensor_recovery_each_layer_overrides_the_one_below() {
        let mut cfg = Config::default();
        apply_file(&mut cfg, &sensor_recovery_file()).unwrap();
        assert!(cfg.sensor_recovery_enabled);
        assert_eq!(cfg.sensor_recovery_path, Path::new("/srv/file.json"));
        assert_eq!(cfg.sensor_recovery_max_attempts, 4);
        assert_eq!(cfg.sensor_recovery_retry_interval, Duration::from_secs(200));

        apply_env(&mut cfg, &sensor_recovery_env()).unwrap();
        assert!(!cfg.sensor_recovery_enabled);
        assert_eq!(cfg.sensor_recovery_path, Path::new("/srv/env.json"));
        assert_eq!(cfg.sensor_recovery_max_attempts, 5);
        assert_eq!(cfg.sensor_recovery_retry_interval, Duration::from_mins(5));

        let cli = CliArgs::try_parse_from([
            "cb-daemon",
            "--sensor-recovery-enabled",
            "true",
            "--sensor-recovery-path",
            "/srv/cli.json",
            "--sensor-recovery-max-attempts",
            "6",
            "--sensor-recovery-retry-seconds",
            "400",
        ])
        .unwrap();
        apply_cli(&mut cfg, &cli).unwrap();
        validate(&cfg).unwrap();
        assert!(cfg.sensor_recovery_enabled);
        assert_eq!(cfg.sensor_recovery_path, Path::new("/srv/cli.json"));
        assert_eq!(cfg.sensor_recovery_max_attempts, 6);
        assert_eq!(cfg.sensor_recovery_retry_interval, Duration::from_secs(400));
    }

    #[test]
    fn sensor_recovery_cli_absent_leaves_lower_value() {
        let cli = CliArgs::try_parse_from(["cb-daemon"]).unwrap();

        let mut cfg = Config::default();
        apply_file(&mut cfg, &sensor_recovery_file()).unwrap();
        apply_cli(&mut cfg, &cli).unwrap();
        assert!(cfg.sensor_recovery_enabled);
        assert_eq!(cfg.sensor_recovery_path, Path::new("/srv/file.json"));
        assert_eq!(cfg.sensor_recovery_max_attempts, 4);
        assert_eq!(cfg.sensor_recovery_retry_interval, Duration::from_secs(200));

        apply_env(&mut cfg, &sensor_recovery_env()).unwrap();
        apply_cli(&mut cfg, &cli).unwrap();
        assert!(!cfg.sensor_recovery_enabled);
        assert_eq!(cfg.sensor_recovery_path, Path::new("/srv/env.json"));
        assert_eq!(cfg.sensor_recovery_max_attempts, 5);
        assert_eq!(cfg.sensor_recovery_retry_interval, Duration::from_mins(5));
    }

    #[test]
    fn sensor_recovery_cli_false_beats_env_true() {
        let mut cfg = Config::default();
        let env = EnvOverrides {
            sensor_recovery_enabled: Some("true".into()),
            ..EnvOverrides::default()
        };
        apply_env(&mut cfg, &env).unwrap();
        assert!(cfg.sensor_recovery_enabled);

        let cli =
            CliArgs::try_parse_from(["cb-daemon", "--sensor-recovery-enabled", "false"]).unwrap();
        apply_cli(&mut cfg, &cli).unwrap();
        assert!(!cfg.sensor_recovery_enabled);
    }

    #[test]
    fn sensor_recovery_cli_enabled_needs_true_or_false() {
        assert!(CliArgs::try_parse_from(["cb-daemon", "--sensor-recovery-enabled"]).is_err());
        assert!(CliArgs::try_parse_from(["cb-daemon", "--sensor-recovery-enabled", "1"]).is_err());
    }

    #[test]
    fn sensor_recovery_limits_pass_validation() {
        for attempts in [1, 10] {
            let cfg = Config {
                sensor_recovery_max_attempts: attempts,
                ..Config::default()
            };
            validate(&cfg).unwrap();
        }
        for seconds in [120, 31_536_000] {
            let cfg = Config {
                sensor_recovery_retry_interval: Duration::from_secs(seconds),
                ..Config::default()
            };
            validate(&cfg).unwrap();
        }
    }

    #[test]
    fn sensor_recovery_outside_limits_rejected_when_disabled() {
        for attempts in [0, 11] {
            let cfg = Config {
                sensor_recovery_max_attempts: attempts,
                ..Config::default()
            };
            let err = validate(&cfg).unwrap_err().to_string();
            assert!(err.contains("sensor_recovery_max_attempts"), "{err}");
        }
        for seconds in [119, 31_536_001] {
            let cfg = Config {
                sensor_recovery_retry_interval: Duration::from_secs(seconds),
                ..Config::default()
            };
            let err = validate(&cfg).unwrap_err().to_string();
            assert!(err.contains("sensor_recovery_retry_seconds"), "{err}");
        }
    }

    #[test]
    fn sensor_recovery_relative_path_rejected_when_disabled() {
        let cfg = Config {
            sensor_recovery_path: PathBuf::from("relative/pairings.json"),
            ..Config::default()
        };
        let err = validate(&cfg).unwrap_err().to_string();
        assert!(
            err.contains("sensor_recovery_path must be absolute"),
            "{err}"
        );
    }

    #[test]
    fn sensor_recovery_env_bad_values_error() {
        let cases = [
            (
                EnvOverrides {
                    sensor_recovery_enabled: Some("yes".into()),
                    ..EnvOverrides::default()
                },
                "CB_DAEMON_SENSOR_RECOVERY_ENABLED",
            ),
            (
                EnvOverrides {
                    sensor_recovery_max_attempts: Some("many".into()),
                    ..EnvOverrides::default()
                },
                "CB_DAEMON_SENSOR_RECOVERY_MAX_ATTEMPTS",
            ),
            (
                EnvOverrides {
                    sensor_recovery_retry_seconds: Some("3m".into()),
                    ..EnvOverrides::default()
                },
                "CB_DAEMON_SENSOR_RECOVERY_RETRY_SECONDS",
            ),
        ];
        for (env, name) in cases {
            let mut cfg = Config::default();
            let err = apply_env(&mut cfg, &env).unwrap_err();
            let full = format!("{err:#}");
            assert!(full.contains(name), "{full}");
        }
    }
}
