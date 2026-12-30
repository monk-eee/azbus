//! `azbus` command-line interface built directly on `azuniverse-runtime`.

use crate::amqp_conn::DEFAULT_MAX_MESSAGE_SIZE;
use crate::auth::{AuthMode, AuthOptions, AuthzMode, SasRule};
use crate::conformance;
use crate::host_reg::HostRegistration;
use crate::http_guard::{
    ALLOW_ADMIN_HOST_ENV, ALLOW_HOST_ENV, ALLOW_ORIGIN_ENV, HttpAccess, parse_origins,
};
use crate::store::BROKER_SCHEMA;
use crate::wire::EntityName;
use crate::{DEFAULT_ADMIN_PORT, DEFAULT_AMQP_PORT, DEFAULT_HTTP_PORT, ServerOptions, run_serve};
use azuniverse_runtime::boot::{BootOptions, block_on_with, disable_seismograph_recording};
use azuniverse_runtime::{
    AdminAccessArgs, AllowedHost, ConformanceCommand, ConformanceFormat, RuntimeArgs,
    RuntimeDefaults, WebOrigin, admin_get, init_logging, print_error, validate_bind_safety,
};
use azuniverse_store::{DiskLayout, inspect, require_directory};
use clap::{Args, Parser, Subcommand, ValueEnum};
use ohno::{AppError, IntoAppError as _};
use std::path::PathBuf;
use std::process::ExitCode;

#[derive(Parser, Debug)]
#[command(
    name = "azbus",
    version,
    about = "Local Azure Service Bus emulator built on Azuniverse",
    // Without this, `--help` shows the flattened `RuntimeArgs` doc comment as the description.
    long_about = None
)]
struct Cli {
    #[command(flatten)]
    runtime: RuntimeArgs,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Run the Azbus AMQP 1.0 and admin servers.
    Serve(Box<ServeCmd>),
    /// Check the status of a running Azbus instance via its admin port.
    Status {
        /// Check readiness without an admin token; prints nothing.
        #[arg(long)]
        ready: bool,
    },
    /// Inspect the local data directory and SQLite schema version.
    Doctor,
    /// Remove the Azbus SQLite database files under `--location` (requires `--yes`).
    Reset(ResetCmd),
    /// Print ready-to-use local Service Bus environment variables.
    Env(EnvCmd),
    /// Export the canonical Azbus Service Bus conformance manifest (`json` or `markdown`).
    Conformance {
        #[command(subcommand)]
        command: ConformanceCommand,
    },
}

#[derive(Args, Debug)]
struct ResetCmd {
    /// Confirm destructive deletion of local Azbus state.
    #[arg(long)]
    yes: bool,
}

#[derive(Args, Debug)]
struct ServeCmd {
    /// AMQP 1.0 TCP listener port (0 picks an ephemeral port).
    #[arg(long, default_value_t = DEFAULT_AMQP_PORT)]
    amqp_port: u16,
    /// HTTP/AtomPub Administration REST and HTTP Data Plane listener port (0 picks an ephemeral port).
    #[arg(long, default_value_t = DEFAULT_HTTP_PORT)]
    http_port: u16,
    /// Answer HTTP and WebSocket requests sent to this extra host name (repeatable; also `AZBUS_ALLOW_HOST`, comma-separated). Local and private names need no setting.
    #[arg(long = "allow-host", value_name = "NAME")]
    allow_hosts: Vec<AllowedHost>,
    /// Accept HTTP and WebSocket requests from a web app at this origin, e.g. `http://localhost:3000` (repeatable; also `AZBUS_ALLOW_ORIGIN`, comma-separated).
    #[arg(long = "allow-origin", value_name = "ORIGIN")]
    allow_origins: Vec<WebOrigin>,
    /// Largest AMQP message or batch in KB, 1 to 102400 (also `AZBUS_MAX_MESSAGE_SIZE_KB`). Default: 256, as Azure Service Bus Standard. Premium allows up to 102400 (100 MB). A message needs up to about twice its size in memory.
    #[arg(long, value_name = "KB", value_parser = parse_message_size)]
    max_message_size_kb: Option<usize>,
    #[command(flatten)]
    admin_access: AdminAccessArgs,
    /// Pre-create one or more queues at startup (repeatable).
    #[arg(long = "queue", value_name = "NAME")]
    queues: Vec<String>,
    /// Record sanitized AMQP 1.0 wire cassettes into this directory (loopback dev/testing).
    #[arg(long, value_name = "DIR")]
    record_dir: Option<PathBuf>,
    /// Optional SDK label stored in recorded cassette metadata (e.g. `dotnet-7.20.1`).
    #[arg(long, value_name = "LABEL")]
    record_sdk: Option<String>,
    /// Generate a local development CA and server certificate via `azuniverse-tls` for AMQPS and HTTPS.
    #[arg(long)]
    tls_generate: bool,
    /// PEM server certificate chain path (must be paired with `--tls-key`).
    #[arg(long, value_name = "PATH")]
    tls_cert: Option<PathBuf>,
    /// PEM private key path (must be paired with `--tls-cert`).
    #[arg(long, value_name = "PATH")]
    tls_key: Option<PathBuf>,
    /// PKCS#12 (.pfx/.p12) server identity bundle path.
    #[arg(long, value_name = "PATH")]
    tls_pfx: Option<PathBuf>,
    /// Password for `--tls-pfx` (only valid with `--tls-pfx`).
    #[arg(long, value_name = "PASSWORD")]
    tls_pfx_password: Option<String>,
    /// Authentication mode (`off`, `sas`, `basic`, or `jwks`).
    #[arg(long, value_enum, default_value_t = CliAuthMode::Off)]
    auth: CliAuthMode,
    /// Role-based authorization mode (`off` or `roles`).
    #[arg(long, value_enum, default_value_t = CliAuthzMode::Off)]
    authz: CliAuthzMode,
    /// Default SAS root-manage key name (`skn`).
    #[arg(long, default_value = "RootManageSharedAccessKey")]
    sas_key_name: String,
    /// Default SAS root-manage signing key.
    #[arg(long, default_value = "SAS_KEY_VALUE")]
    sas_key: String,
    /// Serve local OpenID/JWKS and experimental App Service Managed Identity endpoint on port 10041.
    #[arg(long)]
    managed_identity: bool,
    /// Expected `X-IDENTITY-HEADER` secret for `--managed-identity`.
    #[arg(long, value_name = "SECRET")]
    managed_identity_secret: Option<String>,
    /// Role(s) stamped onto local managed-identity tokens (repeatable).
    #[arg(long = "managed-identity-role", value_name = "ROLE")]
    managed_identity_roles: Vec<String>,
    /// JWKS document that signs tokens from `--jwks-issuer` (`--auth jwks`), e.g. Azguard's keys.
    #[arg(long, value_name = "PATH", conflicts_with = "jwks_url")]
    jwks_file: Option<PathBuf>,
    /// Live JWKS URL that auto-refreshes on startup and key rotation (`--auth jwks`; HTTPS or loopback HTTP).
    #[arg(long, value_name = "URL", conflicts_with = "jwks_file")]
    jwks_url: Option<String>,
    /// Additional accepted token issuer (`--auth jwks` or `basic`); repeatable.
    #[arg(long = "jwks-issuer", value_name = "URL")]
    jwks_issuers: Vec<String>,
    /// Additional accepted token audience (`--auth jwks` or `basic`), e.g. a seeded Azguard app ID; repeatable.
    #[arg(long = "jwks-audience", value_name = "AUD")]
    jwks_audiences: Vec<String>,
    /// Import a Microsoft Azure Service Bus Emulator `Config.json` topology file at startup.
    #[arg(long, value_name = "PATH")]
    import_ms_config: Option<PathBuf>,
    /// Opt-in Event Grid HTTP/HTTPS webhook endpoint for Service Bus broker notifications.
    #[arg(long, value_name = "URL")]
    events_endpoint: Option<String>,
    /// Gracefully stop when standard input closes (used by `azuniverse up --with azbus`).
    #[arg(long)]
    shutdown_on_stdin_eof: bool,
}

#[derive(ValueEnum, Debug, Clone, Copy)]
enum CliAuthMode {
    Off,
    Sas,
    Basic,
    Jwks,
}

impl From<CliAuthMode> for AuthMode {
    fn from(v: CliAuthMode) -> Self {
        match v {
            CliAuthMode::Off => Self::Off,
            CliAuthMode::Sas => Self::Sas,
            CliAuthMode::Basic => Self::Basic,
            CliAuthMode::Jwks => Self::Jwks,
        }
    }
}

#[derive(ValueEnum, Debug, Clone, Copy)]
enum CliAuthzMode {
    Off,
    Roles,
}

impl From<CliAuthzMode> for AuthzMode {
    fn from(v: CliAuthzMode) -> Self {
        match v {
            CliAuthzMode::Off => Self::Off,
            CliAuthzMode::Roles => Self::Roles,
        }
    }
}

#[derive(Args, Debug)]
struct EnvCmd {
    /// AMQP port to include in printed connection strings.
    #[arg(long, default_value_t = DEFAULT_AMQP_PORT)]
    amqp_port: u16,
}

/// Process entrypoint called by `main.rs`.
pub fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            print_error(format_args!("error: {err}"));
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<(), AppError> {
    let cli = Cli::parse();
    let defaults = RuntimeDefaults {
        product: "azbus",
        admin_port: DEFAULT_ADMIN_PORT,
        location: PathBuf::from("./data"),
    };
    let runtime_cfg = cli
        .runtime
        .resolve(&defaults)
        .into_app_err("invalid runtime configuration")?;

    match cli.command {
        Command::Serve(args) => {
            validate_bind_safety(
                &[runtime_cfg.bind, runtime_cfg.admin_addr.ip()],
                runtime_cfg.test_clock.is_enabled(),
                runtime_cfg.fault_injection,
            )
            .into_app_err("unsafe non-loopback listener configuration")?;

            let mut initial_queues = Vec::with_capacity(args.queues.len());
            for raw in &args.queues {
                initial_queues.push(EntityName::parse(raw).into_app_err("invalid --queue name")?);
            }

            let tls = azuniverse_tls::Settings::resolve(
                azuniverse_tls::TlsOptions {
                    cert: args.tls_cert,
                    key: args.tls_key,
                    pfx: args.tls_pfx,
                    pfx_password: args.tls_pfx_password,
                    generate: args.tls_generate.then_some(true),
                },
                azuniverse_tls::TlsOptions::default(),
            )
            .into_app_err("invalid TLS configuration")?;

            let mi_roles = if args.managed_identity_roles.is_empty() {
                vec!["Azure Service Bus Data Owner".to_owned()]
            } else {
                args.managed_identity_roles
            };
            let auth = AuthOptions {
                mode: args.auth.into(),
                authz: args.authz.into(),
                sas_rules: vec![SasRule::root_manage(args.sas_key_name, args.sas_key)],
                managed_identity: args.managed_identity,
                managed_identity_secret: args.managed_identity_secret,
                managed_identity_roles: mi_roles,
                extra_issuers: args.jwks_issuers,
                extra_jwks: args.jwks_file.as_deref().map(read_jwks_file).transpose()?,
                extra_jwks_url: args.jwks_url.as_deref().map(parse_jwks_url).transpose()?,
                extra_audiences: args.jwks_audiences,
            };

            let mut http_access = HttpAccess {
                hosts: args.allow_hosts,
                origins: args.allow_origins,
            };
            http_access.hosts.extend(
                AllowedHost::parse_list(&env_value(ALLOW_HOST_ENV)?)
                    .into_app_err(format!("invalid {ALLOW_HOST_ENV}"))?,
            );
            http_access.origins.extend(
                parse_origins(&env_value(ALLOW_ORIGIN_ENV)?)
                    .into_app_err(format!("invalid {ALLOW_ORIGIN_ENV}"))?,
            );
            let admin_access = args
                .admin_access
                .resolve(Some(&env_value(ALLOW_ADMIN_HOST_ENV)?))
                .into_app_err(format!("invalid {ALLOW_ADMIN_HOST_ENV}"))?;

            let max_message_size = match (
                args.max_message_size_kb,
                env_value(MAX_MESSAGE_SIZE_ENV)?.trim(),
            ) {
                (Some(bytes), _) => bytes,
                (None, "") => DEFAULT_MAX_MESSAGE_SIZE,
                (None, value) => parse_message_size(value).map_err(|problem| {
                    AppError::new(format!("invalid {MAX_MESSAGE_SIZE_ENV}: {problem}"))
                })?,
            };

            init_logging(&runtime_cfg.log).into_app_err("could not start the log")?;
            if !runtime_cfg.seismograph_monitor {
                disable_seismograph_recording();
            }

            // The runtime drains the log and reports timeouts when it exits.
            let boot =
                BootOptions::new("azbus").with_seismograph_monitor(runtime_cfg.seismograph_monitor);
            let options = ServerOptions {
                runtime: runtime_cfg,
                amqp_port: args.amqp_port,
                http_port: args.http_port,
                initial_queues,
                record_dir: args.record_dir,
                record_sdk: args.record_sdk,
                tls,
                auth,
                http_access,
                admin_access,
                import_ms_config: args.import_ms_config,
                events_endpoint: args.events_endpoint,
                host_registration: HostRegistration::from_process(),
                shutdown_on_stdin_eof: args.shutdown_on_stdin_eof,
                max_message_size,
            };
            block_on_with(&boot, move |_| async move { run_serve(options).await })?
        }
        Command::Status { ready } => {
            let resp = if ready {
                admin_get(&runtime_cfg.admin_url(), "/readyz")
            } else {
                let client = runtime_cfg
                    .admin_client()
                    .into_app_err("could not read the Azbus admin token")?;
                if !client.has_token() {
                    return Err(ohno::app_err!(
                        "no Azbus admin token found; use the running server's --location or --admin-token-file"
                    ));
                }
                client.get("/status")
            }
            .into_app_err("could not query Azbus admin server")?;
            if !(200..300).contains(&resp.status) {
                return Err(ohno::app_err!(
                    "Azbus admin server returned HTTP {}",
                    resp.status
                ));
            }
            if !ready {
                println!("{}", resp.body);
            }
            Ok(())
        }
        Command::Doctor => {
            let Some(dir) = runtime_cfg.location else {
                println!("mode: in-memory (no on-disk database to inspect)");
                return Ok(());
            };
            let layout = DiskLayout {
                directory: dir.clone(),
                database: "azbus.db".to_owned(),
                lock: "azbus.lock".to_owned(),
            };
            let found = inspect(&layout, &BROKER_SCHEMA)
                .into_app_err("failed to inspect Azbus data directory")?;
            match found {
                Some(version) => println!(
                    "ok: {} (schema v{}, supported v{})",
                    layout.database_path().display(),
                    version,
                    BROKER_SCHEMA.supported()
                ),
                None => println!("ok: {} (not yet initialized)", dir.display()),
            }
            Ok(())
        }
        Command::Reset(args) => {
            if !args.yes {
                return Err(ohno::app_err!("refusing destructive reset without --yes"));
            }
            let Some(dir) = runtime_cfg.location else {
                return Err(ohno::app_err!(
                    "--in-memory has no persistent state to reset"
                ));
            };
            if !dir.exists() {
                println!("nothing to reset: {} does not exist", dir.display());
                return Ok(());
            }
            require_directory(&dir).into_app_err("unsafe data directory")?;
            for name in ["azbus.db", "azbus.db-wal", "azbus.db-shm", "azbus.lock"] {
                let path = dir.join(name);
                if path.exists() {
                    std::fs::remove_file(&path)
                        .into_app_err(format!("failed to remove {}", path.display()))?;
                }
            }
            println!("reset complete: {}", dir.display());
            Ok(())
        }
        Command::Env(args) => {
            let host = runtime_cfg.bind;
            println!(
                "SERVICEBUS_CONNECTION_STRING='Endpoint=sb://{host}:{};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;'",
                args.amqp_port
            );
            Ok(())
        }
        Command::Conformance { command } => {
            let ConformanceCommand::Export { format } = command;
            let rendered = match format {
                ConformanceFormat::Json => conformance::export_json()?,
                ConformanceFormat::Markdown => conformance::export_markdown()?,
            };
            println!("{rendered}");
            Ok(())
        }
    }
}

/// Reads an environment variable; unset means empty.
const MAX_MESSAGE_SIZE_ENV: &str = "AZBUS_MAX_MESSAGE_SIZE_KB";
/// The Azure Service Bus Premium limit.
const LARGEST_MESSAGE_KB: usize = 100 * 1024;

/// Turns a size in KB into bytes.
fn parse_message_size(value: &str) -> Result<usize, String> {
    match value.parse() {
        Ok(kb @ 1..=LARGEST_MESSAGE_KB) => Ok(kb * 1024),
        _ => Err(format!(
            "expected a number of KB from 1 to {LARGEST_MESSAGE_KB}, got `{value}`"
        )),
    }
}

fn env_value(name: &str) -> Result<String, AppError> {
    match std::env::var(name) {
        Ok(value) => Ok(value),
        Err(std::env::VarError::NotPresent) => Ok(String::new()),
        Err(err) => Err(err).into_app_err(format!("invalid {name}")),
    }
}

/// Largest JWKS document read from `--jwks-file`.
const MAX_JWKS_FILE_BYTES: u64 = 1024 * 1024;

/// Reads the `--jwks-file` document (at most 1 MiB) at startup.
fn read_jwks_file(path: &std::path::Path) -> Result<Vec<u8>, AppError> {
    use std::io::Read as _;
    let file = std::fs::File::open(path).into_app_err("could not open --jwks-file")?;
    let mut document = Vec::new();
    file.take(MAX_JWKS_FILE_BYTES + 1)
        .read_to_end(&mut document)
        .into_app_err("could not read --jwks-file")?;
    if document.len() as u64 > MAX_JWKS_FILE_BYTES {
        return Err(ohno::app_err!("--jwks-file is larger than 1 MiB"));
    }
    Ok(document)
}

/// Validates `--jwks-url`: requires `https://` unless pointing at loopback (`localhost`, `127.0.0.1`, `[::1]`).
fn parse_jwks_url(raw: &str) -> Result<azuniverse_http::Uri, AppError> {
    let parsed = raw
        .parse::<axum::http::Uri>()
        .into_app_err("--jwks-url is not a valid URL")?;
    let scheme = parsed
        .scheme_str()
        .ok_or_else(|| ohno::app_err!("--jwks-url must include http:// or https://"))?;
    let host = parsed
        .host()
        .filter(|h| !h.is_empty())
        .ok_or_else(|| ohno::app_err!("--jwks-url must include a host"))?;
    let loopback = host.eq_ignore_ascii_case("localhost")
        || host
            .trim_matches(['[', ']'])
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback());
    if !scheme.eq_ignore_ascii_case("https") && !(scheme.eq_ignore_ascii_case("http") && loopback) {
        return Err(ohno::app_err!(
            "--jwks-url must use https:// unless it points at loopback"
        ));
    }
    azuniverse_http::Uri::try_from(raw).into_app_err("--jwks-url is not a valid URL")
}

#[cfg(test)]
mod tests {
    use super::Cli;
    use clap::CommandFactory as _;

    #[test]
    fn long_help_describes_azbus() {
        let help = Cli::command().render_long_help().to_string();
        assert!(
            help.starts_with("Local Azure Service Bus emulator built on Azuniverse"),
            "{help}"
        );
        assert!(!help.contains("Flags shared by every product"), "{help}");
    }
}
