//! `azbus` command-line interface built directly on `azuniverse-runtime`.

use crate::store::BROKER_SCHEMA;
use crate::wire::EntityName;
use crate::{DEFAULT_ADMIN_PORT, DEFAULT_AMQP_PORT, DEFAULT_HTTP_PORT, ServerOptions, run_serve};
use azuniverse_runtime::boot::{BootOptions, block_on_with, disable_seismograph_recording};
use azuniverse_runtime::{
    RuntimeArgs, RuntimeDefaults, admin_get, init_logging, validate_bind_safety,
};
use azuniverse_store::{DiskLayout, inspect, require_directory};
use clap::{Args, Parser, Subcommand};
use ohno::{AppError, IntoAppError as _};
use std::path::PathBuf;
use std::process::ExitCode;

#[derive(Parser, Debug)]
#[command(
    name = "azbus",
    version,
    about = "Local Azure Service Bus emulator built on Azuniverse"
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
    Status,
    /// Inspect the local data directory and SQLite schema version.
    Doctor,
    /// Remove the Azbus SQLite database files under `--location` (requires `--yes`).
    Reset(ResetCmd),
    /// Print ready-to-use local Service Bus environment variables.
    Env(EnvCmd),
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
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<(), AppError> {
    let cli = Cli::parse();
    let defaults = RuntimeDefaults {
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

            let _ = init_logging(&runtime_cfg.log);
            if !runtime_cfg.seismograph_monitor {
                disable_seismograph_recording();
            }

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
            };
            block_on_with(&boot, move |_| async move { run_serve(options).await })?
        }
        Command::Status => {
            let url = format!("http://{}", runtime_cfg.admin_addr);
            let resp =
                admin_get(&url, "/status").into_app_err("could not query Azbus admin server")?;
            println!("{}", resp.body);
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
    }
}
