//! `azbus` command-line interface built directly on `azuniverse-runtime`.

use crate::wire::EntityName;
use crate::{DEFAULT_ADMIN_PORT, DEFAULT_AMQP_PORT, DEFAULT_HTTP_PORT, ServerOptions, run_serve};
use azuniverse_runtime::boot::{BootOptions, block_on_with, disable_seismograph_recording};
use azuniverse_runtime::{
    RuntimeArgs, RuntimeDefaults, admin_get, init_logging, validate_bind_safety,
};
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
    Serve(ServeCmd),
    /// Check the status of a running Azbus instance via its admin port.
    Status,
    /// Print ready-to-use local Service Bus environment variables.
    Env(EnvCmd),
}

#[derive(Args, Debug)]
struct ServeCmd {
    /// AMQP 1.0 TCP listener port (0 picks an ephemeral port).
    #[arg(long, default_value_t = DEFAULT_AMQP_PORT)]
    amqp_port: u16,
    /// HTTP/AtomPub/WebSockets listener port (reserved for v0.4.0 AtomPub/WS).
    #[arg(long, default_value_t = DEFAULT_HTTP_PORT)]
    http_port: u16,
    /// Pre-create one or more queues at startup (repeatable).
    #[arg(long = "queue", value_name = "NAME")]
    queues: Vec<String>,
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

            let boot =
                BootOptions::new("azbus").with_seismograph_monitor(runtime_cfg.seismograph_monitor);
            let options = ServerOptions {
                runtime: runtime_cfg,
                amqp_port: args.amqp_port,
                http_port: args.http_port,
                initial_queues,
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
