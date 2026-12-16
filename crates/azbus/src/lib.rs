//! Azbus server runtime, AMQP 1.0 accept loop, and CLI entrypoints.

pub mod amqp_conn;
pub mod amqp_convert;
pub mod atompub_xml;
pub mod cassette;
pub mod cli;
pub mod filter;
pub mod http_server;
pub mod management;
pub mod seed;
pub mod sql_filter;
pub mod store;
pub mod store_admin;
pub mod store_forward;
pub mod store_sessions;
pub mod store_topics;
pub mod store_tx;
pub mod wire;

use crate::amqp_conn::{BrokerState, serve_connection};
use crate::cassette::CassetteRecorder;
use crate::http_server::{HttpState, build_http_router};
use crate::store::BrokerStore;
use crate::wire::{EntityName, QueueConfig};
use azuniverse_clock::{Clock, SystemClock};
use azuniverse_runtime::{
    Admin, RuntimeConfig, Shutdown, bind_admin, exec, serve_admin, serve_arty, shutdown_on_signal,
};
use azuniverse_store::{DiskLayout, Location};
use ohno::{AppError, IntoAppError as _};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::net::TcpListener;
use tracing::{info, warn};

/// Default AMQP 1.0 TCP port in the Azuniverse `10040` block.
pub const DEFAULT_AMQP_PORT: u16 = 10040;
/// Default HTTP/AtomPub/WebSockets port in the Azuniverse `10040` block.
pub const DEFAULT_HTTP_PORT: u16 = 10041;
/// Default Azuniverse admin port in the Azuniverse `10040` block.
pub const DEFAULT_ADMIN_PORT: u16 = 10042;

/// Server configuration resolved from CLI flags.
#[derive(Debug, Clone)]
pub struct ServerOptions {
    pub runtime: RuntimeConfig,
    pub amqp_port: u16,
    pub http_port: u16,
    pub initial_queues: Vec<EntityName>,
    pub record_dir: Option<PathBuf>,
    pub record_sdk: Option<String>,
}

/// Running Azbus listeners (used by both `azbus serve` and integration tests).
pub struct RunningServer {
    pub amqp_addr: SocketAddr,
    pub http_addr: SocketAddr,
    pub admin_addr: SocketAddr,
    pub broker: BrokerState,
    pub shutdown: Shutdown,
    amqp_task: exec::JoinHandle<()>,
    http_task: exec::JoinHandle<()>,
    admin_task: exec::JoinHandle<Result<(), std::io::Error>>,
}

impl RunningServer {
    /// Triggers graceful shutdown and awaits listener tasks.
    pub async fn stop(self) {
        self.shutdown.trigger();
        let _ = self.amqp_task.await;
        let _ = self.http_task.await;
        let _ = self.admin_task.await;
        if let Some(rec) = &self.broker.recorder {
            let _ = rec.flush();
        }
    }
}

/// Starts the Azbus broker store, AMQP 1.0 listener, and Azuniverse admin server on `arty`.
///
/// # Errors
///
/// Returns [`AppError`] if storage initialization or socket binding fails.
pub async fn start_server(
    options: &ServerOptions,
    clock: Arc<dyn Clock>,
) -> Result<RunningServer, AppError> {
    let location = match &options.runtime.location {
        Some(dir) => Location::Disk(DiskLayout {
            directory: dir.clone(),
            database: "azbus.db".to_owned(),
            lock: "azbus.lock".to_owned(),
        }),
        None => Location::Memory,
    };
    let store = BrokerStore::open(location, Arc::clone(&clock), exec::spawner())
        .await
        .into_app_err("failed to open Azbus SQLite broker store")?;

    if let Some(seed_path) = &options.runtime.seed {
        let count = crate::seed::apply_seed_file(&store, seed_path).await?;
        info!(queues = count, path = %seed_path.display(), "Applied Azbus seed file");
    }

    for queue in &options.initial_queues {
        store
            .ensure_queue(QueueConfig::new(queue.clone()))
            .await
            .into_app_err("failed to create initial queue")?;
    }

    let mut broker = BrokerState::new(store.clone(), "azbus-local");
    if let Some(dir) = &options.record_dir {
        let queue_names: Vec<String> = store
            .list_queues()
            .await
            .into_app_err("failed to list queues for cassette metadata")?
            .into_iter()
            .map(|q| q.as_str().to_owned())
            .collect();
        let sdk = options
            .record_sdk
            .clone()
            .unwrap_or_else(|| "unknown-sdk".to_owned());
        let recorder = Arc::new(CassetteRecorder::new(
            dir.clone(),
            sdk,
            "Sanitized AMQP 1.0 wire recording captured by azbus --record-dir",
            clock.now_millis(),
            queue_names,
        ));
        broker = broker.with_recorder(recorder);
    }
    let shutdown = Shutdown::new();

    // Bind AMQP 1.0 listener.
    let amqp_bind = SocketAddr::new(options.runtime.bind, options.amqp_port);
    let amqp_listener = TcpListener::bind(amqp_bind)
        .await
        .into_app_err("failed to bind AMQP 1.0 listener")?;
    let amqp_addr = amqp_listener
        .local_addr()
        .into_app_err("failed to inspect AMQP listener address")?;

    // Bind HTTP/AtomPub/Data Plane listener on `arty` via `azuniverse_runtime::serve_arty`.
    let http_bind = SocketAddr::new(options.runtime.bind, options.http_port);
    let http_listener = TcpListener::bind(http_bind)
        .await
        .into_app_err("failed to bind HTTP/AtomPub listener")?;
    let http_addr = http_listener
        .local_addr()
        .into_app_err("failed to inspect HTTP/AtomPub listener address")?;
    let http_router = build_http_router(HttpState {
        store: store.clone(),
        namespace_name: "azbus-local".to_owned(),
    });
    let http_shutdown = shutdown.clone();
    let http_task = exec::spawn(serve_arty(http_listener, http_router, http_shutdown));

    // Bind Azuniverse admin server (`/healthz`, `/readyz`, `/status`).
    let admin_listener = bind_admin(options.runtime.admin_addr)
        .await
        .into_app_err("failed to bind Azuniverse admin listener")?;
    let admin_addr = admin_listener
        .local_addr()
        .into_app_err("failed to inspect Azuniverse admin listener address")?;
    let admin = Admin::new("azbus", env!("CARGO_PKG_VERSION")).with_clock(clock);
    let readiness = admin.readiness();
    let admin_shutdown = shutdown.clone();
    let admin_task =
        exec::spawn(async move { serve_admin(admin_listener, admin, admin_shutdown).await });

    // Spawn AMQP accept loop; each accepted connection runs round-robin across `arty` workers.
    let accept_broker = broker.clone();
    let accept_shutdown = shutdown.clone();
    let amqp_task = exec::spawn(async move {
        loop {
            tokio::select! {
                () = accept_shutdown.wait() => break,
                accepted = amqp_listener.accept() => {
                    match accepted {
                        Ok((stream, peer)) => {
                            let conn_broker = accept_broker.clone();
                            drop(exec::spawn_balanced(async move {
                                if let Err(err) = serve_connection(stream, conn_broker).await {
                                    warn!(%peer, error = %err, "AMQP connection closed with error");
                                }
                            }));
                        }
                        Err(err) => {
                            warn!(error = %err, "AMQP accept failed");
                        }
                    }
                }
            }
        }
    });

    readiness.set_ready(true);
    info!(%amqp_addr, %http_addr, %admin_addr, "Azbus listening");

    Ok(RunningServer {
        amqp_addr,
        http_addr,
        admin_addr,
        broker,
        shutdown,
        amqp_task,
        http_task,
        admin_task,
    })
}

/// Runs `azbus serve` until SIGINT/SIGTERM triggers graceful shutdown.
///
/// # Errors
///
/// Returns [`AppError`] on startup or runtime failure.
pub async fn run_serve(options: ServerOptions) -> Result<(), AppError> {
    let clock: Arc<dyn Clock> = match options.runtime.test_clock.to_clock() {
        Some(test_clock) => Arc::new(test_clock),
        None => Arc::new(SystemClock),
    };
    let server = start_server(&options, clock).await?;
    println!(
        "Azbus listening — AMQP: {}, HTTP/AtomPub: http://{}, Admin: http://{}",
        server.amqp_addr, server.http_addr, server.admin_addr
    );
    println!(
        "Connection string: Endpoint=sb://{};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
        server.amqp_addr
    );
    let _ = shutdown_on_signal(server.shutdown.clone(), false).await;
    server.stop().await;
    Ok(())
}
