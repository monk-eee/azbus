//! Azbus server runtime, AMQP 1.0 accept loop, and CLI entrypoints.

pub mod admin_peek;
pub mod amqp_conn;
pub mod amqp_convert;
mod amqp_delivery;
pub mod atompub_xml;
pub mod auth;
mod broker_properties;
pub mod cassette;
pub mod cli;
mod clock_admin;
pub mod conformance;
pub mod events;
pub mod faults;
pub mod filter;
mod held_sessions;
pub mod host_reg;
pub mod http_guard;
pub mod http_server;
pub mod management;
pub mod ms_config;
#[cfg(test)]
mod panic_store;
#[cfg(test)]
#[allow(clippy::expect_used)] // Test assertions may panic on unexpected fixture failure.
mod panic_tests;
pub mod seed;
pub mod sql_filter;
pub mod store;
pub mod store_admin;
mod store_bodies;
pub mod store_forward;
pub mod store_quotas;
pub mod store_sessions;
pub mod store_topics;
pub mod store_tx;
pub mod tls;
pub mod wire;
pub mod ws_amqp;

use crate::amqp_conn::{BrokerState, serve_connection};
use crate::auth::{AuthContext, AuthOptions};
use crate::cassette::{CASSETTE_FILE, CassetteRecorder};
use crate::host_reg::HostRegistration;
use crate::http_guard::HttpAccess;
use crate::http_server::{HttpState, build_http_router};
use crate::store::BrokerStore;
use crate::tls::{TlsBundle, prepare_tls};
use crate::wire::{EntityName, QueueConfig};
use azuniverse_clock::{Clock, SystemClock, TestClock};
use azuniverse_runtime::{
    Admin, AdminAccess, RuntimeConfig, Shutdown, TlsListener, bind_admin, exec,
    keep_private_or_warn, prepare_data_dir, serve_admin, serve_arty, shutdown_on_signal,
};
use azuniverse_store::{DiskLayout, Location};
use ohno::{AppError, IntoAppError as _};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::SystemTime;
use tempfile::TempDir;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tracing::{info, warn};

/// Default AMQP 1.0 TCP port in the Azuniverse `10040` block.
pub const DEFAULT_AMQP_PORT: u16 = 10040;
/// Default HTTP/AtomPub/WebSockets port in the Azuniverse `10040` block.
pub const DEFAULT_HTTP_PORT: u16 = 10041;
/// Default Azuniverse admin port in the Azuniverse `10040` block.
pub const DEFAULT_ADMIN_PORT: u16 = 10042;

/// Server configuration resolved from CLI flags.
pub struct ServerOptions {
    pub runtime: RuntimeConfig,
    pub amqp_port: u16,
    pub http_port: u16,
    pub initial_queues: Vec<EntityName>,
    pub record_dir: Option<PathBuf>,
    pub record_sdk: Option<String>,
    pub tls: Option<azuniverse_tls::Settings>,
    pub auth: AuthOptions,
    /// Extra host names and web origins the HTTP listener answers to.
    pub http_access: HttpAccess,
    /// Which requests the admin listener answers.
    pub admin_access: AdminAccess,
    pub import_ms_config: Option<PathBuf>,
    pub events_endpoint: Option<String>,
    /// Optional authenticated registration with a supervising `azuniverse` host.
    pub host_registration: Option<HostRegistration>,
    /// Shut down cleanly when standard input reaches EOF (used by `azuniverse up --with azbus`).
    pub shutdown_on_stdin_eof: bool,
    /// The largest message or batch that a client may send over AMQP, in bytes. Azure Service
    /// Bus Standard allows [`amqp_conn::DEFAULT_MAX_MESSAGE_SIZE`].
    pub max_message_size: usize,
}

/// Running Azbus listeners (used by both `azbus serve` and integration tests).
pub struct RunningServer {
    pub amqp_addr: SocketAddr,
    pub http_addr: SocketAddr,
    pub admin_addr: SocketAddr,
    pub is_tls: bool,
    pub ca_certificate_pem: Option<String>,
    pub ca_pem_path: Option<PathBuf>,
    pub auth: AuthContext,
    pub faults: Option<Arc<azuniverse_faults::Faults>>,
    pub broker: BrokerState,
    pub shutdown: Shutdown,
    host_reg: Option<HostRegistration>,
    amqp_task: exec::JoinHandle<()>,
    http_task: exec::JoinHandle<()>,
    admin_task: exec::JoinHandle<Result<(), std::io::Error>>,
    _tls_temp_dir: Option<TempDir>,
}

impl RunningServer {
    /// Triggers graceful shutdown, deregisters from any supervising host, and awaits listener tasks.
    pub async fn stop(self) {
        if let Some(reg) = &self.host_reg {
            reg.deregister().await;
        }
        self.shutdown.trigger();
        let _ = self.amqp_task.await;
        let _ = self.http_task.await;
        let _ = self.admin_task.await;
        if let Some(rec) = &self.broker.recorder {
            rec.flush_or_warn().await;
        }
    }
}

/// Serves one AMQP or AMQPS connection in its own task.
fn spawn_amqp<S>(stream: S, peer: SocketAddr, broker: BrokerState)
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    drop(exec::spawn_balanced(async move {
        if let Err(err) = serve_connection(stream, broker).await {
            warn!(%peer, error = %err, "AMQP connection closed with error");
        }
    }));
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
    start(options, clock, None).await
}

/// `test_clock` is the controllable part of `clock`, which the admin server then exposes.
async fn start(
    options: &ServerOptions,
    clock: Arc<dyn Clock>,
    test_clock: Option<TestClock>,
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

    let runtime = options.runtime.clone();
    let admin_auth = exec::spawn_blocking(move || runtime.load_admin_token())
        .await
        .into_app_err("admin token setup task failed")?
        .into_app_err("could not load the Azbus admin token")?;

    if let Some(seed_path) = &options.runtime.seed {
        let count = crate::seed::apply_seed_file(&store, seed_path).await?;
        info!(queues = count, path = %seed_path.display(), "Applied Azbus seed file");
    }

    if let Some(ms_path) = &options.import_ms_config {
        let summary = crate::ms_config::import_ms_config_file(&store, ms_path).await?;
        info!(
            queues = summary.queues,
            topics = summary.topics,
            subscriptions = summary.subscriptions,
            rules = summary.rules,
            path = %ms_path.display(),
            "Imported Microsoft Service Bus Emulator Config.json"
        );
    }

    for queue in &options.initial_queues {
        store
            .ensure_queue(QueueConfig::new(queue.clone()))
            .await
            .into_app_err("failed to create initial queue")?;
    }

    let mut broker = BrokerState::new(store.clone(), "azbus-local")
        .with_max_message_size(options.max_message_size);
    if let Some(endpoint) = &options.events_endpoint {
        let ep = endpoint.clone();
        let data_dir = options.runtime.location.clone();
        let evt_clock = Arc::clone(&clock);
        let emitter = exec::spawn_blocking(move || {
            crate::events::EventEmitter::open(&ep, data_dir.as_deref(), "azbus-local", evt_clock)
        })
        .await
        .into_app_err("event emitter setup task failed")??;
        broker = broker.with_events(emitter);
    }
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
        let folder = dir.clone();
        exec::spawn_blocking(move || {
            prepare_data_dir(&folder)?;
            // An earlier recording stays there until the first connection ends.
            keep_private_or_warn(&folder.join(CASSETTE_FILE));
            Ok::<_, std::io::Error>(())
        })
        .await
        .into_app_err("recording folder task failed")?
        .into_app_err("failed to prepare the recording folder")?;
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

    // Prepare optional TLS identities via `azuniverse-tls` on `arty`'s blocking pool.
    let tls_bundle: Option<TlsBundle> = match &options.tls {
        Some(settings) => {
            let owned = match settings {
                azuniverse_tls::Settings::Generate => azuniverse_tls::Settings::Generate,
                azuniverse_tls::Settings::Pem { cert, key } => azuniverse_tls::Settings::Pem {
                    cert: cert.clone(),
                    key: key.clone(),
                },
                azuniverse_tls::Settings::Pfx { path, password } => azuniverse_tls::Settings::Pfx {
                    path: path.clone(),
                    password: password.clone(),
                },
            };
            // Clients check the certificate with the real time, whatever the test clock says.
            let now = SystemTime::now();
            let bind_ip = options.runtime.bind;
            let data_dir = options.runtime.location.clone();
            let prepared = exec::spawn_blocking(move || {
                prepare_tls(&owned, data_dir.as_deref(), bind_ip, now)
            })
            .await
            .into_app_err("TLS preparation task failed")??;
            Some(prepared)
        }
        None => None,
    };
    let is_tls = tls_bundle.is_some();
    let (amqp_tls, http_tls, ca_certificate_pem, ca_pem_path, tls_temp_dir) = match tls_bundle {
        Some(bundle) => (
            Some(bundle.amqp_acceptor),
            Some(bundle.http_acceptor),
            bundle.ca_certificate_pem,
            bundle.ca_pem_path,
            bundle._temp_dir,
        ),
        None => (None, None, None, None, None),
    };

    // Bind AMQP 1.0 (or AMQPS) listener.
    let amqp_bind = SocketAddr::new(options.runtime.bind, options.amqp_port);
    let amqp_listener = TcpListener::bind(amqp_bind)
        .await
        .into_app_err("failed to bind AMQP 1.0 listener")?;
    let amqp_addr = amqp_listener
        .local_addr()
        .into_app_err("failed to inspect AMQP listener address")?;

    // Bind HTTP/HTTPS AtomPub, Data Plane, and AMQP-over-WebSockets listener on `arty`.
    let http_bind = SocketAddr::new(options.runtime.bind, options.http_port);
    let http_listener = TcpListener::bind(http_bind)
        .await
        .into_app_err("failed to bind HTTP/AtomPub listener")?;
    let http_addr = http_listener
        .local_addr()
        .into_app_err("failed to inspect HTTP/AtomPub listener address")?;

    let http_scheme = if is_tls { "https" } else { "http" };
    let issuer_base_url = format!("{http_scheme}://{http_addr}");
    let auth = AuthContext::build(
        &options.auth,
        &issuer_base_url,
        options.runtime.bind.is_loopback(),
        Arc::clone(&clock),
    )?;
    broker = broker.with_auth(auth.clone());

    let faults = options.runtime.fault_injection.then(|| {
        Arc::new(azuniverse_faults::Faults::new(
            options.runtime.fault_seed.unwrap_or(0),
        ))
    });
    if let Some(f) = &faults {
        broker = broker.with_faults(Arc::clone(f));
    }

    let http_router = build_http_router(HttpState {
        store: store.clone(),
        broker: broker.clone(),
        auth: Some(auth.clone()),
        faults: faults.clone(),
        namespace_name: "azbus-local".to_owned(),
        is_tls,
        access: options.http_access.clone(),
    });
    let http_shutdown = shutdown.clone();
    let http_task = match http_tls {
        Some(acceptor) => exec::spawn(serve_arty(
            TlsListener::new(http_listener, acceptor),
            http_router,
            http_shutdown,
        )),
        None => exec::spawn(serve_arty(http_listener, http_router, http_shutdown)),
    };

    // Bind Azuniverse admin server (`/healthz`, `/readyz`, `/status`, `/admin/peek/{*entity}`, optional `/faults` and `/clock`).
    let admin_listener = bind_admin(options.runtime.admin_addr)
        .await
        .into_app_err("failed to bind Azuniverse admin listener")?;
    let admin_addr = admin_listener
        .local_addr()
        .into_app_err("failed to inspect Azuniverse admin listener address")?;
    options.runtime.log_admin_address(admin_addr);
    let mut admin = Admin::new("azbus", env!("CARGO_PKG_VERSION"), admin_auth.clone())
        .with_clock(clock)
        .with_access(options.admin_access.clone())
        .with_routes(crate::admin_peek::admin_peek_router(store.clone()));
    if let Some(f) = &faults {
        admin = admin.with_routes(crate::faults::faults_admin_router(Arc::clone(f)));
    }
    if let Some(test_clock) = test_clock {
        admin = admin.with_routes(crate::clock_admin::clock_admin_router(test_clock));
    }
    let readiness = admin.readiness();
    let admin_shutdown = shutdown.clone();
    let admin_task =
        exec::spawn(async move { serve_admin(admin_listener, admin, admin_shutdown).await });

    // Spawn AMQP/AMQPS accept loop; each accepted connection runs round-robin across `arty` workers.
    let accept_broker = broker.clone();
    let accept_shutdown = shutdown.clone();
    let amqp_task = exec::spawn(async move {
        match amqp_tls {
            Some(acceptor) => {
                let mut listener = TlsListener::new(amqp_listener, acceptor);
                loop {
                    let (stream, peer) = tokio::select! {
                        () = accept_shutdown.wait() => break,
                        accepted = listener.next() => accepted,
                    };
                    spawn_amqp(stream, peer, accept_broker.clone());
                }
            }
            None => loop {
                let accepted = tokio::select! {
                    () = accept_shutdown.wait() => break,
                    accepted = amqp_listener.accept() => accepted,
                };
                match accepted {
                    Ok((stream, peer)) => {
                        // AMQP sends many small frames. Without this they can wait for the
                        // client's delayed acknowledgement, about 40 ms on Linux.
                        let _ = stream.set_nodelay(true);
                        spawn_amqp(stream, peer, accept_broker.clone());
                    }
                    Err(err) => {
                        warn!(error = %err, "AMQP accept failed");
                        // Out of open files, for example. An instant retry would fail again.
                        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                    }
                }
            },
        }
    });

    readiness.set_ready(true);
    let host_reg = match options.host_registration.clone() {
        Some(registration) => {
            registration
                .register(admin_addr, http_addr, amqp_addr, is_tls, admin_auth.token())
                .await
        }
        None => None,
    };
    info!(%amqp_addr, %http_addr, %admin_addr, is_tls, "Azbus listening");

    Ok(RunningServer {
        amqp_addr,
        http_addr,
        admin_addr,
        is_tls,
        ca_certificate_pem,
        ca_pem_path,
        auth,
        faults,
        broker,
        shutdown,
        host_reg,
        amqp_task,
        http_task,
        admin_task,
        _tls_temp_dir: tls_temp_dir,
    })
}

/// Runs `azbus serve` until SIGINT/SIGTERM (or stdin EOF when enabled) triggers graceful shutdown.
///
/// # Errors
///
/// Returns [`AppError`] on startup or runtime failure.
pub async fn run_serve(options: ServerOptions) -> Result<(), AppError> {
    let shutdown_on_stdin_eof = options.shutdown_on_stdin_eof;
    let test_clock = options.runtime.test_clock.to_clock();
    let clock: Arc<dyn Clock> = match &test_clock {
        Some(test_clock) => Arc::new(test_clock.clone()),
        None => Arc::new(SystemClock),
    };
    let server = start(&options, clock, test_clock).await?;
    let http_scheme = if server.is_tls { "https" } else { "http" };
    let amqp_proto = if server.is_tls { "AMQPS" } else { "AMQP 1.0" };
    println!(
        "Azbus listening — {amqp_proto}: {}, AtomPub/WS: {http_scheme}://{}, Admin: http://{}",
        server.amqp_addr, server.http_addr, server.admin_addr
    );
    if let Some(ca_path) = &server.ca_pem_path {
        println!("Local CA certificate: {}", ca_path.display());
    }
    if server.auth.managed_identity_header().is_some() {
        println!(
            "Local Managed Identity endpoint: {http_scheme}://{}{}",
            server.http_addr,
            azuniverse_identity::MANAGED_IDENTITY_PATH
        );
    }
    println!(
        "Connection string: Endpoint=sb://{};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
        server.amqp_addr
    );
    let _ = shutdown_on_signal(server.shutdown.clone(), shutdown_on_stdin_eof).await;
    server.stop().await;
    Ok(())
}
