//! TLS listener and certificate preparation over `azuniverse-tls` (`=0.2.1`) and `tokio-rustls`.

use axum::serve::Listener;
use azuniverse_tls::{PreparedTls, Settings};
use ohno::{AppError, IntoAppError as _};
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime};
use tempfile::TempDir;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::TlsAcceptor;
use tokio_rustls::server::TlsStream;
use tracing::warn;

/// Upper bound on completing a single TLS handshake before dropping the connection.
const TLS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// Prepared `ring`-backed TLS acceptors for AMQPS (port `10040`) and HTTPS/WSS (port `10041`).
pub struct TlsBundle {
    pub amqp_acceptor: TlsAcceptor,
    pub http_acceptor: TlsAcceptor,
    pub ca_certificate_pem: Option<String>,
    pub ca_pem_path: Option<PathBuf>,
    pub(crate) _temp_dir: Option<TempDir>,
}

/// Synchronously loads or generates TLS identities using `azuniverse-tls`.
///
/// Must be called off async executor threads (e.g. via `tokio::task::spawn_blocking`).
///
/// # Errors
///
/// Returns [`AppError`] if certificate loading, generation, or PEM export fails.
pub fn prepare_tls(
    settings: &Settings,
    data_dir: Option<&Path>,
    bind_ip: IpAddr,
    now: SystemTime,
) -> Result<TlsBundle, AppError> {
    let (dir_path, temp_dir) = match data_dir {
        Some(dir) => {
            std::fs::create_dir_all(dir)
                .into_app_err("failed to create Azbus data directory for TLS")?;
            (dir.to_path_buf(), None)
        }
        None => {
            let tmp = TempDir::new().into_app_err("failed to create ephemeral TLS directory")?;
            // Canonicalize so OS temp roots behind a symlink (e.g. macOS `/var` -> `/private/var`)
            // satisfy `azuniverse-tls`'s strict non-symlink directory check.
            let canonical = std::fs::canonicalize(tmp.path())
                .into_app_err("failed to canonicalize ephemeral TLS directory")?;
            (canonical, Some(tmp))
        }
    };

    let bind_str = bind_ip.to_string();
    let extra_sans = [bind_str.as_str()];
    let PreparedTls {
        config: amqp_config,
        ca_certificate_pem,
    } = settings
        .build(&dir_path, &extra_sans, now)
        .into_app_err("failed to prepare TLS identity via azuniverse-tls")?;

    // HTTP/1.1 ALPN keeps both AtomPub REST and RFC 6455 WebSocket upgrades working over HTTPS/WSS.
    let mut http_config = amqp_config.clone();
    http_config.alpn_protocols = vec![b"http/1.1".to_vec()];

    let ca_pem_path = if let Some(pem) = &ca_certificate_pem {
        let path = dir_path.join("azbus-ca.pem");
        std::fs::write(&path, pem).into_app_err("failed to write azbus-ca.pem")?;
        Some(path)
    } else {
        None
    };

    Ok(TlsBundle {
        amqp_acceptor: TlsAcceptor::from(Arc::new(amqp_config)),
        http_acceptor: TlsAcceptor::from(Arc::new(http_config)),
        ca_certificate_pem,
        ca_pem_path,
        _temp_dir: temp_dir,
    })
}

/// Completes a bounded TLS handshake on an accepted AMQPS TCP stream.
///
/// # Errors
///
/// Returns an [`io::Error`] if the handshake fails or times out.
pub async fn accept_amqp_tls(
    acceptor: &TlsAcceptor,
    stream: TcpStream,
) -> io::Result<TlsStream<TcpStream>> {
    match tokio::time::timeout(TLS_HANDSHAKE_TIMEOUT, acceptor.accept(stream)).await {
        Ok(res) => res,
        Err(_) => Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "AMQPS TLS handshake timed out",
        )),
    }
}

/// A TLS connection that tells the client when it ends.
///
/// Without `close_notify` a client can't tell a finished connection from a cut one. A WebSocket
/// is dropped without being shut down, so this happens on drop, and never waits.
pub struct TlsConnection(pub(crate) TlsStream<TcpStream>);

impl Drop for TlsConnection {
    fn drop(&mut self) {
        struct WithoutWaiting<'a>(&'a TcpStream);
        impl io::Write for WithoutWaiting<'_> {
            fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
                self.0.try_write(bytes)
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        let (tcp, tls) = self.0.get_mut();
        tls.send_close_notify();
        while tls.wants_write() && matches!(tls.write_tls(&mut WithoutWaiting(tcp)), Ok(1..)) {}
    }
}

impl AsyncRead for TlsConnection {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl AsyncWrite for TlsConnection {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, bytes)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        slices: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write_vectored(cx, slices)
    }

    fn is_write_vectored(&self) -> bool {
        self.0.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

/// [`axum::serve::Listener`] wrapper over [`TcpListener`] + [`TlsAcceptor`] for `serve_arty`.
pub struct TlsListener {
    tcp: TcpListener,
    acceptor: TlsAcceptor,
}

impl TlsListener {
    /// Creates a new TLS listener wrapping an already-bound TCP listener.
    pub const fn new(tcp: TcpListener, acceptor: TlsAcceptor) -> Self {
        Self { tcp, acceptor }
    }
}

impl Listener for TlsListener {
    type Io = TlsConnection;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            let (stream, peer) = match self.tcp.accept().await {
                Ok((stream, peer)) => {
                    let _ = stream.set_nodelay(true);
                    (stream, peer)
                }
                Err(err) => {
                    warn!(error = %err, "HTTPS TCP accept error");
                    tokio::time::sleep(Duration::from_millis(25)).await;
                    continue;
                }
            };
            match tokio::time::timeout(TLS_HANDSHAKE_TIMEOUT, self.acceptor.accept(stream)).await {
                Ok(Ok(stream)) => return (TlsConnection(stream), peer),
                Ok(Err(err)) => {
                    warn!(%peer, error = %err, "HTTPS TLS handshake rejected");
                }
                Err(_) => {
                    warn!(%peer, "HTTPS TLS handshake timed out");
                }
            }
        }
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        self.tcp.local_addr()
    }
}
