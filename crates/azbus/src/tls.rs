//! Certificate preparation over `azuniverse-tls`. The listener is `azuniverse_runtime::TlsListener`.

use azuniverse_runtime::{create_private_temp_dir, prepare_data_dir, write_public_file};
use azuniverse_tls::{CA_BUNDLE_NAME, PreparedTls, Settings, TlsError};
use ohno::{AppError, IntoAppError as _, app_err};
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::SystemTime;
use tempfile::TempDir;
use tokio_rustls::TlsAcceptor;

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
            prepare_data_dir(dir).into_app_err("failed to prepare the data directory for TLS")?;
            (dir.to_path_buf(), None)
        }
        None => {
            let tmp = create_private_temp_dir("azbus-tls-")
                .into_app_err("failed to create ephemeral TLS directory")?;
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
    } = match settings.build(&dir_path, &extra_sans, now) {
        Err(TlsError::UnsafePath) if matches!(settings, Settings::Generate) => {
            let real = std::fs::canonicalize(&dir_path).unwrap_or_else(|_| dir_path.clone());
            return Err(app_err!(
                "the data directory {} holds a private key, so its path must not contain a link \
                 or `..`. Its real path is {}",
                dir_path.display(),
                real.display()
            ));
        }
        Err(TlsError::InvalidTime) => {
            // Before 0.2.1, the test clock dated it.
            return Err(app_err!(
                "the certificate authority in {} isn't valid today. Delete that file, \
                 start Azbus again and trust the new certificate",
                dir_path.join(CA_BUNDLE_NAME).display()
            ));
        }
        prepared => prepared.into_app_err("failed to prepare TLS identity via azuniverse-tls")?,
    };

    // HTTP/1.1 ALPN keeps both AtomPub REST and RFC 6455 WebSocket upgrades working over HTTPS/WSS.
    let mut http_config = amqp_config.clone();
    http_config.alpn_protocols = vec![b"http/1.1".to_vec()];

    let ca_pem_path = if let Some(pem) = &ca_certificate_pem {
        let path = dir_path.join("azbus-ca.pem");
        write_public_file(&path, pem.as_bytes()).into_app_err("failed to write azbus-ca.pem")?;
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
