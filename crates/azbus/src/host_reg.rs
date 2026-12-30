//! Opt-in service registration with a supervising `azuniverse` host (`AZUNIVERSE_ADMIN_URL`).
//!
//! When `azbus serve` is launched by `azuniverse up --with azbus`, the host sets
//! `AZUNIVERSE_ADMIN_URL` and its own admin credential source. Azbus authenticates
//! to that loopback host to register its endpoints and callback token and to
//! deregister on graceful shutdown.

use azuniverse_runtime::{AdminClient, AdminToken, RuntimeArgs, RuntimeDefaults, exec};
use ohno::{AppError, IntoAppError as _};
use serde_json::json;
use std::net::{Ipv4Addr, SocketAddr};
use tracing::warn;

/// Environment variable set by `azuniverse up` pointing to its loopback admin API.
pub const ADMIN_URL_ENV: &str = "AZUNIVERSE_ADMIN_URL";

/// Authenticated registration and shutdown handle for one loopback host.
#[derive(Debug, Clone)]
pub struct HostRegistration {
    client: AdminClient,
}

impl HostRegistration {
    /// Prepares registration with a loopback `http://` host using the host's token.
    pub fn new(host_admin_url: &str, host_token: AdminToken) -> Option<Self> {
        parse_loopback_http(host_admin_url).map(|address| Self::for_addr(address, host_token))
    }

    fn for_addr(address: SocketAddr, host_token: AdminToken) -> Self {
        Self {
            client: AdminClient::new(format!("http://{address}"), Some(host_token)),
        }
    }

    pub(crate) fn from_process() -> Option<Self> {
        let url = std::env::var(ADMIN_URL_ENV).ok()?;
        if url.trim().is_empty() {
            return None;
        }
        let Some(address) = parse_loopback_http(&url) else {
            warn!("ignoring AZUNIVERSE_ADMIN_URL: registration requires a loopback HTTP address");
            return None;
        };
        match host_token(address.port()) {
            Ok(Some(token)) => Some(Self::for_addr(address, token)),
            Ok(None) => {
                warn!(
                    "skipping discovery registration: set AZUNIVERSE_ADMIN_TOKEN_FILE or AZUNIVERSE_ADMIN_TOKEN"
                );
                None
            }
            Err(error) => {
                warn!(%error, "skipping discovery registration");
                None
            }
        }
    }

    /// Registers Azbus and provides its admin token for callbacks from the host.
    ///
    /// Returns `None` if the host rejects or does not answer the request.
    pub(crate) async fn register(
        self,
        azbus_admin_addr: SocketAddr,
        azbus_http_addr: SocketAddr,
        azbus_amqp_addr: SocketAddr,
        is_tls: bool,
        azbus_token: &AdminToken,
    ) -> Option<Self> {
        let http_scheme = if is_tls { "https" } else { "http" };
        let conn_str = format!(
            "Endpoint=sb://{azbus_amqp_addr};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;"
        );
        let payload = json!({
            "name": "azbus",
            "admin_url": format!("http://{azbus_admin_addr}"),
            "admin_token": azbus_token.expose(),
            "endpoints": [
                {
                    "name": "servicebus-http",
                    "url": format!("{http_scheme}://{azbus_http_addr}"),
                    "port": azbus_http_addr.port(),
                }
            ],
            "connection_strings": [
                {
                    "env": "SERVICEBUS_CONNECTION_STRING",
                    "value": conn_str,
                }
            ],
        });
        let client = self.client.clone();
        match exec::spawn_blocking(move || {
            client.send_json("POST", "/discovery/register", &payload)
        })
        .await
        {
            Ok(Ok(response)) if (200..300).contains(&response.status) => return Some(self),
            Ok(Ok(response)) => {
                warn!(
                    status = response.status,
                    "azuniverse host rejected discovery registration"
                );
            }
            Ok(Err(error)) => warn!(%error, "azuniverse discovery request failed"),
            Err(error) => warn!(%error, "azuniverse discovery task failed"),
        }
        None
    }

    /// Best-effort deregistration called during graceful shutdown.
    pub async fn deregister(&self) {
        let client = self.client.clone();
        let _ = exec::spawn_blocking(move || {
            client.send_json("DELETE", "/discovery/register/azbus", &json!({}))
        })
        .await;
    }
}

fn host_token(admin_port: u16) -> Result<Option<AdminToken>, AppError> {
    let runtime = RuntimeArgs {
        in_memory: Some(true), // Never infer the host's token from the product's data directory.
        ..RuntimeArgs::default()
    }
    .resolve(&RuntimeDefaults {
        product: "azuniverse",
        admin_port,
        location: Default::default(),
    })
    .into_app_err("invalid Azuniverse host admin configuration")?;
    runtime
        .find_admin_token()
        .into_app_err("could not read the Azuniverse host admin token")
}

fn parse_loopback_http(url: &str) -> Option<SocketAddr> {
    let authority = url.trim().strip_prefix("http://")?.trim_end_matches('/');
    if let Ok(addr) = authority.parse::<SocketAddr>() {
        return (addr.ip().is_loopback() && addr.port() != 0).then_some(addr);
    }
    let (host, port) = authority.rsplit_once(':')?;
    let port = port.parse::<u16>().ok()?;
    // Use a literal address so a name lookup cannot send the host credential elsewhere.
    (host.eq_ignore_ascii_case("localhost") && port != 0)
        .then(|| SocketAddr::from((Ipv4Addr::LOCALHOST, port)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_only_loopback_http_admin_urls() {
        assert!(parse_loopback_http("http://127.0.0.1:10010").is_some());
        assert!(parse_loopback_http("http://[::1]:10010").is_some());
        assert!(parse_loopback_http("http://localhost:10010").is_some());
        assert!(parse_loopback_http("http://10.0.0.5:10010").is_none());
        assert!(parse_loopback_http("http://example.com:10010").is_none());
        assert!(parse_loopback_http("https://127.0.0.1:10010").is_none());
        assert!(parse_loopback_http("http://user:pass@127.0.0.1:10010").is_none());
        assert!(parse_loopback_http("http://127.0.0.1:10010/register").is_none());
    }
}
