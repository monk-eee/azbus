//! Which requests the HTTP, AtomPub and WebSocket listener answers.
//!
//! A web page can send requests to a listener on the user's own machine, and can
//! point a name it controls at that machine. Browsers report both in `Origin` and
//! `Host`, so checking them keeps other websites out. This is not authentication:
//! any local program can still call the listener.

use crate::http_server::xml_error;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, Response, StatusCode, Uri};
use axum::middleware::Next;
use azuniverse_runtime::{AllowedHost, DataHosts, InvalidOrigin, PageOrigin, WebOrigin};
use std::sync::Arc;

/// Comma-separated names added to `--allow-host`.
pub const ALLOW_HOST_ENV: &str = "AZBUS_ALLOW_HOST";
/// Comma-separated web origins added to `--allow-origin`.
pub const ALLOW_ORIGIN_ENV: &str = "AZBUS_ALLOW_ORIGIN";
/// Comma-separated names added to `--allow-admin-host`.
pub const ALLOW_ADMIN_HOST_ENV: &str = "AZBUS_ALLOW_ADMIN_HOST";

/// Azure SDK connection strings use these names when a hosts file points them at Azbus.
const SERVICE_BUS_NAMES: &str = "*.servicebus.windows.net";

const HOST_REFUSED: &str = "Azbus does not answer to this host name. Use localhost or 127.0.0.1, \
     or start Azbus with --allow-host NAME or AZBUS_ALLOW_HOST=NAME.";
const ORIGIN_REFUSED: &str = "Azbus refuses requests from other websites. To trust a web app, \
     start Azbus with --allow-origin ORIGIN or AZBUS_ALLOW_ORIGIN=ORIGIN, \
     for example http://localhost:3000.";

/// Extra host names and web origins the user trusts.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HttpAccess {
    pub hosts: Vec<AllowedHost>,
    pub origins: Vec<WebOrigin>,
}

/// Parses comma-separated web origins; blank entries are ignored.
///
/// # Errors
///
/// Returns [`InvalidOrigin`] for the first entry that is not an exact origin. `null` never
/// is, because any website can send it.
pub fn parse_origins(raw: &str) -> Result<Vec<WebOrigin>, InvalidOrigin> {
    raw.split(',')
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
        .map(str::parse)
        .collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Refusal {
    Host,
    Origin,
}

pub(crate) struct Guard {
    hosts: DataHosts,
    origins: Vec<WebOrigin>,
}

impl Guard {
    pub(crate) fn new(access: &HttpAccess) -> Self {
        Self {
            hosts: DataHosts::new()
                .allow_hosts(access.hosts.clone())
                .allow_certificate_names([SERVICE_BUS_NAMES]),
            origins: access.origins.clone(),
        }
    }

    fn check(&self, uri: &Uri, headers: &HeaderMap) -> Result<(), Refusal> {
        self.hosts.check(uri, headers).map_err(|_| Refusal::Host)?;
        match PageOrigin::of(uri, headers) {
            // The scheme may differ from the listener's: a proxy may terminate TLS.
            PageOrigin::Absent | PageOrigin::Same(_) => Ok(()),
            PageOrigin::Other(origin) if self.origins.contains(&origin) => Ok(()),
            PageOrigin::Other(_) | PageOrigin::Invalid => Err(Refusal::Origin),
        }
    }
}

/// Middleware for the whole router, so refusals come before authentication, routing,
/// fault injection, WebSocket upgrades and reading the body.
pub(crate) async fn guard(
    State(guard): State<Arc<Guard>>,
    request: Request,
    next: Next,
) -> Response<Body> {
    match guard.check(request.uri(), request.headers()) {
        Ok(()) => next.run(request).await,
        Err(Refusal::Host) => xml_error(StatusCode::FORBIDDEN, HOST_REFUSED),
        Err(Refusal::Origin) => xml_error(StatusCode::FORBIDDEN, ORIGIN_REFUSED),
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use axum::http::{HeaderValue, header};

    fn check(access: &HttpAccess, host: &str, origin: Option<&str>) -> Result<(), Refusal> {
        let mut headers = HeaderMap::new();
        headers.insert(header::HOST, HeaderValue::from_str(host).expect("value"));
        if let Some(origin) = origin {
            let origin = HeaderValue::from_str(origin).expect("value");
            headers.insert(header::ORIGIN, origin);
        }
        Guard::new(access).check(&Uri::from_static("/orders"), &headers)
    }

    #[test]
    fn service_bus_names_need_no_setting() {
        let none = HttpAccess::default();
        for host in [
            "orders-ns.servicebus.windows.net",
            "Orders-NS.ServiceBus.Windows.Net:443",
        ] {
            assert_eq!(check(&none, host, None), Ok(()), "{host}");
        }
        for host in [
            "notservicebus.windows.net",
            "servicebus.windows.net.example",
        ] {
            assert_eq!(check(&none, host, None), Err(Refusal::Host), "{host}");
        }
    }

    #[test]
    fn allowed_hosts_and_origins_do_not_stand_in_for_each_other() {
        let access = HttpAccess {
            hosts: vec!["bus.example".parse().expect("host")],
            origins: vec!["https://app.example".parse().expect("origin")],
        };
        let app = Some("https://app.example");
        assert_eq!(check(&access, "bus.example:55001", app), Ok(()));
        assert_eq!(check(&access, "localhost", app), Ok(()));
        assert_eq!(check(&access, "app.example", app), Err(Refusal::Host));
        for origin in ["https://bus.example", "http://app.example", "null"] {
            let refused = check(&access, "localhost", Some(origin));
            assert_eq!(refused, Err(Refusal::Origin), "{origin}");
        }
    }

    #[test]
    fn a_page_on_the_same_address_may_use_another_scheme() {
        let none = HttpAccess::default();
        let same = Some("https://localhost:10041");
        assert_eq!(check(&none, "localhost:10041", same), Ok(()));
        let other_port = Some("http://localhost:3000");
        assert_eq!(
            check(&none, "localhost:10041", other_port),
            Err(Refusal::Origin)
        );
    }
}
