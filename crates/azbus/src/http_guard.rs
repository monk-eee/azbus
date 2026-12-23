//! Which requests the HTTP, AtomPub and WebSocket listener answers.
//!
//! A web page can send requests to a listener on the user's own machine, and can
//! point a name it controls at that machine. Browsers report both in `Origin` and
//! `Host`, so checking them keeps other websites out. This is not authentication:
//! any local program can still call the listener.

use crate::http_server::xml_error;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::uri::Authority;
use axum::http::{HeaderMap, HeaderName, HeaderValue, Response, StatusCode, Version, header};
use axum::middleware::Next;
use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::str::FromStr;
use std::sync::Arc;

/// Comma-separated names added to `--allow-host`.
pub const ALLOW_HOST_ENV: &str = "AZBUS_ALLOW_HOST";
/// Comma-separated web origins added to `--allow-origin`.
pub const ALLOW_ORIGIN_ENV: &str = "AZBUS_ALLOW_ORIGIN";

/// Last labels that public DNS never serves.
const PRIVATE_SUFFIXES: [&str; 5] = ["localhost", "internal", "local", "invalid", "test"];
/// Azure SDK connection strings use these names when a hosts file points them at Azbus.
const SERVICE_BUS_SUFFIX: &str = ".servicebus.windows.net";

const HOST_REFUSED: &str = "Azbus does not answer to this host name. Use localhost or 127.0.0.1, \
     or start Azbus with --allow-host NAME or AZBUS_ALLOW_HOST=NAME.";
const ORIGIN_REFUSED: &str = "Azbus refuses requests from other websites. To trust a web app, \
     start Azbus with --allow-origin ORIGIN or AZBUS_ALLOW_ORIGIN=ORIGIN, \
     for example http://localhost:3000.";

/// Extra host names and web origins the user trusts.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HttpAccess {
    pub hosts: Vec<AllowedHost>,
    pub origins: Vec<AllowedOrigin>,
}

/// An exact host name, without a scheme, port, wildcard or path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AllowedHost(Host);

impl FromStr for AllowedHost {
    type Err = InvalidSetting;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match Endpoint::parse(value) {
            Some(Endpoint { host, port: None }) => Ok(Self(host)),
            _ => Err(InvalidSetting(
                "use an exact host name without a scheme, port, wildcard or path",
            )),
        }
    }
}

/// An exact web origin, such as `http://localhost:3000`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AllowedOrigin(Origin);

impl FromStr for AllowedOrigin {
    type Err = InvalidSetting;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Origin::parse(value).map(Self).ok_or(InvalidSetting(
            "use an exact origin such as http://localhost:3000, without a path; \
             `null` cannot be trusted because any website can send it",
        ))
    }
}

/// A `--allow-host` or `--allow-origin` value has the wrong form.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvalidSetting(&'static str);

impl fmt::Display for InvalidSetting {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for InvalidSetting {}

/// Parses the comma-separated value of an environment variable; blank entries are ignored.
///
/// # Errors
///
/// Returns [`InvalidSetting`] for the first entry that does not parse.
pub fn parse_list<T: FromStr<Err = InvalidSetting>>(raw: &str) -> Result<Vec<T>, InvalidSetting> {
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

impl HttpAccess {
    fn check(
        &self,
        version: Version,
        authority: Option<&Authority>,
        headers: &HeaderMap,
    ) -> Result<(), Refusal> {
        let target = target(version, authority, headers).ok_or(Refusal::Host)?;
        if !target.host.is_built_in() && !self.hosts.iter().any(|h| h.0 == target.host) {
            return Err(Refusal::Host);
        }
        match single(headers, header::ORIGIN) {
            Ok(None) => Ok(()),
            Ok(Some(value)) => value
                .to_str()
                .ok()
                .and_then(Origin::parse)
                .filter(|origin| {
                    origin.serves(&target) || self.origins.iter().any(|o| o.0 == *origin)
                })
                .map(|_| ())
                .ok_or(Refusal::Origin),
            Err(Repeated) => Err(Refusal::Origin),
        }
    }
}

/// Middleware for the whole router, so refusals come before authentication, routing,
/// fault injection, WebSocket upgrades and reading the body.
pub(crate) async fn guard(
    State(access): State<Arc<HttpAccess>>,
    request: Request,
    next: Next,
) -> Response<Body> {
    match access.check(
        request.version(),
        request.uri().authority(),
        request.headers(),
    ) {
        Ok(()) => next.run(request).await,
        Err(Refusal::Host) => xml_error(StatusCode::FORBIDDEN, HOST_REFUSED),
        Err(Refusal::Origin) => xml_error(StatusCode::FORBIDDEN, ORIGIN_REFUSED),
    }
}

struct Repeated;

fn single(headers: &HeaderMap, name: HeaderName) -> Result<Option<&HeaderValue>, Repeated> {
    let mut values = headers.get_all(name).iter();
    let first = values.next();
    match values.next() {
        None => Ok(first),
        Some(_) => Err(Repeated),
    }
}

/// The one address the client asked for. HTTP/2 may carry it in `:authority` alone;
/// when a request has both forms they must agree.
fn target(
    version: Version,
    authority: Option<&Authority>,
    headers: &HeaderMap,
) -> Option<Endpoint> {
    let authority = match authority {
        Some(value) => Some(Endpoint::parse(value.as_str())?),
        None => None,
    };
    match single(headers, header::HOST).ok()? {
        Some(value) => {
            let host = Endpoint::parse(value.to_str().ok()?)?;
            authority.is_none_or(|a| a == host).then_some(host)
        }
        None if version >= Version::HTTP_2 => authority,
        None => None,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Host {
    Ip(IpAddr),
    /// Lowercase.
    Name(String),
}

impl Host {
    fn parse(value: &str) -> Option<Self> {
        if let Some(rest) = value.strip_prefix('[') {
            let ip = rest.strip_suffix(']')?.parse::<Ipv6Addr>().ok()?;
            return Some(Self::Ip(IpAddr::V6(ip)));
        }
        if let Ok(ip) = value.parse::<Ipv4Addr>() {
            return Some(Self::Ip(IpAddr::V4(ip)));
        }
        let valid_label = |label: &str| {
            (1..=63).contains(&label.len())
                && label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        };
        (value.len() <= 253 && value.split('.').all(valid_label))
            .then(|| Self::Name(value.to_ascii_lowercase()))
    }

    /// Names another website cannot point at this machine: IP addresses, single-label
    /// names (`localhost`, Compose services), private suffixes and Azure's own names.
    fn is_built_in(&self) -> bool {
        match self {
            Self::Ip(_) => true,
            Self::Name(name) => match name.rsplit_once('.') {
                None => true,
                Some((_, last)) => {
                    PRIVATE_SUFFIXES.contains(&last) || name.ends_with(SERVICE_BUS_SUFFIX)
                }
            },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Endpoint {
    host: Host,
    port: Option<u16>,
}

impl Endpoint {
    /// Parses `host[:port]`; user info, paths and wildcards are not valid.
    fn parse(value: &str) -> Option<Self> {
        let host_end = match value.find(']') {
            Some(end) => end + 1,
            None => value.find(':').unwrap_or(value.len()),
        };
        let (host, rest) = value.split_at_checked(host_end)?;
        let port = if rest.is_empty() {
            None
        } else {
            let digits = rest.strip_prefix(':')?;
            // `u16::from_str` also accepts a leading `+`.
            if !digits.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            Some(digits.parse().ok()?)
        };
        Some(Self {
            host: Host::parse(host)?,
            port,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Origin {
    /// Lowercase.
    scheme: String,
    host: Host,
    port: Option<u16>,
}

impl Origin {
    fn parse(value: &str) -> Option<Self> {
        let (scheme, rest) = value.split_once("://")?;
        let valid_scheme = scheme.starts_with(|c: char| c.is_ascii_alphabetic())
            && scheme
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'));
        if !valid_scheme {
            return None;
        }
        let scheme = scheme.to_ascii_lowercase();
        let Endpoint { host, port } = Endpoint::parse(rest)?;
        Some(Self {
            port: port.or(default_port(&scheme)),
            scheme,
            host,
        })
    }

    /// Whether `target` is this origin's own address. Only one server owns a port, so the
    /// scheme may differ; it does when a proxy in front of Azbus terminates TLS.
    fn serves(&self, target: &Endpoint) -> bool {
        let default = default_port(&self.scheme);
        default.is_some() && self.host == target.host && self.port == target.port.or(default)
    }
}

fn default_port(scheme: &str) -> Option<u16> {
    match scheme {
        "http" => Some(80),
        "https" => Some(443),
        _ => None,
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    fn access(hosts: &[&str], origins: &[&str]) -> HttpAccess {
        HttpAccess {
            hosts: hosts.iter().map(|h| h.parse().expect("host")).collect(),
            origins: origins.iter().map(|o| o.parse().expect("origin")).collect(),
        }
    }

    fn check(access: &HttpAccess, hosts: &[&str], origins: &[&str]) -> Result<(), Refusal> {
        let mut headers = HeaderMap::new();
        for host in hosts {
            headers.append(header::HOST, HeaderValue::from_str(host).expect("value"));
        }
        for origin in origins {
            headers.append(
                header::ORIGIN,
                HeaderValue::from_str(origin).expect("value"),
            );
        }
        access.check(Version::HTTP_11, None, &headers)
    }

    #[test]
    fn answers_to_local_private_and_service_bus_names_on_any_port() {
        for host in [
            "localhost",
            "LOCALHOST:10041",
            "127.0.0.1:10041",
            "127.0.0.1:55001",
            "127.8.8.8",
            "[::1]:10041",
            "[0:0:0:0:0:0:0:1]:55001",
            "0.0.0.0:10041",
            "192.168.1.20:10041",
            "[fd00::20]:10041",
            "azbus:10041",
            "my_azbus-1:10041",
            "bus.localhost",
            "host.docker.internal:10041",
            "host.containers.internal:10041",
            "azbus.default.svc.cluster.local",
            "azbus.invalid",
            "bus.dev.test:10041",
            "orders-ns.servicebus.windows.net",
            "Orders-NS.ServiceBus.Windows.Net:443",
        ] {
            assert_eq!(
                check(&HttpAccess::default(), &[host], &[]),
                Ok(()),
                "{host}"
            );
        }
    }

    #[test]
    fn refuses_foreign_missing_repeated_and_malformed_hosts() {
        let none = HttpAccess::default();
        for hosts in [
            &["bus.example:10041"][..],
            &["127.0.0.1.example"],
            &["localhost.example:10041"],
            &["servicebus.windows.net.example"],
            &["notservicebus.windows.net"],
            &["internal.example"],
            &["127.1"],
            &[],
            &[""],
            &["localhost:10041", "localhost:10041"],
            &["localhost:10041", "bus.example"],
            &["localhost:"],
            &["localhost:+80"],
            &["localhost:99999"],
            &["localhost:10041:10041"],
            &["localhost."],
            &["user@localhost"],
            &["localhost/path"],
            &["localhost, bus.example"],
            &["http://localhost"],
            &["[::1"],
            &["[::1]x"],
            &["[localhost]"],
            &["::1"],
            &["*"],
        ] {
            assert_eq!(check(&none, hosts, &[]), Err(Refusal::Host), "{hosts:?}");
        }
    }

    #[test]
    fn allow_host_adds_only_the_exact_name() {
        let access = access(&["Bus.Example"], &[]);
        assert_eq!(check(&access, &["bus.example:55001"], &[]), Ok(()));
        for host in ["a.bus.example", "us.example", "bus.example.x"] {
            assert_eq!(check(&access, &[host], &[]), Err(Refusal::Host), "{host}");
        }
        assert_eq!(
            check(
                &access,
                &["bus.example:55001"],
                &["http://bus.example:55001"]
            ),
            Ok(())
        );
        assert_eq!(
            check(&access, &["localhost"], &["http://bus.example"]),
            Err(Refusal::Origin)
        );
    }

    #[test]
    fn origin_must_be_the_address_the_request_was_sent_to() {
        let none = HttpAccess::default();
        for (host, origin) in [
            ("127.0.0.1:55001", "http://127.0.0.1:55001"),
            ("localhost:10041", "https://localhost:10041"),
            ("[::1]:10041", "http://[::1]:10041"),
            ("localhost", "http://localhost"),
            ("localhost:80", "http://localhost"),
            (
                "ns.servicebus.windows.net",
                "https://ns.servicebus.windows.net",
            ),
        ] {
            assert_eq!(check(&none, &[host], &[origin]), Ok(()), "{host} {origin}");
        }
        for (host, origins) in [
            ("localhost:10041", &["https://app.example"][..]),
            ("localhost:10041", &["null"]),
            ("localhost:10041", &[""]),
            ("localhost:10041", &["http://localhost:3000"]),
            ("localhost:10041", &["http://127.0.0.1:10041"]),
            ("localhost:10041", &["http://localhost"]),
            ("localhost:10041", &["http://localhost:10041/"]),
            ("localhost:10041", &["http://localhost:10041.example"]),
            ("localhost:10041", &["localhost:10041"]),
            ("localhost:10041", &["ext://localhost:10041"]),
            (
                "localhost:10041",
                &["http://localhost:10041", "http://localhost:10041"],
            ),
            (
                "localhost:10041",
                &["http://localhost:10041", "https://app.example"],
            ),
        ] {
            assert_eq!(
                check(&none, &[host], origins),
                Err(Refusal::Origin),
                "{host} {origins:?}"
            );
        }
    }

    #[test]
    fn allow_origin_adds_only_the_exact_origin_and_never_a_host() {
        let access = access(&[], &["https://app.example", "ext://abcdef"]);
        for origin in [
            "https://app.example",
            "https://app.example:443",
            "ext://abcdef",
        ] {
            assert_eq!(
                check(&access, &["localhost"], &[origin]),
                Ok(()),
                "{origin}"
            );
        }
        for origin in [
            "http://app.example",
            "https://app.example:8443",
            "https://x.app.example",
            "null",
        ] {
            assert_eq!(
                check(&access, &["localhost"], &[origin]),
                Err(Refusal::Origin),
                "{origin}"
            );
        }
        assert_eq!(
            check(&access, &["app.example"], &["https://app.example"]),
            Err(Refusal::Host)
        );
    }

    #[test]
    fn http2_authority_is_checked_like_host() {
        let access = HttpAccess::default();
        let check = |version, authority: &str, host: Option<&str>| {
            let mut headers = HeaderMap::new();
            if let Some(host) = host {
                headers.insert(header::HOST, HeaderValue::from_str(host).expect("value"));
            }
            let authority = authority.parse::<Authority>().expect("authority");
            access.check(version, Some(&authority), &headers)
        };
        let h2 = Version::HTTP_2;
        assert_eq!(check(h2, "localhost:10041", None), Ok(()));
        assert_eq!(check(h2, "localhost:1", Some("localhost:1")), Ok(()));
        for (version, authority, host) in [
            (h2, "bus.example", None),
            (h2, "bus.example", Some("localhost")),
            (h2, "localhost", Some("bus.example")),
            (Version::HTTP_11, "localhost", None),
        ] {
            assert_eq!(
                check(version, authority, host),
                Err(Refusal::Host),
                "{authority} {host:?}"
            );
        }
    }

    #[test]
    fn settings_accept_only_exact_names_and_origins() {
        assert_eq!(
            parse_list::<AllowedHost>(" bus.example, ,10.0.0.5,"),
            Ok(vec![
                "bus.example".parse().expect("host"),
                "10.0.0.5".parse().expect("host"),
            ])
        );
        for host in [
            "",
            "*.example",
            "http://a.example",
            "a.example:80",
            "a.example/",
        ] {
            assert!(host.parse::<AllowedHost>().is_err(), "{host}");
        }
        for origin in [
            "",
            "null",
            "*",
            "a.example",
            "http://a.example/",
            "http://*.a.example",
        ] {
            assert!(origin.parse::<AllowedOrigin>().is_err(), "{origin}");
        }
    }
}
