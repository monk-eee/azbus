//! Dual SAS HMAC-SHA256 and Entra ID (`azuniverse-identity`) authentication & RBAC.

use azuniverse_clock::Clock;
use azuniverse_http::Uri;
use azuniverse_identity::{
    ANY_OPERATION, ClientPolicy, IssuerConfig, JwksCache, KeySet, LocalIssuer,
    ManagedIdentityConfig, Rbac, RemoteJwksOptions, RemoteJwksValidator, Secret, SigningKey,
    ValidationMode, Validator, ValidatorConfig, bearer,
};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use ohno::{AppError, IntoAppError as _};
use ring::hmac;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

/// Service Bus operation checked by SAS claims and Entra ID RBAC.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Operation {
    /// AtomPub entity CRUD and `$management` administrative operations.
    Manage,
    /// Sending / publishing / scheduling messages.
    Send,
    /// Receiving / peeking / settling messages and locking sessions.
    Listen,
}

impl Operation {
    /// Canonical operation identifier used in [`Rbac`].
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Manage => "manage",
            Self::Send => "send",
            Self::Listen => "listen",
        }
    }
}

/// Authentication enforcement mode selected via `--auth`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum AuthMode {
    /// No token enforcement (dev default for `UseDevelopmentEmulator=true`).
    #[default]
    Off,
    /// Enforce constant-time HMAC-SHA256 `SharedAccessSignature` tokens.
    Sas,
    /// Validate Entra ID JWT claims without signature verification (loopback only) or valid SAS.
    Basic,
    /// Cryptographically verify RS256/ES256 Bearer JWTs against JWKS/local issuer (or valid SAS).
    Jwks,
}

/// Role-based authorization mode selected via `--authz`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum AuthzMode {
    /// Authenticated callers may perform any operation.
    #[default]
    Off,
    /// Enforce Azure Service Bus RBAC roles (`Data Owner` / `Data Sender` / `Data Receiver`) and SAS rule rights.
    Roles,
}

/// A Shared Access Signature authorization rule (`skn` -> key + rights).
#[derive(Clone)]
pub struct SasRule {
    pub key_name: String,
    pub key: String,
    pub rights: Vec<Operation>,
}

impl SasRule {
    /// Default root manage rule matching the Azure Service Bus Emulator connection string.
    pub fn root_manage(key_name: impl Into<String>, key: impl Into<String>) -> Self {
        Self {
            key_name: key_name.into(),
            key: key.into(),
            rights: vec![Operation::Manage, Operation::Send, Operation::Listen],
        }
    }

    /// Computes a valid `SharedAccessSignature` header/token for `resource_uri` and `expiry_unix_secs`.
    pub fn sign(&self, resource_uri: &str, expiry_unix_secs: i64) -> String {
        let encoded_uri = percent_encode_sas(resource_uri);
        let to_sign = format!("{encoded_uri}\n{expiry_unix_secs}");
        let key = hmac::Key::new(hmac::HMAC_SHA256, self.key.as_bytes());
        let tag = hmac::sign(&key, to_sign.as_bytes());
        let sig_b64 = STANDARD.encode(tag.as_ref());
        let encoded_sig = percent_encode_sas(&sig_b64);
        let encoded_skn = percent_encode_sas(&self.key_name);
        format!(
            "SharedAccessSignature sr={encoded_uri}&sig={encoded_sig}&se={expiry_unix_secs}&skn={encoded_skn}"
        )
    }
}

/// Configuration for [`AuthContext`].
#[derive(Clone)]
pub struct AuthOptions {
    pub mode: AuthMode,
    pub authz: AuthzMode,
    pub sas_rules: Vec<SasRule>,
    pub managed_identity: bool,
    pub managed_identity_secret: Option<String>,
    pub managed_identity_roles: Vec<String>,
    /// Additional trusted token issuers (`--jwks-issuer`), for example a local Azguard tenant.
    pub extra_issuers: Vec<String>,
    /// JWKS document whose keys sign `extra_issuers` tokens (`--jwks-file`, `jwks` mode only).
    pub extra_jwks: Option<Vec<u8>>,
    /// Remote JWKS endpoint whose keys auto-refresh on startup and key rotation (`--jwks-url`, `jwks` mode only).
    pub extra_jwks_url: Option<Uri>,
    /// Additional accepted `aud` values (`--jwks-audience`), e.g. a seeded Azguard app ID.
    pub extra_audiences: Vec<String>,
}

impl Default for AuthOptions {
    fn default() -> Self {
        Self {
            mode: AuthMode::Off,
            authz: AuthzMode::Off,
            sas_rules: vec![SasRule::root_manage(
                "RootManageSharedAccessKey",
                "SAS_KEY_VALUE",
            )],
            managed_identity: false,
            managed_identity_secret: None,
            managed_identity_roles: vec!["Azure Service Bus Data Owner".to_owned()],
            extra_issuers: Vec::new(),
            extra_jwks: None,
            extra_jwks_url: None,
            extra_audiences: Vec::new(),
        }
    }
}

/// Permissions granted to an authenticated caller (HTTP request or AMQP `$cbs` session).
#[derive(Debug, Clone, Default)]
pub struct GrantedAccess {
    pub allow_manage: bool,
    pub allow_send: bool,
    pub allow_listen: bool,
}

impl GrantedAccess {
    /// Grants every operation (used when `--auth off` or `--authz off` after auth succeeds).
    pub const fn full() -> Self {
        Self {
            allow_manage: true,
            allow_send: true,
            allow_listen: true,
        }
    }

    /// Returns whether this grant permits `op`.
    pub const fn permits(&self, op: Operation) -> bool {
        match op {
            Operation::Manage => self.allow_manage,
            Operation::Send => self.allow_send,
            Operation::Listen => self.allow_listen,
        }
    }

    /// Unions additional rights from subsequent `$cbs` `put-token` calls on the same connection.
    pub const fn merge(&mut self, other: &Self) {
        self.allow_manage |= other.allow_manage;
        self.allow_send |= other.allow_send;
        self.allow_listen |= other.allow_listen;
    }
}

/// Structured auth failure kind (never embeds raw tokens or keys).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthFailure {
    /// Missing, malformed, expired, or invalid credentials (`401`).
    Unauthorized(&'static str),
    /// Authenticated caller lacks the required role or SAS claim (`403`).
    Forbidden(&'static str),
}

/// Shared authentication & RBAC evaluator for both AMQP `$cbs` and HTTP/AtomPub.
#[derive(Clone)]
pub struct AuthContext {
    mode: AuthMode,
    rbac: Rbac,
    sas_rules: Arc<BTreeMap<String, SasRule>>,
    validator: Arc<Validator>,
    remote_validator: Option<Arc<RemoteJwksValidator>>,
    clock: Arc<dyn Clock>,
    local_issuer: Option<Arc<LocalIssuer>>,
    managed_identity_header: Option<String>,
}

impl AuthContext {
    /// Builds an [`AuthContext`] directly on `azuniverse-identity` (`Validator`, `RemoteJwksValidator`, `Rbac`, `LocalIssuer`).
    ///
    /// # Errors
    ///
    /// Returns [`AppError`] if the chosen mode violates loopback or JWKS requirements.
    pub fn build(
        options: &AuthOptions,
        issuer_base_url: &str,
        is_loopback: bool,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, AppError> {
        Self::build_with_remote_options(
            options,
            issuer_base_url,
            is_loopback,
            clock,
            RemoteJwksOptions::default(),
        )
    }

    /// Builds an [`AuthContext`] with explicit [`RemoteJwksOptions`] (used by tests to avoid wall-clock waits).
    ///
    /// # Errors
    ///
    /// Returns [`AppError`] if the chosen mode violates loopback or JWKS requirements.
    pub fn build_with_remote_options(
        options: &AuthOptions,
        issuer_base_url: &str,
        is_loopback: bool,
        clock: Arc<dyn Clock>,
        remote_options: RemoteJwksOptions,
    ) -> Result<Self, AppError> {
        if options.extra_jwks.is_some() && options.extra_jwks_url.is_some() {
            return Err(ohno::app_err!(
                "--jwks-file and --jwks-url cannot be used together"
            ));
        }
        if (options.extra_jwks.is_some() || options.extra_jwks_url.is_some())
            && options.mode != AuthMode::Jwks
        {
            return Err(ohno::app_err!(
                "--jwks-file and --jwks-url require --auth jwks"
            ));
        }
        if matches!(options.mode, AuthMode::Off | AuthMode::Sas)
            && (!options.extra_issuers.is_empty() || !options.extra_audiences.is_empty())
        {
            return Err(ohno::app_err!(
                "--jwks-issuer and --jwks-audience require --auth jwks or --auth basic"
            ));
        }
        let has_external_keys = options.extra_jwks.is_some() || options.extra_jwks_url.is_some();
        if options.mode == AuthMode::Jwks && has_external_keys != !options.extra_issuers.is_empty()
        {
            return Err(ohno::app_err!(
                "--auth jwks needs --jwks-file or --jwks-url together with --jwks-issuer"
            ));
        }
        let mut local_issuer = None;
        let mut managed_identity_header = None;
        let mut issuers = if options.extra_jwks_url.is_some() {
            Vec::new()
        } else {
            options.extra_issuers.clone()
        };
        let mut key_set = KeySet::default();

        if options.managed_identity || options.mode == AuthMode::Jwks {
            let (signing_key, _) =
                SigningKey::generate().into_app_err("failed to generate local issuer key")?;
            let mi_secret = options
                .managed_identity_secret
                .clone()
                .unwrap_or_else(|| "azbus-local-mi-secret".to_owned());
            let managed_identity = if options.managed_identity {
                managed_identity_header = Some(mi_secret.clone());
                Some(ManagedIdentityConfig {
                    header_secret: Secret::new(mi_secret),
                    client_id: "azbus-local-mi-client".to_owned(),
                    object_id: "azbus-local-mi-oid".to_owned(),
                    roles: options.managed_identity_roles.clone(),
                })
            } else {
                None
            };
            let issuer = Arc::new(LocalIssuer::new(
                signing_key,
                IssuerConfig {
                    base_url: issuer_base_url.trim_end_matches('/').to_owned(),
                    tenant: "azbus-local-tenant".to_owned(),
                    token_ttl: Duration::from_secs(3_600),
                    clients: ClientPolicy::AnyClient,
                    managed_identity,
                },
                Arc::clone(&clock),
            ));
            issuers.push(issuer.issuer());
            key_set = match &options.extra_jwks {
                Some(external) => merged_key_set(&issuer.jwks(), external)?,
                None => issuer.key_set(),
            };
            local_issuer = Some(issuer);
        }

        let validation_mode = match options.mode {
            AuthMode::Off | AuthMode::Sas => ValidationMode::Off,
            AuthMode::Basic => ValidationMode::Basic,
            AuthMode::Jwks => ValidationMode::Jwks,
        };
        let mut audiences = vec![
            "https://servicebus.azure.net".to_owned(),
            "https://servicebus.azure.net/".to_owned(),
            "https://servicebus.windows.net".to_owned(),
            "https://servicebus.windows.net/".to_owned(),
        ];
        audiences.extend(options.extra_audiences.iter().cloned());
        let v_cfg = ValidatorConfig {
            mode: validation_mode,
            issuers,
            audiences: audiences.clone(),
            ..ValidatorConfig::default()
        };
        v_cfg
            .check(is_loopback)
            .into_app_err("invalid --auth configuration")?;
        let validator = Validator::new(v_cfg, key_set, Arc::clone(&clock))
            .into_app_err("failed to build Entra ID token validator")?;

        let remote_validator = match &options.extra_jwks_url {
            Some(uri) => {
                let http_clock = tick::Clock::new_tokio();
                let client = azuniverse_http::client(&http_clock, remote_options.attempt_timeout)
                    .into_app_err("failed to build outbound HTTP client for --jwks-url")?;
                let cache = Arc::new(
                    JwksCache::new(client, uri.clone(), http_clock, remote_options)
                        .into_app_err("failed to configure --jwks-url cache")?,
                );
                let remote_cfg = ValidatorConfig {
                    mode: ValidationMode::Jwks,
                    issuers: options.extra_issuers.clone(),
                    audiences,
                    ..ValidatorConfig::default()
                };
                Some(Arc::new(
                    RemoteJwksValidator::new(remote_cfg, cache, Arc::clone(&clock))
                        .into_app_err("failed to build remote JWKS validator")?,
                ))
            }
            None => None,
        };

        let rbac = match options.authz {
            AuthzMode::Off => Rbac::off(),
            AuthzMode::Roles => Rbac::enforcing([
                ("Azure Service Bus Data Owner", vec![ANY_OPERATION]),
                (
                    "Azure Service Bus Data Sender",
                    vec![Operation::Send.as_str()],
                ),
                (
                    "Azure Service Bus Data Receiver",
                    vec![Operation::Listen.as_str()],
                ),
            ]),
        };

        let mut rules = BTreeMap::new();
        for rule in &options.sas_rules {
            rules.insert(rule.key_name.clone(), rule.clone());
        }

        Ok(Self {
            mode: options.mode,
            rbac,
            sas_rules: Arc::new(rules),
            validator: Arc::new(validator),
            remote_validator,
            clock,
            local_issuer,
            managed_identity_header,
        })
    }

    /// Returns whether authentication is enforced (`mode != AuthMode::Off`).
    pub const fn is_enforced(&self) -> bool {
        !matches!(self.mode, AuthMode::Off)
    }

    /// Returns the optional local OpenID / Managed Identity issuer mounted on port `10041`.
    pub fn local_issuer(&self) -> Option<Arc<LocalIssuer>> {
        self.local_issuer.clone()
    }

    /// Returns the `IDENTITY_HEADER` secret when `--managed-identity` is enabled.
    pub fn managed_identity_header(&self) -> Option<&str> {
        self.managed_identity_header.as_deref()
    }

    /// Validates an AMQP `$cbs` `put-token` payload (`type` + `token`), returning granted rights.
    ///
    /// # Errors
    ///
    /// Returns [`AuthFailure::Unauthorized`] if the token is missing, invalid, or expired.
    pub async fn authenticate_cbs(
        &self,
        token_type: &str,
        token: &str,
    ) -> Result<GrantedAccess, AuthFailure> {
        if !self.is_enforced() {
            return Ok(GrantedAccess::full());
        }
        if token_type.eq_ignore_ascii_case("servicebus.windows.net:sastoken")
            || token.trim_start().starts_with("SharedAccessSignature ")
        {
            return self.verify_sas_token(token);
        }
        if token_type.eq_ignore_ascii_case("jwt") {
            if self.mode == AuthMode::Sas {
                return Err(AuthFailure::Unauthorized(
                    "JWT tokens are not accepted in --auth sas mode",
                ));
            }
            return self.verify_jwt_token(token.trim()).await;
        }
        Err(AuthFailure::Unauthorized("unsupported CBS token type"))
    }

    /// Validates an HTTP `Authorization` header and enforces RBAC / SAS claims for `operation`.
    ///
    /// # Errors
    ///
    /// Returns [`AuthFailure::Unauthorized`] (`401`) or [`AuthFailure::Forbidden`] (`403`).
    pub async fn authorize_http(
        &self,
        auth_header: Option<&str>,
        operation: Operation,
    ) -> Result<(), AuthFailure> {
        if !self.is_enforced() {
            return Ok(());
        }
        let Some(raw) = auth_header.map(str::trim).filter(|s| !s.is_empty()) else {
            return Err(AuthFailure::Unauthorized("missing Authorization header"));
        };
        let granted = if raw.starts_with("SharedAccessSignature ") {
            self.verify_sas_token(raw)?
        } else if let Some(jwt) = bearer(raw) {
            if self.mode == AuthMode::Sas {
                return Err(AuthFailure::Unauthorized(
                    "Bearer tokens are not accepted in --auth sas mode",
                ));
            }
            self.verify_jwt_token(jwt).await?
        } else {
            return Err(AuthFailure::Unauthorized(
                "unsupported Authorization scheme",
            ));
        };
        if !granted.permits(operation) {
            return Err(AuthFailure::Forbidden(
                "caller lacks required Service Bus role or SAS claim",
            ));
        }
        Ok(())
    }

    fn verify_sas_token(&self, raw: &str) -> Result<GrantedAccess, AuthFailure> {
        let body = raw
            .trim()
            .strip_prefix("SharedAccessSignature ")
            .unwrap_or(raw.trim());
        let mut sr = None;
        let mut sig = None;
        let mut se = None;
        let mut skn = None;
        for part in body.split('&') {
            if let Some((k, v)) = part.split_once('=') {
                match k {
                    "sr" => sr = Some(v),
                    "sig" => sig = Some(v),
                    "se" => se = Some(v),
                    "skn" => skn = Some(v),
                    _ => {}
                }
            }
        }
        let (Some(sr), Some(sig_enc), Some(se_raw), Some(skn_enc)) = (sr, sig, se, skn) else {
            return Err(AuthFailure::Unauthorized(
                "malformed SharedAccessSignature token",
            ));
        };
        let expiry: i64 = se_raw
            .parse()
            .map_err(|_| AuthFailure::Unauthorized("invalid SharedAccessSignature expiry"))?;
        let now_secs = self
            .clock
            .now()
            .duration_since(UNIX_EPOCH)
            .map(|d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
            .unwrap_or(0);
        if expiry <= now_secs {
            return Err(AuthFailure::Unauthorized(
                "SharedAccessSignature token has expired",
            ));
        }
        let skn_decoded = percent_decode(skn_enc);
        let Some(rule) = self.sas_rules.get(&skn_decoded) else {
            return Err(AuthFailure::Unauthorized(
                "unknown SharedAccessSignature key name",
            ));
        };
        let sig_b64 = percent_decode(sig_enc);
        let sig_bytes = STANDARD
            .decode(sig_b64.as_bytes())
            .map_err(|_| AuthFailure::Unauthorized("invalid SharedAccessSignature encoding"))?;

        let to_sign = format!("{sr}\n{expiry}");
        let key = hmac::Key::new(hmac::HMAC_SHA256, rule.key.as_bytes());
        hmac::verify(&key, to_sign.as_bytes(), &sig_bytes)
            .map_err(|_| AuthFailure::Unauthorized("invalid SharedAccessSignature signature"))?;

        if !self.rbac.is_enforced() {
            return Ok(GrantedAccess::full());
        }
        Ok(GrantedAccess {
            allow_manage: rule.rights.contains(&Operation::Manage),
            allow_send: rule.rights.contains(&Operation::Send)
                || rule.rights.contains(&Operation::Manage),
            allow_listen: rule.rights.contains(&Operation::Listen)
                || rule.rights.contains(&Operation::Manage),
        })
    }

    async fn verify_jwt_token(&self, token: &str) -> Result<GrantedAccess, AuthFailure> {
        let principal = match &self.remote_validator {
            Some(remote) => match remote.validate(token).await {
                Ok(principal) => principal,
                Err(remote_err) => self
                    .validator
                    .validate(token)
                    .map_err(|_| AuthFailure::Unauthorized(remote_err.reason()))?,
            },
            None => self
                .validator
                .validate(token)
                .map_err(|rejected| AuthFailure::Unauthorized(rejected.reason()))?,
        };
        if !self.rbac.is_enforced() {
            return Ok(GrantedAccess::full());
        }
        // In `jwks` mode only cryptographically verified roles grant access; in loopback `basic`
        // mode fall back to unverified claims only because signatures are explicitly off.
        let roles: &[String] = match self.mode {
            AuthMode::Jwks => principal.trusted_roles().unwrap_or(&[]),
            AuthMode::Basic => principal.roles.as_deref().unwrap_or(&[]),
            AuthMode::Off | AuthMode::Sas => &[],
        };
        Ok(GrantedAccess {
            allow_manage: self
                .rbac
                .evaluate(roles, Operation::Manage.as_str())
                .permits(),
            allow_send: self
                .rbac
                .evaluate(roles, Operation::Send.as_str())
                .permits(),
            allow_listen: self
                .rbac
                .evaluate(roles, Operation::Listen.as_str())
                .permits(),
        })
    }
}

/// Combines the local issuer's keys with an external JWKS document into one verification set.
fn merged_key_set(local: &serde_json::Value, external: &[u8]) -> Result<KeySet, AppError> {
    let external: serde_json::Value =
        serde_json::from_slice(external).into_app_err("--jwks-file is not valid JSON")?;
    let keys_of = |document: &serde_json::Value| {
        document
            .get("keys")
            .and_then(serde_json::Value::as_array)
            .cloned()
            .unwrap_or_default()
    };
    let mut keys = keys_of(local);
    keys.extend(keys_of(&external));
    let merged = serde_json::json!({ "keys": keys });
    KeySet::from_jwks(merged.to_string().as_bytes())
        .map_err(|reason| ohno::app_err!("invalid --jwks-file: {reason}"))
}

fn percent_encode_sas(input: &str) -> String {
    let mut out = String::with_capacity(input.len() * 2);
    for byte in input.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(char::from(byte));
        } else {
            use std::fmt::Write as _;
            let _ = write!(out, "%{byte:02x}");
        }
    }
    out
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'+' {
            out.push(b' ');
            i += 1;
            continue;
        }
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2]))
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

const fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use azuniverse_clock::TestClock;

    #[tokio::test]
    async fn verifies_hmac_sha256_sas_and_clock_driven_expiry() {
        let clock = Arc::new(TestClock::frozen(
            UNIX_EPOCH + Duration::from_secs(1_700_000_000),
        ));
        let rule = SasRule {
            key_name: "SendOnly".to_owned(),
            key: "super-local-test-key".to_owned(),
            rights: vec![Operation::Send],
        };
        let opts = AuthOptions {
            mode: AuthMode::Sas,
            authz: AuthzMode::Roles,
            sas_rules: vec![rule.clone()],
            ..AuthOptions::default()
        };
        let ctx = AuthContext::build(&opts, "http://127.0.0.1:10041", true, clock.clone())
            .expect("build auth ctx");

        let token = rule.sign("http://127.0.0.1:10041/orders", 1_700_000_060);
        assert!(
            ctx.authorize_http(Some(&token), Operation::Send)
                .await
                .is_ok()
        );
        assert!(matches!(
            ctx.authorize_http(Some(&token), Operation::Listen).await,
            Err(AuthFailure::Forbidden(_))
        ));
        assert!(matches!(
            ctx.authorize_http(None, Operation::Send).await,
            Err(AuthFailure::Unauthorized(_))
        ));

        // Tampered signature must fail.
        let tampered = token.replace("skn=SendOnly", "skn=WrongKey");
        assert!(matches!(
            ctx.authorize_http(Some(&tampered), Operation::Send).await,
            Err(AuthFailure::Unauthorized(_))
        ));

        // Advance TestClock past expiry -> must fail deterministically without sleep().
        clock.advance(Duration::from_secs(61));
        assert!(matches!(
            ctx.authorize_http(Some(&token), Operation::Send).await,
            Err(AuthFailure::Unauthorized(_))
        ));
    }

    fn external_issuer(clock: &Arc<TestClock>, base_url: &str) -> LocalIssuer {
        let (key, _) = SigningKey::generate().expect("signing key");
        LocalIssuer::new(
            key,
            IssuerConfig {
                base_url: base_url.to_owned(),
                tenant: "6f1c2a7e-0d5b-4c1e-9a3f-2b8d4e6f7a10".to_owned(),
                token_ttl: Duration::from_secs(3_600),
                clients: ClientPolicy::AnyClient,
                managed_identity: None,
            },
            clock.clone(),
        )
    }

    fn bearer_for(issuer: &LocalIssuer, audience: &str, roles: &[&str]) -> String {
        let token = issuer
            .mint(&azuniverse_identity::MintRequest {
                audience: audience.to_owned(),
                object_id: "00000000-0000-0000-0000-0000000000aa".to_owned(),
                app_id: None,
                roles: roles.iter().map(|role| (*role).to_owned()).collect(),
                extra: serde_json::Map::new(),
            })
            .expect("mint");
        format!("Bearer {}", token.access_token)
    }

    #[tokio::test]
    async fn jwks_mode_trusts_an_external_issuer_audience_and_roles() {
        let clock = Arc::new(TestClock::frozen(
            UNIX_EPOCH + Duration::from_secs(1_700_000_000),
        ));
        let azguard = external_issuer(&clock, "http://127.0.0.1:10050");
        let stranger = external_issuer(&clock, "http://127.0.0.1:19999");
        let sb_app_id = "2b8f5c7a-1d4e-4b3a-9c6f-0a1b2c3d4e5f";
        let opts = AuthOptions {
            mode: AuthMode::Jwks,
            authz: AuthzMode::Roles,
            extra_issuers: vec![azguard.issuer()],
            extra_jwks: Some(azguard.jwks().to_string().into_bytes()),
            extra_audiences: vec![sb_app_id.to_owned()],
            ..AuthOptions::default()
        };
        let ctx = AuthContext::build(&opts, "http://127.0.0.1:10041", true, clock.clone())
            .expect("build auth ctx");

        let sender = bearer_for(
            &azguard,
            "https://servicebus.azure.net",
            &["Azure Service Bus Data Sender"],
        );
        assert!(
            ctx.authorize_http(Some(&sender), Operation::Send)
                .await
                .is_ok()
        );
        assert!(matches!(
            ctx.authorize_http(Some(&sender), Operation::Listen).await,
            Err(AuthFailure::Forbidden(_))
        ));

        let app_owner = bearer_for(&azguard, sb_app_id, &["Azure Service Bus Data Owner"]);
        assert!(
            ctx.authorize_http(Some(&app_owner), Operation::Listen)
                .await
                .is_ok()
        );

        let wrong_aud = bearer_for(
            &azguard,
            "https://vault.azure.net",
            &["Azure Service Bus Data Owner"],
        );
        assert!(matches!(
            ctx.authorize_http(Some(&wrong_aud), Operation::Send).await,
            Err(AuthFailure::Unauthorized(_))
        ));

        assert!(matches!(
            ctx.authorize_http(
                Some(&bearer_for(
                    &stranger,
                    "https://servicebus.azure.net",
                    &["Azure Service Bus Data Owner"]
                )),
                Operation::Send
            )
            .await,
            Err(AuthFailure::Unauthorized(_))
        ));
    }

    #[tokio::test]
    async fn jwks_url_auto_refreshes_across_key_rotation_without_restart() {
        use axum::{Router, routing::get};
        use std::sync::RwLock;

        let clock = Arc::new(TestClock::frozen(
            UNIX_EPOCH + Duration::from_secs(1_700_000_000),
        ));
        let key1 = external_issuer(&clock, "http://127.0.0.1:10050");
        let key2 = external_issuer(&clock, "http://127.0.0.1:10050");
        let stranger = external_issuer(&clock, "http://127.0.0.1:10050");

        let active_jwks = Arc::new(RwLock::new(key1.jwks().to_string()));
        let app = Router::new().route(
            "/keys",
            get({
                let active_jwks = Arc::clone(&active_jwks);
                move || {
                    let body = active_jwks.read().expect("jwks read").clone();
                    async move { body }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let jwks_url = Uri::try_from(format!("http://{addr}/keys").as_str()).expect("jwks uri");
        let opts = AuthOptions {
            mode: AuthMode::Jwks,
            authz: AuthzMode::Roles,
            extra_issuers: vec![key1.issuer()],
            extra_jwks_url: Some(jwks_url),
            ..AuthOptions::default()
        };
        let remote_opts = RemoteJwksOptions {
            miss_interval: Duration::ZERO,
            retry_delay: Duration::ZERO,
            retry_max_delay: Duration::ZERO,
            ..RemoteJwksOptions::default()
        };
        let ctx = AuthContext::build_with_remote_options(
            &opts,
            "http://127.0.0.1:10041",
            true,
            clock.clone(),
            remote_opts,
        )
        .expect("build remote auth ctx");

        // 1. Key 1 triggers initial remote JWKS fetch and passes.
        let tok1 = bearer_for(
            &key1,
            "https://servicebus.azure.net",
            &["Azure Service Bus Data Owner"],
        );
        assert!(
            ctx.authorize_http(Some(&tok1), Operation::Send)
                .await
                .is_ok()
        );

        // 2. Rotate upstream JWKS to Key 2 (simulating Azguard restart / key rotation).
        *active_jwks.write().expect("jwks write") = key2.jwks().to_string();

        // 3. Key 2 automatically refreshes the JWKS cache on unknown `kid` and passes without restart.
        let tok2 = bearer_for(
            &key2,
            "https://servicebus.azure.net",
            &["Azure Service Bus Data Sender"],
        );
        assert!(
            ctx.authorize_http(Some(&tok2), Operation::Send)
                .await
                .is_ok()
        );
        assert!(matches!(
            ctx.authorize_http(Some(&tok2), Operation::Listen).await,
            Err(AuthFailure::Forbidden(_))
        ));

        // 4. Unlisted stranger key is still rejected with 401.
        let bad = bearer_for(
            &stranger,
            "https://servicebus.azure.net",
            &["Azure Service Bus Data Owner"],
        );
        assert!(matches!(
            ctx.authorize_http(Some(&bad), Operation::Send).await,
            Err(AuthFailure::Unauthorized(_))
        ));

        server.abort();
    }

    #[test]
    fn external_jwks_flags_must_be_complete_and_need_jwks_mode() {
        let clock = Arc::new(TestClock::frozen(
            UNIX_EPOCH + Duration::from_secs(1_700_000_000),
        ));
        let azguard = external_issuer(&clock, "http://127.0.0.1:10050");
        let jwks = Some(azguard.jwks().to_string().into_bytes());
        let build = |mode,
                     extra_issuers: Vec<String>,
                     extra_jwks: Option<Vec<u8>>,
                     extra_audiences: Vec<String>| {
            let opts = AuthOptions {
                mode,
                extra_issuers,
                extra_jwks,
                extra_audiences,
                ..AuthOptions::default()
            };
            AuthContext::build(&opts, "http://127.0.0.1:10041", true, clock.clone()).is_ok()
        };
        assert!(!build(
            AuthMode::Sas,
            vec![azguard.issuer()],
            jwks.clone(),
            Vec::new()
        ));
        assert!(!build(
            AuthMode::Off,
            vec![azguard.issuer()],
            None,
            Vec::new()
        ));
        assert!(!build(
            AuthMode::Sas,
            Vec::new(),
            None,
            vec!["app-id".to_owned()]
        ));
        assert!(!build(AuthMode::Jwks, Vec::new(), jwks.clone(), Vec::new()));
        assert!(!build(
            AuthMode::Jwks,
            vec![azguard.issuer()],
            None,
            Vec::new()
        ));
        assert!(!build(
            AuthMode::Jwks,
            vec![azguard.issuer()],
            Some(b"not json".to_vec()),
            Vec::new()
        ));
        assert!(build(AuthMode::Jwks, Vec::new(), None, Vec::new()));
    }
}
