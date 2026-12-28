# ADR-0005: Dual authentication with SAS tokens, CBS, and Entra ID

- **Status:** Accepted

## Context

Azure Service Bus clients authenticate in two ways across both AMQP 1.0 (`$cbs` put-token) and HTTP/AtomPub (`Authorization` header):

1. **Shared Access Signature (SAS) tokens:** `SharedAccessSignature sr=<uri>&sig=<hmac-sha256-b64>&se=<unix-expiry>&skn=<key-name>` with `type = "servicebus.windows.net:sastoken"` on `$cbs`. Used by connection strings (`UseDevelopmentEmulator=true` and standard SAS connection strings).
2. **Microsoft Entra ID OAuth2 Bearer JWTs:** `type = "jwt"` on `$cbs` (scope `https://servicebus.azure.net/.default`, audience `https://servicebus.azure.net`) and `Authorization: Bearer <jwt>` on AtomPub/HTTP REST. Used by `DefaultAzureCredential` and managed identities.

Azuniverse already provides `azuniverse-identity` (`off`/`basic`/`jwks`, local ES256 issuer, managed-identity endpoint, and RBAC evaluation).

## Decision and scope

Azbus supports four authentication modes (`--auth`):

- `off`: accepts all `$cbs` put-token requests and HTTP calls without cryptographic checks (default for local `UseDevelopmentEmulator=true` workflows).
- `basic`: validates well-formed SAS token syntax or JWT structure, checks expiry against `azuniverse-clock`, and extracts claims/key name for tracing.
- `sas`: verifies HMAC-SHA256 SAS signatures against seeded/configured namespace and entity authorization rules (`Manage`, `Send`, `Listen`) plus expiry via `azuniverse-clock`.
- `jwks`: verifies Entra Bearer JWTs (on both `$cbs` `type = "jwt"` and HTTP `Authorization: Bearer`) through `azuniverse-identity` against a local or configured JWKS URI, and optionally enforces Service Bus RBAC roles (`--authz roles`):
  - `Azure Service Bus Data Owner` (`Manage`, `Send`, `Listen`)
  - `Azure Service Bus Data Sender` (`Send`)
  - `Azure Service Bus Data Receiver` (`Listen`)

All tokens and SAS keys are wrapped in `data_privacy::Sensitive` and redacted via `azuniverse-trace` before logging or cassette recording.

## Alternatives and consequences

- **SAS-only authentication:** Rejected; modern Azure workloads standardize on `DefaultAzureCredential` (passwordless Entra ID), and `azuniverse-identity` already proved 5-SDK `DefaultAzureCredential` support.
- **Ignore `$cbs` completely:** Rejected; all official Azure Service Bus SDKs require opening `$cbs` and completing `put-token` before attaching entity sender/receiver links.

## Verification criteria

- `$cbs` `put-token` returns `status-code = 200` for valid tokens and `401`/`403` for expired, invalid-signature, or unauthorized tokens when `--auth sas` or `--auth jwks` is active.
- `DefaultAzureCredential` acquires a token from `--managed-identity` (`azuniverse-identity`) and passes `$cbs` `type = "jwt"` validation under `--auth jwks`.
- Logs and traces never contain raw SAS keys, signatures, or JWT strings.

## Rollout and rollback

The initial AMQP 1.0 spike implemented `$cbs` put-token handling in `off` mode. SAS verification, JWKS validation, and role-based authorization shipped in the [initial release](../../CHANGELOG.md).
