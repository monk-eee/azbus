//! Canonical Azbus conformance manifest loader and exporter (`azbus conformance export`).

use ohno::{AppError, IntoAppError as _};
use serde::{Deserialize, Serialize};
use std::fmt::Write as _;

/// Embedded canonical conformance manifest (`crates/azbus/conformance/servicebus.json`).
pub const CONFORMANCE_JSON: &str = include_str!("../conformance/servicebus.json");

/// Conformance classification defined in `docs/specs/azbus.md`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ConformanceState {
    Exact,
    Compatible,
    KnownDifference,
    Unsupported,
}

impl ConformanceState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Exact => "exact",
            Self::Compatible => "compatible",
            Self::KnownDifference => "known-difference",
            Self::Unsupported => "unsupported",
        }
    }
}

/// One classified Service Bus operation entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConformanceEntry {
    pub plane: String,
    pub operation: String,
    pub state: ConformanceState,
    #[serde(default)]
    pub notes: Option<String>,
    #[serde(default)]
    pub evidence: Vec<String>,
}

/// Root conformance manifest document.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConformanceManifest {
    pub schema_version: String,
    pub product: String,
    pub service: String,
    pub atompub_api_versions: Vec<String>,
    pub note: String,
    pub operations: Vec<ConformanceEntry>,
}

/// Parses the embedded canonical conformance manifest.
///
/// # Errors
///
/// Returns [`AppError`] if the embedded manifest JSON is invalid.
pub fn load_manifest() -> Result<ConformanceManifest, AppError> {
    serde_json::from_str(CONFORMANCE_JSON).into_app_err("invalid embedded conformance manifest")
}

/// Renders the conformance manifest as formatted JSON.
///
/// # Errors
///
/// Returns [`AppError`] if manifest deserialization or serialization fails.
pub fn export_json() -> Result<String, AppError> {
    let manifest = load_manifest()?;
    serde_json::to_string_pretty(&manifest).into_app_err("failed to format conformance JSON")
}

/// Renders the conformance manifest as a Markdown table.
///
/// # Errors
///
/// Returns [`AppError`] if manifest deserialization fails.
pub fn export_markdown() -> Result<String, AppError> {
    let manifest = load_manifest()?;
    let mut out = String::new();
    let _ = writeln!(
        out,
        "# {} Conformance ({})\n",
        manifest.product, manifest.service
    );
    let _ = writeln!(out, "> {}\n", manifest.note);
    let _ = writeln!(out, "| Plane | Operation | State | Evidence |");
    let _ = writeln!(out, "| --- | --- | --- | --- |");
    for entry in &manifest.operations {
        let evidence = if entry.evidence.is_empty() {
            "—".to_owned()
        } else {
            entry.evidence.join(", ")
        };
        let _ = writeln!(
            out,
            "| `{}` | {} | `{}` | {} |",
            entry.plane,
            entry.operation,
            entry.state.as_str(),
            evidence
        );
    }
    Ok(out)
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn embedded_manifest_parses_and_makes_no_unverified_exact_claims() {
        let manifest = load_manifest().expect("parse embedded manifest");
        assert_eq!(manifest.product, "azbus");
        assert!(!manifest.operations.is_empty());
        assert!(
            manifest
                .operations
                .iter()
                .filter(|op| op.state == ConformanceState::Exact)
                .all(|op| op
                    .evidence
                    .iter()
                    .any(|e| e == "tests/differential/evidence/differential-report.json")),
            "every exact claim must cite archived live Azure differential evidence"
        );
        let md = export_markdown().expect("markdown export");
        assert!(md.contains("| Plane | Operation | State | Evidence |"));
    }
}
