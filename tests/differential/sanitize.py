# /// script
# requires-python = ">=3.11"
# dependencies = []
# ///
"""Mandatory sanitization and structural diff engine for live-Azure vs Azbus differential reports."""

from __future__ import annotations

import json
import re
from typing import Any

NAMESPACE_RE = re.compile(r"[a-zA-Z0-9-]+\.servicebus\.windows\.net", re.IGNORECASE)
SAS_KEY_RE = re.compile(r"(SharedAccessKey=)[^;\"'\s]+", re.IGNORECASE)
SAS_SIG_RE = re.compile(r"(SharedAccessSignature\s+[^\s\"']+)", re.IGNORECASE)
JWT_RE = re.compile(r"\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\b")
UUID_RE = re.compile(
    r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b"
)
ISO_TS_RE = re.compile(
    r"\b\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})\b"
)
LOCAL_HOST_PORT_RE = re.compile(r"\b127\.0\.0\.1:\d+\b")

# Keys whose numeric values vary legitimately between runs/brokers (e.g. sequence numbers).
VOLATILE_NUMERIC_KEYS = frozenset({"sequence_number", "scheduled_sequence_number"})

# Forbidden raw secret patterns that must never survive sanitization.
FORBIDDEN_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("raw SharedAccessKey value", re.compile(r"SharedAccessKey=(?!<redacted>)[^;\"'\s]+", re.I)),
    ("raw SharedAccessSignature", re.compile(r"SharedAccessSignature\s+(?!<redacted>)", re.I)),
    ("raw JWT token", JWT_RE),
    ("real Azure Service Bus hostname", re.compile(r"(?<!<namespace>)\.servicebus\.windows\.net", re.I)),
)


def sanitize_str(value: str) -> str:
    """Replaces hostnames, credentials, JWTs, UUIDs, and timestamps with stable placeholders."""
    out = SAS_SIG_RE.sub("SharedAccessSignature <redacted>", value)
    out = SAS_KEY_RE.sub(r"\1<redacted>", out)
    out = JWT_RE.sub("<jwt>", out)
    out = NAMESPACE_RE.sub("<namespace>.servicebus.windows.net", out)
    out = LOCAL_HOST_PORT_RE.sub("<host>:<port>", out)
    out = ISO_TS_RE.sub("<timestamp>", out)
    out = UUID_RE.sub("<uuid>", out)
    return out


def sanitize_value(obj: Any, *, key: str | None = None) -> Any:
    """Recursively sanitizes a JSON-compatible scenario report before writing to disk."""
    if isinstance(obj, str):
        return sanitize_str(obj)
    if isinstance(obj, dict):
        return {k: sanitize_value(v, key=k) for k, v in sorted(obj.items())}
    if isinstance(obj, list):
        return [sanitize_value(item) for item in obj]
    if isinstance(obj, int) and not isinstance(obj, bool) and key in VOLATILE_NUMERIC_KEYS:
        return "<seq>"
    return obj


def assert_sanitized(payload: Any) -> None:
    """Raises ValueError if any secret or Azure namespace identifier survived sanitization."""
    rendered = payload if isinstance(payload, str) else json.dumps(payload, sort_keys=True)
    for label, pattern in FORBIDDEN_PATTERNS:
        if pattern.search(rendered):
            raise ValueError(f"unsanitized {label} detected; refusing to emit artifact")


def diff_values(azure: Any, azbus: Any, path: str = "$") -> list[dict[str, Any]]:
    """Computes field-level structural differences between two sanitized values."""
    if type(azure) is not type(azbus):
        return [{"path": path, "azure": azure, "azbus": azbus}]
    if isinstance(azure, dict):
        diffs: list[dict[str, Any]] = []
        for k in sorted(set(azure) | set(azbus)):
            if k not in azure:
                diffs.append({"path": f"{path}.{k}", "azure": "<missing>", "azbus": azbus[k]})
            elif k not in azbus:
                diffs.append({"path": f"{path}.{k}", "azure": azure[k], "azbus": "<missing>"})
            else:
                diffs.extend(diff_values(azure[k], azbus[k], f"{path}.{k}"))
        return diffs
    if isinstance(azure, list):
        diffs = []
        if len(azure) != len(azbus):
            diffs.append({"path": f"{path}.length", "azure": len(azure), "azbus": len(azbus)})
        for idx, (a, b) in enumerate(zip(azure, azbus)):
            diffs.extend(diff_values(a, b, f"{path}[{idx}]"))
        return diffs
    if azure != azbus:
        return [{"path": path, "azure": azure, "azbus": azbus}]
    return []


def diff_reports(azure_report: dict[str, Any], azbus_report: dict[str, Any]) -> dict[str, Any]:
    """Compares sanitized Azure and Azbus differential probe reports scenario by scenario."""
    az_clean = sanitize_value(azure_report)
    ab_clean = sanitize_value(azbus_report)
    assert_sanitized(az_clean)
    assert_sanitized(ab_clean)

    az_scenarios = az_clean.get("scenarios", {})
    ab_scenarios = ab_clean.get("scenarios", {})
    results: dict[str, Any] = {}
    matched = 0
    mismatched = 0

    for name in sorted(set(az_scenarios) | set(ab_scenarios)):
        if name not in az_scenarios:
            results[name] = {
                "verdict": "mismatch",
                "diffs": [{"path": "$", "azure": "<missing>", "azbus": ab_scenarios[name]}],
            }
            mismatched += 1
        elif name not in ab_scenarios:
            results[name] = {
                "verdict": "mismatch",
                "diffs": [{"path": "$", "azure": az_scenarios[name], "azbus": "<missing>"}],
            }
            mismatched += 1
        else:
            diffs = diff_values(az_scenarios[name], ab_scenarios[name])
            verdict = "exact" if not diffs else "mismatch"
            if verdict == "exact":
                matched += 1
            else:
                mismatched += 1
            results[name] = {"verdict": verdict, "diffs": diffs}

    return {
        "schema_version": "1.0",
        "summary": {
            "total": matched + mismatched,
            "exact": matched,
            "mismatch": mismatched,
        },
        "scenarios": results,
    }


def render_markdown(diff_report: dict[str, Any]) -> str:
    """Renders a sanitized differential report as a Markdown summary table."""
    summary = diff_report["summary"]
    lines = [
        "# Azbus vs Azure Service Bus Differential Report",
        "",
        f"Summary: **{summary['exact']}/{summary['total']} exact**, **{summary['mismatch']} mismatch**.",
        "",
        "| Scenario | Verdict | Differences |",
        "| --- | --- | --- |",
    ]
    for name, entry in diff_report["scenarios"].items():
        diffs = entry["diffs"]
        detail = "none" if not diffs else "; ".join(
            f"`{d['path']}`: azure=`{d['azure']}` vs azbus=`{d['azbus']}`" for d in diffs[:5]
        )
        lines.append(f"| `{name}` | `{entry['verdict']}` | {detail} |")
    return "\n".join(lines) + "\n"
