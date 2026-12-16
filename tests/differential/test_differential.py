# /// script
# requires-python = ">=3.11"
# dependencies = []
# ///
"""Unit tests for differential conformance sanitization and structural diffing."""

from __future__ import annotations

from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
from sanitize import assert_sanitized, diff_reports, render_markdown, sanitize_value  # noqa: E402


class DifferentialSanitizeAndDiffTests(unittest.TestCase):
    def test_sanitizes_secrets_hostnames_uuids_timestamps_and_volatile_seq(self) -> None:
        raw = {
            "endpoint": "sb://contoso-prod-42.servicebus.windows.net/orders",
            "conn": "Endpoint=sb://contoso-prod-42.servicebus.windows.net;SharedAccessKeyName=Root;SharedAccessKey=AbCdEf1234567890+/=;",
            "sas": "SharedAccessSignature sr=https%3a%2f%2fcontoso.servicebus.windows.net&sig=deadbeef&se=1700000000&skn=Root",
            "jwt": "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3OCJ9.signaturepart1234",
            "lock_token": "01234567-89ab-cdef-0123-456789abcdef",
            "enqueued_at": "2026-12-16T05:00:00.123Z",
            "sequence_number": 42,
            "local": "127.0.0.1:10040",
        }
        clean = sanitize_value(raw)
        assert_sanitized(clean)
        self.assertEqual(clean["endpoint"], "sb://<namespace>.servicebus.windows.net/orders")
        self.assertIn("SharedAccessKey=<redacted>", clean["conn"])
        self.assertEqual(clean["sas"], "SharedAccessSignature <redacted>")
        self.assertEqual(clean["jwt"], "<jwt>")
        self.assertEqual(clean["lock_token"], "<uuid>")
        self.assertEqual(clean["enqueued_at"], "<timestamp>")
        self.assertEqual(clean["sequence_number"], "<seq>")
        self.assertEqual(clean["local"], "<host>:<port>")

    def test_assert_sanitized_rejects_leaked_secrets(self) -> None:
        for leak in [
            "SharedAccessKey=SuperSecretKey123=",
            "SharedAccessSignature sr=foo&sig=bar",
            "eyJhbGciOiJFUzI1NiJ9.eyJhdWQiOiJzYiJ9.sig1234567890",
            "myrealns.servicebus.windows.net",
        ]:
            with self.assertRaises(ValueError):
                assert_sanitized(leak)

    def test_diff_reports_detects_exact_matches_and_field_mismatches(self) -> None:
        azure = {
            "target": "azure",
            "scenarios": {
                "a": {"passed": True, "sequence_number": 100, "reason": "MessagingEntityNotFound"},
                "b": {"passed": True, "delivery_count": 2},
            },
        }
        azbus = {
            "target": "azbus",
            "scenarios": {
                "a": {"passed": True, "sequence_number": 1, "reason": "MessagingEntityNotFound"},
                "b": {"passed": True, "delivery_count": 1},
            },
        }
        report = diff_reports(azure, azbus)
        self.assertEqual(report["summary"], {"total": 2, "exact": 1, "mismatch": 1})
        self.assertEqual(report["scenarios"]["a"]["verdict"], "exact")
        self.assertEqual(report["scenarios"]["b"]["verdict"], "mismatch")
        self.assertEqual(report["scenarios"]["b"]["diffs"][0]["path"], "$.delivery_count")

        md = render_markdown(report)
        self.assertIn("1/2 exact", md)
        self.assertIn("`$.delivery_count`", md)


if __name__ == "__main__":
    unittest.main()
