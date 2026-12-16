# /// script
# requires-python = ">=3.11"
# dependencies = []
# ///
"""Offline-first differential conformance runner comparing Azbus against live Azure Service Bus."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
from typing import Any
from urllib.error import URLError
from urllib.request import urlopen

DIFF_DIR = Path(__file__).resolve().parent
ROOT = DIFF_DIR.parents[1]
sys.path.insert(0, str(DIFF_DIR))

from sanitize import assert_sanitized, diff_reports, render_markdown, sanitize_value  # noqa: E402

SEED_TOML = """\
[namespace]
name = "diff-conformance"

[[queues]]
name = "orders"
lock_duration = "PT1M"
max_delivery_count = 10
default_message_ttl = "P14D"
dead_lettering_on_message_expiration = true

[[queues]]
name = "orders-out"
lock_duration = "PT1M"
max_delivery_count = 10
default_message_ttl = "P14D"

[[queues]]
name = "dedup-orders"
requires_duplicate_detection = true
duplicate_detection_history_time_window = "PT10M"

[[queues]]
name = "session-orders"
requires_session = true
lock_duration = "PT1M"

[[topics]]
name = "events"
default_message_ttl = "P14D"

  [[topics.subscriptions]]
  name = "all"

  [[topics.subscriptions]]
  name = "urgent"

    [[topics.subscriptions.rules]]
    name = "urgent-apac"
    sql_filter = "priority >= 3 AND user.region = 'apac'"
    sql_action = "SET processed_by = 'urgent-sub'"
"""


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def wait_ready(admin_port: int, proc: subprocess.Popen[str], timeout_s: float = 15.0) -> None:
    deadline = time.monotonic() + timeout_s
    url = f"http://127.0.0.1:{admin_port}/healthz"
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"azbus exited early with code {proc.returncode}")
        try:
            with urlopen(url, timeout=1.0) as resp:
                if resp.status == 200:
                    return
        except (OSError, URLError):
            pass
        time.sleep(0.1)
    raise RuntimeError(f"azbus did not become ready at {url}")


def run_probe(conn_str: str, target: str) -> dict[str, Any]:
    env = os.environ.copy()
    env["AZBUS_DIFF_CONN"] = conn_str
    env["AZBUS_DIFF_TARGET"] = target
    proc = subprocess.run(
        ["dotnet", "run", "--file", str(DIFF_DIR / "probe.cs")],
        cwd=str(ROOT),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"differential probe failed for target `{target}` (exit {proc.returncode}):\n"
            f"stdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
        )
    return json.loads(proc.stdout)


def run_against_local_azbus(azbus_bin: Path) -> dict[str, Any]:
    amqp_port = free_port()
    http_port = free_port()
    admin_port = free_port()
    with tempfile.NamedTemporaryFile("w", suffix=".toml", delete=False, encoding="utf-8") as seed:
        seed.write(SEED_TOML)
        seed_path = Path(seed.name)

    proc = subprocess.Popen(
        [
            str(azbus_bin),
            "serve",
            "--in-memory",
            "--seed",
            str(seed_path),
            "--amqp-port",
            str(amqp_port),
            "--http-port",
            str(http_port),
            "--admin-port",
            str(admin_port),
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        wait_ready(admin_port, proc)
        conn = (
            f"Endpoint=sb://127.0.0.1:{amqp_port};"
            "SharedAccessKeyName=RootManageSharedAccessKey;"
            "SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;"
        )
        return run_probe(conn, "azbus")
    finally:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
        seed_path.unlink(missing_ok=True)


def main() -> int:
    parser = argparse.ArgumentParser(description="Run Azbus vs Azure Service Bus differential suite")
    parser.add_argument("--mode", choices=["local", "compare"], default="local")
    parser.add_argument("--azbus", type=Path, required=True, help="Path to compiled azbus binary")
    parser.add_argument(
        "--azure-env",
        default="AZBUS_AZURE_CONN",
        help="Environment variable holding a disposable Azure Service Bus Standard connection string",
    )
    parser.add_argument("--out", type=Path, help="Optional directory to write sanitized report JSON/MD")
    args = parser.parse_args()

    azbus_raw = run_against_local_azbus(args.azbus)
    azbus_clean = sanitize_value(azbus_raw)
    assert_sanitized(azbus_clean)

    scenarios = azbus_clean["scenarios"]
    failed = [name for name, val in scenarios.items() if not val.get("passed")]
    if failed:
        print(f"LOCAL DIFFERENTIAL PROBE FAILURES: {failed}", file=sys.stderr)
        return 1

    if args.mode == "local":
        if args.out:
            args.out.mkdir(parents=True, exist_ok=True)
            (args.out / "azbus-local.json").write_text(
                json.dumps(azbus_clean, indent=2, sort_keys=True) + "\n",
                encoding="utf-8",
            )
        print(f"DIFF_LOCAL_OK: {len(scenarios)}/12 scenarios passed and sanitized cleanly")
        return 0

    azure_conn = os.environ.get(args.azure_env, "").strip()
    if not azure_conn:
        print(
            f"error: --mode compare requires `{args.azure_env}` pointing to a disposable Azure Service Bus namespace",
            file=sys.stderr,
        )
        return 2

    azure_raw = run_probe(azure_conn, "azure")
    report = diff_reports(azure_raw, azbus_raw)
    assert_sanitized(report)
    md = render_markdown(report)

    if args.out:
        args.out.mkdir(parents=True, exist_ok=True)
        (args.out / "differential-report.json").write_text(
            json.dumps(report, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        (args.out / "differential-report.md").write_text(md, encoding="utf-8")

    print(md)
    return 0 if report["summary"]["mismatch"] == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
