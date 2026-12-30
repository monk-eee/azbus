# /// script
# requires-python = ">=3.11"
# dependencies = []
# ///
"""Portable stdlib-only runner for official Azure Service Bus SDK probes against Azbus."""

from __future__ import annotations

import argparse
import os
from pathlib import Path
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
from urllib.error import URLError
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[2]
SDK_DIR = ROOT / "tests" / "sdk"
# On both sides of a 64 KB frame, several frames, and just under the 256 KB message limit.
SIZES = "65000,66000,200000,261000"
# The Java SDK (7.17.12) reports success for 260,000 bytes without sending anything.
JAVA_SIZES = "65000,66000,200000,255000"

PROBE_TIMEOUT_S = 300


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
    raise RuntimeError(f"azbus did not become ready at {url} within {timeout_s}s")


def relay(target: int) -> tuple[int, int]:
    """Forward a new port to `target`. A connection to the second port breaks all forwarded ones."""
    front, control = (socket.create_server(("127.0.0.1", 0)) for _ in range(2))
    open_now: list[socket.socket] = []

    def copy(source: socket.socket, sink: socket.socket) -> None:
        try:
            while data := source.recv(65536):
                sink.sendall(data)
        except OSError:
            pass
        finally:
            for side in (source, sink):
                try:
                    side.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass

    def forward() -> None:
        while True:
            client, _ = front.accept()
            server = socket.create_connection(("127.0.0.1", target))
            open_now.extend((client, server))
            for pair in ((client, server), (server, client)):
                threading.Thread(target=copy, args=pair, daemon=True).start()

    def cut() -> None:
        while True:
            caller, _ = control.accept()
            print(f"relay: breaking {len(open_now) // 2} connections", flush=True)
            for side in open_now:
                try:
                    side.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
            open_now.clear()
            time.sleep(0.5)
            caller.close()

    for job in (forward, cut):
        threading.Thread(target=job, daemon=True).start()
    return front.getsockname()[1], control.getsockname()[1]


def transport_probe(
    sdk: str, kind: str, python_exe: str | None, ca: Path | None, env: dict[str, str]
) -> tuple[list[str], Path]:
    """Command and directory for the `large` or `sessions` probe. With a CA it uses WebSockets and TLS."""
    env["AZBUS_SIZES"] = JAVA_SIZES if sdk == "java" else SIZES
    env["AZBUS_TRANSPORT"] = "websocket" if ca else "amqp"
    if ca:
        env["AZBUS_CA"] = env["NODE_EXTRA_CA_CERTS"] = env["SSL_CERT_FILE"] = str(ca)
    if sdk == "dotnet":
        return ["dotnet", "run", "--file", str(SDK_DIR / f"dotnet_{kind}.cs")], ROOT
    if sdk == "python":
        return [python_exe or sys.executable, str(SDK_DIR / "python" / f"probe_{kind}.py")], ROOT
    if sdk == "js":
        return ["node", f"{kind}.mjs"], SDK_DIR / "js"
    if sdk == "go":
        return ["go", "run", f"./{kind}"], SDK_DIR / "go"
    command = ["mvn", "-B", "-q", "compile", "exec:java", f"-Dexec.mainClass=azbus.{kind.capitalize()}Probe"]
    if ca is None:
        return command, SDK_DIR / "java"
    # Add the CA to a copy of the default trust store so that Maven can still download packages.
    java_home = Path(env["JAVA_HOME"])
    store = ca.parent / "cacerts"
    shutil.copyfile(java_home / "lib" / "security" / "cacerts", store)
    subprocess.run(
        [str(java_home / "bin" / "keytool"), "-importcert", "-noprompt", "-alias", "azbus", "-file", str(ca),
         "-keystore", str(store), "-storepass", "changeit"],
        check=True,
    )
    env["MAVEN_OPTS"] = f"-Djavax.net.ssl.trustStore={store} -Djavax.net.ssl.trustStorePassword=changeit"
    return command, SDK_DIR / "java"


def run_probe(
    sdk: str,
    azbus_bin: Path,
    python_exe: str | None,
    record_out: Path | None = None,
    large: str | None = None,
    sessions: str | None = None,
) -> int:
    transport = large or sessions
    amqp_port = free_port()
    http_port = free_port()
    admin_port = free_port()
    env = os.environ.copy()
    env["AZBUS_AMQP_PORT"] = str(amqp_port)
    env["AZBUS_HTTP_PORT"] = str(http_port)

    with tempfile.NamedTemporaryFile("w", suffix=".toml", delete=False, encoding="utf-8") as seed:
        seed.write(
            '[namespace]\nname = "sdk-matrix"\n\n'
            '[[queues]]\nname = "orders"\nlock_duration = "PT1M"\n'
            'max_delivery_count = 10\ndefault_message_ttl = "P14D"\n'
            "dead_lettering_on_message_expiration = true\n\n"
            '[[queues]]\nname = "orders-out"\nlock_duration = "PT1M"\n'
            'max_delivery_count = 10\ndefault_message_ttl = "P14D"\n\n'
            '[[queues]]\nname = "dedup-orders"\n'
            "requires_duplicate_detection = true\n"
            'duplicate_detection_history_time_window = "PT10M"\n\n'
            '[[queues]]\nname = "session-orders"\n'
            "requires_session = true\n"
            'lock_duration = "PT1M"\n\n'
            '[[queues]]\nname = "short-sessions"\n'
            "requires_session = true\n"
            'lock_duration = "PT5S"\n\n'
            '[[topics]]\nname = "events"\ndefault_message_ttl = "P14D"\n\n'
            '  [[topics.subscriptions]]\n  name = "all"\n\n'
            '  [[topics.subscriptions]]\n  name = "urgent"\n\n'
            '    [[topics.subscriptions.rules]]\n    name = "urgent-apac"\n'
            '    sql_filter = "priority >= 3 AND user.region = \'apac\'"\n'
            '    sql_action = "SET processed_by = \'urgent-sub\'"\n'
        )
        seed_path = Path(seed.name)

    record_dir = Path(tempfile.mkdtemp(prefix="azbus-rec-")) if record_out else None
    tls_dir = Path(tempfile.mkdtemp(prefix="azbus-tls-")) if transport == "websocket" else None
    cmd = [
        str(azbus_bin),
        "serve",
        *(["--location", str(tls_dir), "--tls-generate"] if tls_dir else ["--in-memory"]),
        "--seed",
        str(seed_path),
        "--amqp-port",
        str(amqp_port),
        "--http-port",
        str(http_port),
        "--admin-port",
        str(admin_port),
    ]
    if record_dir is not None:
        cmd.extend(["--record-dir", str(record_dir), "--record-sdk", sdk])
    admin_token = secrets.token_urlsafe(32)
    azbus_env = os.environ.copy()
    azbus_env.pop("AZBUS_ADMIN_TOKEN_FILE", None)
    azbus_env["AZBUS_ADMIN_TOKEN"] = admin_token
    proc = subprocess.Popen(
        cmd,
        env=azbus_env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        wait_ready(admin_port, proc)
        if transport:
            ca = tls_dir / "azbus-ca.pem" if tls_dir else None
            if sessions:
                port, env["AZBUS_CUT_PORT"] = map(str, relay(http_port if ca else amqp_port))
                env["AZBUS_AMQP_PORT"] = env["AZBUS_HTTP_PORT"] = port
            probe_cmd, cwd = transport_probe(sdk, "sessions" if sessions else "large", python_exe, ca, env)
        elif sdk == "dotnet":
            probe_cmd = ["dotnet", "run", "--file", str(SDK_DIR / "dotnet_spike.cs")]
            cwd = ROOT
        elif sdk == "python":
            py = python_exe or sys.executable
            probe_cmd = [py, str(SDK_DIR / "python" / "probe.py")]
            cwd = ROOT
        elif sdk == "js":
            probe_cmd = ["node", str(SDK_DIR / "js" / "probe.mjs")]
            cwd = SDK_DIR / "js"
        elif sdk == "go":
            probe_cmd = ["go", "run", "."]
            cwd = SDK_DIR / "go"
        elif sdk == "java":
            probe_cmd = ["mvn", "-B", "-q", "compile", "exec:java"]
            cwd = SDK_DIR / "java"
        else:
            raise ValueError(f"unknown sdk: {sdk}")

        try:
            returncode = subprocess.run(probe_cmd, cwd=str(cwd), env=env, check=False, timeout=PROBE_TIMEOUT_S).returncode
        except subprocess.TimeoutExpired:
            print(f"{sdk} probe did not finish within {PROBE_TIMEOUT_S}s", file=sys.stderr)
            returncode = 1
        if sessions:
            request = Request(
                f"http://127.0.0.1:{admin_port}/admin/peek/session-orders",
                headers={"Authorization": f"Bearer {admin_token}"},
            )
            with urlopen(request, timeout=5) as resp:
                print("left in the queue:", resp.read().decode()[:400])
        if returncode != 0:
            proc.terminate()
            out, err = proc.communicate(timeout=5)
            print("--- azbus stdout ---", file=sys.stderr)
            print(out, file=sys.stderr)
            print("--- azbus stderr ---", file=sys.stderr)
            print(err, file=sys.stderr)
        if returncode == 0 and record_out is not None and record_dir is not None:
            # Give server connection teardown a brief moment to flush final Close frame.
            time.sleep(0.2)
            recorded = record_dir / "cassette.json"
            if recorded.is_file():
                record_out.parent.mkdir(parents=True, exist_ok=True)
                record_out.write_bytes(recorded.read_bytes())
        return returncode
    finally:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
        seed_path.unlink(missing_ok=True)
        if tls_dir is not None:
            shutil.rmtree(tls_dir, ignore_errors=True)
        if record_dir is not None:
            for child in record_dir.glob("*"):
                child.unlink(missing_ok=True)
            record_dir.rmdir()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--azbus", type=Path, required=True, help="Path to compiled azbus binary")
    parser.add_argument("--sdk", required=True, choices=["dotnet", "python", "js", "go", "java"])
    parser.add_argument("--python", dest="python_exe", default=None, help="Python interpreter for --sdk python")
    parser.add_argument("--record-out", type=Path, default=None, help="Write sanitized AMQP cassette JSON here")
    parser.add_argument(
        "--large",
        choices=["amqp", "websocket"],
        help="Send and receive large messages over this transport (WebSocket uses TLS)",
    )
    parser.add_argument(
        "--sessions",
        choices=["amqp", "websocket"],
        help="Use sessions over this transport and break the connection in the middle",
    )
    args = parser.parse_args()
    return run_probe(args.sdk, args.azbus.resolve(), args.python_exe, args.record_out, args.large, args.sessions)


if __name__ == "__main__":
    raise SystemExit(main())
