# /// script
# requires-python = ">=3.11"
# dependencies = []
# ///
"""Checks a container image: non-root, read-only filesystem, HTTP, AMQP and a data volume."""

from __future__ import annotations

import argparse
import json
import socket
import subprocess
import time
from urllib.request import Request, urlopen

HTTP = "http://127.0.0.1:10041"


def docker(*args: str) -> str:
    return subprocess.run(["docker", *args], check=True, stdout=subprocess.PIPE, text=True).stdout.strip()


def request(method: str, path: str, body: bytes | None = None) -> tuple[int, bytes]:
    with urlopen(Request(HTTP + path, data=body, method=method), timeout=5) as response:
        return response.status, response.read()


def wait_healthy(container: str) -> None:
    for _ in range(60):
        state = json.loads(docker("inspect", "--format", "{{json .State}}", container))
        if state["Health"]["Status"] == "healthy":
            return
        assert state["Running"], f"container exited with {state['ExitCode']}"
        time.sleep(1)
    raise AssertionError("container did not become healthy")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", required=True)
    parser.add_argument("--arch", required=True)
    parser.add_argument("--version", required=True)
    args = parser.parse_args()

    config = json.loads(docker("inspect", args.image))[0]
    assert config["Architecture"] == args.arch, config["Architecture"]
    assert config["Config"]["User"] == "65532:65532", config["Config"]["User"]
    assert docker("run", "--rm", "--network", "none", args.image, "--version") == f"azbus {args.version}"

    ports = [flag for port in (10040, 10041, 10042) for flag in ("-p", f"127.0.0.1:{port}:{port}")]
    # The default in-memory run generates its private admin token in /tmp.
    for options, command in (
        (["--tmpfs", "/tmp:rw,noexec,nosuid,nodev,size=16m,mode=1777"], []),
        (["-v", "azbus-smoke:/data"], ["serve", "--bind", "0.0.0.0", "--location", "/data"]),
    ):
        container = docker("run", "-d", "--read-only", "--cap-drop", "ALL", *ports, *options, args.image, *command)
        try:
            wait_healthy(container)
            queue = b'<entry xmlns="http://www.w3.org/2005/Atom"><content type="application/xml"><QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect"/></content></entry>'
            assert request("PUT", "/smoke?api-version=2021-05", queue)[0] == 201
            assert request("POST", "/smoke/messages", b"hello")[0] == 201
            assert request("DELETE", "/smoke/messages/head") == (200, b"hello")
            with socket.create_connection(("127.0.0.1", 10040), timeout=5) as amqp:
                amqp.sendall(b"AMQP\x00\x01\x00\x00")
                assert amqp.recv(8) == b"AMQP\x00\x01\x00\x00"
        except BaseException:
            subprocess.run(["docker", "logs", container], check=False)
            raise
        finally:
            docker("rm", "-f", container)
    docker("volume", "rm", "azbus-smoke")
    print(f"IMAGE_OK {args.arch}")


if __name__ == "__main__":
    main()
