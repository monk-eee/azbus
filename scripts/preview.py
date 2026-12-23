#!/usr/bin/env python3
"""Fetch the release files that a passed preview of this commit built and tested.

The same file works in every az* product. Only the arguments differ.
"""

from __future__ import annotations

import argparse
from collections.abc import Callable
import hashlib
import io
import json
from pathlib import Path
import re
import subprocess
import sys
import zipfile

WORKFLOW = ".github/workflows/release.yml"
BUNDLE = "release-preview"
IMAGE = "image-candidate"
ARCHIVES = (
    "x86_64-unknown-linux-gnu.tar.gz",
    "aarch64-unknown-linux-gnu.tar.gz",
    "x86_64-apple-darwin.tar.gz",
    "aarch64-apple-darwin.tar.gz",
    "x86_64-pc-windows-msvc.zip",
    "aarch64-pc-windows-msvc.zip",
)


Api = Callable[[str], bytes]


def gh(path: str) -> bytes:
    return subprocess.run(["gh", "api", path], check=True, stdout=subprocess.PIPE).stdout


def passed_previews(api: Api, repository: str, commit: str) -> list[dict]:
    """Newest first."""
    query = f"event=workflow_dispatch&status=success&head_sha={commit}&per_page=100"
    path = f"repos/{repository}/actions/workflows/release.yml/runs?{query}"
    wanted = {
        "path": WORKFLOW,
        "event": "workflow_dispatch",
        "status": "completed",
        "conclusion": "success",
        "head_sha": commit,
    }
    runs = [
        run
        for run in json.loads(api(path))["workflow_runs"]
        if all(run[key] == value for key, value in wanted.items())
        and run["head_repository"]["full_name"] == repository
    ]
    if not runs:
        raise ValueError(
            f"no passed preview of {commit}. Run the Release workflow on this commit, "
            "wait for it to pass, then rerun this job"
        )
    return sorted(runs, key=lambda run: run["created_at"], reverse=True)


def uploads(api: Api, repository: str, run: dict, name: str) -> list[dict]:
    listing = api(f"repos/{repository}/actions/runs/{run['id']}/artifacts?name={name}&per_page=100")
    return [item for item in json.loads(listing)["artifacts"] if item["name"] == name]


def download(api: Api, repository: str, run: dict, name: str) -> io.BytesIO:
    items = uploads(api, repository, run, name)
    if not items:
        raise ValueError(f"preview {run['html_url']} has no {name} files")
    if len(items) > 1:
        # Rerunning every job keeps both uploads. actions/download-artifact then takes the
        # highest ID, which isn't always the newest, so the tests may have used either one.
        raise ValueError(
            f"preview {run['html_url']} has {len(items)} uploads of {name}, because all its jobs were rerun. "
            "It's unclear which one passed. Run a new preview of this commit, then rerun this job"
        )
    item = items[0]
    if item["expired"]:
        raise ValueError(
            f"the {name} files of preview {run['html_url']} expired on {item['expires_at']}. "
            "Run a new preview of this commit, then rerun this job"
        )
    data = api(f"repos/{repository}/actions/artifacts/{item['id']}/zip")
    if f"sha256:{hashlib.sha256(data).hexdigest()}" != item["digest"]:
        raise ValueError(f"{name} doesn't match the digest that preview {run['html_url']} recorded")
    return io.BytesIO(data)


def check_bundle(files: dict[str, bytes], product: str, version: str, unlisted: set[str]) -> None:
    """Require this version's six archives, and a checksum for every file but `unlisted`."""
    missing = {f"{product}-{version}-{suffix}" for suffix in ARCHIVES} - files.keys()
    if missing:
        raise ValueError(f"the preview is not a complete {version} release. Missing: {sorted(missing)}")
    listed = {}
    for line in files.get("SHA256SUMS", b"").decode().splitlines():
        match = re.fullmatch(r"([0-9a-f]{64}) [ *]([\w.+-]+)", line)
        if not match or match[2] in listed:
            raise ValueError(f"SHA256SUMS has an unexpected line: {line}")
        listed[match[2]] = match[1]
    if files.keys() != listed.keys() | {"SHA256SUMS"} | unlisted:
        raise ValueError(f"the preview's files and SHA256SUMS differ: {sorted(files)}")
    altered = [name for name, digest in listed.items() if hashlib.sha256(files[name]).hexdigest() != digest]
    if altered:
        raise ValueError(f"these files don't match SHA256SUMS: {altered}")


def fetch(
    api: Api,
    repository: str,
    commit: str,
    version: str,
    output: Path,
    image: Path | None,
    unlisted: set[str],
) -> str:
    runs = passed_previews(api, repository, commit)
    # A preview of only a part, such as the image, has no release files.
    run = next((run for run in runs if uploads(api, repository, run, BUNDLE)), runs[0])
    with zipfile.ZipFile(download(api, repository, run, BUNDLE)) as archive:
        files = {name: archive.read(name) for name in archive.namelist()}
    check_bundle(files, repository.split("/")[1], version, unlisted)
    if image is not None:
        with zipfile.ZipFile(download(api, repository, run, IMAGE)) as archive:
            image.write_bytes(archive.read(image.name))
    output.mkdir(parents=True)
    for name, data in files.items():
        (output / name).write_bytes(data)
    return run["html_url"]


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", required=True, help="OWNER/PRODUCT")
    parser.add_argument("--commit", required=True)
    parser.add_argument("--version", required=True)
    parser.add_argument("--output", type=Path, required=True, help="new directory for the files")
    parser.add_argument("--image", type=Path, help="also fetch the container image with this file name")
    parser.add_argument("--unlisted", action="append", default=[], help="a file that SHA256SUMS leaves out")
    args = parser.parse_args(argv)
    try:
        url = fetch(gh, args.repo, args.commit, args.version, args.output, args.image, set(args.unlisted))
    except (OSError, ValueError, KeyError, subprocess.CalledProcessError, zipfile.BadZipFile) as error:
        sys.exit(f"preview: {error}")
    print(f"Built and tested by {url}")


if __name__ == "__main__":
    main()
