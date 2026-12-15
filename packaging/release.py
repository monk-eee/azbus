# /// script
# requires-python = ">=3.11"
# dependencies = []
# ///
"""Package and verify Azbus native release assets."""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
from pathlib import Path
import re
import shutil
import stat
import tarfile
import tomllib
import zipfile

ROOT = Path(__file__).resolve().parents[1]
SEMVER = re.compile(
    r"(?:0|[1-9]\d*)\.(?:0|[1-9]\d*)\.(?:0|[1-9]\d*)(?:-[a-zA-Z0-9]+(?:[.-][a-zA-Z0-9]+)*)?"
)
DEPENDENCY_TABLES = ("dependencies", "dev-dependencies", "build-dependencies")
# Linux targets use glibc because `seismograph` requires `libc::backtrace`.
TARGETS = (
    "x86_64-unknown-linux-gnu",
    "aarch64-unknown-linux-gnu",
    "x86_64-apple-darwin",
    "aarch64-apple-darwin",
    "x86_64-pc-windows-msvc",
    "aarch64-pc-windows-msvc",
)


def _is_internal_crate(name: str) -> bool:
    return name == "azbus" or name.startswith("azbus-")


def _check_dependency_table(
    table: dict,
    expected_req: str,
    label: str,
) -> None:
    for alias, dependency in table.items():
        if not isinstance(dependency, dict) or "path" not in dependency:
            continue
        crate_name = dependency.get("package", alias)
        if not isinstance(crate_name, str) or not _is_internal_crate(crate_name):
            continue
        declared = dependency.get("version")
        if declared != expected_req:
            raise ValueError(
                f"{label}.{alias}: internal path dependency version {declared!r} "
                f"does not match {expected_req!r}"
            )


def version(tag: str | None = None, root: Path | None = None) -> str:
    workspace_root = ROOT if root is None else Path(root)
    manifest_path = workspace_root / "Cargo.toml"
    with manifest_path.open("rb") as manifest_file:
        document = tomllib.load(manifest_file)
    workspace = document["workspace"]
    value = workspace["package"]["version"]
    if not isinstance(value, str) or not SEMVER.fullmatch(value):
        raise ValueError(f"unsupported release version: {value!r}")

    members = workspace.get("members")
    if (
        not isinstance(members, list)
        or not members
        or not all(isinstance(member, str) and member.strip() for member in members)
    ):
        raise ValueError("Cargo.toml: expected a non-empty workspace.members list")

    expected_req = f"={value}"
    _check_dependency_table(
        workspace.get("dependencies", {}),
        expected_req,
        "Cargo.toml:[workspace.dependencies]",
    )

    for member in members:
        member_manifest = workspace_root / member / "Cargo.toml"
        with member_manifest.open("rb") as file:
            crate_doc = tomllib.load(file)
        package_version = crate_doc.get("package", {}).get("version")
        if package_version != {"workspace": True} and package_version != value:
            raise ValueError(
                f"{member}/Cargo.toml: package.version {package_version!r} "
                f"does not match workspace version {value!r}"
            )
        scopes = [("", crate_doc)]
        scopes.extend(
            (f"target.{target}.", config)
            for target, config in crate_doc.get("target", {}).items()
            if isinstance(config, dict)
        )
        for prefix, scope in scopes:
            for kind in DEPENDENCY_TABLES:
                deps = scope.get(kind, {})
                if isinstance(deps, dict):
                    _check_dependency_table(
                        deps,
                        expected_req,
                        f"{member}/Cargo.toml:{prefix}{kind}",
                    )

    if tag is not None and tag != f"v{value}":
        raise ValueError(f"tag {tag!r} does not match Cargo.toml (expected v{value})")
    return value


def archive_name(release_version: str, target: str) -> str:
    if target not in TARGETS:
        raise ValueError(f"unsupported release target: {target!r}")
    suffix = "zip" if target.endswith("-windows-msvc") else "tar.gz"
    return f"azbus-{release_version}-{target}.{suffix}"


def _require_regular_file(path: Path, label: str) -> Path:
    try:
        info = path.stat()
    except FileNotFoundError as error:
        raise ValueError(f"{label} does not exist: {path}") from error
    if not stat.S_ISREG(info.st_mode):
        raise ValueError(f"{label} must be a regular file: {path}")
    return path


def make_archive(
    binary: Path,
    target: str,
    release_version: str,
    directory: Path,
    root: Path | None = None,
) -> Path:
    workspace_root = ROOT if root is None else Path(root)
    binary_path = _require_regular_file(Path(binary), "binary")
    mit_path = _require_regular_file(workspace_root / "LICENSE-MIT", "LICENSE-MIT")
    apache_path = _require_regular_file(workspace_root / "LICENSE-APACHE", "LICENSE-APACHE")

    windows = target.endswith("-windows-msvc")
    entries = [
        ("azbus.exe" if windows else "azbus", binary_path, 0o755),
        ("LICENSE-MIT", mit_path, 0o644),
        ("LICENSE-APACHE", apache_path, 0o644),
    ]
    out_dir = Path(directory)
    out_dir.mkdir(parents=True, exist_ok=True)
    dest = out_dir / archive_name(release_version, target)

    if windows:
        with zipfile.ZipFile(dest, "x") as archive:
            for name, path, mode in entries:
                info = zipfile.ZipInfo(name, date_time=(1980, 1, 1, 0, 0, 0))
                info.compress_type = zipfile.ZIP_DEFLATED
                info.external_attr = (0o100000 | mode) << 16
                with path.open("rb") as source, archive.open(info, "w") as member:
                    shutil.copyfileobj(source, member)
    else:
        with (
            dest.open("xb") as file,
            gzip.GzipFile(filename="", fileobj=file, mode="wb", mtime=0) as zipped,
            tarfile.open(fileobj=zipped, mode="w") as archive,
        ):
            for name, path, mode in entries:
                info = tarfile.TarInfo(name)
                info.mode = mode
                info.mtime = 0
                info.uid = 0
                info.gid = 0
                info.uname = ""
                info.gname = ""
                info.size = path.stat().st_size
                with path.open("rb") as source:
                    archive.addfile(info, source)
    return dest


def expected_assets(release_version: str) -> set[str]:
    assets = {archive_name(release_version, target) for target in TARGETS}
    assets.update(
        {
            f"azbus-{release_version}-src.tar.gz",
            f"azbus-{release_version}-cargo.spdx.json",
            "LICENSE-MIT",
            "LICENSE-APACHE",
        }
    )
    return assets


def check_cargo_inventory(sbom: Path, root: Path | None = None) -> None:
    workspace_root = ROOT if root is None else Path(root)
    document = json.loads(sbom.read_text(encoding="utf-8"))
    if (
        not isinstance(document, dict)
        or document.get("spdxVersion") != "SPDX-2.3"
        or document.get("SPDXID") != "SPDXRef-DOCUMENT"
        or not isinstance(document.get("packages"), list)
    ):
        raise ValueError(f"{sbom.name}: expected an SPDX 2.3 package inventory")

    with (workspace_root / "Cargo.lock").open("rb") as lockfile:
        expected = {
            f"{package['name']}@{package['version']}"
            for package in tomllib.load(lockfile).get("package", [])
            if package.get("source", "").startswith("registry+")
        }

    recorded: set[str] = set()
    for package in document["packages"]:
        if not isinstance(package, dict):
            raise ValueError(f"{sbom.name}: invalid SPDX package")
        references = package.get("externalRefs", [])
        if not isinstance(references, list):
            raise ValueError(f"{sbom.name}: invalid SPDX external references")
        if any(
            isinstance(reference, dict)
            and reference.get("referenceType") == "purl"
            and isinstance(reference.get("referenceLocator"), str)
            and reference["referenceLocator"].startswith("pkg:cargo/")
            for reference in references
        ):
            recorded.add(f"{package.get('name')}@{package.get('versionInfo')}")

    missing = sorted(expected - recorded)
    if missing:
        raise ValueError(
            f"{sbom.name}: missing {len(missing)} locked Cargo packages: {', '.join(missing[:8])}"
        )


def write_checksums(
    release_version: str,
    directory: Path,
    root: Path | None = None,
) -> Path:
    dist_dir = Path(directory)
    expected = expected_assets(release_version)
    actual = {path.name for path in dist_dir.iterdir() if path.is_file()}
    if actual != expected:
        raise ValueError(
            f"release asset mismatch: missing {sorted(expected - actual)}, "
            f"unexpected {sorted(actual - expected)}"
        )

    sbom_name = f"azbus-{release_version}-cargo.spdx.json"
    check_cargo_inventory(dist_dir / sbom_name, root=root)

    checksums_path = dist_dir / "SHA256SUMS"
    with checksums_path.open("x", encoding="ascii", newline="\n") as checksums:
        for name in sorted(expected):
            with (dist_dir / name).open("rb") as file:
                digest = hashlib.file_digest(file, "sha256").hexdigest()
            checksums.write(f"{digest}  {name}\n")
    return checksums_path


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Package and verify Azbus release binaries.")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("version").add_argument("--tag")
    archive = commands.add_parser("archive")
    archive.add_argument("--target", choices=TARGETS, required=True)
    archive.add_argument("--binary", type=Path, required=True)
    archive.add_argument("--output", type=Path, required=True)
    checksums = commands.add_parser("checksums")
    checksums.add_argument("--directory", type=Path, required=True)

    args = parser.parse_args(argv)
    try:
        release_version = version(getattr(args, "tag", None))
        if args.command == "version":
            print(release_version)
        elif args.command == "archive":
            print(make_archive(args.binary, args.target, release_version, args.output))
        elif args.command == "checksums":
            write_checksums(release_version, args.directory)
    except (OSError, ValueError, KeyError) as error:
        parser.exit(1, f"release: {error}\n")


if __name__ == "__main__":
    main()
