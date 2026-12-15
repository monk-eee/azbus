# /// script
# requires-python = ">=3.11"
# dependencies = []
# ///
"""Check workspace package inputs without invoking Cargo or a registry."""

from __future__ import annotations

import argparse
from pathlib import Path
import stat
import sys
import tomllib

LICENSE = "MIT OR Apache-2.0"
LICENSE_FILES = ("LICENSE-MIT", "LICENSE-APACHE")
DEPENDENCY_TABLES = ("dependencies", "dev-dependencies", "build-dependencies")


def nonempty(value: object) -> bool:
    return isinstance(value, str) and bool(value.strip())


def regular_bytes(path: Path) -> bytes:
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or (
        getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT
    ):
        raise ValueError(f"{path.name} must be a regular file, not a symlink or reparse point")
    return path.read_bytes()


def check_file(path: Path, label: str, expected: bytes | None, errors: list[str]) -> None:
    try:
        content = regular_bytes(path)
    except FileNotFoundError:
        errors.append(f"{label}: missing {path.name}")
    except (OSError, ValueError) as error:
        errors.append(f"{label}: {error}")
    else:
        if expected is not None and content != expected:
            errors.append(f"{label}: {path.name} differs from repository root")
        elif not content.strip():
            errors.append(f"{label}: {path.name} is empty")


def inherited(package: dict, defaults: dict, field: str) -> object:
    value = package.get(field)
    return defaults.get(field) if value == {"workspace": True} else value


def audit(root: Path) -> list[str]:
    errors = []
    workspace = tomllib.loads((root / "Cargo.toml").read_text(encoding="utf-8"))["workspace"]
    defaults = workspace.get("package", {})
    shared_deps = workspace.get("dependencies", {})
    licenses = {name: regular_bytes(root / name) for name in LICENSE_FILES}
    members = workspace["members"]
    if not isinstance(members, list) or not members or not all(nonempty(m) for m in members):
        raise ValueError("Cargo.toml: expected a non-empty workspace.members array of paths")

    for member in members:
        directory = root / member
        try:
            manifest = tomllib.loads((directory / "Cargo.toml").read_text(encoding="utf-8"))
        except (OSError, ValueError) as error:
            errors.append(f"{member}/Cargo.toml: {error}")
            continue
        package = manifest.get("package", {})
        for field in ("description", "repository"):
            if not nonempty(inherited(package, defaults, field)):
                errors.append(f"{member}: package.{field} must be non-empty")
        if inherited(package, defaults, "license") != LICENSE:
            errors.append(f'{member}: package.license must resolve to "{LICENSE}"')

        # Cargo discovers README.md in the crate root when the field is omitted.
        if package.get("readme", "README.md") != "README.md":
            errors.append(f'{member}: package.readme must use the crate-local "README.md"')
        check_file(directory / "README.md", member, None, errors)
        for name, content in licenses.items():
            check_file(directory / name, member, content, errors)

        scopes = [("", manifest)]
        scopes.extend((f"target.{target}.", config) for target, config in manifest.get("target", {}).items())
        for prefix, scope in scopes:
            for kind in DEPENDENCY_TABLES:
                for alias, dependency in scope.get(kind, {}).items():
                    if isinstance(dependency, dict) and dependency.get("workspace") is True:
                        dependency = shared_deps.get(alias)
                    if isinstance(dependency, dict) and "path" in dependency and not nonempty(
                        dependency.get("version")
                    ):
                        errors.append(f"{member}: {prefix}{kind}.{alias} path dependency needs a version")
    return errors


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    args = parser.parse_args()
    try:
        errors = audit(args.root)
    except (OSError, ValueError, KeyError) as error:
        print(f"package audit: {error}", file=sys.stderr)
        return 1
    if errors:
        for error in errors:
            print(error, file=sys.stderr)
        return 1
    print("packages ok: workspace license texts, README files, metadata and path dependency versions")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
