# /// script
# requires-python = ">=3.11"
# dependencies = []
# ///
"""Render the deterministic Homebrew formula for an Azbus release."""

from __future__ import annotations

import argparse
from pathlib import Path
import re
import tomllib

if __package__:
    from . import release
else:
    import release

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_REPO = "monk-eee/azbus"
SEMVER = release.SEMVER
GITHUB_REPO = re.compile(
    r"[A-Za-z0-9](?:[A-Za-z0-9._-]*[A-Za-z0-9])?/[A-Za-z0-9](?:[A-Za-z0-9._-]*[A-Za-z0-9])?"
)
CHECKSUM_LINE = re.compile(r"^([0-9a-f]{64}) [ *]([^\s*][^\r\n]*)$")
HOMEBREW_TARGETS = (
    ("macos", "arm", "aarch64-apple-darwin"),
    ("macos", "intel", "x86_64-apple-darwin"),
    ("linux", "arm", "aarch64-unknown-linux-gnu"),
    ("linux", "intel", "x86_64-unknown-linux-gnu"),
)


def parse_version(raw: str | None = None, root: Path | None = None) -> str:
    if raw is None:
        return release.version(root=root)
    stripped = raw.strip()
    if stripped.startswith("v"):
        stripped = stripped[1:]
    if not SEMVER.fullmatch(stripped):
        raise ValueError(f"unsupported release version: {raw!r}")
    return stripped


def validate_repo(repository: str) -> str:
    normalized = repository.strip()
    if not GITHUB_REPO.fullmatch(normalized) or ".." in normalized:
        raise ValueError(f"invalid GitHub repository: {repository!r}")
    return normalized


def load_package_metadata(root: Path | None = None) -> tuple[str, str]:
    workspace_root = ROOT if root is None else Path(root)
    with (workspace_root / "Cargo.toml").open("rb") as root_manifest:
        workspace_pkg = tomllib.load(root_manifest)["workspace"]["package"]
    with (workspace_root / "crates" / "azbus" / "Cargo.toml").open("rb") as bin_manifest:
        bin_pkg = tomllib.load(bin_manifest)["package"]

    description = bin_pkg.get("description")
    if description == {"workspace": True}:
        description = workspace_pkg.get("description")
    license_expr = bin_pkg.get("license")
    if license_expr == {"workspace": True}:
        license_expr = workspace_pkg.get("license")

    if not isinstance(description, str) or not description.strip():
        raise ValueError("crates/azbus/Cargo.toml package.description must be a non-empty string")
    if not isinstance(license_expr, str) or not license_expr.strip():
        raise ValueError("Cargo.toml workspace.package.license must be a non-empty string")
    return description.strip(), license_expr.strip()


def ruby_string(value: str) -> str:
    escaped = value.replace("\\", "\\\\").replace('"', '\\"').replace("#{", "\\#{")
    if "\n" in escaped or "\r" in escaped:
        raise ValueError(f"multiline string is not allowed in formula metadata: {value!r}")
    return f'"{escaped}"'


def format_homebrew_license(spdx_expression: str) -> str:
    parts = [part.strip() for part in spdx_expression.split(" OR ")]
    if any(not part for part in parts):
        raise ValueError(f"unsupported SPDX license expression: {spdx_expression!r}")
    if len(parts) == 1:
        if " AND " in parts[0]:
            and_parts = [part.strip() for part in parts[0].split(" AND ")]
            if any(not part for part in and_parts):
                raise ValueError(f"unsupported SPDX license expression: {spdx_expression!r}")
            joined = ", ".join(ruby_string(part) for part in and_parts)
            return f"license all_of: [{joined}]"
        return f"license {ruby_string(parts[0])}"
    if any(" AND " in part for part in parts):
        raise ValueError(f"unsupported mixed SPDX license expression: {spdx_expression!r}")
    joined = ", ".join(ruby_string(part) for part in parts)
    return f"license any_of: [{joined}]"


def parse_checksums(path: Path) -> dict[str, str]:
    entries: dict[str, str] = {}
    for line_no, raw_line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
        if not raw_line.strip():
            continue
        match = CHECKSUM_LINE.fullmatch(raw_line)
        if not match:
            raise ValueError(f"{path.name}:{line_no}: malformed SHA256SUMS entry: {raw_line!r}")
        digest, filename = match.groups()
        if filename in entries:
            raise ValueError(f"{path.name}:{line_no}: duplicate checksum entry for {filename!r}")
        entries[filename] = digest
    if not entries:
        raise ValueError(f"{path.name}: checksum manifest is empty")
    return entries


def render_formula(
    release_version: str,
    checksums: dict[str, str],
    repository: str = DEFAULT_REPO,
    root: Path | None = None,
) -> str:
    ver = parse_version(release_version, root=root)
    repo = validate_repo(repository)
    description, license_expr = load_package_metadata(root=root)
    if len(description) > 80:
        raise ValueError(
            f"Homebrew formula description exceeds 80 characters ({len(description)}): {description!r}"
        )
    license_line = format_homebrew_license(license_expr)

    by_platform: dict[tuple[str, str], tuple[str, str]] = {}
    missing: list[str] = []
    for os_name, arch, target in HOMEBREW_TARGETS:
        asset = release.archive_name(ver, target)
        digest = checksums.get(asset)
        if digest is None:
            missing.append(asset)
            continue
        if not re.fullmatch(r"[0-9a-f]{64}", digest):
            raise ValueError(f"invalid SHA-256 digest for {asset!r}: {digest!r}")
        url = f"https://github.com/{repo}/releases/download/v{ver}/{asset}"
        by_platform[(os_name, arch)] = (url, digest)

    if missing:
        raise ValueError(f"missing required Homebrew checksums: {', '.join(missing)}")

    lines = [
        "class Azbus < Formula",
        f"  desc {ruby_string(description)}",
        f"  homepage {ruby_string(f'https://github.com/{repo}')}",
        f"  {license_line}",
        "",
    ]

    for os_name in ("macos", "linux"):
        lines.append(f"  on_{os_name} do")
        for arch in ("arm", "intel"):
            url, digest = by_platform[(os_name, arch)]
            lines.append(f"    on_{arch} do")
            lines.append(f"      url {ruby_string(url)}")
            lines.append(f"      sha256 {ruby_string(digest)}")
            lines.append("    end")
        lines.append("  end")
        lines.append("")

    lines.extend(
        [
            "  def install",
            '    bin.install "azbus"',
            "  end",
            "",
            "  test do",
            '    assert_match "azbus #{version}", shell_output("#{bin}/azbus --version")',
            "  end",
            "end",
            "",
        ]
    )
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Render the deterministic Homebrew formula for an Azbus release."
    )
    parser.add_argument("--version", help="Release version or tag (e.g. v0.1.0 or 0.1.0).")
    parser.add_argument("--checksums", type=Path, required=True, help="Path to SHA256SUMS.")
    parser.add_argument("--repo", default=DEFAULT_REPO, help="GitHub owner/repo.")
    parser.add_argument("--output", type=Path, help="Output path for azbus.rb.")
    args = parser.parse_args(argv)
    try:
        release_version = parse_version(args.version)
        checksums = parse_checksums(args.checksums)
        formula = render_formula(release_version, checksums, args.repo)
        if args.output is not None:
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_text(formula, encoding="utf-8", newline="\n")
        else:
            print(formula, end="")
    except (OSError, ValueError, KeyError) as error:
        parser.exit(1, f"homebrew: {error}\n")


if __name__ == "__main__":
    main()
