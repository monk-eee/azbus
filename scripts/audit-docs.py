# /// script
# requires-python = ">=3.11"
# dependencies = []
# ///
"""Audit local Markdown links, anchors, ADRs, versions and conformance counts.

Adapted from Azuifer's scripts/audit-docs.py at revision 1cfb1c0.
Copyright (c) 2026 Azuifer contributors and Azuniverse contributors.
Licensed under MIT OR Apache-2.0.

Every check is offline. Versions come from Cargo.toml and CHANGELOG.md, counts
from the conformance manifest and the archived differential report.
"""

from __future__ import annotations

import argparse
from collections import Counter
import json
import os
from pathlib import Path
import re
import sys
import tomllib
from urllib.parse import unquote, urlsplit

ROOT = Path(__file__).resolve().parents[1]
FENCE_RE = re.compile(r"^\s*(`{3,}|~{3,})")
CODE_SPAN_RE = re.compile(r"`[^`\n]*`")
INLINE_LINK_RE = re.compile(r'\]\(\s*(<[^>\n]+>|[^)\s]+)(?:\s+"[^"]*")?\s*\)')
REFERENCE_LINK_RE = re.compile(r"^\s{0,3}\[[^\]\n]+\]:\s+(<[^>\n]+>|\S+)")
HEADING_RE = re.compile(r"^\s{0,3}(#{1,6})\s+(.*?)\s*#*\s*$")
ADR_FILE_RE = re.compile(r"^\d{4}-.+\.md$")
ADR_ROW_RE = re.compile(
    r"^\|\s*\[.*\]\((?P<target>[^)\s]+)\)\s*\|\s*(?P<status>.*?)\s*\|\s*$"
)
ADR_STATUS_RE = re.compile(r"^- \*\*Status:\*\*[ \t]*(?P<status>.*?)[ \t]*$", re.M)
ADR_STATUS_VALUE_RE = re.compile(
    r"^(?:Proposed|Accepted|Rejected|Deprecated|Superseded by ADR-\d{4})$"
)
ADR_SUPERSEDED_RE = re.compile(r"^Superseded by ADR-(?P<number>\d{4})$")


def read_text(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def markdown_files(root: Path) -> list[Path]:
    files = set(root.glob("*.md"))
    for folder in ("docs", ".github", "crates", "tests"):
        files.update(
            path
            for path in (root / folder).glob("**/*.md")
            if "target" not in path.relative_to(root).parts
        )
    return sorted(files)


def prose_lines(text: str) -> list[tuple[int, str]]:
    lines: list[tuple[int, str]] = []
    fence = ""
    for number, line in enumerate(text.splitlines(), start=1):
        match = FENCE_RE.match(line)
        if match:
            marker = match.group(1)
            if not fence:
                fence = marker
            elif marker[0] == fence[0] and len(marker) >= len(fence):
                fence = ""
            continue
        if not fence:
            lines.append((number, line))
    return lines


def anchors(text: str) -> set[str]:
    seen: dict[str, int] = {}
    found: set[str] = set()
    for _, line in prose_lines(text):
        match = HEADING_RE.match(line)
        if not match:
            continue
        heading = re.sub(r"!?\[([^\]]*)\]\([^)]*\)", r"\1", match.group(2))
        heading = re.sub(r"[`*_~]", "", heading).strip().lower()
        slug = re.sub(r"[^\w\- ]", "", heading).replace(" ", "-")
        count = seen.get(slug, 0)
        anchor = slug if count == 0 else f"{slug}-{count}"
        while anchor in found:
            count += 1
            anchor = f"{slug}-{count}"
        seen[slug] = count + 1
        found.add(anchor)
    return found


def link_targets(text: str) -> list[tuple[int, str]]:
    targets: list[tuple[int, str]] = []
    for number, line in prose_lines(text):
        stripped = CODE_SPAN_RE.sub("", line)
        found = [match.group(1) for match in INLINE_LINK_RE.finditer(stripped)]
        reference = REFERENCE_LINK_RE.match(stripped)
        if reference:
            found.append(reference.group(1))
        targets.extend((number, target.strip("<>")) for target in found)
    return targets


def exists_exact(root: Path, path: Path) -> bool:
    try:
        relative = path.relative_to(root)
    except ValueError:
        return False
    current = root
    for part in relative.parts:
        if not current.is_dir() or part not in {child.name for child in current.iterdir()}:
            return False
        current = current / part
    return True


def check_links(root: Path) -> list[str]:
    errors: list[str] = []
    anchor_cache: dict[Path, set[str]] = {}
    for source in markdown_files(root):
        label = source.relative_to(root).as_posix()
        for number, target in link_targets(read_text(source)):
            parsed = urlsplit(target)
            if parsed.scheme or parsed.netloc:
                continue
            raw_path = unquote(parsed.path)
            base = root if raw_path.startswith("/") else source.parent
            normalized = (
                Path(os.path.normpath(base / raw_path.lstrip("/")))
                if raw_path
                else source
            )
            if not exists_exact(root, normalized):
                errors.append(f"{label}:{number}: broken link {target}")
                continue
            if parsed.fragment and normalized.suffix == ".md" and normalized.is_file():
                if normalized not in anchor_cache:
                    anchor_cache[normalized] = anchors(read_text(normalized))
                if unquote(parsed.fragment).lower() not in anchor_cache[normalized]:
                    errors.append(f"{label}:{number}: missing anchor {target}")
    return errors


def check_adrs(root: Path) -> list[str]:
    folder = root / "docs" / "adr.d"
    index = folder / "README.md"
    if not index.is_file():
        return ["docs/adr.d/README.md: missing ADR index"]
    records = [path for path in sorted(folder.glob("*.md")) if ADR_FILE_RE.match(path.name)]
    rows: dict[str, list[str]] = {}
    for line in read_text(index).splitlines():
        match = ADR_ROW_RE.match(line)
        if match:
            name = Path(unquote(match["target"].partition("#")[0])).name
            rows.setdefault(name, []).append(match["status"])
    errors: list[str] = []
    numbers = Counter(int(path.name[:4]) for path in records)
    for number, count in sorted(numbers.items()):
        if count > 1:
            errors.append(f"docs/adr.d: duplicate ADR number {number:04d}")
    for number in range(1, max(numbers, default=0) + 1):
        if number not in numbers:
            errors.append(f"docs/adr.d: ADR number {number:04d} is missing")
    for record in records:
        label = record.relative_to(root).as_posix()
        if record.name not in rows:
            errors.append(f"{label}: not indexed with a status")
        elif len(rows[record.name]) != 1:
            errors.append(f"{label}: duplicate index rows")
        statuses = ADR_STATUS_RE.findall(read_text(record))
        if len(statuses) != 1:
            errors.append(f"{label}: expected exactly one '- **Status:**' line")
            continue
        status = statuses[0]
        if not ADR_STATUS_VALUE_RE.fullmatch(status):
            errors.append(f"{label}: unknown status '{status}'")
        superseded = ADR_SUPERSEDED_RE.fullmatch(status)
        if superseded:
            number = int(superseded["number"])
            if number not in numbers or number == int(record.name[:4]):
                errors.append(f"{label}: invalid superseding ADR-{number:04d}")
        if record.name in rows and rows[record.name] != [status]:
            errors.append(f"{label}: index status does not match '{status}'")
    return errors


VERSION = r"(\d+\.\d+\.\d+)"
RELEASE_PIN_RES = (
    re.compile(r"github\.com/monk-eee/azbus/releases/(?:tag|download)/v" + VERSION),
    re.compile(r"\bazbus-" + VERSION + r"-[a-z0-9_]+-"),
    re.compile(r"ghcr\.io/monk-eee/azbus:" + VERSION),
)
PLATFORM_PIN_RE = re.compile(r"azuniverse-(\*|[a-z]+)`?\s*\(?`?\s*=\s*" + VERSION)
CHANGELOG_RELEASE_RE = re.compile(r"^## \[" + VERSION + r"\]", re.M)
CONFORMANCE_STATES = ("exact", "compatible", "known-difference", "unsupported")
CONFORMANCE_CLAIM_RE = re.compile(
    r"rates (\d+) operations: (\d+) `exact`, (\d+) `compatible`, "
    r"(\d+) `known-difference` and (\d+) `unsupported`"
)
DIFFERENTIAL_CLAIM_RE = re.compile(r"\*\*(\d+)/(\d+) `exact`, (\d+) mismatch\*\*")


def parse_version(text: str) -> tuple[int, ...]:
    return tuple(int(part) for part in text.split("."))


def versioned_docs(root: Path) -> list[Path]:
    """Current-state docs: history (CHANGELOG, ADRs) keeps the versions of its time."""
    return [
        path
        for path in markdown_files(root)
        if path.name != "CHANGELOG.md"
        and not path.relative_to(root).as_posix().startswith("docs/adr.d/")
    ]


def check_versions(root: Path) -> list[str]:
    manifest_path = root / "Cargo.toml"
    if not manifest_path.is_file():
        return []
    manifest = tomllib.loads(read_text(manifest_path))
    workspace = manifest.get("workspace", {})
    package_version = workspace.get("package", {}).get("version")
    if not isinstance(package_version, str):
        return ["Cargo.toml: no [workspace.package] version"]
    errors: list[str] = []
    pins: dict[str, str] = {}
    for name, spec in workspace.get("dependencies", {}).items():
        if not name.startswith("azuniverse-"):
            continue
        requirement = spec.get("version") if isinstance(spec, dict) else spec
        exact = re.fullmatch("=" + VERSION, requirement) if isinstance(requirement, str) else None
        if exact:
            pins[name.removeprefix("azuniverse-")] = exact.group(1)
        else:
            errors.append(f"Cargo.toml: {name} must pin an exact release (e.g. =X.Y.Z)")
    changelog = root / "CHANGELOG.md"
    released = CHANGELOG_RELEASE_RE.findall(read_text(changelog)) if changelog.is_file() else []
    # A release is tagged after its CHANGELOG section merges, so docs may lag by one release.
    allowed = released[:2]
    seen: dict[str, str] = {}
    for source in versioned_docs(root):
        label = source.relative_to(root).as_posix()
        for number, line in enumerate(read_text(source).splitlines(), start=1):
            for pattern in RELEASE_PIN_RES:
                for match in pattern.finditer(line):
                    version = match.group(1)
                    seen.setdefault(version, f"{label}:{number}")
                    if version not in allowed:
                        errors.append(
                            f"{label}:{number}: pins Azbus {version}, but CHANGELOG.md's "
                            f"newest releases are {', '.join(allowed) or 'none'}"
                        )
                    elif parse_version(version) > parse_version(package_version):
                        errors.append(
                            f"{label}:{number}: pins Azbus {version}, newer than Cargo.toml's {package_version}"
                        )
            for match in PLATFORM_PIN_RE.finditer(line):
                crate, version = match.groups()
                expected = set(pins.values()) if crate == "*" else {pins.get(crate, "")}
                if expected != {version}:
                    stated = ", ".join(sorted(v for v in expected if v)) or "no pin"
                    errors.append(
                        f"{label}:{number}: says azuniverse-{crate} ={version}, "
                        f"but Cargo.toml pins {stated}"
                    )
    if len(seen) > 1:
        where = "; ".join(f"{version} at {place}" for version, place in sorted(seen.items()))
        errors.append(f"docs pin more than one Azbus release: {where}")
    return errors


def check_conformance_counts(root: Path) -> list[str]:
    manifest_path = root / "crates" / "azbus" / "conformance" / "servicebus.json"
    if not manifest_path.is_file():
        return []
    errors: list[str] = []
    states = Counter(entry["state"] for entry in json.loads(read_text(manifest_path))["operations"])
    unknown = set(states) - set(CONFORMANCE_STATES)
    if unknown:
        errors.append(f"crates/azbus/conformance/servicebus.json: unknown states {sorted(unknown)}")
    expected = (sum(states.values()), *(states.get(state, 0) for state in CONFORMANCE_STATES))
    readme = read_text(root / "README.md") if (root / "README.md").is_file() else ""
    match = CONFORMANCE_CLAIM_RE.search(readme)
    if not match:
        errors.append("README.md: no longer states the conformance counts; restore the claim")
    elif tuple(int(group) for group in match.groups()) != expected:
        errors.append(
            f"README.md: conformance counts say {match.group(0)!r}, but the manifest records "
            f"{expected[0]} operations ({', '.join(f'{n} {s}' for s, n in zip(CONFORMANCE_STATES, expected[1:]))})"
        )
    report_path = root / "tests" / "differential" / "evidence" / "differential-report.json"
    readme_path = root / "tests" / "differential" / "README.md"
    if report_path.is_file() and readme_path.is_file():
        summary = json.loads(read_text(report_path))["summary"]
        claim = DIFFERENTIAL_CLAIM_RE.search(read_text(readme_path))
        recorded = (summary["exact"], summary["total"], summary["mismatch"])
        if not claim or tuple(int(group) for group in claim.groups()) != recorded:
            errors.append(
                "tests/differential/README.md: differential summary does not match "
                f"evidence/differential-report.json ({recorded[0]}/{recorded[1]} exact, {recorded[2]} mismatch)"
            )
    return errors


def audit(root: Path) -> list[str]:
    root = root.resolve()
    return (
        check_links(root)
        + check_adrs(root)
        + check_versions(root)
        + check_conformance_counts(root)
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=ROOT)
    args = parser.parse_args()
    try:
        errors = audit(args.root)
    except (OSError, UnicodeError, ValueError, KeyError, TypeError) as error:
        print(f"docs audit failed: {error}", file=sys.stderr)
        return 1
    if errors:
        print("\n".join(errors), file=sys.stderr)
        return 1
    print("docs ok: local links, anchors, ADR index/status, versions and conformance counts")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
