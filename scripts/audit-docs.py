# /// script
# requires-python = ">=3.10"
# dependencies = []
# ///
"""Audit local Markdown links, anchors and architecture decision records.

Adapted from Azuifer's scripts/audit-docs.py at revision 1cfb1c0.
Copyright (c) 2026 Azuifer contributors and Azuniverse contributors.
Licensed under MIT OR Apache-2.0.
Modified for platform-only docs: no storage manifests, counts or wire ledger.
"""

from __future__ import annotations

import argparse
from collections import Counter
import os
from pathlib import Path
import re
import sys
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
    for folder in ("docs", ".github"):
        files.update((root / folder).glob("**/*.md"))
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


def audit(root: Path) -> list[str]:
    root = root.resolve()
    return check_links(root) + check_adrs(root)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=ROOT)
    args = parser.parse_args()
    try:
        errors = audit(args.root)
    except (OSError, UnicodeError, ValueError) as error:
        print(f"docs audit failed: {error}", file=sys.stderr)
        return 1
    if errors:
        print("\n".join(errors), file=sys.stderr)
        return 1
    print("docs ok: local links, anchors and ADR index/status")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
