# /// script
# requires-python = ">=3.11"
# dependencies = []
# ///
"""Extract curated release notes for an exact version from CHANGELOG.md."""

from __future__ import annotations

import argparse
from pathlib import Path
import re
import sys


def extract_notes(changelog: str, version: str) -> str:
    normalized = version.strip().lstrip("v")
    if not normalized:
        raise ValueError("version must be non-empty")

    heading_pattern = re.compile(
        rf"^##\s+(?:\[{re.escape(normalized)}\]|{re.escape(normalized)})(?:\s+-\s+\S.*|\s*)$"
    )
    lines = changelog.splitlines()
    start: int | None = None
    for index, line in enumerate(lines):
        if heading_pattern.match(line):
            start = index + 1
            break

    if start is None:
        raise ValueError(f"CHANGELOG.md has no section for version {normalized}")

    collected: list[str] = []
    for line in lines[start:]:
        if line.startswith("## "):
            break
        collected.append(line)

    body = "\n".join(collected).strip()
    if not body:
        raise ValueError(f"CHANGELOG.md section for version {normalized} is empty")
    return body + "\n"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--version", required=True, help="Release version (with or without leading v)")
    parser.add_argument("--output", type=Path, help="Optional destination path; prints to stdout if omitted")
    args = parser.parse_args()

    try:
        changelog_path = args.root / "CHANGELOG.md"
        notes = extract_notes(changelog_path.read_text(encoding="utf-8"), args.version)
        if args.output is not None:
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_text(notes, encoding="utf-8")
        else:
            sys.stdout.write(notes)
    except (OSError, ValueError) as error:
        print(f"release notes extraction failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
