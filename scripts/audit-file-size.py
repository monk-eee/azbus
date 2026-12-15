# /// script
# requires-python = ">=3.10"
# dependencies = []
# ///
"""Report large source files; fail at 2,000 lines, not at the watch band."""

from __future__ import annotations

import argparse
import os
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
WATCH_LINES = 1000
HARD_LINES = 2000
SOURCE_SUFFIXES = {
    ".rs", ".py", ".ts", ".tsx", ".js", ".jsx", ".mjs", ".cjs",
    ".go", ".java", ".cs", ".sh", ".html", ".css",
}
EXCLUDED = {
    ".git", ".venv", "venv", "target", "dist", "node_modules",
    "__pycache__", "__fuzz__", "mutants.out",
}


def source_files(root: Path) -> list[Path]:
    files: list[Path] = []
    for directory, names, filenames in os.walk(root):
        names[:] = sorted(name for name in names if name not in EXCLUDED)
        for name in sorted(filenames):
            path = Path(directory) / name
            if path.suffix in SOURCE_SUFFIXES:
                files.append(path)
    return files


def git(root: Path, *args: str) -> bytes:
    result = subprocess.run(
        ["git", "-C", str(root), "--no-pager", *args],
        capture_output=True,
        check=False,
    )
    if result.returncode:
        detail = result.stderr.decode("utf-8", errors="replace").strip()
        raise ValueError(f"Git baseline command failed: {detail}")
    return result.stdout


def baseline_counts(root: Path, base: str, paths: list[Path]) -> dict[str, int]:
    if base.startswith("-"):
        raise ValueError("base must name a Git commit or ref, not an option")
    commit = git(root, "rev-parse", "--verify", f"{base}^{{commit}}").decode().strip()
    tracked = {
        name.decode("utf-8")
        for name in git(root, "ls-tree", "-r", "--name-only", "-z", commit).split(b"\0")
        if name
    }
    counts: dict[str, int] = {}
    for path in paths:
        relative = path.relative_to(root).as_posix()
        counts[relative] = (
            len(git(root, "show", f"{commit}:{relative}").splitlines())
            if relative in tracked
            else 0
        )
    return counts


def audit(root: Path, base: str | None = None) -> tuple[list[str], list[str]]:
    root = root.resolve()
    if not root.is_dir():
        raise ValueError(f"root is not a directory: {root}")
    large = {
        path: count
        for path in source_files(root)
        if (count := len(path.read_bytes().splitlines())) >= WATCH_LINES
    }
    baseline = baseline_counts(root, base, list(large)) if base else None
    notes: list[str] = []
    errors: list[str] = []
    for path, count in large.items():
        label = path.relative_to(root).as_posix()
        if count >= HARD_LINES:
            errors.append(f"{label}: {count} lines reaches the {HARD_LINES}-line ceiling")
        else:
            notes.append(f"watch: {label}: {count} lines (informational)")
        if baseline is not None and count > baseline[label]:
            notes.append(
                f"growth: {label}: {baseline[label]} -> {count} "
                f"(+{count - baseline[label]} lines; review responsibility)"
            )
    if baseline is None:
        notes.append("growth not evaluated: no Git base supplied; use --base <ref>")
    else:
        notes.append(f"growth compared against {base}")
    return notes, errors


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--base", default=os.environ.get("AUDIT_BASE") or None)
    args = parser.parse_args()
    base = args.base
    if base and set(base) == {"0"}:
        base = None
    try:
        notes, errors = audit(args.root, base)
    except (OSError, UnicodeError, ValueError) as error:
        print(f"file-size audit failed: {error}", file=sys.stderr)
        return 1
    for note in notes:
        print(note)
    if errors:
        print("\n".join(errors), file=sys.stderr)
        return 1
    print(f"source-size ok: no source file reaches {HARD_LINES} lines")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
