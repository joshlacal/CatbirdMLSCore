#!/usr/bin/env python3
"""Enforce a monotonic (zero-growth) ratchet on `.swiftformat` `--exclude` entries.

Compares the set of `--exclude` paths in a base `.swiftformat` file against a
head `.swiftformat` file. Exits non-zero if any new exclusion entry is added.
Removing exclusions is always allowed so grandfathered files can be shrunk down
incrementally.

Uses only the Python 3 standard library so it runs on Linux and macOS runners
without third-party packages.

Usage:
  Scripts/check-swiftformat-excludes.py --base BASE.swiftformat --head HEAD.swiftformat
"""

from __future__ import annotations

import argparse
import dataclasses
import pathlib
import sys
from typing import Iterable


@dataclasses.dataclass(frozen=True)
class ComparisonResult:
    base_total: int
    head_total: int
    added: tuple[str, ...]
    removed: tuple[str, ...]

    @property
    def passed(self) -> bool:
        return not self.added

    @property
    def net_delta(self) -> int:
        return self.head_total - self.base_total


def _normalize_entry(raw_entry: str) -> str:
    cleaned = raw_entry.strip().strip('"').strip("'")
    while cleaned.startswith("./"):
        cleaned = cleaned[2:]
    while len(cleaned) > 1 and cleaned.endswith("/"):
        cleaned = cleaned[:-1]
    return cleaned


def load_swiftformat_excludes(path: pathlib.Path) -> set[str]:
    """Parse all `--exclude` entries from a `.swiftformat` configuration file."""
    try:
        raw_text = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise ValueError(f"Failed to read SwiftFormat config '{path}': {exc}") from exc

    excludes: set[str] = set()
    for line_no, raw_line in enumerate(raw_text.splitlines(), start=1):
        stripped = raw_line.strip()
        if not stripped or stripped.startswith("#"):
            continue

        value: str | None = None
        if stripped == "--exclude":
            raise ValueError(
                f"Invalid `--exclude` directive at '{path}:{line_no}': missing excluded paths."
            )
        if stripped.startswith("--exclude="):
            value = stripped[len("--exclude=") :]
        elif stripped.startswith("--exclude") and stripped[len("--exclude")].isspace():
            value = stripped[len("--exclude") :].strip()

        if value is None:
            continue

        # Strip inline comment if preceded by whitespace.
        for idx, ch in enumerate(value):
            if ch == "#" and (idx == 0 or value[idx - 1].isspace()):
                value = value[:idx].strip()
                break

        for part in value.split(","):
            normalized = _normalize_entry(part)
            if normalized:
                excludes.add(normalized)

    return excludes


def compare_excludes(
    base_excludes: set[str],
    head_excludes: set[str],
) -> ComparisonResult:
    """Compare base and head `.swiftformat` `--exclude` sets."""
    added = tuple(sorted(head_excludes - base_excludes))
    removed = tuple(sorted(base_excludes - head_excludes))
    return ComparisonResult(
        base_total=len(base_excludes),
        head_total=len(head_excludes),
        added=added,
        removed=removed,
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Check that `.swiftformat` `--exclude` entries did not grow compared "
            "to a base `.swiftformat` file."
        )
    )
    parser.add_argument(
        "--base",
        required=True,
        type=pathlib.Path,
        help="Path to the base `.swiftformat` file.",
    )
    parser.add_argument(
        "--head",
        required=True,
        type=pathlib.Path,
        help="Path to the head `.swiftformat` file.",
    )
    return parser


def main(argv: Iterable[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)

    try:
        base_excludes = load_swiftformat_excludes(args.base)
        head_excludes = load_swiftformat_excludes(args.head)
    except ValueError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2

    result = compare_excludes(base_excludes, head_excludes)

    if not result.passed:
        print(
            f"SwiftFormat exclude ratchet failed: {len(result.added)} "
            f"new --exclude entry(ies) added "
            f"(base total: {result.base_total}, head total: {result.head_total}, "
            f"net: {result.net_delta:+d}).",
            file=sys.stderr,
        )
        for entry in result.added:
            print(f"  + {entry}", file=sys.stderr)
        print(
            "Format the Swift file(s) with `Scripts/run-swiftformat.sh --fix <file>` "
            "instead of adding new entries to `.swiftformat` `--exclude`.",
            file=sys.stderr,
        )
        return 1

    if result.removed:
        print(
            f"SwiftFormat exclude ratchet passed: reduced by {len(result.removed)} "
            f"entry(ies) ({result.base_total} -> {result.head_total})."
        )
    else:
        print(
            f"SwiftFormat exclude ratchet passed: unchanged "
            f"({result.head_total} total entries)."
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
