#!/usr/bin/env python3
"""Detect whether a GitHub Actions event modifies non-documentation files.

Replaces workflow-level `pull_request.paths-ignore` in `.github/workflows/ci.yml`
so the workflow always runs and emits a required `CI Gate` check while skipping
heavy `Python scripts`, `Lint`, and `Swift tests and lint` jobs on docs-only PRs.

Outputs written to $GITHUB_OUTPUT (or stdout when unset):
  code=true|false
"""

from __future__ import annotations

import os
import pathlib
import re
import subprocess
import sys

IGNORED_PATTERNS: tuple[str, ...] = (
    "docs/**",
    "**/*.md",
)

ZERO_SHA = "0000000000000000000000000000000000000000"


def glob_to_regex(pattern: str) -> re.Pattern[str]:
    """Translate a GitHub Actions path glob into a compiled regular expression."""
    pattern = pattern.lstrip("/")
    parts: list[str] = ["^"]
    idx = 0
    length = len(pattern)
    while idx < length:
        if pattern.startswith("**/", idx):
            parts.append("(?:.*/)?")
            idx += 3
        elif pattern.startswith("/**", idx):
            parts.append("(?:/.*)?")
            idx += 3
        elif pattern.startswith("**", idx):
            parts.append(".*")
            idx += 2
        elif pattern[idx] == "*":
            parts.append("[^/]*")
            idx += 1
        elif pattern[idx] == "?":
            parts.append("[^/]")
            idx += 1
        else:
            parts.append(re.escape(pattern[idx]))
            idx += 1
    parts.append("$")
    return re.compile("".join(parts))


IGNORED_REGEXES: tuple[re.Pattern[str], ...] = tuple(
    glob_to_regex(pattern) for pattern in IGNORED_PATTERNS
)


def is_ignored_path(path: str) -> bool:
    normalized = path.replace("\\", "/").lstrip("./")
    return any(regex.fullmatch(normalized) is not None for regex in IGNORED_REGEXES)


def has_code_changes(changed_files: list[str]) -> bool:
    return any(not is_ignored_path(path) for path in changed_files)


def _git(*args: str, cwd: pathlib.Path | None = None) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", *args],
        cwd=cwd,
        check=False,
        text=True,
        capture_output=True,
    )


def resolve_base_ref(
    event_name: str,
    event_base_sha: str,
    before_sha: str,
    cwd: pathlib.Path | None = None,
) -> str | None:
    if event_name == "pull_request":
        if _git("rev-parse", "-q", "--verify", "HEAD^2^{commit}", cwd=cwd).returncode == 0:
            res = _git("rev-parse", "HEAD^1", cwd=cwd)
            if res.returncode == 0 and res.stdout.strip():
                return res.stdout.strip()
        if event_base_sha and event_base_sha != ZERO_SHA:
            if _git("cat-file", "-e", f"{event_base_sha}^{{commit}}", cwd=cwd).returncode == 0:
                res = _git("merge-base", event_base_sha, "HEAD", cwd=cwd)
                if res.returncode == 0 and res.stdout.strip():
                    return res.stdout.strip()
        return None

    if event_name == "push" and before_sha and before_sha != ZERO_SHA:
        if _git("cat-file", "-e", f"{before_sha}^{{commit}}", cwd=cwd).returncode == 0:
            return before_sha

    return None


def list_changed_files(base_ref: str, cwd: pathlib.Path | None = None) -> list[str] | None:
    res = _git("diff", "--name-only", "--no-renames", "-z", base_ref, "HEAD", cwd=cwd)
    if res.returncode != 0:
        return None
    return [entry for entry in res.stdout.split("\0") if entry]


def detect_changes(
    event_name: str,
    event_base_sha: str = "",
    before_sha: str = "",
    cwd: pathlib.Path | None = None,
) -> tuple[bool, list[str] | None]:
    if event_name != "pull_request":
        return True, None

    base_ref = resolve_base_ref(event_name, event_base_sha, before_sha, cwd=cwd)
    if not base_ref:
        print(
            "::warning::Could not resolve pull request base commit; defaulting code=true.",
            file=sys.stderr,
        )
        return True, None

    changed_files = list_changed_files(base_ref, cwd=cwd)
    if changed_files is None:
        print(
            "::warning::git diff failed; defaulting code=true.",
            file=sys.stderr,
        )
        return True, None

    return has_code_changes(changed_files), changed_files


def write_outputs(outputs: dict[str, bool], github_output: str | None) -> None:
    lines = [f"{key}={'true' if value else 'false'}" for key, value in outputs.items()]
    if github_output:
        with open(github_output, "a", encoding="utf-8") as handle:
            for line in lines:
                handle.write(f"{line}\n")
    for line in lines:
        print(line)


def main() -> int:
    event_name = os.environ.get("EVENT_NAME", "").strip()
    event_base_sha = os.environ.get("EVENT_BASE_SHA", "").strip()
    before_sha = os.environ.get("BEFORE_SHA", "").strip()
    github_output = os.environ.get("GITHUB_OUTPUT")

    code, changed_files = detect_changes(
        event_name=event_name,
        event_base_sha=event_base_sha,
        before_sha=before_sha,
    )
    if changed_files is not None:
        print(f"Evaluated {len(changed_files)} changed file(s) for event '{event_name}'.")
    else:
        print(f"Running full CI checks for event '{event_name or 'unknown'}'.")

    write_outputs({"code": code}, github_output)
    return 0


if __name__ == "__main__":
    sys.exit(main())
