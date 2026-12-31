#!/usr/bin/env python3
"""Validate, verify, or idempotently apply the GitHub branch ruleset for `refs/heads/main`.

By default (no mode flags, or `--dry-run`), this script performs local payload
validation only and never calls GitHub. Pass `--apply` explicitly to check
existing rulesets via `GET /repos/{owner}/{repo}/rulesets` and call `POST`
(create) or `PUT` (update) with `.github/rulesets/main.json`.

Usage:
  python3 Scripts/apply-main-ruleset.py
  python3 Scripts/apply-main-ruleset.py --dry-run
  python3 Scripts/apply-main-ruleset.py --verify
  python3 Scripts/apply-main-ruleset.py --apply
"""

from __future__ import annotations

import argparse
import json
import pathlib
import subprocess
import sys
from typing import Any

ROOT = pathlib.Path(__file__).resolve().parent.parent
DEFAULT_REPO = "joshlacal/CatbirdMLSCore"
DEFAULT_PAYLOAD = ROOT / ".github" / "rulesets" / "main.json"
REQUIRED_RULE_TYPES = frozenset(
    {"deletion", "non_fast_forward", "pull_request", "required_status_checks"}
)


def load_payload(path: pathlib.Path) -> dict[str, Any]:
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError(f"Ruleset payload at {path} must be a JSON object.")
    return data


def validate_payload(payload: dict[str, Any]) -> list[str]:
    errors: list[str] = []
    if not payload.get("name"):
        errors.append("Missing non-empty 'name'.")
    if payload.get("target") != "branch":
        errors.append(f"Expected target='branch', got {payload.get('target')!r}.")
    if payload.get("enforcement") != "active":
        errors.append(
            f"Expected enforcement='active', got {payload.get('enforcement')!r}."
        )
    includes = (
        payload.get("conditions", {})
        .get("ref_name", {})
        .get("include", [])
    )
    if "refs/heads/main" not in includes:
        errors.append("conditions.ref_name.include must contain 'refs/heads/main'.")

    rules = payload.get("rules", [])
    if not isinstance(rules, list):
        errors.append("'rules' must be a list.")
        return errors

    rule_types = {rule.get("type") for rule in rules if isinstance(rule, dict)}
    missing_rules = sorted(REQUIRED_RULE_TYPES - rule_types)
    if missing_rules:
        errors.append(f"Missing required rule type(s): {', '.join(missing_rules)}.")

    status_rules = [
        rule
        for rule in rules
        if isinstance(rule, dict) and rule.get("type") == "required_status_checks"
    ]
    if status_rules:
        checks = status_rules[0].get("parameters", {}).get("required_status_checks", [])
        contexts = [c.get("context") for c in checks if isinstance(c, dict)]
        if "CI Gate" not in contexts:
            errors.append("required_status_checks must include 'CI Gate'.")
        if "gitleaks" not in contexts:
            errors.append("required_status_checks must include 'gitleaks'.")

    return errors


def _run_gh_api(
    endpoint: str,
    *,
    method: str = "GET",
    input_path: pathlib.Path | None = None,
) -> Any:
    cmd = ["gh", "api", "--method", method, endpoint]
    if input_path is not None:
        cmd.extend(["--input", str(input_path)])
    res = subprocess.run(cmd, check=False, text=True, capture_output=True)
    if res.returncode != 0:
        raise RuntimeError(
            f"Command failed ({res.returncode}): {' '.join(cmd)}\n{res.stderr.strip()}"
        )
    return json.loads(res.stdout) if res.stdout.strip() else None


def find_existing_ruleset(
    rulesets: list[dict[str, Any]],
    name: str,
) -> dict[str, Any] | None:
    for item in rulesets:
        if item.get("name") == name and item.get("target") == "branch":
            return item
    return None


def verify_remote_ruleset(
    remote: dict[str, Any],
    expected: dict[str, Any],
) -> list[str]:
    errors: list[str] = []
    if remote.get("name") != expected.get("name"):
        errors.append(
            f"Ruleset name mismatch: remote={remote.get('name')!r}, expected={expected.get('name')!r}."
        )
    if remote.get("target") != "branch":
        errors.append(f"Expected remote target='branch', got {remote.get('target')!r}.")
    if remote.get("enforcement") != "active":
        errors.append(
            f"Expected remote enforcement='active', got {remote.get('enforcement')!r}."
        )
    includes = (
        remote.get("conditions", {})
        .get("ref_name", {})
        .get("include", [])
    )
    if "refs/heads/main" not in includes:
        errors.append(
            f"Remote ruleset does not target 'refs/heads/main' (includes={includes!r})."
        )

    remote_rules = {
        rule.get("type"): rule
        for rule in remote.get("rules", [])
        if isinstance(rule, dict)
    }
    expected_rules = {
        rule.get("type"): rule
        for rule in expected.get("rules", [])
        if isinstance(rule, dict)
    }
    for rule_type in sorted(expected_rules):
        if rule_type not in remote_rules:
            errors.append(f"Remote ruleset is missing rule type {rule_type!r}.")

    if "required_status_checks" in remote_rules and "required_status_checks" in expected_rules:
        expected_contexts = {
            item.get("context")
            for item in expected_rules["required_status_checks"]
            .get("parameters", {})
            .get("required_status_checks", [])
            if isinstance(item, dict)
        }
        remote_contexts = {
            item.get("context")
            for item in remote_rules["required_status_checks"]
            .get("parameters", {})
            .get("required_status_checks", [])
            if isinstance(item, dict)
        }
        missing_contexts = sorted(c for c in expected_contexts - remote_contexts if c)
        if missing_contexts:
            errors.append(
                f"Remote required_status_checks missing context(s): {', '.join(missing_contexts)}."
            )

    return errors


def apply_ruleset(
    repo: str,
    payload_path: pathlib.Path,
    *,
    gh_api=_run_gh_api,
) -> dict[str, Any]:
    payload = load_payload(payload_path)
    errors = validate_payload(payload)
    if errors:
        raise ValueError("Invalid ruleset payload:\n  - " + "\n  - ".join(errors))

    existing_list = gh_api(f"repos/{repo}/rulesets", method="GET") or []
    existing = find_existing_ruleset(existing_list, payload["name"])
    if existing is None:
        print(f"Creating ruleset '{payload['name']}' on {repo}...")
        result = gh_api(
            f"repos/{repo}/rulesets",
            method="POST",
            input_path=payload_path,
        )
    else:
        ruleset_id = existing["id"]
        print(f"Updating existing ruleset '{payload['name']}' (id={ruleset_id}) on {repo}...")
        result = gh_api(
            f"repos/{repo}/rulesets/{ruleset_id}",
            method="PUT",
            input_path=payload_path,
        )

    ruleset_id = result["id"]
    remote = gh_api(f"repos/{repo}/rulesets/{ruleset_id}", method="GET")
    verify_errors = verify_remote_ruleset(remote, payload)
    if verify_errors:
        raise RuntimeError(
            "Applied ruleset failed verification:\n  - " + "\n  - ".join(verify_errors)
        )
    print(f"Verified active ruleset '{remote['name']}' (id={ruleset_id}) on {repo}.")
    return remote


def verify_ruleset(
    repo: str,
    payload_path: pathlib.Path,
    *,
    gh_api=_run_gh_api,
) -> dict[str, Any]:
    payload = load_payload(payload_path)
    errors = validate_payload(payload)
    if errors:
        raise ValueError("Invalid ruleset payload:\n  - " + "\n  - ".join(errors))

    existing_list = gh_api(f"repos/{repo}/rulesets", method="GET") or []
    existing = find_existing_ruleset(existing_list, payload["name"])
    if existing is None:
        raise RuntimeError(
            f"No branch ruleset named '{payload['name']}' found on {repo}."
        )

    remote = gh_api(f"repos/{repo}/rulesets/{existing['id']}", method="GET")
    verify_errors = verify_remote_ruleset(remote, payload)
    if verify_errors:
        raise RuntimeError(
            "Ruleset verification failed:\n  - " + "\n  - ".join(verify_errors)
        )
    print(
        f"Verified active ruleset '{remote['name']}' (id={remote['id']}) on {repo}."
    )
    return remote


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Validate, verify, or idempotently apply the main branch GitHub ruleset. "
            "Defaults to local payload validation only."
        )
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--apply",
        action="store_true",
        help="Explicitly create or update the ruleset via GitHub API and verify it.",
    )
    mode.add_argument(
        "--verify",
        action="store_true",
        help="Verify the active remote ruleset matches the checked-in payload.",
    )
    mode.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate the checked-in payload locally without calling GitHub (default).",
    )
    parser.add_argument(
        "--repo",
        default=DEFAULT_REPO,
        help=f"GitHub repository in owner/repo format (default: {DEFAULT_REPO}).",
    )
    parser.add_argument(
        "--payload",
        type=pathlib.Path,
        default=DEFAULT_PAYLOAD,
        help=f"Path to ruleset JSON payload (default: {DEFAULT_PAYLOAD}).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(sys.argv[1:] if argv is None else argv)
    try:
        if args.apply:
            apply_ruleset(args.repo, args.payload)
            return 0

        if args.verify:
            verify_ruleset(args.repo, args.payload)
            return 0

        payload = load_payload(args.payload)
        errors = validate_payload(payload)
        if errors:
            raise ValueError(
                "Invalid ruleset payload:\n  - " + "\n  - ".join(errors)
            )
        print(f"Payload {args.payload} is valid for {args.repo}.")
        print(
            f"No remote changes made. Pass --apply to write to {args.repo} "
            f"(or run: gh api --method POST repos/{args.repo}/rulesets --input {args.payload})."
        )
        return 0
    except Exception as exc:  # noqa: BLE001
        print(f"Error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
