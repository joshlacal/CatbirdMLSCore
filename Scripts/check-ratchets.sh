#!/usr/bin/env bash
# Shared ratchet runner for both lefthook (`pre-push`) and GitHub Actions CI.
#
# Resolves the comparison base commit (via --base-ref, GitHub Actions event env,
# or `git merge-base origin/main HEAD` / `main`) and runs both:
#   1. Scripts/check-swiftlint-baseline.py
#   2. Scripts/check-swiftformat-excludes.py
#
# Usage:
#   Scripts/check-ratchets.sh [--base-ref <REF>]

set -euo pipefail

EXPLICIT_BASE_REF=""
HAS_EXPLICIT_BASE_REF=0

while [[ $# -gt 0 ]]; do
  case "$1" in
    --base-ref)
      if [[ $# -lt 2 ]]; then
        echo "ERROR: --base-ref requires an argument." >&2
        exit 2
      fi
      EXPLICIT_BASE_REF="$2"
      HAS_EXPLICIT_BASE_REF=1
      shift 2
      ;;
    *)
      echo "Unknown argument: $1" >&2
      exit 2
      ;;
  esac
done

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

ZERO_SHA="0000000000000000000000000000000000000000"
BASE_REF=""

if [[ "$HAS_EXPLICIT_BASE_REF" -eq 1 ]]; then
  BASE_REF="$EXPLICIT_BASE_REF"
elif [[ "${EVENT_NAME:-}" == "pull_request" ]]; then
  if git rev-parse -q --verify 'HEAD^2^{commit}' >/dev/null 2>&1; then
    BASE_REF="$(git rev-parse 'HEAD^1')"
  elif [[ -n "${EVENT_BASE_SHA:-}" ]] && git cat-file -e "${EVENT_BASE_SHA}^{commit}" 2>/dev/null; then
    BASE_REF="$(git merge-base "$EVENT_BASE_SHA" HEAD)"
  else
    echo "Could not resolve pull request base commit for ratchets." >&2
    exit 1
  fi
elif [[ "${EVENT_NAME:-}" == "push" && -n "${BEFORE_SHA:-}" && "${BEFORE_SHA:-}" != "$ZERO_SHA" ]] && git cat-file -e "${BEFORE_SHA}^{commit}" 2>/dev/null; then
  BASE_REF="$BEFORE_SHA"
elif git rev-parse -q --verify 'origin/main^{commit}' >/dev/null 2>&1; then
  BASE_REF="$(git merge-base origin/main HEAD)"
elif git rev-parse -q --verify 'main^{commit}' >/dev/null 2>&1; then
  BASE_REF="$(git merge-base main HEAD)"
fi

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

BASE_BASELINE="$TMP_DIR/base.swiftlint-baseline.json"
BASE_SWIFTFORMAT="$TMP_DIR/base.swiftformat"

if [[ -n "$BASE_REF" ]] && git cat-file -e "${BASE_REF}^{commit}" 2>/dev/null; then
  if git cat-file -e "${BASE_REF}:.swiftlint-baseline.json" 2>/dev/null; then
    git show "${BASE_REF}:.swiftlint-baseline.json" > "$BASE_BASELINE"
  else
    echo "[]" > "$BASE_BASELINE"
  fi
  python3 "$ROOT/Scripts/check-swiftlint-baseline.py" \
    --base "$BASE_BASELINE" \
    --head "$ROOT/.swiftlint-baseline.json"

  if git cat-file -e "${BASE_REF}:.swiftformat" 2>/dev/null; then
    git show "${BASE_REF}:.swiftformat" > "$BASE_SWIFTFORMAT"
  else
    : > "$BASE_SWIFTFORMAT"
  fi
  python3 "$ROOT/Scripts/check-swiftformat-excludes.py" \
    --base "$BASE_SWIFTFORMAT" \
    --head "$ROOT/.swiftformat"
else
  python3 "$ROOT/Scripts/check-swiftlint-baseline.py" \
    --base "$ROOT/.swiftlint-baseline.json" \
    --head "$ROOT/.swiftlint-baseline.json"

  python3 "$ROOT/Scripts/check-swiftformat-excludes.py" \
    --base "$ROOT/.swiftformat" \
    --head "$ROOT/.swiftformat"
fi
