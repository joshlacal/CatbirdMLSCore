#!/usr/bin/env bash
# Shared SwiftLint runner for both lefthook and GitHub Actions CI.
#
# Resolves the checksum-pinned SwiftLint binary via Scripts/install-swiftlint.sh
# (cached under .build/release-tools locally or $RUNNER_TEMP in CI) and runs
# either full-repo lint (no args) or file-scoped lint (staged/explicit paths).
#
# Usage:
#   Scripts/run-swiftlint.sh                  # full-repo lint (CI / pre-push)
#   Scripts/run-swiftlint.sh <file1> [...]    # file-scoped lint (pre-commit)

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SWIFTLINT_DIR="$("$ROOT/Scripts/install-swiftlint.sh" --print-dir)"
SWIFTLINT_BIN="$SWIFTLINT_DIR/swiftlint"

cd "$ROOT"

if [[ $# -eq 0 ]]; then
  exec "$SWIFTLINT_BIN" lint --quiet --strict --baseline .swiftlint-baseline.json
else
  exec "$SWIFTLINT_BIN" lint --quiet --strict --force-exclude --baseline .swiftlint-baseline.json -- "$@"
fi
