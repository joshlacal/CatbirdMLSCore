#!/usr/bin/env bash
# Prepare a fresh synthetic receiver without modifying the native trust cache.
set -euo pipefail
core="$(cd "$(dirname "$0")/.." && pwd)"
native="$(cd "${1:-$core/../catbird-mls}" && pwd)"
output="$core/Tests/CatbirdMLSCoreTests/SignedWakeFixture"
work="$(mktemp -d "${TMPDIR:-/tmp}/catbird-signed-wake.XXXXXX")"
trap 'rm -rf "$work"' EXIT
(
  cd "$native"
  CATBIRD_PUSH_FIXTURE_DIR="$work" cargo test --locked --features labyrinth \
    --test client_live_chat_data_plane export_apple_push_receipt_fixture -- --exact --ignored
)
for file in receiver.db wake.json; do
  test -s "$work/$file"
done
mkdir -p "$output"
cp "$work/receiver.db" "$output/receiver.db"
cp "$work/wake.json" "$output/wake.json"
