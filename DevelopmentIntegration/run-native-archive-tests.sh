#!/usr/bin/env bash
# Local developer workflow: build a separate, non-distributable macOS debug host
# (`--cfg catbird_mls_xctest_fixture`) for running the in-process archive fixture
# tests locally. Daily automated CI coverage of the 19 synthetic `did:plc`
# fixture tests is owned by `.github/workflows/nightly-local-ffi.yml`.
set -euo pipefail

if [[ $# -ne 1 || ! -f "$1/CatbirdMLSFFI.h" || ! -f "$1/module.modulemap" ]]; then
  echo 'Usage: run-native-archive-tests.sh <matching macOS FFI Headers directory>' >&2
  exit 2
fi
[[ "$(uname -sm)" == 'Darwin arm64' ]] || { echo 'Requires an Apple Silicon macOS host.' >&2; exit 1; }
: "${CATBIRD_GOLDEN_50_DIR:?Supply the replay-verified corpus from Scripts/qualify-golden-50.sh}"
test -s "$CATBIRD_GOLDEN_50_DIR/.candidate-replay-verified"

headers=$(cd "$1" && pwd)
core=$(cd "$(dirname "$0")/.." && pwd)
native="$core/../catbird-mls"
work=$(mktemp -d "${TMPDIR:-/tmp}/catbird-archive-xctest.XXXXXX")
echo "XCTest fixture workspace: $work"
host="$work/Host"
mkdir -p "$host/Sources"
ln -s "$core/../Petrel" "$work/Petrel"
ln -s "$core/../PetrelCatbird" "$work/PetrelCatbird"
cp "$core/DevelopmentIntegration/NativeArchiveHost/Package.swift" "$host/"
cp -R "$core/Sources/CatbirdMLS" "$core/Sources/CatbirdMLSCore" "$core/Sources/CatbirdMLSCoreMacrosPlugin" "$core/Sources/CatbirdMLSTestSupport" "$host/Sources/"
cp -R "$core/Tests" "$host/"
export CARGO_TARGET_DIR="$work/target"
export MACOSX_DEPLOYMENT_TARGET=15.0
# Keep dev assertions and optimize OpenMLS/ML-KEM for the macOS worker stack.
export CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_DEV_OPT_LEVEL=2
export CMAKE_POLICY_VERSION_MINIMUM="${CMAKE_POLICY_VERSION_MINIMUM:-3.5}"

# Use the machine's coordinator when present. CI hosts can run each build directly.
build() {
  local slot=$1
  shift
  if command -v ctl >/dev/null && [[ -n "${CTL_AGENT:-}" ]]; then
    ctl run --slot "$slot" -- "$@"
  else
    "$@"
  fi
}

(
  cd "$native"
  build cargo cargo rustc --locked --lib --crate-type staticlib -- --cfg catbird_mls_xctest_fixture
)
lib="$CARGO_TARGET_DIR/debug/libcatbird_mls.a"
# A normal or released archive must never satisfy this precondition.
nm -gU "$lib" > "$work/fixture-symbols.txt" 2>/dev/null
grep -q ' _CATBIRD_MLS_XCTEST_FIXTURE_ONLY$' "$work/fixture-symbols.txt"
cp "$lib" "$work/libCatbirdMLSFFI.a"
build xcode xcodebuild -create-xcframework -library "$work/libCatbirdMLSFFI.a" -headers "$headers" \
  -output "$host/CatbirdMLSFFI.xcframework"

# Prepare new encrypted receiver state with the SDK's ordinary enrollment/replay path.
wake="$host/Tests/CatbirdMLSCoreTests/SignedWakeFixture"
(
  cd "$native"
  mkdir "$work/wake"
  CATBIRD_PUSH_FIXTURE_DIR="$work/wake" build cargo cargo test --locked --features labyrinth \
    --test client_live_chat_data_plane export_apple_push_receipt_fixture -- --exact --ignored
)
cp "$work/wake/receiver.db" "$work/wake/wake.json" "$wake/"
PETREL_LOCAL_INTEGRATION=1 build xcode swift test --package-path "$host"
