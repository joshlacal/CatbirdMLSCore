#!/usr/bin/env bash
# Build and verify a CatbirdMLSFFI release candidate on this Mac, with the same
# checks as .github/workflows/build-ffi.yml, without waiting for GitHub runners.
#
# Every input is fetched at its exact commit into fresh Git-only clones under a
# work directory outside any jj checkout, laid out like the release workflow.
# The output (CatbirdMLSFFI.xcframework.zip, its checksum and release-support/)
# is a qualified local candidate whose provenance names a local run ID. After its
# details are pinned in Scripts/ffi-release-inputs.json and the release PR is open,
# Scripts/publish-local-ffi.py checks and publishes it. A candidate built with
# --skip-swift-tests cannot be published.
#
# Run it in the cargo build slot:
#   ctl run --slot cargo -- Scripts/local-ffi-release.sh \
#     --release-tag v1.5.52 --core-ref <sha> --catbird-mls-ref <sha> \
#     --catbird-atproto-ref <sha> --labyrinth-ref <sha> \
#     --petrel-ref <sha> --petrel-catbird-ref <sha> [--petrel-rust-ref <sha>]
#
# Options:
#   --workdir DIR        default ~/Library/Caches/CatbirdMLSFFI-release/<tag>
#   --skip-swift-tests   skip the PetrelCatbird and CatbirdMLSCore Swift test suites
#   --reuse-target DIR   seed native-inputs/catbird-mls/target from an earlier work dir
set -euo pipefail

usage() { sed -n '2,/^set -euo/p' "$0" | sed -e 's/^# \{0,1\}//' -e '$d'; exit "${1:-0}"; }

release_tag="" core_ref="" mls_ref="" atproto_ref="" labyrinth_ref=""
petrel_ref="" petrel_catbird_ref="" petrel_rust_ref="" workdir="" reuse_target=""
skip_swift_tests=0
while [[ $# -gt 0 ]]; do
  case "$1" in
    --release-tag) release_tag="$2"; shift 2 ;;
    --core-ref) core_ref="$2"; shift 2 ;;
    --catbird-mls-ref) mls_ref="$2"; shift 2 ;;
    --catbird-atproto-ref) atproto_ref="$2"; shift 2 ;;
    --labyrinth-ref) labyrinth_ref="$2"; shift 2 ;;
    --petrel-ref) petrel_ref="$2"; shift 2 ;;
    --petrel-catbird-ref) petrel_catbird_ref="$2"; shift 2 ;;
    --petrel-rust-ref) petrel_rust_ref="$2"; shift 2 ;;
    --workdir) workdir="$2"; shift 2 ;;
    --reuse-target) reuse_target="$2"; shift 2 ;;
    --skip-swift-tests) skip_swift_tests=1; shift ;;
    -h|--help) usage 0 ;;
    *) echo "local-ffi-release.sh: unknown argument $1" >&2; usage 2 ;;
  esac
done
for pair in release_tag core_ref mls_ref atproto_ref labyrinth_ref petrel_ref petrel_catbird_ref; do
  [[ -n "${!pair}" ]] || { echo "local-ffi-release.sh: missing --${pair//_/-}" >&2; usage 2; }
done

script_dir="$(CDPATH="" cd -- "$(dirname "$0")" && pwd)"

# Same build environment as build-ffi.yml.
export PYTHONDONTWRITEBYTECODE=1
export ASSET_NAME=CatbirdMLSFFI.xcframework.zip
export CMAKE_POLICY_VERSION_MINIMUM=3.5
export IPHONEOS_DEPLOYMENT_TARGET=18.0
export MACOSX_DEPLOYMENT_TARGET=15.0
export OPUS_NO_PKG_CONFIG=1
export RUSTUP_TOOLCHAIN=1.97.1
export CARGO_NET_GIT_FETCH_WITH_CLI=true
export CARGO_NET_RETRY=10
export CATBIRD_MLS_FEATURES=labyrinth
export RELEASE_TAG="$release_tag"
export CATBIRD_MLS_REF="$mls_ref" CATBIRD_ATPROTO_REF="$atproto_ref" LABYRINTH_REF="$labyrinth_ref"
export PETREL_REF="$petrel_ref" PETREL_CATBIRD_REF="$petrel_catbird_ref"
export PETREL_RUST_REF="${petrel_rust_ref:-$petrel_ref}" PETREL_CATBIRD_RUST_REF="$petrel_catbird_ref"
export CATBIRD_MLS_NATIVE_DIR=../native-inputs/catbird-mls
# workflow_run_identity() records these; the local run ID marks the output as unpublishable.
GITHUB_RUN_ID="local-$(date -u +%Y%m%dT%H%M%SZ)"
export GITHUB_SHA="$core_ref" GITHUB_RUN_ID GITHUB_RUN_ATTEMPT=1

# Refuse split Swift and native SDK pairs before fetching anything.
python3 "$script_dir/ffi-release.py" check-paired-inputs

# Use the pinned toolchain even when ~/.cargo/bin holds plain symlinks rather than rustup proxies.
if command -v rustup >/dev/null 2>&1; then
  rustup toolchain install "$RUSTUP_TOOLCHAIN" --profile minimal >/dev/null
  PATH="$(dirname "$(rustup which --toolchain "$RUSTUP_TOOLCHAIN" cargo)"):$PATH"
  export PATH
fi
rustc --version | grep -q "^rustc $RUSTUP_TOOLCHAIN " || {
  echo "local-ffi-release.sh: rustc is $(rustc --version), not $RUSTUP_TOOLCHAIN" >&2
  exit 1
}

workdir="${workdir:-$HOME/Library/Caches/CatbirdMLSFFI-release/$release_tag}"
if [[ -e "$workdir" ]]; then
  echo "local-ffi-release.sh: $workdir already exists; pass a new --workdir (or move the old one aside)" >&2
  exit 1
fi
mkdir -p "$workdir/native-inputs"
workdir="$(CDPATH="" cd -- "$workdir" && pwd)"
log="$workdir/local-ffi-release.log"
exec > >(tee -a "$log") 2>&1
echo "Work directory: $workdir"

fetch() {
  local repo="$1" ref="$2" path="$3"
  [[ "$ref" =~ ^[0-9a-f]{40}$ ]] || { echo "$repo ref must be a full commit SHA: $ref" >&2; exit 1; }
  git init -q "$path"
  git -C "$path" fetch -q --depth 1 "https://github.com/joshlacal/$repo.git" "$ref"
  git -C "$path" -c advice.detachedHead=false checkout -q --detach FETCH_HEAD
  [[ "$(git -C "$path" rev-parse HEAD)" == "$ref" ]]
  echo "Fetched $repo@$ref -> ${path#"$workdir"/}"
}
# The binding shard needs the SwiftFormat release that formatted the committed
# bindings (same pin and checksum as build-ffi.yml).
swiftformat_version=0.64.0
swiftformat_sha256=95ea62625d0b898a7af870293311ae6f09e4a3147ecd900593687e4b9ab2fd98
if [[ "$(swiftformat --version 2>/dev/null || true)" != "$swiftformat_version" ]]; then
  tools="$workdir/tools/swiftformat-$swiftformat_version"
  mkdir -p "$tools"
  curl -fsSL --retry 5 -o "$tools/swiftformat.zip" \
    "https://github.com/nicklockwood/SwiftFormat/releases/download/$swiftformat_version/swiftformat.zip"
  echo "$swiftformat_sha256  $tools/swiftformat.zip" | shasum -a 256 -c -
  unzip -q -o "$tools/swiftformat.zip" -d "$tools"
  chmod +x "$tools/swiftformat"
  PATH="$tools:$PATH"
  export PATH
fi
[[ "$(swiftformat --version)" == "$swiftformat_version" ]]

fetch CatbirdMLSCore "$core_ref" "$workdir/CatbirdMLSCore"
fetch Petrel "$petrel_ref" "$workdir/Petrel"
fetch PetrelCatbird "$petrel_catbird_ref" "$workdir/PetrelCatbird"
fetch catbird-mls "$mls_ref" "$workdir/native-inputs/catbird-mls"
fetch catbird-atproto "$atproto_ref" "$workdir/native-inputs/catbird-atproto"
fetch labyrinth "$labyrinth_ref" "$workdir/native-inputs/labyrinth"
fetch Petrel "$PETREL_RUST_REF" "$workdir/native-inputs/Petrel"
fetch PetrelCatbird "$PETREL_CATBIRD_RUST_REF" "$workdir/native-inputs/PetrelCatbird"

if [[ -n "$reuse_target" ]]; then
  echo "Seeding the Cargo target directory from $reuse_target"
  cp -c -R "$reuse_target" "$workdir/native-inputs/catbird-mls/target" 2>/dev/null \
    || cp -R "$reuse_target" "$workdir/native-inputs/catbird-mls/target"
fi

core="$workdir/CatbirdMLSCore"
cd "$core"
xcodebuild -version
started=$SECONDS
step() { echo; echo "==> $* ($(( (SECONDS - started) / 60 )) min elapsed)"; }

step "Preflight immutable inputs and package pins"
python3 -m unittest discover -s Scripts/tests -p 'test_ffi*.py'
python3 Scripts/ffi-release.py preflight

if [[ "$skip_swift_tests" -eq 0 ]]; then
  step "Test the Swift SDK overlay"
  (cd "$workdir/PetrelCatbird" && swift test)
fi

step "Build and package every slice in one target directory"
Scripts/build-ffi-slices.sh --output "$workdir/ffi-slices"

step "Assemble and verify the XCFramework"
python3 Scripts/ffi-release.py assemble --slices-dir "$workdir/ffi-slices"
python3 Scripts/ffi-release.py verify

step "Verify the Swift package against the new local binary"
cp Package.swift release-support/Package.swift.committed
python3 Scripts/ffi-release.py local-manifest
set +e
(
  set -e
  swift build
  if [[ "$skip_swift_tests" -eq 0 ]]; then
    Scripts/generate-signed-wake-fixture.sh "$CATBIRD_MLS_NATIVE_DIR"
    CATBIRD_MLS_LOCAL_INTEGRATION=1 CATBIRD_REQUIRE_SIGNED_WAKE_FIXTURE=1 \
      Scripts/ci-swift-test.sh "$workdir/swift-test.log"
  fi
)
status=$?
set -e
cp release-support/Package.swift.committed Package.swift
[[ "$status" -eq 0 ]] || { echo "Swift package verification failed" >&2; exit "$status"; }

step "Archive the paired release and provenance"
# macOS tags files it creates with com.apple.provenance, which ditto would
# otherwise store as "._" entries that are not part of the verified framework.
ditto -c -k --norsrc --noextattr --noqtn --noacl --keepParent Sources/CatbirdMLSFFI.xcframework "$ASSET_NAME"
if unzip -Z1 "$ASSET_NAME" | grep -E '(^|/)(\._|__MACOSX)'; then
  echo "local-ffi-release.sh: the archive contains macOS metadata files" >&2
  exit 1
fi
shasum -a 256 "$ASSET_NAME" > "$ASSET_NAME.sha256"
python3 Scripts/ffi-release.py provenance

step "Done"
echo "Candidate: $core/$ASSET_NAME"
cat "$core/$ASSET_NAME.sha256"
echo "Provenance: $core/release-support/ffi-provenance.json (run ${GITHUB_RUN_ID})"
echo "Next: pin it, open the release PR, then run Scripts/publish-local-ffi.py --candidate $workdir"
