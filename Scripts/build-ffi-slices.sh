#!/usr/bin/env bash
# Build verified CatbirdMLSFFI slices on one machine, in one shared Cargo target
# directory, and package each with `ffi-release.py package-slice`.
#
# Run `python3 Scripts/ffi-release.py preflight` first: it records the inputs
# every slice is checked against. The release workflow uses this script on one
# runner (the default) or once per matrix shard; Scripts/local-ffi-release.sh
# uses it on a Mac.
#
# Usage: Scripts/build-ffi-slices.sh --output DIR [--shard NAME]...
#   With no --shard, builds every shard listed by `ffi-release.py shard-plan`,
#   binding shard first. Each shard is packaged into DIR/<shard>/.
#
# Environment:
#   CATBIRD_MLS_NATIVE_DIR  catbird-mls checkout, relative to this package (default ../catbird-mls)
#   CATBIRD_MLS_FEATURES    Cargo features (required; preflight validates them)
#   RUSTUP_TOOLCHAIN        pinned Rust toolchain (optional)
#   CARGO_TARGET_DIR        shared target directory (default <native>/target)
#   FFI_MIN_FREE_GB         when free disk drops below this, delete the per-target
#                           output of shards already packaged (default 0: never)
#   FFI_SWIFTFORMAT_VERSION SwiftFormat the binding shard requires on PATH (default 0.64.0)
set -euo pipefail

core_dir="$(CDPATH="" cd -- "$(dirname "$0")/.." && pwd)"
release_tool="$core_dir/Scripts/ffi-release.py"
output=""
requested=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --output) output="${2:?--output needs a directory}"; shift 2 ;;
    --shard) requested+=("${2:?--shard needs a name}"); shift 2 ;;
    *) echo "build-ffi-slices.sh: unknown argument $1" >&2; exit 2 ;;
  esac
done
[[ -n "$output" ]] || { echo "build-ffi-slices.sh: --output is required" >&2; exit 2; }
[[ -f "$core_dir/release-support/inputs.json" ]] || {
  echo "build-ffi-slices.sh: run 'python3 Scripts/ffi-release.py preflight' first" >&2
  exit 1
}
: "${CATBIRD_MLS_FEATURES:?CATBIRD_MLS_FEATURES must be set}"

native_dir="$(CDPATH="" cd -- "$core_dir/${CATBIRD_MLS_NATIVE_DIR:-../catbird-mls}" && pwd)"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$native_dir/target}"
# Full DWARF pushed the archive past the 2 GiB GitHub release asset limit; line tables keep file:line symbolication.
export CARGO_PROFILE_RELEASE_DEBUG=line-tables-only
mkdir -p "$output"
output="$(CDPATH="" cd -- "$output" && pwd)"
min_free_gb="${FFI_MIN_FREE_GB:-0}"

rustup_args=()
if [[ -n "${RUSTUP_TOOLCHAIN:-}" ]]; then
  rustup_args=(--toolchain "$RUSTUP_TOOLCHAIN")
fi

free_gb() {
  df -Pk "$CARGO_TARGET_DIR" | awk 'NR==2 {print int($4 / 1048576)}'
}

plan="$(python3 "$release_tool" shard-plan)"
if [[ ${#requested[@]} -gt 0 ]]; then
  for name in "${requested[@]}"; do
    grep -q "^${name}	" <<<"$plan" || { echo "build-ffi-slices.sh: unknown shard $name" >&2; exit 2; }
  done
fi

# uniffi-bindgen formats the bindings with the first swiftformat on PATH, and the
# committed bindings were formatted by the pinned release. Check it before any build.
binding_shard="$(awk -F'\t' '$2 == "bindings" {print $1}' <<<"$plan")"
if [[ ${#requested[@]} -eq 0 ]] || printf '%s\n' "${requested[@]}" | grep -qx "$binding_shard"; then
  swiftformat_pin="${FFI_SWIFTFORMAT_VERSION:-0.64.0}"
  found="$(swiftformat --version 2>/dev/null || echo none)"
  if [[ "$found" != "$swiftformat_pin" ]]; then
    echo "build-ffi-slices.sh: binding generation needs SwiftFormat $swiftformat_pin first on PATH, found $found" >&2
    exit 1
  fi
fi

# Download everything before the first build. A dropped connection then fails in
# minutes, not after the earlier shards have been built.
retry() {
  local attempt
  for attempt in 1 2 3 4; do
    "$@" && return 0
    echo "build-ffi-slices.sh: attempt $attempt failed: $*" >&2
    [[ "$attempt" -eq 4 ]] || sleep $((attempt * ${FFI_RETRY_SECONDS:-15}))
  done
  return 1
}
all_targets=()
while IFS=$'\t' read -r shard _ targets_raw; do
  if [[ ${#requested[@]} -gt 0 ]] && ! printf '%s\n' "${requested[@]}" | grep -qx "$shard"; then
    continue
  fi
  read -r -a targets <<<"$targets_raw"
  all_targets+=("${targets[@]}")
done <<<"$plan"
# Bash 3.2 (macOS /bin/bash) treats an empty array as unset under nounset.
retry rustup target add ${rustup_args[@]+"${rustup_args[@]}"} "${all_targets[@]}"
(cd "$native_dir" && retry cargo fetch --locked)

built_targets=()
while IFS=$'\t' read -r shard bindings targets_raw; do
  if [[ ${#requested[@]} -gt 0 ]] && ! printf '%s\n' "${requested[@]}" | grep -qx "$shard"; then
    continue
  fi
  read -r -a targets <<<"$targets_raw"
  echo "::group::Build shard $shard (${targets[*]})"
  started=$SECONDS

  if [[ "$min_free_gb" -gt 0 && ${#built_targets[@]} -gt 0 && "$(free_gb)" -lt "$min_free_gb" ]]; then
    echo "Free disk $(free_gb) GiB is below ${min_free_gb} GiB; removing output of packaged targets: ${built_targets[*]}"
    for target in "${built_targets[@]}"; do
      rm -rf "${CARGO_TARGET_DIR:?}/$target"
    done
    built_targets=()
  fi

  for target in "${targets[@]}"; do
    echo "Building $target..."
    (cd "$native_dir" && cargo build --locked --release --target "$target" --features "$CATBIRD_MLS_FEATURES")
  done

  package_args=(--shard "$shard" --targets "${targets[@]}" --output "$output/$shard")
  if [[ "$bindings" == "bindings" ]]; then
    (
      cd "$native_dir"
      mkdir -p build/bindings
      cargo run --locked --bin uniffi-bindgen generate \
        --library "$CARGO_TARGET_DIR/aarch64-apple-darwin/release/libcatbird_mls.dylib" \
        --language swift \
        --out-dir build/bindings \
        --config uniffi.toml
    )
    cmp "$native_dir/build/bindings/CatbirdMLS.swift" "$core_dir/Sources/CatbirdMLS/CatbirdMLS.swift"
    package_args+=(--with-bindings)
  fi
  python3 "$release_tool" package-slice "${package_args[@]}"
  built_targets+=("${targets[@]}")
  echo "Shard $shard packaged in $(( (SECONDS - started) / 60 )) min"
  echo "::endgroup::"
done <<<"$plan"
