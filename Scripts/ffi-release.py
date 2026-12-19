#!/usr/bin/env python3
"""Guard paired FFI release inputs and emit artifact provenance."""
import argparse
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import plistlib
import re
import runpy
import shutil
import subprocess
import tempfile

REPOSITORIES = {
    'catbird-mls': 'CATBIRD_MLS_REF', 'catbird-atproto': 'CATBIRD_ATPROTO_REF', 'labyrinth': 'LABYRINTH_REF',
    'Petrel': 'PETREL_REF', 'PetrelCatbird': 'PETREL_CATBIRD_REF',
}
MATRIX = {
    ('ios', ''): {'arm64'}, ('ios', 'simulator'): {'arm64', 'x86_64'},
    ('ios', 'maccatalyst'): {'arm64', 'x86_64'}, ('macos', ''): {'arm64', 'x86_64'},
}
REQUIRED_TARGETS = (
    'aarch64-apple-ios',
    'aarch64-apple-ios-sim',
    'x86_64-apple-ios',
    'aarch64-apple-ios-macabi',
    'x86_64-apple-ios-macabi',
    'aarch64-apple-darwin',
    'x86_64-apple-darwin',
)
XCFRAMEWORK_VARIANTS = (
    ('ios-arm64', ('aarch64-apple-ios',)),
    ('ios-simulator', ('aarch64-apple-ios-sim', 'x86_64-apple-ios')),
    ('ios-maccatalyst', ('aarch64-apple-ios-macabi', 'x86_64-apple-ios-macabi')),
    ('macos', ('aarch64-apple-darwin', 'x86_64-apple-darwin')),
)
PAIRED_FILES = ('CatbirdMLS.swift', 'CatbirdMLSFFI.h', 'CatbirdMLSFFI.modulemap')
# Build shards: (name, Rust targets, generates the paired Swift bindings).
# The binding shard is first so a binding drift fails before the long builds.
SHARDS = (
    ('macos-host-bindings', ('aarch64-apple-darwin',), True),
    ('ios-simulator', ('aarch64-apple-ios-sim', 'x86_64-apple-ios'), False),
    ('maccatalyst', ('aarch64-apple-ios-macabi', 'x86_64-apple-ios-macabi'), False),
    ('ios-device-macos-x64', ('aarch64-apple-ios', 'x86_64-apple-darwin'), False),
)
# The Swift PetrelCatbird package and its native Rust crate must come from one
# commit. The artifact manifest reads both identities from one checkout, so a
# split pair used to surface only after the multi-hour native build. Petrel's
# Swift and Rust revisions may still differ.
PAIRED_SDK_REFS = {
    'PetrelCatbird': ('PETREL_CATBIRD_REF', 'PETREL_CATBIRD_RUST_REF'),
}
SPACE_PROTOCOL_VERSION = 20261023
# Releases that must keep writing the binding-aware v4 vault format, so
# installations still on the v1.5.48 reader can open shared vaults.
STAGED_WRITER_TAGS = frozenset({'v1.5.49', 'v1.5.50'})
STAGED_WRITER_FEATURES = ['labyrinth', 'state-v4-compat']


def require(condition, message):
    if not condition:
        raise ValueError(message)


def sha(path):
    digest = hashlib.sha256()
    with path.open('rb') as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b''):
            digest.update(block)
    return digest.hexdigest()


def run(*args, cwd=None):
    return subprocess.check_output(args, cwd=cwd, text=True).strip()


def files(root):
    return {str(p.relative_to(root)): sha(p) for p in sorted(root.rglob('*')) if p.is_file()}


def dependency_pin(manifest, repository):
    pattern = rf'url:\s*"https://github\.com/joshlacal/{repository}\.git",\s*revision:\s*"([0-9a-f]{{40}})"'
    matches = re.findall(pattern, manifest)
    require(len(matches) == 1, f'Expected one immutable {repository} dependency')
    return matches[0]


def sdk_dependency_pin(package_dir, repository):
    manifest = (package_dir / 'Package.swift').read_text()
    rev_pattern = rf'url:\s*"https://github\.com/joshlacal/{repository}\.git",\s*revision:\s*"([0-9a-f]{{40}})"'
    rev_matches = re.findall(rev_pattern, manifest)
    if rev_matches:
        require(len(rev_matches) == 1, f'Expected one immutable {repository} dependency')
        return rev_matches[0]
    ver_pattern = rf'url:\s*"https://github\.com/joshlacal/{repository}\.git",\s*(?:\.upToNextMinor\(from:|from:|exact:)\s*"[^"]+"'
    ver_matches = re.findall(ver_pattern, manifest)
    require(len(ver_matches) == 1, f'Expected one immutable {repository} dependency')
    resolved_path = package_dir / 'Package.resolved'
    require(resolved_path.is_file(), f'Expected Package.resolved for versioned {repository} dependency')
    pins = json.loads(resolved_path.read_text()).get('pins', [])
    expected_url = f'https://github.com/joshlacal/{repository}'
    matched = [
        p.get('state', {}).get('revision', '')
        for p in pins
        if p.get('identity') == repository.lower()
        and p.get('location', '').removesuffix('.git') == expected_url
    ]
    require(len(matched) == 1 and re.fullmatch(r'[0-9a-f]{40}', matched[0]), f'Expected one pinned {repository} revision in Package.resolved')
    return matched[0]


def local_manifest(manifest):
    patched, count = re.subn(
        r'\.binaryTarget\(\s*name: "CatbirdMLSFFI",\s*url: "[^"]+",\s*checksum: "[0-9a-f]{64}"\s*\)',
        '.binaryTarget(name: "CatbirdMLSFFI", path: "Sources/CatbirdMLSFFI.xcframework")', manifest,
    )
    require(count == 1, 'Expected one public URL binary target')
    # CI has just verified and recorded every newly built slice and its binding. The
    # release being prepared can legitimately differ from the previous qualified copy.
    start, end = 'let selectedLocalRelativeFFI:', 'let package = Package('
    if start in patched:
        first, last = patched.index(start), patched.index(end)
        patched = patched[:first] + 'let ffiTarget: Target = .binaryTarget(name: "CatbirdMLSFFI", path: "Sources/CatbirdMLSFFI.xcframework")\n\n' + patched[last:]
    return patched


def validate_matrix(info):
    entries = info.get('AvailableLibraries', [])
    require(len(entries) == len(MATRIX), 'Expected exactly four XCFramework library variants')
    actual = {}
    for entry in entries:
        key = (entry['SupportedPlatform'], entry.get('SupportedPlatformVariant', ''))
        require(key not in actual, f'Duplicate library variant: {key}')
        actual[key] = set(entry['SupportedArchitectures'])
    require(actual == MATRIX, f'Incomplete XCFramework platform matrix: {actual}')
    return entries


def save(path, value):
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + '\n')


def native_checkout(root):
    path = Path(os.environ.get('CATBIRD_MLS_NATIVE_DIR', '../catbird-mls'))
    return (root / path).resolve()


def manifest_tools():
    return runpy.run_path(str(Path(__file__).with_name('apple-artifact-manifest.py')))


def native_sdks(native):
    tools = manifest_tools()
    return {name: tools['native_source_fingerprint'](path)
            for name, path in tools['petrel_rust_sources'](native).items()}


def source_bundle_fingerprint(native):
    atproto = native.parent / 'catbird-atproto'
    labyrinth = native.parent / 'labyrinth'
    if not ((native / 'Cargo.toml').is_file()
            and (atproto / 'Cargo.toml').is_file()
            and (labyrinth / 'labyrinth-protocol/Cargo.toml').is_file()):
        return None
    return manifest_tools()['source_bundle_fingerprint'](native, (atproto, labyrinth))


def check_writer_features(release, features):
    # Older receipts predate feature selection. Only this rollout requires
    # the binding-aware v4 writer until every shared-vault reader supports v5.
    if release in STAGED_WRITER_TAGS:
        require(features == STAGED_WRITER_FEATURES, f'{release} requires features labyrinth,state-v4-compat')


def parse_features(release):
    raw = os.environ.get('CATBIRD_MLS_FEATURES', '')
    features = sorted(set(filter(None, re.split(r'[\s,]+', raw))))
    require('labyrinth' in features, 'CATBIRD_MLS_FEATURES must include labyrinth')
    check_writer_features(release, features)
    return features


def required_build_env():
    opus = os.environ.get('OPUS_NO_PKG_CONFIG', '')
    require(opus == '1', 'OPUS_NO_PKG_CONFIG must be 1 for reproducible bundled Opus builds')
    ios_target = os.environ.get('IPHONEOS_DEPLOYMENT_TARGET', '').strip()
    mac_target = os.environ.get('MACOSX_DEPLOYMENT_TARGET', '').strip()
    require(ios_target and mac_target, 'Apple deployment targets must be explicitly set')
    return {
        'IPHONEOS_DEPLOYMENT_TARGET': ios_target,
        'MACOSX_DEPLOYMENT_TARGET': mac_target,
        'OPUS_NO_PKG_CONFIG': opus,
    }


def native_toolchain():
    return {name: run(*command) for name, command in {
        'rustc': ('rustc', '--version'),
        'cargo': ('cargo', '--version'),
        'xcode': ('xcodebuild', '-version'),
    }.items()}


def workflow_run_identity():
    return {name: os.environ[name] for name in ('GITHUB_RUN_ID', 'GITHUB_RUN_ATTEMPT', 'GITHUB_SHA')}


def safe_slice_file(slice_root, relative):
    posix = PurePosixPath(relative)
    require(not posix.is_absolute() and '..' not in posix.parts and '\\' not in relative, f'Unsafe slice path: {relative}')
    current = slice_root
    for part in posix.parts:
        current = current / part
        require(not current.is_symlink(), f'Slice symlink is not accepted: {relative}')
    resolved = current.resolve()
    require(resolved.is_relative_to(slice_root.resolve()) and resolved.is_file(), f'Missing slice file: {relative}')
    return resolved


def normalize_xcframework_plist(plist_path):
    with plist_path.open('rb') as stream:
        plist = plistlib.load(stream)
    libraries = plist.get('AvailableLibraries')
    require(isinstance(libraries, list), 'AvailableLibraries must be an array')
    for library in libraries:
        require(isinstance(library, dict) and isinstance(library.get('LibraryIdentifier'), str),
                'Each XCFramework library must have a string LibraryIdentifier')
    plist['AvailableLibraries'] = sorted(libraries, key=lambda library: library['LibraryIdentifier'])
    with tempfile.NamedTemporaryFile(mode='wb', dir=plist_path.parent, delete=False) as stream:
        temporary_path = Path(stream.name)
        plistlib.dump(plist, stream, fmt=plistlib.FMT_XML, sort_keys=True)
    os.replace(temporary_path, plist_path)


def check_paired_inputs():
    for name, (swift_env, rust_env) in PAIRED_SDK_REFS.items():
        swift = os.environ.get(swift_env, '')
        rust = os.environ.get(rust_env, '') or swift
        require(re.fullmatch(r'[0-9a-f]{40}', swift), f'{swift_env} must be a full commit SHA')
        require(rust == swift,
                f'Native {name} revision {rust} ({rust_env}) differs from Swift {name} revision {swift} '
                f'({swift_env}). Build both from one commit: omit {rust_env.lower()} or set it to {swift_env.lower()}.')


def shard_plan():
    return '\n'.join(f"{name}\t{'bindings' if bindings else '-'}\t{' '.join(targets)}"
                     for name, targets, bindings in SHARDS)


def preflight(root):
    check_paired_inputs()
    release = os.environ['RELEASE_TAG']
    require(re.fullmatch(r'v[0-9]+\.[0-9]+\.[0-9]+', release), 'Use a new versioned release tag')
    features = parse_features(release) if release in STAGED_WRITER_TAGS else None
    native = native_checkout(root)
    sdk_hashes = native_sdks(native)
    native_refs = {'Petrel-rust': 'PETREL_RUST_REF', 'PetrelCatbird-rust': 'PETREL_CATBIRD_RUST_REF'}
    sources = {}
    for name, env_name in {'CatbirdMLSCore': 'GITHUB_SHA', **REPOSITORIES,
                           **{name: native_refs[name] for name in sdk_hashes}}.items():
        expected = os.environ.get(env_name, '')
        if name in native_refs and not expected:
            expected = os.environ[REPOSITORIES[name[:-5]]]
        require(re.fullmatch(r'[0-9a-f]{40}', expected), f'{env_name} must be a full commit SHA')
        if name in native_refs:
            repo = native.parent / name[:-5]
        elif name in ('catbird-mls', 'catbird-atproto', 'labyrinth'):
            repo = native if name == 'catbird-mls' else native.parent / name
        else:
            repo = root if name == 'CatbirdMLSCore' else root.parent / name
        actual = run('git', 'rev-parse', 'HEAD', cwd=repo)
        require(actual == expected, f'{name} checkout differs from requested revision')
        require(not run('git', 'status', '--porcelain', '--untracked-files=no', cwd=repo), f'Dirty tracked input in {name}')
        sources[name] = actual
    manifest = (root / 'Package.swift').read_text()
    local_manifest(manifest)
    for name in ('Petrel', 'PetrelCatbird'):
        require(dependency_pin(manifest, name) == sources[name], f'Core {name} pin differs from workflow input')
    require(sdk_dependency_pin(root.parent / 'PetrelCatbird', 'Petrel') == sources['Petrel'], 'SDK Petrel pin differs from Core')
    support = root / 'release-support'
    support.mkdir(exist_ok=False)
    bundle_fingerprint = source_bundle_fingerprint(native)
    save(support / 'inputs.json', {
        'sources': sources, 'release_tag': release,
        **({'features': features} if features else {}),
        **({'native_sdk_sources_sha256': sdk_hashes} if sdk_hashes else {}),
        **({'source_fingerprint': bundle_fingerprint} if bundle_fingerprint else {}),
        'committed_swift_sha256': sha(root / 'Sources/CatbirdMLS/CatbirdMLS.swift'),
        'package_manifest_sha256': sha(root / 'Package.swift'),
        'cargo_lock_sha256': sha(native / 'Cargo.lock'),
        'workflow_sha256': sha(root / '.github/workflows/build-ffi.yml'),
        'rebuild_script_sha256': sha(root / 'Scripts/rebuild-ffi.sh'),
        'native_build_script_sha256': sha(native / 'create-xcframework.sh'),
    })


def verify_native_inputs_unchanged(root, inputs, native, require_fingerprint=False):
    require(sha(native / 'Cargo.lock') == inputs['cargo_lock_sha256'], 'Native build changed Cargo.lock')
    require(sha(root / 'Package.swift') == inputs['package_manifest_sha256'], 'Package.swift changed during native build')
    if 'native_sdk_sources_sha256' in inputs:
        current = native_sdks(native)
        require(current == inputs['native_sdk_sources_sha256'], 'Native SDK sources changed during build')
    if require_fingerprint or 'source_fingerprint' in inputs:
        expected_fp = inputs.get('source_fingerprint')
        current_fp = source_bundle_fingerprint(native)
        require(expected_fp and current_fp == expected_fp, 'Native source bundle changed during build')


def package_slice(root, shard, targets, output_dir, with_bindings=False):
    require(re.fullmatch(r'[a-z0-9][a-z0-9-]*', shard), f'Invalid shard name: {shard}')
    require(targets and len(targets) == len(set(targets)), 'Slice targets must be non-empty and unique')
    for target in targets:
        require(target in REQUIRED_TARGETS, f'Unsupported Apple Rust target: {target}')
    support = root / 'release-support'
    inputs = json.loads((support / 'inputs.json').read_text())
    native = native_checkout(root)
    verify_native_inputs_unchanged(root, inputs, native, require_fingerprint=True)
    features = parse_features(inputs['release_tag'])
    build_env = required_build_env()
    target_dir = Path(os.environ.get('CARGO_TARGET_DIR', str(native / 'target'))).resolve()
    out = Path(output_dir)
    require(not (out / 'slice-manifest.json').exists(), f'Slice output already populated: {out}')
    out.mkdir(parents=True, exist_ok=True)
    libs = {}
    for target in sorted(targets):
        source = target_dir / target / 'release' / 'libcatbird_mls.a'
        require(source.is_file(), f'Built static library missing for {target}: {source}')
        relative = f'libs/{target}/libcatbird_mls.a'
        destination = out / relative
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, destination)
        libs[target] = {'path': relative, 'sha256': sha(destination), 'size_bytes': destination.stat().st_size}
    bindings = None
    if with_bindings:
        binding_dir = native / 'build/bindings'
        require(sha(binding_dir / 'CatbirdMLS.swift') == inputs['committed_swift_sha256'],
                'Generated Swift differs from committed paired bindings')
        require(sha(root / 'Sources/CatbirdMLS/CatbirdMLS.swift') == inputs['committed_swift_sha256'],
                'Committed Swift was replaced')
        bindings = {}
        for name in PAIRED_FILES:
            source = binding_dir / name
            require(source.is_file(), f'Generated binding file missing: {source}')
            relative = f'bindings/{name}'
            destination = out / relative
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source, destination)
            bindings[name] = {'path': relative, 'sha256': sha(destination), 'size_bytes': destination.stat().st_size}
    manifest = {
        'shard': shard,
        'release_tag': inputs['release_tag'],
        'sources': inputs['sources'],
        **({'native_sdk_sources_sha256': inputs['native_sdk_sources_sha256']} if 'native_sdk_sources_sha256' in inputs else {}),
        'source_fingerprint': inputs['source_fingerprint'],
        'committed_swift_sha256': inputs['committed_swift_sha256'],
        'cargo_lock_sha256': inputs['cargo_lock_sha256'],
        'workflow_sha256': inputs['workflow_sha256'],
        'rebuild_script_sha256': inputs['rebuild_script_sha256'],
        'native_build_script_sha256': inputs['native_build_script_sha256'],
        'features': features,
        'build_env': build_env,
        'toolchain': native_toolchain(),
        'workflow_run': workflow_run_identity(),
        'libs': libs,
        'bindings': bindings,
    }
    save(out / 'slice-manifest.json', manifest)
    return manifest


def assemble(root, slices_dir):
    support = root / 'release-support'
    inputs = json.loads((support / 'inputs.json').read_text())
    native = native_checkout(root)
    verify_native_inputs_unchanged(root, inputs, native, require_fingerprint=True)
    expected_features = parse_features(inputs['release_tag'])
    expected_build_env = required_build_env()
    expected_toolchain = native_toolchain()
    expected_run = workflow_run_identity()

    slices_root = Path(slices_dir)
    manifest_paths = sorted(slices_root.glob('*/slice-manifest.json'))
    require(manifest_paths, f'No slice manifests found under {slices_root}')

    seen_shards = set()
    collected_libs = {}
    collected_bindings = None
    verified_manifests = {}
    for manifest_path in manifest_paths:
        slice_root = manifest_path.parent
        manifest = json.loads(manifest_path.read_text())
        shard = manifest.get('shard', '')
        require(re.fullmatch(r'[a-z0-9][a-z0-9-]*', shard), f'Invalid shard name in {manifest_path}')
        require(shard not in seen_shards, f'Duplicate shard manifest: {shard}')
        seen_shards.add(shard)
        for field in ('release_tag', 'sources', 'source_fingerprint', 'committed_swift_sha256',
                      'cargo_lock_sha256', 'workflow_sha256', 'rebuild_script_sha256', 'native_build_script_sha256'):
            require(manifest.get(field) == inputs.get(field), f'Slice {shard} {field} mismatch')
        require(manifest.get('native_sdk_sources_sha256') == inputs.get('native_sdk_sources_sha256'),
                f'Slice {shard} native_sdk_sources_sha256 mismatch')
        require(manifest.get('features') == expected_features, f'Slice {shard} features mismatch')
        require(manifest.get('build_env') == expected_build_env, f'Slice {shard} build_env mismatch')
        require(manifest.get('toolchain') == expected_toolchain, f'Slice {shard} toolchain mismatch')
        require(manifest.get('workflow_run') == expected_run, f'Slice {shard} workflow_run mismatch')

        libs = manifest.get('libs')
        require(isinstance(libs, dict) and libs, f'Slice {shard} contains no libraries')
        for target, meta in libs.items():
            require(target in REQUIRED_TARGETS, f'Slice {shard} provided unsupported target: {target}')
            require(target not in collected_libs, f'Duplicate target {target} across slices')
            expected_rel = f'libs/{target}/libcatbird_mls.a'
            require(meta.get('path') == expected_rel, f'Slice {shard} unexpected library path for {target}')
            path = safe_slice_file(slice_root, expected_rel)
            require(path.stat().st_size == meta.get('size_bytes'), f'Slice {shard} {target} size mismatch')
            require(sha(path) == meta.get('sha256'), f'Slice {shard} {target} digest mismatch')
            collected_libs[target] = path

        bindings = manifest.get('bindings')
        if bindings is not None:
            require(collected_bindings is None, 'Multiple slices supplied generated bindings')
            require(isinstance(bindings, dict) and set(bindings) == set(PAIRED_FILES),
                    f'Slice {shard} supplied incomplete bindings')
            collected_bindings = {}
            for name in PAIRED_FILES:
                meta = bindings[name]
                expected_rel = f'bindings/{name}'
                require(meta.get('path') == expected_rel, f'Slice {shard} unexpected binding path for {name}')
                path = safe_slice_file(slice_root, expected_rel)
                require(path.stat().st_size == meta.get('size_bytes'), f'Slice {shard} {name} size mismatch')
                require(sha(path) == meta.get('sha256'), f'Slice {shard} {name} digest mismatch')
                collected_bindings[name] = path
            require(sha(collected_bindings['CatbirdMLS.swift']) == inputs['committed_swift_sha256'],
                    'Generated Swift differs from committed paired bindings')
        verified_manifests[shard] = manifest

    missing_targets = sorted(set(REQUIRED_TARGETS) - set(collected_libs))
    require(not missing_targets, f'Missing required Apple targets: {missing_targets}')
    require(collected_bindings is not None, 'No slice supplied generated Swift bindings')

    native_bindings = native / 'build/bindings'
    native_bindings.mkdir(parents=True, exist_ok=True)
    for name, src in collected_bindings.items():
        shutil.copyfile(src, native_bindings / name)

    staging_libs = native / 'build/libs'
    if staging_libs.exists():
        shutil.rmtree(staging_libs)
    xcframework_cmd = ['xcodebuild', '-create-xcframework']
    for variant, variant_targets in XCFRAMEWORK_VARIANTS:
        variant_dir = staging_libs / variant
        headers_dir = variant_dir / 'Headers'
        headers_dir.mkdir(parents=True, exist_ok=True)
        out_lib = variant_dir / 'libCatbirdMLSFFI.a'
        if len(variant_targets) == 1:
            shutil.copyfile(collected_libs[variant_targets[0]], out_lib)
        else:
            run('lipo', '-create', *(str(collected_libs[t]) for t in variant_targets), '-output', str(out_lib))
        shutil.copyfile(native_bindings / 'CatbirdMLSFFI.h', headers_dir / 'CatbirdMLSFFI.h')
        shutil.copyfile(native_bindings / 'CatbirdMLSFFI.modulemap', headers_dir / 'module.modulemap')
        xcframework_cmd.extend(['-library', str(out_lib), '-headers', str(headers_dir)])

    framework = root / 'Sources/CatbirdMLSFFI.xcframework'
    require(not framework.exists(), f'Refusing to overwrite existing XCFramework: {framework}')
    framework.parent.mkdir(parents=True, exist_ok=True)
    xcframework_cmd.extend(['-output', str(framework)])
    run(*xcframework_cmd)
    normalize_xcframework_plist(framework / 'Info.plist')

    library_hashes = {
        str(p.relative_to(framework)): sha(p)
        for p in sorted(framework.glob('*/libCatbirdMLSFFI.a'))
    }
    require(library_hashes, 'The built XCFramework contains no static libraries')
    save(framework / 'labyrinth-space-protocol.json', {
        'artifactScope': 'apple-all-targets',
        'features': expected_features,
        'generatedSwiftSHA256': sha(native_bindings / 'CatbirdMLS.swift'),
        'librarySHA256': library_hashes,
        'protocolVersion': SPACE_PROTOCOL_VERSION,
        'sourceFingerprint': inputs['source_fingerprint'],
    })

    slices_support = support / 'slices'
    slices_support.mkdir(exist_ok=True)
    for shard, manifest in sorted(verified_manifests.items()):
        save(slices_support / f'{shard}-manifest.json', manifest)


def verify(root):
    support = root / 'release-support'
    inputs = json.loads((support / 'inputs.json').read_text())
    native = native_checkout(root)
    require(sha(native / 'Cargo.lock') == inputs['cargo_lock_sha256'], 'Native build changed Cargo.lock')
    require(sha(root / 'Package.swift') == inputs['package_manifest_sha256'], 'Package.swift changed during native build')
    if 'native_sdk_sources_sha256' in inputs:
        current = native_sdks(native)
        require(current == inputs['native_sdk_sources_sha256'], 'Native SDK sources changed during build')
    binding = native / 'build/bindings/CatbirdMLS.swift'
    require(sha(binding) == inputs['committed_swift_sha256'], 'Generated Swift differs from committed paired bindings')
    require(sha(root / 'Sources/CatbirdMLS/CatbirdMLS.swift') == inputs['committed_swift_sha256'], 'Committed Swift was replaced')
    framework = root / 'Sources/CatbirdMLSFFI.xcframework'
    check_writer_features(inputs['release_tag'], inputs.get('features'))
    if 'features' in inputs:
        marker = json.loads((framework / 'labyrinth-space-protocol.json').read_text())
        require(marker.get('features') == inputs['features'], 'Assembled framework features differ from preflight')
    with (framework / 'Info.plist').open('rb') as stream:
        entries = validate_matrix(plistlib.load(stream))
    for entry in entries:
        variant = framework / entry['LibraryIdentifier']
        library = variant / entry['LibraryPath']
        require(set(run('lipo', '-archs', str(library)).split()) == set(entry['SupportedArchitectures']), 'Library architectures differ from plist')
        headers = variant / entry['HeadersPath']
        require(sha(headers / 'CatbirdMLSFFI.h') == sha(native / 'build/bindings/CatbirdMLSFFI.h'), 'Unpaired FFI header')
        require(sha(headers / 'module.modulemap') == sha(native / 'build/bindings/CatbirdMLSFFI.modulemap'), 'Unpaired FFI module map')
    for name in PAIRED_FILES:
        shutil.copyfile(native / 'build/bindings' / name, support / name)
    save(support / 'framework-verification.json', {
        'libraries': entries, 'framework_sha256': files(framework),
        'paired_files_sha256': {name: sha(support / name) for name in PAIRED_FILES},
    })


def provenance(root):
    support = root / 'release-support'
    inputs = json.loads((support / 'inputs.json').read_text())
    require(sha(root / 'Package.swift') == inputs['package_manifest_sha256'], 'Verification did not restore public Package.swift')
    verification = json.loads((support / 'framework-verification.json').read_text())
    require(files(root / 'Sources/CatbirdMLSFFI.xcframework') == verification['framework_sha256'], 'Framework changed during Swift verification')
    require({name: sha(support / name) for name in PAIRED_FILES} == verification['paired_files_sha256'], 'Paired release files changed during Swift verification')
    require(sha(root / 'Sources/CatbirdMLS/CatbirdMLS.swift') == inputs['committed_swift_sha256'], 'Swift bindings changed during package verification')
    resolved = {}
    for name, directory in (('CatbirdMLSCore', root), ('PetrelCatbird', root.parent / 'PetrelCatbird')):
        path = directory / 'Package.resolved'
        require(path.is_file(), f'{name} Package.resolved missing after verification')
        data = json.loads(path.read_text())
        require(isinstance(data.get('pins'), list) and data['pins'], f'{name} resolved dependency pins missing')
        destination = support / (name + '.Package.resolved')
        shutil.copyfile(path, destination)
        resolved[name] = {'sha256': sha(destination), 'pins': data['pins']}
    asset = root / os.environ['ASSET_NAME']
    require((root / (asset.name + '.sha256')).read_text().split()[0] == sha(asset), 'Archive checksum mismatch')
    save(support / 'ffi-provenance.json', {
        'inputs': inputs,
        'verification': verification,
        'resolved_swift_dependencies': resolved,
        'archive': {'name': asset.name, 'sha256': sha(asset), 'size_bytes': asset.stat().st_size},
        'toolchain': {name: run(*command) for name, command in {
            'rustc': ('rustc', '--version'), 'cargo': ('cargo', '--version'),
            'swift': ('swift', '--version'), 'xcode': ('xcodebuild', '-version'),
        }.items()},
        'workflow_run': {name: os.environ[name] for name in ('GITHUB_RUN_ID', 'GITHUB_RUN_ATTEMPT', 'GITHUB_SHA')},
        'scope': 'Seven architectures across four Apple variants; generated Swift equals committed source. Xcode toolchain is recorded, not a claim of byte-identical reproduction of prior local binaries.',
    })


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('phase', choices=('check-paired-inputs', 'shard-plan', 'preflight', 'package-slice',
                                          'assemble', 'verify', 'local-manifest', 'provenance'))
    parser.add_argument('--shard')
    parser.add_argument('--targets', nargs='+')
    parser.add_argument('--output')
    parser.add_argument('--with-bindings', action='store_true')
    parser.add_argument('--slices-dir')
    args = parser.parse_args()
    root = Path(__file__).resolve().parent.parent
    if args.phase == 'check-paired-inputs':
        check_paired_inputs()
    elif args.phase == 'shard-plan':
        print(shard_plan())
    elif args.phase == 'local-manifest':
        path = root / 'Package.swift'
        path.write_text(local_manifest(path.read_text()))
    elif args.phase == 'package-slice':
        require(args.shard and args.targets and args.output, 'package-slice requires --shard, --targets, and --output')
        package_slice(root, args.shard, args.targets, Path(args.output), with_bindings=args.with_bindings)
    elif args.phase == 'assemble':
        require(args.slices_dir, 'assemble requires --slices-dir')
        assemble(root, Path(args.slices_dir))
    else:
        {'preflight': preflight, 'verify': verify, 'provenance': provenance}[args.phase](root)
