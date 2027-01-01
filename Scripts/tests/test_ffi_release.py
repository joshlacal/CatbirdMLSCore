import importlib.util
import json
import os
from pathlib import Path
import plistlib
import subprocess
import tempfile
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location('ffi_release', Path(__file__).parents[1] / 'ffi-release.py')
ffi = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ffi)


class ReleaseGuards(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.parent = Path(self.temp.name)
        self.root = self.parent / 'CatbirdMLSCore'
        self.root.mkdir()
        self.revisions = {name: str(i) * 40 for i, name in enumerate(['CatbirdMLSCore', *ffi.REPOSITORIES], 1)}
        self.env = {'RELEASE_TAG': 'v1.5.18', 'GITHUB_SHA': self.revisions['CatbirdMLSCore']}
        self.env.update({env: self.revisions[name] for name, env in ffi.REPOSITORIES.items()})
        self.addCleanup(patch.stopall)
        patch.dict(os.environ, self.env).start()
        for name in ('CATBIRD_MLS_NATIVE_DIR', 'PETREL_RUST_REF', 'PETREL_CATBIRD_RUST_REF'):
            os.environ.pop(name, None)
        def vcs(*args, cwd=None):
            if args[:2] == ('git', 'rev-parse'):
                return self.revisions[cwd.name]
            if args[:2] == ('git', 'status'):
                return ''
            if args[:2] == ('lipo', '-archs'):
                return 'arm64' if '/ios-arm64/' in args[2] else 'arm64 x86_64'
            raise AssertionError(args)
        patch.object(ffi, 'run', side_effect=vcs).start()
        for name in ffi.REPOSITORIES:
            (self.parent / name).mkdir()
        self.write(self.root / 'Package.swift', self.manifest())
        self.write(self.parent / 'PetrelCatbird/Package.swift', self.dependency('Petrel'))
        self.write(self.root / 'Sources/CatbirdMLS/CatbirdMLS.swift', 'reviewed Swift')
        self.write(self.root / '.github/workflows/build-ffi.yml', 'workflow')
        self.write(self.root / 'Scripts/rebuild-ffi.sh', 'rebuild')
        self.write(self.parent / 'catbird-mls/Cargo.lock', 'locked')
        self.write(self.parent / 'catbird-mls/create-xcframework.sh', 'native build')

    def write(self, path, value):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(value)

    def dependency(self, name):
        return f'.package(url: "https://github.com/joshlacal/{name}.git", revision: "{self.revisions[name]}")'

    def manifest(self):
        return '\n'.join([self.dependency('Petrel'), self.dependency('PetrelCatbird'),
            '.binaryTarget(name: "CatbirdMLSFFI", url: "https://example.invalid/prior.zip", checksum: "' + 'a' * 64 + '")'])

    def framework(self):
        native = self.parent / 'catbird-mls/build/bindings'
        for name, content in zip(ffi.PAIRED_FILES, ('reviewed Swift', 'header', 'module')):
            self.write(native / name, content)
        framework = self.root / 'Sources/CatbirdMLSFFI.xcframework'
        entries = []
        for (platform, variant), archs in ffi.MATRIX.items():
            identifier = platform + '-arm64' + ('-' + variant if variant else '')
            entries.append({'SupportedPlatform': platform, 'SupportedPlatformVariant': variant,
                            'SupportedArchitectures': sorted(archs), 'LibraryIdentifier': identifier,
                            'LibraryPath': 'libCatbirdMLSFFI.a', 'HeadersPath': 'Headers'})
            self.write(framework / identifier / 'libCatbirdMLSFFI.a', 'native')
            self.write(framework / identifier / 'Headers/CatbirdMLSFFI.h', 'header')
            self.write(framework / identifier / 'Headers/module.modulemap', 'module')
        (framework / 'Info.plist').write_bytes(plistlib.dumps({'AvailableLibraries': entries}))
        return framework

    def test_complete_pair_and_matrix(self):
        ffi.preflight(self.root)
        self.framework()
        ffi.verify(self.root)
        proof = json.loads((self.root / 'release-support/framework-verification.json').read_text())
        self.assertEqual(len(proof['libraries']), 4)
        self.assertEqual(len(proof['paired_files_sha256']), 3)

    def test_migrated_release_records_native_sdk_pins(self):
        hashes = {'Petrel-rust': 'a' * 64, 'PetrelCatbird-rust': 'b' * 64}
        with patch.object(ffi, 'native_sdks', return_value=hashes):
            with patch.dict(os.environ, {'PETREL_RUST_REF': '0' * 40}):
                with self.assertRaisesRegex(ValueError, 'Native Petrel revision 0{40} .* differs from Swift Petrel'):
                    ffi.preflight(self.root)
            ffi.preflight(self.root)
        inputs = json.loads((self.root / 'release-support/inputs.json').read_text())
        self.assertEqual(inputs['native_sdk_sources_sha256'], hashes)
        self.assertEqual(inputs['sources']['Petrel-rust'], self.revisions['Petrel'])
        with patch.object(ffi, 'native_sdks', return_value={**hashes, 'Petrel-rust': 'c' * 64}):
            with self.assertRaisesRegex(ValueError, 'Native SDK sources changed'):
                ffi.verify(self.root)

    def test_preflight_rejects_split_sdk_pairs_before_touching_inputs(self):
        for sdk, rust_env in (('Petrel', 'PETREL_RUST_REF'), ('PetrelCatbird', 'PETREL_CATBIRD_RUST_REF')):
            with self.subTest(sdk=sdk), patch.dict(os.environ, {rust_env: 'f' * 40}):
                with self.assertRaisesRegex(ValueError, f'Native {sdk} revision f{{40}} .* differs from Swift {sdk}'):
                    ffi.preflight(self.root)
                with self.assertRaisesRegex(ValueError, rust_env.lower()):
                    ffi.check_paired_inputs()
        ffi.run.assert_not_called()
        self.assertFalse((self.root / 'release-support').exists())

    def test_paired_inputs_accept_omitted_or_equal_native_refs(self):
        ffi.check_paired_inputs()
        with patch.dict(os.environ, {'PETREL_RUST_REF': self.revisions['Petrel'],
                                     'PETREL_CATBIRD_RUST_REF': self.revisions['PetrelCatbird']}):
            ffi.check_paired_inputs()
        for swift_env in ('PETREL_REF', 'PETREL_CATBIRD_REF'):
            with self.subTest(swift_env=swift_env), patch.dict(os.environ, {swift_env: 'main'}):
                with self.assertRaisesRegex(ValueError, f'{swift_env} must be a full commit SHA'):
                    ffi.check_paired_inputs()

    def test_rejects_moving_ref(self):
        with patch.dict(os.environ, {'CATBIRD_MLS_REF': 'main'}):
            with self.assertRaisesRegex(ValueError, 'full commit SHA'):
                ffi.preflight(self.root)
        self.assertFalse((self.root / 'release-support').exists())

    def test_rejects_sdk_dependency_mismatch(self):
        self.write(self.parent / 'PetrelCatbird/Package.swift', self.dependency('Petrel').replace(self.revisions['Petrel'], 'f' * 40))
        with self.assertRaisesRegex(ValueError, 'SDK Petrel pin differs'):
            ffi.preflight(self.root)

    def test_accepts_versioned_sdk_manifest_with_matching_resolved_pin(self):
        self.write(self.parent / 'PetrelCatbird/Package.swift',
                   '.package(url: "https://github.com/joshlacal/Petrel.git", .upToNextMinor(from: "3.0.0"))')
        self.write(self.parent / 'PetrelCatbird/Package.resolved', json.dumps({
            'pins': [{'identity': 'petrel', 'location': 'https://github.com/joshlacal/Petrel.git',
                      'state': {'revision': self.revisions['Petrel'], 'version': '3.0.0'}}]
        }))
        ffi.preflight(self.root)

    def test_rejects_versioned_sdk_manifest_with_mismatched_resolved_pin(self):
        self.write(self.parent / 'PetrelCatbird/Package.swift',
                   '.package(url: "https://github.com/joshlacal/Petrel.git", .upToNextMinor(from: "3.0.0"))')
        self.write(self.parent / 'PetrelCatbird/Package.resolved', json.dumps({
            'pins': [{'identity': 'petrel', 'location': 'https://github.com/joshlacal/Petrel.git',
                      'state': {'revision': 'f' * 40, 'version': '3.0.0'}}]
        }))
        with self.assertRaisesRegex(ValueError, 'SDK Petrel pin differs'):
            ffi.preflight(self.root)

    def test_core_exact_version_must_match_resolved_version_and_build_revision(self):
        manifest = self.manifest()
        resolved = self.root / 'Package.resolved'
        pins = []
        for name in ('Petrel', 'PetrelCatbird'):
            dependency = self.dependency(name)
            manifest = manifest.replace(dependency, dependency.replace(
                f'revision: "{self.revisions[name]}"', 'exact: "4.0.0"'))
            pins.append({
                'identity': name.lower(),
                'location': f'https://github.com/joshlacal/{name}.git',
                'state': {'revision': self.revisions[name], 'version': '4.0.0'},
            })
        self.write(self.root / 'Package.swift', manifest)
        self.write(resolved, json.dumps({'pins': pins}))
        ffi.preflight(self.root)

        pins[0]['state']['version'] = '4.0.1'
        self.write(resolved, json.dumps({'pins': pins}))
        with self.assertRaisesRegex(ValueError, 'Petrel version differs'):
            ffi.preflight(self.root)

        pins[0]['state'] = {'revision': 'f' * 40, 'version': '4.0.0'}
        self.write(resolved, json.dumps({'pins': pins}))
        with self.assertRaisesRegex(ValueError, 'Core Petrel pin differs'):
            ffi.preflight(self.root)

    def test_core_rejects_a_version_range_even_with_a_resolved_pin(self):
        self.write(self.root / 'Package.swift', self.manifest().replace(
            f'revision: "{self.revisions["Petrel"]}"', 'from: "4.0.0"'))
        self.write(self.root / 'Package.resolved', json.dumps({
            'pins': [{'identity': 'petrel', 'location': 'https://github.com/joshlacal/Petrel.git',
                      'state': {'revision': self.revisions['Petrel'], 'version': '4.0.0'}}]
        }))
        with self.assertRaisesRegex(ValueError, 'Expected exact version for Petrel'):
            ffi.preflight(self.root)

    def test_rejects_local_only_manifest(self):
        self.write(self.root / 'Package.swift', ffi.local_manifest(self.manifest()))
        with self.assertRaisesRegex(ValueError, 'public URL'):
            ffi.preflight(self.root)

    def test_rejects_three_arm64_cached_variants(self):
        info = {'AvailableLibraries': [{'SupportedPlatform': platform, 'SupportedPlatformVariant': variant,
               'SupportedArchitectures': ['arm64']} for platform, variant in [('ios', ''), ('ios', 'simulator'), ('macos', '')]]}
        with self.assertRaisesRegex(ValueError, 'four XCFramework'):
            ffi.validate_matrix(info)

    def test_rejects_generated_binding_mismatch(self):
        ffi.preflight(self.root)
        self.framework()
        self.write(self.parent / 'catbird-mls/build/bindings/CatbirdMLS.swift', 'different ABI')
        with self.assertRaisesRegex(ValueError, 'Generated Swift differs'):
            ffi.verify(self.root)

    def test_rejects_changed_lock(self):
        ffi.preflight(self.root)
        self.framework()
        self.write(self.parent / 'catbird-mls/Cargo.lock', 'changed resolution')
        with self.assertRaisesRegex(ValueError, 'changed Cargo.lock'):
            ffi.verify(self.root)

    def test_rejects_unpaired_header(self):
        ffi.preflight(self.root)
        framework = self.framework()
        self.write(framework / 'ios-arm64/Headers/CatbirdMLSFFI.h', 'different ABI')
        with self.assertRaisesRegex(ValueError, 'Unpaired FFI header'):
            ffi.verify(self.root)

    def test_public_manifest_rewrite_preserves_dependency_pins(self):
        value = ffi.local_manifest(self.manifest())
        self.write(self.root / 'Package.swift', value)
        self.assertEqual(ffi.sdk_dependency_pin(self.root, 'PetrelCatbird'), self.revisions['PetrelCatbird'])
        self.assertIn('path: "Sources/CatbirdMLSFFI.xcframework"', value)

    def test_provenance_rejects_framework_mutation_after_build(self):
        ffi.preflight(self.root)
        framework = self.framework()
        ffi.verify(self.root)
        self.write(framework / 'ios-arm64/libCatbirdMLSFFI.a', 'changed after verification')
        with self.assertRaisesRegex(ValueError, 'Framework changed'):
            ffi.provenance(self.root)

    def test_provenance_rejects_paired_asset_mutation(self):
        ffi.preflight(self.root)
        self.framework()
        ffi.verify(self.root)
        self.write(self.root / 'release-support/CatbirdMLSFFI.h', 'changed after verification')
        with self.assertRaisesRegex(ValueError, 'Paired release files changed'):
            ffi.provenance(self.root)

    def test_provenance_captures_actual_transitive_resolution(self):
        ffi.preflight(self.root)
        self.framework()
        ffi.verify(self.root)
        pins = {'pins': [{'identity': 'grdb.swift', 'state': {'revision': 'b' * 40}}]}
        for directory in (self.root, self.parent / 'PetrelCatbird'):
            self.write(directory / 'Package.resolved', json.dumps(pins))
        asset = self.root / 'test.zip'
        self.write(asset, 'archive bytes')
        self.write(self.root / 'test.zip.sha256', ffi.sha(asset) + '  test.zip\n')
        with patch.dict(os.environ, {'ASSET_NAME': 'test.zip', 'GITHUB_RUN_ID': '123', 'GITHUB_RUN_ATTEMPT': '1'}), patch.object(ffi, 'run', return_value='recorded version'):
            ffi.provenance(self.root)
        proof = json.loads((self.root / 'release-support/ffi-provenance.json').read_text())
        self.assertEqual(proof['resolved_swift_dependencies']['CatbirdMLSCore']['pins'], pins['pins'])
        self.assertEqual(proof['archive']['sha256'], ffi.sha(asset))


class ParallelMatrixAssemblyGuards(unittest.TestCase):
    SHARDS = (
        ('macos-host-bindings', ('aarch64-apple-darwin',), True),
        ('ios-simulator', ('aarch64-apple-ios-sim', 'x86_64-apple-ios'), False),
        ('maccatalyst', ('aarch64-apple-ios-macabi', 'x86_64-apple-ios-macabi'), False),
        ('ios-device-macos-x64', ('aarch64-apple-ios', 'x86_64-apple-darwin'), False),
    )

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.parent = Path(self.temp.name)
        self.root = self.parent / 'CatbirdMLSCore'
        self.root.mkdir()
        self.revisions = {name: str(i) * 40 for i, name in enumerate(['CatbirdMLSCore', *ffi.REPOSITORIES], 1)}
        self.env = {
            'RELEASE_TAG': 'v1.5.29',
            'GITHUB_SHA': self.revisions['CatbirdMLSCore'],
            'GITHUB_RUN_ID': '987654',
            'GITHUB_RUN_ATTEMPT': '1',
            'IPHONEOS_DEPLOYMENT_TARGET': '18.0',
            'MACOSX_DEPLOYMENT_TARGET': '15.0',
            'OPUS_NO_PKG_CONFIG': '1',
            'CATBIRD_MLS_FEATURES': 'labyrinth',
        }
        self.env.update({env: self.revisions[name] for name, env in ffi.REPOSITORIES.items()})
        self.addCleanup(patch.stopall)
        patch.dict(os.environ, self.env).start()
        for name in ('CATBIRD_MLS_NATIVE_DIR', 'CARGO_TARGET_DIR', 'PETREL_RUST_REF', 'PETREL_CATBIRD_RUST_REF'):
            os.environ.pop(name, None)

        self.lipo_calls = []
        self.xcframework_calls = []
        self.toolchains = {
            'rustc': 'rustc 1.97.1 (fixture)',
            'cargo': 'cargo 1.97.1 (fixture)',
            'xcode': 'Xcode 26.6\nBuild version 17F100',
        }

        def fake_run(*args, cwd=None):
            if args[:2] == ('git', 'rev-parse'):
                return self.revisions[cwd.name]
            if args[:2] == ('git', 'status'):
                return ''
            if args == ('rustc', '--version'):
                return self.toolchains['rustc']
            if args == ('cargo', '--version'):
                return self.toolchains['cargo']
            if args == ('xcodebuild', '-version'):
                return self.toolchains['xcode']
            if args[:2] == ('lipo', '-create'):
                self.lipo_calls.append(args)
                out_index = args.index('-output')
                inputs = [Path(p) for p in args[2:out_index]]
                out_path = Path(args[out_index + 1])
                out_path.parent.mkdir(parents=True, exist_ok=True)
                out_path.write_bytes(b'+'.join(p.read_bytes() for p in inputs))
                return ''
            if args[:2] == ('lipo', '-archs'):
                return 'arm64' if '/ios-arm64/' in args[2] else 'arm64 x86_64'
            if args[:2] == ('xcodebuild', '-create-xcframework'):
                self.xcframework_calls.append(args)
                out_path = Path(args[args.index('-output') + 1])
                out_path.mkdir(parents=True, exist_ok=True)
                entries = []
                # Emit intentionally unsorted libraries to confirm plist normalization.
                variants = [
                    ('macos', '', 'macos-arm64_x86_64', ['arm64', 'x86_64']),
                    ('ios', 'simulator', 'ios-arm64_x86_64-simulator', ['arm64', 'x86_64']),
                    ('ios', 'maccatalyst', 'ios-arm64_x86_64-maccatalyst', ['arm64', 'x86_64']),
                    ('ios', '', 'ios-arm64', ['arm64']),
                ]
                idx = 2
                lib_args = []
                while idx < len(args):
                    if args[idx] == '-library':
                        lib_args.append((Path(args[idx + 1]), Path(args[idx + 3])))
                        idx += 4
                    else:
                        idx += 1
                for (platform, variant, identifier, archs), (lib_src, hdr_src) in zip(reversed(variants), lib_args):
                    dest = out_path / identifier
                    (dest / 'Headers').mkdir(parents=True, exist_ok=True)
                    (dest / 'libCatbirdMLSFFI.a').write_bytes(lib_src.read_bytes())
                    for hdr in hdr_src.iterdir():
                        (dest / 'Headers' / hdr.name).write_bytes(hdr.read_bytes())
                    entries.append({
                        'SupportedPlatform': platform,
                        'SupportedPlatformVariant': variant,
                        'SupportedArchitectures': archs,
                        'LibraryIdentifier': identifier,
                        'LibraryPath': 'libCatbirdMLSFFI.a',
                        'HeadersPath': 'Headers',
                    })
                (out_path / 'Info.plist').write_bytes(plistlib.dumps({'AvailableLibraries': list(reversed(entries))}))
                return ''
            raise AssertionError(args)

        patch.object(ffi, 'run', side_effect=fake_run).start()

        for name in ffi.REPOSITORIES:
            (self.parent / name).mkdir()
        self.write(self.root / 'Package.swift', self.manifest())
        self.write(self.parent / 'PetrelCatbird/Package.swift', self.dependency('Petrel'))
        self.write(self.root / 'Sources/CatbirdMLS/CatbirdMLS.swift', 'reviewed Swift')
        self.write(self.root / '.github/workflows/build-ffi.yml', 'workflow')
        self.write(self.root / 'Scripts/rebuild-ffi.sh', 'rebuild')
        self.write(self.parent / 'catbird-mls/Cargo.toml', '[package]\nname = "catbird_mls"\n')
        self.write(self.parent / 'catbird-mls/Cargo.lock', 'version = 4\n')
        self.write(self.parent / 'catbird-mls/src/lib.rs', 'pub fn f() {}\n')
        self.write(self.parent / 'catbird-mls/create-xcframework.sh', 'native build')
        self.write(self.parent / 'catbird-atproto/Cargo.toml', '[package]\nname = "catbird_atproto"\n')
        self.write(self.parent / 'catbird-atproto/src/lib.rs', 'pub fn a() {}\n')
        self.write(self.parent / 'labyrinth/Cargo.toml', '[workspace]\nmembers = [".", "labyrinth-protocol"]\n')
        self.write(self.parent / 'labyrinth/labyrinth-protocol/Cargo.toml', '[package]\nname = "labyrinth_protocol"\n')
        self.write(self.parent / 'labyrinth/labyrinth-protocol/src/lib.rs', 'pub fn l() {}\n')

    def write(self, path, value):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(value)

    def dependency(self, name):
        return f'.package(url: "https://github.com/joshlacal/{name}.git", revision: "{self.revisions[name]}")'

    def manifest(self):
        return '\n'.join([
            self.dependency('Petrel'),
            self.dependency('PetrelCatbird'),
            '.binaryTarget(name: "CatbirdMLSFFI", url: "https://example.invalid/prior.zip", checksum: "' + 'a' * 64 + '")',
        ])

    def produce_all_slices(self):
        slices_dir = self.parent / 'slices'
        native = self.parent / 'catbird-mls'
        for shard, targets, with_bindings in self.SHARDS:
            for target in targets:
                self.write(native / 'target' / target / 'release' / 'libcatbird_mls.a', f'lib-{target}')
            if with_bindings:
                self.write(native / 'build/bindings/CatbirdMLS.swift', 'reviewed Swift')
                self.write(native / 'build/bindings/CatbirdMLSFFI.h', 'header')
                self.write(native / 'build/bindings/CatbirdMLSFFI.modulemap', 'module')
            ffi.package_slice(self.root, shard, list(targets), slices_dir / f'ffi-slice-{shard}', with_bindings=with_bindings)
        # Clear local native bindings before assemble so assemble must restore them from the verified slice.
        for name in ffi.PAIRED_FILES:
            (native / 'build/bindings' / name).unlink()
        return slices_dir

    def test_package_slice_and_assemble_builds_verified_xcframework(self):
        ffi.preflight(self.root)
        slices_dir = self.produce_all_slices()
        ffi.assemble(self.root, slices_dir)
        ffi.verify(self.root)

        self.assertEqual(len(self.lipo_calls), 3)
        self.assertEqual(len(self.xcframework_calls), 1)
        framework = self.root / 'Sources/CatbirdMLSFFI.xcframework'
        with (framework / 'Info.plist').open('rb') as stream:
            identifiers = [e['LibraryIdentifier'] for e in plistlib.load(stream)['AvailableLibraries']]
        self.assertEqual(identifiers, sorted(identifiers))
        marker = json.loads((framework / 'labyrinth-space-protocol.json').read_text())
        self.assertEqual(marker['protocolVersion'], 20261023)
        self.assertEqual(marker['artifactScope'], 'apple-all-targets')
        self.assertEqual(marker['features'], ['labyrinth'])
        self.assertEqual(len(marker['librarySHA256']), 4)
        self.assertEqual(len(list((self.root / 'release-support/slices').glob('*-manifest.json'))), 4)

    def test_release_workflow_passes_default_features_to_cargo(self):
        workflow = (Path(__file__).parents[2] / '.github/workflows/build-ffi.yml').read_text()
        self.assertIn('CATBIRD_MLS_FEATURES: "labyrinth"', workflow)
        self.assertNotIn('v1.5.49', workflow)
        self.assertNotIn('v1.5.50', workflow)
        self.assertIn('Scripts/build-ffi-slices.sh', workflow)
        builder = (Path(__file__).parents[1] / 'build-ffi-slices.sh').read_text()
        self.assertIn('cargo build --locked --release --target "$target" --features "$CATBIRD_MLS_FEATURES"', builder)

    def test_slice_builder_retries_downloads_before_any_build(self):
        ffi.preflight(self.root)
        log = self.parent / 'calls'
        stub = self.parent / 'bin'
        self.write(stub / 'rustup', f'''#!/bin/bash
echo "rustup $*" >> "{log}"
[ "$(grep -c ^rustup "{log}")" -ge 3 ]
''')
        # Stops the script at the first build: only the order before it matters here.
        self.write(stub / 'cargo', f'''#!/bin/bash
echo "cargo $1" >> "{log}"
[ "$1" = fetch ]
''')
        for tool in ('rustup', 'cargo'):
            (stub / tool).chmod(0o755)
        scripts = Path(__file__).parents[1]
        for name in ('build-ffi-slices.sh', 'ffi-release.py'):
            self.write(self.root / 'Scripts' / name, (scripts / name).read_text())
        result = subprocess.run(
            ['/bin/bash', str(self.root / 'Scripts/build-ffi-slices.sh'), '--output', str(self.parent / 'out'),
             '--shard', 'ios-simulator', '--shard', 'maccatalyst'],
            env={**os.environ, 'PATH': f'{stub}:{os.environ["PATH"]}', 'CATBIRD_MLS_FEATURES': 'labyrinth',
                 'RUSTUP_TOOLCHAIN': '1.0', 'FFI_RETRY_SECONDS': '0'},
            capture_output=True, text=True)
        targets = 'aarch64-apple-ios-sim x86_64-apple-ios aarch64-apple-ios-macabi x86_64-apple-ios-macabi'
        self.assertEqual(log.read_text().splitlines(),
                         [f'rustup target add --toolchain 1.0 {targets}'] * 3 + ['cargo fetch', 'cargo build'],
                         result.stderr)

    def test_package_slice_rejects_binding_drift(self):
        ffi.preflight(self.root)
        native = self.parent / 'catbird-mls'
        self.write(native / 'target/aarch64-apple-darwin/release/libcatbird_mls.a', 'lib')
        self.write(native / 'build/bindings/CatbirdMLS.swift', 'drifted Swift')
        self.write(native / 'build/bindings/CatbirdMLSFFI.h', 'header')
        self.write(native / 'build/bindings/CatbirdMLSFFI.modulemap', 'module')
        with self.assertRaisesRegex(ValueError, 'Generated Swift differs'):
            ffi.package_slice(self.root, 'macos-host-bindings', ['aarch64-apple-darwin'], self.parent / 'out', with_bindings=True)

    def test_package_slice_rejects_missing_labyrinth_or_opus_flag(self):
        ffi.preflight(self.root)
        self.write(self.parent / 'catbird-mls/target/aarch64-apple-ios/release/libcatbird_mls.a', 'lib')
        with patch.dict(os.environ, {'CATBIRD_MLS_FEATURES': ''}):
            with self.assertRaisesRegex(ValueError, 'labyrinth'):
                ffi.package_slice(self.root, 'ios-only', ['aarch64-apple-ios'], self.parent / 'out1')
        with patch.dict(os.environ, {'OPUS_NO_PKG_CONFIG': '0'}):
            with self.assertRaisesRegex(ValueError, 'OPUS_NO_PKG_CONFIG'):
                ffi.package_slice(self.root, 'ios-only', ['aarch64-apple-ios'], self.parent / 'out2')

    def test_assemble_rejects_missing_or_duplicate_target(self):
        ffi.preflight(self.root)
        slices_dir = self.produce_all_slices()
        # Drop one shard
        manifest_path = slices_dir / 'ffi-slice-maccatalyst/slice-manifest.json'
        saved = manifest_path.read_text()
        manifest_path.unlink()
        with self.assertRaisesRegex(ValueError, 'Missing required Apple targets'):
            ffi.assemble(self.root, slices_dir)
        manifest_path.write_text(saved)
        # Duplicate a valid target across two shards
        other_slice = slices_dir / 'ffi-slice-ios-simulator'
        dup_lib = other_slice / 'libs/aarch64-apple-ios-macabi/libcatbird_mls.a'
        self.write(dup_lib, 'lib-aarch64-apple-ios-macabi')
        other_manifest = other_slice / 'slice-manifest.json'
        data = json.loads(other_manifest.read_text())
        data['libs']['aarch64-apple-ios-macabi'] = {
            'path': 'libs/aarch64-apple-ios-macabi/libcatbird_mls.a',
            'sha256': ffi.sha(dup_lib),
            'size_bytes': dup_lib.stat().st_size,
        }
        other_manifest.write_text(json.dumps(data))
        with self.assertRaisesRegex(ValueError, 'Duplicate target'):
            ffi.assemble(self.root, slices_dir)

    def test_assemble_rejects_mismatched_run_or_toolchain_or_tampered_digest(self):
        ffi.preflight(self.root)
        slices_dir = self.produce_all_slices()
        manifest_path = slices_dir / 'ffi-slice-ios-simulator/slice-manifest.json'
        original = json.loads(manifest_path.read_text())

        for label, mutate, regex in (
            ('run_id', lambda d: d['workflow_run'].update({'GITHUB_RUN_ID': '111111'}), 'workflow_run'),
            ('toolchain', lambda d: d['toolchain'].update({'rustc': 'rustc 1.90.0'}), 'toolchain'),
            ('source', lambda d: d['sources'].update({'catbird-mls': 'f' * 40}), 'sources'),
            ('features', lambda d: d.update({'features': ['labyrinth', 'state-v4-compat']}), 'features'),
        ):
            with self.subTest(label=label):
                mutated = json.loads(json.dumps(original))
                mutate(mutated)
                manifest_path.write_text(json.dumps(mutated))
                with self.assertRaisesRegex(ValueError, regex):
                    ffi.assemble(self.root, slices_dir)

        manifest_path.write_text(json.dumps(original))
        lib_path = slices_dir / 'ffi-slice-ios-simulator/libs/x86_64-apple-ios/libcatbird_mls.a'
        orig_len = lib_path.stat().st_size
        lib_path.write_text('short')
        with self.assertRaisesRegex(ValueError, 'size mismatch'):
            ffi.assemble(self.root, slices_dir)
        lib_path.write_text('X' * orig_len)
        with self.assertRaisesRegex(ValueError, 'digest mismatch'):
            ffi.assemble(self.root, slices_dir)

    def test_build_ffi_workflow_matrix_covers_all_required_targets_once(self):
        import re
        workflow_path = Path(__file__).parents[2] / '.github/workflows/build-ffi.yml'
        text = workflow_path.read_text()
        for job_id in ('preflight', 'build-slices', 'assemble'):
            self.assertRegex(text, rf'(?m)^  {re.escape(job_id)}:\s*$')
        shard_blocks = re.findall(
            r'(?ms)^          - shard: ([a-z0-9-]+)\n'
            r'            targets: "([^"]+)"\n'
            r'            generate_bindings: (true|false)\n',
            text,
        )
        self.assertGreaterEqual(len(shard_blocks), 2, 'Expected parallel matrix shards in build-ffi.yml')
        seen_targets = []
        binding_shards = []
        for shard, targets_raw, gen_bindings in shard_blocks:
            targets = targets_raw.split()
            seen_targets.extend(targets)
            if gen_bindings == 'true':
                binding_shards.append((shard, targets))
        self.assertEqual(len(seen_targets), len(set(seen_targets)), 'Duplicate targets in matrix')
        self.assertEqual(set(seen_targets), set(ffi.REQUIRED_TARGETS))
        self.assertEqual(len(binding_shards), 1, 'Expected exactly one shard generating bindings')
        self.assertIn('aarch64-apple-darwin', binding_shards[0][1])
        # The single-runner path builds from ffi-release.py SHARDS; both paths must agree.
        self.assertEqual(
            sorted((shard, tuple(targets.split()), bindings == 'true') for shard, targets, bindings in shard_blocks),
            sorted(ffi.SHARDS),
        )
        self.assertTrue(ffi.SHARDS[0][2], 'The binding shard must build first so drift fails fast')
        # Only one step across the entire workflow may upload the final catbird-mls-ffi artifact,
        # and it must belong to the assemble job.
        self.assertEqual(len(re.findall(r'(?m)^\s+name: catbird-mls-ffi\s*$', text)), 1)
        assemble_section = text.split('\n  assemble:\n', 1)[1]
        self.assertRegex(assemble_section, r'(?m)^\s+name: catbird-mls-ffi\s*$')

    def test_local_release_and_workflow_pin_the_same_swiftformat(self):
        import re
        scripts = Path(__file__).parents[1]
        workflow = (scripts.parent / '.github/workflows/build-ffi.yml').read_text()
        local = (scripts / 'local-ffi-release.sh').read_text()
        builder = (scripts / 'build-ffi-slices.sh').read_text()
        versions = set(re.findall(r'SWIFTFORMAT_VERSION: "([0-9.]+)"', workflow))
        digests = set(re.findall(r'SWIFTFORMAT_SHA256: "([0-9a-f]{64})"', workflow))
        self.assertEqual(len(versions), 1)
        self.assertEqual(len(digests), 1)
        self.assertIn(f'swiftformat_version={versions.pop()}', local)
        self.assertIn(f'swiftformat_sha256={digests.pop()}', local)
        self.assertIn('FFI_SWIFTFORMAT_VERSION:-' + re.search(r'swiftformat_version=([0-9.]+)', local).group(1), builder)

    def test_build_ffi_workflow_defaults_to_one_runner_and_checks_pairs_first(self):
        import re
        text = (Path(__file__).parents[2] / '.github/workflows/build-ffi.yml').read_text()
        runner_mode = text.split('      runner_mode:\n', 1)[1].split('\n\n', 1)[0]
        self.assertIn('default: single', runner_mode)
        self.assertIn('- matrix', runner_mode)
        build_slices = text.split('\n  build-slices:\n', 1)[1].split('\n  assemble:\n', 1)[0]
        self.assertIn("if: inputs.runner_mode == 'matrix'", build_slices)
        assemble_section = text.split('\n  assemble:\n', 1)[1]
        self.assertIn('Scripts/build-ffi-slices.sh', assemble_section)
        # The pair check runs right after the Core checkout, before any input checkout or build.
        preflight_job = text.split('\n  preflight:\n', 1)[1].split('\n  build-slices:\n', 1)[0]
        self.assertLess(preflight_job.index('ffi-release.py check-paired-inputs'),
                        preflight_job.index('repository: joshlacal/catbird-mls'))

    def test_build_ffi_assemble_has_bounded_sccache_and_swiftpm_caches_without_fixture_flags(self):
        text = (Path(__file__).parents[2] / '.github/workflows/build-ffi.yml').read_text()
        # Production and published XCFrameworks must never enable fixture-only paths.
        self.assertNotIn('fixture-public-reads', text)
        self.assertNotIn('catbird_mls_xctest_fixture', text)
        assemble_section = text.split('\n  assemble:\n', 1)[1]
        self.assertIn('path: PetrelCatbird/.build', assemble_section)
        self.assertIn('path: CatbirdMLSCore/.build', assemble_section)
        self.assertIn('SCCACHE_SHA256:', assemble_section)
        self.assertIn('SCCACHE_CACHE_SIZE=', assemble_section)
        self.assertIn('RUSTC_WRAPPER=', assemble_section)
        self.assertIn('path: ~/.cache/sccache', assemble_section)
        self.assertIn('actions/cache/restore@', assemble_section)
        self.assertIn('actions/cache/save@', assemble_section)

    def test_nightly_workflow_splits_cache_restore_save_and_guards_fixture_patches(self):
        text = (Path(__file__).parents[2] / '.github/workflows/nightly-local-ffi.yml').read_text()
        self.assertNotIn('uses: actions/cache@', text)
        self.assertEqual(text.count('uses: actions/cache/restore@'), 2)
        self.assertEqual(text.count('uses: actions/cache/save@'), 2)
        self.assertIn("if: always() && !cancelled() && steps.cargo-cache.outputs.cache-hit != 'true' && steps.build-rust.outcome == 'success'", text)
        self.assertIn("if: always() && !cancelled() && steps.swiftpm-cache.outputs.cache-hit != 'true' && steps.swift-tests.outcome != 'skipped'", text)
        # Both fixture patches must remain guarded by source checks so they auto-skip when upstream pins include them.
        self.assertIn("if ! grep -q '^fixture-public-reads' Cargo.toml; then", text)
        self.assertIn('nightly-fixture-public-reads.patch', text)
        self.assertIn("if grep -q 'fixture.is_some() || cfg!(test)' src/client/public_read.rs; then", text)
        self.assertIn('nightly-fixture-public-reads-batch.patch', text)


if __name__ == '__main__':
    unittest.main()
