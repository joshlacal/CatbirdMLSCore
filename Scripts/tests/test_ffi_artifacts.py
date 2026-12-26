import copy
import contextlib
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
import zipfile

spec = importlib.util.spec_from_file_location('ffi_artifacts', Path(__file__).parents[1] / 'ffi-artifacts.py')
artifact_module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(artifact_module)
a = artifact_module


class ArtifactGuards(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.workspace = Path(self.temp.name)
        self.expected = {'source_run_id': 123, 'source_run_attempt': 1, 'release_tag': 'v1.5.18', 'artifact_name': 'catbird-mls-ffi',
                         'sources': {name: str(i) * 40 for i, name in enumerate(['CatbirdMLSCore', 'catbird-mls', 'catbird-atproto', 'Petrel', 'PetrelCatbird'], 1)}}
        self.run = {'id': 123, 'head_sha': '1' * 40, 'run_attempt': 1, 'status': 'completed', 'conclusion': 'success', 'path': '.github/workflows/build-ffi.yml'}
        self.artifact = {'id': 456, 'name': 'catbird-mls-ffi', 'expired': False, 'workflow_run': {'id': 123, 'head_sha': '1' * 40}}

    def digest(self, data):
        return hashlib.sha256(data).hexdigest()

    def zip_bytes(self, files):
        data = io.BytesIO()
        with zipfile.ZipFile(data, 'w') as z:
            for name, body in files.items():
                z.writestr(name, body)
        return data.getvalue()

    def build_fixture(self, mutate=None, features=None):
        framework = {'Info.plist': b'plist fixture'}
        paired = {'CatbirdMLS.swift': b'Swift fixture', 'CatbirdMLSFFI.h': b'header fixture', 'CatbirdMLSFFI.modulemap': b'module fixture'}
        if features is not None:
            framework['labyrinth-space-protocol.json'] = json.dumps({'features': features}).encode()
        binary = self.zip_bytes({'CatbirdMLSFFI.xcframework/' + k: v for k, v in framework.items()})
        resolved = json.dumps({'pins': [{'identity': 'dependency', 'state': {'revision': 'f' * 40}}]}).encode()
        libraries = [{'SupportedPlatform': p, 'SupportedPlatformVariant': v, 'SupportedArchitectures': sorted(archs)} for (p, v), archs in a.ffi.MATRIX.items()]
        proof = {'inputs': {'sources': self.expected['sources'], 'release_tag': self.expected['release_tag'], 'committed_swift_sha256': self.digest(paired['CatbirdMLS.swift'])},
                 'workflow_run': {'GITHUB_RUN_ID': '123', 'GITHUB_RUN_ATTEMPT': '1', 'GITHUB_SHA': '1' * 40},
                 'archive': {'name': 'CatbirdMLSFFI.xcframework.zip', 'size_bytes': len(binary), 'sha256': self.digest(binary)},
                 'verification': {'libraries': libraries, 'framework_sha256': {k: self.digest(v) for k, v in framework.items()}, 'paired_files_sha256': {k: self.digest(v) for k, v in paired.items()}},
                 'resolved_swift_dependencies': {name: {'sha256': self.digest(resolved), 'pins': json.loads(resolved)['pins']} for name in ('CatbirdMLSCore', 'PetrelCatbird')}}
        if features is not None:
            proof['inputs']['features'] = features
        if mutate:
            mutate(proof)
        files = {'CatbirdMLSFFI.xcframework.zip': binary, 'CatbirdMLSFFI.xcframework.zip.sha256': self.digest(binary) + '  CatbirdMLSFFI.xcframework.zip\n', 'release-support/ffi-provenance.json': json.dumps(proof)}
        files.update({'release-support/' + k: v for k, v in paired.items()})
        files.update({'release-support/' + name + '.Package.resolved': resolved for name in ('CatbirdMLSCore', 'PetrelCatbird')})
        outer = self.zip_bytes(files)
        (self.workspace / 'build-artifact.zip').write_bytes(outer)
        self.artifact['digest'] = 'sha256:' + self.digest(outer)
        return proof

    def verify(self):
        with contextlib.redirect_stdout(io.StringIO()):
            return a.verify(self.expected, self.run, self.artifact, self.workspace)

    def test_valid_pinned_artifact_emits_small_metadata(self):
        self.build_fixture()
        self.assertEqual(a.checked_run(self.expected, self.run, {'artifacts': [self.artifact]})['id'], 456)
        receipt = self.verify()
        self.assertEqual(receipt['artifact_id'], 456)
        self.assertFalse((self.workspace / 'metadata/CatbirdMLSFFI.xcframework.zip').exists())
        self.assertTrue((self.workspace / 'metadata/ffi-provenance.json').exists())

    def test_staged_receipt_records_verified_features(self):
        self.expected['release_tag'] = 'v1.5.49'
        features = ['labyrinth', 'state-v4-compat']
        self.build_fixture(features=features)
        self.assertEqual(self.verify()['features'], features)

    def test_rejects_staged_artifact_without_writer_evidence(self):
        self.expected['release_tag'] = 'v1.5.49'
        self.build_fixture()
        with self.assertRaisesRegex(ValueError, 'state-v4-compat'):
            self.verify()

    def test_rejects_default_writer_despite_staged_provenance(self):
        self.expected['release_tag'] = 'v1.5.49'

        def claim_staged(proof):
            proof['inputs']['features'] = ['labyrinth', 'state-v4-compat']

        self.build_fixture(claim_staged, features=['labyrinth'])
        with self.assertRaisesRegex(ValueError, 'framework features'):
            self.verify()

    def test_staged_publication_rejects_receipt_without_writer(self):
        self.expected['release_tag'] = 'v1.5.49'
        with self.assertRaisesRegex(ValueError, 'state-v4-compat'):
            a.publication(self.workspace, self.expected, {'features': ['labyrinth']}, 'a' * 40, {})

    def test_rejects_unsuccessful_or_wrong_run(self):
        self.build_fixture()
        for change in ({'conclusion': 'failure'}, {'head_sha': 'e' * 40}, {'run_attempt': 2}, {'path': 'other.yml'}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                a.checked_run(self.expected, {**self.run, **change}, {'artifacts': [self.artifact]})

    def test_rejects_changed_outer_archive(self):
        self.build_fixture()
        with (self.workspace / 'build-artifact.zip').open('ab') as stream:
            stream.write(b'changed')
        with self.assertRaisesRegex(ValueError, 'artifact digest mismatch'):
            self.verify()

    def test_rejects_any_mismatched_source_revision(self):
        def mutate(proof):
            proof['inputs']['sources'] = {**proof['inputs']['sources'], 'catbird-atproto': 'e' * 40}
        self.build_fixture(mutate)
        with self.assertRaisesRegex(ValueError, 'source revisions mismatch'):
            self.verify()

    def test_rejects_wrong_framework_contents(self):
        self.build_fixture(lambda p: p['verification']['framework_sha256'].update({'Info.plist': 'f' * 64}))
        with self.assertRaisesRegex(ValueError, 'Archived framework differs'):
            self.verify()

    def test_rejects_archive_traversal(self):
        data = io.BytesIO(self.zip_bytes({'../escape': b'x'}))
        with zipfile.ZipFile(data) as z, self.assertRaisesRegex(ValueError, 'Unsafe archive path'):
            list(a.safe_members(z))

    def test_final_publication_requires_manifest_pair_and_existing_exact_tag(self):
        self.build_fixture()
        receipt = self.verify()
        root = self.workspace / 'final'
        binding = root / 'Sources/CatbirdMLS/CatbirdMLS.swift'
        binding.parent.mkdir(parents=True)
        binding.write_bytes(b'Swift fixture')
        manifest = '\n'.join([f'.package(url: "https://github.com/joshlacal/{name}.git", revision: "{self.expected["sources"][name]}")' for name in ('Petrel', 'PetrelCatbird')])
        manifest += '\n.binaryTarget(name: "CatbirdMLSFFI", url: "https://github.com/joshlacal/CatbirdMLSCore/releases/download/v1.5.18/CatbirdMLSFFI.xcframework.zip", checksum: "' + receipt['archive_sha256'] + '")'
        (root / 'Package.swift').write_text(manifest)
        checksum = root / 'CatbirdMLSFFI.xcframework.zip.sha256'
        verified_checksum = (self.workspace / 'metadata' / checksum.name).read_bytes()
        checksum.write_bytes(verified_checksum)
        self.expected.update(generated_swift_sha256=receipt['metadata_files_sha256']['CatbirdMLS.swift'], archive_sha256=receipt['archive_sha256'])
        final = 'a' * 40
        tag = {'ref': 'refs/tags/v1.5.18', 'object': {'type': 'commit', 'sha': final}}
        git_ok = [final, '', '', '', '']
        with patch.object(a.ffi, 'run', side_effect=git_ok):
            a.publication(root, self.expected, receipt, final, tag)
        checksum.write_text('0' * 64 + '  CatbirdMLSFFI.xcframework.zip\n')
        with patch.object(a.ffi, 'run', side_effect=git_ok), self.assertRaisesRegex(ValueError, 'Final archive checksum file'):
            a.publication(root, self.expected, receipt, final, tag)
        checksum.write_bytes(verified_checksum)
        with self.assertRaisesRegex(ValueError, 'does not name final commit'):
            a.publication(root, self.expected, receipt, final, {**tag, 'object': {'type': 'commit', 'sha': 'b' * 40}})
        (root / 'Package.swift').write_text(manifest.replace(receipt['archive_sha256'], 'e' * 64))
        with patch.object(a.ffi, 'run', side_effect=git_ok), self.assertRaisesRegex(ValueError, 'public binary target'):
            a.publication(root, self.expected, receipt, final, tag)

    def _git(self, repo, *args):
        env = {
            **os.environ,
            'GIT_AUTHOR_NAME': 'Test',
            'GIT_AUTHOR_EMAIL': 'test@example.com',
            'GIT_COMMITTER_NAME': 'Test',
            'GIT_COMMITTER_EMAIL': 'test@example.com',
        }
        return subprocess.check_output(('git', *args), cwd=repo, env=env, text=True).strip()

    def _init_release_repo(self, repo, receipt):
        repo.mkdir(parents=True)
        self._git(repo, 'init', '-b', 'main')
        binding = repo / 'Sources/CatbirdMLS/CatbirdMLS.swift'
        binding.parent.mkdir(parents=True)
        binding.write_bytes(b'Swift fixture')
        tests_file = repo / 'Tests/Placeholder.swift'
        tests_file.parent.mkdir(parents=True)
        tests_file.write_text('// test\n')
        self._git(repo, 'add', '.')
        self._git(repo, 'commit', '-m', 'source commit')
        source_sha = self._git(repo, 'rev-parse', 'HEAD')

        manifest = '\n'.join([
            f'.package(url: "https://github.com/joshlacal/{name}.git", revision: "{self.expected["sources"][name]}")'
            for name in ('Petrel', 'PetrelCatbird')
        ])
        manifest += (
            '\n.binaryTarget(name: "CatbirdMLSFFI", '
            'url: "https://github.com/joshlacal/CatbirdMLSCore/releases/download/v1.5.18/CatbirdMLSFFI.xcframework.zip", '
            f'checksum: "{receipt["archive_sha256"]}")\n'
        )
        (repo / 'Package.swift').write_text(manifest)
        (repo / 'CatbirdMLSFFI.xcframework.zip.sha256').write_bytes(
            (self.workspace / 'metadata/CatbirdMLSFFI.xcframework.zip.sha256').read_bytes()
        )
        self._git(repo, 'add', '.')
        self._git(repo, 'commit', '-m', 'final release commit')
        final_sha = self._git(repo, 'rev-parse', 'HEAD')
        self._git(repo, 'update-ref', 'refs/remotes/origin/main', final_sha)
        return source_sha, final_sha

    def test_publication_rejects_non_ancestor_commits_and_missing_origin_main(self):
        self.build_fixture()
        receipt = self.verify()
        repo = self.workspace / 'release-repo'
        source_sha, final_sha = self._init_release_repo(repo, receipt)
        expected = copy.deepcopy(self.expected)
        expected['sources']['CatbirdMLSCore'] = source_sha
        expected.update(
            generated_swift_sha256=receipt['metadata_files_sha256']['CatbirdMLS.swift'],
            archive_sha256=receipt['archive_sha256'],
        )
        tag = {'ref': 'refs/tags/v1.5.18', 'object': {'type': 'commit', 'sha': final_sha}}

        # Valid ancestor commits on origin/main pass.
        a.publication(repo, expected, receipt, final_sha, tag)

        # Off-main final commit is rejected.
        self._git(repo, 'checkout', '-b', 'untrusted-branch', final_sha)
        (repo / 'Package.swift').write_text((repo / 'Package.swift').read_text() + '// off-main\n')
        self._git(repo, 'add', 'Package.swift')
        self._git(repo, 'commit', '-m', 'off-main final commit')
        off_main_sha = self._git(repo, 'rev-parse', 'HEAD')
        off_main_tag = {'ref': 'refs/tags/v1.5.18', 'object': {'type': 'commit', 'sha': off_main_sha}}
        with self.assertRaisesRegex(ValueError, 'Final commit .* is not an ancestor of origin/main'):
            a.publication(repo, expected, receipt, off_main_sha, off_main_tag)

        # Off-main source commit is rejected even if final_sha is on origin/main.
        self._git(repo, 'checkout', 'main')
        expected_bad_source = copy.deepcopy(expected)
        expected_bad_source['sources']['CatbirdMLSCore'] = off_main_sha
        with self.assertRaisesRegex(ValueError, 'Source commit .* is not an ancestor of origin/main'):
            a.publication(repo, expected_bad_source, receipt, final_sha, tag)

        # Missing refs/remotes/origin/main is rejected.
        self._git(repo, 'update-ref', '-d', 'refs/remotes/origin/main')
        with self.assertRaisesRegex(ValueError, 'Missing refs/remotes/origin/main'):
            a.publication(repo, expected, receipt, final_sha, tag)

    def test_target_root_isolation_does_not_load_code_from_target(self):
        self.build_fixture()
        target_root = self.workspace / 'target-checkout'
        (target_root / 'Scripts').mkdir(parents=True)
        (target_root / 'Scripts/ffi-release-inputs.json').write_text(json.dumps(self.expected))
        sentinel = self.workspace / 'poisoned.txt'
        (target_root / 'Scripts/ffi-release.py').write_text(
            f'from pathlib import Path\nPath({str(sentinel)!r}).write_text("pwned")\nraise RuntimeError("should never execute")\n'
        )
        work = self.workspace / 'work'
        work.mkdir()
        (work / 'source-run.json').write_text(json.dumps(self.run))
        (work / 'source-artifacts.json').write_text(json.dumps({'artifacts': [self.artifact]}))
        (work / 'build-artifact.zip').write_bytes((self.workspace / 'build-artifact.zip').read_bytes())

        script_path = Path(__file__).parents[1] / 'ffi-artifacts.py'
        selected = subprocess.check_output(
            [sys.executable, str(script_path), 'select', '--target-root', str(target_root), '--workspace', str(work)],
            text=True,
        ).strip()
        self.assertEqual(selected, '456')
        self.assertFalse(sentinel.exists())

        subprocess.check_call(
            [sys.executable, str(script_path), 'verify', '--target-root', str(target_root), '--workspace', str(work)],
            stdout=subprocess.DEVNULL,
        )
        self.assertFalse(sentinel.exists())
        self.assertTrue((work / 'metadata/handoff-receipt.json').is_file())


if __name__ == '__main__':
    unittest.main()
