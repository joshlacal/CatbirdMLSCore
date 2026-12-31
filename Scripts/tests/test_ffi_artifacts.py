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

    def test_receipt_records_verified_features_when_present(self):
        features = ['labyrinth']
        self.build_fixture(features=features)
        self.assertEqual(self.verify()['features'], features)

    def test_rejects_mismatched_framework_features(self):
        def claim_extra_feature(proof):
            proof['inputs']['features'] = ['labyrinth', 'extra']

        self.build_fixture(claim_extra_feature, features=['labyrinth'])
        with self.assertRaisesRegex(ValueError, 'framework features'):
            self.verify()

    def _open_release_pr(self, final_sha, *, state='open', base_ref='main', base_repo='joshlacal/CatbirdMLSCore', head_repo='joshlacal/CatbirdMLSCore', head_ref='claude/ffi-v1.5.18'):
        return {
            'number': 120,
            'state': state,
            'base': {'ref': base_ref, 'repo': {'full_name': base_repo}},
            'head': {
                'ref': head_ref,
                'sha': final_sha,
                'repo': None if head_repo is None else {'full_name': head_repo},
            },
        }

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
        open_prs = [self._open_release_pr(final)]
        git_ok = [final, '', 'b' * 40, '', '']
        with patch.object(a.ffi, 'run', side_effect=git_ok):
            a.publication(root, self.expected, receipt, final, tag, open_prs)

        exact_manifest = manifest
        pins = []
        for name in ('Petrel', 'PetrelCatbird'):
            revision = self.expected['sources'][name]
            exact_manifest = exact_manifest.replace(f'revision: "{revision}"', 'exact: "4.0.0"')
            pins.append({
                'identity': name.lower(),
                'location': f'https://github.com/joshlacal/{name}.git',
                'state': {'revision': revision, 'version': '4.0.0'},
            })
        (root / 'Package.swift').write_text(exact_manifest)
        (root / 'Package.resolved').write_text(json.dumps({'pins': pins}))
        with patch.object(a.ffi, 'run', side_effect=git_ok):
            a.publication(root, self.expected, receipt, final, tag, open_prs)
        (root / 'Package.swift').write_text(manifest)

        checksum.write_text('0' * 64 + '  CatbirdMLSFFI.xcframework.zip\n')
        with patch.object(a.ffi, 'run', side_effect=git_ok), self.assertRaisesRegex(ValueError, 'Final archive checksum file'):
            a.publication(root, self.expected, receipt, final, tag, open_prs)
        checksum.write_bytes(verified_checksum)
        with self.assertRaisesRegex(ValueError, 'does not name final commit'):
            a.publication(root, self.expected, receipt, final, {**tag, 'object': {'type': 'commit', 'sha': 'b' * 40}}, open_prs)
        (root / 'Package.swift').write_text(manifest.replace(receipt['archive_sha256'], 'e' * 64))
        with patch.object(a.ffi, 'run', side_effect=git_ok), self.assertRaisesRegex(ValueError, 'public binary target'):
            a.publication(root, self.expected, receipt, final, tag, open_prs)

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
        (repo / 'README.md').write_text('base main\n')
        self._git(repo, 'add', 'README.md')
        self._git(repo, 'commit', '-m', 'base main commit')
        base_main_sha = self._git(repo, 'rev-parse', 'HEAD')

        # Advance main independently to confirm a release PR based on an earlier main commit still passes.
        (repo / 'README.md').write_text('base main\nindependent change\n')
        self._git(repo, 'add', 'README.md')
        self._git(repo, 'commit', '-m', 'independent main commit')
        advanced_main_sha = self._git(repo, 'rev-parse', 'HEAD')
        self._git(repo, 'update-ref', 'refs/remotes/origin/main', advanced_main_sha)

        # Create the unmerged release PR branch from base_main_sha: source commit -> final release commit.
        self._git(repo, 'checkout', '-b', 'claude/ffi-v1.5.18', base_main_sha)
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
        return source_sha, final_sha

    def test_publication_requires_open_same_repo_release_pr_and_commit_lineage(self):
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
        valid_prs = [self._open_release_pr(final_sha)]

        # Unmerged release PR branch head (ahead of origin/main) passes when backed by an open same-repo PR based on main.
        a.publication(repo, expected, receipt, final_sha, tag, valid_prs)

        # Missing / closed / fork / wrong-base / wrong-head PRs are all rejected.
        invalid_pr_cases = [
            ('no_open_prs', []),
            ('closed_pr', [self._open_release_pr(final_sha, state='closed')]),
            ('fork_pr', [self._open_release_pr(final_sha, head_repo='attacker/CatbirdMLSCore')]),
            ('deleted_fork_pr', [self._open_release_pr(final_sha, head_repo=None)]),
            ('wrong_base_branch', [self._open_release_pr(final_sha, base_ref='release-prep')]),
            ('wrong_base_repo', [self._open_release_pr(final_sha, base_repo='other/CatbirdMLSCore')]),
            ('mismatched_head_sha', [self._open_release_pr(source_sha)]),
            ('head_ref_is_main', [self._open_release_pr(final_sha, head_ref='main')]),
        ]
        for case_name, prs in invalid_pr_cases:
            with self.subTest(case=case_name), self.assertRaisesRegex(ValueError, 'open same-repository PR based on main'):
                a.publication(repo, expected, receipt, final_sha, tag, prs)

        # Unrelated source commit not in final_sha's ancestry is rejected.
        self._git(repo, 'checkout', '-b', 'side-branch', 'refs/remotes/origin/main')
        (repo / 'README.md').write_text('side branch\n')
        self._git(repo, 'add', 'README.md')
        self._git(repo, 'commit', '-m', 'unrelated source commit')
        unrelated_source_sha = self._git(repo, 'rev-parse', 'HEAD')
        self._git(repo, 'checkout', 'claude/ffi-v1.5.18')
        expected_bad_source = copy.deepcopy(expected)
        expected_bad_source['sources']['CatbirdMLSCore'] = unrelated_source_sha
        with self.assertRaisesRegex(ValueError, 'Source commit .* is not an ancestor of final commit'):
            a.publication(repo, expected_bad_source, receipt, final_sha, tag, valid_prs)

        # Orphan final commit with no shared history with origin/main is rejected.
        self._git(repo, 'checkout', '--orphan', 'orphan-release')
        self._git(repo, 'commit', '-m', 'orphan commit')
        orphan_sha = self._git(repo, 'rev-parse', 'HEAD')
        orphan_tag = {'ref': 'refs/tags/v1.5.18', 'object': {'type': 'commit', 'sha': orphan_sha}}
        with self.assertRaisesRegex(ValueError, 'does not share history with origin/main'):
            a.publication(repo, expected, receipt, orphan_sha, orphan_tag, [self._open_release_pr(orphan_sha)])

        # Missing refs/remotes/origin/main is rejected.
        self._git(repo, 'checkout', 'claude/ffi-v1.5.18')
        self._git(repo, 'update-ref', '-d', 'refs/remotes/origin/main')
        with self.assertRaisesRegex(ValueError, 'Missing refs/remotes/origin/main'):
            a.publication(repo, expected, receipt, final_sha, tag, valid_prs)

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
