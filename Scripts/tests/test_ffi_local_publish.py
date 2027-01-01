import contextlib
import copy
import hashlib
import importlib.util
import io
import json
from pathlib import Path
import re
import tempfile
import unittest
from unittest.mock import patch
import zipfile

SCRIPTS = Path(__file__).parents[1]
spec = importlib.util.spec_from_file_location('publish_local_ffi', SCRIPTS / 'publish-local-ffi.py')
p = importlib.util.module_from_spec(spec)
spec.loader.exec_module(p)

RUN = 'local-20270101T071548Z'
TAG = 'v1.5.64'


def digest(data):
    return hashlib.sha256(data).hexdigest()


def zip_bytes(files):
    data = io.BytesIO()
    with zipfile.ZipFile(data, 'w') as archive:
        for name, body in files.items():
            archive.writestr(name, body)
    return data.getvalue()


class LocalPublication(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.candidate = self.root / 'candidate'
        core = self.candidate / 'CatbirdMLSCore'
        support = core / 'release-support'
        support.mkdir(parents=True)
        sources = {name: format(i, 'x') * 40 for i, name in enumerate(p.CHECKOUTS, 1)}
        framework = {'Info.plist': b'plist fixture'}
        paired = {name: name.encode() for name in p.ffi.PAIRED_FILES}
        self.binary = zip_bytes({'CatbirdMLSFFI.xcframework/' + k: v for k, v in framework.items()})
        sha = digest(self.binary)
        resolved = json.dumps({'pins': [{'identity': 'dependency'}]}).encode()
        names = ('CatbirdMLSCore', 'PetrelCatbird')
        proof = {
            'inputs': {'sources': sources, 'release_tag': TAG, 'committed_swift_sha256': digest(paired['CatbirdMLS.swift'])},
            'workflow_run': {'GITHUB_RUN_ID': RUN, 'GITHUB_RUN_ATTEMPT': '1', 'GITHUB_SHA': sources['CatbirdMLSCore']},
            'archive': {'name': p.ARCHIVE, 'size_bytes': len(self.binary), 'sha256': sha},
            'verification': {
                'libraries': [{'SupportedPlatform': platform, 'SupportedPlatformVariant': variant,
                               'SupportedArchitectures': sorted(archs)} for (platform, variant), archs in p.ffi.MATRIX.items()],
                'framework_sha256': {k: digest(v) for k, v in framework.items()},
                'paired_files_sha256': {k: digest(v) for k, v in paired.items()},
            },
            'resolved_swift_dependencies': {n: {'sha256': digest(resolved), 'pins': json.loads(resolved)['pins']} for n in names},
        }
        (core / p.ARCHIVE).write_bytes(self.binary)
        (core / (p.ARCHIVE + '.sha256')).write_text(f'{sha}  {p.ARCHIVE}\n')
        (support / 'ffi-provenance.json').write_text(json.dumps(proof))
        for name, body in paired.items():
            (support / name).write_bytes(body)
        for name in names:
            (support / (name + '.Package.resolved')).write_bytes(resolved)
        self.expected = {'source_run_id': RUN, 'source_run_attempt': 1, 'release_tag': TAG, 'sources': sources, 'archive_sha256': sha}
        self.log = self.candidate / 'local-ffi-release.log'
        self.log.write_text(self.build_log())

    def build_log(self):
        tests = ("Test Suite 'X.xctest' passed at now.\n\t Executed 3 tests, with 0 failures (0 unexpected) in 0.1 seconds\n"
                 'Test run with 5 tests in 2 suites passed after 0.1 seconds.\n')
        bodies = {
            p.OVERLAY_STEP: tests,
            p.PACKAGE_STEP: tests + 'Swift tests passed with 19 exclusions\n',
            'Done': f"Candidate: /Users/someone/secret/{p.ARCHIVE}\n{self.expected['archive_sha256']}  {p.ARCHIVE}\nProvenance: x (run {RUN})\n",
        }
        text = 'Work directory: /Users/someone/secret\n'
        text += ''.join(f"Fetched {repo}@{self.expected['sources'][name]} -> {path}\n" for name, (repo, path) in p.CHECKOUTS.items())
        return text + ''.join(f'\n==> {step} ({i} min elapsed)\n{bodies.get(step, "")}' for i, step in enumerate(p.STEPS))

    def verify(self, expected=None):
        workspace = Path(tempfile.mkdtemp(dir=self.root))
        with contextlib.redirect_stdout(io.StringIO()):
            return workspace, *p.verify_candidate(expected or self.expected, self.candidate, workspace)

    def test_complete_local_build_passes_without_publishing_local_paths(self):
        workspace, receipt, summary = self.verify()
        self.assertEqual(receipt['build_origin'], 'local-mac')
        self.assertNotIn('artifact_id', receipt)
        self.assertEqual(summary['tests']['CatbirdMLSCore']['swift_testing'], [5])
        self.assertEqual(sorted(path.name for path in (workspace / 'metadata').iterdir()), sorted(p.ASSETS))
        published = (workspace / 'metadata/local-qualification.json').read_text() + p.release_notes(receipt, summary)
        self.assertNotIn('/Users/', published)

    def test_rejects_incomplete_or_mismatched_build_logs(self):
        good = self.log.read_text()
        cases = {
            'skipped overlay tests': good.replace(p.OVERLAY_STEP, 'Something else'),
            'unfinished run': good.split('\n==> Done')[0],
            'repeated run': good + good,
            'other source': good.replace('Fetched labyrinth@', 'Fetched labyrinth@0'),
            'other archive': good.replace(self.expected['archive_sha256'], 'e' * 64),
            'other run': good.replace(f'(run {RUN})', '(run local-20270102T000000Z)'),
            'core tests not run': good.replace('Swift tests passed with 19 exclusions\n', ''),
            'XCTest failure': good.replace('with 0 failures', 'with 1 failure', 1),
            'no Swift Testing': re.sub(r'Test run with 5', 'Test run with 0', good),
        }
        for name, text in cases.items():
            self.log.write_text(text)
            with self.subTest(name), self.assertRaises(ValueError):
                self.verify()

    def test_rejects_remote_or_malformed_run_ids(self):
        for run_id in (53105636522, 'local', RUN + 'x'):
            with self.subTest(run_id), self.assertRaisesRegex(ValueError, 'local build'):
                self.verify({**self.expected, 'source_run_id': run_id})

    def test_rejects_changed_archive_or_pinned_sources(self):
        expected = copy.deepcopy(self.expected)
        expected['sources']['labyrinth'] = 'f' * 40
        with self.assertRaises(ValueError):
            self.verify(expected)
        (self.candidate / 'CatbirdMLSCore' / p.ARCHIVE).write_bytes(self.binary + b'x')
        with self.assertRaisesRegex(ValueError, 'size mismatch'):
            self.verify()

    def test_rejects_macos_metadata_files_in_the_archive(self):
        archive = zip_bytes({'CatbirdMLSFFI.xcframework/Info.plist': b'plist fixture', 'CatbirdMLSFFI.xcframework/._Info.plist': b'x'})
        core = self.candidate / 'CatbirdMLSCore'
        old, new = self.expected['archive_sha256'], digest(archive)
        (core / p.ARCHIVE).write_bytes(archive)
        for path in (core / (p.ARCHIVE + '.sha256'), core / 'release-support/ffi-provenance.json', self.log):
            path.write_text(path.read_text().replace(old, new).replace(f'"size_bytes": {len(self.binary)}', f'"size_bytes": {len(archive)}'))
        with self.assertRaisesRegex(ValueError, 'Archived framework differs'):
            self.verify({**self.expected, 'archive_sha256': new})

    def release(self, paths, **changes):
        return {'tag_name': TAG, 'assets': [
            {'name': f.name, 'state': 'uploaded', 'size': f.stat().st_size, 'digest': 'sha256:' + p.ffi.sha(f), **changes} for f in paths]}

    def run_publish(self, releases, tag_sha='a' * 40, body=None):
        paths = [self.candidate / 'CatbirdMLSCore' / p.ARCHIVE]
        calls = []
        with patch.object(p, 'find_release', side_effect=releases(paths)), \
                patch.object(p, 'find_tag', return_value={'object': {'type': 'commit', 'sha': tag_sha, 'url': 'x'}}), \
                patch.object(p.subprocess, 'check_call', side_effect=lambda args: calls.append(args[:3])), \
                patch.object(p.urllib.request, 'urlopen', return_value=io.BytesIO(body or self.binary)):
            try:
                p.publish(TAG, 'a' * 40, paths, self.log)
            finally:
                self.calls = calls

    def test_publishes_only_after_the_draft_matches(self):
        self.run_publish(lambda paths: [None, self.release(paths)])
        self.assertEqual(self.calls, [('gh', 'release', 'create'), ('gh', 'release', 'edit')])

    def test_leaves_a_draft_when_an_upload_or_the_tag_differs(self):
        for name, arguments in {
            'digest': {'releases': lambda paths: [None, self.release(paths, digest='sha256:' + 'e' * 64)]},
            'missing digest': {'releases': lambda paths: [None, self.release(paths, digest=None)]},
            'missing file': {'releases': lambda paths: [None, self.release([])]},
            'moved tag': {'releases': lambda paths: [None, self.release(paths)], 'tag_sha': 'b' * 40},
        }.items():
            with self.subTest(name), self.assertRaises(ValueError):
                self.run_publish(**arguments)
            self.assertEqual(self.calls, [('gh', 'release', 'create')])

    def test_never_replaces_a_release_and_checks_the_public_download(self):
        with self.assertRaisesRegex(ValueError, 'already exists'):
            self.run_publish(lambda paths: [self.release(paths)])
        self.assertEqual(self.calls, [])
        with self.assertRaisesRegex(ValueError, 'Public download'):
            self.run_publish(lambda paths: [None, self.release(paths)], body=b'other')

    def test_requires_the_release_commits_own_scripts(self):
        target = self.root / 'target'
        for name in p.PUBLISHING_SCRIPTS:
            (target / name).parent.mkdir(parents=True, exist_ok=True)
            (target / name).write_bytes((p.ROOT / name).read_bytes())
        p.check_scripts(target)
        (target / p.PUBLISHING_SCRIPTS[1]).write_text('changed')
        with self.assertRaisesRegex(ValueError, 'differs from the release commit'):
            p.check_scripts(target)

    def test_step_names_match_the_build_script(self):
        script = (SCRIPTS / 'local-ffi-release.sh').read_text()
        self.assertEqual(tuple(re.findall(r'(?m)^\s*step "([^"]+)"', script)), p.STEPS)


if __name__ == '__main__':
    unittest.main()
