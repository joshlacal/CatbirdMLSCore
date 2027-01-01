#!/usr/bin/env python3
"""Check, and with --publish release, a CatbirdMLSFFI build made by local-ffi-release.sh.

Without --publish nothing outside the work directory changes. The same checks as
publish-verified-ffi.yml apply: source commits, paired bindings, framework digests,
the pinned package manifest, the open release PR and the existing version tag. The
build log must also show a complete run with the Swift tests. This script never
creates or moves a tag.

  Scripts/publish-local-ffi.py --candidate DIR --final-commit SHA            # check
  Scripts/publish-local-ffi.py --candidate DIR --final-commit SHA --publish  # release

DIR is the --workdir of local-ffi-release.sh. Publishing needs Josh's approval.
"""
import argparse
import importlib.util
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import urllib.request

ROOT = Path(__file__).resolve().parent.parent
spec = importlib.util.spec_from_file_location('ffi_artifacts', ROOT / 'Scripts/ffi-artifacts.py')
artifacts = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = artifacts
spec.loader.exec_module(artifacts)
ffi = artifacts.ffi

REPOSITORY = 'joshlacal/CatbirdMLSCore'
ARCHIVE = 'CatbirdMLSFFI.xcframework.zip'
LOCAL_RUN_ID = r'local-[0-9]{8}T[0-9]{6}Z'
LOCAL_SCOPE = ('Verified build made on the maintainer\'s Mac with Scripts/local-ffi-release.sh. '
               'GitHub Actions did not build it or record its origin.')
OVERLAY_STEP = 'Test the Swift SDK overlay'
PACKAGE_STEP = 'Verify the Swift package against the new local binary'
STEPS = (
    'Preflight immutable inputs and package pins',
    OVERLAY_STEP,
    'Build and package every slice in one target directory',
    'Assemble and verify the XCFramework',
    PACKAGE_STEP,
    'Archive the paired release and provenance',
    'Done',
)
CHECKOUTS = {
    'CatbirdMLSCore': ('CatbirdMLSCore', 'CatbirdMLSCore'),
    'Petrel': ('Petrel', 'Petrel'),
    'PetrelCatbird': ('PetrelCatbird', 'PetrelCatbird'),
    'Petrel-rust': ('Petrel', 'native-inputs/Petrel'),
    'PetrelCatbird-rust': ('PetrelCatbird', 'native-inputs/PetrelCatbird'),
    'catbird-mls': ('catbird-mls', 'native-inputs/catbird-mls'),
    'catbird-atproto': ('catbird-atproto', 'native-inputs/catbird-atproto'),
    'labyrinth': ('labyrinth', 'native-inputs/labyrinth'),
}
# The scripts that decide whether to publish must be the ones in the release commit.
PUBLISHING_SCRIPTS = ('Scripts/publish-local-ffi.py', 'Scripts/ffi-artifacts.py', 'Scripts/ffi-release.py')
ASSETS = (
    *ffi.PAIRED_FILES, ARCHIVE + '.sha256', 'ffi-provenance.json', 'handoff-receipt.json',
    'CatbirdMLSCore.Package.resolved', 'PetrelCatbird.Package.resolved', 'local-qualification.json',
)


def test_counts(section, name):
    """Read the test totals of one build step, refusing failures and empty runs."""
    ffi.require(not re.search(r'Executed \d+ tests?, with (?:\d+ tests? skipped and )?[1-9]\d* failures?', section),
                f'{name}: XCTest failures in the build log')
    ffi.require(not re.search(r'Test run with .* failed', section), f'{name}: Swift Testing failures in the build log')
    xctest = {
        bundle: int(count) for bundle, count in re.findall(
            r"Test Suite '([^']+)\.xctest' passed[^\n]*\n\s*Executed (\d+) tests?, with 0 failures", section)
    }
    swift_testing = [int(n) for n in re.findall(r'Test run with (\d+) tests? in \d+ suites? passed', section)]
    ffi.require(sum(xctest.values()) > 0, f'{name}: no passing XCTest cases in the build log')
    ffi.require(sum(swift_testing) > 0, f'{name}: no passing Swift Testing cases in the build log')
    return {'xctest': xctest, 'swift_testing': swift_testing}


def qualification(log, expected):
    """Summarize a complete build log. Paths in the log stay out of the published summary."""
    text = log.read_text(errors='replace')
    matches = list(re.finditer(r'(?m)^==> (.+) \(\d+ min elapsed\)$', text))
    ffi.require(tuple(m.group(1) for m in matches) == STEPS,
                'Build log does not show one complete local-ffi-release.sh run with Swift tests')
    sections = {
        m.group(1): text[m.end():following.start() if following else len(text)]
        for m, following in zip(matches, [*matches[1:], None])
    }
    for source, sha in expected['sources'].items():
        repository, path = CHECKOUTS[source]
        ffi.require(f'Fetched {repository}@{sha} -> {path}\n' in text, f'Build log fetched another {source} commit')
    done = sections['Done']
    ffi.require(f"{expected['archive_sha256']}  {ARCHIVE}\n" in done, 'Build log records another archive')
    ffi.require(f"(run {expected['source_run_id']})" in done, 'Build log belongs to another run')
    passed = re.findall(r'(?m)^Swift tests passed with .+$', sections[PACKAGE_STEP])
    ffi.require(len(passed) == 1, 'Build log does not show the CatbirdMLSCore Swift tests passing')
    return {
        'source_run_id': expected['source_run_id'],
        'release_tag': expected['release_tag'],
        'sources': expected['sources'],
        'archive_sha256': expected['archive_sha256'],
        'build_log_sha256': ffi.sha(log),
        'steps': list(STEPS),
        'tests': {
            'PetrelCatbird': test_counts(sections[OVERLAY_STEP], 'PetrelCatbird'),
            'CatbirdMLSCore': {**test_counts(sections[PACKAGE_STEP], 'CatbirdMLSCore'), 'summary': passed[0]},
        },
    }


def verify_candidate(expected, candidate, workspace):
    run_id = expected['source_run_id']
    ffi.require(isinstance(run_id, str) and re.fullmatch(LOCAL_RUN_ID, run_id),
                'ffi-release-inputs.json does not select a local build')
    summary = qualification(candidate / 'local-ffi-release.log', expected)
    receipt = artifacts.verify_unpacked(
        expected, candidate / 'CatbirdMLSCore', workspace, {'build_origin': 'local-mac'}, LOCAL_SCOPE)
    ffi.save(workspace / 'metadata/local-qualification.json', summary)
    return receipt, summary


def gh_json(*args):
    return json.loads(subprocess.check_output(('gh', 'api', *args), text=True))


def find_tag(name):
    # matching-refs answers with a list, so a missing tag is not confused with a failed request.
    refs = gh_json(f'repos/{REPOSITORY}/git/matching-refs/tags/{name}')
    return next((ref for ref in refs if ref['ref'] == f'refs/tags/{name}'), None)


def find_release(name):
    pages = gh_json('--paginate', '--slurp', f'repos/{REPOSITORY}/releases?per_page=100')
    found = [release for page in pages for release in page if release['tag_name'] == name]
    ffi.require(len(found) <= 1, f'More than one release uses {name}')
    return found[0] if found else None


def check_scripts(target):
    for name in PUBLISHING_SCRIPTS:
        ffi.require(ffi.sha(ROOT / name) == ffi.sha(target / name), f'{name} differs from the release commit')


def check_public_package(target, archive_sha):
    """Evaluate the release commit the way a consumer without sibling checkouts does."""
    package = json.loads(subprocess.check_output(
        ('swift', 'package', 'dump-package'), cwd=target, text=True,
        env={**os.environ, 'CATBIRD_MLS_LOCAL_INTEGRATION': '0'}))
    binary = [t for t in package['targets'] if t['name'] == 'CatbirdMLSFFI' and t['type'] == 'binary']
    ffi.require(len(binary) == 1 and binary[0].get('checksum') == archive_sha
                and binary[0].get('url', '').startswith('https://'), 'Public package selects another binary')


def check_uploads(release, paths):
    """Compare GitHub's own digest of every uploaded file with the local file."""
    uploaded = {asset['name']: asset for asset in release['assets']}
    ffi.require(set(uploaded) == {path.name for path in paths}, 'Uploaded files differ from the expected set')
    for path in paths:
        asset = uploaded[path.name]
        ffi.require(asset['state'] == 'uploaded' and asset['size'] == path.stat().st_size
                    and asset.get('digest') == 'sha256:' + ffi.sha(path), f'Uploaded {path.name} differs from the local file')


def release_notes(receipt, summary):
    lines = [
        "Paired Swift bindings and framework, built, tested and published from the maintainer's Mac with "
        "`Scripts/local-ffi-release.sh` and `Scripts/publish-local-ffi.py`. GitHub Actions did not build this "
        "release, so GitHub has no independent record of its origin.",
        '', f"Archive SHA-256: `{receipt['archive_sha256']}`", '', 'Source commits:', '',
    ]
    lines += [f'- {name}: `{sha}`' for name, sha in sorted(receipt['sources'].items())]
    lines += ['', 'Tests on this build:', '']
    for name, counts in summary['tests'].items():
        lines.append(f"- {name}: {sum(counts['xctest'].values())} XCTest and {sum(counts['swift_testing'])} Swift Testing tests passed")
    lines += ['', summary['tests']['CatbirdMLSCore']['summary'] + '.',
              '', 'Details are in `local-qualification.json`, `handoff-receipt.json` and `ffi-provenance.json`.']
    return '\n'.join(lines) + '\n'


def publish(tag_name, final_sha, paths, notes):
    ffi.require(find_release(tag_name) is None, f'A release or draft for {tag_name} already exists')
    subprocess.check_call(('gh', 'release', 'create', tag_name, *map(str, paths), '--repo', REPOSITORY,
                           '--draft', '--verify-tag', '--title', f'CatbirdMLSFFI {tag_name}', '--notes-file', str(notes)))
    # The release stays a draft unless every uploaded file matches and the tag has not moved.
    check_uploads(find_release(tag_name), paths)
    tag = find_tag(tag_name)
    ffi.require(tag and tag['object'] == {**tag['object'], 'type': 'commit', 'sha': final_sha}, 'Release tag moved')
    subprocess.check_call(('gh', 'release', 'edit', tag_name, '--repo', REPOSITORY, '--draft=false', '--latest'))
    archive = next(path for path in paths if path.name == ARCHIVE)
    url = f'https://github.com/{REPOSITORY}/releases/download/{tag_name}/{ARCHIVE}'
    with urllib.request.urlopen(url, timeout=120) as response:
        ffi.require(artifacts.hash_stream(response) == ffi.sha(archive), 'Public download differs from the local archive')


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--candidate', type=Path, required=True)
    parser.add_argument('--final-commit', required=True)
    parser.add_argument('--publish', action='store_true')
    args = parser.parse_args(argv)
    final_sha = args.final_commit
    ffi.require(re.fullmatch(r'[0-9a-f]{40}', final_sha), 'Final commit must be a full SHA')
    candidate = args.candidate.resolve()
    with tempfile.TemporaryDirectory(prefix='catbird-ffi-publish-') as temporary:
        workspace = Path(temporary)
        target = workspace / 'target'
        ffi.run('git', 'clone', '-q', '--no-checkout', f'https://github.com/{REPOSITORY}.git', str(target))
        ffi.run('git', '-c', 'advice.detachedHead=false', 'checkout', '-q', '--detach', final_sha, cwd=target)
        check_scripts(target)
        expected = artifacts.load(target / 'Scripts/ffi-release-inputs.json')
        receipt, summary = verify_candidate(expected, candidate, workspace)
        tag_name = expected['release_tag']
        tag = find_tag(tag_name)
        ffi.require(tag or not args.publish, f'Tag {tag_name} does not exist')
        pages = gh_json('--paginate', '--slurp', f'repos/{REPOSITORY}/pulls?state=open&base=main&per_page=100')
        artifacts.publication(
            target, expected, receipt, final_sha,
            tag or {'ref': f'refs/tags/{tag_name}', 'object': {'type': 'commit', 'sha': final_sha}},
            [pr for page in pages for pr in page], repository=REPOSITORY)
        check_public_package(target, receipt['archive_sha256'])
        metadata = workspace / 'metadata'
        paths = [candidate / 'CatbirdMLSCore' / ARCHIVE, *(metadata / name for name in ASSETS)]
        notes = workspace / 'notes.md'
        notes.write_text(release_notes(receipt, summary))
        print(notes.read_text())
        if not args.publish:
            print(f"Checks passed; nothing was published. Tag {tag_name}: {'present' if tag else 'not created yet'}.")
            return
        publish(tag_name, final_sha, paths, notes)
        print(f'Published https://github.com/{REPOSITORY}/releases/tag/{tag_name}')


if __name__ == '__main__':
    main()
