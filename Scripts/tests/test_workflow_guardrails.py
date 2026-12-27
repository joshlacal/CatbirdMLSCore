import importlib.util
import pathlib
import tempfile
import unittest

ROOT = pathlib.Path(__file__).resolve().parent.parent.parent
SCRIPT_PATH = ROOT / "Scripts" / "check-workflow-guardrails.py"

SPEC = importlib.util.spec_from_file_location("check_workflow_guardrails", SCRIPT_PATH)
assert SPEC and SPEC.loader
GUARDRAILS = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(GUARDRAILS)

VALID_WORKFLOW = """\
name: Sample
on:
  pull_request:

concurrency:
  group: sample-${{ github.ref }}
  cancel-in-progress: true

permissions:
  contents: read

jobs:
  check:
    runs-on: ubuntu-24.04
    timeout-minutes: 5
    steps:
      - uses: actions/checkout@34e114876b0b11c390a56381ad16ebd13914f8d5 # v4.3.1
        with:
          persist-credentials: false
      - name: Run script
        run: |
          echo "uses: actions/checkout@v4 inside run block should be ignored"
"""


class WorkflowGuardrailsTests(unittest.TestCase):
    def _check_text(self, content: str) -> list[str]:
        with tempfile.TemporaryDirectory() as tmp:
            path = pathlib.Path(tmp) / "sample.yml"
            path.write_text(content, encoding="utf-8")
            return GUARDRAILS.check_workflow(path)

    def test_repo_workflows_pass(self) -> None:
        self.assertEqual(GUARDRAILS.main([]), 0)

    def test_valid_workflow_passes(self) -> None:
        self.assertEqual(self._check_text(VALID_WORKFLOW), [])

    def test_rejects_unpinned_tag(self) -> None:
        broken = VALID_WORKFLOW.replace(
            "actions/checkout@34e114876b0b11c390a56381ad16ebd13914f8d5 # v4.3.1",
            "actions/checkout@v4",
        )
        failures = self._check_text(broken)
        self.assertTrue(any("40-character commit SHA" in f for f in failures), failures)

    def test_rejects_missing_concurrency(self) -> None:
        broken = VALID_WORKFLOW.replace(
            "concurrency:\n  group: sample-${{ github.ref }}\n  cancel-in-progress: true\n",
            "",
        )
        failures = self._check_text(broken)
        self.assertTrue(any("concurrency" in f for f in failures), failures)

    def test_rejects_missing_permissions(self) -> None:
        broken = VALID_WORKFLOW.replace("permissions:\n  contents: read\n", "")
        failures = self._check_text(broken)
        self.assertTrue(any("permissions" in f for f in failures), failures)

    def test_rejects_missing_timeout(self) -> None:
        broken = VALID_WORKFLOW.replace("    timeout-minutes: 5\n", "")
        failures = self._check_text(broken)
        self.assertTrue(any("timeout-minutes" in f for f in failures), failures)

    def test_rejects_missing_persist_credentials_false(self) -> None:
        broken = VALID_WORKFLOW.replace(
            "        with:\n          persist-credentials: false\n",
            "",
        )
        failures = self._check_text(broken)
        self.assertTrue(any("persist-credentials: false" in f for f in failures), failures)

    def test_rejects_contents_write_with_inputs_checkout_ref(self) -> None:
        broken = """\
name: Unsafe Publish
on:
  workflow_dispatch:
    inputs:
      final_commit_sha:
        required: true
        type: string

concurrency:
  group: unsafe-publish
  cancel-in-progress: false

permissions:
  contents: read

jobs:
  publish:
    runs-on: ubuntu-24.04
    timeout-minutes: 10
    permissions:
      contents: write
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1 # v7.0.1
        with:
          ref: ${{ inputs.final_commit_sha }}
          persist-credentials: false
"""
        failures = self._check_text(broken)
        self.assertTrue(
            any("contents: write" in f and "inputs.final_commit_sha" in f and "line=25" in f for f in failures),
            failures,
        )

    def test_rejects_contents_write_with_github_event_inputs_checkout_ref(self) -> None:
        broken = """\
name: Unsafe Publish
on:
  workflow_dispatch:

concurrency:
  group: unsafe-publish
  cancel-in-progress: false

permissions:
  contents: write

jobs:
  publish:
    runs-on: ubuntu-24.04
    timeout-minutes: 10
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1 # v7.0.1
        with:
          ref: ${{ github.event.inputs.final_commit_sha }}
          persist-credentials: false
"""
        failures = self._check_text(broken)
        self.assertTrue(
            any("contents: write" in f and "github.event.inputs.final_commit_sha" in f for f in failures),
            failures,
        )

    def test_allows_read_only_job_with_inputs_checkout_ref(self) -> None:
        safe = """\
name: Safe Verify
on:
  workflow_dispatch:

concurrency:
  group: safe-verify
  cancel-in-progress: false

permissions:
  contents: write

jobs:
  verify:
    runs-on: ubuntu-24.04
    timeout-minutes: 10
    permissions:
      contents: read
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1 # v7.0.1
        with:
          ref: ${{ inputs.final_commit_sha }}
          persist-credentials: false
  publish:
    runs-on: ubuntu-24.04
    timeout-minutes: 10
    permissions:
      contents: write
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1 # v7.0.1
        with:
          ref: main
          persist-credentials: false
"""
        self.assertEqual(self._check_text(safe), [])

    def test_rejects_write_all_with_flow_input_ref(self) -> None:
        broken = """\
name: Unsafe Flow
on:
  workflow_dispatch:

concurrency:
  group: unsafe-flow
  cancel-in-progress: false

permissions: write-all

jobs:
  publish:
    runs-on: ubuntu-24.04
    timeout-minutes: 10
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1 # v7.0.1
        with: { ref: '${{ inputs.final_commit_sha }}', persist-credentials: false }
"""
        failures = self._check_text(broken)
        self.assertTrue(
            any("contents: write" in f and "inputs.final_commit_sha" in f for f in failures),
            failures,
        )


if __name__ == "__main__":
    unittest.main()
