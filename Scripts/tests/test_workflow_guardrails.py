import importlib.util
import pathlib
import sys
import tempfile
import unittest

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent.parent
SCRIPT_PATH = REPO_ROOT / "Scripts" / "check-workflow-guardrails.py"

SPEC = importlib.util.spec_from_file_location("check_workflow_guardrails", SCRIPT_PATH)
assert SPEC is not None and SPEC.loader is not None
guardrails = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = guardrails
SPEC.loader.exec_module(guardrails)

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
      - name: Echo example with uses text in block scalar
        run: |
          echo "uses: actions/checkout@v4"
          echo "timeout-minutes: 0"
"""


class WorkflowGuardrailsTests(unittest.TestCase):
    def check_yaml(self, content: str) -> list[str]:
        with tempfile.TemporaryDirectory() as tmpdir:
            path = pathlib.Path(tmpdir) / "sample.yml"
            path.write_text(content, encoding="utf-8")
            return guardrails.check_workflow(path, root=pathlib.Path(tmpdir))

    def test_repository_workflows_pass(self) -> None:
        files = guardrails.default_files(REPO_ROOT)
        self.assertGreaterEqual(len(files), 8)
        for path in files:
            errors = guardrails.check_workflow(path, root=REPO_ROOT)
            self.assertEqual(errors, [], f"Unexpected errors in {path.name}: {errors}")

    def test_valid_workflow_with_block_scalar_passes(self) -> None:
        self.assertEqual(self.check_yaml(VALID_WORKFLOW), [])

    def test_rejects_unpinned_tag(self) -> None:
        broken = VALID_WORKFLOW.replace(
            "actions/checkout@34e114876b0b11c390a56381ad16ebd13914f8d5 # v4.3.1",
            "actions/checkout@v4",
        )
        errors = self.check_yaml(broken)
        self.assertTrue(any("40-character commit SHA" in e for e in errors), errors)

    def test_rejects_missing_concurrency(self) -> None:
        broken = VALID_WORKFLOW.replace(
            "concurrency:\n  group: sample-${{ github.ref }}\n  cancel-in-progress: true\n",
            "",
        )
        errors = self.check_yaml(broken)
        self.assertTrue(any("concurrency" in e for e in errors), errors)

    def test_rejects_missing_permissions(self) -> None:
        broken = VALID_WORKFLOW.replace("permissions:\n  contents: read\n", "")
        errors = self.check_yaml(broken)
        self.assertTrue(any("permissions" in e for e in errors), errors)

    def test_rejects_missing_timeout(self) -> None:
        broken = VALID_WORKFLOW.replace("    timeout-minutes: 5\n", "")
        errors = self.check_yaml(broken)
        self.assertTrue(any("timeout-minutes" in e for e in errors), errors)

    def test_rejects_missing_persist_credentials(self) -> None:
        broken = VALID_WORKFLOW.replace("        with:\n          persist-credentials: false\n", "")
        errors = self.check_yaml(broken)
        self.assertTrue(any("persist-credentials: false" in e for e in errors), errors)

    def test_rejects_persist_credentials_true(self) -> None:
        broken = VALID_WORKFLOW.replace("persist-credentials: false", "persist-credentials: true")
        errors = self.check_yaml(broken)
        self.assertTrue(any("persist-credentials: false" in e for e in errors), errors)


if __name__ == "__main__":
    unittest.main()
