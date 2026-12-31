import pathlib
import subprocess
import unittest

WORKFLOW_PATH = pathlib.Path(__file__).resolve().parents[2] / ".github" / "workflows" / "ci.yml"


def extract_ci_gate_step(workflow_text: str) -> tuple[dict[str, str], str]:
    """Extract the env mapping and run block scalar from the ci-gate job in ci.yml."""
    lines = workflow_text.splitlines()
    in_ci_gate = False
    in_env = False
    env_indent: int | None = None
    env_map: dict[str, str] = {}
    run_lines: list[str] = []
    run_indent: int | None = None

    for line in lines:
        stripped = line.lstrip(" ")
        indent = len(line) - len(stripped)

        if not in_ci_gate:
            if indent == 2 and stripped == "ci-gate:":
                in_ci_gate = True
            continue

        # Left ci-gate job if another top-level or job-level key appears.
        if stripped and indent <= 2:
            break

        if run_indent is not None:
            if not stripped:
                run_lines.append("")
                continue
            if indent > run_indent:
                run_lines.append(line[run_indent + 2 :])
                continue
            break

        if in_env:
            if not stripped:
                continue
            if env_indent is not None and indent <= env_indent:
                in_env = False
            else:
                key, _, value = stripped.partition(":")
                env_map[key.strip()] = value.strip()
                continue

        if stripped == "env:":
            in_env = True
            env_indent = indent
        elif stripped == "run: |":
            run_indent = indent

    assert env_map, "Failed to extract env block from ci-gate job in .github/workflows/ci.yml"
    assert run_lines, "Failed to extract run script from ci-gate job in .github/workflows/ci.yml"
    return env_map, "\n".join(run_lines) + "\n"


class CIGateTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        workflow_text = WORKFLOW_PATH.read_text(encoding="utf-8")
        cls.env_map, cls.gate_script = extract_ci_gate_step(workflow_text)

    def run_gate(
        self,
        *,
        changes_result: str | None = "success",
        changes_code: str | None = "true",
        python_scripts_result: str | None = "success",
        lint_result: str | None = "success",
        swift_result: str | None = "success",
    ) -> subprocess.CompletedProcess[str]:
        env: dict[str, str] = {"PATH": "/usr/bin:/bin"}
        mapping = {
            "CHANGES_RESULT": changes_result,
            "CHANGES_CODE": changes_code,
            "PYTHON_SCRIPTS_RESULT": python_scripts_result,
            "LINT_RESULT": lint_result,
            "SWIFT_RESULT": swift_result,
        }
        for key, value in mapping.items():
            if value is not None:
                env[key] = value

        return subprocess.run(
            ["bash", "-c", self.gate_script],
            env=env,
            check=False,
            text=True,
            capture_output=True,
        )

    def test_workflow_wires_changes_code_output(self) -> None:
        self.assertEqual(self.env_map.get("CHANGES_RESULT"), "${{ needs.changes.result }}")
        self.assertEqual(self.env_map.get("CHANGES_CODE"), "${{ needs.changes.outputs.code }}")
        self.assertEqual(
            self.env_map.get("PYTHON_SCRIPTS_RESULT"), "${{ needs.python-scripts.result }}"
        )
        self.assertEqual(self.env_map.get("LINT_RESULT"), "${{ needs.lint.result }}")
        self.assertEqual(self.env_map.get("SWIFT_RESULT"), "${{ needs.swift.result }}")

    def test_code_change_passes_when_all_required_jobs_succeed(self) -> None:
        res = self.run_gate(
            changes_result="success",
            changes_code="true",
            python_scripts_result="success",
            lint_result="success",
            swift_result="success",
        )
        self.assertEqual(res.returncode, 0, msg=res.stderr)
        self.assertIn("CI Gate passed.", res.stdout)

    def test_code_change_fails_when_all_dependent_jobs_skipped(self) -> None:
        res = self.run_gate(
            changes_result="success",
            changes_code="true",
            python_scripts_result="skipped",
            lint_result="skipped",
            swift_result="skipped",
        )
        self.assertNotEqual(res.returncode, 0)
        self.assertIn("Job 'python-scripts' must succeed for code changes", res.stderr)
        self.assertIn("Job 'lint' must succeed for code changes", res.stderr)
        self.assertIn("Job 'swift' must succeed for code changes", res.stderr)

    def test_code_change_fails_when_any_required_job_is_skipped_or_failed(self) -> None:
        for job_key, job_name in (
            ("python_scripts_result", "python-scripts"),
            ("lint_result", "lint"),
            ("swift_result", "swift"),
        ):
            for bad_status in ("skipped", "failure", "cancelled", ""):
                with self.subTest(job=job_name, status=bad_status):
                    kwargs = {
                        "changes_result": "success",
                        "changes_code": "true",
                        "python_scripts_result": "success",
                        "lint_result": "success",
                        "swift_result": "success",
                        job_key: bad_status,
                    }
                    res = self.run_gate(**kwargs)
                    self.assertNotEqual(res.returncode, 0)
                    self.assertIn(f"Job '{job_name}' must succeed for code changes", res.stderr)

    def test_docs_only_change_passes_when_dependent_jobs_skipped(self) -> None:
        res = self.run_gate(
            changes_result="success",
            changes_code="false",
            python_scripts_result="skipped",
            lint_result="skipped",
            swift_result="skipped",
        )
        self.assertEqual(res.returncode, 0, msg=res.stderr)
        self.assertIn("CI Gate passed.", res.stdout)

    def test_docs_only_change_fails_when_any_dependent_job_fails_or_is_cancelled(self) -> None:
        for bad_status in ("failure", "cancelled", ""):
            with self.subTest(status=bad_status):
                res = self.run_gate(
                    changes_result="success",
                    changes_code="false",
                    python_scripts_result="skipped",
                    lint_result=bad_status,
                    swift_result="skipped",
                )
                self.assertNotEqual(res.returncode, 0)
                self.assertIn("Job 'lint' failed docs-only gate check", res.stderr)

    def test_fails_when_changes_job_did_not_succeed(self) -> None:
        for bad_changes in ("failure", "cancelled", "skipped", ""):
            with self.subTest(changes_result=bad_changes):
                res = self.run_gate(
                    changes_result=bad_changes,
                    changes_code="false",
                    python_scripts_result="skipped",
                    lint_result="skipped",
                    swift_result="skipped",
                )
                self.assertNotEqual(res.returncode, 0)
                self.assertIn("Job 'changes' did not succeed", res.stderr)

    def test_fails_when_code_output_is_absent(self) -> None:
        for absent_value in (None, ""):
            for job_status in ("skipped", "success"):
                with self.subTest(changes_code=absent_value, job_status=job_status):
                    res = self.run_gate(
                        changes_result="success",
                        changes_code=absent_value,
                        python_scripts_result=job_status,
                        lint_result=job_status,
                        swift_result=job_status,
                    )
                    self.assertNotEqual(res.returncode, 0)
                    self.assertIn("did not emit required output 'code'", res.stderr)

    def test_fails_when_code_output_is_invalid(self) -> None:
        for invalid_value in ("yes", "no", "1", "0", "TRUE", "False", " true", "docs"):
            for job_status in ("skipped", "success"):
                with self.subTest(changes_code=invalid_value, job_status=job_status):
                    res = self.run_gate(
                        changes_result="success",
                        changes_code=invalid_value,
                        python_scripts_result=job_status,
                        lint_result=job_status,
                        swift_result=job_status,
                    )
                    self.assertNotEqual(res.returncode, 0)
                    self.assertIn("emitted invalid output", res.stderr)


if __name__ == "__main__":
    unittest.main()
