import importlib.util
import pathlib
import subprocess
import sys
import tempfile
import unittest

SCRIPT_PATH = pathlib.Path(__file__).resolve().parent.parent / "detect-ci-changes.py"


def load_module():
    spec = importlib.util.spec_from_file_location("detect_ci_changes_catbird_mls", SCRIPT_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


MOD = load_module()


class DetectCIChangesTests(unittest.TestCase):
    def test_docs_only_changes_return_false(self) -> None:
        self.assertFalse(
            MOD.has_code_changes(
                [
                    "README.md",
                    "RELEASE_NOTES.md",
                    "docs/architecture.md",
                    "docs/diagrams/overview.svg",
                    "Sources/CatbirdMLSCore/README.md",
                ]
            )
        )

    def test_mixed_docs_and_code_changes_return_true(self) -> None:
        self.assertTrue(
            MOD.has_code_changes(
                [
                    "README.md",
                    "docs/guide.md",
                    "Sources/CatbirdMLSCore/Client/MLSClientCoordinator.swift",
                ]
            )
        )

    def test_workflow_or_script_changes_return_true(self) -> None:
        self.assertTrue(MOD.has_code_changes([".github/workflows/ci.yml"]))
        self.assertTrue(MOD.has_code_changes(["Scripts/detect-ci-changes.py"]))

    def test_empty_change_list_returns_false(self) -> None:
        self.assertFalse(MOD.has_code_changes([]))

    def test_non_pull_request_events_default_to_true(self) -> None:
        code, files = MOD.detect_changes(event_name="workflow_dispatch")
        self.assertTrue(code)
        self.assertIsNone(files)

        code, files = MOD.detect_changes(event_name="push")
        self.assertTrue(code)
        self.assertIsNone(files)

    def test_pull_request_git_diff_docs_only_and_rename(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = pathlib.Path(tmp)

            def git(*args: str) -> str:
                res = subprocess.run(
                    ["git", *args],
                    cwd=repo,
                    check=True,
                    text=True,
                    capture_output=True,
                )
                return res.stdout.strip()

            git("init", "-b", "main")
            git("config", "user.email", "test@example.com")
            git("config", "user.name", "Test")

            (repo / "Sources").mkdir()
            (repo / "Sources" / "App.swift").write_text("let x = 1\n", encoding="utf-8")
            (repo / "README.md").write_text("# Hello\n", encoding="utf-8")
            git("add", ".")
            git("commit", "-m", "initial")
            base_sha = git("rev-parse", "HEAD")

            # Docs-only PR branch
            git("checkout", "-b", "docs-only")
            (repo / "README.md").write_text("# Updated\n", encoding="utf-8")
            (repo / "docs").mkdir()
            (repo / "docs" / "notes.txt").write_text("notes\n", encoding="utf-8")
            git("add", ".")
            git("commit", "-m", "docs only")

            code, files = MOD.detect_changes(
                event_name="pull_request",
                event_base_sha=base_sha,
                cwd=repo,
            )
            self.assertFalse(code)
            self.assertEqual(sorted(files or []), ["README.md", "docs/notes.txt"])

            # Renaming a code file into docs/ must still trigger code=true (--no-renames)
            git("mv", "Sources/App.swift", "docs/App.md")
            git("commit", "-m", "move code into docs")

            code, files = MOD.detect_changes(
                event_name="pull_request",
                event_base_sha=base_sha,
                cwd=repo,
            )
            self.assertTrue(code)
            self.assertIn("Sources/App.swift", files or [])


if __name__ == "__main__":
    unittest.main()
