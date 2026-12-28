"""Unit tests for Scripts/check-swiftformat-excludes.py."""

from __future__ import annotations

import importlib.util
import pathlib
import subprocess
import sys
import tempfile
import unittest

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
SCRIPT_PATH = REPO_ROOT / "Scripts" / "check-swiftformat-excludes.py"
REAL_SWIFTFORMAT = REPO_ROOT / ".swiftformat"

SPEC = importlib.util.spec_from_file_location("check_swiftformat_excludes", SCRIPT_PATH)
assert SPEC and SPEC.loader
RATCHET = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = RATCHET
SPEC.loader.exec_module(RATCHET)


class SwiftFormatExcludesRatchetTests(unittest.TestCase):
    def _write_config(self, directory: pathlib.Path, name: str, content: str) -> pathlib.Path:
        path = directory / name
        path.write_text(content, encoding="utf-8")
        return path

    def _run_cli(self, *args: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, str(SCRIPT_PATH), *args],
            text=True,
            capture_output=True,
        )

    def test_unchanged_excludes_pass_even_when_reordered(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = pathlib.Path(tmp)
            base = self._write_config(
                tmp_path,
                "base.swiftformat",
                "# Comment\n--swiftversion 6.0\n--exclude Sources/CatbirdMLS,Sources/A.swift,Tests/B.swift\n",
            )
            head = self._write_config(
                tmp_path,
                "head.swiftformat",
                "--swiftversion 6.0\n--exclude ./Tests/B.swift, Sources/CatbirdMLS/, Sources/A.swift\n",
            )

            proc = self._run_cli("--base", str(base), "--head", str(head))
            self.assertEqual(proc.returncode, 0, msg=proc.stderr)
            self.assertIn("unchanged", proc.stdout)

    def test_added_exclusion_fails(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = pathlib.Path(tmp)
            base = self._write_config(
                tmp_path,
                "base.swiftformat",
                "--exclude Sources/CatbirdMLS,Sources/A.swift\n",
            )
            head = self._write_config(
                tmp_path,
                "head.swiftformat",
                "--exclude Sources/CatbirdMLS,Sources/A.swift,Sources/NewFile.swift\n",
            )

            proc = self._run_cli("--base", str(base), "--head", str(head))
            self.assertEqual(proc.returncode, 1)
            self.assertIn("+ Sources/NewFile.swift", proc.stderr)

    def test_swap_add_and_remove_fails_even_if_total_decreases(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = pathlib.Path(tmp)
            base = self._write_config(
                tmp_path,
                "base.swiftformat",
                "--exclude Sources/CatbirdMLS,Sources/Old1.swift,Sources/Old2.swift\n",
            )
            head = self._write_config(
                tmp_path,
                "head.swiftformat",
                "--exclude Sources/CatbirdMLS,Sources/NewFile.swift\n",
            )

            proc = self._run_cli("--base", str(base), "--head", str(head))
            self.assertEqual(proc.returncode, 1)
            self.assertIn("+ Sources/NewFile.swift", proc.stderr)

    def test_removed_exclusion_passes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = pathlib.Path(tmp)
            base = self._write_config(
                tmp_path,
                "base.swiftformat",
                "--exclude Sources/CatbirdMLS,Sources/A.swift,Sources/B.swift\n",
            )
            head = self._write_config(
                tmp_path,
                "head.swiftformat",
                "--exclude Sources/CatbirdMLS,Sources/A.swift\n",
            )

            proc = self._run_cli("--base", str(base), "--head", str(head))
            self.assertEqual(proc.returncode, 0, msg=proc.stderr)
            self.assertIn("reduced by 1", proc.stdout)

    def test_multiple_exclude_lines_and_equals_syntax(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = pathlib.Path(tmp)
            base = self._write_config(
                tmp_path,
                "base.swiftformat",
                "--exclude=Sources/CatbirdMLS,Sources/A.swift\n--exclude Tests/B.swift # inline comment\n",
            )
            excludes = RATCHET.load_swiftformat_excludes(base)
            self.assertEqual(
                excludes,
                {"Sources/CatbirdMLS", "Sources/A.swift", "Tests/B.swift"},
            )

    def test_real_repository_swiftformat_parses_cleanly(self) -> None:
        excludes = RATCHET.load_swiftformat_excludes(REAL_SWIFTFORMAT)
        self.assertIn("Sources/CatbirdMLS", excludes)
        self.assertIn("Sources/CatbirdMLSTestSupport/NativeArchiveMockNetwork.swift", excludes)
        self.assertGreaterEqual(len(excludes), 40)


if __name__ == "__main__":
    unittest.main()
