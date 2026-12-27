"""Unit tests for Scripts/check-swiftlint-baseline.py."""

from __future__ import annotations

import importlib.util
import json
import pathlib
import subprocess
import sys
import tempfile
import time
import unittest

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
SCRIPT_PATH = REPO_ROOT / "Scripts" / "check-swiftlint-baseline.py"
REAL_BASELINE = REPO_ROOT / ".swiftlint-baseline.json"

SPEC = importlib.util.spec_from_file_location("check_swiftlint_baseline", SCRIPT_PATH)
assert SPEC and SPEC.loader
RATCHET = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = RATCHET
SPEC.loader.exec_module(RATCHET)


def make_baseline_entry(file_path: str, rule_id: str, line: int = 1) -> dict:
    return {
        "text": "let example = 1",
        "violation": {
            "location": {
                "file": file_path,
                "line": line,
                "character": 1,
            },
            "ruleIdentifier": rule_id,
            "severity": "warning",
            "reason": f"Simulated {rule_id}",
        },
    }


class SwiftLintBaselineRatchetTests(unittest.TestCase):
    def _write_json(self, directory: pathlib.Path, name: str, payload: object) -> pathlib.Path:
        path = directory / name
        path.write_text(json.dumps(payload), encoding="utf-8")
        return path

    def _run_cli(self, *args: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, str(SCRIPT_PATH), *args],
            text=True,
            capture_output=True,
        )

    def test_equal_counts_pass(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = pathlib.Path(tmp)
            entries = [
                make_baseline_entry("Sources/CatbirdMLSCore/A.swift", "identifier_name", line=10),
                make_baseline_entry("Sources/CatbirdMLSCore/A.swift", "identifier_name", line=20),
                make_baseline_entry("Sources/CatbirdMLSCore/B.swift", "opening_brace", line=5),
            ]
            base = self._write_json(tmp_path, "base.json", entries)
            head = self._write_json(tmp_path, "head.json", list(reversed(entries)))

            proc = self._run_cli("--base", str(base), "--head", str(head))
            self.assertEqual(proc.returncode, 0, msg=proc.stderr)
            self.assertIn("unchanged", proc.stdout)

    def test_baseline_growth_fails(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = pathlib.Path(tmp)
            base_entries = [
                make_baseline_entry("Sources/CatbirdMLSCore/A.swift", "identifier_name", line=10),
            ]
            head_entries = [
                *base_entries,
                make_baseline_entry("Sources/CatbirdMLSCore/A.swift", "identifier_name", line=25),
            ]
            base = self._write_json(tmp_path, "base.json", base_entries)
            head = self._write_json(tmp_path, "head.json", head_entries)

            proc = self._run_cli("--base", str(base), "--head", str(head))
            self.assertNotEqual(proc.returncode, 0)
            self.assertIn("Sources/CatbirdMLSCore/A.swift | identifier_name: 1 -> 2 (+1)", proc.stderr)

    def test_new_file_addition_fails_even_if_total_entries_decreased(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = pathlib.Path(tmp)
            base_entries = [
                make_baseline_entry("Sources/CatbirdMLSCore/Old.swift", "opening_brace", line=1),
                make_baseline_entry("Sources/CatbirdMLSCore/Old.swift", "opening_brace", line=2),
            ]
            head_entries = [
                make_baseline_entry("Sources/CatbirdMLSCore/New.swift", "opening_brace", line=12),
            ]
            base = self._write_json(tmp_path, "base.json", base_entries)
            head = self._write_json(tmp_path, "head.json", head_entries)

            proc = self._run_cli("--base", str(base), "--head", str(head))
            self.assertNotEqual(proc.returncode, 0)
            self.assertIn("Sources/CatbirdMLSCore/New.swift", proc.stderr)
            self.assertIn("[NEW FILE]", proc.stderr)

    def test_reductions_pass(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = pathlib.Path(tmp)
            base_entries = [
                make_baseline_entry("Sources/CatbirdMLSCore/A.swift", "identifier_name", line=10),
                make_baseline_entry("Sources/CatbirdMLSCore/A.swift", "identifier_name", line=20),
            ]
            head_entries = [
                make_baseline_entry("Sources/CatbirdMLSCore/A.swift", "identifier_name", line=10),
            ]
            base = self._write_json(tmp_path, "base.json", base_entries)
            head = self._write_json(tmp_path, "head.json", head_entries)

            proc = self._run_cli("--base", str(base), "--head", str(head))
            self.assertEqual(proc.returncode, 0, msg=proc.stderr)
            self.assertIn("reduced by 1", proc.stdout)

    def test_real_repository_baseline_parses_quickly(self) -> None:
        start = time.monotonic()
        counts = RATCHET.load_baseline_counts(REAL_BASELINE, repo_root=REPO_ROOT)
        elapsed = time.monotonic() - start
        self.assertGreater(sum(counts.values()), 0)
        self.assertLess(elapsed, 1.0, f"Baseline parse took {elapsed:.3f}s, expected < 1s")


if __name__ == "__main__":
    unittest.main()
