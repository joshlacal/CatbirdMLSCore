"""Unit tests for Scripts/install-swiftformat.sh, run-swiftlint.sh, run-swiftformat.sh, and check-ratchets.sh."""

from __future__ import annotations

import os
import pathlib
import platform
import stat
import subprocess
import tempfile
import unittest

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
SCRIPTS_DIR = REPO_ROOT / "Scripts"


def _write_executable(path: pathlib.Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)


def _platform_suffix() -> str:
    os_name = platform.system()
    arch_name = platform.machine()
    if os_name == "Darwin":
        return "macos"
    if os_name == "Linux" and arch_name in ("x86_64", "amd64"):
        return "linux-amd64"
    raise unittest.SkipTest(f"Unsupported test platform: {os_name}/{arch_name}")


class RunnerScriptsTests(unittest.TestCase):
    def _make_stub_tools(self, tools_root: pathlib.Path, args_log: pathlib.Path) -> None:
        swiftlint_bin = tools_root / f"swiftlint-0.65.1-{_platform_suffix()}" / "swiftlint"
        _write_executable(
            swiftlint_bin,
            f"""#!/usr/bin/env bash
if [[ "${{1:-}}" == "version" ]]; then
  echo "0.65.1"
  exit 0
fi
printf 'SWIFTLINT:%s\\n' "$*" > "{args_log}"
""",
        )

        swiftformat_bin = tools_root / f"swiftformat-0.64.0-{_platform_suffix()}" / "swiftformat"
        _write_executable(
            swiftformat_bin,
            f"""#!/usr/bin/env bash
if [[ "${{1:-}}" == "--version" ]]; then
  echo "0.64.0"
  exit 0
fi
printf 'SWIFTFORMAT:%s\\n' "$*" > "{args_log}"
""",
        )

    def _make_poisoned_path(self, fake_bin_dir: pathlib.Path) -> str:
        for tool in ("swiftlint", "swiftformat"):
            _write_executable(
                fake_bin_dir / tool,
                f"#!/usr/bin/env bash\necho 'ERROR: unpinned PATH {tool} invoked' >&2\nexit 99\n",
            )
        return f"{fake_bin_dir}:{os.environ.get('PATH', '')}"

    def test_run_swiftlint_uses_cached_pinned_binary_and_ignores_path(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = pathlib.Path(tmp)
            tools_root = tmp_path / "tools"
            args_log = tmp_path / "args.log"
            self._make_stub_tools(tools_root, args_log)

            env = os.environ.copy()
            env["SWIFTLINT_TOOLS_ROOT"] = str(tools_root)
            env["PATH"] = self._make_poisoned_path(tmp_path / "bad-path")

            # Full-repo mode
            proc = subprocess.run(
                [str(SCRIPTS_DIR / "run-swiftlint.sh")],
                cwd=REPO_ROOT,
                env=env,
                text=True,
                capture_output=True,
            )
            self.assertEqual(proc.returncode, 0, msg=proc.stderr)
            self.assertEqual(
                args_log.read_text(encoding="utf-8").strip(),
                "SWIFTLINT:lint --quiet --strict --baseline .swiftlint-baseline.json",
            )

            # File-scoped mode
            proc = subprocess.run(
                [str(SCRIPTS_DIR / "run-swiftlint.sh"), "Sources/A.swift", "Tests/B.swift"],
                cwd=REPO_ROOT,
                env=env,
                text=True,
                capture_output=True,
            )
            self.assertEqual(proc.returncode, 0, msg=proc.stderr)
            self.assertEqual(
                args_log.read_text(encoding="utf-8").strip(),
                "SWIFTLINT:lint --quiet --strict --force-exclude --baseline .swiftlint-baseline.json -- Sources/A.swift Tests/B.swift",
            )

    def test_run_swiftformat_uses_cached_pinned_binary_and_ignores_path(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = pathlib.Path(tmp)
            tools_root = tmp_path / "tools"
            args_log = tmp_path / "args.log"
            self._make_stub_tools(tools_root, args_log)

            env = os.environ.copy()
            env["SWIFTFORMAT_TOOLS_ROOT"] = str(tools_root)
            env["PATH"] = self._make_poisoned_path(tmp_path / "bad-path")

            # Full-repo mode
            proc = subprocess.run(
                [str(SCRIPTS_DIR / "run-swiftformat.sh")],
                cwd=REPO_ROOT,
                env=env,
                text=True,
                capture_output=True,
            )
            self.assertEqual(proc.returncode, 0, msg=proc.stderr)
            self.assertEqual(
                args_log.read_text(encoding="utf-8").strip(),
                "SWIFTFORMAT:Sources Tests --lint",
            )

            # File-scoped mode
            proc = subprocess.run(
                [str(SCRIPTS_DIR / "run-swiftformat.sh"), "Sources/A.swift"],
                cwd=REPO_ROOT,
                env=env,
                text=True,
                capture_output=True,
            )
            self.assertEqual(proc.returncode, 0, msg=proc.stderr)
            self.assertEqual(
                args_log.read_text(encoding="utf-8").strip(),
                "SWIFTFORMAT:--lint Sources/A.swift",
            )

            # Fix mode
            proc = subprocess.run(
                [str(SCRIPTS_DIR / "run-swiftformat.sh"), "--fix", "Sources/A.swift"],
                cwd=REPO_ROOT,
                env=env,
                text=True,
                capture_output=True,
            )
            self.assertEqual(proc.returncode, 0, msg=proc.stderr)
            self.assertEqual(
                args_log.read_text(encoding="utf-8").strip(),
                "SWIFTFORMAT:Sources/A.swift",
            )

    def test_install_swiftformat_rejects_wrong_cached_version(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = pathlib.Path(tmp)
            tools_root = tmp_path / "tools"
            _write_executable(
                tools_root / f"swiftformat-0.64.0-{_platform_suffix()}" / "swiftformat",
                "#!/usr/bin/env bash\necho '0.65.0'\n",
            )
            env = os.environ.copy()
            env["SWIFTFORMAT_TOOLS_ROOT"] = str(tools_root)
            proc = subprocess.run(
                [str(SCRIPTS_DIR / "install-swiftformat.sh"), "--print-dir"],
                cwd=REPO_ROOT,
                env=env,
                text=True,
                capture_output=True,
            )
            self.assertNotEqual(proc.returncode, 0)
            self.assertIn("version mismatch", proc.stderr)

    def test_check_ratchets_self_check_passes(self) -> None:
        proc = subprocess.run(
            [str(SCRIPTS_DIR / "check-ratchets.sh"), "--base-ref", "HEAD"],
            cwd=REPO_ROOT,
            text=True,
            capture_output=True,
        )
        self.assertEqual(proc.returncode, 0, msg=proc.stderr)
        self.assertIn("SwiftLint baseline ratchet passed", proc.stdout)
        self.assertIn("SwiftFormat exclude ratchet passed", proc.stdout)


if __name__ == "__main__":
    unittest.main()
