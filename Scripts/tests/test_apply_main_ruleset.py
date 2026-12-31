import contextlib
import importlib.util
import io
import json
import pathlib
import sys
import tempfile
import unittest
from unittest import mock

SCRIPT_PATH = pathlib.Path(__file__).resolve().parent.parent / "apply-main-ruleset.py"
PAYLOAD_PATH = (
    pathlib.Path(__file__).resolve().parent.parent.parent
    / ".github"
    / "rulesets"
    / "main.json"
)


def load_module():
    spec = importlib.util.spec_from_file_location("apply_main_ruleset_catbird_mls", SCRIPT_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


MOD = load_module()


class ApplyMainRulesetTests(unittest.TestCase):
    def test_checked_in_payload_is_valid(self) -> None:
        payload = MOD.load_payload(PAYLOAD_PATH)
        self.assertEqual(MOD.validate_payload(payload), [])
        self.assertEqual(payload["enforcement"], "active")
        self.assertEqual(payload["target"], "branch")
        self.assertIn("refs/heads/main", payload["conditions"]["ref_name"]["include"])

        status_rule = next(
            r for r in payload["rules"] if r["type"] == "required_status_checks"
        )
        self.assertFalse(status_rule["parameters"]["strict_required_status_checks_policy"])
        contexts = [
            c["context"] for c in status_rule["parameters"]["required_status_checks"]
        ]
        self.assertEqual(contexts, ["gitleaks", "CI Gate"])

    def test_apply_creates_when_missing(self) -> None:
        payload = MOD.load_payload(PAYLOAD_PATH)
        calls: list[tuple[str, str]] = []

        def fake_gh_api(endpoint: str, *, method: str = "GET", input_path=None):
            calls.append((method, endpoint))
            if method == "GET" and endpoint == "repos/joshlacal/CatbirdMLSCore/rulesets":
                return []
            if method == "POST" and endpoint == "repos/joshlacal/CatbirdMLSCore/rulesets":
                return {"id": 42, **payload}
            if method == "GET" and endpoint == "repos/joshlacal/CatbirdMLSCore/rulesets/42":
                return {"id": 42, **payload}
            raise AssertionError(f"Unexpected call: {method} {endpoint}")

        remote = MOD.apply_ruleset(
            "joshlacal/CatbirdMLSCore", PAYLOAD_PATH, gh_api=fake_gh_api
        )
        self.assertEqual(remote["id"], 42)
        self.assertEqual(
            calls,
            [
                ("GET", "repos/joshlacal/CatbirdMLSCore/rulesets"),
                ("POST", "repos/joshlacal/CatbirdMLSCore/rulesets"),
                ("GET", "repos/joshlacal/CatbirdMLSCore/rulesets/42"),
            ],
        )

    def test_apply_updates_when_existing(self) -> None:
        payload = MOD.load_payload(PAYLOAD_PATH)
        calls: list[tuple[str, str]] = []

        def fake_gh_api(endpoint: str, *, method: str = "GET", input_path=None):
            calls.append((method, endpoint))
            if method == "GET" and endpoint == "repos/joshlacal/CatbirdMLSCore/rulesets":
                return [{"id": 99, "name": "Protect main", "target": "branch"}]
            if method == "PUT" and endpoint == "repos/joshlacal/CatbirdMLSCore/rulesets/99":
                return {"id": 99, **payload}
            if method == "GET" and endpoint == "repos/joshlacal/CatbirdMLSCore/rulesets/99":
                return {"id": 99, **payload}
            raise AssertionError(f"Unexpected call: {method} {endpoint}")

        remote = MOD.apply_ruleset(
            "joshlacal/CatbirdMLSCore", PAYLOAD_PATH, gh_api=fake_gh_api
        )
        self.assertEqual(remote["id"], 99)
        self.assertEqual(
            calls,
            [
                ("GET", "repos/joshlacal/CatbirdMLSCore/rulesets"),
                ("PUT", "repos/joshlacal/CatbirdMLSCore/rulesets/99"),
                ("GET", "repos/joshlacal/CatbirdMLSCore/rulesets/99"),
            ],
        )

    def test_verify_detects_missing_status_check(self) -> None:
        payload = MOD.load_payload(PAYLOAD_PATH)
        bad_remote = {
            "id": 99,
            "name": "Protect main",
            "target": "branch",
            "enforcement": "active",
            "conditions": payload["conditions"],
            "rules": [
                {"type": "deletion"},
                {"type": "non_fast_forward"},
                {"type": "pull_request", "parameters": {}},
                {
                    "type": "required_status_checks",
                    "parameters": {
                        "required_status_checks": [{"context": "gitleaks"}]
                    },
                },
            ],
        }
        errors = MOD.verify_remote_ruleset(bad_remote, payload)
        self.assertTrue(any("CI Gate" in err for err in errors))

    def test_default_invocation_validates_locally_without_calling_github(self) -> None:
        stdout = io.StringIO()

        def fail_if_called(*args, **kwargs):
            raise AssertionError(f"gh must not be called on default invocation: {args!r} {kwargs!r}")

        with (
            mock.patch.object(MOD, "_run_gh_api", side_effect=fail_if_called) as mock_gh_api,
            mock.patch.object(MOD.subprocess, "run", side_effect=fail_if_called) as mock_subprocess_run,
            contextlib.redirect_stdout(stdout),
        ):
            rc = MOD.main([])

        self.assertEqual(rc, 0)
        mock_gh_api.assert_not_called()
        mock_subprocess_run.assert_not_called()
        self.assertIn("is valid", stdout.getvalue())
        self.assertIn("--apply", stdout.getvalue())

    def test_dry_run_validates_locally_without_calling_github(self) -> None:
        stdout = io.StringIO()

        def fail_if_called(*args, **kwargs):
            raise AssertionError(f"gh must not be called on --dry-run: {args!r} {kwargs!r}")

        with (
            mock.patch.object(MOD, "_run_gh_api", side_effect=fail_if_called) as mock_gh_api,
            mock.patch.object(MOD.subprocess, "run", side_effect=fail_if_called) as mock_subprocess_run,
            contextlib.redirect_stdout(stdout),
        ):
            rc = MOD.main(["--dry-run"])

        self.assertEqual(rc, 0)
        mock_gh_api.assert_not_called()
        mock_subprocess_run.assert_not_called()

    def test_default_invocation_rejects_invalid_payload_without_calling_github(self) -> None:
        def fail_if_called(*args, **kwargs):
            raise AssertionError(f"gh must not be called on invalid payload: {args!r} {kwargs!r}")

        with tempfile.TemporaryDirectory() as tmpdir:
            bad_payload = pathlib.Path(tmpdir) / "bad.json"
            bad_payload.write_text(json.dumps({"name": "Broken"}), encoding="utf-8")
            stderr = io.StringIO()
            with (
                mock.patch.object(MOD, "_run_gh_api", side_effect=fail_if_called) as mock_gh_api,
                mock.patch.object(MOD.subprocess, "run", side_effect=fail_if_called) as mock_subprocess_run,
                contextlib.redirect_stderr(stderr),
            ):
                rc = MOD.main(["--payload", str(bad_payload)])

        self.assertEqual(rc, 1)
        mock_gh_api.assert_not_called()
        mock_subprocess_run.assert_not_called()
        self.assertIn("Invalid ruleset payload", stderr.getvalue())

    def test_explicit_apply_flag_invokes_apply_ruleset(self) -> None:
        with (
            mock.patch.object(MOD, "apply_ruleset", return_value={"id": 42}) as mock_apply,
            mock.patch.object(MOD, "verify_ruleset") as mock_verify,
        ):
            rc = MOD.main(["--apply"])

        self.assertEqual(rc, 0)
        mock_apply.assert_called_once_with(MOD.DEFAULT_REPO, MOD.DEFAULT_PAYLOAD)
        mock_verify.assert_not_called()

    def test_verify_flag_invokes_verify_ruleset(self) -> None:
        with (
            mock.patch.object(MOD, "verify_ruleset", return_value={"id": 42}) as mock_verify,
            mock.patch.object(MOD, "apply_ruleset") as mock_apply,
        ):
            rc = MOD.main(["--verify"])

        self.assertEqual(rc, 0)
        mock_verify.assert_called_once_with(MOD.DEFAULT_REPO, MOD.DEFAULT_PAYLOAD)
        mock_apply.assert_not_called()


if __name__ == "__main__":
    unittest.main()
