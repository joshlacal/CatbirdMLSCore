import importlib.util
import pathlib
import sys
import unittest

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


if __name__ == "__main__":
    unittest.main()
