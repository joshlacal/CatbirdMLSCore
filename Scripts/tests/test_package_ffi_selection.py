"""Exercise SwiftPM's actual binary selection before it can fetch an old release."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]


class PackageFFISelection(unittest.TestCase):
    def test_only_exact_artifact_is_selected(self):
        with tempfile.TemporaryDirectory() as temp:
            core = Path(temp) / "CatbirdMLSCore"
            core.mkdir()
            shutil.copyfile(ROOT / "Package.swift", core / "Package.swift")
            binding = core / "Sources/CatbirdMLS/CatbirdMLS.swift"
            binding.parent.mkdir(parents=True)
            binding.write_bytes(b"fixture binding")
            binding_digest = hashlib.sha256(binding.read_bytes()).hexdigest()
            framework = core / "Sources/CatbirdMLSFFI.xcframework"
            library = framework / "ios-arm64/libCatbirdMLSFFI.a"
            library.parent.mkdir(parents=True)
            library.write_bytes(b"qualified library")
            marker = framework / "labyrinth-space-protocol.json"
            marker.write_text(json.dumps({
                "protocolVersion": 20261023, "features": ["labyrinth"], "sourceFingerprint": "1" * 64,
                "artifactScope": "apple-all-targets", "generatedSwiftSHA256": binding_digest,
                "librarySHA256": {"ios-arm64/libCatbirdMLSFFI.a": hashlib.sha256(library.read_bytes()).hexdigest()}
            }))
            receipt = core / "DevelopmentIntegration/spaces-apple-artifact-manifest.json"
            receipt.parent.mkdir()
            selected = receipt.with_name("spaces-selected-inputs.json")
            selected.write_text("fixture source revision")
            receipt.write_text(json.dumps({
                "selected_inputs": {"sha256": hashlib.sha256(selected.read_bytes()).hexdigest()},
                "source": {"bundle_sha256": "1" * 64},
                "framework": {"files": {str(p.relative_to(framework)): {"sha256": hashlib.sha256(p.read_bytes()).hexdigest()}
                                        for p in (library, marker)}}
            }))
            def dump(force_remote=False):
                env = dict(os.environ)
                env.pop("CATBIRD_MLS_FFI_PATH", None)
                env["CATBIRD_MLS_LOCAL_INTEGRATION"] = "0" if force_remote else "1"
                return subprocess.run(["swift", "package", "--manifest-cache", "none", "dump-package"],
                                      cwd=core, env=env, capture_output=True, text=True, timeout=60)
            initial = dump()
            self.assertEqual(initial.returncode, 0, initial.stderr)
            targets = json.loads(initial.stdout)["targets"]
            self.assertEqual(next(t["path"] for t in targets if t["name"] == "CatbirdMLSFFI"),
                             "Sources/CatbirdMLSFFI.xcframework")
            selected.write_text("a subsequent native build")
            stale = dump()
            self.assertNotEqual(stale.returncode, 0)
            self.assertIn("Local XCFramework does not match", stale.stderr)
            selected.write_text("fixture source revision")
            library.write_bytes(b"different library")
            mismatch = dump()
            self.assertNotEqual(mismatch.returncode, 0)
            self.assertIn("Local XCFramework does not match", mismatch.stderr)
            published = core / "Scripts/ffi-release-inputs.json"
            published.parent.mkdir()
            shutil.copyfile(ROOT / "Scripts/ffi-release-inputs.json", published)
            missing_release = dump(force_remote=True)
            self.assertNotEqual(missing_release.returncode, 0)
            self.assertIn("No published CatbirdMLSFFI release matches", missing_release.stderr)

            sources = {"catbird-mls": "1" * 40, "catbird-atproto": "2" * 40, "labyrinth": "3" * 40}
            qualified = json.loads(receipt.read_text())
            qualified["source"]["repositories"] = {name: {"commit": commit} for name, commit in sources.items()}
            qualified["source"]["local_path_dependencies"] = {"catbird-atproto": {}, "labyrinth": {}}
            receipt.write_text(json.dumps(qualified))
            release = json.loads(published.read_text())
            release.update(generated_swift_sha256=binding_digest, sources=sources)
            published.write_text(json.dumps(release))
            valid = dump(force_remote=True)
            self.assertEqual(valid.returncode, 0, valid.stderr)
            for name in ("Petrel-rust", "PetrelCatbird-rust"):
                sources[name] = "5" * 40
                qualified["source"]["local_path_dependencies"][name] = {}
                qualified["source"]["repositories"][name] = {"commit": sources[name]}
            receipt.write_text(json.dumps(qualified))
            self.assertNotEqual(dump(force_remote=True).returncode, 0)
            published.write_text(json.dumps(release))
            current = dump(force_remote=True)
            self.assertEqual(current.returncode, 0, current.stderr)
            # Identical generated Swift does not establish which Rust code or archive was published.
            for changed in (
                {"sources": {**sources, "catbird-mls": "4" * 40}},
                {"sources": {**sources, "Petrel-rust": "4" * 40}},
                {"sources": {**sources, "PetrelCatbird-rust": "4" * 40}},
                {"sources": {name: sha for name, sha in sources.items() if name != "labyrinth"}},
                {"archive_sha256": "0" * 64}, {"release_tag": "v0.0.0"}
            ):
                with self.subTest(changed=changed):
                    published.write_text(json.dumps({**release, **changed}))
                    rejected = dump(force_remote=True)
                    self.assertNotEqual(rejected.returncode, 0)
                    self.assertIn("No published CatbirdMLSFFI release matches", rejected.stderr)

    def test_real_checkout_published_artifact_manifest_evaluates(self):
        env = dict(os.environ)
        env.pop("CATBIRD_MLS_FFI_PATH", None)
        env["CATBIRD_MLS_LOCAL_INTEGRATION"] = "0"
        result = subprocess.run(
            ["swift", "package", "--manifest-cache", "none", "dump-package"],
            cwd=ROOT,
            env=env,
            capture_output=True,
            text=True,
            timeout=60,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        published = json.loads((ROOT / "Scripts/ffi-release-inputs.json").read_text())
        targets = json.loads(result.stdout)["targets"]
        ffi_target = next(t for t in targets if t["name"] == "CatbirdMLSFFI")
        expected_url = (
            "https://github.com/joshlacal/CatbirdMLSCore/releases/download/"
            f"{published['release_tag']}/CatbirdMLSFFI.xcframework.zip"
        )
        self.assertEqual(ffi_target["url"], expected_url)
        self.assertEqual(ffi_target["checksum"], published["archive_sha256"])

    def test_sha256_padding_and_multiblock_payloads(self):
        # Exercise empty (0 B), single-block boundary (55 B), two-block padding
        # boundaries (56 B, 63 B, 64 B), and multi-block (>64 B) payloads with
        # full 0x00..0xc7 byte range against Python's hashlib.sha256.
        with tempfile.TemporaryDirectory() as temp:
            core = Path(temp) / "CatbirdMLSCore"
            core.mkdir()
            shutil.copyfile(ROOT / "Package.swift", core / "Package.swift")
            binding = core / "Sources/CatbirdMLS/CatbirdMLS.swift"
            binding.parent.mkdir(parents=True)
            binding.write_bytes(bytes(range(200)))
            binding_digest = hashlib.sha256(binding.read_bytes()).hexdigest()

            framework = core / "Sources/CatbirdMLSFFI.xcframework"
            library = framework / "ios-arm64/libCatbirdMLSFFI.a"
            library.parent.mkdir(parents=True)
            library.write_bytes(bytes((i * 37) & 0xFF for i in range(193)))

            edge_payloads = {
                "edge-0.bin": b"",
                "edge-55.bin": b"a" * 55,
                "edge-56.bin": b"b" * 56,
                "edge-63.bin": b"c" * 63,
                "edge-64.bin": b"d" * 64,
                "edge-200.bin": bytes(range(200)),
            }
            tracked_files = [library]
            for rel, payload in edge_payloads.items():
                path = framework / rel
                path.write_bytes(payload)
                tracked_files.append(path)

            marker = framework / "labyrinth-space-protocol.json"
            marker.write_text(json.dumps({
                "protocolVersion": 20261023,
                "features": ["labyrinth"],
                "sourceFingerprint": "1" * 64,
                "artifactScope": "apple-all-targets",
                "generatedSwiftSHA256": binding_digest,
                "librarySHA256": {
                    "ios-arm64/libCatbirdMLSFFI.a": hashlib.sha256(library.read_bytes()).hexdigest()
                },
            }))
            tracked_files.append(marker)

            receipt = core / "DevelopmentIntegration/spaces-apple-artifact-manifest.json"
            receipt.parent.mkdir()
            selected = receipt.with_name("spaces-selected-inputs.json")
            selected.write_bytes(b"s" * 56)
            receipt.write_text(json.dumps({
                "selected_inputs": {"sha256": hashlib.sha256(selected.read_bytes()).hexdigest()},
                "source": {"bundle_sha256": "1" * 64},
                "framework": {
                    "files": {
                        str(p.relative_to(framework)): {"sha256": hashlib.sha256(p.read_bytes()).hexdigest()}
                        for p in tracked_files
                    }
                },
            }))

            env = dict(os.environ)
            env.pop("CATBIRD_MLS_FFI_PATH", None)
            env["CATBIRD_MLS_LOCAL_INTEGRATION"] = "1"
            ok = subprocess.run(
                ["swift", "package", "--manifest-cache", "none", "dump-package"],
                cwd=core,
                env=env,
                capture_output=True,
                text=True,
                timeout=60,
            )
            self.assertEqual(ok.returncode, 0, ok.stderr)
            targets = json.loads(ok.stdout)["targets"]
            self.assertEqual(
                next(t["path"] for t in targets if t["name"] == "CatbirdMLSFFI"),
                "Sources/CatbirdMLSFFI.xcframework",
            )

            # Flip a single byte in the >64-byte file to prove multi-block mismatch is caught.
            (framework / "edge-200.bin").write_bytes(bytes(range(199)) + bytes([0xFF]))
            bad = subprocess.run(
                ["swift", "package", "--manifest-cache", "none", "dump-package"],
                cwd=core,
                env=env,
                capture_output=True,
                text=True,
                timeout=60,
            )
            self.assertNotEqual(bad.returncode, 0)
            self.assertIn("Local XCFramework does not match", bad.stderr)


if __name__ == "__main__":
    unittest.main()
