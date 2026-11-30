import io
import json
from pathlib import Path
import tarfile
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from tools import release_artifacts as release


class ReleaseInputTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.path = release.DISTRIBUTION / "Package.swift"
        self.file = self.root / self.path
        self.file.parent.mkdir(parents=True)
        self.file.write_text("qualified package")
        self.bundle = self.root / "release.tar"
        self.receipt = self.root / "receipt.json"
        self.version = "1.2.3"
        self.tree = self.enterContext(patch.object(release, "tree_id", return_value="qualified-tree"))
        self.enterContext(patch.object(release, "payload_files", return_value=[self.path]))
        release.seal(self.root, self.version, self.bundle, self.receipt)

    def restore(self):
        release.restore(self.root, self.version, self.bundle, self.receipt)

    def test_restore_reproduces_qualified_file(self):
        self.file.unlink()
        self.restore()
        self.assertEqual("qualified package", self.file.read_text())

    def test_changed_candidate_inputs_after_consumer_fail(self):
        self.file.write_text("repacked")
        with self.assertRaisesRegex(ValueError, "inputs changed"):
            release.verify(self.root, self.version, self.bundle, self.receipt)

    def test_repacked_archive_with_intact_files_fails_receipt(self):
        self.file.unlink()
        with self.bundle.open("ab") as stream:
            stream.write(b"repacked")
        with self.assertRaisesRegex(ValueError, "qualified tree, version or bytes"):
            self.restore()
        self.assertFalse(self.file.exists())

    def test_wrong_tree_version_and_absent_receipt_fail(self):
        self.file.unlink()
        with self.assertRaises(ValueError):
            release.restore(self.root, "1.2.4", self.bundle, self.receipt)
        self.tree.return_value = "different-tree"
        with self.assertRaises(ValueError):
            self.restore()
        self.receipt.unlink()
        with self.assertRaises(FileNotFoundError):
            self.restore()

    def test_inspect_rejects_inconsistent_member_seal_before_extracting(self):
        proof = json.loads(self.receipt.read_text())
        proof["files"][self.path.as_posix()] = "0" * 64
        self.receipt.write_text(json.dumps(proof))
        with self.assertRaisesRegex(ValueError, "member differs from its receipt"):
            release.inspect_bundle(self.root, self.version, self.bundle, self.receipt)

    def test_clean_checkout_guard_covers_untracked_inputs(self):
        with patch.object(release.subprocess, "check_output", return_value=b"?? unexpected.in\0") as status:
            with self.assertRaisesRegex(ValueError, "clean candidate checkout"):
                release.require_clean_checkout(self.root)
        self.assertIn("--untracked-files=all", status.call_args.args[0])

    def test_member_cannot_overwrite_source_even_with_matching_digest(self):
        filename = "build.gradle.kts"
        with tarfile.open(self.bundle, "w") as archive:
            info = tarfile.TarInfo(filename)
            info.size = 1
            archive.addfile(info, io.BytesIO(b"x"))
        proof = json.loads(self.receipt.read_text())
        proof.update(sha256=release.digest(self.bundle), files={filename: "untrusted"})
        self.receipt.write_text(json.dumps(proof))
        with self.assertRaisesRegex(ValueError, "destination"):
            self.restore()
        self.assertFalse((self.root / filename).exists())


class DistributionInventoryTest(unittest.TestCase):
    def test_includes_every_file_eligible_for_the_distribution_tag(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            dist = root / release.DISTRIBUTION
            (dist / "swift").mkdir(parents=True)
            (dist / ".sqlitenow").mkdir()
            for name in ("Package.swift", "LICENSE", "README.md", "NOTICE"):
                (dist / name).write_text(name)
            files = {path.name for path in release.distribution_files(root)}
            self.assertEqual(files, {"Package.swift", "LICENSE", "README.md", "NOTICE"})
            (dist / ".git").mkdir()
            with self.assertRaisesRegex(ValueError, "unexpected Swift distribution entry"):
                release.distribution_files(root)


class SwiftReleaseMappingTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.version = "1.2.3"
        dist = self.root / release.DISTRIBUTION
        self.package = dist / "Package.swift"
        self.marker = dist / ".sqlitenow/release-distribution.json"
        self.resource = dist / "swift/plugin/sqlitenow-plugin/Sources/SQLiteNowGenerateCore/Resources/release-distribution.json"
        self.marker.parent.mkdir(parents=True)
        self.resource.parent.mkdir(parents=True)
        repository = "example/sqlitenow"
        self.enterContext(patch.dict("os.environ", {"GITHUB_REPOSITORY": repository}))
        metadata = {"sqliteNowVersion": self.version, "runtimeArtifacts": {}}
        self.lines = []
        for mode, (asset, manifest) in zip(("core", "sync", "compiler"), release.swift_assets(self.version).items()):
            name = asset.name.split("-")[0]
            file = self.root / asset
            file.parent.mkdir(parents=True)
            file.write_text(mode)
            checksum = release.digest(file)
            url = f"https://github.com/{repository}/releases/download/v{self.version}/{asset.name}"
            self.lines.append(f'.binaryTarget(name: "{name}", url: "{url}", checksum: "{checksum}")')
            (self.root / manifest).write_text(json.dumps({"runtimeModuleName": name, "artifactName": asset.name,
                "artifactUrl": url, "sqliteNowVersion": self.version, "checksum": checksum}))
            if mode == "compiler":
                metadata.update(compilerBinaryTargetName=name, compilerArtifactUrl=url, compilerArtifactChecksum=checksum)
            else:
                metadata["runtimeArtifacts"][mode] = {"kind": "remoteZip", "runtimeModuleName": name,
                    "url": url, "checksum": checksum, "sqliteNowVersion": self.version}
        self.marker.write_text(json.dumps(metadata))
        self.resource.write_bytes(self.marker.read_bytes())
        self.package.write_text("\n".join(self.lines))

    def test_exact_release_targets_map_to_their_own_archive(self):
        self.assertEqual(len(release.validate_swift_inputs(self.root, self.version)), 6)
        core, sync, compiler = self.lines
        self.package.write_text("\n".join((
            core.replace("SQLiteNowCoreRuntime\",", "SQLiteNowSyncRuntime\",", 1),
            sync.replace("SQLiteNowSyncRuntime\",", "SQLiteNowCoreRuntime\",", 1),
            compiler,
        )))
        with self.assertRaisesRegex(ValueError, "public binary target mapping"):
            release.validate_swift_inputs(self.root, self.version)

    def test_generator_resource_is_bound_to_the_same_mapping(self):
        self.resource.write_text("{}")
        with self.assertRaisesRegex(ValueError, "Swift generator resource"):
            release.validate_swift_inputs(self.root, self.version)
