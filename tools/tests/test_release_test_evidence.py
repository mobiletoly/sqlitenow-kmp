import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
import xml.etree.ElementTree as ET

from tools import release_test_evidence as evidence


class ReleaseTestEvidenceTest(unittest.TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.folder = Path(temporary.name)
        self.lane = self.folder / "compiler"
        self.lane.mkdir()
        self.identity = {"source": {"commit": "main", "tree": "tree"}, "repository": "test/sqlitenow",
                         "workflow": evidence.WORKFLOW, "version": "1.2.3", "profile_sha256": "a" * 64}
        self.runner = {"os": "macOS", "arch": "arm64", "image": "image", "java": "17"}
        self.origin = {"GITHUB_REPOSITORY": "test/sqlitenow", "GITHUB_RUN_ID": "41", "GITHUB_RUN_ATTEMPT": "2",
                       "GITHUB_WORKFLOW_REF": f"test/sqlitenow/{evidence.WORKFLOW}@refs/heads/main",
                       "GITHUB_WORKFLOW_SHA": "main"}
        self.roster = {"compiler": {"identity": self.identity, "lane": "compiler", "runner": self.runner,
                                    "cases": {"Compiler.first": "passed", "Migration.second": "passed"}}}
        self.report("Compiler", "first")
        self.report("Migration", "second")
        (self.lane / "command.log").write_text(f"> Task {evidence.COMPILER_TASK}\n")
        self.seal()

    def report(self, owner, name, skipped=False):
        report = ET.Element("testsuite", tests="1", errors="0", failures="0", skipped=str(int(skipped)))
        test = ET.SubElement(report, "testcase", classname=owner, name=name)
        if skipped:
            ET.SubElement(test, "skipped")
        ET.ElementTree(report).write(self.lane / f"TEST-{owner}.xml")

    def seal(self):
        cases = evidence.body_results("compiler", self.lane)
        receipt = {"format": 1, "lane": "compiler", "identity": self.identity, "origin": self.origin,
                   "runner": self.runner, "command": evidence.command("compiler"),
                   "cases": cases, "sha256": evidence.inventory(self.lane)}
        (self.lane / "receipt.json").write_text(json.dumps(receipt))

    def verify(self, identity=None, attempt=2):
        evidence.verify(self.folder, "compiler", identity or self.identity, 41, attempt, self.roster)

    def test_intact_receipt_and_producer_bindings(self):
        self.verify()
        for identity, attempt in ((self.identity | {"profile_sha256": "b" * 64}, 2),
                                  (self.identity | {"source": {"commit": "other", "tree": "tree"}}, 2),
                                  (self.identity, 1)):
            with self.subTest(identity=identity, attempt=attempt), self.assertRaisesRegex(ValueError, "binding"):
                self.verify(identity, attempt)

    def test_an_omitted_class_is_rejected_even_when_report_and_inventory_agree(self):
        (self.lane / "TEST-Migration.xml").unlink()
        self.seal()
        with self.assertRaisesRegex(ValueError, "missing=.*Migration.second"):
            self.verify()

    def test_a_skipped_mandatory_body_is_rejected_by_disposition(self):
        self.report("Migration", "second", skipped=True)
        self.seal()
        with self.assertRaisesRegex(ValueError, "disposition=.*Migration.second"):
            self.verify()

    def test_reused_gradle_task_is_rejected(self):
        (self.lane / "command.log").write_text(f"> Task {evidence.COMPILER_TASK} UP-TO-DATE\n")
        with self.assertRaisesRegex(ValueError, "fresh Gradle"):
            self.verify()

    def test_missing_receipt_never_substitutes_for_fresh_evidence(self):
        (self.lane / "receipt.json").unlink()
        with self.assertRaises(FileNotFoundError):
            self.verify()

    def test_expected_owner_and_swift_skip_require_an_exact_roster(self):
        folder = self.folder / "generated-sync"
        folder.mkdir()
        case = next(iter(evidence.SWIFT_LIVE))
        passed = "-[SyncFixtureTests.SyncFixtureTests testCore]"
        (folder / "command.log").write_text(
            "> Task :swift:fixtures:package:sync:swiftTest\n"
            f"Test Case '{case}' skipped (0.0 seconds).\n"
            f"Test Case '{passed}' passed (0.0 seconds).\n"
            "Executed 2 tests, with 1 test skipped and 0 failures (0.0 seconds)\n"
        )
        result = evidence.body_results("generated-sync", folder)
        evidence.compare_cases(result, {case: "separate-live-owner", passed: "passed"}, "generated-sync")
        with self.assertRaisesRegex(ValueError, "disposition"):
            evidence.compare_cases(result, {case: "passed", passed: "passed"}, "generated-sync")
