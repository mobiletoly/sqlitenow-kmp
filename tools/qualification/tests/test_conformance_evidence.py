import hashlib
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
import xml.etree.ElementTree as ET

from tools.qualification import conformance_evidence as evidence


class PairedConformanceEvidenceTest(unittest.TestCase):
    def setUp(self):
        sandbox = TemporaryDirectory()
        self.addCleanup(sandbox.cleanup)
        self.root = Path(sandbox.name)
        self.packet = self.root / "packet"
        self.go = self.root / "go"
        self.inputs = self.enterContext(patch.object(evidence, "inputs", return_value={
            "go_mod_sha256": "a", "swagger_sha256": "b", "corpus_manifest_sha256": "c", "recovery_pins_sha256": "d"}))
        evidence.begin(self.packet, self.root, self.go)
        self.result = (self.root / "library-oversqlite/build/test-results/oversqliteCrossRepoConformanceJvm"
                       / f"TEST-{evidence.OWNER}.xml")
        self.result.parent.mkdir(parents=True)
        self.suite = ET.Element("testsuite", tests="5", failures="0", errors="0", skipped="0")
        for method in sorted(evidence.METHODS):
            ET.SubElement(self.suite, "testcase", name=method, classname=evidence.OWNER)
        self.result.write_bytes(ET.tostring(self.suite))
        (self.packet / "gradle.log").write_text("go_mod_sha256=a\nswagger_sha256=b\n> Task " + evidence.TASK + "\n")
        one_entry = [{"name": "test", "kind": "directory", "sha256": hashlib.sha256(b"test").hexdigest()}]
        (self.packet / "runtime.json").write_text(json.dumps({
            "goRoot": str(self.go.resolve()), "corpusRoot": str(evidence.corpus_root(self.root)),
            "goModSha256": "a", "swaggerSha256": "b", "corpusManifestSha256": "c", "recoveryPinsSha256": "d",
            "task": evidence.TASK, "rerun": "full", "gradle": "9.6.0", "daemonJava": "21", "testJava": "17",
            "testJavaVendor": "Temurin", "testJavaReleaseSha256": hashlib.sha256(b"release").hexdigest(),
            "classpath": one_entry, "testClasses": one_entry,
        }))

    def finish(self):
        evidence.finish(self.packet, self.root, self.go)

    def test_verified_packet_rejects_source_drift_and_modified_log(self):
        self.finish()
        evidence.inspect(self.packet, self.root, self.go)
        self.inputs.return_value = {"frozen": False}
        with self.assertRaisesRegex(ValueError, "current source or runner"):
            evidence.inspect(self.packet, self.root, self.go)
        (self.packet / "gradle.log").write_text("different")
        with self.assertRaisesRegex(ValueError, "receipt mismatch"):
            evidence.inspect(self.packet, self.root, None)

    def test_invalid_native_output_never_seals(self):
        for kind in ("wrong-class", "duplicate", "skipped", "suite-error", "cached", "stale"):
            with self.subTest(kind=kind):
                suite = ET.fromstring(ET.tostring(self.suite))
                if kind == "wrong-class":
                    suite[0].set("classname", "OtherTest")
                if kind == "duplicate":
                    suite[0].set("name", suite[1].get("name"))
                if kind == "skipped":
                    ET.SubElement(suite[0], "skipped")
                if kind == "suite-error":
                    suite.set("errors", "1")
                self.result.write_bytes(ET.tostring(suite))
                (self.packet / "gradle.log").write_text("go_mod_sha256=a\nswagger_sha256=b\n> Task " + evidence.TASK +
                                                       (" FROM-CACHE" if kind == "cached" else "") + "\n")
                if kind == "stale":
                    os.utime(self.result, ns=(1, 1))
                with self.assertRaises(ValueError):
                    self.finish()
                self.assertFalse((self.packet / "receipt.json").exists())
                (self.packet / "junit.xml").unlink(missing_ok=True)

    def test_junit_from_an_extra_owner_never_seals(self):
        self.result.with_name("TEST-Other.xml").write_bytes(ET.tostring(self.suite))
        with self.assertRaisesRegex(ValueError, "only the Go Swagger owner"):
            self.finish()
        self.assertFalse((self.packet / "receipt.json").exists())

    def test_wrong_test_inputs_or_malformed_classpath_never_seal(self):
        runtime_path = self.packet / "runtime.json"
        runtime = json.loads(runtime_path.read_text())
        for key, value, error in (
            ("corpusRoot", "/other/corpus", "different Go or corpus"),
            ("rerun", "task", "classpath evidence"),
            ("goRoot", "/other/go", "different Go or corpus"),
            ("swaggerSha256", "unexpected", "different Go or corpus"),
            ("classpath", [{"name": "test.jar", "kind": "file", "sha256": ""}], "classpath evidence"),
        ):
            with self.subTest(field=key):
                runtime_path.write_text(json.dumps(runtime | {key: value}))
                with self.assertRaisesRegex(ValueError, error):
                    self.finish()
                self.assertFalse((self.packet / "receipt.json").exists())
                (self.packet / "junit.xml").unlink(missing_ok=True)

    def test_main_run_must_match_origin_commit_and_attempt(self):
        commit = "abcdef"
        repo = "example/sqlitenow"
        path = ".github/workflows/oversqlite-conformance.yml"
        run = {"path": path, "id": 42, "run_attempt": 2, "repository": {"full_name": repo},
               "head_repository": {"full_name": repo}, "head_sha": commit, "head_branch": "main",
               "status": "completed", "event": "push", "conclusion": "success"}
        start = {"inputs": {"sqlitenow": {"commit": commit}}, "origin": {
            "GITHUB_REPOSITORY": repo, "GITHUB_WORKFLOW_REF": f"{repo}/{path}@refs/heads/main", "GITHUB_WORKFLOW_SHA": commit,
            "GITHUB_RUN_ID": "42", "GITHUB_RUN_ATTEMPT": "2", "GITHUB_EVENT_NAME": "push",
            "GITHUB_REF": "refs/heads/main", "GITHUB_SHA": commit}}
        evidence.compare_main_run(start, run)
        for change in ({"run_attempt": 1}, {"event": "pull_request"}, {"head_sha": "other"}, {"conclusion": "failure"}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                evidence.compare_main_run(start, run | change)

    def test_reusable_rehearsal_origin_and_previous_completed_attempt(self):
        commit = "release-commit"
        repo = "example/sqlitenow"
        path = ".github/workflows/publish.yml"
        run = {"path": path + "@refs/heads/main", "id": 23, "run_attempt": 1, "repository": {"full_name": repo},
               "head_repository": {"full_name": repo}, "head_sha": commit, "head_branch": "main",
               "status": "completed", "event": "workflow_dispatch", "conclusion": "failure"}
        start = {"inputs": {"sqlitenow": {"commit": commit}}, "origin": {
            "GITHUB_REPOSITORY": repo, "GITHUB_WORKFLOW_REF": f"{repo}/{path}@refs/heads/main",
            "GITHUB_WORKFLOW_SHA": commit, "GITHUB_RUN_ID": "23", "GITHUB_RUN_ATTEMPT": "1",
            "GITHUB_EVENT_NAME": "workflow_dispatch", "GITHUB_REF": "refs/heads/main", "GITHUB_SHA": commit}}
        evidence.compare_main_run(start, run, require_success=False)
        with self.assertRaises(ValueError):
            evidence.compare_main_run(start, run)
        evidence.compare_main_run(start, run | {"conclusion": "success"})
        with self.assertRaises(ValueError):
            evidence.compare_main_run(start, run | {"event": "push", "conclusion": "success"})
        with self.assertRaisesRegex(ValueError, "workflow path"):
            evidence.compare_main_run(start, run | {"path": path + "@feature", "conclusion": "success"})
