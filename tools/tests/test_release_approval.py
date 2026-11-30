import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from tools import release_approval as approval


class ReleaseApprovalTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.source = {"commit": "current", "tree": "tree"}
        self.enterContext(patch.object(approval, "source", return_value=self.source))
        profile = self.root / approval.PROFILE
        profile.parent.mkdir(parents=True)
        profile.write_text(json.dumps({"schedule": {"logical_roots": {
            name: {"members": [name + "-member"], "inherited_cumulative_native_budget_seconds": 3600}
            for name in approval.ROOTS}}}))
        evidence = {}
        for role in approval.ROOTS | approval.LIVE_ROLES:
            witness = self.witness(role)
            witness.update(bodies=24, runner="qualified runner", cleanup="passed", disposition="fresh")
            if role in approval.ROOTS:
                witness.update(members=[role + "-member"], runner_seconds=42)
            if role in approval.LIVE_ROLES:
                witness.update(authorities=[{"server_sha256": "a" * 64, "scope": "owned", "database": "PG17.11",
                                             "durability": "fsync=on"}])
            if role in approval.PG17_ROLES:
                witness["authorities"][0].update(postgres_version="17.11", durability=approval.PG17_DURABILITY.copy())
            if role == "mixed-generation":
                witness["directions"] = sorted(approval.DIRECTIONS)
            if role == "returning-devices":
                witness["selectors"] = sorted(approval.RETURNING)
            evidence[role] = witness
        self.proof = {"format": 1, "repository": "test/sqlitenow", "source": self.source, "version": "1.2.3",
                      "run_id": 41, "run_attempt": 2, "payload_sha256": "b" * 64,
                      "main_ci": {"id": 40, "attempt": 1},
                      "signed_central": {"storage_id": "signed-1", "sha256": "d" * 64, "signer_fingerprint": "A" * 40},
                      "test_rosters": {"swift": {}, "compiler": {}},
                      "artifacts": {role: {"id": index, "attempt": 1 if role == "release" else 2, "sha256": "c" * 64}
                                    for index, role in enumerate(approval.JOBS, 1)},
                      "qualification": {"source": self.source, "profile_sha256": approval.release_artifacts.digest(profile),
                                        "verdict": self.witness("verdict") | {"outcome": "eligible", "reviewer": "reviewer"},
                                        "evidence": evidence}}
        roster_path = self.root / "rosters.json"
        roster_path.write_text(json.dumps(self.proof["test_rosters"]))
        self.proof["qualification"]["test_rosters"] = {"reference": "rosters.json",
                                                       "sha256": approval.release_artifacts.digest(roster_path)}

    def witness(self, filename):
        path = self.root / filename
        path.write_text("reviewed evidence for " + filename)
        return {"reference": filename, "sha256": approval.release_artifacts.digest(path)}

    def validate(self):
        approval.validate_approval(self.proof, self.root, "test/sqlitenow", "1.2.3")

    def run_info(self, attempt):
        repo = {"full_name": "test/sqlitenow"}
        return {"id": 41, "run_attempt": attempt, "head_branch": "main", "event": "workflow_dispatch",
                "path": approval.WORKFLOW + "@main", "head_sha": "current", "repository": repo, "head_repository": repo,
                "status": "completed", "conclusion": "failure" if attempt == 1 else "success"}

    def test_approval_binds_reviewed_signed_roots_and_native_evidence(self):
        self.validate()
        approval.verify_review_files(self.proof["qualification"], self.root, self.proof["test_rosters"])
        self.proof["qualification"]["evidence"]["old-kt-heavy"]["members"] = []
        with self.assertRaisesRegex(ValueError, "incomplete or infeasible signed root"):
            self.validate()
        (self.root / "returning-devices").write_text("different evidence")
        with self.assertRaisesRegex(ValueError, "review evidence changed"):
            approval.verify_review_files(self.proof["qualification"], self.root, self.proof["test_rosters"])

    def test_test_rosters_must_match_the_independent_review_file(self):
        self.proof["test_rosters"]["compiler"] = {"compiler": {"cases": {"OnlyOneTest": "passed"}}}
        with self.assertRaisesRegex(ValueError, "differ from the independent review"):
            approval.verify_review_files(self.proof["qualification"], self.root, self.proof["test_rosters"])

    def test_mixed_pg17_and_returning_receipts_have_distinct_obligations(self):
        mixed = self.proof["qualification"]["evidence"]["mixed-generation"]
        mixed["bodies"] = 2
        with self.assertRaisesRegex(ValueError, "24 mixed-generation"):
            self.validate()
        mixed["bodies"] = 24
        mixed["authorities"][0]["durability"]["fsync"] = "off"
        with self.assertRaisesRegex(ValueError, "PG17.11 durability"):
            self.validate()
        mixed["authorities"][0]["durability"]["fsync"] = "on"
        self.proof["qualification"]["evidence"]["returning-devices"]["selectors"].pop()
        with self.assertRaisesRegex(ValueError, "three returning-device"):
            self.validate()

    def test_exact_approved_earlier_packaging_survives_test_only_retry(self):
        approval.validate_run(self.run_info(1), self.proof, 1)
        approval.validate_run(self.run_info(2), self.proof, 2)
        for change in ({"id": 42}, {"head_sha": "other"}, {"conclusion": "failure"}, {"head_branch": "preview"},
                       {"path": approval.WORKFLOW + "@feature"}):
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, "successful exact-main|workflow path"):
                approval.validate_run(self.run_info(2) | change, self.proof, 2)
        info = {"id": self.proof["artifacts"]["release"]["id"], "name": "qualified-release-1.2.3-1",
                "digest": "sha256:" + "c" * 64, "expired": False, "workflow_run": {"id": 41, "head_sha": "current"}}
        approval.validate_artifact(info, self.proof, "release")
        for change in ({"id": 99}, {"digest": "sha256:" + "d" * 64}, {"expired": True},
                       {"name": "qualified-release-1.2.3-2"}, {"workflow_run": {"id": 42, "head_sha": "current"}}):
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, "approved release producer"):
                approval.validate_artifact(info | change, self.proof, "release")

    def test_approved_payload_must_have_unchanged_producer_bytes(self):
        folder = self.root / "stage"
        folder.mkdir()
        bundle = folder / "release.tar"
        bundle.write_text("reviewed")
        self.proof["payload_sha256"] = approval.release_artifacts.digest(bundle)
        (folder / "qualification.json").touch()
        record = {"repository": "test/sqlitenow", "source": self.source, "version": "1.2.3",
                  "run_id": 41, "attempt": 1, "runner": {"os": "macOS", "arch": "ARM64", "image": "image"}}
        (folder / "producer.json").write_text(json.dumps(record))
        approval.verify_producer(folder, self.proof)
        bundle.write_text("different valid rehearsal payload")
        with self.assertRaisesRegex(ValueError, "approved producer or payload"):
            approval.verify_producer(folder, self.proof)

    def test_packet_admission_fetches_the_pinned_jobs_and_receipts(self):
        run_path = "repos/test/sqlitenow/actions/runs/41/attempts/"
        artifact_path = "repos/test/sqlitenow/actions/artifacts/"
        by_id = {item["id"]: role for role, item in self.proof["artifacts"].items()}

        def get(endpoint):
            if endpoint == "repos/test/sqlitenow/actions/runs/40/attempts/1":
                return self.main_ci_run()
            if endpoint.startswith(run_path):
                attempt = int(endpoint.removeprefix(run_path).split("/")[0])
                if "/jobs?" not in endpoint:
                    return self.run_info(attempt)
                return {"jobs": [{"name": sorted(approval.JOBS[role])[0], "conclusion": "success"}
                                 for role, pin in self.proof["artifacts"].items() if pin["attempt"] == attempt]}
            identity = int(endpoint.removeprefix(artifact_path))
            role = by_id[identity]
            pin = self.proof["artifacts"][role]
            name = {"release": "qualified-release-1.2.3", "conformance": "paired-conformance"}.get(
                role, f"release-tests-{role}")
            return {"id": identity, "name": f"{name}-{pin['attempt']}", "digest": "sha256:" + "c" * 64,
                    "expired": False, "workflow_run": {"id": 41, "head_sha": "current"}}

        canonical_input = {"tree": "tree", "commit": "current", "untracked": {},
                           "tracked_diff_sha256": approval.EMPTY_SHA256}
        corpus = self.root / "oversqlite-contracts"
        (corpus / "recovery").mkdir(parents=True)
        (corpus / "MANIFEST.sha256").write_text("manifest")
        (corpus / "recovery/authority-pins.json").write_text("pins")
        inputs = {"sqlitenow": canonical_input, "go": canonical_input | {"commit": approval.GO_COMMIT},
                  "corpus_manifest_sha256": approval.release_artifacts.digest(corpus / "MANIFEST.sha256"),
                  "recovery_pins_sha256": approval.release_artifacts.digest(corpus / "recovery/authority-pins.json")}
        verifier = self.enterContext(patch.object(approval.release_test_evidence, "verify"))
        paired = self.enterContext(patch.object(approval.conformance_evidence, "compare_main_run"))
        self.enterContext(patch.object(approval.conformance_evidence, "check_packet",
                                      return_value={"inputs": inputs}))
        self.enterContext(patch.object(approval.release_artifacts, "checked_receipt"))
        self.enterContext(patch.object(approval, "verify_producer"))
        self.enterContext(patch.object(approval, "gh_json", side_effect=get))
        fetch = self.enterContext(patch.object(approval, "download"))
        self.assertEqual(approval.verify_rehearsal(self.proof, self.root, self.root), self.root / "release")
        self.assertEqual([call.args[0] for call in fetch.call_args_list],
                         [f"{artifact_path}{item['id']}/zip" for item in self.proof["artifacts"].values()])
        self.assertEqual(verifier.call_count, 2)
        self.assertEqual(paired.call_args.args[1]["run_attempt"], 2)
        canonical_input["tree"] = "different"
        with self.assertRaisesRegex(ValueError, "exact candidate checkout"):
            approval.verify_rehearsal(self.proof, self.root, self.root)

    def main_ci_run(self):
        return self.run_info(2) | {"id": 40, "run_attempt": 1, "event": "push", "path": approval.MAIN_CI_WORKFLOW}

    def test_main_ci_must_pass_on_the_approved_commit(self):
        approval.validate_main_ci(self.main_ci_run(), self.proof)
        for changes in ({"head_sha": "different"}, {"conclusion": "failure"}, {"event": "workflow_dispatch"}):
            with self.subTest(changes=changes), self.assertRaisesRegex(ValueError, "passing exact-main CI"):
                approval.validate_main_ci(self.main_ci_run() | changes, self.proof)

    def test_tests_without_product_or_signed_storage_cannot_pass_intake(self):
        del self.proof["artifacts"]["release"]
        with self.assertRaisesRegex(ValueError, "distinct packaging"):
            self.validate()
        self.proof["artifacts"]["release"] = {"id": 9, "attempt": 1, "sha256": "a" * 64}
        self.proof["signed_central"]["storage_id"] = ""
        with self.assertRaisesRegex(ValueError, "immutable storage"):
            self.validate()
